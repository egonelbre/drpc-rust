//! Lease return, cancellation and cleanup.

use drpc::{CallOptions, Client, ConnectionOptions, Error};
use drpc_pool::{Options, Pool};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

fn connection() -> (Client, tokio::io::DuplexStream) {
    let (io, peer) = tokio::io::duplex(1024);
    (
        Client::attach(io, {
            let mut options = ConnectionOptions::default();
            options.soft_cancel = true;
            options
        })
        .unwrap(),
        peer,
    )
}

#[tokio::test]
async fn acquisition_dials_only_on_miss_and_limits_do_not_bound_checkout() {
    let pool = Pool::new({
        let mut options = Options::default();
        options.capacity = Some(1);
        options
    })
    .unwrap();
    let (first, _peer1) = connection();
    let (second, _peer2) = connection();
    let lease = pool
        .acquire(1, |_| async { Ok(first.clone()) })
        .await
        .unwrap();
    let concurrent = pool
        .acquire(1, |_| async { Ok(second.clone()) })
        .await
        .unwrap();
    assert!(!first.is_closed());
    assert!(!second.is_closed());
    drop(lease);
    let reused = pool
        .acquire(1, |_| async { panic!("cache hit dialed") })
        .await
        .unwrap();
    reused.release().await.unwrap();
    drop(concurrent);
    assert!(first.is_closed());
    assert!(!second.is_closed());
    pool.close();
    assert!(second.is_closed());
}

#[tokio::test(start_paused = true)]
async fn disabled_cache_preserves_shutdown_grace_on_lease_return() {
    for release in [false, true] {
        let mut options = Options::default();
        options.capacity = Some(0);
        let pool = Pool::new(options).unwrap();
        let (client, _peer) = connection();
        let lease = pool.acquire(1, |_| async { Ok(client) }).await.unwrap();
        let mut stream = lease
            .client()
            .open("/busy", CallOptions::default())
            .await
            .unwrap();
        {
            let mut shutdown = std::pin::pin!(lease.client().shutdown());
            std::future::poll_fn(|cx| {
                assert!(shutdown.as_mut().poll(cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
        }
        if release {
            assert!(matches!(lease.release().await, Err(Error::Shutdown)));
        } else {
            drop(lease);
        }
        stream.send("still active".into()).await.unwrap();
        stream.close().await.unwrap();
        assert!(matches!(stream.finish().await, Err(Error::Closed)));
        assert!(pool.take(&1).is_none());
    }
}

#[tokio::test(start_paused = true)]
async fn dropping_active_lease_does_not_allow_eviction_to_abort_the_call() {
    tokio::time::timeout(Duration::from_secs(1), async {
        let pool = Pool::new({
            let mut options = Options::default();
            options.capacity = Some(0);
            options
        })
        .unwrap();
        let (client, _peer) = connection();
        let lease = pool
            .acquire(1, |_| async { Ok(client.clone()) })
            .await
            .unwrap();
        let stream = lease
            .client()
            .open("/busy", CallOptions::default())
            .await
            .unwrap();
        // Dropping outside Tokio still uses the runtime captured on acquisition.
        std::thread::spawn(move || drop(lease)).join().unwrap();
        tokio::task::yield_now().await;
        assert!(!client.is_closed());
        assert!(pool.take(&1).is_none());
        stream.cancel();
        let _ = stream.finish().await;
        client.wait_idle().await.unwrap_or(());
        // Deferred return to a disabled cache must abort after call cleanup.
        while !client.is_closed() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("deferred lease return stalled");
}

#[tokio::test(start_paused = true)]
async fn dropping_release_future_still_returns_after_cleanup() {
    tokio::time::timeout(Duration::from_secs(1), async {
        let pool = Pool::new(Options::default()).unwrap();
        let (client, _peer) = connection();
        let lease = pool
            .acquire(1, |_| async { Ok(client.clone()) })
            .await
            .unwrap();
        let stream = lease
            .client()
            .open("/busy", CallOptions::default())
            .await
            .unwrap();
        let mut release = Box::pin(lease.release());
        assert!(
            tokio::time::timeout(Duration::from_millis(1), &mut release)
                .await
                .is_err()
        );
        drop(release);
        stream.cancel();
        let _ = stream.finish().await;
        loop {
            if let Some(returned) = pool.take(&1) {
                assert!(!returned.is_closed());
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("dropped release leaked connection");
}

struct Dropped(Arc<AtomicUsize>);
impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[tokio::test(start_paused = true)]
async fn failed_and_dropped_dials_leave_no_cached_connection() {
    let pool = Pool::new(Options::default()).unwrap();
    assert!(matches!(
        pool.acquire(1, |_| async { Err(Error::Closed) }).await,
        Err(Error::Closed)
    ));
    let drops = Arc::new(AtomicUsize::new(0));
    let dial = pool.acquire(1, |_| async {
        let _guard = Dropped(drops.clone());
        std::future::pending::<Result<Client, Error>>().await
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(1), dial)
            .await
            .is_err()
    );
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert!(pool.take(&1).is_none());
    let (client, _peer) = connection();
    let lease = pool.acquire(1, |_| async { Ok(client) }).await.unwrap();
    lease.client().abort();
    assert!(lease.release().await.is_err());
    assert!(pool.take(&1).is_none());
}

#[tokio::test(start_paused = true)]
async fn deferred_return_after_close_still_caches() {
    tokio::time::timeout(Duration::from_secs(1), async {
        let pool = Pool::new(Options::default()).unwrap();
        let (client, _peer) = connection();
        let lease = pool
            .acquire(1, |_| async { Ok(client.clone()) })
            .await
            .unwrap();
        let stream = lease
            .client()
            .open("/busy", CallOptions::default())
            .await
            .unwrap();
        drop(lease);
        // Like Go's Pool.Close, close only clears what is cached now.
        pool.close();
        stream.cancel();
        let _ = stream.finish().await;
        loop {
            if let Some(returned) = pool.take(&1) {
                assert!(!returned.is_closed());
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("deferred return after close was dropped");
}
