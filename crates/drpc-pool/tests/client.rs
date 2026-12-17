//! Pooled RPC calls, cancellation and connection reuse.

use bytes::Bytes;
use drpc::{CallOptions, Cancellation, Client, ConnectionOptions, Error, Mux, ServerOptions};
use drpc::{RpcConnection as _, RpcRecv as _, RpcSend as _};
use drpc_pool::{Options, Pool};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

struct Guard<'a>(&'a AtomicUsize);
impl Drop for Guard<'_> {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[tokio::test(start_paused = true)]
async fn expired_deadline_rejects_an_immediate_dial_in_the_same_timer_tick() {
    let pool = Pool::new(Options::default()).unwrap();
    let client = pool.get(1, |_| async { panic!("expired call dialed") });
    tokio::time::advance(Duration::from_micros(100)).await;
    let mut options = CallOptions::default();
    options.deadline = Some(tokio::time::Instant::now() - Duration::from_micros(1));
    assert!(matches!(
        client.open("/expired".into(), options.clone()).await,
        Err(Error::Deadline)
    ));
    assert!(matches!(
        client.unary("/expired".into(), options, Bytes::new()).await,
        Err(Error::Deadline)
    ));
}

#[tokio::test(start_paused = true)]
async fn deadline_wins_over_a_late_dial_error_in_the_same_timer_tick() {
    let pool = Pool::new(Options::default()).unwrap();
    let client = pool.get(1, |_| async {
        tokio::time::advance(Duration::from_micros(200)).await;
        Err(Error::Closed)
    });
    let mut options = CallOptions::default();
    options.deadline = Some(tokio::time::Instant::now() + Duration::from_micros(100));
    let result = client.unary("/rpc".into(), options, Bytes::new()).await;
    assert!(matches!(result, Err(Error::Deadline)), "{result:?}");
}

#[tokio::test(start_paused = true)]
async fn cancellation_wins_over_a_dial_error_in_the_same_poll() {
    let pool = Pool::new(Options::default()).unwrap();
    let options = CallOptions::default();
    let cancel = options.cancellation.clone();
    let client = pool.get(1, |_| async {
        cancel.cancel();
        Err(Error::Closed)
    });
    let result = client.unary("/rpc".into(), options, Bytes::new()).await;
    assert!(matches!(result, Err(Error::Cancelled)), "{result:?}");
}

#[tokio::test(start_paused = true)]
async fn call_deadline_and_cancellation_drop_pending_dial() {
    tokio::time::timeout(Duration::from_secs(1), check_dial_cleanup())
        .await
        .expect("dial cancellation or deadline stalled");
}

async fn check_dial_cleanup() {
    let pool = Pool::new(Options::default()).unwrap();
    let starts = AtomicUsize::new(0);
    let drops = AtomicUsize::new(0);
    let client = pool.get(1, |_| async {
        starts.fetch_add(1, Ordering::SeqCst);
        let _guard = Guard(&drops);
        std::future::pending::<Result<Client, Error>>().await
    });
    let options = {
        let mut options = CallOptions::default();
        options.deadline = Some(tokio::time::Instant::now() + Duration::from_millis(1));
        options
    };
    assert!(matches!(
        client
            .unary(Bytes::from_static(b"/wait"), options, Bytes::new())
            .await,
        Err(Error::Deadline)
    ));
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    let cancel = Cancellation::new();
    let call = client.unary(
        Bytes::from_static(b"/wait"),
        {
            let mut options = CallOptions::default();
            options.cancellation = cancel.clone();
            options
        },
        Bytes::new(),
    );
    let cancel_later = async {
        tokio::time::sleep(Duration::from_millis(1)).await;
        cancel.cancel();
    };
    let (result, ()) = tokio::join!(call, cancel_later);
    assert!(matches!(result, Err(Error::Cancelled)));
    assert_eq!(drops.load(Ordering::SeqCst), 2);
    let options = {
        let mut options = CallOptions::default();
        options.cancellation = cancel;
        options
    };
    assert!(matches!(
        client
            .unary(Bytes::from_static(b"/wait"), options, Bytes::new())
            .await,
        Err(Error::Cancelled)
    ));
    assert_eq!(
        starts.load(Ordering::SeqCst),
        2,
        "pre-cancelled call dialed"
    );
    assert!(
        tokio::time::timeout(
            Duration::from_millis(1),
            client.unary(
                Bytes::from_static(b"/wait"),
                CallOptions::default(),
                Bytes::new()
            )
        )
        .await
        .is_err()
    );
    assert_eq!(drops.load(Ordering::SeqCst), 3);
    let options = {
        let mut options = CallOptions::default();
        options.deadline = Some(tokio::time::Instant::now() + Duration::from_millis(1));
        options
    };
    assert!(matches!(
        client.open(Bytes::from_static(b"/wait"), options).await,
        Err(Error::Deadline)
    ));
    assert_eq!(drops.load(Ordering::SeqCst), 4);
    assert!(
        tokio::time::timeout(
            Duration::from_millis(1),
            client.open(Bytes::from_static(b"/wait"), CallOptions::default())
        )
        .await
        .is_err()
    );
    assert_eq!(drops.load(Ordering::SeqCst), 5);
    assert!(pool.take(&1).is_none());
}

#[test]
fn finish_reports_the_call_result_after_the_opening_runtime_shuts_down() {
    for idle in [false, true] {
        finish_after_shutdown(idle);
    }
}

fn finish_after_shutdown(idle: bool) {
    let main = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let connection = main.block_on(async {
        let mut mux = Mux::new();
        mux.register("/drain", |_, mut stream| async move {
            while let Ok(Some(_)) = stream.recv().await {}
            Ok(())
        })
        .unwrap();
        let (io, peer) = tokio::io::duplex(256);
        tokio::spawn(drpc::serve_connection(
            peer,
            Arc::new(mux),
            ServerOptions::default(),
        ));
        Client::attach(io, ConnectionOptions::default()).unwrap()
    });
    let pool = Pool::new(Options::default()).unwrap();
    let opener = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut stream = opener.block_on(async {
        let client = pool.get(1, |_| async { Ok(connection.clone()) });
        client
            .open(Bytes::from_static(b"/drain"), CallOptions::default())
            .await
            .unwrap()
    });
    if idle {
        main.block_on(async {
            stream.close_send().await.unwrap();
            tokio::time::timeout(Duration::from_secs(5), connection.wait_idle())
                .await
                .unwrap()
                .unwrap();
        });
    }
    // Dropping the runtime drops the monitor task that would return the connection.
    drop(opener);
    main.block_on(async {
        stream.close_send().await.unwrap();
        assert_eq!(stream.recv().await.unwrap(), None);
        tokio::time::timeout(Duration::from_secs(5), stream.finish())
            .await
            .unwrap()
            .unwrap();
    });
    assert!(pool.take(&1).is_none());
}

#[tokio::test]
async fn cancellation_during_cache_lookup_prevents_dial() {
    #[derive(Clone)]
    struct Key(u8, Cancellation);
    impl PartialEq for Key {
        fn eq(&self, other: &Self) -> bool {
            self.1.cancel();
            self.0 == other.0
        }
    }
    impl Eq for Key {}

    let pool = Pool::new(Options::default()).unwrap();
    let options = CallOptions::default();
    let (io, _peer) = tokio::io::duplex(128);
    pool.put(
        Key(1, options.cancellation.clone()),
        Client::attach(io, Default::default()).unwrap(),
    );
    let client = pool.get(Key(2, options.cancellation.clone()), |_| async {
        panic!("dial after cancellation")
    });
    assert!(matches!(
        client.open("/wait".into(), options).await,
        Err(Error::Cancelled)
    ));
}
