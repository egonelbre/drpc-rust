//! Connection cache limits, expiry and shutdown.

use drpc::{Client, ConnectionOptions};
use drpc_pool::{Options, Pool};
use std::time::Duration;

fn client() -> (Client, tokio::io::DuplexStream) {
    let (io, peer) = tokio::io::duplex(256);
    (
        Client::attach(io, ConnectionOptions::default()).unwrap(),
        peer,
    )
}

#[tokio::test]
async fn per_key_eviction_precedes_global_fifo_and_close_allows_reuse() {
    let pool = Pool::new({
        let mut options = Options::default();
        options.capacity = Some(2);
        options.key_capacity = Some(1);
        options
    })
    .unwrap();
    let (a, _a) = client();
    let (b, _b) = client();
    let (c, _c) = client();
    pool.put("a", a.clone());
    pool.put("b", b.clone());
    pool.put("b", c.clone());
    assert!(b.is_closed());
    assert!(!a.is_closed());
    let (d, _d) = client();
    pool.put("d", d.clone());
    assert!(a.is_closed());
    assert!(pool.take(&"a").is_none());
    let checked_out = pool.take(&"b").unwrap();
    pool.close();
    assert!(d.is_closed());
    assert!(!checked_out.is_closed());
    pool.put("b", checked_out);
    assert!(pool.take(&"b").is_some());
}

#[tokio::test(start_paused = true)]
async fn expiration_is_from_return_and_runs_without_cache_access() {
    let pool = Pool::new({
        let mut options = Options::default();
        options.expiration = Some(Duration::from_secs(10));
        options
    })
    .unwrap();
    let (a, _a) = client();
    pool.put(1, a.clone());
    tokio::time::advance(Duration::from_secs(9)).await;
    let taken = pool.take(&1).unwrap();
    tokio::time::advance(Duration::from_secs(2)).await;
    assert!(!taken.is_closed());
    pool.put(1, taken);
    tokio::time::advance(Duration::from_secs(9)).await;
    assert!(!a.is_closed());
    tokio::time::advance(Duration::from_secs(2)).await;
    tokio::task::yield_now().await;
    assert!(a.is_closed());
    assert!(pool.take(&1).is_none());
}

#[tokio::test]
async fn disabled_cache_and_final_owner_drop_abort_connections() {
    let pool = Pool::new({
        let mut options = Options::default();
        options.capacity = Some(0);
        options
    })
    .unwrap();
    let (a, _a) = client();
    pool.put(1, a.clone());
    assert!(a.is_closed());
    let pool = Pool::new(Options::default()).unwrap();
    let clone = pool.clone();
    let (b, _b) = client();
    pool.put(1, b.clone());
    drop(pool);
    assert!(!b.is_closed());
    drop(clone);
    assert!(b.is_closed());
}

#[test]
fn expiration_requires_runtime() {
    assert!(Pool::<u8>::new(Options::default()).is_ok());
    let mut options = Options::default();
    options.expiration = Some(Duration::from_secs(1));
    assert!(matches!(
        Pool::<u8>::new(options),
        Err(drpc::Error::Configuration("pool expiration requires Tokio"))
    ));
}

#[tokio::test(start_paused = true)]
async fn expiration_leaves_room_for_timer_rounding() {
    // Find the clock boundary without assuming a platform-specific range.
    let now = tokio::time::Instant::now();
    let mut last = Duration::ZERO;
    let mut step = Duration::MAX;
    while !step.is_zero() {
        if let Some(next) = last.checked_add(step)
            && now.checked_add(next).is_some()
        {
            last = next;
        }
        step /= 2;
    }
    for duration in [Duration::MAX, last] {
        let mut options = Options::default();
        options.expiration = Some(duration);
        assert!(
            matches!(
                Pool::<u8>::new(options),
                Err(drpc::Error::Configuration("pool expiration is too large"))
            ),
            "{duration:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn busy_connections_are_skipped_until_cancel_cleanup_finishes() {
    tokio::time::timeout(Duration::from_secs(1), async {
        let pool = Pool::new(Options::default()).unwrap();
        let (io, _peer) = tokio::io::duplex(256);
        let busy = Client::attach(io, {
            let mut options = ConnectionOptions::default();
            options.soft_cancel = true;
            options
        })
        .unwrap();
        let stream = busy
            .open("/busy", drpc::CallOptions::default())
            .await
            .unwrap();
        pool.put(1, busy.clone());
        assert!(pool.take(&1).is_none());
        let (idle, _idle_peer) = client();
        pool.put(1, idle.clone());
        let taken = pool.take(&1).unwrap();
        taken.abort();
        assert!(idle.is_closed());
        assert!(!busy.is_closed());
        stream.cancel();
        let _ = stream.finish().await;
        busy.wait_idle().await.unwrap();
        assert!(pool.take(&1).is_some());
    })
    .await
    .expect("pool cancel cleanup stalled");
}

#[tokio::test(start_paused = true)]
async fn expiration_task_does_not_keep_the_cache_or_transport_alive() {
    use tokio::io::AsyncReadExt;
    let pool = Pool::new({
        let mut options = Options::default();
        options.expiration = Some(Duration::from_secs(3600));
        options
    })
    .unwrap();
    let (client, mut peer) = client();
    pool.put(1, client.clone());
    tokio::task::yield_now().await;
    drop(pool);
    assert!(client.is_closed());
    let mut byte = [0];
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), peer.read(&mut byte))
            .await
            .unwrap()
            .unwrap(),
        0
    );
}

#[test]
#[should_panic(expected = "timers are disabled")]
fn expiration_without_time_driver_panics_at_construction() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let _entered = runtime.enter();
    let _pool = Pool::<u8>::new({
        let mut options = Options::default();
        options.expiration = Some(Duration::from_secs(1));
        options
    });
}

#[derive(Debug)]
struct Touchy(u8);
impl PartialEq for Touchy {
    fn eq(&self, other: &Self) -> bool {
        assert!(self.0 != 0 && other.0 != 0, "touchy key");
        self.0 == other.0
    }
}
impl Eq for Touchy {}

#[tokio::test]
async fn panicking_key_equality_leaves_the_cache_usable() {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    let pool = Pool::new({
        let mut options = Options::default();
        options.key_capacity = Some(1);
        options
    })
    .unwrap();
    let (a, _a) = client();
    pool.put(Touchy(1), a.clone());
    assert!(catch_unwind(AssertUnwindSafe(|| pool.take(&Touchy(0)))).is_err());
    let (b, _b) = client();
    assert!(catch_unwind(AssertUnwindSafe(|| pool.put(Touchy(0), b))).is_err());
    assert!(!a.is_closed());
    assert!(pool.take(&Touchy(1)).is_some());
    let (c, _c) = client();
    pool.put(Touchy(2), c.clone());
    // The final drop runs after poisoning and must not panic again.
    drop(pool);
    assert!(c.is_closed());
}

#[tokio::test(start_paused = true)]
async fn capacity_eviction_of_the_oldest_entry_keeps_expiration_running() {
    let pool = Pool::new({
        let mut options = Options::default();
        options.capacity = Some(2);
        options.expiration = Some(Duration::from_secs(10));
        options
    })
    .unwrap();
    let (a, _a) = client();
    let (b, _b) = client();
    let (c, _c) = client();
    pool.put(1, a.clone());
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(5)).await;
    pool.put(2, b.clone());
    pool.put(3, c.clone());
    assert!(a.is_closed());
    tokio::time::advance(Duration::from_secs(9)).await;
    tokio::task::yield_now().await;
    assert!(!b.is_closed() && !c.is_closed());
    tokio::time::advance(Duration::from_secs(2)).await;
    tokio::task::yield_now().await;
    assert!(b.is_closed() && c.is_closed());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_take_put_and_close_hand_each_connection_to_one_owner() {
    const TASKS: usize = 8;
    let pool = Pool::new({
        let mut options = Options::default();
        options.capacity = Some(4);
        options.key_capacity = Some(2);
        options.expiration = Some(Duration::from_micros(200));
        options
    })
    .unwrap();
    let mut tasks = Vec::new();
    for task in 0..TASKS {
        let pool = pool.clone();
        tasks.push(tokio::spawn(async move {
            // Keep every peer alive so only the pool can close a connection.
            let mut made = vec![client()];
            let mut held = made[0].0.clone();
            for round in 0..2000 {
                let key = (task + round) % 3;
                pool.put(key, held);
                if round % 97 == 0 {
                    pool.close();
                }
                held = match pool.take(&key) {
                    Some(taken) => {
                        assert!(!taken.is_closed() && taken.is_idle());
                        taken
                    }
                    None => {
                        made.push(client());
                        made.last().unwrap().0.clone()
                    }
                };
                if round % 13 == 0 {
                    tokio::task::yield_now().await;
                }
            }
            (held, made)
        }));
    }
    let mut results = Vec::new();
    for task in tasks {
        results.push(task.await.unwrap());
    }
    pool.close();
    assert!(results.iter().all(|(held, _)| !held.is_closed()));
    // A connection handed to two owners would leave fewer open than holders.
    let open = results
        .iter()
        .flat_map(|(_, made)| made)
        .filter(|(client, _)| !client.is_closed())
        .count();
    assert_eq!(open, TASKS);
}

#[test]
fn removed_keys_can_close_the_pool_on_drop() {
    struct Key(Option<Pool<Key>>);
    impl PartialEq for Key {
        fn eq(&self, _: &Self) -> bool {
            true
        }
    }
    impl Eq for Key {}
    impl Drop for Key {
        fn drop(&mut self) {
            if let Some(pool) = self.0.take() {
                pool.close();
            }
        }
    }

    let (done, wait) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(async {
                let mut options = Options::default();
                options.capacity = Some(1);
                let pool = Pool::new(options).unwrap();
                let (c, _peer) = client();
                pool.put(Key(Some(pool.clone())), c);
                let c = pool.take(&Key(None)).unwrap();
                pool.put(Key(Some(pool.clone())), c);
                let (next, _peer2) = client();
                pool.put(Key(None), next.clone());
                assert!(next.is_closed());
                let (last, _peer3) = client();
                pool.put(Key(Some(pool.clone())), last);
                pool.close();
            });
        done.send(()).unwrap();
    });
    wait.recv_timeout(Duration::from_secs(3))
        .expect("key destructor blocked in close");
}

#[tokio::test]
async fn stale_lookup_only_visits_the_original_entries_once() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static CHECKS: AtomicUsize = AtomicUsize::new(0);
    struct Key(bool, Option<Pool<Key>>);
    impl Eq for Key {}
    impl PartialEq for Key {
        fn eq(&self, other: &Self) -> bool {
            CHECKS.fetch_add(1, Ordering::Relaxed);
            self.0 == other.0
        }
    }
    impl Drop for Key {
        fn drop(&mut self) {
            if let Some(pool) = self.1.take() {
                let (replacement, _peer) = client();
                pool.put(Key(true, None), replacement);
            }
        }
    }
    let pool = Pool::new(Options::default()).unwrap();
    let mut peers = Vec::new();
    for i in 0..32 {
        let (c, peer) = client();
        peers.push(peer);
        pool.put(Key(i % 2 == 1, (i == 1).then(|| pool.clone())), c.clone());
        if i % 2 == 1 {
            c.abort();
        }
    }
    assert!(pool.take(&Key(true, None)).is_none());
    assert!(CHECKS.load(Ordering::Relaxed) <= 32);
    assert!(pool.take(&Key(true, None)).is_some());
    for _ in 0..16 {
        assert!(pool.take(&Key(false, None)).is_some());
    }
}

#[tokio::test]
async fn unwinding_does_not_run_key_equality_again() {
    use std::{
        panic::{AssertUnwindSafe, catch_unwind},
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };
    #[derive(Clone)]
    struct Key(Arc<AtomicUsize>);
    impl PartialEq for Key {
        fn eq(&self, _: &Self) -> bool {
            // Count a second invocation without aborting the test process.
            if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                panic!("equality failed");
            }
            false
        }
    }
    impl Eq for Key {}

    let mut options = Options::default();
    options.key_capacity = Some(2);
    let pool = Pool::new(options).unwrap();
    let key = Key(Arc::new(AtomicUsize::new(0)));
    let (a, _a) = client();
    let (b, _b) = client();
    let lease = pool
        .acquire(key.clone(), |_| async { Ok(a) })
        .await
        .unwrap();
    pool.put(key.clone(), b);
    assert!(
        catch_unwind(AssertUnwindSafe(|| {
            let _held = lease;
            pool.take(&key)
        }))
        .is_err()
    );
    assert_eq!(key.0.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn returning_from_a_thread_uses_the_pool_clock() {
    let mut options = Options::default();
    options.expiration = Some(Duration::from_secs(10));
    let pool = Pool::new(options).unwrap();
    let (a, _a) = client();
    let lease = pool.acquire(1, |_| async { Ok(a) }).await.unwrap();
    tokio::time::advance(Duration::from_secs(60)).await;
    std::thread::spawn(move || drop(lease)).join().unwrap();
    assert!(pool.take(&1).is_some());
}
