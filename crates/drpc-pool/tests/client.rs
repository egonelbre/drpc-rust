use bytes::Bytes;
use drpc::{CallOptions, Cancellation, Client, Error};
use drpc_pool::{Options, Pool};
use std::{
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

struct Guard<'a>(&'a AtomicUsize);
impl Drop for Guard<'_> {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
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
    let options = CallOptions {
        deadline: Some(tokio::time::Instant::now() + Duration::from_millis(1)),
        ..CallOptions::default()
    };
    assert!(matches!(
        client.unary("/wait", options, Bytes::new()).await,
        Err(Error::Deadline)
    ));
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    let cancel = Cancellation::new();
    let call = client.unary(
        "/wait",
        CallOptions {
            cancellation: cancel.clone(),
            ..CallOptions::default()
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
    let options = CallOptions {
        cancellation: cancel,
        ..CallOptions::default()
    };
    assert!(matches!(
        client.unary("/wait", options, Bytes::new()).await,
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
            client.unary("/wait", CallOptions::default(), Bytes::new())
        )
        .await
        .is_err()
    );
    assert_eq!(drops.load(Ordering::SeqCst), 3);
    let options = CallOptions {
        deadline: Some(tokio::time::Instant::now() + Duration::from_millis(1)),
        ..CallOptions::default()
    };
    assert!(matches!(
        client.open("/wait", options).await,
        Err(Error::Deadline)
    ));
    assert_eq!(drops.load(Ordering::SeqCst), 4);
    assert!(
        tokio::time::timeout(
            Duration::from_millis(1),
            client.open("/wait", CallOptions::default())
        )
        .await
        .is_err()
    );
    assert_eq!(drops.load(Ordering::SeqCst), 5);
    assert!(pool.take(&1).is_none());
}
