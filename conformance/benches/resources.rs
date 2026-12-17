//! Isolated TCP soak: do not run in the same process as unrelated tests.
use bytes::Bytes;
use drpc::{
    CallOptions, Client, ConnectionOptions, Error, ServerOptions,
    observe::{CancelOutcome, Event, Observer},
    serve_connection,
};
use drpc_conformance::fixture::raw_router;
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};
use std::{
    alloc::System,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicIsize, Ordering},
    },
    time::Duration,
};
use tokio::net::{TcpListener, TcpStream};

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

#[derive(Debug, Default)]
struct Active {
    connections: AtomicIsize,
    calls: AtomicIsize,
    handlers: AtomicIsize,
    deadline_started: AtomicIsize,
    deadline_early: AtomicIsize,
    before_invoke: AtomicBool,
}
struct Handler(Arc<Active>);
impl Handler {
    fn new(active: Arc<Active>) -> Self {
        active.handlers.fetch_add(1, Ordering::SeqCst);
        Self(active)
    }
}
impl Drop for Handler {
    fn drop(&mut self) {
        self.0.handlers.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Observer for Active {
    fn event(&self, event: &Event<'_>) {
        match event {
            Event::SoftCancelled {
                outcome: CancelOutcome::BeforeInvoke,
                ..
            } => {
                self.before_invoke.store(true, Ordering::SeqCst);
            }
            Event::Connected => {
                self.connections.fetch_add(1, Ordering::SeqCst);
            }
            Event::Disconnected { .. } => {
                self.connections.fetch_sub(1, Ordering::SeqCst);
            }
            Event::CallStarted { .. } => {
                self.calls.fetch_add(1, Ordering::SeqCst);
            }
            Event::CallFinished { .. } => {
                self.calls.fetch_sub(1, Ordering::SeqCst);
            }
            _ => {}
        }
    }
}

#[cfg(target_os = "linux")]
fn handle_count() -> Option<usize> {
    Some(
        std::fs::read_dir("/proc/self/fd")
            .expect("handle inventory unavailable")
            .count(),
    )
}
#[cfg(not(target_os = "linux"))]
fn handle_count() -> Option<usize> {
    None
}

#[cfg(target_os = "linux")]
fn resident_bytes() -> Option<usize> {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = status
        .lines()
        .find(|line| line.starts_with("VmRSS:"))
        .unwrap();
    Some(
        line.split_whitespace()
            .nth(1)
            .unwrap()
            .parse::<usize>()
            .unwrap()
            * 1024,
    )
}
#[cfg(not(target_os = "linux"))]
fn resident_bytes() -> Option<usize> {
    None
}

async fn connections(
    listener: &TcpListener,
    router: Arc<drpc::Mux>,
    active: Arc<Active>,
    sent: &tokio::sync::Notify,
    started: &mut tokio::sync::mpsc::Receiver<()>,
    count: usize,
) {
    let address = listener.local_addr().unwrap();
    for index in 0..count {
        let (connected, accepted) = tokio::join!(TcpStream::connect(address), listener.accept());
        let client_io = connected.unwrap();
        let (server_io, _) = accepted.unwrap();
        client_io.set_nodelay(true).unwrap();
        server_io.set_nodelay(true).unwrap();
        let policy = {
            let mut options = ConnectionOptions::default();
            options.soft_cancel = true;
            options.observer = Some(active.clone());
            options
        };
        let server = tokio::spawn(serve_connection(server_io, router.clone(), {
            let mut options = ServerOptions::default();
            options.connection = policy.clone();
            options
        }));
        let client = Client::attach(client_io, policy).unwrap();
        if index % 3 == 0 {
            let stream = client.open("/echo", CallOptions::default()).await.unwrap();
            stream.cancel();
            assert!(matches!(stream.finish().await, Err(Error::Cancelled)));
        }
        let payload = Bytes::from_static(b"socket reuse after cancel");
        assert_eq!(
            client
                .unary("/echo", CallOptions::default(), payload.clone())
                .await
                .unwrap(),
            payload
        );
        let mut pre_invoke_close = false;
        if index == 99 {
            active.before_invoke.store(false, Ordering::SeqCst);
            let early_deadline = match client
                .open("/wait", {
                    let mut options = CallOptions::default();
                    options.deadline =
                        Some(tokio::time::Instant::now() + Duration::from_millis(500));
                    options
                })
                .await
            {
                Ok(stream) => {
                    let entered = tokio::select! {
                        biased;
                        entry = started.recv() => { entry.expect("handler entry channel closed"); true }
                        result = stream.finish() => { assert!(matches!(result, Err(Error::Deadline))); false }
                    };
                    assert!(matches!(stream.finish().await, Err(Error::Deadline)));
                    !entered
                }
                Err(Error::Deadline) => true,
                other => panic!("deadline setup failed: {:?}", other.err()),
            };
            if early_deadline {
                active.deadline_early.fetch_add(1, Ordering::SeqCst);
            } else {
                active.deadline_started.fetch_add(1, Ordering::SeqCst);
            }
            // The caller can time out before the driver observes its deadline.
            // Allow hard teardown only if the driver confirms Invoke was incomplete.
            match client.wait_idle().await {
                Ok(()) => {}
                Err(Error::Deadline)
                    if early_deadline && active.before_invoke.load(Ordering::SeqCst) =>
                {
                    pre_invoke_close = true;
                }
                other => panic!("unexpected deadline cleanup: {other:?}"),
            }
            if !pre_invoke_close {
                assert_eq!(
                    client
                        .unary("/echo", CallOptions::default(), payload.clone())
                        .await
                        .unwrap(),
                    payload
                );
            }
        }
        if index % 3 == 1 {
            // Wait for server output, leave it unread by the application, then abort.
            let mut stream = client
                .open("/unread", CallOptions::default())
                .await
                .unwrap();
            stream
                .send(Bytes::from_static(b"disconnect"))
                .await
                .unwrap();
            sent.notified().await;
            client.abort();
            assert!(stream.finish().await.is_err());
        }
        if pre_invoke_close {
            assert!(matches!(client.shutdown().await, Err(Error::Deadline)));
        } else {
            client.shutdown().await.unwrap();
        }
        let served = server.await.unwrap();
        while started.try_recv().is_ok() {}
        if index % 3 == 1 || pre_invoke_close {
            match served {
                Ok(()) | Err(Error::Closed | Error::Transport(_)) => {}
                Err(Error::Protocol("truncated packet")) if pre_invoke_close => {}
                other => panic!("unexpected abrupt teardown result: {other:?}"),
            }
        } else {
            served.unwrap();
        }
    }
    assert_eq!(
        active.connections.load(Ordering::SeqCst),
        0,
        "driver lifecycle leaked"
    );
    assert_eq!(
        active.handlers.load(Ordering::SeqCst),
        0,
        "parked handler leaked"
    );
    assert_eq!(
        active.calls.load(Ordering::SeqCst),
        0,
        "call lifecycle leaked"
    );
}

fn main() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let listener = runtime.block_on(TcpListener::bind("127.0.0.1:0")).unwrap();
    let sent = Arc::new(tokio::sync::Notify::new());
    let active = Arc::new(Active::default());
    let (entry, mut started) = tokio::sync::mpsc::channel(1);
    let mut router = raw_router();
    Arc::get_mut(&mut router)
        .unwrap()
        .register("/unread", {
            let sent = sent.clone();
            let active = active.clone();
            move |ctx, mut stream| {
                let sent = sent.clone();
                let active = active.clone();
                async move {
                    let _handler = Handler::new(active);
                    let input = stream
                        .recv()
                        .await
                        .map_err(|e| drpc::Status::new(0, e.to_string()))?
                        .ok_or_else(|| drpc::Status::new(0, "missing request"))?;
                    stream
                        .send(input)
                        .await
                        .map_err(|e| drpc::Status::new(0, e.to_string()))?;
                    sent.notify_one();
                    ctx.cancellation.cancelled().await;
                    Ok(())
                }
            }
        })
        .unwrap();
    Arc::get_mut(&mut router)
        .unwrap()
        .register("/wait", {
            let entry = entry.clone();
            let active = active.clone();
            move |ctx, _stream| {
                let entry = entry.clone();
                let active = active.clone();
                async move {
                    let _handler = Handler::new(active);
                    entry.try_send(()).expect("stale handler entry");
                    ctx.cancellation.cancelled().await;
                    Ok(())
                }
            }
        })
        .unwrap();
    let mut run = |count| {
        runtime.block_on(async {
            tokio::time::timeout(
                Duration::from_secs(60),
                connections(
                    &listener,
                    router.clone(),
                    active.clone(),
                    &sent,
                    &mut started,
                    count,
                ),
            )
            .await
            .expect("TCP resource soak exceeded watchdog");
        })
    };
    run(100);
    let handles = handle_count();
    let resident = resident_bytes();
    let region = Region::new(GLOBAL);
    for batch in 1..=100 {
        run(100);
        let now_handles = handle_count();
        let now_resident = resident_bytes();
        let stats = region.change();
        let retained = stats.bytes_allocated as i128 - stats.bytes_deallocated as i128;
        assert!(
            retained <= 256 * 1024,
            "retained allocation grew to {retained} bytes"
        );
        if let (Some(before), Some(after)) = (handles, now_handles) {
            assert!(
                after <= before + 2,
                "handle count grew from {before} to {after}"
            );
        }
        if let (Some(before), Some(after)) = (resident, now_resident) {
            assert!(
                after <= before + 32 * 1024 * 1024,
                "resident memory grew from {before} to {after}"
            );
        }
        println!(
            "connections={} retained_bytes={retained} handles={now_handles:?} resident_bytes={now_resident:?}",
            batch * 100
        );
    }
    let entered = active.deadline_started.load(Ordering::SeqCst);
    let early = active.deadline_early.load(Ordering::SeqCst);
    assert!(
        entered > 0,
        "no in-flight deadlines observed; retry on an unstalled runtime"
    );
    assert_eq!(entered + early, 101);
    println!("deadline_handlers_entered={entered} pre_entry_deadlines={early}");
    if handles.is_none() || resident.is_none() {
        println!(
            "OS resource sampling unavailable on this platform; allocator and lifecycle checks still ran"
        );
    }
}
