//! Isolated TCP soak: do not run in the same process as unrelated tests.
use bytes::Bytes;
use drpc::{
    CallOptions, Client, ConnectionOptions, Error, ServerOptions,
    observe::{Event, Observer},
    serve_connection,
};
use drpc_conformance::fixture::raw_router;
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};
use std::{
    alloc::System,
    sync::{
        Arc,
        atomic::{AtomicIsize, Ordering},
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

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn handle_count() -> Option<usize> {
    let path = if cfg!(target_os = "linux") {
        "/proc/self/fd"
    } else {
        "/dev/fd"
    };
    Some(
        std::fs::read_dir(path)
            .expect("handle inventory unavailable")
            .count(),
    )
}
#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
fn handle_count() -> Option<usize> {
    None
}

// Samplers emit only a numeric value, so their pipes cannot fill before exit.
#[cfg(any(target_os = "macos", target_os = "windows"))]
fn sample_process(command: &mut std::process::Command) -> std::process::Output {
    use std::process::Stdio;
    let mut child = command
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("resource sampler could not start");
    let started = std::time::Instant::now();
    loop {
        match child.try_wait() {
            Ok(Some(_)) => break,
            Ok(None) if started.elapsed() < Duration::from_secs(10) => {
                std::thread::sleep(Duration::from_millis(10));
            }
            result => {
                let _ = child.kill();
                let _ = child.wait();
                panic!("resource sampler failed or exceeded ten seconds: {result:?}");
            }
        }
    }
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "resource sampler failed: {:?}",
        output.stderr
    );
    output
}

#[cfg(target_os = "windows")]
fn process_measurement(property: &str) -> usize {
    let query = format!("(Get-Process -Id {}).{}", std::process::id(), property);
    let output = sample_process(std::process::Command::new("powershell.exe").args([
        "-NoProfile",
        "-NonInteractive",
        "-Command",
        &query,
    ]));
    assert!(output.status.success());
    std::str::from_utf8(&output.stdout)
        .unwrap()
        .trim()
        .parse()
        .unwrap()
}
#[cfg(target_os = "windows")]
fn handle_count() -> Option<usize> {
    Some(process_measurement("HandleCount"))
}
#[cfg(target_os = "windows")]
fn resident_bytes() -> Option<usize> {
    Some(process_measurement("WorkingSet64"))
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
#[cfg(target_os = "macos")]
fn resident_bytes() -> Option<usize> {
    let output = sample_process(std::process::Command::new("/bin/ps").args([
        "-o",
        "rss=",
        "-p",
        &std::process::id().to_string(),
    ]));
    assert!(output.status.success());
    Some(
        std::str::from_utf8(&output.stdout)
            .unwrap()
            .trim()
            .parse::<usize>()
            .unwrap()
            * 1024,
    )
}
#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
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
        let policy = ConnectionOptions {
            soft_cancel: true,
            observer: Some(active.clone()),
            ..Default::default()
        };
        let server = tokio::spawn(serve_connection(
            server_io,
            router.clone(),
            ServerOptions {
                connection: policy.clone(),
                ..Default::default()
            },
        ));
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
        let mut early_deadline = false;
        if index == 99 {
            match client
                .open(
                    "/wait",
                    CallOptions {
                        deadline: Some(tokio::time::Instant::now() + Duration::from_millis(500)),
                        ..Default::default()
                    },
                )
                .await
            {
                Ok(stream) => {
                    let entered = tokio::select! {
                        biased;
                        entry = started.recv() => { entry.expect("handler entry channel closed"); true }
                        result = stream.finish() => { assert!(matches!(result, Err(Error::Deadline))); false }
                    };
                    early_deadline = !entered;
                    assert!(matches!(stream.finish().await, Err(Error::Deadline)));
                }
                Err(Error::Deadline) => early_deadline = true,
                other => panic!("deadline setup failed: {:?}", other.err()),
            }
            if early_deadline {
                active.deadline_early.fetch_add(1, Ordering::SeqCst);
            } else {
                active.deadline_started.fetch_add(1, Ordering::SeqCst);
            }
            // Before Invoke, a deadline may hard-close the connection. Only
            // observed handler entry establishes the in-flight reuse contract.
            if !early_deadline || !client.is_closed() {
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
        client.shutdown().await.unwrap();
        let served = server.await.unwrap();
        while started.try_recv().is_ok() {}
        if index % 3 == 1 || early_deadline {
            match served {
                Ok(()) | Err(Error::Closed | Error::Transport(_)) => {}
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
