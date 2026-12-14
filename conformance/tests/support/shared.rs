//! Race calls and shutdown on one connection. A seed fixes the inputs,
//! including the byte offset of a transport fault, but not task scheduling.
use bytes::Bytes;
use drpc::{
    CallOptions, Client, ConnectionOptions, Error, Mux, ServerOptions, Status,
    observe::{Event, Observer},
    serve_connection,
    wire::{Kind, parse_frame},
};
use std::{
    io,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, DuplexStream, ReadBuf},
    sync::oneshot,
    task::JoinSet,
    time::{Instant, sleep, timeout},
};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shared_connection_races() {
    let seed =
        std::env::var("STRESS_SEED").map_or_else(|_| fastrand::u64(..), |s| s.parse().unwrap());
    let iterations = std::env::var("STRESS_ITERATIONS").map_or(32, |s| s.parse::<u64>().unwrap());
    assert!(iterations > 0);
    // Check the recorder and observer on a connection that must serve
    // every request before trying schedules that can end before Invoke.
    timeout(Duration::from_secs(3), scenario(None))
        .await
        .expect("healthy connection stalled");
    for i in 0..iterations {
        let seed = seed.wrapping_add(i);
        let result = timeout(Duration::from_secs(3), tokio::spawn(scenario(Some(seed)))).await;
        assert!(
            matches!(result, Ok(Ok(()))),
            "STRESS_SEED={seed} STRESS_ITERATIONS=1: {result:?}"
        );
    }
}

// Hand ownership of the recording back on drop. Receiving it synchronously
// after shutdown proves the driver can no longer issue a write.
struct Transport {
    io: DuplexStream,
    wire: Vec<u8>,
    dropped: Option<oneshot::Sender<Vec<u8>>>,
    limit: usize,
    stall: bool,
}
impl Drop for Transport {
    fn drop(&mut self) {
        let _ = self
            .dropped
            .take()
            .unwrap()
            .send(std::mem::take(&mut self.wire));
    }
}
impl AsyncRead for Transport {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}
impl AsyncWrite for Transport {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let remaining = self.limit - self.wire.len();
        if remaining == 0 {
            return if self.stall {
                Poll::Pending
            } else {
                Poll::Ready(Err(io::ErrorKind::ConnectionReset.into()))
            };
        }
        let result = Pin::new(&mut self.io).poll_write(cx, &buf[..remaining.min(buf.len())]);
        if let Poll::Ready(Ok(n)) = result {
            self.wire.extend_from_slice(&buf[..n]);
        }
        result
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

// Each test packet fits in one frame. Teardown can truncate the last one.
// Cancellation can skip the ID of an unsent packet.
fn check_wire(mut bytes: &[u8]) -> u64 {
    let mut stream = 0;
    let mut message = 0;
    let mut previous = Kind::Reserved;
    let mut early_error = false;
    while let Some((frame, size)) = parse_frame(bytes, 1024).unwrap() {
        assert!(frame.done);
        assert_eq!(frame.control, frame.kind == Kind::Cancel);
        if frame.kind == Kind::Invoke {
            // Only /error can end an RPC before the request is complete.
            assert!(
                stream == 0
                    || early_error
                    || matches!(previous, Kind::CloseSend | Kind::Close | Kind::Cancel)
            );
            early_error = frame.data == b"/error";
            assert_eq!(frame.id.stream, stream + 1);
            assert_eq!(frame.id.message, 1);
            stream = frame.id.stream;
        } else {
            assert_eq!(frame.id.stream, stream);
            assert!(frame.id.message > message);
            assert!(
                matches!(
                    (previous, frame.kind),
                    (Kind::Invoke, Kind::Message | Kind::Cancel)
                        | (Kind::Message, Kind::CloseSend | Kind::Cancel)
                        | (Kind::CloseSend, Kind::Close | Kind::Cancel)
                ),
                "{previous:?} followed by {frame:?}"
            );
        }
        previous = frame.kind;
        message = frame.id.message;
        bytes = &bytes[size..];
    }
    stream
}

#[derive(Debug, Default)]
struct Calls(Mutex<Vec<(u64, bool)>>);
impl Observer for Calls {
    fn event(&self, event: &Event<'_>) {
        match event {
            Event::CallStarted { stream, .. } => self.0.lock().unwrap().push((*stream, true)),
            Event::CallFinished { stream, .. } => self.0.lock().unwrap().push((*stream, false)),
            _ => {}
        }
    }
}

const PATHS: [&str; 4] = ["/echo", "/late", "/silent", "/error"];

fn router() -> Arc<Mux> {
    let mut mux = Mux::new();
    for path in PATHS {
        mux.register(path, move |ctx, mut stream| async move {
            if path == "/error" {
                return Err(Status::new(77, "early"));
            }
            if let Ok(Some(request)) = stream.recv().await
                && path != "/silent"
            {
                let _ = stream.send(request).await;
            }
            if matches!(path, "/late" | "/silent") {
                ctx.cancellation.cancelled().await;
            }
            Ok(())
        })
        .unwrap();
    }
    Arc::new(mux)
}

async fn scenario(seed: Option<u64>) {
    let healthy = seed.is_none();
    let mut rng = fastrand::Rng::with_seed(seed.unwrap_or(0));
    let (io, peer) = tokio::io::duplex(rng.usize(4..=128));
    let calls = Arc::new(Calls::default());
    let mut server_options = ServerOptions::default();
    server_options.connection.observer = Some(calls.clone());
    let server = tokio::spawn(serve_connection(peer, router(), server_options));

    let (dropped, mut recording) = oneshot::channel();
    let transport = Transport {
        io,
        wire: Vec::new(),
        dropped: Some(dropped),
        limit: if !healthy && rng.bool() {
            rng.usize(0..=128)
        } else {
            usize::MAX
        },
        stall: rng.bool(),
    };
    let mut options = ConnectionOptions::default();
    options.open_capacity = 1;
    options.soft_cancel = rng.bool();
    options.soft_cancel_grace = Duration::from_millis(rng.u64(0..=3));
    options.cancel_write_timeout = Duration::from_millis(5);
    options.shutdown_grace = Duration::from_millis(rng.u64(0..=5));
    let client = Client::attach(transport, options).unwrap();
    let mut tasks = JoinSet::new();
    for id in 1..=4 {
        let client = client.clone();
        let (path, deadline, cancel_after) = if healthy {
            ("/echo", Duration::from_secs(1), None)
        } else {
            (
                PATHS[rng.usize(..PATHS.len())],
                Duration::from_millis(rng.u64(2..=15)),
                rng.bool().then(|| Duration::from_millis(rng.u64(0..=4))),
            )
        };
        let request = Bytes::from(vec![id; rng.usize(1..=64)]);
        tasks.spawn(async move {
            let mut opts = CallOptions::default();
            opts.deadline = Some(Instant::now() + deadline);
            let cancel = opts.cancellation.clone();
            let call = client.unary(path, opts, request.clone());
            tokio::pin!(call);
            let result = timeout(deadline + Duration::from_secs(1), async {
                if let Some(delay) = cancel_after {
                    tokio::select! {
                        result = &mut call => return result,
                        _ = sleep(delay) => cancel.cancel(),
                    }
                }
                call.await
            })
            .await
            .expect("call outlived its deadline");
            match result {
                Err(error) if healthy => panic!("healthy call failed: {error:?}"),
                Ok(reply) => {
                    assert!(matches!(path, "/echo" | "/late"));
                    assert_eq!(reply, request);
                }
                Err(Error::Remote(status)) => {
                    assert_eq!(path, "/error");
                    assert_eq!(status, Status::new(77, "early"));
                }
                Err(Error::Cancelled) => assert!(cancel.is_cancelled() || client.is_closed()),
                Err(Error::Closed | Error::Shutdown) => assert!(client.is_closed()),
                Err(Error::Deadline) => {}
                Err(error) => panic!("{path}: {error:?}"),
            }
        });
    }
    if !healthy && rng.bool() {
        sleep(Duration::from_millis(rng.u64(0..=6))).await;
    } else {
        while let Some(task) = tasks.join_next().await {
            task.unwrap();
        }
    }
    let result = client.shutdown().await;
    assert!(
        matches!(
            result,
            Ok(()) | Err(Error::Cancelled | Error::Deadline | Error::Closed)
        ),
        "{result:?}"
    );
    let invokes = check_wire(
        &recording
            .try_recv()
            .expect("transport still live after shutdown"),
    );
    while let Some(task) = tasks.join_next().await {
        task.unwrap();
    }
    let server_result = server.await.unwrap();
    if healthy {
        assert!(result.is_ok() && server_result.is_ok());
        assert_eq!(invokes, 4);
        assert_eq!(calls.0.lock().unwrap().len(), 8);
    }
    match server_result {
        Ok(()) | Err(Error::Protocol("truncated packet")) => {}
        Err(Error::Transport(e)) if e.kind() == io::ErrorKind::BrokenPipe => {}
        Err(error) => panic!("server: {error:?}"),
    }
    for (index, pair) in calls.0.lock().unwrap().chunks(2).enumerate() {
        let stream = index as u64 + 1;
        assert_eq!(pair, [(stream, true), (stream, false)]);
    }
}
