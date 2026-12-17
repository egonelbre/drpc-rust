use super::*;

/// Abort the test binary, naming the test, if it is still running after a
/// minute of real time. A lost driver wakeup otherwise hangs the whole run
/// without saying which test stalled, including under paused Tokio time.
/// Aborting also ends tests running alongside, which is acceptable for a
/// failure that would otherwise only surface as a CI timeout. The caller's
/// location names the test even when it runs on the "main" thread.
#[track_caller]
pub(super) fn hang_guard() -> std::sync::mpsc::Sender<()> {
    let (done, wait) = std::sync::mpsc::channel::<()>();
    let caller = std::panic::Location::caller();
    let thread = std::thread::current();
    let name = format!("{} ({caller})", thread.name().unwrap_or("test"));
    std::thread::spawn(move || {
        if let Err(std::sync::mpsc::RecvTimeoutError::Timeout) =
            wait.recv_timeout(Duration::from_secs(60))
        {
            // Test output capture would swallow eprintln! before the abort.
            use std::io::Write;
            let _ = writeln!(
                std::io::stderr(),
                "{name} is still running after 60s; aborting"
            );
            std::process::abort();
        }
    });
    done
}

pub(crate) struct Peer {
    pub(super) io: DuplexStream,
    pub(super) reader: Reader,
}
impl Peer {
    pub(crate) fn into_io(self) -> DuplexStream {
        self.io
    }
    pub(crate) fn new(io: DuplexStream) -> Self {
        Self {
            io,
            reader: Reader::new(Limits::default()).unwrap(),
        }
    }
    pub(crate) async fn recv(&mut self) -> Packet {
        loop {
            if let Some(packet) = self.reader.next_packet().unwrap() {
                return packet;
            }
            let mut byte = [0];
            self.io.read_exact(&mut byte).await.unwrap();
            self.reader.feed(&byte).unwrap();
        }
    }
    pub(crate) async fn send(
        &mut self,
        sid: u64,
        message: u64,
        kind: Kind,
        data: impl Into<Bytes>,
    ) {
        let mut writer = Writer::new(3);
        writer
            .start(Packet {
                id: Id {
                    stream: sid,
                    message,
                },
                kind,
                control: kind == Kind::Cancel,
                data: data.into(),
            })
            .unwrap();
        while !writer.is_empty() {
            let n = writer.remaining().len();
            self.io.write_all(writer.remaining()).await.unwrap();
            writer.advance(n).unwrap();
        }
    }
    pub(crate) async fn echo(&mut self, sid: u64) {
        let invoke = self.recv().await;
        assert_eq!(invoke.kind, Kind::Invoke);
        assert_eq!(invoke.id.stream, sid);
        let message = self.recv().await;
        assert_eq!(message.kind, Kind::Message);
        assert_eq!(self.recv().await.kind, Kind::CloseSend);
        self.send(sid, 1, Kind::Message, message.data).await;
        self.send(sid, 2, Kind::CloseSend, Bytes::new()).await;
    }
}

pub(super) struct Wedged {
    pub(super) dropped: Arc<AtomicBool>,
    pub(super) zero: bool,
}
impl Drop for Wedged {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}
impl AsyncRead for Wedged {
    fn poll_read(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        _: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Poll::Pending
    }
}
impl AsyncWrite for Wedged {
    fn poll_write(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        _: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        if self.zero {
            Poll::Ready(Ok(0))
        } else {
            Poll::Pending
        }
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Pending
    }
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

enum Flush {
    Ready,
    Blocked,
    Failed,
}

// Protect the readiness check and waker registration with the same lock.
struct WriteState {
    remaining: usize,
    flush: Flush,
    waker: Option<std::task::Waker>,
}

pub(super) struct Gate {
    pub(super) read_bytes: AtomicUsize,
    writes: Mutex<WriteState>,
    pub(super) blocked: tokio::sync::Notify,
    pub(super) flushes: AtomicUsize,
    pub(super) flushed: tokio::sync::Notify,
    pub(super) dropped: AtomicBool,
}
impl Gate {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            read_bytes: AtomicUsize::new(0),
            writes: Mutex::new(WriteState {
                remaining: usize::MAX,
                flush: Flush::Ready,
                waker: None,
            }),
            blocked: tokio::sync::Notify::new(),
            flushes: AtomicUsize::new(0),
            flushed: tokio::sync::Notify::new(),
            dropped: AtomicBool::new(false),
        })
    }
    pub(super) fn block_flush(&self) {
        self.writes.lock().unwrap().flush = Flush::Blocked;
    }
    pub(super) fn remaining(&self) -> usize {
        self.writes.lock().unwrap().remaining
    }
    pub(super) fn allow(&self, n: usize) {
        self.resume(n, None);
    }
    fn resume(&self, n: usize, flush: Option<Flush>) {
        let waker = {
            let mut writes = self.writes.lock().unwrap();
            writes.remaining = n;
            if let Some(flush) = flush {
                writes.flush = flush;
            }
            writes.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
    pub(super) fn release_flush(&self) {
        self.resume(usize::MAX, Some(Flush::Ready));
    }
    pub(super) fn fail_flush(&self) {
        self.resume(usize::MAX, Some(Flush::Failed));
    }
    pub(super) fn flush_only(&self) {
        self.resume(0, Some(Flush::Ready));
    }
}
pub(super) struct Gated {
    pub(super) io: DuplexStream,
    pub(super) gate: Arc<Gate>,
}
impl Drop for Gated {
    fn drop(&mut self) {
        self.gate.dropped.store(true, Ordering::SeqCst);
    }
}
impl AsyncRead for Gated {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        let result = Pin::new(&mut self.io).poll_read(cx, buf);
        self.gate
            .read_bytes
            .fetch_add(buf.filled().len() - before, Ordering::SeqCst);
        result
    }
}
impl AsyncWrite for Gated {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let this = &mut *self;
        let mut writes = this.gate.writes.lock().unwrap();
        let allowed = writes.remaining;
        if allowed == 0 {
            writes.waker = Some(cx.waker().clone());
            this.gate.blocked.notify_one();
            return Poll::Pending;
        }
        match Pin::new(&mut this.io).poll_write(cx, &buf[..buf.len().min(allowed)]) {
            Poll::Ready(Ok(n)) => {
                writes.remaining -= n;
                Poll::Ready(Ok(n))
            }
            other => other,
        }
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        {
            let mut writes = self.gate.writes.lock().unwrap();
            match writes.flush {
                Flush::Blocked => {
                    writes.waker = Some(cx.waker().clone());
                    self.gate.blocked.notify_one();
                    return Poll::Pending;
                }
                Flush::Failed => return Poll::Ready(Err(std::io::ErrorKind::BrokenPipe.into())),
                Flush::Ready => {}
            }
        }
        let result = Pin::new(&mut self.io).poll_flush(cx);
        if matches!(result, Poll::Ready(Ok(()))) {
            self.gate.flushes.fetch_add(1, Ordering::SeqCst);
            self.gate.flushed.notify_one();
        }
        result
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

#[cfg(feature = "server")]
pub(super) fn echo_mux() -> Arc<Mux> {
    let mut mux = Mux::new();
    mux.register("/echo", |_, mut stream| async move {
        while let Some(bytes) = stream
            .recv()
            .await
            .map_err(|e| Status::new(0, e.to_string()))?
        {
            stream
                .send(bytes)
                .await
                .map_err(|e| Status::new(0, e.to_string()))?;
        }
        Ok(())
    })
    .unwrap();
    Arc::new(mux)
}

#[derive(Debug, Default)]
pub(super) struct TimedEvents {
    pub(super) starts: Mutex<Vec<(Vec<u8>, crate::observe::Role)>>,
    pub(super) finishes: Mutex<Vec<(Duration, bool)>>,
}
impl crate::observe::Observer for TimedEvents {
    fn event(&self, event: &crate::observe::Event<'_>) {
        match event {
            crate::observe::Event::CallStarted { path, role, .. } => {
                self.starts.lock().unwrap().push((path.to_vec(), *role));
            }
            crate::observe::Event::CallFinished {
                elapsed, result, ..
            } => {
                self.finishes
                    .lock()
                    .unwrap()
                    .push((*elapsed, result.is_ok()));
            }
            _ => {}
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct CancelEvents(pub(super) Mutex<Vec<crate::observe::CancelOutcome>>);
impl crate::observe::Observer for CancelEvents {
    fn event(&self, event: &crate::observe::Event<'_>) {
        if let crate::observe::Event::SoftCancelled { outcome, .. } = event {
            self.0.lock().unwrap().push(*outcome);
        }
    }
}
