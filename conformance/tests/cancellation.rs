//! Exercise the same transport races through raw and generated clients.
use drpc::{
    CallOptions, Cancellation, Client, ConnectionOptions, Error,
    wire::{Kind, parse_frame},
};
use drpc_conformance::generated::matrix::{
    Payload,
    echo_drpc::{EchoClient, UNARY_RPC},
};
use std::{
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, DuplexStream, ReadBuf},
    sync::oneshot,
};

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
enum Interrupt {
    InvokeFlush,
    RequestWrite,
    BetweenFrames,
    CancelFlush,
}

const SPLIT_SIZE: usize = 32;
const REQUEST_FRAME: usize = SPLIT_SIZE + 4; // Single-byte kind, IDs and length.

struct Transport {
    io: DuplexStream,
    at: Interrupt,
    cancel: Cancellation,
    invoked: bool,
    written: usize,
    resume: oneshot::Receiver<()>,
}
impl AsyncRead for Transport {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        // A pending read and the next ready write can share a driver poll.
        if self.at == Interrupt::BetweenFrames && self.written == REQUEST_FRAME {
            self.cancel.cancel();
        }
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}
impl AsyncWrite for Transport {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let n = std::task::ready!(Pin::new(&mut self.io).poll_write(cx, buf))?;
        if self.invoked {
            self.written += n;
            if matches!(self.at, Interrupt::RequestWrite | Interrupt::CancelFlush) {
                self.cancel.cancel();
            }
        }
        Poll::Ready(Ok(n))
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        if self.at == Interrupt::InvokeFlush {
            self.cancel.cancel();
        }
        if self.invoked && self.at == Interrupt::CancelFlush {
            std::task::ready!(Pin::new(&mut self.resume).poll(cx)).unwrap();
        }
        self.invoked = true;
        Pin::new(&mut self.io).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

#[tokio::test(start_paused = true)]
async fn cancellation_at_transport_boundaries() {
    for generated in [false, true] {
        for at in [
            Interrupt::InvokeFlush,
            Interrupt::RequestWrite,
            Interrupt::BetweenFrames,
            Interrupt::CancelFlush,
        ] {
            tokio::time::timeout(Duration::from_secs(2), run(generated, at))
                .await
                .expect("cancellation stalled");
        }
    }
}

async fn run(generated: bool, at: Interrupt) {
    use prost::Message as _;
    let (io, mut peer) = tokio::io::duplex(512);
    let (release, resume) = oneshot::channel();
    let options = CallOptions::default();
    let transport = Transport {
        io,
        at,
        cancel: options.cancellation.clone(),
        invoked: false,
        written: 0,
        resume,
    };
    let mut config = ConnectionOptions::default();
    config.soft_cancel = true;
    config.split_size = SPLIT_SIZE;
    config.soft_cancel_grace = if at == Interrupt::CancelFlush {
        Duration::from_micros(100)
    } else {
        Duration::from_secs(1)
    };
    let client = Client::attach(transport, config).unwrap();
    let input = Payload { body: vec![0; 100] };
    let call = async {
        if generated {
            EchoClient::new(&client)
                .with_options(options)
                .unary(&input)
                .await
                .map(drop)
        } else {
            client
                .unary(UNARY_RPC, options, input.encode_to_vec().into())
                .await
                .map(drop)
        }
    };
    let (result, ()) = tokio::join!(call, async {
        if at == Interrupt::CancelFlush {
            // Wait for Invoke, one request frame and Cancel before resuming the flush.
            peer.read_exact(&mut [0; UNARY_RPC.len() + 4 + REQUEST_FRAME + 4])
                .await
                .unwrap();
            tokio::time::advance(Duration::from_micros(500)).await;
            let _ = release.send(());
        }
    });
    assert!(matches!(result, Err(Error::Cancelled)));
    if at == Interrupt::CancelFlush {
        assert!(client.is_closed());
        return;
    }
    let mut buf = [0; 512];
    let n = peer.read(&mut buf).await.unwrap();
    let mut bytes = &buf[..n];
    let mut kinds = Vec::new();
    while !bytes.is_empty() {
        let (frame, n) = parse_frame(bytes, 128).unwrap().unwrap();
        kinds.push(frame.kind);
        bytes = &bytes[n..];
    }
    if at == Interrupt::InvokeFlush {
        assert_eq!(kinds, [Kind::Invoke]);
        assert!(client.is_closed());
    } else {
        assert_eq!(
            kinds,
            [Kind::Invoke, Kind::Message, Kind::Cancel],
            "{at:?} generated={generated}"
        );
        assert!(client.is_idle());
    }
}

#[tokio::test(start_paused = true)]
async fn shutdown_during_eof_rejects_queued_opens() {
    use std::sync::{Arc, Mutex};
    tokio::time::timeout(Duration::from_secs(2), async {
        struct Eof(Arc<Mutex<Option<Client>>>);
        impl AsyncRead for Eof {
            fn poll_read(
                self: Pin<&mut Self>,
                cx: &mut Context<'_>,
                _: &mut tokio::io::ReadBuf<'_>,
            ) -> Poll<std::io::Result<()>> {
                let client = self.0.lock().unwrap().take();
                if let Some(client) = client {
                    assert!(Box::pin(client.shutdown()).as_mut().poll(cx).is_pending());
                    return Poll::Ready(Ok(()));
                }
                Poll::Pending
            }
        }
        let activate = Arc::new(Mutex::new(None));
        let client = Client::attach(
            tokio::io::join(Eof(activate.clone()), tokio::io::sink()),
            ConnectionOptions::default(),
        )
        .unwrap();
        let mut stream = client
            .open("/active", CallOptions::default())
            .await
            .unwrap();
        let mut queued = Box::pin(client.open("/queued", CallOptions::default()));
        let echo = EchoClient::new(&client);
        let input = Payload::default();
        let mut generated = Box::pin(echo.unary(&input));
        std::future::poll_fn(|cx| {
            assert!(generated.as_mut().poll(cx).is_pending());
            assert!(queued.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        *activate.lock().unwrap() = Some(client.clone());
        let _ = stream.send("x".into()).await;
        assert!(matches!(stream.finish().await, Err(Error::Closed)));
        assert!(matches!(client.shutdown().await, Err(Error::Closed)));
        assert!(matches!(queued.await, Err(Error::Shutdown)));
        assert!(matches!(generated.await, Err(Error::Shutdown)));
        assert!(client.is_closed());
    })
    .await
    .expect("queued calls stalled during shutdown");
}

#[tokio::test(start_paused = true)]
async fn late_replies_cannot_win_during_cancel_grace() {
    tokio::time::timeout(Duration::from_secs(3), late_replies())
        .await
        .expect("late_replies stalled");
}

async fn late_replies() {
    use tokio::{
        io::AsyncWriteExt,
        time::{Instant, sleep},
    };
    for deadline in [false, true] {
        for case in ["unary", "generated", "message", "half-close"] {
            // Invoke and an empty request fit, followed by one byte of CloseSend.
            let (io, mut peer) = tokio::io::duplex(UNARY_RPC.len() + 4 + 4 + 1);
            let mut config = ConnectionOptions::default();
            config.soft_cancel = true;
            config.soft_cancel_grace = Duration::from_secs(1);
            let client = Client::attach(io, config).unwrap();
            let mut options = CallOptions::default();
            let cancel = options.cancellation.clone();
            let delay = Duration::from_millis(10);
            if deadline {
                options.deadline = Some(Instant::now() + delay);
            }
            let call = async {
                match case {
                    "generated" => EchoClient::new(&client)
                        .with_options(options)
                        .unary(&Payload::default())
                        .await
                        .map(drop),
                    "unary" => client
                        .unary(UNARY_RPC, options, Default::default())
                        .await
                        .map(drop),
                    _ => {
                        let mut stream = client.open(UNARY_RPC, options).await.unwrap();
                        stream.send(Default::default()).await.unwrap();
                        let _ = stream.close_send().await;
                        assert!(matches!(
                            stream.recv().await,
                            Err(Error::Cancelled | Error::Deadline)
                        ));
                        stream.finish().await
                    }
                }
            };
            let (result, ()) = tokio::join!(call, async {
                sleep(delay).await;
                if !deadline {
                    cancel.cancel();
                }
                sleep(delay).await;
                let kind = if case == "half-close" {
                    Kind::CloseSend
                } else {
                    Kind::Message
                };
                peer.write_all(&[(kind.number() << 1) | 1, 1, 1, 0])
                    .await
                    .unwrap();
                sleep(delay).await;
                let mut wire = vec![0; UNARY_RPC.len() + 16];
                tokio::time::timeout(Duration::from_secs(2), peer.read_exact(&mut wire))
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    parse_frame(&wire[wire.len() - 4..], 128)
                        .unwrap()
                        .unwrap()
                        .0
                        .kind,
                    Kind::Cancel
                );
            });
            assert!(
                matches!(
                    (deadline, result),
                    (true, Err(Error::Deadline)) | (false, Err(Error::Cancelled))
                ),
                "{case}"
            );
            assert!(client.is_idle());
        }
    }
}

#[tokio::test(start_paused = true)]
async fn generated_cancellation_distinguishes_queued_and_admitted_calls() {
    tokio::time::timeout(Duration::from_secs(3), queued_and_admitted())
        .await
        .expect("queued_and_admitted stalled");
}

async fn queued_and_admitted() {
    let (io, mut peer) = tokio::io::duplex(128);
    let mut config = ConnectionOptions::default();
    config.soft_cancel = true;
    let client = Client::attach(io, config).unwrap();
    let options = CallOptions::default();
    let cancel = options.cancellation.clone();
    let echo = EchoClient::new(&client).with_options(options);
    let input = Payload::default();
    let mut call = std::pin::pin!(echo.unary(&input));
    std::future::poll_fn(|cx| {
        assert!(call.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    // Leave the Invoke acknowledgement uncollected until cancellation.
    peer.read_exact(&mut [0; UNARY_RPC.len() + 12])
        .await
        .unwrap();
    let mut queued = CallOptions::default();
    queued.deadline = Some(tokio::time::Instant::now() + Duration::from_millis(10));
    assert!(matches!(
        EchoClient::new(&client)
            .with_options(queued)
            .unary(&input)
            .await,
        Err(Error::Deadline)
    ));
    cancel.cancel();
    assert!(matches!(call.await, Err(Error::Cancelled)));
    assert!(client.is_idle());
    let mut wire = [0; 4];
    peer.read_exact(&mut wire).await.unwrap();
    assert_eq!(
        parse_frame(&wire, 128).unwrap().unwrap().0.kind,
        Kind::Cancel
    );
}

#[tokio::test]
async fn generated_cancellation_at_call_start_prevents_invoke() {
    tokio::time::timeout(Duration::from_secs(3), cancel_at_start())
        .await
        .expect("cancel_at_start stalled");
}

async fn cancel_at_start() {
    #[derive(Debug)]
    struct CancelAtStart(Cancellation);
    impl drpc::observe::Observer for CancelAtStart {
        fn event(&self, event: &drpc::observe::Event<'_>) {
            if matches!(event, drpc::observe::Event::CallStarted { .. }) {
                self.0.cancel();
            }
        }
    }
    let (io, mut peer) = tokio::io::duplex(128);
    let options = CallOptions::default();
    let mut config = ConnectionOptions::default();
    config.soft_cancel = true;
    config.observer = Some(std::sync::Arc::new(CancelAtStart(
        options.cancellation.clone(),
    )));
    let client = Client::attach(io, config).unwrap();
    assert!(matches!(
        EchoClient::new(&client)
            .with_options(options)
            .unary(&Payload::default())
            .await,
        Err(Error::Cancelled)
    ));
    assert!(client.is_closed());
    assert_eq!(peer.read(&mut [0; 1]).await.unwrap(), 0);
}

#[tokio::test(start_paused = true)]
async fn stalled_invoke_reports_deadline_through_shutdown() {
    use drpc::observe::{CancelOutcome, Event, Observer};
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    #[derive(Debug, Default)]
    struct Observed(AtomicBool);
    impl Observer for Observed {
        fn event(&self, event: &Event<'_>) {
            if matches!(
                event,
                Event::SoftCancelled {
                    outcome: CancelOutcome::BeforeInvoke,
                    ..
                }
            ) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
    }

    tokio::time::timeout(Duration::from_secs(2), async {
        let before = Arc::new(Observed::default());
        let (io, _peer) = tokio::io::duplex(1);
        let mut policy = ConnectionOptions::default();
        policy.soft_cancel = true;
        policy.observer = Some(before.clone());
        let client = Client::attach(io, policy).unwrap();
        let mut options = CallOptions::default();
        options.deadline = Some(tokio::time::Instant::now() + Duration::from_millis(100));
        assert!(matches!(
            client.open("/wait", options).await,
            Err(Error::Deadline)
        ));
        assert!(matches!(client.wait_idle().await, Err(Error::Deadline)));
        assert!(before.0.load(Ordering::SeqCst));
        assert!(matches!(client.shutdown().await, Err(Error::Deadline)));
    })
    .await
    .expect("stalled Invoke did not terminate");
}
