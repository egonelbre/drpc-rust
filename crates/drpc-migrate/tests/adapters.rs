//! Prefix probing and replay under partial reads and writes.

use drpc_migrate::{DRPC_HEADER, Header, Probe};
use std::{
    io,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};
use tokio::io::{AsyncReadExt, AsyncWrite, AsyncWriteExt};

#[tokio::test(start_paused = true)]
async fn header_progress_survives_dropped_write_without_copying_old_payload() {
    tokio::time::timeout(Duration::from_secs(1), async {
        let (io, mut peer) = tokio::io::duplex(2);
        let mut io = Header::drpc(io);
        io.flush().await.unwrap();
        let mut byte = [0];
        assert!(
            tokio::time::timeout(Duration::from_millis(1), peer.read(&mut byte))
                .await
                .is_err()
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(1), io.write_all(b"abandoned"))
                .await
                .is_err()
        );
        let mut first = [0; 2];
        peer.read_exact(&mut first).await.unwrap();
        assert_eq!(&first, b"DR");
        let writer = async {
            io.write_all(b"ok").await.unwrap();
            io.shutdown().await.unwrap();
        };
        let reader = async {
            let mut rest = Vec::new();
            peer.read_to_end(&mut rest).await.unwrap();
            rest
        };
        let ((), rest) = tokio::join!(writer, reader);
        assert_eq!(rest, b"PC!!!1ok");
    })
    .await
    .expect("partial header stalled");
}

#[tokio::test(start_paused = true)]
async fn probing_resumes_after_drop_and_matching_header_can_be_stripped() {
    let (io, mut peer) = tokio::io::duplex(32);
    let mut probe = Probe::<_, 8>::new(io);
    peer.write_all(b"DR").await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(1), probe.read_prefix())
            .await
            .is_err()
    );
    peer.write_all(b"PC!!!1payload").await.unwrap();
    assert_eq!(probe.read_prefix().await.unwrap(), DRPC_HEADER);
    assert_eq!(probe.read_prefix().await.unwrap(), DRPC_HEADER);
    let mut io = probe.into_inner();
    let mut payload = [0; 7];
    io.read_exact(&mut payload).await.unwrap();
    assert_eq!(&payload, b"payload");
}

#[tokio::test]
async fn unmatched_prefix_replays_once_including_empty_reads_and_eof() {
    let (io, mut peer) = tokio::io::duplex(32);
    peer.write_all(b"GET / HTTP/1.1").await.unwrap();
    peer.shutdown().await.unwrap();
    let mut probe = Probe::<_, 8>::new(io);
    assert_ne!(probe.read_prefix().await.unwrap(), DRPC_HEADER);
    let mut replay = probe.into_replay();
    assert_eq!(replay.read(&mut []).await.unwrap(), 0);
    let mut output = Vec::new();
    let mut byte = [0];
    while replay.read(&mut byte).await.unwrap() != 0 {
        output.push(byte[0]);
    }
    assert_eq!(output, b"GET / HTTP/1.1");
    assert_eq!(replay.read(&mut byte).await.unwrap(), 0);
}

#[tokio::test]
async fn partial_eof_can_be_replayed_and_zero_length_probe_reads_nothing() {
    let (io, mut peer) = tokio::io::duplex(16);
    peer.write_all(b"DRP").await.unwrap();
    peer.shutdown().await.unwrap();
    let mut probe = Probe::<_, 8>::new(io);
    assert_eq!(
        probe.read_prefix().await.unwrap_err().kind(),
        io::ErrorKind::UnexpectedEof
    );
    let mut replay = probe.into_replay();
    let mut bytes = Vec::new();
    replay.read_to_end(&mut bytes).await.unwrap();
    assert_eq!(bytes, b"DRP");
    let mut probe = Probe::<_, 0>::new(b"abc".as_slice());
    assert_eq!(probe.read_prefix().await.unwrap(), &[]);
    let mut replay = probe.into_replay();
    let mut bytes = Vec::new();
    replay.read_to_end(&mut bytes).await.unwrap();
    assert_eq!(bytes, b"abc");
}

struct FailWrite {
    calls: usize,
    zero: bool,
}
impl AsyncWrite for FailWrite {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _data: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.calls += 1;
        Poll::Ready(if self.zero {
            Ok(0)
        } else {
            Err(io::ErrorKind::BrokenPipe.into())
        })
    }
    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}
#[tokio::test]
async fn header_failures_are_sticky_and_zero_progress_is_an_error() {
    for (zero, kind) in [
        (true, io::ErrorKind::WriteZero),
        (false, io::ErrorKind::BrokenPipe),
    ] {
        let mut header = Header::drpc(FailWrite { calls: 0, zero });
        assert_eq!(header.write(b"a").await.unwrap_err().kind(), kind);
        assert_eq!(header.write(b"b").await.unwrap_err().kind(), kind);
        assert_eq!(header.into_inner().calls, 1);
    }
}

#[tokio::test]
async fn empty_first_write_starts_header_and_later_writes_do_not_repeat_it() {
    let mut output = Vec::new();
    let mut header = Header::drpc(&mut output);
    assert_eq!(header.write(b"").await.unwrap(), 0);
    header.write_all(b"one").await.unwrap();
    header.write_all(b"two").await.unwrap();
    assert_eq!(output, b"DRPC!!!1onetwo");
}

struct OneByte<T>(T);
impl<T: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for OneByte<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if out.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let mut byte = [0];
        let mut buf = tokio::io::ReadBuf::new(&mut byte);
        match Pin::new(&mut self.0).poll_read(cx, &mut buf) {
            Poll::Ready(Ok(())) => {
                out.put_slice(buf.filled());
                Poll::Ready(Ok(()))
            }
            other => other,
        }
    }
}
impl<T: AsyncWrite + Unpin> AsyncWrite for OneByte<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, &data[..data.len().min(1)])
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

#[tokio::test]
async fn long_one_byte_prefix_progress_wakes_across_poll_budgets() {
    const LONG: [u8; 129] = [b'x'; 129];
    tokio::time::timeout(Duration::from_secs(1), async {
        let mut header = Header::new(OneByte(Vec::new()), bytes::Bytes::from_static(&LONG));
        header.write_all(b"z").await.unwrap();
        let written = header.into_inner().0;
        assert_eq!(&written[..129], &LONG);
        assert_eq!(written[129], b'z');
        let mut probe = Probe::<_, 129>::new(OneByte(LONG.as_slice()));
        assert_eq!(probe.read_prefix().await.unwrap(), &LONG);
    })
    .await
    .expect("prefix poll budget failed to wake for continuation");
}

struct Interrupted {
    retries: usize,
    bytes: Vec<u8>,
}
impl Interrupted {
    fn step(&mut self) -> io::Result<()> {
        if !self.bytes.is_empty() && self.retries > 0 {
            self.retries -= 1;
            return Err(io::ErrorKind::Interrupted.into());
        }
        Ok(())
    }
}
impl AsyncWrite for Interrupted {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.step()?;
        self.bytes.push(data[0]);
        Poll::Ready(Ok(1))
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}
impl tokio::io::AsyncRead for Interrupted {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.step()?;
        let i = self.bytes.len();
        self.bytes.push(DRPC_HEADER[i]);
        buf.put_slice(&DRPC_HEADER[i..i + 1]);
        Poll::Ready(Ok(()))
    }
}

#[tokio::test]
async fn interrupted_header_resumes_and_yields_after_repeated_interruptions() {
    for retries in [1, 128] {
        let mut header = Header::drpc(Interrupted {
            retries,
            bytes: Vec::new(),
        });
        let result = Pin::new(&mut header)
            .poll_write(&mut Context::from_waker(std::task::Waker::noop()), b"x");
        if retries > 1 {
            assert!(result.is_pending());
            assert_eq!(header.write(b"x").await.unwrap(), 1);
        } else {
            assert!(matches!(result, Poll::Ready(Ok(1))));
        }
        assert_eq!(header.into_inner().bytes, b"DRPC!!!1x");
    }
}
#[tokio::test]
async fn interrupted_probe_can_still_reach_its_route() {
    let (router, _default) = drpc_migrate::Router::new(Default::default()).unwrap();
    let route = router.register(*DRPC_HEADER).unwrap();
    router
        .dispatch(Interrupted {
            retries: 128,
            bytes: Vec::new(),
        })
        .await
        .unwrap();
    assert_eq!(route.accept().await.unwrap().get_ref().bytes, DRPC_HEADER);
}
#[tokio::test]
async fn migration_wrappers_forward_vectored_writes() {
    let mut output = Vec::new();
    let mut header = Header::drpc(&mut output);
    assert!(header.is_write_vectored());
    let mut replay = Probe::<_, 8>::new(&mut header).into_replay();
    assert!(replay.is_write_vectored());
    let payload = [io::IoSlice::new(b"frame"), io::IoSlice::new(b"data")];
    assert_eq!(replay.write_vectored(&payload).await.unwrap(), 9);
    assert_eq!(output, b"DRPC!!!1framedata");
}
