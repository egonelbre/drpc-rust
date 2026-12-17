//! HTTP streaming messages, cancellation and trailers.

use bytes::{Buf, Bytes};
use drpc_http::{
    body::Body,
    service::{Mux, RpcError},
};
use http_body::Body as _;
use std::{
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

fn request(content_type: &str) -> http::Request<String> {
    let body = if content_type.contains("-text") {
        "AAAAAAA="
    } else if content_type.contains("grpc-web") {
        "\0\0\0\0\0"
    } else {
        ""
    };
    http::Request::builder()
        .uri("/stream")
        .header("content-type", content_type)
        .body(body.to_owned())
        .unwrap()
}
async fn next(body: &mut Body) -> Option<Vec<u8>> {
    std::future::poll_fn(|cx| Pin::new(&mut *body).poll_frame(cx))
        .await
        .map(|frame| {
            let mut data = frame.unwrap().into_data().unwrap();
            let mut out = Vec::new();
            while data.has_remaining() {
                out.extend_from_slice(data.chunk());
                let n = data.chunk().len();
                data.advance(n);
            }
            out
        })
}
struct Dropped(Arc<AtomicUsize>);
impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn unary_and_streaming_agree_on_the_four_mib_boundary() {
    let payload = Bytes::from(vec![1; 4 << 20]);
    let mut mux = Mux::new();
    mux.register("/unary", {
        let payload = payload.clone();
        move |_, _, _| std::future::ready(Ok(payload.clone()))
    })
    .unwrap();
    mux.register_stream("/stream", move |_, _, _, mut sender| {
        let payload = payload.clone();
        async move { sender.send(payload).await }
    })
    .unwrap();
    for path in ["/unary", "/stream"] {
        let mut twirp = request("application/proto");
        *twirp.uri_mut() = path.parse().unwrap();
        let response = mux.handle(twirp).await.unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(response.body().size_hint().exact(), Some(4 << 20));

        let mut grpc = request("application/grpc-web+proto");
        *grpc.uri_mut() = path.parse().unwrap();
        let mut body = mux.handle(grpc).await.unwrap().into_body();
        let trailer = next(&mut body).await.unwrap();
        assert_eq!(trailer[0], 128);
        assert!(trailer.ends_with(b"grpc-message: message too large\r\n"));
    }
}

#[tokio::test]
async fn bounded_stream_advances_with_body_polling_and_drop_releases_handler() {
    let sent = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicUsize::new(0));
    let token = Arc::new(Mutex::new(None));
    let mut mux = Mux::new();
    mux.register_stream("/stream", {
        let (sent, dropped, token) = (sent.clone(), dropped.clone(), token.clone());
        move |ctx, _, _, mut sender| {
            *token.lock().unwrap() = Some(ctx.cancellation);
            let (sent, guard) = (sent.clone(), Dropped(dropped.clone()));
            async move {
                let _guard = guard;
                for _ in 0..100 {
                    sender.send(Bytes::from_static(b"message")).await?;
                    sent.fetch_add(1, Ordering::SeqCst);
                }
                Ok(())
            }
        }
    })
    .unwrap();
    let mut body = mux
        .handle(request("application/grpc-web+proto"))
        .await
        .unwrap()
        .into_body();
    assert_eq!(sent.load(Ordering::SeqCst), 0);
    assert_eq!(body.size_hint().exact(), None);
    for n in 1..=3 {
        assert_eq!(&next(&mut body).await.unwrap()[5..], b"message");
        assert_eq!(sent.load(Ordering::SeqCst), n);
    }
    drop(body);
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
    assert!(token.lock().unwrap().as_ref().unwrap().is_cancelled());
    let unpolled = mux
        .handle(request("application/grpc-web+proto"))
        .await
        .unwrap()
        .into_body();
    assert!(!token.lock().unwrap().as_ref().unwrap().is_cancelled());
    drop(unpolled);
    assert_eq!(dropped.load(Ordering::SeqCst), 2);
    assert_eq!(sent.load(Ordering::SeqCst), 3);
    assert!(token.lock().unwrap().as_ref().unwrap().is_cancelled());
}

#[tokio::test]
async fn queued_data_precedes_error_trailer_and_completion_cancels_context() {
    let token = Arc::new(Mutex::new(None));
    let mut mux = Mux::new();
    mux.register_stream("/stream", {
        let token = token.clone();
        move |ctx, _, _, mut sender| {
            *token.lock().unwrap() = Some(ctx.cancellation);
            async move {
                sender.send(Bytes::from_static(b"last")).await?;
                Err(RpcError::new(7, "failure"))
            }
        }
    })
    .unwrap();
    let mut body = mux
        .handle(request("application/grpc-web+proto"))
        .await
        .unwrap()
        .into_body();
    assert_eq!(&next(&mut body).await.unwrap()[5..], b"last");
    assert!(token.lock().unwrap().as_ref().unwrap().is_cancelled());
    let trailer = next(&mut body).await.unwrap();
    assert_eq!(trailer[0], 128);
    assert_eq!(
        &trailer[5..],
        b"grpc-status: 7\r\ngrpc-code: drpcerr(7)\r\ngrpc-message: failure\r\n"
    );
    assert!(next(&mut body).await.is_none());
    assert!(body.is_end_stream());
    assert_eq!(body.size_hint().exact(), Some(0));
    assert!(next(&mut body).await.is_none());
}

#[tokio::test]
async fn twirp_buffers_only_one_send_and_discards_it_on_later_error() {
    for count in 0..=2 {
        let mut mux = Mux::new();
        mux.register_stream("/stream", move |_, _, _, mut sender| async move {
            for _ in 0..count {
                sender.send(Bytes::from_static(b"message")).await?;
            }
            Ok(())
        })
        .unwrap();
        let response = mux.handle(request("application/proto")).await.unwrap();
        assert_eq!(response.status(), if count == 2 { 500 } else { 200 });
        let mut body = response.into_body();
        let bytes = next(&mut body).await.unwrap();
        match count {
            0 => assert!(bytes.is_empty()),
            1 => assert_eq!(bytes, b"message"),
            _ => assert_eq!(
                bytes,
                b"{\n    \"code\": \"unknown\",\n    \"msg\": \"EOF\"\n}"
            ),
        }
        assert!(next(&mut body).await.is_none());
    }
}

#[tokio::test]
async fn stream_panic_cancels_and_poisoned_body_cannot_repoll_handler() {
    let dropped = Arc::new(AtomicUsize::new(0));
    let token = Arc::new(Mutex::new(None));
    let mut mux = Mux::new();
    mux.register_stream("/stream", {
        let (dropped, token) = (dropped.clone(), token.clone());
        move |ctx, _, _, _sender| {
            *token.lock().unwrap() = Some(ctx.cancellation);
            let guard = Dropped(dropped.clone());
            async move {
                let _guard = guard;
                panic!("stream handler panic");
            }
        }
    })
    .unwrap();
    let mut body = mux
        .handle(request("application/grpc-web+proto"))
        .await
        .unwrap()
        .into_body();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        let _ = Pin::new(&mut body).poll_frame(&mut cx);
    }));
    assert!(result.is_err());
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
    assert!(token.lock().unwrap().as_ref().unwrap().is_cancelled());
    assert!(body.is_end_stream());
    assert!(next(&mut body).await.is_none());
}

#[tokio::test]
async fn cancelled_pending_send_never_enters_the_queue() {
    let mut mux = Mux::new();
    mux.register_stream("/stream", |_, _, _, mut sender| async move {
        sender.send(Bytes::from_static(b"first")).await?;
        tokio::select! {
            biased;
            result = sender.send(Bytes::from_static(b"discard")) => panic!("full queue accepted cancelled send: {result:?}"),
            _ = std::future::ready(()) => {},
        }
        sender.send(Bytes::from_static(b"last")).await
    }).unwrap();
    let mut body = mux
        .handle(request("application/grpc-web+proto"))
        .await
        .unwrap()
        .into_body();
    assert_eq!(&next(&mut body).await.unwrap()[5..], b"first");
    assert_eq!(&next(&mut body).await.unwrap()[5..], b"last");
    assert_eq!(next(&mut body).await.unwrap()[0], 128);
    assert!(next(&mut body).await.is_none());
}

#[tokio::test]
async fn handler_completion_closes_a_sender_retained_outside_the_future() {
    let mut mux = Mux::new();
    let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
    mux.register_stream("/stream", move |_, _, _, output| {
        let sender = sender.clone();
        async move {
            sender.send(output).await.unwrap();
            tokio::task::yield_now().await;
            Ok(())
        }
    })
    .unwrap();
    let mut body = mux
        .handle(request("application/grpc-web+proto"))
        .await
        .unwrap()
        .into_body();
    assert_eq!(&next(&mut body).await.unwrap()[5..], b"grpc-status: 0\r\n");
    let mut late = receiver.recv().await.unwrap();
    assert!(late.send(Bytes::from_static(b"late")).await.is_err());
    assert!(next(&mut body).await.is_none());
}

#[tokio::test]
async fn dropping_sender_before_an_independent_await_keeps_handler_wakeups() {
    let mut mux = Mux::new();
    mux.register_stream("/stream", |_, _, _, sender| async move {
        drop(sender);
        tokio::task::yield_now().await;
        Ok(())
    })
    .unwrap();
    let mut body = mux
        .handle(request("application/grpc-web+proto"))
        .await
        .unwrap()
        .into_body();
    assert_eq!(&next(&mut body).await.unwrap()[5..], b"grpc-status: 0\r\n");
    assert!(next(&mut body).await.is_none());
}

#[tokio::test]
async fn twirp_second_send_rejects_before_encoding() {
    let mut mux = Mux::new();
    mux.register_stream("/stream", |_, _, _, mut sender| async move {
        sender.send(Bytes::from_static(b"first")).await?;
        let error = sender
            .send_with(|| panic!("Twirp must check EOF before encoding"))
            .await
            .unwrap_err();
        assert_eq!(error.message, "EOF");
        Ok(())
    })
    .unwrap();
    let mut body = mux
        .handle(request("application/proto"))
        .await
        .unwrap()
        .into_body();
    assert_eq!(next(&mut body).await.unwrap(), b"first".as_slice());
    assert!(next(&mut body).await.is_none());
}

#[tokio::test]
async fn twirp_retains_the_first_encoding_failure() {
    let mut mux = Mux::new();
    mux.register_stream("/stream", |_, _, _, mut sender| async move {
        let first = sender
            .send_with(|| Err(RpcError::new(7, "encode failed")))
            .await
            .unwrap_err();
        let retry = sender
            .send_with(|| panic!("must retain Twirp encoding failure"))
            .await
            .unwrap_err();
        assert_eq!(retry.code, first.code);
        assert_eq!(retry.message, first.message);
        Err(retry)
    })
    .unwrap();
    let response = mux.handle(request("application/proto")).await.unwrap();
    assert_eq!(response.status(), 500);
    let mut body = response.into_body();
    assert!(
        std::str::from_utf8(&next(&mut body).await.unwrap())
            .unwrap()
            .contains("encode failed")
    );
}

#[tokio::test]
async fn twirp_can_retry_after_an_encoder_preflight() {
    let mut mux = Mux::new();
    mux.register_stream("/stream", |_, _, _, mut sender| async move {
        let limit = sender.response_limit();
        sender
            .send_with(|| {
                limit.check(limit.maximum() + 1)?;
                unreachable!()
            })
            .await
            .unwrap_err();
        sender.send("small".into()).await
    })
    .unwrap();
    let mut response = mux.handle(request("application/proto")).await.unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(next(response.body_mut()).await.unwrap(), b"small");
}

#[tokio::test]
async fn pending_send_outliving_handler_does_not_delay_trailers() {
    let mut mux = Mux::new();
    let (keep, mut retained) = tokio::sync::mpsc::channel(1);
    mux.register_stream("/stream", move |_, _, _, mut sender| {
        let keep = keep.clone();
        async move {
            sender.send("first".into()).await?;
            let mut pending = Box::pin(async move { sender.send("second".into()).await });
            tokio::select! {
                biased;
                result = &mut pending => panic!("unexpected send {result:?}"),
                _ = std::future::ready(()) => {}
            }
            keep.send(pending).await.unwrap();
            tokio::task::yield_now().await;
            Ok(())
        }
    })
    .unwrap();
    let mut body = mux
        .handle(request("application/grpc-web+proto"))
        .await
        .unwrap()
        .into_body();
    assert_eq!(&next(&mut body).await.unwrap()[5..], b"first");
    let pending = retained.recv().await.unwrap();
    let trailer = tokio::time::timeout(std::time::Duration::from_secs(1), next(&mut body))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&trailer[5..], b"grpc-status: 0\r\n");
    assert!(pending.await.is_err());
    assert!(next(&mut body).await.is_none());
}
