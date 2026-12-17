//! RPC interoperability with Go clients and servers.

mod support;
use bytes::Bytes;
use drpc::{CallOptions, Client, ConnectionOptions, Error, Status};
use std::{process::Stdio, time::Duration};
use support::oracle::oracle;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    process::Command,
};

// Only the first RPC uses this witness, so old-stream bytes cannot satisfy it.
struct FirstRead {
    io: TcpStream,
    ready: Option<std::sync::Arc<tokio::sync::Notify>>,
}
impl tokio::io::AsyncRead for FirstRead {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        let result = std::pin::Pin::new(&mut self.io).poll_read(cx, buf);
        if buf.filled().len() > before
            && let Some(ready) = self.ready.take()
        {
            ready.notify_one();
        }
        result
    }
}
impl tokio::io::AsyncWrite for FirstRead {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.io).poll_write(cx, buf)
    }
    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.io).poll_flush(cx)
    }
    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

#[tokio::test]
async fn rust_client_calls_go_server_and_reuses_after_soft_cancel() {
    let Some(binary) = oracle() else { return };
    let mut child = Command::new(binary)
        .arg("serve")
        .kill_on_drop(true)
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap()).lines();
    let line = tokio::time::timeout(Duration::from_secs(10), output.next_line())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let ready: serde_json::Value = serde_json::from_str(&line).unwrap();
    tokio::time::timeout(Duration::from_secs(15),async{
        let io=TcpStream::connect(ready["address"].as_str().unwrap()).await.unwrap();
        let response_started = std::sync::Arc::new(tokio::sync::Notify::new());
        let io = FirstRead { io, ready: Some(response_started.clone()) };
        let client=Client::attach(io,{ let mut options = ConnectionOptions::default(); options.soft_cancel = true; options.soft_cancel_grace = Duration::from_millis(50); options }).unwrap();
        use drpc_conformance::generated::matrix::{Payload,echo_drpc::EchoClient};
        let typed = EchoClient::new(client.clone());
        let mut options = CallOptions::default();
        options.metadata.insert(Bytes::from_static(b"return-after-first"), Bytes::from_static(b"true"));
        let input = Payload { body: b"early result".to_vec() };
        let mut upload = typed.clone().with_options(options).client_stream().await.unwrap();
        upload.send(&input).await.unwrap();
        response_started.notified().await;
        assert_eq!(upload.finish().await.unwrap(), input);
        assert_eq!(typed.unary(&input).await.unwrap(), input);
        // The Go handler sends one response, then waits for client Close.
        // Waiting for another receive or peer completion would deadlock.
        let mut options = CallOptions::default();
        options.metadata.insert(Bytes::from_static(b"wait-after-response"), Bytes::from_static(b"true"));
        let waiting = typed.clone().with_options(options);
        assert_eq!(waiting.unary(&input).await.unwrap(), input);
        let mut upload = waiting.client_stream().await.unwrap();
        upload.send(&input).await.unwrap();
        assert_eq!(upload.finish().await.unwrap(), input);
        assert_eq!(typed.unary(&input).await.unwrap(), input);
        for size in [0,5,128*1024,4*1024*1024] {
            let input=Bytes::from(vec![42;size]);
            assert_eq!(client.unary("/echo",CallOptions::default(),input.clone()).await.unwrap(),input);
        }
        let mut stream=client.open("/echo",CallOptions::default()).await.unwrap();
        for n in 0..10 {let input=Bytes::from(vec![n;100]);stream.send(input.clone()).await.unwrap();assert_eq!(stream.recv().await.unwrap().unwrap(),input);}
        stream.close_send().await.unwrap();assert!(stream.recv().await.unwrap().is_none());stream.finish().await.unwrap();
        let stream = client.open("/wait", CallOptions::default()).await.unwrap();
        assert_eq!(output.next_line().await.unwrap().as_deref(), Some("wait ready"));
        stream.cancel();
        assert!(matches!(stream.finish().await, Err(Error::Cancelled)));
        // A later Invoke would itself cancel the previous stream in Go.
        assert_eq!(output.next_line().await.unwrap().as_deref(), Some("wait cancelled"));
        assert_eq!(client.unary("/echo",CallOptions::default(),Bytes::from_static(b"reused")).await.unwrap(),"reused");
        for code in [0, 1, 12, 77, 1 << 63, u64::MAX] {
            let result = client.unary(Bytes::from(format!("/status/{code}")), CallOptions::default(), Bytes::new()).await;
            assert!(matches!(result, Err(Error::Remote(s)) if s.code == code && s.message == "remote π — 你好 🌍"));
            assert_eq!(client.unary("/echo", CallOptions::default(), Bytes::from_static(b"after status")).await.unwrap(), "after status");
        }
        assert!(matches!(client.unary("/missing-method", CallOptions::default(), Bytes::new()).await, Err(Error::Remote(s)) if s == Status::unknown_rpc(b"/missing-method")));
        assert_eq!(client.unary("/echo", CallOptions::default(), Bytes::from_static(b"after unknown method")).await.unwrap(), "after unknown method");
        let populated = drpc::metadata::Metadata::from([
            (Bytes::new(), Bytes::new()),
            (Bytes::from_static(b"alpha"), Bytes::from_static("π你好".as_bytes())),
            (Bytes::from_static(b"binary\xff"), Bytes::from_static(b"\x00\xff\x80")),
            (Bytes::from_static(b"empty"), Bytes::new()),
        ]);
        let replacement = drpc::metadata::Metadata::from([(Bytes::from_static(b"alpha"), Bytes::from_static(b"replacement"))]);
        for metadata in [Default::default(), populated, Default::default(), replacement, Default::default()] {
            let options = { let mut options = CallOptions::default(); options.metadata =  metadata.clone(); options };
            let response = client.unary("/metadata", options, Bytes::new()).await.unwrap();
            assert_eq!(drpc::metadata::decode(&response, response.len()).unwrap(), metadata);
        }
        let typed=EchoClient::new(client.clone());let input=Payload{body:b"generated".to_vec()};
        assert_eq!(typed.unary(&input).await.unwrap(),input);
        let mut download=typed.server_stream(&input).await.unwrap();let mut count=0;
        while let Some(message)=download.recv().await.unwrap(){assert_eq!(message,input);count+=1;}
        assert_eq!(count,3);download.finish().await.unwrap();
        for messages in [0, 1, 17] {
            let mut options = CallOptions::default();
            options.metadata.insert(Bytes::from_static(b"response-count"), Bytes::from(messages.to_string()));
            let counted = typed.clone().with_options(options);
            let mut download = counted.server_stream(&input).await.unwrap();
            for _ in 0..messages { assert_eq!(download.recv().await.unwrap().unwrap(), input); }
            assert!(download.recv().await.unwrap().is_none());
            download.finish().await.unwrap();
            let mut upload = typed.client_stream().await.unwrap();
            for _ in 0..messages { upload.send(&input).await.unwrap(); }
            assert_eq!(upload.finish().await.unwrap().body, input.body.repeat(messages));
            for burst in [false, true] {
                let mut bidi = typed.bidi().await.unwrap();
                if burst {
                    for _ in 0..messages { bidi.send(&input).await.unwrap(); }
                    bidi.close_send().await.unwrap();
                }
                for _ in 0..messages {
                    if !burst { bidi.send(&input).await.unwrap(); }
                    assert_eq!(bidi.recv().await.unwrap().unwrap(), input);
                }
                if !burst { bidi.close_send().await.unwrap(); }
                assert!(bidi.recv().await.unwrap().is_none());
                bidi.finish().await.unwrap();
            }
        }
        let mut options = CallOptions::default();
        options.metadata.insert(Bytes::from_static(b"pause-after-first"), Bytes::from_static(b"true"));
        let paused = typed.clone().with_options(options);
        let mut early = paused.server_stream(&input).await.unwrap();
        assert_eq!(early.recv().await.unwrap().unwrap(), input);
        // The Go handler remains active until cancellation. Drop the owned
        // generated receive stream without consuming EOF or waiting for finish.
        drop(early);
        assert_eq!(output.next_line().await.unwrap().as_deref(), Some("download cancelled"));
        assert_eq!(typed.unary(&input).await.unwrap(), input);
        // Each message fits. The encoded aggregate exceeds the cap by
        // the size of the protobuf field tag and length.
        let mut upload = typed.client_stream().await.unwrap();
        let chunk = Payload { body: vec![1; 2 << 20] };
        upload.send(&chunk).await.unwrap();
        upload.send(&chunk).await.unwrap();
        assert!(matches!(upload.finish().await, Err(Error::Remote(status))
            if status.message == "upload too large"));
        // Drain the final CloseSend before closing the TCP socket.
        let mut last = typed.server_stream(&input).await.unwrap();
        for _ in 0..3 {
            assert_eq!(last.recv().await.unwrap().unwrap(), input);
        }
        assert!(last.recv().await.unwrap().is_none());
        last.finish().await.unwrap();
        client.shutdown().await.unwrap();
        assert!(child.wait().await.unwrap().success());
    }).await.expect("Go/Rust RPC conformance timed out");
}

#[tokio::test]
async fn go_client_calls_rust_server() {
    let Some(binary) = oracle() else { return };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let mut mux = drpc::Mux::new();
    mux.register("/echo", |_, mut stream| async move {
        while let Some(bytes) = stream
            .recv()
            .await
            .map_err(|e| drpc::Status::new(0, e.to_string()))?
        {
            stream
                .send(bytes)
                .await
                .map_err(|e| drpc::Status::new(0, e.to_string()))?;
        }
        Ok(())
    })
    .unwrap();
    for code in [0, 1, 12, 77, 1 << 63, u64::MAX] {
        mux.register(
            Bytes::from(format!("/status/{code}")),
            move |_, _| async move { Err(drpc::Status::new(code, "remote π — 你好 🌍")) },
        )
        .unwrap();
    }
    mux.register("/metadata", |ctx, mut stream| async move {
        stream
            .recv()
            .await
            .map_err(|error| drpc::Status::new(0, error.to_string()))?;
        stream
            .send(
                drpc::metadata::encode(&ctx.metadata)
                    .map_err(|error| drpc::Status::new(0, error.to_string()))?,
            )
            .await
            .map_err(|error| drpc::Status::new(0, error.to_string()))
    })
    .unwrap();
    struct HandlerDrop {
        count: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        done: std::sync::Arc<tokio::sync::Notify>,
    }
    impl Drop for HandlerDrop {
        fn drop(&mut self) {
            self.count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.done.notify_one();
        }
    }
    let dropped = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let handler_done = std::sync::Arc::new(tokio::sync::Notify::new());
    let (witness, mut cancelled) = tokio::sync::mpsc::channel(1);
    mux.register("/cancel-ready", {
        let dropped = dropped.clone();
        let handler_done = handler_done.clone();
        move |ctx, mut stream| {
            let guard = HandlerDrop {
                count: dropped.clone(),
                done: handler_done.clone(),
            };
            let witness = witness.clone();
            async move {
                let _guard = guard;
                witness.send(ctx.cancellation.clone()).await.unwrap();
                stream
                    .send(Bytes::from_static(b"ready"))
                    .await
                    .map_err(|error| drpc::Status::new(0, error.to_string()))?;
                ctx.cancellation.cancelled().await;
                Ok(())
            }
        }
    })
    .unwrap();
    drpc_conformance::generated::matrix::echo_drpc::register(
        &mut mux,
        std::sync::Arc::new(drpc_conformance::fixture::EchoService),
    )
    .unwrap();
    let server = tokio::spawn(async move {
        let (io, _) = listener.accept().await.unwrap();
        drpc::serve_connection(io, std::sync::Arc::new(mux), drpc::ServerOptions::default()).await
    });
    let mut child = Command::new(binary)
        .arg("client")
        .arg(address.to_string())
        .kill_on_drop(true)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap()).lines();
    tokio::time::timeout(Duration::from_secs(15), async {
        let event = output
            .next_line()
            .await
            .unwrap()
            .expect("Go client exited before cancellation");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&event).unwrap()["cancelled"],
            true
        );
        // Go cannot close the stream or issue a newer Invoke until both
        // witnesses fire, so only its Cancel packet can satisfy this barrier.
        cancelled.recv().await.unwrap().cancelled().await;
        handler_done.notified().await;
        assert_eq!(dropped.load(std::sync::atomic::Ordering::SeqCst), 1);
        child
            .stdin
            .take()
            .unwrap()
            .write_all(b"{\"proceed\":true}\n")
            .await
            .unwrap();
        let result = output
            .next_line()
            .await
            .unwrap()
            .expect("Go client exited before reuse");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&result).unwrap()["ok"],
            true
        );
        assert!(child.wait().await.unwrap().success());
        assert!(output.next_line().await.unwrap().is_none());
    })
    .await
    .expect("Go cancellation, handler cleanup or reuse timed out");
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}
