//! Generated RPC bindings, snapshots and connection adapters.

use bytes::Bytes;
use drpc::{CallOptions, Client, ConnectionOptions, Mux, ServerOptions, serve_connection};
use drpc_conformance::generated::matrix::{Payload, echo_drpc::*};
use std::sync::Arc;

use drpc_conformance::fixture::EchoService;

#[tokio::test]
async fn generated_four_shapes_use_logical_pool_and_reuse_after_finish() {
    use std::sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    };
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        let pool = drpc_pool::Pool::new(drpc_pool::Options::default()).unwrap();
        let dials = AtomicUsize::new(0);
        let servers = Mutex::new(Vec::new());
        let logical = pool.get("echo", |_| async {
            dials.fetch_add(1, Ordering::SeqCst);
            let mut mux = Mux::new();
            register(&mut mux, Arc::new(EchoService)).unwrap();
            let (io, peer) = tokio::io::duplex(128);
            servers.lock().unwrap().push(tokio::spawn(serve_connection(
                peer,
                Arc::new(mux),
                ServerOptions::default(),
            )));
            Client::attach(io, ConnectionOptions::default())
        });
        let client = EchoClient::new(logical);
        let input = Payload {
            body: b"pooled generated".to_vec(),
        };
        assert_eq!(client.unary(&input).await.unwrap(), input);
        let mut responses = client.server_stream(&input).await.unwrap();
        for _ in 0..3 {
            assert_eq!(responses.recv().await.unwrap().unwrap(), input);
        }
        assert!(responses.recv().await.unwrap().is_none());
        responses.finish().await.unwrap();
        let mut requests = client.client_stream().await.unwrap();
        requests.send(&input).await.unwrap();
        assert_eq!(requests.finish().await.unwrap(), input);
        let stream = client.bidi().await.unwrap();
        let (mut send, mut recv) = stream.split();
        let source = input.clone();
        let sender = tokio::spawn(async move {
            send.send(&source).await.unwrap();
            send.close_send().await.unwrap();
        });
        assert_eq!(recv.recv().await.unwrap().unwrap(), input);
        assert!(recv.recv().await.unwrap().is_none());
        recv.finish().await.unwrap();
        sender.await.unwrap();
        assert_eq!(client.clone().unary(&input).await.unwrap(), input);
        assert_eq!(dials.load(Ordering::SeqCst), 1);
        pool.close();
        for server in servers.into_inner().unwrap() {
            let _ = server.await.unwrap();
        }
    })
    .await
    .expect("generated pooled streams failed to return connection");
}

#[tokio::test]
async fn generated_client_reuses_connection_through_pool_leases() {
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        let pool = drpc_pool::Pool::new(drpc_pool::Options::default()).unwrap();
        let mut mux = Mux::new();
        register(&mut mux, Arc::new(EchoService)).unwrap();
        let (io, peer) = tokio::io::duplex(128);
        let server = tokio::spawn(serve_connection(
            peer,
            Arc::new(mux),
            ServerOptions::default(),
        ));
        let lease = pool
            .acquire("echo", |_| async {
                Client::attach(io, ConnectionOptions::default())
            })
            .await
            .unwrap();
        let input = Payload {
            body: b"leased".to_vec(),
        };
        {
            let client = EchoClient::new(lease.client());
            assert_eq!(client.clone().unary(&input).await.unwrap(), input);
        }
        lease.release().await.unwrap();
        let lease = pool
            .acquire("echo", |_| async {
                panic!("generated unary did not return its connection")
            })
            .await
            .unwrap();
        {
            let client = EchoClient::new(lease.client());
            let mut stream = client.server_stream(&input).await.unwrap();
            for _ in 0..3 {
                assert_eq!(stream.recv().await.unwrap().unwrap(), input);
            }
            assert!(stream.recv().await.unwrap().is_none());
            stream.finish().await.unwrap();
        }
        lease.release().await.unwrap();
        assert!(pool.take(&"echo").is_some());
        let _ = server.await.unwrap();
    })
    .await
    .expect("generated lease lifecycle stalled");
}

#[tokio::test]
async fn generated_four_shapes_and_unimplemented_default() {
    let mut mux = Mux::new();
    register(&mut mux, Arc::new(EchoService)).unwrap();
    let (a, b) = tokio::io::duplex(17);
    let server = tokio::spawn(serve_connection(b, Arc::new(mux), ServerOptions::default()));
    let conn = Client::attach(a, ConnectionOptions::default()).unwrap();
    let client = EchoClient::new(conn.clone());
    let input = Payload {
        body: b"hello".to_vec(),
    };
    assert_eq!(client.unary(&input).await.unwrap(), input);
    let mut stream = client.server_stream(&input).await.unwrap();
    let mut count = 0;
    while let Some(message) = stream.recv().await.unwrap() {
        assert_eq!(message, input);
        count += 1;
    }
    assert_eq!(count, 3);
    stream.finish().await.unwrap();
    let mut stream = client.client_stream().await.unwrap();
    stream.send(&input).await.unwrap();
    stream.send(&input).await.unwrap();
    assert_eq!(stream.finish().await.unwrap().body, b"hellohello");
    let stream = client.bidi().await.unwrap();
    let (mut send, mut recv) = stream.split();
    let source = input.clone();
    let sender = tokio::spawn(async move {
        for _ in 0..10 {
            send.send(&source).await.unwrap();
        }
        send.close_send().await.unwrap();
    });
    let mut count = 0;
    while let Some(message) = recv.recv().await.unwrap() {
        assert_eq!(message, input);
        count += 1;
    }
    sender.await.unwrap();
    assert_eq!(count, 10);
    recv.finish().await.unwrap();
    assert!(matches!(client.r#type(&input).await,Err(drpc::Error::Remote(s)) if s.code==12));
    assert!(
        conn.unary("/missing", CallOptions::default(), Bytes::new())
            .await
            .is_err()
    );
    conn.shutdown().await.unwrap();
    server.await.unwrap().unwrap();
}

#[test]
fn generated_api_matches_formatted_snapshots() {
    use std::{
        io::Write,
        process::{Command, Stdio},
    };
    for (source, expected) in [
        (
            include_str!(concat!(env!("OUT_DIR"), "/matrix.rs")),
            include_str!("../snapshots/matrix.rs"),
        ),
        (
            include_str!(concat!(env!("OUT_DIR"), "/r#match.rs")),
            include_str!("../snapshots/match.rs"),
        ),
        (
            include_str!(concat!(env!("OUT_DIR"), "/http/matrix.rs")),
            include_str!("../snapshots/http-matrix.rs"),
        ),
        (
            include_str!(concat!(env!("OUT_DIR"), "/http/r#match.rs")),
            include_str!("../snapshots/http-match.rs"),
        ),
    ] {
        let mut formatter = Command::new("rustfmt")
            .args(["--edition", "2024", "--emit", "stdout"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        formatter
            .stdin
            .take()
            .unwrap()
            .write_all(source.as_bytes())
            .unwrap();
        let output = formatter.wait_with_output().unwrap();
        assert!(output.status.success());
        assert_eq!(String::from_utf8(output.stdout).unwrap(), expected);
    }
}

#[tokio::test]
async fn keyword_service_preserves_its_escaped_public_names() {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
    use drpc_conformance::generated::collisions::{Payload, self_drpc};
    struct Service;
    impl self_drpc::Self_ for Service {}
    let mut mux = drpc::Mux::new();
    self_drpc::register(&mut mux, std::sync::Arc::new(Service)).unwrap();
    let (io, peer) = tokio::io::duplex(64);
    let server = tokio::spawn(drpc::serve_connection(
        peer,
        std::sync::Arc::new(mux),
        ServerOptions::default(),
    ));
    let conn = drpc::Client::attach(io, ConnectionOptions::default()).unwrap();
    let client = self_drpc::Self_Client::new(conn.clone());
    assert!(
        matches!(client.unary(&Payload::default()).await, Err(drpc::Error::Remote(status)) if status.code == 12)
    );
    conn.shutdown().await.unwrap();
    server.await.unwrap().unwrap();
    }).await.expect("keyword service call or shutdown hung");
}

#[tokio::test]
async fn client_helpers_and_edition_keywords_do_not_hide_rpcs() {
    use drpc_conformance::generated::collisions::{Payload, prelude_drpc};
    struct Service;
    impl prelude_drpc::Prelude for Service {
        async fn clone_rpc(&self, _: drpc::Ctx, input: Payload) -> Result<Payload, drpc::Status> {
            Ok(input)
        }
        async fn r#gen(&self, _: drpc::Ctx, input: Payload) -> Result<Payload, drpc::Status> {
            Ok(input)
        }
    }
    let mut mux = drpc::Mux::new();
    prelude_drpc::register(&mut mux, std::sync::Arc::new(Service)).unwrap();
    let (io, peer) = tokio::io::duplex(64);
    let server = tokio::spawn(drpc::serve_connection(
        peer,
        std::sync::Arc::new(mux),
        ServerOptions::default(),
    ));
    let conn = drpc::Client::attach(io, ConnectionOptions::default()).unwrap();
    let client = prelude_drpc::PreludeClient::new(conn.clone()).clone();
    let message = Payload {
        body: b"echo".to_vec(),
    };
    assert_eq!(client.clone_rpc(&message).await.unwrap(), message);
    assert_eq!(client.r#gen(&message).await.unwrap(), message);
    assert_eq!(prelude_drpc::CLONE_RPC_RPC, "/collisions.Prelude/Clone");
    assert_eq!(prelude_drpc::GEN_RPC, "/collisions.Prelude/Gen");
    conn.shutdown().await.unwrap();
    server.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn cancelled_upload_finish_waits_for_cancel_and_pool_return() {
    use std::time::Duration;
    use tokio::io::AsyncReadExt;
    use tokio::time::timeout;

    // Exactly enough space for Invoke and CloseSend. Cancel must wait
    // for the peer to read before the connection can return to the pool.
    let size = CLIENT_STREAM_RPC.len() + 8;
    let (io, mut peer) = tokio::io::duplex(size);
    let mut options = ConnectionOptions::default();
    options.soft_cancel = true;
    let pool = drpc_pool::Pool::new(drpc_pool::Options::default()).unwrap();
    pool.put(1, Client::attach(io, options).unwrap());
    let client = pool.get(1, |_| async { panic!("unexpected dial") });
    let options = CallOptions::default();
    let cancel = options.cancellation.clone();
    let upload = EchoClient::new(client)
        .with_options(options)
        .client_stream()
        .await
        .unwrap();
    let mut finish = std::pin::pin!(upload.finish());
    let tick = Duration::from_millis(1);
    assert!(timeout(tick, &mut finish).await.is_err());
    cancel.cancel();
    assert!(timeout(tick, &mut finish).await.is_err());
    assert!(pool.take(&1).is_none());
    peer.read_exact(&mut vec![0; size]).await.unwrap();
    assert!(matches!(
        timeout(tick, finish).await.unwrap(),
        Err(drpc::Error::Cancelled)
    ));
    let returned = pool.take(&1).expect("finish returned before pool return");
    assert!(returned.is_idle());
    returned.shutdown().await.unwrap();
}

#[tokio::test]
async fn dropping_generated_upload_finish_cancels_before_connection_reuse() {
    use std::time::Duration;
    struct WaitForCancel(tokio::sync::mpsc::Sender<drpc::Cancellation>);
    impl Echo for WaitForCancel {
        async fn unary(&self, _: drpc::Ctx, input: Payload) -> Result<Payload, drpc::Status> {
            Ok(input)
        }
        async fn client_stream(
            &self,
            ctx: drpc::Ctx,
            mut input: ClientStreamServerRecv,
        ) -> Result<Payload, drpc::Status> {
            let mut count = 0;
            while let Some(message) = input.recv().await? {
                assert_eq!(message.body, b"accepted request");
                count += 1;
            }
            assert_eq!(count, 1);
            // EOF proves finish accepted CloseSend. Do not complete normally;
            // cancellation must reach the handler before any newer Invoke.
            self.0.send(ctx.cancellation.clone()).await.unwrap();
            ctx.cancellation.cancelled().await;
            Err(drpc::Status::new(0, "cancelled upload"))
        }
    }
    tokio::time::timeout(Duration::from_secs(2), async {
        let (ready, mut reached_eof) = tokio::sync::mpsc::channel(1);
        let mut mux = Mux::new();
        register(&mut mux, Arc::new(WaitForCancel(ready))).unwrap();
        let (io, peer) = tokio::io::duplex(128);
        let server = tokio::spawn(serve_connection(
            peer,
            Arc::new(mux),
            ServerOptions::default(),
        ));
        let connection = Client::attach(io, {
            let mut options = ConnectionOptions::default();
            options.soft_cancel = true;
            options
        })
        .unwrap();
        let client = EchoClient::new(connection.clone());
        let input = Payload {
            body: b"accepted request".to_vec(),
        };
        let mut upload = client.client_stream().await.unwrap();
        upload.send(&input).await.unwrap();
        let mut finish = Box::pin(upload.finish());
        let cancellation = tokio::select! {
            result = &mut finish => panic!("upload completed before cancellation: {result:?}"),
            token = reached_eof.recv() => token.expect("handler failed before EOF"),
        };
        assert!(
            tokio::time::timeout(Duration::from_millis(1), finish)
                .await
                .is_err()
        );
        cancellation.cancelled().await;
        assert!(!connection.is_closed());
        assert_eq!(client.unary(&input).await.unwrap(), input);
        connection.shutdown().await.unwrap();
        server.await.unwrap().unwrap();
    })
    .await
    .expect("dropped generated finish leaked the call or transport");
}

#[tokio::test(start_paused = true)]
async fn dropping_generated_download_setup_finishes_frame_then_cancels() {
    use drpc::wire::{Id, Kind, Limits, Reader, parse_frame};
    use prost::Message;
    use std::time::Duration;
    use tokio::io::AsyncReadExt;
    tokio::time::timeout(Duration::from_secs(2), async {
        // A one-byte transport stops the initial request inside its first frame
        // once the peer stops reading. No timing assumption chooses the byte.
        let (io, mut peer) = tokio::io::duplex(1);
        let connection = Client::attach(io, {
            let mut options = ConnectionOptions::default();
            options.split_size = 8;
            options.soft_cancel = true;
            options.soft_cancel_grace = Duration::from_secs(1);
            options
        })
        .unwrap();
        let client = EchoClient::new(connection.clone());
        let input = Payload {
            body: vec![42; 128],
        };
        let encoded = input.encode_to_vec();
        let mut setup = Box::pin(client.server_stream(&input));
        let first = tokio::select! {
            _ = &mut setup => panic!("setup completed while the request was blocked"),
            first = async {
                let mut reader = Reader::new(Limits::default()).unwrap();
                loop {
                    if let Some(invoke) = reader.next_packet().unwrap() {
                        assert_eq!(invoke.kind, Kind::Invoke);
                        assert_eq!(invoke.data, SERVER_STREAM_RPC);
                        break;
                    }
                    reader.feed(&[peer.read_u8().await.unwrap()]).unwrap();
                }
                peer.read_u8().await.unwrap()
            } => first,
        };
        assert!(
            tokio::time::timeout(Duration::from_millis(1), setup)
                .await
                .is_err()
        );
        // The accepted frame completes, but the rest of the request must not.
        let mut bytes = vec![first];
        loop {
            if let Some((frame, consumed)) = parse_frame(&bytes, 8).unwrap() {
                assert_eq!(consumed, bytes.len());
                assert_eq!(
                    frame.id,
                    Id {
                        stream: 1,
                        message: 2
                    }
                );
                assert_eq!(frame.kind, Kind::Message);
                assert!(!frame.done);
                assert!(!frame.control);
                assert_eq!(frame.data, &encoded[..8]);
                break;
            }
            bytes.push(peer.read_u8().await.unwrap());
        }
        bytes.clear();
        loop {
            if let Some((frame, consumed)) = parse_frame(&bytes, 8).unwrap() {
                assert_eq!(consumed, bytes.len());
                assert_eq!(
                    frame.id,
                    Id {
                        stream: 1,
                        message: 3
                    }
                );
                assert_eq!(frame.kind, Kind::Cancel);
                assert!(frame.done && frame.control);
                assert!(frame.data.is_empty());
                break;
            }
            bytes.push(peer.read_u8().await.unwrap());
        }
        // Observe Cancel before admitting the next call, so a newer Invoke
        // cannot conceal missing cancellation of the abandoned constructor.
        assert!(!connection.is_closed());
        let server = tokio::spawn(serve_connection(
            peer,
            drpc_conformance::fixture::raw_router(),
            ServerOptions::default(),
        ));
        assert_eq!(
            connection
                .unary(
                    "/echo",
                    CallOptions::default(),
                    Bytes::from_static(b"reused")
                )
                .await
                .unwrap(),
            "reused"
        );
        connection.shutdown().await.unwrap();
        server.await.unwrap().unwrap();
    })
    .await
    .expect("dropped generated download setup corrupted or leaked the call");
}
