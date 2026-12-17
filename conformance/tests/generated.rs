//! Generated RPC bindings, snapshots and connection adapters.

use bytes::Bytes;
use drpc::wire::Kind;
use drpc::{CallOptions, Client, ConnectionOptions, Mux, ServerOptions, serve_connection};
use drpc_conformance::generated::matrix::{Payload, echo_drpc::*};
use std::sync::Arc;

use drpc_conformance::fixture::EchoService;
use drpc_conformance::generated::shared;

const WATCHDOG: std::time::Duration = std::time::Duration::from_secs(10);

async fn bounded(scenario: impl Future<Output = ()>) {
    tokio::time::timeout(WATCHDOG, scenario)
        .await
        .expect("generated RPC lifecycle stalled");
}

/// Two generated files included directly into the same Rust module.
#[expect(missing_docs, reason = "proto fixtures omit API documentation")]
pub mod combined {
    include!(concat!(env!("OUT_DIR"), "/matrix.rs"));
    include!(concat!(env!("OUT_DIR"), "/r#match.rs"));
}

/// The same packages exposed by a facade crate.
#[deny(ambiguous_glob_reexports)]
pub mod facade {
    pub use drpc_conformance::generated::{r#match::*, matrix::*};
}

#[test]
fn packages_sharing_a_rust_module_keep_both_services_and_wire_paths() {
    use drpc_conformance::{generated::merged_names, http_generated::merged_names as http};
    assert_eq!(merged_names::alpha_drpc::ONE_RPC, "/mergedNames.Alpha/One");
    assert_eq!(merged_names::beta_drpc::TWO_RPC, "/merged_names.Beta/Two");
    assert_eq!(http::alpha_drpc::ONE_RPC, merged_names::alpha_drpc::ONE_RPC);
    assert_eq!(http::beta_drpc::TWO_RPC, merged_names::beta_drpc::TWO_RPC);
}

#[test]
fn enabling_http_keeps_the_same_rpc_names() {
    use drpc_conformance::generated::collisions::fetch_server_send_inner_drpc as raw;
    use drpc_conformance::http_generated::collisions::fetch_server_send_inner_drpc as http;
    assert_eq!(raw::FETCH_RPC, "/collisions.FetchServerSendInner/Fetch");
    assert_eq!(raw::FETCH_RPC, http::FETCH_RPC);
    let _ = raw::FetchServerSendInnerClient::<Client>::fetch;
    let _ = http::FetchServerSendInnerClient::<Client>::fetch;
}

#[test]
fn service_modules_can_share_a_namespace() {
    assert_eq!(combined::echo_drpc::UNARY_RPC, facade::echo_drpc::UNARY_RPC);
    assert_eq!(combined::match_drpc::TYPE_RPC, facade::match_drpc::TYPE_RPC);
}

#[tokio::test]
async fn server_stream_preserves_rejection_during_request_send() {
    let mut mux = Mux::new();
    mux.register(SERVER_STREAM_RPC, |_, _| async {
        Err(drpc::Status::new(7, "rejected"))
    })
    .unwrap();
    let (io, peer) = tokio::io::duplex(128);
    let server = tokio::spawn(serve_connection(
        peer,
        Arc::new(mux),
        ServerOptions::default(),
    ));
    let connection = Client::attach(io, ConnectionOptions::default()).unwrap();
    let client = EchoClient::new(&connection);
    // The request spans multiple frames, so the peer can reject it mid-send.
    let input = Payload {
        body: vec![0; 65536],
    };
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        client.server_stream(&input),
    )
    .await
    .expect("waiting for early status stalled");
    let Err(error) = result else {
        panic!("request unexpectedly completed")
    };
    assert!(
        matches!(&error, drpc::Error::Remote(status) if status.code == 7),
        "{error:?}"
    );
    connection.shutdown().await.unwrap();
    server.await.unwrap().unwrap();
}

async fn reply(peer: &mut tokio::io::DuplexStream, message: u64, kind: Kind, data: &[u8]) {
    use drpc::wire::{Frame, Id, append_frame};
    use tokio::io::AsyncWriteExt;

    let mut buf = Vec::new();
    append_frame(
        &mut buf,
        Frame {
            id: Id { stream: 1, message },
            kind,
            control: kind == Kind::Cancel,
            done: true,
            data,
        },
    )
    .unwrap();
    peer.write_all(&buf).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn server_stream_preserves_cancel_between_invoke_and_request() {
    let (io, mut peer) = tokio::io::duplex(128);
    let connection = Client::attach(io, ConnectionOptions::default()).unwrap();
    let client = EchoClient::new(&connection);
    let request = Payload::default();
    let mut call = std::pin::pin!(client.server_stream(&request));
    std::future::poll_fn(|cx| {
        assert!(call.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    // Let Invoke flush without polling the caller to send the request.
    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    assert!(!connection.is_idle());
    reply(&mut peer, 1, Kind::Cancel, &[]).await;
    tokio::time::timeout(std::time::Duration::from_secs(1), connection.wait_idle())
        .await
        .expect("peer cancellation did not release the stream")
        .unwrap();
    let error = call.await.err().expect("cancelled request succeeded");
    assert!(matches!(error, drpc::Error::Cancelled), "{error:?}");
}

async fn expect_packet(peer: &mut tokio::io::DuplexStream, kind: Kind) {
    use drpc::wire::{Limits, Reader};
    use tokio::io::AsyncReadExt;

    let mut reader = Reader::new(Limits::default()).unwrap();
    let packet = loop {
        reader.feed(&[peer.read_u8().await.unwrap()]).unwrap();
        if let Some(packet) = reader.next_packet().unwrap() {
            break packet;
        }
    };
    assert_eq!(packet.kind, kind);
    assert_eq!(packet.id.stream, 1);
}

async fn reject_during_request(peer: &mut tokio::io::DuplexStream, kind: Kind) {
    use tokio::time::{Duration, sleep};
    expect_packet(peer, Kind::Invoke).await;
    // Leave the next frame blocked after one byte. Paused time advances
    // once the caller and driver can make no further progress.
    sleep(Duration::from_millis(1)).await;
    let status = match kind {
        Kind::Error => drpc::Status::new(7, "rejected").encode(),
        Kind::Cancel => Bytes::new(),
        _ => unreachable!(),
    };
    reply(peer, 1, kind, &status).await;
    sleep(Duration::from_millis(1)).await;
}

#[derive(Clone, Copy, Debug)]
enum Request {
    Unary,
    Download,
    Upload,
}

#[derive(Clone, Copy, Debug)]
enum StopWrite {
    Disconnect,
    Deadline,
    Cancel,
    Shutdown,
}

#[tokio::test(start_paused = true)]
async fn direct_and_generated_clients_preserve_peer_errors_during_failed_writes() {
    for request in [Request::Unary, Request::Download, Request::Upload] {
        for kind in [Kind::Error, Kind::Cancel] {
            for stop in [
                StopWrite::Disconnect,
                StopWrite::Deadline,
                StopWrite::Cancel,
                StopWrite::Shutdown,
            ] {
                check_failed_write(request, kind, stop).await;
            }
        }
    }
}

async fn check_failed_write(request: Request, kind: Kind, stop: StopWrite) {
    use tokio::time::{Duration, Instant, timeout};
    let (io, mut peer) = tokio::io::duplex(1);
    let connection = Client::attach(io, ConnectionOptions::default()).unwrap();
    let mut options = CallOptions::default();
    options.deadline = Some(Instant::now() + Duration::from_secs(2));
    let deadline = options.deadline.unwrap();
    let client = EchoClient::new(&connection).with_options(options.clone());
    let cancel = options.cancellation.clone();
    let reject = async {
        reject_during_request(&mut peer, kind).await;
        match stop {
            StopWrite::Disconnect => return None,
            StopWrite::Cancel => cancel.cancel(),
            StopWrite::Shutdown => connection.shutdown().await.unwrap(),
            StopWrite::Deadline => {}
        }
        // Keep the blocked write alive until the selected signal ends it.
        Some(peer)
    };
    let call = async {
        match request {
            Request::Unary => connection
                .unary(UNARY_RPC, options, Bytes::from_static(b"request"))
                .await
                .map(drop),
            Request::Download => client
                .server_stream(&Payload { body: vec![0; 128] })
                .await
                .map(drop),
            Request::Upload => client
                .client_stream()
                .await
                .unwrap()
                .finish()
                .await
                .map(drop),
        }
    };
    let (result, _peer) = timeout(Duration::from_secs(3), async { tokio::join!(call, reject) })
        .await
        .unwrap();
    assert_eq!(
        Instant::now() >= deadline,
        matches!(stop, StopWrite::Deadline),
        "{request:?} {kind:?} {stop:?}"
    );
    let error = result.unwrap_err();
    assert!(
        matches!((kind, &error), (Kind::Cancel, drpc::Error::Cancelled))
            || matches!((kind, &error), (Kind::Error, drpc::Error::Remote(status)) if status.code == 7),
        "{request:?} {kind:?} {stop:?}: {error:?}"
    );
    assert!(connection.is_closed(), "{request:?} {kind:?} {stop:?}");
}

#[tokio::test(start_paused = true)]
async fn upload_checks_for_rejection_after_peer_half_close() {
    bounded(async {
        for rejected in [false, true] {
            let mut mux = Mux::new();
            mux.register(CLIENT_STREAM_RPC, move |_, mut stream| async move {
                stream.close_send().await.unwrap();
                if rejected {
                    return Err(drpc::Status::new(7, "rejected"));
                }
                Ok(())
            })
            .unwrap();
            let (io, peer) = tokio::io::duplex(128);
            let server = tokio::spawn(serve_connection(
                peer,
                Arc::new(mux),
                ServerOptions::default(),
            ));
            let connection = Client::attach(io, ConnectionOptions::default()).unwrap();
            let upload = EchoClient::new(&connection).client_stream().await.unwrap();
            // Let the client process the peer's packets before closing its send half.
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            let error = upload.finish().await.unwrap_err();
            if rejected {
                assert_eq!(error.code(), 7, "{error:?}");
            } else {
                assert!(matches!(error, drpc::Error::Protocol("missing response")));
            }
            connection.shutdown().await.unwrap();
            server.await.unwrap().unwrap();
        }
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn upload_keeps_the_response_when_final_close_fails() {
    bounded(async {
        let (reader, mut responses) = tokio::io::duplex(128);
        let (writer, mut requests) = tokio::io::duplex(128);
        let connection = Client::attach(
            tokio::io::join(reader, writer),
            ConnectionOptions::default(),
        )
        .unwrap();
        let upload = EchoClient::new(&connection).client_stream().await.unwrap();
        let respond = async {
            expect_packet(&mut requests, Kind::Invoke).await;
            expect_packet(&mut requests, Kind::CloseSend).await;
            // Break only the client's write path before it sends Close.
            drop(requests);
            reply(&mut responses, 1, Kind::Message, &[]).await;
        };
        let (result, ()) = tokio::join!(upload.finish(), respond);
        assert_eq!(result.unwrap(), Payload::default());
        assert!(matches!(
            connection.wait_idle().await,
            Err(drpc::Error::Transport(_))
        ));
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn upload_preserves_failure_after_peer_half_close() {
    bounded(async {
        use drpc::Error;
        use tokio::time::{Duration, Instant, sleep};
        #[derive(Debug)]
        enum Stop {
            PeerCancel,
            LocalCancel,
            Deadline,
            Disconnect,
        }

        for stop in [
            Stop::PeerCancel,
            Stop::LocalCancel,
            Stop::Deadline,
            Stop::Disconnect,
        ] {
            let (io, mut peer) = tokio::io::duplex(128);
            let connection = Client::attach(io, ConnectionOptions::default()).unwrap();
            let mut options = CallOptions::default();
            options.deadline = Some(Instant::now() + Duration::from_secs(2));
            let client = EchoClient::new(&connection).with_options(options.clone());
            let upload = client.client_stream().await.unwrap();
            reply(&mut peer, 1, Kind::CloseSend, &[]).await;
            sleep(Duration::from_millis(1)).await;
            match stop {
                Stop::PeerCancel => reply(&mut peer, 2, Kind::Cancel, &[]).await,
                Stop::LocalCancel => options.cancellation.cancel(),
                Stop::Deadline => tokio::time::sleep_until(options.deadline.unwrap()).await,
                Stop::Disconnect => drop(peer),
            }
            sleep(Duration::from_millis(1)).await;
            let error = upload.finish().await.unwrap_err();
            assert!(
                matches!(
                    (&stop, &error),
                    (Stop::PeerCancel | Stop::LocalCancel, Error::Cancelled)
                        | (Stop::Deadline, Error::Deadline)
                        | (Stop::Disconnect, Error::Closed)
                ),
                "{stop:?}: {error:?}"
            );
            if matches!(stop, Stop::PeerCancel) {
                assert!(connection.is_idle());
                tokio::time::timeout(Duration::from_secs(1), async {
                    let mut next = connection
                        .open("/again", CallOptions::default())
                        .await
                        .unwrap();
                    next.close().await.unwrap();
                })
                .await
                .expect("reuse after peer cancel stalled");
            } else {
                assert!(connection.is_closed(), "{stop:?}");
            }
        }
    })
    .await;
}

#[tokio::test]
async fn server_stream_closes_a_half_closed_adapter_before_waiting() {
    use drpc::{RpcRecv, RpcSend};
    #[derive(Clone)]
    struct HalfClosed<C> {
        connection: C,
        wait_for_eof: bool,
    }
    impl<C: drpc::RpcConnection> drpc::RpcConnection for HalfClosed<C> {
        type Stream = C::Stream;

        async fn open(
            &self,
            path: Bytes,
            options: CallOptions,
        ) -> Result<Self::Stream, drpc::Error> {
            let mut stream = self.connection.open(path, options).await?;
            stream.close_send().await?;
            if self.wait_for_eof {
                assert!(matches!(stream.recv().await, Err(drpc::Error::Closed)));
            }
            Ok(stream)
        }

        async fn unary(
            &self,
            path: Bytes,
            options: CallOptions,
            input: Bytes,
        ) -> Result<Bytes, drpc::Error> {
            self.connection.unary(path, options, input).await
        }
    }

    let (io, mut peer) = tokio::io::duplex(128);
    let connection = Client::attach(io, ConnectionOptions::default()).unwrap();
    let client = EchoClient::new(HalfClosed {
        connection: connection.clone(),
        wait_for_eof: false,
    });
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        let result = client.server_stream(&Payload::default()).await;
        assert!(matches!(result, Err(drpc::Error::SendClosed)));
        assert!(connection.is_idle());
        for kind in [Kind::Invoke, Kind::CloseSend, Kind::Close] {
            expect_packet(&mut peer, kind).await;
        }
    })
    .await
    .expect("download or expected close packet stalled");

    async fn failed_download<C: drpc::RpcConnection>(
        connection: C,
        wait_for_eof: bool,
    ) -> drpc::Error {
        let client = EchoClient::new(HalfClosed {
            connection,
            wait_for_eof,
        });
        client
            .server_stream(&Payload::default())
            .await
            .map(drop)
            .unwrap_err()
    }
    for pooled in [false, true] {
        for eof in [false, true] {
            // The pipe holds Invoke and CloseSend but no bytes of Close.
            let (io, mut peer) = tokio::io::duplex(SERVER_STREAM_RPC.len() + 8);
            let connection = Client::attach(io, ConnectionOptions::default()).unwrap();
            let pool = drpc_pool::Pool::new(Default::default()).unwrap();
            let call = async {
                if pooled {
                    let adapter = pool.get("key", |_| std::future::ready(Ok(connection.clone())));
                    failed_download(adapter, eof).await
                } else {
                    failed_download(&connection, eof).await
                }
            };
            let peer_task = async {
                if eof {
                    expect_packet(&mut peer, Kind::Invoke).await;
                    expect_packet(&mut peer, Kind::CloseSend).await;
                    None
                } else {
                    Some(peer)
                }
            };
            let (error, _peer) = tokio::time::timeout(std::time::Duration::from_secs(1), async {
                tokio::join!(call, peer_task)
            })
            .await
            .expect("failed request cleanup hung");
            assert!(
                matches!(
                    (eof, &error),
                    (true, drpc::Error::Closed) | (false, drpc::Error::SendClosed)
                ),
                "{eof} {pooled} {error:?}"
            );
            let idle =
                tokio::time::timeout(std::time::Duration::from_secs(1), connection.wait_idle())
                    .await
                    .expect("failed request still active");
            assert!(idle.is_err());
            assert!(connection.is_closed());
            assert!(pool.take(&"key").is_none());
        }
    }
}

#[tokio::test(start_paused = true)]
async fn server_stream_returns_local_send_errors_without_waiting_for_a_reply() {
    bounded(async {
        use drpc::{Error, RpcConnection};
        async fn reject<C: RpcConnection>(connection: C) {
            let client = EchoClient::new(connection);
            let input = Payload { body: vec![0; 256] };
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(1),
                client.server_stream(&input),
            )
            .await
            .unwrap();
            assert!(matches!(result, Err(Error::Configuration(_))));
        }
        for pooled in [false, true] {
            let (io, mut peer) = tokio::io::duplex(128);
            let mut options = ConnectionOptions::default();
            options.max_frame_size = 128;
            options.max_message_size = 128;
            let connection = Client::attach(io, options).unwrap();
            if pooled {
                let pool = drpc_pool::Pool::new(Default::default()).unwrap();
                reject(pool.get("test", |_| std::future::ready(Ok(connection.clone())))).await;
                assert!(pool.take(&"test").is_some());
            } else {
                reject(&connection).await;
            }
            assert!(connection.is_idle());
            expect_packet(&mut peer, Kind::Invoke).await;
            expect_packet(&mut peer, Kind::Close).await;
            let mut next = connection.open("/again", Default::default()).await.unwrap();
            next.close().await.unwrap();
        }
    })
    .await;
}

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
            server.await.unwrap().unwrap();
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
        server.await.unwrap().unwrap();
    })
    .await
    .expect("generated lease lifecycle stalled");
}

#[tokio::test]
async fn generated_four_shapes_and_unimplemented_default() {
    bounded(async {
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
        assert!(matches!(
            conn.unary("/missing", CallOptions::default(), Bytes::new()).await,
            Err(drpc::Error::Remote(status)) if status == drpc::Status::unknown_rpc(b"/missing")
        ));
        conn.shutdown().await.unwrap();
        server.await.unwrap().unwrap();
    })
    .await;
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
async fn client_helpers_prelude_traits_and_keywords_do_not_hide_rpcs() {
    bounded(async {
        use drpc_conformance::generated::collisions::{Payload, prelude_drpc};
        struct Service;
        impl prelude_drpc::Prelude for Service {
            async fn clone_rpc(
                &self,
                _: drpc::Ctx,
                input: Payload,
            ) -> Result<Payload, drpc::Status> {
                Ok(input)
            }
            async fn r#gen(&self, _: drpc::Ctx, input: Payload) -> Result<Payload, drpc::Status> {
                Ok(input)
            }
            async fn into_rpc(
                &self,
                _: drpc::Ctx,
                input: Payload,
                mut output: prelude_drpc::IntoRpcServerSend,
            ) -> Result<(), drpc::Status> {
                output.send(&input).await
            }
            async fn try_into_rpc(
                &self,
                _: drpc::Ctx,
                input: Payload,
            ) -> Result<Payload, drpc::Status> {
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
        let mut replies = client.into_rpc(&message).await.unwrap();
        assert_eq!(replies.recv().await.unwrap().as_ref(), Some(&message));
        replies.finish().await.unwrap();
        assert_eq!(client.try_into_rpc(&message).await.unwrap(), message);
        assert_eq!(prelude_drpc::CLONE_RPC_RPC, "/collisions.Prelude/Clone");
        assert_eq!(prelude_drpc::GEN_RPC, "/collisions.Prelude/Gen");
        assert_eq!(prelude_drpc::INTO_RPC_RPC, "/collisions.Prelude/Into");
        assert_eq!(
            prelude_drpc::TRY_INTO_RPC_RPC,
            "/collisions.Prelude/TryInto"
        );
        conn.shutdown().await.unwrap();
        server.await.unwrap().unwrap();
    })
    .await;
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

#[test]
fn underscore_only_service_keeps_its_wire_name() {
    use drpc_conformance::generated::collisions::service_drpc;
    assert_eq!(service_drpc::ECHO_RPC, "/collisions._/Echo");
}

#[test]
fn underscore_only_method_keeps_its_wire_name() {
    use drpc_conformance::generated::collisions::underscores_drpc;
    assert_eq!(underscores_drpc::RPC_RPC, "/collisions.Underscores/_");
    assert_eq!(underscores_drpc::RPC_RPC_RPC, "/collisions.Underscores/Rpc");
}

#[test]
fn child_package_and_service_are_both_accessible() {
    use drpc_conformance::{generated::collisions, http_generated::collisions as http};
    let _ = collisions::relative_drpc::Child::default();
    let _ = http::relative_drpc::Child::default();
    assert_eq!(
        collisions::_relative_drpc::ECHO_RPC,
        "/collisions.Relative/Echo"
    );
    assert_eq!(http::_relative_drpc::ECHO_RPC, "/collisions.Relative/Echo");
}

#[tokio::test]
async fn failed_request_cleanup_can_be_dropped_or_time_out() {
    use drpc::{Error, RpcStream};
    use tokio::time::{Duration, timeout};
    for drop_cleanup in [true, false] {
        let (io, _peer) = tokio::io::duplex(SERVER_STREAM_RPC.len() + 8);
        let connection = Client::attach(io, ConnectionOptions::default()).unwrap();
        timeout(Duration::from_secs(1), async {
            let mut stream = connection
                .open(SERVER_STREAM_RPC, CallOptions::default())
                .await
                .unwrap();
            stream.close_send().await.unwrap();
            let error = stream.send(Bytes::new()).await.unwrap_err();
            assert!(matches!(error, Error::SendClosed));
            if drop_cleanup {
                assert!(
                    timeout(
                        Duration::from_millis(1),
                        stream.finish_failed_request(error)
                    )
                    .await
                    .is_err()
                );
                assert!(!connection.is_idle());
                drop(stream);
            } else {
                let error = stream
                    .finish_failed_request(Error::Protocol("adapter stopped"))
                    .await;
                assert!(matches!(error, Error::Protocol("adapter stopped")));
            }
            assert!(connection.wait_idle().await.is_err());
            assert!(connection.is_closed());
        })
        .await
        .expect("failed request left a blocked connection");
    }
}

#[tokio::test(start_paused = true)]
async fn failed_requests_keep_the_terminal_error_while_writes_are_blocked() {
    use drpc::{Error, RpcConnection, RpcRecv, RpcSend, RpcStream};
    use tokio::time::{Duration, Instant, sleep, timeout};
    async fn check<C: RpcConnection>(conn: C, mut peer: tokio::io::DuplexStream, reason: Error) {
        let mut options = CallOptions::default();
        if matches!(reason, Error::Deadline) {
            options.deadline = Some(Instant::now() + Duration::from_millis(5));
        }
        let mut stream = conn.open(SERVER_STREAM_RPC.into(), options).await.unwrap();
        let error = if let Error::Remote(status) = &reason {
            assert!(
                timeout(
                    Duration::from_millis(1),
                    stream.send(Bytes::from(vec![1; 128]))
                )
                .await
                .is_err()
            );
            reply(&mut peer, 1, Kind::Error, &status.encode()).await;
            assert!(matches!(stream.recv().await, Err(Error::Remote(_))));
            Error::Protocol("adapter stopped")
        } else {
            if matches!(reason, Error::Cancelled) {
                stream.cancel();
            }
            sleep(Duration::from_millis(10)).await;
            stream.send(Bytes::new()).await.unwrap_err()
        };
        // The driver deadline is deterministic above. Cleanup runs on a
        // separate clock, so resume Tokio before timing the caller's wait.
        tokio::time::resume();
        let observed = timeout(Duration::from_secs(1), stream.finish_failed_request(error))
            .await
            .expect("cleanup waited for the driver or pool monitor");
        tokio::time::pause();
        assert!(
            match (&reason, &observed) {
                (Error::Cancelled, Error::Cancelled) | (Error::Deadline, Error::Deadline) => true,
                (Error::Remote(expected), Error::Remote(actual)) => expected == actual,
                _ => false,
            },
            "expected {reason:?}, got {observed:?}"
        );
    }
    for pooled in [false, true] {
        for reason in [
            Error::Cancelled,
            Error::Deadline,
            Error::Remote(drpc::Status::new(7, "rejected")),
        ] {
            let capacity = SERVER_STREAM_RPC.len()
                + 4
                + if matches!(reason, Error::Remote(_)) {
                    1
                } else {
                    0
                };
            let (io, peer) = tokio::io::duplex(capacity);
            let mut config = ConnectionOptions::default();
            config.soft_cancel = true;
            config.cancel_write_timeout = Duration::from_secs(2);
            let client = Client::attach(io, config).unwrap();
            let pool = drpc_pool::Pool::new(Default::default()).unwrap();
            if pooled {
                check(
                    pool.get("test", |_| std::future::ready(Ok(client.clone()))),
                    peer,
                    reason,
                )
                .await;
            } else {
                check(&client, peer, reason).await;
            }
        }
    }
}

#[test]
fn failed_request_cleanup_needs_no_tokio_timer() {
    // These runtimes deliberately have no time driver. Watch from the
    // test thread so a broken fallback timer cannot stall the suite.
    let (done, completion) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        check_cleanup_without_timer();
        let _ = done.send(());
    });
    if let Err(std::sync::mpsc::RecvTimeoutError::Timeout) = completion.recv_timeout(WATCHDOG) {
        panic!("timerless cleanup stalled");
    }
    worker.join().unwrap();
}

fn check_cleanup_without_timer() {
    use drpc::{Error, RpcStream};
    use tokio::runtime::Builder;
    for runtime in [
        Builder::new_current_thread().build().unwrap(),
        Builder::new_multi_thread()
            .worker_threads(2)
            .build()
            .unwrap(),
    ] {
        runtime.block_on(async {
            for blocked in [false, true] {
                // In the smaller pipe Invoke and CloseSend leave no room for Close.
                let (io, _peer) = tokio::io::duplex(if blocked { "/rpc".len() + 8 } else { 128 });
                let client = Client::attach(io, Default::default()).unwrap();
                let mut stream = client.open("/rpc", Default::default()).await.unwrap();
                stream.close_send().await.unwrap();
                let error = stream.send(Bytes::new()).await.unwrap_err();
                assert!(matches!(
                    stream.finish_failed_request(error).await,
                    Error::SendClosed
                ));
                assert_eq!(client.wait_idle().await.is_err(), blocked);
            }
        });
    }
}

mod adapter_cleanup {
    use super::*;
    use drpc::{Error, RpcConnection, RpcRecv, RpcSend, RpcStream, Status};
    use tokio::time::{Duration, timeout};
    #[derive(Clone)]
    struct DelayedFinish<C>(C);
    impl<C: RpcConnection> RpcConnection for DelayedFinish<C> {
        type Stream = DelayedFinish<C::Stream>;
        async fn open(&self, p: Bytes, o: CallOptions) -> Result<Self::Stream, Error> {
            Ok(DelayedFinish(self.0.open(p, o).await?))
        }
        async fn unary(&self, p: Bytes, o: CallOptions, b: Bytes) -> Result<Bytes, Error> {
            self.0.unary(p, o, b).await
        }
    }
    impl<S: RpcStream> RpcStream for DelayedFinish<S> {
        type SendHalf = S::SendHalf;
        type RecvHalf = S::RecvHalf;
        fn terminal_error(&self) -> Option<Error> {
            self.0.terminal_error()
        }
        fn split(self) -> (Self::SendHalf, Self::RecvHalf) {
            self.0.split()
        }
    }
    impl<S: RpcStream> RpcSend for DelayedFinish<S> {
        async fn send(&mut self, data: Bytes) -> Result<(), Error> {
            self.0.send(data).await
        }
        async fn close_send(&mut self) -> Result<(), Error> {
            self.0.close_send().await?;
            Err(Error::Protocol("adapter stopped"))
        }
        async fn close(&mut self) -> Result<(), Error> {
            self.0.close().await
        }
        async fn send_error(&mut self, status: Status) -> Result<(), Error> {
            self.0.send_error(status).await
        }
        fn cancel(&self) {
            self.0.cancel()
        }
    }
    impl<S: RpcStream> RpcRecv for DelayedFinish<S> {
        async fn recv(&mut self) -> Result<Option<Bytes>, Error> {
            self.0.recv().await
        }
        async fn finish(&self) -> Result<(), Error> {
            let result = self.0.finish().await;
            tokio::task::yield_now().await;
            result
        }
    }

    #[tokio::test]
    async fn upload_bounds_cleanup_after_adapter_failure() {
        async fn check<C: RpcConnection>(conn: C) {
            let client = EchoClient::new(DelayedFinish(conn));
            let stream = client.client_stream().await.unwrap();
            let error = timeout(Duration::from_secs(1), stream.finish())
                .await
                .expect("cleanup blocked")
                .unwrap_err();
            assert!(matches!(error, Error::Protocol("adapter stopped")));
        }
        for pooled in [false, true] {
            let (io, _peer) = tokio::io::duplex(CLIENT_STREAM_RPC.len() + 8);
            let client = Client::attach(io, Default::default()).unwrap();
            let pool = drpc_pool::Pool::new(Default::default()).unwrap();
            if pooled {
                check(pool.get(1, |_| std::future::ready(Ok(client.clone())))).await;
            } else {
                check(&client).await;
            }
            assert!(client.wait_idle().await.is_err());
        }
    }

    #[tokio::test]
    async fn delayed_finish_does_not_hide_peer_eof() {
        bounded(async {
            for buffered in [false, true] {
                let (io, mut peer) = tokio::io::duplex(128);
                let client = Client::attach(io, Default::default()).unwrap();
                let mut stream = client.open("/rpc", Default::default()).await.unwrap();
                stream.close_send().await.unwrap();
                if buffered {
                    reply(&mut peer, 1, Kind::Message, b"buffered").await;
                }
                drop(peer);
                assert!(matches!(stream.finish().await, Err(Error::Closed)));
                let mut stream = DelayedFinish(stream);
                let error = stream.send(Bytes::new()).await.unwrap_err();
                assert!(matches!(
                    stream.finish_failed_request(error).await,
                    Error::Closed
                ));
            }
        })
        .await;
    }
}

#[tokio::test]
async fn echo_upload_limits_the_aggregate_response() {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let mut mux = Mux::new();
        register(&mut mux, Arc::new(EchoService)).unwrap();
        let (a, b) = tokio::io::duplex(64 << 10);
        let server = tokio::spawn(serve_connection(b, Arc::new(mux), ServerOptions::default()));
        let conn = Client::attach(a, ConnectionOptions::default()).unwrap();
        let client = EchoClient::new(&conn);
        let mut upload = client.client_stream().await.unwrap();
        // Both chunks fit individually. Their combined body fills the
        // message limit even before accounting for the protobuf header.
        let chunk = Payload {
            body: vec![0; 2 << 20],
        };
        upload.send(&chunk).await.unwrap();
        upload.send(&chunk).await.unwrap();
        assert!(
            matches!(upload.finish().await, Err(drpc::Error::Remote(status))
            if status.message == "upload response too large")
        );
        conn.shutdown().await.unwrap();
        server.await.unwrap().unwrap();
    })
    .await
    .expect("upload limit stalled");
}
