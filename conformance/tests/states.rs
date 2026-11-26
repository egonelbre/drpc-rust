use bytes::Bytes;
use drpc::{
    CallOptions, Client, ConnectionOptions, Error, Status,
    wire::{Frame, Id, Kind, Limits, Packet, Reader, append_frame},
};
use serde::Deserialize;
use std::{path::PathBuf, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, DuplexStream},
    process::Command,
};

#[derive(Debug, Deserialize, PartialEq, Eq)]
struct Outcome {
    kind: String,
    code: u64,
}
#[derive(Debug, Deserialize)]
struct Vector {
    #[serde(default)]
    terminal: String,
    send_closed: bool,
    recv_closed: bool,
    kind: u8,
    control: bool,
    delivered: String,
    receive: Outcome,
    send: Outcome,
    fatal: bool,
    terminal_noops: bool,
}
fn outcome(result: Result<Option<Bytes>, Error>) -> Outcome {
    let (kind, code) = match result {
        Ok(None) => ("eof", 0),
        Ok(Some(_)) => ("ok", 0),
        Err(Error::SendClosed) => ("eof", 0),
        Err(Error::Cancelled) => ("cancelled", 0),
        Err(Error::Closed) => ("closed", 0),
        Err(Error::ErrorSent) => ("error-sent", 0),
        Err(Error::Protocol(_)) => ("protocol", 0),
        Err(Error::Remote(status)) => ("remote", status.code),
        other => panic!("unexpected trace result: {other:?}"),
    };
    Outcome {
        kind: kind.into(),
        code,
    }
}
struct Peer {
    io: DuplexStream,
    reader: Reader,
}
impl Peer {
    async fn packet(&mut self) -> Packet {
        loop {
            if let Some(packet) = self.reader.next_packet().unwrap() {
                return packet;
            }
            let mut bytes = [0; 256];
            let n = self.io.read(&mut bytes).await.unwrap();
            assert_ne!(n, 0, "unexpected peer EOF");
            self.reader.feed(&bytes[..n]).unwrap();
        }
    }
    async fn send(
        &mut self,
        stream: u64,
        message: u64,
        kind: Kind,
        control: bool,
        data: &[u8],
    ) -> std::io::Result<()> {
        let mut bytes = Vec::new();
        append_frame(
            &mut bytes,
            Frame {
                id: Id { stream, message },
                kind,
                control,
                done: true,
                data,
            },
        )
        .unwrap();
        self.io.write_all(&bytes).await
    }
}

#[tokio::test]
async fn remote_state_transitions_match_pinned_go_stream() {
    verify_oracle("states", include_bytes!("../vectors/states.jsonl")).await;
    let vectors: Vec<Vector> = include_str!("../vectors/states.jsonl")
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(vectors.len(), 72, "missing state/control/kind combinations");
    let combinations: std::collections::HashSet<_> = vectors
        .iter()
        .map(|v| (v.send_closed, v.recv_closed, v.kind, v.control))
        .collect();
    for send in [false, true] {
        for recv in [false, true] {
            for kind in [0, 1, 2, 3, 4, 5, 6, 7, 63] {
                for control in [false, true] {
                    assert!(combinations.contains(&(send, recv, kind, control)));
                }
            }
        }
    }
    for vector in vectors {
        tokio::time::timeout(Duration::from_secs(1), compare(&vector))
            .await
            .unwrap_or_else(|_| panic!("trace hung: {vector:?}"));
    }
}

async fn compare(vector: &Vector) {
    let (io, peer) = tokio::io::duplex(4096);
    let client = Client::attach(
        io,
        ConnectionOptions {
            soft_cancel: true,
            ..ConnectionOptions::default()
        },
    )
    .unwrap();
    let mut peer = Peer {
        io: peer,
        reader: Reader::new(Limits::default()).unwrap(),
    };
    let mut stream = client.open("/trace", CallOptions::default()).await.unwrap();
    assert_eq!(peer.packet().await.kind, Kind::Invoke);
    if vector.send_closed {
        stream.close_send().await.unwrap();
        assert_eq!(peer.packet().await.kind, Kind::CloseSend);
    }
    if vector.recv_closed {
        peer.send(1, 1, Kind::CloseSend, false, b"").await.unwrap();
        assert!(stream.recv().await.unwrap().is_none());
    }
    if vector.send_closed && vector.recv_closed {
        stream.finish().await.unwrap();
    }
    match vector.terminal.as_str() {
        "" => {}
        "local-close" => {
            stream.close().await.unwrap();
            assert_eq!(peer.packet().await.kind, Kind::Close);
        }
        "local-error" => {
            stream
                .send_error(Status::new(77, "initial error"))
                .await
                .unwrap();
            let packet = peer.packet().await;
            assert_eq!(packet.kind, Kind::Error);
            assert_eq!(
                Status::decode(&packet.data),
                Status::new(77, "initial error")
            );
        }
        "local-cancel" => {
            stream.cancel();
            assert_eq!(peer.packet().await.kind, Kind::Cancel);
        }
        "remote-close" | "remote-error" | "remote-cancel" => {
            let kind = match vector.terminal.as_str() {
                "remote-close" => Kind::Close,
                "remote-error" => Kind::Error,
                _ => Kind::Cancel,
            };
            peer.send(
                1,
                2,
                kind,
                false,
                &Status::new(77, "initial error").encode(),
            )
            .await
            .unwrap();
        }
        other => panic!("unknown initial terminal event: {other}"),
    }
    let terminal = match vector.terminal.as_str() {
        "" => None,
        "local-close" | "remote-close" => Some(("closed", 0)),
        "local-error" => Some(("error-sent", 0)),
        "local-cancel" | "remote-cancel" => Some(("cancelled", 0)),
        "remote-error" => Some(("remote", 77)),
        _ => unreachable!(),
    }
    .map(|(kind, code)| Outcome {
        kind: kind.into(),
        code,
    });
    if let Some(expected) = &terminal {
        assert_eq!(
            &outcome(stream.finish().await.map(|()| Some(Bytes::new()))),
            expected,
            "{vector:?}"
        );
    }
    let kind = Kind::from_number(vector.kind);
    let data = if kind == Kind::Error {
        Status::new(91, "event error").encode()
    } else {
        Bytes::from_static(b"event")
    };
    peer.send(1, 3, kind, vector.control, &data).await.unwrap();
    if !vector.delivered.is_empty() {
        let received = stream.recv().await.unwrap().unwrap();
        let hex: String = received.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(hex, vector.delivered, "{vector:?}");
    }
    // A fatal event may already have dropped the transport. Otherwise ordered
    // processing of this sentinel makes ignored-event behavior observable.
    let _ = peer
        .send(
            1,
            4,
            Kind::Error,
            false,
            &Status::new(123, "barrier").encode(),
        )
        .await;
    let finished = stream.finish().await;
    assert_eq!(
        matches!(finished, Err(Error::Protocol(_))),
        vector.fatal,
        "{vector:?}"
    );
    if let Some(expected) = &terminal {
        assert_eq!(
            &outcome(finished.map(|()| Some(Bytes::new()))),
            expected,
            "{vector:?}"
        );
    }
    assert_eq!(outcome(stream.recv().await), vector.receive, "{vector:?}");
    assert_eq!(
        outcome(
            stream
                .send(Bytes::from_static(b"probe"))
                .await
                .map(|()| Some(Bytes::new()))
        ),
        vector.send,
        "{vector:?}"
    );
    let noops = stream.close().await.is_ok()
        && stream.close_send().await.is_ok()
        && stream.send_error(Status::new(12, "later")).await.is_ok();
    assert_eq!(noops, vector.terminal_noops, "{vector:?}");
    if !vector.fatal {
        // Reuse confirms terminal no-ops did not emit stray packets and stale
        // stream-1 input was processed before the stream-2 response.
        let exchange = async {
            assert_eq!(peer.packet().await.kind, Kind::Invoke);
            let message = peer.packet().await;
            assert_eq!(message.kind, Kind::Message);
            assert_eq!(peer.packet().await.kind, Kind::CloseSend);
            peer.send(2, 1, Kind::Message, false, &message.data)
                .await
                .unwrap();
            peer.send(2, 2, Kind::CloseSend, false, b"").await.unwrap();
        };
        let (result, ()) = tokio::join!(
            client.unary(
                "/echo",
                CallOptions::default(),
                Bytes::from_static(b"reused")
            ),
            exchange
        );
        assert_eq!(result.unwrap(), "reused");
    }
    client.abort();
    let _ = client.shutdown().await;
}

#[tokio::test]
async fn terminal_state_transitions_match_pinned_go_stream() {
    verify_oracle(
        "states-terminal",
        include_bytes!("../vectors/states-terminal.jsonl"),
    )
    .await;
    let vectors: Vec<Vector> = include_str!("../vectors/states-terminal.jsonl")
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(vectors.len(), 216);
    let combinations: std::collections::HashSet<_> = vectors
        .iter()
        .map(|v| (v.terminal.as_str(), v.recv_closed, v.kind, v.control))
        .collect();
    for terminal in [
        "local-close",
        "local-error",
        "local-cancel",
        "remote-close",
        "remote-error",
        "remote-cancel",
    ] {
        for recv in [false, true] {
            for kind in [0, 1, 2, 3, 4, 5, 6, 7, 63] {
                for control in [false, true] {
                    assert!(combinations.contains(&(terminal, recv, kind, control)));
                }
            }
        }
    }
    for vector in vectors {
        tokio::time::timeout(Duration::from_secs(1), compare(&vector))
            .await
            .unwrap_or_else(|_| panic!("trace hung: {vector:?}"));
    }
}

async fn verify_oracle(mode: &str, expected: &[u8]) {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .to_owned();
    let binary = root.join(if cfg!(windows) {
        "target/conformance/go-oracle.exe"
    } else {
        "target/conformance/go-oracle"
    });
    if !binary.exists() {
        assert_ne!(
            std::env::var("DRPC_INTEROP").as_deref(),
            Ok("required"),
            "run scripts/prepare-go.sh"
        );
        eprintln!("Skipping live Go state regeneration; checked-in state traces still run");
    } else {
        assert_eq!(
            std::fs::read_to_string(root.join("target/conformance/go-pin"))
                .unwrap()
                .trim(),
            include_str!("../go-pin").trim()
        );
        let output = tokio::time::timeout(
            Duration::from_secs(30),
            Command::new(binary).arg(mode).kill_on_drop(true).output(),
        )
        .await
        .expect("Go state oracle hung")
        .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            output.stdout, expected,
            "Go state fixtures changed; review before regenerating"
        );
    }
}

#[tokio::test]
async fn pinned_go_keeps_inflight_flush_owned() {
    verify_oracle(
        "states-flush",
        include_bytes!("../vectors/states-flush.jsonl"),
    )
    .await;
    // These outcomes also drive the independent public-interface traces in
    // drpc's remote_terminal_during_flush_preserves_the_send_outcome test.
    let records: Vec<serde_json::Value> = include_str!("../vectors/states-flush.jsonl")
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(records.len(), 6);
    for (record, kind) in records.iter().zip([5, 3, 4, 5, 3, 4]) {
        assert_eq!(record["kind"], kind);
        assert_eq!(record["finished_before"], false);
        assert_eq!(record["finished_after"], true);
        assert_eq!(
            record["send"]["kind"],
            if kind == 4 {
                "cancelled"
            } else if record["fail"] == true {
                "transport"
            } else {
                "ok"
            }
        );
    }
}
