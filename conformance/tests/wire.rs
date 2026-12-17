//! Wire encoding and parsing against Go fixtures.

use support::{hex, unhex};
mod support;
use bytes::Bytes;
use drpc::{Status, metadata, wire::*};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader, Write},
    process::{Child, ChildStdin, ChildStdout, Command, Stdio},
};

#[derive(Debug, Deserialize, Serialize)]
struct Expected {
    stream: u64,
    message: u64,
    kind: u8,
    control: bool,
    data: String,
}
impl Expected {
    fn packet(&self) -> Packet {
        Packet {
            id: Id {
                stream: self.stream,
                message: self.message,
            },
            kind: Kind::from_number(self.kind),
            control: self.control,
            data: unhex(&self.data).into(),
        }
    }
}
#[derive(Deserialize)]
struct Vector {
    packet: Expected,
    wire: String,
    split: usize,
}
fn vectors() -> impl Iterator<Item = Vector> {
    include_str!("../vectors/wire.jsonl")
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
}
fn encoded(packet: Packet, split: usize) -> Vec<u8> {
    let mut writer = Writer::new(split);
    writer.start(packet).unwrap();
    let mut out = Vec::new();
    while !writer.is_empty() {
        let n = writer.remaining().len();
        out.extend_from_slice(writer.remaining());
        writer.advance(n).unwrap();
    }
    out
}
#[tokio::test]
async fn wire_fixture_matches_go_encoder() {
    assert_eq!(vectors().count(), 512);
    support::oracle::check_oracle("vectors", include_bytes!("../vectors/wire.jsonl")).await;
}

#[test]
fn go_golden_vectors_decode_with_every_chunk_size() {
    for v in vectors() {
        let wire = unhex(&v.wire);
        for chunk_size in [1, 2, 3, 7, 31, 4096] {
            let mut reader = Reader::new(Limits::default()).unwrap();
            let mut packets = Vec::new();
            for chunk in wire.chunks(chunk_size) {
                reader.feed(chunk).unwrap();
                while let Some(p) = reader.next_packet().unwrap() {
                    packets.push(p)
                }
            }
            assert_eq!(packets, vec![v.packet.packet()]);
        }
        // Reserved kind is parsed for compatibility but never sent.
        if v.packet.kind != 0 {
            assert_eq!(encoded(v.packet.packet(), v.split), wire);
        }
    }
}
struct Oracle {
    child: std::sync::Arc<std::sync::Mutex<Child>>,
    watchdog_cancel: Option<std::sync::mpsc::Sender<()>>,
    watchdog: Option<std::thread::JoinHandle<()>>,
    input: ChildStdin,
    output: BufReader<ChildStdout>,
}
impl Oracle {
    fn open() -> Option<Self> {
        let binary = support::oracle::oracle()?;
        let mut child = Command::new(binary)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let input = child.stdin.take().unwrap();
        let output = BufReader::new(child.stdout.take().unwrap());
        let child = std::sync::Arc::new(std::sync::Mutex::new(child));
        let watched = child.clone();
        let (cancel, done) = std::sync::mpsc::channel();
        let watchdog = std::thread::spawn(move || {
            if done
                .recv_timeout(std::time::Duration::from_secs(30))
                .is_err()
            {
                let _ = watched.lock().unwrap().kill();
            }
        });
        Some(Self {
            child,
            watchdog_cancel: Some(cancel),
            watchdog: Some(watchdog),
            input,
            output,
        })
    }
    fn query(&mut self, request: Value) -> Value {
        serde_json::to_writer(&mut self.input, &request).unwrap();
        self.input.write_all(b"\n").unwrap();
        self.input.flush().unwrap();
        let mut line = String::new();
        assert!(self.output.read_line(&mut line).unwrap() > 0);
        serde_json::from_str(&line).unwrap()
    }
}
impl Drop for Oracle {
    fn drop(&mut self) {
        if let Some(cancel) = self.watchdog_cancel.take() {
            let _ = cancel.send(());
        }
        let _ = self.child.lock().unwrap().kill();
        let _ = self.child.lock().unwrap().wait();
        if let Some(watchdog) = self.watchdog.take() {
            let _ = watchdog.join();
        }
    }
}
#[test]
fn rust_encoding_is_read_by_go() {
    let Some(mut oracle) = Oracle::open() else {
        return;
    };
    for v in vectors().filter(|v| v.packet.kind != 0) {
        let bytes = encoded(v.packet.packet(), v.split);
        let result = oracle.query(json!({"op":"read","wire":hex(&bytes)}));
        assert_eq!(result.get("error"), None, "{result}");
        assert_eq!(result["packets"], json!([v.packet]));
    }
}
#[test]
fn status_and_strict_metadata_match_go() {
    let Some(mut oracle) = Oracle::open() else {
        return;
    };
    for input in [
        vec![],
        vec![255],
        vec![0; 7],
        0_u64.to_be_bytes().to_vec(),
        77_u64.to_be_bytes().to_vec(),
        Status::new(u64::MAX, Bytes::from_static(b"\xff\0hello"))
            .encode()
            .to_vec(),
        Status::new(12, "unimplemented").encode().to_vec(),
        Status::new(0, "uncoded peer error").encode().to_vec(),
        Status::new(123456789, "opaque peer code").encode().to_vec(),
    ] {
        let result = oracle.query(json!({"op":"status","wire":hex(&input)}));
        let status = Status::decode(&input);
        assert_eq!(
            result.get("code").and_then(Value::as_u64).unwrap_or(0),
            status.code
        );
        assert_eq!(result["message"], hex(&status.message));
        assert_eq!(
            drpc::Error::Remote(status).code(),
            result.get("code").and_then(Value::as_u64).unwrap_or(0)
        );
    }
    let mut map = metadata::Metadata::new();
    map.insert(Bytes::from_static(b"a"), Bytes::from_static(b"b"));
    map.insert(Bytes::from_static(b"\xff"), Bytes::from_static(b"\0\xfe"));
    let valid = metadata::encode(&map).unwrap();
    map.insert(Bytes::from_static(b"\xff"), Bytes::from_static(b"\xfe\0"));
    let duplicate = [valid.as_ref(), &metadata::encode(&map).unwrap()].concat();
    assert_eq!(metadata::decode(&duplicate, duplicate.len()).unwrap(), map);
    let mut cases = vec![vec![], valid.to_vec(), duplicate];
    for cut in 1..valid.len() {
        cases.push(valid[..cut].to_vec());
    }
    for tag in 0..=255 {
        let mut data = valid.to_vec();
        data[0] = tag;
        cases.push(data);
    }
    for size in [122, 123, 127, 128, 16377, 16378, 16383, 16384] {
        let mut map = metadata::Metadata::new();
        map.insert(Bytes::from_static(b"k"), Bytes::from(vec![b'v'; size]));
        cases.push(metadata::encode(&map).unwrap().to_vec());
    }
    for input in cases {
        let result = oracle.query(json!({"op":"metadata","wire":hex(&input)}));
        let decoded = metadata::decode(&input, input.len());
        assert_eq!(
            decoded.is_err(),
            result["error"].as_bool().unwrap_or(false),
            "{}",
            hex(&input)
        );
        if let Ok(map) = decoded {
            let expected: std::collections::BTreeMap<_, _> =
                map.iter().map(|(k, v)| (hex(k), hex(v))).collect();
            assert_eq!(result["metadata"], json!(expected));
        }
    }
}
fn go_packets(result: &Value) -> Vec<Packet> {
    let packets: Vec<Expected> = result
        .get("packets")
        .map(|value| serde_json::from_value(value.clone()).unwrap())
        .unwrap_or_default();
    packets.iter().map(Expected::packet).collect()
}

#[test]
fn malformed_corpus_matches_go_except_documented_strictness() {
    let Some(mut oracle) = Oracle::open() else {
        return;
    };
    let cases = [
        vec![5, 1, 1, 0, 5, 1, 1, 0],
        vec![4, 1, 1, 0, 7, 1, 1, 0],
        vec![5, 0, 1, 0],
        vec![5, 1, 0, 0],
        vec![0x89, 1, 1, 0],
        vec![4, 1, 1, 1, 99, 5, 1, 2, 0],
    ];
    for input in cases {
        let result = oracle.query(json!({"op":"read","wire":hex(&input)}));
        let mut reader = Reader::new(Limits::default()).unwrap();
        reader.feed(&input).unwrap();
        let mut error = false;
        let mut packets = vec![];
        loop {
            match reader.next_packet() {
                Ok(Some(packet)) => packets.push(packet),
                Ok(None) => break,
                Err(_) => {
                    error = true;
                    break;
                }
            }
        }
        assert_eq!(packets, go_packets(&result), "{}", hex(&input));
        assert_eq!(
            error,
            result["error"].as_bool().unwrap_or(false),
            "{}",
            hex(&input)
        );
    }
}

#[test]
fn extreme_ids_at_limit_and_overlong_headers_have_explicit_policy() {
    let Some(mut oracle) = Oracle::open() else {
        return;
    };
    for id in [(1u64 << 63) - 1, 1 << 63, u64::MAX] {
        for size in [4096, 4097] {
            let packet = Packet {
                id: Id {
                    stream: id,
                    message: id,
                },
                kind: Kind::Message,
                control: false,
                data: vec![42; size].into(),
            };
            let bytes = encoded(packet.clone(), 8192);
            for chunk in [1, 4096, 8192] {
                let go =
                    oracle.query(json!({"op":"read","wire":hex(&bytes),"cap":4096,"chunk":chunk}));
                let mut rust = Reader::new(Limits {
                    max_frame: 4096,
                    max_packet: 4096,
                    max_buffer: 4127,
                })
                .unwrap();
                let mut error = false;
                let mut packets = Vec::new();
                for part in bytes.chunks(chunk) {
                    match rust.feed(part).and_then(|()| rust.next_packet()) {
                        Ok(Some(packet)) => packets.push(packet),
                        Ok(None) => {}
                        Err(_) => {
                            error = true;
                            break;
                        }
                    }
                }
                assert_eq!(packets, go_packets(&go));
                if size == 4096 {
                    assert_eq!(packets, std::slice::from_ref(&packet));
                }
                assert_eq!(error, size > 4096);
                assert_eq!(go["error"].as_bool().unwrap_or(false), size > 4096);
            }
        }
    }
    // Noncanonical ten-byte encoding of a one-byte payload length makes a
    // 31-byte header possible without allocating an impossibly large payload.
    let mut bytes = vec![5];
    append_varint(&mut bytes, u64::MAX);
    append_varint(&mut bytes, u64::MAX);
    bytes.extend_from_slice(&[0x81, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0]);
    bytes.push(42);
    let go = oracle.query(json!({"op":"read","wire":hex(&bytes),"cap":1,"chunk":1}));
    assert_eq!(go["error"], true); // Go's 28-byte guard fires before parse.
    let mut rust = Reader::new(Limits {
        max_frame: 1,
        max_packet: 1,
        max_buffer: 32,
    })
    .unwrap();
    rust.feed(&bytes).unwrap();
    assert_eq!(rust.next_packet().unwrap().unwrap().data.as_ref(), &[42]);
    // Go truncates overflow in the tenth byte; Rust deliberately rejects it.
    let mut bytes = vec![5];
    bytes.extend_from_slice(&[255, 255, 255, 255, 255, 255, 255, 255, 255, 2]);
    bytes.extend_from_slice(&[1, 0]);
    let go = oracle.query(json!({"op":"read","wire":hex(&bytes)}));
    assert!(!go["error"].as_bool().unwrap_or(false));
    assert!(parse_frame(&bytes, 4096).is_err());
}

#[test]
fn unknown_rpc_quoting_matches_go_for_every_unicode_scalar_and_raw_bytes() {
    let Some(mut oracle) = Oracle::open() else {
        return;
    };
    let mut check = |path: &[u8]| {
        let expected = oracle.query(json!({"op":"unknown-rpc", "wire":hex(path)}));
        let actual = Status::unknown_rpc(path);
        assert_eq!(expected.get("error"), None);
        assert_eq!(
            expected.get("code").and_then(Value::as_u64).unwrap_or(0),
            actual.code
        );
        let expected = unhex(expected["message"].as_str().unwrap());
        let mismatch = expected
            .iter()
            .zip(actual.message.iter())
            .position(|(a, b)| a != b);
        assert!(
            mismatch.is_none() && expected.len() == actual.message.len(),
            "unknown-RPC quote mismatch at byte {mismatch:?}; Go length {}, Rust length {}",
            expected.len(),
            actual.message.len()
        );
    };
    check(&(0..=255).collect::<Vec<u8>>());
    // Batch scalars to keep oracle traffic bounded while checking every table
    // boundary, unassigned scalar, noncharacter and printable character.
    for start in (0..=0x10ffff).step_by(4096) {
        let path: String = (start..(start + 4096).min(0x110000))
            .filter_map(char::from_u32)
            .collect();
        check(path.as_bytes());
    }
}

#[test]
fn go_counts_coalesced_bytes_against_the_current_frame_limit() {
    let Some(mut oracle) = Oracle::open() else {
        return;
    };
    let packet = |message, size| Packet {
        id: Id { stream: 1, message },
        kind: Kind::Message,
        control: false,
        data: vec![42; size].into(),
    };
    let expected = [packet(1, 4096), packet(2, 64)];
    let bytes = [
        encoded(expected[0].clone(), 4096),
        encoded(expected[1].clone(), 4096),
    ]
    .concat();
    for chunk in [1, 4096] {
        let go = oracle.query(json!({"op":"read","wire":hex(&bytes),"cap":4096,"chunk":chunk}));
        assert_eq!(go["error"].as_bool().unwrap_or(false), chunk == 4096);
        if chunk == 1 {
            assert_eq!(go_packets(&go), expected);
        }
        let mut reader = Reader::new(Limits {
            max_frame: 4096,
            max_packet: 4096,
            max_buffer: 4127,
        })
        .unwrap();
        let mut packets = vec![];
        for part in bytes.chunks(chunk) {
            let mut input = part;
            while !input.is_empty() {
                let n = reader.available().min(input.len());
                assert_ne!(n, 0);
                reader.feed(&input[..n]).unwrap();
                input = &input[n..];
                while let Some(p) = reader.next_packet().unwrap() {
                    packets.push(p);
                }
            }
        }
        assert_eq!(packets, expected);
    }
}
