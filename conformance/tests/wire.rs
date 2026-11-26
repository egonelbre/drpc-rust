use bytes::Bytes;
use drpc::{Status, metadata, wire::*};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader, Write},
    path::PathBuf,
    process::{Child, ChildStdin, ChildStdout, Command, Stdio},
};

fn hex(data: &[u8]) -> String {
    data.iter().map(|b| format!("{b:02x}")).collect()
}
fn unhex(text: &str) -> Vec<u8> {
    text.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|s| u8::from_str_radix(std::str::from_utf8(s).unwrap(), 16).unwrap())
        .collect()
}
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
    child: Child,
    input: ChildStdin,
    output: BufReader<ChildStdout>,
}
impl Oracle {
    fn open() -> Option<Self> {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .to_owned();
        let binary = root.join("target/conformance/go-oracle");
        if !binary.exists() {
            assert_ne!(
                std::env::var("DRPC_INTEROP").as_deref(),
                Ok("required"),
                "Go oracle missing; run scripts/prepare-go.sh"
            );
            eprintln!(
                "Skipping live Go comparison: run scripts/prepare-go.sh (checked-in golden vectors still run)"
            );
            return None;
        }
        let pin = std::fs::read_to_string(root.join("target/conformance/go-pin")).unwrap();
        assert_eq!(pin.trim(), "8bb742481cf5b1b30e73287e61a75173b81f4a39");
        let mut child = Command::new(binary)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let input = child.stdin.take().unwrap();
        let output = BufReader::new(child.stdout.take().unwrap());
        Some(Self {
            child,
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
        let _ = self.child.kill();
        let _ = self.child.wait();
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
        Status::new(u64::MAX, Bytes::from_static(b"\xff\0hello"))
            .encode()
            .to_vec(),
        Status::new(12, "unimplemented").encode().to_vec(),
    ] {
        let result = oracle.query(json!({"op":"status","wire":hex(&input)}));
        let status = Status::decode(&input);
        assert_eq!(
            result.get("code").and_then(Value::as_u64).unwrap_or(0),
            status.code
        );
        assert_eq!(result["message"], hex(&status.message));
    }
    let mut map = metadata::Metadata::new();
    map.insert(Bytes::from_static(b"a"), Bytes::from_static(b"b"));
    map.insert(Bytes::from_static(b"\xff"), Bytes::from_static(b"\0\xfe"));
    let valid = metadata::encode(&map);
    let mut cases = vec![
        vec![],
        valid.to_vec(),
        [valid.as_ref(), valid.as_ref()].concat(),
    ];
    for cut in 1..valid.len() {
        cases.push(valid[..cut].to_vec());
    }
    for tag in 0..=255 {
        let mut data = valid.to_vec();
        data[0] = tag;
        cases.push(data);
    }
    for input in cases {
        let result = oracle.query(json!({"op":"metadata","wire":hex(&input)}));
        let decoded = metadata::decode(&input, 4096);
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
        loop {
            match reader.next_packet() {
                Ok(Some(_)) => {}
                Ok(None) => break,
                Err(_) => {
                    error = true;
                    break;
                }
            }
        }
        assert_eq!(
            error,
            result["error"].as_bool().unwrap_or(false),
            "{}",
            hex(&input)
        );
    }
}
