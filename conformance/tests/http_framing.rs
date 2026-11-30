mod support;
use drpc_http::{grpc_web::Frame, protocol::Protocol};
use support::oracle::check_oracle;

#[derive(Debug, serde::Deserialize)]
struct Vector {
    input_type: String,
    output_type: String,
    size: usize,
    count: usize,
    status: u16,
    body: String,
}
fn unhex(value: &str) -> Vec<u8> {
    assert_eq!(value.len() % 2, 0);
    value
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}

#[tokio::test]
async fn http_framing_matches_pinned_go() {
    check_oracle(
        "http-framing",
        include_bytes!("../vectors/http-framing.jsonl"),
    )
    .await;

    let mut count = 0;
    for line in include_str!("../vectors/http-framing.jsonl").lines() {
        let vector: Vector = serde_json::from_str(line).unwrap();
        let protocol = Protocol::from_content_type(vector.input_type.as_bytes());
        assert_eq!(protocol.content_type(), vector.output_type);
        assert_eq!(vector.status, 200);
        let payload = vec![b'x'; vector.size];
        let mut output = Vec::new();
        match protocol {
            Protocol::Twirp(_) => {
                assert_eq!(vector.count, 1);
                output.extend_from_slice(&payload);
            }
            Protocol::GrpcWeb { text, .. } => {
                assert_eq!(vector.count, 2);
                for _ in 0..vector.count {
                    Frame::message(&payload)
                        .unwrap()
                        .write_to(&mut output, text)
                        .unwrap();
                }
                Frame::trailer(b"grpc-status: 0\r\n", 100)
                    .unwrap()
                    .write_to(&mut output, text)
                    .unwrap();
            }
        }
        assert_eq!(
            output,
            unhex(&vector.body),
            "{} size {}",
            vector.input_type,
            vector.size
        );
        count += 1;
    }
    assert_eq!(count, 50);
}
