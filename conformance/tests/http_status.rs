mod support;
use drpc_http::{
    grpc_web::Frame,
    protocol::Protocol,
    status::{self, Failure},
};
use support::oracle::check_oracle;

#[derive(Debug, serde::Deserialize)]
struct Vector {
    code: u64,
    name: Option<String>,
    message: String,
    input_type: String,
    output_type: String,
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
async fn http_status_matches_pinned_go() {
    check_oracle(
        "http-status",
        include_bytes!("../vectors/http-status.jsonl"),
    )
    .await;

    let mut count = 0;
    for line in include_str!("../vectors/http-status.jsonl").lines() {
        let vector: Vector = serde_json::from_str(line).unwrap();
        let message = unhex(&vector.message);
        let name = vector.name.as_deref().map(unhex);
        let failure = Failure {
            code: vector.code,
            twirp_code: name.as_deref(),
            message: &message,
        };
        let protocol = Protocol::from_content_type(vector.input_type.as_bytes());
        let mut output = Vec::new();
        match protocol {
            Protocol::Twirp(_) => {
                assert_eq!(
                    status::twirp(failure, &mut output, 4096).unwrap(),
                    vector.status
                );
                assert_eq!(vector.output_type, "application/json");
            }
            Protocol::GrpcWeb { text, .. } => {
                assert_eq!(vector.status, 200);
                assert_eq!(vector.output_type, protocol.content_type());
                let mut trailer = Vec::new();
                status::grpc_trailer(Some(failure), &mut trailer, 4096).unwrap();
                Frame::trailer(&trailer, 4096)
                    .unwrap()
                    .write_to(&mut output, text)
                    .unwrap();
            }
        }
        assert_eq!(output, unhex(&vector.body), "{vector:?}");
        count += 1;
    }
    assert_eq!(count, 117);
}
