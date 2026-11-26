#![no_main]
use base64::{Engine as _, engine::general_purpose::STANDARD};
use drpc_http::grpc_web::{self, Frame};
use libfuzzer_sys::fuzz_target;
fuzz_target!(|data: &[u8]| {
    if data.len() > 8192 {
        return;
    }
    if let Ok(Some(frame)) = grpc_web::decode(data, 4096) {
        assert!(frame.consumed <= data.len());
        assert_eq!(frame.payload, &data[5..frame.consumed]);
        assert_eq!(frame.flags, data[0]);
    }
    check_status(data);
    use drpc_http::encoding::{JsonCodec, SerdeJson};
    if let Ok(value) = <SerdeJson as JsonCodec<serde_json::Value>>::decode(data) {
        let encoded = SerdeJson::encode(&value).unwrap();
        assert_eq!(
            <SerdeJson as JsonCodec<serde_json::Value>>::decode(&encoded).unwrap(),
            value
        );
    }
    let frame = Frame::message(data).unwrap();
    let mut binary = Vec::new();
    frame.write_to(&mut binary, false).unwrap();
    let parsed = grpc_web::decode(&binary, 8192).unwrap().unwrap();
    assert_eq!(parsed.payload, data);
    assert_eq!(parsed.consumed, binary.len());
    let mut text = Vec::new();
    frame.write_to(&mut text, true).unwrap();
    assert_eq!(STANDARD.encode(&binary).as_bytes(), text);
});

fn check_status(data: &[u8]) {
    use drpc_http::status::{self, Failure};
    let code = data
        .get(..8)
        .map_or(0, |bytes| u64::from_be_bytes(bytes.try_into().unwrap()));
    let name = if data.first().is_none_or(|byte| byte & 1 == 0) {
        Some(&data[..data.len() / 2])
    } else {
        None
    };
    let failure = Failure {
        code,
        twirp_code: name,
        message: data,
    };
    // JSON can expand every name and message byte to six bytes.
    let cap = 6 * (data.len() + name.map_or(0, <[u8]>::len)) + 128;
    let mut output = Vec::new();
    status::twirp(failure, &mut output, cap).unwrap();
    let json: serde_json::Value = serde_json::from_slice(&output).unwrap();
    assert!(json["msg"].is_string());
    if let Ok(message) = std::str::from_utf8(data) {
        assert_eq!(json["msg"], message);
    }
    match name {
        Some(bytes) => {
            if let Ok(name) = std::str::from_utf8(bytes) {
                assert_eq!(json["code"], name);
            }
        }
        None => {
            let expected = if code == 0 {
                "unknown".into()
            } else {
                format!("drpcerr({code})")
            };
            assert_eq!(json["code"], expected);
        }
    }
    let len = output.len();
    output.clear();
    assert!(status::twirp(failure, &mut output, len - 1).is_err());
    assert!(output.is_empty());
    status::grpc_trailer(Some(failure), &mut output, cap).unwrap();
    assert_eq!(
        output
            .windows(2)
            .filter(|window| *window == b"\r\n")
            .count(),
        3
    );
    let len = output.len();
    output.clear();
    assert!(status::grpc_trailer(Some(failure), &mut output, len - 1).is_err());
    assert!(output.is_empty());
}
