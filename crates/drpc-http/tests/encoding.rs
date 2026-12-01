//! JSON codec round trips and message size limits.

#![cfg(feature = "json")]
use drpc_http::encoding::{JsonCodec, SerdeJson};

#[test]
fn serde_codec_round_trips_and_checks_input_output_bounds() {
    let value = vec!["value".to_owned(), "<&>\n".to_owned(), "é😀".to_owned()];
    let encoded = SerdeJson::encode(&value).unwrap();
    assert_eq!(
        <SerdeJson as JsonCodec<Vec<String>>>::decode(&encoded).unwrap(),
        value
    );
    assert!(<SerdeJson as JsonCodec<Vec<String>>>::decode(b"{bad}").is_err());
    let huge = "x".repeat(drpc_http::grpc_web::MAX_MESSAGE_SIZE);
    assert_eq!(
        SerdeJson::encode(&huge).unwrap_err().message,
        "message too large"
    );
    assert!(
        <SerdeJson as JsonCodec<String>>::decode(&vec![
            b' ';
            drpc_http::grpc_web::MAX_MESSAGE_SIZE + 1
        ])
        .is_err()
    );
}

#[test]
fn second_serialization_pass_cannot_bypass_the_output_cap() {
    struct Changing(std::cell::Cell<bool>);
    impl serde::Serialize for Changing {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            if self.0.replace(true) {
                serializer.serialize_str(&"x".repeat(drpc_http::grpc_web::MAX_MESSAGE_SIZE + 1))
            } else {
                serializer.serialize_str("small")
            }
        }
    }
    impl<'de> serde::Deserialize<'de> for Changing {
        fn deserialize<D: serde::Deserializer<'de>>(_: D) -> Result<Self, D::Error> {
            Err(serde::de::Error::custom("unused"))
        }
    }
    assert_eq!(
        SerdeJson::encode(&Changing(std::cell::Cell::new(false)))
            .unwrap_err()
            .message,
        "message too large"
    );
}

#[test]
fn float_encoding_preserves_the_decoded_value() {
    // Regression found by the HTTP framing/JSON fuzzer.
    let original = 1.1111111111111111e168_f64;
    let encoded = SerdeJson::encode(&original).unwrap();
    assert_eq!(
        <SerdeJson as JsonCodec<f64>>::decode(&encoded).unwrap(),
        original
    );
}
