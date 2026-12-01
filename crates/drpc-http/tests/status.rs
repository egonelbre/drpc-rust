//! HTTP status codes and error serialization.

use drpc_http::status::{self, Failure};

#[test]
fn go_json_escapes_binary_and_html_without_merging_invalid_bytes() {
    let failure = Failure {
        code: u64::MAX,
        twirp_code: None,
        message: b"\xf0\x80\x80<>&\n\x00\"\\",
    };
    let mut out = Vec::new();
    assert_eq!(status::twirp(failure, &mut out, 1024).unwrap(), 500);
    assert_eq!(out, b"{\n    \"code\": \"drpcerr(18446744073709551615)\",\n    \"msg\": \"\xef\xbf\xbd\xef\xbf\xbd\xef\xbf\xbd\\u003c\\u003e\\u0026\\n\\u0000\\\"\\\\\"\n}");
}

#[test]
fn named_twirp_codes_override_numeric_names_but_not_grpc_status() {
    let failure = Failure {
        code: 12,
        twirp_code: Some(b"not_found"),
        message: b" \r\n\tx\r\ny\t ",
    };
    let mut out = Vec::new();
    assert_eq!(status::twirp(failure, &mut out, 1024).unwrap(), 404);
    out.clear();
    status::grpc_trailer(Some(failure), &mut out, 1024).unwrap();
    assert_eq!(
        out,
        b"grpc-status: 12\r\ngrpc-code: not_found\r\ngrpc-message: x  y\r\n"
    );
    out.clear();
    status::grpc_trailer(None, &mut out, 1024).unwrap();
    assert_eq!(out, b"grpc-status: 0\r\n");
    out.clear();
    status::grpc_trailer(
        Some(Failure {
            code: 0,
            twirp_code: Some(b""),
            message: b"\xff",
        }),
        &mut out,
        1024,
    )
    .unwrap();
    assert_eq!(
        out,
        b"grpc-status: 2\r\ngrpc-code: \r\ngrpc-message: \xff\r\n"
    );
}

#[test]
fn bounds_count_encoded_bytes_and_rejection_preserves_existing_output() {
    let failure = Failure {
        code: 0,
        twirp_code: Some(b"bad\r\ncode"),
        message: b"\x00\xff\tvalue",
    };
    for grpc in [false, true] {
        let render = |out: &mut Vec<u8>, cap| {
            if grpc {
                status::grpc_trailer(Some(failure), out, cap)
            } else {
                status::twirp(failure, out, cap).map(|_| ())
            }
        };
        let mut expected = Vec::new();
        render(&mut expected, 1024).unwrap();
        let mut out = b"prefix".to_vec();
        assert!(render(&mut out, expected.len() - 1).is_err());
        assert_eq!(out, b"prefix");
        render(&mut out, expected.len()).unwrap();
        assert_eq!(&out[6..], expected);
    }
}

#[test]
fn maximum_fuzz_input_needs_more_than_64_kib_after_json_escaping() {
    let bytes = [0; 8192];
    let failure = Failure {
        code: 0,
        twirp_code: Some(&bytes[..4096]),
        message: &bytes,
    };
    let mut output = Vec::new();
    assert!(status::twirp(failure, &mut output, 65536).is_err());
    assert!(output.is_empty());
    let cap = 6 * (8192 + 4096) + 128;
    status::twirp(failure, &mut output, cap).unwrap();
    assert!(output.len() > 65536);
}
