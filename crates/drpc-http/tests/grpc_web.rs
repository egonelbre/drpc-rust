//! Binary and text grpc-web frame encoding.

use base64::{Engine as _, engine::general_purpose::STANDARD};
use drpc_http::grpc_web::{self, Frame, MAX_MESSAGE_SIZE};
use std::io::{self, Write};

#[test]
fn frames_borrow_payload_and_decode_without_consuming_trailing_frames() {
    for flags in 0..=255 {
        let wire = [flags, 0, 0, 0, 3, b'a', b'b', b'c', 255];
        for n in 0..8 {
            assert_eq!(grpc_web::decode(&wire[..n], 3).unwrap(), None);
        }
        let frame = grpc_web::decode(&wire, 3).unwrap().unwrap();
        assert_eq!(frame.flags, flags);
        assert_eq!(frame.payload, b"abc");
        assert_eq!(frame.payload.as_ptr(), wire[5..].as_ptr());
        assert_eq!(frame.consumed, 8);
        assert_eq!(
            grpc_web::decode(&wire, 2).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }
}

struct Short(Vec<u8>);
impl Write for Short {
    fn write(&mut self, input: &[u8]) -> io::Result<usize> {
        let n = input.len().min(1);
        self.0.extend_from_slice(&input[..n]);
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
#[test]
fn text_matches_binary_across_stack_chunks_and_short_writes() {
    for size in [0, 1, 2, 3, 761, 762, 763, 764, 765, 768, 1531, 4096] {
        let payload = vec![b'x'; size];
        let frame = Frame::message(&payload).unwrap();
        assert_eq!(frame.payload().as_ptr(), payload.as_ptr());
        let mut binary = Short(Vec::new());
        frame.write_to(&mut binary, false).unwrap();
        assert_eq!(&binary.0[..5], frame.header());
        let mut text = Short(Vec::new());
        frame.write_to(&mut text, true).unwrap();
        assert_eq!(STANDARD.decode(&text.0).unwrap(), binary.0);
        assert_eq!(STANDARD.encode(&binary.0).as_bytes(), text.0);
    }
}

#[test]
fn go_limits_are_asymmetric_and_checked_before_waiting_for_payload() {
    let payload = vec![0; MAX_MESSAGE_SIZE];
    assert!(Frame::message(&payload).is_err());
    assert!(Frame::message(&payload[..MAX_MESSAGE_SIZE - 1]).is_ok());
    let mut wire = vec![0, 0, 64, 0, 0];
    assert!(grpc_web::decode(&wire, usize::MAX).unwrap().is_none());
    wire.extend_from_slice(&payload);
    assert_eq!(
        grpc_web::decode(&wire, usize::MAX)
            .unwrap()
            .unwrap()
            .payload
            .len(),
        MAX_MESSAGE_SIZE
    );
    assert!(grpc_web::decode(&[0, 0, 64, 0, 1], usize::MAX).is_err());
    assert!(grpc_web::decode(&[0, 255, 255, 255, 255], usize::MAX).is_err());
    assert!(Frame::trailer(b"abcd", 3).is_err());
    assert_eq!(
        Frame::trailer(b"abcd", 4).unwrap().header(),
        &[128, 0, 0, 0, 4]
    );
}

#[test]
fn text_frames_pad_individually_and_writer_errors_propagate() {
    let mut output = Vec::new();
    let frame = Frame::message(b"ab").unwrap();
    frame.write_to(&mut output, true).unwrap();
    let split = output.len();
    frame.write_to(&mut output, true).unwrap();
    assert_eq!(&output[..split], &output[split..]);
    assert!(output[..split].ends_with(b"=="));
    for text in [false, true] {
        let mut output = [0; 2];
        assert_eq!(
            frame
                .write_to(output.as_mut_slice(), text)
                .unwrap_err()
                .kind(),
            io::ErrorKind::WriteZero
        );
    }
}
