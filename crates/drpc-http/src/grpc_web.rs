//! Bounded grpc-web binary frames and independently padded text frame output.
use base64::{Engine as _, engine::general_purpose::STANDARD};
use std::io::{self, Read as _, Write};

/// Go's message limit. Incoming messages may equal this size; outgoing messages
/// must be smaller. Trailer construction has an independent caller-supplied cap.
pub const MAX_MESSAGE_SIZE: usize = 4 << 20;

/// A borrowed frame with an inline header. Creating or writing a frame does not
/// allocate; the supplied writer may allocate its own output storage.
#[derive(Clone, Debug)]
pub struct Frame<'a> {
    header: [u8; 5],
    payload: &'a [u8],
}
impl<'a> Frame<'a> {
    /// Construct an outgoing data frame, enforcing Go's strict outgoing cap.
    pub fn message(payload: &'a [u8]) -> io::Result<Self> {
        Self::new(0, payload)
    }

    /// Construct an outgoing trailer, checking its cap before writing anything.
    pub fn trailer(payload: &'a [u8], max_size: usize) -> io::Result<Self> {
        if payload.len() > max_size {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        Self::new(128, payload)
    }

    pub(crate) fn new(flags: u8, payload: &'a [u8]) -> io::Result<Self> {
        if flags == 0 && payload.len() >= MAX_MESSAGE_SIZE {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let len = u32::try_from(payload.len()).map_err(|_| io::ErrorKind::InvalidInput)?;
        let bytes = len.to_be_bytes();
        Ok(Self {
            header: [flags, bytes[0], bytes[1], bytes[2], bytes[3]],
            payload,
        })
    }

    /// The five-byte framing header, stored inline separately from the payload.
    pub fn header(&self) -> &[u8; 5] {
        &self.header
    }

    /// The original borrowed payload.
    pub fn payload(&self) -> &'a [u8] {
        self.payload
    }

    /// Write a complete binary or base64 text frame. Short writes and interrupts
    /// are handled. An I/O error may leave partial output; discard that response
    /// rather than retrying this method. This is synchronous encoding for memory
    /// buffers or blocking writers; async HTTP transports should consume buffers
    /// or the separate header/payload through their Tokio-aware body API.
    ///
    /// Text encoding uses fixed stack scratch, without joining header and body.
    /// Each invocation emits its own padding, matching Go's per-frame encoding.
    pub fn write_to(&self, mut output: impl Write, text: bool) -> io::Result<()> {
        if !text {
            output.write_all(&self.header)?;
            return output.write_all(self.payload);
        }
        let mut input = self.header.as_slice().chain(self.payload);
        let mut raw = [0; 768];
        let mut encoded = [0; 1024];
        let mut remaining = self
            .payload
            .len()
            .checked_add(5)
            .ok_or(io::ErrorKind::InvalidInput)?;
        while remaining > 0 {
            let count = remaining.min(raw.len());
            input.read_exact(&mut raw[..count])?;
            let len = STANDARD
                .encode_slice(&raw[..count], &mut encoded)
                .map_err(|_| io::ErrorKind::InvalidData)?;
            output.write_all(&encoded[..len])?;
            remaining -= count;
        }
        Ok(())
    }
}

/// A complete borrowed input frame and the length consumed from its input.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Decoded<'a> {
    /// Raw flags. Go ignores these on requests, including the compression bit;
    /// callers must not interpret this as evidence that compression was decoded.
    pub flags: u8,
    /// Payload shared with the caller's input.
    pub payload: &'a [u8],
    /// Header plus payload length; trailing input belongs to subsequent frames.
    pub consumed: usize,
}

/// Inspect one binary frame without allocating. Incomplete input returns `None`;
/// once a header is available its length is checked before waiting for payload.
/// Caps above Go's 4 MiB input limit do not raise that limit. Text callers must
/// base64-decode before using this function. EOF with `None` is a truncated frame
/// unless the input is entirely empty.
pub fn decode(input: &[u8], max_size: usize) -> io::Result<Option<Decoded<'_>>> {
    let Some(header) = input.get(..5) else {
        return Ok(None);
    };
    let len = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
    if len > max_size.min(MAX_MESSAGE_SIZE) {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let Some(payload) = input.get(5..5 + len) else {
        return Ok(None);
    };
    Ok(Some(Decoded {
        flags: header[0],
        payload,
        consumed: 5 + len,
    }))
}
