use crate::go_printable::RANGES;
use bytes::Bytes;
use std::{fmt, sync::Arc};

/// Code returned by generated methods without an implementation.
/// Matches Go's `drpcerr.Unimplemented`; other peer codes remain opaque `u64` values.
pub const UNIMPLEMENTED: u64 = 12;

/// A peer-visible error. DRPC codes are opaque unsigned integers.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Status {
    /// Zero means no code; [`UNIMPLEMENTED`] identifies unimplemented methods.
    pub code: u64,
    /// Raw message bytes, preserving Go strings that are not UTF-8.
    pub message: Bytes,
}

impl Status {
    /// Construct a status without discarding non-UTF-8 message bytes.
    #[must_use]
    pub fn new(code: u64, message: impl Into<Bytes>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    /// Encode the big-endian code followed by the message bytes.
    pub fn encode(&self) -> Bytes {
        let mut out = Vec::with_capacity(8 + self.message.len());
        out.extend_from_slice(&self.code.to_be_bytes());
        out.extend_from_slice(&self.message);
        out.into()
    }

    /// The status Go's `drpcmux` sends for an unregistered path: no code and
    /// the message `protocol error: unknown rpc: "<path>"`.
    ///
    /// ```
    /// let status = drpc::Status::unknown_rpc(b"/x\n");
    /// assert_eq!(status.code, 0);
    /// assert_eq!(status.message, r#"protocol error: unknown rpc: "/x\n""#);
    /// ```
    pub fn unknown_rpc(path: &[u8]) -> Self {
        Self::unknown_rpc_bounded(path, usize::MAX)
    }

    pub(crate) fn unknown_rpc_bounded(path: &[u8], limit: usize) -> Self {
        let mut message = b"protocol error: unknown rpc: ".to_vec();
        go_quote(&mut message, path, limit);
        // A byte limit can split a UTF-8 character or an escape sequence.
        message.truncate(limit);
        Self::new(0, message)
    }

    /// Decode a peer status, including Go's synthetic status for short input.
    pub fn decode(data: &[u8]) -> Self {
        if data.len() < 8 {
            let mut message = data.to_vec();
            message.extend_from_slice(b" (drpcwire note: invalid error data)");
            return Self::new(0, message);
        }
        let mut code = [0; 8];
        code.copy_from_slice(&data[..8]);
        Self::new(u64::from_be_bytes(code), Bytes::copy_from_slice(&data[8..]))
    }
}

/// Go's `%q` for a string, using the oracle's printable classification.
fn go_quote(out: &mut Vec<u8>, input: &[u8], limit: usize) {
    use std::io::Write;
    out.push(b'"');
    for chunk in input.utf8_chunks() {
        for c in chunk.valid().chars() {
            if out.len() >= limit {
                return;
            }
            let _ = match c {
                '"' | '\\' => write!(out, "\\{c}"),
                '\x07' => write!(out, "\\a"),
                '\x08' => write!(out, "\\b"),
                '\x0c' => write!(out, "\\f"),
                '\n' => write!(out, "\\n"),
                '\r' => write!(out, "\\r"),
                '\t' => write!(out, "\\t"),
                '\x0b' => write!(out, "\\v"),
                c if c < ' ' || c == '\x7f' => write!(out, "\\x{:02x}", c as u32),
                c if !go_printable(c) => match c as u32 {
                    n @ ..0x10000 => write!(out, "\\u{n:04x}"),
                    n => write!(out, "\\U{n:08x}"),
                },
                c => write!(out, "{c}"),
            };
        }
        for byte in chunk.invalid() {
            if out.len() >= limit {
                return;
            }
            let _ = write!(out, "\\x{byte:02x}");
        }
    }
    out.push(b'"');
}

fn go_printable(c: char) -> bool {
    if c.is_ascii() {
        return c == ' ' || c.is_ascii_graphic();
    }
    let value = c as u32;
    let index = RANGES.partition_point(|&(_, end)| end < value);
    RANGES.get(index).is_some_and(|&(start, _)| start <= value)
}

impl fmt::Display for Status {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", String::from_utf8_lossy(&self.message))
    }
}
impl std::error::Error for Status {}

/// Failures from the transport, protocol, or local RPC lifecycle.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum Error {
    /// Invalid wire input. The connection must be discarded.
    Protocol(&'static str),
    /// An underlying transport failure.
    Transport(Arc<std::io::Error>),
    /// A peer-supplied status.
    Remote(Status),
    /// This endpoint terminated the stream by sending an error to its peer.
    ErrorSent,
    /// The local endpoint cancelled the call or the peer sent Cancel.
    Cancelled,
    /// The call deadline or the server idle timeout elapsed.
    Deadline,
    /// Connection shutdown has begun.
    Shutdown,
    /// The connection or stream was closed.
    Closed,
    /// The sending side is closed.
    SendClosed,
    /// Invalid local configuration or arguments.
    Configuration(&'static str),
    /// Typed message decoding failed.
    Decode(Arc<str>),
}
impl Error {
    /// Resolve a request write failure against the call's terminal result.
    /// A remote status or cancellation takes precedence over a local failure.
    #[must_use]
    pub fn prefer_peer(self, terminal: Option<&Self>) -> Self {
        match terminal {
            Some(peer @ (Self::Remote(_) | Self::Cancelled)) => peer.clone(),
            _ => self,
        }
    }

    /// Return the peer's opaque status code, or zero for a local failure.
    ///
    /// Zero also occurs in remote statuses: use the error variant to distinguish
    /// a peer error from a local transport, cancellation or decoding failure.
    /// This does not traverse error sources or assign gRPC codes to local errors.
    ///
    /// ```
    /// use drpc::{Error, Status, UNIMPLEMENTED};
    /// let error = Error::Remote(Status::new(UNIMPLEMENTED, "Unimplemented"));
    /// assert_eq!(error.code(), UNIMPLEMENTED);
    /// assert_eq!(Error::Deadline.code(), 0);
    /// ```
    pub const fn code(&self) -> u64 {
        match self {
            Self::Remote(status) => status.code,
            _ => 0,
        }
    }
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Protocol(s) | Self::Configuration(s) => f.write_str(s),
            Self::Transport(e) => e.fmt(f),
            Self::Remote(s) => s.fmt(f),
            Self::ErrorSent => f.write_str("stream terminated by sending error"),
            Self::Decode(s) => f.write_str(s),
            Self::Cancelled => f.write_str("call cancelled"),
            Self::Deadline => f.write_str("deadline exceeded"),
            Self::Shutdown => f.write_str("connection shutting down"),
            Self::Closed => f.write_str("stream or connection closed"),
            Self::SendClosed => f.write_str("send side closed"),
        }
    }
}
impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Transport(e) => Some(e.as_ref()),
            _ => None,
        }
    }
}
impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Self::Transport(Arc::new(e))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_rpc_quotes_only_the_status_prefix() {
        let path = vec![0xff; 65536];
        let status = Status::unknown_rpc_bounded(&path, 64);
        assert!(Vec::from(status.message).capacity() < 256);
    }

    #[test]
    fn unknown_rpc_quotes_paths_like_go() {
        // Expected values come from Go's fmt.Sprintf("%q", path).
        for (path, quoted) in [
            (&b"/x\n"[..], r#""/x\n""#),
            (b"a\"b\\c", r#""a\"b\\c""#),
            (b"\x00\x7f\xff\xfe", r#""\x00\x7f\xff\xfe""#),
            ("π你好🌍".as_bytes(), "\"π你好🌍\""),
            (
                "\u{378}\u{fdd0}\u{fffe}\u{1fffe}\u{10ffff}".as_bytes(),
                r#""\u0378\ufdd0\ufffe\U0001fffe\U0010ffff""#,
            ),
            (
                "\u{85}\u{200b}\u{feff}\u{ad}".as_bytes(),
                r#""\u0085\u200b\ufeff\u00ad""#,
            ),
            (b"\x07\x08\x0c\r\t\x0b\x1b", r#""\a\b\f\r\t\v\x1b""#),
        ] {
            let status = Status::unknown_rpc(path);
            assert_eq!(status.code, 0);
            let expected = format!("protocol error: unknown rpc: {quoted}");
            assert_eq!(status.message, expected.as_bytes());
            for limit in 0..=expected.len() {
                let bounded = Status::unknown_rpc_bounded(path, limit);
                assert_eq!(bounded.message, &expected.as_bytes()[..limit]);
            }
        }
    }
}
