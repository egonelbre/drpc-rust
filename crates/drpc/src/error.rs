use bytes::Bytes;
use std::{fmt, sync::Arc};

/// Code returned by generated methods without an implementation.
/// Matches Go's `drpcerr.Unimplemented`; other peer codes remain opaque `u64` values.
pub const UNIMPLEMENTED: u64 = 12;

/// A peer-visible error. DRPC codes are opaque unsigned integers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Status {
    /// Zero means no code; [`UNIMPLEMENTED`] identifies unimplemented methods.
    pub code: u64,
    /// Raw message bytes, preserving Go strings that are not UTF-8.
    pub message: Bytes,
}

impl Status {
    /// Construct a status without discarding non-UTF-8 message bytes.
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
        let mut message = b"protocol error: unknown rpc: ".to_vec();
        go_quote(&mut message, path);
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

/// Go's `%q` for a string. Unassigned code points are printed as is, where
/// Go's `unicode.IsPrint` would escape them.
fn go_quote(out: &mut Vec<u8>, input: &[u8]) {
    use std::io::Write;
    out.push(b'"');
    for chunk in input.utf8_chunks() {
        for c in chunk.valid().chars() {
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
            let _ = write!(out, "\\x{byte:02x}");
        }
    }
    out.push(b'"');
}

/// Go's `unicode.IsPrint` for non-ASCII: false for controls, format and
/// separator characters, surrogates and private use.
fn go_printable(c: char) -> bool {
    !(c.is_control()
        || matches!(c as u32,
            0xa0 | 0xad | 0x600..=0x605 | 0x61c | 0x6dd | 0x70f | 0x890..=0x891
            | 0x8e2 | 0x1680 | 0x180e | 0x2000..=0x200f | 0x2028..=0x202f
            | 0x205f..=0x2064 | 0x2066..=0x206f | 0x3000 | 0xe000..=0xf8ff
            | 0xfeff | 0xfff9..=0xfffb | 0x110bd | 0x110cd | 0x13430..=0x1343f
            | 0x1bca0..=0x1bca3 | 0x1d173..=0x1d17a | 0xe0001 | 0xe0020..=0xe007f
            | 0xf0000..))
}

impl fmt::Display for Status {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", String::from_utf8_lossy(&self.message))
    }
}
impl std::error::Error for Status {}

/// Failures from the transport, protocol, or local RPC lifecycle.
#[derive(Clone, Debug)]
pub enum Error {
    /// Invalid wire input. The connection must be discarded.
    Protocol(&'static str),
    /// An underlying transport failure.
    Transport(Arc<std::io::Error>),
    /// A peer-supplied status.
    Remote(Status),
    /// This endpoint terminated the stream by sending an error to its peer.
    ErrorSent,
    /// Explicit local cancellation.
    Cancelled,
    /// A call deadline elapsed.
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
    fn unknown_rpc_quotes_paths_like_go() {
        // Expected values come from Go's fmt.Sprintf("%q", path).
        for (path, quoted) in [
            (&b"/x\n"[..], r#""/x\n""#),
            (b"a\"b\\c", r#""a\"b\\c""#),
            (b"\x00\x7f\xff\xfe", r#""\x00\x7f\xff\xfe""#),
            ("π你好🌍".as_bytes(), "\"π你好🌍\""),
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
        }
    }
}
