use bytes::Bytes;
use std::{fmt, sync::Arc};

/// Code returned for unsupported RPCs and generated methods without an implementation.
/// Matches Go's `drpcerr.Unimplemented`; other peer codes remain opaque `u64` values.
pub const UNIMPLEMENTED: u64 = 12;

/// A peer-visible error. DRPC codes are opaque unsigned integers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Status {
    /// Zero means no code; [`UNIMPLEMENTED`] identifies unsupported RPCs.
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
    /// let error = Error::Remote(Status::new(UNIMPLEMENTED, "unknown RPC"));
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
