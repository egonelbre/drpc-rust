//! Exact content-type dispatch used by Go's default HTTP adapter.

/// Message encoding selected at the HTTP edge.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Encoding {
    /// The service's binary message encoding (usually protobuf).
    Protobuf,
    /// The service's JSON encoding.
    Json,
}

/// A built-in DRPC HTTP protocol. Parameters and case are deliberately not
/// normalized: Go selects protocols by an exact content-type string match.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Protocol {
    /// One unframed request and response, with JSON error bodies.
    Twirp(Encoding),
    /// Framed messages followed by an in-body status trailer. Text responses
    /// base64-encode each frame separately, including its own padding.
    GrpcWeb {
        /// Message codec selected by the exact content type.
        encoding: Encoding,
        /// Whether frames use base64 text rather than binary bytes.
        text: bool,
    },
}
impl Protocol {
    /// Select Go's default protocol. Unknown, absent and parameterized content
    /// types fall back to binary Twirp, including `application/protobuf`.
    pub fn from_content_type(content_type: &[u8]) -> Self {
        match content_type {
            b"application/json" => Self::Twirp(Encoding::Json),
            b"application/grpc-web+proto" => Self::GrpcWeb {
                encoding: Encoding::Protobuf,
                text: false,
            },
            b"application/grpc-web+json" => Self::GrpcWeb {
                encoding: Encoding::Json,
                text: false,
            },
            b"application/grpc-web-text+proto" => Self::GrpcWeb {
                encoding: Encoding::Protobuf,
                text: true,
            },
            b"application/grpc-web-text+json" => Self::GrpcWeb {
                encoding: Encoding::Json,
                text: true,
            },
            _ => Self::Twirp(Encoding::Protobuf),
        }
    }

    /// Content type emitted on successful responses.
    pub fn content_type(self) -> &'static str {
        match self {
            Self::Twirp(Encoding::Protobuf) => "application/proto",
            Self::Twirp(Encoding::Json) => "application/json",
            Self::GrpcWeb {
                encoding: Encoding::Protobuf,
                text: false,
            } => "application/grpc-web+proto",
            Self::GrpcWeb {
                encoding: Encoding::Json,
                text: false,
            } => "application/grpc-web+json",
            Self::GrpcWeb {
                encoding: Encoding::Protobuf,
                text: true,
            } => "application/grpc-web-text+proto",
            Self::GrpcWeb {
                encoding: Encoding::Json,
                text: true,
            } => "application/grpc-web-text+json",
        }
    }

    /// Message encoding used by this protocol.
    pub fn encoding(self) -> Encoding {
        match self {
            Self::Twirp(encoding) | Self::GrpcWeb { encoding, .. } => encoding,
        }
    }
}
