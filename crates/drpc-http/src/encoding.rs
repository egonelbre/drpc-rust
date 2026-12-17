//! Message-specific JSON encoding at the HTTP edge.
use crate::service::{ResponseLimit, RpcError};
use bytes::Bytes;
use drpc::Status;

/// Stateless JSON conversion for one message type. Generated HTTP registration
/// accepts a codec implementing this trait for every unary/server-stream message.
/// Binary protobuf conversion remains in generated code; core DRPC is unaffected.
/// Implementations should enforce bounds before allocating large output buffers.
pub trait JsonCodec<M>: Send + Sync + 'static {
    /// Encode one JSON message.
    fn encode(message: &M) -> Result<Bytes, Status>;
    /// Encode within the configured response size. Override this method to
    /// enforce the limit before allocating. The default checks the final bytes.
    fn encode_with_limit(message: &M, limit: ResponseLimit) -> Result<Bytes, RpcError> {
        let output = Self::encode(message)?;
        if output.len() > limit.maximum() {
            return Err(limit.exceeded());
        }
        Ok(output)
    }
    /// Decode one complete JSON message.
    fn decode(input: &[u8]) -> Result<M, Status>;
}

/// Serde-backed JSON conversion, capped at 4 MiB. Use protobuf-JSON-compatible
/// Serde implementations (for example from pbjson-build) for protobuf messages;
/// plain derives do not implement protobuf's JSON mapping for all field types.
/// Encoding traverses Serialize twice to preflight size and reserve one output
/// buffer. Custom Serialize implementations may themselves allocate; the second
/// pass is also bounded if a custom serializer changes output between passes.
#[cfg(feature = "json")]
#[derive(Clone, Copy, Debug, Default)]
pub struct SerdeJson;

#[cfg(feature = "json")]
impl<M: serde::Serialize + serde::de::DeserializeOwned> JsonCodec<M> for SerdeJson {
    fn encode(message: &M) -> Result<Bytes, Status> {
        encode_json(message, crate::grpc_web::MAX_MESSAGE_SIZE).map_err(|error| {
            if error.kind() == std::io::ErrorKind::InvalidInput {
                Status::new(0, "message too large")
            } else {
                Status::new(0, error.to_string())
            }
        })
    }
    fn encode_with_limit(message: &M, limit: ResponseLimit) -> Result<Bytes, RpcError> {
        encode_json(message, limit.maximum()).map_err(|error| {
            if error.kind() == std::io::ErrorKind::InvalidInput {
                limit.exceeded()
            } else {
                RpcError::new(0, error.to_string())
            }
        })
    }
    fn decode(input: &[u8]) -> Result<M, Status> {
        if input.len() > crate::grpc_web::MAX_MESSAGE_SIZE {
            return Err(Status::new(0, "JSON message too large"));
        }
        serde_json::from_slice(input).map_err(|error| Status::new(0, error.to_string()))
    }
}

#[cfg(feature = "json")]
fn encode_json(message: &impl serde::Serialize, maximum: usize) -> std::io::Result<Bytes> {
    let mut output = Vec::new();
    crate::status::append_bounded(&mut output, maximum, |writer| {
        serde_json::to_writer(writer, message).map_err(std::io::Error::from)
    })?;
    Ok(output.into())
}
