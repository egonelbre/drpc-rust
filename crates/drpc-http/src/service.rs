//! Direct byte-oriented HTTP dispatch, without a DRPC loopback transport.
use crate::{
    body::{Body, Data, Reader},
    metadata,
    protocol::{Encoding, Protocol},
    request::RequestReader,
    status::{self, Failure},
};
use bytes::Bytes;
use drpc::{Cancellation, metadata::Metadata};
use http::{
    Request, Response,
    header::{CONTENT_TYPE, HeaderValue},
};
use std::{collections::HashMap, future::Future, io, pin::Pin};

pub use crate::request::Limits;

/// Handler-visible request context. Cancellation is signaled on handler completion
/// or when dispatch/the streaming body is dropped, including panic unwinding.
#[derive(Clone, Debug)]
pub struct Context {
    /// HTTP metadata, with Go-compatible binary strings and duplicate handling.
    pub metadata: Metadata,
    /// Lifecycle signal for work owned by this HTTP invocation.
    pub cancellation: Cancellation,
}

/// Owned peer-visible HTTP RPC error, including an optional raw Twirp code.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct RpcError {
    /// Opaque DRPC status; zero denotes an unspecified error code.
    pub code: u64,
    /// Optional named Twirp code. Takes precedence for textual codes only.
    pub twirp_code: Option<Bytes>,
    /// Error message as arbitrary Go string bytes.
    pub message: Bytes,
    pub(crate) size_limit: bool,
}
impl RpcError {
    /// Create an error without a named Twirp code.
    #[must_use]
    pub fn new(code: u64, message: impl Into<Bytes>) -> Self {
        Self {
            code,
            twirp_code: None,
            size_limit: false,
            message: message.into(),
        }
    }
    fn failure(&self) -> Failure<'_> {
        Failure {
            code: self.code,
            twirp_code: self.twirp_code.as_deref(),
            message: &self.message,
        }
    }
}
impl std::fmt::Display for RpcError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}", String::from_utf8_lossy(&self.message))
    }
}
impl std::error::Error for RpcError {}

impl From<drpc::Status> for RpcError {
    fn from(status: drpc::Status) -> Self {
        Self::new(status.code, status.message)
    }
}

/// Bounds for one HTTP invocation. The HTTP server owns connection limits,
/// header limits, request concurrency, deadlines and network transport policy.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub struct Options {
    /// Input body bounds.
    pub request: Limits,
    /// Aggregate encoded `X-Drpc-Metadata` bytes.
    pub metadata_bytes: usize,
    /// Number of metadata header values, including empty values.
    pub metadata_entries: usize,
    /// Maximum encoded response message, additionally capped at 4 MiB.
    pub response_bytes: usize,
    /// Maximum error body or trailer payload. Must be at least 256 bytes.
    pub error_bytes: usize,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            request: Limits::default(),
            metadata_bytes: 64 << 10,
            metadata_entries: 64,
            response_bytes: crate::grpc_web::MAX_MESSAGE_SIZE,
            error_bytes: 16 << 10,
        }
    }
}
type HandlerFuture = Pin<Box<dyn Future<Output = Result<Bytes, RpcError>> + Send>>;
type UnaryHandler = dyn Fn(Context, Encoding, Bytes, ResponseLimit) -> HandlerFuture + Send + Sync;
type StreamingHandler = dyn Fn(Context, Encoding, Bytes, crate::stream::Sender) -> crate::stream::HandlerFuture
    + Send
    + Sync;
enum Handler {
    Reject(RpcError),
    Unary(Box<UnaryHandler>),
    Streaming(Box<StreamingHandler>),
}
pub(crate) struct Cancel(pub(crate) Cancellation);
impl Drop for Cancel {
    fn drop(&mut self) {
        self.0.cancel();
    }
}
enum Dispatch {
    Unary(Bytes),
    Streaming(Body),
}

/// Encoded message limit for this HTTP handler and protocol.
#[derive(Clone, Copy, Debug)]
pub struct ResponseLimit {
    maximum: usize,
    message: &'static str,
}
impl ResponseLimit {
    fn new(protocol: Protocol, maximum: usize) -> Self {
        let wire = crate::grpc_web::MAX_MESSAGE_SIZE;
        if matches!(protocol, Protocol::GrpcWeb { .. }) && maximum >= wire {
            // Only grpc-web rejects equality at the wire limit.
            Self {
                maximum: wire - 1,
                message: "message too large",
            }
        } else {
            Self {
                maximum: maximum.min(wire),
                message: "response message too large",
            }
        }
    }

    /// Largest permitted encoded response, in bytes.
    pub fn maximum(self) -> usize {
        self.maximum
    }

    /// Reject a response before allocation. The sender can still try a smaller message.
    pub fn exceeded(self) -> RpcError {
        RpcError {
            size_limit: true,
            ..RpcError::new(0, self.message)
        }
    }

    /// Check the encoded size before allocating a response buffer.
    pub fn check(self, len: usize) -> Result<(), RpcError> {
        if len > self.maximum {
            return Err(self.exceeded());
        }
        Ok(())
    }
}

/// Register handlers before sharing the router. Handlers receive decoded
/// frame bytes and the selected message encoding; JSON/protobuf conversion stays
/// at the service edge. No transport or per-call task is spawned by this mux.
#[derive(Default)]
pub struct Mux {
    handlers: HashMap<Bytes, Handler>,
    options: Options,
}

impl Mux {
    /// An empty router with default limits.
    pub fn new() -> Self {
        Self::default()
    }
    /// An empty router with explicit limits.
    pub fn with_options(options: Options) -> io::Result<Self> {
        if options.error_bytes < 256 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        Ok(Self {
            handlers: HashMap::new(),
            options,
        })
    }
    /// Register a group of handlers together. The closure receives an empty
    /// router. If it returns an error or any path conflicts, this router stays
    /// unchanged.
    pub fn register_group(
        &mut self,
        register: impl FnOnce(&mut Self) -> Result<(), drpc::Error>,
    ) -> Result<(), drpc::Error> {
        let mut group = Self {
            options: self.options,
            ..Self::default()
        };
        register(&mut group)?;
        if group
            .handlers
            .keys()
            .any(|path| self.handlers.contains_key(path))
        {
            return Err(drpc::Error::Configuration("duplicate RPC path"));
        }
        self.handlers.extend(group.handlers);
        Ok(())
    }

    /// Reject requests for this path before polling the request body.
    /// Use this for methods whose streaming shape HTTP cannot support.
    pub fn register_rejection(
        &mut self,
        path: impl Into<Bytes>,
        error: RpcError,
    ) -> Result<(), drpc::Error> {
        self.insert(path.into(), Handler::Reject(error))
    }

    /// Register a unary path. Duplicate registration leaves the original handler
    /// intact. Paths use decoded URL bytes, as Go's `Request.URL.Path` does.
    pub fn register<F, Fut>(
        &mut self,
        path: impl Into<Bytes>,
        handler: F,
    ) -> Result<(), drpc::Error>
    where
        F: Fn(Context, Encoding, Bytes) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Bytes, RpcError>> + Send + 'static,
    {
        self.register_with_limit(path, move |ctx, encoding, bytes, _| {
            handler(ctx, encoding, bytes)
        })
    }

    /// Register a unary handler that can check the encoded response size
    /// before allocating its output buffer. The mux also checks the result.
    pub fn register_with_limit<F, Fut>(
        &mut self,
        path: impl Into<Bytes>,
        handler: F,
    ) -> Result<(), drpc::Error>
    where
        F: Fn(Context, Encoding, Bytes, ResponseLimit) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Bytes, RpcError>> + Send + 'static,
    {
        self.insert(
            path.into(),
            Handler::Unary(Box::new(move |ctx, encoding, bytes, limit| {
                Box::pin(handler(ctx, encoding, bytes, limit))
            })),
        )
    }

    /// Register a server-streaming handler. grpc-web responses own and poll the
    /// handler future; one queued message bounds backpressure. Twirp runs the
    /// same handler but permits only its first send, as Go does. Dropping either
    /// the dispatch future or returned body cancels all work owned by the call.
    pub fn register_stream<F, Fut>(
        &mut self,
        path: impl Into<Bytes>,
        handler: F,
    ) -> Result<(), drpc::Error>
    where
        F: Fn(Context, Encoding, Bytes, crate::stream::Sender) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), RpcError>> + Send + 'static,
    {
        self.insert(
            path.into(),
            Handler::Streaming(Box::new(move |ctx, encoding, bytes, sender| {
                Box::pin(handler(ctx, encoding, bytes, sender))
            })),
        )
    }

    fn insert(&mut self, path: Bytes, handler: Handler) -> Result<(), drpc::Error> {
        match self.handlers.entry(path) {
            std::collections::hash_map::Entry::Occupied(_) => {
                Err(drpc::Error::Configuration("duplicate RPC path"))
            }
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(handler);
                Ok(())
            }
        }
    }

    /// Handle a standard HTTP request body. Methods and unknown content types
    /// follow Go's permissive dispatch policy. Malformed metadata is discarded
    /// as in Go; exceeding metadata limits is rejected. Malformed body errors use
    /// a stable Rust message rather than platform-specific reader error strings.
    /// A path with invalid percent escapes gets Go's plain-text 400 response.
    ///
    /// Dropping this future cancels its context. Panics propagate to the caller
    /// while cancelling context; the HTTP server decides how to isolate them.
    /// I/O errors returned here represent local response construction failure,
    /// not a peer RPC error. A timeout around this future bounds request decoding
    /// and unary work. Streaming deadlines must also cover response body polling and drop the body
    /// on expiry.
    pub async fn handle<B>(&self, request: Request<B>) -> io::Result<Response<Body>>
    where
        B: http_body::Body<Data = Bytes> + Unpin,
        B::Error: std::error::Error + Send + Sync + 'static,
    {
        let (parts, body) = request.into_parts();
        // Go's net/http rejects invalid path escapes before any handler runs.
        let Ok(path) = metadata::decode_component(parts.uri.path().as_bytes()) else {
            let body = Body::new(Data::plain(Bytes::from_static(b"400 Bad Request")), None);
            return response_head(400, "text/plain; charset=utf-8", body);
        };
        let protocol = Protocol::from_content_type(
            parts
                .headers
                .get(CONTENT_TYPE)
                .map_or(b"", HeaderValue::as_bytes),
        );
        let result = async {
            let handler = self
                .handlers
                .get(path.as_ref())
                .ok_or_else(|| RpcError::new(0, drpc::Status::unknown_rpc(&path).message))?;
            let metadata = self.metadata(&parts.headers)?;
            let cancellation = Cancellation::new();
            let cancel = Cancel(cancellation.clone());
            let mut reader = RequestReader::new(Reader::new(body), protocol, self.options.request);
            let input = async {
                reader
                    .read()
                    .await
                    .map_err(|_| RpcError::new(0, "invalid HTTP request body"))?
                    .ok_or_else(|| RpcError::new(0, "missing request"))
            };
            let ctx = Context {
                metadata,
                cancellation,
            };
            let limit = ResponseLimit::new(protocol, self.options.response_bytes);
            let output = match handler {
                Handler::Reject(error) => return Err(error.clone()),
                Handler::Unary(handler) => {
                    let output = handler(ctx, protocol.encoding(), input.await?, limit).await?;
                    limit.check(output.len())?;
                    output
                }
                Handler::Streaming(handler) => {
                    let (sender, mut receiver) = crate::stream::Sender::channel(protocol, limit);
                    let future = handler(ctx, protocol.encoding(), input.await?, sender);
                    match protocol {
                        Protocol::GrpcWeb { text, .. } => {
                            let stream = crate::stream::StreamBody::new(
                                future,
                                receiver,
                                cancel,
                                text,
                                self.options.error_bytes,
                            );
                            return Ok(Dispatch::Streaming(Body::streaming(stream)));
                        }
                        Protocol::Twirp(_) => {
                            future.await?;
                            receiver.close();
                            receiver.recv().await.unwrap_or_default()
                        }
                    }
                }
            };
            Ok(Dispatch::Unary(output))
        }
        .await;
        match result {
            Ok(Dispatch::Streaming(body)) => response_head(200, protocol.content_type(), body),
            Ok(Dispatch::Unary(bytes)) => self.response(protocol, Ok(bytes)),
            Err(error) => self.response(protocol, Err(error)),
        }
    }

    fn metadata(&self, headers: &http::HeaderMap) -> Result<Metadata, RpcError> {
        match metadata::decode_borrowed(
            || {
                headers
                    .get_all("x-drpc-metadata")
                    .iter()
                    .map(HeaderValue::as_bytes)
            },
            self.options.metadata_bytes,
            self.options.metadata_entries,
        ) {
            // Go discards the whole collection if any escape is malformed.
            Err(metadata::Error::InvalidEscape) => Ok(Metadata::new()),
            Err(metadata::Error::LimitExceeded) => {
                Err(RpcError::new(0, "HTTP metadata limit exceeded"))
            }
            Ok(metadata) => Ok(metadata),
        }
    }

    fn response(
        &self,
        protocol: Protocol,
        result: Result<Bytes, RpcError>,
    ) -> io::Result<Response<Body>> {
        let (code, content_type, body) = match (protocol, result) {
            (Protocol::Twirp(_), Ok(bytes)) => (
                200,
                protocol.content_type(),
                Body::new(Data::plain(bytes), None),
            ),
            (Protocol::GrpcWeb { text, .. }, Ok(bytes)) => {
                let trailer = grpc_trailer_data(None, self.options.error_bytes, text)?;
                (
                    200,
                    protocol.content_type(),
                    Body::new(Data::framed(bytes, 0, text)?, Some(trailer)),
                )
            }
            (_, Err(error)) => match protocol {
                Protocol::Twirp(_) => {
                    let (code, output) =
                        error_body(&error, self.options.error_bytes, status::twirp)?;
                    (
                        code,
                        "application/json",
                        Body::new(Data::plain(output), None),
                    )
                }
                Protocol::GrpcWeb { text, .. } => {
                    let trailer = grpc_trailer_data(Some(&error), self.options.error_bytes, text)?;
                    (200, protocol.content_type(), Body::new(trailer, None))
                }
            },
        };
        response_head(code, content_type, body)
    }
}

fn response_head(code: u16, content_type: &'static str, body: Body) -> io::Result<Response<Body>> {
    let mut response = Response::new(body);
    *response.status_mut() =
        http::StatusCode::from_u16(code).map_err(|_| io::ErrorKind::InvalidData)?;
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
    Ok(response)
}

pub(crate) fn grpc_trailer_data(
    error: Option<&RpcError>,
    maximum: usize,
    text: bool,
) -> io::Result<Data> {
    let Some(error) = error else {
        return Data::framed(Bytes::from_static(b"grpc-status: 0\r\n"), 0x80, text);
    };
    let ((), output) = error_body(error, maximum, |failure, output, maximum| {
        status::grpc_trailer(Some(failure), output, maximum)
    })?;
    Data::framed(output, 0x80, text)
}

fn error_body<T>(
    error: &RpcError,
    maximum: usize,
    mut render: impl FnMut(Failure<'_>, &mut Vec<u8>, usize) -> io::Result<T>,
) -> io::Result<(T, Bytes)> {
    let fallback = Failure {
        code: 0,
        twirp_code: None,
        message: b"HTTP error response too large",
    };
    let mut output = Vec::new();
    // First shorten the message while preserving the caller's code. If the
    // code itself is too large, use the generic error. Propagate non-size errors.
    for failure in [
        error.failure(),
        Failure {
            message: fallback.message,
            ..error.failure()
        },
        fallback,
    ] {
        match render(failure, &mut output, maximum) {
            Ok(value) => return Ok((value, output.into())),
            Err(error) if error.kind() == io::ErrorKind::InvalidInput => {}
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidInput,
        "HTTP error response too large",
    ))
}
