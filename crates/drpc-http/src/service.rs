//! Direct byte-oriented HTTP dispatch, without a DRPC loopback transport.
use crate::{
    body::{Body, Data, Reader},
    metadata,
    protocol::{Encoding, Protocol},
    request::{Limits, RequestReader},
    status::{self, Failure},
};
use bytes::Bytes;
use drpc::{Cancellation, metadata::Metadata};
use http::{
    Request, Response,
    header::{CONTENT_TYPE, HeaderValue},
};
use std::{borrow::Cow, collections::HashMap, future::Future, io, pin::Pin};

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
pub struct RpcError {
    /// Opaque DRPC status; zero denotes an unspecified error code.
    pub code: u64,
    /// Optional named Twirp code. Takes precedence for textual codes only.
    pub twirp_code: Option<Bytes>,
    /// Error message as arbitrary Go string bytes.
    pub message: Bytes,
}
impl RpcError {
    /// Create an error without a named Twirp code.
    pub fn new(code: u64, message: impl Into<Bytes>) -> Self {
        Self {
            code,
            twirp_code: None,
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
type UnaryHandler = dyn Fn(Context, Encoding, Bytes) -> HandlerFuture + Send + Sync;
type StreamingHandler = dyn Fn(Context, Encoding, Bytes, crate::stream::Sender) -> crate::stream::HandlerFuture
    + Send
    + Sync;
enum Handler {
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
        let path = path.into();
        if self.handlers.contains_key(&path) {
            return Err(drpc::Error::Configuration("duplicate RPC path"));
        }
        self.handlers.insert(
            path,
            Handler::Unary(Box::new(move |ctx, encoding, bytes| {
                Box::pin(handler(ctx, encoding, bytes))
            })),
        );
        Ok(())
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
        let path = path.into();
        if self.handlers.contains_key(&path) {
            return Err(drpc::Error::Configuration("duplicate RPC path"));
        }
        self.handlers.insert(
            path,
            Handler::Streaming(Box::new(move |ctx, encoding, bytes, sender| {
                Box::pin(handler(ctx, encoding, bytes, sender))
            })),
        );
        Ok(())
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
            let input = reader
                .read()
                .await
                .map_err(|_| RpcError::new(0, "invalid HTTP request body"))?
                .ok_or_else(|| RpcError::new(0, "missing request"))?;
            let ctx = Context {
                metadata,
                cancellation,
            };
            let output = match handler {
                Handler::Unary(handler) => handler(ctx, protocol.encoding(), input).await?,
                Handler::Streaming(handler) => {
                    let unary = matches!(protocol, Protocol::Twirp(_));
                    let (sender, mut receiver) =
                        crate::stream::Sender::channel(self.options.response_bytes, unary);
                    let future = handler(ctx, protocol.encoding(), input, sender);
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
            let cap = self
                .options
                .response_bytes
                .min(crate::grpc_web::MAX_MESSAGE_SIZE);
            if output.len() > cap
                || (matches!(protocol, Protocol::GrpcWeb { .. })
                    && output.len() == crate::grpc_web::MAX_MESSAGE_SIZE)
            {
                return Err(RpcError::new(0, "response message too large"));
            }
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
        let values = headers.get_all("x-drpc-metadata");
        let mut bytes = 0usize;
        let mut count = 0usize;
        let mut valid = true;
        for value in &values {
            count += 1;
            bytes = bytes
                .checked_add(value.as_bytes().len())
                .filter(|n| *n <= self.options.metadata_bytes)
                .ok_or_else(|| RpcError::new(0, "HTTP metadata limit exceeded"))?;
            if count > self.options.metadata_entries {
                return Err(RpcError::new(0, "HTTP metadata limit exceeded"));
            }
            valid &= metadata::validate_entry(value.as_bytes()).is_ok();
        }
        let mut metadata = Metadata::new();
        if !valid {
            return Ok(metadata);
        }
        for value in &values {
            let entry = metadata::decode_entry(value.as_bytes())
                .map_err(|_| RpcError::new(0, "invalid HTTP metadata"))?;
            let owned = |field: Cow<'_, [u8]>| match field {
                Cow::Borrowed(b) => Bytes::copy_from_slice(b),
                Cow::Owned(b) => Bytes::from(b),
            };
            metadata.insert(owned(entry.key), owned(entry.value));
        }
        Ok(metadata)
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
                    Body::new(Data::framed(bytes, false, text)?, Some(trailer)),
                )
            }
            (_, Err(error)) => {
                let mut output = Vec::new();
                let fallback = RpcError::new(0, "HTTP error response too large");
                match protocol {
                    Protocol::Twirp(_) => {
                        let code = match status::twirp(
                            error.failure(),
                            &mut output,
                            self.options.error_bytes,
                        ) {
                            Ok(code) => code,
                            // Keep the named code; a custom name too long to
                            // fit falls back to the generic error.
                            Err(e) if e.kind() == io::ErrorKind::InvalidInput => status::twirp(
                                Failure {
                                    message: &fallback.message,
                                    ..error.failure()
                                },
                                &mut output,
                                self.options.error_bytes,
                            )
                            .or_else(|_| {
                                status::twirp(
                                    fallback.failure(),
                                    &mut output,
                                    self.options.error_bytes,
                                )
                            })?,
                            Err(e) => return Err(e),
                        };
                        (
                            code,
                            "application/json",
                            Body::new(Data::plain(output.into()), None),
                        )
                    }
                    Protocol::GrpcWeb { text, .. } => {
                        let trailer =
                            grpc_trailer_data(Some(&error), self.options.error_bytes, text)?;
                        (200, protocol.content_type(), Body::new(trailer, None))
                    }
                }
            }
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
        return Data::framed(Bytes::from_static(b"grpc-status: 0\r\n"), true, text);
    };
    let mut output = Vec::new();
    match status::grpc_trailer(Some(error.failure()), &mut output, maximum) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::InvalidInput => {
            let fallback = RpcError::new(0, "HTTP error response too large");
            let named = Failure {
                message: &fallback.message,
                ..error.failure()
            };
            status::grpc_trailer(Some(named), &mut output, maximum).or_else(|_| {
                status::grpc_trailer(Some(fallback.failure()), &mut output, maximum)
            })?;
        }
        Err(e) => return Err(e),
    }
    Data::framed(output.into(), true, text)
}
