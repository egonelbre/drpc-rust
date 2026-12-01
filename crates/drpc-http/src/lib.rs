//! HTTP protocol support for DRPC, separate from the byte transport runtime.
//!
//! Memory use is allocation-conscious. Request, metadata, response and error
//! buffers have explicit limits; the HTTP server bounds concurrent requests.
//!
//! Provides metadata headers, exact content-type selection, grpc-web framing,
//! bounded Twirp/grpc-web status encoding, and Tokio request-body decoding.
//! `service::Mux` dispatches unary and server-streaming HTTP requests to byte handlers.
//! Typed services can use `drpc_build::configure_http()` and generated
//! `register_http`; custom byte handlers can register directly with [`service::Mux`].
//! The optional `json` feature supplies `encoding::SerdeJson` when enabled.
//!
//! The application supplies its HTTP server and owns request/body timeouts.
//! This example echoes raw bytes through the unary adapter and consumes the
//! returned body. A typed service should use its protobuf or JSON codec instead.
//!
//! ```
//! use bytes::Buf;
//! use drpc_http::service::Mux;
//! use http_body::Body as _;
//! use std::{future::poll_fn, pin::Pin};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let mut mux = Mux::new();
//! mux.register("/echo", |_, _, input| async move { Ok(input) })?;
//! let request = http::Request::builder()
//!     .uri("/echo")
//!     .header("content-type", "application/proto")
//!     .body(String::from("hello"))?;
//! let response = mux.handle(request).await?;
//! assert_eq!(response.status(), 200);
//! let mut body = response.into_body();
//! let mut output = Vec::new();
//! while let Some(frame) = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await {
//!     if let Ok(mut data) = frame?.into_data() {
//!         while data.has_remaining() {
//!             output.extend_from_slice(data.chunk());
//!             let count = data.chunk().len();
//!             data.advance(count);
//!         }
//!     }
//! }
//! assert_eq!(output, b"hello");
//! # Ok(())
//! # }
//! ```
#![forbid(unsafe_code)]
pub mod body;
pub mod encoding;
pub mod grpc_web;
pub mod metadata;
pub mod protocol;
// Request decoding is internal to `service::Mux`; the conformance feature
// exposes it to tests, fuzzing and benches without making it public API.
#[cfg(feature = "conformance")]
#[doc(hidden)]
pub mod request;
#[cfg(not(feature = "conformance"))]
mod request;
pub mod service;
pub mod status;
pub mod stream;
