//! HTTP protocol support for DRPC, separate from the byte transport runtime.
//!
//! Provides metadata headers, exact content-type selection, grpc-web framing,
//! bounded Twirp/grpc-web status encoding, and Tokio request-body decoding.
//! `service::Mux` dispatches unary and server-streaming HTTP requests to byte handlers.
//! Generated HTTP registration is still being implemented.
pub mod body;
pub mod encoding;
pub mod grpc_web;
pub mod metadata;
pub mod protocol;
pub mod request;
pub mod service;
pub mod status;
pub mod stream;
