//! HTTP protocol support for DRPC, separate from the byte transport runtime.
//!
//! Provides metadata headers, exact content-type selection, grpc-web framing,
//! and bounded Twirp/grpc-web status encoding.
//! Request dispatch is still being implemented; there is no HTTP service yet.
pub mod grpc_web;
pub mod metadata;
pub mod protocol;
pub mod status;
