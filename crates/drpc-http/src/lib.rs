//! HTTP protocol support for DRPC, separate from the byte transport runtime.
//!
//! Currently provides HTTP metadata encoding. Twirp and grpc-web dispatch are
//! being implemented separately; this crate does not yet expose an HTTP service.
pub mod metadata;
