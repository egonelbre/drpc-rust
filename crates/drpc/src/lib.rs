//! DRPC over Tokio transports. Wire compatibility is tested against Go DRPC.
#![forbid(unsafe_code)]
#![deny(missing_docs)]

mod error;
pub mod metadata;
pub use error::{Error, Status};
pub mod observe;
#[cfg(feature = "stats")]
pub mod stats;

#[cfg(feature = "conformance")]
#[doc(hidden)]
#[allow(missing_docs)]
pub mod wire;
#[cfg(not(feature = "conformance"))]
#[allow(dead_code)]
mod wire;

mod transport;

#[cfg(feature = "pool")]
mod accounting;
mod connection;
mod driver;
pub use connection::{
    CallOptions, Cancellation, Client, ConnectionOptions, RawStream, RecvHalf, SendHalf,
};
mod rpc;
pub use rpc::{RpcConnection, RpcRecv, RpcSend, RpcStream};

#[cfg(all(test, not(drpc_loom)))]
mod lifecycle_tests;
#[cfg(all(test, not(drpc_loom)))]
mod runtime_tests;

#[cfg(feature = "server")]
pub mod server;
#[cfg(feature = "server")]
pub use server::{Ctx, Mux, ServerOptions, serve_connection};
