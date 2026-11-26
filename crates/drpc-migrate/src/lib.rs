//! Prefix adapters for sharing a listener between DRPC and other protocols.
#![deny(missing_docs)]

mod header;
mod prefix;
pub use header::Header;
pub use prefix::{PrefixReader, Probe};
mod router;
pub use router::{Options, Route, Router};

/// Go-compatible DRPC migration preface, distinct from HTTP, HTTP/2 and TLS.
pub const DRPC_HEADER: &[u8; 8] = b"DRPC!!!1";
