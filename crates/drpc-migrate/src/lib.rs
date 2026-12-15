//! Prefix adapters for sharing a listener between DRPC and other protocols.
//!
//! [`Header`] emits the migration preface lazily on the first write. [`Probe`]
//! reads it without losing partial progress if its future is dropped. Strip a
//! matched header with [`Probe::into_inner`]. Use [`Probe::into_replay`] to give
//! unmatched bytes back to another protocol.
//!
//! Each route in a [`Router`] has a bounded queue. `run` limits how many
//! connections can wait for inspection or delivery. The application controls
//! the number of routes.
//!
//! ```
//! use drpc_migrate::{Header, Probe, DRPC_HEADER};
//! use tokio::io::{AsyncReadExt, AsyncWriteExt};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> std::io::Result<()> {
//! let (io, peer) = tokio::io::duplex(32);
//! let mut client = Header::drpc(io);
//! client.write_all(b"hello").await?;
//! let mut probe = Probe::<_, 8>::new(peer);
//! assert_eq!(probe.read_prefix().await?, DRPC_HEADER);
//! let mut drpc_transport = probe.into_inner();
//! let mut payload = [0; 5];
//! drpc_transport.read_exact(&mut payload).await?;
//! assert_eq!(&payload, b"hello");
//! # Ok(())
//! # }
//! ```
#![forbid(unsafe_code)]

mod header;
mod prefix;
pub use header::Header;
pub use prefix::{PrefixReader, Probe};
mod router;
pub use router::{Options, Route, Router};

/// Go-compatible DRPC migration preface, distinct from HTTP, HTTP/2 and TLS.
pub const DRPC_HEADER: &[u8; 8] = b"DRPC!!!1";
