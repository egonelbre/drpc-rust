//! Optional synchronous lifecycle and wire-I/O instrumentation.
use crate::Error;
use std::{fmt::Debug, sync::Arc, time::Duration};

/// Borrowed driver events. Message payloads and metadata are omitted;
/// error outcomes can contain peer-provided status text.
/// Stream IDs are local to a connection; attach a separate observer instance
/// to each connection when correlation is needed.
#[derive(Debug)]
#[non_exhaustive]
pub enum Event<'a> {
    /// The driver started polling its transport.
    Connected,
    /// An RPC acquired the connection's active-call slot.
    CallStarted {
        /// Connection-local stream ID.
        stream: u64,
        /// RPC path, borrowed only for this callback. It may contain arbitrary bytes.
        path: &'a [u8],
        /// Local endpoint initiating or serving the RPC.
        role: Role,
    },
    /// An RPC released its active-call slot. Normal completion waits for handler
    /// cleanup; supervisor abort can still be unwinding the handler task.
    CallFinished {
        /// Connection-local stream ID.
        stream: u64,
        /// First terminal outcome; may differ from a later connection error.
        result: &'a Result<(), Error>,
        /// Time since CallStarted, including pending I/O and handler cleanup.
        elapsed: Duration,
    },
    /// One outcome for an attempted soft cancellation.
    SoftCancelled {
        /// Connection-local stream ID.
        stream: u64,
        /// Whether the connection could be retained.
        outcome: CancelOutcome,
    },
    /// Bytes read from the transport, including wire headers and read-ahead.
    Read {
        /// Number of bytes in this successful read.
        bytes: usize,
    },
    /// Bytes accepted by the transport, including wire headers.
    Written {
        /// Number of bytes in this successful write.
        bytes: usize,
    },
    /// The driver released its transport. Abort may still be unwinding a handler.
    Disconnected {
        /// Reason for connection teardown.
        reason: &'a Error,
    },
}

/// Local endpoint's role in an RPC.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    /// Initiates the RPC.
    Client,
    /// Serves the RPC.
    Server,
}

/// Outcome of the driver's soft-cancellation attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CancelOutcome {
    /// Cancel flushed successfully; the transport can be reused.
    Clean,
    /// A busy or already-terminal write required immediate teardown.
    Busy,
    /// Invoke had not fully flushed, so no Cancel could be sent.
    BeforeInvoke,
    /// Grace or the idle Cancel write deadline expired.
    TimedOut,
    /// Transport failure or supervisor teardown interrupted cancellation.
    Failed,
}

/// A metrics or tracing sink called synchronously by the connection driver.
/// Implementations must return promptly and must not panic. Export expensive
/// work through a bounded, nonblocking queue. Core event delivery does not
/// allocate; any observer allocation is controlled by the application. With
/// unwinding enabled, a panicking observer is disabled for this connection.
pub trait Observer: Debug + Send + Sync + 'static {
    /// Record one event without blocking the driver.
    fn event(&self, event: &Event<'_>);
}

/// Structured `tracing` events, enabled by the optional `tracing` feature.
/// Supply an application-assigned connection ID for correlation. This sink
/// records success/failure but omits error text, message bodies and metadata.
#[cfg(feature = "tracing")]
#[derive(Debug)]
pub struct TracingObserver {
    /// Application-assigned connection identifier.
    pub connection: u64,
}

#[cfg(feature = "tracing")]
impl Observer for TracingObserver {
    fn event(&self, event: &Event<'_>) {
        let connection = self.connection;
        match event {
            Event::Connected => tracing::debug!(target: "drpc", connection, "connected"),
            Event::CallStarted { stream, path, role } => {
                tracing::debug!(target: "drpc", connection, stream, ?role, path = std::str::from_utf8(path).ok(), "call started");
            }
            Event::CallFinished {
                stream,
                result,
                elapsed,
            } => {
                tracing::debug!(target: "drpc", connection, stream, success = result.is_ok(), code = result.as_ref().err().map_or(0, Error::code), ?elapsed, "call finished");
            }
            Event::SoftCancelled { stream, outcome } => {
                tracing::debug!(target: "drpc", connection, stream, ?outcome, "soft cancel");
            }
            Event::Read { bytes } => {
                tracing::trace!(target: "drpc", connection, bytes, "read");
            }
            Event::Written { bytes } => {
                tracing::trace!(target: "drpc", connection, bytes, "written");
            }
            Event::Disconnected { .. } => {
                tracing::debug!(target: "drpc", connection, "disconnected");
            }
        }
    }
}

pub(crate) fn emit(observer: &mut Option<Arc<dyn Observer>>, event: Event<'_>) {
    if let Some(sink) = observer.as_ref()
        && std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| sink.event(&event))).is_err()
    {
        *observer = None;
    }
}
