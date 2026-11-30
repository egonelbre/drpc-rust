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

pub(crate) fn emit(observer: &mut Option<Arc<dyn Observer>>, event: Event<'_>) {
    if let Some(sink) = observer.as_ref()
        && std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| sink.event(&event))).is_err()
    {
        *observer = None;
    }
}
