//! Semantic decisions for streams and connection packet routing.
//!
//! This function has no I/O or owned payloads. The driver applies its effects
//! and retains responsibility for I/O, timer registration and completion signals.
use crate::wire::Kind;

#[derive(Clone, Copy, Default)]
pub(crate) struct State {
    pub send_closed: bool,
    pub receive_closed: bool,
    pub terminal: bool,
}

#[cfg(feature = "server")]
#[derive(Clone, Copy)]
pub(crate) enum HandlerResult {
    Success,
    Error,
    Panicked,
    Aborted,
}

#[derive(Clone, Copy)]
pub(crate) enum Event {
    Local(Kind),
    Supervise {
        stopped: bool,
        draining: bool,
        requested: bool,
    },
    DrainTimer {
        active: bool,
        expired: bool,
    },
    #[cfg(feature = "server")]
    IdleTimer {
        active: bool,
        expired: bool,
    },
    CancelTimer {
        expired: bool,
    },
    Admit {
        abandoned: bool,
        cancelled: bool,
        expired: bool,
    },
    Route {
        server: bool,
        active: bool,
        order: std::cmp::Ordering,
    },
    #[cfg(feature = "server")]
    Handler(HandlerResult),
    #[cfg(feature = "server")]
    Accept {
        kind: Kind,
        draining: bool,
    },
    Flushed(Kind),
    SendResult {
        failed: bool,
        interrupted: bool,
        remote_cancelled: bool,
    },
    Remote {
        kind: Kind,
        control: bool,
    },
    Progress {
        boundary: bool,
        remote_stop: bool,
        cancelling: bool,
        cancel_pending: bool,
    },
    Finish {
        pending: bool,
        inbound: bool,
        handler: bool,
        fatal: bool,
    },
    Cancel {
        invoked: bool,
        pending: bool,
        soft: bool,
        grace: bool,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Effect {
    Ignore,
    StopExisting,
    StartDrain,
    StopShutdown,
    #[cfg(feature = "server")]
    StopIdle,
    CancelTimedOut,
    Send,
    SendClosed,
    CloseSend,
    Close,
    ErrorSent,
    Deliver,
    ReceiveClosed,
    RemoteClosed,
    RemoteError,
    RemoteCancel,
    Protocol(&'static str),
    HardCancel,
    CancelBeforeInvoke,
    CancelTerminal,
    CancelBusy,
    SoftCancel,
    DiscardRemote,
    WriteCancel,
    Finish,
    InvokeReady,
    MetadataReady,
    CancelComplete,
    SendComplete,
    SendCancelled,
    SendInterrupted,
    SendFailed,
    Admit,
    RejectCancelled,
    RejectDeadline,
    RouteCurrent,
    RouteAccept,
    RouteInterrupt,
    #[cfg(feature = "server")]
    AcceptMetadata,
    #[cfg(feature = "server")]
    AcceptInvoke,
    #[cfg(feature = "server")]
    RejectInvoke,
    #[cfg(feature = "server")]
    Handler {
        send: Option<Kind>,
        fatal: bool,
    },
}

pub(crate) fn transition(state: State, event: Event) -> Effect {
    use Effect::*;
    match event {
        Event::Supervise {
            stopped,
            draining,
            requested,
        } => {
            if stopped {
                StopExisting
            } else if requested && !draining {
                StartDrain
            } else {
                Ignore
            }
        }
        Event::DrainTimer { active, expired } => {
            if !active || expired {
                StopShutdown
            } else {
                Ignore
            }
        }
        #[cfg(feature = "server")]
        Event::IdleTimer { active, expired } => {
            if !active && expired {
                StopIdle
            } else {
                Ignore
            }
        }
        Event::CancelTimer { expired } => {
            if expired {
                CancelTimedOut
            } else {
                Ignore
            }
        }
        Event::Admit {
            abandoned,
            cancelled,
            expired,
        } => {
            if abandoned {
                Ignore
            } else if cancelled {
                RejectCancelled
            } else if expired {
                RejectDeadline
            } else {
                Admit
            }
        }
        Event::Route {
            server,
            active,
            order,
        } => {
            use std::cmp::Ordering::*;
            match (server, active, order) {
                (_, _, Less) | (_, false, Equal) => Ignore,
                (_, true, Equal) => RouteCurrent,
                (true, false, Greater) => RouteAccept,
                (true, true, Greater) => RouteInterrupt,
                (false, false, Greater) => Protocol("packet for unopened stream"),
                (false, true, Greater) => Protocol("unexpected stream ID"),
            }
        }
        #[cfg(feature = "server")]
        Event::Accept { kind, draining } => match kind {
            Kind::InvokeMetadata => AcceptMetadata,
            Kind::Invoke if draining => RejectInvoke,
            Kind::Invoke => AcceptInvoke,
            Kind::Reserved
            | Kind::Message
            | Kind::Error
            | Kind::Cancel
            | Kind::Close
            | Kind::CloseSend
            | Kind::Unknown(_) => Protocol("expected invoke"),
        },
        #[cfg(feature = "server")]
        Event::Handler(result) => {
            use HandlerResult::*;
            let fatal = match result {
                Panicked => true,
                Aborted => !state.terminal,
                Success | Error => false,
            };
            let send = if state.terminal {
                None
            } else {
                Some(match result {
                    Success => Kind::CloseSend,
                    Error | Panicked | Aborted => Kind::Error,
                })
            };
            Handler { send, fatal }
        }
        Event::Flushed(kind) => match kind {
            Kind::Invoke => InvokeReady,
            Kind::InvokeMetadata => MetadataReady,
            Kind::Cancel => CancelComplete,
            Kind::Reserved
            | Kind::Message
            | Kind::Error
            | Kind::Close
            | Kind::CloseSend
            | Kind::Unknown(_) => Ignore,
        },
        Event::SendResult {
            failed,
            interrupted,
            remote_cancelled,
        } => {
            if remote_cancelled {
                SendCancelled
            } else if failed {
                SendFailed
            } else if interrupted {
                SendInterrupted
            } else {
                SendComplete
            }
        }
        Event::Progress {
            boundary,
            remote_stop,
            cancelling,
            cancel_pending,
        } => {
            if !boundary || !(remote_stop || (cancelling && !cancel_pending)) {
                Ignore
            } else if cancelling {
                WriteCancel
            } else {
                DiscardRemote
            }
        }
        Event::Finish {
            pending,
            inbound,
            handler,
            fatal,
        } => {
            if !state.terminal || pending || inbound || handler {
                Ignore
            } else if fatal {
                Protocol("handler panicked")
            } else {
                Finish
            }
        }
        // Terminal streams still own pending I/O. Cancellation must close
        // that transport rather than abandon the write/flush barrier.
        Event::Cancel {
            invoked,
            pending,
            soft,
            grace,
        } => {
            if state.terminal && !pending {
                Ignore
            } else if !soft {
                HardCancel
            } else if !invoked {
                CancelBeforeInvoke
            } else if state.terminal {
                CancelTerminal
            } else if pending && !grace {
                CancelBusy
            } else {
                SoftCancel
            }
        }
        Event::Local(_) | Event::Remote { .. } if state.terminal => Ignore,
        Event::Local(kind) => match kind {
            Kind::Message if state.send_closed => SendClosed,
            Kind::Message => Send,
            Kind::CloseSend if state.send_closed => Ignore,
            Kind::CloseSend => CloseSend,
            Kind::Close => Close,
            Kind::Error => ErrorSent,
            Kind::Reserved
            | Kind::Invoke
            | Kind::Cancel
            | Kind::InvokeMetadata
            | Kind::Unknown(_) => Protocol("invalid local command"),
        },
        Event::Remote { kind, control } => match kind {
            Kind::Message if state.receive_closed => Ignore,
            Kind::Message => Deliver,
            Kind::CloseSend => ReceiveClosed,
            Kind::Close => RemoteClosed,
            Kind::Error => RemoteError,
            Kind::Cancel => RemoteCancel,
            Kind::Invoke => Protocol("invoke on existing stream"),
            Kind::Reserved | Kind::InvokeMetadata | Kind::Unknown(_) => {
                if control {
                    Ignore
                } else {
                    Protocol("unknown packet kind")
                }
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use super::{Effect::*, *};

    #[test]
    fn supervision_and_timers_in_every_half_state() {
        // Supervisor bits: stopped, draining, requested. A stored reason wins;
        // an already-running grace period is never restarted.
        let supervisor = [
            Ignore,
            StopExisting,
            Ignore,
            StopExisting,
            StartDrain,
            StopExisting,
            Ignore,
            StopExisting,
        ];
        // Timer bits: active, expired. Drain ends as soon as there is no call;
        // inactivity expiry must not terminate an active call.
        let drain = [StopShutdown, Ignore, StopShutdown, StopShutdown];
        #[cfg(feature = "server")]
        let idle = [Ignore, Ignore, StopIdle, Ignore];
        for bits in 0..8 {
            let state = State {
                send_closed: bits & 1 != 0,
                receive_closed: bits & 2 != 0,
                terminal: bits & 4 != 0,
            };
            for (row, expected) in supervisor.into_iter().enumerate() {
                assert_eq!(
                    transition(
                        state,
                        Event::Supervise {
                            stopped: row & 1 != 0,
                            draining: row & 2 != 0,
                            requested: row & 4 != 0,
                        }
                    ),
                    expected,
                    "supervisor state={bits} row={row}"
                );
            }
            for row in 0..4 {
                let active = row & 1 != 0;
                let expired = row & 2 != 0;
                assert_eq!(
                    transition(state, Event::DrainTimer { active, expired }),
                    drain[row]
                );
                #[cfg(feature = "server")]
                assert_eq!(
                    transition(state, Event::IdleTimer { active, expired }),
                    idle[row]
                );
            }
            for (expired, expected) in [(false, Ignore), (true, CancelTimedOut)] {
                assert_eq!(transition(state, Event::CancelTimer { expired }), expected);
            }
        }
    }

    #[cfg(feature = "server")]
    #[test]
    fn server_admission_in_every_half_state() {
        let invalid = Protocol("expected invoke");
        let expected = [
            invalid,
            AcceptInvoke,
            invalid,
            invalid,
            invalid,
            invalid,
            invalid,
            AcceptMetadata,
        ];
        for bits in 0..8 {
            let state = State {
                send_closed: bits & 1 != 0,
                receive_closed: bits & 2 != 0,
                terminal: bits & 4 != 0,
            };
            for number in 0..=u8::MAX {
                for draining in [false, true] {
                    let mut expected = expected.get(number as usize).copied().unwrap_or(invalid);
                    if draining && number == 1 {
                        expected = RejectInvoke;
                    }
                    assert_eq!(
                        transition(
                            state,
                            Event::Accept {
                                kind: Kind::from_number(number),
                                draining
                            }
                        ),
                        expected,
                        "accept state={bits} kind={number} draining={draining}"
                    );
                }
            }
        }
    }

    #[test]
    fn admission_in_every_half_state() {
        // Bits: abandoned, cancelled, expired. An abandoned request needs no
        // reply; explicit cancellation takes precedence over deadline expiry.
        let expected = [
            Admit,
            Ignore,
            RejectCancelled,
            Ignore,
            RejectDeadline,
            Ignore,
            RejectCancelled,
            Ignore,
        ];
        for bits in 0..8 {
            let state = State {
                send_closed: bits & 1 != 0,
                receive_closed: bits & 2 != 0,
                terminal: bits & 4 != 0,
            };
            for (row, expected) in expected.into_iter().enumerate() {
                assert_eq!(
                    transition(
                        state,
                        Event::Admit {
                            abandoned: row & 1 != 0,
                            cancelled: row & 2 != 0,
                            expired: row & 4 != 0,
                        }
                    ),
                    expected,
                    "admission state={bits} row={row}"
                );
            }
        }
    }

    #[test]
    fn stream_id_routing_in_every_half_state() {
        use std::cmp::Ordering::{Equal, Greater, Less};
        // Rows: server bit, active-call bit. Columns: older/current/newer ID.
        let expected = [
            [Ignore, Ignore, Protocol("packet for unopened stream")],
            [Ignore, Ignore, RouteAccept],
            [Ignore, RouteCurrent, Protocol("unexpected stream ID")],
            [Ignore, RouteCurrent, RouteInterrupt],
        ];
        for bits in 0..8 {
            let state = State {
                send_closed: bits & 1 != 0,
                receive_closed: bits & 2 != 0,
                terminal: bits & 4 != 0,
            };
            for (row, expected) in expected.into_iter().enumerate() {
                for (column, order) in [Less, Equal, Greater].into_iter().enumerate() {
                    assert_eq!(
                        transition(
                            state,
                            Event::Route {
                                server: row & 1 != 0,
                                active: row & 2 != 0,
                                order,
                            }
                        ),
                        expected[column],
                        "route state={bits} row={row} column={column}"
                    );
                }
            }
        }
    }

    #[cfg(feature = "server")]
    #[test]
    fn handler_completion_in_every_half_state() {
        let live = [
            Handler {
                send: Some(Kind::CloseSend),
                fatal: false,
            },
            Handler {
                send: Some(Kind::Error),
                fatal: false,
            },
            Handler {
                send: Some(Kind::Error),
                fatal: true,
            },
            Handler {
                send: Some(Kind::Error),
                fatal: true,
            },
        ];
        let terminal = [
            Handler {
                send: None,
                fatal: false,
            },
            Handler {
                send: None,
                fatal: false,
            },
            Handler {
                send: None,
                fatal: true,
            },
            Handler {
                send: None,
                fatal: false,
            },
        ];
        for bits in 0..8 {
            let state = State {
                send_closed: bits & 1 != 0,
                receive_closed: bits & 2 != 0,
                terminal: bits & 4 != 0,
            };
            for (column, result) in [
                HandlerResult::Success,
                HandlerResult::Error,
                HandlerResult::Panicked,
                HandlerResult::Aborted,
            ]
            .into_iter()
            .enumerate()
            {
                assert_eq!(
                    transition(state, Event::Handler(result)),
                    if bits < 4 {
                        live[column]
                    } else {
                        terminal[column]
                    },
                    "handler state={bits} column={column}"
                );
            }
        }
    }

    #[test]
    fn write_completion_in_every_half_state() {
        let flushed = [
            Ignore,
            InvokeReady,
            Ignore,
            Ignore,
            CancelComplete,
            Ignore,
            Ignore,
            MetadataReady,
        ];
        // Row bits: failed, interrupted, remote cancellation. Cancellation
        // wins over failure; failure wins over a discarded suffix. A remote
        // Close/Error alone does not turn a completed send into an error.
        let replies = [
            SendComplete,
            SendFailed,
            SendInterrupted,
            SendFailed,
            SendCancelled,
            SendCancelled,
            SendCancelled,
            SendCancelled,
        ];
        for bits in 0..8 {
            let state = State {
                send_closed: bits & 1 != 0,
                receive_closed: bits & 2 != 0,
                terminal: bits & 4 != 0,
            };
            for number in 0..=u8::MAX {
                assert_eq!(
                    transition(state, Event::Flushed(Kind::from_number(number))),
                    flushed.get(number as usize).copied().unwrap_or(Ignore),
                    "flush state={bits} kind={number}"
                );
            }
            for (row, expected) in replies.into_iter().enumerate() {
                assert_eq!(
                    transition(
                        state,
                        Event::SendResult {
                            failed: row & 1 != 0,
                            interrupted: row & 2 != 0,
                            remote_cancelled: row & 4 != 0,
                        }
                    ),
                    expected,
                    "send result state={bits} row={row}"
                );
            }
        }
    }

    #[test]
    fn progress_and_finish_in_every_half_state() {
        // Progress columns: boundary unavailable/available. Row bits are
        // remote-stop, cancellation requested, Cancel already pending.
        let progress = [
            [Ignore, Ignore],
            [Ignore, DiscardRemote],
            [Ignore, WriteCancel],
            [Ignore, WriteCancel],
            [Ignore, Ignore],
            [Ignore, DiscardRemote],
            [Ignore, Ignore],
            [Ignore, WriteCancel],
        ];
        // Finish rows: pending write, inbound delivery, handler alive, fatal.
        // Only fully quiescent terminal streams can finish or report panic.
        let finish = [
            Finish,
            Ignore,
            Ignore,
            Ignore,
            Ignore,
            Ignore,
            Ignore,
            Ignore,
            Protocol("handler panicked"),
            Ignore,
            Ignore,
            Ignore,
            Ignore,
            Ignore,
            Ignore,
            Ignore,
        ];
        for bits in 0..8 {
            let state = State {
                send_closed: bits & 1 != 0,
                receive_closed: bits & 2 != 0,
                terminal: bits & 4 != 0,
            };
            for (row, expected) in progress.into_iter().enumerate() {
                for (column, boundary) in [false, true].into_iter().enumerate() {
                    assert_eq!(
                        transition(
                            state,
                            Event::Progress {
                                boundary,
                                remote_stop: row & 1 != 0,
                                cancelling: row & 2 != 0,
                                cancel_pending: row & 4 != 0,
                            }
                        ),
                        expected[column],
                        "progress state={bits} row={row} boundary={boundary}"
                    );
                }
            }
            for (row, expected) in finish.into_iter().enumerate() {
                assert_eq!(
                    transition(
                        state,
                        Event::Finish {
                            pending: row & 1 != 0,
                            inbound: row & 2 != 0,
                            handler: row & 4 != 0,
                            fatal: row & 8 != 0,
                        }
                    ),
                    if bits < 4 { Ignore } else { expected },
                    "finish state={bits} row={row}"
                );
            }
        }
    }

    #[test]
    fn cancellation_policy_in_every_half_state() {
        // Columns: soft disabled, soft with zero grace, soft with grace.
        // Rows: pending, invoked, terminal bits. Half-close bits must not
        // affect cancellation. Terminal without pending I/O is a no-op.
        let expected = [
            [HardCancel, CancelBeforeInvoke, CancelBeforeInvoke],
            [HardCancel, CancelBeforeInvoke, CancelBeforeInvoke],
            [HardCancel, SoftCancel, SoftCancel],
            [HardCancel, CancelBusy, SoftCancel],
            [Ignore, Ignore, Ignore],
            [HardCancel, CancelBeforeInvoke, CancelBeforeInvoke],
            [Ignore, Ignore, Ignore],
            [HardCancel, CancelTerminal, CancelTerminal],
        ];
        for (row, expected) in expected.into_iter().enumerate() {
            for halves in 0..4 {
                let state = State {
                    send_closed: halves & 1 != 0,
                    receive_closed: halves & 2 != 0,
                    terminal: row & 4 != 0,
                };
                for (column, (soft, grace)) in [(false, false), (true, false), (true, true)]
                    .into_iter()
                    .enumerate()
                {
                    let event = Event::Cancel {
                        invoked: row & 2 != 0,
                        pending: row & 1 != 0,
                        soft,
                        grace,
                    };
                    assert_eq!(
                        transition(state, event),
                        expected[column],
                        "row={row} halves={halves} column={column}"
                    );
                    if !soft {
                        assert_eq!(
                            transition(
                                state,
                                Event::Cancel {
                                    invoked: row & 2 != 0,
                                    pending: row & 1 != 0,
                                    soft,
                                    grace: true,
                                }
                            ),
                            expected[column]
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn every_packet_and_command_in_every_half_state() {
        // Independent decision table in wire-number order. Row bits are
        // send-closed, receive-closed, terminal. Compare both control bits,
        // including on recognized kinds, and every representable unknown kind.
        let invalid = Protocol("invalid local command");
        let unknown = Protocol("unknown packet kind");
        let invoke = Protocol("invoke on existing stream");
        let local = [
            [
                invalid, invalid, Send, ErrorSent, invalid, Close, CloseSend, invalid,
            ],
            [
                invalid, invalid, SendClosed, ErrorSent, invalid, Close, Ignore, invalid,
            ],
            [
                invalid, invalid, Send, ErrorSent, invalid, Close, CloseSend, invalid,
            ],
            [
                invalid, invalid, SendClosed, ErrorSent, invalid, Close, Ignore, invalid,
            ],
            [Ignore; 8],
            [Ignore; 8],
            [Ignore; 8],
            [Ignore; 8],
        ];
        let remote = [
            [
                unknown,
                invoke,
                Deliver,
                RemoteError,
                RemoteCancel,
                RemoteClosed,
                ReceiveClosed,
                unknown,
            ],
            [
                unknown,
                invoke,
                Deliver,
                RemoteError,
                RemoteCancel,
                RemoteClosed,
                ReceiveClosed,
                unknown,
            ],
            [
                unknown,
                invoke,
                Ignore,
                RemoteError,
                RemoteCancel,
                RemoteClosed,
                ReceiveClosed,
                unknown,
            ],
            [
                unknown,
                invoke,
                Ignore,
                RemoteError,
                RemoteCancel,
                RemoteClosed,
                ReceiveClosed,
                unknown,
            ],
            [Ignore; 8],
            [Ignore; 8],
            [Ignore; 8],
            [Ignore; 8],
        ];
        for row in 0..8 {
            let state = State {
                send_closed: row & 1 != 0,
                receive_closed: row & 2 != 0,
                terminal: row & 4 != 0,
            };
            for number in 0..=u8::MAX {
                let kind = Kind::from_number(number);
                let expected = local[row]
                    .get(number as usize)
                    .copied()
                    .unwrap_or(if row >= 4 { Ignore } else { invalid });
                assert_eq!(
                    transition(state, Event::Local(kind)),
                    expected,
                    "local row={row} kind={number}"
                );
                for control in [false, true] {
                    let mut expected = remote[row]
                        .get(number as usize)
                        .copied()
                        .unwrap_or(if row >= 4 { Ignore } else { unknown });
                    if control && expected == unknown {
                        expected = Ignore;
                    }
                    assert_eq!(
                        transition(state, Event::Remote { kind, control }),
                        expected,
                        "remote row={row} kind={number} control={control}"
                    );
                }
            }
        }
    }
}
