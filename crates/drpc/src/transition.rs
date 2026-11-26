//! Packet and accepted-command decisions for an active stream.
//!
//! This function has no I/O or owned payloads. The driver applies its effects
//! and retains responsibility for cancellation policy and flush completion.
use crate::wire::Kind;

#[derive(Clone, Copy)]
pub(crate) struct State {
    pub send_closed: bool,
    pub receive_closed: bool,
    pub terminal: bool,
}

#[derive(Clone, Copy)]
pub(crate) enum Event {
    Local(Kind),
    Remote { kind: Kind, control: bool },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Effect {
    Ignore,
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
}

pub(crate) fn transition(state: State, event: Event) -> Effect {
    use Effect::*;
    if state.terminal {
        return Ignore;
    }
    match event {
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
