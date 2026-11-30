//! Half-close and terminal transitions for local commands and peer packets.
use crate::wire::Kind;

#[derive(Clone, Copy, Default)]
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
    match event {
        Event::Local(_) | Event::Remote { .. } if state.terminal => Effect::Ignore,
        Event::Local(kind) => match kind {
            Kind::Message if state.send_closed => Effect::SendClosed,
            Kind::Message => Effect::Send,
            Kind::CloseSend if state.send_closed => Effect::Ignore,
            Kind::CloseSend => Effect::CloseSend,
            Kind::Close => Effect::Close,
            Kind::Error => Effect::ErrorSent,
            Kind::Reserved
            | Kind::Invoke
            | Kind::Cancel
            | Kind::InvokeMetadata
            | Kind::Unknown(_) => Effect::Protocol("invalid local command"),
        },
        Event::Remote { kind, control } => match kind {
            Kind::Message if state.receive_closed => Effect::Ignore,
            Kind::Message => Effect::Deliver,
            Kind::CloseSend => Effect::ReceiveClosed,
            Kind::Close => Effect::RemoteClosed,
            Kind::Error => Effect::RemoteError,
            Kind::Cancel => Effect::RemoteCancel,
            Kind::Invoke => Effect::Protocol("invoke on existing stream"),
            Kind::Reserved | Kind::InvokeMetadata | Kind::Unknown(_) => {
                if control {
                    Effect::Ignore
                } else {
                    Effect::Protocol("unknown packet kind")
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
