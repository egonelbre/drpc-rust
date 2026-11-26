#![no_main]
mod peer;
use drpc::wire::{Frame, Id, Kind, append_frame};
use libfuzzer_sys::fuzz_target;
fuzz_target!(|events: &[u8]| {
    if events.len() > 256 {
        return;
    }
    let mut bytes = Vec::new();
    append_frame(
        &mut bytes,
        Frame {
            id: Id {
                stream: 1,
                message: 1,
            },
            kind: Kind::Invoke,
            control: false,
            done: true,
            data: b"/echo",
        },
    )
    .unwrap();
    let mut stream = 1;
    let mut message = 1;
    for &event in events {
        if event & 64 != 0 {
            stream += 1;
            message = 0;
        }
        if event & 32 == 0 {
            message += 1;
        }
        let kind = Kind::from_number(event & 15);
        let data = match kind {
            Kind::Invoke => b"/echo".as_slice(),
            Kind::Message => b"message",
            Kind::Error => b"\0\0\0\0\0\0\0\x0cremote",
            _ => b"",
        };
        append_frame(
            &mut bytes,
            Frame {
                id: Id { stream, message },
                kind,
                control: event & 128 != 0,
                done: event & 16 == 0,
                data,
            },
        )
        .unwrap();
    }
    peer::exercise(&bytes);
});
