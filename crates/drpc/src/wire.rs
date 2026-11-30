//! Internal bounded DRPC codec. No async runtime or transport dependencies.
use crate::Error;
use bytes::Bytes;

pub const MAX_FRAME_OVERHEAD: usize = 31;
pub const DEFAULT_SPLIT: usize = 64 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Id {
    pub stream: u64,
    pub message: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Reserved,
    Invoke,
    Message,
    Error,
    Cancel,
    Close,
    CloseSend,
    InvokeMetadata,
    /// Unrecognized six-bit kind, in the range 8..=63. Writers reject aliases
    /// of known kinds and values that cannot fit in the frame header.
    Unknown(u8),
}
impl Kind {
    pub fn number(self) -> u8 {
        match self {
            Self::Reserved => 0,
            Self::Invoke => 1,
            Self::Message => 2,
            Self::Error => 3,
            Self::Cancel => 4,
            Self::Close => 5,
            Self::CloseSend => 6,
            Self::InvokeMetadata => 7,
            Self::Unknown(n) => n,
        }
    }
    pub fn from_number(n: u8) -> Self {
        match n {
            0 => Self::Reserved,
            1 => Self::Invoke,
            2 => Self::Message,
            3 => Self::Error,
            4 => Self::Cancel,
            5 => Self::Close,
            6 => Self::CloseSend,
            7 => Self::InvokeMetadata,
            n => Self::Unknown(n),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Packet {
    pub id: Id,
    pub kind: Kind,
    pub control: bool,
    pub data: Bytes,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Frame<'a> {
    pub id: Id,
    pub kind: Kind,
    pub control: bool,
    pub done: bool,
    pub data: &'a [u8],
}

pub fn append_varint(out: &mut Vec<u8>, mut n: u64) {
    while n >= 128 {
        out.push((n as u8 & 127) | 128);
        n >>= 7;
    }
    out.push(n as u8);
}

/// Truncation leaves input untouched. Overflow is rejected, unlike Go's truncation
/// of high bits in the tenth byte; see docs/compatibility.md.
pub fn read_varint(input: &[u8]) -> Result<Option<(u64, usize)>, Error> {
    let mut out = 0;
    for (i, &byte) in input.iter().take(10).enumerate() {
        if i == 9 && byte > 1 {
            return Err(Error::Protocol("varint overflow"));
        }
        out |= u64::from(byte & 127) << (7 * i);
        if byte < 128 {
            return Ok(Some((out, i + 1)));
        }
    }
    Ok(None)
}

pub fn parse_frame(input: &[u8], max_frame: usize) -> Result<Option<(Frame<'_>, usize)>, Error> {
    if input.len() < 4 {
        return Ok(None);
    }
    let mut pos = 1;
    let mut fields = [0; 3];
    for field in &mut fields {
        let Some((value, count)) = read_varint(&input[pos..])? else {
            return Ok(None);
        };
        *field = value;
        pos += count;
    }
    let size = usize::try_from(fields[2]).map_err(|_| Error::Protocol("frame length overflow"))?;
    if size > max_frame {
        return Err(Error::Protocol("frame limit exceeded"));
    }
    if size > input.len() - pos {
        return Ok(None);
    }
    Ok(Some((
        Frame {
            id: Id {
                stream: fields[0],
                message: fields[1],
            },
            kind: Kind::from_number((input[0] >> 1) & 63),
            control: input[0] & 128 != 0,
            done: input[0] & 1 != 0,
            data: &input[pos..pos + size],
        },
        pos + size,
    )))
}

pub fn append_frame(out: &mut Vec<u8>, frame: Frame<'_>) -> Result<(), Error> {
    if frame.kind.number() > 63 {
        return Err(Error::Configuration("kind exceeds six bits"));
    }
    if matches!(frame.kind, Kind::Unknown(0..=7)) {
        return Err(Error::Configuration("unknown kind aliases a known kind"));
    }
    out.push((frame.kind.number() << 1) | u8::from(frame.done) | (u8::from(frame.control) << 7));
    append_varint(out, frame.id.stream);
    append_varint(out, frame.id.message);
    append_varint(out, frame.data.len() as u64);
    out.extend_from_slice(frame.data);
    Ok(())
}

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub max_frame: usize,
    pub max_packet: usize,
    pub max_buffer: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            max_frame: 4 << 20,
            max_packet: 4 << 20,
            max_buffer: (4 << 20) + MAX_FRAME_OVERHEAD,
        }
    }
}
impl Limits {
    pub fn validate(self) -> Result<Self, Error> {
        if self.max_frame == 0
            || self.max_packet == 0
            || self.max_frame > self.max_packet
            || self
                .max_frame
                .checked_add(MAX_FRAME_OVERHEAD)
                .is_none_or(|n| n > self.max_buffer)
        {
            return Err(Error::Configuration(
                "invalid frame, packet or buffer limits",
            ));
        }
        Ok(self)
    }
}

// Geometric growth avoids quadratic one-byte reads; clamp the requested capacity
// before allocating instead of Vec's unconstrained doubling past the cap.
fn grow_bounded(buffer: &mut Vec<u8>, additional: usize, limit: usize) {
    let required = buffer.len() + additional;
    if required > buffer.capacity() {
        let capacity = required.max(buffer.capacity().saturating_mul(2)).min(limit);
        buffer.reserve_exact(capacity - buffer.len());
    }
}

/// Incremental packet assembly. All retained bytes belong to the reader, so callers
/// can abandon a read attempt without losing framing or monotonicity state.
pub struct Reader {
    limits: Limits,
    input: Vec<u8>,
    consumed: usize,
    minimum: Id,
    partial: Option<Packet>,
    payload: Vec<u8>,
    failed: Option<Error>,
    exhausted: bool,
}
impl Reader {
    pub fn new(limits: Limits) -> Result<Self, Error> {
        Ok(Self {
            limits: limits.validate()?,
            input: Vec::new(),
            consumed: 0,
            minimum: Id {
                stream: 1,
                message: 1,
            },
            partial: None,
            payload: Vec::new(),
            failed: None,
            exhausted: false,
        })
    }
    pub fn available(&self) -> usize {
        self.limits.max_buffer - (self.input.len() - self.consumed)
    }
    pub fn is_partial(&self) -> bool {
        self.input.len() != self.consumed || self.partial.is_some()
    }
    pub fn feed(&mut self, input: &[u8]) -> Result<(), Error> {
        if let Some(e) = &self.failed {
            return Err(e.clone());
        }
        if input.len() > self.available() {
            let e = Error::Protocol("read buffer limit exceeded");
            self.failed = Some(e.clone());
            return Err(e);
        }
        if self.consumed > 0 {
            self.input.drain(..self.consumed);
            self.consumed = 0;
        }
        grow_bounded(&mut self.input, input.len(), self.limits.max_buffer);
        self.input.extend_from_slice(input);
        Ok(())
    }
    /// Compact retained input and return a buffer that a transport can read
    /// into directly, limited to the bytes the buffer cap still admits.
    pub fn spare(&mut self) -> bytes::buf::Limit<&mut Vec<u8>> {
        use bytes::BufMut;
        let available = self.available();
        if self.consumed > 0 {
            self.input.drain(..self.consumed);
            self.consumed = 0;
        }
        grow_bounded(&mut self.input, available.min(4096), self.limits.max_buffer);
        (&mut self.input).limit(available)
    }
    pub fn next_packet(&mut self) -> Result<Option<Packet>, Error> {
        if let Some(e) = &self.failed {
            return Err(e.clone());
        }
        let result = self.assemble();
        if let Err(e) = &result {
            self.failed = Some(e.clone());
        }
        result
    }
    fn assemble(&mut self) -> Result<Option<Packet>, Error> {
        loop {
            if let Some(packet) = self.step()? {
                return Ok(Some(packet));
            }
            if !self.has_frame()? {
                return Ok(None);
            }
        }
    }
    pub fn has_frame(&self) -> Result<bool, Error> {
        Ok(parse_frame(&self.input[self.consumed..], self.limits.max_frame)?.is_some())
    }
    /// Consume at most one frame, allowing a driver to budget parser work.
    pub fn step(&mut self) -> Result<Option<Packet>, Error> {
        if let Some(e) = &self.failed {
            return Err(e.clone());
        }
        let result = self.step_inner();
        if let Err(e) = &result {
            self.failed = Some(e.clone());
        }
        result
    }
    fn step_inner(&mut self) -> Result<Option<Packet>, Error> {
        {
            let Some((frame, size)) =
                parse_frame(&self.input[self.consumed..], self.limits.max_frame)?
            else {
                return Ok(None);
            };
            if self.exhausted || frame.id < self.minimum {
                return Err(Error::Protocol("id monotonicity violation"));
            }
            if self.partial.as_ref().is_none_or(|p| p.id != frame.id) {
                self.payload.clear();
                self.minimum = frame.id;
                self.partial = Some(Packet {
                    id: frame.id,
                    kind: frame.kind,
                    control: frame.control,
                    data: Bytes::new(),
                });
            }
            let packet = self
                .partial
                .as_mut()
                .ok_or(Error::Protocol("missing partial packet"))?;
            if packet.kind != frame.kind {
                return Err(Error::Protocol("packet kind change"));
            }
            if frame.data.len() > self.limits.max_packet - self.payload.len() {
                return Err(Error::Protocol("packet limit exceeded"));
            }
            packet.control |= frame.control;
            grow_bounded(&mut self.payload, frame.data.len(), self.limits.max_packet);
            self.payload.extend_from_slice(frame.data);
            let done = frame.done;
            self.consumed += size;
            if done {
                // Never wrap and admit replay after message u64::MAX, unlike Go.
                if let Some(next) = self.minimum.message.checked_add(1) {
                    self.minimum.message = next;
                } else if let Some(next) = self.minimum.stream.checked_add(1) {
                    self.minimum = Id {
                        stream: next,
                        message: 0,
                    };
                } else {
                    self.exhausted = true;
                }
                let mut packet = self
                    .partial
                    .take()
                    .ok_or(Error::Protocol("missing partial packet"))?;
                packet.data = std::mem::take(&mut self.payload).into();
                return Ok(Some(packet));
            }
        }
        Ok(None)
    }
}

/// One packet's resumable write progress. Only one bounded frame is encoded at a
/// time; acknowledgments advance the cursor, never discarding an unwritten suffix.
/// Headers live inline and payloads are written directly from the owned Bytes.
pub struct Writer {
    split: usize,
    packet: Option<Packet>,
    offset: usize,
    header: [u8; MAX_FRAME_OVERHEAD],
    header_len: usize,
    frame_start: usize,
    position: usize,
    failed: Option<Error>,
}
impl Writer {
    pub fn new(split: usize) -> Self {
        Self {
            split: if split == 0 { DEFAULT_SPLIT } else { split },
            packet: None,
            offset: 0,
            header: [0; MAX_FRAME_OVERHEAD],
            header_len: 0,
            frame_start: 0,
            position: 0,
            failed: None,
        }
    }
    pub fn start(&mut self, packet: Packet) -> Result<(), Error> {
        if let Some(e) = &self.failed {
            return Err(e.clone());
        }
        if !self.is_empty() {
            return Err(Error::Configuration("write already in progress"));
        }
        if matches!(packet.kind, Kind::Reserved | Kind::Unknown(0..=7 | 64..=255)) {
            return Err(Error::Configuration("invalid outgoing packet kind"));
        }
        self.packet = Some(packet);
        self.offset = 0;
        self.prepare()
    }
    fn prepare(&mut self) -> Result<(), Error> {
        self.header_len = 0;
        self.position = 0;
        let Some(packet) = &self.packet else {
            return Ok(());
        };
        self.frame_start = self.offset;
        let end = self.offset + self.split.min(packet.data.len() - self.offset);
        self.header[0] = (packet.kind.number() << 1)
            | u8::from(end == packet.data.len())
            | (u8::from(packet.control) << 7);
        self.header_len = 1;
        for mut value in [
            packet.id.stream,
            packet.id.message,
            (end - self.offset) as u64,
        ] {
            while value >= 128 {
                self.header[self.header_len] = (value as u8 & 127) | 128;
                self.header_len += 1;
                value >>= 7;
            }
            self.header[self.header_len] = value as u8;
            self.header_len += 1;
        }
        self.offset = end;
        Ok(())
    }
    /// Header storage is inline; payload slices borrow the owned Bytes directly.
    pub fn remaining(&self) -> &[u8] {
        if self.position < self.header_len {
            &self.header[self.position..self.header_len]
        } else if let Some(packet) = &self.packet {
            &packet.data[self.frame_start + self.position - self.header_len..self.offset]
        } else {
            &[]
        }
    }
    pub fn is_empty(&self) -> bool {
        self.packet.is_none()
    }
    #[cfg(feature = "stats")]
    pub(crate) fn frame_payload_len(&self) -> usize {
        self.offset - self.frame_start
    }
    pub fn at_frame_boundary(&self) -> bool {
        self.position == 0
    }
    /// Drop unstarted frames when a cancellation has advanced the packet id.
    pub fn discard_at_boundary(&mut self) -> Result<(), Error> {
        if !self.at_frame_boundary() {
            return Err(Error::Configuration("cannot discard a partial frame"));
        }
        self.packet = None;
        self.header_len = 0;
        self.position = 0;
        Ok(())
    }
    pub fn advance(&mut self, written: usize) -> Result<(), Error> {
        if let Some(e) = &self.failed {
            return Err(e.clone());
        }
        if written == 0 || written > self.remaining().len() {
            return Err(self.fail(
                std::io::Error::new(std::io::ErrorKind::WriteZero, "invalid write progress").into(),
            ));
        }
        self.position += written;
        if self.position == self.header_len + self.offset - self.frame_start {
            if self
                .packet
                .as_ref()
                .is_some_and(|p| self.offset == p.data.len())
            {
                self.packet = None;
            }
            self.prepare()?;
        }
        Ok(())
    }
    pub fn fail(&mut self, error: Error) -> Error {
        self.failed.get_or_insert(error).clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn go_cancel_control_frame_is_delivered() {
        let mut reader = Reader::new(Limits::default()).unwrap();
        reader.feed(&[0x89, 1, 1, 0]).unwrap();
        let packet = reader.next_packet().unwrap().unwrap();
        assert_eq!(packet.kind, Kind::Cancel);
        assert!(packet.control);
        assert!(packet.data.is_empty());
    }

    #[test]
    fn replay_across_packet_calls_is_rejected() {
        let mut reader = Reader::new(Limits::default()).unwrap();
        reader.feed(&[5, 1, 1, 1, 42, 5, 1, 1, 0]).unwrap();
        assert_eq!(reader.next_packet().unwrap().unwrap().data.as_ref(), &[42]);
        assert!(reader.next_packet().is_err());
    }

    #[test]
    fn cap_rejects_header_before_body_allocation() {
        let limits = Limits {
            max_frame: 8,
            max_packet: 8,
            max_buffer: 39,
        };
        let mut reader = Reader::new(limits).unwrap();
        reader.feed(&[5, 1, 1, 127]).unwrap();
        assert!(reader.next_packet().is_err());
        let mut reader = Reader::new(limits).unwrap();
        assert!(reader.feed(&[0; 40]).is_err());
    }
    #[test]
    fn partial_packet_is_discarded_on_advance_and_control_resets() {
        let mut reader = Reader::new(Limits::default()).unwrap();
        reader.feed(&[0x84, 1, 1, 1, 99, 5, 1, 2, 1, 42]).unwrap();
        let packet = reader.next_packet().unwrap().unwrap();
        assert_eq!(packet.data.as_ref(), &[42]);
        assert!(!packet.control);
    }

    #[test]
    fn kind_changes_and_accumulated_overflow_are_rejected() {
        for bytes in [
            &[4, 1, 1, 0, 7, 1, 1, 0][..],
            &[4, 1, 1, 1, 1, 5, 1, 1, 1, 2][..],
        ] {
            let mut reader = Reader::new(Limits {
                max_frame: 1,
                max_packet: 1,
                max_buffer: 32,
            })
            .unwrap();
            reader.feed(bytes).unwrap();
            assert!(reader.next_packet().is_err());
            assert!(reader.next_packet().is_err());
        }
    }

    #[test]
    fn short_writes_preserve_every_byte_and_errors_are_sticky() {
        let mut writer = Writer::new(2);
        let packet = Packet {
            id: Id {
                stream: 1,
                message: 1,
            },
            kind: Kind::Message,
            control: false,
            data: Bytes::from_static(b"abc"),
        };
        writer.start(packet.clone()).unwrap();
        let mut out = Vec::new();
        while !writer.is_empty() {
            out.push(writer.remaining()[0]);
            writer.advance(1).unwrap();
        }
        assert_eq!(out, [4, 1, 1, 2, b'a', b'b', 5, 1, 1, 1, b'c']);
        writer.start(packet.clone()).unwrap();
        assert!(writer.advance(0).is_err());
        assert!(writer.start(packet).is_err());
    }

    #[test]
    fn exhausted_message_ids_never_allow_replay() {
        let mut bytes = Vec::new();
        let frame = Frame {
            id: Id {
                stream: 1,
                message: u64::MAX,
            },
            kind: Kind::Message,
            control: false,
            done: true,
            data: &[],
        };
        append_frame(&mut bytes, frame).unwrap();
        append_frame(&mut bytes, frame).unwrap();
        let mut reader = Reader::new(Limits::default()).unwrap();
        reader.feed(&bytes).unwrap();
        assert!(reader.next_packet().unwrap().is_some());
        assert!(reader.next_packet().is_err());
    }

    use proptest::prelude::*;
    proptest! {
        #[test]
        fn varints_round_trip(n: u64) {
            let mut bytes = Vec::new(); append_varint(&mut bytes, n);
            prop_assert_eq!(read_varint(&bytes).unwrap(), Some((n, bytes.len())));
            for cut in 0..bytes.len() { prop_assert_eq!(read_varint(&bytes[..cut]).unwrap(), None); }
        }
        #[test]
        fn split_packets_survive_single_byte_io(stream in 1u64..=u64::MAX, message in 1u64..=u64::MAX,
            kind in 1u8..64, control: bool, data in proptest::collection::vec(any::<u8>(), 0..2048), split in 1usize..128) {
            let packet = Packet { id: Id { stream, message }, kind: Kind::from_number(kind), control, data: data.into() };
            let mut writer = Writer::new(split);
            writer.start(packet.clone()).unwrap();
            let mut reader = Reader::new(Limits::default()).unwrap();
            let mut result = None;
            while !writer.is_empty() {
                reader.feed(&writer.remaining()[..1]).unwrap(); writer.advance(1).unwrap();
                if let Some(p) = reader.next_packet().unwrap() { prop_assert!(result.is_none()); result = Some(p); }
            }
            prop_assert_eq!(result, Some(packet));
        }
        #[test]
        fn arbitrary_input_is_bounded(data in proptest::collection::vec(any::<u8>(), 0..8192)) {
            let mut reader = Reader::new(Limits { max_frame: 128, max_packet: 256, max_buffer: 159 }).unwrap();
            for chunk in data.chunks(7) {
                if reader.feed(chunk).is_err() { break; }
                loop { match reader.next_packet() { Ok(Some(_)) => {}, Ok(None) => break, Err(_) => return Ok(()) } }
            }
        }
    }
    #[test]
    fn unknown_kinds_cannot_alias_known_kinds() {
        for number in 0..=u8::MAX {
            let mut writer = Writer::new(0);
            let packet = Packet {
                id: Id {
                    stream: 1,
                    message: 1,
                },
                kind: Kind::Unknown(number),
                control: true,
                data: Bytes::new(),
            };
            let mut bytes = Vec::new();
            let frame = Frame {
                id: packet.id,
                kind: packet.kind,
                control: packet.control,
                done: true,
                data: &packet.data,
            };
            let valid = (8..=63).contains(&number);
            assert_eq!(
                writer.start(packet.clone()).is_ok(),
                valid,
                "writer {number}"
            );
            assert_eq!(
                append_frame(&mut bytes, frame).is_ok(),
                valid,
                "frame {number}"
            );
            if valid {
                assert_eq!(parse_frame(&bytes, 1).unwrap().unwrap().0.kind, packet.kind);
            } else {
                assert!(bytes.is_empty());
                assert!(writer.is_empty());
            }
        }
    }

    #[test]
    fn reserved_alias_and_overflowing_varints_are_rejected() {
        let mut writer = Writer::new(0);
        assert!(
            writer
                .start(Packet {
                    id: Id {
                        stream: 1,
                        message: 1
                    },
                    kind: Kind::Unknown(0),
                    control: false,
                    data: Bytes::new()
                })
                .is_err()
        );
        assert!(read_varint(&[255, 255, 255, 255, 255, 255, 255, 255, 255, 2]).is_err());
        assert!(read_varint(&[128; 10]).is_err());
        assert_eq!(
            read_varint(&[255, 255, 255, 255, 255, 255, 255, 255, 255, 1]).unwrap(),
            Some((u64::MAX, 10))
        );
    }
}
