//! Internal bounded DRPC codec. No async runtime or transport dependencies.
use crate::Error;
use bytes::Bytes;

pub const MAX_FRAME_OVERHEAD: usize = 31;
pub const DEFAULT_SPLIT: usize = 64 * 1024;
/// Smallest remaining frame payload worth an extra read straight into the
/// packet buffer; below it, copying from the input buffer is cheaper.
const DIRECT_MIN: usize = 16 * 1024;

/// IDs sort by stream first, then message, using the field order below.
/// Advancing to a newer stream may restart its message counter.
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

fn write_varint(mut push: impl FnMut(u8), mut n: u64) {
    while n >= 128 {
        push((n as u8 & 127) | 128);
        n >>= 7;
    }
    push(n as u8);
}

pub fn append_varint(out: &mut Vec<u8>, n: u64) {
    write_varint(|byte| out.push(byte), n);
}

fn frame_header(mut push: impl FnMut(u8), frame: Frame<'_>) {
    push((frame.kind.number() << 1) | u8::from(frame.done) | (u8::from(frame.control) << 7));
    for value in [frame.id.stream, frame.id.message, frame.data.len() as u64] {
        write_varint(&mut push, value);
    }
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

/// Parse a frame header whose payload may not have arrived yet, returning the
/// stream and message IDs, the header length and the payload length.
fn parse_header(input: &[u8], max_frame: usize) -> Result<Option<([u64; 2], usize, usize)>, Error> {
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
    Ok(Some(([fields[0], fields[1]], pos, size)))
}

pub fn parse_frame(input: &[u8], max_frame: usize) -> Result<Option<(Frame<'_>, usize)>, Error> {
    let Some(([stream, message], pos, size)) = parse_header(input, max_frame)? else {
        return Ok(None);
    };
    if size > input.len() - pos {
        return Ok(None);
    }
    Ok(Some((
        Frame {
            id: Id { stream, message },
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
    frame_header(|byte| out.push(byte), frame);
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
            || self.max_packet > isize::MAX as usize
            || self.max_buffer > isize::MAX as usize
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
/// Discard the codec after an error; Transport retains the connection failure.
pub struct Reader {
    limits: Limits,
    input: Vec<u8>,
    consumed: usize,
    minimum: Id,
    partial: Option<Packet>,
    payload: Vec<u8>,
    exhausted: bool,
    /// A frame being read straight into `payload`: the payload bytes still to
    /// come and whether the frame ends its packet.
    direct: Option<(usize, bool)>,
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
            exhausted: false,
            direct: None,
        })
    }
    pub fn available(&self) -> usize {
        self.limits.max_buffer - (self.input.len() - self.consumed)
    }
    pub fn is_partial(&self) -> bool {
        self.input.len() != self.consumed || self.partial.is_some()
    }
    /// Payload bytes the transport should read into [`Self::direct_spare`].
    pub fn direct(&self) -> usize {
        self.direct.map_or(0, |(remaining, _)| remaining)
    }
    /// Once a large frame's header has arrived, read the rest of its payload
    /// straight into the packet buffer instead of copying it there from the
    /// input buffer. [`Self::direct`] reports whether the reader is in that mode.
    pub fn begin_direct(&mut self) -> Result<(), Error> {
        let input = &self.input[self.consumed..];
        let Some(([stream, message], header, size)) = parse_header(input, self.limits.max_frame)?
        else {
            return Ok(());
        };
        let buffered = input.len() - header;
        if size < buffered + DIRECT_MIN {
            return Ok(());
        }
        let flags = input[0];
        let id = Id { stream, message };
        let kind = Kind::from_number((flags >> 1) & 63);
        let mut packet = self.admit(id, kind, size)?;
        packet.control |= flags & 128 != 0;
        let start = self.consumed + header;
        grow_bounded(&mut self.payload, size, self.limits.max_packet);
        self.payload.extend_from_slice(&self.input[start..]);
        self.consumed = self.input.len();
        self.direct = Some((size - buffered, flags & 1 != 0));
        self.partial = Some(packet);
        Ok(())
    }
    /// The packet buffer's room for the current frame's remaining payload.
    pub fn direct_spare(&mut self) -> bytes::buf::Limit<&mut Vec<u8>> {
        use bytes::BufMut;
        let remaining = self.direct();
        // An AsyncRead may initialize every byte before a short read.
        // Expose at most one default frame even for larger custom frames.
        (&mut self.payload).limit(remaining.min(DEFAULT_SPLIT))
    }
    /// Account for `read` bytes received into [`Self::direct_spare`]. The next
    /// [`Self::step`] finishes the frame once all of it has arrived.
    pub fn direct_read(&mut self, read: usize) {
        if let Some((remaining, _)) = &mut self.direct {
            *remaining -= read;
        }
    }
    pub fn feed(&mut self, input: &[u8]) -> Result<(), Error> {
        if input.len() > self.available() {
            return Err(Error::Protocol("read buffer limit exceeded"));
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
        // Reserve the rest of a frame whose header has arrived, so it arrives
        // in one read. Larger remainders bypass this buffer; see begin_direct.
        let frame = match parse_header(&self.input, self.limits.max_frame) {
            Ok(Some((_, header, size))) => (header + size).saturating_sub(self.input.len()),
            _ => 0,
        };
        grow_bounded(
            &mut self.input,
            frame.max(4096).min(available),
            self.limits.max_buffer,
        );
        (&mut self.input).limit(available)
    }
    pub fn next_packet(&mut self) -> Result<Option<Packet>, Error> {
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
        if let Some((remaining, _)) = self.direct {
            return Ok(remaining == 0);
        }
        Ok(parse_frame(&self.input[self.consumed..], self.limits.max_frame)?.is_some())
    }
    /// Consume at most one frame, allowing a driver to budget parser work.
    pub fn step(&mut self) -> Result<Option<Packet>, Error> {
        if let Some((remaining, done)) = self.direct {
            if remaining > 0 {
                return Ok(None);
            }
            self.direct = None;
            // begin_direct leaves the frame's packet partial until it arrives.
            let packet = self.partial.take().expect("direct frame without a packet");
            return Ok(self.complete(packet, done));
        }
        let Some((frame, size)) = parse_frame(&self.input[self.consumed..], self.limits.max_frame)?
        else {
            return Ok(None);
        };
        let (id, kind, control, done, len) = (
            frame.id,
            frame.kind,
            frame.control,
            frame.done,
            frame.data.len(),
        );
        let mut packet = self.admit(id, kind, len)?;
        packet.control |= control;
        let start = self.consumed + size - len;
        grow_bounded(&mut self.payload, len, self.limits.max_packet);
        self.payload
            .extend_from_slice(&self.input[start..self.consumed + size]);
        self.consumed += size;
        Ok(self.complete(packet, done))
    }
    /// Check a frame header against the reader's state and return the packet
    /// it belongs to: the partial packet it continues or a new one.
    fn admit(&mut self, id: Id, kind: Kind, len: usize) -> Result<Packet, Error> {
        if self.exhausted || id < self.minimum {
            return Err(Error::Protocol("id monotonicity violation"));
        }
        let packet = match self.partial.take() {
            Some(packet) if packet.id == id => packet,
            _ => {
                // A superseding packet must not inherit the allocation
                // of an incomplete message that may be much larger.
                self.payload = Vec::new();
                self.minimum = id;
                Packet {
                    id,
                    kind,
                    control: false,
                    data: Bytes::new(),
                }
            }
        };
        if packet.kind != kind {
            return Err(Error::Protocol("packet kind change"));
        }
        if len > self.limits.max_packet - self.payload.len() {
            return Err(Error::Protocol("packet limit exceeded"));
        }
        Ok(packet)
    }
    /// Finish a frame whose payload is in the packet buffer.
    fn complete(&mut self, mut packet: Packet, done: bool) -> Option<Packet> {
        if !done {
            self.partial = Some(packet);
            return None;
        }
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
        packet.data = std::mem::take(&mut self.payload).into();
        Some(packet)
    }
}

/// One packet's resumable write progress. Only one bounded frame is encoded at a
/// time; acknowledgments advance the cursor, never discarding an unwritten suffix.
/// Headers live inline and payloads are written directly from the owned Bytes.
/// Discard the codec after an error; Transport retains the connection failure.
pub struct Writer {
    split: usize,
    packet: Option<Packet>,
    offset: usize,
    header: [u8; MAX_FRAME_OVERHEAD],
    header_len: usize,
    frame_start: usize,
    position: usize,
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
        }
    }
    pub fn start(&mut self, packet: Packet) -> Result<(), Error> {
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
        frame_header(
            |byte| {
                self.header[self.header_len] = byte;
                self.header_len += 1;
            },
            Frame {
                id: packet.id,
                kind: packet.kind,
                control: packet.control,
                done: end == packet.data.len(),
                data: &packet.data[self.offset..end],
            },
        );
        self.offset = end;
        Ok(())
    }
    /// Header storage is inline; payload slices borrow the owned Bytes directly.
    pub fn remaining(&self) -> &[u8] {
        let [header, payload] = self.remaining_frame();
        if header.is_empty() { payload } else { header }
    }
    /// The current frame's unwritten header and payload, for one vectored write.
    pub fn remaining_frame(&self) -> [&[u8]; 2] {
        let header = &self.header[self.position.min(self.header_len)..self.header_len];
        let payload = match &self.packet {
            Some(packet) => {
                let start = self.frame_start + self.position.saturating_sub(self.header_len);
                &packet.data[start..self.offset]
            }
            None => &[],
        };
        [header, payload]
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
        let [header, payload] = self.remaining_frame();
        if written == 0 || written > header.len() + payload.len() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "invalid write progress",
            )
            .into());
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

    /// Drive a reader the way Transport::poll_read does, delivering `wire` in
    /// reads of at most `chunk` bytes. Returns the packets and direct reads.
    fn read_like_transport(wire: &[u8], chunk: usize) -> (Vec<Packet>, usize) {
        use bytes::BufMut;
        let mut reader = Reader::new(Limits::default()).unwrap();
        let (mut packets, mut offset, mut direct_reads) = (Vec::new(), 0, 0);
        loop {
            if reader.has_frame().unwrap() {
                packets.extend(reader.step().unwrap());
                continue;
            }
            reader.begin_direct().unwrap();
            let direct = reader.direct() > 0;
            let mut spare = if direct {
                reader.direct_spare()
            } else {
                reader.spare()
            };
            // A transport read fills the allocated room, as poll_read_buf does.
            let n = chunk.min(wire.len() - offset).min(spare.chunk_mut().len());
            if n == 0 {
                assert!(!reader.is_partial(), "input ended inside a packet");
                return (packets, direct_reads);
            }
            spare.put_slice(&wire[offset..offset + n]);
            offset += n;
            if direct {
                reader.direct_read(n);
                direct_reads += 1;
            }
        }
    }

    /// The header of a frame carrying `len` payload bytes.
    fn header(message: u64, kind: Kind, done: bool, len: usize) -> Vec<u8> {
        let data = vec![0; len];
        let mut out = Vec::new();
        let id = Id { stream: 1, message };
        let frame = Frame {
            id,
            kind,
            control: false,
            done,
            data: &data,
        };
        append_frame(&mut out, frame).unwrap();
        out.truncate(out.len() - len);
        out
    }
    /// Feed a frame header and read its payload directly, as the transport does.
    fn direct(reader: &mut Reader, header: &[u8]) -> Result<Option<Packet>, Error> {
        use bytes::BufMut;
        reader.feed(header).unwrap();
        reader.begin_direct()?;
        assert!(reader.direct() > 0, "frame was not read directly");
        while reader.direct() > 0 {
            let mut spare = reader.direct_spare();
            let n = spare.remaining_mut().min(4096);
            spare.put_bytes(7, n);
            reader.direct_read(n);
        }
        reader.step()
    }

    #[test]
    fn reader_rejects_unaddressable_buffers() {
        let huge = isize::MAX as usize + 1;
        for limits in [
            Limits {
                max_packet: huge,
                ..Limits::default()
            },
            Limits {
                max_buffer: huge,
                ..Limits::default()
            },
        ] {
            assert!(matches!(Reader::new(limits), Err(Error::Configuration(_))));
        }
    }

    #[test]
    fn direct_reads_bound_the_uninitialized_window() {
        use bytes::BufMut;
        let mut reader = Reader::new(Limits::default()).unwrap();
        reader
            .feed(&header(1, Kind::Message, true, 4 << 20))
            .unwrap();
        reader.begin_direct().unwrap();
        // An AsyncRead implementation may initialize this entire window
        // before returning just a few bytes.
        for _ in 0..3 {
            let mut spare = reader.direct_spare();
            assert!(spare.chunk_mut().len() <= DEFAULT_SPLIT);
            spare.put_u8(42);
            reader.direct_read(1);
        }
    }

    #[test]
    fn small_replacement_does_not_keep_the_discarded_allocation() {
        let mut reader = Reader::new(Limits::default()).unwrap();
        direct(&mut reader, &header(1, Kind::Message, false, 1 << 20)).unwrap();
        reader.feed(&[5, 1, 2, 1, 42]).unwrap();
        let data = reader.next_packet().unwrap().unwrap().data;
        assert_eq!(&data[..], &[42]);
        assert!(Vec::from(data).capacity() < 1024);
    }

    #[test]
    fn direct_frames_are_checked_when_their_header_arrives() {
        let limits = Limits {
            max_frame: 100_000,
            max_packet: 150_000,
            max_buffer: 100_031,
        };
        // Each rejection comes from the header alone, before any payload.
        let failure = |reader: &mut Reader, header: Vec<u8>| {
            reader.feed(&header).unwrap();
            match reader.begin_direct() {
                Err(Error::Protocol(message)) => message,
                other => panic!("{other:?}"),
            }
        };
        let mut reader = Reader::new(limits).unwrap();
        assert_eq!(
            direct(&mut reader, &header(1, Kind::Message, false, 100_000)).unwrap(),
            None
        );
        assert_eq!(
            failure(&mut reader, header(1, Kind::Message, true, 60_000)),
            "packet limit exceeded"
        );

        let mut reader = Reader::new(limits).unwrap();
        assert_eq!(
            direct(&mut reader, &header(1, Kind::Message, false, 20_000)).unwrap(),
            None
        );
        assert_eq!(
            failure(&mut reader, header(1, Kind::CloseSend, true, 20_000)),
            "packet kind change"
        );

        let mut reader = Reader::new(limits).unwrap();
        assert!(
            direct(&mut reader, &header(2, Kind::Message, true, 20_000))
                .unwrap()
                .is_some()
        );
        assert_eq!(
            failure(&mut reader, header(1, Kind::Message, true, 20_000)),
            "id monotonicity violation"
        );

        // A newer ID discards the unfinished packet, as in buffered reads.
        let mut reader = Reader::new(limits).unwrap();
        assert_eq!(
            direct(&mut reader, &header(1, Kind::Message, false, 20_000)).unwrap(),
            None
        );
        let packet = direct(&mut reader, &header(2, Kind::Message, true, 30_000))
            .unwrap()
            .unwrap();
        assert_eq!((packet.id.message, packet.data.len()), (2, 30_000));
    }

    #[test]
    fn direct_payload_reads_match_buffered_reads() {
        let frame = |message, kind, done, data: &[u8]| {
            let mut out = Vec::new();
            let id = Id { stream: 1, message };
            let frame = Frame {
                id,
                kind,
                control: false,
                done,
                data,
            };
            append_frame(&mut out, frame).unwrap();
            out
        };
        let large: Vec<u8> = (0..300_000u32).map(|i| i as u8).collect();
        let mut wire = frame(1, Kind::Message, true, b"small");
        wire.extend(frame(2, Kind::Message, true, &large[..100_000]));
        // One packet split into frames below and above the direct threshold.
        let mut offset = 0;
        for size in [10, 20_000, 1_000, 200_000, 78_990] {
            let done = offset + size == large.len();
            wire.extend(frame(3, Kind::Message, done, &large[offset..offset + size]));
            offset += size;
        }
        wire.extend(frame(4, Kind::CloseSend, true, b""));
        for chunk in [1, 7, 1000, 70_000, wire.len()] {
            let (packets, direct_reads) = read_like_transport(&wire, chunk);
            assert!(direct_reads > 0, "chunk {chunk} never read directly");
            let data: Vec<&[u8]> = packets.iter().map(|p| p.data.as_ref()).collect();
            assert_eq!(
                data,
                [&b"small"[..], &large[..100_000], &large[..], b""],
                "chunk {chunk}"
            );
            assert_eq!(packets[3].kind, Kind::CloseSend);
        }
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
        }
    }

    #[test]
    fn short_writes_preserve_every_byte_and_reject_invalid_progress() {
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
        fn vectored_writes_cross_header_and_payload(data in proptest::collection::vec(any::<u8>(), 0..2048),
            split in 1usize..128, writes in proptest::collection::vec(1usize..200, 1..64)) {
            let packet = Packet { id: Id { stream: 1, message: 1 }, kind: Kind::Message, control: false, data: data.into() };
            let mut writer = Writer::new(split);
            writer.start(packet.clone()).unwrap();
            let mut reader = Reader::new(Limits::default()).unwrap();
            let mut wanted = writes.iter().cycle();
            while !writer.is_empty() {
                let [header, payload] = writer.remaining_frame();
                let frame = [header, payload].concat();
                let n = (*wanted.next().unwrap()).min(frame.len());
                reader.feed(&frame[..n]).unwrap();
                writer.advance(n).unwrap();
            }
            prop_assert_eq!(reader.next_packet().unwrap(), Some(packet));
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
