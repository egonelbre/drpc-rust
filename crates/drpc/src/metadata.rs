//! Strict Go-compatible metadata encoding, including non-UTF-8 Go strings.
use crate::{
    Error,
    wire::{append_varint, read_varint},
};
use bytes::Bytes;
use std::collections::BTreeMap;

/// Metadata keys and values are arbitrary byte strings. Duplicate keys overwrite.
pub type Metadata = BTreeMap<Bytes, Bytes>;

/// Encode entries in deterministic key order. Go accepts any entry order.
pub fn encode(metadata: &Metadata) -> Bytes {
    let mut out = Vec::new();
    for (key, value) in metadata {
        let mut entry = Vec::new();
        entry.push(10);
        append_varint(&mut entry, key.len() as u64);
        entry.extend_from_slice(key);
        entry.push(18);
        append_varint(&mut entry, value.len() as u64);
        entry.extend_from_slice(value);
        out.push(10);
        append_varint(&mut out, entry.len() as u64);
        out.extend_from_slice(&entry);
    }
    out.into()
}

fn field<'a>(input: &mut &'a [u8], tag: u8) -> Result<&'a [u8], Error> {
    if input.first() != Some(&tag) {
        return Err(Error::Protocol("invalid metadata tag"));
    }
    let (len, n) = read_varint(&input[1..])?.ok_or(Error::Protocol("truncated metadata length"))?;
    let start = n + 1;
    let len = usize::try_from(len).map_err(|_| Error::Protocol("metadata length overflow"))?;
    if len > input.len() - start {
        return Err(Error::Protocol("truncated metadata field"));
    }
    let value = &input[start..start + len];
    *input = &input[start + len..];
    Ok(value)
}

/// Decode bounded metadata, rejecting unexpected tags, missing fields and trailing data.
/// The input cap is checked before allocating any key or value.
pub fn decode(mut input: &[u8], max_size: usize) -> Result<Metadata, Error> {
    if input.len() > max_size {
        return Err(Error::Protocol("metadata limit exceeded"));
    }
    let mut out = Metadata::new();
    while !input.is_empty() {
        let mut entry = field(&mut input, 10)?;
        let key = field(&mut entry, 10)?;
        let value = field(&mut entry, 18)?;
        if !entry.is_empty() {
            return Err(Error::Protocol("trailing metadata data"));
        }
        out.insert(Bytes::copy_from_slice(key), Bytes::copy_from_slice(value));
    }
    Ok(out)
}
