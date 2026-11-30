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
/// Allocates at most one output buffer. Returns an error if the encoded length
/// cannot fit in `usize`.
pub fn encode(metadata: &Metadata) -> Result<Bytes, Error> {
    encode_bounded(metadata, usize::MAX)
}

pub(crate) fn encode_bounded(metadata: &Metadata, max_size: usize) -> Result<Bytes, Error> {
    let len = encoded_len(metadata, max_size)?;
    Ok(encode_sized(metadata, len))
}

fn entry_len(key: &Bytes, value: &Bytes) -> Option<usize> {
    key.len()
        .checked_add(value.len())?
        .checked_add(2)?
        .checked_add(varint_len(key.len() as u64))?
        .checked_add(varint_len(value.len() as u64))
}

fn encoded_len(metadata: &Metadata, max_size: usize) -> Result<usize, Error> {
    let mut len = 0usize;
    for (key, value) in metadata {
        let next = entry_len(key, value).and_then(|entry| {
            len.checked_add(1)?
                .checked_add(varint_len(entry as u64))?
                .checked_add(entry)
        });
        len = next
            .filter(|len| *len <= max_size)
            .ok_or(Error::Configuration("metadata limit exceeded"))?;
    }
    Ok(len)
}

fn encode_sized(metadata: &Metadata, len: usize) -> Bytes {
    let mut out = Vec::with_capacity(len);
    for (key, value) in metadata {
        let key_len = key.len() as u64;
        let value_len = value.len() as u64;
        // encoded_len checked each entry and the total before allocation.
        let entry_len =
            (key.len() + value.len() + 2 + varint_len(key_len) + varint_len(value_len)) as u64;
        out.push(10);
        append_varint(&mut out, entry_len);
        out.push(10);
        append_varint(&mut out, key_len);
        out.extend_from_slice(key);
        out.push(18);
        append_varint(&mut out, value_len);
        out.extend_from_slice(value);
    }
    out.into()
}

fn varint_len(value: u64) -> usize {
    (64 - value.leading_zeros()).max(1).div_ceil(7) as usize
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_encoding_counts_tags_and_nested_varint_boundaries() {
        for (key_len, value_len) in [0, 1, 127, 128, 16383, 16384]
            .map(|size| (size, size))
            .into_iter()
            .chain([(1, 122), (1, 123), (1, 16377), (1, 16378)])
        {
            let mut metadata = Metadata::new();
            metadata.insert(
                Bytes::from(vec![b'k'; key_len]),
                Bytes::from(vec![b'v'; value_len]),
            );
            let encoded = encode(&metadata).unwrap();
            assert_eq!(encode_bounded(&metadata, encoded.len()).unwrap(), encoded);
            assert!(matches!(
                encode_bounded(&metadata, encoded.len() - 1),
                Err(Error::Configuration(_))
            ));
            assert_eq!(decode(&encoded, encoded.len()).unwrap(), metadata);
        }
        assert!(encode_bounded(&Metadata::new(), 0).unwrap().is_empty());
    }
}
