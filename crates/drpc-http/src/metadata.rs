//! The repeated `X-Drpc-Metadata` header format used by Go's drpchttp.
//!
//! Split on the first `=`, decode percent escapes, and preserve `+` literally.
//! Keys and values are arbitrary bytes, including invalid UTF-8. Duplicate keys
//! overwrite earlier entries. A malformed entry rejects the entire collection.
use bytes::Bytes;
use drpc::metadata::Metadata;
use std::{borrow::Cow, fmt};

/// A rejected HTTP metadata collection.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum Error {
    /// A percent escape was truncated or contained a non-hexadecimal digit.
    InvalidEscape,
    /// The aggregate input bytes or number of header entries exceeded its cap.
    LimitExceeded,
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidEscape => "invalid HTTP metadata percent escape",
            Self::LimitExceeded => "HTTP metadata limit exceeded",
        })
    }
}
impl std::error::Error for Error {}

/// One decoded header entry, borrowing any fields without percent escapes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Entry<'a> {
    /// Metadata key, possibly empty or non-UTF-8.
    pub key: Cow<'a, [u8]>,
    /// Metadata value, possibly empty or non-UTF-8.
    pub value: Cow<'a, [u8]>,
}

/// Decode one header entry. Unescaped fields borrow their input; each escaped
/// field allocates one exactly sized byte vector. A missing `=` means empty value.
/// This function does not impose size limits; use [`decode`] for bounded input.
pub fn decode_entry(entry: &[u8]) -> Result<Entry<'_>, Error> {
    let (key, value) = split(entry);
    let key_len = decoded_len(key)?;
    let value_len = decoded_len(value)?;
    Ok(Entry {
        key: unescape(key, key_len)?,
        value: unescape(value, value_len)?,
    })
}

/// Decode bounded header entries into DRPC metadata. Both caps apply to encoded
/// input, including duplicate keys and empty entries, before any allocation.
/// All escapes are validated before building the map. Unescaped fields share
/// the input `Bytes` storage; retaining the result can retain those input buffers.
/// Unlike Go's HTTP wrapper, this function returns malformed metadata errors;
/// callers may explicitly discard them to reproduce that wrapper's behavior.
pub fn decode(entries: &[Bytes], max_bytes: usize, max_entries: usize) -> Result<Metadata, Error> {
    decode_entries(
        || entries.iter(),
        max_bytes,
        max_entries,
        |entry, range| entry.slice(range),
    )
}

pub(crate) fn decode_borrowed<'a, I: Iterator<Item = &'a [u8]>>(
    entries: impl Fn() -> I,
    max_bytes: usize,
    max_entries: usize,
) -> Result<Metadata, Error> {
    decode_entries(entries, max_bytes, max_entries, |entry, range| {
        Bytes::copy_from_slice(&entry[range])
    })
}

fn decode_entries<E: AsRef<[u8]>, I: Iterator<Item = E>>(
    entries: impl Fn() -> I,
    max_bytes: usize,
    max_entries: usize,
    retain: impl Fn(&E, std::ops::Range<usize>) -> Bytes,
) -> Result<Metadata, Error> {
    let mut total = 0usize;
    let mut valid = true;
    for (index, entry) in entries().enumerate() {
        let entry = entry.as_ref();
        total = total
            .checked_add(entry.len())
            .filter(|n| *n <= max_bytes)
            .ok_or(Error::LimitExceeded)?;
        if index >= max_entries {
            return Err(Error::LimitExceeded);
        }
        valid &= validate_entry(entry).is_ok();
    }
    // Bounds take precedence even if an earlier entry had invalid escapes.
    // This pass allocates nothing; invalid collections never build a partial map.
    if !valid {
        return Err(Error::InvalidEscape);
    }
    let mut metadata = Metadata::new();
    for entry in entries() {
        let bytes = entry.as_ref();
        let (key, value) = split(bytes);
        let key_end = key.len();
        let value_start = bytes.len() - value.len();
        let field = |range: std::ops::Range<usize>| {
            let input = &bytes[range.clone()];
            Ok::<_, Error>(match unescape(input, decoded_len(input)?)? {
                Cow::Borrowed(_) => retain(&entry, range),
                Cow::Owned(bytes) => Bytes::from(bytes),
            })
        };
        metadata.insert(field(0..key_end)?, field(value_start..bytes.len())?);
    }
    Ok(metadata)
}

fn split(entry: &[u8]) -> (&[u8], &[u8]) {
    match entry.iter().position(|b| *b == b'=') {
        Some(index) => (&entry[..index], &entry[index + 1..]),
        None => (entry, &entry[entry.len()..]),
    }
}
fn hex(byte: u8) -> Result<u8, Error> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err(Error::InvalidEscape),
    }
}
fn decoded_len(mut input: &[u8]) -> Result<usize, Error> {
    let mut len = input.len();
    while let Some(index) = input.iter().position(|b| *b == b'%') {
        let escape = input
            .get(index + 1..index + 3)
            .ok_or(Error::InvalidEscape)?;
        hex(escape[0])?;
        hex(escape[1])?;
        len -= 2;
        input = &input[index + 3..];
    }
    Ok(len)
}
fn unescape(input: &[u8], len: usize) -> Result<Cow<'_, [u8]>, Error> {
    if len == input.len() {
        return Ok(Cow::Borrowed(input));
    }
    let mut output = Vec::with_capacity(len);
    let mut remaining = input;
    while let Some(index) = remaining.iter().position(|b| *b == b'%') {
        output.extend_from_slice(&remaining[..index]);
        let escape = remaining
            .get(index + 1..index + 3)
            .ok_or(Error::InvalidEscape)?;
        output.push(hex(escape[0])? * 16 + hex(escape[1])?);
        remaining = &remaining[index + 3..];
    }
    output.extend_from_slice(remaining);
    Ok(Cow::Owned(output))
}

/// Append one HTTP-safe header entry to a reusable buffer. Escape `%`, `=`, space,
/// control bytes and non-ASCII bytes; literal `+` is preserved. Encoding spaces
/// prevents HTTP header whitespace trimming from changing metadata values.
/// No temporary buffers are allocated; a sufficiently capacious output does not
/// allocate. The caller creates a separate header value for each encoded entry.
pub fn encode_entry(key: &[u8], value: &[u8], output: &mut Vec<u8>) {
    fn append(input: &[u8], output: &mut Vec<u8>) {
        const HEX: &[u8; 16] = b"0123456789ABCDEF";
        for &byte in input {
            if (b'!'..=b'~').contains(&byte) && byte != b'%' && byte != b'=' {
                output.push(byte);
            } else {
                output.extend_from_slice(&[
                    b'%',
                    HEX[(byte >> 4) as usize],
                    HEX[(byte & 15) as usize],
                ]);
            }
        }
    }
    append(key, output);
    output.push(b'=');
    append(value, output);
}

pub(crate) fn decode_component(input: &[u8]) -> Result<Cow<'_, [u8]>, Error> {
    unescape(input, decoded_len(input)?)
}
fn validate_entry(input: &[u8]) -> Result<(), Error> {
    let (key, value) = split(input);
    decoded_len(key)?;
    decoded_len(value)?;
    Ok(())
}
