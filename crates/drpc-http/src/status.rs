//! Go-compatible Twirp error bodies and grpc-web trailer payloads.
use std::io::{self, Write};

/// A borrowed HTTP failure. Numeric DRPC codes remain opaque; they are not
/// automatically translated into Twirp names. An explicit Twirp code takes
/// precedence in textual codes, just as Go's string-valued `Code` method does.
#[derive(Clone, Copy, Debug)]
pub struct Failure<'a> {
    /// Numeric DRPC code. Zero becomes grpc status 2 when reporting a failure.
    pub code: u64,
    /// Optional Twirp code as raw Go string bytes, including custom names,
    /// non-UTF-8 bytes and the empty string.
    pub twirp_code: Option<&'a [u8]>,
    /// Raw error message, preserving Go's possibly non-UTF-8 error strings.
    pub message: &'a [u8],
}
impl<'a> From<&'a drpc::Status> for Failure<'a> {
    fn from(status: &'a drpc::Status) -> Self {
        Self {
            code: status.code,
            twirp_code: None,
            message: &status.message,
        }
    }
}
impl Failure<'_> {
    /// HTTP status for a Twirp failure. Numeric DRPC codes and unknown names
    /// yield 500. The caller must use `application/json` for the error response.
    pub fn http_status(self) -> u16 {
        match self.twirp_code {
            Some(b"canceled" | b"deadline_exceeded") => 408,
            Some(b"invalid_argument" | b"malformed" | b"out_of_range") => 400,
            Some(b"not_found" | b"bad_route") => 404,
            Some(b"already_exists" | b"aborted") => 409,
            Some(b"permission_denied") => 403,
            Some(b"unauthenticated") => 401,
            Some(b"resource_exhausted") => 429,
            Some(b"failed_precondition") => 412,
            Some(b"unimplemented") => 501,
            Some(b"unavailable") => 503,
            _ => 500,
        }
    }
}

/// Append a Twirp JSON error body using Go's formatting and HTML escaping.
/// Invalid UTF-8 bytes become individual replacement characters, matching Go rather
/// than lossy string conversion that can merge consecutive invalid bytes.
/// The cap applies to the appended body only. Limit rejection leaves `output`
/// untouched and allocates nothing. Accepted output uses no temporary buffers;
/// the caller's vector may grow. Returns the HTTP response status.
pub fn twirp(failure: Failure<'_>, output: &mut Vec<u8>, max_size: usize) -> io::Result<u16> {
    append_bounded(output, max_size, |out| {
        out.write_all(b"{\n    \"code\": ")?;
        if let Some(code) = failure.twirp_code {
            json_string(code, out)?;
        } else if failure.code != 0 {
            write!(out, "\"drpcerr({})\"", failure.code)?;
        } else {
            out.write_all(b"\"unknown\"")?;
        }
        out.write_all(b",\n    \"msg\": ")?;
        json_string(failure.message, out)?;
        out.write_all(b"\n}")
    })?;
    Ok(failure.http_status())
}

/// Append a grpc-web trailer payload (without the five-byte frame header).
/// `None` reports success. Failures retain opaque numeric codes; zero becomes 2.
/// CR/LF become spaces and leading/trailing ASCII spaces or tabs are trimmed,
/// exactly as Go's `textproto.TrimString` after newline replacement. Other bytes
/// remain unchanged. These fields belong inside the body, not HTTP headers.
/// The cap applies only to appended bytes, and rejection leaves output untouched.
pub fn grpc_trailer(
    failure: Option<Failure<'_>>,
    output: &mut Vec<u8>,
    max_size: usize,
) -> io::Result<()> {
    append_bounded(output, max_size, |out| {
        let status = failure.map_or(0, |f| if f.code == 0 { 2 } else { f.code });
        write!(out, "grpc-status: {status}\r\n")?;
        if let Some(failure) = failure {
            out.write_all(b"grpc-code: ")?;
            if let Some(code) = failure.twirp_code {
                trailer_value(code, out)?;
            } else if failure.code != 0 {
                write!(out, "drpcerr({})", failure.code)?;
            } else {
                out.write_all(b"unknown")?;
            }
            out.write_all(b"\r\ngrpc-message: ")?;
            trailer_value(failure.message, out)?;
            out.write_all(b"\r\n")?;
        }
        Ok(())
    })
}

pub(crate) fn append_bounded(
    output: &mut Vec<u8>,
    max_size: usize,
    render: impl Fn(&mut dyn Write) -> io::Result<()>,
) -> io::Result<()> {
    struct Count {
        size: usize,
        limit: usize,
    }
    impl Write for Count {
        fn write(&mut self, input: &[u8]) -> io::Result<usize> {
            self.size = self
                .size
                .checked_add(input.len())
                .filter(|n| *n <= self.limit)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "message too large"))?;
            Ok(input.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count {
        size: 0,
        limit: max_size,
    };
    render(&mut count)?;
    output
        .try_reserve_exact(count.size)
        .map_err(|_| io::ErrorKind::OutOfMemory)?;
    struct Bounded<'a> {
        output: &'a mut Vec<u8>,
        start: usize,
        maximum: usize,
    }
    impl Write for Bounded<'_> {
        fn write(&mut self, input: &[u8]) -> io::Result<usize> {
            if input.len() > self.maximum - (self.output.len() - self.start) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "message too large",
                ));
            }
            self.output
                .try_reserve(input.len())
                .map_err(|_| io::ErrorKind::OutOfMemory)?;
            self.output.extend_from_slice(input);
            Ok(input.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let start = output.len();
    let result = render(&mut Bounded {
        output,
        start,
        maximum: max_size,
    });
    if result.is_err() {
        output.truncate(start);
    }
    result
}

fn trailer_value(mut input: &[u8], out: &mut dyn Write) -> io::Result<()> {
    // Replace CR/LF before trimming: all four of these bytes become trim space.
    let trim = |b: &u8| matches!(b, b' ' | b'\t' | b'\r' | b'\n');
    while input.first().is_some_and(trim) {
        input = &input[1..];
    }
    while input.last().is_some_and(trim) {
        input = &input[..input.len() - 1];
    }
    while let Some(index) = input.iter().position(|b| matches!(b, b'\r' | b'\n')) {
        out.write_all(&input[..index])?;
        out.write_all(b" ")?;
        input = &input[index + 1..];
    }
    out.write_all(input)
}

fn json_string(mut input: &[u8], out: &mut dyn Write) -> io::Result<()> {
    out.write_all(b"\"")?;
    while !input.is_empty() {
        match std::str::from_utf8(input) {
            Ok(valid) => {
                json_valid(valid, out)?;
                break;
            }
            Err(error) => {
                let (valid, rest) = input.split_at(error.valid_up_to());
                // The validator guarantees this prefix, but propagate errors
                // rather than relying on unchecked conversion or panicking.
                json_valid(
                    std::str::from_utf8(valid).map_err(|_| io::ErrorKind::InvalidData)?,
                    out,
                )?;
                out.write_all("\u{fffd}".as_bytes())?;
                input = rest.get(1..).ok_or(io::ErrorKind::InvalidData)?;
            }
        }
    }
    out.write_all(b"\"")
}
fn json_valid(input: &str, out: &mut dyn Write) -> io::Result<()> {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for ch in input.chars() {
        match ch {
            '"' => out.write_all(b"\\\"")?,
            '\\' => out.write_all(b"\\\\")?,
            '\n' => out.write_all(b"\\n")?,
            '\r' => out.write_all(b"\\r")?,
            '\t' => out.write_all(b"\\t")?,
            '\u{8}' => out.write_all(b"\\b")?,
            '\u{c}' => out.write_all(b"\\f")?,
            ch if ch < '\u{20}' || matches!(ch, '<' | '>' | '&' | '\u{2028}' | '\u{2029}') => {
                let n = ch as usize;
                out.write_all(&[
                    b'\\',
                    b'u',
                    HEX[(n >> 12) & 15],
                    HEX[(n >> 8) & 15],
                    HEX[(n >> 4) & 15],
                    HEX[n & 15],
                ])?;
            }
            ch => {
                let mut bytes = [0; 4];
                out.write_all(ch.encode_utf8(&mut bytes).as_bytes())?;
            }
        }
    }
    Ok(())
}
