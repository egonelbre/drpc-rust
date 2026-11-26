# Go compatibility baseline

The implementation targets Go DRPC commit
`8bb742481cf5b1b30e73287e61a75173b81f4a39`. On 2026-11-26,
`git -C ../drpc ls-remote origin HEAD refs/heads/main` returned that commit
for both refs; the local checkout was clean and at the same revision.
The original plan pinned `ffb56f25696291f152aedcee03132988061e962a`.

Nine intervening commits include three pool fixes/dependency changes,
StopWrites, SoftCancelGrace, sticky transport write errors, hard cancellation
before Invoke, nil cancellation error normalization, and a generic Go encoder
MarshalAppend change. The wire encoding and metadata layout did not change.

This document supersedes statements in the original plan that soft-cancel
grace is unavailable or has no Go counterpart. With soft cancel enabled:

- Before Invoke completes, cancellation destroys the transport.
- Without grace, a busy write destroys the transport immediately.
- With grace, stop new writes and stop the active message at the next frame
  boundary. Attempt Cancel with a new message ID. Grace bounds both waiting
  for the original write and writing Cancel itself; expiration destroys the
  transport. Go retries at 100 microseconds up to 5 milliseconds backoff.
- A transport write error is sticky and destroys the connection. Resetting a
  writer must never make the failed transport reusable.

## Deliberate parser differences

- Rust accounts for 31 bytes of maximum frame overhead. Go still uses 28 in
  its read-buffer guard despite supporting ten-byte varints.
- Rust rejects tenth varint bytes greater than 1. Go shifts overflowing bits
  out of its uint64 and accepts terminating bytes 2..127. Canonical encodings
  are identical; accepting that overflow is not required for interoperability.
- Rust never wraps the minimum message ID after `u64::MAX`. It accepts the
  next stream, but rejects replay in the exhausted stream. Go wraps to zero.
- Rust rejects advertised oversized frames before reading their body and caps
  buffered input before allocation. Go checks after appending. Read chunk
  sizes can therefore affect which malformed streams Go accepts.
- Metadata uses byte strings, preserving Go's non-UTF-8 strings. Decoding is
  strict like Go, including duplicate-key overwrite. Emission is sorted for
  reproducibility; Go's randomized map iteration is semantically equivalent.
- Error status messages also preserve arbitrary bytes, with lossy conversion
  only for display. Short payloads produce Go's synthetic invalid-data status.

## Dependencies and decisions

Rust 1.100, edition 2024, Tokio only. Runtime payloads are `bytes::Bytes`;
Prost belongs to generated bindings, not runtime encoding. One active RPC per
transport. No unsafe Rust. Metadata and status are bounded by packet limits.
Optional ecosystem adapters remain gated on a concrete consumer as specified
in M6; they are not unconditional release requirements.
