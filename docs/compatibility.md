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

## Later Go fixes reviewed locally

The local Go `tla` branch through `8aeec05` adds fixes after the pinned revision.
Its `4e43996` change bounds an idle soft-cancel write to 100 ms even without a
grace period. Rust already bounded that write and now uses the same 100 ms
default; `cancel_write_timeout` remains configurable. The paused-time regression
checks both the default and an explicit override, including transport destruction
before completion. This review does not change the reproducible oracle pin or
claim those local Go commits are available from the upstream CI checkout.

The other reviewed runtime fixes map to these Rust guarantees:

| Go fix | Rust behavior and evidence |
|---|---|
| `449a8e1`, `8aeec05`: retain early remote errors through send/flush failure | `Client::unary` preserves the remote status. The early-error regression now covers registered and unknown methods with requests spanning multiple frames, followed by successful reuse. Receive does not perform a caller-side flush; the pending-flush matrix checks send outcomes and retained terminal errors separately. |
| `8d9dbaa`: no Close before Invoke | Typed unary encoding happens before opening the call. Raw streams are exposed only after Invoke flush; rejected metadata and dropped queued opens consume no stream ID or wire output. Activated setup cancellation destroys the transport. |
| `598f067`, `d209410`: finished calls must not cancel a pooled transport | The driver publishes `finish()` and releases pool accounting only after I/O cleanup. Terminal/pending-flush and hard-teardown tests enforce that barrier. The pooled finish/reuse test also cancels the old call's token after cache return. |
| `f8ef7ee`: preserve the cancellation reason during transport teardown | The sole driver owns transport I/O and teardown. Busy cancellation returns its reason through pending commands after destroying the transport; deadline, interrupted-send and hard-teardown tests cover those paths. |
| `6f66d8c`: document non-reading handlers | `Mux::register` and `Ctx::cancellation` explain that unread messages can delay peer Close/Cancel. The slow-receiver regression checks backpressure and delayed terminal packets. |

The Go context-hold API and its TLA model are implementation-specific. Rust uses
its existing terminal-result/finish-barrier separation rather than exposing a
matching context-hold API.

## Versioned manifest

[`conformance/compatibility.json`](../conformance/compatibility.json) is the
machine-readable manifest. It records all publishable crate versions, the exact
Go revision, MSRV/edition, fixture format version and four required RPC shapes.
Wire deviations and generated-source changes have separate document references.
A test compares the manifest with Cargo metadata and the oracle pin.

The manifest currently declares an unreleased implementation and no
release-supported platforms. Linux/macOS/Windows are verification targets, not
support claims. Local test evidence is recorded in `progress.md` and the Linux
report; only reviewed required CI results can establish a released support row.
A release must update both the manifest and its explicit unreleased test guard.

Fixture format version 1 identifies the current schemas under
`conformance/vectors`. Adding cases within those schemas does not change the
format version. Removing/renaming required fields, changing their types or
changing their meaning requires a version change and review of fixture consumers.
It is independent of the Go revision and Rust crate/API versions.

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
- Unknown-RPC paths use Go's `%q` escaping, including unassigned Unicode scalars,
  noncharacters and invalid UTF-8 bytes. The printable classification is generated
  from the conformance Go toolchain and checked against the pinned mux across
  every Unicode scalar.

## Deliberate runtime differences

- A handler status longer than `max_message_size` is truncated to fit. Go
  sends the full status, and a peer with the same limit then closes the
  connection.

## Optional statistics

Successful-call payload totals, metadata and remote-error accounting match the
pinned Go client/server fixture. Headers are excluded. Client Invoke/metadata
output counts, while server setup input precedes stream creation and does not.

Failure and cancellation totals are implementation-specific: Go increments when
passing a frame to its buffered writer; Rust increments once at the frame's first
transport write attempt. Go can therefore count several buffered frames before
discovering a failed transport, where Rust counts only the attempted frame. These
counters do not represent bytes confirmed delivered to the peer. Wire-I/O observer
events remain separate. Collection retains every distinct path for its lifetime,
including unknown server methods, as Go does; path cardinality is unbounded.

## Dependencies and decisions

Rust 1.100, edition 2024, Tokio only. Runtime payloads are `bytes::Bytes`;
Prost belongs to generated bindings, not runtime encoding. One active RPC per
transport. No unsafe Rust. Metadata and status are bounded by packet limits.
Ecosystem adapters remain optional dependencies. The current all-parts task
includes the named M6 pool, stats, migration and HTTP adapters; release readiness
is tracked separately in `progress.md`.

HTTP metadata preserves Go's literal `+`, first-`=` splitting, binary percent
decoding and last-value-wins behavior. The bounded Rust parser returns an error
on malformed escapes, including percent-only fields that panic in pinned Go.
Go's HTTP wrapper silently discards metadata parsing errors; the Rust primitive
returns them so a future adapter can choose that policy explicitly.

HTTP request readers reject oversized Twirp bodies rather than reproduce Go's
`LimitReader` truncation. grpc-web retains Go's inclusive 4 MiB input cap and
ignored request flags. Text requests additionally bound encoded input bytes,
including CR/LF, to prevent unlimited whitespace processing. The API reads one
unary/server-stream request; it does not promise grpc-web client streaming.

Unary HTTP dispatch follows Go's exact protocol selection, decoded URL paths,
unrestricted methods and malformed-metadata discard. Rust additionally caps
metadata, outgoing Twirp messages and error text. Oversized error text becomes a
bounded generic failure; malformed body I/O uses `invalid HTTP request body`
instead of reproducing platform-specific Go error strings.
