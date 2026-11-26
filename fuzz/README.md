# Fuzzing

Install `cargo-fuzz`, a nightly Rust toolchain and Python 3.11 or newer, then
from the repo root:

```
python3 scripts/seed-fuzz.py
cargo +nightly fuzz run frame -- -max_total_time=60 -rss_limit_mb=512 -max_len=8192
cargo +nightly fuzz run packet -- -max_total_time=60 -rss_limit_mb=512 -max_len=8192
cargo +nightly fuzz run metadata_status -- -max_total_time=60 -rss_limit_mb=512 -max_len=8192
```

The packet target feeds a persistent bounded reader, checks strict ID ordering,
and seeds all packet kinds from Go. Frame parsing and strict metadata/status
have separate targets. Keep discoveries as deterministic regressions before
fixing them. Short runs are smoke tests, not evidence that all inputs are safe.

Default cargo-fuzz sanitizer instrumentation is enabled. Generated coverage
corpora and artifacts are local; deterministic seeds are regenerated from
checked-in Go vectors and explicit regressions.

The seed script reads the target list from `fuzz/Cargo.toml` and fails if any
registered target receives no deterministic seed in that invocation, even when a
local corpus already exists. HTTP targets receive the pinned Go metadata entries,
framing bodies and request bytes within their input caps. The metadata harness
uses newline-separated entries; the request harness tries each input under all
three protocol modes. These seeds guide exploration; differential Go assertions
remain in the conformance suite. The framing corpus also retains the JSON float
round-trip and 8 KiB status-expansion regressions.

Initial local smoke results (2026-11-26, macOS arm64, nightly 1.102):
frame 12,834,871 executions and metadata/status 4,156,661 executions in 31
seconds each, no crashes. Packet assembly also completed a 31-second seeded
run without a crash. Repeat after parser or lifecycle changes; these counts
are observations, not safety guarantees.

Full-connection and lifecycle targets drive the actual Tokio server through a
bounded duplex transport, with paused time and a virtual-time shutdown assertion.
An independent libFuzzer wall-clock timeout also catches iterations that keep
the runtime continuously runnable and prevent virtual time from advancing:

```
ASAN_OPTIONS=quarantine_size_mb=32:thread_local_quarantine_size_kb=1024 cargo +nightly fuzz run connection -- -timeout=10 -max_total_time=60 -rss_limit_mb=512 -max_len=8192
ASAN_OPTIONS=quarantine_size_mb=32:thread_local_quarantine_size_kb=1024 cargo +nightly fuzz run lifecycle -- -max_total_time=60 -timeout=10 -rss_limit_mb=512 -max_len=256
```

The first connection campaign completed 520,032 executions in 31 seconds. The
first lifecycle campaign reached the process RSS limit: ASan reported 28 MiB of
live heap, mostly libFuzzer feature tables, plus 155 MiB in its quarantine. The
saved input replayed 1,000 times without failure. With a 32 MiB quarantine and
the same 512 MiB process limit, the lifecycle target completed 99,836 executions
in 31 seconds. Address sanitization remains enabled. The repeated-invoke input
is preserved as a deterministic seed; this was not a demonstrated library leak.

The lifecycle target fuzzes lifecycle-related input, panic resistance and cleanup.
It does not compare responses with a semantic state model; deterministic state
traces and Go conformance remain separate requirements.

After the observability and TLS shutdown changes, fresh 31-second campaigns
completed 454,680 connection inputs and 67,538 lifecycle inputs without failure,
using the explicit 10-second per-input timeout and 32 MiB ASan quarantine.

The `pool` target reuses the deterministic pool lifecycle harness. Up to 64
operations exercise keyed acquisition, echo messages, normal completion, cancel,
stream drop, dropped finish waits, cache clearing, expiration and abrupt client
abort over 32-byte duplex transports. Teardown must release all observed client
drivers and join every server task within two seconds of virtual time. This is
an ownership/cleanup check, not a Go semantic oracle or proof of all interleavings.

```
ASAN_OPTIONS=quarantine_size_mb=32:thread_local_quarantine_size_kb=1024 cargo +nightly fuzz run pool -- -max_total_time=60 -timeout=10 -rss_limit_mb=512 -max_len=64
```

The initial local pool campaign completed 19,549 inputs in 31 seconds without
failure. CI runs a short campaign and scheduled hardening runs 20 minutes.

The `http_metadata` target round-trips arbitrary binary keys and values through
HTTP-safe header encoding, parses arbitrary malformed headers, and checks
collection assembly against individual-entry decoding. The first local ASan
campaign completed 451,551 inputs in 31 seconds without failure, with a 32 MiB
quarantine and 512 MiB process limit. Independent Go semantics are covered by the
269-case oracle, including an upstream malformed-escape panic that Rust rejects.
After replacing internal invariant panics with error propagation, a second
31-second campaign completed 292,414 inputs without failure.

The `http_framing` target checks arbitrary frame headers and length bounds,
binary frame round trips, and chunked text output against one-shot base64. Its
first local ASan campaign completed 2,147,181 inputs in 31 seconds without failure
(maximum input 8 KiB, 32 MiB quarantine, 512 MiB process limit). CI includes both
short and scheduled campaigns. Request flags remain raw, matching Go's ignored
flags; this target does not claim to test an HTTP service or message decoding.

HTTP framing fuzzing also exercises bounded status encoding. It parses generated
Twirp JSON independently with serde_json, checks valid UTF-8 values, checks
trailer line counts, and verifies transactional output-limit rejection. Success
caps account for sixfold JSON escape expansion. An 8 KiB all-NUL regression
checks that a 64 KiB cap correctly rejects the larger encoded name/message.
After extending status names to raw bytes and correcting that harness cap, a
local ASan campaign completed 319,992 inputs in 31 seconds without failure.

`http_request` runs the Tokio request reader over short reads that alternate
Ready and Pending. It drops the initial pending read future before resuming,
checks sticky errors, compares binary input against the frame parser, and
round-trips encoded text frames. Arbitrary Twirp and malformed base64 inputs
use explicit payload/text bounds. The first local ASan campaign completed
272,565 inputs in 31 seconds without failure (4 KiB maximum input, 10-second
per-input timeout, 32 MiB quarantine and 512 MiB process cap).

The request target also drives unary HTTP dispatch with arbitrary bodies and
valid header values, checks bounded response sizes, drains each response `Buf`,
and verifies exact body size hints and termination. A local ASan campaign of
this combined reader/dispatch target completed 123,683 inputs in 31 seconds
without failure. Go response semantics remain checked by independent fixtures.

HTTP request fuzzing now builds valid framed inputs for the streaming dispatcher,
varies message counts and terminal errors, and drops bodies between frames. It
checks response bounds, optional exact size hints, final termination and context
cancellation on both completion and early drop. The local ASan campaign completed
185,709 inputs in 31 seconds without failure.

The `http_framing` target also exercises the optional bounded Serde JSON codec.
A local 31-second run completed 397,511 inputs after finding and fixing a finite
float round-trip discrepancy with serde_json's default parsing mode. The codec
now enables `float_roundtrip`; `tests/encoding.rs` retains the failing value.

The `flush` target shares a public-client fault harness with
`conformance/tests/flush_schedules.rs`. The first byte selects send/close-send/
close/error, an optional deadline, split size, and whether the initial stall is
inside a write or flush. Up to 32 subsequent bytes control write budgets, flush
stall/release/failure, remote close/error/cancel/close-send, time advancement,
local cancellation, supervisor abort, and peer EOF. An observed transport stall
synchronizes the first event; no sleep infers readiness.

The finish waiter must not return while flush remains pending unless the transport
has been dropped. Every schedule must join its sender, finish waiter and peer
reader, close the client, drop the transport, and preserve its first terminal
result. Outgoing bytes are bounded and decoded independently by the wire reader.
This checks ownership, framing and teardown invariants, not a complete semantic
state model. The separate Go flush fixtures define send-result compatibility.

```
ASAN_OPTIONS=quarantine_size_mb=32:thread_local_quarantine_size_kb=1024 cargo +nightly fuzz run flush -- -max_total_time=60 -timeout=10 -rss_limit_mb=512 -max_len=33
```

The deterministic suite runs 768 schedules. CI includes a short campaign and
scheduled hardening includes a 20-minute campaign; configuration alone does not
prove those remote jobs ran.

The first local campaign completed 183,411 schedules in 31 seconds without a
finding. Temporarily restoring the pre-fix driver made the deterministic suite
fail on premature flush release; restoring the current driver made it pass.
The flag-based invariant starts only once poll_flush actually returns Pending.
It does not replace targeted interrupted-prefix flushing or retained-send outcome
tests, which cover failures this harness would not necessarily observe.


## Extended local adapter campaigns

On 2026-11-27, macOS arm64 with nightly 1.102, two campaigns used
`-max_total_time=180 -timeout=10 -rss_limit_mb=512` with address sanitization
and `ASAN_OPTIONS=quarantine_size_mb=32:thread_local_quarantine_size_kb=1024`.
They reused the accumulated local corpus; execution counts are not counts of
unique cases and depend on that corpus.

| Target | Maximum input | Executions | Elapsed | Final reported RSS | Result |
|---|---:|---:|---:|---:|---|
| pool | 64 bytes | 102,989 | 181 s | 119 MiB | No finding |
| http_request | 4,096 bytes | 961,668 | 181 s | 115 MiB | No finding |

The pool campaign exercises ownership and cleanup schedules. The HTTP campaign
checks bounded request parsing and unary/streaming dispatch, including abandoned
reads and response-body drops. These are longer than the earlier 31-second smoke
runs but do not replace the configured 20-minute scheduled campaigns or Go
semantic fixtures. Both processes exited successfully. The campaigns overlapped
briefly with each other and test builds, so their execution rates are not
performance measurements. Reproduce by running the commands above with
`-max_total_time=180` and the respective maximum input sizes.


The pull-request smoke job caps each input at ten seconds and the whole job at
20 minutes. It uploads `fuzz/artifacts` and `fuzz/corpus` even after failure, as
the scheduled jobs already do, so a discovered input is available for replay.
The scheduled HTTP request target uses its actual 4 KiB accepted input limit;
larger inputs are rejected by the harness before exercising request handling.
Artifact configuration is not evidence that a hosted run or upload succeeded.


All ten local 20-minute campaigns completed on 2026-11-27. See
[`docs/fuzz-verification.md`](../docs/fuzz-verification.md) for counts, limits,
source scope and the retained log checksum manifest. Hosted runs remain pending.
