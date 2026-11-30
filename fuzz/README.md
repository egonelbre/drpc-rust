# Fuzzing

Install `cargo-fuzz`, a nightly Rust toolchain and Python 3.11 or newer. From the
repository root:

```sh
python3 scripts/seed-fuzz.py
ASAN_OPTIONS=quarantine_size_mb=32:thread_local_quarantine_size_kb=1024 cargo +nightly fuzz run frame -- -max_total_time=60 -timeout=10 -rss_limit_mb=512 -max_len=8192
```

Replace `frame` and `-max_len` to run another target:

| Target | Maximum input | Checks |
|---|---:|---|
| `frame` | 8,192 | Frame parsing and round trips |
| `packet` | 8,192 | Packet assembly and ID ordering across frames |
| `metadata_status` | 4,096 | Metadata and status decoding |
| `connection` | 8,192 | Server behavior with arbitrary peer bytes |
| `lifecycle` | 256 | Invokes, messages, terminal packets and cleanup |
| `flush` | 33 | Partial writes, blocked flushes and cancellation |
| `pool` | 64 | Acquisition, return, expiration, eviction and call drops |
| `http_metadata` | 4,096 | Binary headers, malformed escapes and round trips |
| `http_framing` | 8,192 | Frames, status output and JSON encoding |
| `http_request` | 4,096 | Request parsing and unary/streaming dispatch |

AddressSanitizer stays enabled. The smaller quarantine keeps its retained
allocations within the 512 MiB process limit. The ten-second input timeout
catches hangs, including always-ready Tokio loops that prevent paused time
from advancing.

## Seeds and failures

`seed-fuzz.py` reads `fuzz/Cargo.toml` and requires seeds for every target. It
uses Go fixtures and saved regressions, including repeated invokes, JSON float
round trips and status escape expansion. Generated corpora and crash files live
under `fuzz/corpus` and `fuzz/artifacts` and are ignored by Git.

Reproduce a finding with its saved input and add a deterministic regression
before fixing it. Check whether a memory-limit failure comes from the library
or sanitizer overhead: an early lifecycle run hit the limit with 155 MiB in
ASan's quarantine, while its saved input replayed 1,000 times successfully.

## Runtime targets

Connection and lifecycle targets run the Tokio server over a small duplex
transport with paused time. Shutdown must finish within a virtual-time limit.
They check parsing, panics and cleanup; Go response comparisons are in the
conformance tests.

The pool target runs up to 64 operations over 32-byte duplex transports. It
opens calls, sends messages, cancels, drops streams and finish waits, clears the
cache, expires entries and aborts connections. Every server task must join and
every observed client driver must exit within two seconds of virtual time.

The flush target shares its harness with `conformance/tests/flush_schedules.rs`.
The first byte selects the operation, deadline, frame size and initial stall.
Later bytes control write budgets, flushes, peer packets, time, cancellation and
abort. The test waits for an observed stall before injecting events. It checks
that finish waits for flush or transport drop, the first result survives, and
all tasks finish. Outgoing bytes are decoded separately by the wire reader.

HTTP request fuzzing drops pending reads, retries terminal errors and exercises
unary and streaming bodies. It checks response lengths, size hints, context
cancellation and body drops. HTTP framing fuzzing independently parses generated
Twirp JSON, counts trailer lines and checks output limits.

## Runs

GitHub runs fuzzing only on demand. Start the `fuzzing` workflow from the
Actions page or run:

```sh
gh workflow run fuzz.yml
```

It runs all ten targets for 20 minutes each, with a ten-second per-input timeout
and a 40-minute limit per job. Each job uploads its corpus and crash artifacts
even after failure. Pushes, pull requests and scheduled jobs do not run fuzzing.

The ten local 20-minute runs completed on 2026-11-27. Counts, source revisions,
limits and log checksums are in the [recorded runs](../docs/testing.md#recorded-fuzz-runs).
