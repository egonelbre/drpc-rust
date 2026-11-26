# Local 20-minute fuzz verification

On 2026-11-27, all ten fuzz targets completed their requested 1,200-second
campaign on macOS arm64. Every process exited zero and reported 1,201 seconds.
There were no reported sanitizer failures, input timeouts or process memory-limit
failures. This is bounded test evidence, not a proof of safety for all inputs.

| Target | Executions | Seconds | Maximum input bytes | Reported peak RSS (MiB) |
|---|---:|---:|---:|---:|
| `frame` | 76,724,190 | 1201 | 8,192 | 114 |
| `packet` | 36,041,993 | 1201 | 8,192 | 133 |
| `metadata_status` | 39,304,859 | 1201 | 8,192 | 118 |
| `http_metadata` | 2,326,284 | 1201 | 8,192 | 131 |
| `http_framing` | 4,535,117 | 1201 | 8,192 | 152 |
| `http_request` | 2,467,310 | 1201 | 4,096 | 127 |
| `connection` | 6,518,797 | 1201 | 8,192 | 117 |
| `lifecycle` | 1,038,755 | 1201 | 256 | 132 |
| `pool` | 307,000 | 1201 | 64 | 134 |
| `flush` | 2,735,185 | 1201 | 33 | 110 |

The execution total is 171,999,490; these are not counts
of unique cases. Campaigns reused the accumulated local corpus. They overlapped
on a ten-logical-CPU, 32 GiB host, so execution rates are not throughput benchmarks.

## Scope and reproduction

The production source baseline was `a473b38c11d921ce0bcb0fdbb80b74dcdcb4ecc8`. The first four campaigns
started there; the remaining six started after test/documentation-only commits
through `4fb444a`. Later additions, including `Error::code()`, are covered by their
own tests rather than retroactively by these already-running binaries. The exact
Go pin is `8bb742481cf5b1b30e73287e61a75173b81f4a39`; the hot fuzz loops do not launch Go. Differential
fixtures and live Go/Rust tests remain separate checks.

Toolchain: `rustc 1.102.0-nightly (6c709eb42 2026-11-25)`; cargo-fuzz 0.13.2 with its default AddressSanitizer
instrumentation. Each target used the following settings, with `TARGET` and
`MAX_LEN` replaced by its table row:

```sh
CARGO_NET_OFFLINE=true \
ASAN_OPTIONS=quarantine_size_mb=32:thread_local_quarantine_size_kb=1024 \
cargo +nightly fuzz run TARGET -- \
  -max_total_time=1200 -timeout=10 -rss_limit_mb=1024 -max_len=MAX_LEN
```

The metadata/status and HTTP metadata harnesses ignore inputs over 4 KiB even
though these campaigns used an 8 KiB generator limit. CI now uses 4 KiB for those
targets. The fresh HTTP fixture seeds added in `9222657` were validated separately
by isolated corpus replay; these campaigns did not restart with that fresh corpus.
Fuzzing did not modify the Go pin or any wire-compatibility expectations.

## Retained evidence

Local logs and per-log SHA-256 values are retained under the ignored directory
`target/fuzz-soak-2026-11-27/`. Its `summary.json` records counts, limits, toolchain,
source baseline and every observed exit code. The summary SHA-256 is:

```text
596e3e6b9d55af94dd6e41cca400e3887fdd5531c242df4b385fef2f0adbdb59
```

Corpus growth remains in `fuzz/corpus/`; no new failing input required promotion
to a regression. The configured hosted Linux jobs and platform release matrix
remain unexecuted. Local macOS campaigns do not substitute for those results.
