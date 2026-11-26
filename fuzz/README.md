# Fuzzing

Install `cargo-fuzz` and a nightly Rust toolchain, then from the repo root:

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

Initial local smoke results (2026-11-26, macOS arm64, nightly 1.102):
frame 12,834,871 executions and metadata/status 4,156,661 executions in 31
seconds each, no crashes. Packet assembly also completed a 31-second seeded
run without a crash. Repeat after parser or lifecycle changes; these counts
are observations, not safety guarantees.
