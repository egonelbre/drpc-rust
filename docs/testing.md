# Testing

Run the workspace tests with the pinned Go oracle:

```sh
./scripts/prepare-go.sh
DRPC_INTEROP=required cargo test --workspace --all-features --locked
cargo test -p drpc --no-default-features --locked
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
```

[Conformance](../conformance/README.md) describes Go fixtures and live calls.
[CONTRIBUTING](../CONTRIBUTING.md) has package, feature and documentation checks.
[Fuzzing](../fuzz/README.md) lists targets and commands;
[performance](performance.md) covers allocation and resource tests.

Tokio tests separately control time, short I/O, blocked flushes and task cleanup.
CI runs ordinary tests on Linux, macOS and Windows. Scheduled jobs repeat
lifecycle tests 20 times and run stress tests. The separate GitHub fuzzing
workflow runs only on demand; see [fuzzing](../fuzz/README.md#runs).
TLA+ runs locally.

## Recorded platform runs

These are dated local results, not the current hosted CI status. Source IDs use
the reworded history; parentheses give IDs in the original logs. Their file trees
are identical. Logs and archives under `target/` are local artifacts.

| Date | Host and source | Result |
|---|---|---|
| 2026-11-27 | Linux arm64, `4009cf2` (was `5477746`) | Full command list below passed |
| 2026-11-27 | Linux x86-64 under Rosetta, `8330d93` (was `8ee2341`) | Same list passed under emulation |
| 2026-11-27 | Linux arm64, `59314b5` (was `f3d5c33`) | Formatting, Clippy, workspace/client-only tests, rustdoc and core allocations passed |
| 2026-11-27 | Windows cross-compilation, `ca15edb` (was `acd4b46`) | GNU and MSVC libraries checked; no executable linked or ran |
| 2026-11-30 | macOS arm64, runtime `5cc44af` (was `931e33a`) | Required-Go all-feature workspace tests, formatting and Clippy passed |

Linux used Rust 1.100.0, Cargo 1.100.0 and Go 1.27.2 in a clean
`golang:1.27.2` container, image digest
`sha256:820153096fda4de6ac1b7194d12e416b7dd8f4e9a33d17e0345b111b945162d8`.
The amd64 run used Rosetta, four CPUs, 4 GiB and `CARGO_BUILD_JOBS=2`;
its image ID was
`sha256:2d658507a011f1eadc0114d7a421b312b2e77d9042a24036a26e267cc9231677`.
Both used the pinned Go revision and fresh container build caches.

The full Linux runs used the workspace commands above, followed by:

```sh
RUSTDOCFLAGS='-D warnings' cargo doc -p drpc -p drpc-build -p drpc-pool -p drpc-migrate -p drpc-http --all-features --no-deps --locked
python3 scripts/check-features.py
python3 scripts/check-packages.py
for package in drpc-conformance drpc-pool drpc-migrate drpc-http; do
    cargo bench -p "$package" --bench allocations --locked
done
cargo test -p drpc-conformance --example tls --locked
cargo test -p drpc-conformance --test stress --release --locked -- --ignored
cargo bench -p drpc-conformance --bench resources --locked
```

The later arm64 run did not repeat package/feature checks, adapter allocations,
TLS or stress. Linux unary calls used 35 allocations and 12,319
bytes, with 2,122 bytes retained after 1,000 calls. Framing, prepared rejected
opens, warmed pool cycles and migration cycles allocated nothing. Raw HTTP
unary used four allocations; 1,024 static streaming messages plus a trailer
used one. Resource measurements are in [performance](performance.md).

Windows checks ran on macOS with Rust 1.100.0, for each of
`x86_64-pc-windows-gnu` and `x86_64-pc-windows-msvc`:

```sh
cargo check -p drpc -p drpc-pool -p drpc-migrate -p drpc-http --target TARGET --all-features --lib
cargo check -p drpc --no-default-features --lib --target TARGET
```

The Zig 0.16.0 executable probe could not find `synchronization` and `msvcrt`,
so that attempt stopped at library compilation.

Platform log SHA-256 values, with paths relative to `target/`:

| Log | SHA-256 |
|---|---|
| `linux-verification/results/run.log` | `6ae538d18141883cd388405f5d44e29283c58232f4463601f97b609c5c401773` |
| `linux-amd64-verification/results/run.log` | `acf712d3f323985cabf4f5f72f87d22ddb68ac7b5ceece4566e54bd4dc0f9d55` |
| `linux-current-verification/results/run.log` | `3df37116cf73268c20822d60c7065a093c58193df9c865b0bed8b1c43a1b042e` |
| `windows-verification/gnu-check.log` | `2251be849771745906d7053d3cda4132434cec38fc11561d5194eb09ab4fc424` |
| `windows-verification/msvc-check.log` | `6c22170dda534490f0110fccc4f5a8372476c7fde27fee55f8e35cabf6bd15cf` |
| `windows-verification/gnu-minimal.log` | `4d9434edda95f00590529d9c8d8304774a9ad13828ed4a9d50b0c6756020b802` |
| `windows-verification/msvc-minimal.log` | `ee659d5bc03f36050da8ca0d0dd3b4fa266f790f186904b3515e6526325b970a` |

## Recorded fuzz runs

All ten targets ran locally for 20 minutes on 2026-11-27, macOS arm64, using
Rust nightly 1.102 and cargo-fuzz 0.13.2 with AddressSanitizer. Every process
exited zero, with no sanitizer, input-timeout or memory-limit failure.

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

The first four runs started at `7800668` (was `a473b38`); the others included test and
documentation changes through `d6fef2a` (was `4fb444a`). They reused the existing corpus.
Later features and new fixture seeds were not part of these runs.

Commands used `TARGET` and `MAX_LEN` from the table:

```sh
CARGO_NET_OFFLINE=true \
ASAN_OPTIONS=quarantine_size_mb=32:thread_local_quarantine_size_kb=1024 \
cargo +nightly fuzz run TARGET -- \
  -max_total_time=1200 -timeout=10 -rss_limit_mb=1024 -max_len=MAX_LEN
```

The two metadata harnesses ignore inputs over 4 KiB; current commands use that
limit. Execution counts include repeated inputs and depend on the corpus. The
runs overlapped, so their rates are not benchmarks.

Logs and `summary.json` are in `target/fuzz-soak-2026-11-27/`. The summary hash is
`596e3e6b9d55af94dd6e41cca400e3887fdd5531c242df4b385fef2f0adbdb59`.

## TLA+ model

```sh
python3 scripts/check-tla.py --download
```

The 2026-12-01 run used models and runner `01a1525`, mapped to runtime
`dfef5ee`, on macOS arm64 with Java 19.0.1. TLC reported
`2026.11.28.004411 (rev: 40a7882)`. It used one worker, seed 1, fingerprint 0,
a 1 GiB heap and 180 seconds per case, with no state or depth cutoff.

| Model | Configuration | Distinct states |
|---|---|---:|
| Driver | `soft-grace` | 254,976 |
| Driver | `soft-immediate` | 177,984 |
| Driver | `hard-cancel` | 107,968 |
| Driver | `stalled-io` | 11,630 |
| Driver | `stalled-partial` | 13,500 |
| Driver | `stalled-flush` | 16,214 |
| Driver | `responsive-no-deadlines` | 90,869 |
| Server | `server` | 175,318 |
| Server | `server-shutdown` | 175,318 |
| Server | `server-stuck-handlers` | 175,318 |
| Server | `server-silent-peer` | 175,318 |

All eleven completed. The server configurations differ only in fairness, so
they explore the same states and check different liveness assumptions. All
sixteen broken variants failed their required property. The driver's
Cancel-flush variant reached a pending Cancel flush and stuttered forever when
its timeout was disabled. See the [model README](../conformance/tla/README.md)
for properties, source mapping and assumptions. This checks the bounded models;
it does not establish that the Rust implementation refines them.

SHA-256 values:

| File | SHA-256 |
|---|---|
| Driver model | `decfec8d4ab9f69b9ade00250ab96da8f6d042cfd133f40713b501d0b1310750` |
| Driver configuration | `1ac05f92c5e2ae285032f6bb851ebc085b83154441e1d94a1fed2f359c126b4d` |
| Server model | `0f28298439b6daae0cebbfda3510ff4a9d897f6c100463cb50c7ce08203f499c` |
| Server configuration | `6b27480df190736802bf4f68aa060ffbdbee1e5d20dcd2a887476f6f9add937f` |
| TLC jar | `df7cef5d37bcca879817424c001696e07fd094d68a72690449af3045fd972469` |

Logs are in `target/tla/<case>/tlc.log`; `target/tla/results.json` records
the completed counts and hashes. TLA+ is excluded from GitHub CI.
