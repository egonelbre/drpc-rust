# Linux verification

The local Linux run on 2026-11-27 tests source commit
`5477746f5db8032998f68774ab88649a0317e0ef`. It uses a clean Git archive, without
host build outputs, inside a Docker Linux arm64 container. The only host mounts
are read-only input archives and a task-specific log directory. The Go reference
is separately archived from the exact commit in `conformance/go-pin`.

Environment:

- Linux `7.0.14-linuxkit`, `aarch64`.
- Rust `1.100.0 (0ef1bc386 2026-11-09)` and Cargo `1.100.0 (3acc79c0c 2026-11-05)`.
- Go `1.27.2 linux/arm64`.
- Image `golang:1.27.2`, digest
  `sha256:820153096fda4de6ac1b7194d12e416b7dd8f4e9a33d17e0345b111b945162d8`.

Rust 1.100 is the declared minimum version, and was also the stable version
resolved by the repository toolchain file during this run. This verifies that
version on Linux arm64; it is not a Windows, Linux x86-64 or hosted CI result.

The checks use fresh container-local Cargo/Go caches. After extracting source
into `/work` and the Go archive into `/work/target/go-reference`, the oracle is
built with `go build -mod=mod -o ../../target/conformance/go-oracle .` from
`conformance/go`; `conformance/go-pin` is copied to `target/conformance/go-pin`.
The following commands then run from `/work` in a fail-fast shell:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
DRPC_INTEROP=required cargo test --workspace --all-features --locked
cargo test -p drpc --no-default-features --locked
RUSTDOCFLAGS='-D warnings' cargo doc -p drpc -p drpc-build -p drpc-pool -p drpc-migrate -p drpc-http --all-features --no-deps --locked
python3 scripts/check-features.py
python3 scripts/check-packages.py
RUSTFLAGS='--cfg drpc_loom' cargo test -p drpc --lib --features pool accounting::tests --locked
for package in drpc-conformance drpc-pool drpc-migrate drpc-http; do
    cargo bench -p "$package" --bench allocations --locked
done
cargo test -p drpc-conformance --example tls --locked
cargo test -p drpc-conformance --test stress --release --locked -- --ignored
cargo bench -p drpc-conformance --bench resources --locked
```

The raw log is retained locally at `target/linux-verification/results/run.log`.
The run script and source/reference archives are under
`target/linux-verification/input`. These generated artifacts are ignored by Git.

Passed checks: formatting, Clippy, required-Go workspace tests (including
code-generation and doc tests), client-only core tests, strict public-crate docs,
all nine dependency-isolation cases, all five packaged-crate consumers, both
Loom accounting models, all four allocation executables, and both TLS tests.

Allocation observations from this run:

| Workload | Linux arm64 result |
|---|---:|
| Raw unary, both endpoints | 35 allocations / 12,319 bytes per call |
| Retained allocation after 1,000 warmed unary calls | 2,122 bytes |
| Writer framing, 10,000 split 64 KiB packets | 0 allocations / reallocations |
| Prepared cancelled/expired opens | 0 allocations |
| Warm pool take/put and acquire/drop, with/without expiry | 0 allocations / reallocations |
| Migration header/probe/replay, 10,000 cycles | 0 allocations |
| Raw HTTP unary, 10,000 calls | 40,000 allocations |
| HTTP streaming emission, 1,024 static messages plus trailer | 1 allocation |

These are platform/build observations, not portable allocation totals. In
particular, the earlier macOS unary and HTTP counts differ. The existing
zero-allocation and retained-memory assertions passed without changing their
thresholds.

The one-million-call stress test passed in 132.86 seconds across 100 reused
connections. The resource soak passed all 100 measured batches (10,000 TCP
connections plus 100 warm-up connections). Descriptors stayed at 11; retained
allocation ranged from 0 to 1,344 bytes; measured resident memory ranged from
2,985,984 to 3,137,536 bytes. All 101 deadline cases observed handler entry, with
zero pre-entry expirations. Existing lifecycle, descriptor, allocator and RSS
thresholds passed without adjustment.

The fail-fast runner reached `LINUX_CHECKS_PASSED` and the container exited zero.
The raw log SHA-256 is
`6ae538d18141883cd388405f5d44e29283c58232f4463601f97b609c5c401773`.
The container was removed after completion.

This closes the local Linux arm64/MSRV execution gap for the listed checks. It
does not execute the hosted workflow, Windows checks, advisory refresh or the
scheduled fuzz jobs. The stress elapsed time describes this container run, not
a throughput comparison with the earlier native macOS run.
