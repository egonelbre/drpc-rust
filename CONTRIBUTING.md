# Development

Use Rust stable (minimum 1.100, edition 2024). Async runtime work uses Tokio.
The Go reference revision and deliberate parser differences are recorded in
`docs/compatibility.md`; follow `conformance/README.md` to build the oracle.

Before committing a logical change, run its focused tests and build it. Run
`cargo fmt --all --check`, `cargo clippy --workspace --all-targets -- -D warnings`,
and `DRPC_INTEROP=required cargo test --workspace` before completing a slice.
Keep network input bounded before allocation. Do not add unsafe code. New
public async methods need cancellation/drop semantics and tests at the public
API. Test short reads, short writes, zero progress and never-waking transports.

Use `fuzz/README.md` for sanitizer-instrumented fuzzing. Preserve discoveries
as deterministic tests. Do not change the reference pin merely to make a
failing compatibility case disappear; document and test each intentional
difference. Do not copy the 2022 prototype implementation.

Commit conventions are in `AGENTS.md`. Keep each commit buildable and limited
to one logical change. CI gates missing Go as a failure rather than a skip.

Run the pool pending-call counter models with
`RUSTFLAGS='--cfg drpc_loom' cargo test -p drpc --lib --features pool accounting::tests`.
This substitutes Loom atomics in the implementation under test. Tokio notification
and cancellation behavior are covered separately by paused-runtime tests.
