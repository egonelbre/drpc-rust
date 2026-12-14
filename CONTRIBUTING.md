# Development

Use Rust stable (minimum 1.100, edition 2024). Async runtime work uses Tokio.
The Go reference revision and deliberate parser differences are recorded in
`docs/compatibility.md`; follow `conformance/README.md` to build the oracle.

Before committing a logical change, run its focused tests and build it. Run
`cargo fmt --all --check`, `cargo clippy --workspace --all-targets --all-features --locked -- -D warnings`,
and `DRPC_INTEROP=required cargo test --workspace --all-features --locked` before completing a slice.
Keep network input bounded before allocation. Do not add unsafe code. New
public async methods need cancellation/drop semantics and tests at the public
API. Test short reads, short writes, zero progress and never-waking transports.

Use `fuzz/README.md` for sanitizer-instrumented fuzzing. Preserve discoveries
as deterministic tests. Do not change the reference pin merely to make a
failing compatibility case disappear; document and test each intentional
difference. Do not copy the 2022 prototype implementation.

Commit conventions are in `AGENTS.md`. Keep each commit buildable and limited
to one logical change. CI gates missing Go as a failure rather than a skip.

Run `python3 scripts/check-tla.py --download` for the bounded Rust client
driver and server handler TLA+ models (Java required). It checks twelve
configurations and eighteen deliberately broken variants. See `conformance/tla/README.md` for the source mapping, fairness
assumptions and excluded behavior. This checks an abstraction, not the Rust
binary; keep the mapping current and turn applicable counterexamples into Rust
regressions. Run this locally when needed; TLA+ is excluded from GitHub CI to
avoid hosted compute costs. The runner keeps logs under `target/tla/`.

After building the workspace with all features, run
`python3 scripts/check-features.py` to check isolated consumer dependency graphs.
It uses the workspace lockfile and local Cargo cache, without network access.
The cases cover core default/minimal/stats, pool, migration, HTTP with
and without JSON, and combined adapters. They check exact core features and keep
known optional ecosystem, codegen and test dependencies out of minimal consumers.

Run `python3 scripts/check-packages.py` to package all five publishable crates,
check the included README and license files, and build an isolated consumer of
the unpacked archives with every crate feature. It uses local registry patches
for unpublished sibling crates and the workspace lockfile/cache. Pass
`--allow-dirty` only when intentionally verifying uncommitted changes. This check
does not publish packages and does not certify a release.

The scheduled platform jobs run 20 fail-fast repetitions of the core and adapter
unit/integration suites before the million-call stress and TCP resource checks:

```sh
for attempt in $(seq 1 20); do
    cargo test -p drpc -p drpc-pool -p drpc-migrate -p drpc-http --all-features --tests --locked || exit
done
```

This covers public lifecycle, cancellation, timer, queue, fault and cleanup tests
on the three configured platforms. It excludes conformance/Go fixtures, doc
tests and the separate long stress workload; those retain their own checks.
A passing repetition run reduces evidence of flakiness but does not prove all
interleavings safe.
