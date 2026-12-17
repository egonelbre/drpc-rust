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

When changing call completion, check what the caller sees and whether the
connection can be reused. Exercise the same failure through the raw and
generated clients. With Tokio time paused, try the failure on both sides
of a flush, after a peer half-close, and between a deadline and the next
timer tick. Run `cargo test -p drpc --lib --no-default-features --locked`
to check the client without server support.

Use `fuzz/README.md` for sanitizer-instrumented fuzzing. Preserve discoveries
as deterministic tests. Do not change the reference pin merely to make a
failing compatibility case disappear; document and test each intentional
difference. Do not copy the 2022 prototype implementation.

Commit conventions are in `AGENTS.md`. Keep each commit buildable and limited
to one logical change. CI gates missing Go as a failure rather than a skip.

Run `python3 scripts/check-tla.py --download` for the bounded Rust client
driver and server handler TLA+ models (Java required). It checks thirteen
configurations and twenty-one deliberately broken variants. See `conformance/tla/README.md` for the source mapping, fairness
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

## macOS pre-push checks

GitHub Actions runs the workspace and scheduled checks on Linux and Windows.
On macOS, install the hook once per clone. With the default Git hooks directory
and no existing pre-push hook, run this from the repository root.

```sh
install -m 755 scripts/pre-push "$(git rev-parse --git-path hooks/pre-push)"
```

Keep a Go DRPC checkout containing the pinned revision at `../drpc` or set
`DRPC_GO_SOURCE` to its path. The hook runs `scripts/check.sh` and
`scripts/soak.sh` from a temporary copy of each distinct outgoing commit
at a branch or tag tip. Each copy builds in its own temporary Cargo target
directory so local edits and concurrent pushes cannot share test binaries.
The hook skips deletions, tags pointing to trees or blobs, and other refs
such as Git notes. A failed check blocks the push, as does a commit tip
that predates the two scripts.

Allow several minutes for the workspace checks, 20 lifecycle repetitions,
million-call stress test and TCP resource checks. To run them directly, use
`./scripts/check.sh && ./scripts/soak.sh`. Reinstall the hook if
`scripts/pre-push` changes.
