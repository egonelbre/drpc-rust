# Windows compilation verification

On 2026-11-27, source revision `acd4b46a302676db4dd0f662ee519511d6d1f915`
passed library checks for both `x86_64-pc-windows-gnu` and
`x86_64-pc-windows-msvc` from the macOS arm64 host. Rust was
`1.100.0 (0ef1bc386 2026-11-09)` and Cargo was
`1.100.0 (3acc79c0c 2026-11-05)`.

For each target, these commands exited zero:

```sh
cargo check -p drpc -p drpc-pool -p drpc-migrate -p drpc-http \
  --target TARGET --all-features --lib
cargo check -p drpc --no-default-features --lib --target TARGET
```

This verifies Windows-conditional library code and its dependency types with
all optional features, plus the client-only core configuration. It does not
link executables, execute tests, exercise Windows sockets/timers, or verify
Windows Go interoperability. The host-side generator, examples and test binaries
are outside these commands. The required Windows CI gate remains outstanding.

Local logs are under `target/windows-verification/` (not committed):

| Log | SHA-256 |
|---|---|
| `gnu-check.log` | `2251be849771745906d7053d3cda4132434cec38fc11561d5194eb09ab4fc424` |
| `msvc-check.log` | `6c22170dda534490f0110fccc4f5a8372476c7fde27fee55f8e35cabf6bd15cf` |
| `gnu-minimal.log` | `4d9434edda95f00590529d9c8d8304774a9ad13828ed4a9d50b0c6756020b802` |
| `msvc-minimal.log` | `ee659d5bc03f36050da8ca0d0dd3b4fa266f790f186904b3515e6526325b970a` |

A separate trivial Windows executable probe could not link with the installed
Zig 0.16.0 cross-linker: it could not resolve `synchronization` and `msvcrt`.
No Windows executable was produced or run through the installed CrossOver
22.0.1. This is a limitation of that local toolchain attempt, not evidence of a
DRPC source defect or proof that every possible local cross-linker is unusable.
The CI workflow uses a Windows runner and does not depend on this linker setup.

Upstream `refs/heads/main` was rechecked during this audit and still points to
`8bb742481cf5b1b30e73287e61a75173b81f4a39`, matching `conformance/go-pin`.
