# Conformance

Run from the repository root:

```
./scripts/prepare-go.sh
DRPC_INTEROP=required cargo test -p drpc-conformance
```

The setup script archives the exact pin from `../drpc` (or `DRPC_GO_SOURCE`),
then builds the Go oracle without modifying that checkout. Missing live-oracle
binaries fail when `DRPC_INTEROP=required`. Checked-in golden vectors always run.

Regenerate and verify the vectors:

```
./target/conformance/go-oracle vectors > conformance/vectors/wire.jsonl
DRPC_INTEROP=required cargo test -p drpc-conformance
```

The 512 seeded vectors cover all 64 kinds, control flags, fragmented messages,
and IDs 1, 127, 128, 2^63-1, 2^63, and u64::MAX. Rust consumes each using
several chunk sizes. Rust emission is compared byte-for-byte and sent back
through Go's Reader. Metadata is compared as a decoded map; status messages
remain bytes. Malformed regressions are checked with both readers.
