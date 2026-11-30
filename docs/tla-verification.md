# Rust driver TLA+ verification

Recorded 2026-11-30 on macOS 26.7.3 arm64 with OpenJDK 19.0.1. The model and
runner are committed at `701822c`; the mapped Rust runtime is `931e33a`.
This run checked a bounded abstraction, not refinement of the Rust binary.
The Go repository and compatibility pin were not changed.

## Reproduce

```sh
python3 scripts/check-tla.py --download
```

The checked-in runner downloads the official `v1.8.0` release asset and verifies
its checksum. This asset reports `TLC2 Version 2026.11.28.004411 (rev: 40a7882)`.
The run used one worker, seed 1, fingerprint index 0, a 1 GiB heap and a
180-second timeout per case. No state/depth constraints truncated exploration.
The CI job uses Java 21; this record establishes the local Java 19 result only.

Model SHA-256:
`decfec8d4ab9f69b9ade00250ab96da8f6d042cfd133f40713b501d0b1310750`

Base configuration SHA-256:
`1ac05f92c5e2ae285032f6bb851ebc085b83154441e1d94a1fed2f359c126b4d`

TLC jar SHA-256:
`df7cef5d37bcca879817424c001696e07fd094d68a72690449af3045fd972469`

## Completed positive checks

Each case checked all nine named invariants (including `TypeOK`) and
`EventuallyDone`. The base case enables metadata, soft cancellation, grace,
ready I/O, peer responses and caller deadlines. All cases use two calls;
`soft-immediate` disables grace and metadata, `hard-cancel` disables soft cancel,
and `responsive-no-deadlines` disables caller deadlines. The stalled cases allow
setup, then permanently block non-setup I/O at boundary, partial frame or flush,
respectively, with no peer response.

| Configuration | Generated states | Distinct states |
|---|---:|---:|
| `soft-grace` | 734,909 | 254,976 |
| `soft-immediate` | 506,201 | 177,984 |
| `hard-cancel` | 324,755 | 107,968 |
| `stalled-io` | 39,951 | 11,630 |
| `stalled-partial` | 46,859 | 13,500 |
| `stalled-flush` | 56,835 | 16,214 |
| `responsive-no-deadlines` | 272,060 | 90,869 |

The seven cases explored 673,141 distinct states summed across configurations.
Configurations overlap; this is not a globally deduplicated count.

## Expected negative checks

Each mutation uses one call and must fail the indicated check. The runner
rejects a timeout, parse error or unrelated failure instead of counting it as
an expected counterexample.

| Mutation | Required violation | Distinct states |
|---|---|---:|
| `early-finish` | `FinishBarrier` | 190 |
| `lost-accepted-send` | `AcceptedNotLost` | 287 |
| `cancel-before-invoke` | `CancelFollowsInvoke` | 38 |
| `split-frame` | `WholeFrames` | 1,116 |
| `finish-before-drop` | `FinishBarrier` | 33 |
| `replace-terminal` | `FirstResultWins` | 343 |
| `unbounded-cancel` | `EventuallyDone` | 548 |
| `unbounded-partial` | `EventuallyDone` | 628 |
| `unbounded-cancel-flush` | `EventuallyDone` | 896 |

All nine produced the required violation. In `unbounded-cancel-flush`, only the
timeout for a pending Cancel flush is disabled. Its counterexample reaches
`pending = "cancel"`, `phase = "flush"`, a set terminal result and unreleased
active call, then stutters forever. This distinguishes a blocked flush from a
blocked first write. The broken variant changes the model, not Rust.

## Mapping and limits

The [model README](../conformance/tla/README.md) maps actions to Rust functions
and executable regression tests. Independent standards and specification reviews
found one coverage gap in the initial model: the stalled-I/O case could not reach
partial writes or flush. Separate phase stalls and the targeted Cancel-flush
mutation fixed that gap; the follow-up review found no remaining issue within
the declared scope. No Rust implementation defect was identified by this work.

Bounds are two calls, one application command per call and two message frames.
Fairness assumes eventual polling of enabled driver steps and configured timers.
There is no proof of Tokio wakeups, concrete timeout duration, inbound buffering,
server handler cleanup, exact operation replies or real pool cache behavior.
There is no generated source mapping or Rust trace replay. These remain useful
extensions; passing the model does not replace runtime and interoperability tests.

The required-Go all-feature workspace suite, formatting and all-feature workspace
Clippy passed with the unchanged runtime. `actionlint .github/workflows/ci.yml`
passed for the new CI job. Hosted CI results are separate from this local record.

Full logs/counterexamples are retained locally under `target/tla/<case>/tlc.log`,
and `target/tla/results.json` records this run's counts and hashes. The CI job
uploads those files even on failure. These generated files and the jar are ignored
by Git; rerun the command to regenerate them.
