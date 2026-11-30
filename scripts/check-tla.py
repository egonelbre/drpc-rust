#!/usr/bin/env python3
"""Check the bounded Rust driver model and require its mutations to fail."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
MODEL = ROOT / "conformance/tla/Driver.tla"
CONFIG = MODEL.with_suffix(".cfg")
URL = "https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar"
SHA256 = "df7cef5d37bcca879817424c001696e07fd094d68a72690449af3045fd972469"
CASES = {
    "soft-grace": {},
    "soft-immediate": {"Grace": False, "Metadata": False},
    "hard-cancel": {"Soft": False},
    "stalled-io": {"StallAt": "boundary", "Responds": False},
    "stalled-partial": {"StallAt": "partial", "Responds": False},
    "stalled-flush": {"StallAt": "flush", "Responds": False},
    "responsive-no-deadlines": {"Timeouts": False},
}
# Each negative case must fail the named check, not merely exit unsuccessfully.
MUTATIONS = {
    "early-finish": ({"FinishWaits": False}, "Invariant FinishBarrier is violated"),
    "lost-accepted-send": ({"KeepAccepted": False}, "Invariant AcceptedNotLost is violated"),
    "cancel-before-invoke": ({"CancelAfterInvoke": False}, "Invariant CancelFollowsInvoke is violated"),
    "split-frame": ({"CancelAtBoundary": False}, "Invariant WholeFrames is violated"),
    "finish-before-drop": ({"DropBeforeFinish": False}, "Invariant FinishBarrier is violated"),
    "replace-terminal": ({"FirstTerminal": False}, "Invariant FirstResultWins is violated"),
    "unbounded-cancel": ({"BoundCancel": False, "StallAt": "boundary", "Responds": False},
                         "Temporal property EventuallyDone was violated"),
    "unbounded-partial": ({"BoundCancel": False, "StallAt": "partial", "Responds": False},
                          "Temporal property EventuallyDone was violated"),
    "unbounded-cancel-flush": ({"BoundCancelFlush": False, "StallAt": "flush", "Responds": False},
                               "Temporal property EventuallyDone was violated"),
}


def config(overrides):
    text = CONFIG.read_text()
    for key, value in overrides.items():
        literal = str(value).upper() if isinstance(value, bool) else json.dumps(value)
        text, count = re.subn(rf"(?m)^(\s*{key}\s*=\s*)\S+$", rf"\g<1>{literal}", text)
        if count != 1:
            raise ValueError(f"expected one constant {key}, found {count}")
    return text


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--download", action="store_true", help="download the pinned jar if absent")
    parser.add_argument("--jar", type=Path, default=ROOT / "target/tla/tla2tools.jar")
    parser.add_argument("--case", action="append", choices=list(CASES) + list(MUTATIONS),
                        help="run selected cases; default runs all positive and negative cases")
    parser.add_argument("--timeout", type=int, default=180, help="seconds allowed per case")
    args = parser.parse_args()
    if args.timeout <= 0:
        parser.error("--timeout must be positive")
    jar = args.jar.resolve()
    if not jar.exists():
        if not args.download:
            parser.error("TLC jar missing; use --download or --jar")
        jar.parent.mkdir(parents=True, exist_ok=True)
        with urllib.request.urlopen(URL, timeout=60) as response:
            data = response.read()
        if hashlib.sha256(data).hexdigest() != SHA256:
            raise RuntimeError("downloaded TLC jar checksum mismatch")
        jar.write_bytes(data)
    if hashlib.sha256(jar.read_bytes()).hexdigest() != SHA256:
        raise RuntimeError("TLC jar checksum mismatch")

    report_path = ROOT / "target/tla/results.json"
    report_path.unlink(missing_ok=True)
    results = []
    for name in args.case or list(CASES) + list(MUTATIONS):
        negative = name in MUTATIONS
        overrides, expected = MUTATIONS[name] if negative else (CASES[name], None)
        # One call suffices to demonstrate each broken safety/liveness rule.
        if negative:
            overrides = {**overrides, "Calls": 1}
        folder = ROOT / "target/tla" / name
        folder.mkdir(parents=True, exist_ok=True)
        cfg = folder / "Driver.cfg"
        cfg.write_text(config(overrides))
        log = folder / "tlc.log"
        command = ["java", "-Xmx1g", "-XX:+UseParallelGC", "-cp", str(jar), "tlc2.TLC",
                   "-workers", "1", "-seed", "1", "-fp", "0",
                   "-cleanup", "-noGenerateSpecTE", "-metadir", str(folder / "states"),
                   "-config", str(cfg), str(MODEL)]
        print(f"Checking {name}...", flush=True)
        start = time.monotonic()
        with log.open("w") as output:
            try:
                process = subprocess.run(command, cwd=ROOT, stdout=output, stderr=subprocess.STDOUT,
                                         timeout=args.timeout, check=False)
            except subprocess.TimeoutExpired as error:
                raise RuntimeError(f"{name} timed out; see {log}") from error
        text = log.read_text()
        if negative:
            passed = process.returncode != 0 and expected in text
        else:
            passed = process.returncode == 0 and "Model checking completed. No error has been found." in text
        if not passed:
            raise RuntimeError(f"{name} failed verification (exit {process.returncode}); see {log}")
        stats = re.findall(r"([\d,]+) states generated, ([\d,]+) distinct states found", text)
        if not stats:
            raise RuntimeError(f"{name} produced no exploration statistics; see {log}")
        result = {"case": name, "expected_failure": expected,
                  "generated": int(stats[-1][0].replace(",", "")),
                  "distinct": int(stats[-1][1].replace(",", "")),
                  "seconds": round(time.monotonic() - start, 2)}
        results.append(result)
        print(f"  passed: {result['distinct']:,} distinct states, {result['seconds']}s", flush=True)
    report = {"model_sha256": hashlib.sha256(MODEL.read_bytes()).hexdigest(),
              "config_sha256": hashlib.sha256(CONFIG.read_bytes()).hexdigest(),
              "tlc_sha256": SHA256, "results": results}
    report_path.write_text(json.dumps(report, indent=2) + "\n")
    print(f"Results: {report_path}")


if __name__ == "__main__":
    main()
