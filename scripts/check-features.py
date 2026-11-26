#!/usr/bin/env python3
"""Check consumer dependency isolation using the workspace lockfile and cache."""
import json
from pathlib import Path
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
# Known ecosystem, codegen, instrumentation and test-only dependencies must not
# enter minimal consumers. This is deliberately not a transitive allowlist for
# Tokio: a legitimate Tokio dependency update need not change this policy.
OPTIONAL = {
    "drpc-build", "drpc-pool", "drpc-http", "drpc-migrate", "prost", "prost-build",
    "prost-derive", "pbjson", "pbjson-build", "serde", "serde_json", "http",
    "http-body", "hyper", "base64", "tracing", "tracing-core", "rustls", "loom",
    "proptest", "stats_alloc",
}
HTTP = {"drpc-http", "http", "http-body", "base64"}
JSON = {"serde", "serde_json"}
# label, dependencies (crate, features, defaults), core features, allowed extras
CASES = [
    ("core default", [("drpc", [], True)], {"default", "server"}, set()),
    ("core minimal", [("drpc", [], False)], set(), set()),
    ("core stats", [("drpc", ["stats"], False)], {"stats"}, set()),
    ("core tracing", [("drpc", ["tracing"], False)], {"tracing"}, {"tracing", "tracing-core"}),
    ("pool", [("drpc-pool", [], True)], {"pool"}, {"drpc-pool"}),
    ("migration", [("drpc-migrate", [], True)], None, {"drpc-migrate"}),
    ("HTTP binary", [("drpc-http", [], True)], set(), HTTP),
    ("HTTP JSON", [("drpc-http", ["json"], True)], set(), HTTP | JSON),
    ("adapters together", [(name, [], True) for name in ["drpc-pool", "drpc-migrate", "drpc-http"]],
     {"pool"}, HTTP | {"drpc-pool", "drpc-migrate"}),
]


def metadata(directory, dependencies, host):
    lines = ['[package]', 'name = "drpc-feature-check"', 'version = "0.0.0"',
             'edition = "2024"', '[workspace]', '[dependencies]']
    for name, features, defaults in dependencies:
        path = json.dumps(str(ROOT / "crates" / name))
        lines.append(f'{name} = {{ path = {path}, features = {json.dumps(features)}, '
                     f'default-features = {str(defaults).lower()} }}')
    (directory / "Cargo.toml").write_text("\n".join(lines) + "\n", encoding="utf-8")
    # Cargo may prune unused packages and add the temporary consumer, but all
    # dependency versions start from the repository's resolved versions.
    shutil.copyfile(ROOT / "Cargo.lock", directory / "Cargo.lock")
    result = subprocess.run([
        "cargo", "metadata", "--offline", "--format-version=1",
        "--filter-platform", host, "--manifest-path", str(directory / "Cargo.toml"),
    ], check=True, text=True, capture_output=True)
    return json.loads(result.stdout)


def main():
    version = subprocess.run(["rustc", "-vV"], check=True, text=True, capture_output=True).stdout
    host = next(line.removeprefix("host: ") for line in version.splitlines() if line.startswith("host: "))
    with tempfile.TemporaryDirectory(prefix="drpc-features-") as temporary:
        directory = Path(temporary)
        (directory / "src").mkdir()
        (directory / "src" / "lib.rs").write_text("", encoding="utf-8")
        for label, dependencies, core_features, allowed in CASES:
            graph = metadata(directory, dependencies, host)
            names = {package["id"]: package["name"] for package in graph["packages"]}
            resolved = graph["resolve"]["nodes"]
            nodes = {names[node["id"]] for node in resolved}
            leaked = (nodes & OPTIONAL) - allowed
            if leaked:
                raise SystemExit(f"{label}: unexpected dependencies: {sorted(leaked)}")
            core = [node for node in resolved if names[node["id"]] == "drpc"]
            if len(core) > 1:
                raise SystemExit(f"{label}: multiple core versions in the dependency graph")
            actual = set(core[0]["features"]) if core else None
            if actual != core_features:
                raise SystemExit(f"{label}: core features {actual}, expected {core_features}")
            missing = allowed - nodes
            if missing:
                raise SystemExit(f"{label}: expected dependencies missing: {sorted(missing)}")
            print(f"{label}: dependency isolation passes")


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as error:
        raise SystemExit(error.stderr or str(error)) from error
