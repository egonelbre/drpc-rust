#!/usr/bin/env python3
"""Build the publishable archives as an isolated, offline consumer."""
import argparse
import json
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile

ROOT = Path(__file__).resolve().parents[1]
CRATES = ["drpc", "drpc-build", "drpc-pool", "drpc-migrate", "drpc-http"]


def run(*args, **kwargs):
    return subprocess.run(args, cwd=ROOT, check=True, text=True, **kwargs)


def unpack(archive, destination):
    with tarfile.open(archive) as package:
        for member in package:
            target = destination / member.name
            target.resolve().relative_to(destination.resolve())
            if member.isdir():
                target.mkdir(parents=True, exist_ok=True)
            elif member.isfile():
                target.parent.mkdir(parents=True, exist_ok=True)
                with package.extractfile(member) as source, target.open("wb") as output:
                    shutil.copyfileobj(source, output)
            else:
                raise SystemExit(f"unsupported archive entry: {member.name}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--allow-dirty", action="store_true", help="include current uncommitted changes")
    args = parser.parse_args()
    metadata = json.loads(run("cargo", "metadata", "--offline", "--no-deps", "--format-version=1",
                              capture_output=True).stdout)
    versions = {p["name"]: p["version"] for p in metadata["packages"] if p["name"] in CRATES}
    features = {p["name"]: sorted(p["features"]) for p in metadata["packages"] if p["name"] in CRATES}
    target = Path(metadata["target_directory"])
    command = ["cargo", "package", "--offline", "--all-features", "--no-verify"]
    for name in CRATES:
        command.extend(["-p", name])
    if args.allow_dirty:
        command.append("--allow-dirty")
    run(*command)

    # Cargo 1.100's multi-package verifier can fail with "no hash listed" for
    # unpublished sibling crates. Compile the actual archives through a fresh
    # consumer and local registry patches instead; no source-tree paths remain.
    with tempfile.TemporaryDirectory(prefix="drpc-packages-") as temporary:
        directory = Path(temporary)
        paths = {}
        for name in CRATES:
            folder = f"{name}-{versions[name]}"
            unpack(target / "package" / f"{folder}.crate", directory)
            paths[name] = directory / folder
            if (paths[name] / "LICENSE").read_bytes() != (ROOT / "LICENSE").read_bytes():
                raise SystemExit(f"{name}: packaged license differs from repository license")
            if not (paths[name] / "README.md").is_file():
                raise SystemExit(f"{name}: packaged README missing")
        consumer = directory / "consumer"
        (consumer / "src").mkdir(parents=True)
        (consumer / "src" / "lib.rs").write_text(
            "\n".join(f"pub use {name.replace('-', '_')};" for name in CRATES) + "\n", encoding="utf-8")
        manifest = ['[package]', 'name = "drpc-package-check"', 'version = "0.0.0"',
                    'edition = "2024"', '[workspace]', '[dependencies]']
        for name, path in paths.items():
            manifest.append(f'{name} = {{ path = {json.dumps(str(path), ensure_ascii=False)}, '
                            f'features = {json.dumps(features[name])} }}')
        manifest.append('[patch.crates-io]')
        for name, path in paths.items():
            manifest.append(f'{name} = {{ path = {json.dumps(str(path), ensure_ascii=False)} }}')
        (consumer / "Cargo.toml").write_text("\n".join(manifest) + "\n", encoding="utf-8")
        shutil.copyfile(ROOT / "Cargo.lock", consumer / "Cargo.lock")
        run("cargo", "check", "--offline", "--manifest-path", str(consumer / "Cargo.toml"),
            "--target-dir", str(target / "package-check"))
        print("All five packaged crates contain README/license files and build together.")


if __name__ == "__main__":
    main()
