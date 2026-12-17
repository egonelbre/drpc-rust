"""Build the Go oracle and generators from the same pinned DRPC tree."""

import argparse
from hashlib import sha256
import os
from pathlib import Path
import shutil
import subprocess

ROOT = Path(__file__).resolve().parents[1]
MODULE = ROOT / "conformance/go"
TARGET = ROOT / "target"
OUTPUT = TARGET / "conformance"
SUFFIX = ".exe" if os.name == "nt" else ""
BINARY = OUTPUT / ("go-oracle" + SUFFIX)
STAMP = OUTPUT / "go-oracle.sha256"


def inputs(module, pin):
    digest = sha256(pin.encode("ascii"))
    for path in sorted(module.rglob("*")):
        if path.suffix == ".go" or path.name in ("go.mod", "go.sum"):
            digest.update(path.relative_to(module).as_posix().encode() + b"\0")
            digest.update(sha256(path.read_bytes()).digest())
    return digest


def stamp(digest, binary):
    digest.update(sha256(binary.read_bytes()).digest())
    return digest.hexdigest() + "\n"


def checkout(stage, pin):
    # Archive attributes and replacement refs can change the pinned contents.
    reference = os.environ.get("DRPC_GO_SOURCE", "../drpc")
    git = ["git", "--no-replace-objects", "-c", "core.sparseCheckout=false",
           "-c", "core.autocrlf=false", "-C", reference]
    env = dict(os.environ, GIT_INDEX_FILE=str(stage / "index"))
    tree = stage / "reference"
    tree.mkdir()
    subprocess.run([*git, "read-tree", pin], env=env, check=True)
    subprocess.run([*git, "checkout-index", "--all", f"--prefix={tree.as_posix()}/"],
                   env=env, check=True)
    dest = TARGET / "go-reference"
    if dest.exists():
        shutil.rmtree(dest)
    tree.rename(dest)


def generate(stage, build):
    build("protoc-gen-go", "google.golang.org/protobuf/cmd/protoc-gen-go")
    build("protoc-gen-go-drpc", "storj.io/drpc/cmd/protoc-gen-go-drpc")
    protoc = subprocess.check_output(
        ["cargo", "run", "--quiet", "--locked", "-p", "drpc-conformance", "--bin", "protoc-path"],
        text=True,
    ).strip()
    subprocess.run([
        protoc, "-I", "conformance/proto", "--go_out=conformance/go",
        "--go_opt=module=drpc-rust-conformance", "--go-drpc_out=conformance/go",
        "--go-drpc_opt=module=drpc-rust-conformance", "conformance/proto/echo.proto",
    ], env=dict(os.environ, PATH=str(stage) + os.pathsep + os.environ["PATH"]), check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["prepare", "generate", "verify"])
    parser.add_argument("--update-deps", action="store_true",
                        help="allow dependency changes in the disposable upstream comparison")
    args = parser.parse_args()
    os.chdir(ROOT)
    pin = (ROOT / "conformance/go-pin").read_text().strip()
    if args.action == "verify":
        if not STAMP.exists() or STAMP.read_text() != stamp(inputs(MODULE, pin), BINARY):
            raise SystemExit("Go oracle is stale or incomplete. Run scripts/prepare-go.sh")
        return

    OUTPUT.mkdir(parents=True, exist_ok=True)
    # Exclusive creation protects the shared reference while Go reads it.
    # This directory has the same depth as conformance/go for go.mod's replace.
    stage = TARGET / "go-build"
    try:
        stage.mkdir()
    except FileExistsError:
        raise SystemExit(f"{stage} exists. Wait for the active Go build or remove a stale stage.")
    try:
        if args.action == "prepare":
            STAMP.unlink(missing_ok=True)
        checkout(stage, pin)
        # Go may still write go.sum under -mod=readonly. Build a private copy.
        shutil.copytree(MODULE, stage, dirs_exist_ok=True)
        digest = inputs(stage, pin)
        mode = "mod" if args.update_deps else "readonly"

        def build(name, package):
            subprocess.run(["go", "build", "-buildvcs=false", f"-mod={mode}",
                            "-o", name + SUFFIX, package],
                           cwd=stage, env=dict(os.environ, GOWORK="off"), check=True)

        if args.action == "generate":
            generate(stage, build)
            return
        build("go-oracle", ".")
        binary = stage / BINARY.name
        marker = stage / STAMP.name
        marker.write_text(stamp(digest, binary))
        binary.replace(BINARY)
        marker.replace(STAMP)
    finally:
        shutil.rmtree(stage)


if __name__ == "__main__":
    main()
