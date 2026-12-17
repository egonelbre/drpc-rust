"""Exercise the oracle scripts with a small local module and two Git trees."""

import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile


def main():
    with tempfile.TemporaryDirectory(prefix="drpc-reference-") as directory:
        root = Path(directory)
        reference = root / "reference"
        source = root / "conformance/go"
        source.mkdir(parents=True)
        reference.mkdir()
        shutil.copytree(Path(__file__).parent, root / "scripts")
        env = dict(os.environ, DRPC_GO_SOURCE=str(reference), GOWORK=str(root / "absent.work"))
        for key in subprocess.check_output(["git", "rev-parse", "--local-env-vars"], text=True).split():
            env.pop(key, None)

        def git(*args):
            return subprocess.check_output(
                ["git", "-c", "user.name=test", "-c", "user.email=test@example.invalid",
                 "-c", "commit.gpgsign=false", "-c", "core.hooksPath=disabled", *args],
                cwd=reference, env=env, text=True,
            ).strip()

        def run(*args, success=True):
            result = subprocess.run(args, cwd=root, env=env, text=True, capture_output=True)
            if (result.returncode == 0) != success:
                raise RuntimeError(f"{args} returned {result.returncode}\n{result.stderr}")

        git("init", "-q")
        (reference / "go.mod").write_text("module example.org/ref\ngo 1.21\n")
        package = reference / "ref.go"
        package.write_text("package ref\nconst Value = 1\n")
        git("add", "go.mod", "ref.go")
        git("commit", "-qm", "one")
        pin = git("rev-parse", "HEAD")
        (source.parent / "go-pin").write_text(pin + "\n")
        package.write_text("package ref\nconst Value = 2\n")
        git("commit", "-qam", "two")
        git("replace", pin, "HEAD")
        (reference / ".git/info/attributes").write_text("ref.go export-ignore\n")

        manifest = source / "go.mod"
        manifest.write_text("module test\ngo 1.21\nrequire example.org/ref v0.0.0\n"
                            "replace example.org/ref => ../../target/go-reference\n")
        original = manifest.read_bytes()
        main_go = source / "main.go"
        program = 'package main\nimport "example.org/ref"\nfunc main(){ if ref.Value != 1 {panic("wrong tree")} }\n'
        main_go.write_text(program)
        prepare = [sys.executable, "scripts/go-reference.py", "prepare"]
        verify = [sys.executable, "scripts/go-reference.py", "verify"]
        run(*prepare)
        run(*verify)
        # Simulate another active build. Neither entry point may touch
        # its stage or invalidate a completed preparation.
        stage = root / "target/go-build"
        stage.mkdir()
        run(*prepare, success=False)
        run(sys.executable, "scripts/go-reference.py", "generate", success=False)
        stage.rmdir()
        run(*verify)
        binary = root / "target/conformance" / ("go-oracle.exe" if os.name == "nt" else "go-oracle")
        run(str(binary))
        if manifest.read_bytes() != original or (source / "go.sum").exists():
            raise RuntimeError("preparation modified the source module")
        binary.write_bytes(binary.read_bytes() + b"changed")
        run(*verify, success=False)
        run(*prepare)
        main_go.write_text("invalid")
        run(*verify, success=False)
        run(*prepare, success=False)
        main_go.write_text(program)
        run(*verify, success=False)


if __name__ == "__main__":
    main()
