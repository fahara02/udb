#!/usr/bin/env python3
"""Compile the server files `udb gen calls` writes against the SDKs of this tree.

Each template is put into its SDK for a moment and checked there: `go vet`, `tsc`
and a Python import. A toolchain that is missing fails the check; `--only go`,
`--only ts` or `--only python` (repeatable) names the ones to run.
"""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TEMPLATES = ROOT / "call-templates"


def text(name: str) -> str:
    return (TEMPLATES / name).read_text(encoding="utf-8").replace("__PACKAGE__", "calls")


def run(what: str, command: list[str], cwd: Path) -> bool:
    executable = shutil.which(command[0]) or command[0]
    result = subprocess.run([executable, *command[1:]], cwd=cwd, capture_output=True, text=True, check=False)
    if result.returncode:
        print(f"{what}:\n{result.stdout}{result.stderr}", file=sys.stderr)
    return result.returncode == 0


def check_go() -> bool:
    folder = ROOT / "sdk" / "go" / f"calls_template_{os.getpid()}"
    folder.mkdir()
    try:
        (folder / "calls.go").write_text(text("server_go.tmpl"), encoding="utf-8")
        return run("server_go.tmpl", ["go", "vet", f"./{folder.name}"], folder.parent)
    finally:
        shutil.rmtree(folder)


def check_ts() -> bool:
    file = ROOT / "sdk" / "typescript" / f"calls_template_{os.getpid()}.ts"
    try:
        file.write_text(text("server_ts.tmpl").replace('"@udb_plus/sdk"', '"./index"'), encoding="utf-8")
        flags = ["--noEmit", "--strict", "--skipLibCheck", "--esModuleInterop", "--target", "ES2022"]
        flags += ["--module", "commonjs", "--lib", "ES2022,DOM,DOM.Iterable"]
        return run("server_ts.tmpl", ["npx", "tsc", *flags, file.name], file.parent)
    finally:
        file.unlink(missing_ok=True)


def check_python() -> bool:
    code = text("server_python.tmpl") + (
        "\nclass Udb:\n    webrtc = None\n"
        "status, _, body = calls_app(Udb()).handle(\n"
        "    '/calls/join', {'Content-Type': 'application/json'}, b'{\"room_id\": \"r1\"}'\n)\n"
        "assert status == 403 and b'FORBIDDEN' in body, (status, body)\n"
    )
    return run("server_python.tmpl", [sys.executable, "-c", code], ROOT / "sdk" / "python")


CHECKS = {"go": check_go, "ts": check_ts, "python": check_python}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--only", action="append", choices=sorted(CHECKS))
    chosen = parser.parse_args().only or list(CHECKS)
    failed = [name for name in chosen if not CHECKS[name]()]
    if failed:
        print(f"call templates do not compile: {', '.join(failed)}", file=sys.stderr)
        return 1
    print(f"call templates compile: {', '.join(chosen)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
