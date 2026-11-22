"""Default subprocess runners for tooling that shells out."""

from __future__ import annotations

import shlex
import subprocess


def run_checked(argv: list[str]) -> subprocess.CompletedProcess[str]:
    """Run `argv` capturing text output; raise CalledProcessError on failure."""
    return subprocess.run(argv, text=True, capture_output=True, check=True)


def run_labelled(argv: list[str], *, label: str) -> subprocess.CompletedProcess[str]:
    """Run `argv` capturing text output; on failure raise a RuntimeError that
    names `label` and includes the command, return code, stdout, and stderr."""
    result = subprocess.run(argv, text=True, capture_output=True, check=False)
    if result.returncode != 0:
        raise RuntimeError(
            f"{label} failed\n"
            f"returncode: {result.returncode}\n"
            f"command: {shlex.join(argv)}\n"
            f"stdout:\n{result.stdout}\n"
            f"stderr:\n{result.stderr}"
        )
    return result
