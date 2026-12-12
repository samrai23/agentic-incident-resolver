"""Locate a POSIX bash. On Windows prefer Git Bash over WSL's System32 bash.exe."""

from __future__ import annotations

import os
import shutil
import sys
from pathlib import Path

_GIT_BASH_CANDIDATES = (
    r"C:\Program Files\Git\bin\bash.exe",
    r"C:\Program Files (x86)\Git\bin\bash.exe",
)


def bash_exe() -> str:
    override = os.environ.get("COPILOT_BASH")
    if override:
        return override
    if sys.platform == "win32":
        for cand in _GIT_BASH_CANDIDATES:
            if Path(cand).exists():
                return cand
        git = shutil.which("git")
        if git:  # <Git>/cmd/git.exe -> <Git>/bin/bash.exe
            cand = Path(git).resolve().parents[1] / "bin" / "bash.exe"
            if cand.exists():
                return str(cand)
    found = shutil.which("bash")
    if not found:
        raise RuntimeError("bash not found; install Git for Windows (Git Bash) or use WSL2")
    return found
