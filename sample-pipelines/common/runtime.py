"""Runtime helpers shared by every pipeline step.

Log format (one line per record, parsed later by the incident copilot):

    <ISO ts> <LEVEL> [<step>] <msg>

Every step also emits a few repeated ``WARN ... deprecated`` lines, the way real
pipelines are noisy. Uncaught exceptions are logged as one ERROR line and then
re-raised so the interpreter prints the full traceback to stderr (exit code 1).
"""

from __future__ import annotations

import os
import sys
from collections.abc import Callable
from datetime import datetime, timezone

_NOISE = (
    "pandas option 'mode.copy_on_write' is deprecated and will be removed in a future release",
    "duckdb setting 's3_url_style' passed via env is deprecated; use CREATE SECRET",
    "config key 'io.legacy_reader' is deprecated and ignored",
)


class StepLogger:
    """Minimal structured line logger writing to stdout."""

    def __init__(self, step: str) -> None:
        self.step = step

    def _emit(self, level: str, msg: str) -> None:
        ts = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        sys.stdout.write(f"{ts} {level} [{self.step}] {msg}\n")
        sys.stdout.flush()

    def info(self, msg: str) -> None:
        self._emit("INFO", msg)

    def warn(self, msg: str) -> None:
        self._emit("WARN", msg)

    def error(self, msg: str) -> None:
        self._emit("ERROR", msg)

    def deprecation_noise(self, repeats: int = 1) -> None:
        for _ in range(repeats):
            for line in _NOISE:
                self.warn(line)


def env(name: str, default: str | None = None) -> str:
    value = os.environ.get(name, default)
    if value is None or value == "":
        raise RuntimeError(f"required environment variable {name} is not set")
    return value


def run_step(step: str, main: Callable[[StepLogger], None]) -> None:
    """Run ``main`` with a logger; log a single ERROR line on failure and re-raise."""
    log = StepLogger(step)
    log.info(f"starting step client={os.environ.get('CLIENT', '?')}")
    log.deprecation_noise()
    try:
        main(log)
    except Exception as exc:
        log.error(f"step failed: {type(exc).__name__}: {exc}")
        sys.stdout.flush()
        raise
    log.info("step finished")
