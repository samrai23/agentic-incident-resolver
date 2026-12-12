"""Structured JSON logging with a `run_id` on every record.

    configure_logging("INFO", service="poller")
    with bind_run_id("aiops-pipeline-1a2b"):
        log.info("submitted", extra={"issue_id": "…"})

emits one JSON object per line:
    {"ts": "...", "level": "INFO", "logger": "...", "service": "poller",
     "run_id": "aiops-pipeline-1a2b", "msg": "submitted", "issue_id": "…"}

`run_id` lives in a ContextVar, so it follows asyncio tasks and is safe across threads.
"""

from __future__ import annotations

import contextlib
import json
import logging
import sys
from collections.abc import Iterator
from contextvars import ContextVar
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml

_run_id: ContextVar[str | None] = ContextVar("run_id", default=None)

# Attributes every LogRecord has; anything else came from `extra=` and is emitted.
_RESERVED = set(vars(logging.LogRecord("", 0, "", 0, "", (), None))) | {"message", "asctime"}


def current_run_id() -> str | None:
    return _run_id.get()


@contextlib.contextmanager
def bind_run_id(run_id: str | None) -> Iterator[None]:
    token = _run_id.set(run_id)
    try:
        yield
    finally:
        _run_id.reset(token)


class JsonFormatter(logging.Formatter):
    def __init__(self, service: str) -> None:
        super().__init__()
        self.service = service

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(
                timespec="milliseconds"
            ),
            "level": record.levelname,
            "logger": record.name,
            "service": self.service,
            "run_id": getattr(record, "run_id", None) or _run_id.get(),
            "msg": record.getMessage(),
        }
        for key, value in vars(record).items():
            if key not in _RESERVED and key not in payload:
                payload[key] = value
        if record.exc_info:
            payload["exc"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str, ensure_ascii=False)


def configure_logging(level: str = "INFO", service: str = "incident-copilot") -> None:
    """Route the root logger to stdout as JSON lines. Idempotent."""
    root = logging.getLogger()
    for handler in list(root.handlers):
        if getattr(handler, "_pipeline", False):
            root.removeHandler(handler)
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter(service))
    handler._pipeline = True  # type: ignore[attr-defined]
    root.addHandler(handler)
    root.setLevel(level.upper())
    for name, lib_level in quiet_loggers().items():
        logging.getLogger(name).setLevel(lib_level.upper())


LOGGING_CONFIG = Path(__file__).resolve().parents[1] / "config" / "logging.yaml"
_DEFAULT_QUIET = {"httpx": "WARNING", "httpcore": "WARNING", "urllib3": "WARNING"}


def quiet_loggers(path: Path = LOGGING_CONFIG) -> dict[str, str]:
    """Library loggers capped by config/logging.yaml (their warnings still come through)."""
    if not path.is_file():
        return dict(_DEFAULT_QUIET)
    raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    return {str(k): str(v) for k, v in (raw.get("quiet_loggers") or {}).items()}
