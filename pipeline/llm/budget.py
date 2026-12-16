"""Request budget for a free LLM tier: per model, per minute and per day (BUILD_SPEC 12.1).

A SQLite file holds one row per request made. Every process that calls the model shares
it (the cluster mounts one volume into every investigation pod), so the budget holds
across concurrent and successive triage runs, not just within one process.

* **Per minute:** `acquire` waits until a slot frees up, so we stay *below* the
  provider's RPM limit instead of collecting 429s.
* **Per day:** `acquire` raises `BudgetExhausted` once the day's budget is spent. The
  day follows the provider's quota day (Gemini resets at midnight Pacific time).
"""

from __future__ import annotations

import logging
import sqlite3
import time
from collections.abc import Callable
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

log = logging.getLogger("pipeline.llm.budget")

QUOTA_TZ = ZoneInfo("America/Los_Angeles")
MAX_WAIT_S = 120.0  # never block one request longer than this for the RPM window


class LLMError(RuntimeError):
    """Base class of LLM failures the pipeline handles."""


class BudgetExhausted(LLMError):
    """The day's request budget is spent (ours, or the provider's quota)."""


def day_start(now: float, tz: ZoneInfo = QUOTA_TZ) -> float:
    local = datetime.fromtimestamp(now, tz)
    return local.replace(hour=0, minute=0, second=0, microsecond=0).timestamp()


class BudgetGuard:
    def __init__(
        self,
        path: str | Path,
        rpm: int,
        rpd: int,
        *,
        clock: Callable[[], float] = time.time,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if rpm < 1 or rpd < 1:
            raise ValueError("rpm and rpd must be >= 1")
        self.path = Path(path)
        self.rpm = rpm
        self.rpd = rpd
        self.clock = clock
        self.sleep = sleep
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(self._connect()) as db:
            db.execute(
                "CREATE TABLE IF NOT EXISTS requests (model TEXT NOT NULL, ts REAL NOT NULL)"
            )
            db.execute("CREATE INDEX IF NOT EXISTS requests_model_ts ON requests (model, ts)")

    def _connect(self) -> sqlite3.Connection:
        db = sqlite3.connect(self.path, timeout=30, isolation_level=None)
        db.execute("PRAGMA busy_timeout = 30000")
        return db

    def _counts(self, db: sqlite3.Connection, model: str, now: float) -> tuple[int, int, float]:
        day = db.execute(
            "SELECT COUNT(*) FROM requests WHERE model = ? AND ts >= ?", (model, day_start(now))
        ).fetchone()[0]
        minute, oldest = db.execute(
            "SELECT COUNT(*), MIN(ts) FROM requests WHERE model = ? AND ts > ?",
            (model, now - 60.0),
        ).fetchone()
        return int(day), int(minute), float(oldest or now)

    def acquire(self, model: str, n: int = 1) -> None:
        """Record `n` requests for `model`, waiting for the minute window if needed."""
        if n > self.rpm:
            raise ValueError(f"cannot reserve {n} requests in one minute (rpm={self.rpm})")
        waited = 0.0
        while True:
            now = self.clock()
            with closing(self._connect()) as db:
                db.execute("BEGIN IMMEDIATE")
                try:
                    day, minute, oldest = self._counts(db, model, now)
                    if day + n > self.rpd:
                        db.execute("ROLLBACK")
                        raise BudgetExhausted(
                            f"daily LLM budget spent for {model}: {day}/{self.rpd} requests "
                            "(resets at midnight Pacific time)"
                        )
                    if minute + n <= self.rpm:
                        db.executemany(
                            "INSERT INTO requests (model, ts) VALUES (?, ?)",
                            [(model, now)] * n,
                        )
                        db.execute("COMMIT")
                        return
                    db.execute("ROLLBACK")
                except BudgetExhausted:
                    raise
                except BaseException:
                    db.execute("ROLLBACK")
                    raise
            wait = max(0.05, oldest + 60.0 - now)
            if waited + wait > MAX_WAIT_S:
                raise BudgetExhausted(f"rpm window for {model} did not free up in {MAX_WAIT_S}s")
            log.info("rpm throttle", extra={"model": model, "wait_s": round(wait, 2)})
            self.sleep(wait)
            waited += wait

    def usage(self, model: str) -> dict[str, int]:
        with closing(self._connect()) as db:
            day, minute, _ = self._counts(db, model, self.clock())
        return {"day": day, "rpd": self.rpd, "minute": minute, "rpm": self.rpm}

    def prune(self, keep_days: int = 3) -> None:
        cutoff = self.clock() - keep_days * 86400
        with closing(self._connect()) as db:
            db.execute("DELETE FROM requests WHERE ts < ?", (cutoff,))


def utc_now() -> datetime:
    return datetime.now(timezone.utc)
