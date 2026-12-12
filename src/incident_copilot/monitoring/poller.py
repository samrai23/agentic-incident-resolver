"""Fallback trigger: poll NerdGraph for ACTIVATED issues and submit `triage` for each.

Used when New Relic's webhook can't reach the laptop (no tunnel). Runs as a Deployment in
`aiops` (scaled to 0 by default) or locally:

    python -m incident_copilot.monitoring.poller --once
    python -m incident_copilot.monitoring.poller --interval 60 --metrics-port 9102

Exactly-once per issue comes from two layers:
  1. a SQLite ledger of issues already handled (cheap skip, survives restarts on a PVC);
  2. the deterministic workflow name `triage-<issueId>`: if the Sensor (or another poller
     replica) got there first, Argo answers 409 and the poller just records it.
A failed submit is **not** recorded, so the next tick retries it.
"""

from __future__ import annotations

import argparse
import logging
import signal
import sqlite3
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from prometheus_client import Counter, Gauge, start_http_server

from incident_copilot.clients._http import UpstreamError
from incident_copilot.clients.argo import ArgoClient, HttpArgoClient
from incident_copilot.clients.newrelic import NerdGraphClient, NewRelicClient
from incident_copilot.clients.servicenow import HttpServiceNowClient, ServiceNowClient
from incident_copilot.logging_setup import bind_run_id, configure_logging
from incident_copilot.settings import MissingSettings, Settings, get_settings
from incident_copilot.triage_submission import build_triage_workflow, triage_workflow_name

log = logging.getLogger("incident_copilot.poller")

TICKS = Counter("poller_ticks_total", "Polling cycles run", ["result"])
SUBMITS = Counter("poller_submissions_total", "Triage submissions", ["outcome"])
LAST_OK = Gauge("poller_last_success_timestamp_seconds", "Unix time of the last good tick")


class Ledger:
    """issue id → workflow name, persisted in SQLite (WAL, safe for one writer)."""

    def __init__(self, path: str | Path) -> None:
        if str(path) != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self._db = sqlite3.connect(str(path), check_same_thread=False)
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute(
            "CREATE TABLE IF NOT EXISTS handled ("
            " issue_id TEXT PRIMARY KEY, workflow TEXT NOT NULL,"
            " outcome TEXT NOT NULL, handled_at TEXT NOT NULL)"
        )
        self._db.commit()
        self._lock = threading.Lock()

    def seen(self, issue_id: str) -> bool:
        with self._lock:
            row = self._db.execute(
                "SELECT 1 FROM handled WHERE issue_id = ?", (issue_id,)
            ).fetchone()
        return row is not None

    def record(self, issue_id: str, workflow: str, outcome: str) -> None:
        with self._lock:
            self._db.execute(
                "INSERT OR REPLACE INTO handled VALUES (?, ?, ?, ?)",
                (issue_id, workflow, outcome, datetime.now(timezone.utc).isoformat()),
            )
            self._db.commit()

    def count(self) -> int:
        with self._lock:
            return int(self._db.execute("SELECT count(*) FROM handled").fetchone()[0])

    def close(self) -> None:
        self._db.close()


@dataclass
class TickReport:
    activated: int = 0
    submitted: list[str] = field(default_factory=list)
    already_running: list[str] = field(default_factory=list)
    skipped: int = 0
    failed: list[str] = field(default_factory=list)


class Poller:
    def __init__(
        self,
        newrelic: NewRelicClient,
        argo: ArgoClient,
        ledger: Ledger,
        *,
        namespace: str = "aiops",
        servicenow: ServiceNowClient | None = None,
    ) -> None:
        self.newrelic = newrelic
        self.argo = argo
        self.ledger = ledger
        self.namespace = namespace
        self.servicenow = servicenow

    def _inc_number(self, issue_id: str) -> str | None:
        """The NR→ServiceNow integration stores the issue id as the INC's correlation_id."""
        if self.servicenow is None:
            return None
        try:
            inc = self.servicenow.find_by_correlation_id(issue_id)
        except (UpstreamError, ValueError) as exc:
            log.warning("INC lookup failed; continuing without it", extra={"error": str(exc)})
            return None
        return inc.number if inc else None

    def tick(self) -> TickReport:
        report = TickReport()
        issues = self.newrelic.list_activated()
        report.activated = len(issues)
        for issue in sorted(issues, key=lambda i: i.created_at):
            if self.ledger.seen(issue.issue_id):
                report.skipped += 1
                continue
            try:
                name = triage_workflow_name(issue.issue_id)
            except ValueError as exc:
                log.error("cannot name a triage run for this issue", extra={"error": str(exc)})
                self.ledger.record(issue.issue_id, "-", "invalid_id")
                continue
            with bind_run_id(name):
                payload = issue.to_webhook(self._inc_number(issue.issue_id))
                workflow = build_triage_workflow(payload, self.namespace, trigger="poller")
                try:
                    result = self.argo.create_workflow(self.namespace, workflow)
                except UpstreamError as exc:
                    log.error(
                        "triage submit failed; will retry next tick", extra={"error": str(exc)}
                    )
                    SUBMITS.labels("failed").inc()
                    report.failed.append(issue.issue_id)
                    continue
                outcome = "submitted" if result.created else "already_exists"
                self.ledger.record(issue.issue_id, result.name, outcome)
                SUBMITS.labels(outcome).inc()
                (report.submitted if result.created else report.already_running).append(name)
                log.info(
                    "triage %s",
                    outcome,
                    extra={"issue_id": issue.issue_id, "inc_number": payload.inc_number},
                )
        return report

    def run_forever(self, interval_s: int, stop: threading.Event) -> None:
        log.info("poller started", extra={"interval_s": interval_s, "namespace": self.namespace})
        while not stop.is_set():
            started = time.monotonic()
            try:
                report = self.tick()
            except UpstreamError as exc:
                TICKS.labels("error").inc()
                log.error("poll failed", extra={"error": str(exc)})
            else:
                TICKS.labels("ok").inc()
                LAST_OK.set_to_current_time()
                log.info(
                    "poll done",
                    extra={
                        "activated": report.activated,
                        "submitted": len(report.submitted),
                        "already_running": len(report.already_running),
                        "skipped": report.skipped,
                        "failed": len(report.failed),
                    },
                )
            stop.wait(max(1.0, interval_s - (time.monotonic() - started)))
        log.info("poller stopped")


def build_from_settings(s: Settings, ledger_path: str | None = None) -> Poller:
    servicenow: ServiceNowClient | None = None
    if not s.missing("servicenow"):
        servicenow = HttpServiceNowClient.from_settings(s)
    return Poller(
        NerdGraphClient.from_settings(s),
        HttpArgoClient.from_settings(s),
        Ledger(ledger_path or s.poll_ledger_path),
        namespace=s.triage_namespace,
        servicenow=servicenow,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--once", action="store_true", help="run one polling cycle and exit")
    parser.add_argument("--interval", type=int, default=None, help="seconds between polls")
    parser.add_argument("--ledger", default=None, help="SQLite ledger path")
    parser.add_argument("--metrics-port", type=int, default=0, help="serve /metrics (0 = off)")
    args = parser.parse_args(argv)

    settings = get_settings()
    configure_logging(settings.log_level, service="poller")
    try:
        poller = build_from_settings(settings, args.ledger)
    except MissingSettings as exc:
        log.error(str(exc))
        return 2

    if args.once:
        report = poller.tick()
        log.info("single poll", extra={"report": report.__dict__})
        return 1 if report.failed else 0

    if args.metrics_port:
        start_http_server(args.metrics_port)
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    poller.run_forever(args.interval or settings.poll_interval_s, stop)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
