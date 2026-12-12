"""SQLite state for the mock observability service: events, issues and the delivery outbox.

The outbox pattern: ingesting an event only *writes rows* (event + issue with
`inc_status='pending'`, `webhook_status='pending'`) in one transaction and answers at once.
A background worker then performs the side effects (create the ITSM incident, POST the
webhook) with retries and backoff, recording every attempt. If the pod dies mid-way,
nothing is lost: the worker resumes from the rows on restart.
"""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any

ISSUE_COLUMNS = [
    "issue_id",
    "title",
    "description",
    "state",
    "priority",
    "created_at",
    "updated_at",
    "closed_at",
    "facet_key",
    "entity_names",
    "workflow",
    "namespace",
    "client",
    "team",
    "pipeline",
    "final_message",
    "event_count",
    "inc_number",
    "inc_status",
    "inc_attempts",
    "inc_error",
    "inc_next_at",
    "webhook_status",
    "webhook_attempts",
    "webhook_error",
    "webhook_next_at",
    "delivered_at",
]


def now_ms() -> int:
    return int(time.time() * 1000)


class ObservabilityStore:
    def __init__(self, path: str | Path) -> None:
        if str(path) != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self._db = sqlite3.connect(str(path), check_same_thread=False)
        self._db.row_factory = sqlite3.Row
        self._lock = threading.RLock()
        with self._lock:
            self._db.execute("PRAGMA journal_mode=WAL")
            self._db.execute(
                "CREATE TABLE IF NOT EXISTS events (id INTEGER PRIMARY KEY AUTOINCREMENT,"
                " received_at INTEGER NOT NULL, account_id TEXT NOT NULL, event_type TEXT NOT NULL,"
                " issue_id TEXT, body TEXT NOT NULL)"
            )
            self._db.execute(
                "CREATE TABLE IF NOT EXISTS issues (issue_id TEXT PRIMARY KEY, title TEXT,"
                " description TEXT, state TEXT, priority TEXT, created_at INTEGER,"
                " updated_at INTEGER, closed_at INTEGER, facet_key TEXT, entity_names TEXT,"
                " workflow TEXT, namespace TEXT, client TEXT, team TEXT, pipeline TEXT,"
                " final_message TEXT, event_count INTEGER, inc_number TEXT, inc_status TEXT,"
                " inc_attempts INTEGER, inc_error TEXT, inc_next_at INTEGER,"
                " webhook_status TEXT, webhook_attempts INTEGER, webhook_error TEXT,"
                " webhook_next_at INTEGER, delivered_at INTEGER)"
            )
            self._db.execute(
                "CREATE INDEX IF NOT EXISTS ix_issue_facet ON issues(facet_key, state)"
            )
            self._db.execute(
                "CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)"
            )
            self._db.commit()

    # ------------------------------------------------------------------ settings
    def get_setting(self, key: str, default: str) -> str:
        with self._lock:
            row = self._db.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
        return row[0] if row else default

    def set_setting(self, key: str, value: str) -> None:
        with self._lock:
            self._db.execute("INSERT OR REPLACE INTO settings VALUES (?, ?)", (key, value))
            self._db.commit()

    # ------------------------------------------------------------------ ingest
    def ingest_failure(
        self,
        account_id: str,
        event: dict[str, Any],
        *,
        new_issue_id: str,
        title: str,
        description: str,
    ) -> tuple[str, bool]:
        """Record one failure event; open an issue unless one is ACTIVATED for its facet.

        Returns (issue_id, opened_new_issue).
        """
        workflow = str(event.get("workflowName", ""))
        namespace = str(event.get("namespace", ""))
        facet = f"{workflow}|{namespace}"
        ts = now_ms()
        with self._lock:
            row = self._db.execute(
                "SELECT issue_id FROM issues WHERE facet_key=? AND state='ACTIVATED'", (facet,)
            ).fetchone()
            opened = row is None
            if opened:
                issue_id = new_issue_id
                self._db.execute(
                    f"INSERT INTO issues ({', '.join(ISSUE_COLUMNS)})"
                    f" VALUES ({', '.join('?' * len(ISSUE_COLUMNS))})",
                    [
                        issue_id,
                        title,
                        description,
                        "ACTIVATED",
                        "CRITICAL",
                        ts,
                        ts,
                        None,
                        facet,
                        json.dumps([workflow] if workflow else []),
                        workflow,
                        namespace,
                        str(event.get("client", "")),
                        str(event.get("team", "")),
                        str(event.get("pipeline", "")),
                        str(event.get("finalMessage", "")),
                        1,
                        None,
                        "pending",
                        0,
                        None,
                        0,
                        "pending",
                        0,
                        None,
                        0,
                        None,
                    ],
                )
            else:
                issue_id = row[0]
                self._db.execute(
                    "UPDATE issues SET event_count = event_count + 1, updated_at=?"
                    " WHERE issue_id=?",
                    (ts, issue_id),
                )
            self._db.execute(
                "INSERT INTO events (received_at, account_id, event_type, issue_id, body)"
                " VALUES (?, ?, ?, ?, ?)",
                (ts, account_id, str(event.get("eventType")), issue_id, json.dumps(event)),
            )
            self._db.commit()
        return issue_id, opened

    def record_event(self, account_id: str, event: dict[str, Any]) -> None:
        with self._lock:
            self._db.execute(
                "INSERT INTO events (received_at, account_id, event_type, issue_id, body)"
                " VALUES (?, ?, ?, NULL, ?)",
                (now_ms(), account_id, str(event.get("eventType")), json.dumps(event)),
            )
            self._db.commit()

    # ------------------------------------------------------------------ reads
    @staticmethod
    def _issue(row: sqlite3.Row) -> dict[str, Any]:
        data = dict(row)
        data["entity_names"] = json.loads(data["entity_names"] or "[]")
        return data

    def issues(
        self,
        *,
        ids: list[str] | None = None,
        states: list[str] | None = None,
        since_ms: int | None = None,
        limit: int = 500,
        offset: int = 0,
    ) -> list[dict[str, Any]]:
        where, params = ["1=1"], []
        if ids:
            where.append(f"issue_id IN ({','.join('?' * len(ids))})")
            params += ids
        if states:
            where.append(f"state IN ({','.join('?' * len(states))})")
            params += states
        if since_ms is not None:
            where.append("created_at >= ?")
            params.append(since_ms)
        with self._lock:
            rows = self._db.execute(
                f"SELECT * FROM issues WHERE {' AND '.join(where)}"
                " ORDER BY created_at DESC LIMIT ? OFFSET ?",
                [*params, limit, offset],
            ).fetchall()
        return [self._issue(r) for r in rows]

    def issue(self, issue_id: str) -> dict[str, Any] | None:
        rows = self.issues(ids=[issue_id], limit=1)
        return rows[0] if rows else None

    def events(self, limit: int = 50) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM events ORDER BY id DESC LIMIT ?", (limit,)
            ).fetchall()
        return [dict(r) | {"body": json.loads(r["body"])} for r in rows]

    def counts(self) -> dict[str, int]:
        with self._lock:
            q = self._db.execute
            return {
                "events": q("SELECT count(*) FROM events").fetchone()[0],
                "issues_activated": q(
                    "SELECT count(*) FROM issues WHERE state='ACTIVATED'"
                ).fetchone()[0],
                "issues_total": q("SELECT count(*) FROM issues").fetchone()[0],
                "outbox_pending": q(
                    "SELECT count(*) FROM issues WHERE inc_status='pending'"
                    " OR webhook_status='pending'"
                ).fetchone()[0],
            }

    # ------------------------------------------------------------------ outbox
    def due(self, kind: str, now: int, limit: int = 20) -> list[dict[str, Any]]:
        """Issues whose `kind` (inc|webhook) side effect is due."""
        if kind == "inc":
            sql = "SELECT * FROM issues WHERE inc_status='pending' AND inc_next_at <= ?"
        else:
            # The webhook carries the INC number, so it waits until the INC step settled.
            sql = (
                "SELECT * FROM issues WHERE webhook_status='pending' AND webhook_next_at <= ?"
                " AND inc_status IN ('done','failed')"
            )
        with self._lock:
            rows = self._db.execute(sql + " ORDER BY created_at LIMIT ?", (now, limit)).fetchall()
        return [self._issue(r) for r in rows]

    def update_issue(self, issue_id: str, **fields: Any) -> None:
        if not fields:
            return
        unknown = set(fields) - set(ISSUE_COLUMNS)
        if unknown:
            raise ValueError(f"unknown issue fields {unknown}")
        fields["updated_at"] = now_ms()
        with self._lock:
            self._db.execute(
                f"UPDATE issues SET {', '.join(f'{k}=?' for k in fields)} WHERE issue_id=?",
                [*fields.values(), issue_id],
            )
            self._db.commit()

    def close_issue(self, issue_id: str) -> bool:
        with self._lock:
            cur = self._db.execute(
                "UPDATE issues SET state='CLOSED', closed_at=?, updated_at=? WHERE issue_id=?"
                " AND state != 'CLOSED'",
                (now_ms(), now_ms(), issue_id),
            )
            self._db.commit()
            return cur.rowcount > 0

    def requeue_webhook(self, issue_id: str) -> bool:
        with self._lock:
            cur = self._db.execute(
                "UPDATE issues SET webhook_status='pending', webhook_next_at=0, webhook_error=NULL,"
                " updated_at=? WHERE issue_id=?",
                (now_ms(), issue_id),
            )
            self._db.commit()
            return cur.rowcount > 0
