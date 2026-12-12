"""SQLite persistence for the mock ITSM (incident table + work-note journal).

One connection guarded by a lock: FastAPI runs sync endpoints in a thread pool, and SQLite
in WAL mode with a single writer is both simple and crash-safe. The database file lives on
a PersistentVolumeClaim in the cluster, so incidents survive pod restarts.
"""

from __future__ import annotations

import re
import secrets
import sqlite3
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from mocks.servicenow_mock.query import compile_query

TS_FORMAT = "%Y-%m-%d %H:%M:%S"

STATES = {
    "1": "New",
    "2": "In Progress",
    "3": "On Hold",
    "6": "Resolved",
    "7": "Closed",
    "8": "Canceled",
}
INACTIVE_STATES = {"6", "7", "8"}
SEVERITY_LABELS = {"1": "1 - Critical", "2": "2 - High", "3": "3 - Moderate", "4": "4 - Low"}
CATEGORY_LABELS = {
    "data_issue": "Data Issue",
    "schema_change": "Schema Change",
    "resource_limits": "Resource Limits",
    "code_defect": "Code Defect",
    "dependency_outage": "Dependency Outage",
    "access_permissions": "Access Permissions",
    "platform_infra": "Platform/Infra",
}

COLUMNS = [
    "sys_id",
    "number",
    "short_description",
    "description",
    "state",
    "severity",
    "impact",
    "urgency",
    "category",
    "correlation_id",
    "correlation_display",
    "caller_id",
    "assignment_group",
    "close_code",
    "close_notes",
    "u_root_cause_category",
    "u_steps_to_resolve",
    "u_ai_suggested_rca",
    "active",
    "resolved_at",
    "sys_created_by",
    "sys_created_on",
    "sys_updated_on",
]
CUSTOM = {c for c in COLUMNS if c.startswith("u_")}
READ_ONLY = {"sys_id", "number", "sys_created_on", "sys_updated_on", "sys_created_by", "active"}
INSERT_SQL = f"INSERT INTO incident ({', '.join(COLUMNS)}) VALUES ({', '.join('?' * len(COLUMNS))})"
WRITABLE = (set(COLUMNS) - READ_ONLY) | {"work_notes", "comments"}
QUERYABLE = set(COLUMNS)

_JOURNAL_HEADER = re.compile(
    r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d) - (.+?) \((Work notes|Additional comments)\)$"
)


def now_ts() -> str:
    return datetime.now(timezone.utc).strftime(TS_FORMAT)


def category_label(value: str | None) -> str:
    if not value:
        return ""
    return CATEGORY_LABELS.get(value, value)


def parse_journal(text: str) -> list[tuple[str, str, str, str]]:
    """Split exported "Comments and Work notes" text into (ts, who, element, body)."""
    entries: list[tuple[str, str, str, str]] = []
    current: list[Any] | None = None
    for line in text.splitlines():
        m = _JOURNAL_HEADER.match(line)
        if m:
            if current:
                entries.append((current[0], current[1], current[2], "\n".join(current[3]).strip()))
            element = "work_notes" if m.group(3) == "Work notes" else "comments"
            current = [m.group(1), m.group(2), element, []]
        elif current is not None:
            current[3].append(line)
    if current:
        entries.append((current[0], current[1], current[2], "\n".join(current[3]).strip()))
    return entries


class IncidentStore:
    def __init__(self, path: str | Path, custom_fields: bool = True) -> None:
        self.custom_fields = custom_fields
        if str(path) != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self._db = sqlite3.connect(str(path), check_same_thread=False)
        self._db.row_factory = sqlite3.Row
        self._lock = threading.RLock()
        with self._lock:
            self._db.execute("PRAGMA journal_mode=WAL")
            cols = ", ".join(
                f"{c} TEXT PRIMARY KEY" if c == "sys_id" else f"{c} TEXT" for c in COLUMNS
            )
            self._db.execute(f"CREATE TABLE IF NOT EXISTS incident ({cols})")
            self._db.execute("CREATE UNIQUE INDEX IF NOT EXISTS ix_number ON incident(number)")
            self._db.execute("CREATE INDEX IF NOT EXISTS ix_corr ON incident(correlation_id)")
            self._db.execute(
                "CREATE TABLE IF NOT EXISTS journal (id INTEGER PRIMARY KEY AUTOINCREMENT,"
                " incident TEXT NOT NULL, element TEXT NOT NULL, value TEXT NOT NULL,"
                " created_on TEXT NOT NULL, created_by TEXT NOT NULL)"
            )
            self._db.execute("CREATE INDEX IF NOT EXISTS ix_journal ON journal(incident)")
            self._db.commit()

    # ------------------------------------------------------------------ helpers
    def _next_number(self) -> str:
        row = self._db.execute(
            "SELECT max(CAST(substr(number, 4) AS INTEGER)) FROM incident"
        ).fetchone()
        return f"INC{max(int(row[0] or 0), 10000) + 1:07d}"

    def _journal(self, sys_id: str) -> list[dict[str, str]]:
        rows = self._db.execute(
            "SELECT element, value, created_on, created_by FROM journal"
            " WHERE incident = ? ORDER BY created_on, id",
            (sys_id,),
        ).fetchall()
        return [dict(r) for r in rows]

    @staticmethod
    def journal_text(entries: list[dict[str, str]], element: str | None = None) -> str:
        label = {"work_notes": "Work notes", "comments": "Additional comments"}
        return "\n\n".join(
            f"{e['created_on']} - {e['created_by']} ({label[e['element']]})\n{e['value']}"
            for e in entries
            if element is None or e["element"] == element
        )

    def _record(self, row: sqlite3.Row) -> dict[str, Any]:
        data = {c: (row[c] if row[c] is not None else "") for c in COLUMNS}
        journal = self._journal(data["sys_id"])
        data["work_notes"] = self.journal_text(journal, "work_notes")
        data["comments"] = self.journal_text(journal, "comments")
        if not self.custom_fields:
            for c in CUSTOM:
                data.pop(c, None)
        return data

    def _add_journal(self, sys_id: str, element: str, value: str, who: str, ts: str) -> None:
        self._db.execute(
            "INSERT INTO journal (incident, element, value, created_on, created_by)"
            " VALUES (?, ?, ?, ?, ?)",
            (sys_id, element, value, ts, who),
        )

    # ------------------------------------------------------------------ reads
    def query(
        self, sysparm_query: str = "", limit: int = 100, offset: int = 0
    ) -> list[dict[str, Any]]:
        compiled = compile_query(sysparm_query, QUERYABLE)
        with self._lock:
            rows = self._db.execute(
                f"SELECT * FROM incident WHERE {compiled.where}"
                f" ORDER BY {compiled.order_by} LIMIT ? OFFSET ?",
                [*compiled.params, limit, offset],
            ).fetchall()
            return [self._record(r) for r in rows]

    def get(self, sys_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._db.execute("SELECT * FROM incident WHERE sys_id = ?", (sys_id,)).fetchone()
            return self._record(row) if row else None

    def get_by_number(self, number: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._db.execute("SELECT * FROM incident WHERE number = ?", (number,)).fetchone()
            return self._record(row) if row else None

    def journal(self, sys_id: str) -> list[dict[str, str]]:
        with self._lock:
            return self._journal(sys_id)

    def counts(self) -> dict[str, int]:
        with self._lock:
            rows = self._db.execute(
                "SELECT state, count(*) FROM incident GROUP BY state"
            ).fetchall()
        return {str(r[0]): int(r[1]) for r in rows}

    # ------------------------------------------------------------------ writes
    def _clean(self, fields: dict[str, Any]) -> dict[str, str]:
        out = {}
        for key, value in fields.items():
            if key not in WRITABLE:
                continue  # ServiceNow ignores unknown and read-only fields
            if key in CUSTOM and not self.custom_fields:
                continue  # like a PDI without the custom columns
            out[key] = "" if value is None else str(value)
        return out

    def create(self, fields: dict[str, Any], who: str = "integration") -> dict[str, Any]:
        data = self._clean(fields)
        notes = {k: data.pop(k) for k in ("work_notes", "comments") if k in data}
        ts = now_ts()
        with self._lock:
            row = {c: "" for c in COLUMNS}
            row.update(data)
            row["sys_id"] = secrets.token_hex(16)
            row["number"] = self._next_number()
            row["state"] = row["state"] or "1"
            row["severity"] = row["severity"] or "3"
            row["active"] = "false" if row["state"] in INACTIVE_STATES else "true"
            row["sys_created_by"] = who
            row["sys_created_on"] = row["sys_updated_on"] = ts
            self._db.execute(
                INSERT_SQL,
                [row[c] for c in COLUMNS],
            )
            for element, value in notes.items():
                if value.strip():
                    self._add_journal(row["sys_id"], element, value, who, ts)
            self._db.commit()
            return self.get(row["sys_id"])  # type: ignore[return-value]

    def update(self, sys_id: str, fields: dict[str, Any], who: str = "integration") -> dict | None:
        data = self._clean(fields)
        notes = {k: data.pop(k) for k in ("work_notes", "comments") if k in data}
        ts = now_ts()
        with self._lock:
            if (
                self._db.execute("SELECT 1 FROM incident WHERE sys_id=?", (sys_id,)).fetchone()
                is None
            ):
                return None
            if "state" in data:
                data["active"] = "false" if data["state"] in INACTIVE_STATES else "true"
                if data["state"] in {"6", "7"} and "resolved_at" not in data:
                    data["resolved_at"] = ts
            data["sys_updated_on"] = ts
            assignments = ", ".join(f"{k} = ?" for k in data)
            self._db.execute(
                f"UPDATE incident SET {assignments} WHERE sys_id = ?", [*data.values(), sys_id]
            )
            for element, value in notes.items():
                if value.strip():
                    self._add_journal(sys_id, element, value, who, ts)
            self._db.commit()
            return self.get(sys_id)

    def resolve(
        self,
        number: str,
        *,
        close_code: str,
        close_notes: str,
        root_cause_category: str,
        steps_to_resolve: str,
        who: str,
    ) -> dict | None:
        inc = self.get_by_number(number)
        if inc is None:
            return None
        fields = {
            "state": "6",
            "close_code": close_code,
            "close_notes": close_notes,
            "u_root_cause_category": category_label(root_cause_category),
            "u_steps_to_resolve": steps_to_resolve,
        }
        note = f"Resolved ({close_code}). Root cause: {close_notes}"
        if not self.custom_fields:
            note += f"\nRoot Cause Category: {category_label(root_cause_category)}"
            note += f"\nSteps taken to resolve: {steps_to_resolve}"
        fields["work_notes"] = note
        return self.update(inc["sys_id"], fields, who=who)

    def import_row(self, row: dict[str, str]) -> tuple[str, bool]:
        """Insert one exported row verbatim (number and dates preserved). Idempotent."""
        number = row["Number"].strip()
        with self._lock:
            if self._db.execute("SELECT 1 FROM incident WHERE number=?", (number,)).fetchone():
                return number, False
            severity = (row.get("Severity") or "3").strip()[:1] or "3"
            active = (row.get("Active") or "false").strip().lower() == "true"
            data = {c: "" for c in COLUMNS}
            data.update(
                sys_id=secrets.token_hex(16),
                number=number,
                short_description=row.get("Short Description", ""),
                description=row.get("Description", ""),
                state="2" if active else "7",
                severity=severity,
                close_code=row.get("Close code", ""),
                u_root_cause_category=row.get("Root Cause Category", ""),
                u_steps_to_resolve=row.get("Steps taken to resolve the issue", ""),
                active="true" if active else "false",
                resolved_at="" if active else row.get("Updated", ""),
                sys_created_by="import",
                sys_created_on=row.get("Created", ""),
                sys_updated_on=row.get("Updated", ""),
            )
            self._db.execute(
                INSERT_SQL,
                [data[c] for c in COLUMNS],
            )
            for ts, who, element, body in parse_journal(row.get("Comments and Work notes", "")):
                self._add_journal(data["sys_id"], element, body, who, ts)
            self._db.commit()
            return number, True

    def export_resolved(self, weeks: int, now: datetime | None = None) -> list[dict[str, str]]:
        """Resolved/closed incidents updated in the last `weeks` weeks, export layout."""
        now = now or datetime.now(timezone.utc)
        since = (now - timedelta(weeks=weeks)).strftime(TS_FORMAT)
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM incident WHERE state IN ('6','7') AND sys_updated_on >= ?"
                " ORDER BY sys_created_on, number",
                (since,),
            ).fetchall()
            out = []
            for r in rows:
                journal = self._journal(r["sys_id"])
                out.append(
                    {
                        "Number": r["number"],
                        "Severity": SEVERITY_LABELS.get(r["severity"] or "", r["severity"] or ""),
                        "Active": r["active"] or "false",
                        "Short Description": r["short_description"] or "",
                        "Description": r["description"] or "",
                        "Updated": r["sys_updated_on"] or "",
                        "Created": r["sys_created_on"] or "",
                        "Close code": r["close_code"] or "",
                        "Comments and Work notes": self.journal_text(journal),
                        "Steps taken to resolve the issue": r["u_steps_to_resolve"] or "",
                        "Root Cause Category": category_label(r["u_root_cause_category"]),
                    }
                )
            return out
