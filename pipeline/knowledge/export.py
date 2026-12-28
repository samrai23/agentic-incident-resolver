"""Weekly ServiceNow export (BUILD_SPEC 4.3 / 11): resolved incidents -> export rows -> PDF.

Two sources, one row layout (`columns.EXPORT_COLUMNS`):

* `MockExporter`: the ITSM mock's `GET /export/weekly?weeks=N` (CSV), which is what the
  mock offers in place of a scheduled report;
* `TableApiExporter`: a real instance (PDI) through the Table API, i.e. resolved/closed
  incidents plus their journal (`sys_journal_field`); the history number is recovered
  from `correlation_id = history-<INC>` when the row was seeded.

Only **resolved** incidents are exported; that is the feedback-loop rule (AI suggestions
enter the index only after a human resolves the incident).
"""

from __future__ import annotations

import csv
import io
import logging
from pathlib import Path
from typing import Protocol

import httpx

from pipeline.clients._http import RetryPolicy, UpstreamError, send_with_retries
from pipeline.clients.servicenow import HttpServiceNowClient
from pipeline.knowledge.columns import CATEGORY_LABELS, EXPORT_COLUMNS
from pipeline.models import SNIncident, SNJournalEntry
from pipeline.settings import Settings

log = logging.getLogger(__name__)

SEVERITY_LABELS = {"1": "1 - Critical", "2": "2 - High", "3": "3 - Moderate", "4": "4 - Low"}
_JOURNAL_LABELS = {"work_notes": "Work notes", "comments": "Additional comments"}


class Exporter(Protocol):
    source: str

    def export(self, weeks: int) -> list[dict[str, str]]: ...


def parse_csv(text: str) -> list[dict[str, str]]:
    rows = list(csv.DictReader(io.StringIO(text)))
    if rows and set(EXPORT_COLUMNS) - set(rows[0]):
        missing = sorted(set(EXPORT_COLUMNS) - set(rows[0]))
        raise UpstreamError("servicenow", f"export is missing columns {missing}")
    return [{c: r.get(c) or "" for c in EXPORT_COLUMNS} for r in rows]


class MockExporter:
    def __init__(
        self,
        base_url: str,
        user: str,
        password: str,
        *,
        timeout_s: float = 60.0,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.source = f"{base_url.rstrip('/')}/export/weekly"
        self._http = httpx.Client(
            base_url=base_url.rstrip("/"),
            auth=(user, password),
            timeout=timeout_s,
            transport=transport,
        )

    def export(self, weeks: int) -> list[dict[str, str]]:
        request = self._http.build_request("GET", "/export/weekly", params={"weeks": weeks})
        response = send_with_retries(self._http, request, system="servicenow", policy=RetryPolicy())
        if response.status_code >= 400:
            raise UpstreamError(
                "servicenow",
                f"export -> {response.status_code}: {response.text[:200]}",
                response.status_code,
            )
        return parse_csv(response.text)


def journal_text(entries: list[SNJournalEntry]) -> str:
    return "\n\n".join(
        f"{e.sys_created_on} - {e.sys_created_by} ({_JOURNAL_LABELS[e.element]})\n{e.value}"
        for e in entries
    )


def row_from_incident(inc: SNIncident, notes: str | None) -> dict[str, str]:
    """One export row. `notes` is the journal text; None falls back to `work_notes`."""
    number = inc.number
    if inc.correlation_id.startswith("history-INC"):
        number = inc.correlation_id.removeprefix("history-")  # keep the history's number
    category = inc.u_root_cause_category or ""
    return {
        "Number": number,
        "Severity": SEVERITY_LABELS.get(inc.severity, inc.severity),
        "Active": "false",
        "Short Description": inc.short_description,
        "Description": inc.description,
        "Updated": inc.sys_updated_on,
        "Created": inc.sys_created_on,
        "Close code": inc.close_code,
        "Comments and Work notes": notes if notes is not None else inc.work_notes,
        "Steps taken to resolve the issue": inc.u_steps_to_resolve or inc.close_notes,
        "Root Cause Category": CATEGORY_LABELS.get(category, category),
    }


class TableApiExporter:
    def __init__(self, client: HttpServiceNowClient) -> None:
        self.client = client
        self.source = f"{client.base_url}/api/now/table/incident"

    def export(self, weeks: int) -> list[dict[str, str]]:
        rows = []
        journal_readable = True
        for inc in self.client.list_resolved(days=weeks * 7):
            journal = self.client.get_journal(inc.sys_id) if journal_readable else None
            if journal is None and journal_readable:
                journal_readable = False
                log.warning("sys_journal_field not readable; using the incident's journal text")
            # An ACL can also filter the journal table to an empty list; the incident's
            # display value still holds the person's notes (and their RCA).
            notes = (
                journal_text(journal)
                if journal
                else (self.client.get_journal_text(inc.sys_id) or None)
            )
            rows.append(row_from_incident(inc, notes))
        return rows


def exporter_from_settings(s: Settings) -> Exporter:
    s.require("kb export", "servicenow")
    if s.servicenow_mode == "mock":
        return MockExporter(s.servicenow_url, *s.servicenow_login)
    return TableApiExporter(HttpServiceNowClient.from_settings(s, timeout_s=60.0))


def write_report(rows: list[dict[str, str]], out_pdf: Path, title: str) -> dict[str, int]:
    """Render the export rows as the weekly PDF report (`report_pdf`)."""
    from pipeline.knowledge.report_pdf import render_rows

    return render_rows(rows, out_pdf, title)
