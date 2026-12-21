"""Parse the weekly ServiceNow PDF report back into incidents (v3 `inc_pdf_parser`).

pdfplumber reads the ruled table on every page. The report splits long records over
several physical rows and page breaks fall anywhere, so:

* the repeated header row on each page is skipped;
* a row whose `Number` isn't `^INC\\d+$` is a **continuation row**: its cells are appended
  to the record above (forward fill + join);
* cell text is the renderer's word-wrapped lines, so line breaks are joined with spaces;
* records closed with a junk close code (Duplicate, Auto Closure, Raised in Error) say
  nothing about a root cause and are dropped.

The RCA is the text of the "RCA:" work note; without one, the steps taken to resolve.
Work notes written by the copilot are removed first: its suggestion must never come back
as if a human had confirmed it.
"""

from __future__ import annotations

import logging
import re
from datetime import datetime, timezone
from pathlib import Path

from pydantic import BaseModel, ValidationError

from pipeline.knowledge.columns import (
    AI_NOTE_MARKERS,
    CATEGORY_SLUGS,
    EXPORT_COLUMNS,
    JUNK_CLOSE_CODES,
    TIMESTAMP_FORMAT,
)
from pipeline.models import KbIncident

log = logging.getLogger(__name__)

NUMBER_RE = re.compile(r"^INC\d+$")
_SPACE = re.compile(r"\s+")
# A journal entry header inside "Comments and Work notes" (once joined to one line).
_JOURNAL_HEADER = (
    r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2} - [^()]{1,80}\((?:Work notes|Additional comments)\)"
)
_RCA = re.compile(rf"\bRCA:\s*(.+?)(?=\s*{_JOURNAL_HEADER}|$)")


class ParseStats(BaseModel):
    pages: int = 0
    physical_rows: int = 0
    continuation_rows: int = 0
    orphan_rows: int = 0  # continuation rows before any record (should never happen)
    records: int = 0
    junk_dropped: int = 0
    invalid_dropped: int = 0
    kept: int = 0


def _clean(cell: str | None) -> str:
    return _SPACE.sub(" ", (cell or "").replace("\n", " ")).strip()


def _header_key(cell: str | None) -> str:
    return _clean(cell).lower()


_HEADER = [c.lower() for c in EXPORT_COLUMNS]


def merge_rows(
    rows: list[list[str | None]], stats: ParseStats | None = None
) -> list[dict[str, str]]:
    """Physical table rows (all pages, in order) -> one dict per record (export layout)."""
    stats = stats or ParseStats()
    records: list[dict[str, list[str]]] = []
    for row in rows:
        if [_header_key(c) for c in row] == _HEADER:
            continue  # the header repeated on every page
        stats.physical_rows += 1
        cells = (list(row) + [None] * len(EXPORT_COLUMNS))[: len(EXPORT_COLUMNS)]
        number = _clean(cells[0])
        if NUMBER_RE.match(number):
            records.append({col: [_clean(c)] for col, c in zip(EXPORT_COLUMNS, cells, strict=True)})
            continue
        stats.continuation_rows += 1
        if not records:
            stats.orphan_rows += 1
            continue
        for col, cell in zip(EXPORT_COLUMNS[1:], cells[1:], strict=True):
            if text := _clean(cell):
                records[-1][col].append(text)
    stats.records = len(records)
    return [{col: " ".join(p for p in parts if p) for col, parts in r.items()} for r in records]


def extract_rca(work_notes: str, steps: str) -> str:
    m = _RCA.search(work_notes)
    return m.group(1).strip() if m else steps


def drop_ai_notes(work_notes: str) -> str:
    """Remove the copilot's own journal entries from the joined work-notes text."""
    entries = re.split(rf"(?={_JOURNAL_HEADER})", work_notes)
    kept = [
        e
        for e in entries
        if not re.sub(rf"^{_JOURNAL_HEADER}\s*", "", e).startswith(AI_NOTE_MARKERS)
    ]
    return "".join(kept).strip()


def _ts(text: str) -> datetime:
    return datetime.strptime(text.strip(), TIMESTAMP_FORMAT).replace(tzinfo=timezone.utc)


def to_incident(record: dict[str, str]) -> KbIncident:
    label = record["Root Cause Category"].strip().lower()
    notes = drop_ai_notes(record["Comments and Work notes"])
    return KbIncident(
        inc_id=record["Number"],
        severity=record["Severity"],
        created_at=_ts(record["Created"]),
        updated_at=_ts(record["Updated"]),
        short_description=record["Short Description"],
        description=record["Description"],
        close_code=record["Close code"],
        work_notes=notes,
        steps_to_resolve=record["Steps taken to resolve the issue"],
        root_cause_category=CATEGORY_SLUGS.get(label, "unknown"),  # type: ignore[arg-type]
        rca=extract_rca(notes, record["Steps taken to resolve the issue"]),
    )


def records_to_incidents(
    records: list[dict[str, str]], stats: ParseStats | None = None
) -> list[KbIncident]:
    """Drop junk closures and unparseable rows; the latest version of a number wins."""
    stats = stats or ParseStats()
    junk = {c.lower() for c in JUNK_CLOSE_CODES}
    out: dict[str, KbIncident] = {}
    for rec in records:
        if rec["Close code"].strip().lower() in junk:
            stats.junk_dropped += 1
            continue
        try:
            inc = to_incident(rec)
        except (ValueError, ValidationError) as exc:
            stats.invalid_dropped += 1
            log.warning(
                "unparseable export row", extra={"inc": rec.get("Number"), "error": str(exc)[:200]}
            )
            continue
        prev = out.get(inc.inc_id)
        if prev is None or inc.updated_at >= prev.updated_at:
            out[inc.inc_id] = inc
    stats.kept = len(out)
    return sorted(out.values(), key=lambda i: (i.created_at, i.inc_id))


def parse_pdf(path: Path) -> tuple[list[KbIncident], ParseStats]:
    import pdfplumber  # heavy; only the refresh job parses PDFs

    stats = ParseStats()
    rows: list[list[str | None]] = []
    with pdfplumber.open(path) as pdf:
        stats.pages = len(pdf.pages)
        for page in pdf.pages:
            for table in page.extract_tables():
                rows.extend(table)
    incidents = records_to_incidents(merge_rows(rows, stats), stats)
    log.info("parsed ServiceNow report", extra={"report": str(path), **stats.model_dump()})
    return incidents, stats
