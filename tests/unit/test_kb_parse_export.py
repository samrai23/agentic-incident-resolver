"""Phase 4: normaliser, weekly export (mock and Table API) and the PDF parser."""

from __future__ import annotations

import csv
import re

import httpx
import pytest
import respx
from starlette.testclient import TestClient

from mocks.servicenow_mock.app import create_app
from pipeline.clients.servicenow import HttpServiceNowClient
from pipeline.knowledge.columns import EXPORT_COLUMNS, JUNK_CLOSE_CODES
from pipeline.knowledge.export import (
    MockExporter,
    TableApiExporter,
    journal_text,
    parse_csv,
    row_from_incident,
)
from pipeline.knowledge.normalise import normalise, tokens
from pipeline.knowledge.pdf_parser import (
    ParseStats,
    extract_rca,
    merge_rows,
    parse_pdf,
    records_to_incidents,
)
from pipeline.knowledge.report_pdf import render_rows
from pipeline.models import SNIncident, SNJournalEntry
from tests.asgi_bridge import bridge_transport


def _csv(path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


def _space(text: str) -> str:
    return re.sub(r"\s+", " ", text).strip()


# --------------------------------------------------------------------------- normalise
@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("sales-forecast-pxxgx failed", "sales-forecast-<wf> failed"),  # suffix without digit
        ("promo-uplift-x7k2p", "promo-uplift-<wf>"),
        ("sales-forecast-<run>-train-model", "sales-forecast-<wf>-train-model"),
        (
            "pod sales-forecast-ab3cd-feature-builder-2736009390",
            "pod sales-forecast-<wf>-feature-builder-<n>",
        ),
        ("at 2026-03-24T10:00:00.123Z and 2026-03-24", "at <date> and <date>"),
        ("in pl-freshmart-ns", "in pl-<client>-ns"),
        ("s3://marts/urbancart/promotions.parquet", "s3://marts/<client>/promotions.parquet"),
        ("read freshmart_mart", "read <client>_mart"),
        ("KeyError:   'sales'\n  at  x", "keyerror: 'sales' at x"),
    ],
)
def test_normalise_rules(raw: str, expected: str) -> None:
    assert normalise(raw) == expected


def test_normalise_keeps_step_names_and_is_idempotent() -> None:
    text = "train-model failed in input-sanity; publish-results retried"
    assert normalise(text) == text
    once = normalise("sales-forecast-pxxgx in pl-freshmart-ns 2026-01-01 1234567")
    assert normalise(once) == once


def test_same_defect_on_two_clients_normalises_identically() -> None:
    a = "HTTP 403 on 'http://s3:8333/marts/freshmart/transactions.parquet' sales-forecast-k2j4x"
    b = "HTTP 403 on 'http://s3:8333/marts/greenleaf/transactions.parquet' sales-forecast-qwert"
    assert normalise(a) == normalise(b)


def test_tokens_drop_stopwords_and_keep_dotted_names() -> None:
    toks = tokens(normalise("ZeroDivisionError in promo_uplift/uplift_calc.py step failed"))
    assert "zerodivisionerror" in toks and "uplift_calc.py" in toks
    assert "step" not in toks and "failed" not in toks and "in" not in toks


# --------------------------------------------------------------------------- PDF parser
def test_pdf_round_trip_recovers_every_non_junk_record(kb_history) -> None:
    source = _csv(kb_history / "servicenow_export.csv")
    incidents, stats = parse_pdf(kb_history / "report.pdf")

    junk = {r["Number"] for r in source if r["Close code"] in JUNK_CLOSE_CODES}
    assert junk, "the history must contain junk closures"
    assert stats.records == len(source)
    assert stats.continuation_rows > 0 and stats.orphan_rows == 0
    assert stats.junk_dropped == len(junk) and stats.invalid_dropped == 0
    assert {i.inc_id for i in incidents} == {r["Number"] for r in source} - junk

    by_number = {r["Number"]: r for r in source}
    for inc in incidents:
        row = by_number[inc.inc_id]
        assert _space(inc.short_description) == _space(row["Short Description"])
        assert _space(inc.description) == _space(row["Description"])
        assert _space(inc.steps_to_resolve) == _space(row["Steps taken to resolve the issue"])
        assert inc.created_at.strftime("%Y-%m-%d %H:%M:%S") == row["Created"]
        assert inc.rca and inc.rca in _space(row["Comments and Work notes"])


def test_categories_map_to_slugs(kb_history) -> None:
    incidents, _ = parse_pdf(kb_history / "report.pdf")
    truth = {r["number"]: r["category"] for r in _csv(kb_history / "ground_truth.csv")}
    assert all(i.root_cause_category == truth[i.inc_id] for i in incidents)


def _row(number: str = "", **cells: str) -> list[str | None]:
    row: list[str | None] = [number] + [""] * (len(EXPORT_COLUMNS) - 1)
    for col, value in cells.items():
        row[EXPORT_COLUMNS.index(col.replace("_", " "))] = value
    return row


def test_continuation_rows_forward_fill_across_pages() -> None:
    header = [c.replace(" ", "\n", 1) for c in EXPORT_COLUMNS]  # wrapped header labels
    rows = [
        header,
        _row("INC0000001", Description="first line"),
        _row(Description="second line"),
        header,  # page break: the header repeats
        _row(Description="third\nline"),
        _row("INC0000002", Description="other"),
    ]
    stats = ParseStats()
    records = merge_rows(rows, stats)
    assert [r["Number"] for r in records] == ["INC0000001", "INC0000002"]
    assert records[0]["Description"] == "first line second line third line"
    assert stats.continuation_rows == 2 and stats.physical_rows == 4


def test_orphan_continuation_rows_are_counted_not_invented() -> None:
    stats = ParseStats()
    assert merge_rows([_row(Description="lost")], stats) == []
    assert stats.orphan_rows == 1


def test_rca_is_the_rca_work_note_else_the_fix() -> None:
    notes = (
        "2026-01-01 10:00:00 - A. B (Work notes) Picked up. "
        "2026-01-01 11:00:00 - C. D (Work notes) RCA: The quota was too small. "
        "2026-01-01 12:00:00 - A. B (Work notes) Resolution: raised it."
    )
    assert extract_rca(notes, "raised it") == "The quota was too small."
    assert extract_rca("no notes", "raised it") == "raised it"


def _record(number: str, updated: str, close: str = "Solved (Permanently)") -> dict[str, str]:
    return {
        "Number": number,
        "Severity": "3 - Moderate",
        "Active": "false",
        "Short Description": "x",
        "Description": "y",
        "Updated": updated,
        "Created": "2026-01-01 00:00:00",
        "Close code": close,
        "Comments and Work notes": "",
        "Steps taken to resolve the issue": "fixed",
        "Root Cause Category": "Not A Category",
    }


def test_records_drop_junk_and_bad_rows_and_keep_the_newest() -> None:
    stats = ParseStats()
    out = records_to_incidents(
        [
            _record("INC0000001", "2026-01-02 00:00:00"),
            _record("INC0000001", "2026-01-05 00:00:00"),
            _record("INC0000002", "2026-01-02 00:00:00", close="Duplicate"),
            _record("INC0000003", "not a date"),
        ],
        stats,
    )
    assert [i.inc_id for i in out] == ["INC0000001"]
    assert out[0].updated_at.day == 5
    assert out[0].root_cause_category == "unknown"
    assert (stats.junk_dropped, stats.invalid_dropped, stats.kept) == (1, 1, 1)


def test_empty_export_renders_and_parses(tmp_path) -> None:
    pdf = tmp_path / "empty.pdf"
    assert render_rows([], pdf)["records"] == 0
    incidents, stats = parse_pdf(pdf)
    assert incidents == [] and stats.records == 0


# --------------------------------------------------------------------------- exporters
def test_mock_exporter_reads_the_weekly_export(kb_history, tmp_path) -> None:
    sn = TestClient(create_app(str(tmp_path / "sn.db"), user="u", password="p"))
    rows = _csv(kb_history / "servicenow_export.csv")
    assert sn.post("/admin/import", json=rows, auth=("u", "p")).status_code == 200
    exporter = MockExporter("http://testserver", "u", "p", transport=bridge_transport(sn))
    exported = exporter.export(520)
    assert sorted(r["Number"] for r in exported) == sorted(r["Number"] for r in rows)
    assert all(list(r) == EXPORT_COLUMNS for r in exported)
    assert exporter.export(1) == []  # nothing resolved in the last week (history ends 11/15)


def test_parse_csv_rejects_a_foreign_layout() -> None:
    with pytest.raises(Exception, match="missing columns"):
        parse_csv("Number,Foo\nINC1,bar\n")


@respx.mock
def test_table_api_exporter_pages_and_reads_the_journal() -> None:
    base = "https://dev000.service-now.com"
    rec = {
        "sys_id": "s1",
        "number": "INC0099999",
        "short_description": "sd",
        "state": "6",
        "severity": "2",
        "correlation_id": "history-INC0010016",
        "close_code": "Solved (Permanently)",
        "close_notes": "close notes",
        "u_root_cause_category": "schema_change",
        "sys_created_on": "2026-01-01 00:00:00",
        "sys_updated_on": "2026-01-02 00:00:00",
    }
    pages = respx.get(f"{base}/api/now/table/incident").mock(
        side_effect=[
            httpx.Response(
                200, json={"result": [rec, {**rec, "sys_id": "s2", "correlation_id": ""}]}
            ),
        ]
    )
    respx.get(f"{base}/api/now/table/sys_journal_field").mock(
        return_value=httpx.Response(
            200,
            json={
                "result": [
                    {
                        "element": "work_notes",
                        "value": "RCA: x",
                        "sys_created_on": "2026-01-01 01:00:00",
                        "sys_created_by": "admin",
                    }
                ]
            },
        )
    )
    client = HttpServiceNowClient(base, "u", "p")
    client.policy = client.policy.__class__(attempts=1)
    rows = TableApiExporter(client).export(weeks=2)
    q = pages.calls[0].request.url.params
    assert "stateIN6,7" in q["sysparm_query"] and "daysAgoStart(14)" in q["sysparm_query"]
    assert len(pages.calls) == 1  # a short page is the last page
    assert [r["Number"] for r in rows] == ["INC0010016", "INC0099999"]  # history number kept
    assert rows[0]["Root Cause Category"] == "Schema Change"
    assert rows[0]["Severity"] == "2 - High"
    assert rows[0]["Comments and Work notes"] == "2026-01-01 01:00:00 - admin (Work notes)\nRCA: x"


@respx.mock
def test_list_resolved_follows_offsets_until_a_short_page() -> None:
    base = "https://dev000.service-now.com"
    row = {"sys_id": "s", "number": "INC0000001"}
    route = respx.get(f"{base}/api/now/table/incident").mock(
        side_effect=[
            httpx.Response(200, json={"result": [row, row]}),
            httpx.Response(200, json={"result": [row]}),
        ]
    )
    got = HttpServiceNowClient(base, "u", "p").list_resolved(days=7, page_size=2)
    assert len(got) == 3
    assert [c.request.url.params["sysparm_offset"] for c in route.calls] == ["0", "2"]
    with pytest.raises(ValueError):
        HttpServiceNowClient(base, "u", "p").list_resolved(days=0)


def test_row_falls_back_to_the_work_notes_field_without_journal_access() -> None:
    inc = SNIncident(sys_id="s", number="INC0000005", work_notes="journal text", close_notes="cn")
    row = row_from_incident(inc, None)
    assert row["Comments and Work notes"] == "journal text"
    assert row["Steps taken to resolve the issue"] == "cn"
    entries = [SNJournalEntry(element="comments", value="hi", sys_created_on="t")]
    text = journal_text(entries)
    assert "(Additional comments)" in row_from_incident(inc, text)["Comments and Work notes"]


@respx.mock
def test_journal_403_means_no_access_not_failure() -> None:
    base = "https://dev000.service-now.com"
    respx.get(f"{base}/api/now/table/sys_journal_field").mock(return_value=httpx.Response(403))
    client = HttpServiceNowClient(base, "u", "p")
    assert client.get_journal("abc") is None


@respx.mock
def test_an_acl_filtered_journal_falls_back_to_the_incidents_display_text() -> None:
    """Seen on a real developer instance: sys_journal_field answers 200 with no rows for
    an integration user, and `work_notes` reads back empty, yet the person's RCA is in
    the incident's display value. Without the fallback the export would lose it."""
    base = "https://dev000.service-now.com"
    row = {
        "sys_id": "s1",
        "number": "INC0010007",
        "short_description": "promo-uplift-ab12c in pl-urbancart-ns failed for team : x",
        "state": "6",
        "severity": "2",
        "close_code": "Solved (Permanently)",
        "close_notes": "re-ran",
        "work_notes": "",
        "sys_created_on": "2026-12-28 09:00:00",
        "sys_updated_on": "2026-12-28 10:05:00",
    }
    respx.get(f"{base}/api/now/table/incident").mock(
        return_value=httpx.Response(200, json={"result": [row]})
    )
    respx.get(f"{base}/api/now/table/sys_journal_field").mock(
        return_value=httpx.Response(200, json={"result": []})
    )
    shown = (
        "2026-12-28 10:00:00 - Jane Doe (Work notes)\nRCA: zero baseline for a new store\n\n"
        "2026-12-28 09:00:00 - Copilot Integration (Work notes)\n[AI-SUGGESTION] guess"
    )
    display = respx.get(f"{base}/api/now/table/incident/s1").mock(
        return_value=httpx.Response(200, json={"result": {"comments_and_work_notes": shown}})
    )
    client = HttpServiceNowClient(base, "u", "p")
    client.policy = client.policy.__class__(attempts=1)
    [out] = TableApiExporter(client).export(weeks=1)
    assert display.calls[0].request.url.params["sysparm_display_value"] == "true"
    assert out["Comments and Work notes"] == shown
    [inc] = records_to_incidents([out])
    assert inc.rca == "zero baseline for a new store"  # the person's, not the copilot's
    assert "AI-SUGGESTION" not in inc.work_notes


@respx.mock
def test_journal_text_is_empty_when_the_incident_is_not_readable() -> None:
    base = "https://dev000.service-now.com"
    respx.get(f"{base}/api/now/table/incident/s9").mock(return_value=httpx.Response(403))
    assert HttpServiceNowClient(base, "u", "p").get_journal_text("s9") == ""
