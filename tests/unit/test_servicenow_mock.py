"""Mock ITSM: Table API semantics, query parser, export layout, resolve, UI, faults."""

from __future__ import annotations

import csv
import io

import pytest
from fastapi.testclient import TestClient

from mocks.servicenow_mock.app import EXPORT_COLUMNS, create_app
from mocks.servicenow_mock.query import QueryError, compile_query
from mocks.servicenow_mock.store import parse_journal

AUTH = ("svc", "pw")
TABLE = "/api/now/table/incident"


@pytest.fixture
def sn(tmp_path) -> TestClient:
    return TestClient(create_app(str(tmp_path / "sn.db"), user="svc", password="pw"))


def _create(sn: TestClient, **fields) -> dict:
    body = {"short_description": "wf-abcde in pl-x-ns failed for team : t"} | fields
    r = sn.post(TABLE, json=body, auth=AUTH)
    assert r.status_code == 201, r.text
    return r.json()["result"]


def test_auth_required(sn: TestClient) -> None:
    assert sn.get(TABLE).status_code == 401
    assert sn.get(TABLE, auth=("svc", "wrong")).status_code == 401
    assert sn.get("/healthz").status_code == 200  # probes stay open


def test_create_assigns_number_and_defaults(sn: TestClient) -> None:
    a = _create(sn, correlation_id="issue-1", work_notes="first note")
    b = _create(sn)
    assert a["number"] == "INC0010001" and b["number"] == "INC0010002"
    assert len(a["sys_id"]) == 32
    assert a["state"] == "1" and a["active"] == "true"
    assert "first note" in a["work_notes"]
    # read-only fields can't be forced
    c = _create(sn, number="INC9999999", sys_id="x")
    assert c["number"] == "INC0010003" and c["sys_id"] != "x"


def test_query_by_correlation_and_fields(sn: TestClient) -> None:
    _create(sn, correlation_id="issue-1")
    _create(sn, correlation_id="issue-2")
    r = sn.get(
        TABLE,
        params={"sysparm_query": "correlation_id=issue-2", "sysparm_fields": "number,state"},
        auth=AUTH,
    )
    assert r.json()["result"] == [{"number": "INC0010002", "state": "1"}]
    bad = sn.get(TABLE, params={"sysparm_query": "nope=1"}, auth=AUTH)
    assert bad.status_code == 400 and "unknown field" in bad.text


def test_patch_appends_journal_and_ignores_unknown(sn: TestClient) -> None:
    inc = _create(sn)
    url = f"{TABLE}/{inc['sys_id']}"
    sn.patch(url, json={"work_notes": "note A"}, auth=AUTH)
    r = sn.patch(url, json={"work_notes": "note B", "bogus": "x", "state": "2"}, auth=AUTH)
    rec = r.json()["result"]
    assert rec["state"] == "2" and "bogus" not in rec
    assert rec["work_notes"].index("note A") < rec["work_notes"].index("note B")
    assert sn.patch(f"{TABLE}/{'0' * 32}", json={}, auth=AUTH).status_code == 404


def test_custom_fields_absent_like_a_pdi(tmp_path) -> None:
    app = create_app(str(tmp_path / "pdi.db"), user="svc", password="pw", custom_fields=False)
    sn = TestClient(app)
    inc = _create(sn)
    rec = sn.patch(f"{TABLE}/{inc['sys_id']}", json={"u_ai_suggested_rca": "x"}, auth=AUTH).json()[
        "result"
    ]
    assert "u_ai_suggested_rca" not in rec


def test_resolve_then_weekly_export(sn: TestClient) -> None:
    inc = _create(sn, description="desc", work_notes="picked up")
    open_only = sn.get("/export/weekly", params={"weeks": 1}, auth=AUTH).text
    assert inc["number"] not in open_only  # unresolved incidents are never exported
    r = sn.post(
        f"/admin/resolve/{inc['number']}",
        json={
            "close_notes": "Upstream mart missed two weeks",
            "root_cause_category": "data_issue",
            "steps_to_resolve": "Backfilled and re-ran",
        },
        auth=AUTH,
    )
    assert r.status_code == 200 and r.json()["result"]["state"] == "6"
    text = sn.get("/export/weekly", params={"weeks": 1}, auth=AUTH).text
    rows = list(csv.DictReader(io.StringIO(text)))
    assert list(rows[0]) == EXPORT_COLUMNS
    row = rows[0]
    assert row["Number"] == inc["number"] and row["Active"] == "false"
    assert row["Root Cause Category"] == "Data Issue"
    assert row["Steps taken to resolve the issue"] == "Backfilled and re-ran"
    assert "(Work notes)" in row["Comments and Work notes"]
    missing = sn.post(
        "/admin/resolve/INC0000001",
        json={"close_notes": "x", "root_cause_category": "unknown"},
        auth=AUTH,
    )
    assert missing.status_code == 404


def test_import_preserves_numbers_dates_and_journal(sn: TestClient) -> None:
    row = {
        "Number": "INC0010042",
        "Severity": "4 - Low",
        "Active": "false",
        "Short Description": "promo-uplift-g42ms in pl-urbancart-ns failed for team : t",
        "Description": "d",
        "Updated": "2026-11-20 10:00:00",
        "Created": "2026-11-20 08:00:00",
        "Close code": "Solved (Permanently)",
        "Comments and Work notes": "2026-11-20 08:30:00 - R. Tanaka (Work notes)\nPicked up."
        "\n\n2026-11-20 09:30:00 - M. Okafor (Work notes)\nRCA: quota.",
        "Steps taken to resolve the issue": "Raised quota",
        "Root Cause Category": "Platform/Infra",
    }
    first = sn.post("/admin/import", json=[row], auth=AUTH).json()
    again = sn.post("/admin/import", json=[row], auth=AUTH).json()
    assert first == {"created": 1, "skipped": 0} and again == {"created": 0, "skipped": 1}
    rec = sn.get(TABLE, params={"sysparm_query": "number=INC0010042"}, auth=AUTH).json()["result"][
        0
    ]
    assert rec["sys_created_on"] == "2026-11-20 08:00:00" and rec["state"] == "7"
    # new incidents continue after the highest imported number
    assert _create(sn)["number"] == "INC0010043"
    export = sn.get("/export/weekly", params={"weeks": 520}, auth=AUTH).text
    out = next(csv.DictReader(io.StringIO(export)))
    assert out["Comments and Work notes"] == row["Comments and Work notes"]
    assert out["Severity"] == "4 - Low"


def test_ui_pages_render_and_resolve_form(sn: TestClient) -> None:
    inc = _create(sn, description="<script>alert(1)</script>")
    listing = sn.get("/ui/incidents", auth=AUTH)
    assert listing.status_code == 200 and inc["number"] in listing.text
    detail = sn.get(f"/ui/incidents/{inc['number']}", auth=AUTH).text
    assert "<script>alert(1)</script>" not in detail  # escaped
    r = sn.post(
        f"/ui/incidents/{inc['number']}/resolve",
        data={
            "close_code": "Solved (Permanently)",
            "root_cause_category": "code_defect",
            "close_notes": "missing guard",
        },
        auth=AUTH,
        follow_redirects=False,
    )
    assert r.status_code == 303
    assert "Resolved" in sn.get(f"/ui/incidents/{inc['number']}", auth=AUTH).text


def test_fault_injection_then_recovery_and_metrics(sn: TestClient) -> None:
    sn.post("/admin/faults", json={"fail_next": 2}, auth=AUTH)
    assert sn.get(TABLE, auth=AUTH).status_code == 503
    assert sn.get(TABLE, auth=AUTH).status_code == 503
    assert sn.get(TABLE, auth=AUTH).status_code == 200
    assert sn.get("/ui/incidents", auth=AUTH).status_code == 200  # UI never faulted
    metrics = sn.get("/metrics").text
    assert 'http_requests_total{method="GET",route="/api/now/table/incident"' in metrics
    assert "sn_incidents" in metrics


@pytest.mark.parametrize(
    ("query", "where", "params"),
    [
        ("number=INC1", '("number" = ?)', ["INC1"]),
        ("state!=6^active=true", '("state" != ?) AND ("active" = ?)', ["6", "true"]),
        ("stateIN6,7", '("state" IN (?,?))', ["6", "7"]),
        ("short_descriptionLIKE50%", "(\"short_description\" LIKE ? ESCAPE '\\')", ["%50\\%%"]),
        ("number=a^ORnumber=b", '("number" = ? OR "number" = ?)', ["a", "b"]),
        ("close_codeISEMPTY", '(("close_code" IS NULL OR "close_code" = \'\'))', []),
    ],
)
def test_query_compiler(query: str, where: str, params: list[str]) -> None:
    allowed = {"number", "state", "active", "short_description", "close_code"}
    compiled = compile_query(query, allowed)
    assert compiled.where == where and compiled.params == params


def test_query_compiler_rejects_injection() -> None:
    with pytest.raises(QueryError):
        compile_query('number=1"; DROP TABLE incident; --', {"state"})
    with pytest.raises(QueryError):
        compile_query("ORDERBYnumber; DROP", {"number"})
    compiled = compile_query("number=1'; DROP TABLE incident; --", {"number"})
    assert compiled.params == ["1'; DROP TABLE incident; --"]  # bound, never interpolated


def test_parse_journal_round_trip() -> None:
    text = (
        "2026-01-01 10:00:00 - A (Work notes)\nline1\nline2\n\n"
        "2026-01-01 11:00:00 - B (Additional comments)\nhi"
    )
    assert parse_journal(text) == [
        ("2026-01-01 10:00:00", "A", "work_notes", "line1\nline2"),
        ("2026-01-01 11:00:00", "B", "comments", "hi"),
    ]
