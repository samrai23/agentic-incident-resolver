"""seed_servicenow loads the generated history into the mock ITSM, idempotently."""

from __future__ import annotations

import csv
import io

from fastapi.testclient import TestClient

import seed_servicenow
from _lib.history import HistoryGenerator, write_outputs
from mocks.servicenow_mock.app import create_app
from pipeline.settings import load_settings
from tests.asgi_bridge import bridge_transport


def test_history_round_trips_through_the_mock(tmp_path) -> None:
    from datetime import date

    incidents = HistoryGenerator(seed=42, now=date(2026, 11, 16)).generate(30)
    write_outputs(incidents, tmp_path, seed=42)
    rows = seed_servicenow.read_rows(tmp_path / "servicenow_export.csv", None)

    sn = TestClient(create_app(str(tmp_path / "sn.db"), user="u", password="p"))
    s = load_settings(
        env={
            "SERVICENOW_MOCK_URL": "http://testserver",
            "MOCK_SERVICENOW_USER": "u",
            "MOCK_SERVICENOW_PASSWORD": "p",
        }
    )
    assert seed_servicenow.seed_mock(s, rows, transport=bridge_transport(sn)) == (30, 0)
    assert seed_servicenow.seed_mock(s, rows, transport=bridge_transport(sn)) == (0, 30)

    # The weekly export over the whole span reproduces the generated export exactly.
    exported = sn.get("/export/weekly", params={"weeks": 520}, auth=("u", "p")).text
    original = (tmp_path / "servicenow_export.csv").read_text(encoding="utf-8")
    key = lambda r: r["Number"]  # noqa: E731
    assert sorted(csv.DictReader(io.StringIO(exported)), key=key) == sorted(
        csv.DictReader(io.StringIO(original)), key=key
    )
