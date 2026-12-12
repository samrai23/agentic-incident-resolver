"""The three phase 2 triage steps chained through real artifact files."""

from __future__ import annotations

import json

from incident_copilot.models import CollectOutput, InvestigateOutput, PublishOutput
from incident_copilot.steps import collect, investigate, publish
from incident_copilot.steps._io import read_model

PAYLOAD = {
    "issueId": "6f0c6b9e-2d4b-4c47-9c1d-1b2a3c4d5e6f",
    "title": "promo-uplift-q2w3e in pl-urbancart-ns failed for team : promo-analytics",
    "description": "finalMessage: uplift-calc [uplift-calc] Failed: Error (exit code 1)",
    "state": "ACTIVATED",
    "createdAt": 1765400000000,
    "incNumber": "INC0010007",
    "entityNames": ["promo-uplift-q2w3e"],
}
RUN = "triage-6f0c6b9e-2d4b-4c47-9c1d-1b2a3c4d5e6f"


def test_collect_investigate_publish_chain(tmp_path) -> None:
    ev, dg, ac = tmp_path / "evidence.json", tmp_path / "diagnosis.json", tmp_path / "actions.json"
    assert collect.main(["--run-id", RUN, "--payload", json.dumps(PAYLOAD), "--out", str(ev)]) == 0
    assert investigate.main(["--run-id", RUN, "--evidence", str(ev), "--out", str(dg)]) == 0
    assert (
        publish.main(
            ["--run-id", RUN, "--evidence", str(ev), "--diagnosis", str(dg), "--out", str(ac)]
        )
        == 0
    )
    c = read_model(ev, CollectOutput)
    assert c.run_id == RUN and c.incident.inc_number == "INC0010007"
    assert c.incident.source_issue_id == PAYLOAD["issueId"] and c.stage == "stub"
    i = read_model(dg, InvestigateOutput)
    assert i.diagnosis is None and i.incident == c.incident
    p = read_model(ac, PublishOutput)
    assert p.actions.ticket_system == "none" and set(p.actions.skipped) == {
        "archive",
        "notify",
        "servicenow",
        "ticket",
        "pull_request",
    }
    # every artifact carries the run id
    for path in (ev, dg, ac):
        assert json.loads(path.read_text())["run_id"] == RUN


def test_collect_reads_payload_from_env_and_rejects_garbage(tmp_path, monkeypatch, capsys) -> None:
    out = tmp_path / "e.json"
    monkeypatch.setenv("ISSUE_PAYLOAD", json.dumps(json.dumps(PAYLOAD)))  # double-encoded
    assert collect.main(["--run-id", RUN, "--out", str(out)]) == 0
    monkeypatch.setenv("ISSUE_PAYLOAD", '{"issueId": ""}')
    assert collect.main(["--run-id", RUN, "--out", str(tmp_path / "bad.json")]) == 2
    assert not (tmp_path / "bad.json").exists()
    logged = [json.loads(line) for line in capsys.readouterr().out.splitlines() if line]
    assert any(r["msg"] == "invalid issue payload" and r["run_id"] == RUN for r in logged)
