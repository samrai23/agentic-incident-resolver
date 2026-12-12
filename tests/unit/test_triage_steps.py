"""The aiops pipeline steps chained through real artifact files."""

from __future__ import annotations

import json

from pipeline.models import InvestigateOutput, MergeFanoutOutput, ParseIncOutput
from pipeline.steps import investigate, step0_parse_inc, step5_merge_fanout
from pipeline.steps._io import read_model

PAYLOAD = {
    "issueId": "6f0c6b9e-2d4b-4c47-9c1d-1b2a3c4d5e6f",
    "title": "promo-uplift-q2w3e in pl-urbancart-ns failed for team : promo-analytics",
    "description": "finalMessage: uplift-calc [uplift-calc] Failed: Error (exit code 1)",
    "state": "ACTIVATED",
    "createdAt": 1765400000000,
    "incidentId": "INC0010007",
    "conditionName": "Argo workflow failure",
    "alertPolicyId": "policy-1",
    "entityNames": ["promo-uplift-q2w3e"],
}
RUN = "aiops-pipeline-6f0c6b9e-2d4b-4c47-9c1d-1b2a3c4d5e6f"


def test_parse_investigate_fanout_chain(tmp_path) -> None:
    inc, rca, ac = tmp_path / "incident.json", tmp_path / "rca.json", tmp_path / "actions.json"
    args = ["--run-id", RUN, "--payload", json.dumps(PAYLOAD), "--out", str(inc)]
    assert step0_parse_inc.main(args) == 0
    assert investigate.main(["--run-id", RUN, "--incident", str(inc), "--out", str(rca)]) == 0
    assert step5_merge_fanout.main(["--run-id", RUN, "--rca", str(rca), "--out", str(ac)]) == 0
    c = read_model(inc, ParseIncOutput)
    assert c.run_id == RUN and c.incident.inc_id == "INC0010007"
    assert c.incident.nr_issue_id == PAYLOAD["issueId"] and c.incident.nr_alert_id == "policy-1"
    i = read_model(rca, InvestigateOutput)
    assert i.rca is None and i.incident == c.incident and i.stage == "stub"
    p = read_model(ac, MergeFanoutOutput)
    assert p.actions.ticket_system == "none" and set(p.actions.skipped) == {
        "archive",
        "notify",
        "servicenow",
        "ticket",
        "pull_request",
    }
    # every artifact carries the run id
    for path in (inc, rca, ac):
        assert json.loads(path.read_text())["run_id"] == RUN


def test_legacy_incnumber_key_is_still_accepted(tmp_path) -> None:
    legacy = {k: v for k, v in PAYLOAD.items() if k != "incidentId"} | {"incNumber": "INC0010009"}
    out = tmp_path / "i.json"
    assert (
        step0_parse_inc.main(["--run-id", RUN, "--payload", json.dumps(legacy), "--out", str(out)])
        == 0
    )
    assert read_model(out, ParseIncOutput).incident.inc_id == "INC0010009"


def test_step0_reads_payload_from_env_and_rejects_garbage(tmp_path, monkeypatch, capsys) -> None:
    out = tmp_path / "e.json"
    monkeypatch.setenv("WEBHOOK_PAYLOAD", json.dumps(json.dumps(PAYLOAD)))  # double-encoded
    assert step0_parse_inc.main(["--run-id", RUN, "--out", str(out)]) == 0
    monkeypatch.setenv("WEBHOOK_PAYLOAD", '{"issueId": ""}')
    assert step0_parse_inc.main(["--run-id", RUN, "--out", str(tmp_path / "bad.json")]) == 2
    assert not (tmp_path / "bad.json").exists()
    logged = [json.loads(line) for line in capsys.readouterr().out.splitlines() if line]
    assert any(r["msg"] == "invalid webhook payload" and r["run_id"] == RUN for r in logged)
