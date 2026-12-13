"""The aiops pipeline steps chained through real artifact files."""

from __future__ import annotations

import json

from pipeline.catalog import get_catalog
from pipeline.clients.argo import FakeArgoClient
from pipeline.clients.logstore import LocalLogStore
from pipeline.evidence.collector import Collector
from pipeline.models import FetchContextOutput, InvestigateOutput, MergeFanoutOutput, ParseIncOutput
from pipeline.steps import investigate, step0_parse_inc, step1_fetch_context, step5_merge_fanout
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


def test_parse_fetch_investigate_fanout_chain(tmp_path, monkeypatch) -> None:
    inc, rca, ac = tmp_path / "incident.json", tmp_path / "rca.json", tmp_path / "actions.json"
    ctx = tmp_path / "workflow_failure.json"
    # Argo has no such workflow and the archive is empty: fetch-context still hands over
    # a well-formed (empty) failure instead of failing the run.
    collector = Collector(FakeArgoClient(), LocalLogStore(tmp_path / "logs"), get_catalog())
    monkeypatch.setattr(step1_fetch_context, "build_collector", lambda _s: collector)
    args = ["--run-id", RUN, "--payload", json.dumps(PAYLOAD), "--out", str(inc)]
    assert step0_parse_inc.main([*args, "--no-servicenow"]) == 0
    assert step1_fetch_context.main(["--incident", str(inc), "--out", str(ctx)]) == 0
    assert investigate.main(["--run-id", RUN, "--context", str(ctx), "--out", str(rca)]) == 0
    assert step5_merge_fanout.main(["--run-id", RUN, "--rca", str(rca), "--out", str(ac)]) == 0
    c = read_model(inc, ParseIncOutput)
    assert c.run_id == RUN and c.incident.inc_id == "INC0010007"
    assert c.incident.nr_issue_id == PAYLOAD["issueId"] and c.incident.nr_alert_id == "policy-1"
    f = read_model(ctx, FetchContextOutput)
    assert f.run_id == RUN and f.failure.inc_context == c.incident
    assert f.failure.source == "none" and f.failure.primary is None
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


def test_local_runner_chains_the_same_artifacts(tmp_path, monkeypatch) -> None:
    from pipeline import aiops_pipeline

    collector = Collector(FakeArgoClient(), LocalLogStore(tmp_path / "logs"), get_catalog())
    monkeypatch.setattr(step1_fetch_context, "build_collector", lambda _s: collector)
    payload = tmp_path / "payload.json"
    payload.write_text(json.dumps(PAYLOAD), encoding="utf-8")
    out = tmp_path / "run"
    argv = ["--payload", str(payload), "--out-dir", str(out), "--no-servicenow"]
    assert aiops_pipeline.main([*argv, "--run-id", RUN]) == 0
    assert sorted(p.name for p in out.iterdir()) == [
        "actions.json",
        "incident.json",
        "rca.json",
        "workflow_failure.json",
    ]
    assert read_model(out / "actions.json", MergeFanoutOutput).run_id == RUN

    partial = aiops_pipeline.run(
        json.dumps(PAYLOAD), out_dir=tmp_path / "p", until="fetch-context", no_servicenow=True
    )
    assert list(partial) == ["parse-inc", "fetch-context"]
    assert (tmp_path / "p" / "workflow_failure.json").is_file()
    assert not (tmp_path / "p" / "rca.json").exists()
    assert aiops_pipeline.main(["--payload", "{not json", "--out-dir", str(tmp_path / "bad")]) == 1
