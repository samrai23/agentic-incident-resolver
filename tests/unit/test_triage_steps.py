"""The aiops pipeline steps chained through real artifact files."""

from __future__ import annotations

import json

from pipeline.catalog import get_catalog
from pipeline.clients.argo import FakeArgoClient
from pipeline.clients.logstore import LocalLogStore
from pipeline.clients.objectstore import LocalObjectStore
from pipeline.evidence.collector import Collector
from pipeline.knowledge.embedder import HashingEmbedder
from pipeline.knowledge.retriever import Retriever
from pipeline.llm.gateway import FakeLLMGateway
from pipeline.models import (
    FetchContextOutput,
    InvestigateOutput,
    MergeFanoutOutput,
    ParseIncOutput,
    RetrieveOutput,
    ScoreRouteOutput,
)
from pipeline.publish import factory
from pipeline.steps import (
    step0_parse_inc,
    step1_fetch_context,
    step2_rag_retrieve,
    step3_score_route,
    step4a_gemini,
    step4b_holmes,
    step5_merge_fanout,
)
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


def offline(monkeypatch, tmp_path) -> FakeLLMGateway:  # type: ignore[no-untyped-def]
    """Swap every external system the steps reach for an in-memory fake."""
    collector = Collector(FakeArgoClient(), LocalLogStore(tmp_path / "logs"), get_catalog())
    monkeypatch.setattr(step1_fetch_context, "build_collector", lambda _s: collector)
    monkeypatch.setattr(step1_fetch_context, "code_host_from_settings", lambda _s: None)
    monkeypatch.setattr(step2_rag_retrieve.S3ObjectStore, "from_settings", lambda *_a: None)
    monkeypatch.setattr(step2_rag_retrieve.FastEmbedder, "from_settings", lambda *_a: None)
    monkeypatch.setattr(
        step2_rag_retrieve.Retriever, "load", lambda *_a: Retriever.empty(HashingEmbedder())
    )
    monkeypatch.setattr(step2_rag_retrieve, "code_host_from_settings", lambda _s: None)
    monkeypatch.setattr(step4b_holmes, "code_host_from_settings", lambda _s: None)
    archive = LocalObjectStore(tmp_path / "archive", "investigations")
    monkeypatch.setattr(
        step5_merge_fanout,
        "publisher_from_settings",
        lambda s: factory.publisher_from_settings(s, archive_store=archive),
    )
    llm = FakeLLMGateway()  # any call fails the test: there is no evidence to reason about
    for step in (step4a_gemini, step4b_holmes):
        monkeypatch.setattr(step, "gateway_from_settings", lambda _s: llm)
    return llm


def test_parse_fetch_investigate_fanout_chain(tmp_path, monkeypatch) -> None:
    inc, rca, ac = tmp_path / "incident.json", tmp_path / "rca.json", tmp_path / "actions.json"
    ctx = tmp_path / "workflow_failure.json"
    ret, route, path = tmp_path / "retrieval.json", tmp_path / "route.json", tmp_path / "route.path"
    # Argo has no such workflow and the archive is empty: every step still hands over a
    # well-formed artifact instead of failing the run, and no LLM call is spent on nothing.
    llm = offline(monkeypatch, tmp_path)
    args = ["--run-id", RUN, "--payload", json.dumps(PAYLOAD), "--out", str(inc)]
    assert step0_parse_inc.main([*args, "--no-servicenow"]) == 0
    assert step1_fetch_context.main(["--incident", str(inc), "--out", str(ctx)]) == 0
    assert step2_rag_retrieve.main(["--context", str(ctx), "--out", str(ret)]) == 0
    assert (
        step3_score_route.main(
            ["--retrieval", str(ret), "--out", str(route), "--path-out", str(path)]
        )
        == 0
    )
    assert path.read_text() == "novel"
    assert step4b_holmes.main(["--route", str(route), "--out", str(rca)]) == 0
    assert step4a_gemini.main(["--route", str(route), "--out", str(tmp_path / "rca-a.json")]) == 0
    step5 = ["--run-id", RUN, "--rca", str(rca), "--route", str(route), "--out", str(ac)]
    assert step5_merge_fanout.main(step5) == 0
    c = read_model(inc, ParseIncOutput)
    assert c.run_id == RUN and c.incident.inc_id == "INC0010007"
    assert c.incident.nr_issue_id == PAYLOAD["issueId"] and c.incident.nr_alert_id == "policy-1"
    f = read_model(ctx, FetchContextOutput)
    assert f.run_id == RUN and f.failure.inc_context == c.incident
    assert f.failure.source == "none" and f.failure.primary is None
    r = read_model(ret, RetrieveOutput)
    assert r.run_id == RUN and r.similar == [] and r.code == [] and r.kb_rows == 0
    assert read_model(route, ScoreRouteOutput).route.path == "novel"
    i = read_model(rca, InvestigateOutput)
    assert i.incident == c.incident and i.rca is not None and i.route is not None
    assert i.rca.source_path == "none" and i.rca.needs_human and i.rca.llm_calls == 0
    assert llm.calls == 0
    p = read_model(ac, MergeFanoutOutput)
    # archived; logged to the console; no tracker, no ITSM and no PR in this setup
    a = p.actions
    assert (
        a.archive_uri
        and a.archive_uri.rstrip("/").endswith(f"/INC0010007/{RUN}")
        and a.notification == "console"
    )
    assert a.ticket_system == "none" and a.ticket_url is None and a.pr_url is None
    assert set(a.skipped) == {"ticket", "pull_request", "servicenow"} and not a.errors
    assert a.skipped["pull_request"].startswith("gate: category is unknown")
    archived = sorted(f.name for f in (tmp_path / "archive").rglob("*") if f.is_file())
    assert archived == sorted(
        [f"{RUN}.json", "actions.json", "diagnosis.json", "evidence.json", "report.md"]
    )
    # every artifact carries the run id
    for artifact in (inc, ctx, ret, route, rca, ac):
        assert json.loads(artifact.read_text())["run_id"] == RUN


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

    offline(monkeypatch, tmp_path)
    payload = tmp_path / "payload.json"
    payload.write_text(json.dumps(PAYLOAD), encoding="utf-8")
    out = tmp_path / "run"
    argv = ["--payload", str(payload), "--out-dir", str(out), "--no-servicenow"]
    assert aiops_pipeline.main([*argv, "--run-id", RUN]) == 0
    assert sorted(p.name for p in out.iterdir()) == [
        "actions.json",
        "incident.json",
        "rca.json",
        "retrieval.json",
        "route.json",
        "route.path",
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
