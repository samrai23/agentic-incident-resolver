"""Phase 4 acceptance against the running kind cluster (RUN_CLUSTER_TESTS=1).

  * `make kb-refresh` (the kb-refresh CronWorkflow, submitted now) builds the index from the
    ServiceNow export **PDF**: export -> parse -> enrich -> build, four Argo steps;
  * a rerun is incremental: nothing new is exported twice, `ok` rows are not
    re-enriched, and an unchanged index is not rewritten;
  * the incident-history MCP server (through MCP Inspector's CLI in the cluster) returns a
    matching resolved incident for every failure scenario captured from the live cluster.

Prerequisites are made idempotently by the test: the history is loaded into the ITSM mock
and its archived logs are uploaded to S3.
"""

from __future__ import annotations

import csv
import json
import re
import sys
import time
from datetime import datetime, timezone
from typing import Any

import pytest

from _lib.paths import GENERATED, ROOT
from pipeline import notebook_support as nbs
from pipeline.clients.argo import HttpArgoClient
from pipeline.clients.objectstore import S3ObjectStore
from pipeline.knowledge.index_builder import MANIFEST_FILE
from pipeline.models import KbManifest
from pipeline.settings import load_settings

sys.path.insert(0, str(ROOT / "tests" / "integration"))
from test_phase2_trigger import PY, _run
from test_phase3_context import EXPECTED, _inspector

pytestmark = pytest.mark.cluster

RUNS: list[dict[str, Any]] = []


@pytest.fixture(scope="module")
def settings():
    return load_settings()


@pytest.fixture(scope="module")
def kb(settings) -> S3ObjectStore:
    return S3ObjectStore.from_settings(settings, settings.kb_bucket)


def _refresh(settings, kb) -> dict[str, Any]:
    out = _run(PY, "scripts/kb_refresh.py", "--no-wait")
    name = re.search(r"submitted aiops/(\S+)", out).group(1)
    argo = HttpArgoClient.from_settings(settings)
    deadline = time.monotonic() + 900
    while time.monotonic() < deadline:
        wf = argo.get_workflow("aiops", name) or {}
        if wf.get("status", {}).get("phase") in {"Succeeded", "Failed", "Error"}:
            break
        time.sleep(5)
    assert wf["status"]["phase"] == "Succeeded", wf.get("status", {}).get("message")
    steps = sorted(
        re.sub(r"\(\d+\)$", "", n["displayName"])  # retried templates show as name(0)
        for n in wf["status"]["nodes"].values()
        if n["type"] == "Pod" and n["phase"] == "Succeeded"
    )
    report = json.loads(kb.get(f"{settings.kb_prefix}runs/{name}.json"))
    return {"name": name, "steps": steps, "report": report, "workflow": wf}


def test_history_is_loaded_into_the_itsm_and_s3():
    _run(PY, "scripts/seed_servicenow.py")
    out = _run(PY, "scripts/upload_history_logs.py")
    assert "uploaded" in out


def _backfill_report(settings, kb) -> dict[str, Any]:
    """The run that built the KB from the full-history PDF (the first refresh ever)."""
    reports = [json.loads(kb.get(k)) for k in kb.list(f"{settings.kb_prefix}runs/")]
    backfills = [r for r in reports if r["mode"] == "backfill" and r.get("finished_at")]
    assert backfills, "no completed backfill refresh in kb/runs/"
    return max(backfills, key=lambda r: r["started_at"])


def test_kb_refresh_builds_the_index_from_the_pdf(settings, kb):
    run = _refresh(settings, kb)
    RUNS.append(run)
    assert run["steps"] == ["build", "enrich", "export", "parse"]
    assert kb.get(run["report"]["report_key"])[:5] == b"%PDF-"

    # The KB was built from the PDF of the whole history (the first, backfill refresh).
    first = _backfill_report(settings, kb)
    assert kb.get(first["report_key"])[:5] == b"%PDF-"
    with (GENERATED / "servicenow_export.csv").open(encoding="utf-8") as fh:
        history = list(csv.DictReader(fh))
    parse = first["parse"]
    assert parse["records"] >= len(history) and parse["continuation_rows"] > 0
    assert parse["orphan_rows"] == 0 and parse["invalid_dropped"] == 0
    assert parse["junk_dropped"] >= 15
    assert first["enrichment"]["status"].get("ok", 0) >= 37  # every history incident with logs

    manifest = KbManifest.model_validate_json(kb.get(f"{settings.kb_prefix}index/{MANIFEST_FILE}"))
    r = run["report"]
    assert manifest.rows == r["total_incidents"] >= len(history) - 15
    assert manifest.build_id == r["build_id"]
    assert manifest.embedding_model == "BAAI/bge-small-en-v1.5" and manifest.embedding_dim == 384
    assert manifest.source_report.endswith(".pdf")
    print(f"\nbackfill {first['run_id']}: {parse}  enrichment={first['enrichment']['status']}")


def test_rerun_is_incremental(settings, kb):
    first = RUNS[0]["report"] if RUNS else pytest.skip("needs the first refresh")
    run = _refresh(settings, kb)
    r = run["report"]
    assert r["mode"] == "incremental" and r["weeks"] == settings.kb_export_weeks
    assert r["known_before"] == first["total_incidents"]
    assert r["new_incidents"] == 0
    assert r["enrichment"]["reused_ok"] == first["enrichment"]["status"]["ok"]
    assert r["index_rebuilt"] is False and r["build_id"] == first["build_id"]


def _search(args: dict[str, Any]) -> dict[str, Any]:
    out = _inspector(
        "incident-history",
        "--method",
        "tools/call",
        "--tool-name",
        "search_similar_incidents",
        "--tool-args-json",
        json.dumps(args),
    )
    return out["structuredContent"]


def test_history_mcp_returns_hits_for_every_scenario(settings, kb):
    manifest = KbManifest.model_validate_json(kb.get(f"{settings.kb_prefix}index/{MANIFEST_FILE}"))
    tools = {t["name"] for t in _inspector("incident-history", "--method", "tools/list")["tools"]}
    assert tools == {"search_similar_incidents", "get_incident", "kb_status"}
    deadline = time.monotonic() + 120  # the server checks the manifest every 30 s
    while True:
        status = _inspector(
            "incident-history", "--method", "tools/call", "--tool-name", "kb_status"
        )
        loaded = status["structuredContent"].get("manifest") or {}
        if loaded.get("build_id") == manifest.build_id or time.monotonic() > deadline:
            break
        time.sleep(10)
    assert loaded.get("build_id") == manifest.build_id

    with (GENERATED / "ground_truth.csv").open(encoding="utf-8") as fh:
        truth = {r["number"]: r["scenario"] for r in csv.DictReader(fh)}
    lines = []
    for case in sorted(nbs.CAPTURED.glob("*/case.json")):
        scenario, meta = case.parent.name, json.loads(case.read_text(encoding="utf-8"))
        inc = nbs.incident_for(meta["workflow"], meta["namespace"], datetime.now(timezone.utc))
        wf = nbs.collector(meta["workflow"], offline=True).collect(inc)
        out = _search(
            {
                "error_signature": wf.error_signature,
                "failed_step": wf.failed_step,
                "pipeline": inc.pipeline,
                "k": 3,
            }
        )
        assert out["hits"], scenario
        top = out["hits"][0]
        assert top["failed_step"] == EXPECTED[scenario][0], (scenario, top)
        assert truth[top["inc_id"]] == scenario, (scenario, top["inc_id"], truth[top["inc_id"]])
        assert out["top_cosine"] >= 0.75, (scenario, out["top_cosine"])
        lines.append(f"{scenario:<17} {top['inc_id']}  cos={out['top_cosine']:.3f}")
    print("\n" + "\n".join(lines))
