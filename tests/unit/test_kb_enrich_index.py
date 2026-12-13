"""Phase 4: enrichment, index build/load, hybrid retrieval, incremental refresh."""

from __future__ import annotations

import csv
import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

from pipeline.catalog import get_catalog
from pipeline.clients.logstore import LocalLogStore
from pipeline.clients.objectstore import LocalObjectStore
from pipeline.evidence.argo_nodes import failed_nodes_from_archive
from pipeline.knowledge.columns import JUNK_CLOSE_CODES
from pipeline.knowledge.embedder import HashingEmbedder
from pipeline.knowledge.enrichment import Enricher, InvestigationArchive
from pipeline.knowledge.index_builder import MANIFEST_FILE, META_FILE, build_index, document_text
from pipeline.knowledge.pdf_parser import parse_pdf
from pipeline.knowledge.refresh import CsvExporter, KnowledgeRefresher
from pipeline.knowledge.retriever import (
    IndexCorrupt,
    IndexModelMismatch,
    ReloadingRetriever,
    Retriever,
)
from pipeline.models import EnrichedIncident, KbIncident, WorkflowFailure
from pipeline.notebook_support import collector, incident_for

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "argo"
EMB = HashingEmbedder()


def _truth(kb_history: Path) -> dict[str, dict[str, str]]:
    with (kb_history / "ground_truth.csv").open(encoding="utf-8", newline="") as fh:
        return {r["number"]: r for r in csv.DictReader(fh)}


@pytest.fixture(scope="module")
def enriched(kb_history) -> tuple[list[EnrichedIncident], object]:
    incidents, _ = parse_pdf(kb_history / "report.pdf")
    enricher = Enricher(LocalLogStore(kb_history / "history_logs"), get_catalog())
    return enricher.enrich(incidents)


def _refresher(kb_history: Path, kb_dir: Path, csv_path: Path | None = None):
    return KnowledgeRefresher(
        CsvExporter(csv_path or kb_history / "servicenow_export.csv"),
        LocalObjectStore(kb_dir),
        Enricher(LocalLogStore(kb_history / "history_logs"), get_catalog()),
        EMB,
    )


# --------------------------------------------------------------------------- enrichment
def test_every_incident_with_logs_is_enriched_like_ground_truth(kb_history, enriched) -> None:
    rows, stats = enriched
    truth = _truth(kb_history)
    with_logs = [r for r in rows if truth[r.inc_id]["has_logs"] == "true"]
    assert with_logs and all(r.enrichment_status == "ok" for r in with_logs)
    for r in with_logs:
        t = truth[r.inc_id]
        assert (r.workflow_run, r.failed_step) == (t["workflow"], t["failed_step"]), r.inc_id
        assert r.error_signature
        if r.log_key:  # pods that never started (image pull, quota) have no step log
            assert r.log_key == t["primary_log_key"], r.inc_id
    no_logs = [r for r in rows if truth[r.inc_id]["has_logs"] == "false"]
    assert all(r.enrichment_status == "no_logs" for r in no_logs)
    assert stats.processed == len(rows) and stats.reused_ok == 0


def test_workflow_comes_from_a_log_scan_when_the_alert_omits_it(kb_history, enriched) -> None:
    rows, _ = enriched
    truth = _truth(kb_history)
    scanned = [r for r in rows if r.workflow_from == "log_scan"]
    assert scanned, "the history has alerts without a workflow name"
    for r in scanned:
        assert truth[r.inc_id]["workflow_in_short_description"] == "false"
        assert r.workflow_run == truth[r.inc_id]["workflow"]


def test_failed_step_from_alert_text_even_without_logs(enriched) -> None:
    rows, _ = enriched
    old = [r for r in rows if r.enrichment_status == "no_logs" and r.final_message]
    assert old and all(r.failed_step for r in old)
    assert all("alert:" in document_text(r) for r in old)


def test_signatures_match_live_collection_of_the_same_defect(enriched) -> None:
    """History and live failures share one signature code path: same defect, same text."""
    rows, _ = enriched
    meta = json.loads((FIXTURES / "zero_baseline" / "case.json").read_text(encoding="utf-8"))
    inc = incident_for(meta["workflow"], meta["namespace"], datetime.now(timezone.utc))
    live = collector(meta["workflow"], offline=True).collect(inc)
    history = {r.error_signature for r in rows if r.failed_step == live.failed_step}
    assert live.error_signature in history


def test_ok_rows_are_never_reprocessed(enriched) -> None:
    rows, _ = enriched
    previous = {r.inc_id: r for r in rows}

    class Exploding(Enricher):
        def enrich_one(self, inc, stats=None):  # only non-ok rows may get here
            assert previous[inc.inc_id].enrichment_status != "ok"
            return previous[inc.inc_id]

    incidents = [
        KbIncident.model_validate(r.model_dump(include=set(KbIncident.model_fields))) for r in rows
    ]
    i = next(n for n, r in enumerate(rows) if r.enrichment_status == "ok")
    incidents[i] = incidents[i].model_copy(update={"rca": "edited by a human"})
    out, stats = Exploding(LocalLogStore(Path("missing")), get_catalog()).enrich(
        incidents, previous
    )
    assert stats.reused_ok == sum(r.enrichment_status == "ok" for r in rows)
    assert out[i].rca == "edited by a human"  # text refreshed, evidence kept
    assert out[i].error_signature == rows[i].error_signature


def test_investigation_archive_entry_is_reused(kb_history, tmp_path) -> None:
    incidents, _ = parse_pdf(kb_history / "report.pdf")
    target = incidents[-1]
    wf = json.loads((FIXTURES / "oom" / "case.json").read_text(encoding="utf-8"))
    evidence = collector(wf["workflow"], offline=True).collect(
        incident_for(wf["workflow"], wf["namespace"], datetime.now(timezone.utc))
    )
    store = LocalObjectStore(tmp_path)
    day = target.created_at.date()
    store.put(
        f"{day:%Y/%m/%d}/{target.inc_id}/aiops-pipeline-x/evidence.json",
        evidence.model_dump_json().encode(),
    )
    archive = InvestigationArchive(store)
    assert isinstance(archive.find(target.inc_id, day), WorkflowFailure)
    assert archive.find("INC0000000", day) is None
    out = Enricher(LocalLogStore(tmp_path / "none"), get_catalog(), archive).enrich_one(target)
    assert out.enrichment_source == "investigation_archive"
    assert (out.failed_step, out.failure_kind) == ("train-model", "oom_killed")


def test_archive_rebuild_keeps_steps_whose_pod_never_ran() -> None:
    from pipeline.clients.logstore import LogObject

    obj = LogObject(
        key="r/ns/2026/01/01/wf-abcde/wf-abcde-record-failure-1/main.log",
        namespace="ns",
        workflow="wf-abcde",
        pod="wf-abcde-record-failure-1",
        step="record-failure",
        last_modified=datetime(2026, 1, 1, tzinfo=timezone.utc),
        size=1,
    )
    msg = (
        "wf-abcde.feature-builder [feature-builder] Failed: "
        'ImagePullBackOff: Back-off pulling image "x"'
    )
    nodes = failed_nodes_from_archive([obj], msg, ("record-failure",))
    assert [(n.step, n.pod_name, n.log_key) for n in nodes] == [("feature-builder", None, None)]
    assert failed_nodes_from_archive([obj], None, ("record-failure",)) == []


# --------------------------------------------------------------------------- index
def test_index_round_trip_and_search(enriched, tmp_path) -> None:
    rows, stats = enriched
    built = build_index(rows, EMB, source_report="mem://r.pdf", enrichment=stats.status)
    store = LocalObjectStore(tmp_path)
    for name, data in built.files.items():
        store.put(f"kb/index/{name}", data)
    store.put(f"kb/index/{MANIFEST_FILE}", built.manifest.model_dump_json().encode())

    r = Retriever.load(store, EMB)
    assert r.size == len(rows) == built.manifest.rows
    target = next(x for x in rows if x.enrichment_status == "ok")
    hits = r.search_failure(target.pipeline, target.failed_step, target.error_signature, k=3)
    assert hits[0].error_signature == target.error_signature
    assert hits[0].dense_rank is not None and hits[0].sparse_rank is not None
    assert hits == sorted(hits, key=lambda h: -h.fused_score)
    assert 0 < hits[0].dense_cosine <= 1.0001
    only = r.search(target.error_signature, k=50, pipeline=target.pipeline)
    assert only and all(h.pipeline == target.pipeline for h in only)
    assert r.search("   ") == [] and r.search("x", pipeline="no-such-pipeline") == []


def test_the_retriever_refuses_another_embedding_model(enriched, tmp_path) -> None:
    rows, _ = enriched
    built = build_index(rows[:5], EMB, source_report="r")
    with pytest.raises(IndexModelMismatch):
        Retriever.from_files(built.manifest, built.files, HashingEmbedder(model_name="other/model"))


def test_mixed_builds_are_detected(enriched) -> None:
    rows, _ = enriched
    a = build_index(rows[:5], EMB, source_report="r")
    b = build_index(rows[:5], EMB, source_report="r")
    files = {**a.files, META_FILE: b.files[META_FILE]}
    with pytest.raises(IndexCorrupt):
        Retriever.from_files(a.manifest, files, EMB)


def test_an_empty_knowledge_base_returns_no_hits(tmp_path) -> None:
    assert Retriever.load(LocalObjectStore(tmp_path), EMB).search("anything") == []
    built = build_index([], EMB, source_report="r")
    assert Retriever.from_files(built.manifest, built.files, EMB).search("anything") == []


def test_rrf_rewards_agreement_between_dense_and_sparse(enriched) -> None:
    rows, _ = enriched
    built = build_index(rows, EMB, source_report="r")
    r = Retriever.from_files(built.manifest, built.files, EMB)
    for h in r.search("zerodivisionerror uplift_calc.py", k=5):
        expected = sum(1 / (60 + x) for x in (h.dense_rank, h.sparse_rank) if x)
        assert h.fused_score == pytest.approx(expected, abs=1e-6)


# --------------------------------------------------------------------------- refresh
def test_refresh_backfills_then_runs_incrementally(kb_history, tmp_path) -> None:
    refresher = _refresher(kb_history, tmp_path)
    first = refresher.run("r1")
    assert first.mode == "backfill" and first.weeks == 156 and first.index_rebuilt
    assert first.new_incidents == first.total_incidents == first.parse.kept
    store = LocalObjectStore(tmp_path)
    assert store.get(first.report_key)[:5] == b"%PDF-"
    assert store.get("kb/runs/r1.json") is not None

    second = refresher.run("r2")
    assert second.mode == "incremental" and second.weeks == 2
    assert (second.new_incidents, second.updated_incidents) == (0, 0)
    assert second.enrichment.reused_ok == first.enrichment.status.get("ok")
    assert not second.index_rebuilt and second.build_id == first.build_id


def test_a_newly_resolved_incident_enters_the_index(kb_history, tmp_path) -> None:
    rows = list(csv.DictReader((kb_history / "servicenow_export.csv").open(encoding="utf-8")))
    partial = tmp_path / "partial.csv"
    with partial.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows[:-1])
    kb = tmp_path / "kb"
    first = _refresher(kb_history, kb, partial).run("r1")
    second = _refresher(kb_history, kb).run("r2")
    junk = rows[-1]["Close code"] in JUNK_CLOSE_CODES
    assert second.new_incidents == (0 if junk else 1)
    if second.new_incidents:
        assert second.index_rebuilt and second.build_id != first.build_id
        r = Retriever.load(LocalObjectStore(kb), EMB)
        assert r.get(rows[-1]["Number"]) is not None


def test_stages_need_the_export_first(kb_history, tmp_path) -> None:
    with pytest.raises(RuntimeError, match="export"):
        _refresher(kb_history, tmp_path).parse("never-exported")


def test_reloading_retriever_follows_the_manifest(kb_history, tmp_path) -> None:
    store = LocalObjectStore(tmp_path)
    reloading = ReloadingRetriever(store, EMB, interval_s=0)
    assert reloading.get().size == 0  # nothing built yet: empty, not an error

    report = _refresher(kb_history, tmp_path).run("r1")
    assert reloading.get().manifest.build_id == report.build_id
    loads = reloading.reloads
    reloading.get()
    assert reloading.reloads == loads  # unchanged manifest: no reload

    store.put("kb/index/meta.json", b"{broken")  # a half-written index must not take over
    store.put("kb/index/manifest.json", store.get("kb/index/manifest.json") + b" ")
    assert reloading.get().manifest.build_id == report.build_id
    assert reloading.last_error


def test_offline_history_sources_work_without_generated_data(monkeypatch, tmp_path) -> None:
    from pipeline import notebook_support

    monkeypatch.setattr(notebook_support, "GENERATED", tmp_path / "nothing")
    csv_path, logs = notebook_support.history_sources(n=10)
    assert csv_path.is_file() and logs.is_dir()
