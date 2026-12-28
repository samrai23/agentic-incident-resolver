"""The evaluation harness (BUILD_SPEC section 15): metrics, golden sets, replay, report."""

from __future__ import annotations

import csv
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from eval.build_golden_set import (
    Injection,
    LiveGolden,
    TriageRun,
    join_live,
    read_ground_truth,
    split_offline,
)
from eval.metrics import (
    CalibrationCase,
    CalibrationPoint,
    confusion,
    hit_at_k,
    percentile,
    rate,
    reciprocal_rank,
    recommend,
    routed_one_shot,
    sweep,
    thresholds,
)
from eval.replay import Replay
from eval.score_live import score
from pipeline.knowledge.embedder import HashingEmbedder
from pipeline.llm.gateway import FakeLLMGateway
from pipeline.models import RCADraft

ROOT = Path(__file__).resolve().parents[2]
UTC = timezone.utc


# --------------------------------------------------------------------------- metrics
def test_basic_metrics() -> None:
    assert hit_at_k(["a", "b", "c", "d"], "c") and not hit_at_k(["a", "b", "c", "d"], "d")
    assert reciprocal_rank(["x", "y"], "y") == 0.5 and reciprocal_rank(["x"], "z") == 0.0
    assert rate([True, False, True]).text() == "67% (2/3)"
    assert rate([]).value is None and rate([]).text() == "n/a (0 cases)"
    assert confusion([("a", "a"), ("a", "b"), ("a", "a")]) == {"a": {"a": 2, "b": 1}}
    assert percentile([1, 2, 3, 4], 50) == 2.5 and percentile([], 50) is None
    assert percentile([10.0], 95) == 10.0
    assert thresholds() == [0.5, 0.55, 0.6, 0.65, 0.7, 0.75, 0.8, 0.85, 0.9]


def test_routing_rules_mirror_the_router() -> None:
    c = CalibrationCase(similarity=0.8, step_match=True, one_shot_correct=True)
    assert routed_one_shot(c, 0.75) and not routed_one_shot(c, 0.85)
    no_step = c.model_copy(update={"step_match": False})
    assert not routed_one_shot(no_step, 0.5)
    assert routed_one_shot(c.model_copy(update={"forced": True, "similarity": 0.1}), 0.9)
    assert not routed_one_shot(c.model_copy(update={"blocked": True, "forced": True}), 0.5)


def _cases(spec: list[tuple[float, bool]]) -> list[CalibrationCase]:
    return [CalibrationCase(similarity=s, step_match=True, one_shot_correct=ok) for s, ok in spec]


def test_sweep_and_recommendation() -> None:
    # Known failures score high and are answered right; unseen ones score lower and wrong.
    cases = _cases([(0.95, True)] * 6 + [(0.82, False)] * 3 + [(0.6, False)] * 2)
    points = sweep(cases, thresholds())
    at = {p.threshold: p for p in points}
    assert (at[0.5].one_shot, at[0.5].correct) == (11, 6)
    assert (at[0.85].one_shot, at[0.85].correct) == (6, 6)
    rec = recommend(points, 0.9, 3)
    # 0.85 and 0.9 both give 6/6; the highest threshold with that rate is chosen.
    assert rec.threshold == 0.9 and "6/6" in rec.reason


def test_recommendation_needs_accuracy_at_every_higher_threshold() -> None:
    points = [
        CalibrationPoint(threshold=0.7, one_shot=10, total=10, correct=10),
        CalibrationPoint(threshold=0.8, one_shot=8, total=10, correct=6),  # a dip above
        CalibrationPoint(threshold=0.9, one_shot=5, total=10, correct=5),
    ]
    assert recommend(points, 0.9, 3).threshold == 0.9
    few = [CalibrationPoint(threshold=0.9, one_shot=2, total=10, correct=2)]
    assert recommend(few, 0.9, 3).threshold is None


# --------------------------------------------------------------------------- golden sets
def test_offline_folds_are_stratified_deterministic_and_skip_junk(kb_history: Path) -> None:
    rows = read_ground_truth(kb_history / "ground_truth.csv")
    a, b = split_offline(rows, 5, seed=7), split_offline(rows, 5, seed=7)
    assert a == b
    assert split_offline(rows, 5, seed=8) != a
    junk = {r["number"] for r in rows if r["junk"].lower() == "true"}
    assert junk and not junk & {g.number for g in a}
    sizes = [sum(g.fold == f for g in a) for f in range(5)]
    assert max(sizes) - min(sizes) <= 1  # each fold is ~20%
    for scenario in {g.scenario for g in a}:
        group = [g for g in a if g.scenario == scenario]
        folds = {g.fold for g in group}
        if len(group) >= 2:
            assert len(folds) == min(5, len(group)) and -1 not in folds
        else:
            assert folds == {-1}


def _run(wf: str, short: str, opened: datetime, *, diagnosed: bool = True) -> TriageRun:
    inc = {"short_desc": short, "nr_issue_id": wf, "opened_at": opened.isoformat()}
    arts: dict[str, dict[str, Any]] = {"parse-inc": {"incident": inc, "produced_at": "1"}}
    if diagnosed:
        arts["investigate"] = {"incident": inc, "rca": {"category": "x"}, "produced_at": "2"}
    return TriageRun(workflow=wf, artifacts=arts)


def test_live_join_uses_the_alert_title_and_scores_each_injection_once() -> None:
    t0 = datetime(2026, 12, 20, 10, 0, tzinfo=UTC)
    inj = [
        Injection(scenario="oom", client="freshmart", pipeline="sales-forecast", injected_at=t0),
        Injection(
            scenario="missing_dates",
            client="freshmart",
            pipeline="sales-forecast",
            injected_at=t0 + timedelta(minutes=30),
        ),
        Injection(
            scenario="null_keys",
            client="urbancart",
            pipeline="promo-uplift",
            injected_at=t0 + timedelta(minutes=31),
        ),
    ]
    title = "sales-forecast-ab12c in pl-freshmart-ns failed for team : forecasting"
    runs = [
        _run("w1", title, t0 + timedelta(minutes=5)),  # -> oom
        _run("w2", title, t0 + timedelta(minutes=35)),  # -> missing_dates (latest before)
        _run("w3", title, t0 + timedelta(minutes=40)),  # second run, same injection
        _run("w4", "pl-urbancart-ns alert", t0 + timedelta(hours=3)),  # beyond max lag
        _run("w5", title, t0 + timedelta(minutes=50), diagnosed=False),  # stub era
    ]
    cases, stats = join_live(runs, inj, timedelta(minutes=60))
    assert [(c.workflow, c.scenario) for c in cases] == [("w1", "oom"), ("w2", "missing_dates")]
    assert (
        cases[0].expected_step == "train-model" and cases[0].expected_category == "resource_limits"
    )
    assert stats["duplicate"] == 1 and stats["unmatched"] == 1 and stats["no_diagnosis"] == 1


# --------------------------------------------------------------------------- live scores
def _live(
    scenario: str,
    *,
    category: str,
    path: str = "one_shot",
    override: str | None = None,
    pr: bool = False,
    change: str | None = None,
    deploys: list[str] | None = None,
    commit: str | None = None,
    source_path: str = "gemini_high_conf",
) -> LiveGolden:
    from eval.build_golden_set import SCENARIOS

    sc = SCENARIOS[scenario]
    t0 = datetime(2026, 12, 20, 10, 0, tzinfo=UTC)
    stamp = [(t0 + timedelta(seconds=10 * i)).isoformat() for i in range(1, 7)]
    client = "freshmart" if sc.pipeline == "sales-forecast" else "urbancart"
    inc = {
        "pipeline": sc.pipeline,
        "namespace": f"pl-{client}-ns",
        "workflow_run": f"{sc.pipeline}-ab12c",
    }
    route = {"path": path, "override": override}
    return LiveGolden(
        workflow=f"wf-{scenario}",
        nr_issue_id="x",
        scenario=scenario,
        client=client,
        pipeline=sc.pipeline,
        injected_at=t0,
        opened_at=t0,
        expected_step=sc.failing_step,
        expected_category=sc.category,
        injected_commit=commit,
        artifacts={
            "parse-inc": {"incident": inc, "produced_at": stamp[0]},
            "fetch-context": {
                "produced_at": stamp[1],
                "failure": {
                    "failed_step": sc.failing_step,
                    "recent_deploys": [{"sha": d} for d in deploys or []],
                },
            },
            "rag-retrieve": {"produced_at": stamp[2]},
            "score-route": {"produced_at": stamp[3], "route": route},
            "investigate": {
                "produced_at": stamp[4],
                "route": route,
                "rca": {
                    "category": category,
                    "source_path": source_path,
                    "llm_calls": 1 if path == "one_shot" else 4,
                    "code_change": {"path": change} if change else None,
                },
            },
            "merge-fanout": {
                "produced_at": stamp[5],
                "actions": {"pr_url": "https://example.test/pull/1" if pr else None},
            },
        },
    )


def test_live_scores() -> None:
    commit = "1234567890abcdef"
    cases = [
        _live(
            "bad_deploy",
            category="code_defect",
            path="novel",
            override="deploy_touches_stack",
            deploys=["1234567"],
            commit=commit,
            pr=True,
            change="sales_forecast/feature_builder.py",
        ),
        # The deploy rule fired on a failure that no bad deploy caused: a false positive.
        _live(
            "schema_drift", category="schema_change", path="novel", override="deploy_touches_stack"
        ),
        _live("oom", category="data_issue"),
        _live("missing_dates", category="unknown", source_path="none"),
        _live(
            "zero_baseline", category="code_defect", pr=True, change="promo_uplift/load_promos.py"
        ),
    ]
    s = score(cases)
    assert s.alert_parse.text() == "100% (5/5)" and s.failed_step.text() == "100% (5/5)"
    assert s.category.text() == "60% (3/5)" and s.category_answered.text() == "75% (3/4)"
    assert s.degraded.text() == "20% (1/5)"
    assert s.deploy_precision.text() == "50% (1/2)" and s.deploy_recall.text() == "100% (1/1)"
    # zero_baseline's PR changed the wrong file (uplift-calc's file is the failing one).
    assert s.pr_precision.text() == "50% (1/2)"
    assert s.confusion["resource_limits"] == {"data_issue": 1}
    assert s.latency_s["investigate"]["median"] == 10.0
    assert s.latency_s["alert-to-published"]["median"] == 60.0
    assert {p.path for p in s.per_path} == {"novel", "one_shot"}


# --------------------------------------------------------------------------- replay
def _golden(kb_history: Path) -> list:
    return split_offline(read_ground_truth(kb_history / "ground_truth.csv"), 5, seed=7)


def test_replay_scores_retrieval_and_routing_without_an_llm(
    kb_history: Path, tmp_path: Path
) -> None:
    replay = Replay(
        _golden(kb_history),
        kb_history,
        HashingEmbedder(),
        threshold=0.75,
        work_dir=tmp_path,
    )
    cases = replay.run_all(None, novel=False)
    known = [c for c in cases if c.kind == "known"]
    unseen = [c for c in cases if c.kind == "unseen"]
    assert len(known) == len(replay.enriched) and unseen
    with_logs = [c for c in known if c.evidence]
    assert with_logs, "some held-out incidents must have readable logs"
    assert all(c.step_ok for c in with_logs)
    assert all(set(c.hits) == {"hybrid", "dense", "bm25"} for c in cases)
    assert all(c.one_shot is None and c.novel is None for c in cases)
    # a held-out incident is never in the index it is tested against
    replay.use_fold(0)
    assert not {e.inc_id for e in replay.holdout} & {r.inc_id for r in replay.retriever.rows}
    # unseen: its own pattern is absent from the index, so it can never be a hit
    assert all(c.scenario not in c.hits["hybrid"] for c in unseen)


def test_replay_runs_the_one_shot_diagnosis_and_scores_it(kb_history: Path, tmp_path: Path) -> None:
    golden = _golden(kb_history)
    truth = {g.number: g for g in golden}

    def structured(prompt: str, schema: type, purpose: str) -> RCADraft:
        # A fake that always answers data_issue, citing the log.
        return RCADraft(
            root_cause="fake",
            category="data_issue",
            failed_step="x",
            evidence_refs=["log"],
            confidence=0.9,
        )

    llm = FakeLLMGateway(structured=structured)
    replay = Replay(golden, kb_history, HashingEmbedder(), threshold=0.75, work_dir=tmp_path)
    replay.use_fold(0)
    cases = replay.run(llm, novel=False)
    diagnosed = [c for c in cases if c.one_shot is not None]
    assert diagnosed and llm.calls == len(diagnosed)
    for c in diagnosed:
        assert c.one_shot.category == "data_issue"
        assert c.one_shot.failed_step == truth[c.number].failed_step  # the merger's fact
        assert c.calibration.one_shot_correct == (truth[c.number].category == "data_issue")


def test_run_eval_writes_the_report(kb_history: Path, tmp_path: Path) -> None:
    from eval.run_eval import parse_args, run

    a = parse_args(
        [
            "--llm",
            "none",
            "--skip-live",
            "--limit",
            "3",
            "--history",
            str(kb_history),
            "--golden",
            str(tmp_path / "golden"),
            "--out",
            str(tmp_path / "reports"),
            "--date",
            "2000-01-01",
        ]
    )
    data = run(a, embedder=HashingEmbedder())
    md = (tmp_path / "reports" / "eval_2000-01-01.md").read_text(encoding="utf-8")
    assert "## Offline replay" in md and "### Router calibration" in md
    assert "hit@3 hybrid" in md and "never seen" in md
    saved = json.loads((tmp_path / "reports" / "eval_2000-01-01.json").read_text(encoding="utf-8"))
    assert saved["offline"]["holdout"] == data["offline"]["holdout"] == 15
    assert len(saved["offline"]["calibration"]) == 9


def test_no_pipeline_module_imports_the_harness() -> None:
    """Ground truth must not reach the copilot: nothing in pipeline/ imports eval/."""
    for path in (ROOT / "pipeline").rglob("*.py"):
        text = path.read_text(encoding="utf-8")
        assert "from eval" not in text and "import eval" not in text, path


def test_scenario_catalogue_matches_the_history_ground_truth(kb_history: Path) -> None:
    """The live set's expected step/category and the history's labels agree."""
    from eval.build_golden_set import SCENARIOS

    with (kb_history / "ground_truth.csv").open(encoding="utf-8", newline="") as fh:
        for r in csv.DictReader(fh):
            sc = SCENARIOS.get(r["scenario"])
            if sc is not None:
                assert (r["failed_step"], r["category"]) == (sc.failing_step, sc.category)


@pytest.mark.parametrize("mode", ["hybrid", "dense", "bm25"])
def test_retriever_modes(mode: str, kb_history: Path, tmp_path: Path) -> None:
    replay = Replay(
        _golden(kb_history), kb_history, HashingEmbedder(), threshold=0.75, work_dir=tmp_path
    )
    inc = next(e for e in replay.train if e.error_signature)
    hits = replay.retriever.search_failure(
        inc.pipeline,
        inc.failed_step,
        inc.error_signature,
        3,
        mode=mode,  # type: ignore[arg-type]
    )
    assert hits and hits[0].inc_id == inc.inc_id  # an indexed incident finds itself first
    if mode == "dense":
        assert all(h.dense_rank is not None for h in hits)
