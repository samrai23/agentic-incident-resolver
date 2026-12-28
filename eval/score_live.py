"""Metrics over the live golden set: real triage runs of injected failures."""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime
from typing import Any

from pydantic import BaseModel

from eval.build_golden_set import PIPELINES, LiveGolden
from eval.metrics import Rate, confusion, percentile, rate

STEP_ORDER = [
    "parse-inc",
    "fetch-context",
    "rag-retrieve",
    "score-route",
    "investigate",
    "merge-fanout",
]
CODE_DEFECT = "code_defect"


def _ts(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value.replace("Z", "+00:00")) if value else None


def _rca(c: LiveGolden) -> dict[str, Any]:
    return (c.artifacts.get("investigate") or {}).get("rca") or {}


def _route(c: LiveGolden) -> dict[str, Any]:
    return (
        (c.artifacts.get("investigate") or {}).get("route")
        or (c.artifacts.get("score-route") or {}).get("route")
        or {}
    )


def _failure(c: LiveGolden) -> dict[str, Any] | None:
    return (c.artifacts.get("fetch-context") or {}).get("failure")


def _actions(c: LiveGolden) -> dict[str, Any] | None:
    return (c.artifacts.get("merge-fanout") or {}).get("actions")


def expected_file(c: LiveGolden) -> str | None:
    spec = PIPELINES.get(c.pipeline)
    name = spec.step_files.get(c.expected_step) if spec else None
    return f"{spec.package}/{name}" if spec and name else None


def degraded(c: LiveGolden) -> bool:
    """No model answer (LLM outage, budget, or nothing to diagnose)."""
    return _rca(c).get("source_path") == "none"


class PathScore(BaseModel):
    path: str
    accuracy: Rate
    accuracy_answered: Rate  # excluding runs where the model never answered


class LiveScores(BaseModel):
    cases: int
    first_run: str | None
    last_run: str | None
    by_scenario: dict[str, int]
    alert_parse: Rate
    failed_step: Rate
    category: Rate
    category_answered: Rate
    degraded: Rate
    per_path: list[PathScore]
    confusion: dict[str, dict[str, int]]
    deploy_precision: Rate
    deploy_recall: Rate
    pr_precision: Rate
    pr_runs: int
    llm_calls_median: float | None
    llm_calls_p95: float | None
    llm_calls_by_path: dict[str, float | None]
    latency_s: dict[str, dict[str, float | None]]  # step -> {median, p95, n}


def score(cases: list[LiveGolden]) -> LiveScores:
    by_scenario: dict[str, int] = defaultdict(int)
    for c in cases:
        by_scenario[c.scenario] += 1

    def parsed(c: LiveGolden) -> bool:
        inc = c.artifacts.get("parse-inc", {}).get("incident") or {}
        return (
            inc.get("pipeline") == c.pipeline
            and inc.get("namespace") == f"pl-{c.client}-ns"
            and bool(inc.get("workflow_run"))
            and inc["workflow_run"].startswith(c.pipeline + "-")
        )

    with_parse = [c for c in cases if c.artifacts.get("parse-inc")]
    with_failure = [c for c in cases if _failure(c) is not None]
    with_rca = [c for c in cases if _rca(c)]
    answered = [c for c in with_rca if not degraded(c)]

    paths: dict[str, list[LiveGolden]] = defaultdict(list)
    for c in with_rca:
        paths[_route(c).get("path") or "unknown"].append(c)
    per_path = [
        PathScore(
            path=p,
            accuracy=rate(_rca(c).get("category") == c.expected_category for c in group),
            accuracy_answered=rate(
                _rca(c).get("category") == c.expected_category for c in group if not degraded(c)
            ),
        )
        for p, group in sorted(paths.items())
    ]

    # Deploy correlation (scenario 7): the router's deploy rule fired. Precision: it fired
    # on a bad deploy and named the injected commit. Recall: every bad deploy was caught.
    def flagged(c: LiveGolden) -> bool:
        return _route(c).get("override") == "deploy_touches_stack"

    def right_commit(c: LiveGolden) -> bool:
        if c.scenario != "bad_deploy" or not c.injected_commit:
            return False
        deploys = (_failure(c) or {}).get("recent_deploys") or []
        return any(c.injected_commit.startswith(d.get("sha", "")[:7]) for d in deploys)

    fired = [c for c in with_rca if flagged(c)]
    bad_deploys = [c for c in with_rca if c.scenario == "bad_deploy"]

    # PR precision: of the draft PRs opened, how many were for a code defect and changed
    # the file of the failing step.
    prs = [c for c in cases if (_actions(c) or {}).get("pr_url")]

    def good_pr(c: LiveGolden) -> bool:
        change = _rca(c).get("code_change") or {}
        return c.expected_category == CODE_DEFECT and change.get("path") == expected_file(c)

    calls = [float(_rca(c).get("llm_calls") or 0) for c in with_rca]
    calls_by_path = {
        p: percentile([float(_rca(c).get("llm_calls") or 0) for c in g], 50)
        for p, g in sorted(paths.items())
    }

    # Latency per step: time from the previous step's output (the alert for parse-inc).
    lat: dict[str, list[float]] = defaultdict(list)
    for c in cases:
        prev = c.opened_at
        for step in STEP_ORDER:
            art = c.artifacts.get(step)
            at = _ts(art.get("produced_at")) if art else None
            if at is None or prev is None:
                prev = None
                continue
            lat[step].append((at - prev).total_seconds())
            prev = at
        end = _ts((c.artifacts.get("merge-fanout") or {}).get("produced_at"))
        if end is not None:
            lat["alert-to-published"].append((end - c.opened_at).total_seconds())
    latency = {
        step: {
            "median": _round(percentile(v, 50)),
            "p95": _round(percentile(v, 95)),
            "n": float(len(v)),
        }
        for step, v in lat.items()
    }

    times = sorted(c.opened_at.isoformat() for c in cases)
    return LiveScores(
        cases=len(cases),
        first_run=times[0] if times else None,
        last_run=times[-1] if times else None,
        by_scenario=dict(sorted(by_scenario.items())),
        alert_parse=rate(parsed(c) for c in with_parse),
        failed_step=rate(
            (_failure(c) or {}).get("failed_step") == c.expected_step for c in with_failure
        ),
        category=rate(_rca(c).get("category") == c.expected_category for c in with_rca),
        category_answered=rate(_rca(c).get("category") == c.expected_category for c in answered),
        degraded=rate(degraded(c) for c in with_rca),
        per_path=per_path,
        confusion=confusion((c.expected_category, _rca(c).get("category", "?")) for c in with_rca),
        deploy_precision=rate(right_commit(c) for c in fired),
        deploy_recall=rate(flagged(c) and right_commit(c) for c in bad_deploys),
        pr_precision=rate(good_pr(c) for c in prs),
        pr_runs=len([c for c in cases if _actions(c) is not None]),
        llm_calls_median=percentile(calls, 50),
        llm_calls_p95=percentile(calls, 95),
        llm_calls_by_path=calls_by_path,
        latency_s=latency,
    )


def _round(v: float | None) -> float | None:
    return round(v, 1) if v is not None else None
