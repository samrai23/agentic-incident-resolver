"""Render the evaluation as `reports/eval_<date>.md` (+ the same numbers as `.json`)."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel

from eval.metrics import CalibrationPoint, Rate, Recommendation, rate, reciprocal_rank
from eval.replay import MODES, OfflineCase
from eval.score_live import LiveScores


class OfflineScores(BaseModel):
    holdout: int  # known-pattern incidents replayed (each once, across the folds)
    incidents: int
    with_evidence: int
    alert_parse_named: Rate  # the alert names the workflow: parser found it + namespace
    alert_parse_unnamed: Rate  # it does not: parser returned none (no guess) + namespace
    failed_step: Rate
    failed_step_with_logs: Rate
    hit3: dict[str, Rate]  # mode -> same root-cause pattern in the top 3
    hit3_category: dict[str, Rate]  # mode -> same category in the top 3
    mrr: dict[str, float | None]  # mode -> mean reciprocal rank of the first same-pattern hit
    routed: dict[str, int]
    one_shot_all: Rate  # one-shot diagnosis on every known incident with evidence
    per_path: dict[str, Rate]  # route -> accuracy of the routed answer
    system: Rate  # what the copilot answers (routed path), known incidents with evidence
    unseen: int  # leave-pattern-out incidents with evidence
    unseen_novel: Rate  # ...that the router sent to the novel path at the threshold
    unseen_system: Rate  # ...whose routed answer had the right category
    degraded: int
    calibration: list[CalibrationPoint]
    recommendation: Recommendation
    calibration_source: str
    llm_calls: int


def score_offline(
    cases: list[OfflineCase],
    incidents: int,
    points: list[CalibrationPoint],
    rec: Recommendation,
    llm: bool,
) -> OfflineScores:
    known = [c for c in cases if c.kind == "known"]
    ev = [c for c in known if c.evidence]
    unseen = [c for c in cases if c.kind == "unseen" and c.evidence]
    routed: dict[str, int] = {}
    for c in known:
        routed[c.route] = routed.get(c.route, 0) + 1

    def right(c: OfflineCase) -> bool:
        d = c.routed_diagnosis
        return d is not None and d.category == c.category

    per_path: dict[str, Rate] = {}
    if llm:
        for path in ("one_shot", "novel"):
            per_path[path] = rate(
                right(c) for c in ev if c.route == path and c.routed_diagnosis is not None
            )
    diags = [d for c in cases for d in (c.one_shot, c.novel) if d is not None]
    return OfflineScores(
        holdout=len(known),
        incidents=incidents,
        with_evidence=len(ev),
        alert_parse_named=rate(c.parse_ok for c in known if c.workflow_in_text),
        alert_parse_unnamed=rate(c.parse_ok for c in known if not c.workflow_in_text),
        failed_step=rate(c.step_ok for c in known),
        failed_step_with_logs=rate(c.step_ok for c in known if c.has_logs),
        hit3={m: rate(c.scenario in c.hits[m] for c in ev) for m in MODES},
        hit3_category={m: rate(c.category in c.hit_categories[m] for c in ev) for m in MODES},
        mrr={
            m: (sum(reciprocal_rank(c.hits[m], c.scenario) for c in ev) / len(ev)) if ev else None
            for m in MODES
        },
        routed=routed,
        one_shot_all=rate(c.one_shot.category == c.category for c in ev if c.one_shot is not None),
        per_path=per_path,
        system=rate(right(c) for c in ev) if llm else Rate(hits=0, n=0),
        unseen=len(unseen),
        unseen_novel=rate(c.route == "novel" for c in unseen),
        unseen_system=rate(right(c) for c in unseen) if llm else Rate(hits=0, n=0),
        degraded=sum(1 for d in diags if d.degraded),
        calibration=points,
        recommendation=rec,
        calibration_source="one-shot diagnoses (LLM)"
        if llm
        else "top retrieved incident's category (no LLM: a proxy)",
        llm_calls=sum(d.llm_calls for d in diags),
    )


def _num(v: float | None, unit: str = "") -> str:
    return "n/a" if v is None else f"{v:g}{unit}"


def _row(w: Any, label: str, value: str) -> None:
    w(f"| {label} | {value} |")


def _live_section(w: Any, title: str, note: str, live: LiveScores) -> None:
    w(f"## {title}")
    w("")
    scen = ", ".join(f"{k} {v}" for k, v in live.by_scenario.items())
    w(
        f"{live.cases} injected failures that reached a diagnosis, from {live.first_run} to "
        f"{live.last_run} ({scen}). {note}"
    )
    w("")
    w("| Metric | Result |")
    w("|---|---|")
    w(f"| Alert-parse accuracy | {live.alert_parse.text()} |")
    w(f"| Failed-step accuracy | {live.failed_step.text()} |")
    w(f"| Category accuracy, all runs | {live.category.text()} |")
    w(f"| Category accuracy, runs where the model answered | {live.category_answered.text()} |")
    w(f"| Runs degraded (no model answer) | {live.degraded.text()} |")
    for p in live.per_path:
        w(
            f"| Category accuracy, {p.path} path | {p.accuracy.text()}; answered only "
            f"{p.accuracy_answered.text()} |"
        )
    w(f"| Deploy-correlation precision (scenario 7) | {live.deploy_precision.text()} |")
    w(f"| Deploy-correlation recall (scenario 7) | {live.deploy_recall.text()} |")
    w(
        f"| PR precision (code defect, failing step's file) | {live.pr_precision.text()}; "
        f"{live.pr_runs} runs had the publish step |"
    )
    w(
        f"| LLM calls per run | median {_num(live.llm_calls_median)}, "
        f"p95 {_num(live.llm_calls_p95)} |"
    )
    for path, v in live.llm_calls_by_path.items():
        w(f"| LLM calls per run, {path} path (median) | {_num(v)} |")
    w("")
    w("#### Latency per triage step (seconds)")
    w("")
    w(
        "Time from the previous step's output to this step's (from the alert, for parse-inc); "
        "includes pod start-up."
    )
    w("")
    w("| Step | Median | p95 | Runs |")
    w("|---|---|---|---|")
    for step, v in live.latency_s.items():
        w(f"| {step} | {_num(v['median'])} | {_num(v['p95'])} | {int(v['n'] or 0)} |")
    w("")
    w("#### Category confusion (expected → predicted)")
    w("")
    w("| Expected | Predicted |")
    w("|---|---|")
    for exp, row in sorted(live.confusion.items()):
        cells = ", ".join(f"{k} {n}" for k, n in sorted(row.items(), key=lambda kv: -kv[1]))
        w(f"| {exp} | {cells} |")
    w("")


def render(
    meta: dict[str, Any],
    off: OfflineScores | None,
    live: LiveScores | None,
    recent: LiveScores | None = None,
    since: str | None = None,
) -> str:
    out: list[str] = []
    w = out.append
    w(f"# Evaluation report, {meta['date']}")
    w("")
    w(
        "Produced by `make eval` (`python -m eval.run_eval`). Every number below was measured "
        "by the harness in `eval/`; the method is described at the end."
    )
    w("")
    w("| Setting | Value |")
    w("|---|---|")
    keys = ("commit", "llm", "model", "embedding_model", "threshold", "top_k", "seed", "folds")
    for key in keys:
        if key in meta:
            w(f"| {key.replace('_', ' ')} | `{meta[key]}` |")
    w("")

    if off is not None:
        w("## Offline replay: held-out history")
        w("")
        w(
            f"5-fold cross-validation over {off.incidents} history incidents: each fold holds "
            "a stratified 20% out of the index and is replayed against the other 80%, so "
            f"{off.holdout} incidents were each tested once. {off.with_evidence} of them have "
            "logs the collector can read (the others are older than the log retention, or "
            "never produced a log); retrieval, routing and diagnosis are scored on those."
        )
        w("")
        w("| Metric | Result |")
        w("|---|---|")
        _row(w, "Alert parse, alert names the workflow", off.alert_parse_named.text())
        _row(
            w, "Alert parse, alert does not name it (no guess made)", off.alert_parse_unnamed.text()
        )
        _row(w, "Failed-step accuracy, all held-out", off.failed_step.text())
        _row(w, "Failed-step accuracy, incidents with logs", off.failed_step_with_logs.text())
        for m in MODES:
            mrr = off.mrr[m]
            _row(
                w,
                f"hit@3 {m}: same root-cause pattern in the top 3",
                f"{off.hit3[m].text()}; MRR {_num(None if mrr is None else round(mrr, 3))}",
            )
        for m in MODES:
            _row(w, f"hit@3 {m}: same category in the top 3", off.hit3_category[m].text())
        routes = ", ".join(f"{k} {v}" for k, v in sorted(off.routed.items()))
        _row(w, f"Routing at threshold {meta.get('threshold')} (all held-out)", routes)
        if off.per_path:
            _row(w, "One-shot category accuracy, every incident with logs", off.one_shot_all.text())
            for path, r in off.per_path.items():
                _row(w, f"Category accuracy, routed {path}", r.text())
            _row(
                w,
                "Category accuracy of the routed answer (the copilot's output)",
                off.system.text(),
            )
        w("")
        w("### Failures the knowledge base has never seen")
        w("")
        w(
            "Each root-cause pattern in turn is left out of the index entirely and its incidents "
            "are replayed: these stand for new kinds of failure. The router should send them "
            "to the novel path."
        )
        w("")
        w("| Metric | Result |")
        w("|---|---|")
        _row(
            w,
            f"Sent to the novel path at threshold {meta.get('threshold')}",
            off.unseen_novel.text(),
        )
        if off.per_path:
            _row(w, "Category accuracy of the routed answer", off.unseen_system.text())
            _row(w, "Diagnoses degraded (no model answer), all offline runs", str(off.degraded))
            _row(w, "LLM calls, all offline runs (cache hits included)", str(off.llm_calls))
        w("")
        w("### Router calibration")
        w("")
        w(
            "One-shot rate and one-shot category accuracy at each threshold, over the known and "
            f"the never-seen incidents together. Accuracy source: {off.calibration_source}. "
            "The deploy and OOM rules apply at every threshold, as in the router."
        )
        w("")
        w("| Threshold | One-shot rate | One-shot accuracy |")
        w("|---|---|---|")
        for p in off.calibration:
            acc = "n/a" if p.accuracy is None else f"{p.accuracy:.0%} ({p.correct}/{p.one_shot})"
            w(f"| {p.threshold:.2f} | {p.one_shot_rate:.0%} ({p.one_shot}/{p.total}) | {acc} |")
        w("")
        rec = off.recommendation
        w(
            f"**Recommended threshold: {rec.threshold:.2f}.** {rec.reason}."
            if rec.threshold is not None
            else f"**No threshold recommended.** {rec.reason}."
        )
        w("")

    if recent is not None:
        _live_section(
            w,
            f"Live runs on the current code (since {since})",
            "Real New Relic, ServiceNow and Gemini; the code, prompts and threshold of this "
            "report.",
            recent,
        )
    if live is not None:
        _live_section(
            w,
            "Live runs: every injected failure on the cluster",
            "These span every phase since the investigation existed, so earlier runs used "
            "earlier code, prompts, threshold and knowledge base.",
            live,
        )
    w("## Method")
    w("")
    w(
        "* **Offline.** The synthetic history goes through the knowledge-base parser (weekly "
        "PDF) and enricher, then 5-fold cross-validation: each seeded, stratified fold (20%) "
        "is held out in turn and the index is built from the other folds. Each held-out "
        "incident is replayed through the alert parser, the evidence collector (archived "
        "logs, Argo API treated as expired), retrieval, the router and the diagnosis paths. "
        "hit@3 counts a held-out incident as a hit when one of the top three retrieved "
        "incidents has the same root-cause pattern (or category). The novel path runs the "
        "ReAct agent over in-process MCP servers; HolmesGPT runs only in the cluster. For the"
        " never-seen set, each root-cause pattern in turn is removed from the index and its "
        "incidents replayed."
    )
    w(
        "* **Live.** Each entry of `data/runs/injected.jsonl` is joined with the first triage "
        "run of an alert on the same pipeline within an hour of the injection. Resubmitted runs "
        "are not counted twice. Expected step and category come from the scenario catalogue, "
        "which only the harness reads."
    )
    w(
        "* **Calibration.** For each threshold the router's rules are applied to the recorded "
        "similarity and step match of every known and never-seen incident with logs; the "
        "one-shot accuracy at that threshold is the share of one-shot-routed incidents whose "
        "one-shot diagnosis got the category right. Eligible thresholds meet the accuracy "
        "target there and at every higher threshold, with a minimum number of one-shot "
        "cases; the recommendation is the eligible threshold with the highest one-shot rate, "
        "and the highest such threshold when several tie."
    )
    w("")
    return "\n".join(out)
