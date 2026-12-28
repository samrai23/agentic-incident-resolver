"""Build the two golden sets (BUILD_SPEC section 15).

* **offline**: the synthetic history split into 5 seeded folds, stratified by scenario.
  Each fold holds 20% out of the index while the other 80% is indexed, so every incident
  is tested exactly once (5-fold cross-validation) and every root-cause pattern with two
  or more incidents is both indexed and tested. A pattern with one incident is only ever
  indexed (fold -1). Junk closures are left out: the knowledge base never indexes them,
  so they have no truth to score against.
* **live**: every injection in `data/runs/injected.jsonl`, joined with the triage run it
  caused (artifacts the triage steps archived in S3). Only runs that reached a diagnosis
  count: runs from before the investigation existed (stub steps) have no triage output.

    python -m eval.build_golden_set [--offline] [--live] [--seed 7] [--folds 5]
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import random
import re
import sys
from collections import defaultdict
from collections.abc import Iterable
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

from _lib.catalog import CLIENTS, PIPELINES, SCENARIOS  # noqa: E402, F401  (eval-only truth)

log = logging.getLogger("eval.golden")

HISTORY_DIR = ROOT / "data" / "generated"
INJECTED = ROOT / "data" / "runs" / "injected.jsonl"
OUT_DIR = ROOT / "data" / "eval"
ARTIFACT_BUCKET = "argo-artifacts"
TRIAGE_PREFIX = "argo-wf-artifacts/aiops/"
STEP_FILES = {
    "parse-inc": "incident.json",
    "fetch-context": "workflow_failure.json",
    "rag-retrieve": "retrieval.json",
    "score-route": "route.json",
    "investigate": "rca.json",
    "merge-fanout": "actions.json",
}


# --------------------------------------------------------------------------- offline
class OfflineGolden(BaseModel):
    number: str
    scenario: str
    category: str
    client: str
    namespace: str
    pipeline: str
    workflow: str
    failed_step: str
    failure_kind: str
    has_logs: bool
    fold: int  # held out of the index in this fold; -1: never held out


def read_ground_truth(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


def split_offline(
    rows: Iterable[dict[str, str]], folds: int = 5, seed: int = 7
) -> list[OfflineGolden]:
    """Stratified folds: each scenario's incidents are shuffled and dealt round-robin,
    continuing where the previous scenario stopped so the folds stay the same size."""
    usable = [r for r in rows if r["junk"].lower() != "true"]
    by_scenario: dict[str, list[dict[str, str]]] = defaultdict(list)
    for r in usable:
        by_scenario[r["scenario"]].append(r)
    rng = random.Random(seed)
    fold_of: dict[str, int] = {}
    deal = 0
    for scenario in sorted(by_scenario):
        group = sorted(by_scenario[scenario], key=lambda r: r["number"])
        if len(group) < 2:
            fold_of.update({r["number"]: -1 for r in group})
            continue
        rng.shuffle(group)
        for r in group:
            fold_of[r["number"]] = deal % folds
            deal += 1
    return [
        OfflineGolden(
            number=r["number"],
            scenario=r["scenario"],
            category=r["category"],
            client=r["client"],
            namespace=r["namespace"],
            pipeline=r["pipeline"],
            workflow=r["workflow"],
            failed_step=r["failed_step"],
            failure_kind=r["failure_kind"],
            has_logs=r["has_logs"].lower() == "true",
            fold=fold_of[r["number"]],
        )
        for r in sorted(usable, key=lambda r: r["number"])
    ]


# --------------------------------------------------------------------------- live
class Injection(BaseModel):
    scenario: str
    client: str
    pipeline: str
    injected_at: datetime
    details: dict[str, Any] = Field(default_factory=dict)


class TriageRun(BaseModel):
    """What the triage steps archived for one workflow (stage "real" artifacts only)."""

    workflow: str
    artifacts: dict[str, dict[str, Any]]  # step -> artifact JSON

    def get(self, step: str) -> dict[str, Any] | None:
        return self.artifacts.get(step)

    @property
    def incident(self) -> dict[str, Any] | None:
        for step in ("parse-inc", "investigate", "merge-fanout"):
            if (a := self.get(step)) and a.get("incident"):
                return a["incident"]
        return None

    @property
    def first_produced(self) -> str:
        return min((a.get("produced_at") or "~") for a in self.artifacts.values())


class LiveGolden(BaseModel):
    workflow: str
    nr_issue_id: str
    scenario: str
    client: str
    pipeline: str
    injected_at: datetime
    opened_at: datetime
    expected_step: str
    expected_category: str
    injected_commit: str | None = None
    artifacts: dict[str, dict[str, Any]]


def read_injections(path: Path) -> list[Injection]:
    if not path.is_file():
        return []
    out = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.strip():
            out.append(Injection.model_validate_json(line))
    return out


def _ts(value: str | None) -> datetime | None:
    if not value:
        return None
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


ALERT_TITLE_RE = re.compile(r"\bin pl-([a-z0-9]+)-ns\b")


def pipeline_of(incident: dict[str, Any]) -> str | None:
    """The pipeline the alert is about, read from the alert title by the harness itself,
    so the join never depends on the copilot's own parsing (which is being scored)."""
    m = ALERT_TITLE_RE.search(incident.get("short_desc") or "")
    spec = CLIENTS.get(m.group(1)) if m else None
    return spec.pipeline if spec else None


def join_live(
    runs: Iterable[TriageRun], injections: list[Injection], max_lag: timedelta
) -> tuple[list[LiveGolden], dict[str, int]]:
    """Each run is matched to the latest injection on its pipeline before the alert (within
    `max_lag`). A resubmitted run (same New Relic issue) and a second run for one injection
    are dropped, so every injection is scored at most once, on its first triage."""
    stats = {
        "runs": 0,
        "no_diagnosis": 0,
        "no_incident": 0,
        "unmatched": 0,
        "resubmits": 0,
        "duplicate": 0,
    }
    seen_issue: set[str] = set()
    seen_injection: set[int] = set()
    out: list[LiveGolden] = []
    for run in sorted(runs, key=lambda r: r.first_produced):
        stats["runs"] += 1
        if run.get("investigate") is None:  # triage never reached a diagnosis
            stats["no_diagnosis"] += 1
            continue
        inc = run.incident
        opened = _ts(inc.get("opened_at")) if inc else None
        if inc is None or opened is None:
            stats["no_incident"] += 1
            continue
        issue = inc.get("nr_issue_id") or run.workflow
        if issue in seen_issue:
            stats["resubmits"] += 1
            continue
        pipeline = pipeline_of(inc)
        best: tuple[int, Injection] | None = None
        for i, inj in enumerate(injections):
            if inj.pipeline != pipeline or inj.injected_at > opened:
                continue
            if opened - inj.injected_at > max_lag:
                continue
            if best is None or inj.injected_at > best[1].injected_at:
                best = (i, inj)
        if best is None:
            stats["unmatched"] += 1
            continue
        if best[0] in seen_injection:
            stats["duplicate"] += 1
            continue
        seen_issue.add(issue)
        seen_injection.add(best[0])
        inj = best[1]
        scenario = SCENARIOS[inj.scenario]
        out.append(
            LiveGolden(
                workflow=run.workflow,
                nr_issue_id=issue,
                scenario=inj.scenario,
                client=inj.client,
                pipeline=inj.pipeline,
                injected_at=inj.injected_at,
                opened_at=opened,
                expected_step=scenario.failing_step,
                expected_category=scenario.category,
                injected_commit=(inj.details or {}).get("commit"),
                artifacts=run.artifacts,
            )
        )
    return out, stats


def load_triage_runs(s3: Any, bucket: str = ARTIFACT_BUCKET) -> list[TriageRun]:
    """Read every triage workflow's step artifacts; keep only real (non-stub) ones."""
    by_wf: dict[str, dict[str, str]] = defaultdict(dict)
    wanted = {v: k for k, v in STEP_FILES.items()}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=TRIAGE_PREFIX):
        for obj in page.get("Contents", []):
            parts = obj["Key"].split("/")
            # argo-wf-artifacts/aiops/Y/m/d/<workflow>/<pod>/<file>
            if len(parts) < 8 or parts[-1] not in wanted:
                continue
            by_wf[parts[5]][wanted[parts[-1]]] = obj["Key"]
    runs = []
    for wf, keys in sorted(by_wf.items()):
        arts: dict[str, dict[str, Any]] = {}
        for step, key in keys.items():
            try:
                data = json.loads(s3.get_object(Bucket=bucket, Key=key)["Body"].read())
            except (ValueError, KeyError) as exc:
                log.warning("unreadable artifact", extra={"key": key, "error": str(exc)})
                continue
            if data.get("stage") == "real":
                arts[step] = compact(step, data)
        if arts:
            runs.append(TriageRun(workflow=wf, artifacts=arts))
    return runs


def compact(step: str, data: dict[str, Any]) -> dict[str, Any]:
    """Keep what the metrics need; drop logs and prompts (the golden file stays small)."""
    keep: dict[str, Any] = {k: data.get(k) for k in ("run_id", "produced_at", "notes")}
    if "incident" in data:
        keep["incident"] = data["incident"]
    failure = data.get("failure") or (data.get("retrieval") or {}).get("failure")
    if step == "fetch-context" and failure:
        keep["failure"] = {
            k: failure.get(k)
            for k in ("failed_step", "failure_kind", "source", "error_signature", "recent_deploys")
        }
        keep["failure"]["has_primary"] = failure.get("primary") is not None
    if step == "score-route":
        keep["route"] = data.get("route")
    if step == "investigate":
        keep["route"] = data.get("route")
        rca = dict(data.get("rca") or {})
        rca.pop("raw_llm_output", None)
        if rca.get("code_change"):
            rca["code_change"] = {"path": rca["code_change"].get("path")}
        keep["rca"] = rca
    if step == "merge-fanout":
        keep["actions"] = data.get("actions")
    return keep


# --------------------------------------------------------------------------- files
def write_jsonl(path: Path, items: Iterable[BaseModel]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [i.model_dump_json() for i in items]
    path.write_text("".join(line + "\n" for line in lines), encoding="utf-8", newline="\n")
    return len(lines)


def read_jsonl(path: Path, model: type[BaseModel]) -> list[Any]:
    if not path.is_file():
        return []
    return [
        model.model_validate_json(line)
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


def build_offline(history_dir: Path, out_dir: Path, folds: int, seed: int) -> dict[str, int]:
    rows = split_offline(read_ground_truth(history_dir / "ground_truth.csv"), folds, seed)
    write_jsonl(out_dir / "golden_offline.jsonl", rows)
    sizes = {f"fold{f}": sum(r.fold == f for r in rows) for f in range(folds)}
    return {"incidents": len(rows), "never_held_out": sum(r.fold < 0 for r in rows), **sizes}


def build_live(out_dir: Path, injected: Path, max_lag_min: int) -> dict[str, int]:
    from pipeline.clients.objectstore import make_s3_client
    from pipeline.settings import load_settings

    runs = load_triage_runs(make_s3_client(load_settings()))
    cases, stats = join_live(runs, read_injections(injected), timedelta(minutes=max_lag_min))
    write_jsonl(out_dir / "golden_live.jsonl", cases)
    return {**stats, "cases": len(cases)}


def main(argv: list[str] | None = None) -> int:
    from pipeline.logging_setup import configure_logging

    configure_logging(service="eval")
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--offline", action="store_true", help="only the offline set")
    ap.add_argument("--live", action="store_true", help="only the live set (needs the cluster)")
    ap.add_argument("--history", type=Path, default=HISTORY_DIR)
    ap.add_argument("--injected", type=Path, default=INJECTED)
    ap.add_argument("--out", type=Path, default=OUT_DIR)
    ap.add_argument("--folds", type=int, default=5)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--max-lag-min", type=int, default=60)
    a = ap.parse_args(argv)
    both = not (a.offline or a.live)
    result: dict[str, Any] = {}
    if a.offline or both:
        result["offline"] = build_offline(a.history, a.out, a.folds, a.seed)
    if a.live or both:
        result["live"] = build_live(a.out, a.injected, a.max_lag_min)
    log.info("golden sets written", extra={"out": str(a.out), **result})
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
