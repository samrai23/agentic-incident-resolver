"""Run the aiops incident pipeline locally, in-process (the v3 `aiops_pipeline.py`).

The same steps the WorkflowTemplate runs as separate pods, chained through the same typed
JSON artifacts, written to `data/runs/<run_id>/`:

    parse-inc      -> incident.json
    fetch-context  -> workflow_failure.json
    rag-retrieve   -> retrieval.json
    score-route    -> route.json         (picks one_shot or novel)
    gemini-rca     -> rca.json           (one_shot)   | holmes-rca -> rca.json (novel)
    merge-fanout   -> actions.json

Talks to whatever `.env` points at (the kind cluster's Argo on :2746 and S3 on :8333 for
local runs). Examples:

    python -m pipeline.aiops_pipeline --payload tests/fixtures/sample_inc_payload.json
    python -m pipeline.aiops_pipeline --payload '{"issueId": "...", "title": "..."}' \\
        --until fetch-context --no-servicenow
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path

from pipeline.logging_setup import configure_logging
from pipeline.steps import (
    step0_parse_inc,
    step1_fetch_context,
    step2_rag_retrieve,
    step3_score_route,
    step4a_gemini,
    step4b_holmes,
    step5_merge_fanout,
)

log = logging.getLogger("pipeline.aiops_pipeline")

ROOT = Path(__file__).resolve().parents[1]
STEPS = ("parse-inc", "fetch-context", "rag-retrieve", "score-route", "investigate", "merge-fanout")
ARTIFACTS = {
    "parse-inc": "incident.json",
    "fetch-context": "workflow_failure.json",
    "rag-retrieve": "retrieval.json",
    "score-route": "route.json",
    "investigate": "rca.json",
    "merge-fanout": "actions.json",
}


def _payload_text(value: str) -> str:
    """A JSON string, or the path of a file holding one."""
    path = Path(value)
    if not value.lstrip().startswith("{") and path.is_file():
        return path.read_text(encoding="utf-8")
    return value


def _default_run_id(payload: str) -> str:
    try:
        issue = str(json.loads(payload).get("issueId") or "")
    except (ValueError, AttributeError):
        issue = ""
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
    return f"aiops-pipeline-local-{(issue[:8] or 'manual').lower()}-{stamp}"


def run(
    payload: str,
    *,
    run_id: str | None = None,
    out_dir: Path | None = None,
    until: str = STEPS[-1],
    no_servicenow: bool = False,
) -> dict[str, Path]:
    """Run the steps up to `until`; returns {step: artifact path}. Raises on a failed step."""
    if until not in STEPS:
        raise ValueError(f"unknown step {until!r}; one of {STEPS}")
    run_id = run_id or _default_run_id(payload)
    out = out_dir or ROOT / "data" / "runs" / run_id
    paths = {s: out / ARTIFACTS[s] for s in STEPS}
    rid = ["--run-id", run_id]

    path_file = out / "route.path"

    def investigate_main(argv: list[str]) -> int:
        """The branch Argo takes with `when`: one-shot or novel, from step 3's output."""
        chosen = path_file.read_text(encoding="utf-8").strip()
        step = step4a_gemini if chosen == "one_shot" else step4b_holmes
        log.info("investigation path", extra={"path": chosen, "step": step.__name__})
        return step.main(argv)

    calls: list[tuple[str, Callable[[list[str]], int], list[str]]] = [
        (
            "parse-inc",
            step0_parse_inc.main,
            [*rid, "--payload", payload, "--out", str(paths["parse-inc"])]
            + (["--no-servicenow"] if no_servicenow else []),
        ),
        (
            "fetch-context",
            step1_fetch_context.main,
            [*rid, "--incident", str(paths["parse-inc"]), "--out", str(paths["fetch-context"])],
        ),
        (
            "rag-retrieve",
            step2_rag_retrieve.main,
            [*rid, "--context", str(paths["fetch-context"]), "--out", str(paths["rag-retrieve"])],
        ),
        (
            "score-route",
            step3_score_route.main,
            [
                *rid,
                "--retrieval",
                str(paths["rag-retrieve"]),
                "--out",
                str(paths["score-route"]),
                "--path-out",
                str(path_file),
            ],
        ),
        (
            "investigate",
            investigate_main,
            [*rid, "--route", str(paths["score-route"]), "--out", str(paths["investigate"])],
        ),
        (
            "merge-fanout",
            step5_merge_fanout.main,
            [
                *rid,
                "--rca",
                str(paths["investigate"]),
                "--route",
                str(paths["score-route"]),
                "--out",
                str(paths["merge-fanout"]),
            ],
        ),
    ]
    done: dict[str, Path] = {}
    for name, main, argv in calls:
        code = main(argv)
        if code != 0:
            raise RuntimeError(f"step {name} exited {code}")
        done[name] = paths[name]
        if name == until:
            break
    return done


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--payload", required=True, help="webhook JSON, or a file holding it")
    ap.add_argument("--run-id", default=None)
    ap.add_argument("--out-dir", type=Path, default=None, help="default data/runs/<run_id>")
    ap.add_argument("--until", choices=STEPS, default=STEPS[-1], help="stop after this step")
    ap.add_argument("--no-servicenow", action="store_true", help="skip the INC lookup")
    args = ap.parse_args(argv)
    configure_logging("INFO", service="aiops-pipeline-local")
    try:
        done = run(
            _payload_text(args.payload),
            run_id=args.run_id,
            out_dir=args.out_dir,
            until=args.until,
            no_servicenow=args.no_servicenow,
        )
    except RuntimeError as exc:
        log.error("local run failed", extra={"error": str(exc)})
        return 1
    log.info("local run complete", extra={"artifacts": {k: str(v) for k, v in done.items()}})
    return 0


if __name__ == "__main__":
    sys.exit(main())
