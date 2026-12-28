"""Run the evaluation and write `reports/eval_<date>.md` + `.json` (BUILD_SPEC section 15).

    python -m eval.run_eval                 # offline replay (real LLM, cached) + live runs
    python -m eval.run_eval --dry-run       # print the LLM-call estimate and stop
    python -m eval.run_eval --llm none      # retrieval, routing and calibration proxy only
    python -m eval.run_eval --limit 5 --no-novel --skip-live

Free-tier friendly: the LLM gateway's budget guard paces requests (LLM_RPM) and the disk
cache makes a rerun free; `--dry-run` prints the upper bound on calls before any is made.
"""

from __future__ import annotations

import argparse
import json
import logging
import subprocess
import sys
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

from eval.build_golden_set import (
    HISTORY_DIR,
    INJECTED,
    OUT_DIR,
    LiveGolden,
    OfflineGolden,
    build_live,
    build_offline,
    read_jsonl,
)
from eval.metrics import recommend, sweep, thresholds
from eval.replay import Replay
from eval.report import OfflineScores, render, score_offline
from eval.score_live import LiveScores, score

log = logging.getLogger("eval.run")
ROOT = Path(__file__).resolve().parents[1]
TARGET_ACCURACY = 0.9  # one-shot answers must be at least this accurate
MIN_ONE_SHOT = 3  # ...over at least this many one-shot cases


def commit() -> str:
    r = subprocess.run(
        ["git", "-C", str(ROOT), "rev-parse", "--short", "HEAD"],
        capture_output=True,
        text=True,
        check=False,
    )
    return r.stdout.strip() or "unknown"


def parse_args(argv: list[str] | None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--llm", choices=["real", "none"], default="real")
    ap.add_argument("--limit", type=int, default=None, help="at most N incidents per fold")
    ap.add_argument("--no-novel", action="store_true", help="skip the ReAct path offline")
    ap.add_argument("--skip-offline", action="store_true")
    ap.add_argument("--skip-live", action="store_true")
    ap.add_argument("--refresh-golden", action="store_true", help="rebuild both golden sets")
    ap.add_argument("--dry-run", action="store_true", help="print the LLM-call estimate only")
    ap.add_argument("--threshold", type=float, default=None, help="default: ROUTER_THRESHOLD")
    ap.add_argument("--history", type=Path, default=HISTORY_DIR)
    ap.add_argument("--golden", type=Path, default=OUT_DIR)
    ap.add_argument("--out", type=Path, default=ROOT / "reports")
    ap.add_argument("--date", default=date.today().isoformat())
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--folds", type=int, default=5)
    ap.add_argument(
        "--live-since",
        default=None,
        help="ISO time: also score the live runs opened since then on their own",
    )
    return ap.parse_args(argv)


def run(a: argparse.Namespace, *, embedder: Any = None, gateway: Any = None) -> dict[str, Any]:
    """The evaluation; `embedder` and `gateway` can be injected (tests)."""
    from pipeline.code.host import LocalGitCodeHost
    from pipeline.knowledge.embedder import FastEmbedder
    from pipeline.llm.gateway import gateway_from_settings
    from pipeline.settings import load_settings

    s = load_settings()
    threshold = a.threshold if a.threshold is not None else s.router_threshold
    offline_file = a.golden / "golden_offline.jsonl"
    live_file = a.golden / "golden_live.jsonl"
    if a.refresh_golden or not offline_file.is_file():
        build_offline(a.history, a.golden, a.folds, a.seed)
    if not a.skip_live and (a.refresh_golden or not live_file.is_file()):
        build_live(a.golden, INJECTED, 60)

    meta: dict[str, Any] = {
        "date": a.date,
        "commit": commit(),
        "llm": a.llm,
        "model": s.llm_model if a.llm == "real" else "none",
        "embedding_model": getattr(embedder, "model_name", s.embedding_model),
        "threshold": threshold,
        "top_k": s.top_k,
        "seed": a.seed,
        "folds": a.folds,
    }
    off: OfflineScores | None = None
    if not a.skip_offline:
        golden: list[OfflineGolden] = read_jsonl(offline_file, OfflineGolden)
        repo = ROOT / s.code_repo_path
        host = LocalGitCodeHost(repo) if (repo / ".git").exists() else None
        replay = Replay(
            golden,
            a.history,
            embedder or FastEmbedder.from_settings(s),
            threshold=threshold,
            top_k=s.top_k,
            code_host=host,
            work_dir=a.golden / "work",
            window_days=s.date_window_days,
            max_tool_calls=s.react_max_tool_calls,
        )
        novel = not a.no_novel
        if a.dry_run:
            est = replay.llm_estimate(a.limit, novel, s.novel_max_llm_calls)
            log.info("dry run: LLM call estimate", extra=est)
            return {"dry_run": est}
        if a.llm == "real" and gateway is None:
            gateway = gateway_from_settings(s.model_copy(update={"llm_cache_enabled": True}))
        cases = replay.run_all(
            gateway if a.llm == "real" else None,
            limit=a.limit,
            novel=novel,
            max_llm_calls=s.novel_max_llm_calls,
            progress=lambda m: log.info("replayed", extra={"case": m}),
        )
        points = sweep([c.calibration for c in cases if c.evidence], thresholds())
        rec = recommend(points, TARGET_ACCURACY, MIN_ONE_SHOT)
        off = score_offline(cases, len(replay.enriched), points, rec, llm=a.llm == "real")
        (a.golden / "offline_cases.jsonl").write_text(
            "".join(c.model_dump_json() + "\n" for c in cases), encoding="utf-8", newline="\n"
        )
    elif a.dry_run:
        return {"dry_run": {"upper_bound_calls": 0}}

    live: LiveScores | None = None
    recent: LiveScores | None = None
    if not a.skip_live:
        cases: list[LiveGolden] = read_jsonl(live_file, LiveGolden)
        live = score(cases)
        if a.live_since:
            since = datetime.fromisoformat(a.live_since.replace("Z", "+00:00"))
            if since.tzinfo is None:
                since = since.replace(tzinfo=timezone.utc)
            fresh = [c for c in cases if c.opened_at >= since]
            recent = score(fresh) if fresh else None

    a.out.mkdir(parents=True, exist_ok=True)
    md = a.out / f"eval_{a.date}.md"
    md.write_text(render(meta, off, live, recent, a.live_since), encoding="utf-8", newline="\n")
    data = {
        "meta": meta,
        "offline": json.loads(off.model_dump_json()) if off else None,
        "live": json.loads(live.model_dump_json()) if live else None,
        "live_since": a.live_since,
        "live_recent": json.loads(recent.model_dump_json()) if recent else None,
    }
    (a.out / f"eval_{a.date}.json").write_text(
        json.dumps(data, indent=1) + "\n", encoding="utf-8", newline="\n"
    )
    log.info("report written", extra={"report": str(md)})
    return data


def main(argv: list[str] | None = None) -> int:
    from pipeline.logging_setup import configure_logging

    configure_logging(service="eval")
    a = parse_args(argv)
    result = run(a)
    if "dry_run" in result:
        est = result["dry_run"]
        sys.stdout.write(
            "LLM-call estimate (upper bound, before cache hits): "
            + ", ".join(f"{k}={v}" for k, v in est.items())
            + "\n"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
