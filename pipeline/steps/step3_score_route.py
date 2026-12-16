"""Step 3: score and route (one-shot for known patterns, novel otherwise).

Input : retrieval.json (`RetrieveOutput`).
Output: route.json (`ScoreRouteOutput`) and, with --path-out, a one-word file
        (`one_shot` | `novel`) that Argo reads as an output parameter to pick the next
        step, so the branch taken is visible in the Argo UI.
"""

from __future__ import annotations

import logging
import sys
from pathlib import Path

from pipeline.investigation.service import score_and_route
from pipeline.logging_setup import bind_run_id, configure_logging
from pipeline.models import RetrieveOutput
from pipeline.settings import get_settings
from pipeline.steps._io import base_parser, read_model, write_model

log = logging.getLogger("pipeline.steps.step3_score_route")


def main(argv: list[str] | None = None) -> int:
    parser = base_parser(__doc__.splitlines()[0])
    parser.add_argument("--retrieval", required=True)
    parser.add_argument("--path-out", default=None, help="write the chosen path here")
    args = parser.parse_args(argv)
    settings = get_settings()
    configure_logging(settings.log_level, service="step3-score-route")

    retrieval = read_model(args.retrieval, RetrieveOutput)
    run_id = args.run_id or retrieval.run_id
    with bind_run_id(run_id):
        out = score_and_route(
            retrieval.model_copy(update={"run_id": run_id}), settings.router_threshold
        )
        write_model(args.out, out)
        if args.path_out:
            target = Path(args.path_out)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(out.route.path, encoding="utf-8")
        log.info("route written", extra={"path": out.route.path, "out": args.out})
    return 0


if __name__ == "__main__":
    sys.exit(main())
