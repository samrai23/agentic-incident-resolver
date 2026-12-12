"""Steps 2-4 placeholder: investigation (RAG retrieve, score/route, Gemini or HolmesGPT).

Phase 5 replaces this module with step2_rag_retrieve, step3_score_route, step4a_gemini and
step4b_holmes. Until then it passes the incident through with `rca=None` and `stage=stub`.

Input : incident.json (`ParseIncOutput`).
Output: rca.json (`InvestigateOutput`).
"""

from __future__ import annotations

import logging
import os
import sys

from pipeline.logging_setup import bind_run_id, configure_logging
from pipeline.models import InvestigateOutput, ParseIncOutput
from pipeline.steps._io import base_parser, read_model, write_model

log = logging.getLogger("pipeline.steps.investigate")


def main(argv: list[str] | None = None) -> int:
    parser = base_parser(__doc__.splitlines()[0])
    parser.add_argument("--incident", required=True)
    args = parser.parse_args(argv)
    configure_logging(os.environ.get("LOG_LEVEL", "INFO"), service="investigate")

    parsed = read_model(args.incident, ParseIncOutput)
    run_id = args.run_id or parsed.run_id
    with bind_run_id(run_id):
        output = InvestigateOutput(
            run_id=run_id,
            stage="stub",
            incident=parsed.incident,
            notes=["stub: investigation (retrieval + LLM paths) arrives in phase 5"],
        )
        write_model(args.out, output)
        log.info("investigated", extra={"issue_id": parsed.incident.nr_issue_id, "out": args.out})
    return 0


if __name__ == "__main__":
    sys.exit(main())
