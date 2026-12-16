"""Step 4a: one-shot diagnosis (Gemini, one structured call) for a known pattern.

Input : route.json (`ScoreRouteOutput`).
Output: rca.json (`InvestigateOutput`) with `source_path="gemini_high_conf"`, or `none`
        (and `needs_human`) when the LLM budget is spent or the model is unavailable.
"""

from __future__ import annotations

import logging
import sys

from pipeline.catalog import get_catalog
from pipeline.investigation.service import investigate_one_shot
from pipeline.llm.gateway import gateway_from_settings
from pipeline.logging_setup import bind_run_id, configure_logging
from pipeline.models import ScoreRouteOutput
from pipeline.settings import get_settings
from pipeline.steps._io import base_parser, read_model, write_model

log = logging.getLogger("pipeline.steps.step4a_gemini")


def main(argv: list[str] | None = None) -> int:
    parser = base_parser(__doc__.splitlines()[0])
    parser.add_argument("--route", required=True)
    args = parser.parse_args(argv)
    settings = get_settings()
    configure_logging(settings.log_level, service="step4a-gemini")

    routed = read_model(args.route, ScoreRouteOutput)
    run_id = args.run_id or routed.run_id
    with bind_run_id(run_id):
        out = investigate_one_shot(
            routed.model_copy(update={"run_id": run_id}),
            gateway_from_settings(settings),
            get_catalog(),
        )
        write_model(args.out, out)
        rca = out.rca
        log.info(
            "diagnosed",
            extra={
                "source_path": rca.source_path if rca else None,
                "category": rca.category if rca else None,
                "confidence": rca.confidence if rca else None,
                "llm_calls": rca.llm_calls if rca else 0,
                "out": args.out,
            },
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
