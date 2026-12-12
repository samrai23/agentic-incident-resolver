"""Triage step 2: investigate. Phase 2 stub.

Input : evidence.json (`CollectOutput`).
Output: diagnosis.json (`InvestigateOutput`, `diagnosis=None` until phase 5).

Because it only reads evidence.json, this step can be retried (or re-run later with a
better model) without collecting again.
"""

from __future__ import annotations

import logging
import os
import sys

from incident_copilot.logging_setup import bind_run_id, configure_logging
from incident_copilot.models import CollectOutput, InvestigateOutput
from incident_copilot.steps._io import base_parser, read_model, write_model

log = logging.getLogger("incident_copilot.steps.investigate")


def main(argv: list[str] | None = None) -> int:
    parser = base_parser(__doc__.splitlines()[0])
    parser.add_argument("--evidence", required=True)
    args = parser.parse_args(argv)
    configure_logging(os.environ.get("LOG_LEVEL", "INFO"), service="triage-investigate")

    collected = read_model(args.evidence, CollectOutput)
    run_id = args.run_id or collected.run_id
    with bind_run_id(run_id):
        output = InvestigateOutput(
            run_id=run_id,
            incident=collected.incident,
            notes=["phase 2 stub: investigation (retrieval + LLM paths) arrives in phase 5"],
        )
        write_model(args.out, output)
        log.info(
            "investigated",
            extra={"issue_id": collected.incident.source_issue_id, "out": args.out},
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
