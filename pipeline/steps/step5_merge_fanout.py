"""Step 5: merge and fan out (archive, notify, ServiceNow writeback, ticket, draft PR).

Input : rca.json (`InvestigateOutput`).
Output: actions.json (`MergeFanoutOutput`). Until phase 6 every action is reported as
skipped with its reason, so the artifact already has its final shape.
"""

from __future__ import annotations

import logging
import os
import sys

from pipeline.logging_setup import bind_run_id, configure_logging
from pipeline.models import ActionResult, InvestigateOutput, MergeFanoutOutput
from pipeline.steps._io import base_parser, read_model, write_model

log = logging.getLogger("pipeline.steps.step5_merge_fanout")

PHASE6 = "stub: fan-out arrives in phase 6"


def main(argv: list[str] | None = None) -> int:
    parser = base_parser(__doc__.splitlines()[0])
    parser.add_argument("--rca", required=True)
    args = parser.parse_args(argv)
    configure_logging(os.environ.get("LOG_LEVEL", "INFO"), service="step5-merge-fanout")

    investigated = read_model(args.rca, InvestigateOutput)
    run_id = args.run_id or investigated.run_id
    with bind_run_id(run_id):
        actions = ActionResult(
            archive_uri=None,
            notification=None,
            servicenow_updated=False,
            ticket_url=None,
            ticket_system="none",
            pr_url=None,
            skipped={
                k: PHASE6 for k in ("archive", "notify", "servicenow", "ticket", "pull_request")
            },
        )
        write_model(
            args.out,
            MergeFanoutOutput(
                run_id=run_id, stage="stub", incident=investigated.incident, actions=actions
            ),
        )
        log.info(
            "fanned out",
            extra={
                "issue_id": investigated.incident.nr_issue_id,
                "inc_id": investigated.incident.inc_id,
                "out": args.out,
            },
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
