"""Triage step 3: publish. Phase 2 stub.

Input : evidence.json and diagnosis.json.
Output: actions.json (`PublishOutput`). Every action is reported as skipped with its
reason, so the artifact already has its final shape.
"""

from __future__ import annotations

import logging
import os
import sys

from incident_copilot.logging_setup import bind_run_id, configure_logging
from incident_copilot.models import ActionResult, CollectOutput, InvestigateOutput, PublishOutput
from incident_copilot.steps._io import base_parser, read_model, write_model

log = logging.getLogger("incident_copilot.steps.publish")

PHASE6 = "phase 2 stub: publishing arrives in phase 6"


def main(argv: list[str] | None = None) -> int:
    parser = base_parser(__doc__.splitlines()[0])
    parser.add_argument("--evidence", required=True)
    parser.add_argument("--diagnosis", required=True)
    args = parser.parse_args(argv)
    configure_logging(os.environ.get("LOG_LEVEL", "INFO"), service="triage-publish")

    collected = read_model(args.evidence, CollectOutput)
    investigated = read_model(args.diagnosis, InvestigateOutput)
    run_id = args.run_id or investigated.run_id
    if collected.run_id != investigated.run_id:
        log.warning(
            "artifacts come from different runs",
            extra={"evidence_run": collected.run_id, "diagnosis_run": investigated.run_id},
        )
    with bind_run_id(run_id):
        actions = ActionResult(
            archive_uri=None,
            notification=None,
            servicenow_updated=False,
            ticket_url=None,
            ticket_system="none",
            pr_url=None,
            skipped={
                "archive": PHASE6,
                "notify": PHASE6,
                "servicenow": PHASE6,
                "ticket": PHASE6,
                "pull_request": PHASE6,
            },
        )
        write_model(
            args.out,
            PublishOutput(run_id=run_id, incident=investigated.incident, actions=actions),
        )
        log.info(
            "published",
            extra={
                "issue_id": investigated.incident.source_issue_id,
                "inc_number": investigated.incident.inc_number,
                "out": args.out,
            },
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
