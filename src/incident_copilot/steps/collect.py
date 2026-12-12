"""Triage step 1: collect. Phase 2 stub.

Input : the issue webhook payload (workflow parameter `issue_payload`, env ISSUE_PAYLOAD).
Output: evidence.json (`CollectOutput`).

Phase 2 proves the trigger end to end: it validates the payload, builds the
`IncidentContext` from what the alert states directly, and passes it on. Alert parsing,
evidence collection and data-quality probes arrive in phase 3.
"""

from __future__ import annotations

import logging
import os
import sys

from pydantic import ValidationError

from incident_copilot.logging_setup import bind_run_id, configure_logging
from incident_copilot.models import CollectOutput, IncidentContext, IssueWebhookPayload
from incident_copilot.steps._io import base_parser, write_model

log = logging.getLogger("incident_copilot.steps.collect")


def incident_from_payload(
    payload: IssueWebhookPayload, run_id: str, source: str
) -> IncidentContext:
    return IncidentContext(
        run_id=run_id,
        source=source,  # type: ignore[arg-type]
        source_issue_id=payload.issue_id,
        inc_number=payload.inc_number,
        title=payload.title,
        description=payload.description,
        workflow_name=None,  # phase 3: alert parser
        namespace=None,
        client=None,
        team=None,
        pipeline=None,
        created_at=payload.created_dt,
    )


def main(argv: list[str] | None = None) -> int:
    parser = base_parser(__doc__.splitlines()[0])
    parser.add_argument("--payload", default=os.environ.get("ISSUE_PAYLOAD", ""))
    args = parser.parse_args(argv)
    configure_logging(os.environ.get("LOG_LEVEL", "INFO"), service="triage-collect")

    with bind_run_id(args.run_id or None):
        try:
            payload = IssueWebhookPayload.parse_param(args.payload)
        except (ValueError, ValidationError) as exc:
            # A malformed payload will never succeed on retry: fail fast and say why.
            log.error("invalid issue payload", extra={"error": str(exc)[:500]})
            return 2
        source = "newrelic" if os.environ.get("NEW_RELIC_MODE") == "real" else "newrelic_mock"
        incident = incident_from_payload(payload, args.run_id, source)
        output = CollectOutput(
            run_id=args.run_id,
            incident=incident,
            payload=payload,
            notes=["phase 2 stub: evidence collection arrives in phase 3"],
        )
        write_model(args.out, output)
        log.info(
            "collected",
            extra={
                "issue_id": payload.issue_id,
                "inc_number": payload.inc_number,
                "title": payload.title,
                "out": args.out,
            },
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
