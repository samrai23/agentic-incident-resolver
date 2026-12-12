"""Step 0: parse the INC from the New Relic webhook payload.

Input : the issue webhook body (workflow parameter `webhook-payload`, env WEBHOOK_PAYLOAD).
Output: incident.json (`ParseIncOutput`).
"""

from __future__ import annotations

import logging
import os
import sys

from pydantic import ValidationError

from pipeline.logging_setup import bind_run_id, configure_logging
from pipeline.models import IncidentContext, IssueWebhookPayload, ParseIncOutput
from pipeline.steps._io import base_parser, write_model

log = logging.getLogger("pipeline.steps.step0_parse_inc")


def parse_inc_from_webhook(
    payload: IssueWebhookPayload, run_id: str, source: str
) -> IncidentContext:
    return IncidentContext(
        run_id=run_id,
        source=source,  # type: ignore[arg-type]
        nr_issue_id=payload.issue_id,
        nr_alert_id=payload.alert_policy_id,
        inc_id=payload.incident_id,
        short_desc=payload.title,
        description=payload.description,
        workflow_run=None,
        namespace=None,
        client=None,
        team=None,
        pipeline=None,
        opened_at=payload.created_dt,
    )


def main(argv: list[str] | None = None) -> int:
    parser = base_parser(__doc__.splitlines()[0])
    parser.add_argument("--payload", default=os.environ.get("WEBHOOK_PAYLOAD", ""))
    args = parser.parse_args(argv)
    configure_logging(os.environ.get("LOG_LEVEL", "INFO"), service="step0-parse-inc")

    with bind_run_id(args.run_id or None):
        try:
            payload = IssueWebhookPayload.parse_param(args.payload)
        except (ValueError, ValidationError) as exc:
            # A malformed payload will never succeed on retry: fail fast and say why.
            log.error("invalid webhook payload", extra={"error": str(exc)[:500]})
            return 2
        source = "newrelic" if os.environ.get("NEW_RELIC_MODE") == "real" else "newrelic_mock"
        incident = parse_inc_from_webhook(payload, args.run_id, source)
        write_model(
            args.out, ParseIncOutput(run_id=args.run_id, incident=incident, payload=payload)
        )
        log.info(
            "parsed",
            extra={"issue_id": payload.issue_id, "inc_id": incident.inc_id, "out": args.out},
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
