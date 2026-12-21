"""Step 0: parse the INC from the New Relic webhook payload.

Input : the issue webhook body (workflow parameter `webhook-payload`, env WEBHOOK_PAYLOAD).
Output: incident.json (`ParseIncOutput`): the `IncidentContext` with workflow, namespace,
        client, team and pipeline read from the alert, and the ServiceNow INC resolved.
"""

from __future__ import annotations

import logging
import os
import sys

from pydantic import ValidationError

from pipeline.catalog import get_catalog
from pipeline.clients.servicenow import HttpServiceNowClient
from pipeline.evidence.incident import build_incident, resolve_inc
from pipeline.logging_setup import bind_run_id, configure_logging
from pipeline.models import IssueWebhookPayload, ParseIncOutput
from pipeline.settings import get_settings
from pipeline.steps._io import base_parser, write_model
from pipeline.triage_submission import MANUAL_PREFIX

log = logging.getLogger("pipeline.steps.step0_parse_inc")


def main(argv: list[str] | None = None) -> int:
    parser = base_parser(__doc__.splitlines()[0])
    parser.add_argument("--payload", default=os.environ.get("WEBHOOK_PAYLOAD", ""))
    parser.add_argument(
        "--no-servicenow", action="store_true", help="skip the INC lookup (offline runs)"
    )
    args = parser.parse_args(argv)
    settings = get_settings()
    configure_logging(settings.log_level, service="step0-parse-inc")

    with bind_run_id(args.run_id or None):
        try:
            payload = IssueWebhookPayload.parse_param(args.payload)
        except (ValueError, ValidationError) as exc:
            # A malformed payload will never succeed on retry: fail fast and say why.
            log.error("invalid webhook payload", extra={"error": str(exc)[:500]})
            return 2
        source = "newrelic" if settings.new_relic_mode == "real" else "newrelic_mock"
        if payload.issue_id.startswith(MANUAL_PREFIX):  # POST /triage on the copilot API
            source = "manual"
        incident = build_incident(payload, args.run_id, source, get_catalog())
        notes = []
        if args.no_servicenow or settings.missing("servicenow"):
            how = "skipped: " + (
                "--no-servicenow" if args.no_servicenow else "ServiceNow not configured"
            )
        else:
            with HttpServiceNowClient.from_settings(settings) as sn:
                incident, how = resolve_inc(
                    sn,
                    incident,
                    create_missing=settings.create_missing_inc,
                    attempts=settings.inc_lookup_attempts,
                    delay_s=settings.inc_lookup_delay_s,
                )
        notes.append(f"INC resolution: {how}")
        write_model(
            args.out,
            ParseIncOutput(run_id=args.run_id, incident=incident, payload=payload, notes=notes),
        )
        log.info(
            "parsed",
            extra={
                "issue_id": payload.issue_id,
                "inc_id": incident.inc_id,
                "inc_resolution": how,
                "workflow_run": incident.workflow_run,
                "namespace": incident.namespace,
                "out": args.out,
            },
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
