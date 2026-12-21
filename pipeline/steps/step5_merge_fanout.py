"""Step 5: merge and fan out (archive, ticket, draft PR, ServiceNow writeback, notify).

Input : rca.json (`InvestigateOutput`) and route.json (`ScoreRouteOutput`: the evidence).
Output: actions.json (`MergeFanoutOutput`). Exit 1 only when the archive can't be
written: without it a retry could not tell what was already done.
"""

from __future__ import annotations

import logging
import sys

from pipeline.logging_setup import bind_run_id, configure_logging
from pipeline.models import InvestigateOutput, ScoreRouteOutput
from pipeline.publish.factory import publisher_from_settings
from pipeline.settings import get_settings
from pipeline.steps._io import base_parser, read_model, write_model

log = logging.getLogger("pipeline.steps.step5_merge_fanout")


def main(argv: list[str] | None = None) -> int:
    parser = base_parser(__doc__.splitlines()[0])
    parser.add_argument("--rca", required=True)
    parser.add_argument("--route", required=True)
    args = parser.parse_args(argv)
    settings = get_settings()
    configure_logging(settings.log_level, service="step5-merge-fanout")

    investigated = read_model(args.rca, InvestigateOutput)
    failure = read_model(args.route, ScoreRouteOutput).retrieval.failure
    run_id = args.run_id or investigated.run_id
    with bind_run_id(run_id):
        investigated = investigated.model_copy(update={"run_id": run_id})
        try:
            with publisher_from_settings(settings) as (publisher, problems):
                out = publisher.publish(investigated, failure)
        except Exception as exc:
            log.error("cannot archive the investigation", extra={"error": str(exc)[:500]})
            return 1
        for action, reason in problems.items():
            if action not in out.actions.errors and not out.actions.skipped.get(action):
                out.actions.skipped[action] = reason
            out.notes.append(f"{action}: {reason}")
        write_model(args.out, out)
        a = out.actions
        log.info(
            "fanned out",
            extra={
                "inc_id": investigated.incident.inc_id,
                "archive": a.archive_uri,
                "ticket": a.ticket_url,
                "pr": a.pr_url,
                "servicenow_updated": a.servicenow_updated,
                "notification": a.notification,
                "skipped": a.skipped,
                "errors": a.errors,
            },
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
