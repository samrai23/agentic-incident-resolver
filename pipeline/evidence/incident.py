"""Step 0 logic: webhook payload -> `IncidentContext`, with the ServiceNow INC resolved.

New Relic raises the INC in ServiceNow (its ServiceNow destination, or the mock's outbox)
with `correlation_id = <issue id>`, and sends the webhook in parallel. The webhook may
carry the INC number (`incidentId`); when it doesn't, the INC is looked up by correlation
id, with a short wait because the two deliveries race. If ServiceNow still has none and
`create_missing` is on, the INC is created here with the same correlation id: idempotent,
so whichever side is second finds the first one's record instead of creating another.

ServiceNow being down never fails the run: the incident continues without an INC number
and the reason is logged (the merge/fan-out step retries the writeback later).
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable

from pipeline.catalog import Catalog
from pipeline.clients._http import UpstreamError
from pipeline.clients.servicenow import ServiceNowClient
from pipeline.evidence.alert_parser import parse_alert
from pipeline.models import IncidentContext, IssueWebhookPayload, SNIncidentCreate

log = logging.getLogger(__name__)


def build_incident(
    payload: IssueWebhookPayload, run_id: str, source: str, catalog: Catalog
) -> IncidentContext:
    parsed = parse_alert(
        payload.title, payload.description, catalog, entity_names=payload.entity_names
    )
    return IncidentContext(
        run_id=run_id,
        source=source,  # type: ignore[arg-type]
        nr_issue_id=payload.issue_id,
        nr_alert_id=payload.alert_policy_id,
        inc_id=payload.incident_id,
        short_desc=payload.title,
        description=payload.description,
        workflow_run=parsed.workflow_run,
        namespace=parsed.namespace,
        client=parsed.client,
        team=parsed.team,
        pipeline=parsed.pipeline,
        opened_at=payload.created_dt,
    )


def resolve_inc(
    sn: ServiceNowClient,
    incident: IncidentContext,
    *,
    create_missing: bool = True,
    attempts: int = 4,
    delay_s: float = 5.0,
    sleep: Callable[[float], None] = time.sleep,
) -> tuple[IncidentContext, str]:
    """Return the incident with `inc_id` filled in when possible, and how it was found."""
    try:
        if incident.inc_id:
            try:
                found = sn.get_incident(incident.inc_id)
            except ValueError:  # not an INC number at all
                found = None
            if found is not None:
                return incident, "payload"
            log.warning("INC from the payload not found", extra={"inc": incident.inc_id})
            incident = incident.model_copy(update={"inc_id": None})
        for attempt in range(1, attempts + 1):
            found = sn.find_by_correlation_id(incident.nr_issue_id)
            if found is not None:
                return incident.model_copy(update={"inc_id": found.number}), "correlation_id"
            if attempt < attempts:
                sleep(delay_s)
        if not create_missing:
            return incident, "not_found"
        created, was_new = sn.ensure_incident(
            SNIncidentCreate(
                short_description=incident.short_desc[:160],
                description=incident.description,
                correlation_id=incident.nr_issue_id,
                correlation_display="New Relic issue",
                category="software",
            )
        )
        return (
            incident.model_copy(update={"inc_id": created.number}),
            "created" if was_new else "correlation_id",
        )
    except (UpstreamError, OSError) as exc:
        log.error("ServiceNow unavailable; continuing without an INC", extra={"error": str(exc)})
        return incident, "servicenow_unavailable"
