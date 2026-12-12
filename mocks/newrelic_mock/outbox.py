"""Outbox worker: performs the side effects of a new issue, with retries.

1. Create the ITSM incident through `pipeline.clients.servicenow` (the same client
   the triage steps use), idempotently by `correlation_id = issueId`.
2. POST the issue webhook to the Argo Events EventSource with `X-Webhook-Secret`.

Each side effect is retried with exponential backoff up to `MAX_ATTEMPTS`, then marked
`failed`. If the incident can't be created, the webhook still goes out with
`incidentId: null`: triage should run even when the ITSM is down.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass

import httpx
from prometheus_client import CollectorRegistry, Counter

from mocks.newrelic_mock.store import ObservabilityStore, now_ms
from pipeline.clients._http import RetryPolicy, UpstreamError
from pipeline.clients.servicenow import ServiceNowClient
from pipeline.models import IssueWebhookPayload, SNIncidentCreate

log = logging.getLogger("mocks.newrelic.outbox")

# What the mock reports as the alert condition / policy (real NR fills these in itself).
CONDITION_NAME = "Argo workflow failure"
POLICY_ID = "mock-policy"
MAX_ATTEMPTS = 8
SINGLE_TRY = RetryPolicy(attempts=1)


def backoff_ms(attempt: int) -> int:
    return min(60, 2**attempt) * 1000


@dataclass
class WebhookConfig:
    url: str
    secret: str
    timeout_s: float = 10.0


class OutboxWorker:
    def __init__(
        self,
        store: ObservabilityStore,
        servicenow: Callable[[], ServiceNowClient | None],
        webhook: WebhookConfig,
        registry: CollectorRegistry,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.store = store
        self.servicenow = servicenow
        self.webhook = webhook
        self.transport = transport
        self.inc_total = Counter(
            "nr_servicenow_incidents_total", "ITSM incident creation", ["result"], registry=registry
        )
        self.webhook_total = Counter(
            "nr_webhook_deliveries_total",
            "Webhook delivery attempts",
            ["result"],
            registry=registry,
        )

    # ------------------------------------------------------------------ state
    @property
    def webhook_enabled(self) -> bool:
        return self.store.get_setting("webhook_enabled", "true") == "true"

    def set_webhook_enabled(self, enabled: bool) -> None:
        self.store.set_setting("webhook_enabled", "true" if enabled else "false")

    # ------------------------------------------------------------------ steps
    def _create_incident(self, issue: dict) -> None:
        attempt = issue["inc_attempts"] + 1
        client = self.servicenow()
        if client is None:
            self.store.update_issue(
                issue["issue_id"], inc_status="failed", inc_error="no ITSM configured"
            )
            self.inc_total.labels("not_configured").inc()
            return
        request = SNIncidentCreate(
            short_description=issue["title"][:160],
            description=issue["description"],
            severity="2",
            correlation_id=issue["issue_id"],
            correlation_display="observability-issue",
            caller_id="observability-integration",
            assignment_group=issue["team"] or "",
        )
        try:
            inc, created = client.ensure_incident(request)
        except (UpstreamError, httpx.HTTPError) as exc:
            final = attempt >= MAX_ATTEMPTS
            self.store.update_issue(
                issue["issue_id"],
                inc_status="failed" if final else "pending",
                inc_attempts=attempt,
                inc_error=str(exc)[:500],
                inc_next_at=now_ms() + backoff_ms(attempt),
            )
            self.inc_total.labels("failed" if final else "retry").inc()
            log.warning("ITSM incident attempt %s failed: %s", attempt, exc)
            return
        self.store.update_issue(
            issue["issue_id"],
            inc_status="done",
            inc_attempts=attempt,
            inc_number=inc.number,
            inc_error=None,
        )
        self.inc_total.labels("created" if created else "existing").inc()
        log.info("ITSM incident %s for issue %s", inc.number, issue["issue_id"])

    def payload(self, issue: dict) -> IssueWebhookPayload:
        return IssueWebhookPayload(
            issueId=issue["issue_id"],
            title=issue["title"],
            description=issue["description"],
            state=issue["state"],
            createdAt=issue["created_at"],
            incidentId=issue["inc_number"],
            conditionName=CONDITION_NAME,
            alertPolicyId=POLICY_ID,
            entityNames=issue["entity_names"],
        )

    def _deliver(self, issue: dict) -> None:
        if not self.webhook_enabled:
            self.store.update_issue(
                issue["issue_id"], webhook_status="disabled", webhook_error="webhooks disabled"
            )
            self.webhook_total.labels("disabled").inc()
            return
        attempt = issue["webhook_attempts"] + 1
        error: str | None = None
        try:
            with httpx.Client(timeout=self.webhook.timeout_s, transport=self.transport) as http:
                response = http.post(
                    self.webhook.url,
                    json=self.payload(issue).wire(),
                    headers={"X-Webhook-Secret": self.webhook.secret},
                )
            if response.status_code >= 300:
                error = f"HTTP {response.status_code}: {response.text[:200]}"
        except httpx.HTTPError as exc:
            error = f"{type(exc).__name__}: {exc}"
        if error is None:
            self.store.update_issue(
                issue["issue_id"],
                webhook_status="delivered",
                webhook_attempts=attempt,
                webhook_error=None,
                delivered_at=now_ms(),
            )
            self.webhook_total.labels("delivered").inc()
            log.info("webhook delivered for issue %s", issue["issue_id"])
            return
        final = attempt >= MAX_ATTEMPTS
        self.store.update_issue(
            issue["issue_id"],
            webhook_status="failed" if final else "pending",
            webhook_attempts=attempt,
            webhook_error=error[:500],
            webhook_next_at=now_ms() + backoff_ms(attempt),
        )
        self.webhook_total.labels("failed" if final else "retry").inc()
        log.warning("webhook attempt %s failed: %s", attempt, error)

    def process_once(self) -> int:
        """Run every due side effect once; returns how many were attempted."""
        done = 0
        for issue in self.store.due("inc", now_ms()):
            self._create_incident(issue)
            done += 1
        for issue in self.store.due("webhook", now_ms()):
            self._deliver(issue)
            done += 1
        return done
