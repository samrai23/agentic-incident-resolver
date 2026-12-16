#!/usr/bin/env python
"""Configure a real New Relic account for incident-copilot (idempotent).

    python scripts/setup_newrelic.py --webhook-url https://<tunnel>.trycloudflare.com/nr-alert
    python scripts/setup_newrelic.py --dry-run          # show the plan, change nothing
    python scripts/setup_newrelic.py --ui-steps         # print the manual UI steps only

Creates, or finds by name and reuses:
  1. alert policy      "incident-copilot: Argo pipeline failures"
  2. NRQL condition    SELECT count(*) FROM ArgoWorkflowFailure FACET workflowName, namespace, team
  3. webhook destination + channel pointing at the Argo Events EventSource (via tunnel.sh),
     sending the issue payload the Sensor expects and the X-Webhook-Secret header
  4. workflow          policy's issues -> channel, on ACTIVATED

Needs NEW_RELIC_MODE=real, NEW_RELIC_ACCOUNT_ID and NEW_RELIC_USER_KEY in .env. A second
run changes nothing, except that the destination follows a new tunnel URL. If the API (or
the free plan) refuses a step, the script stops and prints the exact UI steps for the
rest; nothing half-configured is hidden.

Field names were checked against the real NerdGraph schema on 2026-12-16; the unit tests
use a fake NerdGraph for idempotency.
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass, field
from typing import Any

import httpx

from pipeline.settings import MissingSettings, Settings, load_settings

POLICY_NAME = "incident-copilot: Argo pipeline failures"
CONDITION_NAME = "ArgoWorkflowFailure count"
DESTINATION_NAME = "incident-copilot argo-events webhook"
CHANNEL_NAME = "incident-copilot triage"
WORKFLOW_NAME = "incident-copilot triage"
NRQL = "SELECT count(*) FROM ArgoWorkflowFailure FACET workflowName, namespace, team"
# Facets are available as tags. The copilot reads the run, namespace and team from this title.
TITLE_TEMPLATE = "{{tags.workflowName}} in {{tags.namespace}} failed for team : {{tags.team}}"

# Handlebars payload for the channel: the same JSON the mock sends (IssueWebhookPayload).
PAYLOAD_TEMPLATE = (
    '{"issueId": {{json issueId}}, "title": {{json annotations.title.[0]}}, '
    '"description": {{json annotations.description.[0]}}, "state": {{json state}}, '
    '"createdAt": {{createdAt}}, "incidentId": null, '
    '"conditionName": {{json accumulations.conditionName.[0]}}, '
    '"alertPolicyId": {{json accumulations.policyName.[0]}}, '
    '"entityNames": {{json entitiesData.names}}}'
)


class SetupError(RuntimeError):
    pass


@dataclass
class Plan:
    actions: list[str] = field(default_factory=list)

    def add(self, text: str) -> None:
        self.actions.append(text)
        print(f"  - {text}")


class NerdGraph:
    def __init__(self, url: str, key: str, transport: httpx.BaseTransport | None = None) -> None:
        self._http = httpx.Client(
            timeout=30,
            headers={"API-Key": key, "Content-Type": "application/json"},
            transport=transport,
        )
        self.url = url

    def __call__(self, query: str, variables: dict[str, Any] | None = None) -> dict[str, Any]:
        r = self._http.post(self.url, json={"query": query, "variables": variables or {}})
        if r.status_code >= 400:
            raise SetupError(f"NerdGraph HTTP {r.status_code}: {r.text[:300]}")
        body = r.json()
        if body.get("errors"):
            raise SetupError("; ".join(str(e.get("message", e)) for e in body["errors"]))
        return body["data"]


def ensure_policy(ng: NerdGraph, account: int, plan: Plan, dry: bool) -> str | None:
    data = ng(
        "query($a: Int!, $n: String) { actor { account(id: $a) { alerts {"
        " policiesSearch(searchCriteria: {name: $n}) { policies { id name } } } } } }",
        {"a": account, "n": POLICY_NAME},
    )
    found = [
        p
        for p in data["actor"]["account"]["alerts"]["policiesSearch"]["policies"]
        if p["name"] == POLICY_NAME
    ]
    if found:
        plan.add(f"policy exists ({found[0]['id']})")
        return found[0]["id"]
    plan.add(f"create alert policy {POLICY_NAME!r}")
    if dry:
        return None
    out = ng(
        "mutation($a: Int!, $p: AlertsPolicyInput!) { alertsPolicyCreate(accountId: $a,"
        " policy: $p) { id } }",
        {
            "a": account,
            "p": {"name": POLICY_NAME, "incidentPreference": "PER_CONDITION_AND_TARGET"},
        },
    )
    return out["alertsPolicyCreate"]["id"]


def ensure_condition(
    ng: NerdGraph, account: int, policy: str | None, plan: Plan, dry: bool
) -> None:
    if policy:
        data = ng(
            "query($a: Int!, $p: ID) { actor { account(id: $a) { alerts {"
            " nrqlConditionsSearch(searchCriteria: {policyId: $p}) {"
            " nrqlConditions { id name } } } } } }",
            {"a": account, "p": policy},
        )
        found = [
            c
            for c in data["actor"]["account"]["alerts"]["nrqlConditionsSearch"]["nrqlConditions"]
            if c["name"] == CONDITION_NAME
        ]
        if found:
            plan.add(f"NRQL condition exists ({found[0]['id']})")
            return
    plan.add(f"create NRQL condition {CONDITION_NAME!r}: {NRQL}")
    if dry:
        return
    ng(
        "mutation($a: Int!, $p: ID!, $c: AlertsNrqlConditionStaticInput!) {"
        " alertsNrqlConditionStaticCreate(accountId: $a, policyId: $p, condition: $c) { id } }",
        {
            "a": account,
            "p": policy,
            "c": {
                "name": CONDITION_NAME,
                "enabled": True,
                "nrql": {"query": NRQL},
                "signal": {
                    "aggregationWindow": 60,
                    # Failures are sparse. EVENT_FLOW closes a window only when a later
                    # event arrives, so a single failure could wait forever; the timer
                    # evaluates 60 s after the last event.
                    "aggregationMethod": "EVENT_TIMER",
                    "aggregationTimer": 60,
                    "fillOption": "NONE",
                },
                "titleTemplate": TITLE_TEMPLATE,
                # Each run is its own signal and sends one event: close its issue when quiet.
                "expiration": {
                    "expirationDuration": 600,
                    "closeViolationsOnExpiration": True,
                    "openViolationOnExpiration": False,
                },
                "terms": [
                    {
                        "threshold": 0,
                        "thresholdOccurrences": "AT_LEAST_ONCE",
                        "thresholdDuration": 60,
                        "operator": "ABOVE",
                        "priority": "CRITICAL",
                    }
                ],
                "violationTimeLimitSeconds": 86400,
            },
        },
    )


def _find_by_name(entities: list[dict[str, Any]], name: str) -> str | None:
    return next((e["id"] for e in entities if e.get("name") == name), None)


def ensure_destination(ng: NerdGraph, account: int, url: str, plan: Plan, dry: bool) -> str | None:
    data = ng(
        "query($a: Int!, $n: String) { actor { account(id: $a) { aiNotifications {"
        " destinations(filters: {name: $n}) { entities { id name properties { key value } }"
        " } } } } }",
        {"a": account, "n": DESTINATION_NAME},
    )
    entities = data["actor"]["account"]["aiNotifications"]["destinations"]["entities"]
    found = _find_by_name(entities, DESTINATION_NAME)
    if found:
        props = next(e for e in entities if e["id"] == found).get("properties") or []
        current = next((p["value"] for p in props if p["key"] == "url"), "")
        if url and current != url:  # a quick tunnel gets a new URL at every start
            plan.add(f"update webhook destination ({found}) -> {url}")
            if not dry:
                out = ng(
                    "mutation($a: Int!, $i: ID!, $d: AiNotificationsDestinationUpdate!) {"
                    " aiNotificationsUpdateDestination(accountId: $a, destinationId: $i,"
                    " destination: $d) { destination { id } error {"
                    " ... on AiNotificationsResponseError { description } } } }",
                    {
                        "a": account,
                        "i": found,
                        "d": {"properties": [{"key": "url", "value": url}]},
                    },
                )["aiNotificationsUpdateDestination"]
                if not out.get("destination"):
                    raise SetupError(f"destination update rejected: {out.get('error')}")
            return found
        plan.add(f"webhook destination exists ({found})")
        return found
    plan.add(f"create webhook destination -> {url}")
    if dry:
        return None
    out = ng(
        "mutation($a: Int!, $d: AiNotificationsDestinationInput!) {"
        " aiNotificationsCreateDestination(accountId: $a, destination: $d) {"
        " destination { id } error { ... on AiNotificationsResponseError { description } } } }",
        {
            "a": account,
            "d": {
                "type": "WEBHOOK",
                "name": DESTINATION_NAME,
                "properties": [{"key": "url", "value": url}],
            },
        },
    )
    result = out["aiNotificationsCreateDestination"]
    if not result.get("destination"):
        raise SetupError(f"destination rejected: {result.get('error')}")
    return result["destination"]["id"]


def ensure_channel(
    ng: NerdGraph, account: int, destination: str | None, secret: str, plan: Plan, dry: bool
) -> str | None:
    data = ng(
        "query($a: Int!, $n: String) { actor { account(id: $a) { aiNotifications {"
        " channels(filters: {name: $n}) { entities { id name } } } } } }",
        {"a": account, "n": CHANNEL_NAME},
    )
    found = _find_by_name(
        data["actor"]["account"]["aiNotifications"]["channels"]["entities"], CHANNEL_NAME
    )
    if found:
        plan.add(f"notification channel exists ({found})")
        return found
    plan.add("create notification channel (issue payload + X-Webhook-Secret header)")
    if dry or destination is None:
        return None
    out = ng(
        "mutation($a: Int!, $c: AiNotificationsChannelInput!) {"
        " aiNotificationsCreateChannel(accountId: $a, channel: $c) {"
        " channel { id } error { ... on AiNotificationsResponseError { description } } } }",
        {
            "a": account,
            "c": {
                "type": "WEBHOOK",
                "name": CHANNEL_NAME,
                "destinationId": destination,
                "product": "IINT",
                "properties": [
                    {"key": "payload", "value": PAYLOAD_TEMPLATE},
                    {"key": "headers", "value": json.dumps({"X-Webhook-Secret": secret})},
                ],
            },
        },
    )
    result = out["aiNotificationsCreateChannel"]
    if not result.get("channel"):
        raise SetupError(f"channel rejected: {result.get('error')}")
    return result["channel"]["id"]


def ensure_workflow(
    ng: NerdGraph, account: int, policy: str | None, channel: str | None, plan: Plan, dry: bool
) -> None:
    data = ng(
        "query($a: Int!, $n: String) { actor { account(id: $a) { aiWorkflows {"
        " workflows(filters: {name: $n}) { entities { id name } } } } } }",
        {"a": account, "n": WORKFLOW_NAME},
    )
    if _find_by_name(
        data["actor"]["account"]["aiWorkflows"]["workflows"]["entities"], WORKFLOW_NAME
    ):
        plan.add("workflow exists")
        return
    plan.add("create workflow: policy issues -> channel on ACTIVATED")
    if dry or not (policy and channel):
        return
    out = ng(
        "mutation($a: Int!, $w: AiWorkflowsCreateWorkflowInput!) {"
        " aiWorkflowsCreateWorkflow(accountId: $a, createWorkflowData: $w) {"
        " workflow { id } errors { description } } }",
        {
            "a": account,
            "w": {
                "name": WORKFLOW_NAME,
                "workflowEnabled": True,
                "destinationsEnabled": True,
                "enrichmentsEnabled": False,
                "mutingRulesHandling": "NOTIFY_ALL_ISSUES",
                "issuesFilter": {
                    "type": "FILTER",
                    "predicates": [
                        {
                            "attribute": "labels.policyIds",
                            "operator": "EXACTLY_MATCHES",
                            "values": [str(policy)],
                        }
                    ],
                },
                "destinationConfigurations": [
                    {"channelId": channel, "notificationTriggers": ["ACTIVATED"]}
                ],
            },
        },
    )
    if out["aiWorkflowsCreateWorkflow"].get("errors"):
        raise SetupError(f"workflow rejected: {out['aiWorkflowsCreateWorkflow']['errors']}")


def ui_steps(webhook_url: str) -> str:
    return f"""
Manual setup in the New Relic UI (one.newrelic.com), same result as this script:
  1. Alerts > Alert policies > New alert policy: "{POLICY_NAME}",
     issue creation "One issue per condition and signal".
  2. In that policy: New alert condition > NRQL:
       {NRQL}
     Aggregation: event timer, 60 s. Threshold: critical when above 0 at least once in 1
     minute. Title template:
       {TITLE_TEMPLATE}
  3. Alerts > Destinations > Webhook: name "{DESTINATION_NAME}", endpoint URL
       {webhook_url or "<tunnel URL from scripts/tunnel.sh>/nr-alert"}
  4. Alerts > Workflows > Add workflow "{WORKFLOW_NAME}": filter on the policy above,
     notify the webhook destination on "Activated", custom header
       X-Webhook-Secret: <WEBHOOK_SHARED_SECRET from .env>
     and this payload template:
       {PAYLOAD_TEMPLATE}
  5. Optional: Alerts > Destinations > ServiceNow, so issues open ITSM incidents
     (the mock does this itself; with real New Relic the poller/collect step finds the INC
     by correlation id).
"""


def run(
    s: Settings, webhook_url: str, dry: bool, transport: httpx.BaseTransport | None = None
) -> Plan:
    ng = NerdGraph(s.nerdgraph_url, s.new_relic_user_key.get_secret_value(), transport=transport)
    account = int(s.new_relic_account_id)
    plan = Plan()
    policy = ensure_policy(ng, account, plan, dry)
    ensure_condition(ng, account, policy, plan, dry)
    destination = ensure_destination(ng, account, webhook_url, plan, dry)
    channel = ensure_channel(
        ng, account, destination, s.webhook_shared_secret.get_secret_value(), plan, dry
    )
    ensure_workflow(ng, account, policy, channel, plan, dry)
    return plan


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--webhook-url", default="", help="public URL ending in /nr-alert")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--ui-steps", action="store_true")
    args = parser.parse_args(argv)

    if args.ui_steps:
        print(ui_steps(args.webhook_url))
        return 0
    s = load_settings()
    if s.new_relic_mode != "real":
        print("NEW_RELIC_MODE is 'mock': nothing to configure (the mock needs no setup).")
        return 0
    try:
        s.require("setup_newrelic", "newrelic_query", "webhook")
    except MissingSettings as exc:
        print(f"setup_newrelic: {exc}")
        return 2
    if not args.webhook_url and not args.dry_run:
        print("setup_newrelic: --webhook-url is required (start scripts/tunnel.sh first)")
        return 2
    print(f"New Relic account {s.new_relic_account_id} ({s.new_relic_region}):")
    try:
        run(s, args.webhook_url, args.dry_run)
    except (SetupError, httpx.HTTPError) as exc:
        print(f"\nThe API refused a step: {exc}")
        print(ui_steps(args.webhook_url))
        return 1
    print("done" + (" (dry run, nothing changed)" if args.dry_run else ""))
    return 0


if __name__ == "__main__":
    sys.exit(main())
