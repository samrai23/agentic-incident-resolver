"""setup_newrelic.py is idempotent: a second run finds everything and mutates nothing."""

from __future__ import annotations

import json
import re

import httpx

import setup_newrelic
from pipeline.settings import load_settings


class FakeNerdGraph:
    """Stateful stand-in: remembers what was created, answers searches by name."""

    def __init__(self) -> None:
        self.objects: dict[str, list[dict]] = {
            k: [] for k in ("policy", "cond", "dest", "chan", "wf")
        }
        self.mutations: list[str] = []

    def _add(self, kind: str, name: str) -> str:
        oid = f"{kind}-{len(self.objects[kind]) + 1}"
        self.objects[kind].append({"id": oid, "name": name})
        return oid

    def handler(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        q, v = body["query"], body["variables"]
        if q.lstrip().startswith("mutation"):
            name = re.search(r"\b(\w+)\(accountId", q).group(1)
            self.mutations.append(name)
            if name == "alertsPolicyCreate":
                data = {name: {"id": self._add("policy", v["p"]["name"])}}
            elif name == "alertsNrqlConditionStaticCreate":
                data = {name: {"id": self._add("cond", v["c"]["name"])}}
            elif name == "aiNotificationsCreateDestination":
                data = {
                    name: {"destination": {"id": self._add("dest", v["d"]["name"])}, "error": None}
                }
            elif name == "aiNotificationsCreateChannel":
                assert v["c"]["destinationId"] == "dest-1"
                data = {name: {"channel": {"id": self._add("chan", v["c"]["name"])}, "error": None}}
            else:
                assert v["w"]["destinationConfigurations"][0]["notificationTriggers"] == [
                    "ACTIVATED"
                ]
                self._add("wf", v["w"]["name"])
                data = {name: {"workflow": {"id": "wf"}, "errors": []}}
            return httpx.Response(200, json={"data": data})
        account: dict = {}
        if "policiesSearch" in q:
            account = {"alerts": {"policiesSearch": {"policies": self.objects["policy"]}}}
        elif "nrqlConditionsSearch" in q:
            account = {"alerts": {"nrqlConditionsSearch": {"nrqlConditions": self.objects["cond"]}}}
        elif "destinations" in q:
            account = {"aiNotifications": {"destinations": {"entities": self.objects["dest"]}}}
        elif "channels" in q:
            account = {"aiNotifications": {"channels": {"entities": self.objects["chan"]}}}
        elif "aiWorkflows" in q:
            account = {"aiWorkflows": {"workflows": {"entities": self.objects["wf"]}}}
        return httpx.Response(200, json={"data": {"actor": {"account": account}}})


def settings():
    return load_settings(
        env={
            "NEW_RELIC_MODE": "real",
            "NEW_RELIC_ACCOUNT_ID": "123",
            "NEW_RELIC_USER_KEY": "NRAK-x",
            "WEBHOOK_SHARED_SECRET": "sek",
        }
    )


def test_first_run_creates_second_run_changes_nothing() -> None:
    fake = FakeNerdGraph()
    transport = httpx.MockTransport(fake.handler)
    setup_newrelic.run(settings(), "https://t.example/nr-alert", dry=False, transport=transport)
    assert fake.mutations == [
        "alertsPolicyCreate",
        "alertsNrqlConditionStaticCreate",
        "aiNotificationsCreateDestination",
        "aiNotificationsCreateChannel",
        "aiWorkflowsCreateWorkflow",
    ]
    fake.mutations.clear()
    plan = setup_newrelic.run(
        settings(), "https://t.example/nr-alert", dry=False, transport=transport
    )
    assert fake.mutations == []
    assert all("exists" in a for a in plan.actions)


def test_dry_run_mutates_nothing() -> None:
    fake = FakeNerdGraph()
    plan = setup_newrelic.run(settings(), "", dry=True, transport=httpx.MockTransport(fake.handler))
    assert fake.mutations == [] and len(plan.actions) == 5


def test_payload_template_matches_the_webhook_contract() -> None:
    for key in (
        "issueId",
        "title",
        "description",
        "state",
        "createdAt",
        "incidentId",
        "conditionName",
        "alertPolicyId",
        "entityNames",
    ):
        assert f'"{key}"' in setup_newrelic.PAYLOAD_TEMPLATE
