"""New Relic NerdGraph client (poller fallback, setup checks). Mock and real share it.

The two queries the poller needs, against `actor.account.aiIssues.issues`:
  * one issue by id;
  * every ACTIVATED issue (paged with `nextCursor`; NerdGraph's default window is 24 h).

Filter values are written inline (validated first) instead of as typed GraphQL variables,
so the client doesn't depend on NerdGraph's internal input-type names.
"""

from __future__ import annotations

import json
import logging
import re
from collections.abc import Iterator
from typing import Protocol

import httpx

from incident_copilot.clients._http import RetryPolicy, UpstreamError, send_with_retries
from incident_copilot.models import NewRelicIssue
from incident_copilot.settings import Settings

log = logging.getLogger(__name__)

ISSUE_FIELDS = "issueId title description state priority createdAt entityNames"
_ID = re.compile(r"^[A-Za-z0-9_-]{1,128}$")
_STATES = {"CREATED", "ACTIVATED", "DEACTIVATED", "CLOSED"}
MAX_PAGES = 20


def build_issues_query(
    account_id: int,
    *,
    ids: list[str] | None = None,
    states: list[str] | None = None,
    cursor: str | None = None,
) -> str:
    parts = []
    if ids:
        bad = [i for i in ids if not _ID.match(i)]
        if bad:
            raise ValueError(f"invalid issue ids: {bad}")
        parts.append("ids: [" + ", ".join(json.dumps(i) for i in ids) + "]")
    if states:
        bad = [s for s in states if s not in _STATES]
        if bad:
            raise ValueError(f"invalid issue states: {bad}")
        parts.append("states: [" + ", ".join(states) + "]")
    args = [f"filter: {{{', '.join(parts)}}}"] if parts else []
    if cursor:
        args.append(f"cursor: {json.dumps(cursor)}")
    arglist = f"({', '.join(args)})" if args else ""
    return (
        f"{{ actor {{ account(id: {int(account_id)}) {{ aiIssues {{ "
        f"issues{arglist} {{ issues {{ {ISSUE_FIELDS} }} nextCursor }} }} }} }} }}"
    )


class NewRelicClient(Protocol):
    def get_issue(self, issue_id: str) -> NewRelicIssue | None: ...
    def list_activated(self) -> list[NewRelicIssue]: ...


class NerdGraphClient:
    def __init__(
        self,
        url: str,
        api_key: str,
        account_id: int,
        *,
        timeout_s: float = 20.0,
        policy: RetryPolicy = RetryPolicy(),
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.url = url
        self.account_id = int(account_id)
        self.policy = policy
        self._http = httpx.Client(
            timeout=timeout_s,
            headers={"API-Key": api_key, "Content-Type": "application/json"},
            transport=transport,
        )

    @classmethod
    def from_settings(cls, s: Settings, **kw) -> NerdGraphClient:
        s.require("NerdGraph client", "newrelic_query")
        return cls(
            s.nerdgraph_url,
            s.new_relic_user_key.get_secret_value(),
            int(s.new_relic_account_id or 0),
            **kw,
        )

    def close(self) -> None:
        self._http.close()

    def _query(self, query: str) -> dict:
        request = self._http.build_request("POST", self.url, json={"query": query})
        response = send_with_retries(self._http, request, system="newrelic", policy=self.policy)
        if response.status_code >= 400:
            raise UpstreamError(
                "newrelic", f"NerdGraph {response.status_code}: {response.text[:300]}"
            )
        body = response.json()
        if body.get("errors"):
            messages = "; ".join(str(e.get("message", e)) for e in body["errors"])
            raise UpstreamError("newrelic", f"NerdGraph errors: {messages}")
        try:
            return body["data"]["actor"]["account"]["aiIssues"]["issues"]
        except (KeyError, TypeError) as exc:
            raise UpstreamError("newrelic", f"unexpected NerdGraph shape: {exc!r}") from exc

    def _pages(self, **filters) -> Iterator[NewRelicIssue]:
        cursor: str | None = None
        for _ in range(MAX_PAGES):
            page = self._query(build_issues_query(self.account_id, cursor=cursor, **filters))
            for raw in page.get("issues") or []:
                yield NewRelicIssue.model_validate(raw)
            cursor = page.get("nextCursor")
            if not cursor:
                return
        log.warning("NerdGraph paging stopped at the page cap", extra={"max_pages": MAX_PAGES})

    def get_issue(self, issue_id: str) -> NewRelicIssue | None:
        return next(self._pages(ids=[issue_id]), None)

    def list_activated(self) -> list[NewRelicIssue]:
        return list(self._pages(states=["ACTIVATED"]))


class FakeNewRelicClient:
    def __init__(self, issues: list[NewRelicIssue] | None = None) -> None:
        self.issues = {i.issue_id: i for i in issues or []}
        self.fail_next = 0

    def _maybe_fail(self) -> None:
        if self.fail_next:
            self.fail_next -= 1
            raise UpstreamError("newrelic", "fake outage")

    def get_issue(self, issue_id: str) -> NewRelicIssue | None:
        self._maybe_fail()
        return self.issues.get(issue_id)

    def list_activated(self) -> list[NewRelicIssue]:
        self._maybe_fail()
        return [i for i in self.issues.values() if i.state == "ACTIVATED"]
