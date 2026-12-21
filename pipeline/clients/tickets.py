"""Follow-up tickets: Jira, GitHub Issues, or none.

Creating is idempotent. Every ticket carries the label `nr-<New Relic issue id>`; `ensure`
looks for that label first and returns the existing ticket, open or closed.
"""

from __future__ import annotations

import hashlib
import logging
from typing import Any, Protocol

import httpx

from pipeline.clients._http import RetryPolicy, UpstreamError, send_with_retries
from pipeline.code.github_writer import RepoWriter
from pipeline.models import TicketDraft, TicketRef, TicketSystem
from pipeline.settings import Settings

log = logging.getLogger("pipeline.clients.tickets")

COPILOT_LABEL = "incident-copilot"
MAX_LABEL = 50  # GitHub's limit; Jira allows more


def dedupe_label(nr_issue_id: str) -> str:
    label = "nr-" + "".join(c if c.isalnum() or c == "-" else "-" for c in nr_issue_id).lower()
    if len(label) <= MAX_LABEL:
        return label
    return f"{label[:40]}-{hashlib.sha256(nr_issue_id.encode()).hexdigest()[:8]}"


class TicketSink(Protocol):
    system: TicketSystem

    def ensure(self, draft: TicketDraft) -> TicketRef | None: ...


class NoTicketSink:
    system: TicketSystem = "none"

    def ensure(self, draft: TicketDraft) -> TicketRef | None:
        return None


class GitHubIssuesSink:
    system: TicketSystem = "github_issues"

    def __init__(self, writer: RepoWriter) -> None:
        self.writer = writer

    def ensure(self, draft: TicketDraft) -> TicketRef:
        existing = self.writer.find_issue(draft.dedupe_label)
        if existing is not None:
            return existing
        return self.writer.create_issue(
            draft.title, draft.body, [*draft.labels, draft.dedupe_label]
        )


def to_adf(markdown: str) -> dict[str, Any]:
    """The small Markdown subset our tickets use -> Atlassian Document Format."""
    content: list[dict[str, Any]] = []
    code: list[str] | None = None

    def text(value: str) -> list[dict[str, Any]]:
        return [{"type": "text", "text": value}] if value else []

    def items(kind: str, value: str) -> None:
        item = {"type": "listItem", "content": [{"type": "paragraph", "content": text(value)}]}
        if content and content[-1]["type"] == kind:
            content[-1]["content"].append(item)
        else:
            content.append({"type": kind, "content": [item]})

    for line in markdown.splitlines():
        if line.startswith("```"):
            if code is None:
                code = []
            else:
                content.append({"type": "codeBlock", "content": text("\n".join(code))})
                code = None
        elif code is not None:
            code.append(line)
        elif line.startswith("#"):
            level = len(line) - len(line.lstrip("#"))
            content.append(
                {
                    "type": "heading",
                    "attrs": {"level": min(level, 6)},
                    "content": text(line.lstrip("# ")),
                }
            )
        elif line.startswith("- "):
            items("bulletList", line[2:])
        elif line.split(". ", 1)[0].isdigit() and ". " in line:
            items("orderedList", line.split(". ", 1)[1])
        elif line.strip():
            content.append({"type": "paragraph", "content": text(line)})
    if code:
        content.append({"type": "codeBlock", "content": text("\n".join(code))})
    return {"type": "doc", "version": 1, "content": content}


class JiraSink:
    """Jira Cloud REST v3 (`/search/jql` replaced the retired `/search`)."""

    system: TicketSystem = "jira"

    def __init__(
        self,
        base_url: str,
        email: str,
        token: str,
        project: str,
        issue_type: str = "Task",
        *,
        policy: RetryPolicy = RetryPolicy(),
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.project = project
        self.issue_type = issue_type
        self._policy = policy
        self._http = httpx.Client(
            base_url=self.base_url,
            auth=(email, token),
            timeout=20.0,
            headers={"Accept": "application/json"},
            transport=transport,
        )

    def close(self) -> None:
        self._http.close()

    def _post(self, path: str, body: dict[str, Any], policy: RetryPolicy) -> dict[str, Any]:
        request = self._http.build_request("POST", path, json=body)
        response = send_with_retries(self._http, request, system="jira", policy=policy)
        if response.status_code >= 400:
            raise UpstreamError(
                "jira",
                f"POST {path} -> {response.status_code}: {response.text[:300]}",
                response.status_code,
            )
        return response.json()

    def _ref(self, key: str, created: bool) -> TicketRef:
        return TicketRef(
            system="jira", key=key, url=f"{self.base_url}/browse/{key}", created=created
        )

    def _find(self, label: str) -> TicketRef | None:
        jql = f'project = "{self.project}" AND labels = "{label}" ORDER BY created ASC'
        found = self._post(
            "/rest/api/3/search/jql",
            {"jql": jql, "maxResults": 1, "fields": ["summary"]},
            self._policy,
        )
        issues = found.get("issues") or []
        return self._ref(issues[0]["key"], created=False) if issues else None

    def ensure(self, draft: TicketDraft) -> TicketRef:
        existing = self._find(draft.dedupe_label)
        if existing is not None:
            return existing
        fields = {
            "project": {"key": self.project},
            "issuetype": {"name": self.issue_type},
            "summary": draft.title,
            "description": to_adf(draft.body),
            "labels": [*draft.labels, draft.dedupe_label],
        }
        # A create is never blindly repeated: after a timeout the ticket may already exist.
        once = RetryPolicy(attempts=1)
        try:
            made = self._post("/rest/api/3/issue", {"fields": fields}, once)
        except UpstreamError as exc:
            if exc.status is not None and exc.status < 500 and exc.status != 429:
                raise
            existing = self._find(draft.dedupe_label)
            if existing is not None:
                return existing
            made = self._post("/rest/api/3/issue", {"fields": fields}, once)
        return self._ref(made["key"], created=True)


class FakeTicketSink:
    system: TicketSystem = "jira"

    def __init__(self) -> None:
        self.tickets: dict[str, tuple[TicketRef, TicketDraft]] = {}

    def ensure(self, draft: TicketDraft) -> TicketRef:
        if draft.dedupe_label in self.tickets:
            return self.tickets[draft.dedupe_label][0].model_copy(update={"created": False})
        key = f"OPS-{len(self.tickets) + 1}"
        ref = TicketRef(system="jira", key=key, url=f"https://jira.test/browse/{key}", created=True)
        self.tickets[draft.dedupe_label] = (ref, draft)
        return ref


def ticket_sink_from_settings(s: Settings, writer: RepoWriter | None) -> TicketSink:
    """`auto` picks the first configured tracker: Jira, then GitHub Issues, then none."""
    wanted = s.ticket_sink
    if wanted == "auto":
        wanted = (
            "jira" if not s.missing("jira") else "github_issues" if writer is not None else "none"
        )
    if wanted == "jira":
        s.require("TICKET_SINK=jira", "jira")
        return JiraSink(
            s.jira_base_url,
            s.jira_email,
            s.jira_api_token.get_secret_value(),
            s.jira_project_key,
            s.jira_issue_type,
        )
    if wanted == "github_issues":
        if writer is None:
            s.require("TICKET_SINK=github_issues", "github")
            raise ValueError("TICKET_SINK=github_issues needs CODE_REPO_MODE=github")
        return GitHubIssuesSink(writer)
    return NoTicketSink()
