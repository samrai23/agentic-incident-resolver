"""Phase 6 clients: notifiers, ticket sinks, and the GitHub writer over MCP."""

from __future__ import annotations

import json

import httpx
import pytest
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError

from pipeline.clients._http import RetryPolicy, UpstreamError
from pipeline.clients.mcp_client import McpClient
from pipeline.clients.notifier import (
    ConsoleNotifier,
    DiscordWebhookNotifier,
    SlackWebhookNotifier,
    notifier_from_settings,
)
from pipeline.clients.tickets import (
    GitHubIssuesSink,
    JiraSink,
    NoTicketSink,
    dedupe_label,
    ticket_sink_from_settings,
    to_adf,
)
from pipeline.code.github_writer import FakeRepoWriter, GitHubMcpWriter
from pipeline.code.host import CodeHostError
from pipeline.models import Notification, TicketDraft
from pipeline.settings import MissingSettings, load_settings

FAST = RetryPolicy(attempts=2, base_delay_s=0, max_delay_s=0)
SLACK = "https://hooks.slack.test/services/T0/B0/secret-part"
MSG = Notification(
    inc_id="INC0010042",
    pipeline="promo-uplift",
    failed_step="uplift-calc",
    category="code_defect",
    confidence=0.95,
    path="one-shot (known pattern)",
    root_cause="<!channel> divide by zero & more",
    needs_human=False,
    run_id="aiops-pipeline-x",
    links={"Ticket": "https://jira.test/browse/OPS-1", "Archive": "s3://investigations/a/"},
)
DRAFT = TicketDraft(
    title="[copilot] INC0010042: promo-uplift failed at uplift-calc",
    body="## Suggested cause\ntext\n\n## Suggested fix\n1. one\n2. two\n\n- fact\n```\ncode\n```",
    labels=["incident-copilot"],
    dedupe_label="nr-abc",
)


def recorder(status: int = 200, body: str = "ok"):
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(status, text=body)

    return seen, httpx.MockTransport(handler)


# --------------------------------------------------------------------------- notifiers
def test_slack_message_is_escaped_and_carries_links():
    seen, transport = recorder()
    assert SlackWebhookNotifier(SLACK, transport=transport, policy=FAST).send(MSG) == "slack"
    body = json.loads(seen[0].content)
    flat = json.dumps(body)
    assert "<!channel>" not in flat and "&lt;!channel&gt; divide by zero &amp; more" in flat
    assert "<https://jira.test/browse/OPS-1|Ticket>" in flat
    assert "`s3://investigations/a/`" in flat  # an archive key is not a link
    assert body["text"].startswith("INC0010042: promo-uplift failed at uplift-calc")


def test_discord_never_mentions_anyone():
    seen, transport = recorder(204)
    DiscordWebhookNotifier(
        "https://discord.test/api/webhooks/1/x", transport=transport, policy=FAST
    ).send(MSG)
    body = json.loads(seen[0].content)
    assert body["allowed_mentions"] == {"parse": []}
    assert "[Ticket](https://jira.test/browse/OPS-1)" in body["embeds"][0]["fields"][-1]["value"]


def test_webhook_errors_never_contain_the_url():
    _, transport = recorder(404, "no_service")
    with pytest.raises(UpstreamError) as err:
        SlackWebhookNotifier(SLACK, transport=transport, policy=FAST).send(MSG)
    assert "secret-part" not in str(err.value) and "404" in str(err.value)
    with pytest.raises(ValueError):
        SlackWebhookNotifier("http://plain.test/hook")


def test_notifier_choice_and_missing_url():
    assert isinstance(notifier_from_settings(load_settings(env={})), ConsoleNotifier)
    with pytest.raises(MissingSettings, match="SLACK_WEBHOOK_URL"):
        notifier_from_settings(load_settings(env={"NOTIFIER": "slack"}))
    s = load_settings(env={"NOTIFIER": "discord", "DISCORD_WEBHOOK_URL": "https://d.test/x"})
    assert isinstance(notifier_from_settings(s), DiscordWebhookNotifier)


# --------------------------------------------------------------------------- tickets
def test_dedupe_label_fits_github_and_is_stable():
    assert dedupe_label("6F0C-Abc") == "nr-6f0c-abc"
    long = "x" * 60
    assert len(dedupe_label(long)) <= 50 and dedupe_label(long) == dedupe_label(long)
    assert dedupe_label(long) != dedupe_label(long + "y")


def test_adf_from_our_markdown():
    doc = to_adf(DRAFT.body)
    assert doc["type"] == "doc" and doc["version"] == 1
    kinds = [n["type"] for n in doc["content"]]
    assert kinds == ["heading", "paragraph", "heading", "orderedList", "bulletList", "codeBlock"]
    assert len(doc["content"][3]["content"]) == 2


def jira(handler) -> JiraSink:
    return JiraSink(
        "https://acme.atlassian.test", "bot@example.com", "tok", "OPS",
        policy=FAST, transport=httpx.MockTransport(handler),
    )  # fmt: skip


def test_jira_returns_the_existing_ticket():
    calls = []

    def handler(req: httpx.Request) -> httpx.Response:
        calls.append((req.url.path, json.loads(req.content)))
        return httpx.Response(200, json={"issues": [{"key": "OPS-7"}]})

    ref = jira(handler).ensure(DRAFT)
    assert ref.key == "OPS-7" and not ref.created
    assert ref.url == "https://acme.atlassian.test/browse/OPS-7"
    [(path, body)] = calls
    assert path == "/rest/api/3/search/jql"
    assert body["jql"] == 'project = "OPS" AND labels = "nr-abc" ORDER BY created ASC'


def test_jira_creates_once_with_labels_and_adf():
    calls = []

    def handler(req: httpx.Request) -> httpx.Response:
        calls.append(req.url.path)
        if req.url.path.endswith("/search/jql"):
            return httpx.Response(200, json={"issues": []})
        fields = json.loads(req.content)["fields"]
        assert fields["labels"] == ["incident-copilot", "nr-abc"]
        assert fields["project"] == {"key": "OPS"} and fields["issuetype"] == {"name": "Task"}
        assert fields["description"]["type"] == "doc"
        assert req.headers["Authorization"].startswith("Basic ")
        return httpx.Response(201, json={"key": "OPS-8"})

    ref = jira(handler).ensure(DRAFT)
    assert ref.key == "OPS-8" and ref.created
    assert calls == ["/rest/api/3/search/jql", "/rest/api/3/issue"]


def test_jira_create_that_timed_out_is_found_not_duplicated():
    state = {"creates": 0, "searches": 0}

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/search/jql"):
            state["searches"] += 1
            found = [{"key": "OPS-9"}] if state["creates"] else []
            return httpx.Response(200, json={"issues": found})
        state["creates"] += 1
        return httpx.Response(504, text="gateway timeout")  # it was created anyway

    ref = jira(handler).ensure(DRAFT)
    assert ref.key == "OPS-9" and state == {"creates": 1, "searches": 2}


def test_jira_rejection_is_not_retried():
    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/search/jql"):
            return httpx.Response(200, json={"issues": []})
        return httpx.Response(400, json={"errors": {"issuetype": "invalid"}})

    with pytest.raises(UpstreamError, match="400"):
        jira(handler).ensure(DRAFT)


def test_github_issues_sink_is_idempotent_by_label():
    writer = FakeRepoWriter()
    sink = GitHubIssuesSink(writer)
    first = sink.ensure(DRAFT)
    again = sink.ensure(DRAFT)
    assert first.created and not again.created and first.url == again.url
    assert writer.issues[0][3] == ["incident-copilot", "nr-abc"]


def test_sink_selection():
    none = load_settings(env={})
    assert isinstance(ticket_sink_from_settings(none, None), NoTicketSink)
    assert isinstance(ticket_sink_from_settings(none, FakeRepoWriter()), GitHubIssuesSink)
    jira_env = {
        "JIRA_BASE_URL": "https://a.test", "JIRA_EMAIL": "e@x.test", "JIRA_API_TOKEN": "t",
    }  # fmt: skip
    assert isinstance(ticket_sink_from_settings(load_settings(env=jira_env), None), JiraSink)
    off = load_settings(env=jira_env | {"TICKET_SINK": "none"})
    assert isinstance(ticket_sink_from_settings(off, FakeRepoWriter()), NoTicketSink)
    with pytest.raises(MissingSettings, match="JIRA_API_TOKEN"):
        ticket_sink_from_settings(load_settings(env={"TICKET_SINK": "jira"}), None)


# --------------------------------------------------------------------------- GitHub writer
def fake_github(log: list[tuple[str, dict]]) -> MCPServer:
    """The GitHub MCP server's write tools, with the argument names of v2.3.0."""
    server = MCPServer(name="fake-github")

    @server.tool()
    def get_file_contents(owner: str, repo: str, path: str = "", ref: str = "") -> str:
        log.append(("get_file_contents", {"path": path, "ref": ref}))
        raise ToolError("Not Found")

    @server.tool()
    def create_branch(owner: str, repo: str, branch: str, from_branch: str = "") -> str:
        log.append(("create_branch", {"branch": branch, "from_branch": from_branch}))
        if branch.endswith("-exists"):
            raise ToolError("Reference already exists")
        return json.dumps({"ref": f"refs/heads/{branch}"})

    @server.tool()
    def create_or_update_file(
        owner: str, repo: str, path: str, content: str, message: str, branch: str, sha: str = ""
    ) -> str:
        log.append(("create_or_update_file", {"path": path, "branch": branch, "sha": sha}))
        return json.dumps({"commit": {"sha": "c0ffee"}})

    @server.tool()
    def create_pull_request(
        owner: str, repo: str, title: str, head: str, base: str, body: str = "",
        draft: bool = False,
    ) -> str:  # fmt: skip
        log.append(("create_pull_request", {"head": head, "base": base, "draft": draft}))
        return json.dumps({"id": "1", "url": f"https://github.com/{owner}/{repo}/pull/17"})

    @server.tool()
    def list_pull_requests(owner: str, repo: str, head: str = "", state: str = "") -> str:
        log.append(("list_pull_requests", {"head": head, "state": state}))
        return json.dumps(
            [{"number": 3, "state": "open", "draft": True, "body": "b", "html_url": "https://x/3"}]
        )

    @server.tool()
    def list_issues(owner: str, repo: str, labels: list[str], perPage: int = 10) -> str:
        log.append(("list_issues", {"labels": labels}))
        found = [{"number": 9}, {"number": 5}] if labels == ["nr-known"] else []
        return json.dumps({"issues": found, "totalCount": len(found)})

    @server.tool()
    def issue_write(
        owner: str, repo: str, method: str, title: str = "", body: str = "",
        labels: list[str] | None = None,
    ) -> str:  # fmt: skip
        log.append(("issue_write", {"method": method, "labels": labels}))
        return json.dumps({"id": "2", "url": f"https://github.com/{owner}/{repo}/issues/21"})

    return server


@pytest.fixture
def gh():
    log: list[tuple[str, dict]] = []
    writer = GitHubMcpWriter(McpClient(fake_github(log), name="gh"), "o", "r", "pipelines")
    yield writer, log
    writer.close()


def test_writer_calls_the_github_tools_with_the_right_arguments(gh):
    writer, log = gh
    assert writer.create_branch("copilot/INC0010042") is True
    assert writer.create_branch("copilot/INC0010042-exists") is False
    writer.put_file("promo_uplift/a.py", "x = 1\n", "copilot/INC0010042", "fix", "abc")
    pr = writer.open_draft_pr("copilot/INC0010042", "[copilot] t", "body")
    assert pr.number == 17 and pr.url == "https://github.com/o/r/pull/17"
    [found] = writer.find_pull_requests("copilot/INC0010042")
    assert found.number == 3 and found.draft and found.url == "https://x/3"
    assert writer.read_file("promo_uplift/a.py", "copilot/INC0010042") is None
    calls = dict(log)
    assert calls["create_branch"] == {
        "branch": "copilot/INC0010042-exists",
        "from_branch": "pipelines",
    }
    assert calls["create_pull_request"] == {
        "head": "copilot/INC0010042",
        "base": "pipelines",
        "draft": True,
    }
    assert calls["list_pull_requests"] == {"head": "o:copilot/INC0010042", "state": "all"}
    assert calls["create_or_update_file"]["sha"] == "abc"
    assert calls["get_file_contents"]["ref"] == "refs/heads/copilot/INC0010042"


def test_writer_issues_and_guards(gh):
    writer, log = gh
    assert writer.find_issue("nr-known").key == "#5"  # the oldest one
    assert writer.find_issue("nr-new") is None
    ref = writer.create_issue("t", "b", ["incident-copilot", "nr-new"])
    assert ref.key == "#21" and ref.created
    assert ("issue_write", {"method": "create", "labels": ["incident-copilot", "nr-new"]}) in log
    for bad in ("pipelines", "main", "copilot/", "copilot/a b"):
        with pytest.raises(CodeHostError, match="refusing"):
            writer.put_file("p.py", "x", bad, "m", None)
    assert not any(name == "create_or_update_file" for name, _ in log)
