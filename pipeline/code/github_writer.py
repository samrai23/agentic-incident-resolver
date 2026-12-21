"""The copilot's only write access to code: a branch, a file on it, a draft PR.

Uses a second GitHub MCP server (`github-mcp-writer`) that offers a short list of write
tools; the investigation agents only ever see the read-only one. The limits are enforced
here, in code, whatever the caller asks for:

* files are written only to branches named `copilot/...`;
* a pull request is always a draft and always targets the deployed pipelines branch;
* nothing here can merge, delete or push to another branch.
"""

from __future__ import annotations

import json
import re
from typing import Any, Protocol

from pipeline.clients.mcp_client import McpClient
from pipeline.code.host import CodeHostError, FileContent, GitHubMcpCodeHost
from pipeline.models import PullRequestRef, TicketRef
from pipeline.settings import Settings

BRANCH_PREFIX = "copilot/"
BRANCH_RE = re.compile(r"^copilot/[A-Za-z0-9][A-Za-z0-9-]{0,80}$")
WRITER_TOOLS = (
    "get_file_contents",
    "create_branch",
    "create_or_update_file",
    "create_pull_request",
    "list_pull_requests",
    "issue_write",
    "list_issues",
)


class RepoWriter(Protocol):
    base: str  # the deployed pipelines branch

    def read_file(self, path: str, branch: str) -> FileContent | None: ...
    def create_branch(self, branch: str) -> bool: ...
    def put_file(
        self, path: str, content: str, branch: str, message: str, sha: str | None
    ) -> None: ...
    def find_pull_requests(self, branch: str) -> list[PullRequestRef]: ...
    def open_draft_pr(self, branch: str, title: str, body: str) -> PullRequestRef: ...
    def find_issue(self, label: str) -> TicketRef | None: ...
    def create_issue(self, title: str, body: str, labels: list[str]) -> TicketRef: ...
    def commit_url(self, sha: str) -> str: ...


def check_branch(branch: str, base: str) -> str:
    if branch == base or not BRANCH_RE.fullmatch(branch):
        raise CodeHostError(f"refusing to write to branch {branch!r}")
    return branch


class GitHubMcpWriter:
    """`RepoWriter` over the GitHub MCP server. The session opens on first use."""

    def __init__(self, client: McpClient, owner: str, repo: str, base: str) -> None:
        self._client = client
        self.owner = owner
        self.repo = repo
        self.base = base
        self._open = False

    @classmethod
    def from_settings(cls, s: Settings) -> GitHubMcpWriter:
        s.require("GitHub writes", "github")
        token = s.github_personal_access_token.get_secret_value()
        client = McpClient(
            s.github_mcp_write_url,
            headers={"Authorization": f"Bearer {token}"},
            name="github-writer",
        )
        return cls(client, s.github_owner, s.github_pipeline_repo, s.github_pipeline_branch)

    def close(self) -> None:
        if self._open:
            self._client.close()
            self._open = False

    def _session(self) -> McpClient:
        if not self._open:
            self._client.start()
            self._open = True
            missing = sorted(set(WRITER_TOOLS) - self._client.tool_names())
            if missing:
                raise CodeHostError(f"the GitHub MCP writer lacks tools: {', '.join(missing)}")
        return self._client

    def _call(self, tool: str, **args: Any) -> str:
        result = self._session().call_tool(tool, {"owner": self.owner, "repo": self.repo, **args})
        if result.is_error:
            raise CodeHostError(f"{tool}: {result.text[:300]}")
        return result.text

    def _web(self, kind: str, number: int) -> str:
        return f"https://github.com/{self.owner}/{self.repo}/{kind}/{number}"

    def _number(self, text: str, kind: str) -> int:
        """Create calls answer with the new object's URL."""
        m = re.search(rf"/{kind}/(\d+)", text)
        if not m:
            raise CodeHostError(f"no {kind} number in the GitHub response: {text[:200]}")
        return int(m.group(1))

    # ------------------------------------------------------------------ code
    def read_file(self, path: str, branch: str) -> FileContent | None:
        reader = GitHubMcpCodeHost(
            self._session(), self.owner, self.repo, branch, helpers=("read_file",)
        )
        return reader.read_file(path)

    def create_branch(self, branch: str) -> bool:
        """True when created, False when it was already there."""
        check_branch(branch, self.base)
        try:
            self._call("create_branch", branch=branch, from_branch=self.base)
        except CodeHostError as exc:
            if "already exists" in str(exc).lower():
                return False
            raise
        return True

    def put_file(self, path: str, content: str, branch: str, message: str, sha: str | None) -> None:
        check_branch(branch, self.base)
        args = {"path": path, "content": content, "branch": branch, "message": message}
        self._call("create_or_update_file", **args, **({"sha": sha} if sha else {}))

    def find_pull_requests(self, branch: str) -> list[PullRequestRef]:
        check_branch(branch, self.base)
        text = self._call("list_pull_requests", head=f"{self.owner}:{branch}", state="all")
        rows = json.loads(text) if text.strip() else []
        if isinstance(rows, dict):
            rows = rows.get("items") or rows.get("pull_requests") or []
        return [
            PullRequestRef(
                number=int(r["number"]),
                url=r.get("html_url") or self._web("pull", int(r["number"])),
                state=str(r.get("state") or "open").lower(),
                draft=bool(r.get("draft", False)),
                body=r.get("body") or "",
            )
            for r in rows
        ]

    def open_draft_pr(self, branch: str, title: str, body: str) -> PullRequestRef:
        check_branch(branch, self.base)
        text = self._call(
            "create_pull_request", head=branch, base=self.base, title=title, body=body, draft=True
        )
        number = self._number(text, "pull")
        return PullRequestRef(number=number, url=self._web("pull", number), body=body)

    def commit_url(self, sha: str) -> str:
        return f"https://github.com/{self.owner}/{self.repo}/commit/{sha}"

    # ------------------------------------------------------------------ issues
    def find_issue(self, label: str) -> TicketRef | None:
        body = json.loads(self._call("list_issues", labels=[label], perPage=10))
        rows = body.get("issues") if isinstance(body, dict) else body
        numbers = sorted(int(r["number"]) for r in rows or [])
        return self._issue(numbers[0], created=False) if numbers else None

    def create_issue(self, title: str, body: str, labels: list[str]) -> TicketRef:
        text = self._call("issue_write", method="create", title=title, body=body, labels=labels)
        return self._issue(self._number(text, "issues"), created=True)

    def _issue(self, number: int, created: bool) -> TicketRef:
        return TicketRef(
            system="github_issues",
            key=f"#{number}",
            url=self._web("issues", number),
            created=created,
        )


class FakeRepoWriter:
    """In-memory GitHub with the same branch rules (tests)."""

    def __init__(self, files: dict[str, str] | None = None, base: str = "pipelines") -> None:
        self.base = base
        self.branches: dict[str, dict[str, str]] = {base: dict(files or {})}
        self.prs: dict[str, list[PullRequestRef]] = {}
        self.titles: list[str] = []
        self.issues: list[tuple[TicketRef, str, str, list[str]]] = []
        self.writes: list[str] = []
        self.fail_on: str | None = None

    def _write(self, what: str) -> None:
        if self.fail_on and what.startswith(self.fail_on):
            raise CodeHostError(f"{what}: 403 Resource not accessible")
        self.writes.append(what)

    def read_file(self, path: str, branch: str) -> FileContent | None:
        text = self.branches.get(branch, {}).get(path)
        if text is None:
            return None
        return FileContent(path=path, ref=branch, blob_sha="a" * 40, text=text)

    def create_branch(self, branch: str) -> bool:
        check_branch(branch, self.base)
        if branch in self.branches:
            return False
        self._write(f"branch:{branch}")
        self.branches[branch] = dict(self.branches[self.base])
        return True

    def put_file(self, path: str, content: str, branch: str, message: str, sha: str | None) -> None:
        check_branch(branch, self.base)
        self._write(f"file:{branch}:{path}")
        self.branches[branch][path] = content

    def find_pull_requests(self, branch: str) -> list[PullRequestRef]:
        check_branch(branch, self.base)
        return list(self.prs.get(branch, []))

    def open_draft_pr(self, branch: str, title: str, body: str) -> PullRequestRef:
        check_branch(branch, self.base)
        self._write(f"pr:{branch}")
        number = 1 + sum(len(v) for v in self.prs.values()) + len(self.issues)
        pr = PullRequestRef(number=number, url=f"https://github.test/pull/{number}", body=body)
        self.prs.setdefault(branch, []).append(pr)
        self.titles.append(title)
        return pr

    def commit_url(self, sha: str) -> str:
        return f"https://github.test/commit/{sha}"

    def find_issue(self, label: str) -> TicketRef | None:
        hit = next((t for t, _, _, labels in self.issues if label in labels), None)
        return hit.model_copy(update={"created": False}) if hit else None

    def create_issue(self, title: str, body: str, labels: list[str]) -> TicketRef:
        self._write(f"issue:{title}")
        n = 1 + len(self.issues) + sum(len(v) for v in self.prs.values())
        ref = TicketRef(
            system="github_issues", key=f"#{n}", url=f"https://github.test/issues/{n}", created=True
        )
        self.issues.append((ref, title, body, labels))
        return ref


def writer_from_settings(s: Settings) -> GitHubMcpWriter | None:
    """The configured writer, or None when the pipelines don't live on GitHub."""
    if s.code_repo_mode != "github" or s.missing("github"):
        return None
    return GitHubMcpWriter.from_settings(s)
