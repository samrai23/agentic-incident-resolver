"""Where the deployed pipeline code lives: GitHub (through the GitHub MCP server) or git.

`CodeHost` is the read side the investigation needs (BUILD_SPEC 12.5): read a file at the
deployed ref, list the commits that touched a directory, get one commit's files.

* `GitHubMcpCodeHost`: the official GitHub MCP server over streamable HTTP. Tool names
  are **discovered at startup** and mapped to our helpers; a missing tool fails clearly.
* `LocalGitCodeHost`: the `data/pipeline-monorepo` working copy (offline development).
* `FakeCodeHost`: tests.

Commit authors are reported by name only; e-mail addresses never leave this module.
"""

from __future__ import annotations

import json
import logging
import re
import subprocess
from collections.abc import Iterable
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal, Protocol

from pydantic import BaseModel

from pipeline.clients.mcp_client import McpClient
from pipeline.settings import Settings

log = logging.getLogger("pipeline.code.host")

# helper -> GitHub MCP tool names that implement it (first one present wins).
GITHUB_TOOLS: dict[str, tuple[str, ...]] = {
    "read_file": ("get_file_contents",),
    "list_commits": ("list_commits",),
    "get_commit": ("get_commit",),
    "create_branch": ("create_branch",),
    "put_file": ("create_or_update_file",),
    "create_pull_request": ("create_pull_request",),
    "create_issue": ("issue_write", "create_issue"),
}
READ_HELPERS = ("read_file", "list_commits", "get_commit")
WRITE_HELPERS = ("create_branch", "put_file", "create_pull_request", "create_issue")


class CodeHostError(RuntimeError):
    pass


class MissingGitHubTools(CodeHostError):
    def __init__(self, missing: dict[str, tuple[str, ...]]) -> None:
        self.missing = missing
        detail = "; ".join(f"{h} (expected one of: {', '.join(c)})" for h, c in missing.items())
        super().__init__(f"the GitHub MCP server lacks tools for: {detail}")


class FileContent(BaseModel):
    path: str
    ref: str
    blob_sha: str | None
    text: str


class CommitInfo(BaseModel):
    sha: str
    author: str  # display name only
    committed_at: datetime
    message: str  # first line


class CommitDetail(CommitInfo):
    files: list[str]


class CodeHost(Protocol):
    source: Literal["github", "local", "fake"]
    ref: str

    def read_file(self, path: str) -> FileContent | None: ...

    def list_commits(
        self, path: str, since: datetime, until: datetime | None = None, limit: int = 10
    ) -> list[CommitInfo]: ...

    def get_commit(self, sha: str) -> CommitDetail | None: ...


def discover_tools(
    available: Iterable[str], helpers: Iterable[str] = READ_HELPERS
) -> dict[str, str]:
    """Map our helpers to the server's tool names; raise naming every missing helper."""
    names = set(available)
    mapping: dict[str, str] = {}
    missing: dict[str, tuple[str, ...]] = {}
    for helper in helpers:
        found = next((t for t in GITHUB_TOOLS[helper] if t in names), None)
        if found:
            mapping[helper] = found
        else:
            missing[helper] = GITHUB_TOOLS[helper]
    if missing:
        raise MissingGitHubTools(missing)
    return mapping


def _dt(value: str) -> datetime:
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _first_line(message: str) -> str:
    return (message or "").strip().splitlines()[0] if (message or "").strip() else ""


_SHA_IN_MESSAGE = re.compile(r"SHA:\s*([0-9a-f]{7,40})", re.I)


class GitHubMcpCodeHost:
    """Read pipeline code from GitHub through the official GitHub MCP server."""

    source: Literal["github"] = "github"

    def __init__(
        self,
        client: McpClient,
        owner: str,
        repo: str,
        ref: str = "main",
        *,
        helpers: Iterable[str] = READ_HELPERS,
    ) -> None:
        self.client = client
        self.owner = owner
        self.repo = repo
        self.ref = ref
        self.tools = discover_tools(client.tool_names(), helpers)

    @classmethod
    def from_settings(cls, s: Settings) -> GitHubMcpCodeHost:
        s.require("code lookup", "github")
        token = s.github_personal_access_token.get_secret_value()
        client = McpClient(
            s.github_mcp_url, headers={"Authorization": f"Bearer {token}"}, name="github"
        ).start()
        try:
            return cls(client, s.github_owner, s.github_pipeline_repo, s.github_pipeline_branch)
        except Exception:
            client.close()
            raise

    def close(self) -> None:
        self.client.close()

    def _call(self, helper: str, **args: Any) -> Any:
        result = self.client.call_tool(
            self.tools[helper], {"owner": self.owner, "repo": self.repo, **args}
        )
        return result

    def read_file(self, path: str) -> FileContent | None:
        result = self._call("read_file", path=path, ref=f"refs/heads/{self.ref}")
        if result.is_error or not result.resources:
            log.info("file not readable", extra={"path": path, "detail": result.text[:200]})
            return None
        sha = _SHA_IN_MESSAGE.search(result.text)
        return FileContent(
            path=path,
            ref=self.ref,
            blob_sha=sha.group(1) if sha else None,
            text=result.resources[0].text,
        )

    def list_commits(
        self, path: str, since: datetime, until: datetime | None = None, limit: int = 10
    ) -> list[CommitInfo]:
        args: dict[str, Any] = {
            "sha": self.ref,
            "path": path,
            "since": _iso(since),
            "perPage": max(1, min(limit, 100)),
        }
        if until is not None:
            args["until"] = _iso(until)
        result = self._call("list_commits", **args)
        if result.is_error:
            raise CodeHostError(f"list_commits {path}: {result.text[:300]}")
        return [_commit_info(c) for c in _json_list(result.text)][:limit]

    def get_commit(self, sha: str) -> CommitDetail | None:
        result = self._call("get_commit", sha=sha, detail="stats")
        if result.is_error:
            return None
        body = json.loads(result.text)
        info = _commit_info(body)
        files = [f.get("filename", "") for f in body.get("files") or [] if f.get("filename")]
        return CommitDetail(**info.model_dump(), files=files)


def _json_list(text: str) -> list[dict[str, Any]]:
    value = json.loads(text) if text.strip() else []
    if isinstance(value, dict):  # some versions wrap lists
        value = value.get("items") or value.get("commits") or []
    return [v for v in value if isinstance(v, dict)]


def _commit_info(body: dict[str, Any]) -> CommitInfo:
    commit = body.get("commit") or {}
    author = commit.get("author") or {}
    committer = commit.get("committer") or {}
    return CommitInfo(
        sha=body.get("sha", ""),
        author=author.get("name") or (body.get("author") or {}).get("login") or "unknown",
        committed_at=_dt(committer.get("date") or author.get("date")),
        message=_first_line(commit.get("message", "")),
    )


class LocalGitCodeHost:
    """The local pipeline-monorepo git working copy (offline development and tests)."""

    source: Literal["local"] = "local"

    def __init__(self, path: Path, ref: str = "main") -> None:
        self.path = path
        self.ref = ref
        if not (path / ".git").exists():
            raise CodeHostError(f"{path} is not a git working copy (run `make sync-code`)")

    def _git(self, *args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            ["git", "-C", str(self.path), *args],
            capture_output=True,
            text=True,
            encoding="utf-8",
            check=False,
        )

    def read_file(self, path: str) -> FileContent | None:
        shown = self._git("show", f"{self.ref}:{path}")
        if shown.returncode != 0:
            return None
        sha = self._git("rev-parse", f"{self.ref}:{path}").stdout.strip() or None
        return FileContent(path=path, ref=self.ref, blob_sha=sha, text=shown.stdout)

    def list_commits(
        self, path: str, since: datetime, until: datetime | None = None, limit: int = 10
    ) -> list[CommitInfo]:
        args = ["log", self.ref, f"--since={_iso(since)}", f"-n{max(1, limit)}"]
        if until is not None:
            args.append(f"--until={_iso(until)}")
        out = self._git(*args, "--format=%H%x1f%an%x1f%cI%x1f%s", "--", path)
        if out.returncode != 0:
            raise CodeHostError(f"git log {path}: {out.stderr.strip()}")
        commits = []
        for line in filter(None, out.stdout.splitlines()):
            sha, author, date, subject = line.split("\x1f", 3)
            commits.append(
                CommitInfo(sha=sha, author=author, committed_at=_dt(date), message=subject)
            )
        return commits

    def get_commit(self, sha: str) -> CommitDetail | None:
        out = self._git("show", "--name-only", "--format=%H%x1f%an%x1f%cI%x1f%s", sha)
        if out.returncode != 0:
            return None
        head, *files = out.stdout.splitlines()
        full, author, date, subject = head.split("\x1f", 3)
        return CommitDetail(
            sha=full,
            author=author,
            committed_at=_dt(date),
            message=subject,
            files=[f for f in files if f.strip()],
        )


class FakeCodeHost:
    """In-memory files and commits (tests). Commits are CommitDetail, newest first."""

    source: Literal["fake"] = "fake"

    def __init__(
        self,
        files: dict[str, str] | None = None,
        commits: list[CommitDetail] | None = None,
        ref: str = "main",
    ) -> None:
        self.files = dict(files or {})
        self.commits = list(commits or [])
        self.ref = ref
        self.calls: list[str] = []

    def read_file(self, path: str) -> FileContent | None:
        self.calls.append(f"read_file:{path}")
        if path not in self.files:
            return None
        return FileContent(path=path, ref=self.ref, blob_sha="fake", text=self.files[path])

    def list_commits(
        self, path: str, since: datetime, until: datetime | None = None, limit: int = 10
    ) -> list[CommitInfo]:
        self.calls.append(f"list_commits:{path}")
        prefix = path.rstrip("/") + "/"
        hits = [
            CommitInfo(**c.model_dump(exclude={"files"}))
            for c in self.commits
            if c.committed_at >= since
            and (until is None or c.committed_at <= until)
            and any(f == path or f.startswith(prefix) for f in c.files)
        ]
        return hits[:limit]

    def get_commit(self, sha: str) -> CommitDetail | None:
        self.calls.append(f"get_commit:{sha}")
        return next((c for c in self.commits if c.sha.startswith(sha)), None)


def code_host_from_settings(s: Settings) -> CodeHost | None:
    """The configured code host, or None when none is reachable (logged, never raised)."""
    try:
        if s.code_repo_mode == "github":
            return GitHubMcpCodeHost.from_settings(s)
        return LocalGitCodeHost(Path(s.code_repo_path), "main")
    except Exception as exc:
        log.warning(
            "no code host; continuing without pipeline code",
            extra={"mode": s.code_repo_mode, "error": str(exc)[:300]},
        )
        return None


def close_host(host: CodeHost | None) -> None:
    close = getattr(host, "close", None)
    if callable(close):
        close()
