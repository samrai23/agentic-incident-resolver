"""Code hosts, locate_code and deploy correlation (BUILD_SPEC 12.5)."""

from __future__ import annotations

import json
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from test_collector_fixtures import _collect

from pipeline.catalog import get_catalog
from pipeline.clients.argo import FakeArgoClient
from pipeline.clients.mcp_client import McpCallResult, McpResource
from pipeline.code.host import (
    CommitDetail,
    FakeCodeHost,
    GitHubMcpCodeHost,
    LocalGitCodeHost,
    MissingGitHubTools,
    discover_tools,
)
from pipeline.code.locate import locate_code
from pipeline.evidence.deploys import deploy_correlation, failure_started

ROOT = Path(__file__).resolve().parents[2]
SAMPLE = ROOT / "sample-pipelines"
UTC = timezone.utc


def sample_files(*paths: str) -> dict[str, str]:
    return {p: (SAMPLE / p).read_text(encoding="utf-8") for p in paths}


# ------------------------------------------------------------------ tool discovery
def test_discovery_maps_helpers_and_names_every_missing_one() -> None:
    names = {"get_file_contents", "list_commits", "get_commit", "issue_write", "create_branch"}
    assert discover_tools(names) == {
        "read_file": "get_file_contents",
        "list_commits": "list_commits",
        "get_commit": "get_commit",
    }
    assert discover_tools(names, ["create_issue"]) == {"create_issue": "issue_write"}
    with pytest.raises(MissingGitHubTools) as err:
        discover_tools({"get_file_contents"}, ["read_file", "list_commits", "put_file"])
    assert set(err.value.missing) == {"list_commits", "put_file"}
    assert "create_or_update_file" in str(err.value)


class FakeGitHubMcp:
    """Answers like github-mcp-server v2.3.0 (shapes captured from the real server)."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict]] = []

    def tool_names(self) -> set[str]:
        return {"get_file_contents", "list_commits", "get_commit"}

    def call_tool(self, name: str, args: dict) -> McpCallResult:
        self.calls.append((name, args))
        commit = {
            "sha": "a" * 40,
            "commit": {
                "message": "refactor(x): rename\n\nbody",
                "author": {
                    "name": "Dev One",
                    "email": "dev@example.com",
                    "date": "2026-12-12T13:00:00Z",
                },
                "committer": {
                    "name": "Dev One",
                    "email": "dev@example.com",
                    "date": "2026-12-12T13:01:00Z",
                },
            },
            "author": {"login": "devone"},
        }
        if name == "get_file_contents":
            if args["path"] == "missing.py":
                return McpCallResult(text="Failed to get file contents.", is_error=True)
            return McpCallResult(
                text="successfully downloaded text file (SHA: f966089e0d90)",
                is_error=False,
                resources=[McpResource(uri="repo://x", text="line1\nline2\n")],
            )
        if name == "list_commits":
            return McpCallResult(text=json.dumps([commit]), is_error=False)
        if name == "get_commit":
            body = commit | {"files": [{"filename": "sales_forecast/feature_builder.py"}]}
            return McpCallResult(text=json.dumps(body), is_error=False)
        raise AssertionError(name)


def test_github_host_reads_through_the_mcp_tools() -> None:
    mcp = FakeGitHubMcp()
    host = GitHubMcpCodeHost(mcp, "owner", "repo", "pipelines")  # type: ignore[arg-type]
    f = host.read_file("sales_forecast/feature_builder.py")
    assert f is not None and f.text == "line1\nline2\n" and f.blob_sha == "f966089e0d90"
    assert mcp.calls[0][1] == {
        "owner": "owner",
        "repo": "repo",
        "path": "sales_forecast/feature_builder.py",
        "ref": "refs/heads/pipelines",
    }
    assert host.read_file("missing.py") is None
    since = datetime(2026, 12, 1, tzinfo=UTC)
    [c] = host.list_commits("sales_forecast", since, since + timedelta(days=30))
    assert c.author == "Dev One" and c.message == "refactor(x): rename"  # name, never e-mail
    assert (
        mcp.calls[-1][1]["sha"] == "pipelines"
        and mcp.calls[-1][1]["since"] == "2026-12-01T00:00:00Z"
    )
    detail = host.get_commit("a" * 40)
    assert detail is not None and detail.files == ["sales_forecast/feature_builder.py"]
    assert mcp.calls[-1][1]["detail"] == "stats"


def _git(repo: Path, *args: str, date: str | None = None) -> str:
    env = None
    if date:
        import os

        env = {**os.environ, "GIT_AUTHOR_DATE": date, "GIT_COMMITTER_DATE": date}
    return subprocess.run(
        ["git", "-C", str(repo), *args], capture_output=True, text=True, check=True, env=env
    ).stdout.strip()


def test_local_git_host(tmp_path) -> None:
    repo = tmp_path / "r"
    (repo / "sales_forecast").mkdir(parents=True)
    _git(tmp_path, "init", "-b", "main", str(repo))
    _git(repo, "config", "user.name", "Robin Vale")
    _git(repo, "config", "user.email", "robin@example.com")
    (repo / "sales_forecast" / "a.py").write_text("x = 1\n", encoding="utf-8")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-m", "init", date="2026-12-01T10:00:00+00:00")
    (repo / "sales_forecast" / "a.py").write_text("x = 2\n", encoding="utf-8")
    (repo / "other.txt").write_text("o", encoding="utf-8")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-m", "change a", date="2026-12-10T10:00:00+00:00")
    host = LocalGitCodeHost(repo)
    assert host.read_file("sales_forecast/a.py").text == "x = 2\n"  # type: ignore[union-attr]
    assert host.read_file("nope.py") is None
    since = datetime(2026, 12, 5, tzinfo=UTC)
    [c] = host.list_commits("sales_forecast", since)
    assert c.message == "change a" and c.author == "Robin Vale"
    assert host.list_commits("sales_forecast", since, datetime(2026, 12, 9, tzinfo=UTC)) == []
    detail = host.get_commit(c.sha)
    assert detail is not None and sorted(detail.files) == ["other.txt", "sales_forecast/a.py"]


# ------------------------------------------------------------------ locate_code
def test_locate_code_centres_on_the_innermost_frame() -> None:
    failure = _collect("zero_baseline", "api")
    host = FakeCodeHost(sample_files("promo_uplift/uplift_calc.py", "common/runtime.py"))
    snippets = locate_code(failure, get_catalog(), host, window=5)
    assert [s.path for s in snippets] == ["promo_uplift/uplift_calc.py", "common/runtime.py"]
    calc = snippets[0]
    assert (calc.start_line, calc.end_line) == (9, 19)  # innermost frame: line 14 (+/- 5)
    assert calc.focus_lines == [14, 19]
    assert "\n14 | " in calc.text and calc.text.startswith(" 9 | ")
    assert calc.ref_id == "code:promo_uplift/uplift_calc.py#L9-L19"


def test_locate_code_without_a_traceback_uses_the_step_file() -> None:
    failure = _collect("oom", "api")
    assert failure.stack_frames == []
    host = FakeCodeHost(sample_files("sales_forecast/train_model.py"))
    [s] = locate_code(failure, get_catalog(), host, window=60)
    assert s.path == "sales_forecast/train_model.py" and s.start_line == 1 and s.focus_lines == []


def test_locate_code_without_a_host_or_a_file() -> None:
    failure = _collect("bad_deploy", "api")
    assert locate_code(failure, get_catalog(), None) == []
    assert locate_code(failure, get_catalog(), FakeCodeHost({})) == []


# ------------------------------------------------------------------ deploy correlation
def _wf(name: str, phase: str, start: datetime, end: datetime) -> dict:
    return {
        "metadata": {
            "name": name,
            "labels": {"incident-copilot/pipeline": "sales-forecast"},
            "creationTimestamp": start.isoformat(),
        },
        "status": {
            "phase": phase,
            "startedAt": start.isoformat().replace("+00:00", "Z"),
            "finishedAt": end.isoformat().replace("+00:00", "Z"),
        },
    }


def _commit(sha: str, at: datetime, files: list[str], msg: str = "change") -> CommitDetail:
    return CommitDetail(sha=sha, author="Robin Vale", committed_at=at, message=msg, files=files)


def test_deploy_correlation_finds_commits_since_the_last_good_run() -> None:
    failure = _collect("bad_deploy", "api")
    failed_at = failure_started(failure)
    good_start = failed_at - timedelta(hours=2)
    argo = FakeArgoClient()
    ns = failure.inc_context.namespace
    argo.workflows[(ns, "sales-forecast-good1")] = _wf(
        "sales-forecast-good1", "Succeeded", good_start, good_start + timedelta(minutes=3)
    )
    argo.workflows[(ns, "sales-forecast-old")] = _wf(
        "sales-forecast-old",
        "Succeeded",
        good_start - timedelta(days=1),
        good_start - timedelta(days=1),
    )
    host = FakeCodeHost(
        commits=[
            _commit("c" * 40, failed_at + timedelta(minutes=1), ["sales_forecast/x.py"], "after"),
            _commit(
                "b" * 40,
                failed_at - timedelta(minutes=30),
                ["sales_forecast/feature_builder.py", "README.md"],
                "refactor(sales_forecast): naming",
            ),
            _commit("a" * 40, good_start - timedelta(hours=1), ["sales_forecast/y.py"], "before"),
            _commit("d" * 40, failed_at - timedelta(minutes=20), ["promo_uplift/z.py"], "other"),
        ]
    )
    deploys, note = deploy_correlation(failure, get_catalog(), host, argo)
    assert [d.sha for d in deploys] == ["b" * 40]
    assert deploys[0].files == ["sales_forecast/feature_builder.py"]  # pipeline dir only
    assert deploys[0].author == "Robin Vale" and "last successful run" in note


def test_deploy_correlation_falls_back_to_a_lookback_window() -> None:
    failure = _collect("bad_deploy", "api")
    failed_at = failure_started(failure)
    host = FakeCodeHost(
        commits=[_commit("e" * 40, failed_at - timedelta(days=2), ["sales_forecast/a.py"])]
    )
    deploys, note = deploy_correlation(
        failure, get_catalog(), host, FakeArgoClient(), lookback_days=7
    )
    assert len(deploys) == 1 and "7-day lookback" in note
    assert deploy_correlation(failure, get_catalog(), host, None, lookback_days=1)[0] == []
    assert deploy_correlation(failure, get_catalog(), None, None) == ([], "no code host configured")
