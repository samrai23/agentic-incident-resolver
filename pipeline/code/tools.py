"""Read-only pipeline-code tools bound to one repository and branch.

The same three tools serve the ReAct agent (as LangChain tools) and HolmesGPT (as the
in-process `pipeline_code` MCP server). They are bound to the deployed repo and branch, so
the model never sees, or chooses, which repository it reads; paths outside the catalogued
pipeline directories and `common/` are refused.
"""

from __future__ import annotations

import logging
from datetime import timedelta

from pipeline.catalog import Catalog
from pipeline.code.host import CodeHost
from pipeline.code.locate import SHARED_DIRS, number_lines
from pipeline.llm.budget import utc_now

log = logging.getLogger("pipeline.code.tools")

MAX_LINES = 200

READ_DESCRIPTION = (
    "Read a pipeline source file at the deployed branch, with line numbers. Optional "
    "start_line/end_line (max 200 lines per call)."
)
COMMITS_DESCRIPTION = (
    "Recent commits on the deployed branch touching a pipeline directory (e.g. its package dir)."
)
COMMIT_DESCRIPTION = "One commit of the pipeline code: message, author, files changed."


class PipelineCodeTools:
    def __init__(self, host: CodeHost, catalog: Catalog | None = None) -> None:
        self.host = host
        self.catalog = catalog
        self.code_read = False  # some source text was returned to the model

    @property
    def record_prefix(self) -> str:
        return "github" if self.host.source == "github" else "git"

    @staticmethod
    def clean(path: str) -> str:
        return str(path or "").strip().lstrip("/").removeprefix("code/")

    def allowed(self, path: str) -> bool:
        path = self.clean(path)
        if not path or ".." in path.split("/"):
            return False
        dirs = (
            [p.repo_dir.rstrip("/") + "/" for p in self.catalog.pipelines.values()]
            if self.catalog
            else []
        )
        return path.startswith(tuple(dirs) + SHARED_DIRS) if dirs else True

    def read_file(
        self, path: str, start_line: int | None = None, end_line: int | None = None
    ) -> str:
        path = self.clean(path)
        if not self.allowed(path):
            return f"ERROR: {path!r} is not a pipeline source file"
        content = self.host.read_file(path)
        if content is None:
            return f"ERROR: {path} not found on {self.host.ref}"
        lines = content.text.splitlines()
        start = max(1, int(start_line or 1))
        end = min(len(lines), int(end_line or start + MAX_LINES - 1), start + MAX_LINES - 1)
        if start > len(lines):
            return f"ERROR: {path} has only {len(lines)} lines"
        self.code_read = True
        return f"{path} @ {self.host.ref} lines {start}-{end}:\n" + number_lines(
            lines[start - 1 : end], start
        )

    def list_commits(self, path: str, days: int | None = None) -> str:
        path = self.clean(path).rstrip("/")
        if not self.allowed(path + "/x.py"):
            return f"ERROR: {path!r} is not a pipeline directory"
        days = max(1, min(int(days or 14), 90))
        found = self.host.list_commits(path, utc_now() - timedelta(days=days), None, 20)
        if not found:
            return f"no commits to {path} on {self.host.ref} in the last {days} days"
        return "\n".join(
            f"{c.sha[:7]} {c.committed_at.isoformat()} {c.author}: {c.message}" for c in found
        )

    def get_commit(self, sha: str) -> str:
        sha = str(sha or "").strip()
        if not sha or not all(ch in "0123456789abcdefABCDEF" for ch in sha):
            return "ERROR: expected a commit sha"
        detail = self.host.get_commit(sha)
        if detail is None:
            return "ERROR: commit not found"
        return (
            f"{detail.sha[:7]} {detail.committed_at.isoformat()} {detail.author}: "
            f"{detail.message}\nfiles: {', '.join(detail.files)}"
        )
