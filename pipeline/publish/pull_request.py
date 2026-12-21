"""Draft PRs, behind a gate (BUILD_SPEC 13.3). Every condition must hold:

* category `code_defect`, and confidence >= PR_CONFIDENCE_THRESHOLD;
* a `code_change` for a `.py` file inside the failing pipeline's directory;
* the new file is under PR_MAX_LINES lines and parses (`ast.parse`);
* against the deployed file: it differs, and it still defines every top-level function
  and class (a model shown 60 lines of a file must not return a truncated copy of it).

Branch `copilot/<INC or issue>`, always a draft, title `[copilot] ...`, against the
deployed pipelines branch. Re-running reuses the open PR; a PR a person closed is left
closed. INC numbers repeat across ServiceNow instances, so each PR body carries a marker
with the New Relic issue id, and a branch that belongs to another issue gets a suffix.
"""

from __future__ import annotations

import ast
import logging
import re
from dataclasses import dataclass

from pipeline.catalog import Catalog
from pipeline.code.github_writer import RepoWriter
from pipeline.investigation.merger import repo_dir_of
from pipeline.models import CodeChange, InvestigateOutput, PullRequestRef, WorkflowFailure
from pipeline.publish import text

log = logging.getLogger("pipeline.publish.pull_request")


@dataclass(frozen=True)
class PrOutcome:
    pr: PullRequestRef | None
    branch: str | None
    reason: str | None  # why there is no PR


def gate(
    out: InvestigateOutput,
    failure: WorkflowFailure,
    catalog: Catalog,
    *,
    threshold: float,
    max_lines: int,
) -> tuple[CodeChange | None, str | None]:
    """(change to propose, or None and why not). Only facts from the diagnosis itself."""
    rca = out.rca
    if rca is None:
        return None, "no diagnosis"
    if rca.category != "code_defect":
        return None, f"category is {rca.category}, not code_defect"
    if rca.confidence < threshold:
        return None, f"confidence {rca.confidence:.2f} is below {threshold:.2f}"
    change = rca.code_change
    if change is None:
        return None, "the diagnosis proposes no code change"
    repo_dir = repo_dir_of(failure, catalog)
    path = change.path
    if not repo_dir or not path.startswith(repo_dir + "/") or ".." in path.split("/"):
        return None, f"{path} is outside the pipeline's directory {repo_dir or '?'}/"
    if not path.endswith(".py"):
        return None, f"{path} is not a Python file"
    lines = len(change.new_content.splitlines())
    if lines >= max_lines:
        return None, f"the new file has {lines} lines (limit {max_lines})"
    try:
        ast.parse(change.new_content)
    except SyntaxError as exc:
        return None, f"the new content does not parse: {exc.msg}"
    return change, None


def top_level_names(source: str) -> set[str]:
    tree = ast.parse(source)
    return {
        n.name
        for n in tree.body
        if isinstance(n, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef)
    }


def compare(current: str, new: str) -> str | None:
    """Why the new file must not replace the deployed one, or None."""
    if current.strip() == new.strip():
        return "the deployed file already has this content"
    try:
        lost = top_level_names(current) - top_level_names(new)
    except SyntaxError:
        return None  # the deployed file is broken; the new one parses (checked by the gate)
    if lost:
        return f"the new file drops {', '.join(sorted(lost))}: probably truncated"
    return None


def marker(nr_issue_id: str) -> str:
    return f"<!-- incident-copilot issue={nr_issue_id} -->"


def branch_for(out: InvestigateOutput) -> str:
    who = re.sub(r"[^A-Za-z0-9-]", "-", text.inc_or_issue(out))[:60].strip("-")
    return f"copilot/{who}"


def suspected_commits(
    failure: WorkflowFailure, path: str, writer: RepoWriter
) -> list[tuple[str, str]]:
    """Deploys since the last good run that touched the changed file (bad deploys)."""
    return [(d.sha, writer.commit_url(d.sha)) for d in failure.recent_deploys if path in d.files]


def open_draft_pr(
    writer: RepoWriter,
    out: InvestigateOutput,
    failure: WorkflowFailure,
    change: CodeChange,
    *,
    ticket_url: str | None,
) -> PrOutcome:
    issue = out.incident.nr_issue_id
    mark = marker(issue)
    branch = branch_for(out)
    existing = writer.find_pull_requests(branch)
    if existing and not any(mark in pr.body for pr in existing):
        branch = f"{branch}-{re.sub(r'[^A-Za-z0-9]', '', issue)[:8].lower()}"
        existing = writer.find_pull_requests(branch)
    mine = [pr for pr in existing if mark in pr.body]
    if any(pr.state == "open" for pr in mine):
        pr = next(pr for pr in mine if pr.state == "open")
        return PrOutcome(pr, branch, None)
    if mine:
        return PrOutcome(None, branch, f"PR {mine[0].url} was closed by a person; not reopened")

    deployed = writer.read_file(change.path, writer.base)
    if deployed is None:
        return PrOutcome(None, branch, f"{change.path} is not on {writer.base}")
    why_not = compare(deployed.text, change.new_content)
    if why_not:
        return PrOutcome(None, branch, why_not)

    content = change.new_content.rstrip("\n") + "\n"
    writer.create_branch(branch)
    on_branch = writer.read_file(change.path, branch)
    if on_branch is None or on_branch.text != content:
        pipeline = text.pipeline_name(out)
        writer.put_file(
            change.path,
            content,
            branch,
            text.one_line(f"fix({pipeline}): {change.description}", 100),
            on_branch.blob_sha if on_branch else None,
        )
    body = text.pr_body(
        out,
        path=change.path,
        description=change.description,
        ticket_url=ticket_url,
        commits=suspected_commits(failure, change.path, writer),
        marker=mark,
    )
    pr = writer.open_draft_pr(branch, text.pr_title(out, change.description), body)
    log.info("draft PR opened", extra={"pr": pr.url, "branch": branch, "path": change.path})
    return PrOutcome(pr, branch, None)
