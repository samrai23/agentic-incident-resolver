"""Deploy correlation: what changed in the pipeline's code since it last worked.

BUILD_SPEC 12.5: commits on the deployed branch that touch the failing pipeline's
directory since its last **successful** run (from Argo), up to when the failing run
started, capped at 10. Without a known successful run the window falls back to
`deploy_lookback_days` before the failure.

A run that succeeded started from code synced before it began, so a commit after that
start is a candidate; a commit after the failing run started cannot have caused it.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

from pipeline.catalog import Catalog
from pipeline.clients.argo import ArgoClient
from pipeline.code.host import CodeHost
from pipeline.models import DeployChange, WorkflowFailure

log = logging.getLogger("pipeline.evidence.deploys")

PIPELINE_LABEL = "incident-copilot/pipeline"
MAX_DEPLOYS = 10


def _ts(value: str | None) -> datetime | None:
    if not value:
        return None
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def failure_started(failure: WorkflowFailure) -> datetime:
    """When the failing run's code was already fixed: its first failed node's start."""
    starts = [n.started_at for n in failure.failed_nodes if n.started_at is not None]
    return min(starts) if starts else failure.inc_context.opened_at


def last_success(
    argo: ArgoClient | None, namespace: str, pipeline: str, before: datetime
) -> datetime | None:
    """Start time of the newest Succeeded run of `pipeline` that finished before `before`."""
    if argo is None:
        return None
    try:
        runs = argo.list_workflows(namespace, f"{PIPELINE_LABEL}={pipeline}", 50)
    except Exception as exc:
        log.warning("cannot list runs", extra={"namespace": namespace, "error": str(exc)[:200]})
        return None
    best: datetime | None = None
    for wf in runs:
        status = wf.get("status") or {}
        started, finished = _ts(status.get("startedAt")), _ts(status.get("finishedAt"))
        if status.get("phase") != "Succeeded" or started is None or finished is None:
            continue
        if finished <= before and (best is None or started > best):
            best = started
    return best


def deploy_correlation(
    failure: WorkflowFailure,
    catalog: Catalog,
    host: CodeHost | None,
    argo: ArgoClient | None,
    *,
    lookback_days: int = 7,
) -> tuple[list[DeployChange], str]:
    """(changes, note). Changes list only files under the pipeline's directory."""
    if host is None:
        return [], "no code host configured"
    ctx = failure.inc_context
    spec = catalog.pipelines.get(ctx.pipeline or "") or catalog.pipeline_of_workflow(
        ctx.workflow_run or ""
    )
    if spec is None or not ctx.namespace:
        return [], "unknown pipeline"
    until = failure_started(failure)
    since = last_success(argo, ctx.namespace, spec.name, until)
    basis = "last successful run"
    if since is None:
        since = until - timedelta(days=lookback_days)
        basis = f"{lookback_days}-day lookback (no successful run on record)"
    directory = spec.repo_dir.rstrip("/")
    try:
        commits = host.list_commits(directory, since, until, MAX_DEPLOYS)
    except Exception as exc:
        log.warning("deploy correlation failed", extra={"error": str(exc)[:300]})
        return [], f"commit history unavailable: {str(exc)[:120]}"

    changes: list[DeployChange] = []
    for commit in commits[:MAX_DEPLOYS]:
        detail = host.get_commit(commit.sha)
        files = [f for f in (detail.files if detail else []) if f.startswith(directory + "/")]
        changes.append(
            DeployChange(
                sha=commit.sha,
                author=commit.author,
                committed_at=commit.committed_at,
                message=commit.message,
                files=files,
            )
        )
    note = (
        f"{len(changes)} commit(s) to {directory}/ on {host.ref} between "
        f"{since.isoformat()} ({basis}) and {until.isoformat()}"
    )
    log.info("deploy correlation", extra={"commits": [c.sha[:7] for c in changes], "basis": basis})
    return changes, note
