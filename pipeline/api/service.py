"""What the API does, without HTTP: submit a manual triage, read a run, check health.

A manual triage reuses the incident's identity when one exists: it looks for an open INC
that names the workflow and takes its New Relic issue id (the INC's correlation id).
The run is then named exactly like the automatic one, so triaging a failure that is
already being triaged returns the existing run instead of starting a second one.
"""

from __future__ import annotations

import hashlib
import logging
import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import httpx
from pydantic import BaseModel, Field

from pipeline.catalog import Catalog
from pipeline.clients.argo import ArgoClient
from pipeline.clients.objectstore import ObjectStore
from pipeline.clients.servicenow import ServiceNowClient
from pipeline.models import IssueWebhookPayload
from pipeline.publish.archive import RUN_RE, read_run
from pipeline.triage_submission import ISSUE_ID_PATTERN, MANUAL_PREFIX, build_triage_workflow

log = logging.getLogger("pipeline.api.service")
_ISSUE_ID = re.compile(ISSUE_ID_PATTERN)

NAMESPACE = r"^pl-[a-z0-9][a-z0-9-]{0,40}-ns$"
WORKFLOW = r"^[a-z0-9][a-z0-9-]{0,62}$"


class TriageRequest(BaseModel):
    namespace: str = Field(pattern=NAMESPACE, examples=["pl-freshmart-ns"])
    workflow: str = Field(pattern=WORKFLOW, examples=["sales-forecast-x7k2p"])
    inc_id: str | None = Field(default=None, pattern=r"^INC\d{7,}$")
    team: str | None = Field(default=None, pattern=r"^[a-z][a-z0-9_-]{0,40}$")
    # For a run already deleted from Argo (its logs are still in S3): when it failed.
    failed_at: datetime | None = None


class TriageResponse(BaseModel):
    run_id: str
    created: bool  # False: this failure already had a triage run
    issue_id: str
    inc_id: str | None
    workflow_url: str


class ApiError(Exception):
    def __init__(self, status: int, detail: str) -> None:
        self.status = status
        self.detail = detail
        super().__init__(detail)


def manual_issue_id(workflow: str) -> str:
    issue = f"{MANUAL_PREFIX}{workflow}"
    if len(issue) > 48:
        digest = hashlib.sha256(workflow.encode()).hexdigest()[:8]
        issue = f"{issue[:39].rstrip('-')}-{digest}"
    return issue


@dataclass
class CopilotService:
    argo: ArgoClient
    archive: ObjectStore
    catalog: Catalog
    servicenow: ServiceNowClient | None
    triage_namespace: str = "aiops"
    argo_ui: str = "https://localhost:2746"
    checks: dict[str, Callable[[], str]] | None = None

    # ------------------------------------------------------------------ triage
    def triage(self, req: TriageRequest) -> TriageResponse:
        spec = self.catalog.pipeline_of_workflow(req.workflow)
        if spec is None:
            raise ApiError(422, f"{req.workflow} is not a run of a known pipeline")
        wf = self.argo.get_workflow(req.namespace, req.workflow)
        if wf is None and req.failed_at is None:
            raise ApiError(
                404, f"{req.namespace}/{req.workflow} is not in Argo; give failed_at to "
                "triage it from the archived logs"
            )  # fmt: skip
        status = (wf or {}).get("status") or {}
        if wf is not None and status.get("phase") not in {"Failed", "Error"}:
            raise ApiError(409, f"{req.workflow} is {status.get('phase') or 'pending'}, not failed")
        failed_at = req.failed_at or _ts(status.get("finishedAt")) or datetime.now(timezone.utc)

        inc_id, issue_id = self._incident(req)
        team = f" for team : {req.team}" if req.team else ""
        message = status.get("message") or ""
        payload = IssueWebhookPayload(
            issueId=issue_id,
            title=f"{req.workflow} in {req.namespace} failed{team}",
            description=f"finalMessage: {message}" if message else "",
            state="ACTIVATED",
            createdAt=int(failed_at.timestamp() * 1000),
            incidentId=inc_id,
            entityNames=[req.workflow],
        )
        workflow = build_triage_workflow(payload, self.triage_namespace, "manual")
        result = self.argo.create_workflow(self.triage_namespace, workflow)
        log.info(
            "manual triage",
            extra={"run": result.name, "created": result.created, "inc_id": inc_id},
        )
        return TriageResponse(
            run_id=result.name,
            created=result.created,
            issue_id=issue_id,
            inc_id=inc_id,
            workflow_url=f"{self.argo_ui}/workflows/{self.triage_namespace}/{result.name}",
        )

    def _incident(self, req: TriageRequest) -> tuple[str | None, str]:
        """(INC number, issue id): the existing incident's identity when there is one."""
        if self.servicenow is None:
            return req.inc_id, manual_issue_id(req.workflow)
        try:
            if req.inc_id:
                inc = self.servicenow.get_incident(req.inc_id)
                if inc is None:
                    raise ApiError(404, f"{req.inc_id} not found in ServiceNow")
            else:
                hits = self.servicenow.query(
                    f"active=true^short_descriptionLIKE{req.workflow}^ORDERBYDESCsys_created_on",
                    limit=1,
                )
                inc = hits[0] if hits else None
        except ApiError:
            raise
        except Exception as exc:
            log.warning("ServiceNow lookup failed", extra={"error": str(exc)[:200]})
            return req.inc_id, manual_issue_id(req.workflow)
        if inc is None:
            return None, manual_issue_id(req.workflow)
        issue = inc.correlation_id if _ISSUE_ID.match(inc.correlation_id or "") else ""
        return inc.number, issue or manual_issue_id(req.workflow)

    # ------------------------------------------------------------------ runs
    def run(self, run_id: str) -> dict[str, Any]:
        if not RUN_RE.fullmatch(run_id):
            raise ApiError(422, "not a run id")
        archived = read_run(self.archive, run_id)
        if archived is not None:
            return {"status": "archived", **archived}
        wf = self.argo.get_workflow(self.triage_namespace, run_id)
        if wf is None:
            raise ApiError(404, f"no run {run_id}")
        status = wf.get("status") or {}
        return {
            "run_id": run_id,
            "status": (status.get("phase") or "Pending").lower(),
            "message": status.get("message"),
            "workflow_url": f"{self.argo_ui}/workflows/{self.triage_namespace}/{run_id}",
        }

    # ------------------------------------------------------------------ health
    def health(self) -> tuple[bool, dict[str, str]]:
        results: dict[str, str] = {}
        for name, check in (self.checks or {}).items():
            try:
                results[name] = check()
            except Exception as exc:
                results[name] = f"error: {type(exc).__name__}: {str(exc)[:160]}"
        critical = ("argo", "s3")
        ok = all(not results.get(c, "ok").startswith("error") for c in critical)
        return ok, results


def _ts(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value.replace("Z", "+00:00")) if value else None


def http_check(url: str, timeout: float = 3.0) -> Callable[[], str]:
    """Any HTTP answer below 500 means the server is up (MCP endpoints answer 4xx to GET)."""

    def check() -> str:
        response = httpx.get(url, timeout=timeout)
        if response.status_code >= 500:
            raise RuntimeError(f"HTTP {response.status_code}")
        return "ok"

    return check


def health_url(mcp_url: str) -> str:
    """Our servers have /healthz next to /mcp; others are probed at their MCP URL."""
    return (
        re.sub(r"/mcp/?$", "/healthz", mcp_url) if mcp_url.rstrip("/").endswith("/mcp") else mcp_url
    )
