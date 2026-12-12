"""Data contracts between modules (BUILD_SPEC section 6, plus the phase 2 wire formats).

Every boundary (step → step, client → caller, mock → client) passes one of these models;
no raw dicts cross a module boundary.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

Category = Literal[
    "data_issue",
    "schema_change",
    "resource_limits",
    "code_defect",
    "dependency_outage",
    "access_permissions",
    "platform_infra",
    "unknown",
]


# =========================================================================== section 6
class IncidentContext(BaseModel):
    run_id: str
    source: Literal["newrelic", "newrelic_mock", "manual"]
    source_issue_id: str
    inc_number: str | None  # ServiceNow INC
    title: str
    description: str
    workflow_name: str | None  # "sales-forecast-x7k2p"
    namespace: str | None  # "pl-freshmart-ns"
    client: str | None
    team: str | None
    pipeline: str | None
    created_at: datetime


class FailedNode(BaseModel):
    node_id: str
    step: str
    template: str
    phase: Literal["Failed", "Error"]
    exit_code: int | None
    termination_reason: str | None  # "OOMKilled", "Error", …
    message: str | None
    attempt: int
    started_at: datetime | None
    finished_at: datetime | None
    log_key: str | None


class DataQualityFinding(BaseModel):
    table: str
    check: Literal["freshness", "missing_periods", "row_count", "nulls", "schema_diff"]
    passed: bool
    detail: str


class DeployChange(BaseModel):
    sha: str
    author: str
    committed_at: datetime
    message: str
    files: list[str]  # only files under the failing pipeline's dir


class FailureEvidence(BaseModel):
    source: Literal["argo_api", "s3_archive"]
    workflow_phase: str | None
    final_message: str | None
    failed_nodes: list[FailedNode]
    primary: FailedNode | None
    failure_kind: Literal["python_exception", "oom_killed", "image_pull", "timeout", "unknown"]
    error_signature: str = Field(max_length=4000)  # normalised
    log_excerpt: str = Field(max_length=8000)
    stack_files: list[str]
    data_quality: list[DataQualityFinding]
    recent_deploys: list[DeployChange]


class HistoricalIncident(BaseModel):
    inc_id: str
    created_at: datetime
    pipeline: str | None
    failed_step: str | None
    error_signature: str
    root_cause_category: str
    rca: str
    steps_to_resolve: str
    dense_cosine: float
    fused_score: float


class CodeChange(BaseModel):
    path: str
    description: str
    new_content: str


class Diagnosis(BaseModel):
    path: Literal["one_shot", "holmes", "react", "none"]
    similarity: float | None  # dense cosine of the top hit
    root_cause: str
    category: Category
    failed_step: str
    evidence_refs: list[str]
    similar_incidents: list[str]
    recommended_fix: str
    code_change: CodeChange | None
    confidence: float = Field(ge=0, le=1)
    needs_human: bool
    llm_calls: int
    tool_calls: list[str]  # MCP tools used (novel path)


class ActionResult(BaseModel):
    archive_uri: str | None
    notification: str | None
    servicenow_updated: bool
    ticket_url: str | None
    ticket_system: Literal["jira", "github_issues", "none"]
    pr_url: str | None
    skipped: dict[str, str]  # action → reason


# =========================================================================== phase 2 wire formats
def _epoch_ms(value: Any) -> int:
    """Accept epoch ms (NR's format), epoch seconds, or an ISO timestamp."""
    if isinstance(value, bool):
        raise ValueError("createdAt must be a timestamp")
    if isinstance(value, int | float):
        return int(value if value > 10**11 else value * 1000)
    if isinstance(value, str) and value.strip():
        text = value.strip()
        if text.isdigit():
            return _epoch_ms(int(text))
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp() * 1000)
    raise ValueError("createdAt must be a timestamp")


def _as_text(value: Any) -> str:
    """NerdGraph returns title/description as `[String!]`; webhooks send a string."""
    if value is None:
        return ""
    if isinstance(value, list):
        return "\n".join(str(v) for v in value if v is not None)
    return str(value)


class ArgoWorkflowFailureEvent(BaseModel):
    """One custom event pushed by a pipeline's exit handler to the Event API."""

    model_config = ConfigDict(populate_by_name=True)

    event_type: Literal["ArgoWorkflowFailure"] = Field(
        default="ArgoWorkflowFailure", alias="eventType"
    )
    workflow_name: str = Field(alias="workflowName", min_length=1)
    namespace: str = Field(min_length=1)
    team: str = ""
    client: str = ""
    pipeline: str = ""
    final_message: str = Field(default="", alias="finalMessage", max_length=4096)
    workflow_status: str = Field(default="Failed", alias="workflowStatus")


class IssueWebhookPayload(BaseModel):
    """Body of the issue webhook (New Relic workflow → Argo Events EventSource)."""

    model_config = ConfigDict(populate_by_name=True, extra="ignore")

    issue_id: str = Field(alias="issueId", min_length=1)
    title: str
    description: str = ""
    state: str
    created_at: int = Field(alias="createdAt")  # epoch ms
    inc_number: str | None = Field(default=None, alias="incNumber")
    entity_names: list[str] = Field(default_factory=list, alias="entityNames")

    @field_validator("created_at", mode="before")
    @classmethod
    def _created(cls, v: Any) -> int:
        return _epoch_ms(v)

    @field_validator("title", "description", mode="before")
    @classmethod
    def _text(cls, v: Any) -> str:
        return _as_text(v)

    @field_validator("inc_number", mode="before")
    @classmethod
    def _inc(cls, v: Any) -> str | None:
        return str(v).strip() or None if v is not None else None

    @classmethod
    def parse_param(cls, raw: str) -> IssueWebhookPayload:
        """Parse the `issue_payload` workflow parameter (JSON, possibly double-encoded)."""
        value: Any = raw
        for _ in range(3):
            if not isinstance(value, str):
                break
            value = json.loads(value)
        return cls.model_validate(value)

    @property
    def created_dt(self) -> datetime:
        return datetime.fromtimestamp(self.created_at / 1000, tz=timezone.utc)

    def wire(self) -> dict[str, Any]:
        return self.model_dump(by_alias=True)


class NewRelicIssue(BaseModel):
    """An AI issue as returned by NerdGraph (`actor.account.aiIssues.issues.issues[]`)."""

    model_config = ConfigDict(populate_by_name=True, extra="ignore")

    issue_id: str = Field(alias="issueId")
    title: str
    description: str = ""
    state: str
    priority: str | None = None
    created_at: int = Field(alias="createdAt")
    entity_names: list[str] = Field(default_factory=list, alias="entityNames")

    @field_validator("title", "description", mode="before")
    @classmethod
    def _text(cls, v: Any) -> str:
        return _as_text(v)

    @field_validator("created_at", mode="before")
    @classmethod
    def _created(cls, v: Any) -> int:
        return _epoch_ms(v)

    @field_validator("entity_names", mode="before")
    @classmethod
    def _entities(cls, v: Any) -> list[str]:
        return [str(x) for x in (v or [])]

    def to_webhook(self, inc_number: str | None = None) -> IssueWebhookPayload:
        return IssueWebhookPayload(
            issueId=self.issue_id,
            title=self.title,
            description=self.description,
            state=self.state,
            createdAt=self.created_at,
            incNumber=inc_number,
            entityNames=self.entity_names,
        )


class SNIncident(BaseModel):
    """The `incident` fields this project reads/writes through the Table API."""

    model_config = ConfigDict(extra="ignore")

    sys_id: str
    number: str
    short_description: str = ""
    description: str = ""
    state: str = "1"
    severity: str = ""
    correlation_id: str = ""
    close_code: str = ""
    close_notes: str = ""
    work_notes: str = ""
    u_root_cause_category: str | None = None
    u_steps_to_resolve: str | None = None
    u_ai_suggested_rca: str | None = None
    sys_created_on: str = ""
    sys_updated_on: str = ""

    @property
    def resolved(self) -> bool:
        return self.state in {"6", "7"}


class SNIncidentCreate(BaseModel):
    short_description: str = Field(min_length=1, max_length=160)
    description: str = ""
    severity: str = "2"
    impact: str = "2"
    urgency: str = "2"
    correlation_id: str = ""
    correlation_display: str = ""
    caller_id: str = ""
    assignment_group: str = ""
    category: str = "software"


# =========================================================================== triage step artifacts
class StepOutput(BaseModel):
    """Common envelope of evidence.json / diagnosis.json / actions.json."""

    run_id: str
    step: Literal["collect", "investigate", "publish"]
    stage: Literal["stub", "real"] = "stub"
    produced_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    notes: list[str] = Field(default_factory=list)


class CollectOutput(StepOutput):
    step: Literal["collect"] = "collect"
    incident: IncidentContext
    payload: IssueWebhookPayload
    evidence: FailureEvidence | None = None


class InvestigateOutput(StepOutput):
    step: Literal["investigate"] = "investigate"
    incident: IncidentContext
    diagnosis: Diagnosis | None = None


class PublishOutput(StepOutput):
    step: Literal["publish"] = "publish"
    incident: IncidentContext
    actions: ActionResult
