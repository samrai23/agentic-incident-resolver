"""Data contracts between modules (v3 names; BUILD_SPEC section 6 and 2a).

Every boundary (step → step, client → caller, mock → client) passes one of these models;
no raw dicts cross a module boundary.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any, Literal

from pydantic import AliasChoices, BaseModel, ConfigDict, Field, field_validator

__all__ = [
    "ActionResult",
    "ArchivePointer",
    "ArgoWorkflowFailureEvent",
    "Category",
    "CodeChange",
    "CodeSnippet",
    "DataQualityFinding",
    "DeployChange",
    "EnrichedIncident",
    "EnrichmentStatus",
    "FailedNode",
    "FailureKind",
    "FetchContextOutput",
    "HistoricalIncident",
    "IncidentContext",
    "InvestigateOutput",
    "IssueWebhookPayload",
    "KbIncident",
    "KbManifest",
    "MergeFanoutOutput",
    "NewRelicIssue",
    "Notification",
    "ParseIncOutput",
    "PullRequestRef",
    "RCADraft",
    "RCAResponse",
    "RetrieveOutput",
    "RouteDecision",
    "SNIncident",
    "SNIncidentCreate",
    "SNJournalEntry",
    "ScoreRouteOutput",
    "StackFrame",
    "StepName",
    "StepOutput",
    "TicketDraft",
    "TicketRef",
    "TicketSystem",
    "WorkflowFailure",
]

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


# =========================================================================== core models
# Names follow the v3 production design (IncidentContext, WorkflowFailure, RCAResponse);
# they are Pydantic models rather than dataclasses so every boundary is validated.
class IncidentContext(BaseModel):
    """One incident as the triage pipeline sees it (built by step0 from the webhook)."""

    run_id: str
    source: Literal["newrelic", "newrelic_mock", "manual"]
    nr_issue_id: str  # New Relic issue id (the dedupe key of a triage run)
    nr_alert_id: str | None = None  # alert policy id/name, when the webhook carries it
    inc_id: str | None  # ServiceNow INC number, e.g. INC0012345
    short_desc: str
    description: str
    workflow_run: str | None  # "sales-forecast-x7k2p"
    namespace: str | None  # "pl-freshmart-ns"
    client: str | None
    team: str | None
    pipeline: str | None
    opened_at: datetime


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
    pod_name: str | None = None
    log_key: str | None  # S3 key of the archived main.log


class DataQualityFinding(BaseModel):
    table: str
    check: Literal[
        "freshness", "missing_periods", "row_count", "nulls", "schema_diff", "value_range"
    ]
    passed: bool
    detail: str


class DeployChange(BaseModel):
    sha: str
    author: str
    committed_at: datetime
    message: str
    files: list[str]  # only files under the failing pipeline's dir


FailureKind = Literal["python_exception", "oom_killed", "image_pull", "timeout", "unknown"]


class StackFrame(BaseModel):
    """One frame of our own code (under /code/) in the failing traceback."""

    file: str  # repo-relative, e.g. "sales_forecast/feature_builder.py"
    line: int = Field(ge=1)
    func: str


class WorkflowFailure(BaseModel):
    """All evidence for one failed pipeline run (step1 output; the RCA input).

    Built from an allow-list of fields only: never workflow arguments, labels or
    annotations.
    """

    inc_context: IncidentContext
    source: Literal["argo_api", "s3_archive", "none"]
    workflow_phase: str | None
    final_message: str | None
    failed_nodes: list[FailedNode]
    primary: FailedNode | None
    failed_step: str  # primary step, "" when nothing failed visibly
    failed_pod: str | None
    failure_kind: FailureKind
    error_signature: str = Field(max_length=4000)  # normalised
    traceback: str = Field(max_length=8000)  # LLM context window (header + log excerpt)
    error_lines: list[str]
    warn_lines: list[str]
    stack_files: list[str]
    stack_frames: list[StackFrame] = Field(default_factory=list)  # innermost last
    log_path: str | None  # s3://… of the primary node's log
    data_quality: list[DataQualityFinding]
    recent_deploys: list[DeployChange]
    enriched_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


class HistoricalIncident(BaseModel):
    """One knowledge-base hit (the retriever's answer to "have we seen this before?")."""

    inc_id: str
    created_at: datetime
    pipeline: str | None
    failed_step: str | None
    error_signature: str
    root_cause_category: str  # Category slug, e.g. "schema_change"
    rca: str
    steps_to_resolve: str
    dense_cosine: float  # cosine of query vs document (the router's similarity)
    fused_score: float  # reciprocal-rank fusion of dense + BM25 (the ranking)
    dense_rank: int | None = None  # 1-based; None when outside the dense candidates
    sparse_rank: int | None = None  # 1-based; None when BM25 found no overlap


# =========================================================================== knowledge base
EnrichmentStatus = Literal["ok", "no_logs", "no_error_found"]


class KbIncident(BaseModel):
    """One resolved incident as read from the weekly ServiceNow export (PDF)."""

    inc_id: str = Field(pattern=r"^INC\d+$")
    severity: str
    created_at: datetime
    updated_at: datetime
    short_description: str
    description: str
    close_code: str
    work_notes: str
    steps_to_resolve: str
    root_cause_category: Category
    rca: str  # the "RCA:" work note; the close notes when there is none


class EnrichedIncident(KbIncident):
    """A `KbIncident` plus what its archived logs say (BUILD_SPEC section 11)."""

    namespace: str | None
    workflow_run: str | None
    pipeline: str | None
    final_message: str | None  # Argo FINAL_MESSAGE quoted in the alert description
    log_key: str | None
    failed_step: str | None
    failure_kind: FailureKind | None
    error_signature: str
    enrichment_status: EnrichmentStatus
    enrichment_source: Literal["investigation_archive", "log_archive", "alert_text"]
    workflow_from: Literal["short_description", "description", "log_scan", "none"]
    enriched_at: datetime


class KbManifest(BaseModel):
    """`kb/index/manifest.json`: what an index was built from and with."""

    schema_version: int = 1
    build_id: str  # changes on every build; readers reload when it does
    embedding_model: str
    embedding_dim: int
    rows: int
    built_at: datetime
    source_report: str  # s3:// or file path of the PDF the rows came from
    content_hash: str  # model + documents; unchanged content -> no rebuild, no reload
    doc_format: str = "pipeline | failed_step | error_signature | root_cause_category | rca"
    enrichment: dict[str, int] = Field(default_factory=dict)  # status -> count


class CodeChange(BaseModel):
    path: str
    description: str
    new_content: str


class CodeSnippet(BaseModel):
    """Lines of pipeline source shown to the investigation (read at the deployed ref)."""

    path: str  # repository path, e.g. "sales_forecast/feature_builder.py"
    ref: str  # branch or sha the file was read at
    blob_sha: str | None = None
    start_line: int = Field(ge=1)
    end_line: int = Field(ge=1)
    focus_lines: list[int] = Field(default_factory=list)  # traceback lines inside the window
    text: str  # numbered lines, "  21 | code"
    source: Literal["github", "local", "fake"]

    @property
    def ref_id(self) -> str:
        return f"code:{self.path}#L{self.start_line}-L{self.end_line}"


Route = Literal["one_shot", "novel"]


class RouteDecision(BaseModel):
    """Which investigation path runs, and why (stored in rca.json; BUILD_SPEC 12.2)."""

    path: Route
    similarity: float  # dense cosine of the top hit; 0 with an empty knowledge base
    threshold: float
    top_inc: str | None
    top_failed_step: str | None
    top_category: str | None
    failed_step: str
    step_match: bool
    override: Literal["oom_known_resource_limits", "deploy_touches_stack"] | None = None
    reason: str


class RCADraft(BaseModel):
    """What the LLM must return: the structured diagnosis before the merger's guardrails."""

    root_cause: str = Field(min_length=1, max_length=2000)
    category: Category
    failed_step: str
    fix_steps: list[str] = Field(default_factory=list, max_length=12)
    evidence_refs: list[str] = Field(default_factory=list, max_length=30)
    code_change: CodeChange | None = None
    confidence: float = Field(ge=0, le=1)
    risk: Literal["Low", "Medium", "High", "Critical"] | None = None
    data_quality_impact: str | None = None
    needs_human: bool = False


class RCAResponse(BaseModel):
    """The normalised result of either investigation path (step4a/4b → merger)."""

    inc_id: str | None
    root_cause: str
    fix_steps: list[str]
    confidence: float = Field(ge=0, le=1)
    source_path: Literal["gemini_high_conf", "holmesgpt_low_conf", "react_low_conf", "none"]
    similar_incs: list[str]
    similarity: float | None  # dense cosine of the top hit
    category: Category
    failed_step: str
    risk: Literal["Low", "Medium", "High", "Critical"] | None = None
    data_quality_impact: str | None = None
    evidence_refs: list[str]
    code_change: CodeChange | None
    needs_human: bool
    llm_calls: int
    tool_calls: list[str]  # MCP tools used (novel path)
    code_read: bool = False  # some pipeline source was shown to / read by the LLM
    budget_exhausted: bool = False
    fallback_reason: str | None = None  # novel path: why HolmesGPT was not used
    raw_llm_output: str = ""
    generated_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


TicketSystem = Literal["jira", "github_issues", "none"]


class ActionResult(BaseModel):
    """What step 5 did. Also its ledger: a retried step reads it back and repeats nothing."""

    archive_uri: str | None = None  # folder of this run in the investigations bucket
    notification: str | None = None  # channel that received the message
    servicenow_updated: bool = False
    ticket_url: str | None = None
    ticket_system: TicketSystem = "none"
    pr_url: str | None = None
    pr_branch: str | None = None
    skipped: dict[str, str] = Field(default_factory=dict)  # action → why it did not apply
    errors: dict[str, str] = Field(default_factory=dict)  # action → what went wrong


class TicketDraft(BaseModel):
    """A ticket before it exists. `dedupe_label` makes creating it idempotent."""

    title: str = Field(min_length=1, max_length=250)
    body: str  # Markdown
    labels: list[str] = Field(default_factory=list)
    dedupe_label: str


class TicketRef(BaseModel):
    system: TicketSystem
    key: str  # "OPS-12" or "#12"
    url: str
    created: bool  # False: it already existed


class PullRequestRef(BaseModel):
    number: int
    url: str
    state: str = "open"
    draft: bool = True
    body: str = ""


class Notification(BaseModel):
    """The channel message, independent of where it is posted."""

    inc_id: str | None
    pipeline: str
    failed_step: str
    category: Category
    confidence: float
    path: str
    root_cause: str  # one line
    needs_human: bool
    run_id: str
    links: dict[str, str] = Field(default_factory=dict)  # label → URL or archive key


class ArchivePointer(BaseModel):
    """`runs/<run_id>.json` in the archive: finds a run without listing every date."""

    run_id: str
    prefix: str
    inc_id: str | None
    nr_issue_id: str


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
    incident_id: str | None = Field(
        default=None,
        alias="incidentId",
        validation_alias=AliasChoices("incidentId", "incNumber"),
    )  # ServiceNow INC number, when the sender knows it
    condition_name: str | None = Field(default=None, alias="conditionName")
    alert_policy_id: str | None = Field(default=None, alias="alertPolicyId")
    entity_names: list[str] = Field(default_factory=list, alias="entityNames")

    @field_validator("created_at", mode="before")
    @classmethod
    def _created(cls, v: Any) -> int:
        return _epoch_ms(v)

    @field_validator("title", "description", mode="before")
    @classmethod
    def _text(cls, v: Any) -> str:
        return _as_text(v)

    @field_validator("incident_id", "condition_name", "alert_policy_id", mode="before")
    @classmethod
    def _opt_text(cls, v: Any) -> str | None:
        if v is None:
            return None
        if isinstance(v, list):  # Handlebars accumulations arrive as lists
            v = v[0] if v else ""
        return str(v).strip() or None

    @classmethod
    def parse_param(cls, raw: str) -> IssueWebhookPayload:
        """Parse the `webhook-payload` workflow parameter (JSON, possibly double-encoded)."""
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

    def to_webhook(self, incident_id: str | None = None) -> IssueWebhookPayload:
        return IssueWebhookPayload(
            issueId=self.issue_id,
            title=self.title,
            description=self.description,
            state=self.state,
            createdAt=self.created_at,
            incidentId=incident_id,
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


class SNJournalEntry(BaseModel):
    """One `sys_journal_field` row (a work note or comment on an incident)."""

    model_config = ConfigDict(extra="ignore")

    element: Literal["work_notes", "comments"]
    value: str
    sys_created_on: str
    sys_created_by: str = ""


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
StepName = Literal[
    "parse-inc", "fetch-context", "rag-retrieve", "score-route", "investigate", "merge-fanout"
]


class StepOutput(BaseModel):
    """Common envelope of every artifact a triage step writes."""

    run_id: str
    step: StepName
    stage: Literal["stub", "real"] = "real"
    produced_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    notes: list[str] = Field(default_factory=list)


class ParseIncOutput(StepOutput):
    """step0 → incident.json"""

    step: Literal["parse-inc"] = "parse-inc"
    incident: IncidentContext
    payload: IssueWebhookPayload


class FetchContextOutput(StepOutput):
    """step1 → workflow_failure.json"""

    step: Literal["fetch-context"] = "fetch-context"
    failure: WorkflowFailure


class RetrieveOutput(StepOutput):
    """step2 → retrieval.json: similar past incidents and the relevant pipeline code."""

    step: Literal["rag-retrieve"] = "rag-retrieve"
    failure: WorkflowFailure
    similar: list[HistoricalIncident]
    kb_build_id: str | None
    kb_rows: int
    query: str
    code: list[CodeSnippet]


class ScoreRouteOutput(StepOutput):
    """step3 → route.json: the retrieval plus the routing decision."""

    step: Literal["score-route"] = "score-route"
    retrieval: RetrieveOutput
    route: RouteDecision


class InvestigateOutput(StepOutput):
    """step4a / step4b → rca.json"""

    step: Literal["investigate"] = "investigate"
    incident: IncidentContext
    route: RouteDecision | None = None
    rca: RCAResponse | None = None


class MergeFanoutOutput(StepOutput):
    """step5 → actions.json"""

    step: Literal["merge-fanout"] = "merge-fanout"
    incident: IncidentContext
    actions: ActionResult
