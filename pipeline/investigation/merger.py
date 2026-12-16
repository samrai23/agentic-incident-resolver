"""Merger: any path's output -> `RCAResponse`, with the guardrails (BUILD_SPEC 12.6).

* sets path, similarity, llm_calls, tool_calls and the similar incidents;
* clamps confidence: <= 0.5 when no code was read; <= 0.6 when the path was `none` or
  the budget ran out, or when the novel path concluded without a single tool result;
* keeps only evidence ids that exist (models like to wrap them in brackets);
* drops a `code_change` outside the failing pipeline's repository directory, or one that
  is not valid Python;
* asks for a human when unsure: low confidence, category unknown, budget exhausted,
  or an unverified investigation.
"""

from __future__ import annotations

import ast
import logging
from typing import Literal

from pipeline.catalog import Catalog
from pipeline.models import (
    CodeChange,
    HistoricalIncident,
    RCADraft,
    RCAResponse,
    RouteDecision,
    WorkflowFailure,
)

log = logging.getLogger("pipeline.investigation.merger")

SourcePath = Literal["gemini_high_conf", "holmesgpt_low_conf", "react_low_conf", "none"]
NO_CODE_CAP = 0.5
DEGRADED_CAP = 0.6
HUMAN_BELOW = 0.5


def normalise_ref(ref: str) -> str:
    return ref.strip().strip("[]()`'\" ").strip()


def filter_refs(refs: list[str], allowed: list[str]) -> list[str]:
    allowed_set = set(allowed)
    by_lower = {a.lower(): a for a in allowed}
    out: list[str] = []
    for raw in refs:
        ref = normalise_ref(raw)
        ref = ref if ref in allowed_set else by_lower.get(ref.lower(), "")
        if ref and ref not in out:
            out.append(ref)
    return out


def repo_dir_of(failure: WorkflowFailure, catalog: Catalog) -> str | None:
    ctx = failure.inc_context
    spec = catalog.pipelines.get(ctx.pipeline or "") or catalog.pipeline_of_workflow(
        ctx.workflow_run or ""
    )
    return spec.repo_dir.rstrip("/") if spec else None


def check_code_change(
    change: CodeChange | None, repo_dir: str | None, shown_paths: list[str]
) -> tuple[CodeChange | None, str | None]:
    """(kept change, reason it was dropped)."""
    if change is None:
        return None, None
    path = change.path.strip().lstrip("/").removeprefix("code/")
    if not repo_dir or not path.startswith(repo_dir + "/") or ".." in path.split("/"):
        return None, f"code_change path {change.path!r} is outside {repo_dir or '?'}/"
    if shown_paths and path not in shown_paths:
        return None, f"code_change path {path!r} was not among the files read"
    if path.endswith(".py"):
        try:
            ast.parse(change.new_content)
        except SyntaxError as exc:
            return None, f"code_change for {path} is not valid Python: {exc.msg}"
    return change.model_copy(update={"path": path}), None


def merge(
    draft: RCADraft | None,
    *,
    failure: WorkflowFailure,
    catalog: Catalog,
    source_path: SourcePath,
    route: RouteDecision | None,
    similar: list[HistoricalIncident],
    allowed_refs: list[str],
    code_paths: list[str],
    code_read: bool,
    llm_calls: int,
    tool_calls: list[str] | None = None,
    budget_exhausted: bool = False,
    verified: bool = True,
    fallback_reason: str | None = None,
    degraded_reason: str | None = None,
    raw_output: str = "",
) -> RCAResponse:
    ctx = failure.inc_context
    similar_ids = [h.inc_id for h in similar[:3]]
    similarity = route.similarity if route else (similar[0].dense_cosine if similar else None)
    if draft is None or source_path == "none":
        reason = degraded_reason or "no diagnosis was produced"
        return RCAResponse(
            inc_id=ctx.inc_id,
            root_cause=f"Automatic diagnosis unavailable: {reason}. Evidence is attached for "
            "a human to review.",
            fix_steps=[],
            confidence=0.0,
            source_path="none",
            similar_incs=similar_ids,
            similarity=similarity,
            category="unknown",
            failed_step=failure.failed_step,
            evidence_refs=["alert", "log"],
            code_change=None,
            needs_human=True,
            llm_calls=llm_calls,
            tool_calls=list(tool_calls or []),
            code_read=code_read,
            budget_exhausted=budget_exhausted,
            fallback_reason=fallback_reason,
            raw_llm_output=raw_output[:20000],
        )

    notes: list[str] = []
    confidence = float(draft.confidence)
    if not code_read and confidence > NO_CODE_CAP:
        confidence = NO_CODE_CAP
        notes.append(f"confidence capped at {NO_CODE_CAP}: no code was read")
    if budget_exhausted and confidence > DEGRADED_CAP:
        confidence = DEGRADED_CAP
        notes.append(f"confidence capped at {DEGRADED_CAP}: the LLM budget ran out")
    if not verified and confidence > DEGRADED_CAP:
        confidence = DEGRADED_CAP
        notes.append(f"confidence capped at {DEGRADED_CAP}: no tool result backs the answer")

    change, dropped = check_code_change(
        draft.code_change, repo_dir_of(failure, catalog), code_paths
    )
    if dropped:
        notes.append(dropped)
    refs = filter_refs(draft.evidence_refs, allowed_refs) or ["log"]
    # The failed step is a fact from the evidence, not the model's opinion.
    failed_step = failure.failed_step or draft.failed_step
    needs_human = (
        draft.needs_human
        or confidence < HUMAN_BELOW
        or draft.category == "unknown"
        or budget_exhausted
        or not verified
    )
    if notes:
        log.info("merger guardrails", extra={"notes": notes})
    return RCAResponse(
        inc_id=ctx.inc_id,
        root_cause=draft.root_cause.strip(),
        fix_steps=[s.strip() for s in draft.fix_steps if s.strip()],
        confidence=round(confidence, 3),
        source_path=source_path,
        similar_incs=similar_ids,
        similarity=similarity,
        category=draft.category,
        failed_step=failed_step,
        risk=draft.risk,
        data_quality_impact=draft.data_quality_impact,
        evidence_refs=refs,
        code_change=change,
        needs_human=needs_human,
        llm_calls=llm_calls,
        tool_calls=list(tool_calls or []),
        code_read=code_read,
        budget_exhausted=budget_exhausted,
        fallback_reason=fallback_reason,
        raw_llm_output=(raw_output + ("\n\n[merger] " + "; ".join(notes) if notes else ""))[:20000],
    )
