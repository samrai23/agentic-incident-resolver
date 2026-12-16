"""What steps 2-4 do, without the I/O: retrieve, route, investigate (one-shot or novel).

The step modules (pipeline/steps/step2…step4b) only read their input artifact, build
the real dependencies from settings and write the output; everything testable is here.
Every LLM failure mode ends in a valid `RCAResponse`: a spent budget, an unavailable
provider or an unparseable reply give `source_path="none"` and `needs_human=True`, so a
triage run never crashes because of the model (BUILD_SPEC 12.1).
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Literal

from pipeline.catalog import Catalog
from pipeline.code.host import CodeHost
from pipeline.code.locate import locate_code
from pipeline.investigation.holmes import HolmesRunner
from pipeline.investigation.merger import merge
from pipeline.investigation.novel import investigate_novel
from pipeline.investigation.one_shot import diagnose_one_shot
from pipeline.investigation.prompts import render_evidence
from pipeline.investigation.router import route
from pipeline.investigation.toolbox import Toolbox
from pipeline.knowledge.index_builder import query_text
from pipeline.knowledge.retriever import Retriever
from pipeline.llm.budget import BudgetExhausted, LLMError
from pipeline.llm.gateway import LLMGateway
from pipeline.models import (
    InvestigateOutput,
    RCAResponse,
    RetrieveOutput,
    ScoreRouteOutput,
    WorkflowFailure,
)

log = logging.getLogger("pipeline.investigation.service")


def retrieve(
    run_id: str,
    failure: WorkflowFailure,
    retriever: Retriever,
    catalog: Catalog,
    host: CodeHost | None,
    *,
    top_k: int = 5,
    code_window: int = 60,
) -> RetrieveOutput:
    pipeline = failure.inc_context.pipeline
    query = query_text(pipeline, failure.failed_step, failure.error_signature)
    similar = (
        retriever.search_failure(pipeline, failure.failed_step, failure.error_signature, top_k)
        if failure.error_signature
        else []
    )
    code = locate_code(failure, catalog, host, code_window)
    notes = []
    if host is None:
        notes.append("no code host: pipeline code not attached")
    if retriever.manifest is None:
        notes.append("knowledge base is empty")
    return RetrieveOutput(
        run_id=run_id,
        failure=failure,
        similar=similar,
        kb_build_id=retriever.manifest.build_id if retriever.manifest else None,
        kb_rows=len(retriever.rows),
        query=query,
        code=code,
        notes=notes,
    )


def score_and_route(retrieval: RetrieveOutput, threshold: float) -> ScoreRouteOutput:
    decision = route(retrieval.failure, retrieval.similar, threshold)
    log.info(
        "routed",
        extra={
            "path": decision.path,
            "similarity": decision.similarity,
            "override": decision.override,
            "reason": decision.reason,
        },
    )
    return ScoreRouteOutput(run_id=retrieval.run_id, retrieval=retrieval, route=decision)


def _degraded(
    routed: ScoreRouteOutput, catalog: Catalog, reason: str, *, llm_calls: int, budget: bool
) -> RCAResponse:
    r = routed.retrieval
    pack = render_evidence(r.failure, r.similar, r.code)
    return merge(
        None,
        failure=r.failure,
        catalog=catalog,
        source_path="none",
        route=routed.route,
        similar=r.similar,
        allowed_refs=pack.refs,
        code_paths=[c.path for c in r.code],
        code_read=pack.code_read,
        llm_calls=llm_calls,
        budget_exhausted=budget,
        degraded_reason=reason,
    )


def _output(routed: ScoreRouteOutput, rca: RCAResponse, notes: list[str]) -> InvestigateOutput:
    return InvestigateOutput(
        run_id=routed.run_id,
        incident=routed.retrieval.failure.inc_context,
        route=routed.route,
        rca=rca,
        notes=notes,
    )


NO_EVIDENCE = "no failed workflow found for this incident; nothing to diagnose"


def _no_evidence(routed: ScoreRouteOutput, catalog: Catalog) -> InvestigateOutput | None:
    """Without a failed node there is nothing for a model to reason about: skip the LLM."""
    if routed.retrieval.failure.primary is not None:
        return None
    rca = _degraded(routed, catalog, NO_EVIDENCE, llm_calls=0, budget=False)
    return _output(routed, rca, [NO_EVIDENCE])


def investigate_one_shot(
    routed: ScoreRouteOutput, gateway: LLMGateway, catalog: Catalog
) -> InvestigateOutput:
    if (skipped := _no_evidence(routed, catalog)) is not None:
        return skipped
    r = routed.retrieval
    start = gateway.calls
    try:
        draft, pack = diagnose_one_shot(gateway, r.failure, r.similar, r.code)
    except BudgetExhausted as exc:
        rca = _degraded(routed, catalog, str(exc), llm_calls=gateway.calls - start, budget=True)
        return _output(routed, rca, [f"degraded: {exc}"])
    except LLMError as exc:
        rca = _degraded(routed, catalog, str(exc), llm_calls=gateway.calls - start, budget=False)
        return _output(routed, rca, [f"degraded: {exc}"])
    rca = merge(
        draft,
        failure=r.failure,
        catalog=catalog,
        source_path="gemini_high_conf",
        route=routed.route,
        similar=r.similar,
        allowed_refs=pack.refs,
        code_paths=[c.path for c in r.code],
        code_read=pack.code_read,
        llm_calls=gateway.calls - start,
        raw_output=draft.model_dump_json(),
    )
    return _output(routed, rca, [])


def investigate_novel_path(
    routed: ScoreRouteOutput,
    gateway: LLMGateway,
    catalog: Catalog,
    *,
    mode: Literal["holmes", "react"],
    holmes: HolmesRunner | None,
    toolbox_factory: Callable[[], Toolbox],
    max_llm_calls: int,
    holmes_timeout_s: float,
    reserve: Callable[[int], None] | None = None,
    holmes_code_read: Callable[[], bool] | None = None,
) -> InvestigateOutput:
    if (skipped := _no_evidence(routed, catalog)) is not None:
        return skipped
    r = routed.retrieval
    start = gateway.calls
    try:
        outcome, pack = investigate_novel(
            gateway,
            r.failure,
            r.similar,
            r.code,
            mode=mode,
            holmes=holmes,
            toolbox_factory=toolbox_factory,
            max_llm_calls=max_llm_calls,
            holmes_timeout_s=holmes_timeout_s,
            reserve=reserve,
            why=routed.route.reason,
            holmes_code_read=holmes_code_read,
        )
    except BudgetExhausted as exc:
        rca = _degraded(routed, catalog, str(exc), llm_calls=gateway.calls - start, budget=True)
        return _output(routed, rca, [f"degraded: {exc}"])
    except LLMError as exc:
        rca = _degraded(routed, catalog, str(exc), llm_calls=gateway.calls - start, budget=False)
        return _output(routed, rca, [f"degraded: {exc}"])
    rca = merge(
        outcome.draft,
        failure=r.failure,
        catalog=catalog,
        source_path=outcome.source_path,
        route=routed.route,
        similar=r.similar,
        allowed_refs=pack.refs,
        code_paths=[],  # the agent may have read more files than were attached
        code_read=outcome.code_read,
        llm_calls=outcome.llm_calls,
        tool_calls=outcome.tool_calls,
        verified=outcome.verified,
        fallback_reason=outcome.fallback_reason,
        raw_output=outcome.findings,
    )
    notes = ["investigation capped; flagged for a human"] if outcome.capped else []
    if not outcome.verified:
        notes.append("no tool was used; flagged for a human")
    if outcome.fallback_reason:
        notes.append(f"ReAct fallback: {outcome.fallback_reason[:200]}")
    return _output(routed, rca, notes)
