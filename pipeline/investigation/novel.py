"""Novel path: HolmesGPT first, the ReAct agent as fallback, then one normalising call.

Budget (`NOVEL_MAX_LLM_CALLS`, default 8) covers the whole path: the investigation gets
N-1 calls and one is kept for the final call that turns its findings into a structured
`RCADraft`. If the investigation hits its cap, whatever it found is still normalised and
the result is flagged for a human (BUILD_SPEC 12.4).

An answer nobody checked is not an investigation: if HolmesGPT answers without using a
single tool, the ReAct agent gets the calls that are left. If that uses none either, the
outcome is `verified=False`: the merger caps the confidence and asks for a human.

HolmesGPT makes its LLM calls itself, outside our gateway, so its worst case (N-1) is
reserved in the shared budget before it starts.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Literal

from pydantic import BaseModel

from pipeline.investigation.holmes import HolmesRunner, HolmesUnavailable
from pipeline.investigation.prompts import (
    SYSTEM,
    EvidencePack,
    normalise_prompt,
    novel_prompt,
    render_evidence,
)
from pipeline.investigation.react_agent import ReactInvestigator
from pipeline.investigation.toolbox import Toolbox
from pipeline.llm.gateway import LLMGateway
from pipeline.models import CodeSnippet, HistoricalIncident, RCADraft, WorkflowFailure

log = logging.getLogger("pipeline.investigation.novel")

HOLMES_HINT = (
    "Use the MCP tools: Argo workflows, archived logs, data quality, incident history, "
    "Kubernetes, and pipeline_code (read_pipeline_file, list_pipeline_commits, "
    "get_pipeline_commit) for the deployed source and its recent changes."
)
REACT_HINT = (
    "Use the tools; read more pipeline code with read_pipeline_file and check commits with "
    "list_pipeline_commits / get_pipeline_commit when the code shown is not enough."
)


class NovelOutcome(BaseModel):
    draft: RCADraft | None
    source_path: Literal["holmesgpt_low_conf", "react_low_conf", "none"]
    llm_calls: int
    tool_calls: list[str]
    code_read: bool
    capped: bool
    verified: bool  # at least one tool result stands behind the findings
    fallback_reason: str | None
    findings: str


def investigate_novel(
    gateway: LLMGateway,
    failure: WorkflowFailure,
    similar: list[HistoricalIncident],
    code: list[CodeSnippet],
    *,
    mode: Literal["holmes", "react"],
    holmes: HolmesRunner | None,
    toolbox_factory: Callable[[], Toolbox],
    max_llm_calls: int,
    holmes_timeout_s: float,
    reserve: Callable[[int], None] | None = None,
    why: str = "",
    holmes_code_read: Callable[[], bool] | None = None,
) -> tuple[NovelOutcome, EvidencePack]:
    """Investigate; LLM budget errors (BudgetExhausted, LLMUnavailable) propagate."""
    pack = render_evidence(failure, similar, code)
    steps = max(1, max_llm_calls - 1)
    findings = ""
    tool_calls: list[str] = []
    llm_calls = 0
    capped = False
    code_read = pack.code_read
    fallback: str | None = None
    source: Literal["holmesgpt_low_conf", "react_low_conf", "none"] = "none"

    if mode == "holmes" and holmes is not None:
        try:
            if reserve is not None:
                reserve(steps)
            result = holmes.investigate(
                novel_prompt(pack, HOLMES_HINT, why), max_steps=steps, timeout_s=holmes_timeout_s
            )
            findings, tool_calls = result.answer, result.tool_calls
            code_read = code_read or bool(holmes_code_read and holmes_code_read())
            llm_calls = result.llm_calls or steps
            capped = result.finish_reason == "length" or llm_calls >= steps
            source = "holmesgpt_low_conf"
            if not tool_calls and llm_calls < steps:
                fallback = "HolmesGPT answered without using any tool"
                log.warning("unverified holmes answer; checking with ReAct")
        except HolmesUnavailable as exc:
            fallback = str(exc)[:500]
            log.warning("holmes unavailable; falling back to ReAct", extra={"reason": fallback})
    elif mode == "holmes":
        fallback = "holmes runner not configured"
    else:
        fallback = "NOVEL_PATH=react"

    if source == "none" or (fallback and not tool_calls):
        used = llm_calls  # 0 unless HolmesGPT answered
        toolbox = toolbox_factory()
        try:
            react = ReactInvestigator(gateway, toolbox, steps - used).investigate(
                novel_prompt(pack, REACT_HINT, why)
            )
        finally:
            toolbox.close()
        findings = react.answer or react.transcript
        if react.answer and react.transcript:
            findings = f"{react.answer}\n\nTool trace:\n{react.transcript}"
        tool_calls, capped = react.tool_calls, react.capped
        llm_calls = used + react.llm_calls
        code_read = code_read or toolbox.code_read
        source = "react_low_conf"

    draft = gateway.generate_structured(
        normalise_prompt(pack, findings, tool_calls), RCADraft, system=SYSTEM, purpose="normalise"
    )
    llm_calls += 1
    if capped:
        draft = draft.model_copy(update={"needs_human": True})
    return (
        NovelOutcome(
            draft=draft,
            source_path=source,
            llm_calls=llm_calls,
            tool_calls=tool_calls,
            code_read=code_read,
            capped=capped,
            verified=bool(tool_calls),
            fallback_reason=fallback,
            findings=findings,
        ),
        pack,
    )
