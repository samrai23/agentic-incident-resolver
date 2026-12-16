"""One-shot path: one structured LLM call for an incident like ones seen before (12.3)."""

from __future__ import annotations

import logging

from pipeline.investigation.prompts import SYSTEM, EvidencePack, one_shot_prompt, render_evidence
from pipeline.llm.gateway import LLMGateway
from pipeline.models import CodeSnippet, HistoricalIncident, RCADraft, WorkflowFailure

log = logging.getLogger("pipeline.investigation.one_shot")


def diagnose_one_shot(
    gateway: LLMGateway,
    failure: WorkflowFailure,
    similar: list[HistoricalIncident],
    code: list[CodeSnippet],
) -> tuple[RCADraft, EvidencePack]:
    """The incident, evidence, DQ, deploys, top-3 similar incidents and code -> a draft."""
    pack = render_evidence(failure, similar, code)
    draft = gateway.generate_structured(
        one_shot_prompt(pack), RCADraft, system=SYSTEM, strong=True, purpose="one_shot"
    )
    log.info(
        "one-shot diagnosis",
        extra={"category": draft.category, "confidence": draft.confidence},
    )
    return draft, pack
