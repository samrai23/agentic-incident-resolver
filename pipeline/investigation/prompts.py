"""Prompts for both investigation paths, built from an allow-list of evidence fields.

Every piece of evidence gets a citation id, and the model must cite ids from that set
in `evidence_refs`; the merger drops anything else:

    alert                         the incident / alert text
    log                           the failing step's log excerpt and traceback
    dq:<table>.<check>            a data-quality check
    deploy:<sha7>                 a commit to the pipeline since its last good run
    inc:<INC number>              a similar past incident
    code:<path>#L<a>-L<b>         lines of pipeline source

Only fields named here reach a model: never workflow parameters, labels, annotations or
anything from the fault-injection tooling (BUILD_SPEC 16, leak test).
"""

from __future__ import annotations

from pydantic import BaseModel

from pipeline.models import (
    CodeSnippet,
    DataQualityFinding,
    DeployChange,
    HistoricalIncident,
    WorkflowFailure,
)

CATEGORY_GUIDE = """\
Classify by how the step failed and by what fix would make the run pass; put what \
triggered it in the root cause.
- data_issue: the input data is wrong, incomplete or late (gaps, nulls, duplicates, \
values outside the contract); correcting the data fixes the run
- schema_change: an input's columns or types changed under the pipeline
- resource_limits: the step was killed for exceeding its own memory/CPU limits \
(OOMKilled, exit 137), even when unusually large input caused it
- code_defect: the pipeline code fails on input it should handle (a legitimate edge \
case, such as a new entity with no history or a zero value), or a code change broke it; \
changing the code fixes the run
- dependency_outage: a service the step calls was down, slow or erroring
- access_permissions: credentials, permissions or authentication failed
- platform_infra: the platform could not run the step (scheduling, a namespace quota \
refusing the pod, image pull, node, storage)
- unknown: the evidence does not support any category"""

SYSTEM = """\
You are an SRE investigating a failed data pipeline run. Use only the evidence given \
or returned by tools; never invent files, commits, tables or incidents. Every claim must \
be backed by a citation id from the evidence. Prefer category "unknown" and a low \
confidence to a guess."""

RULES = (
    """\
Rules:
1. Use only the evidence above. Cite the ids you relied on in evidence_refs, exactly as \
written (e.g. "log", "dq:transactions.missing_periods", "deploy:1a2b3c4").
2. failed_step is the step that failed (from the evidence), not the step you would fix.
3. Similar past incidents are hints, not proof: reuse their fix only when this evidence \
shows the same cause.
4. Propose code_change only when the root cause is in the code shown; its path must be \
the shown file's path, new_content the complete new file content, and description one \
sentence. Otherwise leave code_change null.
5. fix_steps: short, ordered, concrete actions an on-call engineer can take.
6. confidence: 0.9+ only when the evidence directly shows the cause; 0.5-0.8 when it is \
likely; below 0.5 when unsure. Set needs_human=true when unsure or when the fix needs a \
decision.

Categories:
"""
    + CATEGORY_GUIDE
)


class EvidencePack(BaseModel):
    """Rendered evidence and the citation ids it defines."""

    text: str
    refs: list[str]
    code_read: bool


def _dq_line(f: DataQualityFinding) -> str:
    state = "PASSED" if f.passed else "FAILED"
    return f"- [dq:{f.table}.{f.check}] {state}: {f.detail}"


def _deploy_line(d: DeployChange) -> str:
    files = ", ".join(d.files) or "(no files under the pipeline directory)"
    return (
        f"- [deploy:{d.sha[:7]}] {d.committed_at.isoformat()} by {d.author}: "
        f"{d.message}\n  files: {files}"
    )


def _incident_block(h: HistoricalIncident, rank: int) -> str:
    return (
        f"- [inc:{h.inc_id}] #{rank} similarity {h.dense_cosine:.2f}; "
        f"pipeline {h.pipeline or '?'}; "
        f"failed step {h.failed_step or '?'}; category {h.root_cause_category}\n"
        f"  signature: {h.error_signature[:400]}\n"
        f"  RCA: {h.rca[:700]}\n"
        f"  resolution: {h.steps_to_resolve[:500]}"
    )


def render_evidence(
    failure: WorkflowFailure,
    similar: list[HistoricalIncident],
    code: list[CodeSnippet],
    *,
    max_similar: int = 3,
) -> EvidencePack:
    ctx = failure.inc_context
    refs = ["alert", "log"]
    parts = [
        "## Incident [alert]",
        f"INC: {ctx.inc_id or 'not linked'}",
        f"Alert: {ctx.short_desc}",
        f"Pipeline: {ctx.pipeline or 'unknown'} (client {ctx.client or '?'}, "
        f"namespace {ctx.namespace or '?'})",
        f"Workflow run: {ctx.workflow_run or 'unknown'}",
        f"Opened: {ctx.opened_at.isoformat()}",
        "",
        "## Failure [log]",
        f"Failed step: {failure.failed_step or 'unknown'}",
        f"Failure kind: {failure.failure_kind}",
    ]
    primary = failure.primary
    if primary is not None:
        parts.append(
            f"Pod exit: code {primary.exit_code}, reason {primary.termination_reason or '-'}, "
            f"attempt {primary.attempt}"
        )
    if failure.final_message:
        parts.append(f"Workflow message: {failure.final_message[:500]}")
    parts += [
        f"Error signature: {failure.error_signature[:600]}",
        "Log excerpt:",
        failure.traceback or "(no log)",
        "",
        "## Data-quality checks",
    ]
    if failure.data_quality:
        for f in failure.data_quality:
            parts.append(_dq_line(f))
            refs.append(f"dq:{f.table}.{f.check}")
    else:
        parts.append("(not run for this kind of failure)")
    parts += ["", "## Code changes to this pipeline since its last successful run"]
    if failure.recent_deploys:
        for d in failure.recent_deploys:
            parts.append(_deploy_line(d))
            refs.append(f"deploy:{d.sha[:7]}")
    else:
        parts.append("(none found)")
    parts += ["", "## Similar past incidents (hybrid search; similarity = cosine)"]
    if similar:
        for i, h in enumerate(similar[:max_similar], 1):
            parts.append(_incident_block(h, i))
            refs.append(f"inc:{h.inc_id}")
    else:
        parts.append("(none: the knowledge base has no similar incident)")
    parts += ["", "## Pipeline code (read at the deployed branch)"]
    if code:
        for s in code:
            focus = f"; traceback lines {s.focus_lines}" if s.focus_lines else ""
            parts += [f"[{s.ref_id}] {s.path} @ {s.ref}{focus}", "```python", s.text, "```"]
            refs.append(s.ref_id)
    else:
        parts.append("(not available)")
    return EvidencePack(text="\n".join(parts), refs=refs, code_read=bool(code))


def one_shot_prompt(pack: EvidencePack) -> str:
    return (
        "A pipeline run failed. This failure closely matches incidents seen before.\n\n"
        f"{pack.text}\n\n{RULES}\n\nReturn the diagnosis as JSON matching the schema."
    )


def novel_prompt(pack: EvidencePack, tool_hint: str, why: str = "") -> str:
    """The question for HolmesGPT / the ReAct agent: evidence so far plus what to find out."""
    reason = why.strip() or "no past incident matches it closely"
    return (
        f"A data pipeline run failed and needs an investigation: {reason}. Investigate the "
        "root cause with the read-only tools available, then answer.\n\n"
        f"{pack.text}\n\n"
        "What to do:\n"
        "- Check what the evidence above leaves open: the step's full log, the workflow's "
        "failed nodes, the input tables the step reads, the pipeline's recent runs, and "
        "the code changes listed.\n"
        "- Verify before you conclude: confirm the root cause with at least one tool result "
        "(for example the failing lines in the deployed code and, when a recent change is "
        "listed, what that commit changed). The evidence above is where to start, not proof; "
        "a similar past incident is a hint, not the answer.\n"
        f"- {tool_hint}\n"
        "- Stop when you can name the root cause with evidence, or when the tools give "
        "nothing new.\n\n"
        "Answer with: the root cause (one paragraph), the failed step, the category "
        "(one of: data_issue, schema_change, resource_limits, code_defect, "
        "dependency_outage, access_permissions, platform_infra, unknown), the concrete fix "
        "steps, the evidence ids and tool results you relied on, and how sure you are."
    )


def normalise_prompt(pack: EvidencePack, findings: str, tools_used: list[str]) -> str:
    """Turn a free-text investigation into the structured diagnosis (the merger's call)."""
    used = ", ".join(tools_used) or "none"
    return (
        "Convert this investigation into the structured diagnosis.\n\n"
        f"{pack.text}\n\n"
        "## Investigation findings (tools used: " + used + ")\n"
        f"{findings.strip()[:12000] or '(the investigation produced no findings)'}\n\n"
        f"{RULES}\n"
        "7. Findings from tools count as evidence; cite the evidence ids they relate to. "
        "If the findings contradict the evidence, trust the evidence.\n\n"
        "Return the diagnosis as JSON matching the schema."
    )
