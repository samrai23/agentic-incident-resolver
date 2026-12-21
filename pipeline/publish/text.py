"""Everything step 5 writes for people: work note, ticket, PR body, report, notification.

Diagnosis text comes from an LLM that read pipeline logs, so it is untrusted. Before it goes
into Markdown it is neutralised: no @mentions, no `#123` cross-references or closing
keywords, no raw HTML. Nothing here names the ServiceNow instance: tickets and PRs may live
somewhere more public than the ITSM.
"""

from __future__ import annotations

import re

from pipeline.knowledge.columns import AI_NOTE_MARKER
from pipeline.models import (
    InvestigateOutput,
    Notification,
    RCAResponse,
    WorkflowFailure,
)

ZWSP = "​"
_MENTION = re.compile(r"@(?=[A-Za-z0-9_-])")
_ISSUE_REF = re.compile(r"(?<![\w/])#(?=\d)")
PATH_LABELS = {
    "gemini_high_conf": "one-shot (known pattern)",
    "holmesgpt_low_conf": "investigation (HolmesGPT)",
    "react_low_conf": "investigation (ReAct agent)",
    "none": "no diagnosis (evidence only)",
}


def neutralise(text: str) -> str:
    """Safe inside Markdown: no mentions, issue links or HTML from untrusted text."""
    text = text.replace("<", "&lt;").replace(">", "&gt;")
    text = _MENTION.sub("@" + ZWSP, text)
    return _ISSUE_REF.sub("#" + ZWSP, text)


def one_line(text: str, limit: int = 200) -> str:
    flat = " ".join(text.split())
    return flat if len(flat) <= limit else flat[: limit - 1].rstrip() + "…"


def inc_or_issue(out: InvestigateOutput) -> str:
    return out.incident.inc_id or out.incident.nr_issue_id


def pipeline_name(out: InvestigateOutput) -> str:
    return out.incident.pipeline or out.incident.workflow_run or "unknown pipeline"


def _fix_lines(rca: RCAResponse) -> list[str]:
    return [f"{i}. {neutralise(s)}" for i, s in enumerate(rca.fix_steps, 1)] or [
        "1. No fix proposed: review the evidence."
    ]


def suggested_rca(rca: RCAResponse) -> str:
    """`u_ai_suggested_rca`: the cause and the fix, plain text."""
    steps = "\n".join(f"{i}. {s}" for i, s in enumerate(rca.fix_steps, 1))
    return (
        f"{rca.root_cause}\n\nCategory: {rca.category}; confidence {rca.confidence:.2f}\n"
        f"Suggested fix:\n{steps or '(none)'}"
    )[:4000]


def work_note(out: InvestigateOutput, links: dict[str, str]) -> str:
    """The ServiceNow work note. Starts with the marker the knowledge base filters out."""
    rca = out.rca
    assert rca is not None
    lines = [
        f"{AI_NOTE_MARKER} Automated diagnosis by incident-copilot. Not confirmed: "
        "review before acting; resolve the incident yourself with the confirmed cause.",
        f"Failed step: {rca.failed_step or 'unknown'} | category: {rca.category} | "
        f"confidence: {rca.confidence:.2f} | path: {PATH_LABELS[rca.source_path]}",
        "",
        f"Suggested cause: {rca.root_cause}",
        "",
        "Suggested fix:",
        *[f"{i}. {s}" for i, s in enumerate(rca.fix_steps, 1)],
    ]
    if rca.similar_incs:
        lines += ["", f"Similar resolved incidents: {', '.join(rca.similar_incs)}"]
    if rca.needs_human:
        lines += ["", "Flagged for a human: the copilot is not sure."]
    if links:
        lines += ["", *[f"{label}: {url}" for label, url in links.items()]]
    lines += ["", f"run_id: {out.run_id}"]
    return "\n".join(lines)[:4000]


def evidence_lines(failure: WorkflowFailure) -> list[str]:
    signature = one_line(failure.error_signature, 300).replace("`", "'")
    out = [f"- Failure kind: {failure.failure_kind}", f"- Error signature: `{signature}`"]
    out += [
        f"- Data quality {f.table}.{f.check}: {'passed' if f.passed else 'FAILED'}, "
        f"{neutralise(one_line(f.detail, 200))}"
        for f in failure.data_quality
        if not f.passed
    ]
    out += [
        f"- Deploy {d.sha[:7]} by {neutralise(d.author)}: {neutralise(one_line(d.message, 120))}"
        for d in failure.recent_deploys
    ]
    return out


def ticket_title(out: InvestigateOutput) -> str:
    rca = out.rca
    step = rca.failed_step if rca else ""
    return one_line(f"[copilot] {inc_or_issue(out)}: {pipeline_name(out)} failed at {step}", 240)


def ticket_body(out: InvestigateOutput, failure: WorkflowFailure, archive_key: str) -> str:
    rca = out.rca
    assert rca is not None
    ctx = out.incident
    return "\n".join(
        [
            "## Suggested cause",
            neutralise(rca.root_cause),
            "",
            "## Suggested fix",
            *_fix_lines(rca),
            "",
            "## Facts",
            f"- Incident: {ctx.inc_id or 'not linked'} (New Relic issue {ctx.nr_issue_id})",
            f"- Pipeline: {pipeline_name(out)}, run {ctx.workflow_run or '?'}, "
            f"namespace {ctx.namespace or '?'}",
            f"- Failed step: {rca.failed_step or 'unknown'}",
            f"- Category: {rca.category}; confidence {rca.confidence:.2f}; "
            f"path {PATH_LABELS[rca.source_path]}",
            f"- Needs a human: {'yes' if rca.needs_human else 'review the suggestion'}",
            *evidence_lines(failure),
            "",
            "## Records",
            f"- Archive: `{archive_key}`",
            f"- run_id: `{out.run_id}`",
            "",
            "Generated by incident-copilot. This is a suggestion; the ITSM incident stays "
            "open until a person resolves it.",
        ]
    )


def pr_title(out: InvestigateOutput, description: str) -> str:
    return one_line(f"[copilot] {pipeline_name(out)}: {description}", 200)


def pr_body(
    out: InvestigateOutput,
    *,
    path: str,
    description: str,
    ticket_url: str | None,
    commits: list[tuple[str, str]],
    marker: str,
) -> str:
    rca = out.rca
    assert rca is not None
    lines = [
        "> Draft opened by incident-copilot. Review it like any other change; it is never "
        "merged automatically.",
        "",
        "## Diagnosis",
        neutralise(rca.root_cause),
        "",
        f"Incident {inc_or_issue(out)}, failed step `{rca.failed_step}`, category "
        f"`{rca.category}`, confidence {rca.confidence:.2f} ({PATH_LABELS[rca.source_path]}).",
        "",
        "## Change",
        f"`{path}`: {neutralise(description)}",
        "",
        "## Fix steps",
        *_fix_lines(rca),
    ]
    if commits:
        lines += ["", "## Suspected commit", *[f"- [{sha[:7]}]({url})" for sha, url in commits]]
    if ticket_url:
        lines += ["", f"Ticket: {ticket_url}"]
    lines += ["", f"run_id: `{out.run_id}`", "", marker]
    return "\n".join(lines)


def notification(out: InvestigateOutput, links: dict[str, str]) -> Notification:
    rca = out.rca
    assert rca is not None
    return Notification(
        inc_id=out.incident.inc_id,
        pipeline=pipeline_name(out),
        failed_step=rca.failed_step,
        category=rca.category,
        confidence=rca.confidence,
        path=PATH_LABELS[rca.source_path],
        root_cause=one_line(rca.root_cause),
        needs_human=rca.needs_human,
        run_id=out.run_id,
        links=links,
    )


def report_md(
    out: InvestigateOutput, failure: WorkflowFailure, links: dict[str, str], actions: str
) -> str:
    """`report.md` in the archive: the whole run on one page."""
    rca = out.rca
    assert rca is not None
    ctx = out.incident
    route = out.route
    lines = [
        f"# {inc_or_issue(out)}: {pipeline_name(out)} failed at {rca.failed_step or '?'}",
        "",
        f"- run_id: `{out.run_id}`",
        f"- New Relic issue: `{ctx.nr_issue_id}`; opened {ctx.opened_at.isoformat()}",
        f"- Workflow run: `{ctx.workflow_run}` in `{ctx.namespace}`",
        f"- Route: {route.path if route else '?'}"
        + (f" (similarity {route.similarity:.3f}; {route.reason})" if route else ""),
        f"- Diagnosis path: {PATH_LABELS[rca.source_path]}; LLM calls {rca.llm_calls}; "
        f"tools: {', '.join(rca.tool_calls) or 'none'}",
        "",
        "## Suggested cause",
        neutralise(rca.root_cause),
        "",
        f"Category `{rca.category}`, confidence {rca.confidence:.2f}, "
        f"needs a human: {'yes' if rca.needs_human else 'no'}.",
        "",
        "## Suggested fix",
        *_fix_lines(rca),
        "",
        "## Evidence",
        *evidence_lines(failure),
        f"- Cited: {', '.join(rca.evidence_refs)}",
        f"- Similar incidents: {', '.join(rca.similar_incs) or 'none'}",
    ]
    if rca.code_change:
        lines += ["", f"## Proposed change to `{rca.code_change.path}`",
                  neutralise(rca.code_change.description)]  # fmt: skip
    lines += ["", "## Actions", actions]
    if links:
        lines += ["", "## Links", *[f"- {k}: {v}" for k, v in links.items()]]
    return "\n".join(lines) + "\n"
