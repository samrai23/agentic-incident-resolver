"""Step 5's work, in order (BUILD_SPEC 13):

1. archive evidence + diagnosis       (must work: it is also the ledger; else the step fails)
2. ticket                             Jira -> GitHub Issues -> none, idempotent by label
3. draft PR                           only through the gate
4. ServiceNow work note + suggested RCA   never closes or resolves the incident
5. notification                       with links to all of the above
6. actions.json + report.md

Each outward action is isolated: a failure is recorded in `errors` and the rest still
run. `actions.json` is rewritten after every action, and a retried step reads it back, so
nothing is posted twice.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass, field

from pipeline.catalog import Catalog
from pipeline.clients.notifier import Notifier
from pipeline.clients.objectstore import ObjectStore
from pipeline.clients.servicenow import ServiceNowClient
from pipeline.clients.tickets import COPILOT_LABEL, TicketSink, dedupe_label
from pipeline.code.github_writer import RepoWriter
from pipeline.models import (
    ActionResult,
    InvestigateOutput,
    MergeFanoutOutput,
    RCAResponse,
    TicketDraft,
    WorkflowFailure,
)
from pipeline.publish import pull_request, text
from pipeline.publish.archive import RunArchive

log = logging.getLogger("pipeline.publish.service")
ACTIONS = ("archive", "ticket", "pull_request", "servicenow", "notify")


@dataclass
class PublishConfig:
    draft_pr_enabled: bool = True
    pr_confidence_threshold: float = 0.75
    pr_max_lines: int = 200


@dataclass
class Publisher:
    archive_store: ObjectStore
    catalog: Catalog
    notifier: Notifier
    tickets: TicketSink
    servicenow: ServiceNowClient | None
    writer: RepoWriter | None
    config: PublishConfig = field(default_factory=PublishConfig)

    def publish(self, out: InvestigateOutput, failure: WorkflowFailure) -> MergeFanoutOutput:
        out = out.model_copy(update={"rca": out.rca or _placeholder(failure)})
        archive = RunArchive(self.archive_store, out.incident, out.run_id)
        archive.write_inputs(failure, out)  # raises: no ledger, no outward action
        before = archive.previous_actions()
        actions = before.actions.model_copy(update={"errors": {}}) if before else ActionResult()
        actions.archive_uri = archive.uri
        notes: list[str] = []

        def save() -> None:
            archive.write_actions(_output(out, actions, notes))

        def attempt(name: str, fn: Callable[[], None]) -> None:
            actions.skipped.pop(name, None)
            try:
                fn()
            except Exception as exc:
                actions.errors[name] = f"{type(exc).__name__}: {str(exc)[:300]}"
                log.warning("action failed", extra={"action": name, "error": str(exc)[:300]})
            save()

        archive_key = archive.uri
        if actions.ticket_url is None:
            attempt("ticket", lambda: self._ticket(out, failure, archive_key, actions))
        if actions.pr_url is None:
            attempt("pull_request", lambda: self._pull_request(out, failure, actions))
        links = _links(actions, archive_key)
        if not actions.servicenow_updated:
            attempt("servicenow", lambda: self._servicenow(out, links, actions))
        if actions.notification is None:
            attempt("notify", lambda: self._notify(out, links, actions))
        if before:
            notes.append("retry: actions already done in an earlier attempt were not repeated")
        archive.write_report(text.report_md(out, failure, links, _summary(actions)))
        result = _output(out, actions, notes)
        archive.write_actions(result)
        return result

    # ------------------------------------------------------------------ actions
    def _ticket(
        self,
        out: InvestigateOutput,
        failure: WorkflowFailure,
        archive_key: str,
        actions: ActionResult,
    ) -> None:
        draft = TicketDraft(
            title=text.ticket_title(out),
            body=text.ticket_body(out, failure, archive_key),
            labels=[COPILOT_LABEL],
            dedupe_label=dedupe_label(out.incident.nr_issue_id),
        )
        ref = self.tickets.ensure(draft)
        if ref is None:
            actions.skipped["ticket"] = "no ticket system configured (TICKET_SINK)"
            return
        actions.ticket_url, actions.ticket_system = ref.url, ref.system

    def _pull_request(
        self, out: InvestigateOutput, failure: WorkflowFailure, actions: ActionResult
    ) -> None:
        if not self.config.draft_pr_enabled:
            actions.skipped["pull_request"] = "draft PRs are turned off (DRAFT_PR_ENABLED)"
            return
        change, reason = pull_request.gate(
            out,
            failure,
            self.catalog,
            threshold=self.config.pr_confidence_threshold,
            max_lines=self.config.pr_max_lines,
        )
        if change is None:
            actions.skipped["pull_request"] = f"gate: {reason}"
            return
        if self.writer is None:
            actions.skipped["pull_request"] = "no GitHub writer (CODE_REPO_MODE is not github)"
            return
        outcome = pull_request.open_draft_pr(
            self.writer, out, failure, change, ticket_url=actions.ticket_url
        )
        actions.pr_branch = outcome.branch
        if outcome.pr is None:
            actions.skipped["pull_request"] = outcome.reason or "no PR"
        else:
            actions.pr_url = outcome.pr.url

    def _servicenow(
        self, out: InvestigateOutput, links: dict[str, str], actions: ActionResult
    ) -> None:
        number = out.incident.inc_id
        if self.servicenow is None:
            actions.skipped["servicenow"] = "no ServiceNow client"
            return
        if number is None:
            actions.skipped["servicenow"] = "no INC linked to this issue"
            return
        rca = out.rca
        assert rca is not None
        inc = self.servicenow.get_incident(number)
        if inc is None:
            raise LookupError(f"{number} not found in ServiceNow")
        if inc.resolved:
            actions.skipped["servicenow"] = f"{number} is already resolved; left untouched"
            return
        # One PATCH: the note and the field. On an instance without the custom field the
        # note alone carries the whole suggestion, so nothing is lost.
        self.servicenow.update_incident(
            inc.sys_id,
            {
                "work_notes": text.work_note(out, links),
                "u_ai_suggested_rca": text.suggested_rca(rca),
            },
        )
        actions.servicenow_updated = True

    def _notify(self, out: InvestigateOutput, links: dict[str, str], actions: ActionResult) -> None:
        actions.notification = self.notifier.send(text.notification(out, links))


def _placeholder(failure: WorkflowFailure) -> RCAResponse:
    """Step 4 always writes an RCA; this only covers a hand-made artifact without one."""
    return RCAResponse(
        inc_id=failure.inc_context.inc_id,
        root_cause="No diagnosis was produced. Evidence is attached for a human to review.",
        fix_steps=[],
        confidence=0.0,
        source_path="none",
        similar_incs=[],
        similarity=None,
        category="unknown",
        failed_step=failure.failed_step,
        evidence_refs=["alert", "log"],
        code_change=None,
        needs_human=True,
        llm_calls=0,
        tool_calls=[],
    )


def _links(actions: ActionResult, archive_key: str) -> dict[str, str]:
    links = {}
    if actions.ticket_url:
        links["Ticket"] = actions.ticket_url
    if actions.pr_url:
        links["Draft PR"] = actions.pr_url
    links["Archive"] = archive_key
    return links


def _summary(actions: ActionResult) -> str:
    rows = [
        f"- ticket: {actions.ticket_url or '-'} ({actions.ticket_system})",
        f"- draft PR: {actions.pr_url or '-'}",
        f"- ServiceNow updated: {'yes' if actions.servicenow_updated else 'no'}",
        f"- notification: {actions.notification or '-'}",
    ]
    rows += [f"- skipped {k}: {v}" for k, v in actions.skipped.items()]
    rows += [f"- FAILED {k}: {v}" for k, v in actions.errors.items()]
    return "\n".join(rows)


def _output(out: InvestigateOutput, actions: ActionResult, notes: list[str]) -> MergeFanoutOutput:
    return MergeFanoutOutput(
        run_id=out.run_id,
        incident=out.incident,
        actions=actions.model_copy(deep=True),
        notes=list(notes),
    )
