"""Phase 6: the publish step (archive, ticket, draft PR gate, ServiceNow note, notify)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from pipeline.catalog import get_catalog
from pipeline.clients.notifier import FakeNotifier
from pipeline.clients.objectstore import LocalObjectStore
from pipeline.clients.servicenow import FakeServiceNowClient
from pipeline.clients.tickets import FakeTicketSink, dedupe_label
from pipeline.code.github_writer import FakeRepoWriter
from pipeline.code.host import CodeHostError
from pipeline.knowledge.columns import AI_NOTE_MARKER
from pipeline.knowledge.enrichment import InvestigationArchive
from pipeline.knowledge.pdf_parser import drop_ai_notes, to_incident
from pipeline.models import (
    CodeChange,
    DeployChange,
    IncidentContext,
    InvestigateOutput,
    PullRequestRef,
    RCAResponse,
    RouteDecision,
    SNIncidentCreate,
    WorkflowFailure,
)
from pipeline.publish import pull_request, text
from pipeline.publish.archive import read_run
from pipeline.publish.service import PublishConfig, Publisher

ROOT = Path(__file__).resolve().parents[2]
FILE = "promo_uplift/uplift_calc.py"
DEPLOYED = (ROOT / "sample-pipelines" / FILE).read_text(encoding="utf-8")
FIXED = DEPLOYED.replace(
    "    return (promo_sales - baseline_sales) / baseline_sales * 100.0",
    "    if baseline_sales == 0:\n        return 0.0\n"
    "    return (promo_sales - baseline_sales) / baseline_sales * 100.0",
)
ISSUE = "6f0c6b9e-2d4b-4c47-9c1d-1b2a3c4d5e6f"
RUN = f"aiops-pipeline-{ISSUE}"
OPENED = datetime(2026, 12, 20, 9, 30, tzinfo=timezone.utc)


def incident(inc: str | None = "INC0010042") -> IncidentContext:
    return IncidentContext(
        run_id=RUN,
        source="newrelic_mock",
        nr_issue_id=ISSUE,
        inc_id=inc,
        short_desc="promo-uplift-q2w3e in pl-urbancart-ns failed for team : promo-analytics",
        description="",
        workflow_run="promo-uplift-q2w3e",
        namespace="pl-urbancart-ns",
        client="urbancart",
        team="promo-analytics",
        pipeline="promo-uplift",
        opened_at=OPENED,
    )


def failure(deploys: list[DeployChange] | None = None, inc: str | None = "INC0010042"):
    return WorkflowFailure(
        inc_context=incident(inc),
        source="argo_api",
        workflow_phase="Failed",
        final_message="uplift-calc [uplift-calc] Failed: Error (exit code 1)",
        failed_nodes=[],
        primary=None,
        failed_step="uplift-calc",
        failed_pod=None,
        failure_kind="python_exception",
        error_signature="ZeroDivisionError: float division by zero",
        traceback="Traceback ... ZeroDivisionError",
        error_lines=["ZeroDivisionError: float division by zero"],
        warn_lines=[],
        stack_files=[FILE],
        log_path=None,
        data_quality=[],
        recent_deploys=deploys or [],
    )


def rca(**kw) -> RCAResponse:
    base = dict(
        inc_id="INC0010042",
        root_cause="uplift_pct divides by baseline_sales, 0 for a new store. @alice see #12",
        fix_steps=["Guard the zero baseline in uplift_pct", "Re-run promo-uplift"],
        confidence=0.95,
        source_path="gemini_high_conf",
        similar_incs=["INC0001234"],
        similarity=0.9,
        category="code_defect",
        failed_step="uplift-calc",
        evidence_refs=["log", "code:promo_uplift/uplift_calc.py#L1-L36"],
        code_change=CodeChange(
            path=FILE, description="return 0 for a zero baseline", new_content=FIXED
        ),
        needs_human=False,
        llm_calls=1,
        tool_calls=[],
        code_read=True,
    )
    return RCAResponse(**(base | kw))


def investigated(r: RCAResponse | None = None, inc: str | None = "INC0010042") -> InvestigateOutput:
    route = RouteDecision(
        path="one_shot", similarity=0.9, threshold=0.75, top_inc="INC0001234",
        top_failed_step="uplift-calc", top_category="code_defect", failed_step="uplift-calc",
        step_match=True, reason="similar incident",
    )  # fmt: skip
    return InvestigateOutput(run_id=RUN, incident=incident(inc), route=route, rca=r or rca())


@pytest.fixture
def world(tmp_path):
    sn = FakeServiceNowClient()
    inc, _ = sn.ensure_incident(
        SNIncidentCreate(short_description="promo-uplift failed", correlation_id=ISSUE)
    )
    sn.rows[inc.sys_id] = inc.model_copy(update={"number": "INC0010042"})
    store = LocalObjectStore(tmp_path / "archive", "investigations")
    writer = FakeRepoWriter({FILE: DEPLOYED})
    pub = Publisher(
        archive_store=store,
        catalog=get_catalog(),
        notifier=FakeNotifier(),
        tickets=FakeTicketSink(),
        servicenow=sn,
        writer=writer,
        config=PublishConfig(),
    )
    return pub, sn, store, writer


# --------------------------------------------------------------------------- gate
@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ({"category": "data_issue"}, "category is data_issue"),
        ({"confidence": 0.74}, "confidence 0.74 is below 0.75"),
        ({"code_change": None}, "proposes no code change"),
        (
            {
                "code_change": CodeChange(
                    path="sales_forecast/x.py", description="d", new_content="x = 1\n"
                )
            },
            "outside the pipeline's directory promo_uplift/",
        ),
        (
            {
                "code_change": CodeChange(
                    path="promo_uplift/../common/io.py", description="d", new_content="x=1"
                )
            },
            "outside",
        ),
        (
            {
                "code_change": CodeChange(
                    path="promo_uplift/conf.yaml", description="d", new_content="a: 1"
                )
            },
            "not a Python file",
        ),
        (
            {"code_change": CodeChange(path=FILE, description="d", new_content="x = 1\n" * 200)},
            "has 200 lines (limit 200)",
        ),
        (
            {"code_change": CodeChange(path=FILE, description="d", new_content="def f(:\n")},
            "does not parse",
        ),
    ],
)
def test_gate_refuses_unless_every_condition_holds(change, reason):
    out = investigated(rca(**change))
    kept, why = pull_request.gate(out, failure(), get_catalog(), threshold=0.75, max_lines=200)
    assert kept is None and reason in why


def test_gate_accepts_a_confident_valid_fix_in_the_pipeline_dir():
    kept, why = pull_request.gate(
        investigated(), failure(), get_catalog(), threshold=0.75, max_lines=200
    )
    assert why is None and kept.path == FILE


def test_compare_catches_unchanged_and_truncated_files():
    assert "already has this content" in pull_request.compare(DEPLOYED, DEPLOYED + "\n")
    truncated = FIXED.split("def compute_uplift")[0]
    assert "drops compute_uplift, main" in pull_request.compare(DEPLOYED, truncated)
    assert pull_request.compare(DEPLOYED, FIXED) is None


# --------------------------------------------------------------------------- draft PR
def test_draft_pr_targets_the_pipelines_branch_and_is_idempotent():
    writer = FakeRepoWriter({FILE: DEPLOYED})
    sha = "1a2b3c4d5e6f7a8b9c0d"
    deploy = DeployChange(
        sha=sha, author="Robin Vale", committed_at=OPENED - timedelta(hours=1),
        message="refactor uplift", files=[FILE],
    )  # fmt: skip
    out = investigated()
    first = pull_request.open_draft_pr(
        writer, out, failure([deploy]), out.rca.code_change, ticket_url="https://jira.test/OPS-1"
    )
    assert first.branch == "copilot/INC0010042" and first.pr.draft
    assert writer.branches["copilot/INC0010042"][FILE] == FIXED
    assert writer.branches["pipelines"][FILE] == DEPLOYED  # the deployed branch is untouched
    assert writer.titles == ["[copilot] promo-uplift: return 0 for a zero baseline"]
    body = first.pr.body
    assert pull_request.marker(ISSUE) in body and RUN in body
    assert f"[{sha[:7]}](https://github.test/commit/{sha})" in body  # the suspected deploy
    assert "@​alice" in body and "#​12" in body  # no pings, no cross-links
    assert "https://jira.test/OPS-1" in body
    writes = list(writer.writes)

    again = pull_request.open_draft_pr(writer, out, failure(), out.rca.code_change, ticket_url=None)
    assert again.pr.url == first.pr.url and writer.writes == writes  # nothing new


def test_a_pr_closed_by_a_person_stays_closed():
    writer = FakeRepoWriter({FILE: DEPLOYED})
    out = investigated()
    first = pull_request.open_draft_pr(writer, out, failure(), out.rca.code_change, ticket_url=None)
    writer.prs[first.branch] = [first.pr.model_copy(update={"state": "closed"})]
    again = pull_request.open_draft_pr(writer, out, failure(), out.rca.code_change, ticket_url=None)
    assert again.pr is None and "closed by a person" in again.reason


def test_same_inc_number_from_another_instance_gets_its_own_branch():
    writer = FakeRepoWriter({FILE: DEPLOYED})
    writer.branches["copilot/INC0010042"] = {FILE: DEPLOYED}
    writer.prs["copilot/INC0010042"] = [
        PullRequestRef(number=1, url="u", body=pull_request.marker("other-issue"))
    ]
    out = investigated()
    got = pull_request.open_draft_pr(writer, out, failure(), out.rca.code_change, ticket_url=None)
    assert got.branch == "copilot/INC0010042-6f0c6b9e" and got.pr is not None


def test_no_pr_when_the_deployed_file_is_already_fixed_or_the_fix_is_truncated():
    writer = FakeRepoWriter({FILE: FIXED})
    out = investigated()
    got = pull_request.open_draft_pr(writer, out, failure(), out.rca.code_change, ticket_url=None)
    assert got.pr is None and "already has this content" in got.reason and not writer.writes


def test_writer_refuses_the_deployed_branch_and_foreign_branches():
    writer = FakeRepoWriter({FILE: DEPLOYED})
    for branch in ("pipelines", "main", "feature/x", "copilot/../main"):
        with pytest.raises(CodeHostError, match="refusing"):
            writer.put_file(FILE, "x", branch, "m", None)


# --------------------------------------------------------------------------- publisher
def test_publish_does_every_action_once_with_links(world):
    pub, sn, store, _writer = world
    result = pub.publish(investigated(), failure())
    a = result.actions
    assert a.ticket_system == "jira" and a.ticket_url == "https://jira.test/browse/OPS-1"
    assert a.pr_url and a.pr_branch == "copilot/INC0010042"
    assert a.servicenow_updated and a.notification == "fake"
    assert not a.errors and not a.skipped

    inc = sn.get_incident("INC0010042")
    assert inc.state == "1"  # never resolved or closed by the copilot
    assert inc.work_notes.startswith(AI_NOTE_MARKER)
    assert a.ticket_url in inc.work_notes and a.pr_url in inc.work_notes and RUN in inc.work_notes
    assert inc.u_ai_suggested_rca.startswith("uplift_pct divides")

    [msg] = pub.notifier.sent
    assert msg.inc_id == "INC0010042" and msg.failed_step == "uplift-calc"
    assert msg.links == {"Ticket": a.ticket_url, "Draft PR": a.pr_url, "Archive": a.archive_uri}
    [(_, draft)] = pub.tickets.tickets.values()
    assert draft.dedupe_label == dedupe_label(ISSUE) and draft.labels == ["incident-copilot"]
    assert "@​alice" in draft.body

    run = read_run(store, RUN)
    assert run["evidence"]["failed_step"] == "uplift-calc"
    assert run["diagnosis"]["rca"]["category"] == "code_defect"
    assert run["actions"]["actions"]["pr_url"] == a.pr_url
    assert "# INC0010042: promo-uplift failed at uplift-calc" in run["report_md"]
    keys = store.list("2026/12/20/INC0010042/")
    assert {k.rsplit("/", 1)[1] for k in keys} == {
        "evidence.json", "diagnosis.json", "actions.json", "report.md"
    }  # fmt: skip


def test_a_retried_step_repeats_nothing(world):
    pub, sn, _store, writer = world
    first = pub.publish(investigated(), failure())
    notes_before = sn.get_incident("INC0010042").work_notes
    writes = list(writer.writes)
    second = pub.publish(investigated(), failure())
    assert second.actions.ticket_url == first.actions.ticket_url
    assert second.actions.pr_url == first.actions.pr_url
    assert len(pub.notifier.sent) == 1 and len(pub.tickets.tickets) == 1
    assert sn.get_incident("INC0010042").work_notes == notes_before and writer.writes == writes
    assert any("retry" in n for n in second.notes)


def test_one_failing_action_does_not_stop_the_others_and_is_retried(world):
    pub, _sn, _store, _ = world
    pub.notifier.fail = True
    first = pub.publish(investigated(), failure())
    assert "UpstreamError" in first.actions.errors["notify"]
    assert first.actions.servicenow_updated and first.actions.ticket_url
    pub.notifier.fail = False
    second = pub.publish(investigated(), failure())
    assert not second.actions.errors and second.actions.notification == "fake"
    assert len(pub.notifier.sent) == 1


def test_resolved_incident_is_left_alone_and_no_inc_is_skipped(world):
    pub, sn, *_ = world
    inc = sn.get_incident("INC0010042")
    sn.rows[inc.sys_id] = inc.model_copy(update={"state": "6"})
    a = pub.publish(investigated(), failure()).actions
    assert not a.servicenow_updated and "already resolved" in a.skipped["servicenow"]
    assert sn.get_incident("INC0010042").work_notes == ""


def test_without_custom_fields_the_note_carries_the_suggestion(world, tmp_path):
    pub, _, _, _ = world
    sn = FakeServiceNowClient(custom_fields=False)
    inc, _ = sn.ensure_incident(SNIncidentCreate(short_description="x", correlation_id=ISSUE))
    sn.rows[inc.sys_id] = inc.model_copy(update={"number": "INC0010042"})
    pub.servicenow = sn
    pub.publish(investigated(), failure())
    got = sn.get_incident("INC0010042")
    assert got.u_ai_suggested_rca is None
    assert "Suggested cause: uplift_pct divides" in got.work_notes
    assert sn.calls.count(f"update:{got.sys_id}") == 1  # one PATCH, one note


def test_degraded_diagnosis_gets_no_pr_but_everything_else(world):
    pub, *_ = world
    weak = rca(confidence=0.4, needs_human=True, source_path="none", category="unknown")
    a = pub.publish(investigated(weak), failure()).actions
    assert a.pr_url is None and a.skipped["pull_request"].startswith("gate: category is unknown")
    assert a.ticket_url and a.servicenow_updated and a.notification


def test_local_code_mode_has_no_writer(world):
    pub, *_ = world
    pub.writer = None
    a = pub.publish(investigated(), failure()).actions
    assert "no GitHub writer" in a.skipped["pull_request"]


def test_archive_failure_stops_before_any_outward_action(world):
    pub, sn, *_ = world

    class Broken(LocalObjectStore):
        def put(self, *a, **k):
            raise OSError("S3 down")

    pub.archive_store = Broken(Path("unused"))
    with pytest.raises(OSError):
        pub.publish(investigated(), failure())
    assert not pub.notifier.sent and not pub.tickets.tickets
    assert sn.get_incident("INC0010042").work_notes == ""


# --------------------------------------------------------------------------- feedback loop
def test_archived_evidence_is_what_enrichment_reuses(world):
    pub, _, store, _ = world
    pub.publish(investigated(), failure())
    found = InvestigationArchive(store).find("INC0010042", OPENED.date())
    assert found is not None and found.failed_step == "uplift-calc"
    # an INC number from another instance's run is not this incident's evidence
    assert (
        InvestigationArchive(store).find("INC0010042", OPENED.date(), 2, "other-wf-ab12c") is None
    )
    assert InvestigationArchive(store).find("INC0010042", OPENED.date(), 2, "promo-uplift-q2w3e")


def test_ai_notes_never_become_the_confirmed_rca():
    ai = text.work_note(investigated(), {"Archive": "s3://investigations/x/"})
    notes = (
        f"2026-12-20 09:40:00 - copilot (Work notes)\n{ai}\n\n"
        "2026-12-20 10:00:00 - copilot (Work notes)\n[u_ai_suggested_rca]\nRCA: fake\n\n"
        "2026-12-20 11:00:00 - Robin Vale (Work notes)\nRCA: a store with zero baseline sales."
    ).replace("\n", " ")  # the PDF parser sees one line
    assert drop_ai_notes(notes).startswith("2026-12-20 11:00:00 - Robin Vale")
    row = {
        "Number": "INC0010042", "Severity": "2 - High", "Active": "false",
        "Short Description": "s", "Description": "d", "Updated": "2026-12-20 12:00:00",
        "Created": "2026-12-20 09:30:00", "Close code": "Solved (Permanently)",
        "Comments and Work notes": notes, "Steps taken to resolve the issue": "guarded it",
        "Root Cause Category": "Code Defect",
    }  # fmt: skip
    inc = to_incident(row)
    assert inc.rca == "a store with zero baseline sales." and AI_NOTE_MARKER not in inc.work_notes
    # without a human RCA, the human's resolution steps are used, never the AI's text
    row["Comments and Work notes"] = notes.split("2026-12-20 11:00:00")[0]
    assert to_incident(row).rca == "guarded it"


def test_untrusted_text_is_neutralised():
    raw = "ping @team, closes #4, <img src=x onerror=alert(1)> email a@b.c"
    safe = text.neutralise(raw)
    assert "@team" not in safe and "#4" not in safe and "<img" not in safe
    assert "&lt;img" in safe
