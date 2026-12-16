"""Router (12.2), merger guardrails (12.6) and prompts, including the leak test (16)."""

from __future__ import annotations

import re
from datetime import datetime, timezone

import pytest
from test_collector_fixtures import EXPECTED, _collect

from _lib.catalog import SCENARIOS
from pipeline.catalog import get_catalog
from pipeline.code.host import FakeCodeHost
from pipeline.code.locate import locate_code
from pipeline.investigation.merger import check_code_change, filter_refs, merge
from pipeline.investigation.prompts import (
    normalise_prompt,
    novel_prompt,
    one_shot_prompt,
    render_evidence,
)
from pipeline.investigation.router import route
from pipeline.models import CodeChange, DeployChange, HistoricalIncident, RCADraft

UTC = timezone.utc


def hit(
    inc: str = "INC0011585",
    cosine: float = 0.9,
    step: str | None = "feature-builder",
    category: str = "code_defect",
) -> HistoricalIncident:
    return HistoricalIncident(
        inc_id=inc,
        created_at=datetime(2026, 6, 1, tzinfo=UTC),
        pipeline="sales-forecast",
        failed_step=step,
        error_signature="KeyError: 'x'",
        root_cause_category=category,
        rca="A column was renamed.",
        steps_to_resolve="Revert the rename.",
        dense_cosine=cosine,
        fused_score=0.03,
    )


def draft(**kw: object) -> RCADraft:
    base = {
        "root_cause": "The step reads a column the input no longer has.",
        "category": "code_defect",
        "failed_step": "something-else",
        "fix_steps": ["Revert the change", " "],
        "evidence_refs": ["[log]", "deploy:1234567", "inc:INC0011585", "made-up"],
        "confidence": 0.95,
    }
    return RCADraft.model_validate(base | kw)


# ------------------------------------------------------------------ router
def test_known_pattern_at_the_same_step_goes_one_shot() -> None:
    failure = _collect("schema_drift", "api")
    decision = route(failure, [hit(cosine=0.91, step="feature-builder")], 0.75)
    assert decision.path == "one_shot" and decision.step_match and decision.override is None
    assert decision.similarity == 0.91 and "0.910 >= 0.75" in decision.reason


def test_below_threshold_or_other_step_or_empty_kb_goes_novel() -> None:
    failure = _collect("schema_drift", "api")
    low = route(failure, [hit(cosine=0.6)], 0.75)
    assert low.path == "novel" and "< threshold" in low.reason
    other = route(failure, [hit(cosine=0.95, step="input-sanity")], 0.75)
    assert other.path == "novel" and not other.step_match and "input-sanity" in other.reason
    empty = route(failure, [], 0.75)
    assert empty.path == "novel" and empty.similarity == 0.0 and empty.top_inc is None


def test_oom_with_a_resource_limits_match_goes_one_shot() -> None:
    failure = _collect("oom", "api")
    decision = route(
        failure, [hit(cosine=0.5, step="train-model", category="resource_limits")], 0.75
    )
    assert decision.path == "one_shot" and decision.override == "oom_known_resource_limits"


def test_a_deploy_touching_the_stack_forces_the_novel_path() -> None:
    failure = _collect("bad_deploy", "api")
    deploy = DeployChange(
        sha="abcdef1234",
        author="Robin Vale",
        committed_at=datetime(2026, 12, 12, tzinfo=UTC),
        message="refactor",
        files=["sales_forecast/feature_builder.py"],
    )
    failure = failure.model_copy(update={"recent_deploys": [deploy]})
    decision = route(failure, [hit(cosine=0.99)], 0.75)  # history says "known"
    assert decision.path == "novel" and decision.override == "deploy_touches_stack"
    assert "abcdef1" in decision.reason and "feature_builder.py" in decision.reason
    unrelated = deploy.model_copy(update={"files": ["sales_forecast/other.py"]})
    assert (
        route(failure.model_copy(update={"recent_deploys": [unrelated]}), [hit()], 0.75).path
        == "one_shot"
    )


# ------------------------------------------------------------------ merger
def _merge(d: RCADraft | None, **kw: object):
    failure = _collect("bad_deploy", "api")
    args = {
        "failure": failure,
        "catalog": get_catalog(),
        "source_path": "gemini_high_conf",
        "route": route(failure, [hit()], 0.75),
        "similar": [hit(), hit("INC2"), hit("INC3"), hit("INC4")],
        "allowed_refs": [
            "alert",
            "log",
            "deploy:1234567",
            "inc:INC0011585",
            "code:sales_forecast/feature_builder.py#L1-L44",
        ],
        "code_paths": ["sales_forecast/feature_builder.py"],
        "code_read": True,
        "llm_calls": 1,
    }
    return merge(d, **(args | kw))


def test_merger_normalises_refs_steps_and_similar() -> None:
    rca = _merge(draft())
    assert rca.evidence_refs == ["log", "deploy:1234567", "inc:INC0011585"]
    assert rca.failed_step == "feature-builder"  # from the evidence, not the model
    assert rca.fix_steps == ["Revert the change"]
    assert rca.similar_incs == ["INC0011585", "INC2", "INC3"]
    assert rca.confidence == 0.95 and not rca.needs_human and rca.source_path == "gemini_high_conf"


def test_confidence_caps() -> None:
    assert _merge(draft(), code_read=False).confidence == 0.5
    capped = _merge(draft(), budget_exhausted=True)
    assert capped.confidence == 0.6 and capped.needs_human
    assert "capped" in capped.raw_llm_output


def test_needs_human_when_unsure() -> None:
    assert _merge(draft(confidence=0.4)).needs_human
    assert _merge(draft(category="unknown")).needs_human
    assert _merge(draft(needs_human=True)).needs_human


def test_code_change_guardrails() -> None:
    good = CodeChange(
        path="/code/sales_forecast/feature_builder.py", description="d", new_content="x = 1\n"
    )
    kept, why = check_code_change(good, "sales_forecast", ["sales_forecast/feature_builder.py"])
    assert kept is not None and kept.path == "sales_forecast/feature_builder.py" and why is None
    outside = good.model_copy(update={"path": "promo_uplift/uplift_calc.py"})
    assert check_code_change(outside, "sales_forecast", [])[0] is None
    escape = good.model_copy(update={"path": "sales_forecast/../promo_uplift/x.py"})
    assert check_code_change(escape, "sales_forecast", [])[0] is None
    unseen = good.model_copy(update={"path": "sales_forecast/other.py"})
    assert (
        check_code_change(unseen, "sales_forecast", ["sales_forecast/feature_builder.py"])[0]
        is None
    )
    broken = good.model_copy(update={"new_content": "def (:\n"})
    dropped, why = check_code_change(broken, "sales_forecast", [])
    assert dropped is None and "not valid Python" in (why or "")
    rca = _merge(draft(code_change=outside))
    assert rca.code_change is None and "outside" in rca.raw_llm_output


def test_no_draft_gives_an_evidence_only_diagnosis() -> None:
    rca = _merge(
        None, source_path="none", degraded_reason="daily LLM budget spent", budget_exhausted=True
    )
    assert rca.source_path == "none" and rca.category == "unknown" and rca.confidence == 0
    assert rca.needs_human and rca.budget_exhausted and "budget" in rca.root_cause
    assert rca.failed_step == "feature-builder" and rca.evidence_refs == ["alert", "log"]


def test_filter_refs() -> None:
    assert filter_refs(["[LOG]", "`alert`", "log", "x"], ["alert", "log"]) == ["log", "alert"]


# ------------------------------------------------------------------ prompts
def test_evidence_defines_citation_ids() -> None:
    failure = _collect("missing_dates", "api")
    code = locate_code(
        failure, get_catalog(), FakeCodeHost({"sales_forecast/input_sanity.py": "a = 1\n" * 80})
    )
    pack = render_evidence(failure, [hit()], code)
    assert pack.refs[:2] == ["alert", "log"]
    assert "dq:transactions.missing_periods" in pack.refs and "inc:INC0011585" in pack.refs
    assert any(r.startswith("code:sales_forecast/input_sanity.py#L") for r in pack.refs)
    assert pack.code_read
    assert "[dq:transactions.missing_periods] FAILED" in pack.text


@pytest.mark.parametrize("name", sorted(EXPECTED))
def test_prompts_never_name_the_scenario(name: str) -> None:
    """Nothing sent to a model may carry a scenario key or the injector's ledger."""
    for path in ("api", "archive"):
        failure = _collect(name, path)
        pack = render_evidence(failure, [hit()], [])
        for text in (
            one_shot_prompt(pack),
            novel_prompt(pack, "hint", route(failure, [hit()], 0.75).reason),
            novel_prompt(pack, "hint", route(failure, [], 0.75).reason),
            normalise_prompt(pack, "findings", ["argo_workflows.get_pod_log"]),
        ):
            lowered = text.lower()
            for key in SCENARIOS:
                assert not re.search(rf"(?<![a-z0-9_]){key}(?![a-z0-9_])", lowered), (name, key)
            assert "injected" not in lowered and "inject_fault" not in lowered
