"""The collector against real failures captured from the kind cluster.

`tests/fixtures/argo/<case>/` holds, for each injected fault, the Workflow object from the
Argo API, every archived step log as Argo wrote it to S3 (with S3's LastModified in
`logs/_index.json`) and the marts the failing step read. Each case is collected twice:

* `api`     the workflow is still in Argo (within its TTL);
* `archive` Argo has dropped it; only the S3 archive is left.

Both must produce the same evidence. Fixture directory names are test-only labels; the
leak test makes sure none of them reaches the evidence.
"""

from __future__ import annotations

import json
import re
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest

from _lib.catalog import SCENARIOS
from pipeline.catalog import get_catalog
from pipeline.clients.argo import FakeArgoClient
from pipeline.clients.dataquality import DataQuality
from pipeline.clients.logstore import LocalLogStore
from pipeline.evidence.collector import Collector
from pipeline.models import FetchContextOutput, IncidentContext, WorkflowFailure

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "argo"

# case -> (failed step, kind, attempts of that step, signature start, failing DQ checks,
#          first stack file)
EXPECTED: dict[str, tuple[str, str, int, str, set[str], str | None]] = {
    "missing_dates": (
        "input-sanity",
        "python_exception",
        1,
        "AssertionError: transactions has 3 missing week(s): <date>",
        {"missing_periods"},
        "sales_forecast/input_sanity.py",
    ),
    "schema_drift": (
        "feature-builder",
        "python_exception",
        1,
        "KeyError: 'store_id'",
        {"schema_diff"},
        "sales_forecast/feature_builder.py",
    ),
    "oom": (
        "train-model",
        "oom_killed",
        1,
        "OOMKilled exit 137 in step train-model",
        {"row_count"},
        None,
    ),
    "null_keys": (
        "load-promos",
        "python_exception",
        1,
        "ValueError: promotions has 8 row(s) with null promo_id",
        {"nulls"},
        "promo_uplift/load_promos.py",
    ),
    "zero_baseline": (
        "uplift-calc",
        "python_exception",
        1,
        "ZeroDivisionError: float division by zero",
        {"value_range"},
        "promo_uplift/uplift_calc.py",
    ),
    "upstream_timeout": (
        "publish-results",
        "timeout",
        3,
        "TimeoutError: POST http://results-api.",
        set(),
        "promo_uplift/publish_results.py",
    ),
    "bad_deploy": (
        "feature-builder",
        "python_exception",
        1,
        "KeyError: 'unit_qty'",
        set(),
        "sales_forecast/feature_builder.py",
    ),
}


def _case(name: str) -> dict[str, Any]:
    return json.loads((FIXTURES / name / "case.json").read_text(encoding="utf-8"))


def _incident(case: dict[str, Any]) -> IncidentContext:
    return IncidentContext(
        run_id="aiops-pipeline-test",
        source="manual",
        nr_issue_id="00000000-0000-4000-8000-000000000001",
        inc_id=None,
        short_desc=f"{case['workflow']} in {case['namespace']} failed",
        description="synthetic",
        workflow_run=case["workflow"],
        namespace=case["namespace"],
        client=case["client"],
        team=None,
        pipeline=case["pipeline"],
        opened_at=datetime.fromisoformat(case["created_at"].replace("Z", "+00:00")),
    )


def _collect(name: str, path: str) -> WorkflowFailure:
    case = _case(name)
    argo = FakeArgoClient()
    if path == "api":
        wf = json.loads((FIXTURES / name / "workflow.json").read_text(encoding="utf-8"))
        argo.workflows[(case["namespace"], case["workflow"])] = wf
    catalog = get_catalog()
    dq = DataQuality(catalog, (FIXTURES / name / "marts").resolve().as_posix())
    collector = Collector(argo, LocalLogStore(FIXTURES / name / "logs"), catalog, dq)
    return collector.collect(_incident(case))


def test_every_scenario_has_a_fixture() -> None:
    assert set(EXPECTED) == set(SCENARIOS)
    for name in SCENARIOS:
        assert (FIXTURES / name / "workflow.json").is_file(), (
            f"run scripts/capture_fixtures.py {name}"
        )


@pytest.mark.parametrize("path", ["api", "archive"])
@pytest.mark.parametrize("name", sorted(EXPECTED))
def test_collect(name: str, path: str) -> None:
    step, kind, attempts, signature, dq_failed, first_file = EXPECTED[name]
    f = _collect(name, path)

    assert f.source == ("argo_api" if path == "api" else "s3_archive")
    assert f.workflow_phase == "Failed"
    assert f.failed_step == step and f.failure_kind == kind
    assert f.primary is not None and f.primary.attempt == attempts  # last attempt
    assert [n.attempt for n in f.failed_nodes if n.step == step] == list(range(1, attempts + 1))
    assert all(n.template not in ("record-failure", "push-failure-event") for n in f.failed_nodes)
    assert f.failed_pod and f.failed_pod.startswith(f.inc_context.workflow_run + "-" + step)
    assert f.error_signature.startswith(signature)
    assert {d.check for d in f.data_quality if not d.passed} == dq_failed
    assert (f.stack_files[0] if f.stack_files else None) == first_file
    assert f.log_path and f.log_path.startswith("s3://argo-artifacts/argo-wf-artifacts/")
    assert f.final_message and step in f.final_message
    # The LLM context window: header + the tail of the failing attempt's own log.
    head = f.traceback.splitlines()
    assert head[0] == "=== WORKFLOW FAILURE CONTEXT ===" and f"failed_step  : {step}" in head
    assert f"log_path     : {f.log_path}" in head
    if kind == "oom_killed":
        assert f.primary.exit_code == 137 and f.primary.termination_reason == "OOMKilled"
        assert not f.stack_files
    else:
        assert f.primary.exit_code == 1 and "Traceback" in f.traceback


@pytest.mark.parametrize("name", sorted(EXPECTED))
def test_api_and_archive_paths_agree(name: str) -> None:
    api, archive = _collect(name, "api"), _collect(name, "archive")
    same = (
        "failed_step",
        "failed_pod",
        "failure_kind",
        "error_signature",
        "traceback",
        "error_lines",
        "warn_lines",
        "stack_files",
        "log_path",
        "data_quality",
    )
    for field in same:
        assert getattr(api, field) == getattr(archive, field), field
    key = lambda n: (n.step, n.attempt, n.exit_code, n.termination_reason, n.log_key)  # noqa: E731
    assert [key(n) for n in api.failed_nodes] == [key(n) for n in archive.failed_nodes]


@pytest.mark.parametrize("name", sorted(EXPECTED))
def test_evidence_never_names_the_scenario(name: str) -> None:
    """Nothing the copilot sees may carry a scenario key or the injector's ledger."""
    for path in ("api", "archive"):
        out = FetchContextOutput(run_id="r", failure=_collect(name, path))
        text = out.model_dump_json().lower()
        for key in SCENARIOS:  # as a token: "OOMKilled" is evidence, "oom" would be a leak
            assert not re.search(rf"(?<![a-z0-9_]){key}(?![a-z0-9_])", text), key
        assert "injected" not in text and "inject_fault" not in text


def test_round_trips_as_the_step_artifact(tmp_path: Path) -> None:
    out = FetchContextOutput(run_id="r", failure=_collect("upstream_timeout", "archive"))
    p = tmp_path / "workflow_failure.json"
    p.write_text(out.model_dump_json(), encoding="utf-8")
    assert FetchContextOutput.model_validate_json(p.read_text(encoding="utf-8")) == out


def test_no_workflow_named_in_the_alert_gives_empty_evidence() -> None:
    inc = _incident(_case("oom")).model_copy(update={"workflow_run": None})
    f = Collector(
        FakeArgoClient(), LocalLogStore(FIXTURES / "oom" / "logs"), get_catalog()
    ).collect(inc)
    assert f.source == "none" and f.primary is None and f.failure_kind == "unknown"


def test_expired_and_unarchived_gives_empty_evidence(tmp_path: Path) -> None:
    inc = _incident(_case("oom"))
    f = Collector(FakeArgoClient(), LocalLogStore(tmp_path), get_catalog()).collect(inc)
    assert f.source == "none" and f.failed_nodes == []


def test_dq_outage_does_not_lose_the_evidence(tmp_path: Path) -> None:
    """Marts unreachable: the failure is still described, DQ reports it couldn't read."""
    case = _case("missing_dates")
    catalog = get_catalog()
    dq = DataQuality(catalog, (tmp_path / "nowhere").as_posix())
    c = Collector(FakeArgoClient(), LocalLogStore(FIXTURES / "missing_dates" / "logs"), catalog, dq)
    f = c.collect(_incident(case))
    assert f.failed_step == "input-sanity" and f.source == "s3_archive"
    assert f.data_quality and all(not d.passed for d in f.data_quality)
    assert "unreadable" in f.data_quality[0].detail
