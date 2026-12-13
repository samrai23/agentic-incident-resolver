"""Building blocks of the evidence: log extraction, Argo node rules, alert parsing, INC lookup."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from pipeline.catalog import get_catalog
from pipeline.clients._http import UpstreamError
from pipeline.clients.logstore import LogObject
from pipeline.clients.servicenow import FakeServiceNowClient
from pipeline.evidence import argo_nodes as an
from pipeline.evidence import log_extractor as lx
from pipeline.evidence.alert_parser import parse_alert
from pipeline.evidence.incident import build_incident, resolve_inc
from pipeline.models import FailedNode, IncidentContext, IssueWebhookPayload, SNIncidentCreate

LOG = """\
2026-12-12T10:00:00.1Z INFO [feature-builder] reading transactions
2026-12-12T10:00:01.2Z WARNING [feature-builder] 3 stores have no sales this week
2026-12-12T10:00:02.3Z ERROR [feature-builder] building features failed
Traceback (most recent call last):
  File "/code/sales_forecast/feature_builder.py", line 51, in <module>
    run_step(STEP, main)
  File "/code/common/runtime.py", line 65, in run_step
    main(log)
  File "/code/sales_forecast/feature_builder.py", line 40, in main
    df["qty"] = df["unit_qty"] * 2
  File "/usr/local/lib/python3.11/site-packages/pandas/core/frame.py", line 4102, in __getitem__
    indexer = self.columns.get_loc(key)
KeyError: 'unit_qty'
"""


# ----------------------------------------------------------------------------- log extractor
def test_extract_finds_traceback_levels_and_our_files() -> None:
    ex = lx.extract(LOG)
    tb = ex.last_traceback
    assert tb is not None and tb.exception == "KeyError: 'unit_qty'"
    assert tb.exception_type == "KeyError"
    assert [f.line for f in tb.frames] == [51, 65, 40, 4102]
    assert ex.stack_files == ["sales_forecast/feature_builder.py", "common/runtime.py"]
    assert ex.warn_lines == ["WARNING [feature-builder] 3 stores have no sales this week"]
    assert ex.error_lines == ["ERROR [feature-builder] building features failed"]
    assert ex.last_line == "KeyError: 'unit_qty'"


def test_python_signature_keeps_our_frames_and_drops_library_ones() -> None:
    sig = lx.python_signature(lx.extract(LOG))
    assert sig.splitlines()[0] == "KeyError: 'unit_qty'"
    assert "sales_forecast/feature_builder.py:40 in main" in sig
    assert "pandas" not in sig


def test_signature_is_stable_across_runs() -> None:
    """Volatile tokens vanish, so two runs of the same bug share one signature."""
    a = lx.normalise("run sales-forecast-x7k2p at 2026-12-01T10:00:00Z id 123456 0xdeadbeef")
    b = lx.normalise("run sales-forecast-q9w8e at 2026-12-08T11:30:12Z id 987654 0x00ff")
    assert a == b == "run sales-forecast-<run> at <date> id <n> <addr>"
    # ... while real step names survive.
    assert lx.normalise("train-model failed") == "train-model failed"
    uuid = "6f0c6b9e-2d4b-4c47-9c1d-1b2a3c4d5e6f"
    assert lx.normalise(f"issue {uuid}") == "issue <uuid>"


def test_chained_exceptions_report_the_last_one() -> None:
    text = (
        "Traceback (most recent call last):\n"
        '  File "/code/a.py", line 1, in f\n'
        "ValueError: inner\n"
        "\n"
        "During handling of the above exception, another exception occurred:\n"
        "\n"
        "Traceback (most recent call last):\n"
        '  File "/code/b.py", line 2, in g\n'
        "RuntimeError: outer\n"
    )
    ex = lx.extract(text)
    assert len(ex.tracebacks) == 2 and ex.last_traceback.exception == "RuntimeError: outer"
    assert ex.stack_files == ["b.py"]


def test_oom_and_generic_signatures() -> None:
    ex = lx.extract("INFO [train-model] materialised block 11/150\n")
    assert lx.oom_signature("train-model", ex) == (
        "OOMKilled exit 137 in step train-model; "
        "log ends: INFO [train-model] materialised block 11/150"
    )
    sig = lx.generic_signature(
        "x", "main: Error (exit code 2)", lx.extract("ERROR boom 2026-01-01\n")
    )
    assert sig == "step x failed; main: Error (exit code 2); ERROR boom <date>"


def test_llm_context_window() -> None:
    ctx = lx.build_llm_context(
        "feature-builder", "wf-abc12", None, "s3://b/k", LOG.splitlines(), window=3
    )
    lines = ctx.splitlines()
    assert lines[0] == "=== WORKFLOW FAILURE CONTEXT ==="
    assert "log_time     : unknown" in lines
    assert lines[6:] == [  # 3 lines from the traceback start, timestamps stripped
        "Traceback (most recent call last):",
        '  File "/code/sales_forecast/feature_builder.py", line 51, in <module>',
        "    run_step(STEP, main)",
    ]
    no_tb = lx.build_llm_context("s", "w", None, None, ["a", "ERROR x", "b"], window=5)
    assert no_tb.splitlines()[-1] == "ERROR x"  # meaningful lines only
    tail = lx.build_llm_context("s", "w", None, None, ["a", "b", "c"], window=2)
    assert tail.splitlines()[-2:] == ["b", "c"]  # nothing meaningful: plain tail
    assert len(lx.build_llm_context("s", "w", None, None, ["ERROR " + "x" * 500] * 50)) == 8000


def test_warn_and_error_lines_are_deduplicated_and_capped() -> None:
    text = "\n".join(["ERROR same"] * 30 + [f"ERROR n{i}" for i in range(30)] + ["WARN w"] * 9)
    ex = lx.extract(text)
    assert len(ex.error_lines) == lx.MAX_ERROR and ex.error_lines.count("ERROR same") <= 1
    assert ex.warn_lines == ["WARN w"]


# ----------------------------------------------------------------------------- Argo nodes
@pytest.mark.parametrize(
    ("message", "expected"),
    [
        ("OOMKilled (exit code 137)", ("OOMKilled", 137)),
        ("main: Error (exit code 1)", ("Error", 1)),
        ("main: OOMKilled (exit code 137)", ("OOMKilled", 137)),
        ("child 'x' failed", (None, None)),
        (None, (None, None)),
    ],
)
def test_parse_exit(message, expected) -> None:
    assert an.parse_exit(message) == expected


def test_attempts_and_pod_names() -> None:
    assert an.attempt_of("publish-results") == 1
    assert an.attempt_of("publish-results(0)") == 1
    assert an.attempt_of("publish-results(2)") == 3
    node = {"id": "promo-uplift-j466n-123", "templateName": "publish-results"}
    assert an.pod_name("promo-uplift-j466n", node) == "promo-uplift-j466n-publish-results-123"


def test_final_message_skips_structural_entries() -> None:
    text = (
        "promo-uplift-j466n [main] Failed: child 'promo-uplift-j466n-1' failed; "
        "publish-results(0) [publish-results] Failed: main: Error (exit code 1); "
        "publish-results(1) [publish-results] Failed: main: Error (exit code 1); "
        "publish-results [] Failed: No more retries left; "
        "[2] [] Failed: child 'promo-uplift-j466n-2' failed"
    )
    assert an.parse_final_message(text) == [
        ("publish-results(0)", "publish-results", "Failed", "main: Error (exit code 1)"),
        ("publish-results(1)", "publish-results", "Failed", "main: Error (exit code 1)"),
    ]
    assert an.final_message_from_log(f"noise\nFINAL_MESSAGE={text}\n") == text
    assert an.final_message_from_log("nothing here") is None


def _node(step: str, attempt: int, **kw) -> FailedNode:
    base = dict(
        node_id=f"n-{step}-{attempt}",
        step=step,
        template=step,
        phase="Failed",
        exit_code=1,
        termination_reason="Error",
        message="main: Error (exit code 1)",
        attempt=attempt,
        started_at=None,
        finished_at=None,
        log_key=None,
    )
    return FailedNode(**(base | kw))


def test_primary_is_last_attempt_of_first_failing_step() -> None:
    nodes = [_node("b", 1), _node("a", 1), _node("a", 2), _node("zz-unknown", 1)]
    p = an.select_primary(nodes, ["a", "b"])
    assert (p.step, p.attempt) == ("a", 2)
    assert an.select_primary([_node("zz", 1)], ["a"]).step == "zz"
    assert an.select_primary([], ["a"]) is None


def test_classify() -> None:
    assert (
        an.classify(_node("s", 1, exit_code=137, termination_reason="OOMKilled"), None, False)
        == "oom_killed"
    )
    assert (
        an.classify(_node("s", 1, exit_code=137, termination_reason=None), None, False)
        == "oom_killed"
    )
    assert an.classify(_node("s", 1, message="ErrImagePull: x"), None, False) == "image_pull"
    assert an.classify(_node("s", 1), "TimeoutError", True) == "timeout"
    assert an.classify(_node("s", 1), "KeyError", True) == "python_exception"
    assert an.classify(_node("s", 1), None, False) == "unknown"


def _obj(step: str, pod_hash: str, minute: int) -> LogObject:
    wf = "promo-uplift-j466n"
    return LogObject(
        key=f"argo-wf-artifacts/pl-x-ns/2026/12/12/{wf}/{wf}-{step}-{pod_hash}/main.log",
        namespace="pl-x-ns",
        workflow=wf,
        pod=f"{wf}-{step}-{pod_hash}",
        step=step,
        last_modified=datetime(2026, 12, 12, 10, minute, tzinfo=timezone.utc),
        size=10,
    )


def test_archive_nodes_follow_final_message_and_creation_order() -> None:
    objs = [
        _obj("publish-results", "3", 9),
        _obj("publish-results", "1", 5),
        _obj("load-promos", "7", 1),
        _obj("record-failure", "8", 10),
    ]
    final = (
        "publish-results(0) [publish-results] Failed: main: Error (exit code 1); "
        "publish-results(1) [publish-results] Failed: main: Error (exit code 1)"
    )
    nodes = an.failed_nodes_from_archive(objs, final, ignore=("record-failure",))
    assert [(n.attempt, n.pod_name.rsplit("-", 1)[-1], n.exit_code) for n in nodes] == [
        (1, "1", 1),
        (2, "3", 1),
    ]
    # No FINAL_MESSAGE: the last step that ran, every attempt, exit code unknown.
    guess = an.failed_nodes_from_archive(objs, None, ignore=("record-failure",))
    assert [(n.step, n.attempt, n.exit_code) for n in guess] == [
        ("publish-results", 1, None),
        ("publish-results", 2, None),
    ]
    assert an.failed_nodes_from_archive([], final) == []


# ----------------------------------------------------------------------------- alert parser
@pytest.mark.parametrize(
    "title",
    [
        "sales-forecast-x7k2p in pl-freshmart-ns failed for team : forecasting",
        "sales-forecast-x7k2p failed | namespace: pl-freshmart-ns | team: forecasting",
    ],
)
def test_parse_alert_title_styles(title: str) -> None:
    p = parse_alert(title, "", get_catalog())
    assert (p.workflow_run, p.pipeline, p.namespace, p.client, p.team) == (
        "sales-forecast-x7k2p",
        "sales-forecast",
        "pl-freshmart-ns",
        "freshmart",
        "forecasting",
    )


def test_parse_alert_never_invents() -> None:
    p = parse_alert("disk-usage-ab12c is high", "unrelated text", get_catalog())
    assert p.model_dump() == dict.fromkeys(p.model_dump())
    # A known pipeline with a wrong-length suffix is not a run name.
    assert parse_alert("sales-forecast-abc failed", "", get_catalog()).workflow_run is None
    # Entity names are the last resort.
    q = parse_alert("Argo workflow failure", "", get_catalog(), entity_names=["promo-uplift-q2w3e"])
    assert q.workflow_run == "promo-uplift-q2w3e" and q.namespace is None


# ----------------------------------------------------------------------------- INC resolution
def _incident(inc_id: str | None = None) -> IncidentContext:
    payload = IssueWebhookPayload.model_validate(
        {
            "issueId": "6f0c6b9e-2d4b-4c47-9c1d-1b2a3c4d5e6f",
            "title": "promo-uplift-q2w3e in pl-urbancart-ns failed for team : promo-analytics",
            "description": "d",
            "state": "ACTIVATED",
            "createdAt": 1765400000000,
            "incidentId": inc_id,
        }
    )
    return build_incident(payload, "run-1", "manual", get_catalog())


def _sn_with_issue() -> FakeServiceNowClient:
    sn = FakeServiceNowClient()
    sn.create_incident(
        SNIncidentCreate(
            short_description="s",
            description="d",
            correlation_id="6f0c6b9e-2d4b-4c47-9c1d-1b2a3c4d5e6f",
        )
    )
    return sn


def test_build_incident_parses_the_alert() -> None:
    inc = _incident()
    assert (inc.workflow_run, inc.namespace, inc.client, inc.team, inc.pipeline) == (
        "promo-uplift-q2w3e",
        "pl-urbancart-ns",
        "urbancart",
        "promo-analytics",
        "promo-uplift",
    )


def test_resolve_prefers_the_payload_inc() -> None:
    sn = _sn_with_issue()
    inc, how = resolve_inc(sn, _incident("INC0010001"), sleep=lambda _: None)
    assert (inc.inc_id, how) == ("INC0010001", "payload")


def test_resolve_by_correlation_id_after_waiting() -> None:
    sn, slept = FakeServiceNowClient(), []

    def sleep(s: float) -> None:  # the INC appears while we wait (the monitor creates it)
        slept.append(s)
        if len(slept) == 2:
            sn.create_incident(
                SNIncidentCreate(
                    short_description="s", description="d", correlation_id=_incident().nr_issue_id
                )
            )

    inc, how = resolve_inc(sn, _incident("INC9999999"), attempts=4, delay_s=1.5, sleep=sleep)
    assert (inc.inc_id, how) == ("INC0010001", "correlation_id") and slept == [1.5, 1.5]


def test_resolve_creates_when_missing_or_reports_not_found() -> None:
    sn = FakeServiceNowClient()
    inc, how = resolve_inc(sn, _incident(), attempts=2, sleep=lambda _: None)
    assert how == "created" and inc.inc_id == "INC0010001"
    assert sn.rows[next(iter(sn.rows))].correlation_id == inc.nr_issue_id
    inc2, how2 = resolve_inc(FakeServiceNowClient(), _incident(), create_missing=False, attempts=1)
    assert (inc2.inc_id, how2) == (None, "not_found")


def test_resolve_survives_a_servicenow_outage() -> None:
    class Down(FakeServiceNowClient):
        def find_by_correlation_id(self, correlation_id: str):
            raise UpstreamError("servicenow", "unreachable")

    inc, how = resolve_inc(Down(), _incident(), sleep=lambda _: None)
    assert (inc.inc_id, how) == (None, "servicenow_unavailable")
