"""The custom MCP servers, through the MCP SDK's in-memory client and over real HTTP."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import anyio
import pytest
from mcp.client.client import Client
from mcp.server.mcpserver import MCPServer
from starlette.testclient import TestClient

from mcp_servers._common import transport_security
from mcp_servers.argo_workflows_mcp.server import build_server as build_argo
from mcp_servers.data_quality_mcp.server import build_server as build_dq
from mcp_servers.log_mcp.server import build_server as build_logs
from pipeline.catalog import get_catalog
from pipeline.clients._http import UpstreamError
from pipeline.clients.argo import FakeArgoClient
from pipeline.clients.dataquality import DataQuality
from pipeline.clients.logstore import LocalLogStore

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "argo"
IGNORE = ("record-failure", "push-failure-event")
NS, WF = "pl-urbancart-ns", "promo-uplift-j466n"  # the captured retry case (3 attempts)


def _argo() -> FakeArgoClient:
    fake = FakeArgoClient()
    wf = json.loads((FIXTURES / "upstream_timeout" / "workflow.json").read_text(encoding="utf-8"))
    fake.workflows[(NS, WF)] = wf
    return fake


def _call(server: MCPServer, tool: str, args: dict[str, Any] | None = None):
    async def go():
        async with Client(server) as c:
            return await c.call_tool(tool, args or {})

    return anyio.run(go)


def _tools(server: MCPServer):
    async def go():
        async with Client(server) as c:
            return (await c.list_tools()).tools

    return anyio.run(go)


def _ok(result) -> dict[str, Any]:
    assert not result.is_error, result.content
    return result.structured_content


def _err(result) -> str:
    assert result.is_error
    return result.content[0].text


SERVERS = {
    "argo": (
        lambda: build_argo(_argo(), steps_to_ignore=IGNORE),
        {"get_workflow_summary", "list_failed_nodes", "get_pod_log", "list_recent_runs"},
    ),
    "logs": (
        lambda: build_logs(LocalLogStore(FIXTURES / "upstream_timeout" / "logs")),
        {"find_workflow_logs", "read_log", "extract_errors"},
    ),
    "dq": (
        lambda: build_dq(
            DataQuality(get_catalog(), (FIXTURES / "missing_dates" / "marts").as_posix())
        ),
        {
            "list_tables",
            "freshness",
            "missing_periods",
            "row_count",
            "nulls",
            "value_range",
            "schema_diff",
            "describe_table",
        },
    ),
}


@pytest.mark.parametrize("name", sorted(SERVERS))
def test_tools_are_exactly_the_read_only_set(name: str) -> None:
    build, expected = SERVERS[name]
    tools = _tools(build())
    assert {t.name for t in tools} == expected
    for t in tools:
        a = t.annotations
        assert a.read_only_hint is True and a.destructive_hint is False, t.name
        assert t.description and t.input_schema["type"] == "object"


# ----------------------------------------------------------------------------- argo
def test_argo_summary_and_failed_nodes() -> None:
    server = build_argo(_argo(), steps_to_ignore=IGNORE)
    s = _ok(_call(server, "get_workflow_summary", {"namespace": NS, "workflow": WF}))
    assert s["phase"] == "Failed" and s["pipeline"] == "promo-uplift" and s["client"] == "urbancart"
    assert s["failed_steps"] == ["publish-results"] and s["failed_pods"] == 3
    assert "publish-results" in s["final_message"]

    nodes = _ok(_call(server, "list_failed_nodes", {"namespace": NS, "workflow": WF}))["nodes"]
    assert [(n["step"], n["attempt"], n["exit_code"]) for n in nodes] == [
        ("publish-results", 1, 1),
        ("publish-results", 2, 1),
        ("publish-results", 3, 1),
    ]
    assert all(n["log_key"].endswith("/main.log") for n in nodes)
    with_handlers = _call(
        server,
        "list_failed_nodes",
        {"namespace": NS, "workflow": WF, "include_exit_handlers": True},
    )
    assert len(_ok(with_handlers)["nodes"]) >= 3


def test_argo_pod_log_and_recent_runs() -> None:
    fake = _argo()
    pod = f"{WF}-publish-results-123"
    fake.pod_logs[(NS, pod)] = "\n".join(f"line {i}" for i in range(50))
    server = build_argo(fake, steps_to_ignore=IGNORE)
    log = _ok(
        _call(server, "get_pod_log", {"namespace": NS, "workflow": WF, "pod": pod, "tail": 5})
    )
    assert log["log"].splitlines() == [f"line {i}" for i in range(45, 50)]
    gone = _call(server, "get_pod_log", {"namespace": NS, "workflow": WF, "pod": f"{WF}-x-1"})
    assert "read_log on the archive" in _err(gone)
    other = _call(server, "get_pod_log", {"namespace": NS, "workflow": WF, "pod": "other-wf-x-1"})
    assert "does not belong" in _err(other)

    runs = _ok(_call(server, "list_recent_runs", {"namespace": NS, "pipeline": "promo-uplift"}))
    assert [r["workflow"] for r in runs["runs"]] == [WF]
    assert (
        _ok(_call(server, "list_recent_runs", {"namespace": NS, "pipeline": "nope"}))["runs"] == []
    )


@pytest.mark.parametrize(
    "args",
    [
        {"namespace": "argo", "workflow": WF},  # platform namespace: off limits
        {"namespace": "kube-system", "workflow": WF},
        {"namespace": NS, "workflow": "../../etc"},
        {"namespace": NS, "workflow": "A" * 70},
    ],
)
def test_argo_refuses_out_of_scope_identifiers(args) -> None:
    assert "invalid" in _err(_call(build_argo(_argo()), "get_workflow_summary", args))


def test_argo_expired_and_outage_are_readable_tool_errors() -> None:
    server = build_argo(FakeArgoClient())
    msg = _err(_call(server, "get_workflow_summary", {"namespace": NS, "workflow": WF}))
    assert "not found" in msg and "find_workflow_logs" in msg

    class Down(FakeArgoClient):
        def get_workflow(self, namespace: str, name: str):
            raise UpstreamError("argo", "unreachable after 4 attempts", 503)

    down = _err(
        _call(build_argo(Down()), "get_workflow_summary", {"namespace": NS, "workflow": WF})
    )
    assert "UpstreamError" in down and "unreachable" in down


# ----------------------------------------------------------------------------- logs
def test_logs_find_read_extract() -> None:
    server = build_logs(LocalLogStore(FIXTURES / "upstream_timeout" / "logs"))
    found = _ok(
        _call(
            server,
            "find_workflow_logs",
            {"namespace": NS, "workflow": WF, "day": "2026-12-12", "window_days": 1},
        )
    )
    attempts = [lg["attempt"] for lg in found["logs"] if lg["step"] == "publish-results"]
    assert attempts == [1, 2, 3] and found["searched_days"] == 3
    last = [lg for lg in found["logs"] if lg["step"] == "publish-results"][-1]
    assert last["uri"] == f"s3://argo-artifacts/{last['key']}"

    tail = _ok(_call(server, "read_log", {"key": last["key"], "tail": 3}))
    assert len(tail["log"].splitlines()) == 3

    ex = _ok(_call(server, "extract_errors", {"key": last["key"]}))
    assert ex["exception_type"] == "TimeoutError"
    assert ex["stack_files"][0] == "promo_uplift/publish_results.py"
    assert ex["signature"].startswith("TimeoutError: POST http://results-api.")


@pytest.mark.parametrize(
    "key",
    [
        "argo-wf-artifacts/../secrets/x/2026/12/12/w/p/main.log",
        "argo-wf-artifacts/argo/2026/12/12/wf/pod/main.log",  # not a pipeline namespace
        "some/other/object.json",
    ],
)
def test_logs_refuse_non_log_keys(key: str) -> None:
    server = build_logs(LocalLogStore(FIXTURES / "upstream_timeout" / "logs"))
    assert "not a step-log key" in _err(_call(server, "read_log", {"key": key}))


def test_logs_bad_day_and_missing_object() -> None:
    server = build_logs(LocalLogStore(FIXTURES / "upstream_timeout" / "logs"))
    assert "YYYY-MM-DD" in _err(
        _call(server, "find_workflow_logs", {"namespace": NS, "day": "12/12/2026"})
    )
    missing = "argo-wf-artifacts/pl-urbancart-ns/2026/12/12/wf-ab1c2/wf-ab1c2-x-1/main.log"
    assert "FileNotFoundError" in _err(_call(server, "read_log", {"key": missing}))


# ----------------------------------------------------------------------------- data quality
def test_dq_tools_on_the_captured_marts() -> None:
    server = build_dq(DataQuality(get_catalog(), (FIXTURES / "missing_dates" / "marts").as_posix()))
    gaps = _ok(_call(server, "missing_periods", {"client": "freshmart", "table": "transactions"}))
    assert gaps["passed"] is False and "missing W period(s)" in gaps["detail"]
    schema = _ok(_call(server, "schema_diff", {"client": "freshmart", "table": "transactions"}))
    assert schema["passed"] is True
    fresh = _ok(
        _call(
            server,
            "freshness",
            {"client": "freshmart", "table": "transactions", "as_of": "2026-12-12"},
        )
    )
    assert fresh["check"] == "freshness"
    desc = _ok(_call(server, "describe_table", {"client": "freshmart", "table": "transactions"}))
    assert desc["rows"] > 0 and {c["name"] for c in desc["columns"]} >= {"store_id", "week_start"}
    tables = _ok(_call(server, "list_tables"))["tables"]
    assert set(tables) == {"transactions", "sku_catalog", "promotions"}
    assert tables["promotions"]["ranges"]["baseline_sales"] == {"gt": 0.0}


def test_dq_refuses_injection_and_unknown_names() -> None:
    server = build_dq(DataQuality(get_catalog(), (FIXTURES / "missing_dates" / "marts").as_posix()))
    bad = _call(server, "nulls", {"client": "x'; DROP", "table": "transactions", "column": "a"})
    assert "DataQualityError" in _err(bad)
    assert "DataQualityError" in _err(
        _call(server, "row_count", {"client": "freshmart", "table": "users"})
    )
    assert "as_of" in _err(
        _call(
            server, "freshness", {"client": "freshmart", "table": "transactions", "as_of": "soon"}
        )
    )


# ----------------------------------------------------------------------------- HTTP transport
def _http(server: MCPServer, host: str = "argo-workflows-mcp") -> TestClient:
    app = server.streamable_http_app(
        streamable_http_path="/mcp",
        json_response=True,
        stateless_http=True,
        transport_security=transport_security(host, 8001),
    )
    return TestClient(app, base_url=f"http://{host}:8001")


INIT = {
    "jsonrpc": "2.0",
    "id": 1,
    "method": "initialize",
    "params": {
        "protocolVersion": "2025-06-18",
        "capabilities": {},
        "clientInfo": {"name": "test", "version": "0"},
    },
}
HEADERS = {"Accept": "application/json, text/event-stream", "Content-Type": "application/json"}


def test_http_health_and_initialize() -> None:
    with _http(build_argo(_argo())) as tc:
        assert tc.get("/healthz").json() == {"status": "ok", "server": "argo-workflows-mcp"}
        r = tc.post("/mcp", json=INIT, headers=HEADERS)
        assert r.status_code == 200, r.text
        info = r.json()["result"]["serverInfo"]
        assert info["name"] == "argo-workflows-mcp"


def test_http_rejects_a_foreign_host_header() -> None:
    """DNS-rebinding guard: a page on evil.example can't drive the server via the browser."""
    with _http(build_argo(_argo())) as tc:
        r = tc.post("/mcp", json=INIT, headers=HEADERS | {"Host": "evil.example"})
        assert r.status_code in (400, 403, 421)
        r = tc.post("/mcp", json=INIT, headers=HEADERS | {"Origin": "http://evil.example"})
        assert r.status_code in (400, 403)


def test_allowed_hosts_include_extra_names(monkeypatch) -> None:
    monkeypatch.setenv("MCP_ALLOWED_HOSTS", "log-mcp.aiops.svc.cluster.local")
    ts = transport_security("log-mcp", 8002)
    assert {"log-mcp:8002", "log-mcp.aiops.svc.cluster.local:8002", "localhost"} <= set(
        ts.allowed_hosts
    )
    assert "http://localhost:6274" in ts.allowed_origins  # MCP Inspector
