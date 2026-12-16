"""Phase 4: the incident-history MCP server (in-memory MCP client) and its manifests."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import anyio
import pytest
import yaml
from mcp.client.client import Client
from mcp.server.mcpserver import MCPServer

from mcp_servers.historical_inc_mcp.server import build_server
from pipeline.catalog import get_catalog
from pipeline.clients.logstore import LocalLogStore
from pipeline.clients.objectstore import LocalObjectStore
from pipeline.knowledge.embedder import HashingEmbedder
from pipeline.knowledge.enrichment import Enricher
from pipeline.knowledge.refresh import CsvExporter, KnowledgeRefresher
from pipeline.knowledge.retriever import ReloadingRetriever

ROOT = Path(__file__).resolve().parents[2]
EMB = HashingEmbedder()


def _call(server: MCPServer, tool: str, args: dict[str, Any] | None = None):
    async def go():
        async with Client(server) as c:
            return await c.call_tool(tool, args or {})

    return anyio.run(go)


def _ok(result) -> dict[str, Any]:
    assert not result.is_error, result.content
    return result.structured_content


@pytest.fixture(scope="module")
def kb(kb_history, tmp_path_factory) -> Path:
    kb_dir = tmp_path_factory.mktemp("kb")
    KnowledgeRefresher(
        CsvExporter(kb_history / "servicenow_export.csv"),
        LocalObjectStore(kb_dir),
        Enricher(LocalLogStore(kb_history / "history_logs"), get_catalog()),
        EMB,
    ).run("t1")
    return kb_dir


@pytest.fixture
def server(kb) -> MCPServer:
    return build_server(ReloadingRetriever(LocalObjectStore(kb), EMB, interval_s=0))


def test_tools_are_read_only(server) -> None:
    async def go():
        async with Client(server) as c:
            return (await c.list_tools()).tools

    tools = {t.name: t for t in anyio.run(go)}
    assert set(tools) == {"search_similar_incidents", "get_incident", "kb_status"}
    assert all(t.annotations.read_only_hint for t in tools.values())


def test_search_returns_resolved_incidents_with_cosine(server) -> None:
    out = _ok(
        _call(
            server,
            "search_similar_incidents",
            {
                "error_signature": "ZeroDivisionError: float division by zero\n"
                "  promo_uplift/uplift_calc.py:36 in <module>",
                "failed_step": "uplift-calc",
                "pipeline": "promo-uplift",
                "k": 3,
            },
        )
    )
    assert out["kb_rows"] > 0 and out["build_id"]
    assert len(out["hits"]) == 3
    top = out["hits"][0]
    assert top["failed_step"] == "uplift-calc" and top["rca"] and top["steps_to_resolve"]
    assert out["top_cosine"] == top["dense_cosine"] > 0
    assert out["query"].startswith("promo-uplift | uplift-calc | zerodivisionerror")


def test_get_incident_and_status(server, kb) -> None:
    status = _ok(_call(server, "kb_status"))
    assert status["loaded"] and status["rows"] == status["manifest"]["rows"]
    assert status["manifest"]["embedding_model"] == EMB.model_name
    hit = _ok(_call(server, "search_similar_incidents", {"error_signature": "OOMKilled"}))
    inc_id = hit["hits"][0]["inc_id"]
    assert _ok(_call(server, "get_incident", {"inc_id": inc_id}))["inc_id"] == inc_id


@pytest.mark.parametrize(
    ("tool", "args", "message"),
    [
        ("search_similar_incidents", {"error_signature": "  "}, "empty"),
        ("search_similar_incidents", {"error_signature": "x", "failed_step": "../x"}, "invalid"),
        ("get_incident", {"inc_id": "INC1; drop"}, "not an incident number"),
        ("get_incident", {"inc_id": "INC9999999"}, "not in the knowledge base"),
    ],
)
def test_bad_input_is_a_tool_error(server, tool, args, message) -> None:
    result = _call(server, tool, args)
    assert result.is_error and message in result.content[0].text


def test_an_empty_knowledge_base_answers_with_no_hits(tmp_path) -> None:
    empty = build_server(ReloadingRetriever(LocalObjectStore(tmp_path), EMB, interval_s=0))
    out = _ok(_call(empty, "search_similar_incidents", {"error_signature": "anything"}))
    assert out["hits"] == [] and out["top_cosine"] == 0.0 and out["kb_rows"] == 0
    assert _ok(_call(empty, "kb_status"))["loaded"] is False


# --------------------------------------------------------------------------- manifests
def _docs(path: Path) -> list[dict]:
    return [d for d in yaml.safe_load_all(path.read_text(encoding="utf-8")) if d]


def test_kb_refresh_cron_runs_the_four_stages_weekly() -> None:
    (cron,) = _docs(ROOT / "argo" / "kb-refresh.yaml")
    assert cron["kind"] == "CronWorkflow" and cron["metadata"]["namespace"] == "aiops"
    spec = cron["spec"]
    assert spec["schedules"] == ["0 6 * * 1"] and spec["concurrencyPolicy"] == "Forbid"
    steps = [s[0]["name"] for s in spec["workflowSpec"]["templates"][0]["steps"]]
    assert steps == ["export", "parse", "enrich", "build"]
    for tpl in spec["workflowSpec"]["templates"][1:]:
        cmd = tpl["container"]["command"]
        assert cmd[:3] == ["python", "-m", "pipeline.knowledge.refresh"]
        assert "--run-id={{workflow.name}}" in cmd


def test_history_server_is_deployed_and_in_the_inspector() -> None:
    import json

    docs = _docs(ROOT / "k8s" / "mcp-servers.yaml")
    dep = next(
        d
        for d in docs
        if d["kind"] == "Deployment" and d["metadata"]["name"] == "historical-inc-mcp"
    )
    c = dep["spec"]["template"]["spec"]["containers"][0]
    assert c["command"][:3] == ["python", "-m", "mcp_servers.historical_inc_mcp"]
    assert c["securityContext"]["readOnlyRootFilesystem"] is True
    # the Inspector's server list is a Secret now: it carries the GitHub MCP bearer token
    assert not any(d["metadata"]["name"] == "mcp-inspector-servers" for d in docs)
    template = (ROOT / "k8s" / "secrets-template.yaml").read_text(encoding="utf-8")
    rendered = template.replace("${GITHUB_AUTH_HEADER}", json.dumps("Bearer ghp_test"))
    secret = next(
        d
        for d in yaml.safe_load_all(rendered)
        if d and d["kind"] == "Secret" and d["metadata"]["name"] == "mcp-inspector-servers"
    )
    servers = json.loads(secret["stringData"]["mcp.json"])["mcpServers"]
    assert servers["incident-history"]["url"] == "http://historical-inc-mcp:8004/mcp"
    assert servers["github"]["headers"] == {"Authorization": "Bearer ghp_test"}


def test_image_bakes_the_embedding_model_and_runs_offline() -> None:
    dockerfile = (ROOT / "docker" / "Dockerfile.pipeline").read_text(encoding="utf-8")
    assert "ENV HF_HUB_OFFLINE=1" in dockerfile and "EMBEDDING_CACHE_DIR=/opt/models" in dockerfile
