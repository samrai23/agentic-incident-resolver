"""Both investigation paths for every scenario, with a fake LLM, fake Holmes, in-process MCP
servers and a fake code host (BUILD_SPEC 16: graph tests). Also: Holmes -> ReAct fallback,
budget exhaustion, call caps, the Holmes CLI runner and the toolbox guardrails."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

import pytest
from test_collector_fixtures import EXPECTED, FIXTURES, _case, _collect
from test_router_merger_prompts import hit

from mcp_servers.argo_workflows_mcp.server import build_server as build_argo
from mcp_servers.log_mcp.server import build_server as build_logs
from pipeline.catalog import get_catalog
from pipeline.clients.argo import FakeArgoClient
from pipeline.clients.logstore import LocalLogStore
from pipeline.clients.mcp_client import McpClient, McpToolSpec
from pipeline.code.host import FakeCodeHost
from pipeline.investigation import holmes as holmes_mod
from pipeline.investigation.holmes import (
    CliHolmesRunner,
    FakeHolmesRunner,
    HolmesResult,
    HolmesUnavailable,
    parse_result,
    render_config,
)
from pipeline.investigation.service import (
    investigate_novel_path,
    investigate_one_shot,
    retrieve,
    score_and_route,
)
from pipeline.investigation.toolbox import Toolbox, sanitize_schema
from pipeline.knowledge.embedder import HashingEmbedder
from pipeline.knowledge.retriever import Retriever
from pipeline.llm.budget import BudgetExhausted
from pipeline.llm.gateway import ChatReply, ChatToolCall, FakeLLMGateway, LLMOutputInvalid
from pipeline.models import HistoricalIncident, RCADraft, RCAResponse, ScoreRouteOutput

ROOT = Path(__file__).resolve().parents[2]
SAMPLE = ROOT / "sample-pipelines"
CATEGORY = {
    "missing_dates": "data_issue",
    "schema_drift": "schema_change",
    "oom": "resource_limits",
    "null_keys": "data_issue",
    "zero_baseline": "code_defect",
    "upstream_timeout": "dependency_outage",
    "bad_deploy": "code_defect",
}


def code_host() -> FakeCodeHost:
    files = {
        str(p.relative_to(SAMPLE)).replace("\\", "/"): p.read_text(encoding="utf-8")
        for p in SAMPLE.rglob("*.py")
        if "__pycache__" not in p.parts
    }
    return FakeCodeHost(files)


def routed_for(name: str, similar: list[HistoricalIncident]) -> ScoreRouteOutput:
    failure = _collect(name, "api")
    retriever = Retriever.empty(HashingEmbedder())
    retrieval = retrieve("aiops-pipeline-test", failure, retriever, get_catalog(), code_host())
    retrieval = retrieval.model_copy(update={"similar": similar})
    return score_and_route(retrieval, 0.75)


def drafting_llm(chat_script: list[ChatReply] | None = None) -> FakeLLMGateway:
    """A fake model that diagnoses from the evidence it is shown (failed step + category)."""

    def structured(prompt: str, schema: type, purpose: str) -> RCADraft:
        step = prompt.split("Failed step: ", 1)[1].split("\n", 1)[0]
        name = next(n for n, e in EXPECTED.items() if e[0] == step and n in _SEEN)
        return RCADraft(
            root_cause=f"diagnosis for step {step}",
            category=CATEGORY[name],  # type: ignore[arg-type]
            failed_step=step,
            fix_steps=["do the fix"],
            evidence_refs=["log", "[alert]"],
            confidence=0.8,
        )

    script = list(chat_script or [ChatReply(content="It is X.", tool_calls=[], model="fake")])

    def chat(messages, tools):  # type: ignore[no-untyped-def]
        return script.pop(0) if len(script) > 1 else script[0]

    return FakeLLMGateway(structured=structured, chat=chat)


_SEEN: set[str] = set()


def toolbox_factory(name: str):  # type: ignore[no-untyped-def]
    case = _case(name)
    argo = FakeArgoClient()
    argo.workflows[(case["namespace"], case["workflow"])] = json.loads(
        (FIXTURES / name / "workflow.json").read_text(encoding="utf-8")
    )

    def make() -> Toolbox:
        clients = {
            "argo_workflows": McpClient(build_argo(argo), name="argo").start(),
            "archived_logs": McpClient(
                build_logs(LocalLogStore(FIXTURES / name / "logs")), name="logs"
            ).start(),
        }
        return Toolbox(clients, code_host(), get_catalog(), max_calls=6)

    return make


def _valid(rca: RCAResponse | None, name: str) -> RCAResponse:
    assert rca is not None
    RCAResponse.model_validate(rca.model_dump())
    assert rca.failed_step == EXPECTED[name][0]
    return rca


# ------------------------------------------------------------------ both paths, every scenario
@pytest.mark.parametrize("name", sorted(EXPECTED))
def test_one_shot_path_for_every_scenario(name: str) -> None:
    _SEEN.clear()
    _SEEN.add(name)
    step = EXPECTED[name][0]
    routed = routed_for(name, [hit(cosine=0.93, step=step, category=CATEGORY[name])])
    assert routed.route.path == "one_shot"
    llm = drafting_llm()
    out = investigate_one_shot(routed, llm, get_catalog())
    rca = _valid(out.rca, name)
    assert rca.source_path == "gemini_high_conf" and rca.category == CATEGORY[name]
    assert rca.llm_calls == 1 and rca.evidence_refs == ["log", "alert"]
    assert out.route == routed.route and out.incident == routed.retrieval.failure.inc_context
    # code was attached for every scenario (from the traceback, or the step file)
    assert routed.retrieval.code and rca.code_read and rca.confidence == 0.8


@pytest.mark.parametrize("name", sorted(EXPECTED))
def test_novel_path_react_for_every_scenario(name: str) -> None:
    _SEEN.clear()
    _SEEN.add(name)
    routed = routed_for(name, [])
    assert routed.route.path == "novel"
    case = _case(name)
    script = [
        ChatReply(
            content="",
            tool_calls=[
                ChatToolCall(
                    id="1",
                    name="list_failed_nodes",
                    arguments={"namespace": case["namespace"], "workflow": case["workflow"]},
                )
            ],
            model="fake",
        ),
        ChatReply(content="The failed node shows the cause.", tool_calls=[], model="fake"),
    ]
    llm = drafting_llm(script)
    out = investigate_novel_path(
        routed,
        llm,
        get_catalog(),
        mode="react",
        holmes=None,
        toolbox_factory=toolbox_factory(name),
        max_llm_calls=8,
        holmes_timeout_s=30,
    )
    rca = _valid(out.rca, name)
    assert rca.source_path == "react_low_conf" and rca.fallback_reason == "NOVEL_PATH=react"
    assert rca.tool_calls == ["argo_workflows.list_failed_nodes"]
    assert rca.llm_calls == 3  # two agent turns + the normalising call
    assert rca.category == CATEGORY[name]
    # the first turn must call a tool; once a tool has answered, the model may conclude
    assert llm.tool_choices == ["required", None]


def test_holmes_path_and_its_budget_reservation() -> None:
    _SEEN.clear()
    _SEEN.add("upstream_timeout")
    routed = routed_for("upstream_timeout", [])
    runner = FakeHolmesRunner(
        HolmesResult(
            answer="The results API timed out three times.",
            tool_calls=["argo_workflows.get_pod_log"],
            llm_calls=4,
            finish_reason="stop",
        )
    )
    reserved: list[int] = []
    out = investigate_novel_path(
        routed,
        drafting_llm(),
        get_catalog(),
        mode="holmes",
        holmes=runner,
        toolbox_factory=lambda: pytest.fail("ReAct must not run"),  # type: ignore[arg-type,return-value]
        max_llm_calls=8,
        holmes_timeout_s=30,
        reserve=reserved.append,
    )
    rca = _valid(out.rca, "upstream_timeout")
    assert rca.source_path == "holmesgpt_low_conf" and rca.fallback_reason is None
    assert rca.llm_calls == 5 and rca.tool_calls == ["argo_workflows.get_pod_log"]
    assert reserved == [7]  # N-1 reserved up front; one call kept for normalising
    assert "Failed step: publish-results" in runner.prompts[0]
    assert not rca.needs_human


def test_holmes_failure_falls_back_to_react() -> None:
    _SEEN.clear()
    _SEEN.add("null_keys")
    routed = routed_for("null_keys", [])
    out = investigate_novel_path(
        routed,
        drafting_llm(),
        get_catalog(),
        mode="holmes",
        holmes=FakeHolmesRunner(HolmesUnavailable("holmes timed out after 300s")),
        toolbox_factory=toolbox_factory("null_keys"),
        max_llm_calls=8,
        holmes_timeout_s=30,
    )
    rca = _valid(out.rca, "null_keys")
    assert rca.source_path == "react_low_conf" and "timed out" in (rca.fallback_reason or "")
    assert any("ReAct fallback" in n for n in out.notes)


def test_unverified_holmes_answer_is_checked_with_react() -> None:
    """Seen live: Holmes answered from the prompt, no tools, 0.99 confident."""
    _SEEN.clear()
    _SEEN.add("null_keys")
    case = _case("null_keys")
    guess = HolmesResult(answer="I am sure.", tool_calls=[], llm_calls=1, finish_reason="stop")
    check = ChatReply(
        content="",
        tool_calls=[
            ChatToolCall(
                id="1",
                name="list_failed_nodes",
                arguments={"namespace": case["namespace"], "workflow": case["workflow"]},
            )
        ],
        model="fake",
    )
    done = ChatReply(content="Confirmed.", tool_calls=[], model="fake")

    def run(script: list[ChatReply]) -> tuple[RCAResponse, list[str]]:
        out = investigate_novel_path(
            routed_for("null_keys", []),
            drafting_llm(script),
            get_catalog(),
            mode="holmes",
            holmes=FakeHolmesRunner(guess),
            toolbox_factory=toolbox_factory("null_keys"),
            max_llm_calls=8,
            holmes_timeout_s=30,
        )
        return _valid(out.rca, "null_keys"), out.notes

    rca, _ = run([check, done])
    assert rca.source_path == "react_low_conf" and "without using" in (rca.fallback_reason or "")
    assert rca.tool_calls == ["argo_workflows.list_failed_nodes"]
    assert rca.llm_calls == 4  # Holmes 1 + ReAct 2 + normalising 1
    assert rca.confidence == 0.8 and not rca.needs_human

    rca, notes = run([done])  # ReAct does not check either: never presented as certain
    assert rca.tool_calls == [] and rca.needs_human and rca.confidence == 0.6
    assert any("no tool was used" in n for n in notes)


def test_react_call_cap_still_normalises_and_asks_a_human() -> None:
    _SEEN.clear()
    _SEEN.add("schema_drift")
    routed = routed_for("schema_drift", [])
    case = _case("schema_drift")
    loop = ChatReply(
        content="",
        tool_calls=[
            ChatToolCall(
                id="x",
                name="get_workflow_summary",
                arguments={"namespace": case["namespace"], "workflow": case["workflow"]},
            )
        ],
        model="fake",
    )
    out = investigate_novel_path(
        routed,
        drafting_llm([loop]),  # never stops calling tools
        get_catalog(),
        mode="react",
        holmes=None,
        toolbox_factory=toolbox_factory("schema_drift"),
        max_llm_calls=4,
        holmes_timeout_s=30,
    )
    rca = _valid(out.rca, "schema_drift")
    assert rca.needs_human and rca.llm_calls == 4  # 3 agent turns + 1 normalising
    assert any("capped" in n for n in out.notes)


def test_budget_exhaustion_degrades_gracefully() -> None:
    routed = routed_for(
        "missing_dates", [hit(cosine=0.95, step="input-sanity", category="data_issue")]
    )
    spent = FakeLLMGateway(structured=lambda *_: BudgetExhausted("daily LLM budget spent"))
    out = investigate_one_shot(routed, spent, get_catalog())
    rca = _valid(out.rca, "missing_dates")
    assert rca.source_path == "none" and rca.needs_human and rca.budget_exhausted
    assert rca.confidence == 0 and rca.category == "unknown" and rca.similar_incs == ["INC0011585"]
    novel = investigate_novel_path(
        routed_for("missing_dates", []),
        spent,
        get_catalog(),
        mode="holmes",
        holmes=FakeHolmesRunner(HolmesUnavailable("x")),
        toolbox_factory=toolbox_factory("missing_dates"),
        max_llm_calls=8,
        holmes_timeout_s=30,
        reserve=lambda n: (_ for _ in ()).throw(BudgetExhausted("spent")),
    )
    assert novel.rca is not None and novel.rca.source_path == "none" and novel.rca.budget_exhausted


def test_unparseable_model_output_degrades() -> None:
    routed = routed_for("oom", [hit(cosine=0.5, step="train-model", category="resource_limits")])
    bad = FakeLLMGateway(structured=lambda *_: LLMOutputInvalid("still invalid"))
    out = investigate_one_shot(routed, bad, get_catalog())
    assert out.rca is not None and out.rca.source_path == "none" and not out.rca.budget_exhausted


# ------------------------------------------------------------------ Holmes CLI runner
def test_holmes_config_enables_only_our_mcp_servers() -> None:
    cfg = render_config(
        "gemini/x", {"argo_workflows": "http://a:8001/mcp"}, holmes_mod.BUILTIN_TOOLSETS_049
    )
    assert cfg["model"] == "gemini/x"
    toolsets = cfg["toolsets"]
    assert all(v == {"enabled": False} for v in toolsets.values())  # type: ignore[union-attr]
    for dangerous in ("bash", "internet", "kubernetes/core", "docker/core", "kubernetes/logs"):
        assert dangerous in toolsets  # type: ignore[operator]
    server = cfg["mcp_servers"]["argo_workflows"]  # type: ignore[index]
    assert server["config"] == {"mode": "streamable-http", "url": "http://a:8001/mcp"}


def test_holmes_result_parsing() -> None:
    r = parse_result(
        {
            "result": "answer",
            "num_llm_calls": 3,
            "finish_reason": "stop",
            "tool_calls": [
                {"tool_name": "get_pod_log", "toolset_name": "argo_workflows"},
                {"x": 1},
            ],
        }
    )
    assert r == HolmesResult(
        answer="answer",
        tool_calls=["argo_workflows.get_pod_log"],
        llm_calls=3,
        finish_reason="stop",
    )


def test_cli_runner_invocation(monkeypatch, tmp_path) -> None:
    fake_bin = tmp_path / "holmes"
    fake_bin.write_text("", encoding="utf-8")
    seen: dict = {}

    def fake_run(cmd, **kw):  # type: ignore[no-untyped-def]
        if cmd[1] == "-c":  # builtin toolset listing
            return subprocess.CompletedProcess(cmd, 0, stdout="bash\nnew/toolset\n", stderr="")
        seen["cmd"], seen["env"] = cmd, kw["env"]
        out = Path(cmd[cmd.index("--json-output-file") + 1])
        seen["config"] = Path(cmd[cmd.index("--config") + 1]).read_text(encoding="utf-8")
        out.write_text(json.dumps({"result": "found it", "num_llm_calls": 2}), encoding="utf-8")
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(holmes_mod.subprocess, "run", fake_run)
    monkeypatch.setenv("KUBECONFIG", "/root/.kube/config")
    monkeypatch.setenv("SERVICENOW_PASSWORD", "not-for-holmes")
    runner = CliHolmesRunner(
        str(fake_bin), "gemini/x", "secret-key", {"argo_workflows": "http://a/mcp"}
    )
    result = runner.investigate("why?", max_steps=7, timeout_s=60)
    assert result.answer == "found it" and result.llm_calls == 2
    cmd = seen["cmd"]
    assert (
        cmd[1] == "ask" and "--no-interactive" in cmd and cmd[cmd.index("--max-steps") + 1] == "7"
    )
    assert "secret-key" not in " ".join(cmd)  # the key goes through the environment only
    assert seen["env"]["GEMINI_API_KEY"] == "secret-key" and "KUBECONFIG" not in seen["env"]
    assert "SERVICENOW_PASSWORD" not in seen["env"]  # nor any other copilot setting
    assert seen["env"]["ENABLE_TELEMETRY"] == "false"
    assert "bash:\n    enabled: false" in seen["config"]


def test_cli_runner_errors_become_unavailable(monkeypatch, tmp_path) -> None:
    with pytest.raises(HolmesUnavailable):
        CliHolmesRunner("no-such-holmes-binary", "m", "k", {}).investigate(
            "q", max_steps=1, timeout_s=1
        )
    fake_bin = tmp_path / "holmes"
    fake_bin.write_text("", encoding="utf-8")

    def timeout(cmd, **kw):  # type: ignore[no-untyped-def]
        if cmd[1] == "-c":
            return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="")
        raise subprocess.TimeoutExpired(cmd, 5)

    monkeypatch.setattr(holmes_mod.subprocess, "run", timeout)
    with pytest.raises(HolmesUnavailable, match="timed out"):
        CliHolmesRunner(str(fake_bin), "m", "k", {}).investigate("q", max_steps=1, timeout_s=5)


# ------------------------------------------------------------------ toolbox guardrails
class FakeClient:
    def __init__(self, specs: list[McpToolSpec], text: str = "ok") -> None:
        self.specs = specs
        self.text = text
        self.calls: list[str] = []

    def list_tools(self) -> list[McpToolSpec]:
        return self.specs

    def call_tool(self, name, args, timeout_s=None):  # type: ignore[no-untyped-def]
        from pipeline.clients.mcp_client import McpCallResult

        self.calls.append(name)
        return McpCallResult(text=self.text, is_error=False)

    def close(self) -> None:
        pass


def test_toolbox_exposes_read_only_tools_with_a_budget() -> None:
    client = FakeClient(
        [
            McpToolSpec(name="pods_list", input_schema={"type": "object"}, read_only=True),
            McpToolSpec(name="pods_delete", input_schema={"type": "object"}, read_only=False),
            McpToolSpec(name="no_hint", input_schema={"type": "object"}, read_only=None),
        ],
        text="x" * 10_000,
    )
    tb = Toolbox({"kubernetes": client}, None, get_catalog(), max_calls=2, max_chars=100)  # type: ignore[dict-item]
    assert tb.names == ["pods_list"]
    first = tb.invoke("pods_list", {})
    assert first.startswith("x" * 100) and "truncated" in first
    tb.invoke("pods_list", {})
    assert "budget exhausted" in tb.invoke("pods_list", {})
    assert client.calls == ["pods_list", "pods_list"] and tb.calls == ["kubernetes.pods_list"] * 2
    assert tb.invoke("pods_delete", {}).startswith("ERROR: unknown tool")


def test_code_tools_stay_inside_the_pipelines() -> None:
    tb = Toolbox({}, code_host(), get_catalog(), max_calls=10)
    assert {"read_pipeline_file", "list_pipeline_commits", "get_pipeline_commit"} <= set(tb.names)
    text = tb.invoke(
        "read_pipeline_file",
        {"path": "/code/promo_uplift/uplift_calc.py", "start_line": 13, "end_line": 14},
    )
    assert "13 | def uplift_pct" in text and tb.code_read
    assert "not a pipeline source file" in tb.invoke(
        "read_pipeline_file", {"path": "../../etc/passwd"}
    )
    assert "not a pipeline source file" in tb.invoke("read_pipeline_file", {"path": "scripts/x.py"})
    assert tb.calls[0] == "git.get_file_contents"


def test_schema_sanitising_for_function_calling() -> None:
    raw = {
        "type": "object",
        "title": "Args",
        "additionalProperties": False,
        "properties": {
            "limit": {
                "anyOf": [{"type": "integer"}, {"type": "null"}],
                "default": 10,
                "description": "n",
            },
            "tags": {"type": "array", "items": {"type": "string", "title": "T"}},
        },
        "required": ["limit", "gone"],
    }
    assert sanitize_schema(raw) == {
        "type": "object",
        "properties": {
            "limit": {"type": "integer", "description": "n"},
            "tags": {"type": "array", "items": {"type": "string"}},
        },
        "required": ["limit"],
    }


def test_unconfigured_llm_degrades_on_both_paths() -> None:
    from pipeline.llm.gateway import UnconfiguredGateway

    llm = UnconfiguredGateway("LLM not configured: set GEMINI_API_KEY")
    one = investigate_one_shot(
        routed_for("oom", [hit(cosine=0.9, step="train-model", category="resource_limits")]),
        llm,
        get_catalog(),
    )
    novel = investigate_novel_path(
        routed_for("oom", []),
        llm,
        get_catalog(),
        mode="holmes",
        holmes=FakeHolmesRunner(HolmesUnavailable("x")),
        toolbox_factory=toolbox_factory("oom"),
        max_llm_calls=8,
        holmes_timeout_s=30,
        reserve=llm.reserve,
    )
    for out in (one, novel):
        assert out.rca is not None and out.rca.source_path == "none" and out.rca.needs_human
        assert out.rca.failed_step == EXPECTED["oom"][0] and "GEMINI_API_KEY" in out.notes[0]


# ------------------------------------------------------------------ code tools for Holmes
def test_pipeline_code_server_is_read_only_and_bound_to_the_pipelines() -> None:
    from mcp_servers.pipeline_code_mcp.server import build_server as build_code
    from pipeline.code.tools import PipelineCodeTools

    tools = PipelineCodeTools(code_host(), get_catalog())
    client = McpClient(build_code(tools), name="pipeline_code").start()
    try:
        specs = client.list_tools()
        assert {t.name for t in specs} == {
            "read_pipeline_file",
            "list_pipeline_commits",
            "get_pipeline_commit",
        }
        assert all(t.read_only is True for t in specs)
        # no tool takes a repository: the model cannot pick (or learn) which repo it reads
        for t in specs:
            assert not {"owner", "repo", "ref", "branch"} & set(t.input_schema["properties"])
        refused = client.call_tool("read_pipeline_file", {"path": "../../.env"})
        assert "not a pipeline source file" in refused.text and not tools.code_read
        ok = client.call_tool(
            "read_pipeline_file", {"path": "promo_uplift/uplift_calc.py", "end_line": 20}
        )
        assert "| def uplift_pct" in ok.text and tools.code_read
        assert (
            "expected a commit sha" in client.call_tool("get_pipeline_commit", {"sha": "x;y"}).text
        )
    finally:
        client.close()


def test_local_mcp_server_serves_on_loopback_and_stops() -> None:
    from mcp_servers.pipeline_code_mcp.server import build_server as build_code
    from pipeline.code.tools import PipelineCodeTools
    from pipeline.investigation.local_mcp import serve_local

    with serve_local(
        build_code(PipelineCodeTools(code_host(), get_catalog())), name="pipeline-code"
    ) as url:
        assert url.startswith("http://127.0.0.1:") and url.endswith("/mcp")
        client = McpClient(url, name="pc").start()
        try:
            assert "read_pipeline_file" in client.tool_names()
        finally:
            client.close()
    with pytest.raises(Exception):  # noqa: B017 - any connection error: the port is closed
        McpClient(url, name="pc", timeout_s=3).start()


def test_holmes_gets_the_route_reason_and_reports_code_reads() -> None:
    _SEEN.clear()
    _SEEN.add("bad_deploy")
    routed = routed_for("bad_deploy", [])
    routed = routed.model_copy(update={"route": routed.route.model_copy(update={"reason": "X1"})})
    runner = FakeHolmesRunner(
        HolmesResult(answer="found", tool_calls=["pipeline_code.read_pipeline_file"], llm_calls=2)
    )
    out = investigate_novel_path(
        routed.model_copy(update={"retrieval": routed.retrieval.model_copy(update={"code": []})}),
        drafting_llm(),
        get_catalog(),
        mode="holmes",
        holmes=runner,
        toolbox_factory=toolbox_factory("bad_deploy"),
        max_llm_calls=8,
        holmes_timeout_s=30,
        holmes_code_read=lambda: True,
    )
    assert "needs an investigation: X1." in runner.prompts[0]
    assert "pipeline_code" in runner.prompts[0]
    assert out.rca is not None and out.rca.code_read  # read through the tools, not the prompt
