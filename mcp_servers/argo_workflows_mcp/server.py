"""Argo Workflows MCP server: workflow summaries, failed nodes, pod logs, recent runs.

Backed by the `ArgoClient` protocol, so tests use `FakeArgoClient` and the deployment uses
`HttpArgoClient` with a read-only Argo server token. Only pipeline namespaces
(`pl-<client>-ns`) are reachable.
"""

from __future__ import annotations

from typing import Any

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError

from mcp_servers._common import (
    NAMESPACE_RE,
    POD_RE,
    READ_ONLY,
    WORKFLOW_RE,
    add_healthz,
    check,
    guarded,
)
from pipeline.clients._http import UpstreamError
from pipeline.clients.argo import ArgoClient
from pipeline.evidence.argo_nodes import failed_nodes_from_workflow, final_message_of
from pipeline.settings import Settings, get_settings

PIPELINE_LABEL = "incident-copilot/pipeline"
MAX_TAIL = 2000

INSTRUCTIONS = (
    "Read-only access to Argo Workflows for pipeline namespaces (pl-<client>-ns). Start "
    "with get_workflow_summary, then list_failed_nodes; fetch logs of the failed pod with "
    "get_pod_log. Workflows expire after their TTL; use the log MCP server then."
)


def _summary(wf: dict[str, Any], ignore: tuple[str, ...]) -> dict[str, Any]:
    meta, status = wf.get("metadata", {}), wf.get("status", {})
    labels = meta.get("labels") or {}
    nodes = failed_nodes_from_workflow(wf, ignore)
    return {
        "namespace": meta.get("namespace"),
        "workflow": meta.get("name"),
        "pipeline": labels.get(PIPELINE_LABEL),
        "client": labels.get("incident-copilot/client"),
        "team": labels.get("incident-copilot/team"),
        "phase": status.get("phase"),
        "started_at": status.get("startedAt"),
        "finished_at": status.get("finishedAt"),
        "message": status.get("message"),
        "final_message": final_message_of(wf),
        "failed_steps": sorted({n.step for n in nodes}),
        "failed_pods": len(nodes),
    }


def build_server(argo: ArgoClient, *, steps_to_ignore: tuple[str, ...] = ()) -> MCPServer:
    server = MCPServer(
        name="argo-workflows-mcp",
        title="Argo Workflows (read-only)",
        instructions=INSTRUCTIONS,
        version="0.3.0",
    )
    add_healthz(server, "argo-workflows-mcp")

    def _get(namespace: str, workflow: str) -> dict[str, Any]:
        check(NAMESPACE_RE, namespace, "namespace")
        check(WORKFLOW_RE, workflow, "workflow")
        wf = guarded(lambda: argo.get_workflow(namespace, workflow), UpstreamError)
        if wf is None:
            raise ToolError(
                f"workflow {namespace}/{workflow} not found (expired?): "
                "use the log server's find_workflow_logs"
            )
        return wf

    @server.tool(
        title="Workflow summary",
        description="Phase, timings, FINAL_MESSAGE and failed steps of one workflow run.",
        annotations=READ_ONLY,
    )
    def get_workflow_summary(namespace: str, workflow: str) -> dict[str, Any]:
        return _summary(_get(namespace, workflow), steps_to_ignore)

    @server.tool(
        title="Failed nodes",
        description=(
            "Failed/Errored pod nodes in start order: step, attempt, exit code, termination "
            "reason (e.g. OOMKilled), pod name and archived log key. Exit-handler steps are "
            "excluded unless include_exit_handlers is true."
        ),
        annotations=READ_ONLY,
    )
    def list_failed_nodes(
        namespace: str, workflow: str, include_exit_handlers: bool = False
    ) -> dict[str, Any]:
        wf = _get(namespace, workflow)
        ignore = () if include_exit_handlers else steps_to_ignore
        nodes = failed_nodes_from_workflow(wf, ignore)
        return {"workflow": workflow, "nodes": [n.model_dump(mode="json") for n in nodes]}

    @server.tool(
        title="Pod log",
        description="Last `tail` lines (max 2000) of a pod's main container log while it exists.",
        annotations=READ_ONLY,
    )
    def get_pod_log(namespace: str, workflow: str, pod: str, tail: int = 200) -> dict[str, Any]:
        check(NAMESPACE_RE, namespace, "namespace")
        check(WORKFLOW_RE, workflow, "workflow")
        check(POD_RE, pod, "pod")
        if not pod.startswith(f"{workflow}-"):
            raise ToolError(f"pod {pod!r} does not belong to workflow {workflow!r}")
        tail = max(1, min(int(tail), MAX_TAIL))
        text = guarded(lambda: argo.get_pod_log(namespace, workflow, pod, tail), UpstreamError)
        if text is None:
            raise ToolError(f"log of {pod} unavailable (pod deleted?): use read_log on the archive")
        return {"pod": pod, "tail": tail, "lines": len(text.splitlines()), "log": text}

    @server.tool(
        title="Recent runs",
        description="Most recent workflow runs in a namespace (optionally one pipeline).",
        annotations=READ_ONLY,
    )
    def list_recent_runs(namespace: str, pipeline: str = "", limit: int = 10) -> dict[str, Any]:
        check(NAMESPACE_RE, namespace, "namespace")
        selector = ""
        if pipeline:
            check(WORKFLOW_RE, pipeline, "pipeline")
            selector = f"{PIPELINE_LABEL}={pipeline}"
        limit = max(1, min(int(limit), 50))
        items = guarded(lambda: argo.list_workflows(namespace, selector, limit), UpstreamError)
        runs = [
            {
                "workflow": w.get("metadata", {}).get("name"),
                "pipeline": (w.get("metadata", {}).get("labels") or {}).get(PIPELINE_LABEL),
                "phase": w.get("status", {}).get("phase"),
                "started_at": w.get("status", {}).get("startedAt"),
                "finished_at": w.get("status", {}).get("finishedAt"),
            }
            for w in items
        ]
        return {"namespace": namespace, "runs": runs}

    return server


def build_from_settings(settings: Settings | None = None) -> MCPServer:
    from pipeline.clients.argo import HttpArgoClient

    s = settings or get_settings()
    return build_server(HttpArgoClient.from_settings(s), steps_to_ignore=s.steps_to_ignore)
