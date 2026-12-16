"""Tools for the ReAct agent: our read-only MCP servers plus pipeline-code lookups.

`langchain-mcp-adapters` needs `mcp<2`; this project runs `mcp` 2.x, so this module is the
(small) adapter: MCP tools -> LangChain `StructuredTool`s over the blocking `McpClient`.

Guardrails:
* only tools the server marks **read-only** (`readOnlyHint`) are exposed;
* a call budget (`react_max_tool_calls`): past it, tools answer "budget exhausted";
* results are truncated so one big log can't flood the context window;
* code tools are bound to the deployed repo and branch, so the model never sees (or can
  change) which repository it reads, and paths outside the pipelines are refused.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any

from langchain_core.tools import StructuredTool
from pydantic import BaseModel

from pipeline.catalog import Catalog
from pipeline.clients.mcp_client import McpClient
from pipeline.code.host import CodeHost
from pipeline.code.tools import (
    COMMIT_DESCRIPTION,
    COMMITS_DESCRIPTION,
    READ_DESCRIPTION,
    PipelineCodeTools,
)

log = logging.getLogger("pipeline.investigation.toolbox")

MAX_RESULT_CHARS = 6000
_SCHEMA_KEYS = {"type", "description", "enum", "items", "properties", "required"}


def sanitize_schema(schema: dict[str, Any]) -> dict[str, Any]:
    """Reduce a JSON schema to the subset every function-calling provider accepts."""
    if not isinstance(schema, dict):
        return {"type": "string"}
    if "anyOf" in schema or "oneOf" in schema:
        options = [
            o for o in schema.get("anyOf") or schema.get("oneOf") or [] if isinstance(o, dict)
        ]
        chosen = next((o for o in options if o.get("type") != "null"), {"type": "string"})
        merged = {**chosen, **{k: v for k, v in schema.items() if k == "description"}}
        return sanitize_schema(merged)
    out: dict[str, Any] = {k: v for k, v in schema.items() if k in _SCHEMA_KEYS}
    out.setdefault("type", "object" if "properties" in schema else "string")
    if isinstance(out.get("type"), list):
        out["type"] = next((t for t in out["type"] if t != "null"), "string")
    if "properties" in out:
        out["properties"] = {k: sanitize_schema(v) for k, v in out["properties"].items()}
        out["required"] = [r for r in out.get("required", []) if r in out["properties"]]
    if out.get("type") == "array":
        out["items"] = sanitize_schema(out.get("items") or {"type": "string"})
    return out


class ToolEntry(BaseModel):
    name: str
    description: str
    parameters: dict[str, Any]
    record_as: str  # how the call is reported in RCAResponse.tool_calls


class Toolbox:
    def __init__(
        self,
        clients: dict[str, McpClient] | None = None,
        code_host: CodeHost | None = None,
        catalog: Catalog | None = None,
        *,
        max_calls: int = 10,
        max_chars: int = MAX_RESULT_CHARS,
    ) -> None:
        self.clients = dict(clients or {})
        self.code_host = code_host
        self.catalog = catalog
        self.max_calls = max_calls
        self.max_chars = max_chars
        self.calls: list[str] = []
        self.code_tools: PipelineCodeTools | None = None
        self._entries: dict[str, tuple[ToolEntry, Callable[[dict[str, Any]], str]]] = {}
        self._build()

    # ------------------------------------------------------------------ building
    def _add(self, entry: ToolEntry, fn: Callable[[dict[str, Any]], str]) -> None:
        name = entry.name
        if name in self._entries:  # same tool name on two servers: qualify the second
            name = f"{entry.record_as.split('.')[0]}_{entry.name}"[:64]
            entry = entry.model_copy(update={"name": name})
        self._entries[name] = (entry, fn)

    def _build(self) -> None:
        for server, client in self.clients.items():
            try:
                specs = client.list_tools()
            except Exception as exc:
                log.warning("mcp server unavailable", extra={"server": server, "error": str(exc)})
                continue
            for spec in specs:
                if spec.read_only is not True:
                    log.info("skipping non-read-only tool", extra={"tool": f"{server}.{spec.name}"})
                    continue

                def call(args: dict[str, Any], c: McpClient = client, t: str = spec.name) -> str:
                    result = c.call_tool(t, args)
                    return ("ERROR: " if result.is_error else "") + result.text

                self._add(
                    ToolEntry(
                        name=spec.name,
                        description=(spec.description or spec.name)[:1000],
                        parameters=sanitize_schema(spec.input_schema or {"type": "object"}),
                        record_as=f"{server}.{spec.name}",
                    ),
                    call,
                )
        if self.code_host is not None:
            self._add_code_tools(self.code_host)

    def _add_code_tools(self, host: CodeHost) -> None:
        tools = self.code_tools = PipelineCodeTools(host, self.catalog)
        prefix = tools.record_prefix
        path_param = {"type": "string", "description": "repository path, e.g. pkg/module.py"}
        self._add(
            ToolEntry(
                name="read_pipeline_file",
                description=READ_DESCRIPTION,
                parameters={
                    "type": "object",
                    "properties": {
                        "path": path_param,
                        "start_line": {"type": "integer", "description": "first line (1-based)"},
                        "end_line": {"type": "integer", "description": "last line"},
                    },
                    "required": ["path"],
                },
                record_as=f"{prefix}.get_file_contents",
            ),
            lambda a: tools.read_file(a.get("path", ""), a.get("start_line"), a.get("end_line")),
        )
        self._add(
            ToolEntry(
                name="list_pipeline_commits",
                description=COMMITS_DESCRIPTION,
                parameters={
                    "type": "object",
                    "properties": {
                        "path": {"type": "string", "description": "directory, e.g. pkg"},
                        "days": {"type": "integer", "description": "look back this many days"},
                    },
                    "required": ["path"],
                },
                record_as=f"{prefix}.list_commits",
            ),
            lambda a: tools.list_commits(a.get("path", ""), a.get("days")),
        )
        self._add(
            ToolEntry(
                name="get_pipeline_commit",
                description=COMMIT_DESCRIPTION,
                parameters={
                    "type": "object",
                    "properties": {"sha": {"type": "string", "description": "commit sha"}},
                    "required": ["sha"],
                },
                record_as=f"{prefix}.get_commit",
            ),
            lambda a: tools.get_commit(a.get("sha", "")),
        )

    @property
    def code_read(self) -> bool:
        return self.code_tools is not None and self.code_tools.code_read

    # ------------------------------------------------------------------ use
    @property
    def names(self) -> list[str]:
        return list(self._entries)

    def invoke(self, name: str, args: dict[str, Any]) -> str:
        if name not in self._entries:
            return f"ERROR: unknown tool {name}"
        entry, fn = self._entries[name]
        if len(self.calls) >= self.max_calls:
            return "Tool budget exhausted: answer now with what you have found."
        self.calls.append(entry.record_as)
        try:
            text = fn(args or {})
        except Exception as exc:
            log.warning("tool failed", extra={"tool": entry.record_as, "error": str(exc)[:300]})
            text = f"ERROR: {type(exc).__name__}: {str(exc)[:300]}"
        if len(text) > self.max_chars:
            text = text[: self.max_chars] + f"\n… [truncated {len(text) - self.max_chars} chars]"
        return text

    def langchain_tools(self) -> list[StructuredTool]:
        tools = []
        for name, (entry, _) in self._entries.items():

            def run(_name: str = name, **kwargs: Any) -> str:
                return self.invoke(_name, kwargs)

            tools.append(
                StructuredTool(
                    name=name,
                    description=entry.description,
                    args_schema=entry.parameters,
                    func=run,
                )
            )
        return tools

    def close(self) -> None:
        for client in self.clients.values():
            client.close()


def connect_mcp_servers(servers: dict[str, str], timeout_s: float = 20.0) -> dict[str, McpClient]:
    """Open a session to each server; servers that can't be reached are skipped."""
    clients: dict[str, McpClient] = {}
    for name, url in servers.items():
        try:
            clients[name] = McpClient(url, timeout_s=timeout_s, name=name).start()
        except Exception as exc:
            log.warning("mcp server unreachable", extra={"server": name, "error": str(exc)[:200]})
    return clients
