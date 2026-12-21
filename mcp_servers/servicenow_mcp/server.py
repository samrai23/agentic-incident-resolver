"""ServiceNow incidents over MCP: one read tool, two narrow write tools.

What it can't do is the point: no create, no state change, no close or resolve (a person
resolves, and only resolved incidents teach the knowledge base). Notes are capped,
always start with the AI marker, and are refused on resolved incidents. The server holds
the ITSM credentials itself, so its Service only accepts traffic from the MCP Inspector
(NetworkPolicy in k8s/mcp-servers.yaml).
"""

from __future__ import annotations

import re
from typing import Any

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations

from mcp_servers._common import READ_ONLY, add_healthz, guarded
from pipeline.clients._http import UpstreamError
from pipeline.clients.servicenow import ServiceNowClient
from pipeline.knowledge.columns import AI_NOTE_MARKER
from pipeline.settings import Settings, get_settings

INC_RE = re.compile(r"^INC\d{7,}$")
MAX_NOTE = 4000
WRITE = ToolAnnotations(
    read_only_hint=False, destructive_hint=False, idempotent_hint=False, open_world_hint=False
)
SET = ToolAnnotations(
    read_only_hint=False, destructive_hint=False, idempotent_hint=True, open_world_hint=False
)
FIELDS = (
    "number",
    "short_description",
    "description",
    "state",
    "severity",
    "correlation_id",
    "close_code",
    "close_notes",
    "work_notes",
    "u_ai_suggested_rca",
    "sys_created_on",
    "sys_updated_on",
)
INSTRUCTIONS = (
    "ServiceNow incidents. get_incident reads one by number. add_work_note and "
    "set_suggested_rca record an AI suggestion on an OPEN incident; they never change its "
    "state. A person resolves the incident with the confirmed cause."
)


def _number(number: str) -> str:
    if not INC_RE.fullmatch(number or ""):
        raise ToolError(f"not an incident number: {number!r}")
    return number


def _text(value: str) -> str:
    value = (value or "").strip()
    if not value:
        raise ToolError("text is empty")
    if len(value) > MAX_NOTE:
        raise ToolError(f"text is longer than {MAX_NOTE} characters")
    return value


def build_server(client: ServiceNowClient) -> MCPServer:
    server = MCPServer(
        name="servicenow-mcp",
        title="ServiceNow incidents",
        instructions=INSTRUCTIONS,
        version="0.6.0",
    )
    add_healthz(server, "servicenow-mcp")

    def open_incident(number: str):  # type: ignore[no-untyped-def]
        inc = guarded(lambda: client.get_incident(_number(number)), UpstreamError, ValueError)
        if inc is None:
            raise ToolError(f"{number} not found")
        if inc.resolved:
            raise ToolError(f"{number} is resolved; AI suggestions are not added to it")
        return inc

    @server.tool(
        title="Get incident",
        description="One incident by number (INC…): text, state, work notes, AI suggestion.",
        annotations=READ_ONLY,
    )
    def get_incident(number: str) -> dict[str, Any]:
        inc = guarded(lambda: client.get_incident(_number(number)), UpstreamError, ValueError)
        if inc is None:
            raise ToolError(f"{number} not found")
        data = inc.model_dump()
        return {k: data.get(k) for k in FIELDS} | {"resolved": inc.resolved}

    @server.tool(
        title="Add work note",
        description=(
            "Append a work note to an open incident. The note is marked as an AI "
            f"suggestion ({AI_NOTE_MARKER}). Max {MAX_NOTE} characters."
        ),
        annotations=WRITE,
    )
    def add_work_note(number: str, text: str) -> dict[str, Any]:
        body = _text(text)
        inc = open_incident(number)
        note = body if body.startswith(AI_NOTE_MARKER) else f"{AI_NOTE_MARKER} {body}"
        guarded(lambda: client.update_incident(inc.sys_id, {"work_notes": note}), UpstreamError)
        return {"number": inc.number, "added": True}

    @server.tool(
        title="Set suggested RCA",
        description=(
            "Set u_ai_suggested_rca on an open incident (a work note on instances without "
            "that field). Replaces the previous suggestion."
        ),
        annotations=SET,
    )
    def set_suggested_rca(number: str, text: str) -> dict[str, Any]:
        body = _text(text)
        inc = open_incident(number)
        updated = guarded(
            lambda: client.set_custom_fields(inc.number, {"u_ai_suggested_rca": body}),
            UpstreamError,
        )
        stored = bool(updated.u_ai_suggested_rca)
        return {"number": inc.number, "field_set": stored, "as_work_note": not stored}

    return server


def build_from_settings(settings: Settings | None = None) -> MCPServer:
    from pipeline.clients.servicenow import HttpServiceNowClient

    return build_server(HttpServiceNowClient.from_settings(settings or get_settings()))
