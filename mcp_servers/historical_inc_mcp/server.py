"""Incident-history MCP server: "have we seen this failure before, and how was it fixed?"

Serves the knowledge index built by the weekly `kb-refresh` (s3://knowledge-base/kb/index/).
Only **human-resolved** incidents are in it (ServiceNow export of resolved incidents), so
an answer here is a confirmed RCA, never an earlier AI guess.

The index is reloaded when `manifest.json` changes (checked at most every
`kb_reload_interval_s`), so a refresh is picked up without restarting the server.
"""

from __future__ import annotations

import re
from typing import Any

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError

from mcp_servers._common import READ_ONLY, add_healthz
from pipeline.knowledge.embedder import Embedder
from pipeline.knowledge.index_builder import query_text
from pipeline.knowledge.retriever import ReloadingRetriever
from pipeline.settings import Settings, get_settings

MAX_K = 20
MAX_QUERY = 4000
INC_RE = re.compile(r"^INC\d{7,}$")
STEP_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,62}$")

INSTRUCTIONS = (
    "Read-only search over human-resolved past incidents (weekly ServiceNow export, "
    "enriched with the archived error signature). search_similar_incidents takes the "
    "failure's error signature (plus failed step and pipeline when known) and returns the "
    "closest incidents with their confirmed RCA and fix. dense_cosine is the absolute "
    "similarity (use it to judge 'same failure'); fused_score only orders the hits."
)


def build_server(retriever: ReloadingRetriever) -> MCPServer:
    server = MCPServer(
        name="historical-inc-mcp",
        title="Incident history (read-only)",
        instructions=INSTRUCTIONS,
        version="0.4.0",
    )
    add_healthz(server, "historical-inc-mcp")

    def _opt(value: str, pattern: re.Pattern[str], what: str) -> str | None:
        value = (value or "").strip()
        if value and not pattern.fullmatch(value):
            raise ToolError(f"invalid {what}: {value!r}")
        return value or None

    @server.tool(
        title="Search similar incidents",
        description=(
            "Resolved incidents most similar to a failure. Give the normalised error "
            "signature (exception line + frames, or e.g. 'OOMKilled exit 137 in step X'); "
            "failed_step and pipeline improve the match. Hybrid dense + BM25 ranking (RRF); "
            "each hit carries dense_cosine (0-1), its RCA and the steps that fixed it."
        ),
        annotations=READ_ONLY,
    )
    def search_similar_incidents(
        error_signature: str, failed_step: str = "", pipeline: str = "", k: int = 5,
        only_pipeline: bool = False,
    ) -> dict[str, Any]:  # fmt: skip
        if not error_signature.strip():
            raise ToolError("error_signature is empty")
        step = _opt(failed_step, STEP_RE, "failed_step")
        pipe = _opt(pipeline, STEP_RE, "pipeline")
        k = max(1, min(int(k), MAX_K))
        r = retriever.get()
        query = query_text(pipe, step, error_signature[:MAX_QUERY])
        hits = r.search(query, k, pipeline=pipe if only_pipeline else None)
        return {
            "kb_rows": r.size,
            "build_id": r.manifest.build_id if r.manifest else None,
            "query": query,
            "top_cosine": hits[0].dense_cosine if hits else 0.0,
            "hits": [h.model_dump(mode="json") for h in hits],
        }

    @server.tool(
        title="Get incident",
        description="One indexed incident by number (INC…): RCA, fix, failed step, log key.",
        annotations=READ_ONLY,
    )
    def get_incident(inc_id: str) -> dict[str, Any]:
        if not INC_RE.fullmatch(inc_id or ""):
            raise ToolError(f"not an incident number: {inc_id!r}")
        row = retriever.get().get(inc_id)
        if row is None:
            raise ToolError(f"{inc_id} is not in the knowledge base")
        return row.model_dump(mode="json")

    @server.tool(
        title="Knowledge-base status",
        description="Manifest of the loaded index (model, rows, build time, source report).",
        annotations=READ_ONLY,
    )
    def kb_status() -> dict[str, Any]:
        r = retriever.get()
        return {
            "loaded": r.manifest is not None,
            "rows": r.size,
            "manifest": r.manifest.model_dump(mode="json") if r.manifest else None,
            "reloads": retriever.reloads,
            "last_error": retriever.last_error,
        }

    return server


def build_from_settings(
    settings: Settings | None = None, embedder: Embedder | None = None
) -> MCPServer:
    from pipeline.clients.objectstore import S3ObjectStore
    from pipeline.knowledge.embedder import FastEmbedder

    s = settings or get_settings()
    retriever = ReloadingRetriever(
        S3ObjectStore.from_settings(s, s.kb_bucket),
        embedder or FastEmbedder.from_settings(s),
        prefix=s.kb_prefix,
        interval_s=s.kb_reload_interval_s,
    )
    retriever.get()  # load at startup; a missing index is fine (empty KB)
    return build_server(retriever)
