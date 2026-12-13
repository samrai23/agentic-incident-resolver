"""Log MCP server: find a workflow's archived step logs, read them, extract the errors.

Works after Argo has dropped the workflow (TTL): the S3 archive keeps every pod's
`main.log`. Keys are accepted only if they parse as step-log keys under the archive root
of a pipeline namespace, so the tool can't be pointed at other objects in the bucket.
"""

from __future__ import annotations

from datetime import date
from typing import Any

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError

from mcp_servers._common import NAMESPACE_RE, READ_ONLY, WORKFLOW_RE, add_healthz, check, guarded
from pipeline.clients.logstore import LogStore, find_workflow_logs, parse_key, s3_uri, tail_lines
from pipeline.evidence.log_extractor import extract, python_signature
from pipeline.settings import Settings, get_settings

MAX_TAIL = 2000
MAX_WINDOW = 7

INSTRUCTIONS = (
    "Read-only access to archived Argo step logs in S3. find_workflow_logs lists a run's "
    "step logs in attempt order (date = the run's creation date, searched ±window_days); "
    "read_log returns the tail of one log; extract_errors returns tracebacks, ERROR/WARN "
    "lines and a normalised error signature."
)


def build_server(store: LogStore, *, default_window_days: int = 2) -> MCPServer:
    server = MCPServer(
        name="log-mcp",
        title="Archived step logs (read-only)",
        instructions=INSTRUCTIONS,
        version="0.3.0",
    )
    add_healthz(server, "log-mcp")

    def _key(key: str) -> str:
        obj = parse_key(key, store.root) if isinstance(key, str) else None
        if obj is None or ".." in key.split("/") or not NAMESPACE_RE.fullmatch(obj.namespace):
            raise ToolError(
                f"not a step-log key: {key!r} "
                f"(expected {store.root}/<ns>/Y/m/d/<wf>/<pod>/main.log)"
            )
        return key

    def _read(key: str) -> str:
        return guarded(lambda: store.read(_key(key)), FileNotFoundError, OSError, KeyError)

    @server.tool(
        name="find_workflow_logs",  # the Python name avoids shadowing the imported helper
        title="Find workflow logs",
        description=(
            "Archived step logs of one workflow (or every workflow when workflow is empty) "
            "within ±window_days of `day` (YYYY-MM-DD, default today), oldest first; "
            "attempt numbers count retries of a step."
        ),
        annotations=READ_ONLY,
    )
    def find_workflow_logs_tool(
        namespace: str, workflow: str = "", day: str = "", window_days: int = default_window_days
    ) -> dict[str, Any]:
        check(NAMESPACE_RE, namespace, "namespace")
        if workflow:
            check(WORKFLOW_RE, workflow, "workflow")
        try:
            around = date.fromisoformat(day) if day else date.today()
        except ValueError as exc:
            raise ToolError(f"invalid day {day!r}: use YYYY-MM-DD") from exc
        window = max(0, min(int(window_days), MAX_WINDOW))
        objs = guarded(
            lambda: find_workflow_logs(store, namespace, workflow or None, around, window), OSError
        )
        attempts: dict[tuple[str, str], int] = {}
        logs = []
        for o in objs:
            n = attempts[(o.workflow, o.step)] = attempts.get((o.workflow, o.step), 0) + 1
            logs.append(
                {
                    "key": o.key,
                    "uri": s3_uri(store, o.key),
                    "workflow": o.workflow,
                    "step": o.step,
                    "attempt": n,
                    "pod": o.pod,
                    "last_modified": o.last_modified.isoformat(),
                    "size": o.size,
                }
            )
        return {"namespace": namespace, "searched_days": 2 * window + 1, "logs": logs}

    @server.tool(
        title="Read log",
        description="Last `tail` lines (max 2000) of one archived step log.",
        annotations=READ_ONLY,
    )
    def read_log(key: str, tail: int = 200) -> dict[str, Any]:
        tail = max(1, min(int(tail), MAX_TAIL))
        text = _read(key)
        return {"key": key, "tail": tail, "log": tail_lines(text, tail)}

    @server.tool(
        title="Extract errors",
        description=(
            "Tracebacks (exception + frames), ERROR and WARN lines, the last line and a "
            "normalised error signature of one archived step log."
        ),
        annotations=READ_ONLY,
    )
    def extract_errors(key: str) -> dict[str, Any]:
        ex = extract(_read(key))
        tb = ex.last_traceback
        return {
            "key": key,
            "exception": tb.exception if tb else None,
            "exception_type": tb.exception_type if tb else None,
            "frames": [f.model_dump() for f in tb.frames] if tb else [],
            "stack_files": ex.stack_files,
            "signature": python_signature(ex) or None,
            "error_lines": ex.error_lines,
            "warn_lines": ex.warn_lines,
            "last_line": ex.last_line,
            "tracebacks": len(ex.tracebacks),
        }

    return server


def build_from_settings(settings: Settings | None = None) -> MCPServer:
    from pipeline.clients.logstore import S3LogStore

    s = settings or get_settings()
    return build_server(S3LogStore.from_settings(s), default_window_days=s.date_window_days)
