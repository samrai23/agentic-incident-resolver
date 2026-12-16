"""Shared plumbing for the custom MCP servers (Argo, logs, data quality).

Every server is read-only: each tool carries `readOnlyHint`/`idempotentHint`, takes only
validated identifiers and returns compact structured JSON. They speak Streamable HTTP at
`/mcp` (stateless, JSON responses, so any replica can answer) and expose `/healthz` for
Kubernetes probes. DNS-rebinding protection is on; the allowed Host headers are loopback,
the in-cluster service name and whatever `MCP_ALLOWED_HOSTS` adds.
"""

from __future__ import annotations

import argparse
import logging
import os
import re
from collections.abc import Callable
from typing import Any, TypeVar

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import ToolAnnotations
from starlette.requests import Request
from starlette.responses import JSONResponse

from pipeline.logging_setup import configure_logging, quiet_loggers

log = logging.getLogger("mcp_servers")

READ_ONLY = ToolAnnotations(
    read_only_hint=True, destructive_hint=False, idempotent_hint=True, open_world_hint=False
)

# Pipeline namespaces only: the servers never read the platform namespaces (argo, storage…).
NAMESPACE_RE = re.compile(r"^pl-[a-z0-9][a-z0-9-]{0,40}-ns$")
WORKFLOW_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,62}$")
POD_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,252}$")

T = TypeVar("T")


def check(pattern: re.Pattern[str], value: str, what: str) -> str:
    if not isinstance(value, str) or not pattern.fullmatch(value):
        raise ToolError(f"invalid {what}: {value!r}")
    return value


def guarded(fn: Callable[[], T], *expected: type[BaseException]) -> T:
    """Run a backend call; turn anticipated failures into a ToolError the model can read."""
    try:
        return fn()
    except ToolError:
        raise
    except expected as exc:
        raise ToolError(f"{type(exc).__name__}: {exc}") from exc


def add_healthz(server: MCPServer, name: str) -> None:
    @server.custom_route("/healthz", methods=["GET"], include_in_schema=False)
    async def healthz(_: Request) -> JSONResponse:
        return JSONResponse({"status": "ok", "server": name})


def transport_security(service_host: str, port: int) -> TransportSecuritySettings:
    hosts = ["localhost", "127.0.0.1", service_host]
    hosts += [h.strip() for h in os.getenv("MCP_ALLOWED_HOSTS", "").split(",") if h.strip()]
    # Loopback on any port: `kubectl port-forward` and local runs use other local ports.
    # DNS rebinding needs an attacker-controlled name, so loopback stays safe.
    allowed = sorted({f"{h}:{port}" for h in hosts} | set(hosts) | {"localhost:*", "127.0.0.1:*"})
    origins = [o.strip() for o in os.getenv("MCP_ALLOWED_ORIGINS", "").split(",") if o.strip()]
    origins += ["http://localhost:6274", "http://127.0.0.1:6274"]  # MCP Inspector
    return TransportSecuritySettings(
        enable_dns_rebinding_protection=True, allowed_hosts=allowed, allowed_origins=origins
    )


def serve(build: Callable[[], MCPServer], *, name: str, default_port: int, argv: Any = None) -> int:
    """`python -m mcp_servers.<name>`: Streamable HTTP (default) or stdio."""
    ap = argparse.ArgumentParser(prog=f"python -m mcp_servers.{name}")
    ap.add_argument("--transport", choices=["http", "stdio"], default="http")
    ap.add_argument("--host", default=os.getenv("MCP_HOST", "0.0.0.0"))
    ap.add_argument("--port", type=int, default=int(os.getenv("MCP_PORT", default_port)))
    args = ap.parse_args(argv)

    configure_logging(os.getenv("LOG_LEVEL", "INFO"), service=name.replace("_", "-"))
    quiet_loggers()
    server = build()
    if args.transport == "stdio":
        server.run("stdio")
        return 0

    import uvicorn

    app = server.streamable_http_app(
        streamable_http_path="/mcp",
        json_response=True,
        stateless_http=True,
        transport_security=transport_security(name.replace("_", "-"), args.port),
        host=args.host,
    )
    log.info("mcp server listening", extra={"server": name, "port": args.port})
    uvicorn.run(app, host=args.host, port=args.port, log_config=None, access_log=False)
    return 0
