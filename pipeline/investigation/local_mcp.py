"""Serve an in-process MCP server on loopback for the lifetime of a `with` block.

HolmesGPT runs as a subprocess and only speaks MCP over the network, so tools that live in
the step's own process (the fixed-repo code tools) are exposed on 127.0.0.1 at a free port.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager

from mcp.server.mcpserver import MCPServer

from mcp_servers._common import transport_security

log = logging.getLogger("pipeline.investigation.local_mcp")


@contextmanager
def serve_local(server: MCPServer, *, name: str, start_timeout_s: float = 20.0) -> Iterator[str]:
    """Yields the server's URL (`http://127.0.0.1:<port>/mcp`)."""
    import uvicorn

    app = server.streamable_http_app(
        streamable_http_path="/mcp",
        json_response=True,
        stateless_http=True,
        transport_security=transport_security(name, 0),
        host="127.0.0.1",
    )
    config = uvicorn.Config(
        app, host="127.0.0.1", port=0, log_config=None, access_log=False, lifespan="on"
    )
    uv = uvicorn.Server(config)
    uv.install_signal_handlers = lambda: None  # type: ignore[method-assign]  # not main thread
    thread = threading.Thread(target=uv.run, name=f"mcp-{name}", daemon=True)
    thread.start()
    deadline = time.monotonic() + start_timeout_s
    while not uv.started:
        if not thread.is_alive() or time.monotonic() > deadline:
            uv.should_exit = True
            raise RuntimeError(f"local MCP server {name} did not start")
        time.sleep(0.05)
    port = uv.servers[0].sockets[0].getsockname()[1]
    url = f"http://127.0.0.1:{port}/mcp"
    log.info("local mcp server up", extra={"server": name, "url": url})
    try:
        yield url
    finally:
        uv.should_exit = True
        thread.join(timeout=10)
