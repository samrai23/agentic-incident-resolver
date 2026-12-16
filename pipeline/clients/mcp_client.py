"""A blocking MCP client: one session, kept open on a background event loop.

The MCP SDK is async; the triage steps, the code host and the ReAct agent's tools are
plain synchronous code. `McpClient` runs one long-lived task that owns the session (anyio
requires a session to be opened and closed by the same task) and serves requests from a
queue, so each `call_tool` is a cheap round trip on an already-initialised session.

Targets:
* a URL (streamable HTTP), with optional headers, e.g. the GitHub MCP server's
  `Authorization: Bearer <PAT>`;
* an in-process `MCPServer` (tests).
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import logging
import threading
from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import Any

from pydantic import BaseModel

log = logging.getLogger("pipeline.clients.mcp_client")


class McpError(RuntimeError):
    """The server could not be reached, or the session broke."""


class McpToolSpec(BaseModel):
    name: str
    description: str = ""
    input_schema: dict[str, Any]
    read_only: bool | None = None  # the server's readOnlyHint, when it sends one


class McpResource(BaseModel):
    uri: str
    text: str


class McpCallResult(BaseModel):
    text: str  # the text parts, joined
    is_error: bool
    structured: dict[str, Any] | None = None
    resources: list[McpResource] = []  # embedded text resources (e.g. file contents)


def _attr(obj: Any, *names: str, default: Any = None) -> Any:
    for name in names:
        if hasattr(obj, name):
            value = getattr(obj, name)
            if value is not None:
                return value
    return default


def _tool_spec(tool: Any) -> McpToolSpec:
    annotations = _attr(tool, "annotations")
    read_only = _attr(annotations, "read_only_hint", "readOnlyHint") if annotations else None
    return McpToolSpec(
        name=tool.name,
        description=_attr(tool, "description", default="") or "",
        input_schema=dict(_attr(tool, "input_schema", "inputSchema", default={}) or {}),
        read_only=read_only,
    )


def _result(raw: Any) -> McpCallResult:
    parts: list[str] = []
    resources: list[McpResource] = []
    for item in _attr(raw, "content", default=[]) or []:
        text = _attr(item, "text")
        if text is not None:
            parts.append(str(text))
            continue
        resource = _attr(item, "resource")
        body = _attr(resource, "text") if resource is not None else None
        if body is not None:
            resources.append(McpResource(uri=str(_attr(resource, "uri", default="")), text=body))
    structured = _attr(raw, "structured_content", "structuredContent")
    return McpCallResult(
        text="\n".join(parts),
        is_error=bool(_attr(raw, "is_error", "isError", default=False)),
        structured=dict(structured) if isinstance(structured, dict) else None,
        resources=resources,
    )


class McpClient:
    """Blocking facade over one MCP session. Use as a context manager, or start()/close()."""

    def __init__(
        self,
        target: str | Any,
        *,
        headers: dict[str, str] | None = None,
        timeout_s: float = 60.0,
        name: str = "",
    ) -> None:
        self.target = target
        self.headers = dict(headers or {})
        self.timeout_s = timeout_s
        self.name = name or (target if isinstance(target, str) else type(target).__name__)
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        self._queue: asyncio.Queue[Any] | None = None
        self._ready: concurrent.futures.Future[None] = concurrent.futures.Future()
        self._done: concurrent.futures.Future[None] = concurrent.futures.Future()
        self._tools: list[McpToolSpec] | None = None

    # ------------------------------------------------------------------ lifecycle
    def __enter__(self) -> McpClient:
        self.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def start(self) -> McpClient:
        if self._thread is not None:
            return self
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._run_loop, name=f"mcp-{self.name}", daemon=True)
        self._thread.start()
        try:
            self._ready.result(timeout=self.timeout_s)
        except concurrent.futures.TimeoutError as exc:
            self.close()
            raise McpError(f"{self.name}: no MCP session within {self.timeout_s:g}s") from exc
        except Exception as exc:
            self.close()
            raise McpError(f"{self.name}: cannot open an MCP session: {exc}") from exc
        return self

    def close(self) -> None:
        loop, thread = self._loop, self._thread
        if loop is None or thread is None:
            return
        if self._queue is not None and loop.is_running():
            loop.call_soon_threadsafe(self._queue.put_nowait, None)
            with contextlib.suppress(Exception):  # closing must not raise
                self._done.result(timeout=10)
        if loop.is_running():
            loop.call_soon_threadsafe(loop.stop)
        thread.join(timeout=10)
        self._loop = self._thread = self._queue = None

    def _run_loop(self) -> None:
        assert self._loop is not None
        asyncio.set_event_loop(self._loop)
        self._loop.create_task(self._serve())
        self._loop.run_forever()
        self._loop.close()

    def _session_cm(self) -> AbstractAsyncContextManager[Any]:
        if isinstance(self.target, str):
            return _http_session(self.target, self.headers, self.timeout_s)
        return _inproc_session(self.target)

    async def _serve(self) -> None:
        self._queue = asyncio.Queue()
        try:
            async with self._session_cm() as session:
                self._ready.set_result(None)
                while True:
                    item = await self._queue.get()
                    if item is None:
                        break
                    fn, fut = item
                    try:
                        fut.set_result(await fn(session))
                    except Exception as exc:
                        fut.set_exception(exc)
        except BaseException as exc:
            if not self._ready.done():
                self._ready.set_exception(exc)
            else:
                log.warning("mcp session ended", extra={"server": self.name, "error": str(exc)})
        finally:
            if not self._done.done():
                self._done.set_result(None)

    def _submit(self, fn: Callable[[Any], Awaitable[Any]], timeout_s: float | None = None) -> Any:
        if self._loop is None or self._queue is None or self._done.done():
            raise McpError(f"{self.name}: session is not open")
        fut: concurrent.futures.Future[Any] = concurrent.futures.Future()
        self._loop.call_soon_threadsafe(self._queue.put_nowait, (fn, fut))
        try:
            return fut.result(timeout=timeout_s or self.timeout_s)
        except concurrent.futures.TimeoutError as exc:
            raise McpError(
                f"{self.name}: no answer within {timeout_s or self.timeout_s:g}s"
            ) from exc

    # ------------------------------------------------------------------ API
    def list_tools(self) -> list[McpToolSpec]:
        if self._tools is None:

            async def _list(session: Any) -> list[McpToolSpec]:
                result = await session.list_tools()
                return [_tool_spec(t) for t in result.tools]

            self._tools = self._submit(_list)
        return list(self._tools)

    def tool_names(self) -> set[str]:
        return {t.name for t in self.list_tools()}

    def call_tool(
        self, name: str, arguments: dict[str, Any] | None = None, timeout_s: float | None = None
    ) -> McpCallResult:
        async def _call(session: Any) -> McpCallResult:
            from mcp.shared.exceptions import MCPError

            try:
                return _result(await session.call_tool(name, arguments or {}))
            except MCPError as exc:  # protocol-level refusal (unknown tool, bad params)
                return McpCallResult(text=f"{name}: {exc}", is_error=True)

        return self._submit(_call, timeout_s)


@asynccontextmanager
async def _http_session(url: str, headers: dict[str, str], timeout_s: float):  # type: ignore[no-untyped-def]
    import httpx2
    from mcp.client.session import ClientSession
    from mcp.client.streamable_http import streamable_http_client

    async with (
        httpx2.AsyncClient(headers=headers, timeout=timeout_s) as http,
        streamable_http_client(url, http_client=http) as streams,
        ClientSession(streams[0], streams[1]) as session,
    ):
        await session.initialize()
        yield session


@asynccontextmanager
async def _inproc_session(server: Any):  # type: ignore[no-untyped-def]
    from mcp.client.client import Client

    async with Client(server) as client:
        yield client
