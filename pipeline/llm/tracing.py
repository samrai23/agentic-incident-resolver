"""LLM call tracing to LangSmith (optional; off while `LANGSMITH_API_KEY` is empty).

One synchronous POST to `<endpoint>/runs/batch` per call, made right after the call
returns. Step pods exit within seconds of their last call, so a background or batched
uploader would lose traces; LiteLLM's own LangSmith logger also needs an event loop that
the steps' worker threads don't have. Tracing never fails a call: any error is logged and
dropped.
"""

from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone
from typing import Any, Protocol

import httpx

from pipeline.settings import Settings

log = logging.getLogger("pipeline.llm.tracing")

DEFAULT_ENDPOINT = "https://api.smith.langchain.com"


class Tracer(Protocol):
    def record(
        self,
        *,
        name: str,
        model: str,
        messages: list[dict[str, Any]],
        output: dict[str, Any] | None,
        started: datetime,
        ended: datetime,
        tags: list[str],
        metadata: dict[str, Any],
        usage: dict[str, int] | None = None,
        error: str | None = None,
    ) -> None: ...


def _iso(t: datetime) -> str:
    return t.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


class LangSmithTracer:
    def __init__(
        self,
        api_key: str,
        project: str,
        endpoint: str = DEFAULT_ENDPOINT,
        *,
        workspace_id: str = "",
        client: httpx.Client | None = None,
        timeout_s: float = 5.0,
    ) -> None:
        self.project = project
        self.url = endpoint.rstrip("/") + "/runs/batch"
        headers = {"x-api-key": api_key}
        if workspace_id:
            headers["x-tenant-id"] = workspace_id
        self.client = client or httpx.Client(timeout=timeout_s)
        self.headers = headers
        self.sent = 0

    def run_body(
        self,
        *,
        name: str,
        model: str,
        messages: list[dict[str, Any]],
        output: dict[str, Any] | None,
        started: datetime,
        ended: datetime,
        tags: list[str],
        metadata: dict[str, Any],
        usage: dict[str, int] | None = None,
        error: str | None = None,
    ) -> dict[str, Any]:
        run_id = str(uuid.uuid4())
        body: dict[str, Any] = {
            "id": run_id,
            "trace_id": run_id,
            "dotted_order": started.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ") + run_id,
            "name": name,
            "run_type": "llm",
            "session_name": self.project,
            "start_time": _iso(started),
            "end_time": _iso(ended),
            "inputs": {"messages": messages},
            "outputs": {**(output or {}), "usage_metadata": usage or {}},
            "tags": tags,
            "extra": {"metadata": {**metadata, "ls_model_name": model}},
        }
        if error:
            body["error"] = error
        return body

    def record(self, **kw: Any) -> None:
        try:
            r = self.client.post(
                self.url, headers=self.headers, json={"post": [self.run_body(**kw)]}
            )
            if r.status_code >= 300:
                log.warning("trace not accepted", extra={"status": r.status_code})
                return
            self.sent += 1
        except Exception as exc:  # tracing must never break a diagnosis
            log.warning("trace not sent", extra={"error": type(exc).__name__})


def tracer_from_settings(s: Settings) -> LangSmithTracer | None:
    key = s.langsmith_api_key.get_secret_value()
    if not key:
        return None
    project = s.langsmith_project or "incident-copilot"
    endpoint = s.langsmith_endpoint or DEFAULT_ENDPOINT
    log.info("llm tracing on", extra={"backend": "langsmith", "project": project})
    return LangSmithTracer(key, project, endpoint, workspace_id=s.langsmith_workspace_id)
