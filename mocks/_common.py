"""Shared plumbing for the mock services: request metrics, fault injection, HTML layout.

Fault injection lets the demo and the tests prove the *clients'* resilience for real:
`POST /admin/faults {"fail_next": 3}` makes the next three API calls answer 503, and
`{"latency_ms": 2000}` slows every call, so retries and timeouts can be watched working.
"""

from __future__ import annotations

import html
import threading
import time
from collections.abc import Awaitable, Callable

from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Counter, Histogram
from prometheus_client import generate_latest as _generate_latest
from pydantic import BaseModel, Field


class FaultConfig(BaseModel):
    fail_next: int = Field(default=0, ge=0, le=1000)
    status: int = Field(default=503, ge=400, le=599)
    latency_ms: int = Field(default=0, ge=0, le=60000)


class FaultInjector:
    """Applies only to paths under `prefixes` (the API, never the UI or admin routes)."""

    def __init__(self, prefixes: tuple[str, ...]) -> None:
        self.prefixes = prefixes
        self.config = FaultConfig()
        self._lock = threading.Lock()

    def set(self, config: FaultConfig) -> FaultConfig:
        with self._lock:
            self.config = config
            return self.config

    def take(self, path: str) -> tuple[int, int | None]:
        """Return (latency_ms, status_to_fail_with or None) for this request."""
        if not path.startswith(self.prefixes):
            return 0, None
        with self._lock:
            if self.config.fail_next > 0:
                self.config.fail_next -= 1
                return self.config.latency_ms, self.config.status
            return self.config.latency_ms, None


def instrument(app: FastAPI, service: str, faults: FaultInjector) -> CollectorRegistry:
    """Add request metrics + fault injection middleware; returns the app's registry."""
    registry = CollectorRegistry()
    requests = Counter(
        "http_requests_total",
        "HTTP requests",
        ["service", "method", "route", "status"],
        registry=registry,
    )
    latency = Histogram(
        "http_request_duration_seconds",
        "HTTP request latency",
        ["service", "route"],
        registry=registry,
    )

    @app.middleware("http")
    async def _middleware(
        request: Request, call_next: Callable[[Request], Awaitable[Response]]
    ) -> Response:
        started = time.perf_counter()
        delay_ms, fail = faults.take(request.url.path)
        if delay_ms:
            import asyncio

            await asyncio.sleep(delay_ms / 1000)
        if fail is not None:
            response: Response = JSONResponse(
                {"error": {"message": "injected fault", "detail": "mock fault injection"}},
                status_code=fail,
            )
        else:
            response = await call_next(request)
        route = request.scope.get("route")
        route_path = getattr(route, "path", "unmatched")
        requests.labels(service, request.method, route_path, str(response.status_code)).inc()
        latency.labels(service, route_path).observe(time.perf_counter() - started)
        return response

    return registry


def metrics_response(*registries: CollectorRegistry) -> Response:
    body = b"".join(_generate_latest(r) for r in registries)
    return Response(body, media_type=CONTENT_TYPE_LATEST)


# --------------------------------------------------------------------------- HTML
CSS = """
:root { --bg:#f6f7f9; --card:#fff; --ink:#1d2430; --muted:#5d6878; --line:#dfe3ea;
        --accent:#3a5bd9; --ok:#1f7a4d; --warn:#a35b00; --bad:#b42318; }
@media (prefers-color-scheme: dark) {
  :root { --bg:#11151c; --card:#19202a; --ink:#e7ebf1; --muted:#9aa5b5; --line:#2a3340;
          --accent:#8ea6ff; --ok:#5fd39b; --warn:#f0b35a; --bad:#ff8a80; } }
* { box-sizing:border-box } body { margin:0; font:14px/1.45 system-ui, sans-serif;
  background:var(--bg); color:var(--ink) }
header { display:flex; align-items:baseline; gap:16px; padding:14px 24px;
  border-bottom:1px solid var(--line); background:var(--card) }
header h1 { font-size:17px; margin:0 } header .tag { color:var(--muted); font-size:12px }
header nav { margin-left:auto; display:flex; gap:14px } a { color:var(--accent) }
main { padding:20px 24px; max-width:1400px }
.card { background:var(--card); border:1px solid var(--line); border-radius:8px;
  padding:16px; margin-bottom:16px }
table { width:100%; border-collapse:collapse } th, td { text-align:left; padding:7px 9px;
  border-bottom:1px solid var(--line); vertical-align:top } th { color:var(--muted);
  font-weight:600; font-size:12px; text-transform:uppercase; letter-spacing:.03em }
tr:hover td { background:color-mix(in srgb, var(--accent) 6%, transparent) }
pre { white-space:pre-wrap; word-break:break-word; background:var(--bg); padding:10px;
  border-radius:6px; border:1px solid var(--line); margin:0 }
.pill { display:inline-block; padding:1px 8px; border-radius:999px; font-size:12px;
  border:1px solid currentColor } .ok { color:var(--ok) } .warn { color:var(--warn) }
.bad { color:var(--bad) } .muted { color:var(--muted) }
.grid { display:grid; grid-template-columns:repeat(auto-fit,minmax(220px,1fr)); gap:10px }
.kv b { display:block; color:var(--muted); font-size:12px; font-weight:600 }
form.inline { display:inline } button, select, input, textarea { font:inherit }
button { padding:5px 12px; border-radius:6px; border:1px solid var(--line);
  background:var(--card); color:var(--ink); cursor:pointer }
button.primary { background:var(--accent); color:#fff; border-color:var(--accent) }
textarea, input, select { width:100%; padding:6px; border-radius:6px; border:1px solid var(--line);
  background:var(--bg); color:var(--ink) }
.timeline > div { border-left:3px solid var(--line); padding:4px 0 10px 12px }
.disclaimer { color:var(--muted); font-size:12px; margin-top:24px }
"""


def esc(value: object) -> str:
    return html.escape("" if value is None else str(value))


def page(title: str, tag: str, nav: list[tuple[str, str]], body: str, refresh: int = 0) -> str:
    links = "".join(f'<a href="{esc(href)}">{esc(label)}</a>' for label, href in nav)
    meta = f'<meta http-equiv="refresh" content="{refresh}">' if refresh else ""
    return (
        "<!DOCTYPE html><html lang='en'><head><meta charset='utf-8'>"
        f"<meta name='viewport' content='width=device-width,initial-scale=1'>{meta}"
        f"<title>{esc(title)}</title><style>{CSS}</style></head><body>"
        f"<header><h1>{esc(title)}</h1><span class='tag'>{esc(tag)}</span>"
        f"<nav>{links}</nav></header><main>{body}"
        "<p class='disclaimer'>Local mock for the incident-copilot project. Not affiliated with"
        " any vendor; it implements only the public API subset the project uses.</p>"
        "</main></body></html>"
    )
