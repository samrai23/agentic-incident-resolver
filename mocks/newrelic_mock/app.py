"""Mock observability service with a New Relic-compatible API subset.

API:
    POST /v1/accounts/{account_id}/events     Event API ingest (header Api-Key: license key)
    POST /v1/accounts/events                  same, account taken from the key (as documented)
    POST /graphql                             NerdGraph subset: actor.account.aiIssues.issues
                                              (header API-Key: user key)
    POST /admin/webhook {"enabled": bool}     simulate "webhook can't reach the laptop"
    POST /admin/issues/{id}/redeliver         queue the webhook again
    POST /admin/issues/{id}/close             close an issue
    POST /admin/faults                        fault injection for the Event API / NerdGraph
    (admin routes are unauthenticated: the mock is only reachable on 127.0.0.1)
UI    : /  (issues, delivery status, recent events)
Ops   : /healthz, /metrics

On every `ArgoWorkflowFailure` event: open an ACTIVATED issue (one per workflow+namespace
facet while it is open), then — through the outbox worker — create the ITSM incident and
POST the webhook. Run with:
    uvicorn mocks.newrelic_mock.app:create_app --factory --port 8080
"""

# No `from __future__ import annotations`: FastAPI must see real (closure-local) types.

import asyncio
import contextlib
import gzip
import json
import logging
import os
import re
import secrets
import uuid
from collections.abc import AsyncIterator, Callable
from datetime import datetime, timezone
from typing import Annotated, Any

import httpx
from fastapi import Body, FastAPI, Form, Header, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse, Response
from prometheus_client import CollectorRegistry, Counter, Gauge
from pydantic import BaseModel

from mocks._common import FaultConfig, FaultInjector, esc, instrument, metrics_response, page
from mocks.newrelic_mock.outbox import SINGLE_TRY, OutboxWorker, WebhookConfig
from mocks.newrelic_mock.store import ObservabilityStore, now_ms
from pipeline.clients.servicenow import HttpServiceNowClient, ServiceNowClient
from pipeline.clients.servicenow_auth import ServiceNowOAuth
from pipeline.logging_setup import configure_logging

log = logging.getLogger("mocks.newrelic")

MAX_BODY = 1_000_000  # Event API: 1 MB per POST
MAX_VALUE = 4096  # Event API: string attribute values are truncated at 4096 characters
FAILURE_EVENT = "ArgoWorkflowFailure"
_EVENT_TYPE = re.compile(r"^[A-Za-z_][A-Za-z0-9_:]{0,254}$")
TITLE = "Mock Observability"
TAG = "New Relic-compatible Event API + NerdGraph subset · local mock"
NAV = [("Issues", "/"), ("API docs", "/docs"), ("Metrics", "/metrics")]


def issue_title(event: dict[str, Any]) -> str:
    return f"{event.get('workflowName')} in {event.get('namespace')} failed for team : {event.get('team')}"


def issue_description(issue_id: str, event: dict[str, Any]) -> str:
    """Same layout the ITSM integration writes (and the history export contains)."""
    return "\n".join(
        [
            f"New Relic issue {issue_id[:8]} ACTIVATED",
            "Policy: Argo pipeline failures",
            "Condition: ArgoWorkflowFailure count > 0",
            f"Entity: {event.get('workflowName')}",
            f"Namespace: {event.get('namespace')}",
            f"finalMessage: {event.get('finalMessage', '')}",
        ]
    )


def _validate_events(raw: Any) -> list[dict[str, Any]]:
    events = raw if isinstance(raw, list) else [raw]
    out = []
    for i, ev in enumerate(events):
        if not isinstance(ev, dict):
            raise HTTPException(400, f"event {i} is not an object")
        etype = ev.get("eventType")
        if not isinstance(etype, str) or not _EVENT_TYPE.match(etype):
            raise HTTPException(400, f"event {i} has no valid eventType")
        clean: dict[str, Any] = {}
        for key, value in ev.items():
            if isinstance(value, bool):
                value = str(value).lower()
            if isinstance(value, str):
                clean[key] = value[:MAX_VALUE]
            elif isinstance(value, int | float):
                clean[key] = value
            # other types (objects, arrays, null) are dropped, as the real API does
        out.append(clean)
    return out


# ---------------------------------------------------------------- NerdGraph subset
_ACCOUNT = re.compile(r"account\s*\(\s*id\s*:\s*(\d+)\s*\)")
_IDS = re.compile(r"ids\s*:\s*\[([^\]]*)\]")
_STATES = re.compile(r"states\s*:\s*\[([^\]]*)\]")
_CURSOR = re.compile(r'cursor\s*:\s*"([^"]*)"')
PAGE_SIZE = 50
WINDOW_MS = 24 * 3600 * 1000  # NerdGraph default time window: last 24 hours


def _graphql_issue(issue: dict[str, Any]) -> dict[str, Any]:
    return {
        "issueId": issue["issue_id"],
        "title": [issue["title"]],
        "description": [issue["description"]],
        "state": issue["state"],
        "priority": issue["priority"],
        "createdAt": issue["created_at"],
        "entityNames": issue["entity_names"],
    }


class WebhookToggle(BaseModel):
    enabled: bool


def create_app(
    db_path: str | None = None,
    *,
    servicenow_factory: Callable[[], ServiceNowClient | None] | None = None,
    webhook_transport: httpx.BaseTransport | None = None,
    run_worker: bool | None = None,
) -> FastAPI:
    env = os.environ
    db_path = db_path or env.get("MOCK_NR_DB", "/data/newrelic.db")
    license_key = env.get("NEW_RELIC_LICENSE_KEY", "mock-license-key")
    user_key = env.get("NEW_RELIC_USER_KEY", "mock-user-key")
    account_id = env.get("NEW_RELIC_ACCOUNT_ID", "0") or "0"
    itsm_ui = env.get("ITSM_UI_URL", "http://localhost:9100").rstrip("/")
    if run_worker is None:
        run_worker = env.get("MOCK_NR_WORKER", "1") == "1"
    if env.get("JSON_LOGS") == "1":
        configure_logging(env.get("LOG_LEVEL", "INFO"), service="mock-newrelic")

    store = ObservabilityStore(db_path)
    if env.get("WEBHOOK_ENABLED") in {"true", "false"} and not store.get_setting("seeded", ""):
        store.set_setting("webhook_enabled", env["WEBHOOK_ENABLED"])
        store.set_setting("seeded", "1")

    def default_servicenow() -> ServiceNowClient | None:
        url = env.get("SERVICENOW_INSTANCE_URL", "")
        if not url:
            return None
        return HttpServiceNowClient(
            url,
            env.get("SERVICENOW_USER", ""),
            env.get("SERVICENOW_PASSWORD", ""),
            policy=SINGLE_TRY,
            timeout_s=10,
            api_key=env.get("SERVICENOW_API_KEY") or None,
            auth=ServiceNowOAuth(
                url,
                env.get("SERVICENOW_CLIENT_ID", ""),
                env.get("SERVICENOW_CLIENT_SECRET", ""),
                env.get("SERVICENOW_USER", ""),
                env.get("SERVICENOW_PASSWORD", ""),
            )
            if env.get("SERVICENOW_AUTH") == "oauth"
            else None,
        )

    domain = CollectorRegistry()
    worker = OutboxWorker(
        store,
        servicenow_factory or default_servicenow,
        WebhookConfig(
            url=env.get(
                "WEBHOOK_URL",
                "http://new-relic-webhook-eventsource-svc.aiops.svc.cluster.local:12000/nr-alert",
            ),
            secret=env.get("WEBHOOK_SHARED_SECRET", ""),
        ),
        domain,
        transport=webhook_transport,
    )
    events_total = Counter(
        "nr_events_received_total", "Events ingested", ["event_type"], registry=domain
    )
    issues_total = Counter("nr_issues_opened_total", "Issues opened", registry=domain)
    gauge = Gauge("nr_state", "Current counts", ["what"], registry=domain)

    @contextlib.asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        task = None
        if run_worker:

            async def loop() -> None:
                while True:
                    try:
                        await asyncio.to_thread(worker.process_once)
                    except Exception:  # keep the worker alive; the row stays pending
                        log.exception("outbox iteration failed")
                    await asyncio.sleep(1.0)

            task = asyncio.create_task(loop())
        yield
        if task:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    app = FastAPI(
        title="Mock Observability (New Relic-compatible API subset)",
        version="1.0.0",
        lifespan=lifespan,
    )
    faults = FaultInjector(prefixes=("/v1/", "/graphql"))
    registry = instrument(app, "mock-newrelic", faults)
    app.state.store = store
    app.state.worker = worker
    app.state.faults = faults

    # ------------------------------------------------------------------ Event API
    async def _ingest(request: Request, acct: str, api_key: str | None, insert_key: str | None):
        key = api_key or insert_key or ""
        if not secrets.compare_digest(key.encode(), license_key.encode()):
            raise HTTPException(403, "invalid license key")
        raw = await request.body()
        if request.headers.get("content-encoding", "").lower() == "gzip":
            raw = gzip.decompress(raw)
        if len(raw) > MAX_BODY:
            raise HTTPException(413, "payload exceeds 1MB")
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise HTTPException(400, "body is not valid JSON") from exc
        for event in _validate_events(parsed):
            events_total.labels(event["eventType"]).inc()
            if event["eventType"] == FAILURE_EVENT and event.get("workflowName"):
                new_id = str(uuid.uuid4())
                issue_id, opened = store.ingest_failure(
                    acct,
                    event,
                    new_issue_id=new_id,
                    title=issue_title(event),
                    description=issue_description(new_id, event),
                )
                if opened:
                    issues_total.inc()
                    log.info("issue %s opened for %s", issue_id, event.get("workflowName"))
            else:
                store.record_event(acct, event)
        return {"success": True, "uuid": str(uuid.uuid4())}

    @app.post("/v1/accounts/{acct}/events")
    async def ingest(
        acct: str,
        request: Request,
        api_key: Annotated[str | None, Header(alias="Api-Key")] = None,
        insert_key: Annotated[str | None, Header(alias="X-Insert-Key")] = None,
    ) -> dict[str, Any]:
        return await _ingest(request, acct, api_key, insert_key)

    @app.post("/v1/accounts/events")
    async def ingest_no_account(
        request: Request,
        api_key: Annotated[str | None, Header(alias="Api-Key")] = None,
        insert_key: Annotated[str | None, Header(alias="X-Insert-Key")] = None,
    ) -> dict[str, Any]:
        return await _ingest(request, account_id, api_key, insert_key)

    # ------------------------------------------------------------------ NerdGraph
    @app.post("/graphql")
    def graphql(
        body: Annotated[dict[str, Any], Body()],
        api_key: Annotated[str | None, Header(alias="API-Key")] = None,
    ) -> JSONResponse:
        if not secrets.compare_digest((api_key or "").encode(), user_key.encode()):
            return JSONResponse({"errors": [{"message": "Invalid API key"}]}, status_code=401)
        query = str(body.get("query", ""))
        if "aiIssues" not in query or "issues" not in query:
            return JSONResponse(
                {"errors": [{"message": "mock supports only actor.account.aiIssues.issues"}]}
            )
        m = _ACCOUNT.search(query)
        if not m or m.group(1) != str(account_id):
            return JSONResponse({"errors": [{"message": "account not found"}]})
        ids = [s.strip().strip('"') for s in (_IDS.search(query) or [None, ""])[1].split(",")]
        states = [s.strip() for s in (_STATES.search(query) or [None, ""])[1].split(",")]
        cursor = (_CURSOR.search(query) or [None, "0"])[1]
        offset = int(cursor) if cursor.isdigit() else 0
        rows = store.issues(
            ids=[i for i in ids if i] or None,
            states=[s for s in states if s] or None,
            since_ms=now_ms() - WINDOW_MS,
            limit=PAGE_SIZE + 1,
            offset=offset,
        )
        has_more = len(rows) > PAGE_SIZE
        issues = [_graphql_issue(r) for r in rows[:PAGE_SIZE]]
        next_cursor = str(offset + PAGE_SIZE) if has_more else None
        return JSONResponse(
            {
                "data": {
                    "actor": {
                        "account": {
                            "aiIssues": {"issues": {"issues": issues, "nextCursor": next_cursor}}
                        }
                    }
                }
            }
        )

    # ------------------------------------------------------------------ admin
    @app.get("/admin/issues")
    def admin_issues(limit: int = 100) -> list[dict[str, Any]]:
        return store.issues(limit=limit)

    @app.post("/admin/webhook")
    def admin_webhook(toggle: WebhookToggle) -> dict[str, bool]:
        worker.set_webhook_enabled(toggle.enabled)
        return {"enabled": worker.webhook_enabled}

    @app.post("/admin/issues/{issue_id}/redeliver")
    def admin_redeliver(issue_id: str) -> dict[str, bool]:
        if not store.requeue_webhook(issue_id):
            raise HTTPException(404, "issue not found")
        return {"queued": True}

    @app.post("/admin/issues/{issue_id}/close")
    def admin_close(issue_id: str) -> dict[str, bool]:
        if store.issue(issue_id) is None:
            raise HTTPException(404, "issue not found")
        return {"closed": store.close_issue(issue_id)}

    @app.post("/admin/faults")
    def admin_faults(config: FaultConfig) -> FaultConfig:
        return faults.set(config)

    @app.get("/healthz")
    def healthz() -> dict[str, Any]:
        return {"status": "ok", "webhook_enabled": worker.webhook_enabled} | store.counts()

    @app.get("/metrics")
    def metrics() -> Response:
        for what, value in store.counts().items():
            gauge.labels(what).set(value)
        return metrics_response(registry, domain)

    # ------------------------------------------------------------------ UI
    def fmt_ms(ms: int | None) -> str:
        if not ms:
            return ""
        return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")

    def status_pill(status: str | None) -> str:
        cls = {"done": "ok", "delivered": "ok", "pending": "warn", "disabled": "warn"}.get(
            status or "", "bad"
        )
        return f"<span class='pill {cls}'>{esc(status)}</span>"

    @app.get("/", response_class=HTMLResponse, include_in_schema=False)
    def ui(auto: int = 0) -> str:
        counts = store.counts()
        enabled = worker.webhook_enabled
        rows = (
            "".join(
                "<tr>"
                f"<td title='{esc(i['issue_id'])}'><code>{esc(i['issue_id'][:8])}</code></td>"
                f"<td>{esc(i['title'])}<div class='muted'>{esc(i['final_message'][:160])}</div></td>"
                f"<td><span class='pill {'bad' if i['state'] == 'ACTIVATED' else 'ok'}'>"
                f"{esc(i['state'])}</span></td>"
                f"<td class='muted'>{fmt_ms(i['created_at'])}</td>"
                f"<td>{i['event_count']}</td>"
                f"<td>{status_pill(i['inc_status'])} "
                + (
                    f"<a href='{esc(itsm_ui)}/ui/incidents/{esc(i['inc_number'])}'>"
                    f"{esc(i['inc_number'])}</a>"
                    if i["inc_number"]
                    else ""
                )
                + f"</td><td>{status_pill(i['webhook_status'])}"
                f"<div class='muted'>{i['webhook_attempts']} attempt(s)"
                f"{' · ' + esc(i['webhook_error'][:80]) if i['webhook_error'] else ''}</div></td>"
                "<td>"
                f"<form class='inline' method='post' action='/ui/issues/{esc(i['issue_id'])}/redeliver'>"
                "<button>Redeliver</button></form> "
                + (
                    f"<form class='inline' method='post' action='/ui/issues/{esc(i['issue_id'])}/close'>"
                    "<button>Close</button></form>"
                    if i["state"] != "CLOSED"
                    else ""
                )
                + "</td></tr>"
                for i in store.issues(limit=200)
            )
            or "<tr><td colspan=8 class='muted'>No issues yet. Break a pipeline!</td></tr>"
        )
        events = (
            "".join(
                f"<tr><td class='muted'>{fmt_ms(e['received_at'])}</td><td>{esc(e['event_type'])}</td>"
                f"<td><code>{esc((e['issue_id'] or '')[:8])}</code></td>"
                f"<td><pre>{esc(json.dumps(e['body'], indent=1)[:600])}</pre></td></tr>"
                for e in store.events(limit=15)
            )
            or "<tr><td colspan=4 class='muted'>No events yet.</td></tr>"
        )
        toggle = (
            "<form class='inline' method='post' action='/ui/webhook'>"
            f"<input type='hidden' name='enabled' value='{'false' if enabled else 'true'}'>"
            f"<button class='{'' if enabled else 'primary'}'>"
            f"{'Disable webhook (simulate no tunnel)' if enabled else 'Enable webhook'}</button></form>"
        )
        refresh = f"<a href='/?auto={0 if auto else 1}'>{'stop auto-refresh' if auto else 'auto-refresh 5s'}</a>"
        body = (
            "<div class='card grid'>"
            f"<div class='kv'><b>Activated issues</b>{counts['issues_activated']}</div>"
            f"<div class='kv'><b>Issues total</b>{counts['issues_total']}</div>"
            f"<div class='kv'><b>Events received</b>{counts['events']}</div>"
            f"<div class='kv'><b>Outbox pending</b>{counts['outbox_pending']}</div>"
            f"<div class='kv'><b>Issue webhook</b>"
            f"<span class='pill {'ok' if enabled else 'warn'}'>{'enabled' if enabled else 'disabled'}"
            f"</span> {toggle}</div>"
            f"<div class='kv'><b>Page</b>{refresh}</div></div>"
            "<div class='card'><h3 style='margin-top:0'>Issues</h3><table><thead><tr><th>Issue</th>"
            "<th>Title / final message</th><th>State</th><th>Opened (UTC)</th><th>Events</th>"
            "<th>ITSM incident</th><th>Webhook</th><th></th></tr></thead>"
            f"<tbody>{rows}</tbody></table></div>"
            "<div class='card'><h3 style='margin-top:0'>Recent events</h3><table><thead><tr>"
            "<th>Received</th><th>Type</th><th>Issue</th><th>Body</th></tr></thead>"
            f"<tbody>{events}</tbody></table></div>"
        )
        return page(TITLE, TAG, NAV, body, refresh=5 if auto else 0)

    @app.post("/ui/webhook", include_in_schema=False)
    def ui_webhook(enabled: Annotated[str, Form()]) -> RedirectResponse:
        worker.set_webhook_enabled(enabled == "true")
        return RedirectResponse("/", status_code=303)

    @app.post("/ui/issues/{issue_id}/redeliver", include_in_schema=False)
    def ui_redeliver(issue_id: str) -> RedirectResponse:
        store.requeue_webhook(issue_id)
        return RedirectResponse("/", status_code=303)

    @app.post("/ui/issues/{issue_id}/close", include_in_schema=False)
    def ui_close(issue_id: str) -> RedirectResponse:
        store.close_issue(issue_id)
        return RedirectResponse("/", status_code=303)

    return app
