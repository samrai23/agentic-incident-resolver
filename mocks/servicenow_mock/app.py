"""Mock ITSM service with a ServiceNow-compatible Table API subset (incident table only).

API (HTTP Basic auth):
    GET   /api/now/table/incident?sysparm_query=…&sysparm_limit=…&sysparm_offset=…&sysparm_fields=…
    GET   /api/now/table/incident/{sys_id}
    POST  /api/now/table/incident
    PATCH /api/now/table/incident/{sys_id}            (also PUT)
    GET   /export/weekly?weeks=N                      resolved incidents as CSV (export layout)
    POST  /admin/resolve/{number}                     the "human" confirming an RCA
    POST  /admin/import                               bulk-load exported rows (seed_servicenow.py)
    POST  /admin/faults                               fault injection (see mocks/_common.py)
UI    : /ui/incidents, /ui/incidents/{number}      (browse, read the journal, resolve)
Ops   : /healthz (no auth), /metrics (no auth, Prometheus)

Deliberate deviations from the real product, documented for honesty:
  * `work_notes` on read returns the journal text (real instances return "" and keep the
    journal in sys_journal_field);
  * only the operators listed in `query.py` are understood.
Set MOCK_SN_CUSTOM_FIELDS=false to behave like a developer instance without `u_*` columns.
"""

# No `from __future__ import annotations`: FastAPI must see real (closure-local) types.

import csv
import io
import os
import secrets
from typing import Annotated, Any

from fastapi import Body, Depends, FastAPI, Form, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, PlainTextResponse, RedirectResponse, Response
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from prometheus_client import CollectorRegistry, Counter, Gauge
from pydantic import BaseModel, Field

from mocks._common import FaultConfig, FaultInjector, esc, instrument, metrics_response, page
from mocks.servicenow_mock.query import QueryError
from mocks.servicenow_mock.store import (
    CATEGORY_LABELS,
    SEVERITY_LABELS,
    STATES,
    IncidentStore,
)

EXPORT_COLUMNS = [
    "Number",
    "Severity",
    "Active",
    "Short Description",
    "Description",
    "Updated",
    "Created",
    "Close code",
    "Comments and Work notes",
    "Steps taken to resolve the issue",
    "Root Cause Category",
]
CLOSE_CODES = [
    "Solved (Permanently)",
    "Solved (Work Around)",
    "Solved Remotely (Permanently)",
    "Not Solved (Not Reproducible)",
    "Duplicate",
]
TITLE = "Mock ITSM"
TAG = "ServiceNow-compatible Table API · local mock"
NAV = [
    ("Incidents", "/ui/incidents"),
    ("Weekly export", "/export/weekly?weeks=1"),
    ("API docs", "/docs"),
    ("Metrics", "/metrics"),
]


class ResolveRequest(BaseModel):
    close_code: str = "Solved (Permanently)"
    close_notes: str = Field(min_length=1)
    root_cause_category: str = Field(min_length=1)
    steps_to_resolve: str = ""
    resolved_by: str = "on-call engineer"


def create_app(
    db_path: str | None = None,
    user: str | None = None,
    password: str | None = None,
    custom_fields: bool | None = None,
) -> FastAPI:
    db_path = db_path or os.environ.get("MOCK_SN_DB", "/data/servicenow.db")
    user = user or os.environ.get("SERVICENOW_USER", "admin")
    password = password or os.environ.get("SERVICENOW_PASSWORD", "admin")
    if custom_fields is None:
        custom_fields = os.environ.get("MOCK_SN_CUSTOM_FIELDS", "true").lower() != "false"

    app = FastAPI(title="Mock ITSM (ServiceNow-compatible Table API)", version="1.0.0")
    store = IncidentStore(db_path, custom_fields=custom_fields)
    faults = FaultInjector(prefixes=("/api/",))
    registry = instrument(app, "mock-servicenow", faults)
    app.state.store = store
    app.state.faults = faults

    domain = CollectorRegistry()
    created_total = Counter("sn_incidents_created_total", "Incidents created", registry=domain)
    resolved_total = Counter("sn_incidents_resolved_total", "Incidents resolved", registry=domain)
    by_state = Gauge("sn_incidents", "Incidents by state", ["state"], registry=domain)

    security = HTTPBasic(realm="mock-itsm")

    def authed(creds: Annotated[HTTPBasicCredentials, Depends(security)]) -> str:
        ok_user = secrets.compare_digest(creds.username.encode(), user.encode())
        ok_pass = secrets.compare_digest(creds.password.encode(), password.encode())
        if not (ok_user and ok_pass):
            raise HTTPException(
                401,
                detail={"error": {"message": "User Not Authenticated"}},
                headers={"WWW-Authenticate": 'Basic realm="mock-itsm"'},
            )
        return creds.username

    Auth = Annotated[str, Depends(authed)]

    def project(record: dict[str, Any], fields: str | None) -> dict[str, Any]:
        if not fields:
            return record
        wanted = [f.strip() for f in fields.split(",") if f.strip()]
        return {f: record[f] for f in wanted if f in record}

    # ------------------------------------------------------------------ Table API
    @app.get("/api/now/table/incident")
    def list_incidents(
        who: Auth,
        sysparm_query: str = "",
        sysparm_limit: int = Query(default=100, ge=1, le=10000),
        sysparm_offset: int = Query(default=0, ge=0),
        sysparm_fields: str | None = None,
    ) -> dict[str, Any]:
        try:
            rows = store.query(sysparm_query, sysparm_limit, sysparm_offset)
        except QueryError as exc:
            raise HTTPException(400, detail={"error": {"message": str(exc)}}) from exc
        return {"result": [project(r, sysparm_fields) for r in rows]}

    @app.get("/api/now/table/incident/{sys_id}")
    def get_incident(sys_id: str, who: Auth, sysparm_fields: str | None = None) -> dict:
        record = store.get(sys_id)
        if record is None:
            raise HTTPException(404, detail={"error": {"message": "No Record found"}})
        return {"result": project(record, sysparm_fields)}

    @app.post("/api/now/table/incident", status_code=201)
    def create_incident(
        who: Auth, body: Annotated[dict[str, Any], Body()], sysparm_fields: str | None = None
    ) -> dict:
        if not str(body.get("short_description", "")).strip():
            raise HTTPException(400, detail={"error": {"message": "short_description required"}})
        record = store.create(body, who=who)
        created_total.inc()
        return {"result": project(record, sysparm_fields)}

    @app.api_route("/api/now/table/incident/{sys_id}", methods=["PATCH", "PUT"])
    def update_incident(
        sys_id: str,
        who: Auth,
        body: Annotated[dict[str, Any], Body()],
        sysparm_fields: str | None = None,
    ) -> dict:
        record = store.update(sys_id, body, who=who)
        if record is None:
            raise HTTPException(404, detail={"error": {"message": "No Record found"}})
        return {"result": project(record, sysparm_fields)}

    # ------------------------------------------------------------------ export + admin
    @app.get("/export/weekly")
    def export_weekly(who: Auth, weeks: int = Query(default=1, ge=1, le=520)) -> Response:
        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=EXPORT_COLUMNS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(store.export_resolved(weeks))
        return PlainTextResponse(
            buf.getvalue(),
            media_type="text/csv",
            headers={"Content-Disposition": f'attachment; filename="incidents_{weeks}w.csv"'},
        )

    @app.post("/admin/resolve/{number}")
    def admin_resolve(number: str, req: ResolveRequest, who: Auth) -> dict:
        record = store.resolve(
            number,
            close_code=req.close_code,
            close_notes=req.close_notes,
            root_cause_category=req.root_cause_category,
            steps_to_resolve=req.steps_to_resolve,
            who=req.resolved_by,
        )
        if record is None:
            raise HTTPException(404, detail={"error": {"message": f"{number} not found"}})
        resolved_total.inc()
        return {"result": record}

    @app.post("/admin/import")
    def admin_import(who: Auth, rows: Annotated[list[dict[str, str]], Body()]) -> dict:
        created = skipped = 0
        for row in rows:
            if not row.get("Number", "").startswith("INC"):
                raise HTTPException(400, detail={"error": {"message": "row without Number"}})
            _, new = store.import_row(row)
            created += int(new)
            skipped += int(not new)
        return {"created": created, "skipped": skipped}

    @app.post("/admin/faults")
    def admin_faults(config: FaultConfig, who: Auth) -> FaultConfig:
        return faults.set(config)

    @app.get("/healthz")
    def healthz() -> dict[str, str]:
        store.counts()  # touches the database
        return {"status": "ok"}

    @app.get("/metrics")
    def metrics() -> Response:
        counts = store.counts()
        for code, label in STATES.items():
            by_state.labels(label).set(counts.get(code, 0))
        return metrics_response(registry, domain)

    # ------------------------------------------------------------------ UI
    @app.get("/", include_in_schema=False)
    def root() -> RedirectResponse:
        return RedirectResponse("/ui/incidents")

    def state_pill(state: str) -> str:
        label = STATES.get(state, state)
        cls = "ok" if state in {"6", "7"} else ("bad" if state == "1" else "warn")
        return f"<span class='pill {cls}'>{esc(label)}</span>"

    @app.get("/ui/incidents", response_class=HTMLResponse, include_in_schema=False)
    def ui_list(who: Auth, view: str = "open", q: str = "", auto: int = 0, limit: int = 200) -> str:
        query = {"open": "active=true", "resolved": "stateIN6,7", "all": ""}.get(
            view, "active=true"
        )
        if q.strip():
            safe = q.replace("^", " ").strip()
            query = "^".join(
                p for p in (query, f"short_descriptionLIKE{safe}^ORnumberLIKE{safe}") if p
            )
        rows = store.query(query + "^ORDERBYDESCsys_created_on", limit=limit)
        counts = store.counts()
        open_n = sum(v for k, v in counts.items() if k not in {"6", "7", "8"})
        tabs = " · ".join(
            f"<a href='/ui/incidents?view={v}'>{'<b>' + label + '</b>' if v == view else label}</a>"
            for v, label in (("open", f"Open ({open_n})"), ("resolved", "Resolved"), ("all", "All"))
        )
        body_rows = (
            "".join(
                "<tr>"
                f"<td><a href='/ui/incidents/{esc(r['number'])}'>{esc(r['number'])}</a></td>"
                f"<td class='muted'>{esc(r['sys_created_on'])}</td>"
                f"<td>{esc(r['short_description'])}</td>"
                f"<td>{state_pill(r['state'])}</td>"
                f"<td>{esc(SEVERITY_LABELS.get(r['severity'], r['severity']))}</td>"
                f"<td class='muted'>{esc(r['correlation_id'][:13])}</td>"
                f"<td>{'yes' if r.get('u_ai_suggested_rca') else '<span class=muted>—</span>'}</td>"
                "</tr>"
                for r in rows
            )
            or "<tr><td colspan=7 class='muted'>No incidents.</td></tr>"
        )
        refresh_link = (
            f"<a href='/ui/incidents?view={esc(view)}&auto={0 if auto else 5}'>"
            f"{'stop auto-refresh' if auto else 'auto-refresh 5s'}</a>"
        )
        body = (
            f"<div class='card'><form method='get' style='display:flex;gap:10px;align-items:center'>"
            f"<input type='hidden' name='view' value='{esc(view)}'>"
            f"<div style='flex:1'>{tabs}</div>"
            f"<input name='q' value='{esc(q)}' placeholder='search number or short description'"
            f" style='max-width:320px'><button>Search</button> {refresh_link}</form></div>"
            "<div class='card'><table><thead><tr><th>Number</th><th>Opened</th>"
            "<th>Short description</th><th>State</th><th>Severity</th><th>Correlation id</th>"
            f"<th>AI RCA</th></tr></thead><tbody>{body_rows}</tbody></table></div>"
        )
        return page(TITLE, TAG, NAV, body, refresh=5 if auto else 0)

    @app.get("/ui/incidents/{number}", response_class=HTMLResponse, include_in_schema=False)
    def ui_detail(number: str, who: Auth) -> str:
        r = store.get_by_number(number)
        if r is None:
            raise HTTPException(404, "not found")
        journal = store.journal(r["sys_id"])
        kv = "".join(
            f"<div class='kv'><b>{esc(k)}</b>{v}</div>"
            for k, v in (
                ("Number", esc(r["number"])),
                ("State", state_pill(r["state"])),
                ("Severity", esc(SEVERITY_LABELS.get(r["severity"], r["severity"]))),
                ("Opened", esc(r["sys_created_on"])),
                ("Updated", esc(r["sys_updated_on"])),
                ("Correlation id", esc(r["correlation_id"]) or "—"),
                ("Close code", esc(r["close_code"]) or "—"),
                ("Root cause category", esc(r.get("u_root_cause_category")) or "—"),
            )
        )
        timeline = (
            "".join(
                f"<div><span class='muted'>{esc(e['created_on'])} · {esc(e['created_by'])} · "
                f"{'work note' if e['element'] == 'work_notes' else 'comment'}</span>"
                f"<pre>{esc(e['value'])}</pre></div>"
                for e in reversed(journal)
            )
            or "<p class='muted'>No work notes yet.</p>"
        )
        ai = (
            f"<div class='card'><h3>AI suggested RCA</h3><pre>{esc(r['u_ai_suggested_rca'])}</pre></div>"
            if r.get("u_ai_suggested_rca")
            else ""
        )
        options = "".join(
            f"<option value='{esc(k)}'>{esc(v)}</option>" for k, v in CATEGORY_LABELS.items()
        )
        codes = "".join(f"<option>{esc(c)}</option>" for c in CLOSE_CODES)
        resolve = (
            ""
            if r["state"] in {"6", "7"}
            else f"""<div class='card'><h3>Resolve (acts as the on-call human)</h3>
            <form method='post' action='/ui/incidents/{esc(number)}/resolve'>
            <div class='grid'><label>Close code<select name='close_code'>{codes}</select></label>
            <label>Root cause category<select name='root_cause_category'>{options}</select></label>
            <label>Resolved by<input name='resolved_by' value='on-call engineer'></label></div>
            <p><label>Confirmed root cause (close notes)<textarea name='close_notes' rows=3 required>
            </textarea></label></p><p><label>Steps taken to resolve<textarea name='steps_to_resolve'
            rows=2></textarea></label></p><button class='primary'>Resolve incident</button></form></div>"""
        )
        body = (
            f"<p><a href='/ui/incidents'>← all incidents</a></p>"
            f"<div class='card'><h2 style='margin-top:0'>{esc(r['short_description'])}</h2>"
            f"<div class='grid'>{kv}</div></div>"
            f"<div class='card'><h3>Description</h3><pre>{esc(r['description'])}</pre></div>"
            f"{ai}<div class='card'><h3>Activity</h3><div class='timeline'>{timeline}</div></div>"
            f"{resolve}"
        )
        return page(f"{TITLE} · {number}", TAG, NAV, body)

    @app.post("/ui/incidents/{number}/resolve", include_in_schema=False)
    def ui_resolve(
        number: str,
        who: Auth,
        close_code: Annotated[str, Form()],
        root_cause_category: Annotated[str, Form()],
        close_notes: Annotated[str, Form()],
        steps_to_resolve: Annotated[str, Form()] = "",
        resolved_by: Annotated[str, Form()] = "on-call engineer",
    ) -> RedirectResponse:
        if store.resolve(
            number,
            close_code=close_code,
            close_notes=close_notes.strip(),
            root_cause_category=root_cause_category,
            steps_to_resolve=steps_to_resolve.strip(),
            who=resolved_by,
        ):
            resolved_total.inc()
        return RedirectResponse(f"/ui/incidents/{number}", status_code=303)

    @app.exception_handler(HTTPException)
    async def _http_error(request: Request, exc: HTTPException) -> Response:
        from fastapi.responses import JSONResponse

        detail = exc.detail if isinstance(exc.detail, dict) else {"error": {"message": exc.detail}}
        return JSONResponse(detail, status_code=exc.status_code, headers=exc.headers)

    return app


# Run with:  uvicorn mocks.servicenow_mock.app:create_app --factory --port 8080
