"""ServiceNow Table API client. The mock and a real developer instance (PDI) share it.

Tables used:
    GET   /api/now/table/incident?sysparm_query=…
    POST  /api/now/table/incident
    PATCH /api/now/table/incident/{sys_id}
    GET   /api/now/table/sys_journal_field?…   (work notes of resolved incidents, phase 4)

Idempotency: `ensure_incident` looks the incident up by `correlation_id` (the New Relic
issue id) before creating one, so a retried integration call never opens a second INC.

Custom fields: a PDI has no `u_*` columns. ServiceNow silently ignores unknown fields on
write, so after a PATCH the client checks whether each `u_*` value stuck; if not, it
records the value as a work note instead (`[u_ai_suggested_rca] …`). Nothing is lost.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Mapping
from typing import Protocol

import httpx

from pipeline.clients._http import RetryPolicy, UpstreamError, send_with_retries
from pipeline.clients.servicenow_auth import ServiceNowOAuth
from pipeline.models import SNIncident, SNIncidentCreate, SNJournalEntry
from pipeline.settings import Settings

log = logging.getLogger(__name__)

TABLE = "/api/now/table/incident"
JOURNAL_TABLE = "/api/now/table/sys_journal_field"
FIELDS = (
    "sys_id,number,short_description,description,state,severity,correlation_id,close_code,"
    "close_notes,work_notes,u_root_cause_category,u_steps_to_resolve,u_ai_suggested_rca,"
    "sys_created_on,sys_updated_on"
)
_NUMBER = re.compile(r"^INC\d{7,}$")
_QUERY_UNSAFE = re.compile(r"[\^=]")


class ServiceNowClient(Protocol):
    def get_incident(self, number: str) -> SNIncident | None: ...
    def find_by_correlation_id(self, correlation_id: str) -> SNIncident | None: ...
    def query(self, sysparm_query: str, limit: int = 100) -> list[SNIncident]: ...
    def create_incident(self, data: SNIncidentCreate) -> SNIncident: ...
    def ensure_incident(self, data: SNIncidentCreate) -> tuple[SNIncident, bool]: ...
    def update_incident(self, sys_id: str, fields: Mapping[str, str]) -> SNIncident: ...
    def add_work_note(self, number: str, text: str) -> SNIncident: ...
    def set_custom_fields(self, number: str, fields: Mapping[str, str]) -> SNIncident: ...


def _safe_value(value: str) -> str:
    """Encoded queries have no escaping; refuse values that would change the query."""
    if _QUERY_UNSAFE.search(value):
        raise ValueError(f"value not allowed in a sysparm_query: {value!r}")
    return value


class HttpServiceNowClient:
    def __init__(
        self,
        base_url: str,
        user: str,
        password: str,
        *,
        timeout_s: float = 15.0,
        policy: RetryPolicy = RetryPolicy(),
        transport: httpx.BaseTransport | None = None,
        api_key: str | None = None,
        auth: httpx.Auth | None = None,
    ) -> None:
        if not base_url:
            raise ValueError("ServiceNow base URL is empty")
        self.base_url = base_url.rstrip("/")
        self.policy = policy
        headers = {"Accept": "application/json", "Content-Type": "application/json"}
        if api_key:  # API key auth replaces Basic: no password on the wire
            headers["x-sn-apikey"] = api_key
        self._http = httpx.Client(
            base_url=self.base_url,
            auth=auth or (None if api_key else (user, password)),
            timeout=timeout_s,
            headers=headers,
            transport=transport,
        )

    @classmethod
    def from_settings(cls, s: Settings, **kw) -> HttpServiceNowClient:
        s.require("servicenow client", "servicenow")
        if s.servicenow_mode == "pdi" and s.servicenow_auth == "apikey":
            kw.setdefault("api_key", s.servicenow_api_key.get_secret_value())
        if s.servicenow_mode == "pdi" and s.servicenow_auth == "oauth":
            kw.setdefault(
                "auth",
                ServiceNowOAuth(
                    s.servicenow_url,
                    s.servicenow_client_id,
                    s.servicenow_client_secret.get_secret_value(),
                    *s.servicenow_login,
                ),
            )
        user, password = s.servicenow_login
        return cls(s.servicenow_url, user, password, **kw)

    def close(self) -> None:
        self._http.close()

    def __enter__(self) -> HttpServiceNowClient:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # ------------------------------------------------------------------ transport
    def _call(self, method: str, url: str, **kw) -> dict:
        request = self._http.build_request(method, url, **kw)
        response = send_with_retries(self._http, request, system="servicenow", policy=self.policy)
        if response.status_code >= 400:
            raise UpstreamError(
                "servicenow",
                f"{method} {url} -> {response.status_code}: {response.text[:300]}",
                response.status_code,
            )
        body = response.json()
        if not isinstance(body, dict) or "result" not in body:
            raise UpstreamError("servicenow", f"unexpected response shape from {method} {url}")
        return body

    # ------------------------------------------------------------------ reads
    def query(self, sysparm_query: str, limit: int = 100) -> list[SNIncident]:
        body = self._call(
            "GET",
            TABLE,
            params={
                "sysparm_query": sysparm_query,
                "sysparm_limit": str(limit),
                "sysparm_fields": FIELDS,
                "sysparm_display_value": "false",
                "sysparm_exclude_reference_link": "true",
            },
        )
        return [SNIncident.model_validate(r) for r in body["result"]]

    def get_incident(self, number: str) -> SNIncident | None:
        if not _NUMBER.match(number):
            raise ValueError(f"not an incident number: {number!r}")
        rows = self.query(f"number={number}", limit=1)
        return rows[0] if rows else None

    def find_by_correlation_id(self, correlation_id: str) -> SNIncident | None:
        rows = self.query(
            f"correlation_id={_safe_value(correlation_id)}^ORDERBYsys_created_on", limit=1
        )
        return rows[0] if rows else None

    def list_resolved(
        self, days: int, page_size: int = 200, max_rows: int = 10_000
    ) -> list[SNIncident]:
        """Resolved/closed incidents updated in the last `days` days (oldest first)."""
        if not 1 <= days <= 3660:
            raise ValueError(f"days out of range: {days}")
        query = (
            f"stateIN6,7^sys_updated_on>=javascript:gs.daysAgoStart({days})"
            "^ORDERBYsys_created_on^ORDERBYnumber"
        )
        out: list[SNIncident] = []
        while len(out) < max_rows:
            body = self._call(
                "GET",
                TABLE,
                params={
                    "sysparm_query": query,
                    "sysparm_limit": str(page_size),
                    "sysparm_offset": str(len(out)),
                    "sysparm_fields": FIELDS,
                    "sysparm_display_value": "false",
                    "sysparm_exclude_reference_link": "true",
                },
            )
            page = [SNIncident.model_validate(r) for r in body["result"]]
            out.extend(page)
            if len(page) < page_size:
                break
        return out

    def get_journal(self, sys_id: str) -> list[SNJournalEntry] | None:
        """Work notes and comments of one incident, oldest first.

        None when the journal table isn't readable (403/404: a least-privilege user
        without `sys_journal_field` read, or the mock); callers fall back to the
        incident's `work_notes` field.
        """
        try:
            body = self._call(
                "GET",
                JOURNAL_TABLE,
                params={
                    "sysparm_query": f"element_id={_safe_value(sys_id)}"
                    "^elementINwork_notes,comments^ORDERBYsys_created_on",
                    "sysparm_fields": "element,value,sys_created_on,sys_created_by",
                    "sysparm_limit": "500",
                },
            )
        except UpstreamError as exc:
            if exc.status in (403, 404):
                return None
            raise
        return [SNJournalEntry.model_validate(r) for r in body["result"]]

    def get_journal_text(self, sys_id: str) -> str:
        """The incident's journal as ServiceNow renders it (newest first, one
        "<time> - <user> (Work notes)" header per entry).

        A user without `sys_journal_field` read often gets an empty list rather than a
        403: the table's ACL filters every row. The incident's own display value still
        carries the journal, so this is the fallback when `get_journal` returns nothing.
        """
        try:
            body = self._call(
                "GET",
                f"{TABLE}/{_safe_value(sys_id)}",
                params={
                    "sysparm_fields": "comments_and_work_notes",
                    "sysparm_display_value": "true",
                },
            )
        except UpstreamError as exc:
            if exc.status in (403, 404):
                return ""
            raise
        result = body["result"]
        return str(result.get("comments_and_work_notes") or "") if isinstance(result, dict) else ""

    # ------------------------------------------------------------------ writes
    def create_incident(self, data: SNIncidentCreate) -> SNIncident:
        body = self._call(
            "POST",
            TABLE,
            params={"sysparm_fields": FIELDS, "sysparm_exclude_reference_link": "true"},
            json=data.model_dump(exclude_defaults=False),
        )
        return SNIncident.model_validate(body["result"])

    def ensure_incident(self, data: SNIncidentCreate) -> tuple[SNIncident, bool]:
        """Return (incident, created). Looks up by correlation_id first."""
        if data.correlation_id:
            existing = self.find_by_correlation_id(data.correlation_id)
            if existing is not None:
                return existing, False
        return self.create_incident(data), True

    def update_incident(self, sys_id: str, fields: Mapping[str, str]) -> SNIncident:
        body = self._call(
            "PATCH",
            f"{TABLE}/{sys_id}",
            params={"sysparm_fields": FIELDS, "sysparm_exclude_reference_link": "true"},
            json=dict(fields),
        )
        return SNIncident.model_validate(body["result"])

    def _require(self, number: str) -> SNIncident:
        inc = self.get_incident(number)
        if inc is None:
            raise UpstreamError("servicenow", f"incident {number} not found", 404)
        return inc

    def add_work_note(self, number: str, text: str) -> SNIncident:
        inc = self._require(number)
        return self.update_incident(inc.sys_id, {"work_notes": text})

    def set_custom_fields(self, number: str, fields: Mapping[str, str]) -> SNIncident:
        """Set `u_*` fields; fall back to a work note for any field the instance lacks."""
        inc = self._require(number)
        updated = self.update_incident(inc.sys_id, fields)
        lost = {k: v for k, v in fields.items() if getattr(updated, k, None) in (None, "")}
        if lost:
            log.info(
                "instance has no custom fields; writing them as a work note",
                extra={"number": number, "fields": sorted(lost)},
            )
            note = "\n\n".join(f"[{k}]\n{v}" for k, v in lost.items())
            updated = self.update_incident(inc.sys_id, {"work_notes": note})
        return updated


class FakeServiceNowClient:
    """In-memory implementation for tests."""

    def __init__(self, custom_fields: bool = True) -> None:
        self.custom_fields = custom_fields
        self.rows: dict[str, SNIncident] = {}
        self.calls: list[str] = []
        self._seq = 10001

    def _by_number(self, number: str) -> SNIncident | None:
        return next((r for r in self.rows.values() if r.number == number), None)

    def get_incident(self, number: str) -> SNIncident | None:
        self.calls.append(f"get:{number}")
        return self._by_number(number)

    def find_by_correlation_id(self, correlation_id: str) -> SNIncident | None:
        self.calls.append(f"find:{correlation_id}")
        return next((r for r in self.rows.values() if r.correlation_id == correlation_id), None)

    def query(self, sysparm_query: str, limit: int = 100) -> list[SNIncident]:
        self.calls.append(f"query:{sysparm_query}")
        return list(self.rows.values())[:limit]

    def create_incident(self, data: SNIncidentCreate) -> SNIncident:
        self.calls.append("create")
        sys_id = f"{self._seq:032x}"
        inc = SNIncident(
            sys_id=sys_id,
            number=f"INC{self._seq:07d}",
            short_description=data.short_description,
            description=data.description,
            severity=data.severity,
            correlation_id=data.correlation_id,
        )
        self._seq += 1
        self.rows[sys_id] = inc
        return inc

    def ensure_incident(self, data: SNIncidentCreate) -> tuple[SNIncident, bool]:
        if data.correlation_id and (hit := self.find_by_correlation_id(data.correlation_id)):
            return hit, False
        return self.create_incident(data), True

    def update_incident(self, sys_id: str, fields: Mapping[str, str]) -> SNIncident:
        self.calls.append(f"update:{sys_id}")
        inc = self.rows[sys_id]
        data = inc.model_dump()
        for key, value in fields.items():
            if key == "work_notes":
                data["work_notes"] = (data["work_notes"] + "\n\n" + value).strip()
            elif key.startswith("u_") and not self.custom_fields:
                continue
            elif key in data:
                data[key] = value
        self.rows[sys_id] = SNIncident.model_validate(data)
        return self.rows[sys_id]

    def add_work_note(self, number: str, text: str) -> SNIncident:
        inc = self._by_number(number)
        if inc is None:
            raise UpstreamError("servicenow", f"incident {number} not found", 404)
        return self.update_incident(inc.sys_id, {"work_notes": text})

    def set_custom_fields(self, number: str, fields: Mapping[str, str]) -> SNIncident:
        inc = self._by_number(number)
        if inc is None:
            raise UpstreamError("servicenow", f"incident {number} not found", 404)
        updated = self.update_incident(inc.sys_id, fields)
        lost = {k: v for k, v in fields.items() if getattr(updated, k, None) in (None, "")}
        if lost:
            note = "\n\n".join(f"[{k}]\n{v}" for k, v in lost.items())
            updated = self.update_incident(inc.sys_id, {"work_notes": note})
        return updated
