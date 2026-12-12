"""Argo Workflows server API client.

Phase 2 needs submission (poller, manual trigger) and lookup. Phase 3 adds workflow
fetch, failed-node selection and FINAL_MESSAGE on top of the same transport.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any, Protocol

import httpx

from incident_copilot.clients._http import RetryPolicy, UpstreamError, send_with_retries
from incident_copilot.settings import Settings

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class SubmitResult:
    name: str
    namespace: str
    created: bool  # False: a workflow with this name already existed (idempotent no-op)


class ArgoClient(Protocol):
    def create_workflow(self, namespace: str, workflow: dict[str, Any]) -> SubmitResult: ...
    def get_workflow(self, namespace: str, name: str) -> dict[str, Any] | None: ...


class HttpArgoClient:
    def __init__(
        self,
        base_url: str,
        *,
        verify_tls: bool = True,
        token: str = "",
        timeout_s: float = 20.0,
        policy: RetryPolicy = RetryPolicy(),
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        headers = {"Content-Type": "application/json"}
        if token:
            headers["Authorization"] = token if token.startswith("Bearer ") else f"Bearer {token}"
        self.policy = policy
        self._http = httpx.Client(
            base_url=base_url.rstrip("/"),
            verify=verify_tls,
            timeout=timeout_s,
            headers=headers,
            transport=transport,
        )

    @classmethod
    def from_settings(cls, s: Settings, **kw) -> HttpArgoClient:
        s.require("Argo client", "argo")
        return cls(
            s.argo_base_url,
            verify_tls=s.argo_verify_tls,
            token=s.argo_token.get_secret_value(),
            **kw,
        )

    def close(self) -> None:
        self._http.close()

    def create_workflow(self, namespace: str, workflow: dict[str, Any]) -> SubmitResult:
        name = workflow["metadata"]["name"]
        request = self._http.build_request(
            "POST", f"/api/v1/workflows/{namespace}", json={"workflow": workflow}
        )
        response = send_with_retries(self._http, request, system="argo", policy=self.policy)
        if response.status_code == 409:
            log.info("workflow already exists; nothing to do", extra={"workflow": name})
            return SubmitResult(name, namespace, created=False)
        if response.status_code >= 400:
            raise UpstreamError(
                "argo",
                f"create {namespace}/{name} -> {response.status_code}: {response.text[:300]}",
                response.status_code,
            )
        created = response.json().get("metadata", {}).get("name", name)
        return SubmitResult(created, namespace, created=True)

    def get_workflow(self, namespace: str, name: str) -> dict[str, Any] | None:
        request = self._http.build_request("GET", f"/api/v1/workflows/{namespace}/{name}")
        response = send_with_retries(self._http, request, system="argo", policy=self.policy)
        if response.status_code == 404:
            return None
        if response.status_code >= 400:
            raise UpstreamError(
                "argo", f"get {namespace}/{name} -> {response.status_code}", response.status_code
            )
        return response.json()


class FakeArgoClient:
    def __init__(self) -> None:
        self.workflows: dict[tuple[str, str], dict[str, Any]] = {}
        self.fail_next = 0

    def create_workflow(self, namespace: str, workflow: dict[str, Any]) -> SubmitResult:
        if self.fail_next:
            self.fail_next -= 1
            raise UpstreamError("argo", "fake outage", 503)
        name = workflow["metadata"]["name"]
        if (namespace, name) in self.workflows:
            return SubmitResult(name, namespace, created=False)
        self.workflows[(namespace, name)] = workflow
        return SubmitResult(name, namespace, created=True)

    def get_workflow(self, namespace: str, name: str) -> dict[str, Any] | None:
        return self.workflows.get((namespace, name))
