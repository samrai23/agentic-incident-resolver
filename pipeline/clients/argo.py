"""Argo Workflows server API client.

Submission (poller, manual trigger), workflow fetch, recent-run listing and live pod
logs. Pod logs go through the Argo server's log endpoint, so the pipeline needs no
Kubernetes credentials of its own; once a pod is gone, logs come from the S3 archive
(`clients/logstore.py`). Failed-node selection lives in `pipeline/evidence/argo_nodes.py`.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from typing import Any, Protocol

import httpx

from pipeline.clients._http import RetryPolicy, UpstreamError, send_with_retries
from pipeline.settings import Settings

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class SubmitResult:
    name: str
    namespace: str
    created: bool  # False: a workflow with this name already existed (idempotent no-op)


class ArgoClient(Protocol):
    def create_workflow(self, namespace: str, workflow: dict[str, Any]) -> SubmitResult: ...
    def get_workflow(self, namespace: str, name: str) -> dict[str, Any] | None: ...
    def list_workflows(
        self, namespace: str, label_selector: str = "", limit: int = 20
    ) -> list[dict[str, Any]]: ...
    def get_pod_log(
        self, namespace: str, workflow: str, pod: str, tail: int = 200
    ) -> str | None: ...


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

    def submit_from(
        self, namespace: str, kind: str, name: str, labels: dict[str, str] | None = None
    ) -> SubmitResult:
        """Run a CronWorkflow/WorkflowTemplate now (`argo submit --from cronwf/<name>`)."""
        if kind not in {"cronwf", "workflowtemplate", "clusterworkflowtemplate"}:
            raise ValueError(f"cannot submit from {kind!r}")
        body: dict[str, Any] = {"resourceKind": kind, "resourceName": name}
        if labels:
            body["submitOptions"] = {"labels": ",".join(f"{k}={v}" for k, v in labels.items())}
        request = self._http.build_request(
            "POST", f"/api/v1/workflows/{namespace}/submit", json=body
        )
        response = send_with_retries(self._http, request, system="argo", policy=self.policy)
        if response.status_code >= 400:
            raise UpstreamError(
                "argo",
                f"submit --from {kind}/{name} -> {response.status_code}: {response.text[:300]}",
                response.status_code,
            )
        return SubmitResult(response.json()["metadata"]["name"], namespace, created=True)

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

    def list_workflows(
        self, namespace: str, label_selector: str = "", limit: int = 20
    ) -> list[dict[str, Any]]:
        """Workflows in `namespace`, newest first (the API doesn't promise an order)."""
        params: dict[str, Any] = {"listOptions.limit": max(1, min(limit, 200))}
        if label_selector:
            params["listOptions.labelSelector"] = label_selector
        request = self._http.build_request("GET", f"/api/v1/workflows/{namespace}", params=params)
        response = send_with_retries(self._http, request, system="argo", policy=self.policy)
        if response.status_code >= 400:
            raise UpstreamError(
                "argo", f"list {namespace} -> {response.status_code}", response.status_code
            )
        items = response.json().get("items") or []
        items.sort(key=lambda w: w.get("metadata", {}).get("creationTimestamp", ""), reverse=True)
        return items[:limit]

    def get_pod_log(self, namespace: str, workflow: str, pod: str, tail: int = 200) -> str | None:
        """Live log of one pod's main container, or None if the pod/workflow is gone."""
        request = self._http.build_request(
            "GET",
            f"/api/v1/workflows/{namespace}/{workflow}/log",
            params={
                "podName": pod,
                "logOptions.container": "main",
                "logOptions.tailLines": max(1, min(tail, 5000)),
            },
        )
        response = send_with_retries(self._http, request, system="argo", policy=self.policy)
        if response.status_code in (404, 400):
            return None
        if response.status_code >= 400:
            raise UpstreamError(
                "argo", f"log {namespace}/{pod} -> {response.status_code}", response.status_code
            )
        return _join_log_stream(response.text)


def _join_log_stream(body: str) -> str:
    """The log endpoint streams NDJSON: {"result": {"content": "...", "podName": "..."}}."""
    lines: list[str] = []
    for raw in body.splitlines():
        raw = raw.strip()
        if not raw:
            continue
        try:
            entry = json.loads(raw)
        except json.JSONDecodeError:
            continue
        content = (entry.get("result") or {}).get("content")
        if content is not None:
            lines.append(content)
    return "\n".join(lines)


class FakeArgoClient:
    def __init__(self) -> None:
        self.workflows: dict[tuple[str, str], dict[str, Any]] = {}
        self.pod_logs: dict[tuple[str, str], str] = {}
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

    def list_workflows(
        self, namespace: str, label_selector: str = "", limit: int = 20
    ) -> list[dict[str, Any]]:
        def matches(wf: dict[str, Any]) -> bool:
            labels = wf.get("metadata", {}).get("labels", {})
            for term in filter(None, label_selector.split(",")):
                key, _, value = term.partition("=")
                if labels.get(key) != value:
                    return False
            return True

        items = [w for (ns, _), w in self.workflows.items() if ns == namespace and matches(w)]
        items.sort(key=lambda w: w.get("metadata", {}).get("creationTimestamp", ""), reverse=True)
        return items[:limit]

    def get_pod_log(self, namespace: str, workflow: str, pod: str, tail: int = 200) -> str | None:
        text = self.pod_logs.get((namespace, pod))
        return None if text is None else "\n".join(text.splitlines()[-tail:])
