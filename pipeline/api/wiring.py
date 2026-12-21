"""Real clients for the API, from settings (kept apart so tests build the app with fakes)."""

from __future__ import annotations

from pipeline.api.service import CopilotService, health_url, http_check
from pipeline.catalog import get_catalog
from pipeline.clients.argo import HttpArgoClient
from pipeline.clients.objectstore import S3ObjectStore
from pipeline.clients.servicenow import HttpServiceNowClient
from pipeline.knowledge.index_builder import MANIFEST_FILE
from pipeline.settings import Settings


def service_from_settings(s: Settings) -> CopilotService:
    argo = HttpArgoClient.from_settings(s)
    archive = S3ObjectStore.from_settings(s, s.archive_bucket)
    kb = S3ObjectStore.from_settings(s, s.kb_bucket)
    servicenow = None if s.missing("servicenow") else HttpServiceNowClient.from_settings(s)

    def argo_check() -> str:
        argo.list_workflows(s.triage_namespace, limit=1)
        return "ok"

    def s3_check() -> str:
        archive.list("runs/x")
        return "ok"

    def kb_check() -> str:
        etag = kb.etag(f"{s.kb_prefix}index/{MANIFEST_FILE}")
        return "ok" if etag else "error: no index yet (run make kb-refresh)"

    checks = {"argo": argo_check, "s3": s3_check, "kb_manifest": kb_check}
    servers = {**s.mcp_servers, "servicenow": s.mcp_servicenow_url, "github": s.github_mcp_url}
    for name, url in servers.items():
        checks[f"mcp:{name}"] = http_check(health_url(url))
    checks["llm_key"] = lambda: "ok" if not s.missing("llm") else "error: GEMINI_API_KEY unset"
    return CopilotService(
        argo=argo,
        archive=archive,
        catalog=get_catalog(),
        servicenow=servicenow,
        triage_namespace=s.triage_namespace,
        argo_ui=s.argo_ui_url,
        checks=checks,
    )
