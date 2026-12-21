"""The copilot API (BUILD_SPEC 13.4). HTTP only; the work is in `pipeline.api.service`.

    POST /triage {namespace, workflow}   submit the aiops pipeline for a failed run
    GET  /runs/{run_id}                  the archived evidence, diagnosis and actions
    GET  /healthz                        Argo, S3, KB manifest, MCP servers, LLM key

POST /triage and GET /runs need `Authorization: Bearer <API_TOKEN>`. /livez is for the
kubelet. Run: `uvicorn pipeline.api.app:create_app --factory` or `make api`.
"""

# No `from __future__ import annotations`: FastAPI must see real types.

import secrets
from typing import Annotated, Any

from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import JSONResponse

from pipeline.api.service import ApiError, CopilotService, TriageRequest, TriageResponse


def create_app(service: CopilotService | None = None, token: str | None = None) -> FastAPI:
    if service is None:
        from pipeline.api.wiring import service_from_settings
        from pipeline.settings import get_settings

        settings = get_settings()
        settings.require("copilot API", "api", "argo", "s3")
        service = service_from_settings(settings)
        token = settings.api_token.get_secret_value()
    if not token:
        raise ValueError("the API needs a token (API_TOKEN)")

    app = FastAPI(
        title="incident-copilot API",
        version="0.6.0",
        description="Manual triage, archived investigations and dependency health.",
    )

    def authed(authorization: Annotated[str, Header()] = "") -> None:
        given = authorization.removeprefix("Bearer ").strip()
        if not secrets.compare_digest(given.encode(), token.encode()):
            raise HTTPException(401, "missing or wrong bearer token")

    Auth = Depends(authed)

    @app.exception_handler(ApiError)
    async def api_error(_, exc: ApiError) -> JSONResponse:
        return JSONResponse({"detail": exc.detail}, status_code=exc.status)

    @app.post("/triage", response_model=TriageResponse, dependencies=[Auth], status_code=202)
    def triage(req: TriageRequest) -> TriageResponse:
        return service.triage(req)

    @app.get("/runs/{run_id}", dependencies=[Auth])
    def run(run_id: str) -> dict[str, Any]:
        return service.run(run_id)

    @app.get("/healthz")
    def healthz() -> JSONResponse:
        ok, checks = service.health()
        return JSONResponse(
            {"status": "ok" if ok else "degraded", "checks": checks},
            status_code=200 if ok else 503,
        )

    @app.get("/livez", include_in_schema=False)
    def livez() -> dict[str, str]:
        return {"status": "ok"}

    return app
