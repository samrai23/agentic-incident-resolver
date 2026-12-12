"""results-api: the downstream dependency that promo-uplift/publish-results POSTs to.

Deliberately trivial. Scenario ``upstream_timeout`` scales this Deployment to zero
replicas, which makes the pipeline step time out for real.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from fastapi import FastAPI
from pydantic import BaseModel

app = FastAPI(title="results-api", version="1.0.0")

_received: list[dict[str, Any]] = []


class ResultsPayload(BaseModel):
    client: str
    pipeline: str
    summary: dict[str, Any]


@app.post("/results", status_code=202)
def post_results(payload: ResultsPayload) -> dict[str, Any]:
    record = payload.model_dump() | {"received_at": datetime.now(timezone.utc).isoformat()}
    _received.append(record)
    del _received[:-100]  # keep only the most recent 100 in memory
    return {"accepted": True, "count": len(_received)}


@app.get("/results")
def list_results(limit: int = 10) -> list[dict[str, Any]]:
    return _received[-limit:]


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}
