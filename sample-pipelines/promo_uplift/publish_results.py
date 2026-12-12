"""promo-uplift / publish-results: POST the uplift summary to the results-api service.

The client keeps retrying connection failures until a 30 s deadline, then gives up
with ``TimeoutError``. Argo retries the whole step twice more (retryStrategy).
"""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.request
from typing import Any

from common.io import connect, read_work
from common.runtime import StepLogger, env, run_step

STEP = "publish-results"
RETRY_PAUSE_S = 2.0


def post_with_deadline(
    url: str, payload: dict[str, Any], deadline_s: float, log: StepLogger
) -> int:
    body = json.dumps(payload).encode()
    started = time.monotonic()
    last_error = "no attempt made"
    while True:
        remaining = deadline_s - (time.monotonic() - started)
        if remaining <= 0:
            raise TimeoutError(
                f"POST {url} did not complete within {deadline_s:.0f}s (last error: {last_error})"
            )
        req = urllib.request.Request(
            url, data=body, method="POST", headers={"Content-Type": "application/json"}
        )
        try:
            with urllib.request.urlopen(req, timeout=max(remaining, 0.1)) as resp:
                return int(resp.status)
        except urllib.error.HTTPError as exc:
            if exc.code < 500:
                raise
            last_error = f"HTTP {exc.code}"
        except (urllib.error.URLError, OSError) as exc:
            reason = getattr(exc, "reason", exc)
            last_error = f"{type(reason).__name__}: {reason}"
        log.warn(f"results-api not reachable ({last_error}); retrying in {RETRY_PAUSE_S:.0f}s")
        time.sleep(min(RETRY_PAUSE_S, max(deadline_s - (time.monotonic() - started), 0)))


def summarise(uplift: Any) -> dict[str, Any]:
    by_store = uplift.groupby("store_id")["uplift_pct"].mean().round(3)
    return {
        "promotions": len(uplift),
        "mean_uplift_pct": round(float(uplift["uplift_pct"].mean()), 3),
        "by_store": {str(k): float(v) for k, v in by_store.items()},
    }


def main(log: StepLogger) -> None:
    con = connect()
    uplift = read_work(con, "uplift")
    payload = {"client": env("CLIENT"), "pipeline": "promo-uplift", "summary": summarise(uplift)}
    url = env("RESULTS_API_URL")
    deadline = float(env("RESULTS_API_DEADLINE_S", "30"))
    log.info(f"publishing {payload['summary']['promotions']} promotion results to {url}")
    status = post_with_deadline(url, payload, deadline, log)
    log.info(f"results-api accepted the results (HTTP {status})")


if __name__ == "__main__":
    run_step(STEP, main)
