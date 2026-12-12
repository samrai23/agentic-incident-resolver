"""Shared HTTP retry policy for every outbound client.

Retries connection errors, timeouts, 429 and 5xx with exponential backoff and full jitter,
honouring `Retry-After`. Everything else (4xx) is returned to the caller at once, because
retrying a bad request only multiplies load.
"""

from __future__ import annotations

import logging
import random
import time
from collections.abc import Callable
from dataclasses import dataclass

import httpx

log = logging.getLogger(__name__)

RETRY_STATUSES = frozenset({408, 425, 429, 500, 502, 503, 504})


class UpstreamError(RuntimeError):
    """The remote system failed after all retries (or returned a non-retryable error)."""

    def __init__(self, system: str, message: str, status: int | None = None) -> None:
        self.system = system
        self.status = status
        super().__init__(f"{system}: {message}")


@dataclass(frozen=True)
class RetryPolicy:
    attempts: int = 4
    base_delay_s: float = 0.5
    max_delay_s: float = 8.0

    def delay(self, attempt: int, retry_after: str | None = None) -> float:
        if retry_after:
            try:
                return min(float(retry_after), self.max_delay_s)
            except ValueError:
                pass
        cap = min(self.max_delay_s, self.base_delay_s * (2 ** (attempt - 1)))
        return random.uniform(0, cap)


def send_with_retries(
    client: httpx.Client,
    request: httpx.Request,
    *,
    system: str,
    policy: RetryPolicy = RetryPolicy(),
    sleep: Callable[[float], None] = time.sleep,
) -> httpx.Response:
    """Send `request`, retrying transient failures. Returns the final response."""
    last_error: Exception | None = None
    for attempt in range(1, policy.attempts + 1):
        try:
            response = client.send(request)
        except (httpx.TransportError, httpx.TimeoutException) as exc:
            last_error = exc
            log.warning(
                "transient error calling %s",
                system,
                extra={"attempt": attempt, "error": type(exc).__name__},
            )
            if attempt == policy.attempts:
                break
            sleep(policy.delay(attempt))
            continue
        if response.status_code in RETRY_STATUSES and attempt < policy.attempts:
            log.warning(
                "retryable status from %s",
                system,
                extra={"attempt": attempt, "status": response.status_code},
            )
            sleep(policy.delay(attempt, response.headers.get("Retry-After")))
            continue
        return response
    raise UpstreamError(system, f"unreachable after {policy.attempts} attempts: {last_error!r}")
