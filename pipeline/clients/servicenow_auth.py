"""Authentication for the real ServiceNow instance: Basic, API key or OAuth.

Recent ServiceNow releases protect the Table API with REST API Access Policies, and a new
instance may have no Basic profile at all. OAuth is the portable choice: the integration
user's password is sent only to the token endpoint, every API call carries a short-lived
bearer token, and the token can be revoked centrally.

`ServiceNowOAuth` is an `httpx.Auth`: it fetches a token with the resource-owner password
grant (`/oauth_token.do`), reuses it until shortly before it expires, prefers the refresh
token when it has one, and on a 401 refreshes once and retries the request.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable, Generator

import httpx

log = logging.getLogger(__name__)

TOKEN_PATH = "/oauth_token.do"
EXPIRY_MARGIN_S = 60.0


class OAuthError(RuntimeError):
    pass


class ServiceNowOAuth(httpx.Auth):
    requires_response_body = True

    def __init__(
        self,
        base_url: str,
        client_id: str,
        client_secret: str,
        user: str,
        password: str,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.token_url = base_url.rstrip("/") + TOKEN_PATH
        self._client = (client_id, client_secret)
        self._user = (user, password)
        self._clock = clock
        self._lock = threading.Lock()
        self._access: str | None = None
        self._refresh: str | None = None
        self._expires_at = 0.0
        self.tokens_issued = 0

    # ------------------------------------------------------------------ token requests
    def _token_request(self, use_refresh: bool) -> httpx.Request:
        client_id, client_secret = self._client
        data = {"client_id": client_id, "client_secret": client_secret}
        if use_refresh and self._refresh:
            data |= {"grant_type": "refresh_token", "refresh_token": self._refresh}
        else:
            user, password = self._user
            data |= {"grant_type": "password", "username": user, "password": password}
        return httpx.Request(
            "POST", self.token_url, data=data, headers={"Accept": "application/json"}
        )

    def _store(self, response: httpx.Response) -> bool:
        if response.status_code != 200:
            log.warning("servicenow token request failed", extra={"status": response.status_code})
            return False
        body = response.json()
        self._access = body["access_token"]
        self._refresh = body.get("refresh_token") or self._refresh
        self._expires_at = self._clock() + float(body.get("expires_in") or 1800)
        self.tokens_issued += 1
        return True

    def _fresh(self) -> bool:
        return bool(self._access) and self._clock() < self._expires_at - EXPIRY_MARGIN_S

    def _obtain(self) -> Generator[httpx.Request, httpx.Response, None]:
        """Refresh token first (if any), then the password grant."""
        if self._refresh:
            if self._store((yield self._token_request(use_refresh=True))):
                return
            self._refresh = None
        if not self._store((yield self._token_request(use_refresh=False))):
            raise OAuthError(
                "ServiceNow refused the OAuth token request: check SERVICENOW_CLIENT_ID/"
                "_SECRET, the integration user's password, and the application registry"
            )

    # ------------------------------------------------------------------ httpx.Auth
    def auth_flow(self, request: httpx.Request) -> Generator[httpx.Request, httpx.Response, None]:
        with self._lock:
            if not self._fresh():
                yield from self._obtain()
            token = self._access
        request.headers["Authorization"] = f"Bearer {token}"
        response = yield request
        if response.status_code == 401:  # revoked or expired early: one fresh token, one retry
            with self._lock:
                self._access = None
                yield from self._obtain()
                request.headers["Authorization"] = f"Bearer {self._access}"
            yield request
