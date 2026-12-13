"""Route an `httpx` (0.28) client into an ASGI app under test.

Starlette 1.x builds its `TestClient` on `httpx2`, while the production clients use
`httpx`. Their transports aren't interchangeable, so this bridge forwards each `httpx`
request through the TestClient and copies the response back.
"""

from __future__ import annotations

import httpx
from starlette.testclient import TestClient


def bridge_transport(tc: TestClient) -> httpx.MockTransport:
    def handler(request: httpx.Request) -> httpx.Response:
        r = tc.request(
            request.method,
            str(request.url),
            headers=list(request.headers.multi_items()),
            content=request.read(),
        )
        return httpx.Response(
            r.status_code, headers=list(r.headers.multi_items()), content=r.content
        )

    return httpx.MockTransport(handler)
