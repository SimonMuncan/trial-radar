"""One structured log record per API request.

Fields: method, route (the template, e.g. /watchlists/{id}, never the raw path),
status, duration_ms, api_request_id (API Gateway's id, links the gateway to the
Lambda's requestId) and user_id (our users.id, only when authenticated).

Never logged: the Cognito sub, emails, tokens, passwords, query strings or
request bodies (docs/architecture.md, Logging).

A plain ASGI middleware rather than BaseHTTPMiddleware: it sees the status even
when the app raises, and it reads the matched route and the user id from the
scope after the app has run.
"""

import logging
import time
from typing import Any

from starlette.types import ASGIApp, Message, Receive, Scope, Send

logger = logging.getLogger("trialradar.access")

USER_ID_STATE_KEY = "user_id"


def remember_user_id(scope: Scope, user_id: object) -> None:
    """Called by the current_user dependency so the access line can carry users.id."""
    scope.setdefault("state", {})[USER_ID_STATE_KEY] = str(user_id)


def access_fields(scope: Scope, status: int, duration_s: float) -> dict[str, Any]:
    route = scope.get("route")
    event = scope.get("aws.event") or {}
    return {
        "method": scope["method"],
        "route": getattr(route, "path", None),  # None: no route matched (404)
        "status": status,
        "duration_ms": round(duration_s * 1000, 1),
        "api_request_id": event.get("requestContext", {}).get("requestId"),
        "user_id": scope.get("state", {}).get(USER_ID_STATE_KEY),
    }


class AccessLogMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        started = time.perf_counter()
        status = 500  # if the app raises before responding, the client gets a 500

        async def send_and_capture(message: Message) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)

        try:
            await self.app(scope, receive, send_and_capture)
        finally:
            fields = access_fields(scope, status, time.perf_counter() - started)
            logger.info("request", extra=fields)
