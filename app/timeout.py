"""Upper bound on how long a client waits for any response."""

import asyncio

from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.config import get_settings


class RequestTimeoutMiddleware:
    """Answer 504 when a request takes too long.

    The request is NOT cancelled; it finishes in the background and its late response
    is dropped. Cancelling would be unsafe: interrupting a database call leaks Postgres
    connections, and interrupting between commit and enqueue would leave an accepted
    email that is never sent. The background work is bounded by its own timeouts
    (pool wait, connect, statement_timeout, Redis socket timeout)."""

    def __init__(self, app: ASGIApp):
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        settings = get_settings()
        is_admin = scope["path"].startswith("/admin")
        limit = settings.admin_request_timeout_seconds if is_admin else settings.request_timeout_seconds
        started = timed_out = False

        async def send_unless_timed_out(message: Message) -> None:
            nonlocal started
            if timed_out:
                return
            started = True
            await send(message)

        work = asyncio.create_task(self.app(scope, receive, send_unless_timed_out))
        try:
            await asyncio.wait({work}, timeout=limit)
            if not work.done() and not started:
                timed_out = True
                response = JSONResponse(
                    status_code=504,
                    content={
                        "error": f"Request timed out after {limit:g} seconds. It may still be accepted; "
                        "retry with the same Idempotency-Key to avoid a duplicate.",
                        "retry_after_seconds": 1,
                    },
                    headers={**scope.get("state", {}).get("rate_limit_headers", {}), "Retry-After": "1"},
                )
                await response(scope, receive, send)
            await work
        except asyncio.CancelledError:  # server shutting down
            work.cancel()
            raise
