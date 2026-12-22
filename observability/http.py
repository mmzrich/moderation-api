import logging
import re
from time import perf_counter
from uuid import uuid4

from prometheus_client import Counter, Histogram
from starlette.datastructures import Headers, MutableHeaders

from observability.logging import trace_id

requests = Counter("http_requests_total", "HTTP responses", ["method", "route", "status"])
duration = Histogram(
    "http_request_duration_seconds", "HTTP request duration", ["method", "route"]
)
logger = logging.getLogger(__name__)


class ObservabilityMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["path"] == "/metrics":
            await self.app(scope, receive, send)
            return

        supplied = Headers(scope=scope).get("x-trace-id", "")
        current = supplied if re.fullmatch(r"[a-zA-Z0-9._-]{1,64}", supplied) else uuid4().hex
        scope.setdefault("state", {})["trace_id"] = current
        token = trace_id.set(current)
        start = perf_counter()
        status = 500

        async def send_with_trace(message):
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
                MutableHeaders(scope=message)["x-trace-id"] = current
            await send(message)

        try:
            await self.app(scope, receive, send_with_trace)
        finally:
            route = getattr(scope.get("route"), "path", "unmatched")
            method = scope["method"]
            elapsed = perf_counter() - start
            requests.labels(method, route, str(status)).inc()
            duration.labels(method, route).observe(elapsed)
            if route in {"/async_predict", "/moderation_result/{task_id}", "/close"} or status >= 500:
                logger.info(
                    "http_request",
                    extra={"method": method, "route": route, "status": status, "duration_ms": round(elapsed * 1000, 2)},
                )
            trace_id.reset(token)
