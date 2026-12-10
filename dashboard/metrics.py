"""ASGI request accounting at response start, including uncaught errors."""
from time import perf_counter

from telemetry import counter, histogram

REQUESTS = counter("http_requests", "HTTP responses by route template and status class", "route", "status")
DURATION = histogram("http_request_seconds", "HTTP time to response headers", "route")
RAG_DURATION = histogram("rag_request_seconds", "RAG time to response headers", "operation")
RAG_ROUTES = {"/api/ask": "ask", "/api/topics/{run_id}/{cluster_index}/summary": "summary"}


class RequestMetrics:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        started = perf_counter()
        recorded = False

        def record(status):
            nonlocal recorded
            route_object = scope.get("route")
            route = getattr(route_object, "path", None) or "unmatched"
            if scope.get("root_path") == "/static":
                route = "/static"
            elapsed = perf_counter() - started
            REQUESTS.labels(route, f"{status // 100}xx").inc()
            DURATION.labels(route).observe(elapsed)
            if route in RAG_ROUTES:
                RAG_DURATION.labels(RAG_ROUTES[route]).observe(elapsed)
            recorded = True

        async def instrumented_send(message):
            if message["type"] == "http.response.start":
                record(message["status"])
            await send(message)

        try:
            await self.app(scope, receive, instrumented_send)
        except Exception:
            if not recorded:
                record(500)
            raise
