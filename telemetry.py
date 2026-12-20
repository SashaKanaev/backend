from time import perf_counter

from prometheus_client import Counter, Gauge, Histogram

import settings

# Миллисекунды для Redis, частые границы вокруг SLO и отдельные бакеты
# под таймаут 3 с, верхнюю задержку 6 с и служебные расходы.
B = (
    0.001,
    0.002,
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
    0.15,
    0.2,
    0.25,
    0.3,
    0.4,
    0.5,
    0.75,
    1,
    2,
    3,
    4,
    6,
    8,
)
requests = Counter("http_requests_total", "Requests", ["method", "path", "status"])
duration = Histogram(
    "http_request_duration_seconds", "Request latency", ["method", "path"], buckets=B
)
inflight = Gauge("http_in_flight_requests", "Active HTTP requests")
predictions = Counter("model_predictions_total", "Outcomes", ["result"])
model_time = Histogram("model_prediction_duration_seconds", "Inference", buckets=B)
model_limit = Gauge("model_concurrency_limit", "Configured per-process inference slots")
model_limit.set(settings.LIMIT)
running = Gauge("model_in_flight", "Running predictions")
rejected = Counter("model_rejected_total", "No free model slot")
cache = Counter("cache_requests_total", "Redis outcomes", ["result"])
messages = Counter("moderation_messages_total", "Handled events", ["status"])
retries = Counter("moderation_retries_total", "Temporary retries")
dlq = Counter("moderation_dlq_total", "DLQ publishes")
e2e = Histogram(
    "moderation_task_e2e_seconds", "Task age", buckets=(*B, 15, 30, 60, 120, 600)
)
unpublished = Gauge("outbox_unpublished", "Outbox backlog")
oldest = Gauge("outbox_oldest_unpublished_age_seconds", "Oldest waiting event")
for key in ("ok", "violation", "timeout", "error"):
    predictions.labels(key)
for key in ("miss", "hit", "error"):
    cache.labels(key)
for key in ("completed", "duplicate", "failed"):
    messages.labels(key)


class Metrics:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["path"] in (
            "/metrics",
            "/health/live",
            "/health/ready",
        ):
            return await self.app(scope, receive, send)
        status = 500
        start = perf_counter()
        inflight.inc()

        async def capture(message):
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)

        try:
            await self.app(scope, receive, capture)
        finally:
            inflight.dec()
            path = getattr(scope.get("route"), "path", "unmatched")
            method = scope["method"]
            requests.labels(method, path, str(status)).inc()
            duration.labels(method, path).observe(perf_counter() - start)
