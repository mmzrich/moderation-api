from time import perf_counter

from prometheus_client import Counter, Gauge, Histogram

# Миллисекунды для кэша, отдельные границы для SLO, таймаута и задержек до 6 с.
BUCKETS = (
    0.001,
    0.003,
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
    0.2,
    0.3,
    0.4,
    0.5,
    1,
    2,
    3,
    4,
    5,
    6,
    10,
)
requests = Counter(
    "http_requests_total", "HTTP responses", ["method", "path", "status"]
)
duration = Histogram(
    "http_request_duration_seconds", "HTTP latency", ["method", "path"], buckets=BUCKETS
)
in_flight = Gauge("http_in_flight_requests", "Active requests")
predictions = Counter("model_predictions_total", "Model outcomes", ["result"])
model_duration = Histogram(
    "model_prediction_duration_seconds", "Inference latency", buckets=BUCKETS
)
cache = Counter("cache_requests_total", "Cache lookups and errors", ["result"])
db_busy = Gauge("db_connections_in_use", "Checked out PostgreSQL connections")
db_wait = Histogram("db_acquire_seconds", "Pool wait time", buckets=BUCKETS)

for result in ("ok", "violation", "error", "timeout"):
    predictions.labels(result)
for result in ("hit", "miss", "error"):
    cache.labels(result)


async def measure(request, call_next):
    if request.url.path in ("/metrics", "/health/live", "/health/ready"):
        return await call_next(request)
    start = perf_counter()
    status = 500
    in_flight.inc()
    try:
        response = await call_next(request)
        status = response.status_code
        return response
    finally:
        in_flight.dec()
        path = getattr(request.scope.get("route"), "path", "unmatched")
        method = (
            request.method
            if request.method
            in {"GET", "POST", "PUT", "DELETE", "PATCH", "OPTIONS", "HEAD"}
            else "OTHER"
        )
        requests.labels(method, path, str(status)).inc()
        duration.labels(method, path).observe(perf_counter() - start)


model_in_flight = Gauge("model_in_flight", "Active synchronous model calls")
model_rejected = Counter("model_rejected_total", "Model queue timeouts")
