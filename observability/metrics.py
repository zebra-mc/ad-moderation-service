from time import perf_counter, process_time

from prometheus_client import REGISTRY, Counter, Gauge, Histogram
from prometheus_client.core import CounterMetricFamily
from starlette.routing import Match, Route

# Мелкие бакеты для ответов из Redis, дальше порог SLO 0.5 с,
# таймаут 3 с и эксперименты с долгими ответами модели.
HTTP_BUCKETS = (0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.2, 0.3,
                0.5, 0.75, 1, 2, 3, 4, 6, 10)
HTTP_REQUESTS = Counter("http_requests_total", "HTTP responses", ["method", "path", "status"])
HTTP_DURATION = Histogram("http_request_duration_seconds", "HTTP response time", ["method", "path"], buckets=HTTP_BUCKETS)
HTTP_IN_FLIGHT = Gauge("http_in_flight_requests", "HTTP requests in progress")
MODEL_PREDICTIONS = Counter("model_predictions_total", "Model calls by result", ["result"])
MODEL_DURATION = Histogram("model_prediction_duration_seconds", "Model call time", buckets=HTTP_BUCKETS)
MODEL_IN_FLIGHT = Gauge("model_in_flight", "Model calls in progress")
MODEL_REJECTED = Counter("model_rejected_total", "Model calls rejected by the bulkhead")
MODEL_CONCURRENCY_LIMIT = Gauge("model_concurrency_limit", "Model concurrency limit (0 means disabled)")
CACHE_REQUESTS = Counter("cache_requests_total", "Cache lookups and operation errors", ["result"])
DB_IN_USE = Gauge("db_pool_in_use", "Checked out PostgreSQL connections")
DB_POOL_SIZE_LIMIT = Gauge("db_pool_size_limit", "Maximum PostgreSQL pool size")
DB_ACQUIRE_DURATION = Histogram("db_pool_acquire_seconds", "Time to acquire a DB connection", buckets=HTTP_BUCKETS)
MODERATION_MESSAGES = Counter("moderation_messages_total", "Processed Kafka messages", ["status"])
MODERATION_RETRIES = Counter("moderation_retries_total", "Moderation retries")
MODERATION_DLQ = Counter("moderation_dlq_total", "Published DLQ messages")
MODERATION_E2E = Histogram("moderation_task_e2e_seconds", "Time from task creation to saved result", buckets=(0.1, 0.3, 0.5, 1, 2, 3, 6, 10, 20, 30, 60, 120, 300, 600, 1800))
OUTBOX_UNPUBLISHED = Gauge("outbox_unpublished", "Unpublished outbox rows")
OUTBOX_OLDEST = Gauge("outbox_oldest_unpublished_age_seconds", "Age of oldest unpublished row")

for result in ("violation", "ok", "error", "timeout"):
    MODEL_PREDICTIONS.labels(result)
for result in ("hit", "miss", "error"):
    CACHE_REQUESTS.labels(result)
for status in ("completed", "duplicate", "failed"):
    MODERATION_MESSAGES.labels(status)


# process_cpu_seconds_total стандартного коллектора доступен не на всех ОС.
class CpuCollector:
    def collect(self):
        yield CounterMetricFamily("app_cpu_seconds", "Process CPU time", value=process_time())


REGISTRY.register(CpuCollector())

for status in ("200", "400", "404", "500", "503"):
    HTTP_REQUESTS.labels("GET", "/simple_predict", status)
HTTP_DURATION.labels("GET", "/simple_predict")


def route_template(scope):
    path = getattr(scope.get("route"), "path", None)
    if path:
        return path
    # Встроенные ручки документации Starlette передают endpoint без route.
    endpoint = scope.get("endpoint")
    if endpoint is not None:
        for route in scope["app"].routes:
            if isinstance(route, Route) and route.endpoint is endpoint:
                if route.matches(scope)[0] != Match.NONE:
                    return route.path
    return "unmatched"


class MetricsMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["path"] in {
            "/metrics", "/health/live", "/health/ready",
        }:
            await self.app(scope, receive, send)
            return

        started = perf_counter()
        recorded = False
        status = 500

        def record(code):
            nonlocal recorded
            if recorded:
                return
            recorded = True
            elapsed = perf_counter() - started
            HTTP_IN_FLIGHT.dec()
            route = route_template(scope)
            method = scope["method"]
            # Не заводим отдельные ряды для произвольных HTTP-методов.
            if method not in {"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS", "TRACE", "CONNECT"}:
                method = "OTHER"
            HTTP_REQUESTS.labels(method, route, str(code)).inc()
            HTTP_DURATION.labels(method, route).observe(elapsed)

        async def measured_send(message):
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)
            if message["type"] == "http.response.body" and not message.get("more_body", False):
                # BackgroundTasks могут продолжать работу после отправки ответа.
                record(status)

        HTTP_IN_FLIGHT.inc()
        try:
            await self.app(scope, receive, measured_send)
        finally:
            record(500)
