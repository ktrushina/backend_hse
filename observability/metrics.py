import time

from prometheus_client import REGISTRY, Counter, Gauge, Histogram
from prometheus_client.core import CounterMetricFamily


HTTP_REQUESTS_TOTAL = Counter(
    "http_requests_total",
    "Total number of HTTP requests",
    ["method", "path", "status"],
)

# Buckets include millisecond-scale responses from Redis
# and slower model requests that may take up to 6 seconds.
# The 10-second bucket captures requests exceeding the expected range.

HTTP_REQUEST_DURATION = Histogram(
    "http_request_duration_seconds",
    "HTTP request processing duration in seconds",
    ["method", "path"],
    buckets=(
        0.005,
        0.01,
        0.025,
        0.05,
        0.1,
        0.2,
        0.35,
        0.5,
        1.0,
        2.0,
        3.0,
        6.0,
        10.0,
    ),
)


HTTP_IN_FLIGHT_REQUESTS = Gauge(
    "http_in_flight_requests",
    "Number of HTTP requests currently being processed",
)

MODEL_PREDICTIONS_TOTAL = Counter(
    "model_predictions_total",
    "Total number of model predictions by result",
    ["result"],
)

# Model execution can take milliseconds or several seconds.
# These buckets cover both fast responses and slow predictions.
MODEL_PREDICTION_DURATION = Histogram(
    "model_prediction_duration_seconds",
    "Model prediction duration in seconds",
    buckets=(
        0.005,
        0.01,
        0.025,
        0.05,
        0.1,
        0.2,
        0.35,
        0.5,
        1.0,
        2.0,
        3.0,
        6.0,
        10.0,
    ),
)

MODEL_IN_FLIGHT = Gauge("model_in_flight", "Active synchronous model calls")
MODEL_REJECTED_TOTAL = Counter(
    "model_rejected_total", "Synchronous model calls rejected by the bulkhead",
)

CACHE_REQUESTS_TOTAL = Counter(
    "cache_requests_total",
    "Total number of Redis cache requests by result",
    ["result"],
)

MODERATION_MESSAGES_TOTAL = Counter(
    "moderation_messages_total", "Moderation messages by final outcome", ["status"],
)
MODERATION_RETRIES_TOTAL = Counter(
    "moderation_retries_total", "Retries after a transient moderation failure",
)
MODERATION_DLQ_TOTAL = Counter(
    "moderation_dlq_total", "Messages published to the dead-letter queue",
)
MODERATION_TASK_E2E = Histogram(
    "moderation_task_e2e_seconds", "Time from task creation to persisted result",
    buckets=(0.1, 0.3, 0.5, 1, 2, 3, 5, 10, 20, 30, 60, 300),
)
OUTBOX_UNPUBLISHED = Gauge("outbox_unpublished", "Unpublished outbox records")
OUTBOX_OLDEST = Gauge(
    "outbox_oldest_unpublished_age_seconds", "Age of the oldest unpublished record",
)
DB_POOL_ACTIVE = Gauge(
    "db_pool_active_connections", "PostgreSQL connections checked out by the API",
)
DB_POOL_MAX = Gauge("db_pool_max_connections", "Maximum size of the API pool")

for result in ("hit", "miss", "error"):
    CACHE_REQUESTS_TOTAL.labels(result=result)
for result in ("violation", "ok", "error", "timeout"):
    MODEL_PREDICTIONS_TOTAL.labels(result=result)
for status in ("completed", "duplicate", "failed"):
    MODERATION_MESSAGES_TOTAL.labels(status=status)


class ApiCpuCollector:
    def collect(self):
        yield CounterMetricFamily(
            "api_process_cpu_seconds", "CPU time consumed by the API process",
            value=time.process_time(),
        )


def register_api_cpu_metric():
    REGISTRY.register(ApiCpuCollector())
