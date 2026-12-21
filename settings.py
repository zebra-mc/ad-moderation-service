import math
import os
from pathlib import Path

DEFAULT_DATABASE_URL = "postgresql://postgres:postgres@127.0.0.1:5435/hw"
DB_ACQUIRE_TIMEOUT_S = float(os.getenv("DB_ACQUIRE_TIMEOUT_S", "0.5"))
DB_CONNECT_TIMEOUT_S = float(os.getenv("DB_CONNECT_TIMEOUT_S", "1"))
REDIS_TIMEOUT_S = float(os.getenv("REDIS_TIMEOUT_S", "0.15"))
for timeout in (DB_ACQUIRE_TIMEOUT_S, DB_CONNECT_TIMEOUT_S, REDIS_TIMEOUT_S):
    if not math.isfinite(timeout) or timeout <= 0:
        raise ValueError("Database and Redis timeouts must be positive")


def database_url() -> str:
    return os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL)


MODERATION_TOPIC = os.getenv("MODERATION_TOPIC", "moderation.requests")
MODERATION_DLQ_TOPIC = os.getenv("MODERATION_DLQ_TOPIC", "moderation.requests.dlq")
CONSUMER_GROUP = os.getenv("CONSUMER_GROUP", "moderation-worker")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
LOGS_DIR = Path(__file__).resolve().parent / "logs"

REDIS_URL = os.getenv("REDIS_URL", "redis://127.0.0.1:6379/0")
CACHE_PREFIX = "moderation:v1"

MODEL_DELAY_MIN_S = float(os.getenv("MODEL_DELAY_MIN_S", "0.05"))
MODEL_DELAY_MAX_S = float(os.getenv("MODEL_DELAY_MAX_S", "0.3"))
MODEL_FAILURE_RATE = float(os.getenv("MODEL_FAILURE_RATE", "0"))
MODEL_TIMEOUT_S = float(os.getenv("MODEL_TIMEOUT_S", "3"))
if not (math.isfinite(MODEL_DELAY_MIN_S) and math.isfinite(MODEL_DELAY_MAX_S)
        and 0 <= MODEL_DELAY_MIN_S <= MODEL_DELAY_MAX_S):
    raise ValueError("Invalid model delay bounds")
if not 0 <= MODEL_FAILURE_RATE <= 1:
    raise ValueError("MODEL_FAILURE_RATE must be between 0 and 1")
if not math.isfinite(MODEL_TIMEOUT_S) or MODEL_TIMEOUT_S <= 0:
    raise ValueError("MODEL_TIMEOUT_S must be positive")
# 0 отключает bulkhead для сравнения с исходным поведением.
MODEL_MAX_CONCURRENCY = int(os.getenv("MODEL_MAX_CONCURRENCY", "8"))
MODEL_QUEUE_TIMEOUT_S = float(os.getenv("MODEL_QUEUE_TIMEOUT_S", "0.05"))
if MODEL_MAX_CONCURRENCY < 0:
    raise ValueError("MODEL_MAX_CONCURRENCY must be non-negative")
if not math.isfinite(MODEL_QUEUE_TIMEOUT_S) or MODEL_QUEUE_TIMEOUT_S <= 0:
    raise ValueError("MODEL_QUEUE_TIMEOUT_S must be positive")
WORKER_METRICS_PORT = int(os.getenv("WORKER_METRICS_PORT", "8001"))
RELAY_METRICS_PORT = int(os.getenv("RELAY_METRICS_PORT", "8002"))
