import math
import os
from pathlib import Path

MODERATION_TOPIC = "moderation.requests"
MODERATION_DLQ_TOPIC = "moderation.requests.dlq"
CONSUMER_GROUP = "moderation-worker"
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
LOGS_DIR = Path(__file__).resolve().parent / "logs"

REDIS_URL = os.getenv("REDIS_URL", "redis://127.0.0.1:6379/0")
CACHE_PREFIX = "moderation:v1"

MODEL_DELAY_MIN_S = float(os.getenv("MODEL_DELAY_MIN_S", "0.1"))
MODEL_DELAY_MAX_S = float(os.getenv("MODEL_DELAY_MAX_S", "6"))
MODEL_FAILURE_RATE = float(os.getenv("MODEL_FAILURE_RATE", "0"))
MODEL_TIMEOUT_S = float(os.getenv("MODEL_TIMEOUT_S", "3"))
if not (math.isfinite(MODEL_DELAY_MIN_S) and math.isfinite(MODEL_DELAY_MAX_S)
        and 0 <= MODEL_DELAY_MIN_S <= MODEL_DELAY_MAX_S):
    raise ValueError("Invalid model delay bounds")
if not 0 <= MODEL_FAILURE_RATE <= 1:
    raise ValueError("MODEL_FAILURE_RATE must be between 0 and 1")
if not math.isfinite(MODEL_TIMEOUT_S) or MODEL_TIMEOUT_S <= 0:
    raise ValueError("MODEL_TIMEOUT_S must be positive")
DB_ACQUIRE_TIMEOUT_S = 0.5
DB_CONNECT_TIMEOUT_S = 1.0
WORKER_METRICS_PORT = int(os.getenv("WORKER_METRICS_PORT", "8001"))
RELAY_METRICS_PORT = int(os.getenv("RELAY_METRICS_PORT", "8002"))
