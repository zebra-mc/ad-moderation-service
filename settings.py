import os
from pathlib import Path

MODERATION_TOPIC = "moderation.requests"
MODERATION_DLQ_TOPIC = "moderation.requests.dlq"
CONSUMER_GROUP = "moderation-worker"
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
LOGS_DIR = Path(__file__).resolve().parent / "logs"
