import json
import logging
from datetime import datetime, timezone

from observability.tracing import trace_id
from settings import LOGS_DIR

logger = logging.getLogger(__name__)
LOG_FILE = LOGS_DIR / "predictions.jsonl"


def write_prediction(item_id: int, is_violation: bool, endpoint: str) -> None:
    try:
        LOG_FILE.parent.mkdir(parents=True, exist_ok=True)
        record = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "trace_id": trace_id.get(),
            "item_id": item_id,
            "is_violation": is_violation,
            "endpoint": endpoint,
        }
        with LOG_FILE.open("a", encoding="utf-8") as file:
            file.write(json.dumps(record, ensure_ascii=False) + "\n")
    except Exception:
        logger.exception("Could not write prediction audit log")
