import asyncio
import json
import os
from datetime import datetime, timezone

from database import DEFAULT_DATABASE_URL, Database
from settings import LOGS_DIR

LOG_FILE = LOGS_DIR / "moderation_monitor.log"
LOCK_FILE = LOGS_DIR / "moderation_monitor.lock"


async def collect_metrics(database: Database) -> dict:
    async with database.get_connection() as conn:
        row = await conn.fetchrow(
            """
            SELECT
                count(*) FILTER (WHERE status = 'pending') AS pending_count,
                COALESCE(EXTRACT(EPOCH FROM now() -
                    (min(created_at) FILTER (WHERE status = 'pending'))), 0)::float8
                    AS oldest_pending_age_seconds,
                count(*) FILTER (WHERE status = 'failed'
                    AND processed_at >= now() - interval '1 hour') AS failed_last_hour
            FROM moderation_results
            """,
        )
        outbox = await conn.fetchrow(
            """
            SELECT count(*) AS outbox_unpublished_count,
                COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0)::float8
                    AS oldest_outbox_age_seconds
            FROM outbox WHERE published_at IS NULL
            """,
        )
    metrics = dict(row) | dict(outbox)
    metrics["alert"] = metrics["oldest_pending_age_seconds"] > 600
    return metrics


async def check() -> dict:
    record = {"timestamp": datetime.now(timezone.utc).isoformat()}
    database = Database(os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL))
    try:
        record.update(await collect_metrics(database), ok=True)
    except Exception as error:
        record.update(ok=False, error=str(error) or type(error).__name__)
    finally:
        try:
            await database.close()
        except Exception as error:
            record.update(ok=False, error=str(error) or type(error).__name__)
    return record


def main() -> int:
    import fcntl

    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    with LOCK_FILE.open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return 0
        record = asyncio.run(check())
        with LOG_FILE.open("a", encoding="utf-8") as file:
            file.write(json.dumps(record, ensure_ascii=False) + "\n")
    return 0 if record["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
