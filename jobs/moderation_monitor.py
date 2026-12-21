import asyncio
import json
import os
from datetime import datetime, timezone
from uuid import uuid4

from clients.postgres import Database
from settings import LOGS_DIR, database_url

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
    record = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "process": "monitor",
        "trace_id": str(uuid4()),
    }
    database = Database(database_url())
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


def try_lock(file) -> bool:
    # Блокировка снимается при закрытии файла, в том числе при выходе по ошибке.
    try:
        if os.name == "nt":
            import msvcrt

            file.seek(0)
            msvcrt.locking(file.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except (BlockingIOError, PermissionError):
        return False
    return True


def main() -> int:
    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    with LOCK_FILE.open("a+b") as lock:
        if not try_lock(lock):
            return 0
        record = asyncio.run(check())
        with LOG_FILE.open("a", encoding="utf-8") as file:
            file.write(json.dumps(record, ensure_ascii=False) + "\n")
    return 0 if record["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
