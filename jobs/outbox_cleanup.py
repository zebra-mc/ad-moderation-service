import asyncio
import logging
from uuid import uuid4

from clients.postgres import Database
from observability.tracing import configure_logging, trace_context
from settings import database_url

logger = logging.getLogger(__name__)
CLEANUP_LOCK_ID = 412004


async def cleanup(database: Database) -> tuple[int, int] | None:
    async with database.get_connection() as conn:
        locked = await conn.fetchval(
            "SELECT pg_try_advisory_lock($1::bigint)", CLEANUP_LOCK_ID,
        )
        if not locked:
            logger.info("Cleanup already running")
            return None

        try:
            async with conn.transaction():
                outbox = await conn.execute(
                    """
                    DELETE FROM outbox AS o
                    WHERE published_at < now() - interval '24 hours'
                      AND NOT EXISTS (
                          SELECT 1 FROM moderation_results AS m
                          WHERE m.status = 'pending' AND m.id::text = o.payload->>'task_id'
                      )
                    """,
                )
                events = await conn.execute(
                    """
                    DELETE FROM processed_events
                    WHERE processed_at < now() - interval '7 days'
                    """,
                )
            return int(outbox.split()[-1]), int(events.split()[-1])
        finally:
            # Session lock нужно освободить на том же соединении.
            await conn.fetchval(
                "SELECT pg_advisory_unlock($1::bigint)", CLEANUP_LOCK_ID,
            )


async def main() -> int:
    database = Database(database_url())
    try:
        deleted = await cleanup(database)
        if deleted is not None:
            logger.info("Deleted outbox: %s, processed events: %s", *deleted)
        return 0
    except Exception:
        logger.exception("Cleanup failed")
        return 1
    finally:
        await database.close()


if __name__ == "__main__":
    configure_logging("cleanup")
    with trace_context(str(uuid4())):
        raise SystemExit(asyncio.run(main()))
