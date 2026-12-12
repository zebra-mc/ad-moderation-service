import asyncio
import logging
import os

from database import DEFAULT_DATABASE_URL, Database
from jobs.kafka import get_producer
from repositories.outbox import OutboxRepository

logger = logging.getLogger(__name__)
BATCH_SIZE = 100
POLL_INTERVAL = 1
RECONNECT_INTERVAL = 5


async def publish_batch(database: Database, producer, limit: int = BATCH_SIZE) -> int:
    async with database.get_connection() as conn:
        async with conn.transaction():
            outbox = OutboxRepository(conn)
            rows = await outbox.select_unpublished_for_update(limit)
            for row in rows:
                # asyncpg возвращает JSONB как строку, повторно сериализовать не нужно.
                await producer.send_and_wait(
                    row["topic"], key=row["key"].encode("utf-8"),
                    value=row["payload"].encode("utf-8"),
                )
                await outbox.mark_published(row["id"])
            return len(rows)


async def main() -> None:
    database = Database(os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL))
    try:
        while True:
            try:
                async with get_producer() as producer:
                    logger.info("Relay started")
                    while True:
                        count = await publish_batch(database, producer)
                        if count:
                            logger.info("Published %s events", count)
                        else:
                            await asyncio.sleep(POLL_INTERVAL)
            except Exception:
                logger.exception("Relay error, reconnecting")
                await asyncio.sleep(RECONNECT_INTERVAL)
    finally:
        await database.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
