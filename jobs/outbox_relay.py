import asyncio
import logging
import signal

from prometheus_client import start_http_server

from clients.kafka import get_producer
from clients.postgres import Database
from observability.metrics import OUTBOX_OLDEST, OUTBOX_UNPUBLISHED
from observability.tracing import configure_logging, trace_context, trace_headers
from repositories.outbox import OutboxRepository
from settings import RELAY_METRICS_PORT, database_url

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
                with trace_context(row["trace_id"]):
                    try:
                        # asyncpg возвращает JSONB как строку.
                        await producer.send_and_wait(
                            row["topic"], key=row["key"].encode("utf-8"),
                            value=row["payload"].encode("utf-8"), headers=trace_headers(),
                        )
                        await outbox.mark_published(row["id"])
                        logger.info("Event %s sent to %s", row["event_id"], row["topic"])
                    except Exception:
                        logger.exception("Could not publish event %s", row["event_id"])
                        raise
            return len(rows)


async def update_outbox_metrics(database: Database) -> None:
    async with database.get_connection() as conn:
        row = await conn.fetchrow(
            """
            SELECT count(*) AS count,
                COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0)::float8 AS age
            FROM outbox WHERE published_at IS NULL
            """,
        )
    OUTBOX_UNPUBLISHED.set(row["count"])
    OUTBOX_OLDEST.set(row["age"])


async def monitor_outbox(database: Database) -> None:
    # Независимо от отправки в Kafka, в том числе когда брокер недоступен.
    while True:
        try:
            await update_outbox_metrics(database)
        except Exception:
            logger.warning("Could not update outbox metrics", exc_info=True)
            OUTBOX_UNPUBLISHED.set(float("nan"))
            OUTBOX_OLDEST.set(float("nan"))
        await asyncio.sleep(POLL_INTERVAL)


async def main() -> None:
    database = Database(database_url())
    monitor = asyncio.create_task(monitor_outbox(database))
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
        monitor.cancel()
        try:
            await asyncio.gather(monitor, return_exceptions=True)
        finally:
            await database.close()


if __name__ == "__main__":
    if hasattr(signal, "SIGBREAK"):
        signal.signal(signal.SIGBREAK, signal.default_int_handler)
    configure_logging("relay")
    start_http_server(RELAY_METRICS_PORT)
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
