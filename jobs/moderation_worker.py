import asyncio
import base64
import json
import logging
import os
import random
import signal
from datetime import datetime, timezone
from uuid import NAMESPACE_URL, UUID, uuid5

from pydantic import ValidationError
from prometheus_client import start_http_server

from clients.kafka import get_consumer, get_producer
from clients.postgres import Database
from observability.metrics import MODERATION_DLQ, MODERATION_E2E, MODERATION_MESSAGES, MODERATION_RETRIES
from observability.tracing import configure_logging, message_trace_id, trace_context, trace_headers
from repositories.moderation import ModerationRepository
from repositories.moderation_tasks import ModerationTaskRepository
from repositories.outbox import OutboxRepository
from schemas.moderation import ModerationEvent
from services.moderation import ItemNotFoundError, ModelError, ModerationService
from settings import MODERATION_DLQ_TOPIC, REDIS_URL, WORKER_METRICS_PORT, database_url
from storages.predictions import CacheUnavailableError, PredictionCache

logger = logging.getLogger(__name__)
MAX_ATTEMPTS = 3
BACKOFF_BASE_S = 0.5
BACKOFF_CAP_S = 10.0
BACKOFF_JITTER_S = 0.5
RECONNECT_INTERVAL = 5
POLL_TIMEOUT_MS = 1000


class TemporaryModerationError(Exception):
    attempts = 1


class PermanentModerationError(Exception):
    attempts = 1


def backoff_delay(attempt: int) -> float:
    return min(BACKOFF_BASE_S * 2 ** attempt, BACKOFF_CAP_S) + random.uniform(
        0, BACKOFF_JITTER_S,
    )


def is_temporary_error(error: Exception) -> bool:
    if isinstance(error, (OSError, TimeoutError, ModelError, TemporaryModerationError)):
        return True
    # Ошибки подключения, перезапуск БД, конфликт транзакций и нехватка ресурсов.
    sqlstate = getattr(error, "sqlstate", None) or ""
    return sqlstate.startswith(("08", "53")) or sqlstate in {
        "57P01", "57P02", "57P03", "57014", "40001", "40P01", "55P03",
    }


def error_text(error: Exception) -> str:
    return str(error) or type(error).__name__


def decode_message(raw: bytes | None):
    if raw is None:
        return None
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        return {"raw_base64": base64.b64encode(raw).decode("ascii")}
    try:
        original = json.loads(text)
        # NaN и Infinity не являются значениями JSON.
        json.dumps(original, allow_nan=False)
        return original
    except (ValueError, RecursionError):
        return text


def parse_event(original) -> ModerationEvent:
    try:
        return ModerationEvent.model_validate(original)
    except ValidationError as error:
        raise PermanentModerationError(f"Invalid moderation event: {error}") from error


def task_is_pending(task, event: ModerationEvent) -> bool:
    if task is None:
        raise PermanentModerationError("Task not found for this event")
    if task["item_id"] != event.item_id:
        raise PermanentModerationError("Item id does not match task")
    return task["status"] == "pending"


def observe_e2e(created_at: datetime) -> None:
    MODERATION_E2E.observe(max(0, (datetime.now(timezone.utc) - created_at).total_seconds()))


def matching_ids(original, expected) -> bool:
    # У старых событий, для которых outbox уже очищен, остался только event_id.
    if expected["task_id"] is None:
        return True
    # Пропущенные поля можно восстановить из outbox. Противоречивые ID не принимаем.
    for field in ("task_id", "item_id"):
        if field in original and (type(original[field]) is not int or original[field] != expected[field]):
            return False
    return True


async def handle_event(database: Database, service: ModerationService, event: ModerationEvent) -> bool:
    try:
        async with database.get_connection() as conn:
            tasks = ModerationTaskRepository(conn)
            processed = await tasks.get_processed(event.event_id)
            if processed is not None:
                if not matching_ids(event.model_dump(), processed):
                    raise PermanentModerationError("IDs do not match the processed event")
                logger.info("Skipping duplicate event %s", event.event_id)
                return False
            task = await tasks.get_state(event.task_id, event.event_id)
            if not task_is_pending(task, event):
                logger.info("Task %s is already finished", event.task_id)
                return False

        # Пока модель отвечает, ни транзакция, ни соединение с БД не заняты.
        result = await service.predict_item(event.item_id)

        async with database.get_connection() as conn:
            async with conn.transaction():
                tasks = ModerationTaskRepository(conn, service.cache)
                if not await tasks.register_event(event.event_id, event.task_id, event.item_id):
                    logger.info("Skipping duplicate event %s", event.event_id)
                    return False
                task = await tasks.get_state(event.task_id, event.event_id, for_update=True)
                if not task_is_pending(task, event):
                    logger.info("Task %s is already finished", event.task_id)
                    return False
                await tasks.complete(event.task_id, result)
        observe_e2e(event.created_at)
        logger.info("Task %s completed", event.task_id)
        return True
    except (TemporaryModerationError, PermanentModerationError, CacheUnavailableError):
        raise
    except ItemNotFoundError:
        raise PermanentModerationError("Item not found") from None
    except Exception as error:
        if is_temporary_error(error):
            raise TemporaryModerationError(error_text(error)) from error
        raise PermanentModerationError(error_text(error)) from error


async def handle_with_retry(database: Database, service: ModerationService, event: ModerationEvent) -> bool:
    for attempt in range(MAX_ATTEMPTS):
        try:
            return await handle_event(database, service, event)
        except PermanentModerationError as error:
            error.attempts = attempt + 1
            raise
        except TemporaryModerationError as error:
            error.attempts = attempt + 1
            if error.attempts == MAX_ATTEMPTS:
                raise
            MODERATION_RETRIES.inc()
            delay = backoff_delay(attempt)
            logger.warning("Task %s: %s, retry in %.2fs", event.task_id, error, delay)
            await asyncio.sleep(delay)


async def send_to_dlq(producer, msg, original, error, attempts: int) -> None:
    record = {
        "original": original,
        "error_type": type(error).__name__,
        "error": error_text(error),
        "attempts": attempts,
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "source": {"topic": msg.topic, "partition": msg.partition, "offset": msg.offset},
    }
    await producer.send_and_wait(
        MODERATION_DLQ_TOPIC, key=msg.key,
        value=json.dumps(record, ensure_ascii=True).encode("utf-8"), headers=trace_headers(),
    )
    MODERATION_DLQ.inc()
    logger.info("Message %s:%s sent to DLQ", msg.partition, msg.offset)


def message_event_id(original) -> UUID | None:
    if not isinstance(original, dict) or not isinstance(original.get("event_id"), str):
        return None
    try:
        return UUID(original["event_id"])
    except ValueError:
        return None


def failed_event(original, event_id: UUID, payload) -> ModerationEvent | None:
    try:
        event = ModerationEvent.model_validate(payload)
    except ValidationError:
        return None
    if event.event_id != event_id or not matching_ids(original, payload):
        return None
    return event


def dlq_message_id(msg) -> UUID:
    # У одной записи Kafka координаты сохраняются при повторной доставке.
    return uuid5(NAMESPACE_URL, f"moderation:dlq:{msg.topic}:{msg.partition}:{msg.offset}")


async def finish_failed(database: Database, producer, msg, original, error, *, cache=None) -> bool:
    event_id = message_event_id(original)
    event = None
    created_at = None
    async with database.get_connection() as conn:
        async with conn.transaction():
            tasks = ModerationTaskRepository(conn, cache)
            if event_id is not None:
                payload = await OutboxRepository(conn).get_payload(event_id)
                if payload is not None:
                    event = failed_event(original, event_id, payload)
                else:
                    processed = await tasks.get_processed(event_id)
                    if processed is not None and matching_ids(original, processed):
                        return False

            # Не помечаем настоящее событие обработанным, если ID противоречат outbox.
            if event is None:
                inserted = await tasks.register_event(dlq_message_id(msg))
            else:
                inserted = await tasks.register_event(event.event_id, event.task_id, event.item_id)
            if not inserted:
                logger.info("Skipping duplicate message %s:%s:%s", msg.topic, msg.partition, msg.offset)
                return False
            if event is not None:
                created_at = await tasks.fail(event.task_id, error_text(error))
            # Если отправка в DLQ не удалась, изменения в БД тоже откатятся.
            await send_to_dlq(producer, msg, original, error, error.attempts)
    if created_at is not None:
        observe_e2e(created_at)
    return True


async def process_message(database: Database, service: ModerationService, producer, msg) -> None:
    original = decode_message(msg.value)
    try:
        event = parse_event(original)
        completed = await handle_with_retry(database, service, event)
        MODERATION_MESSAGES.labels("completed" if completed else "duplicate").inc()
    except (TemporaryModerationError, PermanentModerationError) as error:
        logger.error("Message %s:%s failed: %s", msg.partition, msg.offset, error)
        # Если БД так и не ответит, переподключимся без коммита offset.
        for attempt in range(MAX_ATTEMPTS):
            try:
                failed = await finish_failed(
                    database, producer, msg, original, error,
                    cache=service.cache if service is not None else None,
                )
                MODERATION_MESSAGES.labels("failed" if failed else "duplicate").inc()
                break
            except Exception as finish_error:
                if not is_temporary_error(finish_error) or attempt + 1 == MAX_ATTEMPTS:
                    raise
                logger.warning("Could not finish failed task: %s", finish_error)
                await asyncio.sleep(RECONNECT_INTERVAL)


async def consume_message(database: Database, service: ModerationService, producer, consumer, msg) -> None:
    from aiokafka import TopicPartition

    with trace_context(message_trace_id(msg)):
        try:
            await process_message(database, service, producer, msg)
            # Коммитим только offset обработанной партиции, а не позицию всего consumer.
            await consumer.commit({TopicPartition(msg.topic, msg.partition): msg.offset + 1})
            logger.info("Committed %s:%s offset %s", msg.topic, msg.partition, msg.offset + 1)
        except Exception:
            logger.exception("Could not process or commit message")
            raise


async def consume_until_stopped(database, service, producer, consumer, stop: asyncio.Event) -> None:
    while not stop.is_set():
        batches = await consumer.getmany(timeout_ms=POLL_TIMEOUT_MS, max_records=1)
        # Даем event loop обработать сигнал, даже если сообщение уже было в буфере.
        await asyncio.sleep(0)
        for messages in batches.values():
            for msg in messages:
                if stop.is_set():
                    return
                await consume_message(database, service, producer, consumer, msg)


async def run_worker(database, service, stop: asyncio.Event) -> int:
    while not stop.is_set():
        try:
            async with get_producer() as producer, get_consumer() as consumer:
                logger.info("Moderation worker started")
                await consume_until_stopped(database, service, producer, consumer, stop)
        except Exception:
            if stop.is_set():
                logger.exception("Could not finish shutdown")
                return 1
            # Пересоздаем consumer: неуспешный offset будет прочитан повторно.
            logger.exception("Worker error, reconnecting")
            try:
                await asyncio.wait_for(stop.wait(), timeout=RECONNECT_INTERVAL)
            except TimeoutError:
                pass
    logger.info("Moderation worker stopped")
    return 0


async def main() -> int:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()

    def request_shutdown(signum, frame):
        loop.call_soon_threadsafe(stop.set)

    # signal.signal работает и на Windows при запуске в главном потоке.
    signals = [signal.SIGINT, signal.SIGTERM]
    if hasattr(signal, "SIGBREAK"):
        signals.append(signal.SIGBREAK)
    previous_handlers = {
        sig: signal.signal(sig, request_shutdown)
        for sig in signals
    }
    database = Database(database_url())
    cache = PredictionCache(os.getenv("REDIS_URL", REDIS_URL))
    service = ModerationService(ModerationRepository(), database.get_connection, cache)
    try:
        return await run_worker(database, service, stop)
    finally:
        try:
            try:
                await cache.close()
            finally:
                await database.close()
        finally:
            for sig, handler in previous_handlers.items():
                signal.signal(sig, handler)


if __name__ == "__main__":
    configure_logging("worker")
    start_http_server(WORKER_METRICS_PORT)
    raise SystemExit(asyncio.run(main()))
