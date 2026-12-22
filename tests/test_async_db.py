import json
from contextlib import asynccontextmanager
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import pytest
import pytest_asyncio
from prometheus_client import REGISTRY

from jobs import moderation_monitor as monitor
from jobs import moderation_worker as worker
from jobs.outbox_relay import publish_batch
from repositories.outbox import OutboxRepository
from settings import MODERATION_DLQ_TOPIC, MODERATION_TOPIC

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


@pytest_asyncio.fixture
async def moderation_ad(db_connection, create_ad):
    ad = await create_ad()
    item_id = ad["item_id"]
    try:
        yield ad
    finally:
        await db_connection.execute(
            """
            DELETE FROM processed_events WHERE event_id IN (
                SELECT event_id FROM outbox WHERE topic = $1 AND key = $2
            )
            """,
            MODERATION_TOPIC, str(item_id),
        )
        await db_connection.execute(
            "DELETE FROM outbox WHERE topic = $1 AND key = $2", MODERATION_TOPIC, str(item_id),
        )
        await db_connection.execute("DELETE FROM moderation_results WHERE item_id = $1", item_id)


@pytest_asyncio.fixture
async def task(async_client, moderation_ad, db_connection):
    item_id = moderation_ad["item_id"]
    trace = str(uuid4())
    response = await async_client.post("/async_predict", json={"item_id": item_id}, headers={"X-Request-ID": trace})
    assert response.status_code == 202, response.text
    assert response.headers["X-Request-ID"] == trace
    task_id = response.json()["task_id"]
    row = await db_connection.fetchrow(
        "SELECT event_id, payload, topic, key, published_at, trace_id FROM outbox WHERE key = $1 AND topic = $2",
        str(item_id), MODERATION_TOPIC,
    )
    assert row["trace_id"] == trace
    payload = json.loads(row["payload"])
    msg = SimpleNamespace(
        topic=row["topic"], key=row["key"].encode(), value=row["payload"].encode(),
        partition=1, offset=8, headers=[("trace_id", trace.encode())],
    )
    return SimpleNamespace(id=task_id, item_id=item_id, row=row, payload=payload, msg=msg)


async def get_result(client, task_id):
    response = await client.get(f"/moderation_result/{task_id}")
    assert response.status_code == 200
    return response.json()


async def test_task_and_event_created(async_client, db_connection, task):
    row = await db_connection.fetchrow("SELECT * FROM moderation_results WHERE id = $1", task.id)
    assert row["item_id"] == task.item_id
    assert row["status"] == "pending"
    assert row["is_violation"] is None
    assert row["error_message"] is None
    assert row["processed_at"] is None
    assert task.row["published_at"] is None
    assert task.row["topic"] == MODERATION_TOPIC
    assert task.row["key"] == str(task.item_id)
    assert set(task.payload) == {"event_id", "task_id", "item_id", "created_at"}
    assert UUID(task.payload["event_id"]) == task.row["event_id"]
    assert task.payload["task_id"] == task.id
    assert task.payload["item_id"] == task.item_id
    assert datetime.fromisoformat(task.payload["created_at"]) == row["created_at"]
    assert await get_result(async_client, task.id) == {
        "task_id": task.id, "status": "pending", "is_violation": None, "error_message": None,
    }


async def test_task_not_created_for_missing_item(async_client, db_connection, missing_item_id):
    response = await async_client.post("/async_predict", json={"item_id": missing_item_id})
    assert response.status_code == 404
    assert await db_connection.fetchval(
        "SELECT count(*) FROM moderation_results WHERE item_id = $1", missing_item_id,
    ) == 0
    assert await db_connection.fetchval(
        "SELECT count(*) FROM outbox WHERE key = $1 AND topic = $2", str(missing_item_id), MODERATION_TOPIC,
    ) == 0


async def test_task_result_missing(async_client, task, db_connection):
    await db_connection.execute("DELETE FROM moderation_results WHERE id = $1", task.id)
    response = await async_client.get(f"/moderation_result/{task.id}")
    assert response.status_code == 404


async def test_task_rolled_back_when_outbox_fails(async_client, db_connection, moderation_ad, monkeypatch):
    insert = OutboxRepository.insert

    async def broken_insert(self, *args):
        await insert(self, *args)
        # Реальная ошибка SQL после записи обеих строк.
        await self.conn.execute("SELECT 1 / 0")

    monkeypatch.setattr(OutboxRepository, "insert", broken_insert)
    item_id = moderation_ad["item_id"]
    response = await async_client.post("/async_predict", json={"item_id": item_id})
    assert response.status_code == 500
    assert await db_connection.fetchval(
        "SELECT count(*) FROM moderation_results WHERE item_id = $1", item_id,
    ) == 0
    assert await db_connection.fetchval(
        "SELECT count(*) FROM outbox WHERE key = $1 AND topic = $2", str(item_id), MODERATION_TOPIC,
    ) == 0


@pytest_asyncio.fixture
async def isolated_database(db_connection):
    # Relay и монитор работают со всей таблицей. В тесте изолируем их от чужих записей.
    await db_connection.execute("CREATE TEMP TABLE outbox (LIKE public.outbox INCLUDING ALL)")
    await db_connection.execute("CREATE TEMP TABLE moderation_results (LIKE public.moderation_results INCLUDING ALL)")

    @asynccontextmanager
    async def connection():
        yield db_connection

    try:
        yield SimpleNamespace(get_connection=connection)
    finally:
        await db_connection.execute("DROP TABLE pg_temp.outbox, pg_temp.moderation_results")


@pytest_asyncio.fixture
async def relay_events(isolated_database, db_connection):
    repo = OutboxRepository(db_connection)
    ids = [uuid4() for _ in range(3)]
    for i, event_id in enumerate(ids):
        await repo.insert(event_id, MODERATION_TOPIC, str(i + 1), {"event_id": str(event_id)})
    await db_connection.execute("UPDATE outbox SET published_at = now() WHERE event_id = $1", ids[2])
    return ids


async def test_relay_publishes_only_pending(isolated_database, db_connection, relay_events):
    producer = AsyncMock()
    published_before = await db_connection.fetchval(
        "SELECT published_at FROM outbox WHERE event_id = $1", relay_events[2],
    )
    assert await publish_batch(isolated_database, producer) == 2
    assert producer.send_and_wait.await_count == 2
    for call, event_id, key in zip(producer.send_and_wait.await_args_list, relay_events, [b"1", b"2"]):
        assert call.args == (MODERATION_TOPIC,)
        assert call.kwargs["key"] == key
        assert call.kwargs["headers"] == [("trace_id", str(event_id).encode())]
        assert json.loads(call.kwargs["value"]) == {"event_id": str(event_id)}
    assert await db_connection.fetchval("SELECT count(*) FROM outbox WHERE published_at IS NULL") == 0
    assert await db_connection.fetchval(
        "SELECT published_at FROM outbox WHERE event_id = $1", relay_events[2],
    ) == published_before
    assert await publish_batch(isolated_database, producer) == 0
    assert producer.send_and_wait.await_count == 2


async def test_relay_rolls_back_on_broker_error(isolated_database, db_connection, relay_events):
    producer = AsyncMock()
    producer.send_and_wait.side_effect = [None, RuntimeError("broker unavailable")]
    with pytest.raises(RuntimeError, match="broker unavailable"):
        await publish_batch(isolated_database, producer)
    assert await db_connection.fetchval("SELECT count(*) FROM outbox WHERE published_at IS NULL") == 2

    producer.send_and_wait.side_effect = None
    assert await publish_batch(isolated_database, producer) == 2
    assert await db_connection.fetchval("SELECT count(*) FROM outbox WHERE published_at IS NULL") == 0


@pytest.fixture
def worker_dependencies(integration_app, monkeypatch):
    database = integration_app.state.database
    service = integration_app.state.moderation_service
    producer, consumer = AsyncMock(), AsyncMock()
    sleep = AsyncMock()
    monkeypatch.setattr(worker.asyncio, "sleep", sleep)
    return SimpleNamespace(database=database, service=service, producer=producer, consumer=consumer, sleep=sleep)


async def consume(deps, task):
    await worker.consume_message(deps.database, deps.service, deps.producer, deps.consumer, task.msg)


def assert_commit(deps, task, count=1):
    from aiokafka import TopicPartition

    assert deps.consumer.commit.await_count == count
    assert deps.consumer.commit.await_args.args == ({
        TopicPartition(task.msg.topic, task.msg.partition): task.msg.offset + 1,
    },)


async def assert_processed(db_connection, task):
    assert await db_connection.fetchval(
        "SELECT count(*) FROM processed_events WHERE event_id = $1", task.row["event_id"],
    ) == 1
    assert await db_connection.fetchval(
        "SELECT processed_at FROM moderation_results WHERE id = $1", task.id,
    ) is not None


async def test_worker_deduplicates(db_connection, async_client, task, worker_dependencies, monkeypatch, redis_cache):
    deps = worker_dependencies
    predict = Mock(wraps=deps.service.predict)
    monkeypatch.setattr(deps.service, "predict", predict)
    assert (await get_result(async_client, task.id))["status"] == "pending"
    assert (await redis_cache.get(f"task:{task.id}"))["status"] == "pending"

    await consume(deps, task)
    assert await redis_cache.get(f"task:{task.id}") is None
    await consume(deps, task)

    predict.assert_called_once()
    deps.producer.send_and_wait.assert_not_awaited()
    assert_commit(deps, task, count=2)
    assert await get_result(async_client, task.id) == {
        "task_id": task.id, "status": "completed", "is_violation": True, "error_message": None,
    }
    await assert_processed(db_connection, task)


async def test_worker_retries_then_completes(db_connection, async_client, task, worker_dependencies, monkeypatch):
    deps = worker_dependencies
    predict = AsyncMock(side_effect=[TimeoutError("model timeout"), OSError("db unavailable"), False])
    monkeypatch.setattr(deps.service, "predict_item", predict)

    before = REGISTRY.get_sample_value("moderation_retries_total")
    await consume(deps, task)

    assert REGISTRY.get_sample_value("moderation_retries_total") - before == 2
    assert predict.await_count == 3
    assert deps.sleep.await_count == 2
    deps.producer.send_and_wait.assert_not_awaited()
    assert_commit(deps, task)
    assert await get_result(async_client, task.id) == {
        "task_id": task.id, "status": "completed", "is_violation": False, "error_message": None,
    }
    await assert_processed(db_connection, task)


async def assert_failed(deps, async_client, db_connection, task, error_type, error, attempts):
    result = await get_result(async_client, task.id)
    assert result == {"task_id": task.id, "status": "failed", "is_violation": None, "error_message": error}
    deps.producer.send_and_wait.assert_awaited_once()
    args, kwargs = deps.producer.send_and_wait.await_args
    assert args == (MODERATION_DLQ_TOPIC,)
    assert kwargs["key"] == task.msg.key
    data = json.loads(kwargs["value"])
    assert data["original"] == json.loads(task.msg.value)
    assert data["error_type"] == error_type
    assert data["error"] == error
    assert data["attempts"] == attempts
    assert datetime.fromisoformat(data["failed_at"]).tzinfo is not None
    assert data["source"] == {"topic": task.msg.topic, "partition": task.msg.partition, "offset": task.msg.offset}
    await assert_processed(db_connection, task)


async def test_worker_deleted_item(db_connection, async_client, task, worker_dependencies, monkeypatch, redis_cache):
    deps = worker_dependencies
    await db_connection.execute("DELETE FROM advertisements WHERE id = $1", task.item_id)
    predict = AsyncMock(wraps=deps.service.predict_item)
    monkeypatch.setattr(deps.service, "predict_item", predict)
    assert (await get_result(async_client, task.id))["status"] == "pending"

    await consume(deps, task)
    assert await redis_cache.get(f"task:{task.id}") is None
    await consume(deps, task)

    predict.assert_awaited_once()
    deps.sleep.assert_not_awaited()
    assert_commit(deps, task, count=2)
    await assert_failed(deps, async_client, db_connection, task, "PermanentModerationError", "Item not found", 1)


async def test_worker_exhausted_retries(db_connection, async_client, task, worker_dependencies, monkeypatch):
    deps = worker_dependencies
    predict = AsyncMock(side_effect=worker.TemporaryModerationError("model timeout"))
    monkeypatch.setattr(deps.service, "predict_item", predict)

    retries = REGISTRY.get_sample_value("moderation_retries_total")
    dlq = REGISTRY.get_sample_value("moderation_dlq_total")
    e2e = REGISTRY.get_sample_value("moderation_task_e2e_seconds_count")
    await consume(deps, task)

    assert REGISTRY.get_sample_value("moderation_retries_total") - retries == 2
    assert REGISTRY.get_sample_value("moderation_dlq_total") - dlq == 1
    assert REGISTRY.get_sample_value("moderation_task_e2e_seconds_count") - e2e == 1
    assert predict.await_count == 3
    assert deps.sleep.await_count == 2
    assert_commit(deps, task)
    await assert_failed(deps, async_client, db_connection, task, "TemporaryModerationError", "model timeout", 3)


async def test_worker_does_not_commit_if_dlq_fails(db_connection, async_client, task, worker_dependencies, monkeypatch):
    deps = worker_dependencies
    monkeypatch.setattr(deps.service, "predict_item", AsyncMock(side_effect=worker.PermanentModerationError("deleted")))
    deps.producer.send_and_wait.side_effect = RuntimeError("broker unavailable")

    with pytest.raises(RuntimeError, match="broker unavailable"):
        await consume(deps, task)
    deps.consumer.commit.assert_not_awaited()
    assert (await get_result(async_client, task.id))["status"] == "pending"
    assert await db_connection.fetchval(
        "SELECT count(*) FROM processed_events WHERE event_id = $1", task.row["event_id"],
    ) == 0

    deps.producer.send_and_wait.reset_mock(side_effect=True)
    await consume(deps, task)
    assert_commit(deps, task)
    await assert_failed(deps, async_client, db_connection, task, "PermanentModerationError", "deleted", 1)


@pytest.mark.parametrize("missing_field", ["created_at", "task_id"])
async def test_worker_invalid_event(db_connection, async_client, task, worker_dependencies, monkeypatch, missing_field):
    deps = worker_dependencies
    body = task.payload.copy()
    del body[missing_field]
    task.msg.value = json.dumps(body).encode()
    predict = AsyncMock()
    monkeypatch.setattr(deps.service, "predict_item", predict)

    await consume(deps, task)

    predict.assert_not_awaited()
    deps.sleep.assert_not_awaited()
    assert_commit(deps, task)
    result = await get_result(async_client, task.id)
    assert result["status"] == "failed"
    assert "Invalid moderation event" in result["error_message"]
    await assert_failed(deps, async_client, db_connection, task, "PermanentModerationError", result["error_message"], 1)


@pytest_asyncio.fixture
async def dlq_marker(task, db_connection):
    task.msg.offset = task.id
    marker = worker.dlq_message_id(task.msg)
    try:
        yield marker
    finally:
        await db_connection.execute("DELETE FROM processed_events WHERE event_id = $1", marker)


async def test_invalid_message_rollback_and_redelivery(db_connection, task, worker_dependencies, dlq_marker):
    deps = worker_dependencies
    task.msg.value = b"not json"
    saved = "SELECT EXISTS (SELECT 1 FROM processed_events WHERE event_id = $1)"
    deps.producer.send_and_wait.side_effect = RuntimeError("DLQ unavailable")
    with pytest.raises(RuntimeError, match="DLQ unavailable"):
        await consume(deps, task)
    deps.consumer.commit.assert_not_awaited()
    assert not await db_connection.fetchval(saved, dlq_marker)

    deps.producer.send_and_wait.reset_mock(side_effect=True)
    deps.consumer.commit.side_effect = RuntimeError("commit failed")
    with pytest.raises(RuntimeError, match="commit failed"):
        await consume(deps, task)
    assert await db_connection.fetchval(saved, dlq_marker)
    deps.consumer = AsyncMock()
    await consume(deps, task)
    deps.producer.send_and_wait.assert_awaited_once()
    assert_commit(deps, task)


@pytest.mark.parametrize("case", ["missing_id", "unknown_id", "other_task", "other_item"])
async def test_unrelated_message_leaves_task_pending(
    db_connection, async_client, task, worker_dependencies, monkeypatch, case, dlq_marker,
):
    deps = worker_dependencies
    predict = AsyncMock(return_value=False)
    monkeypatch.setattr(deps.service, "predict_item", predict)
    body = task.payload.copy()
    if case == "missing_id":
        del body["event_id"]
    elif case == "unknown_id":
        body["event_id"] = str(uuid4())
    elif case == "other_task":
        # Другая настоящая задача того же объявления.
        response = await async_client.post("/async_predict", json={"item_id": task.item_id})
        body["task_id"] = response.json()["task_id"]
    else:
        body["item_id"] += 1

    original = task.msg.value
    task.msg.value = json.dumps(body).encode()
    await consume(deps, task)
    assert await db_connection.fetchval(
        "SELECT EXISTS (SELECT 1 FROM processed_events WHERE event_id = $1)", dlq_marker,
    )
    await consume(deps, task)
    assert_commit(deps, task, count=2)
    predict.assert_not_awaited()
    deps.producer.send_and_wait.assert_awaited_once()
    assert deps.producer.send_and_wait.await_args.args == (MODERATION_DLQ_TOPIC,)
    assert (await get_result(async_client, task.id))["status"] == "pending"
    if case == "other_task":
        assert (await get_result(async_client, body["task_id"]))["status"] == "pending"
    assert not await db_connection.fetchval(
        "SELECT EXISTS (SELECT 1 FROM processed_events WHERE event_id = $1)", task.row["event_id"],
    )

    task.msg.value = original
    task.msg.offset += 1
    await consume(deps, task)
    assert_commit(deps, task, count=3)
    predict.assert_awaited_once_with(task.item_id)
    assert (await get_result(async_client, task.id))["status"] == "completed"
    await assert_processed(db_connection, task)


@pytest.mark.parametrize("field", ["task_id", "item_id"])
@pytest.mark.parametrize("status", ["completed", "failed"])
@pytest.mark.parametrize("cleaned", [False, True])
async def test_conflict_after_processing(
    db_connection, async_client, task, worker_dependencies, monkeypatch, field, status, cleaned,
):
    deps = worker_dependencies
    predict = AsyncMock(return_value=True)
    if status == "failed":
        predict.side_effect = worker.PermanentModerationError("model error")
    monkeypatch.setattr(deps.service, "predict_item", predict)
    await consume(deps, task)
    saved = await get_result(async_client, task.id)
    assert saved["status"] == status
    deps.producer.send_and_wait.reset_mock()
    event_id = task.row["event_id"]
    other = await async_client.post("/async_predict", json={"item_id": task.item_id})
    assert other.status_code == 202
    other_id = other.json()["task_id"]
    body = task.payload | {field: other_id if field == "task_id" else task.item_id + 1}
    marker = None
    try:
        if cleaned:
            await db_connection.execute("DELETE FROM outbox WHERE event_id = $1", event_id)
        await consume(deps, task)
        deps.producer.send_and_wait.assert_not_awaited()
        task.msg.offset = task.id + 10
        marker = worker.dlq_message_id(task.msg)
        task.msg.value = json.dumps(body).encode()
        await consume(deps, task)
        await consume(deps, task)
        deps.producer.send_and_wait.assert_awaited_once()
        assert deps.producer.send_and_wait.await_args.args == (MODERATION_DLQ_TOPIC,)
        assert json.loads(deps.producer.send_and_wait.await_args.kwargs["value"])["original"] == body
        assert_commit(deps, task, count=4)
        predict.assert_awaited_once_with(task.item_id)
        row = await db_connection.fetchrow(
            "SELECT task_id, item_id FROM processed_events WHERE event_id = $1", event_id,
        )
        assert tuple(row) == (task.id, task.item_id)
        assert await db_connection.fetchval(
            "SELECT count(*) FROM processed_events WHERE event_id = $1", marker,
        ) == 1
        assert await get_result(async_client, task.id) == saved
        assert (await get_result(async_client, other_id))["status"] == "pending"
    finally:
        await db_connection.execute("DELETE FROM processed_events WHERE event_id IN ($1, $2)", event_id, marker)


async def test_monitor_metrics(isolated_database, db_connection):
    empty = await monitor.collect_metrics(isolated_database)
    assert empty == {
        "pending_count": 0, "oldest_pending_age_seconds": 0.0, "failed_last_hour": 0,
        "outbox_unpublished_count": 0, "oldest_outbox_age_seconds": 0.0, "alert": False,
    }
    await db_connection.execute(
        """
        INSERT INTO moderation_results (item_id, status, created_at, processed_at)
        VALUES (1, 'pending', now() - interval '11 minutes', NULL),
               (2, 'pending', now() - interval '1 minute', NULL),
               (3, 'failed', now() - interval '20 minutes', now() - interval '5 minutes'),
               (4, 'failed', now() - interval '2 hours', now() - interval '2 hours')
        """,
    )
    await db_connection.execute(
        """
        INSERT INTO outbox (event_id, topic, key, payload, trace_id, created_at, published_at)
        VALUES ($1, $3, '1', '{}', $1::uuid::text, now() - interval '3 minutes', NULL),
               ($2, $3, '2', '{}', $2::uuid::text, now() - interval '1 hour', now())
        """,
        uuid4(), uuid4(), MODERATION_TOPIC,
    )
    result = await monitor.collect_metrics(isolated_database)
    assert result["pending_count"] == 2
    assert result["oldest_pending_age_seconds"] >= 660
    assert result["failed_last_hour"] == 1
    assert result["outbox_unpublished_count"] == 1
    assert 180 <= result["oldest_outbox_age_seconds"] < 300
    assert result["alert"] is True


@pytest.mark.parametrize("final_status", ["completed", "failed"])
async def test_worker_commits_when_cache_delete_fails(
    db_connection, async_client, task, worker_dependencies, redis_cache, monkeypatch, final_status,
):
    from storages.predictions import PredictionCache

    deps = worker_dependencies
    assert (await get_result(async_client, task.id))["status"] == "pending"
    if final_status == "failed":
        monkeypatch.setattr(deps.service, "predict_item", AsyncMock(side_effect=worker.PermanentModerationError("bad")))
    # Воркер и API используют разные экземпляры кэша с общим префиксом.
    raw = AsyncMock()
    raw.delete.side_effect = ConnectionError("redis offline")
    worker_cache = PredictionCache(prefix=redis_cache.prefix, client=raw)
    monkeypatch.setattr(deps.service, "cache", worker_cache)
    await consume(deps, task)
    assert_commit(deps, task)
    await assert_processed(db_connection, task)
    assert deps.producer.send_and_wait.await_count == int(final_status == "failed")
    key = f"task:{task.id}"
    stale = await redis_cache._get_client().get(redis_cache.key(key))
    assert json.loads(stale)["status"] == "pending"
    assert await db_connection.fetchval(
        "SELECT keys FROM cache_invalidations WHERE prefix = $1", redis_cache.prefix,
    ) == [key]
    assert (await get_result(async_client, task.id))["status"] == final_status
    assert (await redis_cache.get(key))["status"] == final_status
    assert not await db_connection.fetchval(
        "SELECT count(*) FROM cache_invalidations WHERE prefix = $1", redis_cache.prefix,
    )


async def test_trace_through_real_outbox_and_worker(
    async_client, db_connection, task, worker_dependencies, monkeypatch,
):
    from observability.tracing import trace_id

    deps = worker_dependencies
    # Изолируем выборку relay, но событие и результат задачи настоящие.
    await db_connection.execute("CREATE TEMP TABLE outbox (LIKE public.outbox INCLUDING ALL)")
    try:
        await db_connection.execute(
            "INSERT INTO pg_temp.outbox SELECT * FROM public.outbox WHERE event_id = $1",
            task.row["event_id"],
        )

        @asynccontextmanager
        async def connection():
            yield db_connection

        relay_db = SimpleNamespace(get_connection=connection)
        assert await publish_batch(relay_db, deps.producer) == 1
        message = deps.producer.send_and_wait.await_args.kwargs
        assert message["headers"] == [("trace_id", task.row["trace_id"].encode())]
        assert message["value"] == task.msg.value
        task.msg.headers = message["headers"]
        original = deps.service.predict_item

        async def predict(item_id):
            assert trace_id.get() == task.row["trace_id"]
            return await original(item_id)

        monkeypatch.setattr(deps.service, "predict_item", predict)
        await consume(deps, task)
        assert_commit(deps, task)
        assert trace_id.get() is None
        assert (await get_result(async_client, task.id))["status"] == "completed"
    finally:
        await db_connection.execute("DROP TABLE pg_temp.outbox")
