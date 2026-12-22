import json
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest

from jobs import moderation_monitor as monitor
from jobs import moderation_worker as worker
from jobs.outbox_relay import publish_batch
from settings import MODERATION_DLQ_TOPIC, MODERATION_TOPIC


@pytest.fixture
def event():
    return worker.parse_event({
        "event_id": str(uuid4()), "task_id": 1, "item_id": 2,
        "created_at": datetime.now(timezone.utc).isoformat(),
    })


@pytest.mark.parametrize("attempt, expected", [(0, 0.5), (1, 1), (2, 2), (3, 4), (4, 8), (5, 10), (10, 10)])
@pytest.mark.parametrize("jitter", [0, 0.25, 0.5])
def test_backoff_delay(monkeypatch, attempt, expected, jitter):
    uniform = Mock(return_value=jitter)
    monkeypatch.setattr(worker.random, "uniform", uniform)

    delay = worker.backoff_delay(attempt)

    assert delay == expected + jitter
    assert delay <= worker.BACKOFF_CAP_S + worker.BACKOFF_JITTER_S
    uniform.assert_called_once_with(0, worker.BACKOFF_JITTER_S)


def test_backoff_growth(monkeypatch):
    monkeypatch.setattr(worker.random, "uniform", lambda a, b: 0)
    delays = [worker.backoff_delay(i) for i in range(10)]
    assert delays == sorted(delays)
    assert delays[-1] == worker.BACKOFF_CAP_S


@pytest.mark.asyncio
@pytest.mark.parametrize("errors, attempts, succeeds", [
    ([worker.TemporaryModerationError("timeout")] * 2 + [True], 3, True),
    ([worker.PermanentModerationError("deleted")], 1, False),
    ([worker.TemporaryModerationError("timeout")] * 3, 3, False),
    ([worker.TemporaryModerationError("timeout"), worker.PermanentModerationError("deleted")], 2, False),
])
async def test_retry(monkeypatch, event, errors, attempts, succeeds):
    handle = AsyncMock(side_effect=errors)
    sleep = AsyncMock()
    monkeypatch.setattr(worker, "handle_event", handle)
    monkeypatch.setattr(worker.asyncio, "sleep", sleep)

    if succeeds:
        assert await worker.handle_with_retry(None, None, event) is True
    else:
        with pytest.raises(type(errors[-1])) as exc:
            await worker.handle_with_retry(None, None, event)
        assert exc.value.attempts == attempts
    assert handle.await_count == attempts
    assert sleep.await_count == attempts - 1


@pytest.mark.parametrize("raw", [
    b"not json", b"{", b"\xff", None, b"[]", b"{}",
    b'{"task_id":17}', b'{"task_id":17,"event_id":"bad"}',
])
@pytest.mark.asyncio
async def test_invalid_message_goes_to_dlq(monkeypatch, raw, fake_database):
    database, conn = fake_database
    handle = AsyncMock()
    monkeypatch.setattr(worker, "handle_event", handle)
    producer = AsyncMock()
    msg = SimpleNamespace(value=raw, key=b"2", topic=MODERATION_TOPIC, partition=1, offset=4)

    await worker.process_message(database, None, producer, msg)

    assert conn.fetchval.await_count == 1
    assert conn.fetchval.await_args.args[1] == worker.dlq_message_id(msg)
    handle.assert_not_awaited()
    producer.send_and_wait.assert_awaited_once()
    args, kwargs = producer.send_and_wait.await_args
    assert args == (MODERATION_DLQ_TOPIC,)
    assert kwargs["key"] == msg.key
    data = json.loads(kwargs["value"])
    assert data["original"] == worker.decode_message(raw)
    assert data["error_type"] == "PermanentModerationError"
    assert data["attempts"] == 1
    assert data["source"] == {"topic": MODERATION_TOPIC, "partition": 1, "offset": 4}


@pytest.mark.parametrize("error", [OSError("connection refused"), TimeoutError(), SimpleNamespace(sqlstate="08006"), SimpleNamespace(sqlstate="57P01")])
def test_temporary_database_errors(error):
    assert worker.is_temporary_error(error)


def test_permanent_database_error():
    assert not worker.is_temporary_error(SimpleNamespace(sqlstate="23505"))


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["unknown", "wrong_task", "wrong_item"])
async def test_unrelated_event_only_goes_to_dlq(fake_database, event, case):
    database, conn = fake_database
    body = event.model_dump(mode="json")
    del body["created_at"]
    if case == "wrong_task":
        body["task_id"] += 1
    if case == "wrong_item":
        body["item_id"] += 1
    producer, consumer = AsyncMock(), AsyncMock()
    msg = SimpleNamespace(value=json.dumps(body).encode(), key=b"2", topic=MODERATION_TOPIC, partition=0, offset=3)
    marker = worker.dlq_message_id(msg)
    conn.fetchrow.return_value = None
    conn.fetchval.side_effect = [None if case == "unknown" else event.model_dump_json(), marker]

    await worker.consume_message(database, None, producer, consumer, msg)

    assert "FROM outbox" in conn.fetchval.await_args_list[0].args[0]
    assert all("SELECT" in call.args[0] for call in conn.fetchval.await_args_list[:-1])
    assert "INSERT INTO processed_events" in conn.fetchval.await_args.args[0]
    assert conn.fetchval.await_args.args[1] == marker != event.event_id
    conn.execute.assert_not_awaited()
    producer.send_and_wait.assert_awaited_once()
    assert producer.send_and_wait.await_args.args == (MODERATION_DLQ_TOPIC,)
    consumer.commit.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("raw", [b"not json", b'{"task_id":17}', b'{"event_id":"bad"}'])
async def test_dlq_redelivery_after_commit_failure(fake_database, raw):
    database, conn = fake_database
    processed = set()

    async def register(sql, key, task_id, item_id):
        assert "INSERT INTO processed_events" in sql
        assert task_id is None and item_id is None
        if key in processed:
            return None
        processed.add(key)
        return key

    conn.fetchval.side_effect = register
    producer, consumer = AsyncMock(), AsyncMock()
    consumer.commit.side_effect = RuntimeError("commit failed")
    msg = SimpleNamespace(value=raw, key=None, topic=MODERATION_TOPIC, partition=1, offset=4)
    with pytest.raises(RuntimeError, match="commit failed"):
        await worker.consume_message(database, None, producer, consumer, msg)
    producer.send_and_wait.assert_awaited_once()

    # После переподключения получаем ту же запись, затем другие с тем же телом.
    consumer = AsyncMock()
    await worker.consume_message(database, None, producer, consumer, msg)
    producer.send_and_wait.assert_awaited_once()
    consumer.commit.assert_awaited_once()
    for field, value in (("offset", 5), ("partition", 2), ("topic", "other")):
        setattr(msg, field, value)
        await worker.consume_message(database, None, producer, consumer, msg)
    assert producer.send_and_wait.await_count == 4
    assert len(processed) == 4


@pytest.mark.asyncio
async def test_missing_event_id_does_not_commit_when_dlq_is_down(fake_database):
    database, _ = fake_database
    producer, consumer = AsyncMock(), AsyncMock()
    producer.send_and_wait.side_effect = RuntimeError("DLQ unavailable")
    msg = SimpleNamespace(value=b'{"task_id":17}', key=b"2", topic=MODERATION_TOPIC, partition=0, offset=3)
    with pytest.raises(RuntimeError, match="DLQ unavailable"):
        await worker.consume_message(database, None, producer, consumer, msg)
    consumer.commit.assert_not_awaited()


@pytest.mark.asyncio
async def test_failed_task_recovered_from_outbox(fake_database, event):
    database, conn = fake_database
    conn.fetchval.side_effect = [event.model_dump_json(), event.event_id, event.created_at]
    producer = AsyncMock()
    body = event.model_dump(mode="json", exclude={"task_id"})
    msg = SimpleNamespace(value=json.dumps(body).encode(), key=b"2", topic=MODERATION_TOPIC, partition=0, offset=3)

    await worker.process_message(database, None, producer, msg)

    lookup, register, update = conn.fetchval.await_args_list
    assert "FROM outbox" in lookup.args[0] and lookup.args[1] == event.event_id
    assert "INSERT INTO processed_events" in register.args[0]
    assert register.args[1:] == (event.event_id, event.task_id, event.item_id)
    assert "UPDATE moderation_results" in update.args[0] and update.args[1] == event.task_id
    producer.send_and_wait.assert_awaited_once()


@pytest.mark.asyncio
async def test_relay_sends_json_and_marks(fake_database):
    database, conn = fake_database
    conn.fetch.return_value = [{"id": 1, "topic": MODERATION_TOPIC, "key": "2", "payload": '{"task_id":1}', "event_id": uuid4(), "trace_id": "trace-test"}]
    producer = AsyncMock()

    assert await publish_batch(database, producer) == 1

    assert "FOR UPDATE SKIP LOCKED" in conn.fetch.await_args.args[0]
    assert "published_at IS NULL" in conn.fetch.await_args.args[0]
    producer.send_and_wait.assert_awaited_once_with(MODERATION_TOPIC, key=b"2", value=b'{"task_id":1}', headers=[("trace_id", b"trace-test")])
    assert conn.execute.await_args.args[1] == 1
    assert "published_at = now()" in conn.execute.await_args.args[0]


@pytest.mark.asyncio
async def test_relay_does_not_mark_on_send_error(fake_database):
    database, conn = fake_database
    conn.fetch.return_value = [{"id": 1, "topic": MODERATION_TOPIC, "key": "2", "payload": "{}", "event_id": uuid4(), "trace_id": "trace-test"}]
    producer = AsyncMock()
    producer.send_and_wait.side_effect = RuntimeError("broker unavailable")

    with pytest.raises(RuntimeError, match="broker unavailable"):
        await publish_batch(database, producer)
    conn.execute.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("age, alert", [(0, False), (600, False), (601, True)])
async def test_monitor_alert(fake_database, age, alert):
    database, conn = fake_database
    conn.fetchrow.side_effect = [
        {"pending_count": 1, "oldest_pending_age_seconds": age, "failed_last_hour": 2},
        {"outbox_unpublished_count": 3, "oldest_outbox_age_seconds": 10.0},
    ]
    result = await monitor.collect_metrics(database)
    assert result["alert"] is alert
    assert result["failed_last_hour"] == 2
    assert result["outbox_unpublished_count"] == 3


@pytest.fixture
def monitor_paths(tmp_path, monkeypatch):
    monkeypatch.setattr(monitor, "LOGS_DIR", tmp_path)
    monkeypatch.setattr(monitor, "LOG_FILE", tmp_path / "moderation_monitor.log")
    monkeypatch.setattr(monitor, "LOCK_FILE", tmp_path / "monitor.lock")
    return monitor.LOG_FILE


def test_monitor_database_unavailable(monkeypatch, monitor_paths):
    monkeypatch.setattr(monitor, "collect_metrics", AsyncMock(side_effect=OSError("db unavailable")))

    assert monitor.main() == 1
    record = json.loads(monitor_paths.read_text(encoding="utf-8"))
    assert record["ok"] is False
    assert record["error"] == "db unavailable"


def test_monitor_does_not_overlap(monkeypatch, monitor_paths):
    check = AsyncMock(return_value={"ok": True})
    monkeypatch.setattr(monitor, "check", check)

    with monitor.LOCK_FILE.open("a+b") as lock:
        assert monitor.try_lock(lock)
        assert monitor.main() == 0
        check.assert_not_awaited()
        assert not monitor_paths.exists()

    assert monitor.main() == 0
    assert json.loads(monitor_paths.read_text(encoding="utf-8")) == {"ok": True}


@pytest.mark.asyncio
@pytest.mark.parametrize("legacy", [False, True])
async def test_worker_skips_registered_event(fake_database, event, legacy):
    database, conn = fake_database
    conn.fetchrow.return_value = {
        "task_id": None if legacy else event.task_id,
        "item_id": None if legacy else event.item_id,
    }
    service = AsyncMock()

    assert await worker.handle_event(database, service, event) is False

    conn.fetchrow.assert_awaited_once()
    assert "FROM processed_events" in conn.fetchrow.await_args.args[0]
    conn.fetchval.assert_not_awaited()
    service.predict_item.assert_not_awaited()
    conn.execute.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("field", ["task_id", "item_id"])
@pytest.mark.parametrize("cleaned", [False, True])
async def test_conflicting_redelivery(fake_database, event, field, cleaned):
    database, conn = fake_database
    conn.fetchrow.return_value = {"task_id": event.task_id, "item_id": event.item_id}
    body = event.model_dump(mode="json")
    body[field] += 1
    msg = SimpleNamespace(value=json.dumps(body).encode(), key=b"2", topic=MODERATION_TOPIC, partition=1, offset=8)
    marker = worker.dlq_message_id(msg)
    service, producer, consumer = AsyncMock(), AsyncMock(), AsyncMock()
    markers = set()

    async def fetchval(sql, key, *args):
        if "FROM outbox" in sql:
            return None if cleaned else event.model_dump_json()
        assert "INSERT INTO processed_events" in sql and key == marker
        assert args == (None, None)
        if key in markers:
            return None
        markers.add(key)
        return key

    conn.fetchval.side_effect = fetchval
    for _ in range(2):
        await worker.consume_message(database, service, producer, consumer, msg)

    producer.send_and_wait.assert_awaited_once()
    assert producer.send_and_wait.await_args.args == (MODERATION_DLQ_TOPIC,)
    assert json.loads(producer.send_and_wait.await_args.kwargs["value"])["original"] == body
    assert markers == {marker}
    assert consumer.commit.await_count == 2
    service.predict_item.assert_not_awaited()
    conn.execute.assert_not_awaited()


@pytest.mark.asyncio
async def test_worker_saves_prediction(fake_database, event):
    database, conn = fake_database
    conn.fetchval.return_value = event.event_id
    task = {"item_id": event.item_id, "status": "pending"}
    conn.fetchrow.side_effect = [None, task, task]
    service = AsyncMock()
    service.predict_item.return_value = False

    assert await worker.handle_event(database, service, event) is True

    service.predict_item.assert_awaited_once_with(event.item_id)
    assert "ON CONFLICT DO NOTHING RETURNING event_id" in conn.fetchval.await_args.args[0]
    assert conn.fetchval.await_args.args[1:] == (event.event_id, event.task_id, event.item_id)
    assert "status = 'completed'" in conn.execute.await_args.args[0]
    assert conn.execute.await_args.args[1:] == (event.task_id, False)
    service.cache.delete.assert_awaited_once_with(f"task:{event.task_id}")


@pytest.mark.asyncio
async def test_worker_waits_to_save_failed_task(monkeypatch, event):
    error = worker.TemporaryModerationError("db unavailable")
    error.attempts = 3
    retry = AsyncMock(side_effect=error)
    finish = AsyncMock(side_effect=[OSError("db unavailable"), None])
    sleep = AsyncMock()
    monkeypatch.setattr(worker, "handle_with_retry", retry)
    monkeypatch.setattr(worker, "finish_failed", finish)
    monkeypatch.setattr(worker.asyncio, "sleep", sleep)
    msg = SimpleNamespace(value=event.model_dump_json().encode(), partition=1, offset=3)

    await worker.process_message(None, None, None, msg)

    retry.assert_awaited_once()
    assert finish.await_count == 2
    assert finish.await_args.args[-1].attempts == 3
    sleep.assert_awaited_once_with(worker.RECONNECT_INTERVAL)


@pytest.mark.asyncio
async def test_unavailable_db_does_not_block_worker_forever(monkeypatch, event):
    error = worker.TemporaryModerationError("timeout")
    finish = AsyncMock(side_effect=OSError("database unavailable"))
    monkeypatch.setattr(worker, "handle_with_retry", AsyncMock(side_effect=error))
    monkeypatch.setattr(worker, "finish_failed", finish)
    monkeypatch.setattr(worker.asyncio, "sleep", AsyncMock())
    msg = SimpleNamespace(value=event.model_dump_json().encode(), topic=MODERATION_TOPIC, partition=1, offset=3)
    consumer = AsyncMock()

    with pytest.raises(OSError, match="database unavailable"):
        await worker.consume_message(None, None, AsyncMock(), consumer, msg)
    assert finish.await_count == worker.MAX_ATTEMPTS
    consumer.commit.assert_not_awaited()
