import asyncio
import signal
import sys
from collections import namedtuple
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from jobs import moderation_worker as worker
from jobs import outbox_cleanup as cleanup
from settings import MODERATION_TOPIC


@pytest.fixture
def cleanup_database():
    conn = AsyncMock()

    @asynccontextmanager
    async def get_connection():
        yield conn

    @asynccontextmanager
    async def transaction():
        yield

    conn.transaction = Mock(side_effect=transaction)
    return SimpleNamespace(get_connection=get_connection), conn


@pytest.mark.asyncio
async def test_cleanup_skips_locked_database(cleanup_database):
    database, conn = cleanup_database
    conn.fetchval.return_value = False

    assert await cleanup.cleanup(database) is None

    conn.fetchval.assert_awaited_once_with(
        "SELECT pg_try_advisory_lock($1::bigint)", cleanup.CLEANUP_LOCK_ID,
    )
    conn.execute.assert_not_awaited()
    conn.transaction.assert_not_called()


@pytest.mark.asyncio
async def test_cleanup_releases_lock_after_error(cleanup_database):
    database, conn = cleanup_database
    conn.fetchval.return_value = True
    conn.execute.side_effect = ["DELETE 3", RuntimeError("delete failed")]

    with pytest.raises(RuntimeError, match="delete failed"):
        await cleanup.cleanup(database)

    conn.transaction.assert_called_once()
    assert conn.fetchval.await_args.args == (
        "SELECT pg_advisory_unlock($1::bigint)", cleanup.CLEANUP_LOCK_ID,
    )


@pytest.mark.asyncio
async def test_cleanup_returns_deleted_counts(cleanup_database):
    database, conn = cleanup_database
    conn.fetchval.return_value = True
    conn.execute.side_effect = ["DELETE 3", "DELETE 2"]

    assert await cleanup.cleanup(database) == (3, 2)
    assert "published_at < now() - interval '24 hours'" in conn.execute.await_args_list[0].args[0]
    assert "processed_at < now() - interval '7 days'" in conn.execute.await_args_list[1].args[0]
    assert conn.fetchval.await_count == 2


@pytest.fixture
def worker_runtime(monkeypatch):
    actions = []
    database = SimpleNamespace(
        close=AsyncMock(side_effect=lambda: actions.append("database closed")),
        get_connection=Mock(),
    )
    producer, consumer = AsyncMock(), AsyncMock()

    @asynccontextmanager
    async def get_producer():
        try:
            yield producer
        finally:
            actions.append("producer closed")

    @asynccontextmanager
    async def get_consumer():
        try:
            yield consumer
        finally:
            actions.append("consumer closed")

    monkeypatch.setattr(worker, "Database", Mock(return_value=database))
    monkeypatch.setattr(worker, "get_producer", get_producer)
    monkeypatch.setattr(worker, "get_consumer", get_consumer)
    return SimpleNamespace(database=database, producer=producer, consumer=consumer, actions=actions)


@pytest.mark.asyncio
@pytest.mark.parametrize("sig", [signal.SIGINT, signal.SIGTERM])
async def test_signal_finishes_current_message(monkeypatch, worker_runtime, sig):
    runtime = worker_runtime
    # Для проверки порядка вызовов Kafka не нужна.
    topic_partition = namedtuple("TopicPartition", "topic partition")
    monkeypatch.setitem(sys.modules, "aiokafka", SimpleNamespace(TopicPartition=topic_partition))
    partition = topic_partition(MODERATION_TOPIC, 0)
    msg = SimpleNamespace(topic=MODERATION_TOPIC, partition=0, offset=4)
    runtime.consumer.getmany.return_value = {partition: [msg]}
    previous_handler = signal.getsignal(sig)

    async def process_message(database, service, producer, current):
        assert current is msg
        assert signal.getsignal(sig) != previous_handler
        signal.raise_signal(sig)
        await asyncio.sleep(0)
        runtime.actions.append("message processed")

    async def commit(offsets):
        assert offsets == {partition: 5}
        runtime.actions.append("offset committed")

    monkeypatch.setattr(worker, "process_message", process_message)
    runtime.consumer.commit.side_effect = commit

    assert await asyncio.wait_for(worker.main(), timeout=3) == 0
    assert signal.getsignal(sig) == previous_handler
    runtime.consumer.getmany.assert_awaited_once_with(timeout_ms=worker.POLL_TIMEOUT_MS, max_records=1)
    runtime.consumer.commit.assert_awaited_once()
    assert runtime.actions == [
        "message processed", "offset committed", "consumer closed", "producer closed", "database closed",
    ]


@pytest.mark.asyncio
async def test_worker_stops_before_processing_next_message(monkeypatch, worker_runtime):
    runtime = worker_runtime
    stop = asyncio.Event()
    consume = AsyncMock()
    monkeypatch.setattr(worker, "consume_message", consume)

    async def poll(**kwargs):
        stop.set()
        return {0: [object()]}

    runtime.consumer.getmany.side_effect = poll

    assert await worker.run_worker(runtime.database, None, stop) == 0
    consume.assert_not_awaited()
    runtime.consumer.commit.assert_not_awaited()
    assert runtime.actions == ["consumer closed", "producer closed"]


@pytest.mark.asyncio
async def test_shutdown_does_not_commit_failed_message(monkeypatch, worker_runtime):
    runtime = worker_runtime
    stop = asyncio.Event()
    topic_partition = namedtuple("TopicPartition", "topic partition")
    monkeypatch.setitem(sys.modules, "aiokafka", SimpleNamespace(TopicPartition=topic_partition))
    runtime.consumer.getmany.return_value = {0: [object()]}

    async def fail(*args):
        stop.set()
        raise RuntimeError("DLQ unavailable")

    monkeypatch.setattr(worker, "process_message", fail)

    assert await worker.run_worker(runtime.database, None, stop) == 1
    runtime.consumer.commit.assert_not_awaited()
    assert runtime.actions == ["consumer closed", "producer closed"]


@pytest.mark.asyncio
async def test_shutdown_interrupts_reconnect_wait(monkeypatch):
    stop = asyncio.Event()

    @asynccontextmanager
    async def unavailable():
        asyncio.get_running_loop().call_soon(stop.set)
        raise OSError("broker unavailable")
        yield

    monkeypatch.setattr(worker, "get_producer", unavailable)
    assert await asyncio.wait_for(worker.run_worker(None, None, stop), timeout=1) == 0
