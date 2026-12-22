import asyncio
import io
import json
import logging
import sys
from collections import namedtuple
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from httpx import ASGITransport, AsyncClient
from prometheus_client import REGISTRY

from domain import PredictionData
from jobs import moderation_worker as worker
from jobs.outbox_relay import publish_batch
from main import create_app
from observability.tracing import JsonFormatter, message_trace_id, trace_context, trace_id
from repositories.moderation import ModerationRepository
from repositories.outbox import OutboxRepository
from scripts.bulkhead_test import recovery_time
from services import moderation
from services.moderation import ModerationService, ModelError, ModelTimeoutError
from settings import MODERATION_TOPIC


@pytest.mark.asyncio
async def test_bulkhead_shared_by_sync_routes(monkeypatch, mock_cache, valid_ad):
    monkeypatch.setattr(moderation, "MODEL_MAX_CONCURRENCY", 1)
    monkeypatch.setattr(moderation, "MODEL_QUEUE_TIMEOUT_S", 0.01)
    entered, release = asyncio.Event(), asyncio.Event()
    conn = AsyncMock()
    conn.fetchrow.return_value = valid_ad
    active_db = 0

    @asynccontextmanager
    async def connection():
        nonlocal active_db
        active_db += 1
        try:
            yield conn
        finally:
            active_db -= 1

    @asynccontextmanager
    async def transaction():
        yield

    conn.transaction = Mock(side_effect=transaction)

    async def model_sleep(delay):
        assert active_db == 0
        entered.set()
        await release.wait()

    monkeypatch.setattr(moderation, "model_sleep", model_sleep)
    before = REGISTRY.get_sample_value("model_rejected_total")
    active = REGISTRY.get_sample_value("model_in_flight")
    app = create_app(cache=mock_cache)
    async with app.router.lifespan_context(app):
        service = app.state.moderation_service
        service._connection_factory = connection
        service.predictions.connection_factory = connection
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://testserver") as client:
            first = asyncio.create_task(client.post("/predict", json=valid_ad))
            try:
                await asyncio.wait_for(entered.wait(), 1)
                assert REGISTRY.get_sample_value("model_in_flight") == active + 1
                response = await client.get("/simple_predict", params={"item_id": valid_ad["item_id"]})
                assert response.status_code == 503
                assert response.headers["Retry-After"] == "1"
                assert REGISTRY.get_sample_value("model_rejected_total") - before == 1
                assert REGISTRY.get_sample_value("model_in_flight") == active + 1
                assert active_db == 0
                # Cache hit не занимает слот модели.
                mock_cache.get.return_value = False
                response = await client.get("/simple_predict", params={"item_id": valid_ad["item_id"]})
                assert response.status_code == 200 and response.json() is False
                assert REGISTRY.get_sample_value("model_rejected_total") - before == 1
            finally:
                release.set()
                assert (await first).status_code == 200
            mock_cache.get.return_value = None
            assert (await client.get("/simple_predict", params={"item_id": valid_ad["item_id"]})).status_code == 200
    assert REGISTRY.get_sample_value("model_in_flight") == active


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["error", "timeout", "cancel"])
async def test_slot_released_after_failure(monkeypatch, mock_cache, valid_ad, failure):
    monkeypatch.setattr(moderation, "MODEL_MAX_CONCURRENCY", 1)
    monkeypatch.setattr(moderation, "MODEL_QUEUE_TIMEOUT_S", 0.01)
    service = ModerationService(ModerationRepository(), Mock(), mock_cache)
    ad = PredictionData(**valid_ad)
    active = REGISTRY.get_sample_value("model_in_flight")
    if failure == "error":
        monkeypatch.setattr(moderation, "MODEL_FAILURE_RATE", 1)
        with pytest.raises(ModelError):
            await service.predict_with_delay(ad)
    elif failure == "timeout":
        monkeypatch.setattr(moderation, "MODEL_TIMEOUT_S", 0.01)
        monkeypatch.setattr(moderation, "model_sleep", asyncio.sleep)
        with pytest.raises(ModelTimeoutError):
            await service.predict_with_delay(ad)
    else:
        entered = asyncio.Event()

        async def blocked(delay):
            entered.set()
            await asyncio.Event().wait()

        monkeypatch.setattr(moderation, "model_sleep", blocked)
        task = asyncio.create_task(service.predict_with_delay(ad))
        await asyncio.wait_for(entered.wait(), 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert REGISTRY.get_sample_value("model_in_flight") == active
    monkeypatch.setattr(moderation, "MODEL_FAILURE_RATE", 0)
    monkeypatch.setattr(moderation, "model_sleep", AsyncMock())
    assert await service.predict_with_delay(ad) is False
    assert REGISTRY.get_sample_value("model_in_flight") == active


@pytest.mark.asyncio
async def test_waiter_gets_slot_and_worker_is_not_limited(monkeypatch, mock_cache, valid_ad):
    monkeypatch.setattr(moderation, "MODEL_MAX_CONCURRENCY", 1)
    monkeypatch.setattr(moderation, "MODEL_QUEUE_TIMEOUT_S", 1)
    conn = AsyncMock()
    conn.fetchrow.return_value = valid_ad

    @asynccontextmanager
    async def connection():
        yield conn

    service = ModerationService(ModerationRepository(), connection, mock_cache)
    ad = PredictionData(**valid_ad)
    await service._model_slots.acquire()
    waiter = asyncio.create_task(service.predict_with_delay(ad))
    await asyncio.sleep(0)
    assert not waiter.done()
    try:
        assert await asyncio.wait_for(service.predict_item(ad.item_id), 0.5) is False
    finally:
        service._model_slots.release()
    assert await waiter is False


@pytest.mark.parametrize("path,expected", [("/", 200), ("/missing", 404), ("/broken", 500), ("/health/live", 200), ("/metrics", 200)])
def test_trace_header_on_all_responses(mock_cache, path, expected):
    app = create_app(cache=mock_cache)

    @app.get("/broken")
    async def broken():
        assert trace_id.get() == "client-123"
        raise RuntimeError("broken")

    with TestClient(app, raise_server_exceptions=False) as client:
        response = client.get(path, headers={"X-Request-ID": "client-123"})
        assert response.status_code == expected
        assert response.headers["X-Request-ID"] == "client-123"
        response = client.get("/metrics")
        assert 'trace_id=' not in response.text
        assert 'client-123' not in response.text
    assert trace_id.get() is None


@pytest.mark.asyncio
async def test_concurrent_traces_are_independent(mock_cache):
    app = create_app(cache=mock_cache)
    entered = asyncio.Event()
    second = asyncio.Event()

    @app.get("/first")
    async def first():
        entered.set()
        await second.wait()
        return trace_id.get()

    @app.get("/second")
    async def other():
        await entered.wait()
        second.set()
        return trace_id.get()

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://testserver") as client:
        a, b = await asyncio.wait_for(asyncio.gather(
            client.get("/first", headers={"X-Request-ID": "first-id"}),
            client.get("/second", headers={"X-Request-ID": "second-id"}),
        ), 1)
        assert a.json() == a.headers["X-Request-ID"] == "first-id"
        assert b.json() == b.headers["X-Request-ID"] == "second-id"
        generated = await client.get("/")
        UUID(generated.headers["X-Request-ID"])
        invalid = await client.get("/", headers={"X-Request-ID": "x" * 129})
        UUID(invalid.headers["X-Request-ID"])
    assert trace_id.get() is None


def test_json_log_format():
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(JsonFormatter("api"))
    log = logging.Logger("test", logging.INFO)
    log.addHandler(handler)
    with trace_context("trace-123"):
        log.info("first\nsecond")
    log.info("outside request")
    records = [json.loads(line) for line in stream.getvalue().splitlines()]
    assert records[0]["trace_id"] == "trace-123"
    assert records[0]["message"] == "first\nsecond"
    assert records[1]["trace_id"] is None
    assert records[0]["process"] == records[1]["process"] == "api"


@pytest.mark.asyncio
async def test_outbox_relay_and_consumer_trace(monkeypatch):
    conn = AsyncMock()
    event_id = uuid4()
    with trace_context("same-id"):
        await OutboxRepository(conn).insert(event_id, MODERATION_TOPIC, "42", {"task_id": 1})
    assert conn.execute.await_args.args[-1] == "same-id"
    assert trace_id.get() is None
    conn.fetch.return_value = [{"id": 1, "event_id": event_id, "topic": MODERATION_TOPIC,
                                "key": "42", "payload": '{"task_id":1}', "trace_id": "same-id"}]

    @asynccontextmanager
    async def context():
        yield conn

    @asynccontextmanager
    async def transaction():
        yield

    conn.transaction = Mock(side_effect=transaction)
    database = SimpleNamespace(get_connection=context)
    producer = AsyncMock()

    async def send(*args, **kwargs):
        assert trace_id.get() == "same-id"

    producer.send_and_wait.side_effect = send
    assert await publish_batch(database, producer) == 1
    headers = producer.send_and_wait.await_args.kwargs["headers"]
    assert headers == [("trace_id", b"same-id")]
    assert trace_id.get() is None

    partition = namedtuple("TopicPartition", "topic partition")
    monkeypatch.setitem(sys.modules, "aiokafka", SimpleNamespace(TopicPartition=partition))
    msg = SimpleNamespace(headers=headers, topic=MODERATION_TOPIC, partition=1, offset=4)
    consumer = AsyncMock()

    async def process(*args):
        assert trace_id.get() == "same-id"

    async def commit(offsets):
        assert trace_id.get() == "same-id"
        assert offsets == {partition(MODERATION_TOPIC, 1): 5}

    monkeypatch.setattr(worker, "process_message", AsyncMock(side_effect=process))
    consumer.commit.side_effect = commit
    await worker.consume_message(database, None, producer, consumer, msg)
    assert trace_id.get() is None
    # Даже при ошибке контекст не переносится в следующее сообщение.
    worker.process_message.side_effect = RuntimeError("broken")
    with pytest.raises(RuntimeError):
        await worker.consume_message(database, None, producer, consumer, msg)
    assert trace_id.get() is None
    assert consumer.commit.await_count == 1


def test_old_kafka_messages_have_stable_fallback():
    msg = SimpleNamespace(topic=MODERATION_TOPIC, partition=0, offset=1, headers=[])
    fallback = message_trace_id(msg)
    UUID(fallback)
    assert fallback == message_trace_id(msg)
    msg.headers = [("trace_id", b"\xff")]
    assert message_trace_id(msg) == fallback
    msg.offset = 2
    assert message_trace_id(msg) != fallback


def test_recovery_requires_sustained_slo():
    windows = [{"requests": 300, "success_ratio": 1, "fast_ratio": 1, "to_s": i * 10} for i in range(1, 7)]
    data = {"dropped": 0, "recovery_rate": 30, "recovery_seconds": 60, "recovery_windows": windows}
    assert recovery_time(data) == 10
    windows[2]["fast_ratio"] = .95
    assert recovery_time(data) == 40
    windows[-1]["requests"] = 200
    assert recovery_time(data) is None
    windows[-1]["requests"] = 300
    data["dropped"] = 1
    assert recovery_time(data) is None


@pytest.mark.asyncio
async def test_disabled_bulkhead_does_not_limit_model(monkeypatch, mock_cache, valid_ad):
    monkeypatch.setattr(moderation, "MODEL_MAX_CONCURRENCY", 0)
    service = ModerationService(ModerationRepository(), Mock(), mock_cache)
    release = asyncio.Event()
    both_started = asyncio.Event()
    started = 0

    async def blocked(delay):
        nonlocal started
        started += 1
        if started == 2:
            both_started.set()
        await release.wait()

    monkeypatch.setattr(moderation, "model_sleep", blocked)
    ad = PredictionData(**valid_ad)
    tasks = [asyncio.create_task(service.predict_with_delay(ad)) for _ in range(2)]
    try:
        await asyncio.wait_for(both_started.wait(), 1)
    finally:
        release.set()
        assert await asyncio.gather(*tasks) == [False, False]


def test_trace_log_lookup_uses_exact_id(tmp_path, monkeypatch):
    from scripts import trace_demo

    monkeypatch.setattr(trace_demo, "ROOT", tmp_path)
    path = tmp_path / "logs" / "api.jsonl"
    path.parent.mkdir()
    records = [
        {"trace_id": "same-id-extra", "message": "other"},
        {"trace_id": None, "message": "same-id"},
        {"trace_id": "same-id", "message": "created"},
    ]
    path.write_text("\n".join(json.dumps(r) for r in records) + '\n{"trace_id":"same-id"', encoding="utf-8")
    assert [json.loads(line) for line in trace_demo.find_logs("api", "same-id")] == [records[-1]]


@pytest.mark.asyncio
async def test_trace_propagates_to_dlq(monkeypatch, fake_database):
    database, _ = fake_database
    partition = namedtuple("TopicPartition", "topic partition")
    monkeypatch.setitem(sys.modules, "aiokafka", SimpleNamespace(TopicPartition=partition))
    msg = SimpleNamespace(topic=MODERATION_TOPIC, partition=1, offset=4, key=b"42",
                          value=b"not json", headers=[("trace_id", b"failed-trace")])
    producer, consumer = AsyncMock(), AsyncMock()
    await worker.consume_message(database, None, producer, consumer, msg)
    assert producer.send_and_wait.await_args.kwargs["headers"] == [("trace_id", b"failed-trace")]
    consumer.commit.assert_awaited_once_with({partition(MODERATION_TOPIC, 1): 5})
    assert trace_id.get() is None


def test_bulkhead_report_preserves_main_results(tmp_path, monkeypatch):
    from scripts import bulkhead_test

    monkeypatch.setattr(bulkhead_test, "ROOT", tmp_path)
    monkeypatch.setattr(bulkhead_test, "RESULTS", tmp_path)
    readme = tmp_path / "README.md"
    readme.write_text("Main results\n<!-- hw6-bulkhead-results:start -->\nold\n<!-- hw6-bulkhead-results:end -->\nTrace evidence\n", encoding="utf-8")
    for name, limit in (("unlimited", 0), ("limited", 8)):
        data = {
            "limit": limit, "rate": 400, "overload_seconds": 90,
            "recovery_rate": 30, "recovery_seconds": 60,
            "pre_allocated_vus": 600, "max_vus": 1200, "dropped": 0,
            "overload": {"rps": 400, "requests": 36000, "success_ratio": .95, "success_p99_ms": 600, "rejected": 10 if limit else 0},
            "recovery": {"rps": 30, "requests": 1800, "success_ratio": 1, "success_p99_ms": 20, "rejected": 0},
            "recovery_windows": [{"from_s": i * 10, "to_s": (i + 1) * 10, "requests": 300,
                                  "success_ratio": 1, "fast_ratio": 1} for i in range(6)],
            "model_peak": 8 if limit else 20, "recovery_within_s": 10,
            "model_rejected_total_delta": 10 if limit else 0, "start": "start", "end": "end",
        }
        (tmp_path / f"bonus-{name}.bulkhead.json").write_text(json.dumps(data), encoding="utf-8")
    bulkhead_test.report()
    text = readme.read_text(encoding="utf-8")
    assert text.startswith("Main results\n") and text.endswith("Trace evidence\n")
    assert "| 8 | 400.00 | 600.00 | 5.00% | 10 | 8.00 | до 10 с |" in text


@pytest.mark.asyncio
async def test_uvicorn_error_keeps_request_id_after_context_reset():
    from observability.tracing import TraceMiddleware

    async def broken(scope, receive, send):
        raise RuntimeError("server error")

    scope = dict(type="http", method="GET", path="/broken", headers=[(b"x-request-id", b"error-id")])
    with pytest.raises(RuntimeError) as error:
        await TraceMiddleware(broken)(scope, AsyncMock(), AsyncMock())
    assert trace_id.get() is None

    exc_info = (error.type, error.value, error.value.__traceback__)
    record = logging.LogRecord("uvicorn.error", logging.ERROR, __file__, 1, "ASGI error", (), exc_info)
    formatter = JsonFormatter("api")
    assert json.loads(formatter.format(record))["trace_id"] == "error-id"
    record.exc_info = None
    assert json.loads(formatter.format(record))["trace_id"] is None
