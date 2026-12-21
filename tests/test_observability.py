import asyncio
from contextlib import asynccontextmanager, nullcontext
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY

from clients.postgres import Database
from jobs import moderation_worker as worker
from jobs.outbox_relay import update_outbox_metrics
from main import create_app
from repositories.moderation import ModerationRepository
from services import moderation
from services.moderation import ModerationService, TaskNotFoundError
from settings import MODERATION_TOPIC
from storages.predictions import PredictionCache


def sample(name, **labels):
    value = REGISTRY.get_sample_value(name, labels)
    return value if value is not None else 0


def test_route_template_and_unmatched(mock_cache):
    app = create_app(cache=mock_cache)
    with TestClient(app) as client:
        service = app.state.moderation_service
        service.moderation_result = AsyncMock(side_effect=TaskNotFoundError)
        labels = dict(method="GET", path="/moderation_result/{task_id}", status="404")
        before = sample("http_requests_total", **labels)
        count_before = sample("http_request_duration_seconds_count", method="GET", path=labels["path"])
        for task_id in (1, 2):
            assert client.get(f"/moderation_result/{task_id}").status_code == 404
        assert sample("http_requests_total", **labels) - before == 2
        assert sample("http_request_duration_seconds_count", method="GET", path=labels["path"]) - count_before == 2
        assert REGISTRY.get_sample_value("http_requests_total", dict(method="GET", path="/moderation_result/1", status="404")) is None
        labels = dict(method="GET", path="unmatched", status="404")
        before = sample("http_requests_total", **labels)
        assert client.get("/not-a-route").status_code == 404
        assert sample("http_requests_total", **labels) - before == 1


@pytest.mark.parametrize("path", ["/docs", "/redoc", "/openapi.json", "/docs/oauth2-redirect"])
def test_docs_have_their_own_route_label(mock_cache, path):
    with TestClient(create_app(cache=mock_cache)) as client:
        labels = dict(method="GET", path=path)
        before = sample("http_requests_total", **labels, status="200")
        duration = sample("http_request_duration_seconds_count", **labels)
        unmatched = sample("http_requests_total", method="GET", path="unmatched", status="200")
        assert client.get(path).status_code == 200
        assert sample("http_requests_total", **labels, status="200") - before == 1
        assert sample("http_request_duration_seconds_count", **labels) - duration == 1
        assert sample("http_requests_total", method="GET", path="unmatched", status="200") == unmatched


def test_failed_handler_is_counted(mock_cache):
    app = create_app(cache=mock_cache)

    @app.get("/test-error")
    async def broken():
        raise RuntimeError("broken")

    labels = dict(method="GET", path="/test-error", status="500")
    before = sample("http_requests_total", **labels)
    active = sample("http_in_flight_requests")
    duration = sample("http_request_duration_seconds_count", method="GET", path="/test-error")
    with TestClient(app, raise_server_exceptions=False) as client:
        assert client.get("/test-error").status_code == 500
    assert sample("http_requests_total", **labels) - before == 1
    assert sample("http_request_duration_seconds_count", method="GET", path="/test-error") - duration == 1
    assert sample("http_in_flight_requests") == active


@pytest.fixture
def fake_connection(valid_ad):
    conn = AsyncMock()
    conn.fetchrow.return_value = valid_ad
    conn.fetchval.return_value = 1
    state = SimpleNamespace(active=0)

    @asynccontextmanager
    async def connection():
        state.active += 1
        try:
            yield conn
        finally:
            state.active -= 1

    @asynccontextmanager
    async def transaction():
        yield

    conn.transaction = Mock(side_effect=transaction)
    return SimpleNamespace(conn=conn, factory=connection, state=state)


def set_connection(app, fake_connection):
    app.state.database.get_connection = fake_connection.factory
    service = app.state.moderation_service
    service._connection_factory = fake_connection.factory
    service.predictions.connection_factory = fake_connection.factory
    return service


@pytest.mark.parametrize("endpoint", ["/predict", "/simple_predict"])
def test_model_timeout_returns_503(monkeypatch, valid_ad, fake_connection, mock_cache, endpoint):
    monkeypatch.setattr(moderation, "MODEL_DELAY_MIN_S", 0.05)
    monkeypatch.setattr(moderation, "MODEL_DELAY_MAX_S", 0.05)
    monkeypatch.setattr(moderation, "MODEL_TIMEOUT_S", 0.001)
    monkeypatch.setattr(moderation, "model_sleep", asyncio.sleep)
    before = sample("model_predictions_total", result="timeout")
    duration = sample("model_prediction_duration_seconds_count")
    active = sample("model_in_flight")
    app = create_app(cache=mock_cache)
    with TestClient(app) as client:
        set_connection(app, fake_connection)
        response = (client.post(endpoint, json=valid_ad) if endpoint == "/predict" else
                    client.get(endpoint, params={"item_id": valid_ad["item_id"]}))
        assert response.status_code == 503
        assert "/async_predict" in response.json()["detail"]
    assert sample("model_predictions_total", result="timeout") - before == 1
    assert sample("model_prediction_duration_seconds_count") - duration == 1
    assert sample("model_in_flight") == active
    assert fake_connection.state.active == 0


def test_model_failure_returns_503(monkeypatch, valid_ad, mock_cache):
    monkeypatch.setattr(moderation, "MODEL_FAILURE_RATE", 1)
    before = sample("model_predictions_total", result="error")
    with TestClient(create_app(cache=mock_cache)) as client:
        assert client.post("/predict", json=valid_ad).status_code == 503
    assert sample("model_predictions_total", result="error") - before == 1


@pytest.mark.parametrize("result,verified,images", [("ok", True, 0), ("violation", False, 0)])
def test_model_success_metrics(valid_ad, mock_cache, result, verified, images):
    before = sample("model_predictions_total", result=result)
    valid_ad.update(is_verified_seller=verified, images_qty=images)
    with TestClient(create_app(cache=mock_cache)) as client:
        assert client.post("/predict", json=valid_ad).status_code == 200
    assert sample("model_predictions_total", result=result) - before == 1


@pytest.mark.parametrize("stage", ["get", "set", "eval", "both"])
def test_redis_degrades_and_recovers(valid_ad, fake_connection, stage):
    raw_client = AsyncMock()
    raw_client.get.return_value = None
    raw_client.set.return_value = True
    if stage == "eval":
        raw_client.eval.side_effect = ConnectionError("redis offline")
    if stage in ("get", "both"):
        raw_client.get.side_effect = ConnectionError("redis offline")
    if stage in ("set", "both"):
        raw_client.set.side_effect = ConnectionError("redis offline")
    cache = PredictionCache(client=raw_client)
    before = sample("cache_requests_total", result="error")
    hit_before = sample("cache_requests_total", result="hit")
    with TestClient(create_app(cache=cache)) as client:
        app = client.app
        service = set_connection(app, fake_connection)
        response = client.get("/simple_predict", params={"item_id": valid_ad["item_id"]})
        assert response.status_code == 200
        assert response.json() is False
        assert sample("cache_requests_total", result="error") - before == 1
        if stage in ("get", "both"):
            raw_client.set.assert_not_awaited()
        raw_client.get.side_effect = None
        raw_client.set.side_effect = None
        raw_client.eval.side_effect = None
        raw_client.get.return_value = "false"
        service.predictions.connection_factory = Mock(side_effect=AssertionError("cache hit must not read DB"))
        assert client.get("/simple_predict", params={"item_id": valid_ad["item_id"]}).json() is False
        assert sample("cache_requests_total", result="hit") - hit_before == 1


def test_redis_library_connection_error(valid_ad, fake_connection):
    redis = pytest.importorskip("redis")
    raw_client = AsyncMock()
    raw_client.get.side_effect = redis.exceptions.ConnectionError("redis offline")
    cache = PredictionCache(client=raw_client)
    before = sample("cache_requests_total", result="error")
    with TestClient(create_app(cache=cache)) as client:
        set_connection(client.app, fake_connection)
        assert client.get("/simple_predict", params={"item_id": valid_ad["item_id"]}).status_code == 200
    assert sample("cache_requests_total", result="error") - before == 1


@pytest.mark.parametrize("db_ok,redis_ok,code,state,unavailable", [
    (True, True, 200, "ok", []),
    (True, False, 200, "degraded", ["redis"]),
    (False, True, 503, "unavailable", ["postgresql"]),
    (False, False, 503, "unavailable", ["postgresql", "redis"]),
])
def test_health_checks(db_ok, redis_ok, code, state, unavailable, fake_connection, mock_cache):
    app = create_app(cache=mock_cache)
    mock_cache.ping.return_value = True
    if not redis_ok:
        mock_cache.ping.side_effect = ConnectionError("redis offline")
    if not db_ok:
        fake_connection.conn.fetchval.side_effect = OSError("db offline")
    with TestClient(app) as client:
        set_connection(app, fake_connection)
        active = sample("http_in_flight_requests")
        labels = [(path, status) for path in ("/health/live", "/health/ready", "/metrics", "unmatched")
                  for status in ("200", "503")]
        before = [sample("http_requests_total", method="GET", path=path, status=status) for path, status in labels]
        assert client.get("/health/live").status_code == 200
        fake_connection.conn.fetchval.assert_not_awaited()
        mock_cache.ping.assert_not_awaited()
        response = client.get("/health/ready")
        assert response.status_code == code
        assert response.json() == {"status": state, "unavailable": unavailable}
        fake_connection.conn.fetchval.assert_awaited_once_with("SELECT 1", timeout=0.5)
        mock_cache.ping.assert_awaited_once()
        metrics = client.get("/metrics")
        assert metrics.status_code == 200
        assert "http_requests_total" in metrics.text
        after = [sample("http_requests_total", method="GET", path=path, status=status) for path, status in labels]
        assert before == after
        assert sample("http_in_flight_requests") == active


@pytest.mark.asyncio
@pytest.mark.parametrize("query_fails", [False, True])
async def test_db_pool_in_use_counts_connection_until_release(monkeypatch, query_fails):
    idle = 1
    during_release = []

    @asynccontextmanager
    async def acquire(timeout):
        nonlocal idle
        idle = 0
        try:
            yield object()
        finally:
            during_release.append(sample("db_pool_in_use"))
            idle = 1

    pool = SimpleNamespace(acquire=acquire, close=AsyncMock(),
                           get_size=lambda: 1, get_idle_size=lambda: idle)
    monkeypatch.setattr("asyncpg.create_pool", AsyncMock(return_value=pool))
    db = Database("test")
    try:
        with pytest.raises(RuntimeError, match="query failed") if query_fails else nullcontext():
            async with db.get_connection():
                assert sample("db_pool_in_use") == 1
                if query_fails:
                    raise RuntimeError("query failed")
        assert during_release == [1]
        assert sample("db_pool_in_use") == 0
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_pool_handoff_does_not_count_one_connection_twice(monkeypatch):
    idle = 1
    db = Database("test")

    @asynccontextmanager
    async def acquire(timeout):
        nonlocal idle
        assert idle == 1
        idle = 0
        yield object()
        idle = 1
        if not readings:
            # Новый запрос получил соединение до выхода из первого контекста.
            async with db.get_connection():
                readings.append(sample("db_pool_in_use"))

    readings = []
    pool = SimpleNamespace(acquire=acquire, close=AsyncMock(),
                           get_size=lambda: 1, get_idle_size=lambda: idle)
    monkeypatch.setattr("asyncpg.create_pool", AsyncMock(return_value=pool))
    try:
        async with db.get_connection():
            assert sample("db_pool_in_use") == 1
        assert readings == [1]
    finally:
        await db.close()
    assert sample("db_pool_in_use") == 0


def test_pool_timeout_returns_503(mock_cache, monkeypatch):
    @asynccontextmanager
    async def acquire(timeout):
        assert timeout == 0.5
        raise TimeoutError("pool exhausted")
        yield

    pool = SimpleNamespace(acquire=acquire, close=AsyncMock())
    monkeypatch.setattr(Database, "_get_pool", AsyncMock(return_value=pool))
    with TestClient(create_app(cache=mock_cache)) as client:
        before = sample("db_pool_in_use")
        assert client.get("/simple_predict?item_id=1").status_code == 503
        assert sample("db_pool_in_use") == before


@pytest.mark.asyncio
async def test_no_connection_during_model(fake_connection, mock_cache, valid_ad, monkeypatch):
    service = ModerationService(ModerationRepository(), fake_connection.factory, mock_cache)
    original = service._run_model

    async def predict(ad):
        assert fake_connection.state.active == 0
        return await original(ad)

    monkeypatch.setattr(service, "_run_model", predict)
    assert await service.simple_predict(valid_ad["item_id"]) is False
    assert await service.predict_item(valid_ad["item_id"]) is False


@pytest.mark.asyncio
async def test_no_connection_during_worker_model(fake_connection, mock_cache, valid_ad):
    fake_connection.conn.fetchval.side_effect = [False, uuid4()]
    fake_connection.conn.fetchrow.return_value = {"item_id": valid_ad["item_id"], "status": "pending"}
    event = worker.parse_event(dict(event_id=str(uuid4()), task_id=1, item_id=valid_ad["item_id"], created_at=datetime.now(timezone.utc).isoformat()))

    async def predict(item_id):
        assert fake_connection.state.active == 0
        return False

    service = SimpleNamespace(cache=mock_cache, predict_item=predict)
    database = SimpleNamespace(get_connection=fake_connection.factory)
    before = sample("moderation_task_e2e_seconds_count")
    assert await worker.handle_event(database, service, event)
    assert sample("moderation_task_e2e_seconds_count") - before == 1


@pytest.mark.asyncio
async def test_changed_ad_not_cached(fake_connection, mock_cache, valid_ad):
    service = ModerationService(ModerationRepository(), fake_connection.factory, mock_cache)
    changed = valid_ad | {"images_qty": 0}
    fake_connection.conn.fetchrow.side_effect = [valid_ad, changed]
    mock_cache.begin_fill.side_effect = ["old", "new"]
    mock_cache.set.side_effect = [False, True]
    assert await service.simple_predict(valid_ad["item_id"]) is True
    assert mock_cache.set.await_count == 2
    mock_cache.set.assert_awaited_with(f"item:{valid_ad['item_id']}", True, token="new")


@pytest.mark.asyncio
async def test_retries_and_dlq_metrics(monkeypatch):
    event = worker.parse_event(dict(event_id=str(uuid4()), task_id=1, item_id=2, created_at=datetime.now(timezone.utc).isoformat()))
    msg = SimpleNamespace(value=event.model_dump_json().encode(), topic=MODERATION_TOPIC, partition=0, offset=0, key=b"2")
    monkeypatch.setattr(worker, "handle_event", AsyncMock(side_effect=worker.TemporaryModerationError("timeout")))
    monkeypatch.setattr(worker.asyncio, "sleep", AsyncMock())
    producer = AsyncMock()
    retries = sample("moderation_retries_total")
    dlq = sample("moderation_dlq_total")
    failed = sample("moderation_messages_total", status="failed")

    async def finish(database, producer, msg, original, error, **kwargs):
        await worker.send_to_dlq(producer, msg, original, error, error.attempts)
        return True

    monkeypatch.setattr(worker, "finish_failed", finish)
    await worker.process_message(None, None, producer, msg)
    assert sample("moderation_retries_total") - retries == 2
    assert sample("moderation_dlq_total") - dlq == 1
    assert sample("moderation_messages_total", status="failed") - failed == 1


@pytest.mark.asyncio
async def test_relay_gauges(fake_connection):
    fake_connection.conn.fetchrow.return_value = {"count": 7, "age": 11.5}
    previous_count = sample("outbox_unpublished")
    previous_age = sample("outbox_oldest_unpublished_age_seconds")
    await update_outbox_metrics(SimpleNamespace(get_connection=fake_connection.factory))
    assert sample("outbox_unpublished") - previous_count == 7 - previous_count
    assert sample("outbox_oldest_unpublished_age_seconds") - previous_age == 11.5 - previous_age


@pytest.mark.asyncio
async def test_worker_model_timeout_is_temporary(fake_connection, mock_cache, valid_ad, monkeypatch):
    fake_connection.conn.fetchval.return_value = False
    fake_connection.conn.fetchrow.side_effect = [
        {"item_id": valid_ad["item_id"], "status": "pending"}, valid_ad,
    ]
    monkeypatch.setattr(moderation, "MODEL_DELAY_MIN_S", 0.05)
    monkeypatch.setattr(moderation, "MODEL_DELAY_MAX_S", 0.05)
    monkeypatch.setattr(moderation, "MODEL_TIMEOUT_S", 0.001)
    monkeypatch.setattr(moderation, "model_sleep", asyncio.sleep)
    service = ModerationService(ModerationRepository(), fake_connection.factory, mock_cache)
    database = SimpleNamespace(get_connection=fake_connection.factory)
    event = worker.parse_event(dict(event_id=str(uuid4()), task_id=1, item_id=valid_ad["item_id"], created_at=datetime.now(timezone.utc).isoformat()))
    before = sample("model_predictions_total", result="timeout")
    with pytest.raises(worker.TemporaryModerationError, match="Model timeout"):
        await worker.handle_event(database, service, event)
    assert sample("model_predictions_total", result="timeout") - before == 1
    assert fake_connection.state.active == 0
    fake_connection.conn.execute.assert_not_awaited()


@pytest.mark.asyncio
async def test_closed_ad_during_model_is_not_cached(fake_connection, mock_cache, valid_ad):
    service = ModerationService(ModerationRepository(), fake_connection.factory, mock_cache)
    fake_connection.conn.fetchrow.side_effect = [valid_ad, None]
    mock_cache.set.return_value = False
    with pytest.raises(moderation.ItemNotFoundError):
        await service.simple_predict(valid_ad["item_id"])
    mock_cache.set.assert_awaited_once()
    assert fake_connection.conn.fetchrow.await_count == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("result,status", [(True, "completed"), (False, "duplicate")])
async def test_worker_message_status_metrics(monkeypatch, result, status):
    event = worker.parse_event(dict(event_id=str(uuid4()), task_id=1, item_id=2, created_at=datetime.now(timezone.utc).isoformat()))
    msg = SimpleNamespace(value=event.model_dump_json().encode(), topic=MODERATION_TOPIC, partition=0, offset=0, key=b"2")
    monkeypatch.setattr(worker, "handle_event", AsyncMock(return_value=result))
    before = sample("moderation_messages_total", status=status)
    await worker.process_message(None, None, AsyncMock(), msg)
    assert sample("moderation_messages_total", status=status) - before == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["item", "task"])
async def test_cache_fill_outside_pool(fake_connection, mock_cache, valid_ad, kind):
    service = ModerationService(ModerationRepository(), fake_connection.factory, mock_cache)
    active = []

    async def begin(key):
        active.append(fake_connection.state.active)
        return "token"

    async def save(key, value, *, token):
        active.append(fake_connection.state.active)
        assert token == "token"

    mock_cache.begin_fill.side_effect = begin
    mock_cache.set.side_effect = save
    if kind == "item":
        assert await service.simple_predict(valid_ad["item_id"]) is False
    else:
        task = {"task_id": 7, "status": "pending", "is_violation": None, "error_message": None}
        fake_connection.conn.fetchrow.return_value = task
        assert await service.moderation_result(7) == task
    assert active == [0, 0]


@pytest.mark.asyncio
async def test_invalidation_error_counted_once(caplog):
    from storages.predictions import CacheUnavailableError

    raw = AsyncMock()
    raw.delete.side_effect = ConnectionError("redis offline")
    cache = PredictionCache(client=raw)
    before = sample("cache_requests_total", result="error")
    with pytest.raises(CacheUnavailableError):
        await cache.delete("item:1", "task:2")
    assert sample("cache_requests_total", result="error") - before == 1
    assert "Redis delete failed" in caplog.text


@pytest.mark.asyncio
async def test_response_counted_before_background_work():
    from observability.metrics import MetricsMiddleware

    path = "/test-background"
    labels = dict(method="GET", path=path)
    active = sample("http_in_flight_requests")
    ok = sample("http_requests_total", **labels, status="200")
    failed = sample("http_requests_total", **labels, status="500")
    duration = sample("http_request_duration_seconds_count", **labels)

    def check_metrics():
        assert sample("http_in_flight_requests") == active
        assert sample("http_requests_total", **labels, status="200") - ok == 1
        assert sample("http_requests_total", **labels, status="500") == failed
        assert sample("http_request_duration_seconds_count", **labels) - duration == 1

    async def handler(scope, receive, send):
        await send({"type": "http.response.start", "status": 200})
        await send({"type": "http.response.body", "body": b"a", "more_body": True})
        assert sample("http_in_flight_requests") == active + 1
        await send({"type": "http.response.body", "body": b"b"})
        check_metrics()
        raise RuntimeError("audit failed")

    scope = dict(type="http", path=path, method="GET", route=SimpleNamespace(path=path))
    with pytest.raises(RuntimeError, match="audit failed"):
        await MetricsMiddleware(handler)(scope, AsyncMock(), AsyncMock())
    check_metrics()
