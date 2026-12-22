import asyncio
import json
from unittest.mock import AsyncMock, Mock

import pytest
import pytest_asyncio
from prometheus_client import REGISTRY

from jobs import moderation_worker as worker
from repositories.moderation_tasks import ModerationTaskRepository
from repositories.users import UserRepository
from services.moderation import ModelRejectedError
from settings import MODERATION_TOPIC
from storages import predictions

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def test_redis_storage(redis_cache):
    cache = redis_cache
    client = cache._get_client()
    assert await cache.get("item:1") is None
    await cache.set("item:1", False)
    assert await cache.get("item:1") is False
    assert 0 < await client.ttl(cache.key("item:1")) <= predictions.CACHE_TTL

    result = {"task_id": 1, "status": "pending", "is_violation": None, "error_message": None}
    await cache.set("task:1", result)
    assert await cache.get("task:1") == result
    result.update(status="completed", is_violation=True)
    await cache.set("task:1", result)
    assert await cache.get("task:1") == result

    await cache.delete("item:1")
    assert await cache.get("item:1") is None
    assert await cache.get("task:1") == result
    await cache.delete("task:1")
    assert await cache.get("task:1") is None


async def test_redis_ttl_expires(redis_cache, monkeypatch):
    monkeypatch.setattr(predictions, "CACHE_TTL", 1)
    await redis_cache.set("item:1", True)
    assert await redis_cache.get("item:1") is True
    await asyncio.sleep(1.1)
    assert await redis_cache.get("item:1") is None


@pytest.mark.parametrize("expected", [True, False])
async def test_simple_predict_uses_redis(async_client, integration_app, create_ad, redis_cache, monkeypatch, expected):
    ad = await create_ad(images_qty=0 if expected else 1)
    item_id = ad["item_id"]
    service = integration_app.state.moderation_service
    predict = AsyncMock(wraps=service.predict_with_delay)
    monkeypatch.setattr(service, "predict_with_delay", predict)

    response = await async_client.get("/simple_predict", params={"item_id": item_id})
    assert response.status_code == 200
    assert response.json() is expected
    assert await redis_cache.get(f"item:{item_id}") is expected

    # Повторный запрос должен пройти, даже если соединение с БД взять нельзя.
    connection = Mock(side_effect=RuntimeError("unexpected DB request"))
    monkeypatch.setattr(service.predictions, "connection_factory", connection)
    response = await async_client.get("/simple_predict", params={"item_id": item_id})
    assert response.status_code == 200
    assert response.json() is expected
    connection.assert_not_called()
    predict.assert_awaited_once()


async def test_cache_filled_on_first_retry_after_503(
    async_client, integration_app, create_ad, redis_cache, monkeypatch,
):
    item_id = (await create_ad())["item_id"]
    path = f"/simple_predict?item_id={item_id}"
    predict = AsyncMock(side_effect=[ModelRejectedError("busy"), False])
    monkeypatch.setattr(integration_app.state.moderation_service, "predict_with_delay", predict)

    rejected = await async_client.get(path)
    assert rejected.status_code == 503
    assert rejected.headers["Retry-After"] == "1"
    assert not await redis_cache._get_client().exists(redis_cache.key(f"fill:item:{item_id}"))
    assert (await async_client.get(path)).json() is False
    assert await redis_cache.get(f"item:{item_id}") is False
    assert (await async_client.get(path)).json() is False
    assert predict.await_count == 2


async def test_old_request_cannot_release_another_token(redis_cache):
    key = "item:42"
    old = await redis_cache.begin_fill(key)
    await redis_cache.delete(key)
    current = await redis_cache.begin_fill(key)
    assert current and old and current != old
    await redis_cache.release_fill(key, old)
    assert await redis_cache.set(key, False, token=current)
    await redis_cache.release_fill(key, old)
    assert await redis_cache.get(key) is False


@pytest_asyncio.fixture
async def moderation_items(create_ad, db_connection):
    ids = []

    async def create():
        ad = await create_ad()
        ids.append(ad["item_id"])
        return ad["item_id"]

    try:
        yield create
    finally:
        for item_id in ids:
            await db_connection.execute(
                """
                DELETE FROM processed_events WHERE event_id IN (
                    SELECT event_id FROM outbox WHERE topic = $1 AND key = $2
                )
                """, MODERATION_TOPIC, str(item_id),
            )
            await db_connection.execute(
                "DELETE FROM outbox WHERE topic = $1 AND key = $2", MODERATION_TOPIC, str(item_id),
            )
            await db_connection.execute("DELETE FROM moderation_results WHERE item_id = $1", item_id)


async def create_task(client, item_id):
    response = await client.post("/async_predict", json={"item_id": item_id})
    assert response.status_code == 202, response.text
    return response.json()["task_id"]


async def test_task_result_cache_hit(async_client, integration_app, moderation_items, redis_cache, monkeypatch):
    item_id = await moderation_items()
    task_id = await create_task(async_client, item_id)
    path = f"/moderation_result/{task_id}"
    response = await async_client.get(path)
    assert response.status_code == 200
    expected = response.json()
    assert await redis_cache.get(f"task:{task_id}") == expected

    repo = integration_app.state.moderation_service.predictions
    connection = Mock(side_effect=RuntimeError("unexpected DB request"))
    monkeypatch.setattr(repo, "connection_factory", connection)
    response = await async_client.get(path)
    assert response.status_code == 200
    assert response.json() == expected
    connection.assert_not_called()


async def test_close_removes_predictions(async_client, integration_app, db_connection, moderation_items, redis_cache):
    item_id = await moderation_items()
    other_id = await moderation_items()
    params = {"item_id": item_id}
    task_ids = [await create_task(async_client, item_id) for _ in range(3)]
    other_task = await create_task(async_client, other_id)
    tasks = ModerationTaskRepository(db_connection, redis_cache)
    async with db_connection.transaction():
        await tasks.complete(task_ids[0], False)
        await tasks.fail(task_ids[1], "model error")

    for current in (item_id, other_id):
        assert (await async_client.get("/simple_predict", params={"item_id": current})).status_code == 200
        assert await redis_cache.get(f"item:{current}") is True
    for task_id in [*task_ids, other_task]:
        response = await async_client.get(f"/moderation_result/{task_id}")
        assert response.status_code == 200
        assert await redis_cache.get(f"task:{task_id}") == response.json()

    # Сохраняем событие pending-задачи, чтобы проверить запоздавшего воркера.
    payload = await db_connection.fetchval(
        "SELECT payload FROM outbox WHERE topic = $1 AND key = $2 AND payload->>'task_id' = $3",
        MODERATION_TOPIC, str(item_id), str(task_ids[2]),
    )
    event = worker.parse_event(json.loads(payload))

    for _ in range(2):
        response = await async_client.post("/close", params=params)
        assert response.status_code == 200
        assert response.json() == {"item_id": item_id, "is_closed": True}
    assert await db_connection.fetchval("SELECT is_closed FROM advertisements WHERE id = $1", item_id) is True
    assert await db_connection.fetchval("SELECT count(*) FROM moderation_results WHERE item_id = $1", item_id) == 0
    assert await redis_cache.get(f"item:{item_id}") is None
    for task_id in task_ids:
        assert await redis_cache.get(f"task:{task_id}") is None
        assert (await async_client.get(f"/moderation_result/{task_id}")).status_code == 404
    assert (await async_client.get("/simple_predict", params=params)).status_code == 404
    assert (await async_client.post("/async_predict", json=params)).status_code == 404

    state = integration_app.state
    with pytest.raises(worker.PermanentModerationError, match="Task not found"):
        await worker.handle_event(state.database, state.moderation_service, event)
    assert await db_connection.fetchval("SELECT count(*) FROM moderation_results WHERE item_id = $1", item_id) == 0
    assert await redis_cache.get(f"task:{task_ids[2]}") is None

    assert await db_connection.fetchval("SELECT is_closed FROM advertisements WHERE id = $1", other_id) is False
    assert await redis_cache.get(f"item:{other_id}") is True
    assert await redis_cache.get(f"task:{other_task}") is not None
    assert (await async_client.get(f"/moderation_result/{other_task}")).status_code == 200


async def test_close_missing_item_db(async_client, missing_item_id):
    response = await async_client.post("/close", params={"item_id": missing_item_id})
    assert response.status_code == 404


async def test_close_when_redis_delete_fails(async_client, db_connection, moderation_items, redis_cache, monkeypatch):
    item_id = await moderation_items()
    params = {"item_id": item_id}
    task_id = await create_task(async_client, item_id)
    assert (await async_client.get("/simple_predict", params=params)).status_code == 200
    assert (await async_client.get(f"/moderation_result/{task_id}")).status_code == 200
    raw = redis_cache._get_client()
    before = REGISTRY.get_sample_value("cache_requests_total", {"result": "error"})
    with monkeypatch.context() as patch:
        patch.setattr(raw, "delete", AsyncMock(side_effect=ConnectionError("redis offline")))
        response = await async_client.post("/close", params=params)
        assert response.status_code == 200
        assert REGISTRY.get_sample_value("cache_requests_total", {"result": "error"}) - before == 1
        # Redis все еще хранит старые значения, а повторный DEL тоже не работает.
        assert await raw.exists(redis_cache.key(f"item:{item_id}"))
        assert (await async_client.get("/simple_predict", params=params)).status_code == 404

    assert await db_connection.fetchval("SELECT is_closed FROM advertisements WHERE id = $1", item_id)
    assert await db_connection.fetchval("SELECT id FROM moderation_results WHERE id = $1", task_id) is None
    pending = "SELECT keys FROM cache_invalidations WHERE prefix = $1"
    assert await db_connection.fetchval(pending, redis_cache.prefix) == [f"item:{item_id}", f"task:{task_id}"]
    # После перезапуска API уведомление могло быть пропущено.
    await redis_cache.invalidations.close()
    assert (await async_client.get(f"/moderation_result/{task_id}")).status_code == 404
    assert (await async_client.get("/simple_predict", params=params)).status_code == 404
    assert await db_connection.fetchval(pending, redis_cache.prefix) is None
    assert not await raw.exists(redis_cache.key(f"item:{item_id}"), redis_cache.key(f"task:{task_id}"))


async def test_seller_change_when_delete_fails(async_client, db_connection, create_ad, redis_cache, monkeypatch):
    ad = await create_ad()
    params = {"item_id": ad["item_id"]}
    assert (await async_client.get("/simple_predict", params=params)).json() is True
    with monkeypatch.context() as patch:
        patch.setattr(redis_cache._get_client(), "delete", AsyncMock(side_effect=ConnectionError()))
        assert await UserRepository(db_connection).set_verified(ad["seller_id"], True, redis_cache)
    assert (await async_client.get("/simple_predict", params=params)).json() is False
    assert await redis_cache.get(f"item:{ad['item_id']}") is False


async def test_deferred_invalidation_rolled_back_with_data(db_connection, redis_cache, monkeypatch):
    from storages.predictions import invalidate

    monkeypatch.setattr(redis_cache._get_client(), "delete", AsyncMock(side_effect=ConnectionError()))
    with pytest.raises(RuntimeError, match="abort"):
        async with db_connection.transaction():
            await invalidate(db_connection, redis_cache, "item:1")
            raise RuntimeError("abort")
    assert not await db_connection.fetchval(
        "SELECT count(*) FROM cache_invalidations WHERE prefix = $1", redis_cache.prefix,
    )


async def test_close_between_select_and_cache_write(async_client, create_ad, redis_cache, monkeypatch):
    item_id = (await create_ad())["item_id"]
    params = {"item_id": item_id}
    save = redis_cache.set

    async def close_then_save(key, value, *, token):
        response = await asyncio.wait_for(async_client.post("/close", params=params), timeout=2)
        assert response.status_code == 200
        return await save(key, value, token=token)

    monkeypatch.setattr(redis_cache, "set", close_then_save)
    response = await async_client.get("/simple_predict", params=params)
    assert response.status_code == 404
    assert await redis_cache.get(f"item:{item_id}") is None
    assert (await async_client.get("/simple_predict", params=params)).status_code == 404


async def test_late_pending_does_not_replace_completed(redis_cache):
    key = "task:7"
    old = await redis_cache.begin_fill(key)
    assert old is not None
    assert await redis_cache.begin_fill(key) is None
    await redis_cache.delete(key)
    new = await redis_cache.begin_fill(key)
    assert new is not None and new != old

    await redis_cache.set(key, {"task_id": 7, "status": "pending"}, token=old)
    assert await redis_cache.get(key) is None
    result = {"task_id": 7, "status": "completed", "is_violation": False, "error_message": None}
    await redis_cache.set(key, result, token=new)
    assert await redis_cache.get(key) == result
    assert await redis_cache._get_client().ttl(redis_cache.key(f"fill:{key}")) == -2


async def test_old_get_cannot_bypass_concurrent_recovery(async_client, create_ad, redis_cache, monkeypatch):
    item_id = (await create_ad())["item_id"]
    params = {"item_id": item_id}
    assert (await async_client.get("/simple_predict", params=params)).status_code == 200
    raw = redis_cache._get_client()
    get = raw.get
    started, release = asyncio.Event(), asyncio.Event()

    async def delayed_get(key):
        value = await get(key)
        if not started.is_set():
            assert value is not None
            started.set()
            await release.wait()
        return value

    monkeypatch.setattr(raw, "get", delayed_get)
    first = asyncio.create_task(async_client.get("/simple_predict", params=params))
    try:
        await asyncio.wait_for(started.wait(), 2)
        with monkeypatch.context() as patch:
            patch.setattr(raw, "delete", AsyncMock(side_effect=ConnectionError()))
            assert (await async_client.post("/close", params=params)).status_code == 200
        assert (await async_client.get("/simple_predict", params=params)).status_code == 404
    finally:
        release.set()
        result = await first
    assert result.status_code == 404


async def test_seller_verified_while_model_runs(
    integration_app, async_client, db_connection, redis_cache, create_ad, monkeypatch,
):
    ad = await create_ad(images_qty=0)
    service = integration_app.state.moderation_service
    calls = []

    async def predict(data):
        calls.append(data.is_verified_seller)
        if len(calls) == 1:
            await UserRepository(db_connection).set_verified(ad["seller_id"], True, redis_cache)
        return service.predict(data)

    monkeypatch.setattr(service, "predict_with_delay", predict)
    response = await async_client.get("/simple_predict", params={"item_id": ad["item_id"]})
    assert response.status_code == 200
    assert response.json() is False
    assert calls == [False, True]
    assert await redis_cache.get(f"item:{ad['item_id']}") is False
