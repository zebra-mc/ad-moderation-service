import asyncio
import json
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, Mock

import pytest

from domain import PredictionData
from repositories.moderation import ModerationRepository
from repositories.predictions import PredictionRepository
from repositories.moderation_tasks import ModerationTaskRepository
from services.moderation import ModelRejectedError, ModelTimeoutError, ModerationService
from storages.predictions import CACHE_TTL, CacheUnavailableError, PredictionCache


@pytest.fixture
def repository(mock_cache):
    conn = AsyncMock()

    @asynccontextmanager
    async def transaction():
        yield

    @asynccontextmanager
    async def connection():
        yield conn

    conn.transaction = Mock(side_effect=transaction)
    factory = Mock(side_effect=connection)
    return PredictionRepository(factory, mock_cache), conn


@pytest.mark.asyncio
@pytest.mark.parametrize("value", [True, False])
async def test_cached_item_does_not_read_db(repository, value):
    repo, conn = repository
    repo.cache.get.return_value = value
    predict = AsyncMock()

    assert await repo.get_item(10, predict) is value
    repo.cache.get.assert_awaited_once_with("item:10")
    repo.connection_factory.assert_not_called()
    predict.assert_not_awaited()
    repo.cache.set.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("value", [True, False])
async def test_item_cache_miss(repository, valid_ad, value):
    repo, conn = repository
    conn.fetchrow.return_value = valid_ad
    predict = AsyncMock(return_value=value)

    assert await repo.get_item(valid_ad["item_id"], predict) is value
    repo.cache.get.assert_awaited_once_with(f"item:{valid_ad['item_id']}")
    conn.fetchrow.assert_awaited_once()
    predict.assert_awaited_once_with(PredictionData(**valid_ad))
    repo.cache.set.assert_awaited_once_with(f"item:{valid_ad['item_id']}", value, token="fill-token")
    repo.cache.release_fill.assert_not_awaited()


@pytest.fixture(params=[
    ("pending", None, None), ("completed", False, None), ("failed", None, "Item not found"),
])
def result(request):
    status, violation, error = request.param
    return {"task_id": 7, "status": status, "is_violation": violation, "error_message": error}


@pytest.mark.asyncio
async def test_cached_task_does_not_read_db(repository, result):
    repo, conn = repository
    repo.cache.get.return_value = result

    assert await repo.get_task(7) == result
    repo.cache.get.assert_awaited_once_with("task:7")
    repo.connection_factory.assert_not_called()
    repo.cache.set.assert_not_awaited()


@pytest.mark.asyncio
async def test_task_cache_miss(repository, result):
    repo, conn = repository
    conn.fetchrow.return_value = result

    assert await repo.get_task(7) == result
    repo.cache.get.assert_awaited_once_with("task:7")
    conn.fetchrow.assert_awaited_once()
    assert conn.fetchrow.await_args.args[1] == 7
    repo.cache.set.assert_awaited_once_with("task:7", result, token="fill-token")


@pytest.mark.asyncio
async def test_missing_results_not_cached(repository):
    repo, conn = repository
    conn.fetchrow.return_value = None
    predict = AsyncMock()

    assert await repo.get_task(1) is None
    assert await repo.get_item(1, predict) is None
    predict.assert_not_awaited()
    repo.cache.set.assert_not_awaited()
    assert [call.args for call in repo.cache.release_fill.await_args_list] == [
        ("task:1", "fill-token"), ("item:1", "fill-token"),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [ModelRejectedError, ModelTimeoutError, asyncio.CancelledError])
async def test_model_failure_releases_fill_token(repository, valid_ad, error):
    repo, conn = repository
    conn.fetchrow.return_value = valid_ad
    predict = AsyncMock(side_effect=error())
    with pytest.raises(error):
        await repo.get_item(100, predict)
    repo.cache.release_fill.assert_awaited_once_with("item:100", "fill-token")
    repo.cache.set.assert_not_awaited()


@pytest.mark.asyncio
async def test_release_failure_does_not_mask_model_error(repository, valid_ad):
    repo, conn = repository
    conn.fetchrow.return_value = valid_ad
    repo.cache.release_fill.side_effect = CacheUnavailableError("redis offline")
    with pytest.raises(ModelRejectedError):
        await repo.get_item(100, AsyncMock(side_effect=ModelRejectedError()))
    repo.cache.release_fill.assert_awaited_once()


@pytest.mark.asyncio
async def test_no_release_without_token(repository, valid_ad):
    repo, conn = repository
    conn.fetchrow.return_value = valid_ad
    repo.cache.begin_fill.return_value = None
    with pytest.raises(ModelRejectedError):
        await repo.get_item(100, AsyncMock(side_effect=ModelRejectedError()))
    repo.cache.release_fill.assert_not_awaited()


@pytest.mark.asyncio
async def test_db_failure_releases_task_token(repository):
    repo, conn = repository
    conn.fetchrow.side_effect = TimeoutError()
    with pytest.raises(TimeoutError):
        await repo.get_task(7)
    repo.cache.release_fill.assert_awaited_once_with("task:7", "fill-token")


@pytest.mark.asyncio
async def test_cache_unavailable_reads_database(repository):
    repo, conn = repository
    task = {"task_id": 7, "status": "completed", "is_violation": True, "error_message": None}
    conn.fetchrow.return_value = task
    repo.cache.get.side_effect = CacheUnavailableError("redis offline")

    assert await repo.get_task(7) == task
    conn.fetchrow.assert_awaited_once()
    repo.cache.begin_fill.assert_not_awaited()
    repo.cache.set.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("method, value", [("complete", False), ("fail", "error")])
async def test_task_update_invalidates_cache(repository, method, value):
    repo, conn = repository
    tasks = ModerationTaskRepository(conn, repo.cache)

    await getattr(tasks, method)(7, value)
    if method == "complete":
        conn.execute.assert_awaited_once()
    else:
        conn.fetchval.assert_awaited_once()
    repo.cache.delete.assert_awaited_once_with("task:7")


@pytest.mark.asyncio
async def test_storage_uses_json_and_ttl():
    client = AsyncMock()
    cache = PredictionCache(prefix="test", client=client)
    client.get.side_effect = [None, "false", '{"task_id": 7}']

    assert await cache.get("item:1") is None
    assert await cache.get("item:1") is False
    assert await cache.get("task:7") == {"task_id": 7}
    await cache.set("item:1", False)
    client.set.assert_awaited_once_with("test:item:1", "false", ex=CACHE_TTL)
    await cache.set("task:7", {"task_id": 7})
    assert json.loads(client.set.await_args.args[1]) == {"task_id": 7}
    await cache.delete("item:1", "task:7")
    client.delete.assert_awaited_once_with(
        "test:item:1", "test:task:7", "test:fill:item:1", "test:fill:task:7",
    )
    await cache.close()
    client.aclose.assert_awaited_once()


@pytest.mark.asyncio
async def test_prediction_delay(valid_ad, mock_cache, no_model_delay, monkeypatch):
    from services import moderation

    random_delay = Mock(return_value=0.2)
    monkeypatch.setattr(moderation.random, "uniform", random_delay)
    service = ModerationService(ModerationRepository(), Mock(), mock_cache)

    assert await service.predict_with_delay(PredictionData(**valid_ad)) is False
    random_delay.assert_called_once_with(0.05, 0.3)
    no_model_delay.assert_awaited_once_with(0.2)


@pytest.mark.asyncio
async def test_seller_change_invalidates_item_cache(repository):
    from repositories.users import UserRepository

    repo, conn = repository
    conn.fetchval.return_value = 10
    conn.fetch.return_value = [{"id": 2}, {"id": 3}]

    assert await UserRepository(conn).set_verified(10, True, repo.cache) is True
    conn.execute.assert_awaited_once_with("UPDATE users SET is_verified = $2 WHERE id = $1", 10, True)
    conn.fetch.assert_awaited_once_with("SELECT id FROM advertisements WHERE seller_id = $1", 10)
    repo.cache.delete.assert_awaited_once_with("item:2", "item:3")


@pytest.mark.asyncio
async def test_invalid_cached_task_falls_back_to_db(repository):
    repo, conn = repository
    repo.cache.get.return_value = {"task_id": 7, "status": "incomplete"}
    expected = {"task_id": 7, "status": "pending", "is_violation": None, "error_message": None}
    conn.fetchrow.return_value = expected

    assert await repo.get_task(7) == expected
    conn.fetchrow.assert_awaited_once()
    repo.cache.set.assert_awaited_once_with("task:7", expected, token="fill-token")


@pytest.mark.asyncio
async def test_no_second_redis_call_on_failed_read(repository, valid_ad):
    repo, conn = repository
    repo.cache.get.side_effect = CacheUnavailableError("redis offline")
    conn.fetchrow.return_value = valid_ad

    assert await repo.get_item(valid_ad["item_id"], AsyncMock(return_value=False)) is False
    conn.fetchrow.assert_awaited_once()
    repo.cache.begin_fill.assert_not_awaited()
    repo.cache.set.assert_not_awaited()
