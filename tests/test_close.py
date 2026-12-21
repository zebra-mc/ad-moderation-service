from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, Mock

import pytest

from repositories.moderation import ModerationRepository
from services.moderation import ItemNotFoundError, ModerationService
from storages.predictions import CacheUnavailableError


@pytest.mark.parametrize("params", [
    {}, {"item_id": 0}, {"item_id": -1}, {"item_id": "abc"}, {"item_id": "1.0"},
    {"item_id": 2**63}, [("item_id", "1"), ("item_id", "2")],
])
def test_close_invalid_id(client, mock_moderation_service, params):
    response = client.post("/close", params=params)
    assert response.status_code == 400
    mock_moderation_service.close.assert_not_awaited()


def test_close_success(client, mock_moderation_service):
    response = client.post("/close", params={"item_id": 3})
    assert response.status_code == 200
    assert response.json() == {"item_id": 3, "is_closed": True}
    mock_moderation_service.close.assert_awaited_once_with(3)


def test_close_missing_item(client, mock_moderation_service):
    mock_moderation_service.close.side_effect = ItemNotFoundError
    response = client.post("/close", params={"item_id": 3})
    assert response.status_code == 404
    assert response.json() == {"detail": "Item not found"}


@pytest.fixture
def close_service(mock_cache):
    conn = AsyncMock()

    @asynccontextmanager
    async def transaction():
        yield

    @asynccontextmanager
    async def connection():
        yield conn

    conn.transaction = Mock(side_effect=transaction)
    return ModerationService(ModerationRepository(), connection, mock_cache), conn


@pytest.mark.asyncio
async def test_close_deletes_all_cached_results(close_service):
    service, conn = close_service
    conn.fetchval.return_value = 3
    conn.fetch.return_value = [{"id": 8}, {"id": 9}]

    await service.close(3)
    conn.transaction.assert_called_once()
    conn.execute.assert_awaited_once_with("UPDATE advertisements SET is_closed = TRUE WHERE id = $1", 3)
    conn.fetch.assert_awaited_once_with(
        "DELETE FROM moderation_results WHERE item_id = $1 RETURNING id", 3,
    )
    service.cache.delete.assert_awaited_once_with("item:3", "task:8", "task:9")


@pytest.mark.asyncio
async def test_close_missing_item_does_not_delete_anything(close_service):
    service, conn = close_service
    conn.fetchval.return_value = None

    with pytest.raises(ItemNotFoundError):
        await service.close(3)
    conn.execute.assert_not_awaited()
    conn.fetch.assert_not_awaited()
    service.cache.delete.assert_not_awaited()


@pytest.mark.asyncio
async def test_close_defers_invalidation_when_redis_is_down(close_service):
    service, conn = close_service
    conn.fetchval.return_value = 3
    conn.fetch.return_value = [{"id": 7}]
    service.cache.delete.side_effect = CacheUnavailableError("redis offline")

    service.cache.prefix = "test"
    await service.close(3)
    insert, notify = conn.execute.await_args_list[-2:]
    assert "INSERT INTO cache_invalidations" in insert.args[0]
    assert insert.args[1:] == ("test", ["item:3", "task:7"])
    assert "pg_notify" in notify.args[0]
