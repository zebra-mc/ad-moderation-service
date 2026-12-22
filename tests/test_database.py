import asyncio
import sys
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import asyncpg
import pytest
from fastapi.testclient import TestClient

from clients.postgres import Database
from main import create_app

TEST_DSN = "postgresql://postgres:postgres@localhost:5436/hw_test"


@pytest.fixture
def fake_pool(monkeypatch):
    conn = AsyncMock()
    release = Mock()

    @asynccontextmanager
    async def acquire(timeout):
        try:
            yield conn
        finally:
            release()

    pool = SimpleNamespace(acquire=Mock(side_effect=acquire), close=AsyncMock(),
                           get_size=lambda: 1, get_idle_size=lambda: 1)

    async def create_pool(**kwargs):
        # Даем другим задачам возможность попытаться создать пул одновременно.
        await asyncio.sleep(0)
        return pool

    create = AsyncMock(side_effect=create_pool)
    monkeypatch.setitem(sys.modules, "asyncpg", SimpleNamespace(create_pool=create))
    return SimpleNamespace(conn=conn, pool=pool, create=create, release=release)


@pytest.mark.asyncio
async def test_pool_created_once_for_concurrent_requests(fake_pool):
    db = Database(TEST_DSN)

    async def query():
        async with db.get_connection() as conn:
            await conn.fetchval("SELECT 1")

    try:
        await asyncio.gather(query(), query(), query())
        fake_pool.create.assert_awaited_once_with(
            dsn=TEST_DSN, min_size=1, max_size=10, timeout=1.0, command_timeout=10,
        )
        assert fake_pool.pool.acquire.call_count == 3
        assert fake_pool.release.call_count == 3
        assert fake_pool.conn.fetchval.await_count == 3
    finally:
        await db.close()

    fake_pool.pool.close.assert_awaited_once()
    await db.close()
    fake_pool.pool.close.assert_awaited_once()


@pytest.mark.parametrize("error, status", [
    (TimeoutError, 503),
    (ConnectionResetError, 503),
    (asyncpg.ConnectionDoesNotExistError, 503),
    (asyncpg.QueryCanceledError, 503),
    (asyncpg.AdminShutdownError, 503),
    (asyncpg.PostgresSyntaxError, 500),
    (asyncpg.CheckViolationError, 500),
])
def test_query_failure_response(fake_pool, mock_cache, valid_ad, error, status):
    fake_pool.conn.fetchrow.side_effect = [error("private details"), valid_ad]
    app = create_app(TEST_DSN, cache=mock_cache)
    path = f"/simple_predict?item_id={valid_ad['item_id']}"
    with TestClient(app, raise_server_exceptions=False) as client:
        response = client.get(path, headers={"X-Request-ID": "db-test"})
        assert response.status_code == status
        detail = "Database unavailable" if status == 503 else "Internal Server Error"
        assert response.json() == {"detail": detail}
        assert response.headers["X-Request-ID"] == "db-test"
        fake_pool.release.assert_called_once()
        mock_cache.release_fill.assert_awaited_once()
        mock_cache.set.assert_not_awaited()

        assert client.get(path).status_code == 200
        assert fake_pool.release.call_count == 2
        fake_pool.create.assert_awaited_once()


@pytest.mark.asyncio
async def test_connection_returned_to_pool_on_error(fake_pool):
    db = Database(TEST_DSN)
    try:
        with pytest.raises(RuntimeError, match="query failed"):
            async with db.get_connection():
                raise RuntimeError("query failed")
        fake_pool.release.assert_called_once()
        async with db.get_connection():
            pass
        fake_pool.create.assert_awaited_once()
        assert fake_pool.release.call_count == 2
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_pool_can_retry_after_failed_initial_connection(fake_pool):
    db = Database(TEST_DSN)
    fake_pool.create.side_effect = [OSError("database unavailable"), fake_pool.pool]
    try:
        with pytest.raises(OSError, match="database unavailable"):
            async with db.get_connection():
                pytest.fail("Connection must not be acquired")
        fake_pool.pool.acquire.assert_not_called()
        async with db.get_connection():
            pass
        assert fake_pool.create.await_count == 2
    finally:
        await db.close()


def test_app_lifespan_reuses_and_closes_pool(fake_pool, valid_ad, monkeypatch, mock_cache):
    # Явный DSN приложения должен иметь приоритет над DATABASE_URL.
    monkeypatch.setenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5435/hw")
    app = create_app(TEST_DSN, cache=mock_cache)
    fake_pool.conn.fetchrow.return_value = valid_ad

    @asynccontextmanager
    async def transaction():
        yield

    fake_pool.conn.transaction = Mock(side_effect=transaction)

    with TestClient(app) as client:
        fake_pool.create.assert_not_awaited()
        assert client.post("/predict", json=valid_ad).json() is False
        fake_pool.create.assert_not_awaited()

        for _ in range(2):
            response = client.get("/simple_predict", params={"item_id": valid_ad["item_id"]})
            assert response.status_code == 200
            assert response.json() is False

        fake_pool.create.assert_awaited_once()
        assert fake_pool.create.await_args.kwargs["dsn"] == TEST_DSN
        assert fake_pool.conn.fetchrow.await_count == 2
        assert fake_pool.release.call_count == 2
        fake_pool.pool.close.assert_not_awaited()

    fake_pool.pool.close.assert_awaited_once()
