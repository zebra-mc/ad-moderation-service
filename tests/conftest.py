import os
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
import pytest_asyncio
from fastapi.testclient import TestClient
from httpx import ASGITransport, AsyncClient

from main import app, create_app
from repositories.items import ItemRepository
from repositories.users import UserRepository
from routers.moderation import get_moderation_service
from services import audit, moderation
from storages.predictions import PredictionCache


@pytest.fixture
def client():
    with TestClient(app, raise_server_exceptions=False) as test_client:
        yield test_client


@pytest.fixture
def valid_ad():
    return {
        "seller_id": 1,
        "is_verified_seller": False,
        "item_id": 100,
        "name": "Велосипед",
        "description": "Горный велосипед в хорошем состоянии",
        "category": 3,
        "images_qty": 2,
    }


@pytest.fixture
def mock_moderation_service():
    service = Mock()
    service.simple_predict = AsyncMock()
    service.predict_with_delay = AsyncMock(return_value=False)
    service.close = AsyncMock()
    app.dependency_overrides[get_moderation_service] = lambda: service
    try:
        yield service
    finally:
        app.dependency_overrides.pop(get_moderation_service, None)


@pytest.fixture(autouse=True)
def audit_file(tmp_path, monkeypatch):
    path = tmp_path / "predictions.jsonl"
    monkeypatch.setattr(audit, "LOG_FILE", path)
    return path


@pytest.fixture(autouse=True)
def no_model_delay(monkeypatch):
    delay = AsyncMock()
    monkeypatch.setattr(moderation, "model_sleep", delay)
    monkeypatch.setattr(moderation, "MODEL_DELAY_MIN_S", 0.05)
    monkeypatch.setattr(moderation, "MODEL_DELAY_MAX_S", 0.3)
    monkeypatch.setattr(moderation, "MODEL_FAILURE_RATE", 0.0)
    monkeypatch.setattr(moderation, "MODEL_TIMEOUT_S", 3.0)
    monkeypatch.setattr(moderation, "MODEL_MAX_CONCURRENCY", 0)
    monkeypatch.setattr(moderation, "MODEL_QUEUE_TIMEOUT_S", 0.05)
    return delay


@pytest.fixture
def fake_database():
    conn = AsyncMock()

    @asynccontextmanager
    async def get_connection():
        yield conn

    @asynccontextmanager
    async def transaction():
        yield

    conn.transaction = Mock(side_effect=transaction)
    database = SimpleNamespace(get_connection=get_connection, close=AsyncMock())
    return database, conn


@pytest.fixture
def mock_cache():
    cache = AsyncMock(spec=PredictionCache)
    cache.get.return_value = None
    cache.begin_fill.return_value = "fill-token"
    return cache


DEFAULT_TEST_DATABASE_URL = "postgresql://postgres:postgres@127.0.0.1:5436/hw_test"


@pytest_asyncio.fixture
async def redis_cache():
    from redis.asyncio import Redis

    url = os.getenv("TEST_REDIS_URL", "redis://127.0.0.1:6380/0")
    client = Redis.from_url(url, decode_responses=True, socket_connect_timeout=2, socket_timeout=2)
    cache = PredictionCache(
        prefix=f"moderation:test:{uuid4()}", client=client,
        database_url=os.getenv("TEST_DATABASE_URL", DEFAULT_TEST_DATABASE_URL),
    )
    try:
        await client.ping()
        try:
            yield cache
        finally:
            # Не используем FLUSHDB: удаляем только ключи этого теста.
            async for key in client.scan_iter(match=cache.key("*")):
                await client.delete(key)
    finally:
        await cache.close()


@pytest_asyncio.fixture
async def integration_app(redis_cache):
    test_app = create_app(os.getenv("TEST_DATABASE_URL", DEFAULT_TEST_DATABASE_URL), cache=redis_cache)
    # HTTPX ASGITransport не запускает lifespan автоматически.
    async with test_app.router.lifespan_context(test_app):
        # Проверяем реальную БД до любых тестовых записей и удалений.
        async with test_app.state.database.get_connection() as conn:
            if await conn.fetchval("SELECT current_database()") != "hw_test":
                pytest.fail("Integration tests must use the hw_test database")
        yield test_app


@pytest_asyncio.fixture
async def db_connection(integration_app):
    async with integration_app.state.database.get_connection() as conn:
        yield conn


@pytest_asyncio.fixture
async def create_user(db_connection):
    repository = UserRepository(db_connection)
    user_ids = []

    async def create(
        first_name="Иван", last_name="Иванов", is_verified=False, violations_qty=0,
    ):
        user_id = await repository.create(first_name, last_name, is_verified, violations_qty)
        user_ids.append(user_id)
        return user_id

    try:
        yield create
    finally:
        # Объявления удаляются вместе с пользователем благодаря ON DELETE CASCADE.
        for user_id in user_ids:
            await db_connection.execute("DELETE FROM users WHERE id = $1", user_id)


@pytest.fixture
def create_ad(db_connection, create_user, valid_ad):
    async def create(is_verified_seller=False, images_qty=0):
        seller_id = await create_user(is_verified=is_verified_seller, violations_qty=2)
        ad = valid_ad | {
            "seller_id": seller_id,
            "is_verified_seller": is_verified_seller,
            "images_qty": images_qty,
        }
        ad["item_id"] = await ItemRepository(db_connection).create(
            seller_id, ad["name"], ad["description"], ad["category"], images_qty,
        )
        return ad

    return create


@pytest_asyncio.fixture
async def async_client(integration_app):
    transport = ASGITransport(app=integration_app, raise_app_exceptions=False)
    async with AsyncClient(transport=transport, base_url="http://testserver") as client:
        yield client


@pytest_asyncio.fixture
async def missing_item_id(db_connection, create_ad):
    ad = await create_ad()
    await db_connection.execute("DELETE FROM advertisements WHERE id = $1", ad["item_id"])
    return ad["item_id"]
