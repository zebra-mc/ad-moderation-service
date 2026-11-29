from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, Mock

import pytest

from repositories.moderation import ModerationRepository
from schemas.advertisement import Advertisement
from services import moderation
from services.moderation import ItemNotFoundError, ModerationService


def make_ad(is_verified_seller: bool, images_qty: int) -> Advertisement:
    return Advertisement(
        seller_id=1,
        is_verified_seller=is_verified_seller,
        item_id=100,
        name="Велосипед",
        description="Горный велосипед",
        category=3,
        images_qty=images_qty,
    )


@pytest.mark.parametrize(
    "is_verified_seller, images_qty, expected",
    [
        (True, 0, False),
        (True, 1, False),
        (True, 5, False),
        (False, 0, True),
        (False, 1, False),
        (False, 5, False),
    ],
)
def test_predict(is_verified_seller, images_qty, expected):
    service = ModerationService(ModerationRepository())

    result = service.predict(make_ad(is_verified_seller, images_qty))

    assert result is expected


def test_predict_raises_when_repository_fails():
    repository = Mock()
    repository.get_min_images_for_unverified_seller.side_effect = RuntimeError("storage is unavailable")
    service = ModerationService(repository)

    with pytest.raises(RuntimeError, match="storage is unavailable"):
        service.predict(make_ad(is_verified_seller=False, images_qty=0))


@pytest.fixture
def connection_mock(monkeypatch):
    conn = AsyncMock()

    @asynccontextmanager
    async def fake_connection():
        yield conn

    monkeypatch.setattr(moderation, "get_connection", fake_connection)
    return conn


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "is_verified_seller, images_qty, expected",
    [(False, 0, True), (True, 0, False)],
)
async def test_simple_predict_reads_once(
    connection_mock, valid_ad, is_verified_seller, images_qty, expected,
):
    valid_ad["is_verified_seller"] = is_verified_seller
    valid_ad["images_qty"] = images_qty
    connection_mock.fetchrow.return_value = valid_ad
    service = ModerationService(ModerationRepository())

    result = await service.simple_predict(valid_ad["item_id"])

    assert result is expected
    connection_mock.fetchrow.assert_awaited_once()
    query, item_id = connection_mock.fetchrow.await_args.args
    assert "JOIN users" in query
    assert "WHERE i.id = $1" in query
    assert item_id == valid_ad["item_id"]
    assert len(connection_mock.mock_calls) == 1


@pytest.mark.asyncio
async def test_simple_predict_raises_when_item_missing(connection_mock):
    connection_mock.fetchrow.return_value = None
    service = ModerationService(ModerationRepository())

    with pytest.raises(ItemNotFoundError):
        await service.simple_predict(1)

    connection_mock.fetchrow.assert_awaited_once()
