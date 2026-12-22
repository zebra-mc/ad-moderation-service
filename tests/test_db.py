import pytest

from clients.postgres import DatabaseUnavailableError
from domain import PredictionData
from repositories.items import ItemRepository
from repositories.users import UserRepository

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def test_statement_timeout_and_recovery(integration_app):
    database = integration_app.state.database
    with pytest.raises(DatabaseUnavailableError) as exc:
        async with database.get_connection() as conn:
            async with conn.transaction():
                await conn.execute("SET LOCAL statement_timeout = '50ms'")
                await conn.execute("SELECT pg_sleep(1)")

    assert exc.value.__cause__.sqlstate == "57014"
    async with database.get_connection() as conn:
        assert await conn.fetchval("SELECT 1") == 1


async def test_create_user(db_connection, create_user):
    user_id = await create_user("Анна", "Иванова", True, 3)

    row = await db_connection.fetchrow("SELECT * FROM users WHERE id = $1", user_id)

    assert user_id > 0
    assert dict(row) == {
        "id": user_id,
        "first_name": "Анна",
        "last_name": "Иванова",
        "is_verified": True,
        "violations_qty": 3,
    }


async def test_create_item(db_connection, create_ad):
    ad = await create_ad(is_verified_seller=True, images_qty=2)
    repository = ItemRepository(db_connection)

    row = await db_connection.fetchrow("SELECT * FROM advertisements WHERE id = $1", ad["item_id"])
    assert ad["item_id"] > 0
    assert dict(row) == {
        "id": ad["item_id"],
        "seller_id": ad["seller_id"],
        "name": ad["name"],
        "description": ad["description"],
        "category": ad["category"],
        "images_qty": ad["images_qty"],
        "is_closed": False,
    }
    assert await repository.get_for_prediction(ad["item_id"]) == PredictionData(**ad)

    second_id = await repository.create(ad["seller_id"], "Стол", "", 1, 1)
    assert second_id != ad["item_id"]
    second_ad = await repository.get_for_prediction(second_id)
    assert second_ad.seller_id == ad["seller_id"]
    assert second_ad.name == "Стол"
    assert second_ad.is_verified_seller is True


async def test_item_requires_existing_seller(db_connection, create_user):
    import asyncpg

    user_id = await create_user()
    await db_connection.execute("DELETE FROM users WHERE id = $1", user_id)

    with pytest.raises(asyncpg.ForeignKeyViolationError):
        await ItemRepository(db_connection).create(user_id, "Стол", "", 1, 0)


async def test_negative_counts(db_connection, create_user):
    import asyncpg

    with pytest.raises(asyncpg.CheckViolationError):
        await create_user(violations_qty=-1)

    user_id = await create_user()
    with pytest.raises(asyncpg.CheckViolationError):
        await ItemRepository(db_connection).create(user_id, "Стол", "", 1, -1)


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
async def test_simple_predict_success(
    async_client, create_ad, is_verified_seller, images_qty, expected,
):
    ad = await create_ad(is_verified_seller, images_qty)

    response = await async_client.get("/simple_predict", params={"item_id": ad["item_id"]})
    old_response = await async_client.post("/predict", json=ad)

    assert response.status_code == 200
    assert response.json() is expected
    assert old_response.status_code == 200
    assert old_response.json() is expected


async def test_simple_predict_missing_item(async_client, db_connection, missing_item_id):
    assert await ItemRepository(db_connection).get_for_prediction(missing_item_id) is None

    response = await async_client.get("/simple_predict", params={"item_id": missing_item_id})

    assert response.status_code == 404
    assert response.json() == {"detail": "Item not found"}


async def test_simple_predict_uses_current_seller_data(async_client, db_connection, create_ad, redis_cache):
    ad = await create_ad(is_verified_seller=False, images_qty=0)
    params = {"item_id": ad["item_id"]}

    response = await async_client.get("/simple_predict", params=params)
    assert response.status_code == 200
    assert response.json() is True

    assert await redis_cache.get(f"item:{ad['item_id']}") is True
    assert await UserRepository(db_connection).set_verified(ad["seller_id"], True, redis_cache)
    assert await redis_cache.get(f"item:{ad['item_id']}") is None

    response = await async_client.get("/simple_predict", params=params)
    assert response.status_code == 200
    assert response.json() is False


async def test_delete_user_cascades_items(db_connection, create_ad):
    ad = await create_ad()
    repository = ItemRepository(db_connection)
    second_id = await repository.create(ad["seller_id"], "Стол", "", 1, 1)
    unrelated_ad = await create_ad()

    await db_connection.execute("DELETE FROM users WHERE id = $1", ad["seller_id"])

    assert await repository.get_for_prediction(ad["item_id"]) is None
    assert await repository.get_for_prediction(second_id) is None
    assert await repository.get_for_prediction(unrelated_ad["item_id"]) == PredictionData(
        **unrelated_ad,
    )
    assert await db_connection.fetchval(
        "SELECT count(*) FROM advertisements WHERE seller_id = $1", ad["seller_id"],
    ) == 0
