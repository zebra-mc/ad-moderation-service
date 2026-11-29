from __future__ import annotations

from typing import TYPE_CHECKING

from schemas.advertisement import Advertisement

if TYPE_CHECKING:
    from asyncpg import Connection


class ItemRepository:
    def __init__(self, conn: Connection):
        self.conn = conn

    async def create(
        self,
        seller_id: int,
        name: str,
        description: str,
        category: int,
        images_qty: int,
    ) -> int:
        return await self.conn.fetchval(
            """
            INSERT INTO items (seller_id, name, description, category, images_qty)
            VALUES ($1, $2, $3, $4, $5)
            RETURNING id
            """,
            seller_id,
            name,
            description,
            category,
            images_qty,
        )

    async def get_for_prediction(self, item_id: int) -> Advertisement | None:
        row = await self.conn.fetchrow(
            """
            SELECT i.seller_id, u.is_verified AS is_verified_seller,
                   i.id AS item_id, i.name, i.description, i.category, i.images_qty
            FROM items AS i
            JOIN users AS u ON u.id = i.seller_id
            WHERE i.id = $1
            """,
            item_id,
        )
        if row is None:
            return None

        return Advertisement(**dict(row))
