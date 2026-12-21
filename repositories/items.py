from __future__ import annotations

from typing import TYPE_CHECKING

from domain import PredictionData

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
            INSERT INTO advertisements (seller_id, name, description, category, images_qty)
            VALUES ($1, $2, $3, $4, $5)
            RETURNING id
            """,
            seller_id,
            name,
            description,
            category,
            images_qty,
        )

    async def get_for_prediction(
        self, item_id: int, *, for_share: bool = False,
    ) -> PredictionData | None:
        row = await self.conn.fetchrow(
            """
            SELECT i.seller_id, u.is_verified AS is_verified_seller,
                   i.id AS item_id, i.name, i.description, i.category, i.images_qty
            FROM advertisements AS i
            JOIN users AS u ON u.id = i.seller_id
            WHERE i.id = $1 AND NOT i.is_closed
            """ + (" FOR SHARE OF i, u" if for_share else ""),
            item_id,
        )
        if row is None:
            return None

        return PredictionData(**dict(row))

    async def lock_open(self, item_id: int) -> bool:
        row = await self.conn.fetchval(
            "SELECT id FROM advertisements WHERE id = $1 AND NOT is_closed FOR KEY SHARE",
            item_id,
        )
        return row is not None

    async def close(self, item_id: int) -> bool:
        exists = await self.conn.fetchval(
            "SELECT id FROM advertisements WHERE id = $1 FOR UPDATE", item_id,
        )
        if exists is None:
            return False
        await self.conn.execute("UPDATE advertisements SET is_closed = TRUE WHERE id = $1", item_id)
        return True
