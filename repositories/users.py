from __future__ import annotations

from typing import TYPE_CHECKING

from storages.predictions import PredictionCache, invalidate

if TYPE_CHECKING:
    from asyncpg import Connection


class UserRepository:
    def __init__(self, conn: Connection):
        self.conn = conn

    async def create(
        self,
        first_name: str,
        last_name: str,
        is_verified: bool,
        violations_qty: int = 0,
    ) -> int:
        return await self.conn.fetchval(
            """
            INSERT INTO users (first_name, last_name, is_verified, violations_qty)
            VALUES ($1, $2, $3, $4)
            RETURNING id
            """,
            first_name,
            last_name,
            is_verified,
            violations_qty,
        )

    async def set_verified(self, user_id: int, is_verified: bool, cache: PredictionCache) -> bool:
        async with self.conn.transaction():
            exists = await self.conn.fetchval(
                "SELECT id FROM users WHERE id = $1 FOR UPDATE", user_id,
            )
            if exists is None:
                return False
            await self.conn.execute(
                "UPDATE users SET is_verified = $2 WHERE id = $1", user_id, is_verified,
            )
            items = await self.conn.fetch("SELECT id FROM advertisements WHERE seller_id = $1", user_id)
            await invalidate(self.conn, cache, *(f"item:{row['id']}" for row in items))
            return True
