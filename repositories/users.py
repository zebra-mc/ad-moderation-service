from __future__ import annotations

from typing import TYPE_CHECKING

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
