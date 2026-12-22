from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import UUID

from storages.predictions import PredictionCache, invalidate

if TYPE_CHECKING:
    from asyncpg import Connection


class ModerationTaskRepository:
    def __init__(self, conn: Connection, cache: PredictionCache | None = None):
        self.conn = conn
        self.cache = cache

    async def create(self, item_id: int):
        return await self.conn.fetchrow(
            """
            INSERT INTO moderation_results (item_id, status)
            VALUES ($1, 'pending')
            RETURNING id, created_at
            """,
            item_id,
        )

    async def get(self, task_id: int, *, for_share: bool = False):
        return await self.conn.fetchrow(
            """
            SELECT id AS task_id, status, is_violation, error_message
            FROM moderation_results WHERE id = $1
            """ + (" FOR SHARE" if for_share else ""),
            task_id,
        )

    async def get_state(self, task_id: int, event_id: UUID, *, for_update: bool = False):
        return await self.conn.fetchrow(
            """
            SELECT m.item_id, m.status
            FROM moderation_results AS m
            JOIN outbox AS o ON o.payload->>'task_id' = m.id::text
                            AND o.payload->>'item_id' = m.item_id::text
            WHERE m.id = $1 AND o.event_id = $2
            """ + (" FOR UPDATE OF m" if for_update else ""),
            task_id, event_id,
        )

    async def get_processed(self, event_id: UUID):
        return await self.conn.fetchrow(
            "SELECT task_id, item_id FROM processed_events WHERE event_id = $1", event_id,
        )

    async def register_event(
        self, event_id: UUID, task_id: int | None = None, item_id: int | None = None,
    ) -> bool:
        inserted = await self.conn.fetchval(
            """
            INSERT INTO processed_events (event_id, task_id, item_id) VALUES ($1, $2, $3)
            ON CONFLICT DO NOTHING RETURNING event_id
            """,
            event_id, task_id, item_id,
        )
        return inserted is not None

    async def complete(self, task_id: int, is_violation: bool) -> None:
        await self.conn.execute(
            """
            UPDATE moderation_results
            SET status = 'completed', is_violation = $2,
                error_message = NULL, processed_at = now()
            WHERE id = $1
            """,
            task_id, is_violation,
        )
        if self.cache is not None:
            await invalidate(self.conn, self.cache, f"task:{task_id}")

    async def fail(self, task_id: int, error_message: str):
        created_at = await self.conn.fetchval(
            """
            UPDATE moderation_results
            SET status = 'failed', is_violation = NULL,
                error_message = $2, processed_at = now()
            WHERE id = $1 AND status = 'pending'
            RETURNING created_at
            """,
            task_id, error_message,
        )
        if self.cache is not None:
            await invalidate(self.conn, self.cache, f"task:{task_id}")

        return created_at

    async def delete_for_item(self, item_id: int) -> list[int]:
        rows = await self.conn.fetch(
            "DELETE FROM moderation_results WHERE item_id = $1 RETURNING id", item_id,
        )
        return [row["id"] for row in rows]
