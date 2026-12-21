from __future__ import annotations

import json
from typing import TYPE_CHECKING
from uuid import UUID

from observability.tracing import trace_id

if TYPE_CHECKING:
    from asyncpg import Connection


class OutboxRepository:
    def __init__(self, conn: Connection):
        self.conn = conn

    async def insert(self, event_id: UUID, topic: str, key: str, payload: dict) -> None:
        await self.conn.execute(
            """
            INSERT INTO outbox (event_id, topic, key, payload, trace_id)
            VALUES ($1, $2, $3, $4::jsonb, $5)
            """,
            event_id, topic, key, json.dumps(payload, ensure_ascii=False), trace_id.get() or str(event_id),
        )

    async def get_payload(self, event_id: UUID) -> dict | None:
        payload = await self.conn.fetchval(
            "SELECT payload FROM outbox WHERE event_id = $1", event_id,
        )
        return json.loads(payload) if payload is not None else None

    async def select_unpublished_for_update(self, limit: int):
        return await self.conn.fetch(
            """
            SELECT id, event_id, topic, key, payload, trace_id
            FROM outbox
            WHERE published_at IS NULL
            ORDER BY id
            LIMIT $1
            FOR UPDATE SKIP LOCKED
            """,
            limit,
        )

    async def mark_published(self, row_id: int) -> None:
        await self.conn.execute(
            "UPDATE outbox SET published_at = now() WHERE id = $1", row_id,
        )
