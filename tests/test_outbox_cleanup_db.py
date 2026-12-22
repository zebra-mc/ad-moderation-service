from contextlib import asynccontextmanager
from types import SimpleNamespace
from uuid import uuid4

import pytest
import pytest_asyncio

from jobs.outbox_cleanup import CLEANUP_LOCK_ID, cleanup
from settings import MODERATION_TOPIC

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


@pytest_asyncio.fixture
async def cleanup_data(db_connection):
    conn = db_connection
    # Фиксируем now() для проверки точных границ срока хранения.
    async with conn.transaction():
        await conn.execute("CREATE TEMP TABLE outbox (LIKE public.outbox INCLUDING ALL) ON COMMIT DROP")
        await conn.execute("CREATE TEMP TABLE processed_events (LIKE public.processed_events INCLUDING ALL) ON COMMIT DROP")
        ids = [uuid4() for _ in range(4)]
        await conn.execute(
            """
            INSERT INTO outbox (event_id, topic, key, payload, trace_id, created_at, published_at)
            VALUES ($1, $5, '1', '{}', $1::uuid::text, now() - interval '2 days', now() - interval '25 hours'),
                   ($2, $5, '2', '{}', $2::uuid::text, now() - interval '2 days', now() - interval '24 hours'),
                   ($3, $5, '3', '{}', $3::uuid::text, now() - interval '2 days', now() - interval '1 hour'),
                   ($4, $5, '4', '{}', $4::uuid::text, now() - interval '2 days', NULL)
            """,
            *ids, MODERATION_TOPIC,
        )
        await conn.execute(
            """
            INSERT INTO processed_events (event_id, processed_at)
            VALUES ($1, now() - interval '8 days'),
                   ($2, now() - interval '7 days'),
                   ($3, now() - interval '1 day')
            """,
            *ids[:3],
        )

        @asynccontextmanager
        async def connection():
            yield conn

        yield SimpleNamespace(get_connection=connection), ids


async def test_cleanup_retention(cleanup_data, db_connection, integration_app):
    database, ids = cleanup_data
    assert await cleanup(database) == (1, 1)
    assert {row["event_id"] for row in await db_connection.fetch("SELECT event_id FROM outbox")} == set(ids[1:])
    assert {row["event_id"] for row in await db_connection.fetch("SELECT event_id FROM processed_events")} == set(ids[1:3])
    assert await cleanup(database) == (0, 0)

    # Второе соединение может взять lock после завершения чистки.
    async with integration_app.state.database.get_connection() as other:
        assert await other.fetchval("SELECT pg_try_advisory_lock($1::bigint)", CLEANUP_LOCK_ID)
        await other.fetchval("SELECT pg_advisory_unlock($1::bigint)", CLEANUP_LOCK_ID)


async def test_cleanup_keeps_event_until_task_finishes(cleanup_data, db_connection):
    database, ids = cleanup_data
    await db_connection.execute(
        "CREATE TEMP TABLE moderation_results (LIKE public.moderation_results INCLUDING ALL) ON COMMIT DROP"
    )
    task_id = await db_connection.fetchval("INSERT INTO moderation_results (item_id) VALUES (1) RETURNING id")
    await db_connection.execute(
        "UPDATE outbox SET payload = jsonb_build_object('task_id', $1::bigint) WHERE event_id = $2",
        task_id, ids[0],
    )
    assert await cleanup(database) == (0, 1)
    await db_connection.execute("UPDATE moderation_results SET status = 'completed' WHERE id = $1", task_id)
    assert await cleanup(database) == (1, 0)


async def test_cleanup_skips_when_other_session_holds_lock(cleanup_data, db_connection, integration_app):
    database, ids = cleanup_data
    async with integration_app.state.database.get_connection() as other:
        assert await other.fetchval("SELECT pg_try_advisory_lock($1::bigint)", CLEANUP_LOCK_ID)
        try:
            assert await cleanup(database) is None
            assert await db_connection.fetchval("SELECT count(*) FROM outbox") == 4
            assert await db_connection.fetchval("SELECT count(*) FROM processed_events") == 3
        finally:
            await other.fetchval("SELECT pg_advisory_unlock($1::bigint)", CLEANUP_LOCK_ID)

    assert await cleanup(database) == (1, 1)
