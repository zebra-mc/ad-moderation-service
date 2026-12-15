import asyncio
import json
import os
from pathlib import Path

from database import DEFAULT_DATABASE_URL, Database

COUNT = 1000
DESCRIPTION = "HW6 load test"
IDS_FILE = Path(__file__).resolve().parents[1] / "load" / "item_ids.json"


async def main():
    database = Database(os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL))
    try:
        async with database.get_connection() as conn:
            async with conn.transaction():
                await conn.execute("SELECT pg_advisory_xact_lock(61000)")
                seller_id = await conn.fetchval(
                    "SELECT id FROM users WHERE first_name = 'load-test' AND last_name = 'hw6' ORDER BY id LIMIT 1",
                )
                if seller_id is None:
                    seller_id = await conn.fetchval(
                        "INSERT INTO users (first_name, last_name, is_verified) VALUES ('load-test', 'hw6', false) RETURNING id",
                    )
                rows = await conn.fetch(
                    "SELECT id FROM items WHERE seller_id = $1 AND description = $2 AND NOT is_closed ORDER BY id LIMIT $3",
                    seller_id, DESCRIPTION, COUNT,
                )
                ids = [row["id"] for row in rows]
                missing = COUNT - len(ids)
                if missing:
                    rows = await conn.fetch(
                        """
                        INSERT INTO items (seller_id, name, description, category, images_qty)
                        SELECT $1, 'Load item ' || n, $2, 1, n % 2
                        FROM generate_series(1, $3::int) AS n
                        RETURNING id
                        """,
                        seller_id, DESCRIPTION, missing,
                    )
                    ids.extend(row["id"] for row in rows)
        # JSON-строки сохраняют точность BIGINT и подходят для URL в k6.
        IDS_FILE.write_text(json.dumps([str(i) for i in sorted(ids)]) + "\n", encoding="utf-8")
        print(f"Prepared {len(ids)} items: {IDS_FILE}")
    finally:
        await database.close()


if __name__ == "__main__":
    asyncio.run(main())
