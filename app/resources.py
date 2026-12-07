"""PostgreSQL havuzu ve Redis bağlantısı."""

from pathlib import Path

import asyncpg
from redis.asyncio import Redis
from redis.exceptions import ResponseError

from .config import Settings

SCHEMA = (Path(__file__).parent / "schema.sql").read_text()


async def open_db(s: Settings) -> asyncpg.Pool:
    pool = await asyncpg.create_pool(s.database_url, min_size=2, max_size=10)
    async with pool.acquire() as db, db.transaction():
        # Birkaç süreç aynı anda açılırsa şemayı sırayla kursunlar.
        await db.execute("SELECT pg_advisory_xact_lock(4201)")
        await db.execute(SCHEMA)
    return pool


async def open_redis(s: Settings) -> Redis:
    redis = Redis.from_url(s.redis_url, decode_responses=True)
    try:
        await redis.xgroup_create(s.stream, s.group, id="0", mkstream=True)
    except ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise
    return redis
