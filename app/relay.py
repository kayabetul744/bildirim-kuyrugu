"""Outbox'ta bekleyen olayları Redis akışına taşır.

Olayı kaydetmek ile kuyruğa yazmak iki ayrı sistemde olur; arada çökme olayı kaybettirebilir.
Bu yüzden API yalnızca PostgreSQL'e yazar, taşımayı bu süreç yapar. Taşıyıcı akışa yazıp
"taşındı" diyemeden çökerse olay ikinci kez gider; tekrarı işçi eler.
"""

import asyncpg
from redis.asyncio import Redis

from .config import Settings


async def relay_once(pool: asyncpg.Pool, redis: Redis, s: Settings, limit: int = 500) -> int:
    async with pool.acquire() as db, db.transaction():
        # SKIP LOCKED: birden çok taşıyıcı aynı satırları beklemeden paylaşır.
        rows = await db.fetch(
            """SELECT event_id, payload FROM outbox
               WHERE published_at IS NULL
               ORDER BY created_at LIMIT $1
               FOR UPDATE SKIP LOCKED""",
            limit,
        )
        if not rows:
            return 0
        pipe = redis.pipeline(transaction=False)
        for r in rows:
            pipe.xadd(s.stream, {"payload": r["payload"]})
        await pipe.execute()
        await db.execute(
            "UPDATE outbox SET published_at = now() WHERE event_id = ANY($1::uuid[])",
            [r["event_id"] for r in rows],
        )
        return len(rows)
