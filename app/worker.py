"""Akıştaki olayları okur ve bildirime çevirir.

Teslim garantisi "en az bir kez"dir. processed_events tablosu bunu etki olarak
"tam bir kez"e çevirir: olay izi ve bildirim aynı veritabanı işleminde yazılır.
"""

import logging

import asyncpg
from redis.asyncio import Redis

from .config import Settings
from .models import Event

log = logging.getLogger("worker")


async def handle(pool: asyncpg.Pool, redis: Redis, payload: str) -> bool:
    """Olayı bir kez uygular. Daha önce işlendiyse False döner."""
    event = Event.model_validate_json(payload)
    async with pool.acquire() as db, db.transaction():
        is_new = await db.fetchval(
            "INSERT INTO processed_events (event_id) VALUES ($1) ON CONFLICT DO NOTHING RETURNING true",
            event.event_id,
        )
        if not is_new:
            return False
        notification_id = await db.fetchval(
            """INSERT INTO notifications (recipient, type, subject, last_actor)
               VALUES ($1, $2, $3, $4)
               ON CONFLICT (recipient, type, subject) WHERE read_at IS NULL
               DO UPDATE SET last_actor = EXCLUDED.last_actor, updated_at = now()
               RETURNING id""",
            event.recipient, event.type, event.subject, event.actor,
        )  # fmt: skip
        # Aynı kişi iki kez yorum yazarsa kişi sayısı artmaz.
        await db.execute(
            """WITH yeni AS (
                 INSERT INTO notification_actors (notification_id, actor) VALUES ($1, $2)
                 ON CONFLICT DO NOTHING RETURNING 1
               )
               UPDATE notifications SET actors = actors + (SELECT count(*) FROM yeni) WHERE id = $1""",
            notification_id, event.actor,
        )  # fmt: skip
    await redis.delete(f"unread:{event.recipient}")
    return True


class Worker:
    def __init__(self, pool: asyncpg.Pool, redis: Redis, s: Settings, name: str, handler=handle):
        self.pool, self.redis, self.s, self.name, self.handler = pool, redis, s, name, handler

    async def run_once(self, count: int = 50, block_ms: int = 1000) -> int:
        """Önce vakti gelen başarısız işleri, sonra yeni işleri alır."""
        messages = await self._reclaim(count)
        if not messages:
            res = await self.redis.xreadgroup(
                self.s.group, self.name, {self.s.stream: ">"}, count=count, block=block_ms or None
            )
            messages = [(mid, fields, 1) for _, batch in res for mid, fields in batch]
        for mid, fields, attempt in messages:
            await self._process(mid, fields, attempt)
        return len(messages)

    async def _reclaim(self, count: int):
        """Onaylanmamış işleri devralır: işçi çökmüş ya da iş hata vermiştir."""
        pending = await self.redis.xpending_range(self.s.stream, self.s.group, "-", "+", count)
        out = []
        for p in pending:
            wait = self.s.retry_base_ms * 2 ** (p["times_delivered"] - 1)
            if p["time_since_delivered"] < wait:
                continue
            # min_idle_time sayesinde iki işçiden yalnızca biri devralabilir.
            for mid, fields in await self.redis.xclaim(
                self.s.stream, self.s.group, self.name, wait, [p["message_id"]]
            ):
                out.append((mid, fields, p["times_delivered"] + 1))
        return out

    async def _process(self, mid: str, fields: dict, attempt: int) -> None:
        try:
            await self.handler(self.pool, self.redis, fields.get("payload", ""))
        except Exception as e:  # tek bozuk olay bütün kuyruğu durdurmamalı
            log.warning("olay işlenemedi: %s (deneme %d): %s", mid, attempt, type(e).__name__)
            # Biçimi bozuk olay beklemekle düzelmez, yeniden denenmez.
            if attempt < self.s.max_attempts and not isinstance(e, ValueError):
                return
            await self._finish(mid, dead={**fields, "error": str(e)[:500], "attempts": attempt})
            return
        await self._finish(mid)

    async def _finish(self, mid: str, dead: dict | None = None) -> None:
        pipe = self.redis.pipeline(transaction=True)
        if dead:
            pipe.xadd(self.s.dead_stream, dead)
        pipe.xack(self.s.stream, self.s.group, mid)
        pipe.xdel(self.s.stream, mid)
        await pipe.execute()
