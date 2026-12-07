"""Outbox'a olay yükler ve kuyruğun boşalma süresini ölçer.

docker compose up -d --scale worker=4 && docker compose run --rm bench
"""

import asyncio
import json
import time
import uuid

from app.config import settings
from app.resources import open_db, open_redis

TOTAL = 20_000


async def main() -> None:
    db, redis = await open_db(settings), await open_redis(settings)
    await db.execute("TRUNCATE outbox, processed_events, notifications, notification_actors")
    rows = []
    for i in range(TOTAL):
        id_ = str(uuid.uuid4())
        event = {"event_id": id_, "type": "like", "actor": f"u{i % 997}", "recipient": f"r{i % 500}", "subject": f"g{i % 20}"}
        rows.append((id_, json.dumps(event)))
    start = time.perf_counter()
    await db.copy_records_to_table("outbox", records=rows, columns=["event_id", "payload"])
    while await db.fetchval("SELECT count(*) FROM processed_events") < TOTAL:
        await asyncio.sleep(0.05)
    took = time.perf_counter() - start
    workers = len(await redis.xinfo_consumers(settings.stream, settings.group))
    print(f"{workers} işçi: {TOTAL} olay {took:.1f} sn, saniyede {TOTAL / took:.0f} olay")


asyncio.run(main())
