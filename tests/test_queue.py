"""Testler gerçek PostgreSQL ve Redis üzerinde çalışır: docker compose run --rm test"""

import asyncio
import dataclasses
import json
import uuid

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from app.config import settings
from app.main import app
from app.relay import relay_once
from app.worker import Worker, handle

FAST = dataclasses.replace(settings, retry_base_ms=20, max_attempts=3)


@pytest_asyncio.fixture
async def env():
    async with app.router.lifespan_context(app):
        db, redis = app.state.db, app.state.redis
        await db.execute("TRUNCATE outbox, processed_events, notifications, notification_actors RESTART IDENTITY")
        await redis.flushdb()
        await redis.xgroup_create(settings.stream, settings.group, id="0", mkstream=True)
        async with AsyncClient(transport=ASGITransport(app), base_url="http://test") as client:
            yield client, db, redis


def event(actor="can", recipient="ada", type="like", subject="g1", id=None):
    return {"event_id": id or str(uuid.uuid4()), "type": type, "actor": actor, "recipient": recipient, "subject": subject}


async def drain(db, redis, *workers):
    while await relay_once(db, redis, FAST):
        pass
    while await redis.xlen(FAST.stream):
        await asyncio.gather(*(w.run_once(block_ms=10) for w in workers))


async def notifications(client, user="ada", **params):
    res = await client.get("/v1/notifications", headers={"X-User": user}, params=params)
    assert res.status_code == 200
    return res.json()


async def test_likes_are_grouped_into_one_notification(env):
    client, db, redis = env
    for actor in ("can", "ece", "can", "efe"):
        assert (await client.post("/v1/events", json=event(actor))).status_code == 202
    await drain(db, redis, Worker(db, redis, FAST, "w1"))
    (n,) = (await notifications(client))["data"]
    assert n["actors"] == 3
    assert n["message"] == "efe ve 2 kişi daha gönderini beğendi"


async def test_duplicate_event_has_single_effect(env):
    client, db, redis = env
    e = event()
    assert (await client.post("/v1/events", json=e)).json() == {"duplicate": False}
    assert (await client.post("/v1/events", json=e)).json() == {"duplicate": True}
    # Taşıyıcı akışa yazıp "taşındı" diyemeden çöktü: aynı olay akışta iki kez.
    await redis.xadd(FAST.stream, {"payload": json.dumps(e)})
    await drain(db, redis, Worker(db, redis, FAST, "w1"))
    assert await db.fetchval("SELECT count(*) FROM processed_events") == 1
    assert (await notifications(client))["data"][0]["actors"] == 1


async def test_crashed_worker_loses_nothing(env):
    client, db, redis = env
    for i in range(20):
        await client.post("/v1/events", json=event(f"u{i}"))
    await relay_once(db, redis, FAST)
    # Birinci işçi 20 olayı aldı, yarısını yazdı ve hiçbirini onaylamadan çöktü.
    ((_, batch),) = await redis.xreadgroup(FAST.group, "coken", {FAST.stream: ">"}, count=20)
    for _, fields in batch[:10]:
        await handle(db, redis, fields["payload"])
    await asyncio.sleep(0.05)
    await drain(db, redis, Worker(db, redis, FAST, "yedek"))
    assert (await notifications(client))["data"][0]["actors"] == 20


async def test_parallel_workers_count_exactly(env):
    client, db, redis = env
    rows = [event(f"u{i % 100}", f"alan{i % 5}", subject=f"g{i % 3}") for i in range(1500)]
    await db.executemany("INSERT INTO outbox (event_id, payload) VALUES ($1, $2)", [(r["event_id"], json.dumps(r)) for r in rows])
    await drain(db, redis, *(Worker(db, redis, FAST, f"w{i}") for i in range(6)))
    expected = {}
    for r in rows:
        expected.setdefault((r["recipient"], r["subject"]), set()).add(r["actor"])
    got = {(r["recipient"], r["subject"]): r["actors"] for r in await db.fetch("SELECT * FROM notifications")}
    assert got == {k: len(v) for k, v in expected.items()}


async def test_temporary_error_is_retried(env):
    client, db, redis = env
    calls = []

    async def flaky(*args):
        calls.append(asyncio.get_running_loop().time())
        if len(calls) < 3:
            raise ConnectionError("veritabanı yeniden başlıyor")
        return await handle(*args)

    await client.post("/v1/events", json=event())
    await drain(db, redis, Worker(db, redis, FAST, "w1", flaky))
    assert len(calls) == 3
    assert calls[2] - calls[1] > calls[1] - calls[0] >= 0.02, "bekleme her denemede uzamalı"
    assert len((await notifications(client))["data"]) == 1


async def test_poison_event_goes_to_dead_letters_and_can_be_replayed(env):
    client, db, redis = env

    async def broken(*_):
        raise RuntimeError("hata")

    await client.post("/v1/events", json=event())
    await drain(db, redis, Worker(db, redis, FAST, "w1", broken))
    (dead,) = (await client.get("/internal/dead-letters")).json()
    assert (dead["attempts"], dead["error"]) == (3, "hata")

    assert (await client.post(f"/internal/dead-letters/{dead['id']}/replay")).status_code == 202
    await drain(db, redis, Worker(db, redis, FAST, "w2"))
    assert len((await notifications(client))["data"]) == 1
    assert (await client.get("/internal/queue")).json() == {"outbox_waiting": 0, "stream_length": 0, "in_progress": 0, "dead": 0}


async def test_malformed_event_is_not_retried(env):
    client, db, redis = env
    await redis.xadd(FAST.stream, {"payload": "{bozuk"})
    await drain(db, redis, Worker(db, redis, FAST, "w1"))
    (dead,) = (await client.get("/internal/dead-letters")).json()
    assert dead["attempts"] == 1


async def test_read_starts_a_new_group_and_updates_count(env):
    client, db, redis = env
    worker, ada = Worker(db, redis, FAST, "w1"), {"X-User": "ada"}
    unread = lambda: client.get("/v1/notifications/unread-count", headers=ada)  # noqa: E731
    await client.post("/v1/events", json=event("can"))
    await drain(db, redis, worker)
    assert (await unread()).json() == {"unread": 1}
    (n,) = (await notifications(client))["data"]

    other = await client.post("/v1/notifications/read", json={"ids": [n["id"]]}, headers={"X-User": "can"})
    assert other.json() == {"updated": 0}, "başkasının bildirimi değiştirilemez"
    assert (await client.post("/v1/notifications/read", json={"ids": [n["id"]]}, headers=ada)).json() == {"updated": 1}
    assert (await unread()).json() == {"unread": 0}

    await client.post("/v1/events", json=event("ece"))
    await drain(db, redis, worker)
    assert (await unread()).json() == {"unread": 1}
    assert [x["message"] for x in (await notifications(client))["data"]] == ["ece gönderini beğendi", "can gönderini beğendi"]


async def test_cursor_returns_everything_once(env):
    client, db, redis = env
    for i in range(7):
        await client.post("/v1/events", json=event(subject=f"g{i}"))
    await drain(db, redis, Worker(db, redis, FAST, "w1"))
    seen, cursor = [], None
    while True:
        page = await notifications(client, limit=3, **({"cursor": cursor} if cursor else {}))
        seen += [n["subject"] for n in page["data"]]
        if not (cursor := page["next_cursor"]):
            break
    assert seen == [f"g{i}" for i in reversed(range(7))]


@pytest.mark.parametrize("change", [{"type": "x"}, {"actor": ""}, {"actor": "ada"}, {"event_id": "1"}, {"fazla": 1}])
async def test_invalid_events_are_rejected(env, change):
    assert (await env[0].post("/v1/events", json=event() | change)).status_code == 422
