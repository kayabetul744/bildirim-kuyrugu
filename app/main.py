import base64
import binascii
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Annotated

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request

from .config import settings
from .models import DeadLetter, Event, Notification, NotificationPage, QueueState, ReadRequest, UnreadCount
from .resources import open_db, open_redis

UNREAD_TTL = 60
VERBS = {"like": "gönderini beğendi", "comment": "gönderine yorum yaptı", "follow": "seni takip etti"}


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.db, app.state.redis = await open_db(settings), await open_redis(settings)
    yield
    await app.state.redis.aclose()
    await app.state.db.close()


app = FastAPI(
    title="Bildirim Kuyruğu API",
    version="1.0.0",
    description="Olayları kuyruğa alır, tek bildirimde toplar ve kullanıcıya sunar.",
    lifespan=lifespan,
)


def current_user(x_user: Annotated[str, Header(min_length=1, max_length=64)]) -> str:
    """Kimliği API geçidi doğrular ve bu başlığı ekler."""
    return x_user


User = Annotated[str, Depends(current_user)]


@app.post("/v1/events", status_code=202, tags=["Olaylar"], summary="Olayı kuyruğa alır")
async def publish(event: Event, request: Request) -> dict[str, bool]:
    # Yalnızca veritabanına yazılır: Redis kapalıyken de olay kabul edilir.
    queued = await request.app.state.db.fetchval(
        "INSERT INTO outbox (event_id, payload) VALUES ($1, $2) ON CONFLICT DO NOTHING RETURNING true",
        event.event_id, event.model_dump_json(),
    )  # fmt: skip
    return {"duplicate": not queued}


def encode_cursor(row) -> str:
    return base64.urlsafe_b64encode(f"{row['updated_at'].isoformat()}|{row['id']}".encode()).decode()


def decode_cursor(cursor: str) -> tuple[datetime, int]:
    try:
        at, id_ = base64.urlsafe_b64decode(cursor).decode().split("|")
        return datetime.fromisoformat(at), int(id_)
    except (ValueError, binascii.Error):
        raise HTTPException(422, "cursor geçersiz") from None


def message(row) -> str:
    others = row["actors"] - 1
    who = row["last_actor"] + (f" ve {others} kişi daha" if others > 0 else "")
    return f"{who} {VERBS[row['type']]}"


@app.get("/v1/notifications", tags=["Bildirimler"], summary="Bildirimleri yeniden eskiye listeler")
async def list_notifications(
    request: Request, user: User, cursor: str | None = None, limit: Annotated[int, Query(ge=1, le=100)] = 20
) -> NotificationPage:
    at, last_id = decode_cursor(cursor) if cursor else (None, None)
    rows = await request.app.state.db.fetch(
        """SELECT id, type, subject, last_actor, actors, updated_at, read_at FROM notifications
           WHERE recipient = $1 AND ($2::timestamptz IS NULL OR (updated_at, id) < ($2, $3::bigint))
           ORDER BY updated_at DESC, id DESC LIMIT $4""",
        user, at, last_id, limit + 1,
    )  # fmt: skip
    page = rows[:limit]
    return NotificationPage(
        data=[
            Notification(
                id=r["id"], type=r["type"], subject=r["subject"], message=message(r),
                actors=r["actors"], read=r["read_at"] is not None, updated_at=r["updated_at"],
            )
            for r in page
        ],  # fmt: skip
        next_cursor=encode_cursor(page[-1]) if len(rows) > limit else None,
    )


@app.get("/v1/notifications/unread-count", tags=["Bildirimler"], summary="Okunmamış sayısı (Redis önbellekli)")
async def unread_count(request: Request, user: User) -> UnreadCount:
    redis, key = request.app.state.redis, f"unread:{user}"
    cached = await redis.get(key)
    if cached is not None:
        return UnreadCount(unread=int(cached))
    n = await request.app.state.db.fetchval(
        "SELECT count(*) FROM notifications WHERE recipient = $1 AND read_at IS NULL", user
    )
    await redis.set(key, n, ex=UNREAD_TTL)
    return UnreadCount(unread=n)


@app.post("/v1/notifications/read", tags=["Bildirimler"], summary="Seçilen bildirimleri okundu yapar")
async def mark_read(body: ReadRequest, request: Request, user: User) -> dict[str, int]:
    rows = await request.app.state.db.fetch(
        """UPDATE notifications SET read_at = now()
           WHERE id = ANY($1::bigint[]) AND recipient = $2 AND read_at IS NULL RETURNING id""",
        body.ids, user,
    )  # fmt: skip
    await request.app.state.redis.delete(f"unread:{user}")
    return {"updated": len(rows)}


# Aşağıdaki uç noktalar iç ağ içindir; API geçidi dışarıya açmaz.


@app.get("/internal/queue", tags=["İşletim"], summary="Kuyruğun anlık durumu")
async def queue_state(request: Request) -> QueueState:
    redis = request.app.state.redis
    pending = await redis.xpending(settings.stream, settings.group)
    return QueueState(
        outbox_waiting=await request.app.state.db.fetchval("SELECT count(*) FROM outbox WHERE published_at IS NULL"),
        stream_length=await redis.xlen(settings.stream),
        in_progress=pending["pending"],
        dead=await redis.xlen(settings.dead_stream),
    )


@app.get("/internal/dead-letters", tags=["İşletim"], summary="İşlenemeyen olaylar")
async def dead_letters(request: Request) -> list[DeadLetter]:
    rows = await request.app.state.redis.xrevrange(settings.dead_stream, count=50)
    return [DeadLetter(id=mid, payload=f.get("payload", ""), error=f["error"], attempts=f["attempts"]) for mid, f in rows]


@app.post("/internal/dead-letters/{mid}/replay", status_code=202, tags=["İşletim"], summary="Olayı yeniden kuyruğa koyar")
async def replay(mid: str, request: Request) -> dict[str, str]:
    redis = request.app.state.redis
    rows = await redis.xrange(settings.dead_stream, mid, mid)
    if not rows:
        raise HTTPException(404, "kayıt bulunamadı")
    pipe = redis.pipeline(transaction=True)
    pipe.xadd(settings.stream, {"payload": rows[0][1].get("payload", "")})
    pipe.xdel(settings.dead_stream, mid)
    new_id, _ = await pipe.execute()
    return {"id": new_id}


@app.get("/healthz", tags=["İşletim"], summary="Servis ayakta mı?")
async def health(request: Request) -> dict[str, str]:
    await request.app.state.db.fetchval("SELECT 1")
    return {"status": "ok"}
