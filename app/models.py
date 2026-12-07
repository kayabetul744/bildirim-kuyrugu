from datetime import datetime
from enum import StrEnum
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator

Name = Field(min_length=1, max_length=64)


class EventType(StrEnum):
    like = "like"
    comment = "comment"
    follow = "follow"


class Event(BaseModel):
    """Başka bir servisin bildirdiği olay. event_id tekrar gönderimde aynı kalmalıdır."""

    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={
            "example": {
                "event_id": "7f1c1d8e-2d0c-4d55-9f0a-6a3f5f0f1c11",
                "type": "like",
                "actor": "can",
                "recipient": "ada",
                "subject": "gonderi-42",
            }
        },
    )

    event_id: UUID
    type: EventType
    actor: str = Name
    recipient: str = Name
    subject: str = Name

    @model_validator(mode="after")
    def not_self(self):
        if self.actor == self.recipient:
            raise ValueError("kişi kendine bildirim gönderemez")
        return self


class Notification(BaseModel):
    id: int
    type: EventType
    subject: str
    message: str
    actors: int
    read: bool
    updated_at: datetime


class NotificationPage(BaseModel):
    data: list[Notification]
    next_cursor: str | None


class UnreadCount(BaseModel):
    unread: int


class ReadRequest(BaseModel):
    ids: list[int] = Field(min_length=1, max_length=100)


class QueueState(BaseModel):
    outbox_waiting: int
    stream_length: int
    in_progress: int
    dead: int


class DeadLetter(BaseModel):
    id: str
    payload: str
    error: str
    attempts: int
