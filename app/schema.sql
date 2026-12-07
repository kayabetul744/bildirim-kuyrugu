-- Olay önce buraya yazılır (transactional outbox), kuyruğa buradan taşınır.
CREATE TABLE IF NOT EXISTS outbox (
    event_id     UUID PRIMARY KEY,
    payload      JSONB NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);
-- Yalnızca bekleyen satırlar indekste: tablo büyüse de indeks küçük kalır.
CREATE INDEX IF NOT EXISTS outbox_waiting_idx ON outbox (created_at) WHERE published_at IS NULL;

-- İşlenen olayın izi. Aynı olay ikinci kez gelirse burada takılır.
CREATE TABLE IF NOT EXISTS processed_events (
    event_id     UUID PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS notifications (
    id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    recipient  TEXT NOT NULL,
    type       TEXT NOT NULL CHECK (type IN ('like', 'comment', 'follow')),
    subject    TEXT NOT NULL,
    last_actor TEXT NOT NULL,
    actors     INTEGER NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    read_at    TIMESTAMPTZ
);
-- Aynı konudaki okunmamış bildirimler tek satırda toplanır.
CREATE UNIQUE INDEX IF NOT EXISTS notifications_unread_idx
    ON notifications (recipient, type, subject) WHERE read_at IS NULL;
CREATE INDEX IF NOT EXISTS notifications_list_idx ON notifications (recipient, updated_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS notification_actors (
    notification_id BIGINT NOT NULL REFERENCES notifications (id) ON DELETE CASCADE,
    actor           TEXT NOT NULL,
    PRIMARY KEY (notification_id, actor)
);
