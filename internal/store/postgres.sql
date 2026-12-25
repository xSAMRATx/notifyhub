-- NotifyHub Postgres schema. Applied automatically at startup when
-- DATABASE_URL is set; kept here so it can also be reviewed/run manually.
CREATE TABLE IF NOT EXISTS notifications (
    id              TEXT PRIMARY KEY,
    channel         TEXT NOT NULL,
    recipient       TEXT NOT NULL,
    subject         TEXT NOT NULL DEFAULT '',
    body            TEXT NOT NULL,
    status          TEXT NOT NULL,
    priority        INT  NOT NULL DEFAULT 0,
    attempts        JSONB NOT NULL DEFAULT '[]',
    max_attempts    INT  NOT NULL DEFAULT 5,
    next_attempt_at TIMESTAMPTZ NOT NULL,
    idempotency_key TEXT UNIQUE,
    metadata        JSONB,
    webhook_secret  TEXT NOT NULL DEFAULT '',
    created_at      TIMESTAMPTZ NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL,
    delivered_at    TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS idx_notifications_due
    ON notifications (status, next_attempt_at);
CREATE INDEX IF NOT EXISTS idx_notifications_created
    ON notifications (created_at DESC);

CREATE TABLE IF NOT EXISTS templates (
    id         TEXT PRIMARY KEY,
    name       TEXT NOT NULL,
    subject    TEXT NOT NULL DEFAULT '',
    body       TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);
