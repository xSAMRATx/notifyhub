-- NotifyHub Postgres schema. Applied automatically at startup when
-- DATABASE_URL is set; kept here so it can also be reviewed/run manually.
-- The ALTER/CREATE INDEX statements below also upgrade databases created
-- by older versions in place (they are no-ops on a fresh database).
CREATE TABLE IF NOT EXISTS notifications (
    id              TEXT PRIMARY KEY,
    owner           TEXT NOT NULL DEFAULT '',
    channel         TEXT NOT NULL,
    recipient       TEXT NOT NULL,
    subject         TEXT NOT NULL DEFAULT '',
    body            TEXT NOT NULL,
    status          TEXT NOT NULL,
    priority        INT  NOT NULL DEFAULT 0,
    attempts        JSONB NOT NULL DEFAULT '[]',
    max_attempts    INT  NOT NULL DEFAULT 5,
    next_attempt_at TIMESTAMPTZ NOT NULL,
    idempotency_key TEXT,
    metadata        JSONB,
    webhook_secret  TEXT NOT NULL DEFAULT '',
    created_at      TIMESTAMPTZ NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL,
    delivered_at    TIMESTAMPTZ
);
-- Owner isolation + per-owner idempotency (older versions had a global
-- UNIQUE on idempotency_key and no owner column).
ALTER TABLE notifications ADD COLUMN IF NOT EXISTS owner TEXT NOT NULL DEFAULT '';
ALTER TABLE notifications DROP CONSTRAINT IF EXISTS notifications_idempotency_key_key;
CREATE UNIQUE INDEX IF NOT EXISTS idx_notifications_owner_idempotency
    ON notifications (owner, idempotency_key);
CREATE INDEX IF NOT EXISTS idx_notifications_due
    ON notifications (status, next_attempt_at);
CREATE INDEX IF NOT EXISTS idx_notifications_created
    ON notifications (owner, created_at DESC);

CREATE TABLE IF NOT EXISTS templates (
    id         TEXT PRIMARY KEY,
    owner      TEXT NOT NULL DEFAULT '',
    name       TEXT NOT NULL,
    subject    TEXT NOT NULL DEFAULT '',
    body       TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);
ALTER TABLE templates ADD COLUMN IF NOT EXISTS owner TEXT NOT NULL DEFAULT '';
