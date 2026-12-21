-- Notify Gateway - phase 2
-- * notifications partitioned by month (idempotency moved to notification_keys)
-- * suppressions (blacklist / opt-out), quiet hours (settings), template category
-- * account failover, channel fallback, attachments
-- * result callbacks (outbox), delivery reports
-- * template maker-checker, admin 2FA / LDAP / OIDC, settings

-- ---------------------------------------------------------------------------
-- Settings (key/value, editable from admin web)
-- ---------------------------------------------------------------------------
CREATE TABLE settings (
    key        TEXT PRIMARY KEY,
    value      JSONB NOT NULL,
    updated_by TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------------
-- Suppressions: blacklist / opt-out. channel NULL = every channel.
-- ---------------------------------------------------------------------------
CREATE TABLE suppressions (
    id          BIGSERIAL PRIMARY KEY,
    channel     TEXT CHECK (channel IS NULL OR channel IN ('telegram', 'zalo', 'viber', 'email', 'sms')),
    recipient   TEXT NOT NULL,
    reason      TEXT,
    source      TEXT NOT NULL DEFAULT 'admin',   -- admin | client:<code> | import
    created_by  TEXT,
    expires_at  TIMESTAMPTZ,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX suppressions_uniq ON suppressions (COALESCE(channel, '*'), recipient);
CREATE INDEX suppressions_recipient_idx ON suppressions (recipient);

-- ---------------------------------------------------------------------------
-- Templates: category (quiet hours apply to marketing) + maker-checker
-- ---------------------------------------------------------------------------
ALTER TABLE templates
    ADD COLUMN category        TEXT NOT NULL DEFAULT 'transactional'
                               CHECK (category IN ('transactional', 'marketing')),
    -- 'approved' = live version usable; 'pending' = new template never approved
    ADD COLUMN approval_status TEXT NOT NULL DEFAULT 'approved'
                               CHECK (approval_status IN ('approved', 'pending')),
    ADD COLUMN pending_changes JSONB,          -- edit waiting for approval
    ADD COLUMN pending_by      TEXT,
    ADD COLUMN pending_at      TIMESTAMPTZ,
    ADD COLUMN approved_by     TEXT,
    ADD COLUMN approved_at     TIMESTAMPTZ;

-- ---------------------------------------------------------------------------
-- Channel accounts: failover + inbound webhook token (delivery reports)
-- ---------------------------------------------------------------------------
ALTER TABLE channel_accounts
    ADD COLUMN fallback_accounts TEXT[] NOT NULL DEFAULT '{}',
    ADD COLUMN webhook_token     TEXT NOT NULL DEFAULT replace(gen_random_uuid()::text || gen_random_uuid()::text, '-', '');

-- ---------------------------------------------------------------------------
-- Clients: result callback webhook, attachments policy
-- ---------------------------------------------------------------------------
ALTER TABLE clients
    ADD COLUMN callback_url         TEXT,
    ADD COLUMN callback_secret_enc  TEXT,
    ADD COLUMN callback_events      TEXT[] NOT NULL DEFAULT '{sent,failed,delivered,seen,suppressed}',
    ADD COLUMN allow_attachments    BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN max_attachment_bytes INT NOT NULL DEFAULT 5242880;

-- ---------------------------------------------------------------------------
-- Admin users: 2FA + external auth source
-- ---------------------------------------------------------------------------
ALTER TABLE admin_users
    ADD COLUMN totp_secret_enc TEXT,
    ADD COLUMN totp_enabled    BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN auth_source     TEXT NOT NULL DEFAULT 'local' CHECK (auth_source IN ('local', 'ldap', 'oidc')),
    ADD COLUMN last_login_at   TIMESTAMPTZ;

CREATE TABLE oidc_states (
    state      TEXT PRIMARY KEY,
    nonce      TEXT NOT NULL,
    verifier   TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------------
-- Attachments (deduplicated by content hash)
-- ---------------------------------------------------------------------------
CREATE TABLE attachments (
    sha256       TEXT PRIMARY KEY,
    content      BYTEA NOT NULL,
    size_bytes   INT NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_used_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------------
-- Notifications: rebuild as a table partitioned by month on created_at.
-- Idempotency keys live in a small unpartitioned table (a unique constraint
-- on a partitioned table must include the partition key).
-- ---------------------------------------------------------------------------
CREATE TABLE notification_keys (
    idempotency_key TEXT PRIMARY KEY,
    notification_id UUID NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX notification_keys_created_idx ON notification_keys (created_at);
INSERT INTO notification_keys (idempotency_key, notification_id, created_at)
    SELECT idempotency_key, id, created_at FROM notifications;

ALTER TABLE notification_attempts DROP CONSTRAINT notification_attempts_notification_id_fkey;
ALTER TABLE notifications RENAME TO notifications_v1;
ALTER INDEX notifications_pkey RENAME TO notifications_v1_pkey;
DROP INDEX notifications_due_idx, notifications_stuck_idx, notifications_created_idx,
           notifications_status_created_idx, notifications_channel_created_idx,
           notifications_request_idx, notifications_recipient_idx, notifications_client_idx;
ALTER TABLE notifications_v1 DROP CONSTRAINT notifications_idempotency_key_key;

CREATE TABLE notifications (
    id                  UUID NOT NULL,
    request_id          TEXT NOT NULL,
    idempotency_key     TEXT NOT NULL,
    client_code         TEXT,
    source              TEXT NOT NULL,
    source_ip           TEXT,
    channel             TEXT NOT NULL,
    account_code        TEXT,
    account_id          BIGINT,
    template_code       TEXT,
    recipient           TEXT NOT NULL,
    subject             TEXT,
    body                TEXT,
    format              TEXT NOT NULL DEFAULT 'text',
    data                JSONB NOT NULL DEFAULT '{}'::jsonb,
    metadata            JSONB NOT NULL DEFAULT '{}'::jsonb,
    priority            SMALLINT NOT NULL DEFAULT 5,
    status              TEXT NOT NULL DEFAULT 'pending'
                        CHECK (status IN ('pending', 'processing', 'retrying', 'sent', 'failed', 'cancelled', 'suppressed')),
    attempts            INT NOT NULL DEFAULT 0,
    max_attempts        INT NOT NULL DEFAULT 5,
    send_at             TIMESTAMPTZ,
    next_attempt_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    locked_until        TIMESTAMPTZ,
    last_error          TEXT,
    provider_message_id TEXT,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    sent_at             TIMESTAMPTZ,
    -- phase 2
    category            TEXT NOT NULL DEFAULT 'transactional',
    attachments         JSONB NOT NULL DEFAULT '[]'::jsonb,   -- [{name, content_type, sha256, size}]
    fallback            JSONB NOT NULL DEFAULT '[]'::jsonb,   -- remaining fallback chain
    parent_id           UUID,                                  -- the notification this one falls back from
    delivery_status     TEXT,                                  -- delivered | seen | undelivered (provider report)
    delivered_at        TIMESTAMPTZ,
    seen_at             TIMESTAMPTZ,
    PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);

CREATE TABLE notifications_default PARTITION OF notifications DEFAULT;

-- Monthly partitions from the oldest existing row to 2 months ahead.
CREATE OR REPLACE FUNCTION notify_ensure_partition(month_start DATE) RETURNS VOID AS $$
DECLARE
    m   DATE := date_trunc('month', month_start)::date;
    nm  TEXT := 'notifications_' || to_char(m, 'YYYY_MM');
BEGIN
    IF to_regclass(nm) IS NULL THEN
        EXECUTE format('CREATE TABLE %I PARTITION OF notifications FOR VALUES FROM (%L) TO (%L)',
                       nm, m, (m + INTERVAL '1 month')::date);
    END IF;
END;
$$ LANGUAGE plpgsql;

DO $$
DECLARE
    m DATE := date_trunc('month', COALESCE((SELECT min(created_at) FROM notifications_v1), now()))::date;
BEGIN
    WHILE m <= (date_trunc('month', now()) + INTERVAL '2 months')::date LOOP
        PERFORM notify_ensure_partition(m);
        m := (m + INTERVAL '1 month')::date;
    END LOOP;
END $$;

INSERT INTO notifications (id, request_id, idempotency_key, client_code, source, source_ip, channel, account_code,
        account_id, template_code, recipient, subject, body, format, data, metadata, priority, status, attempts,
        max_attempts, send_at, next_attempt_at, locked_until, last_error, provider_message_id, created_at,
        updated_at, sent_at)
    SELECT id, request_id, idempotency_key, client_code, source, source_ip, channel, account_code,
        account_id, template_code, recipient, subject, body, format, data, metadata, priority, status, attempts,
        max_attempts, send_at, next_attempt_at, locked_until, last_error, provider_message_id, created_at,
        updated_at, sent_at
    FROM notifications_v1;
DROP TABLE notifications_v1;

CREATE INDEX notifications_due_idx ON notifications (priority, next_attempt_at)
    WHERE status IN ('pending', 'retrying');
CREATE INDEX notifications_stuck_idx ON notifications (locked_until) WHERE status = 'processing';
CREATE INDEX notifications_created_idx ON notifications (created_at DESC);
CREATE INDEX notifications_status_created_idx ON notifications (status, created_at DESC);
CREATE INDEX notifications_channel_created_idx ON notifications (channel, created_at DESC);
CREATE INDEX notifications_request_idx ON notifications (request_id);
CREATE INDEX notifications_recipient_idx ON notifications (recipient);
CREATE INDEX notifications_client_idx ON notifications (client_code, created_at DESC);
CREATE INDEX notifications_provider_msg_idx ON notifications (provider_message_id) WHERE provider_message_id IS NOT NULL;

CREATE INDEX notification_attempts_created_idx ON notification_attempts (created_at);

-- ---------------------------------------------------------------------------
-- Result events outbox: webhook to the client + publish to Kafka/RabbitMQ
-- ---------------------------------------------------------------------------
CREATE TABLE result_events (
    id              BIGSERIAL PRIMARY KEY,
    notification_id UUID NOT NULL,
    client_code     TEXT,
    event           TEXT NOT NULL,           -- sent | failed | delivered | seen | suppressed | cancelled
    payload         JSONB NOT NULL,
    status          TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'done', 'failed')),
    attempts        INT NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_error      TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX result_events_due_idx ON result_events (next_attempt_at) WHERE status = 'pending';
CREATE INDEX result_events_created_idx ON result_events (created_at);

-- ---------------------------------------------------------------------------
-- Delivery reports received from providers (raw log)
-- ---------------------------------------------------------------------------
CREATE TABLE delivery_events (
    id                  BIGSERIAL PRIMARY KEY,
    account_code        TEXT NOT NULL,
    provider            TEXT NOT NULL,
    event               TEXT NOT NULL,
    provider_message_id TEXT,
    notification_id     UUID,
    payload             JSONB NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX delivery_events_created_idx ON delivery_events (created_at DESC);

-- ---------------------------------------------------------------------------
-- Telegram user sessions (MTProto), encrypted
-- ---------------------------------------------------------------------------
CREATE TABLE telegram_sessions (
    account_id  BIGINT PRIMARY KEY REFERENCES channel_accounts (id) ON DELETE CASCADE,
    session_enc TEXT NOT NULL,
    user_info   JSONB NOT NULL DEFAULT '{}'::jsonb,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
