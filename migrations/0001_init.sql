-- Notify Gateway - initial schema

-- ---------------------------------------------------------------------------
-- Admin users (web admin)
-- ---------------------------------------------------------------------------
CREATE TABLE admin_users (
    id            BIGSERIAL PRIMARY KEY,
    username      TEXT NOT NULL UNIQUE,
    password_hash TEXT NOT NULL,
    role          TEXT NOT NULL DEFAULT 'admin' CHECK (role IN ('admin', 'operator', 'viewer')),
    enabled       BOOLEAN NOT NULL DEFAULT TRUE,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------------
-- Client applications: internal systems allowed to send through the gateway.
-- Every request (REST or broker) is attributed to a client so that the admin
-- always knows WHO sent WHAT to WHERE.
-- ---------------------------------------------------------------------------
CREATE TABLE clients (
    id                  BIGSERIAL PRIMARY KEY,
    code                TEXT NOT NULL UNIQUE,          -- e.g. "core-banking", "crm"
    name                TEXT NOT NULL,
    description         TEXT,
    api_key_prefix      TEXT,                          -- first chars of the key, for display
    api_key_hash        TEXT UNIQUE,                   -- sha256(api key), hex
    allowed_channels    TEXT[] NOT NULL DEFAULT '{}',  -- empty = all channels
    allowed_accounts    TEXT[] NOT NULL DEFAULT '{}',  -- account codes, empty = all
    allowed_templates   TEXT[] NOT NULL DEFAULT '{}',  -- template codes, empty = all
    allow_raw_content   BOOLEAN NOT NULL DEFAULT FALSE,-- FALSE = must use a template (anti data-leak)
    ip_allowlist        TEXT[] NOT NULL DEFAULT '{}',  -- CIDR / IP, empty = any (REST only)
    rate_limit_per_min  INT,                           -- NULL = unlimited
    max_recipients      INT NOT NULL DEFAULT 100,      -- per request
    enabled             BOOLEAN NOT NULL DEFAULT TRUE,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------------
-- Channel accounts: credentials used to send (bot tokens, SMTP, SMS API...)
-- Secrets are stored AES-256-GCM encrypted with MASTER_KEY.
-- ---------------------------------------------------------------------------
CREATE TABLE channel_accounts (
    id                 BIGSERIAL PRIMARY KEY,
    code               TEXT NOT NULL UNIQUE,
    name               TEXT NOT NULL,
    channel            TEXT NOT NULL CHECK (channel IN ('telegram', 'zalo', 'viber', 'email', 'sms')),
    provider           TEXT NOT NULL,
    config             JSONB NOT NULL DEFAULT '{}'::jsonb,
    secrets_enc        TEXT,
    is_default         BOOLEAN NOT NULL DEFAULT FALSE,
    enabled            BOOLEAN NOT NULL DEFAULT TRUE,
    rate_limit_per_sec INT,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX channel_accounts_one_default ON channel_accounts (channel) WHERE is_default;

-- ---------------------------------------------------------------------------
-- Templates (minijinja / Jinja2 syntax)
-- ---------------------------------------------------------------------------
CREATE TABLE templates (
    id                   BIGSERIAL PRIMARY KEY,
    code                 TEXT NOT NULL,
    channel              TEXT NOT NULL CHECK (channel IN ('telegram', 'zalo', 'viber', 'email', 'sms')),
    name                 TEXT NOT NULL,
    subject              TEXT,
    body                 TEXT NOT NULL,
    format               TEXT NOT NULL DEFAULT 'text' CHECK (format IN ('text', 'html', 'markdown')),
    provider_template_id TEXT,              -- e.g. Zalo ZNS template_id
    sample_data          JSONB NOT NULL DEFAULT '{}'::jsonb,
    enabled              BOOLEAN NOT NULL DEFAULT TRUE,
    version              INT NOT NULL DEFAULT 1,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (code, channel)
);

-- ---------------------------------------------------------------------------
-- Notifications: one row per (request, recipient). Also acts as the job queue.
-- status: pending -> processing -> sent | retrying -> ... | failed | cancelled
-- ---------------------------------------------------------------------------
CREATE TABLE notifications (
    id                  UUID PRIMARY KEY,
    request_id          TEXT NOT NULL,
    idempotency_key     TEXT NOT NULL UNIQUE,
    client_code         TEXT,
    source              TEXT NOT NULL,          -- api | kafka:<topic> | rabbitmq:<queue>
    source_ip           TEXT,
    channel             TEXT NOT NULL,
    account_code        TEXT,                   -- requested account (NULL = default)
    account_id          BIGINT REFERENCES channel_accounts (id) ON DELETE SET NULL,
    template_code       TEXT,
    recipient           TEXT NOT NULL,
    subject             TEXT,                   -- final (rendered) subject
    body                TEXT,                   -- final (rendered) body
    format              TEXT NOT NULL DEFAULT 'text',
    data                JSONB NOT NULL DEFAULT '{}'::jsonb,
    metadata            JSONB NOT NULL DEFAULT '{}'::jsonb,
    priority            SMALLINT NOT NULL DEFAULT 5,
    status              TEXT NOT NULL DEFAULT 'pending'
                        CHECK (status IN ('pending', 'processing', 'retrying', 'sent', 'failed', 'cancelled')),
    attempts            INT NOT NULL DEFAULT 0,
    max_attempts        INT NOT NULL DEFAULT 5,
    send_at             TIMESTAMPTZ,
    next_attempt_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    locked_until        TIMESTAMPTZ,
    last_error          TEXT,
    provider_message_id TEXT,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    sent_at             TIMESTAMPTZ
);
CREATE INDEX notifications_due_idx ON notifications (priority, next_attempt_at)
    WHERE status IN ('pending', 'retrying');
CREATE INDEX notifications_stuck_idx ON notifications (locked_until) WHERE status = 'processing';
CREATE INDEX notifications_created_idx ON notifications (created_at DESC);
CREATE INDEX notifications_status_created_idx ON notifications (status, created_at DESC);
CREATE INDEX notifications_channel_created_idx ON notifications (channel, created_at DESC);
CREATE INDEX notifications_request_idx ON notifications (request_id);
CREATE INDEX notifications_recipient_idx ON notifications (recipient);
CREATE INDEX notifications_client_idx ON notifications (client_code, created_at DESC);

CREATE TABLE notification_attempts (
    id              BIGSERIAL PRIMARY KEY,
    notification_id UUID NOT NULL REFERENCES notifications (id) ON DELETE CASCADE,
    attempt_no      INT NOT NULL,
    account_id      BIGINT,
    success         BOOLEAN NOT NULL,
    retryable       BOOLEAN NOT NULL DEFAULT FALSE,
    error           TEXT,
    response        TEXT,
    duration_ms     INT NOT NULL DEFAULT 0,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX notification_attempts_notif_idx ON notification_attempts (notification_id);

-- ---------------------------------------------------------------------------
-- Rejected inbound messages (invalid JSON, policy violation...)
-- ---------------------------------------------------------------------------
CREATE TABLE inbound_rejects (
    id          BIGSERIAL PRIMARY KEY,
    source      TEXT NOT NULL,
    client_code TEXT,
    source_ip   TEXT,
    raw         TEXT NOT NULL,
    error       TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX inbound_rejects_created_idx ON inbound_rejects (created_at DESC);

-- ---------------------------------------------------------------------------
-- Audit log of admin actions (who changed which config)
-- ---------------------------------------------------------------------------
CREATE TABLE audit_logs (
    id          BIGSERIAL PRIMARY KEY,
    actor       TEXT NOT NULL,
    action      TEXT NOT NULL,
    entity      TEXT NOT NULL,
    entity_id   TEXT,
    detail      JSONB NOT NULL DEFAULT '{}'::jsonb,
    ip          TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX audit_logs_created_idx ON audit_logs (created_at DESC);
