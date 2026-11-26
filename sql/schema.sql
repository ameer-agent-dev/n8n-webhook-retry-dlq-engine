-- Project 05: Webhook Idempotency, Error-Classified DLQ & HITL Patch-and-Replay Engine
-- Isolated PostgreSQL Schema: proj05_dlq
-- Safe for repeated idempotent execution (CREATE ... IF NOT EXISTS)

CREATE SCHEMA IF NOT EXISTS proj05_dlq;

-- 1. Transactional Outbox Table (durable idempotency + FOR UPDATE SKIP LOCKED worker queue)
CREATE TABLE IF NOT EXISTS proj05_dlq.webhook_outbox (
    id                      BIGSERIAL PRIMARY KEY,
    idempotency_key         VARCHAR(255) NOT NULL UNIQUE,
    source_system           VARCHAR(100) NOT NULL DEFAULT 'webhook',
    event_type              VARCHAR(120) NOT NULL DEFAULT 'generic.event',
    target_url              TEXT NOT NULL DEFAULT 'http://proj05-mock-downstream:8105/deliver',
    payload                 JSONB NOT NULL,
    payload_sha256          VARCHAR(64) NOT NULL,
    amount_usd              NUMERIC(12, 2) NOT NULL DEFAULT 0.00,
    status                  VARCHAR(40) NOT NULL DEFAULT 'pending'
                            CHECK (status IN ('pending', 'locked_processing', 'retry_scheduled', 'completed', 'dlq_dead')),
    attempt_count           INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    max_attempts            INTEGER NOT NULL DEFAULT 5 CHECK (max_attempts >= 1),
    next_retry_at           TIMESTAMPTZ,
    locked_at               TIMESTAMPTZ,
    locked_by_execution_id  VARCHAR(100),
    last_http_status        INTEGER,
    last_error              TEXT,
    last_response           JSONB,
    retry_after_seconds     INTEGER,
    completed_at            TIMESTAMPTZ,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_proj05_outbox_status_retry
    ON proj05_dlq.webhook_outbox (status, next_retry_at);

CREATE INDEX IF NOT EXISTS idx_proj05_outbox_locked_at
    ON proj05_dlq.webhook_outbox (status, locked_at)
    WHERE status = 'locked_processing';

CREATE INDEX IF NOT EXISTS idx_proj05_outbox_created_at
    ON proj05_dlq.webhook_outbox (created_at DESC);

-- 2. Dead-Letter Queue Events Table (permanent 4xx, exhausted 5xx/429, and Error Trigger crashes)
CREATE TABLE IF NOT EXISTS proj05_dlq.dlq_events (
    id                      BIGSERIAL PRIMARY KEY,
    outbox_id               BIGINT REFERENCES proj05_dlq.webhook_outbox(id) ON DELETE CASCADE,
    idempotency_key         VARCHAR(255),
    error_class             VARCHAR(60) NOT NULL,
    http_status             INTEGER,
    error_message           TEXT NOT NULL,
    failed_payload          JSONB NOT NULL DEFAULT '{}'::jsonb,
    failed_workflow_name    VARCHAR(255),
    failed_execution_id     VARCHAR(100),
    resolved                BOOLEAN NOT NULL DEFAULT FALSE,
    resolved_at             TIMESTAMPTZ,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_proj05_dlq_outbox_id
    ON proj05_dlq.dlq_events (outbox_id);

CREATE INDEX IF NOT EXISTS idx_proj05_dlq_unresolved
    ON proj05_dlq.dlq_events (resolved, created_at DESC);

-- 3. HITL Payload Patch-and-Replay Audit Log (immutable field-level diff trail)
CREATE TABLE IF NOT EXISTS proj05_dlq.replay_audit_log (
    id                      BIGSERIAL PRIMARY KEY,
    outbox_id               BIGINT NOT NULL REFERENCES proj05_dlq.webhook_outbox(id) ON DELETE CASCADE,
    dlq_event_id            BIGINT REFERENCES proj05_dlq.dlq_events(id) ON DELETE SET NULL,
    operator_id             VARCHAR(120) NOT NULL DEFAULT 'operator',
    replay_source           VARCHAR(60) NOT NULL DEFAULT 'api_webhook',
    reason                  TEXT,
    original_payload        JSONB NOT NULL,
    patched_payload         JSONB NOT NULL,
    json_diff               JSONB NOT NULL,
    replay_execution_id     VARCHAR(100),
    replay_outcome          VARCHAR(40) NOT NULL DEFAULT 'dispatched',
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_proj05_replay_audit_outbox
    ON proj05_dlq.replay_audit_log (outbox_id, created_at DESC);
