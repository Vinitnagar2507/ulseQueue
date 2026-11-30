-- Production PostgreSQL schema for PulseQueue jobs, idempotency, and DLQ
CREATE TABLE IF NOT EXISTS webhook_jobs (
    id UUID PRIMARY KEY,
    idempotency_key TEXT UNIQUE,
    target_url TEXT NOT NULL,
    event_type TEXT NOT NULL,
    payload JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending', -- pending | processing | completed | retrying | dlq
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 3,
    next_run_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_error TEXT,
    last_status_code INTEGER,
    delivery_latency_ms DOUBLE PRECISION,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_jobs_status_next_run
    ON webhook_jobs (status, next_run_at);

CREATE INDEX IF NOT EXISTS idx_jobs_created_at
    ON webhook_jobs (created_at DESC);
