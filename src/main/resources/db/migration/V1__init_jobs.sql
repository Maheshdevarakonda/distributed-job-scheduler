CREATE TABLE jobs (
    id UUID PRIMARY KEY,
    type VARCHAR(64) NOT NULL,
    payload TEXT NOT NULL DEFAULT '{}',
    status VARCHAR(20) NOT NULL,
    priority INT NOT NULL DEFAULT 0,
    scheduled_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    result TEXT,
    error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Partial index keeps queue polling fast by indexing only claimable PENDING jobs.
CREATE INDEX idx_jobs_poll
    ON jobs (priority DESC, scheduled_at ASC, created_at ASC)
    WHERE status = 'PENDING';
