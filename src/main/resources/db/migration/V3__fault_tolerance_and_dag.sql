ALTER TABLE jobs
    ADD COLUMN max_retries INT NOT NULL DEFAULT 3,
    ADD COLUMN idempotency_key VARCHAR(128);

CREATE UNIQUE INDEX idx_jobs_idempotency_key
    ON jobs (idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE INDEX idx_jobs_lease_expired
    ON jobs (lease_expires_at ASC)
    WHERE status = 'RUNNING';

CREATE INDEX idx_jobs_dead
    ON jobs (updated_at DESC)
    WHERE status = 'DEAD';

CREATE TABLE job_dependencies (
    job_id UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    depends_on_job_id UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    PRIMARY KEY (job_id, depends_on_job_id),
    CHECK (job_id <> depends_on_job_id)
);

CREATE INDEX idx_job_deps_depends_on
    ON job_dependencies (depends_on_job_id);
