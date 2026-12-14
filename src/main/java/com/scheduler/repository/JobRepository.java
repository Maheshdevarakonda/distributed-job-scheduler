package com.scheduler.repository;

import com.scheduler.model.Job;
import com.scheduler.model.JobStatus;
import com.scheduler.service.RetryBackoff;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class JobRepository {

    private static final RowMapper<Job> JOB_MAPPER = (rs, rowNum) -> new Job(
            rs.getObject("id", UUID.class),
            rs.getString("type"),
            rs.getString("payload"),
            JobStatus.valueOf(rs.getString("status")),
            rs.getInt("priority"),
            toInstant(rs.getTimestamp("scheduled_at")),
            rs.getString("locked_by"),
            toInstant(rs.getTimestamp("lease_expires_at")),
            rs.getLong("fence_token"),
            rs.getInt("attempts"),
            rs.getInt("max_retries"),
            rs.getString("idempotency_key"),
            rs.getString("result"),
            rs.getString("error"),
            toInstant(rs.getTimestamp("created_at")),
            toInstant(rs.getTimestamp("updated_at"))
    );

    private final JdbcClient jdbc;

    public JobRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public Optional<Job> insertIdempotent(
            UUID id,
            String type,
            String payload,
            JobStatus initialStatus,
            int priority,
            long delaySeconds,
            int maxRetries,
            String idempotencyKey
    ) {
        String sql = """
                INSERT INTO jobs (id, type, payload, status, priority, scheduled_at, max_retries, idempotency_key)
                VALUES (:id, :type, :payload, :status, :priority, NOW() + (:delaySeconds * INTERVAL '1 second'), :maxRetries, :idempotencyKey)
                ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
                RETURNING *
                """;
        return jdbc.sql(sql)
                .param("id", id)
                .param("type", type)
                .param("payload", payload)
                .param("status", initialStatus.name())
                .param("priority", priority)
                .param("delaySeconds", delaySeconds)
                .param("maxRetries", maxRetries)
                .param("idempotencyKey", idempotencyKey)
                .query(JOB_MAPPER)
                .optional();
    }

    public Optional<Job> findById(UUID id) {
        return jdbc.sql("SELECT * FROM jobs WHERE id = :id")
                .param("id", id)
                .query(JOB_MAPPER)
                .optional();
    }

    public Optional<Job> findByIdempotencyKey(String idempotencyKey) {
        return jdbc.sql("SELECT * FROM jobs WHERE idempotency_key = :key")
                .param("key", idempotencyKey)
                .query(JOB_MAPPER)
                .optional();
    }

    public List<Job> findByIds(List<UUID> ids) {
        if (ids.isEmpty()) {
            return List.of();
        }
        return jdbc.sql("SELECT * FROM jobs WHERE id IN (:ids)")
                .param("ids", ids)
                .query(JOB_MAPPER)
                .list();
    }

    public List<Job> findDeadLetterJobs(int limit) {
        return jdbc.sql("""
                SELECT * FROM jobs
                WHERE status = 'DEAD'
                ORDER BY updated_at DESC
                LIMIT :limit
                """)
                .param("limit", limit)
                .query(JOB_MAPPER)
                .list();
    }

    public void addDependency(UUID jobId, UUID dependsOnJobId) {
        jdbc.sql("""
                INSERT INTO job_dependencies (job_id, depends_on_job_id)
                VALUES (:jobId, :dependsOnJobId)
                ON CONFLICT DO NOTHING
                """)
                .param("jobId", jobId)
                .param("dependsOnJobId", dependsOnJobId)
                .update();
    }

    public List<UUID> findParentIds(UUID jobId) {
        return jdbc.sql("SELECT depends_on_job_id FROM job_dependencies WHERE job_id = :jobId")
                .param("jobId", jobId)
                .query(UUID.class)
                .list();
    }

    public void markBlockedIfPending(UUID jobId) {
        jdbc.sql("""
                UPDATE jobs
                SET status = 'BLOCKED', updated_at = NOW()
                WHERE id = :jobId AND status = 'PENDING'
                """)
                .param("jobId", jobId)
                .update();
    }

    public Optional<Job> cancelPendingOrBlocked(UUID id) {
        String sql = """
                UPDATE jobs
                SET status = 'CANCELLED', updated_at = NOW()
                WHERE id = :id AND status IN ('PENDING', 'BLOCKED')
                RETURNING *
                """;
        return jdbc.sql(sql)
                .param("id", id)
                .query(JOB_MAPPER)
                .optional();
    }

    /**
     * Atomically claims the highest-priority ready job without blocking other workers.
     * Increments fence_token on each claim so stale completions from prior lease holders are rejected.
     */
    @Transactional
    public Optional<Job> claimNextJob(String workerId, long leaseDurationMs) {
        String sql = """
                WITH next_job AS (
                    SELECT id
                    FROM jobs
                    WHERE status = 'PENDING'
                      AND scheduled_at <= NOW()
                    ORDER BY priority DESC, scheduled_at ASC, created_at ASC
                    FOR UPDATE SKIP LOCKED
                    LIMIT 1
                )
                UPDATE jobs j
                SET status = 'RUNNING',
                    locked_by = :workerId,
                    lease_expires_at = NOW() + (:leaseDurationMs * INTERVAL '1 millisecond'),
                    fence_token = j.fence_token + 1,
                    attempts = j.attempts + 1,
                    updated_at = NOW()
                FROM next_job
                WHERE j.id = next_job.id
                RETURNING j.*
                """;
        return jdbc.sql(sql)
                .param("workerId", workerId)
                .param("leaseDurationMs", leaseDurationMs)
                .query(JOB_MAPPER)
                .optional();
    }

    public boolean renewLease(UUID id, long fenceToken, long leaseDurationMs) {
        int updated = jdbc.sql("""
                UPDATE jobs
                SET lease_expires_at = NOW() + (:leaseDurationMs * INTERVAL '1 millisecond'),
                    updated_at = NOW()
                WHERE id = :id AND status = 'RUNNING' AND fence_token = :fenceToken
                """)
                .param("id", id)
                .param("fenceToken", fenceToken)
                .param("leaseDurationMs", leaseDurationMs)
                .update();
        return updated == 1;
    }

    @Transactional
    public boolean markSucceededAndUnblockChildren(UUID id, long fenceToken, String result) {
        int updated = jdbc.sql("""
                UPDATE jobs
                SET status = 'SUCCEEDED',
                    result = :result,
                    locked_by = NULL,
                    lease_expires_at = NULL,
                    updated_at = NOW()
                WHERE id = :id AND status = 'RUNNING' AND fence_token = :fenceToken
                """)
                .param("id", id)
                .param("fenceToken", fenceToken)
                .param("result", result)
                .update();
        if (updated == 0) {
            return false;
        }

        // Serialize concurrent parent completions on shared BLOCKED children so
        // PostgreSQL READ COMMITTED sees all committed parent statuses before unblocking.
        jdbc.sql("""
                SELECT id
                FROM jobs
                WHERE status = 'BLOCKED'
                  AND id IN (
                      SELECT job_id FROM job_dependencies WHERE depends_on_job_id = :parentId
                  )
                ORDER BY id
                FOR UPDATE
                """)
                .param("parentId", id)
                .query(UUID.class)
                .list();

        jdbc.sql("""
                UPDATE jobs child
                SET status = 'PENDING',
                    updated_at = NOW()
                WHERE child.status = 'BLOCKED'
                  AND child.id IN (
                      SELECT jd.job_id
                      FROM job_dependencies jd
                      WHERE jd.depends_on_job_id = :parentId
                  )
                  AND NOT EXISTS (
                      SELECT 1
                      FROM job_dependencies jd2
                      JOIN jobs parent ON parent.id = jd2.depends_on_job_id
                      WHERE jd2.job_id = child.id
                        AND parent.status <> 'SUCCEEDED'
                  )
                """)
                .param("parentId", id)
                .update();
        return true;
    }

    public boolean scheduleRetry(UUID id, long fenceToken, long backoffMs, String error) {
        int updated = jdbc.sql("""
                UPDATE jobs
                SET status = 'PENDING',
                    scheduled_at = NOW() + (:backoffMs * INTERVAL '1 millisecond'),
                    locked_by = NULL,
                    lease_expires_at = NULL,
                    error = :error,
                    updated_at = NOW()
                WHERE id = :id AND status = 'RUNNING' AND fence_token = :fenceToken
                """)
                .param("id", id)
                .param("fenceToken", fenceToken)
                .param("backoffMs", backoffMs)
                .param("error", error)
                .update();
        return updated == 1;
    }

    public boolean markDead(UUID id, long fenceToken, String error) {
        int updated = jdbc.sql("""
                UPDATE jobs
                SET status = 'DEAD',
                    locked_by = NULL,
                    lease_expires_at = NULL,
                    error = :error,
                    updated_at = NOW()
                WHERE id = :id AND status = 'RUNNING' AND fence_token = :fenceToken
                """)
                .param("id", id)
                .param("fenceToken", fenceToken)
                .param("error", error)
                .update();
        return updated == 1;
    }

    @Transactional
    public int reapExpiredLeases(long baseBackoffMs, long maxBackoffMs) {
        List<Job> expired = jdbc.sql("""
                SELECT * FROM jobs
                WHERE status = 'RUNNING'
                  AND lease_expires_at < NOW()
                ORDER BY lease_expires_at ASC
                FOR UPDATE SKIP LOCKED
                LIMIT 50
                """)
                .query(JOB_MAPPER)
                .list();

        for (Job job : expired) {
            if (job.attempts() <= job.maxRetries()) {
                long backoffMs = RetryBackoff.computeDelayMs(job.attempts(), baseBackoffMs, maxBackoffMs);
                scheduleRetry(job.id(), job.fenceToken(), backoffMs, "Lease expired (worker timeout)");
            } else {
                markDead(job.id(), job.fenceToken(), "Lease expired after exhausting retries");
            }
        }
        return expired.size();
    }

    private static Instant toInstant(Timestamp ts) {
        return ts == null ? null : ts.toInstant();
    }
}
