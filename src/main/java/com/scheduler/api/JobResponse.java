package com.scheduler.api;

import com.scheduler.model.Job;
import com.scheduler.model.JobStatus;

import java.time.Instant;
import java.util.UUID;

public record JobResponse(
        UUID id,
        String type,
        String payload,
        JobStatus status,
        int priority,
        Instant scheduledAt,
        String lockedBy,
        Instant leaseExpiresAt,
        long fenceToken,
        int attempts,
        int maxRetries,
        String idempotencyKey,
        String result,
        String error,
        Instant createdAt,
        Instant updatedAt
) {
    public static JobResponse from(Job job) {
        return new JobResponse(
                job.id(),
                job.type(),
                job.payload(),
                job.status(),
                job.priority(),
                job.scheduledAt(),
                job.lockedBy(),
                job.leaseExpiresAt(),
                job.fenceToken(),
                job.attempts(),
                job.maxRetries(),
                job.idempotencyKey(),
                job.result(),
                job.error(),
                job.createdAt(),
                job.updatedAt()
        );
    }
}
