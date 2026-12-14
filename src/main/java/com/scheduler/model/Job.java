package com.scheduler.model;

import java.time.Instant;
import java.util.UUID;

public record Job(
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
}
