package com.scheduler.api;

import jakarta.validation.constraints.NotBlank;

import java.util.List;
import java.util.UUID;

public record SubmitJobRequest(
        @NotBlank String type,
        String payload,
        Integer priority,
        Long delaySeconds,
        Integer maxRetries,
        String idempotencyKey,
        List<UUID> dependsOn
) {
    public SubmitJobRequest(String type, String payload, Integer priority, Long delaySeconds) {
        this(type, payload, priority, delaySeconds, null, null, null);
    }
}
