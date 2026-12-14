package com.scheduler.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "scheduler")
public record SchedulerProperties(
        long pollIntervalMs,
        boolean workerEnabled,
        int workerCount,
        long leaseDurationMs,
        long heartbeatIntervalMs,
        long reaperIntervalMs,
        int defaultMaxRetries,
        long baseBackoffMs,
        long maxBackoffMs,
        long shutdownTimeoutSeconds
) {
    public SchedulerProperties {
        if (pollIntervalMs <= 0) pollIntervalMs = 100;
        if (workerCount <= 0) workerCount = 4;
        if (leaseDurationMs <= 0) leaseDurationMs = 10_000;
        if (heartbeatIntervalMs <= 0) heartbeatIntervalMs = 3_000;
        if (reaperIntervalMs <= 0) reaperIntervalMs = 2_000;
        if (defaultMaxRetries < 0) defaultMaxRetries = 3;
        if (baseBackoffMs <= 0) baseBackoffMs = 1_000;
        if (maxBackoffMs <= 0) maxBackoffMs = 60_000;
        if (shutdownTimeoutSeconds <= 0) shutdownTimeoutSeconds = 10;
    }
}
