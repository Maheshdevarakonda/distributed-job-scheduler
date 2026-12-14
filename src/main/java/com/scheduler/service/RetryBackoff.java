package com.scheduler.service;

public final class RetryBackoff {

    private RetryBackoff() {
    }

    /**
     * Computes capped exponential backoff: min(maxBackoffMs, baseBackoffMs * 2^(attempt - 1)).
     */
    public static long computeDelayMs(int attempt, long baseBackoffMs, long maxBackoffMs) {
        int exponent = Math.max(0, Math.min(attempt - 1, 30));
        long multiplier = 1L << exponent;
        if (baseBackoffMs > maxBackoffMs / multiplier) {
            return maxBackoffMs;
        }
        return Math.min(maxBackoffMs, baseBackoffMs * multiplier);
    }
}
