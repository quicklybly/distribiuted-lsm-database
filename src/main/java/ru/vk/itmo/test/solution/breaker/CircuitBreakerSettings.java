package ru.vk.itmo.test.solution.breaker;

import java.util.concurrent.TimeUnit;

public record CircuitBreakerSettings(
        long windowMillis,
        int minCalls,
        int failurePercent,
        int consecutiveFailures,
        long backoffMillis,
        long maxBackoffMillis
) {

    public CircuitBreakerSettings {
        if (windowMillis <= 0 || minCalls <= 0 || consecutiveFailures <= 0
                || backoffMillis <= 0 || maxBackoffMillis < backoffMillis) {
            throw new IllegalArgumentException("Invalid breaker settings");
        }
        if (failurePercent <= 0 || failurePercent > 100) {
            throw new IllegalArgumentException("Failure percent must be in (0, 100]: " + failurePercent);
        }
    }

    long windowNanos() {
        return TimeUnit.MILLISECONDS.toNanos(windowMillis);
    }

    long backoffNanos() {
        return TimeUnit.MILLISECONDS.toNanos(backoffMillis);
    }

    long maxBackoffNanos() {
        return TimeUnit.MILLISECONDS.toNanos(maxBackoffMillis);
    }
}
