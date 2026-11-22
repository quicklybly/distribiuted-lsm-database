package ru.vk.itmo.test.solution.replication;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertTrue;

class VersionClockTest {

    @Test
    void strictlyIncreasingMicrosNearWallClock() {
        final VersionClock clock = new VersionClock();
        final long before = micros(Instant.now());
        long previous = clock.next();
        assertTrue(previous >= before);
        for (int i = 0; i < 10_000; i++) {
            final long next = clock.next();
            assertTrue(next > previous);
            previous = next;
        }
        assertTrue(previous <= micros(Instant.now()) + 20_000);
    }

    private static long micros(Instant instant) {
        return instant.getEpochSecond() * 1_000_000 + instant.getNano() / 1_000;
    }
}
