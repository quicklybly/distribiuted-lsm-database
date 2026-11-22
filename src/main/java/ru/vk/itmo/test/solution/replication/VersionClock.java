package ru.vk.itmo.test.solution.replication;

import java.time.Instant;
import java.util.concurrent.atomic.AtomicLong;

public final class VersionClock {

    private final AtomicLong last = new AtomicLong();

    public long next() {
        final Instant now = Instant.now();
        final long micros = Math.addExact(Math.multiplyExact(now.getEpochSecond(), 1_000_000L), now.getNano() / 1_000);
        return last.accumulateAndGet(micros, (previous, current) -> Math.max(previous + 1, current));
    }
}
