package ru.vk.itmo.test.solution.breaker;

import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WindowedCircuitBreakerTest {

    private static final CircuitBreakerSettings SETTINGS = new CircuitBreakerSettings(1000, 4, 50, 8, 100, 350);

    private final AtomicLong now = new AtomicLong(1_000_000_000L);
    private final WindowedCircuitBreaker breaker = new WindowedCircuitBreaker("node", SETTINGS, now::get);

    @Test
    void staysClosedBelowMinCalls() {
        fail(3);
        assertEquals(WindowedCircuitBreaker.State.CLOSED, breaker.state());
        assertTrue(breaker.tryAcquire());
    }

    @Test
    void opensAtFailurePercent() {
        breaker.onSuccess();
        breaker.onFailure();
        breaker.onSuccess();
        breaker.onFailure();
        assertEquals(WindowedCircuitBreaker.State.OPEN, breaker.state());
        assertFalse(breaker.tryAcquire());
    }

    @Test
    void staysClosedBelowFailurePercent() {
        breaker.onSuccess();
        breaker.onSuccess();
        breaker.onSuccess();
        breaker.onFailure();
        breaker.onSuccess();
        breaker.onFailure();
        assertEquals(WindowedCircuitBreaker.State.CLOSED, breaker.state());
    }

    @Test
    void newWindowForgetsOldCalls() {
        fail(3);
        advance(1000);
        fail(3);
        assertEquals(WindowedCircuitBreaker.State.CLOSED, breaker.state());
        breaker.onFailure();
        assertEquals(WindowedCircuitBreaker.State.OPEN, breaker.state());
    }

    @Test
    void letsOneProbeThroughAfterBackoff() {
        fail(4);
        advance(99);
        assertFalse(breaker.tryAcquire());
        advance(1);
        assertTrue(breaker.tryAcquire());
        assertEquals(WindowedCircuitBreaker.State.HALF_OPEN, breaker.state());
        assertFalse(breaker.tryAcquire());
    }

    @Test
    void successfulProbeCloses() {
        fail(4);
        advance(100);
        assertTrue(breaker.tryAcquire());
        breaker.onSuccess();
        assertEquals(WindowedCircuitBreaker.State.CLOSED, breaker.state());
        assertTrue(breaker.tryAcquire());
        fail(3);
        assertEquals(WindowedCircuitBreaker.State.CLOSED, breaker.state());
    }

    @Test
    void failedProbeDoublesBackoffUpToMax() {
        fail(4);
        assertReopensAfter(100);
        assertReopensAfter(200);
        assertReopensAfter(350);
        assertReopensAfter(350);
    }

    @Test
    void successResetsBackoff() {
        fail(4);
        assertReopensAfter(100);
        advance(200);
        assertTrue(breaker.tryAcquire());
        breaker.onSuccess();
        fail(4);
        advance(99);
        assertFalse(breaker.tryAcquire());
        advance(1);
        assertTrue(breaker.tryAcquire());
    }

    @Test
    void releasedProbeCanBeRetried() {
        fail(4);
        advance(100);
        assertTrue(breaker.tryAcquire());
        breaker.release();
        assertEquals(WindowedCircuitBreaker.State.OPEN, breaker.state());
        assertTrue(breaker.tryAcquire());
    }

    @Test
    void lateFailureWhileOpenKeepsBackoff() {
        fail(4);
        breaker.onFailure();
        advance(100);
        assertTrue(breaker.tryAcquire());
    }

    @Test
    void disabledBreakerAlwaysAcquires() {
        for (int i = 0; i < 100; i++) {
            CircuitBreaker.DISABLED.onFailure();
        }
        assertTrue(CircuitBreaker.DISABLED.tryAcquire());
    }

    @Test
    void opensOnFailuresInARowSpreadOverWindows() {
        for (int i = 0; i < 7; i++) {
            breaker.onFailure();
            advance(1000);
        }
        assertEquals(WindowedCircuitBreaker.State.CLOSED, breaker.state());
        breaker.onFailure();
        assertEquals(WindowedCircuitBreaker.State.OPEN, breaker.state());
    }

    @Test
    void successBreaksFailureStreak() {
        for (int i = 0; i < 7; i++) {
            breaker.onFailure();
            advance(1000);
        }
        breaker.onSuccess();
        advance(1000);
        for (int i = 0; i < 7; i++) {
            breaker.onFailure();
            advance(1000);
        }
        assertEquals(WindowedCircuitBreaker.State.CLOSED, breaker.state());
    }

    @Test
    void recoveryResetsFailureStreak() {
        for (int i = 0; i < 7; i++) {
            breaker.onFailure();
            advance(1000);
        }
        breaker.onFailure();
        assertEquals(WindowedCircuitBreaker.State.OPEN, breaker.state());
        advance(100);
        assertTrue(breaker.tryAcquire());
        breaker.onSuccess();
        advance(1000);
        breaker.onFailure();
        assertEquals(WindowedCircuitBreaker.State.CLOSED, breaker.state());
    }

    @Test
    void rejectsInvalidSettings() {
        assertThrows(IllegalArgumentException.class, () -> new CircuitBreakerSettings(1000, 4, 50, 0, 100, 350));
        assertThrows(IllegalArgumentException.class, () -> new CircuitBreakerSettings(1000, 4, 0, 8, 100, 350));
        assertThrows(IllegalArgumentException.class, () -> new CircuitBreakerSettings(1000, 4, 50, 8, 100, 50));
        assertThrows(IllegalArgumentException.class, () -> new CircuitBreakerSettings(0, 4, 50, 8, 100, 350));
    }

    private void assertReopensAfter(long backoffMillis) {
        advance(backoffMillis - 1);
        assertFalse(breaker.tryAcquire());
        advance(1);
        assertTrue(breaker.tryAcquire());
        breaker.onFailure();
        assertEquals(WindowedCircuitBreaker.State.OPEN, breaker.state());
    }

    private void fail(int times) {
        for (int i = 0; i < times; i++) {
            breaker.onFailure();
        }
    }

    private void advance(long millis) {
        now.addAndGet(TimeUnit.MILLISECONDS.toNanos(millis));
    }
}
