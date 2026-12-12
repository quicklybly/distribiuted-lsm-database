package ru.vk.itmo.test.solution.liveness;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FailureDetectorTest {

    private static final String SELF = "http://self:1";
    private static final String A = "http://a:1";
    private static final String B = "http://b:1";
    private static final long LAG_MS = 1_000;

    private final AtomicLong clock = new AtomicLong(TimeUnit.SECONDS.toNanos(100));
    private final Queue<String> events = new ConcurrentLinkedQueue<>();
    private FailureDetector detector;

    @BeforeEach
    void open() {
        detector = new FailureDetector(SELF, List.of(SELF, A, B), LAG_MS, clock::get);
        detector.subscribe(new LivenessListener() {
            @Override
            public void onUp(String node) {
                events.add("up " + node);
            }

            @Override
            public void onDown(String node) {
                events.add("down " + node);
            }
        });
    }

    @Test
    void startsUpAndGoesDownAfterLagOnce() {
        assertTrue(detector.isAlive(A));
        advance(LAG_MS);
        detector.check();
        assertTrue(detector.isAlive(A));
        assertEquals(List.of(), List.copyOf(events));

        advance(1);
        assertFalse(detector.isAlive(A));
        detector.check();
        detector.check();

        assertEquals(List.of("down " + A, "down " + B), List.copyOf(events));
    }

    @Test
    void heartbeatKeepsNodeAlive() {
        detector.heard(A, 1);
        for (int i = 0; i < 10; i++) {
            advance(LAG_MS / 2);
            detector.heard(A, 1);
            detector.check();
        }

        assertTrue(detector.isAlive(A));
        assertFalse(detector.isAlive(B));
        assertEquals(List.of("down " + B), List.copyOf(events));
    }

    @Test
    void heartbeatAfterDownFiresUpOnce() {
        detector.heard(A, 1);
        advance(LAG_MS + 1);
        detector.check();

        detector.heard(A, 1);
        detector.heard(A, 1);

        assertTrue(detector.isAlive(A));
        assertEquals(List.of("down " + A, "down " + B, "up " + A), List.copyOf(events));
    }

    @Test
    void generationChangeWhileUpFiresUp() {
        detector.heard(A, 1);
        advance(100);
        detector.heard(A, 1);
        assertEquals(List.of(), List.copyOf(events));

        detector.heard(A, 2);

        assertEquals(List.of("up " + A), List.copyOf(events));
    }

    @Test
    void selfAndUnknownNodesAreAlwaysAlive() {
        advance(LAG_MS * 10);
        detector.check();

        assertTrue(detector.isAlive(SELF));
        assertTrue(detector.isAlive("http://unknown:1"));
        assertFalse(events.contains("down " + SELF));
        assertDoesNotThrow(() -> detector.heard("http://unknown:1", 1));
    }

    @Test
    void failingListenerDoesNotStopOthers() {
        final Queue<String> second = new ConcurrentLinkedQueue<>();
        detector.subscribe(new LivenessListener() {
            @Override
            public void onUp(String node) {
                throw new IllegalStateException("broken");
            }

            @Override
            public void onDown(String node) {
                throw new IllegalStateException("broken");
            }
        });
        detector.subscribe(new LivenessListener() {
            @Override
            public void onUp(String node) {
                second.add("up " + node);
            }

            @Override
            public void onDown(String node) {
                second.add("down " + node);
            }
        });
        advance(LAG_MS + 1);

        detector.check();
        detector.heard(A, 1);

        assertEquals(List.of("down " + A, "down " + B, "up " + A), List.copyOf(second));
    }

    @Test
    void alwaysAliveWhenDisabled() {
        final FailureDetector.Settings disabled = new FailureDetector.Settings(0, 0);
        assertFalse(disabled.enabled());
        assertTrue(Liveness.ALWAYS_ALIVE.isAlive(A));
        assertDoesNotThrow(() -> Liveness.ALWAYS_ALIVE.subscribe(new LivenessListener() {
            @Override
            public void onUp(String node) {
                throw new AssertionError("never fires");
            }

            @Override
            public void onDown(String node) {
                throw new AssertionError("never fires");
            }
        }));
    }

    @Test
    void validatesSettings() {
        assertTrue(new FailureDetector.Settings(200, 1_000).enabled());
        assertThrows(IllegalArgumentException.class, () -> new FailureDetector.Settings(-1, 1_000));
        assertThrows(IllegalArgumentException.class, () -> new FailureDetector.Settings(200, 200));
        assertThrows(IllegalArgumentException.class, () -> new FailureDetector.Settings(200, 100));
    }

    private void advance(long millis) {
        clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(millis));
    }
}
