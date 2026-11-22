package ru.vk.itmo.test.solution.client;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class InFlightLimiterTest {

    @Test
    void runsUpToPermitsImmediately() {
        final InFlightLimiter limiter = new InFlightLimiter(2, 10);
        final List<Integer> started = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            final int task = i;
            assertTrue(limiter.submit(() -> started.add(task)));
        }
        assertEquals(List.of(0, 1), started);
    }

    @Test
    void releaseRunsQueuedTasksInOrder() {
        final InFlightLimiter limiter = new InFlightLimiter(1, 10);
        final List<Integer> started = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            final int task = i;
            limiter.submit(() -> started.add(task));
        }
        limiter.release();
        assertEquals(List.of(0, 1), started);
        limiter.release();
        assertEquals(List.of(0, 1, 2), started);
    }

    @Test
    void newTasksWaitBehindQueuedOnes() {
        final InFlightLimiter limiter = new InFlightLimiter(1, 10);
        final List<Integer> started = new ArrayList<>();
        limiter.submit(() -> started.add(0));
        limiter.submit(() -> started.add(1));
        limiter.release();
        limiter.submit(() -> started.add(2));
        assertEquals(List.of(0, 1), started);
    }

    @Test
    void rejectsWhenQueueIsFull() {
        final InFlightLimiter limiter = new InFlightLimiter(1, 1);
        assertTrue(limiter.submit(() -> { }));
        assertTrue(limiter.submit(() -> { }));
        assertFalse(limiter.submit(() -> { }));
        limiter.release();
        assertTrue(limiter.submit(() -> { }));
    }

    @Test
    void closeRunsQueuedTasks() {
        final InFlightLimiter limiter = new InFlightLimiter(1, 10);
        final AtomicInteger started = new AtomicInteger();
        for (int i = 0; i < 3; i++) {
            limiter.submit(started::incrementAndGet);
        }
        limiter.close();
        assertEquals(3, started.get());
    }

    @Test
    void rejectsInvalidSettings() {
        assertThrows(IllegalArgumentException.class, () -> new InFlightLimiter(0, 1));
        assertThrows(IllegalArgumentException.class, () -> new InFlightLimiter(1, -1));
    }

    @Test
    void concurrentTasksNeverExceedPermits() throws Exception {
        final int permits = 4;
        final int tasks = 20_000;
        final InFlightLimiter limiter = new InFlightLimiter(permits, tasks);
        final AtomicInteger running = new AtomicInteger();
        final AtomicInteger maxRunning = new AtomicInteger();
        final AtomicInteger finished = new AtomicInteger();
        final Queue<Runnable> inFlight = new ConcurrentLinkedQueue<>();
        final ExecutorService pool = Executors.newFixedThreadPool(8);
        try {
            final CountDownLatch go = new CountDownLatch(1);
            final List<Future<?>> submitters = new ArrayList<>();
            for (int s = 0; s < 4; s++) {
                submitters.add(pool.submit(() -> {
                    go.await();
                    for (int i = 0; i < tasks / 4; i++) {
                        limiter.submit(() -> {
                            maxRunning.accumulateAndGet(running.incrementAndGet(), Math::max);
                            inFlight.add(() -> {
                                running.decrementAndGet();
                                finished.incrementAndGet();
                                limiter.release();
                            });
                        });
                    }
                    return null;
                }));
            }
            final List<Future<?>> completers = new ArrayList<>();
            for (int c = 0; c < 4; c++) {
                completers.add(pool.submit(() -> {
                    go.await();
                    while (finished.get() < tasks) {
                        final Runnable done = inFlight.poll();
                        if (done == null) {
                            Thread.onSpinWait();
                        } else {
                            done.run();
                        }
                    }
                    return null;
                }));
            }
            go.countDown();
            for (final Future<?> f : submitters) {
                f.get(30, TimeUnit.SECONDS);
            }
            for (final Future<?> f : completers) {
                f.get(30, TimeUnit.SECONDS);
            }
            assertEquals(tasks, finished.get());
            assertTrue(maxRunning.get() <= permits, "max running " + maxRunning.get());
        } finally {
            pool.shutdownNow();
        }
    }
}
