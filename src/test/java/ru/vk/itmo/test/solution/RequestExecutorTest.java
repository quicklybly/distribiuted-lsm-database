package ru.vk.itmo.test.solution;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RequestExecutorTest {

    @Test
    void namesThreadsAfterPool() {
        final var executor = new RequestExecutor("coordinator", 1, QueueType.ARRAY, 8, 0, 10_000);
        final var name = new AtomicReference<String>();

        executor.execute(() -> name.set(Thread.currentThread().getName()), RequestExecutorTest::noop);
        executor.stop();

        assertEquals("coordinator-1", name.get());
    }

    @Test
    void runsTaskBeforeDeadline() {
        final var executor = new RequestExecutor("worker", 1, QueueType.ARRAY, 8, 10_000, 10_000);
        final var ran = new AtomicInteger();
        final var expired = new AtomicInteger();

        executor.execute(ran::incrementAndGet, expired::incrementAndGet);
        executor.stop();

        assertEquals(1, ran.get());
        assertEquals(0, expired.get());
    }

    @Test
    void expiresTaskThatWaitedTooLong() throws InterruptedException {
        for (final QueueType queueType : QueueType.values()) {
            final var executor = new RequestExecutor("worker", 1, queueType, 8, 50, 10_000);
            final var release = new CountDownLatch(1);
            final var ran = new AtomicInteger();
            final var expired = new AtomicInteger();

            // Occupies the only worker, so the next task waits in the queue past its deadline
            executor.execute(() -> await(release), RequestExecutorTest::noop);
            executor.execute(ran::incrementAndGet, expired::incrementAndGet);
            Thread.sleep(200);
            release.countDown();
            executor.stop();

            assertEquals(0, ran.get(), queueType.name());
            assertEquals(1, expired.get(), queueType.name());
        }
    }

    @Test
    void neverExpiresWithoutTimeout() throws InterruptedException {
        final var executor = new RequestExecutor("worker", 1, QueueType.ARRAY, 8, 0, 10_000);
        final var release = new CountDownLatch(1);
        final var ran = new AtomicInteger();

        executor.execute(() -> await(release), RequestExecutorTest::noop);
        executor.execute(ran::incrementAndGet, RequestExecutorTest::noop);
        Thread.sleep(100);
        release.countDown();
        executor.stop();

        assertEquals(1, ran.get());
    }

    @Test
    void rejectsWhenQueueIsFull() {
        for (final QueueType queueType : QueueType.values()) {
            final var executor = new RequestExecutor("worker", 1, queueType, 1, 10_000, 10_000);
            final var started = new CountDownLatch(1);
            final var release = new CountDownLatch(1);
            try {
                executor.execute(() -> {
                    started.countDown();
                    await(release);
                }, RequestExecutorTest::noop);
                assertTrue(await(started), queueType.name());
                executor.execute(RequestExecutorTest::noop, RequestExecutorTest::noop);

                assertThrows(
                        RejectedExecutionException.class,
                        () -> executor.execute(RequestExecutorTest::noop, RequestExecutorTest::noop),
                        queueType.name()
                );
            } finally {
                release.countDown();
                executor.stop();
            }
        }
    }

    @Test
    void stopWaitsForInterruptedWorkers() {
        final var executor = new RequestExecutor("worker", 1, QueueType.ARRAY, 8, 0, 200);
        final var finished = new AtomicBoolean();
        executor.execute(() -> {
            try {
                Thread.sleep(10_000);
            } catch (InterruptedException e) {
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(50));
                finished.set(true);
            }
        }, RequestExecutorTest::noop);

        executor.stop();

        assertTrue(finished.get());
    }

    @Test
    void stopFailsWhenWorkerIgnoresInterrupt() {
        final var executor = new RequestExecutor("worker", 1, QueueType.ARRAY, 8, 0, 100);
        final var release = new CountDownLatch(1);
        executor.execute(() -> awaitIgnoringInterrupts(release), RequestExecutorTest::noop);
        try {
            assertThrows(IllegalStateException.class, executor::stop);
        } finally {
            release.countDown();
        }
    }

    private static void noop() {
    }

    private static void awaitIgnoringInterrupts(CountDownLatch latch) {
        while (latch.getCount() > 0) {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
        }
    }

    private static boolean await(CountDownLatch latch) {
        try {
            return latch.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }
}
