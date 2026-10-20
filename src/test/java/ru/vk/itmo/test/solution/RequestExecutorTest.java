package ru.vk.itmo.test.solution;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RequestExecutorTest {

    @Test
    void runsTaskBeforeDeadline() {
        final var executor = new RequestExecutor(1, QueueType.ARRAY, 8, 10_000);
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
            final var executor = new RequestExecutor(1, queueType, 8, 50);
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
        final var executor = new RequestExecutor(1, QueueType.ARRAY, 8, 0);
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
            final var executor = new RequestExecutor(1, queueType, 1, 10_000);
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

    private static void noop() {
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
