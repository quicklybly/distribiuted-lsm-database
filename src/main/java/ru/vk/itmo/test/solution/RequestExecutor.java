package ru.vk.itmo.test.solution;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

final class RequestExecutor extends ThreadPoolExecutor {

    private static final Logger log = LoggerFactory.getLogger(RequestExecutor.class);

    private static final long STOP_TIMEOUT_SECONDS = 30;

    // 0 for never expire
    private final long queueTimeoutNanos;
    private final LongAdder rejected = new LongAdder();
    private final LongAdder expired = new LongAdder();

    RequestExecutor(int workers, QueueType queueType, int queueCapacity, long queueTimeoutMillis) {
        super(
                workers,
                workers,
                0L,
                TimeUnit.MILLISECONDS,
                queueType.create(queueCapacity),
                workerFactory(),
                new AbortPolicy()
        );
        this.queueTimeoutNanos = TimeUnit.MILLISECONDS.toNanos(queueTimeoutMillis);
        prestartAllCoreThreads();
    }

    private static ThreadFactory workerFactory() {
        final AtomicInteger index = new AtomicInteger();
        return r -> new Thread(r, "worker-" + index.incrementAndGet());
    }

    void execute(Runnable task, Runnable onExpired) {
        final Runnable command = queueTimeoutNanos == 0
                ? task
                : new DeadlineTask(task, onExpired, System.nanoTime() + queueTimeoutNanos);
        try {
            execute(command);
        } catch (RejectedExecutionException e) {
            rejected.increment();
            throw e;
        }
    }

    @Override
    protected void afterExecute(Runnable r, Throwable t) {
        super.afterExecute(r, t);
        if (r instanceof DeadlineTask task && task.expired()) {
            expired.increment();
        }
    }

    void stop() {
        shutdown();
        try {
            if (!awaitTermination(STOP_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                log.warn("Workers did not finish in {} s, interrupting", STOP_TIMEOUT_SECONDS);
                shutdownNow();
            }
        } catch (InterruptedException e) {
            shutdownNow();
            Thread.currentThread().interrupt();
        }
        log.info("Rejected by full queue: {}, expired in queue: {}", rejected.sum(), expired.sum());
    }
}
