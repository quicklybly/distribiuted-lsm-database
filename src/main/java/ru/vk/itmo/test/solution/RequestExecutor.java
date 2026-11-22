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

    private final String name;
    // 0 for never expire
    private final long queueTimeoutNanos;
    private final long stopTimeoutMillis;
    private final LongAdder rejected = new LongAdder();
    private final LongAdder expired = new LongAdder();

    RequestExecutor(
            String name,
            int threads,
            QueueType queueType,
            int queueCapacity,
            long queueTimeoutMillis,
            long stopTimeoutMillis
    ) {
        super(
                threads,
                threads,
                0L,
                TimeUnit.MILLISECONDS,
                queueType.create(queueCapacity),
                threadFactory(name),
                new AbortPolicy()
        );
        this.name = name;
        this.queueTimeoutNanos = TimeUnit.MILLISECONDS.toNanos(queueTimeoutMillis);
        this.stopTimeoutMillis = stopTimeoutMillis;
        prestartAllCoreThreads();
    }

    private static ThreadFactory threadFactory(String name) {
        final AtomicInteger index = new AtomicInteger();
        return r -> new Thread(r, name + "-" + index.incrementAndGet());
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
            if (!awaitTermination(stopTimeoutMillis, TimeUnit.MILLISECONDS)) {
                log.warn("Pool {} did not finish in {} ms, interrupting", name, stopTimeoutMillis);
                shutdownNow();
                if (!awaitTermination(stopTimeoutMillis, TimeUnit.MILLISECONDS)) {
                    throw new IllegalStateException(
                            "Pool " + name + " did not stop " + stopTimeoutMillis + " ms after interrupt"
                    );
                }
            }
        } catch (InterruptedException e) {
            shutdownNow();
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while stopping pool " + name, e);
        } finally {
            log.info("Pool {}: rejected by full queue: {}, expired in queue: {}", name, rejected.sum(), expired.sum());
        }
    }
}
