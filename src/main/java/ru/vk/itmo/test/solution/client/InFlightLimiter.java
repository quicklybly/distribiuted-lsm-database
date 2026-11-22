package ru.vk.itmo.test.solution.client;

import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;

final class InFlightLimiter {

    private final AtomicInteger permits;
    private final AtomicInteger queued = new AtomicInteger();
    private final int queueCapacity;
    private final Queue<Runnable> waiting = new ConcurrentLinkedQueue<>();

    InFlightLimiter(int permits, int queueCapacity) {
        if (permits < 1 || queueCapacity < 0) {
            throw new IllegalArgumentException("permits " + permits + ", queue capacity " + queueCapacity);
        }
        this.permits = new AtomicInteger(permits);
        this.queueCapacity = queueCapacity;
    }

    boolean submit(Runnable task) {
        if (waiting.isEmpty() && tryAcquire()) {
            task.run();
            return true;
        }
        if (queued.incrementAndGet() > queueCapacity) {
            queued.decrementAndGet();
            return false;
        }
        waiting.add(task);
        drain();
        return true;
    }

    void release() {
        permits.incrementAndGet();
        drain();
    }

    void close() {
        Runnable task;
        while ((task = waiting.poll()) != null) {
            queued.decrementAndGet();
            task.run();
        }
    }

    private void drain() {
        while (!waiting.isEmpty() && tryAcquire()) {
            final Runnable task = waiting.poll();
            if (task == null) {
                permits.incrementAndGet();
            } else {
                queued.decrementAndGet();
                task.run();
            }
        }
    }

    private boolean tryAcquire() {
        int available = permits.get();
        while (available > 0) {
            final int witness = permits.compareAndExchange(available, available - 1);
            if (witness == available) {
                return true;
            }
            available = witness;
        }
        return false;
    }
}
