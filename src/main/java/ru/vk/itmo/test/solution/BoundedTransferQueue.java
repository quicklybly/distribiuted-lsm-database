package ru.vk.itmo.test.solution;

import javax.annotation.Nonnull;
import java.util.concurrent.LinkedTransferQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

final class BoundedTransferQueue extends LinkedTransferQueue<Runnable> {

    private final int capacity;
    private final AtomicInteger count = new AtomicInteger();

    BoundedTransferQueue(int capacity) {
        this.capacity = capacity;
    }

    @Override
    public boolean offer(@Nonnull Runnable task) {
        if (count.incrementAndGet() > capacity) {
            count.decrementAndGet();
            return false;
        }
        return super.offer(task);
    }

    @Override
    public Runnable take() throws InterruptedException {
        final Runnable task = super.take();
        count.decrementAndGet();
        return task;
    }

    @Override
    public Runnable poll(long timeout, TimeUnit unit) throws InterruptedException {
        final Runnable task = super.poll(timeout, unit);
        if (task != null) {
            count.decrementAndGet();
        }
        return task;
    }

    @Override
    public Runnable poll() {
        final Runnable task = super.poll();
        if (task != null) {
            count.decrementAndGet();
        }
        return task;
    }
}
