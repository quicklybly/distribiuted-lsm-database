package ru.vk.itmo.test.solution;

final class DeadlineTask implements Runnable {

    private final Runnable task;
    private final Runnable onExpired;
    private final long deadlineNanos;
    private boolean expired;

    DeadlineTask(Runnable task, Runnable onExpired, long deadlineNanos) {
        this.task = task;
        this.onExpired = onExpired;
        this.deadlineNanos = deadlineNanos;
    }

    @Override
    public void run() {
        if (System.nanoTime() - deadlineNanos > 0) {
            expired = true;
            onExpired.run();
        } else {
            task.run();
        }
    }

    boolean expired() {
        return expired;
    }
}
