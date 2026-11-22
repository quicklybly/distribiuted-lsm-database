package ru.vk.itmo.test.solution.breaker;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

public final class WindowedCircuitBreaker implements CircuitBreaker {

    private static final Logger log = LoggerFactory.getLogger(WindowedCircuitBreaker.class);

    enum State {
        CLOSED,
        OPEN,
        HALF_OPEN,
    }

    private record Status(State state, long openUntil, long backoffNanos) {
    }

    private static final class Window {
        final long start;
        final AtomicInteger calls = new AtomicInteger();
        final AtomicInteger failures = new AtomicInteger();

        Window(long start) {
            this.start = start;
        }
    }

    private final String name;
    private final CircuitBreakerSettings settings;
    private final LongSupplier clock;
    private final AtomicReference<Status> status;
    private final AtomicReference<Window> window;
    private final AtomicInteger consecutiveFailures = new AtomicInteger();

    public WindowedCircuitBreaker(String name, CircuitBreakerSettings settings, LongSupplier clock) {
        this.name = name;
        this.settings = settings;
        this.clock = clock;
        this.status = new AtomicReference<>(closed());
        this.window = new AtomicReference<>(new Window(clock.getAsLong()));
    }

    State state() {
        return status.get().state();
    }

    @Override
    public boolean tryAcquire() {
        final Status current = status.get();
        return switch (current.state()) {
            case CLOSED -> true;
            case HALF_OPEN -> false;
            case OPEN -> clock.getAsLong() - current.openUntil() >= 0
                    && status.compareAndSet(current, new Status(State.HALF_OPEN, 0, current.backoffNanos()));
        };
    }

    @Override
    public void onSuccess() {
        final Status current = status.get();
        if (current.state() == State.CLOSED) {
            record(false);
        } else if (current.state() == State.HALF_OPEN && status.compareAndSet(current, closed())) {
            window.set(new Window(clock.getAsLong()));
            consecutiveFailures.set(0);
            log.info("{} is available again", name);
        }
    }

    @Override
    public void onFailure() {
        final Status current = status.get();
        if (current.state() == State.CLOSED) {
            record(true);
        } else if (current.state() == State.HALF_OPEN) {
            final long backoff = Math.min(2 * current.backoffNanos(), settings.maxBackoffNanos());
            if (status.compareAndSet(current, open(backoff))) {
                log.warn("{} probe failed, failing fast for {} ms", name, TimeUnit.NANOSECONDS.toMillis(backoff));
            }
        }
    }

    @Override
    public void release() {
        final Status current = status.get();
        if (current.state() == State.HALF_OPEN) {
            status.compareAndSet(current, new Status(State.OPEN, clock.getAsLong(), current.backoffNanos()));
        }
    }

    private void record(boolean failure) {
        final Window current = currentWindow();
        final int calls = current.calls.incrementAndGet();
        if (!failure) {
            if (consecutiveFailures.get() != 0) {
                consecutiveFailures.set(0);
            }
            return;
        }
        final int failures = current.failures.incrementAndGet();
        final int streak = consecutiveFailures.incrementAndGet();
        if (calls >= settings.minCalls() && 100L * failures >= (long) settings.failurePercent() * calls) {
            trip(failures + " of " + calls + " calls failed");
        } else if (streak >= settings.consecutiveFailures()) {
            trip(streak + " calls in a row failed");
        }
    }

    private Window currentWindow() {
        final Window current = window.get();
        final long now = clock.getAsLong();
        if (now - current.start < settings.windowNanos()) {
            return current;
        }
        final Window next = new Window(now);
        return window.compareAndSet(current, next) ? next : window.get();
    }

    private void trip(String reason) {
        final Status current = status.get();
        if (current.state() == State.CLOSED && status.compareAndSet(current, open(settings.backoffNanos()))) {
            log.warn("{} is unavailable: {}, failing fast for {} ms", name, reason, settings.backoffMillis());
        }
    }

    private Status open(long backoffNanos) {
        return new Status(State.OPEN, clock.getAsLong() + backoffNanos, backoffNanos);
    }

    private Status closed() {
        return new Status(State.CLOSED, 0, settings.backoffNanos());
    }
}
