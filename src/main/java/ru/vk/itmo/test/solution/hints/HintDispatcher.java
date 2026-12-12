package ru.vk.itmo.test.solution.hints;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.vk.itmo.test.solution.client.ReplicaReply;
import ru.vk.itmo.test.solution.liveness.Liveness;
import ru.vk.itmo.test.solution.liveness.LivenessListener;

import java.io.Closeable;
import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

public final class HintDispatcher implements Closeable, LivenessListener {

    private static final Logger log = LoggerFactory.getLogger(HintDispatcher.class);

    private static final int HTTP_CREATED = 201;
    private static final long MICROS_PER_MILLI = 1_000;

    private final HintStore store;
    private final HintSender sender;
    private final List<String> targets;
    private final Liveness liveness;
    private final Settings settings;
    private final LongSupplier clockMillis;
    private final ScheduledExecutorService scheduler;
    private final Map<String, CompletableFuture<Void>> rounds = new ConcurrentHashMap<>();
    private final AtomicBoolean closed = new AtomicBoolean();

    public record Settings(long intervalMs, int batch, long batchPauseMs, long ttlMs, long stopTimeoutMs) {
        public Settings {
            if (intervalMs <= 0 || batch <= 0 || batchPauseMs < 0 || ttlMs <= 0 || stopTimeoutMs < 0) {
                throw new IllegalArgumentException("Invalid hint settings: interval " + intervalMs + " ms, batch "
                        + batch + ", pause " + batchPauseMs + " ms, ttl " + ttlMs + " ms");
            }
        }
    }

    public HintDispatcher(
            HintStore store,
            HintSender sender,
            List<String> targets,
            Liveness liveness,
            Settings settings,
            LongSupplier clockMillis
    ) {
        this.store = store;
        this.sender = sender;
        this.targets = List.copyOf(targets);
        this.liveness = liveness;
        this.settings = settings;
        this.clockMillis = clockMillis;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(
                Thread.ofPlatform().name("hint-dispatcher").daemon(true).factory()
        );
    }

    @SuppressWarnings("FutureReturnValueIgnored")
    public void start() {
        liveness.subscribe(this);
        scheduler.scheduleWithFixedDelay(
                this::tick, settings.intervalMs(), settings.intervalMs(), TimeUnit.MILLISECONDS
        );
    }

    /**
     * Safety net for hints stored while the target was up (a timeout, a 503) and for UP events that came during a
     * running round: starts a round for every target that is pending and alive.
     */
    public CompletableFuture<Void> tick() {
        final List<CompletableFuture<Void>> started = new ArrayList<>();
        try {
            for (final String target : targets) {
                if (closed.get()) {
                    break;
                }
                if (store.isPending(target) && liveness.isAlive(target)) {
                    startRound(target).ifPresent(started::add);
                }
            }
        } catch (RuntimeException e) {
            log.error("Hint dispatcher tick failed", e);
        }
        return CompletableFuture.allOf(started.toArray(CompletableFuture[]::new));
    }

    @Override
    public void onUp(String node) {
        if (closed.get() || !targets.contains(node) || !store.isPending(node)) {
            return;
        }
        try {
            scheduler.execute(() -> startRound(node));
        } catch (RejectedExecutionException e) {
            log.debug("Hint round for {} is not started, the dispatcher is stopping", node, e);
        }
    }

    @Override
    public void onDown(String node) {
        // A running round checks liveness before each batch
    }

    private Optional<CompletableFuture<Void>> startRound(String target) {
        final Round round = new Round(target, clockMillis.getAsLong());
        if (rounds.putIfAbsent(target, round.done) != null) {
            return Optional.empty();
        }
        if (store.takePending(target)) {
            nextBatch(round, Optional.empty());
        } else {
            finish(round);
        }
        return Optional.of(round.done);
    }

    private void nextBatch(Round round, Optional<MemorySegment> cursor) {
        try {
            batch(round, cursor);
        } catch (RuntimeException e) {
            log.error("Hint replay to {} failed", round.target, e);
            store.markPending(round.target);
            finish(round);
        }
    }

    @SuppressWarnings("FutureReturnValueIgnored")
    private void batch(Round round, Optional<MemorySegment> cursor) {
        if (closed.get() || !liveness.isAlive(round.target)) {
            store.markPending(round.target);
            finish(round);
            return;
        }
        final List<Hint> hints = store.pending(round.target, cursor, settings.batch());
        if (hints.isEmpty()) {
            finish(round);
            return;
        }
        final List<List<Hint>> groups = collapse(live(hints));
        final Optional<MemorySegment> next = Optional.of(hints.getLast().key());
        final boolean more = hints.size() == settings.batch();
        if (groups.isEmpty()) {
            continueOrFinish(round, next, more);
            return;
        }
        final List<CompletableFuture<Boolean>> sends = new ArrayList<>(groups.size());
        for (final List<Hint> group : groups) {
            sends.add(send(round, group));
        }
        CompletableFuture.allOf(sends.toArray(CompletableFuture[]::new)).whenComplete((ignored, error) -> {
            final boolean allDelivered = sends.stream().allMatch(CompletableFuture::join);
            if (allDelivered) {
                continueOrFinish(round, next, more);
            } else {
                store.markPending(round.target);
                finish(round);
            }
        });
    }

    private List<Hint> live(List<Hint> hints) {
        final long nowMicros = clockMillis.getAsLong() * MICROS_PER_MILLI;
        final long ttlMicros = settings.ttlMs() * MICROS_PER_MILLI;
        final List<Hint> result = new ArrayList<>(hints.size());
        for (final Hint hint : hints) {
            if (nowMicros - hint.meta().timestamp() > ttlMicros) {
                store.expired(hint);
                log.debug("Hint {} expired", hint);
            } else {
                result.add(hint);
            }
        }
        return result;
    }

    private static List<List<Hint>> collapse(List<Hint> hints) {
        final List<List<Hint>> groups = new ArrayList<>();
        for (final Hint hint : hints) {
            if (groups.isEmpty() || !groups.getLast().getFirst().meta().id().equals(hint.meta().id())) {
                groups.add(new ArrayList<>());
            }
            groups.getLast().add(hint);
        }
        return groups;
    }

    private CompletableFuture<Boolean> send(Round round, List<Hint> group) {
        final Hint newest = group.getLast();
        CompletableFuture<ReplicaReply> reply;
        try {
            reply = sender.send(round.target, newest.meta().id(), newest.value());
        } catch (RuntimeException e) {
            reply = CompletableFuture.failedFuture(e);
        }
        return reply.handle((response, error) -> {
            if (error != null || response.status() != HTTP_CREATED) {
                log.debug("Hint {} is not delivered: {}", newest, response, error);
                return false;
            }
            try {
                for (final Hint hint : group) {
                    store.delivered(hint);
                }
            } catch (RuntimeException e) {
                log.warn("Delivered hint {} is not removed", newest, e);
            }
            round.delivered.addAndGet(group.size());
            return true;
        });
    }

    @SuppressWarnings("FutureReturnValueIgnored")
    private void continueOrFinish(Round round, Optional<MemorySegment> cursor, boolean more) {
        if (!more) {
            finish(round);
            return;
        }
        try {
            if (settings.batchPauseMs() > 0) {
                scheduler.schedule(() -> nextBatch(round, cursor), settings.batchPauseMs(), TimeUnit.MILLISECONDS);
            } else {
                scheduler.execute(() -> nextBatch(round, cursor));
            }
        } catch (RejectedExecutionException e) {
            store.markPending(round.target);
            finish(round);
        }
    }

    private void finish(Round round) {
        rounds.remove(round.target, round.done);
        final long delivered = round.delivered.get();
        if (delivered > 0) {
            final long millis = Math.max(1, clockMillis.getAsLong() - round.startMillis);
            log.info("Delivered {} hints to {} in {} ms ({} hints/s)",
                    delivered, round.target, millis, delivered * 1000 / millis);
        }
        round.done.complete(null);
    }

    @Override
    public void close() {
        if (closed.getAndSet(true)) {
            return;
        }
        scheduler.shutdown();
        boolean interrupted = false;
        try {
            CompletableFuture.allOf(rounds.values().toArray(CompletableFuture[]::new))
                    .get(settings.stopTimeoutMs(), TimeUnit.MILLISECONDS);
            if (!scheduler.awaitTermination(settings.stopTimeoutMs(), TimeUnit.MILLISECONDS)) {
                log.warn("Hint dispatcher did not stop in {} ms", settings.stopTimeoutMs());
            }
        } catch (InterruptedException e) {
            interrupted = true;
        } catch (ExecutionException | TimeoutException e) {
            log.warn("Hint replay did not finish in {} ms", settings.stopTimeoutMs(), e);
        } finally {
            scheduler.shutdownNow();
            try {
                if (!scheduler.awaitTermination(settings.stopTimeoutMs(), TimeUnit.MILLISECONDS)) {
                    log.warn("Hint dispatcher did not terminate in {} ms after shutdownNow", settings.stopTimeoutMs());
                }
            } catch (InterruptedException e) {
                interrupted = true;
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static final class Round {
        private final String target;
        private final CompletableFuture<Void> done = new CompletableFuture<>();
        private final long startMillis;
        private final AtomicLong delivered = new AtomicLong();

        Round(String target, long startMillis) {
            this.target = target;
            this.startMillis = startMillis;
        }
    }
}
