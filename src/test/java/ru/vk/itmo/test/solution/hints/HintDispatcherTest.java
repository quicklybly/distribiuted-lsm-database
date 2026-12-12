package ru.vk.itmo.test.solution.hints;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import ru.vk.itmo.dao.Config;
import ru.vk.itmo.test.reference.dao.ReferenceDao;
import ru.vk.itmo.test.solution.client.ReplicaReply;
import ru.vk.itmo.test.solution.liveness.Liveness;
import ru.vk.itmo.test.solution.replication.VersionedValue;

import java.io.IOException;
import java.net.ConnectException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(value = 30, unit = TimeUnit.SECONDS)
class HintDispatcherTest {

    private static final String A = "http://a:1";
    private static final String B = "http://b:1";
    private static final int BATCH = 4;
    private static final long TTL_MS = 60_000;
    private static final long NOW_MS = 1_000_000;

    @TempDir
    Path dir;

    private final AtomicLong clock = new AtomicLong(NOW_MS);
    private final Queue<Sent> sent = new ConcurrentLinkedQueue<>();
    private final Set<String> down = ConcurrentHashMap.newKeySet();
    private final Liveness liveness = node -> !down.contains(node);
    private volatile Function<Sent, CompletableFuture<ReplicaReply>> replies = sent -> reply(201);
    private HintStore store;
    private HintDispatcher dispatcher;

    @SuppressWarnings("ArrayRecordComponent")
    private record Sent(String node, String id, byte[] body) {
    }

    @BeforeEach
    void open() throws IOException {
        store = new HintStore(new ReferenceDao(new Config(dir, Long.MAX_VALUE)), List.of(A, B));
        dispatcher = new HintDispatcher(store, (node, id, body) -> {
            final Sent call = new Sent(node, id, body);
            sent.add(call);
            return replies.apply(call);
        }, List.of(A, B), liveness, new HintDispatcher.Settings(1_000, BATCH, 0, TTL_MS, 5_000), clock::get);
    }

    @AfterEach
    void close() throws IOException {
        dispatcher.close();
        store.close();
    }

    @Test
    void deliversAndRemovesOnCreated() {
        final byte[] value = value(NOW_MS, "v");
        store.store(A, "k", value);

        tick();

        assertEquals(1, sent.size());
        final Sent call = sent.peek();
        assertEquals(A, call.node());
        assertEquals("k", call.id());
        assertArrayEquals(value, call.body());
        assertEquals(List.of(), store.pending(A, Optional.empty(), 10));
        assertFalse(store.isPending(A));
        assertEquals(1, store.delivered());
    }

    @Test
    void keepsHintOnServerErrorAndException() {
        store.store(A, "k", value(NOW_MS, "v"));
        for (final CompletableFuture<ReplicaReply> failure : List.of(
                reply(503), reply(504), reply(500), reply(404),
                CompletableFuture.<ReplicaReply>failedFuture(new ConnectException("refused"))
        )) {
            replies = call -> failure;
            tick();
            assertEquals(1, store.pending(A, Optional.empty(), 10).size());
            assertTrue(store.isPending(A));
        }
        replies = call -> {
            throw new IllegalStateException("sender is broken");
        };
        tick();
        assertEquals(1, store.pending(A, Optional.empty(), 10).size());
        assertTrue(store.isPending(A));

        replies = call -> reply(201);
        tick();
        assertEquals(List.of(), store.pending(A, Optional.empty(), 10));
    }

    @Test
    void failureStopsRoundOnlyForThatNode() {
        for (int i = 0; i < 10; i++) {
            store.store(A, "a" + i, value(NOW_MS, "v"));
            store.store(B, "b" + i, value(NOW_MS, "v"));
        }
        replies = call -> call.node().equals(A) ? reply(502) : reply(201);

        tick();

        assertEquals(BATCH, sent.stream().filter(call -> call.node().equals(A)).count());
        assertEquals(10, sent.stream().filter(call -> call.node().equals(B)).count());
        assertEquals(10, store.pending(A, Optional.empty(), 100).size());
        assertEquals(List.of(), store.pending(B, Optional.empty(), 100));
        assertTrue(store.isPending(A));
        assertFalse(store.isPending(B));
    }

    @Test
    void upEventStartsRoundWhenPending() {
        store.store(A, "k", value(NOW_MS, "v"));

        dispatcher.onUp(A);

        awaitSent(1);
        assertEquals(A, sent.peek().node());
        awaitNotPending(A);
        assertEquals(List.of(), store.pending(A, Optional.empty(), 10));
    }

    @Test
    void upEventDoesNothingWhenNotPending() {
        tick();
        assertFalse(store.isPending(A));
        store.store(B, "k", value(NOW_MS, "v"));

        dispatcher.onUp(A);
        // The scheduler is single-threaded: B's round runs after anything onUp(A) could have scheduled
        dispatcher.onUp(B);

        awaitSent(1);
        assertEquals(List.of(B), sent.stream().map(Sent::node).toList());
    }

    @Test
    void tickSkipsTargetsKnownDown() {
        store.store(A, "a", value(NOW_MS, "v"));
        store.store(B, "b", value(NOW_MS, "v"));
        down.add(A);

        tick();

        assertEquals(List.of(B), sent.stream().map(Sent::node).toList());
        assertEquals(List.of("a"), ids(store.pending(A, Optional.empty(), 10)));
        assertTrue(store.isPending(A));

        down.remove(A);
        tick();

        assertEquals(List.of(), store.pending(A, Optional.empty(), 10));
    }

    @Test
    void roundStopsBetweenBatchesWhenTargetGoesDown() {
        for (int i = 0; i < BATCH * 2; i++) {
            store.store(A, "k" + i, value(NOW_MS, "v"));
        }
        replies = call -> {
            down.add(A);
            return reply(201);
        };

        tick();

        assertEquals(BATCH, sent.size());
        assertEquals(BATCH, store.pending(A, Optional.empty(), 100).size());
        assertTrue(store.isPending(A));
    }

    @Test
    void scheduledTickSurvivesExceptions() {
        store.store(A, "k", value(NOW_MS, "v"));
        final AtomicInteger calls = new AtomicInteger();
        final Liveness failingOnce = node -> {
            if (calls.getAndIncrement() == 0) {
                throw new IllegalStateException("broken liveness");
            }
            return true;
        };
        try (HintDispatcher ticking = new HintDispatcher(store, (node, id, body) -> {
            sent.add(new Sent(node, id, body));
            return reply(201);
        }, List.of(A), failingOnce, new HintDispatcher.Settings(10, BATCH, 0, TTL_MS, 5_000), clock::get)) {
            ticking.start();
            awaitSent(1);
        }

        assertTrue(calls.get() > 1);
        assertEquals(List.of(), store.pending(A, Optional.empty(), 10));
    }

    @Test
    void collapsesVersionsAndSendsNewest() {
        store.store(A, "k", value(NOW_MS - 3, "v1"));
        store.store(A, "k", value(NOW_MS - 1, "v3"));
        store.store(A, "k", value(NOW_MS - 2, "v2"));
        store.store(A, "other", value(NOW_MS, "o"));

        tick();

        assertEquals(List.of("k", "other"), sent.stream().map(Sent::id).toList());
        assertArrayEquals(value(NOW_MS - 1, "v3"), sent.peek().body());
        assertEquals(List.of(), store.pending(A, Optional.empty(), 10));
        assertEquals(4, store.delivered());
    }

    @Test
    void dropsExpiredHintsWithoutSending() {
        store.store(A, "old", value(NOW_MS - TTL_MS - 1, "v"));
        store.store(A, "fresh", value(NOW_MS - TTL_MS + 1, "v"));

        tick();

        assertEquals(List.of("fresh"), sent.stream().map(Sent::id).toList());
        assertEquals(1, store.expired());
        assertEquals(List.of(), store.pending(A, Optional.empty(), 10));
    }

    @Test
    void drainsMoreThanBatchAcrossChainedBatches() {
        final int count = BATCH * 5 + 1;
        for (int i = 0; i < count; i++) {
            store.store(A, String.format("k%03d", i), value(NOW_MS, "v"));
        }

        tick();

        assertEquals(count, sent.size());
        assertEquals(List.of(), store.pending(A, Optional.empty(), count));
        assertEquals(count, store.delivered());
    }

    @Test
    void hintStoredDuringRoundSetsPendingAgain() {
        store.store(A, "b", value(NOW_MS, "v"));
        replies = call -> {
            if (call.id().equals("b")) {
                store.store(A, "a", value(NOW_MS, "late"));
            }
            return reply(201);
        };

        tick();

        assertTrue(store.isPending(A));
        assertEquals(List.of("b"), sent.stream().map(Sent::id).toList());

        tick();

        assertEquals(List.of("b", "a"), sent.stream().map(Sent::id).toList());
        assertEquals(List.of(), store.pending(A, Optional.empty(), 10));
        assertFalse(store.isPending(A));
    }

    @Test
    void roundInFlightIsNotStartedTwice() {
        store.store(A, "k", value(NOW_MS, "v"));
        final CompletableFuture<ReplicaReply> slow = new CompletableFuture<>();
        replies = call -> slow;

        final CompletableFuture<Void> first = dispatcher.tick();
        store.markPending(A);
        tick();
        assertEquals(1, sent.size());
        assertFalse(first.isDone());

        slow.complete(ReplicaReply.of(201));
        first.join();
        assertEquals(List.of(), store.pending(A, Optional.empty(), 10));
    }

    @Test
    void mixedBatchRemovesOnlyDeliveredAndStopsRound() {
        for (int i = 0; i < 6; i++) {
            store.store(A, "k" + i, value(NOW_MS, "v"));
        }
        replies = call -> call.id().equals("k3") ? reply(502) : reply(201);

        tick();

        assertEquals(List.of("k0", "k1", "k2", "k3"), sent.stream().map(Sent::id).sorted().toList());
        assertEquals(List.of("k3", "k4", "k5"), ids(store.pending(A, Optional.empty(), 10)));
        assertEquals(3, store.delivered());
        assertTrue(store.isPending(A));

        replies = call -> reply(201);
        tick();

        assertEquals(List.of(), store.pending(A, Optional.empty(), 10));
        assertFalse(store.isPending(A));
    }

    @Test
    void batchPauseStillDrainsEverything() {
        final int count = BATCH * 3 + 1;
        for (int i = 0; i < count; i++) {
            store.store(A, String.format("k%03d", i), value(NOW_MS, "v"));
        }
        try (HintDispatcher paused = new HintDispatcher(store, (node, id, body) -> {
            sent.add(new Sent(node, id, body));
            return reply(201);
        }, List.of(A, B), liveness, new HintDispatcher.Settings(1_000, BATCH, 10, TTL_MS, 5_000), clock::get)) {
            paused.tick().orTimeout(10, TimeUnit.SECONDS).join();
        }

        assertEquals(count, sent.size());
        assertEquals(List.of(), store.pending(A, Optional.empty(), count));
        assertEquals(count, store.delivered());
    }

    @Test
    void closeDuringRoundFinishesRoundAndKeepsUnsentHints() throws Exception {
        for (int i = 0; i <= BATCH; i++) {
            store.store(A, "k" + i, value(NOW_MS, "v"));
        }
        final CompletableFuture<ReplicaReply> inFlight = new CompletableFuture<>();
        replies = call -> inFlight;

        final CompletableFuture<Void> round = dispatcher.tick();
        assertEquals(BATCH, sent.size());
        final Thread closer = new Thread(dispatcher::close, "test-closer");
        closer.start();
        while (closer.getState() != Thread.State.TIMED_WAITING && closer.isAlive()) {
            Thread.onSpinWait();
        }
        assertFalse(round.isDone());

        inFlight.complete(ReplicaReply.of(201));
        round.orTimeout(10, TimeUnit.SECONDS).join();
        closer.join(10_000);

        assertFalse(closer.isAlive());
        assertEquals(BATCH, sent.size());
        assertEquals(List.of("k" + BATCH), ids(store.pending(A, Optional.empty(), 10)));
        assertEquals(BATCH, store.delivered());
        assertTrue(store.isPending(A));
    }

    @Test
    void offloadedSenderRunsBlockingSenderOnExecutor() {
        final List<String> threads = new ArrayList<>();
        final HintSender blocking = (node, id, body) -> {
            threads.add(Thread.currentThread().getName());
            return reply(201);
        };
        final ExecutorService pool = Executors.newSingleThreadExecutor(runnable -> new Thread(runnable, "offload"));
        try {
            final ReplicaReply result = HintSender.offloaded(blocking, pool).send(A, "k", new byte[0])
                    .orTimeout(10, TimeUnit.SECONDS).join();
            assertEquals(201, result.status());
            assertEquals(List.of("offload"), threads);
        } finally {
            pool.shutdownNow();
        }
    }

    private static List<String> ids(List<Hint> hints) {
        return hints.stream().map(hint -> hint.meta().id()).toList();
    }

    private void awaitSent(int count) {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (sent.size() < count) {
            assertTrue(System.nanoTime() < deadline, "Expected " + count + " sends, got " + sent.size());
            Thread.onSpinWait();
        }
    }

    private void awaitNotPending(String target) {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (store.isPending(target) || !store.pending(target, Optional.empty(), 1).isEmpty()) {
            assertTrue(System.nanoTime() < deadline, target + " still has pending hints");
            Thread.onSpinWait();
        }
    }

    private void tick() {
        dispatcher.tick().orTimeout(10, TimeUnit.SECONDS).join();
    }

    private static CompletableFuture<ReplicaReply> reply(int status) {
        return CompletableFuture.completedFuture(ReplicaReply.of(status));
    }

    private static byte[] value(long millis, String value) {
        return VersionedValue.encode(millis * 1_000, value.getBytes(UTF_8));
    }
}
