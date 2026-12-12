package ru.vk.itmo.test.solution.liveness;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import ru.vk.itmo.test.solution.client.NodeClient;
import ru.vk.itmo.test.solution.client.ReplicaReply;

import java.net.ConnectException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HeartbeatTest {

    private static final String SELF = "http://self:1";
    private static final String A = "http://a:1";
    private static final String B = "http://b:1";
    private static final long LAG_MS = 1_000;

    private final AtomicLong clock = new AtomicLong(TimeUnit.SECONDS.toNanos(100));
    private static final long GENERATION = 77;

    private final Queue<String> pinged = new ConcurrentLinkedQueue<>();
    private final Queue<String> uris = new ConcurrentLinkedQueue<>();
    private final Queue<String> events = new ConcurrentLinkedQueue<>();
    private final Map<String, Function<String, CompletableFuture<ReplicaReply>>> replies = new ConcurrentHashMap<>();
    private FailureDetector detector;
    private Heartbeat heartbeat;

    @BeforeEach
    void open() {
        detector = new FailureDetector(SELF, List.of(SELF, A, B), LAG_MS, clock::get);
        detector.subscribe(new LivenessListener() {
            @Override
            public void onUp(String node) {
                events.add("up " + node);
            }

            @Override
            public void onDown(String node) {
                events.add("down " + node);
            }
        });
        replies.put(A, _ -> pong(1));
        replies.put(B, _ -> pong(1));
        heartbeat = new Heartbeat(detector, new NodeClient() {
            @Override
            public CompletableFuture<ReplicaReply> invoke(
                    String node, String method, String uri, Optional<byte[]> body
            ) {
                assertEquals("GET", method);
                uris.add(uri);
                pinged.add(node);
                return replies.get(node).apply(node);
            }

            @Override
            public void close() {
            }
        }, SELF, GENERATION, List.of(A, B), 200);
    }

    @AfterEach
    void close() {
        heartbeat.close();
    }

    @Test
    void okReplyUpdatesLastSeen() {
        advance(LAG_MS / 2);
        tick();
        advance(LAG_MS / 2 + 1);

        assertTrue(detector.isAlive(A));
        assertTrue(detector.isAlive(B));
        assertEquals(List.of(A, B), List.copyOf(pinged));
    }

    @Test
    void parsedGenerationIsPassedToDetector() {
        tick();
        replies.put(A, _ -> pong(2));

        tick();

        assertEquals(List.of("up " + A), List.copyOf(events));
    }

    @Test
    void failuresDoNotUpdateLastSeen() {
        replies.put(A, _ -> CompletableFuture.failedFuture(new ConnectException("refused")));
        replies.put(B, _ -> CompletableFuture.completedFuture(ReplicaReply.of(503)));
        advance(LAG_MS / 2);
        tick();
        replies.put(A, _ -> CompletableFuture.failedFuture(new RejectedExecutionException("full")));
        replies.put(B, _ -> {
            throw new IllegalStateException("client is broken");
        });
        tick();
        advance(LAG_MS / 2 + 1);

        assertFalse(detector.isAlive(A));
        assertFalse(detector.isAlive(B));
        assertEquals(4, pinged.size());
    }

    @Test
    void malformedBodyDoesNotUpdateLastSeen() {
        replies.put(A, _ -> CompletableFuture.completedFuture(ReplicaReply.of(200)));
        advance(LAG_MS / 2);
        tick();
        advance(LAG_MS / 2 + 1);

        assertFalse(detector.isAlive(A));
        assertTrue(detector.isAlive(B));
    }

    @Test
    void atMostOnePingInFlightPerPeer() {
        final CompletableFuture<ReplicaReply> slow = new CompletableFuture<>();
        replies.put(A, _ -> slow);

        tick();
        tick();
        tick();

        assertEquals(1, pinged.stream().filter(A::equals).count());
        assertEquals(3, pinged.stream().filter(B::equals).count());

        slow.complete(pong(1).join());
        tick();

        assertEquals(2, pinged.stream().filter(A::equals).count());
    }

    @Test
    void everyTickChecksDetector() {
        final CompletableFuture<ReplicaReply> never = new CompletableFuture<>();
        replies.put(A, _ -> never);
        replies.put(B, _ -> never);
        tick();
        assertEquals(List.of(), List.copyOf(events));

        advance(LAG_MS + 1);
        tick();

        assertEquals(List.of("down " + A, "down " + B), List.copyOf(events));
    }

    @Test
    void pingNamesSenderAndGeneration() {
        tick();

        assertEquals(List.of(Heartbeat.PATH + "?from=http%3A%2F%2Fself%3A1&generation=" + GENERATION),
                uris.stream().distinct().toList());
    }

    @Test
    void tickCompletesWhenPingsComplete() {
        final CompletableFuture<ReplicaReply> slow = new CompletableFuture<>();
        replies.put(A, _ -> slow);

        final CompletableFuture<Void> round = heartbeat.tick();
        assertFalse(round.isDone());

        slow.completeExceptionally(new ConnectException("refused"));
        assertTrue(round.isDone());
        assertFalse(round.isCompletedExceptionally());
    }

    @Test
    void generationRoundTrips() {
        assertEquals(Optional.of(-42L), Heartbeat.decodeGeneration(Heartbeat.encodeGeneration(-42L)));
        assertEquals(Optional.empty(), Heartbeat.decodeGeneration(new byte[3]));
    }

    private void tick() {
        assertFalse(heartbeat.tick().isCompletedExceptionally());
    }

    private static CompletableFuture<ReplicaReply> pong(long generation) {
        return CompletableFuture.completedFuture(new ReplicaReply(200, Heartbeat.encodeGeneration(generation)));
    }

    private void advance(long millis) {
        clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(millis));
    }
}
