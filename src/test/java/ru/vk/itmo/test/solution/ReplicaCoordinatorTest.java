package ru.vk.itmo.test.solution;

import one.nio.http.Request;
import one.nio.http.Response;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import ru.vk.itmo.dao.Config;
import ru.vk.itmo.test.reference.dao.ReferenceDao;
import ru.vk.itmo.test.solution.breaker.CircuitBreaker;
import ru.vk.itmo.test.solution.client.NodeClient;
import ru.vk.itmo.test.solution.client.ReplicaReply;
import ru.vk.itmo.test.solution.hints.Hint;
import ru.vk.itmo.test.solution.hints.HintStore;
import ru.vk.itmo.test.solution.liveness.Liveness;
import ru.vk.itmo.test.solution.replication.Quorum;
import ru.vk.itmo.test.solution.replication.VersionedValue;
import ru.vk.itmo.test.solution.replication.VersionedValueReconciler;

import java.io.IOException;
import java.net.ConnectException;
import java.net.http.HttpTimeoutException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(value = 30, unit = TimeUnit.SECONDS)
class ReplicaCoordinatorTest {

    private static final String SELF = "http://localhost:1";
    private static final String REMOTE = "http://localhost:2";
    private static final String REMOTE2 = "http://localhost:3";
    private static final List<String> CLUSTER = List.of(SELF, REMOTE, REMOTE2);

    @TempDir
    Path dir;

    private volatile Supplier<CompletableFuture<ReplicaReply>> remote = () -> reply(201);
    private volatile Supplier<CompletableFuture<ReplicaReply>> remote2 = () -> reply(201);
    private final Set<String> down = ConcurrentHashMap.newKeySet();
    private final Queue<String> forwarded = new ConcurrentLinkedQueue<>();
    private ReferenceDao data;
    private HintStore hints;
    private ClusterRouter router;
    private ReplicaCoordinator coordinator;

    @BeforeEach
    void open() throws IOException {
        data = new ReferenceDao(new Config(Files.createDirectories(dir.resolve("data")), Long.MAX_VALUE),
                ReferenceDao.DEFAULT_COMPACTION_THRESHOLD, VersionedValueReconciler.INSTANCE);
        hints = new HintStore(new ReferenceDao(new Config(Files.createDirectories(dir.resolve("hints")), Long.MAX_VALUE)), List.of(REMOTE, REMOTE2));
        router = new ClusterRouter(CLUSTER, SELF, new NodeClient() {
            @Override
            public CompletableFuture<ReplicaReply> invoke(
                    String node, String method, String uri, Optional<byte[]> body
            ) {
                forwarded.add(node);
                return node.equals(REMOTE2) ? remote2.get() : remote.get();
            }

            @Override
            public void close() {
            }
        }, url -> CircuitBreaker.DISABLED);
        final Liveness liveness = node -> !down.contains(node);
        coordinator = new ReplicaCoordinator(
                (key, from) -> CLUSTER.subList(0, from), SELF, router, new LocalReplica(data), null,
                Optional.of(hints), liveness
        );
    }

    @AfterEach
    void close() throws IOException {
        router.close();
        data.close();
        hints.close();
    }

    @ParameterizedTest
    @ValueSource(ints = {500, 502, 503, 504})
    void serverErrorRepliesAreHinted(int status) {
        remote = () -> reply(status);
        assertEquals(201, put("k", "v", 1, 2).getStatus());

        final List<Hint> stored = hints.pending(REMOTE, Optional.empty(), 10);
        assertEquals(1, stored.size());
        assertEquals("k", stored.getFirst().meta().id());
        assertArrayEquals("v".getBytes(UTF_8), VersionedValue.decode(stored.getFirst().value()).value()
                .toArray(JAVA_BYTE));
    }

    @Test
    void refusedAndTimedOutRemotesAreHinted() {
        remote = () -> CompletableFuture.failedFuture(new ConnectException("refused"));
        put("refused", "v", 1, 2);
        remote = () -> CompletableFuture.failedFuture(new HttpTimeoutException("timeout"));
        put("timeout", "v", 1, 2);

        assertEquals(List.of("refused", "timeout"), ids());
    }

    @ParameterizedTest
    @ValueSource(ints = {201, 404, 400})
    void otherRepliesAreNotHinted(int status) {
        remote = () -> reply(status);
        put("k", "v", 1, 2);

        assertEquals(List.of(), ids());
    }

    @Test
    void deletesAreHintedAsTombstones() {
        remote = () -> reply(502);
        assertEquals(202, coordinator.delete("k", quorum(1, 2), request(Request.METHOD_DELETE, "k", 1, 2))
                .join().getStatus());

        final List<Hint> stored = hints.pending(REMOTE, Optional.empty(), 10);
        assertEquals(1, stored.size());
        assertTrue(VersionedValue.decode(stored.getFirst().value()).tombstone());
    }

    @Test
    void readsAreNotHinted() {
        remote = () -> reply(502);
        coordinator.get("k", quorum(1, 2), request(Request.METHOD_GET, "k", 1, 2)).join();

        assertEquals(List.of(), ids());
    }

    @Test
    void localOnlyWriteIsNotHinted() {
        remote = () -> reply(502);
        put("k", "v", 1, 1);

        assertEquals(List.of(), ids());
    }

    @Test
    void lateReplyAfterQuorumIsStillHinted() {
        final CompletableFuture<ReplicaReply> late = new CompletableFuture<>();
        remote = () -> late;
        final CompletableFuture<Response> response =
                coordinator.upsert("k", "v".getBytes(UTF_8), quorum(1, 2), request(Request.METHOD_PUT, "k", 1, 2));
        assertEquals(201, response.join().getStatus());
        assertEquals(List.of(), ids());

        late.complete(ReplicaReply.of(504));

        assertEquals(List.of("k"), ids());
    }

    @Test
    @Timeout(10)
    void awaitWriteForwardsReturnsAfterLateFailureIsHinted() throws Exception {
        final CompletableFuture<ReplicaReply> late = new CompletableFuture<>();
        remote = () -> late;
        assertEquals(201, put("k", "v", 1, 2).getStatus());

        final CompletableFuture<Void> awaited = CompletableFuture.runAsync(() -> {
            try {
                coordinator.awaitWriteForwards(TimeUnit.SECONDS.toMillis(5));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        Thread.sleep(100);
        assertFalse(awaited.isDone());

        late.complete(ReplicaReply.of(502));
        awaited.join();

        assertEquals(List.of("k"), ids());
    }

    @Test
    @Timeout(10)
    void awaitWriteForwardsGivesUpAfterTimeout() throws Exception {
        remote = CompletableFuture::new;
        assertEquals(201, put("k", "v", 1, 2).getStatus());

        final long start = System.nanoTime();
        coordinator.awaitWriteForwards(100);

        assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(5));
        assertEquals(List.of(), ids());
    }

    @Test
    void failedQuorumIsStillHinted() {
        remote = () -> reply(502);
        assertEquals(504, put("k", "v", 2, 2).getStatus());

        assertEquals(List.of("k"), ids());
        assertFalse(hints.pending(REMOTE, Optional.empty(), 10).isEmpty());
    }

    @Test
    void writeWithTooFewLiveReplicasFailsFastWithoutSideEffects() {
        down.add(REMOTE);

        assertEquals(504, put("k", "v", 2, 2).getStatus());
        assertEquals(504, coordinator.delete("d", quorum(2, 2), request(Request.METHOD_DELETE, "d", 2, 2))
                .join().getStatus());

        assertEquals(List.of(), List.copyOf(forwarded));
        assertEquals(List.of(), ids());
        assertEquals(404, new LocalReplica(data).read("k").getStatus());
        assertEquals(404, new LocalReplica(data).read("d").getStatus());
        assertFalse(data.all().hasNext());
    }

    @Test
    void readWithTooFewLiveReplicasFailsFast() {
        put("k", "v", 1, 1);
        down.add(REMOTE);
        down.add(REMOTE2);

        final Response response = coordinator.get("k", quorum(2, 3), request(Request.METHOD_GET, "k", 2, 3)).join();

        assertEquals(504, response.getStatus());
        assertEquals(List.of(), List.copyOf(forwarded));
    }

    @Test
    void knownDownReplicaIsHintedWithoutForward() {
        down.add(REMOTE);

        assertEquals(201, put("k", "v", 2, 3).getStatus());

        assertEquals(List.of(REMOTE2), List.copyOf(forwarded));
        assertEquals(List.of("k"), ids());
        assertEquals(List.of(), ids(REMOTE2));
    }

    @Test
    void knownDownReplicaCountsAsFailure() {
        down.add(REMOTE);
        remote2 = () -> reply(502);

        assertEquals(504, put("k", "v", 2, 3).getStatus());

        assertEquals(List.of(REMOTE2), List.copyOf(forwarded));
        assertEquals(List.of("k"), ids());
        assertEquals(List.of("k"), ids(REMOTE2));
    }

    @Test
    void knownDownReplicaIsNotReadFrom() {
        down.add(REMOTE);
        remote = () -> {
            throw new AssertionError("a known down replica is not forwarded to");
        };

        final Response response = coordinator.get("k", quorum(1, 2), request(Request.METHOD_GET, "k", 1, 2)).join();

        assertEquals(404, response.getStatus());
        assertEquals(List.of(), List.copyOf(forwarded));
    }

    private Response put(String id, String value, int ack, int from) {
        return coordinator.upsert(
                id, value.getBytes(UTF_8), quorum(ack, from), request(Request.METHOD_PUT, id, ack, from)
        ).join();
    }

    private List<String> ids() {
        return ids(REMOTE);
    }

    private List<String> ids(String target) {
        return hints.pending(target, Optional.empty(), 10).stream().map(hint -> hint.meta().id()).toList();
    }

    private static Quorum quorum(int ack, int from) {
        return new Quorum(ack, from);
    }

    private static Request request(int method, String id, int ack, int from) {
        return new Request(method, "/v0/entity?id=" + id + "&ack=" + ack + "&from=" + from, true);
    }

    private static CompletableFuture<ReplicaReply> reply(int status) {
        return CompletableFuture.completedFuture(ReplicaReply.of(status));
    }
}
