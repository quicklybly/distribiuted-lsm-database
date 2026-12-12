package ru.vk.itmo.test.solution;

import one.nio.http.Request;
import one.nio.http.Response;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.vk.itmo.test.solution.client.ReplicaReply;
import ru.vk.itmo.test.solution.hints.HintStore;
import ru.vk.itmo.test.solution.liveness.Liveness;
import ru.vk.itmo.test.solution.replication.AckCollector;
import ru.vk.itmo.test.solution.replication.Quorum;
import ru.vk.itmo.test.solution.replication.VersionClock;
import ru.vk.itmo.test.solution.replication.VersionedValue;
import ru.vk.itmo.test.solution.sharding.ShardingStrategy;

import javax.annotation.Nullable;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import static one.nio.http.Response.ACCEPTED;
import static one.nio.http.Response.CREATED;
import static one.nio.http.Response.EMPTY;

final class ReplicaCoordinator {

    private static final Logger log = LoggerFactory.getLogger(ReplicaCoordinator.class);

    private static final int HTTP_INTERNAL_ERROR = 500;
    private static final int HTTP_UNAVAILABLE = 503;

    private final ShardingStrategy sharding;
    private final String selfUrl;
    private final ClusterRouter router;
    private final LocalReplica local;
    @Nullable
    private final RequestExecutor storage;
    private final Optional<HintStore> hints;
    private final Liveness liveness;
    private final VersionClock clock = new VersionClock();
    private final Map<Long, CompletableFuture<Void>> writeForwards = new ConcurrentHashMap<>();
    private final AtomicLong writeForwardIds = new AtomicLong();

    ReplicaCoordinator(
            ShardingStrategy sharding,
            String selfUrl,
            ClusterRouter router,
            LocalReplica local,
            @Nullable RequestExecutor storage,
            Optional<HintStore> hints,
            Liveness liveness
    ) {
        this.sharding = sharding;
        this.selfUrl = selfUrl;
        this.router = router;
        this.local = local;
        this.storage = storage;
        this.hints = hints;
        this.liveness = liveness;
    }

    CompletableFuture<Response> get(String id, Quorum quorum, Request request) {
        final List<String> replicas = sharding.replicasOf(id, quorum.from());
        if (!enoughAlive(replicas, quorum)) {
            return notEnoughReplicas();
        }
        final AckCollector collector = AckCollector.reads(quorum);
        replicate(id, replicas, () -> local.read(id), "GET", internalUri(request), Optional.empty(), collector);
        return collector.result();
    }

    CompletableFuture<Response> upsert(String id, byte[] value, Quorum quorum, Request request) {
        return write(id, VersionedValue.encode(clock.next(), value), quorum, request, CREATED);
    }

    CompletableFuture<Response> delete(String id, Quorum quorum, Request request) {
        return write(id, VersionedValue.encodeTombstone(clock.next()), quorum, request, ACCEPTED);
    }

    private CompletableFuture<Response> write(String id, byte[] stored, Quorum quorum, Request request, String status) {
        final List<String> replicas = sharding.replicasOf(id, quorum.from());
        if (!enoughAlive(replicas, quorum)) {
            return notEnoughReplicas();
        }
        final AckCollector collector = AckCollector.writes(quorum, status);
        replicate(
                id, replicas, () -> local.write(id, stored), "PUT", internalUri(request), Optional.of(stored),
                collector
        );
        return collector.result();
    }

    private boolean enoughAlive(List<String> replicas, Quorum quorum) {
        int live = 0;
        for (final String node : replicas) {
            if (node.equals(selfUrl) || liveness.isAlive(node)) {
                live++;
            }
        }
        return live >= quorum.ack();
    }

    private static CompletableFuture<Response> notEnoughReplicas() {
        return CompletableFuture.completedFuture(new Response(AckCollector.NOT_ENOUGH_REPLICAS, EMPTY));
    }

    @SuppressWarnings("FutureReturnValueIgnored")
    private void replicate(
            String id,
            List<String> replicas,
            Supplier<Response> localOperation,
            String method,
            String uri,
            Optional<byte[]> body,
            AckCollector collector
    ) {
        if (replicas.contains(selfUrl)) {
            submit(localOperation, collector);
        }
        for (final String node : replicas) {
            if (node.equals(selfUrl)) {
                continue;
            }
            if (liveness.isAlive(node)) {
                final CompletableFuture<Void> forward = router.forward(node, method, uri, body).thenAccept(reply -> {
                    if (reply.status() >= HTTP_INTERNAL_ERROR) {
                        body.ifPresent(stored -> handOff(node, id, stored));
                    }
                    collector.accept(reply);
                });
                if (body.isPresent()) {
                    track(forward);
                }
            } else {
                // Known down: hint right away instead of waiting for a send to fail
                body.ifPresent(stored -> handOff(node, id, stored));
                collector.accept(ReplicaReply.of(HTTP_UNAVAILABLE));
            }
        }
    }

    @SuppressWarnings("FutureReturnValueIgnored")
    private void track(CompletableFuture<Void> forward) {
        final long forwardId = writeForwardIds.incrementAndGet();
        writeForwards.put(forwardId, forward);
        forward.whenComplete((_, _) -> writeForwards.remove(forwardId));
    }

    void awaitWriteForwards(long timeoutMs) throws InterruptedException {
        final CompletableFuture<?>[] pending = writeForwards.values().toArray(CompletableFuture[]::new);
        if (pending.length == 0) {
            return;
        }
        try {
            CompletableFuture.allOf(pending).get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (ExecutionException e) {
            log.warn("A write forward failed while stopping", e);
        } catch (TimeoutException e) {
            log.warn("{} write forwards did not finish in {} ms, their hints may be lost",
                    writeForwards.size(), timeoutMs, e);
        }
    }

    private void handOff(String node, String id, byte[] stored) {
        try {
            hints.ifPresent(store -> store.store(node, id, stored));
        } catch (RuntimeException e) {
            log.error("Cannot store a hint for {}", node, e);
        }
    }

    private void submit(Supplier<Response> operation, AckCollector collector) {
        if (storage == null) {
            collector.accept(run(operation));
            return;
        }
        try {
            storage.execute(
                    () -> collector.accept(run(operation)),
                    () -> collector.accept(ReplicaReply.of(HTTP_UNAVAILABLE))
            );
        } catch (RejectedExecutionException e) {
            collector.accept(ReplicaReply.of(HTTP_UNAVAILABLE));
        }
    }

    private static ReplicaReply run(Supplier<Response> operation) {
        try {
            final Response response = operation.get();
            return new ReplicaReply(response.getStatus(), response.getBody());
        } catch (RuntimeException e) {
            log.error("Local replica operation failed", e);
            return ReplicaReply.of(HTTP_INTERNAL_ERROR);
        }
    }

    private static String internalUri(Request request) {
        return LocalReplica.PATH + request.getURI().substring(request.getPath().length());
    }
}
