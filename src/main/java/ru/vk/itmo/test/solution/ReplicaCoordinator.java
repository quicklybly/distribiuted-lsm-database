package ru.vk.itmo.test.solution;

import one.nio.http.Request;
import one.nio.http.Response;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.vk.itmo.test.solution.client.ReplicaReply;
import ru.vk.itmo.test.solution.replication.AckCollector;
import ru.vk.itmo.test.solution.replication.Quorum;
import ru.vk.itmo.test.solution.replication.VersionClock;
import ru.vk.itmo.test.solution.replication.VersionedValue;
import ru.vk.itmo.test.solution.sharding.ShardingStrategy;

import javax.annotation.Nullable;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.Supplier;

import static one.nio.http.Response.ACCEPTED;
import static one.nio.http.Response.CREATED;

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
    private final VersionClock clock = new VersionClock();

    ReplicaCoordinator(
            ShardingStrategy sharding,
            String selfUrl,
            ClusterRouter router,
            LocalReplica local,
            @Nullable RequestExecutor storage
    ) {
        this.sharding = sharding;
        this.selfUrl = selfUrl;
        this.router = router;
        this.local = local;
        this.storage = storage;
    }

    CompletableFuture<Response> get(String id, Quorum quorum, Request request) {
        final AckCollector collector = AckCollector.reads(quorum);
        replicate(id, quorum.from(), () -> local.read(id), "GET", internalUri(request), Optional.empty(), collector);
        return collector.result();
    }

    CompletableFuture<Response> upsert(String id, byte[] value, Quorum quorum, Request request) {
        return write(id, VersionedValue.encode(clock.next(), value), quorum, request, CREATED);
    }

    CompletableFuture<Response> delete(String id, Quorum quorum, Request request) {
        return write(id, VersionedValue.encodeTombstone(clock.next()), quorum, request, ACCEPTED);
    }

    private CompletableFuture<Response> write(String id, byte[] stored, Quorum quorum, Request request, String status) {
        final AckCollector collector = AckCollector.writes(quorum, status);
        replicate(
                id, quorum.from(), () -> local.write(id, stored), "PUT", internalUri(request), Optional.of(stored),
                collector
        );
        return collector.result();
    }

    @SuppressWarnings("FutureReturnValueIgnored")
    private void replicate(
            String id,
            int from,
            Supplier<Response> localOperation,
            String method,
            String uri,
            Optional<byte[]> body,
            AckCollector collector
    ) {
        final List<String> replicas = sharding.replicasOf(id, from);
        if (replicas.contains(selfUrl)) {
            submit(localOperation, collector);
        }
        for (final String node : replicas) {
            if (!node.equals(selfUrl)) {
                router.forward(node, method, uri, body).thenAccept(collector::accept);
            }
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
