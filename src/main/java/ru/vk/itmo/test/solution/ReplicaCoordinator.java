package ru.vk.itmo.test.solution;

import one.nio.http.Request;
import one.nio.http.Response;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.vk.itmo.test.solution.replication.Quorum;
import ru.vk.itmo.test.solution.replication.VersionClock;
import ru.vk.itmo.test.solution.replication.VersionedValue;
import ru.vk.itmo.test.solution.sharding.ShardingStrategy;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.Supplier;

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static one.nio.http.Request.METHOD_GET;
import static one.nio.http.Request.METHOD_PUT;
import static one.nio.http.Response.ACCEPTED;
import static one.nio.http.Response.CREATED;
import static one.nio.http.Response.EMPTY;
import static one.nio.http.Response.INTERNAL_ERROR;
import static one.nio.http.Response.NOT_FOUND;
import static one.nio.http.Response.SERVICE_UNAVAILABLE;

final class ReplicaCoordinator {

    private static final Logger log = LoggerFactory.getLogger(ReplicaCoordinator.class);

    private static final String NOT_ENOUGH_REPLICAS = "504 Not Enough Replicas";
    private static final int HTTP_OK = 200;
    private static final int HTTP_CREATED = 201;
    private static final int HTTP_NOT_FOUND = 404;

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

    Response get(String id, Quorum quorum, Request request) {
        final Request internal = new Request(METHOD_GET, internalUri(request), true);
        int successes = 0;
        Optional<VersionedValue> newest = Optional.empty();
        for (final Response reply : replicate(id, quorum.from(), () -> local.read(id), internal)) {
            if (reply.getStatus() == HTTP_OK) {
                successes++;
                final VersionedValue value = VersionedValue.decode(reply.getBody());
                if (newest.isEmpty() || value.newerThan(newest.get())) {
                    newest = Optional.of(value);
                }
            } else if (reply.getStatus() == HTTP_NOT_FOUND) {
                successes++;
            }
        }
        if (successes < quorum.ack()) {
            return new Response(NOT_ENOUGH_REPLICAS, EMPTY);
        }
        return newest.filter(value -> !value.tombstone())
                .map(value -> Response.ok(value.value().toArray(JAVA_BYTE)))
                .orElseGet(() -> new Response(NOT_FOUND, EMPTY));
    }

    Response upsert(String id, byte[] value, Quorum quorum, Request request) {
        return write(id, VersionedValue.encode(clock.next(), value), quorum, request, CREATED);
    }

    Response delete(String id, Quorum quorum, Request request) {
        return write(id, VersionedValue.encodeTombstone(clock.next()), quorum, request, ACCEPTED);
    }

    private Response write(String id, byte[] stored, Quorum quorum, Request request, String status) {
        final Request internal = new Request(METHOD_PUT, internalUri(request), true);
        internal.setBody(stored);
        int successes = 0;
        for (final Response reply : replicate(id, quorum.from(), () -> local.write(id, stored), internal)) {
            if (reply.getStatus() == HTTP_CREATED) {
                successes++;
            }
        }
        return new Response(successes < quorum.ack() ? NOT_ENOUGH_REPLICAS : status, EMPTY);
    }

    private List<Response> replicate(String id, int from, Supplier<Response> localOperation, Request internal) {
        final List<String> replicas = sharding.replicasOf(id, from);
        final Optional<FutureTask<Response>> localReply = replicas.contains(selfUrl)
                ? Optional.of(submit(localOperation))
                : Optional.empty();
        final List<Response> replies = new ArrayList<>(from);
        for (final String node : replicas) {
            if (!node.equals(selfUrl)) {
                replies.add(router.forward(node, internal));
            }
        }
        localReply.ifPresent(task -> replies.add(await(task)));
        return replies;
    }

    private FutureTask<Response> submit(Supplier<Response> operation) {
        final FutureTask<Response> task = new FutureTask<>(operation::get);
        if (storage == null) {
            task.run();
            return task;
        }
        try {
            storage.execute(task, () -> task.cancel(false));
        } catch (RejectedExecutionException e) {
            task.cancel(false);
        }
        return task;
    }

    private static Response await(FutureTask<Response> task) {
        try {
            return task.get();
        } catch (CancellationException e) {
            return new Response(SERVICE_UNAVAILABLE, EMPTY);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new Response(SERVICE_UNAVAILABLE, EMPTY);
        } catch (ExecutionException e) {
            log.error("Local replica operation failed", e);
            return new Response(INTERNAL_ERROR, EMPTY);
        }
    }

    private static String internalUri(Request request) {
        return LocalReplica.PATH + request.getURI().substring(request.getPath().length());
    }
}
