package ru.vk.itmo.test.solution.replication;

import one.nio.http.Response;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.vk.itmo.test.solution.client.ReplicaReply;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static one.nio.http.Response.EMPTY;
import static one.nio.http.Response.NOT_FOUND;

public final class AckCollector {

    public static final String NOT_ENOUGH_REPLICAS = "504 Not Enough Replicas";

    private static final Logger log = LoggerFactory.getLogger(AckCollector.class);

    private static final int HTTP_OK = 200;
    private static final int HTTP_CREATED = 201;
    private static final int HTTP_NOT_FOUND = 404;

    private final int ack;
    private final int maxFailures;
    private final Optional<String> writeStatus;
    private final AtomicInteger successes = new AtomicInteger();
    private final AtomicInteger failures = new AtomicInteger();
    private final AtomicReference<Optional<VersionedValue>> newest = new AtomicReference<>(Optional.empty());
    private final CompletableFuture<Response> result = new CompletableFuture<>();

    private AckCollector(Quorum quorum, Optional<String> writeStatus) {
        this.ack = quorum.ack();
        this.maxFailures = quorum.from() - quorum.ack();
        this.writeStatus = writeStatus;
    }

    public static AckCollector reads(Quorum quorum) {
        return new AckCollector(quorum, Optional.empty());
    }

    public static AckCollector writes(Quorum quorum, String status) {
        return new AckCollector(quorum, Optional.of(status));
    }

    public CompletableFuture<Response> result() {
        return result;
    }

    public void accept(ReplicaReply reply) {
        if (result.isDone()) {
            return;
        }
        final boolean success;
        try {
            success = writeStatus.isPresent() ? reply.status() == HTTP_CREATED : read(reply);
        } catch (RuntimeException e) {
            log.error("Cannot process replica reply {}", reply, e);
            fail();
            return;
        }
        if (success) {
            if (successes.incrementAndGet() == ack) {
                result.complete(success());
            }
        } else {
            fail();
        }
    }

    private boolean read(ReplicaReply reply) {
        if (reply.status() == HTTP_OK) {
            final VersionedValue value = VersionedValue.decode(reply.body());
            newest.accumulateAndGet(Optional.of(value), AckCollector::newer);
            return true;
        }
        return reply.status() == HTTP_NOT_FOUND;
    }

    private static Optional<VersionedValue> newer(Optional<VersionedValue> current, Optional<VersionedValue> next) {
        return current.isEmpty() || next.orElseThrow().newerThan(current.get()) ? next : current;
    }

    private void fail() {
        if (failures.incrementAndGet() == maxFailures + 1) {
            result.complete(new Response(NOT_ENOUGH_REPLICAS, EMPTY));
        }
    }

    private Response success() {
        return writeStatus
                .map(status -> new Response(status, EMPTY))
                .orElseGet(() -> newest.get()
                        .filter(value -> !value.tombstone())
                        .map(value -> Response.ok(value.value().toArray(JAVA_BYTE)))
                        .orElseGet(() -> new Response(NOT_FOUND, EMPTY)));
    }
}
