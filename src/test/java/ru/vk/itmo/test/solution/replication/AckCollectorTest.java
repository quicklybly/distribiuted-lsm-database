package ru.vk.itmo.test.solution.replication;

import one.nio.http.Response;
import org.junit.jupiter.api.Test;
import ru.vk.itmo.test.solution.client.ReplicaReply;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;

class AckCollectorTest {

    private static final int OK = 200;
    private static final int CREATED = 201;
    private static final int NOT_FOUND = 404;
    private static final int TIMEOUT = 504;

    @Test
    void writeCompletesOnAckSuccesses() {
        final AckCollector collector = AckCollector.writes(new Quorum(2, 3), Response.CREATED);
        collector.accept(ReplicaReply.of(CREATED));
        assertFalse(collector.result().isDone());
        collector.accept(ReplicaReply.of(CREATED));
        assertEquals(CREATED, collector.result().join().getStatus());
    }

    @Test
    void failsAsSoonAsAckIsUnreachable() {
        final AckCollector collector = AckCollector.writes(new Quorum(2, 3), Response.CREATED);
        collector.accept(ReplicaReply.of(TIMEOUT));
        assertFalse(collector.result().isDone());
        collector.accept(ReplicaReply.of(TIMEOUT));
        assertEquals(TIMEOUT, collector.result().join().getStatus());
    }

    @Test
    void ignoresRepliesAfterResult() {
        final AckCollector collector = AckCollector.writes(new Quorum(1, 3), Response.ACCEPTED);
        collector.accept(ReplicaReply.of(CREATED));
        final Response response = collector.result().join();
        collector.accept(ReplicaReply.of(TIMEOUT));
        collector.accept(ReplicaReply.of(TIMEOUT));
        assertSame(response, collector.result().join());
        assertEquals(202, response.getStatus());
    }

    @Test
    void writeDoesNotCountNotFoundAsSuccess() {
        final AckCollector collector = AckCollector.writes(new Quorum(1, 1), Response.CREATED);
        collector.accept(ReplicaReply.of(NOT_FOUND));
        assertEquals(TIMEOUT, collector.result().join().getStatus());
    }

    @Test
    void readReturnsNewestValue() {
        final AckCollector collector = AckCollector.reads(new Quorum(3, 3));
        collector.accept(value(1, "old"));
        collector.accept(ReplicaReply.of(NOT_FOUND));
        collector.accept(value(2, "new"));
        final Response response = collector.result().join();
        assertEquals(OK, response.getStatus());
        assertArrayEquals("new".getBytes(UTF_8), response.getBody());
    }

    @Test
    void equalTimestampPicksGreaterBytesInEitherOrder() {
        for (final List<String> order : List.of(List.of("x", "y"), List.of("y", "x"))) {
            final AckCollector collector = AckCollector.reads(new Quorum(2, 2));
            for (final String body : order) {
                collector.accept(value(7, body));
            }
            assertArrayEquals("y".getBytes(UTF_8), collector.result().join().getBody(), order.toString());
        }
    }

    @Test
    void equalTimestampLongerValueWinsOnPrefix() {
        for (final List<String> order : List.of(List.of("ab", "abc"), List.of("abc", "ab"))) {
            final AckCollector collector = AckCollector.reads(new Quorum(2, 2));
            for (final String body : order) {
                collector.accept(value(7, body));
            }
            assertArrayEquals("abc".getBytes(UTF_8), collector.result().join().getBody(), order.toString());
        }
    }

    @Test
    void readReturnsNotFoundForNewestTombstone() {
        final AckCollector collector = AckCollector.reads(new Quorum(2, 2));
        collector.accept(value(1, "old"));
        collector.accept(new ReplicaReply(OK, VersionedValue.encodeTombstone(2)));
        assertEquals(NOT_FOUND, collector.result().join().getStatus());
    }

    @Test
    void readReturnsNotFoundWhenNoReplicaHasValue() {
        final AckCollector collector = AckCollector.reads(new Quorum(2, 3));
        collector.accept(ReplicaReply.of(NOT_FOUND));
        collector.accept(ReplicaReply.of(NOT_FOUND));
        assertEquals(NOT_FOUND, collector.result().join().getStatus());
    }

    @Test
    void corruptedReplyCountsAsFailure() {
        final AckCollector collector = AckCollector.reads(new Quorum(1, 1));
        collector.accept(new ReplicaReply(OK, new byte[]{1}));
        assertEquals(TIMEOUT, collector.result().join().getStatus());
    }

    @Test
    void concurrentRepliesKeepNewestValue() throws Exception {
        final int replicas = 16;
        final ExecutorService pool = Executors.newFixedThreadPool(replicas);
        try {
            for (int round = 0; round < 100; round++) {
                final AckCollector collector = AckCollector.reads(new Quorum(replicas, replicas));
                final CountDownLatch go = new CountDownLatch(1);
                final List<Future<?>> tasks = new ArrayList<>();
                for (int i = 0; i < replicas; i++) {
                    final long timestamp = i;
                    tasks.add(pool.submit(() -> {
                        go.await();
                        collector.accept(value(timestamp, "v" + timestamp));
                        return null;
                    }));
                }
                go.countDown();
                for (final Future<?> task : tasks) {
                    task.get(5, TimeUnit.SECONDS);
                }
                assertArrayEquals(("v" + (replicas - 1)).getBytes(UTF_8), collector.result().join().getBody());
            }
        } finally {
            pool.shutdownNow();
        }
    }

    private static ReplicaReply value(long timestamp, String value) {
        return new ReplicaReply(OK, VersionedValue.encode(timestamp, value.getBytes(UTF_8)));
    }
}
