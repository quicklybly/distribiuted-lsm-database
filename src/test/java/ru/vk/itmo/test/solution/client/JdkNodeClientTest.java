package ru.vk.itmo.test.solution.client;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.http.HttpTimeoutException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

class JdkNodeClientTest {

    private HttpServer stub;
    private ExecutorService stubThreads;
    private String node;
    private final AtomicInteger running = new AtomicInteger();
    private final AtomicInteger maxRunning = new AtomicInteger();
    private volatile int delayMillis = 100;

    @BeforeEach
    void startStub() throws IOException {
        stub = HttpServer.create(new InetSocketAddress("localhost", 0), 64);
        stubThreads = Executors.newFixedThreadPool(16);
        stub.setExecutor(stubThreads);
        stub.createContext("/", exchange -> {
            maxRunning.accumulateAndGet(running.incrementAndGet(), Math::max);
            try {
                Thread.sleep(delayMillis);
                exchange.sendResponseHeaders(200, -1);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                running.decrementAndGet();
                exchange.close();
            }
        });
        stub.start();
        node = "http://localhost:" + stub.getAddress().getPort();
    }

    @AfterEach
    void stopStub() {
        stub.stop(0);
        stubThreads.shutdownNow();
    }

    @Test
    void capsConcurrentRequestsPerNode() {
        try (JdkNodeClient client = new JdkNodeClient(List.of(node), 2, 2, 16, 5_000)) {
            final List<CompletableFuture<ReplicaReply>> replies = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                replies.add(get(client));
            }
            for (final CompletableFuture<ReplicaReply> reply : replies) {
                assertEquals(200, reply.join().status());
            }
            assertEquals(2, maxRunning.get());
        }
    }

    @Test
    void rejectsWhenNodeQueueIsFull() {
        try (JdkNodeClient client = new JdkNodeClient(List.of(node), 2, 1, 1, 5_000)) {
            final CompletableFuture<ReplicaReply> first = get(client);
            final CompletableFuture<ReplicaReply> second = get(client);
            final CompletionException rejected = assertThrows(CompletionException.class, get(client)::join);
            assertInstanceOf(RejectedExecutionException.class, rejected.getCause());
            assertEquals(200, first.join().status());
            assertEquals(200, second.join().status());
        }
    }

    @Test
    void queuedRequestSharesTimeoutBudget() {
        delayMillis = 300;
        try (JdkNodeClient client = new JdkNodeClient(List.of(node), 2, 1, 16, 400)) {
            final CompletableFuture<ReplicaReply> first = get(client);
            final CompletableFuture<ReplicaReply> queued = get(client);
            assertEquals(200, first.join().status());
            final CompletionException timeout = assertThrows(CompletionException.class, queued::join);
            assertInstanceOf(HttpTimeoutException.class, timeout.getCause());
        }
    }

    @Test
    void unknownNodeFails() {
        try (JdkNodeClient client = new JdkNodeClient(List.of(node), 1, 1, 1, 100)) {
            final CompletableFuture<ReplicaReply> reply =
                    client.invoke("http://localhost:1", "GET", "/", Optional.empty());
            final CompletionException error = assertThrows(CompletionException.class, reply::join);
            assertInstanceOf(IllegalArgumentException.class, error.getCause());
        }
    }

    private CompletableFuture<ReplicaReply> get(JdkNodeClient client) {
        return client.invoke(node, "GET", "/v0/entity?id=k", Optional.empty());
    }
}
