package ru.vk.itmo.test.solution;

import one.nio.http.HttpServer;
import one.nio.http.HttpServerConfig;
import one.nio.http.HttpSession;
import one.nio.http.Request;
import one.nio.http.Response;
import one.nio.server.AcceptorConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import ru.vk.itmo.test.solution.breaker.CircuitBreakerSettings;
import ru.vk.itmo.test.solution.breaker.CircuitBreaker;
import ru.vk.itmo.test.solution.breaker.WindowedCircuitBreaker;
import ru.vk.itmo.test.solution.client.NodeClient;
import ru.vk.itmo.test.solution.client.NodeClientType;
import ru.vk.itmo.test.solution.client.ReplicaReply;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClusterRouterTest {

    private static final String SELF = "http://localhost:1";
    private static final int BACKOFF_MS = 300;

    private StubServer stub;
    private String other;
    private String down;
    private ClusterRouter router;

    @BeforeEach
    void startStub() throws IOException {
        stub = new StubServer(freePort());
        stub.start();
        other = stub.url;
        down = "http://localhost:" + freePort();
    }

    @AfterEach
    void stopAll() {
        if (router != null) {
            router.close();
        }
        stub.stop();
    }

    @ParameterizedTest
    @EnumSource(NodeClientType.class)
    void forwardsMethodUriAndBody(NodeClientType type) {
        stub.reply = new Response(Response.CREATED, Response.EMPTY);
        router(type);
        assertEquals(201, put("/v0/entity?id=k", new byte[]{1, 2, 3}).status());
        assertEquals(Request.METHOD_PUT, stub.last.getMethod());
        assertEquals("/v0/entity?id=k", stub.last.getURI());
        assertArrayEquals(new byte[]{1, 2, 3}, stub.last.getBody());
    }

    @ParameterizedTest
    @EnumSource(NodeClientType.class)
    void forwardsEmptyBody(NodeClientType type) {
        stub.reply = new Response(Response.CREATED, Response.EMPTY);
        router(type);
        put("/v0/entity?id=k", new byte[0]);
        assertArrayEquals(new byte[0], stub.last.getBody());
    }

    @ParameterizedTest
    @EnumSource(NodeClientType.class)
    void forwardsBodiesLargerThanReadBuffer(NodeClientType type) {
        final byte[] big = new byte[60_000];
        ThreadLocalRandom.current().nextBytes(big);
        stub.reply = Response.ok(big);
        router(type);
        final ReplicaReply reply = put("/v0/entity?id=k", big);
        assertArrayEquals(big, stub.last.getBody());
        assertArrayEquals(big, reply.body());
    }

    @ParameterizedTest
    @EnumSource(NodeClientType.class)
    void badGatewayWhenOwnerIsDown(NodeClientType type) {
        router(type);
        assertEquals(502, forward(down, "k").status());
    }

    @ParameterizedTest
    @EnumSource(NodeClientType.class)
    void gatewayTimeoutWhenOwnerIsSlow(NodeClientType type) {
        stub.delayMillis = 1_000;
        router(type);
        assertEquals(504, forward(other, "k").status());
    }

    @ParameterizedTest
    @EnumSource(NodeClientType.class)
    void singleTimeoutKeepsOwnerAvailable(NodeClientType type) {
        stub.delayMillis = 300;
        router(type);
        assertEquals(504, forward(other, "k").status());
        stub.delayMillis = 0;
        assertEquals(200, forward(other, "k").status());
        assertEquals(2, stub.requests.get());
    }

    @ParameterizedTest
    @EnumSource(NodeClientType.class)
    void failsFastAfterTimeouts(NodeClientType type) {
        stub.delayMillis = 300;
        router(type);
        assertEquals(504, forward(other, "k").status());
        assertEquals(504, forward(other, "k").status());

        final long start = System.nanoTime();
        assertEquals(503, forward(other, "k").status());
        assertTrue(System.nanoTime() - start < TimeUnit.MILLISECONDS.toNanos(100));
        assertEquals(2, stub.requests.get());
    }

    @ParameterizedTest
    @EnumSource(NodeClientType.class)
    void singleRefusedConnectionKeepsOwnerAvailable(NodeClientType type) throws Exception {
        router(type);
        assertEquals(502, forward(down, "k").status());
        final StubServer revived = revive(down);
        try {
            assertEquals(200, forward(down, "k").status());
            assertEquals(1, revived.requests.get());
        } finally {
            revived.stop();
        }
    }

    @ParameterizedTest
    @EnumSource(NodeClientType.class)
    void refusedConnectionsOpenBreaker(NodeClientType type) {
        router(type);
        assertEquals(502, forward(down, "k").status());
        assertEquals(502, forward(down, "k").status());
        assertEquals(503, forward(down, "k").status());
    }

    @ParameterizedTest
    @EnumSource(NodeClientType.class)
    void overloadRepliesOpenBreaker(NodeClientType type) {
        stub.reply = new Response(Response.SERVICE_UNAVAILABLE, Response.EMPTY);
        router(type);
        assertEquals(503, forward(other, "k").status());
        assertEquals(503, forward(other, "k").status());
        assertEquals(503, forward(other, "k").status());
        assertEquals(2, stub.requests.get());
    }

    @ParameterizedTest
    @EnumSource(NodeClientType.class)
    void errorRepliesKeepOwnerAvailable(NodeClientType type) {
        router(type);
        for (final String status : List.of(Response.INTERNAL_ERROR, Response.NOT_FOUND, Response.BAD_REQUEST)) {
            stub.reply = new Response(status, Response.EMPTY);
            assertEquals(stub.reply.getStatus(), forward(other, "k").status());
            assertEquals(stub.reply.getStatus(), forward(other, "k").status());
        }
        assertEquals(6, stub.requests.get());
    }

    @ParameterizedTest
    @EnumSource(NodeClientType.class)
    void disabledBreakerNeverRejects(NodeClientType type) {
        stub.reply = new Response(Response.SERVICE_UNAVAILABLE, Response.EMPTY);
        router = new ClusterRouter(List.of(SELF, other), SELF, type.create(List.of(other), 2, 4, 16, 200),
                url -> CircuitBreaker.DISABLED);
        for (int i = 0; i < 5; i++) {
            assertEquals(503, forward(other, "k").status());
        }
        assertEquals(5, stub.requests.get());
    }

    @ParameterizedTest
    @EnumSource(NodeClientType.class)
    void closesAfterSuccessfulProbe(NodeClientType type) throws Exception {
        stub.reply = new Response(Response.SERVICE_UNAVAILABLE, Response.EMPTY);
        router(type);
        forward(other, "k");
        forward(other, "k");
        stub.reply = new Response(Response.OK, Response.EMPTY);
        assertEquals(503, forward(other, "k").status());
        assertEquals(2, stub.requests.get());

        Thread.sleep(BACKOFF_MS);
        assertEquals(200, forward(other, "k").status());
        assertEquals(200, forward(other, "k").status());
        assertEquals(4, stub.requests.get());
    }

    @ParameterizedTest
    @EnumSource(NodeClientType.class)
    void probesOpenOwnerWithOneRequest(NodeClientType type) throws Exception {
        stub.reply = new Response(Response.SERVICE_UNAVAILABLE, Response.EMPTY);
        router(type);
        forward(other, "k");
        forward(other, "k");
        stub.reply = new Response(Response.OK, Response.EMPTY);
        stub.delayMillis = 100;
        final ExecutorService clients = Executors.newFixedThreadPool(4);
        try {
            Thread.sleep(BACKOFF_MS);
            final CountDownLatch go = new CountDownLatch(1);
            final List<Future<Integer>> statuses = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                statuses.add(clients.submit(() -> {
                    go.await();
                    return forward(other, "k").status();
                }));
            }
            go.countDown();
            final List<Integer> results = new ArrayList<>();
            for (final Future<Integer> status : statuses) {
                results.add(status.get(5, TimeUnit.SECONDS));
            }
            Collections.sort(results);
            assertEquals(List.of(200, 503, 503, 503), results);
            assertEquals(3, stub.requests.get());
        } finally {
            clients.shutdownNow();
        }
    }

    @Test
    void localClientFailuresKeepOwnerAvailable() {
        final AtomicInteger calls = new AtomicInteger();
        router = new ClusterRouter(List.of(SELF, other), SELF, new NodeClient() {
            @Override
            public CompletableFuture<ReplicaReply> invoke(
                    String node, String method, String uri, Optional<byte[]> body
            ) {
                if (calls.getAndIncrement() < 5) {
                    return CompletableFuture.failedFuture(new RejectedExecutionException("No free connection"));
                }
                return CompletableFuture.completedFuture(ReplicaReply.of(200));
            }

            @Override
            public void close() {
            }
        }, ClusterRouterTest::breaker);

        for (int i = 0; i < 5; i++) {
            assertEquals(503, forward(other, "k").status());
        }
        assertEquals(200, forward(other, "k").status());
    }

    private void router(NodeClientType type) {
        router = new ClusterRouter(
                List.of(SELF, other, down), SELF, type.create(List.of(other, down), 2, 4, 16, 200),
                ClusterRouterTest::breaker
        );
    }

    private static CircuitBreaker breaker(String url) {
        return new WindowedCircuitBreaker(url, new CircuitBreakerSettings(60_000, 2, 50, 1000, BACKOFF_MS, 4 * BACKOFF_MS),
                System::nanoTime);
    }

    private ReplicaReply forward(String node, String id) {
        return router.forward(node, "GET", "/v0/entity?id=" + id, Optional.empty()).join();
    }

    private ReplicaReply put(String uri, byte[] body) {
        return router.forward(other, "PUT", uri, Optional.of(body)).join();
    }

    private static StubServer revive(String url) throws IOException {
        final StubServer server = new StubServer(URI.create(url).getPort());
        server.start();
        return server;
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static final class StubServer extends HttpServer {
        final String url;
        final AtomicInteger requests = new AtomicInteger();
        volatile Request last;
        volatile Response reply = new Response(Response.OK, Response.EMPTY);
        volatile int delayMillis;

        StubServer(int port) throws IOException {
            super(config(port));
            this.url = "http://localhost:" + port;
        }

        private static HttpServerConfig config(int port) {
            final AcceptorConfig acceptor = new AcceptorConfig();
            acceptor.port = port;
            final HttpServerConfig config = new HttpServerConfig();
            config.acceptors = new AcceptorConfig[]{acceptor};
            config.closeSessions = true;
            return config;
        }

        @Override
        public void handleRequest(Request request, HttpSession session) throws IOException {
            requests.incrementAndGet();
            last = request;
            if (delayMillis > 0) {
                try {
                    Thread.sleep(delayMillis);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
            session.sendResponse(new Response(reply));
        }
    }
}
