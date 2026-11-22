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
import ru.vk.itmo.test.solution.client.NodeClient;
import ru.vk.itmo.test.solution.client.OneNioNodeClient;
import ru.vk.itmo.test.solution.sharding.ShardingStrategy;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClusterRouterTest {

    private static final String SELF = "http://localhost:1";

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

    @Test
    void localWhenSelfOwnsKey() {
        assertEquals(Optional.empty(), router(k -> SELF).remoteOwner("k", get("k")));
    }

    @Test
    void remoteWhenOtherNodeOwnsKey() {
        assertEquals(Optional.of(other), router(k -> other).remoteOwner("k", get("k")));
    }

    @Test
    void localWhenRequestAlreadyProxied() {
        final Request request = get("k");
        request.addHeader("X-Proxied: 1");
        assertEquals(Optional.empty(), router(k -> other).remoteOwner("k", request));
    }

    @Test
    void forwardsMethodUriBodyAndMarker() {
        stub.reply = new Response(Response.CREATED, Response.EMPTY);
        final Response response = router(k -> other).forward(other, put("/v0/entity?id=k", new byte[]{1, 2, 3}));
        assertEquals(201, response.getStatus());
        assertEquals(Request.METHOD_PUT, stub.last.getMethod());
        assertEquals("/v0/entity?id=k", stub.last.getURI());
        assertArrayEquals(new byte[]{1, 2, 3}, stub.last.getBody());
        assertNotNull(stub.last.getHeader("X-Proxied:"));
    }

    @Test
    void forwardsEmptyBody() {
        stub.reply = new Response(Response.CREATED, Response.EMPTY);
        router(k -> other).forward(other, put("/v0/entity?id=k", new byte[0]));
        assertArrayEquals(new byte[0], stub.last.getBody());
    }

    @Test
    void forwardsBodiesLargerThanReadBuffer() {
        final byte[] big = new byte[60_000];
        ThreadLocalRandom.current().nextBytes(big);
        stub.reply = Response.ok(big);
        final Response response = router(k -> other).forward(other, put("/v0/entity?id=k", big));
        assertArrayEquals(big, stub.last.getBody());
        assertArrayEquals(big, response.getBody());
    }

    @Test
    void badGatewayWhenOwnerIsDown() {
        assertEquals(502, router(k -> down).forward(down, get("k")).getStatus());
    }

    @Test
    void gatewayTimeoutWhenOwnerIsSlow() {
        stub.delayMillis = 1_000;
        assertEquals(504, router(k -> other).forward(other, get("k")).getStatus());
    }

    @Test
    void failsFastAfterTimeout() {
        stub.delayMillis = 1_000;
        final ClusterRouter router = router(k -> other);
        assertEquals(504, router.forward(other, get("k")).getStatus());

        final long start = System.nanoTime();
        assertEquals(503, router.forward(other, get("k")).getStatus());
        assertTrue(System.nanoTime() - start < TimeUnit.MILLISECONDS.toNanos(100));
    }

    @Test
    void skipsFailedOwnerUntilBackoffPasses() throws Exception {
        final ClusterRouter router = router(k -> down);
        assertEquals(502, router.forward(down, get("k")).getStatus());
        final StubServer revived = revive(down);
        try {
            assertEquals(503, router.forward(down, get("k")).getStatus());
            assertEquals(0, revived.requests.get());

            Thread.sleep(300);
            assertEquals(200, router.forward(down, get("k")).getStatus());
            assertEquals(200, router.forward(down, get("k")).getStatus());
        } finally {
            revived.stop();
        }
    }

    @Test
    void probesFailedOwnerWithOneRequest() throws Exception {
        final ClusterRouter router = router(k -> down);
        assertEquals(502, router.forward(down, get("k")).getStatus());
        final StubServer revived = revive(down);
        revived.delayMillis = 100;
        final ExecutorService clients = Executors.newFixedThreadPool(4);
        try {
            Thread.sleep(300);
            final CountDownLatch go = new CountDownLatch(1);
            final List<Future<Integer>> statuses = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                statuses.add(clients.submit(() -> {
                    go.await();
                    return router.forward(down, get("k")).getStatus();
                }));
            }
            go.countDown();
            final List<Integer> results = new ArrayList<>();
            for (final Future<Integer> status : statuses) {
                results.add(status.get(5, TimeUnit.SECONDS));
            }
            Collections.sort(results);
            assertEquals(List.of(200, 503, 503, 503), results);
            assertEquals(1, revived.requests.get());
        } finally {
            clients.shutdownNow();
            revived.stop();
        }
    }

    @Test
    void localClientFailureKeepsOwnerAvailable() {
        final AtomicInteger calls = new AtomicInteger();
        router = new ClusterRouter(k -> other, List.of(SELF, other), SELF, url -> new NodeClient() {
            @Override
            public Response invoke(Request request, String... headers) {
                if (calls.getAndIncrement() == 0) {
                    throw new RejectedExecutionException("No free connection");
                }
                return new Response(Response.OK, Response.EMPTY);
            }

            @Override
            public void close() {
            }
        }, 200);

        assertEquals(503, router.forward(other, get("k")).getStatus());
        assertEquals(200, router.forward(other, get("k")).getStatus());
    }

    private ClusterRouter router(ShardingStrategy sharding) {
        router = new ClusterRouter(sharding, List.of(SELF, other, down), SELF,
                url -> new OneNioNodeClient(url, 4, 200), 200);
        return router;
    }

    private static Request get(String id) {
        return new Request(Request.METHOD_GET, "/v0/entity?id=" + id, true);
    }

    private static Request put(String uri, byte[] body) {
        final Request request = new Request(Request.METHOD_PUT, uri, true);
        request.addHeader("Content-Length: " + body.length);
        request.setBody(body);
        return request;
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
