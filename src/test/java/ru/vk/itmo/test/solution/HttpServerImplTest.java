package ru.vk.itmo.test.solution;

import one.nio.http.HttpSession;
import one.nio.http.Response;
import one.nio.net.Socket;
import one.nio.server.RejectedSessionException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import ru.vk.itmo.ServiceConfig;
import ru.vk.itmo.dao.Dao;
import ru.vk.itmo.dao.Entry;
import ru.vk.itmo.test.solution.breaker.CircuitBreaker;
import ru.vk.itmo.test.solution.client.JdkNodeClient;
import ru.vk.itmo.test.solution.liveness.Heartbeat;
import ru.vk.itmo.test.solution.liveness.Liveness;
import ru.vk.itmo.test.solution.sharding.ShardingStrategy;
import ru.vk.itmo.test.solution.stream.StreamingSession;

import java.io.IOException;
import java.lang.foreign.MemorySegment;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

import static java.net.HttpURLConnection.HTTP_CREATED;
import static java.net.HttpURLConnection.HTTP_NOT_FOUND;
import static java.net.HttpURLConnection.HTTP_OK;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HttpServerImplTest {

    private static final int PROXY_TIMEOUT_MS = 5_000;
    private static final Duration PROBE_TIMEOUT = Duration.ofSeconds(1);
    private static final long GENERATION = 1_234_567_890_123L;

    private final HttpClient client = HttpClient.newHttpClient();

    @Test
    void localReplyAnswersClientWithoutWaitingThread(@TempDir Path dir) throws Exception {
        try (Cluster cluster = cluster(dir, 1)) {
            assertEquals(HTTP_NOT_FOUND, status(get(cluster.a(), "a1")));

            assertEquals(List.of("worker-1"), List.copyOf(cluster.a().dao().readers));
            assertWriter(cluster.a(), "(worker|coordinator)-1");
        }
    }

    @Test
    void remoteReplyAnswersClientOnCommonPool(@TempDir Path dir) throws Exception {
        try (Cluster cluster = cluster(dir, 1)) {
            assertEquals(HTTP_NOT_FOUND, status(get(cluster.a(), "b1")));

            assertWriter(cluster.a(), "ForkJoinPool\\.commonPool-worker-\\d+|coordinator-1");
            assertEquals(List.of("worker-1"), List.copyOf(cluster.b().dao().readers));
            assertEquals(List.of("worker-1"), List.copyOf(cluster.b().server().writers));
        }
    }

    @Test
    void answersAfterFastestAcks(@TempDir Path dir) throws Exception {
        try (Cluster cluster = cluster(dir, 1)) {
            cluster.a().dao().blockUpserts = false;
            final HttpRequest put = HttpRequest.newBuilder(
                            URI.create(cluster.a().url() + "/v0/entity?id=a1&ack=1&from=2"))
                    .timeout(PROBE_TIMEOUT)
                    .PUT(HttpRequest.BodyPublishers.ofString("value"))
                    .build();

            assertEquals(HTTP_CREATED, status(put));
            assertTrue(cluster.b().dao().upsertStarted.await(10, TimeUnit.SECONDS));
            assertEquals(1, cluster.b().dao().release.getCount());
        }
    }

    private static void assertWriter(Node node, String threadName) {
        final List<String> writers = List.copyOf(node.server().writers);
        assertEquals(1, writers.size(), writers.toString());
        assertTrue(writers.getFirst().matches(threadName), writers.toString());
    }

    @Test
    void forwardedRequestDoesNotBlockSelector(@TempDir Path dir) throws Exception {
        try (Cluster cluster = cluster(dir, 2)) {
            assertServedWhileBlocked(cluster.b().dao(), put(cluster.a(), "b1"), get(cluster.b(), "b2"));
        }
    }

    @Test
    void forwardedRequestDoesNotWaitForBusyCoordinators(@TempDir Path dir) throws Exception {
        try (Cluster cluster = cluster(dir, 1)) {
            assertServedWhileBlocked(cluster.a().dao(), put(cluster.b(), "a1"), get(cluster.a(), "b2"));
        }
    }

    @Test
    void pingIsAnsweredWhileStorageIsBlocked(@TempDir Path dir) throws Exception {
        try (Cluster cluster = cluster(dir, 1)) {
            final var blocked = client.sendAsync(put(cluster.b(), "b1"), HttpResponse.BodyHandlers.discarding());
            assertTrue(cluster.b().dao().upsertStarted.await(10, TimeUnit.SECONDS));

            final HttpRequest ping = HttpRequest.newBuilder(URI.create(cluster.b().url() + Heartbeat.PATH))
                    .timeout(PROBE_TIMEOUT)
                    .GET()
                    .build();
            final HttpResponse<byte[]> response = client.send(ping, HttpResponse.BodyHandlers.ofByteArray());

            assertEquals(HTTP_OK, response.statusCode());
            assertEquals(Optional.of(GENERATION), Heartbeat.decodeGeneration(response.body()));
            assertEquals(List.of(), List.copyOf(cluster.b().dao().readers));
            assertEquals(List.of(), List.copyOf(cluster.b().server().pings));

            final HttpRequest announcing = HttpRequest.newBuilder(URI.create(cluster.b().url() + Heartbeat.PATH
                            + "?from=http%3A%2F%2Fpeer%3A1&generation=42"))
                    .timeout(PROBE_TIMEOUT)
                    .GET()
                    .build();
            assertEquals(HTTP_OK, status(announcing));
            assertEquals(List.of("http://peer:1@42"), List.copyOf(cluster.b().server().pings));
            cluster.b().dao().release.countDown();
            assertEquals(HTTP_CREATED, blocked.get(10, TimeUnit.SECONDS).statusCode());
        }
    }

    private void assertServedWhileBlocked(BlockingDao dao, HttpRequest blocking, HttpRequest probe)
            throws Exception {
        final var blocked = client.sendAsync(blocking, HttpResponse.BodyHandlers.discarding());
        assertTrue(dao.upsertStarted.await(10, TimeUnit.SECONDS));

        assertEquals(HTTP_NOT_FOUND, status(probe));
        dao.release.countDown();
        assertEquals(HTTP_CREATED, blocked.get(10, TimeUnit.SECONDS).statusCode());
    }

    private int status(HttpRequest request) throws IOException, InterruptedException {
        return client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
    }

    private static Cluster cluster(Path dir, int workersOfB) throws IOException {
        final String a = "http://localhost:" + freePort();
        final String b = "http://localhost:" + freePort();
        final List<String> urls = List.of(a, b);
        final ShardingStrategy sharding = (key, n) -> (key.startsWith("b") ? List.of(b, a) : List.of(a, b)).subList(0, n);
        final Node nodeA = start(a, urls, sharding, dir.resolve("a"), 1);
        final Node nodeB = start(b, urls, sharding, dir.resolve("b"), workersOfB);
        return new Cluster(nodeA, nodeB);
    }

    private static Node start(String url, List<String> cluster, ShardingStrategy sharding, Path dir, int workers)
            throws IOException {
        final int port = URI.create(url).getPort();
        final BlockingDao dao = new BlockingDao();
        final RequestExecutor workerPool = new RequestExecutor("worker", workers, QueueType.TRANSFER, 8, 0, 10_000);
        final RequestExecutor coordinators = new RequestExecutor("coordinator", 1, QueueType.TRANSFER, 8, 0, 10_000);
        final ClusterRouter router = new ClusterRouter(cluster, url,
                new JdkNodeClient(cluster, 2, 4, 16, PROXY_TIMEOUT_MS), _ -> CircuitBreaker.DISABLED);
        final LocalReplica local = new LocalReplica(dao);
        final ReplicaCoordinator coordinator = new ReplicaCoordinator(sharding, url, router, local, workerPool,
                Optional.empty(), Liveness.ALWAYS_ALIVE);
        final RecordingServer server = new RecordingServer(new ServiceConfig(port, url, cluster, dir), coordinator,
                local, workerPool, coordinators, new ConcurrentLinkedQueue<>());
        server.start();
        return new Node(url, server, workerPool, coordinators, router, dao);
    }

    private static HttpRequest get(Node node, String key) {
        return HttpRequest.newBuilder(URI.create(node.url() + "/v0/entity?id=" + key + "&ack=1&from=1"))
                .timeout(PROBE_TIMEOUT)
                .GET()
                .build();
    }

    private static HttpRequest put(Node node, String key) {
        return HttpRequest.newBuilder(URI.create(node.url() + "/v0/entity?id=" + key + "&ack=1&from=1"))
                .PUT(HttpRequest.BodyPublishers.ofString("value"))
                .build();
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private record Cluster(Node a, Node b) implements AutoCloseable {
        @Override
        public void close() {
            a.dao().release.countDown();
            b.dao().release.countDown();
            a.stop();
            b.stop();
        }
    }

    private record Node(
            String url,
            RecordingServer server,
            RequestExecutor workers,
            RequestExecutor coordinators,
            ClusterRouter router,
            BlockingDao dao
    ) {
        void stop() {
            ServiceImpl.stopAll(List.of(
                    ServiceImpl.stopPool(coordinators), ServiceImpl.stopPool(workers), server::stop, router,
                    ServiceImpl.closeDao(dao)
            ));
        }
    }

    private static final class RecordingServer extends HttpServerImpl {
        final Queue<String> writers = new ConcurrentLinkedQueue<>();
        final Queue<String> pings;

        RecordingServer(
                ServiceConfig config,
                ReplicaCoordinator coordinator,
                LocalReplica local,
                RequestExecutor workers,
                RequestExecutor coordinators,
                Queue<String> pings
        ) throws IOException {
            super(config, coordinator, local, workers, coordinators, 1, 64 * 1024, GENERATION,
                    (node, generation) -> pings.add(node + "@" + generation));
            this.pings = pings;
        }

        @Override
        public HttpSession createSession(Socket socket) throws RejectedSessionException {
            return new StreamingSession(socket, this) {
                @Override
                public synchronized void sendResponse(Response response) throws IOException {
                    writers.add(Thread.currentThread().getName());
                    super.sendResponse(response);
                }
            };
        }
    }

    private static final class BlockingDao implements Dao<MemorySegment, Entry<MemorySegment>> {
        final Queue<String> readers = new ConcurrentLinkedQueue<>();
        final CountDownLatch upsertStarted = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        volatile boolean blockUpserts = true;

        @Override
        public Iterator<Entry<MemorySegment>> get(MemorySegment from, MemorySegment to) {
            readers.add(Thread.currentThread().getName());
            return Collections.emptyIterator();
        }

        @Override
        public void upsert(Entry<MemorySegment> entry) {
            if (!blockUpserts) {
                return;
            }
            upsertStarted.countDown();
            while (release.getCount() > 0) {
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
            }
        }

        @Override
        public void close() {
            release.countDown();
        }
    }
}
