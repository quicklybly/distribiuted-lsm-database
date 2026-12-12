package ru.vk.itmo.test.solution;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import ru.vk.itmo.ServiceConfig;
import ru.vk.itmo.test.solution.client.NodeClient;
import ru.vk.itmo.test.solution.client.ReplicaReply;

import java.net.ConnectException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.UnaryOperator;

import static java.net.HttpURLConnection.HTTP_CREATED;
import static java.net.HttpURLConnection.HTTP_GATEWAY_TIMEOUT;
import static java.net.HttpURLConnection.HTTP_OK;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static ru.vk.itmo.test.solution.ReplicaAssertions.awaitUntil;

/**
 * Three nodes in one JVM; node C is cut from A and B in both directions, while the test client still reaches it.
 */
@Timeout(value = 1, unit = TimeUnit.MINUTES)
class PartitionTest {

    private static final int ACK = 2;
    private static final int FROM = 3;
    private static final long REPLAY_ROUNDS_MS = 1_500;
    // Longer than the default FAILURE_DETECTION_MS
    private static final long DETECTION_MS = 1_500;
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(5);

    @TempDir
    Path dir;

    private final HttpClient client = HttpClient.newHttpClient();
    private final Partition partition = new Partition();
    private final List<ServiceImpl> services = new ArrayList<>();
    private String a;
    private String b;
    private String c;

    /**
     * A link between two nodes is cut when exactly one of them is isolated.
     */
    private static final class Partition {
        private final Set<String> isolated = ConcurrentHashMap.newKeySet();

        boolean cut(String from, String to) {
            return isolated.contains(from) != isolated.contains(to);
        }

        void isolate(String node) {
            isolated.add(node);
        }

        void heal() {
            isolated.clear();
        }

        UnaryOperator<NodeClient> decorator(String self) {
            return delegate -> new NodeClient() {
                @Override
                public CompletableFuture<ReplicaReply> invoke(
                        String node, String method, String uri, Optional<byte[]> body
                ) {
                    return cut(self, node)
                            ? CompletableFuture.failedFuture(new ConnectException("partitioned"))
                            : delegate.invoke(node, method, uri, body);
                }

                @Override
                public void close() {
                    delegate.close();
                }
            };
        }
    }

    @BeforeEach
    void start() throws Exception {
        final int[] ports = {freePort(), freePort(), freePort()};
        Arrays.sort(ports);
        final List<String> urls = Arrays.stream(ports).mapToObj(port -> "http://localhost:" + port).toList();
        for (int i = 0; i < urls.size(); i++) {
            final ServiceConfig config = new ServiceConfig(
                    ports[i], urls.get(i), urls, Files.createDirectories(dir.resolve("node" + i))
            );
            final ServiceImpl service = new ServiceImpl(config, partition.decorator(urls.get(i)));
            services.add(service);
            service.start().get(10, TimeUnit.SECONDS);
        }
        a = urls.get(0);
        b = urls.get(1);
        c = urls.get(2);
    }

    @AfterEach
    void stop() throws Exception {
        for (final ServiceImpl service : services) {
            service.stop().get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void isolatedNodeRejectsWritesAndDoesNotOverwriteQuorum() throws Exception {
        final String key = randomId();
        final byte[] v0 = randomValue();
        final byte[] v1 = randomValue();
        final byte[] v2 = randomValue();
        assertEquals(HTTP_CREATED, put(a, key, v0));
        awaitUntil(() -> holdsEverywhere(key, v0));

        partition.isolate(c);
        final ServiceImpl isolated = services.get(2);
        awaitUntil(() -> !isolated.isAlive(a) && !isolated.isAlive(b));

        assertEquals(HTTP_CREATED, put(a, key, v1));
        Thread.sleep(2);
        assertEquals(HTTP_GATEWAY_TIMEOUT, put(c, key, v2));
        assertTrue(holds(c, key, v0));
        assertEquals(HTTP_GATEWAY_TIMEOUT, get(c, key).statusCode());

        partition.heal();
        awaitUntil(() -> holdsEverywhere(key, v1));
        Thread.sleep(REPLAY_ROUNDS_MS);

        for (final String node : List.of(a, b, c)) {
            assertFalse(holds(node, key, v2), node);
            assertTrue(holds(node, key, v1), node);
            final HttpResponse<byte[]> response = get(node, key);
            assertEquals(HTTP_OK, response.statusCode(), node);
            assertArrayEquals(v1, response.body(), node);
        }
    }

    @Test
    void majoritySideKeepsServingDuringPartition() throws Exception {
        final Map<String, byte[]> written = new LinkedHashMap<>();
        partition.isolate(c);

        // Before detection the sends to C fail, after it C is hinted without a send
        writeAndRead(written, 10);
        Thread.sleep(DETECTION_MS);
        writeAndRead(written, 10);

        partition.heal();
        awaitUntil(() -> {
            for (final Map.Entry<String, byte[]> entry : written.entrySet()) {
                if (!holds(c, entry.getKey(), entry.getValue())) {
                    return false;
                }
            }
            return true;
        });
    }

    private void writeAndRead(Map<String, byte[]> written, int count) throws Exception {
        for (int i = 0; i < count; i++) {
            final String key = randomId();
            final byte[] value = randomValue();
            final boolean viaA = i % 2 == 0;
            assertEquals(HTTP_CREATED, put(viaA ? a : b, key, value));
            final HttpResponse<byte[]> response = get(viaA ? b : a, key);
            assertEquals(HTTP_OK, response.statusCode());
            assertArrayEquals(value, response.body());
            written.put(key, value);
        }
    }

    private boolean holdsEverywhere(String key, byte[] value) throws Exception {
        return holds(a, key, value) && holds(b, key, value) && holds(c, key, value);
    }

    private boolean holds(String node, String key, byte[] value) throws Exception {
        return ReplicaAssertions.holds(client, node, key, value);
    }

    private int put(String node, String key, byte[] value) throws Exception {
        final HttpRequest request = entity(node, key).PUT(HttpRequest.BodyPublishers.ofByteArray(value)).build();
        return client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
    }

    private HttpResponse<byte[]> get(String node, String key) throws Exception {
        return client.send(entity(node, key).GET().build(), HttpResponse.BodyHandlers.ofByteArray());
    }

    private static HttpRequest.Builder entity(String node, String key) {
        return HttpRequest.newBuilder(URI.create(node + "/v0/entity?id=" + key + "&ack=" + ACK + "&from=" + FROM))
                .timeout(REQUEST_TIMEOUT);
    }

    private static String randomId() {
        return Long.toHexString(ThreadLocalRandom.current().nextLong());
    }

    private static byte[] randomValue() {
        final byte[] value = new byte[64];
        ThreadLocalRandom.current().nextBytes(value);
        return value;
    }

    private static int freePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
