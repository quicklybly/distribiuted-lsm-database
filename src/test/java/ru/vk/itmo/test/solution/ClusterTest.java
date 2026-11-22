package ru.vk.itmo.test.solution;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import ru.vk.itmo.ServiceConfig;
import ru.vk.itmo.ServiceInfo;
import ru.vk.itmo.ServiceTest;
import ru.vk.itmo.TestBase;
import ru.vk.itmo.test.solution.sharding.ConsistentHashing;
import ru.vk.itmo.test.solution.sharding.Murmur3HashFunction;

import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static java.net.HttpURLConnection.HTTP_ACCEPTED;
import static java.net.HttpURLConnection.HTTP_BAD_METHOD;
import static java.net.HttpURLConnection.HTTP_BAD_REQUEST;
import static java.net.HttpURLConnection.HTTP_CREATED;
import static java.net.HttpURLConnection.HTTP_GATEWAY_TIMEOUT;
import static java.net.HttpURLConnection.HTTP_NOT_FOUND;
import static java.net.HttpURLConnection.HTTP_OK;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClusterTest extends TestBase {

    @ServiceTest(stage = 3, clusterSize = 3)
    void readsThroughEveryNode(List<ServiceInfo> nodes) throws Exception {
        for (final ServiceInfo writer : nodes) {
            assertReadableEverywhere(randomId(), writer, nodes);
        }
    }

    @ServiceTest(stage = 3, clusterSize = 3)
    void encodedKeyIsRoutedConsistently(List<ServiceInfo> nodes) throws Exception {
        for (final ServiceInfo writer : nodes) {
            assertReadableEverywhere("%D0%BA%D0%BB%D1%8E%D1%87%20" + randomId(), writer, nodes);
        }
    }

    @ServiceTest(stage = 3, clusterSize = 3)
    void ownerRestartDoesNotBreakProxy(List<ServiceInfo> nodes) throws Exception {
        final String key = randomId();
        final byte[] value = randomValue();
        final ServiceInfo owner = ownerNode(key, nodes);
        final ServiceInfo proxy = otherNode(owner, nodes);
        assertEquals(HTTP_CREATED, proxy.upsert(key, value).statusCode());

        owner.stop();
        owner.start();

        final HttpResponse<byte[]> response = proxy.get(key, 3, 3);
        assertEquals(HTTP_OK, response.statusCode());
        assertArrayEquals(value, response.body());
    }

    @ServiceTest(stage = 4, clusterSize = 3)
    void writeStoresExactlyFromCopies(List<ServiceInfo> nodes) throws Exception {
        final String key = randomId();
        assertEquals(HTTP_CREATED, nodes.getFirst().upsert(key, randomValue(), 1, 2).statusCode());
        assertEquals(Set.copyOf(ring(nodes).replicasOf(key, 2)), holders(key, nodes));
    }

    @ServiceTest(stage = 4, clusterSize = 3)
    void defaultQuorumSurvivesOneNodeDown(List<ServiceInfo> nodes) throws Exception {
        final String key = randomId();
        final byte[] value = randomValue();
        nodes.get(2).stop();

        assertEquals(HTTP_CREATED, nodes.get(0).upsert(key, value).statusCode());
        final HttpResponse<byte[]> response = nodes.get(1).get(key);
        assertEquals(HTTP_OK, response.statusCode());
        assertArrayEquals(value, response.body());

        final long start = System.nanoTime();
        assertEquals(HTTP_GATEWAY_TIMEOUT, nodes.get(1).get(key, 3, 3).statusCode());
        final long elapsed = System.nanoTime() - start;
        assertTrue(elapsed < TimeUnit.SECONDS.toNanos(1), elapsed + " ns");

        assertEquals(HTTP_ACCEPTED, nodes.get(0).delete(key).statusCode());
        assertEquals(HTTP_NOT_FOUND, nodes.get(1).get(key).statusCode());
    }

    @ServiceTest(stage = 3, clusterSize = 3)
    void clientErrorsStayLocal(List<ServiceInfo> nodes) throws Exception {
        final ServiceInfo node = otherNode(ownerNode("", nodes), nodes);
        final String foreignKey = keyOwnedBy(otherNode(node, nodes), nodes);
        for (final ServiceInfo other : nodes) {
            if (!other.url().equals(node.url())) {
                other.stop();
            }
        }

        assertEquals(HTTP_BAD_REQUEST, node.get("").statusCode());
        assertEquals(HTTP_BAD_METHOD, node.post(foreignKey, randomValue()).statusCode());
    }

    @Test
    void rejectsSelfUrlOutsideCluster(@TempDir Path dir) {
        final ServiceConfig config = new ServiceConfig(
                8080, "http://localhost:8080", List.of("http://localhost:8081"), dir
        );
        assertThrows(IllegalArgumentException.class, () -> new ServiceImpl(config));
    }

    private static void assertReadableEverywhere(String key, ServiceInfo writer, List<ServiceInfo> nodes)
            throws Exception {
        final byte[] value = randomValue();
        assertEquals(HTTP_CREATED, writer.upsert(key, value).statusCode());
        for (final ServiceInfo reader : nodes) {
            final HttpResponse<byte[]> response = reader.get(key);
            assertEquals(HTTP_OK, response.statusCode(), reader.url());
            assertArrayEquals(value, response.body(), reader.url());
        }
    }

    private Set<String> holders(String key, List<ServiceInfo> nodes) throws Exception {
        final Set<String> result = new HashSet<>();
        for (final ServiceInfo node : nodes) {
            final HttpRequest request = HttpRequest.newBuilder(
                    URI.create(node.url() + "/v0/internal/entity?id=" + key)
            ).GET().build();
            if (client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode() == HTTP_OK) {
                result.add(node.url());
            }
        }
        return result;
    }

    private static ConsistentHashing ring(List<ServiceInfo> nodes) {
        final List<String> urls = nodes.stream().map(ServiceInfo::url).toList();
        return new ConsistentHashing(urls, ServiceImpl.DEFAULT_VNODES, new Murmur3HashFunction());
    }

    private static ServiceInfo ownerNode(String key, List<ServiceInfo> nodes) {
        final String owner = ring(nodes).replicasOf(key, 1).getFirst();
        return nodes.stream().filter(node -> node.url().equals(owner)).findFirst().orElseThrow();
    }

    private static ServiceInfo otherNode(ServiceInfo node, List<ServiceInfo> nodes) {
        return nodes.stream().filter(other -> !other.url().equals(node.url())).findFirst().orElseThrow();
    }

    private static String keyOwnedBy(ServiceInfo owner, List<ServiceInfo> nodes) {
        String key;
        do {
            key = randomId();
        } while (!ownerNode(key, nodes).url().equals(owner.url()));
        return key;
    }
}
