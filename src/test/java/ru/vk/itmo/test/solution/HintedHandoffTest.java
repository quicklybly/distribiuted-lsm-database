package ru.vk.itmo.test.solution;

import ru.vk.itmo.ServiceInfo;
import ru.vk.itmo.ServiceTest;
import ru.vk.itmo.TestBase;
import ru.vk.itmo.test.solution.replication.VersionedValue;
import ru.vk.itmo.test.solution.sharding.ConsistentHashing;
import ru.vk.itmo.test.solution.sharding.Murmur3HashFunction;

import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static java.net.HttpURLConnection.HTTP_ACCEPTED;
import static java.net.HttpURLConnection.HTTP_CREATED;
import static java.net.HttpURLConnection.HTTP_GATEWAY_TIMEOUT;
import static java.net.HttpURLConnection.HTTP_NOT_FOUND;
import static java.net.HttpURLConnection.HTTP_OK;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static ru.vk.itmo.test.solution.ReplicaAssertions.awaitUntil;

class HintedHandoffTest extends TestBase {

    private static final long REPLAY_ROUNDS_MS = 1_500;

    @ServiceTest(stage = 7, clusterSize = 2)
    void missedWriteDeliveredAfterRestart(List<ServiceInfo> nodes) throws Exception {
        assertMissedWriteDelivered(randomId(), nodes);
    }

    @ServiceTest(stage = 7, clusterSize = 2)
    void missedDeleteDelivered(List<ServiceInfo> nodes) throws Exception {
        final ServiceInfo a = nodes.get(0);
        final ServiceInfo b = nodes.get(1);
        final String key = randomId();
        assertEquals(HTTP_CREATED, a.upsert(key, randomValue(), 2, 2).statusCode());

        b.stop();
        assertEquals(HTTP_ACCEPTED, a.delete(key, 1, 2).statusCode());
        b.start();
        awaitUntil(() -> local(b, key).map(VersionedValue::tombstone).orElse(false));

        a.stop();
        assertEquals(HTTP_NOT_FOUND, b.get(key, 1, 2).statusCode());
    }

    @ServiceTest(stage = 7, clusterSize = 2)
    void staleHintDoesNotOverwriteNewer(List<ServiceInfo> nodes) throws Exception {
        final ServiceInfo a = nodes.get(0);
        final ServiceInfo b = nodes.get(1);
        final String key = randomId();
        final byte[] v1 = randomValue();
        final byte[] v2 = randomValue();

        b.stop();
        assertEquals(HTTP_CREATED, a.upsert(key, v1, 1, 2).statusCode());
        a.stop();
        b.start();
        waitForVersionAdvancement();
        assertEquals(HTTP_CREATED, b.upsert(key, v2, 1, 2).statusCode());
        a.start();

        awaitUntil(() -> holds(a, key, v2) && holds(b, key, v2));
        Thread.sleep(REPLAY_ROUNDS_MS);
        assertTrue(holds(a, key, v2));
        assertTrue(holds(b, key, v2));

        b.stop();
        assertValue(a, key, v2);
        b.start();
        a.stop();
        assertValue(b, key, v2);
    }

    @ServiceTest(stage = 7, clusterSize = 2)
    void hintsSurviveCoordinatorRestart(List<ServiceInfo> nodes) throws Exception {
        final ServiceInfo a = nodes.get(0);
        final ServiceInfo b = nodes.get(1);
        final String key = randomId();
        final byte[] value = randomValue();

        b.stop();
        assertEquals(HTTP_CREATED, a.upsert(key, value, 1, 2).statusCode());
        a.stop();
        a.start();
        b.start();

        awaitUntil(() -> holds(b, key, value));
        a.stop();
        assertValue(b, key, value);
    }

    @ServiceTest(stage = 7, clusterSize = 3)
    void defaultQuorumConvergesExactlyOnReplicas(List<ServiceInfo> nodes) throws Exception {
        final ServiceInfo down = nodes.get(2);
        final List<ServiceInfo> alive = nodes.subList(0, 2);
        final ConsistentHashing ring = ring(nodes);
        final Map<String, Set<String>> expected = new HashMap<>();

        down.stop();
        for (int i = 0; i < 50; i++) {
            final String key = randomId();
            final ServiceInfo coordinator = alive.get(i % alive.size());
            if (i % 2 == 0) {
                assertEquals(HTTP_CREATED, coordinator.upsert(key, randomValue()).statusCode());
                expected.put(key, Set.copyOf(ring.replicasOf(key, nodes.size())));
            } else {
                coordinator.upsert(key, randomValue(), 1, 2);
                expected.put(key, Set.copyOf(ring.replicasOf(key, 2)));
            }
        }
        down.start();

        awaitUntil(() -> {
            for (final Map.Entry<String, Set<String>> entry : expected.entrySet()) {
                if (!holders(entry.getKey(), nodes).equals(entry.getValue())) {
                    return false;
                }
            }
            return true;
        });
        Thread.sleep(REPLAY_ROUNDS_MS);
        for (final Map.Entry<String, Set<String>> entry : expected.entrySet()) {
            assertEquals(entry.getValue(), holders(entry.getKey(), nodes), entry.getKey());
        }
    }

    @ServiceTest(stage = 7, clusterSize = 2)
    void knownDownReplicaFailsFastWithoutSideEffects(List<ServiceInfo> nodes) throws Exception {
        final ServiceInfo a = nodes.get(0);
        final ServiceInfo b = nodes.get(1);
        final String key = randomId();

        b.stop();
        final ServiceImpl coordinator = (ServiceImpl) a.service();
        awaitUntil(() -> !coordinator.isAlive(b.url()));
        assertEquals(HTTP_GATEWAY_TIMEOUT, a.upsert(key, randomValue(), 2, 2).statusCode());
        b.start();
        Thread.sleep(REPLAY_ROUNDS_MS);

        assertTrue(local(a, key).isEmpty());
        assertTrue(local(b, key).isEmpty());
    }

    @ServiceTest(stage = 7, clusterSize = 2)
    void encodedKeyHandedOff(List<ServiceInfo> nodes) throws Exception {
        assertMissedWriteDelivered("%D0%BA%D0%BB%D1%8E%D1%87%20%2B%26+" + randomId(), nodes);
    }

    private void assertMissedWriteDelivered(String key, List<ServiceInfo> nodes) throws Exception {
        final ServiceInfo a = nodes.get(0);
        final ServiceInfo b = nodes.get(1);
        final byte[] value = randomValue();

        b.stop();
        assertEquals(HTTP_CREATED, a.upsert(key, value, 1, 2).statusCode());
        b.start();
        awaitUntil(() -> holds(b, key, value));

        a.stop();
        assertValue(b, key, value);
    }

    private static void assertValue(ServiceInfo node, String key, byte[] value) throws Exception {
        final HttpResponse<byte[]> response = node.get(key, 1, 2);
        assertEquals(HTTP_OK, response.statusCode(), node.url());
        assertArrayEquals(value, response.body(), node.url());
    }

    private boolean holds(ServiceInfo node, String key, byte[] value) throws Exception {
        return ReplicaAssertions.holds(client, node.url(), key, value);
    }

    private Optional<VersionedValue> local(ServiceInfo node, String key) throws Exception {
        return ReplicaAssertions.local(client, node.url(), key);
    }

    private Set<String> holders(String key, List<ServiceInfo> nodes) throws Exception {
        final Set<String> result = new HashSet<>();
        for (final ServiceInfo node : nodes) {
            if (local(node, key).isPresent()) {
                result.add(node.url());
            }
        }
        return result;
    }

    private static ConsistentHashing ring(List<ServiceInfo> nodes) {
        final List<String> urls = new ArrayList<>(nodes.stream().map(ServiceInfo::url).toList());
        return new ConsistentHashing(urls, ServiceImpl.DEFAULT_VNODES, new Murmur3HashFunction());
    }
}
