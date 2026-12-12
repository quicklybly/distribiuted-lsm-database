package ru.vk.itmo.test.solution;

import ru.vk.itmo.test.solution.replication.VersionedValue;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Arrays;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.net.HttpURLConnection.HTTP_OK;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Helpers shared by the cluster tests that look at what each replica holds locally.
 */
final class ReplicaAssertions {

    static final long AWAIT_STEP_MS = 50;
    static final long AWAIT_SECONDS = 10;

    @FunctionalInterface
    interface Condition {
        boolean met() throws Exception;
    }

    private ReplicaAssertions() {
    }

    static void awaitUntil(Condition condition) throws Exception {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(AWAIT_SECONDS);
        while (!condition.met()) {
            if (System.nanoTime() > deadline) {
                fail("Condition is not met in " + AWAIT_SECONDS + " seconds");
            }
            Thread.sleep(AWAIT_STEP_MS);
        }
    }

    static Optional<VersionedValue> local(HttpClient client, String url, String key) throws Exception {
        final HttpRequest request = HttpRequest.newBuilder(URI.create(url + LocalReplica.PATH + "?id=" + key))
                .GET()
                .build();
        final HttpResponse<byte[]> response = client.send(request, HttpResponse.BodyHandlers.ofByteArray());
        return response.statusCode() == HTTP_OK
                ? Optional.of(VersionedValue.decode(response.body()))
                : Optional.empty();
    }

    static boolean holds(HttpClient client, String url, String key, byte[] value) throws Exception {
        return local(client, url, key)
                .filter(stored -> !stored.tombstone())
                .map(stored -> Arrays.equals(value, stored.value().toArray(JAVA_BYTE)))
                .orElse(false);
    }
}
