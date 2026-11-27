package ru.vk.itmo;

import java.io.ByteArrayOutputStream;
import java.net.HttpURLConnection;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Arrays;
import java.util.Locale;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

class SolutionRangeTest extends TestBase {

    private static void appendEntry(ByteArrayOutputStream out, String key, byte[] value) {
        out.writeBytes(key.getBytes(UTF_8));
        out.write('\n');
        out.writeBytes(value);
    }

    private static byte[] entry(String key, byte[] value) {
        final var out = new ByteArrayOutputStream();
        appendEntry(out, key, value);
        return out.toByteArray();
    }

    @ServiceTest(stage = 6)
    void chunkedEncoding(ServiceInfo service) throws Exception {
        assertEquals(HttpURLConnection.HTTP_CREATED, service.upsert("chunked1", "v".getBytes(UTF_8)).statusCode());

        final HttpResponse<byte[]> response = service.range("chunked1", "chunked2");
        assertEquals(HttpURLConnection.HTTP_OK, response.statusCode());
        final String encoding = response.headers().firstValue("transfer-encoding").orElseThrow();
        assertEquals("chunked", encoding.toLowerCase(Locale.ROOT));
        assertArrayEquals(entry("chunked1", "v".getBytes(UTF_8)), response.body());
    }

    @ServiceTest(stage = 6)
    void deletedAndOverwritten(ServiceInfo service) throws Exception {
        final String prefix = "mutated";
        assertEquals(HttpURLConnection.HTTP_CREATED, service.upsert(prefix + 1, "old".getBytes(UTF_8)).statusCode());
        assertEquals(HttpURLConnection.HTTP_CREATED, service.upsert(prefix + 2, "gone".getBytes(UTF_8)).statusCode());
        assertEquals(HttpURLConnection.HTTP_CREATED, service.upsert(prefix + 3, "kept".getBytes(UTF_8)).statusCode());
        waitForVersionAdvancement();
        assertEquals(HttpURLConnection.HTTP_CREATED, service.upsert(prefix + 1, "new".getBytes(UTF_8)).statusCode());
        assertEquals(HttpURLConnection.HTTP_ACCEPTED, service.delete(prefix + 2).statusCode());

        final var expected = new ByteArrayOutputStream();
        appendEntry(expected, prefix + 1, "new".getBytes(UTF_8));
        appendEntry(expected, prefix + 3, "kept".getBytes(UTF_8));

        final HttpResponse<byte[]> response = service.range(prefix + 0, prefix + 9);
        assertEquals(HttpURLConnection.HTTP_OK, response.statusCode());
        assertArrayEquals(expected.toByteArray(), response.body());
    }

    @ServiceTest(stage = 6)
    void entriesSplitAcrossChunks(ServiceInfo service) throws Exception {
        final var expected = new ByteArrayOutputStream();
        for (int i = 0; i < 5; i++) {
            final String key = "split" + i;
            final byte[] value = new byte[40 * 1024];
            Arrays.fill(value, (byte) ('a' + i));
            assertEquals(HttpURLConnection.HTTP_CREATED, service.upsert(key, value).statusCode());
            appendEntry(expected, key, value);
        }

        final HttpResponse<byte[]> response = service.range("split", "split9");
        assertEquals(HttpURLConnection.HTTP_OK, response.statusCode());
        assertArrayEquals(expected.toByteArray(), response.body());
    }
}
