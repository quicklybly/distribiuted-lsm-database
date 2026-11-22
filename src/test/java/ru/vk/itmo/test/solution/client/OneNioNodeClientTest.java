package ru.vk.itmo.test.solution.client;

import one.nio.http.Request;
import org.junit.jupiter.api.Test;

import java.util.concurrent.RejectedExecutionException;

import static org.junit.jupiter.api.Assertions.assertThrows;

class OneNioNodeClientTest {

    @Test
    void closedClientRejectsRequests() {
        final OneNioNodeClient client = new OneNioNodeClient("http://localhost:1", 1, 100);
        client.close();
        final Request request = new Request(Request.METHOD_GET, "/v0/entity?id=k", true);
        assertThrows(RejectedExecutionException.class, () -> client.invoke(request));
    }
}
