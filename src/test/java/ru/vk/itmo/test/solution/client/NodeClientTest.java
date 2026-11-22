package ru.vk.itmo.test.solution.client;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.junit.jupiter.api.Assertions.assertThrows;

class NodeClientTest {

    private static final String NODE = "http://localhost:1";

    @ParameterizedTest
    @EnumSource(NodeClientType.class)
    void closedClientFailsRequests(NodeClientType type) {
        final NodeClient client = type.create(List.of(NODE), 1, 1, 1, 100);
        client.close();
        final CompletableFuture<ReplicaReply> reply = client.invoke(NODE, "GET", "/v0/entity?id=k", Optional.empty());
        assertThrows(CompletionException.class, reply::join);
    }

    @ParameterizedTest
    @EnumSource(NodeClientType.class)
    void unsupportedMethodFailsRequest(NodeClientType type) {
        try (NodeClient client = type.create(List.of(NODE), 1, 1, 1, 100)) {
            final CompletableFuture<ReplicaReply> reply = client.invoke(NODE, "BREW", "/", Optional.empty());
            assertThrows(CompletionException.class, reply::join);
        }
    }
}
