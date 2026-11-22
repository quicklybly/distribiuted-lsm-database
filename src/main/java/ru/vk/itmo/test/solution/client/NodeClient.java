package ru.vk.itmo.test.solution.client;

import java.io.Closeable;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

public interface NodeClient extends Closeable {

    CompletableFuture<ReplicaReply> invoke(String node, String method, String uri, Optional<byte[]> body);

    @Override
    void close();
}
