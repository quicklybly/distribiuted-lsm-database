package ru.vk.itmo.test.solution.hints;

import ru.vk.itmo.test.solution.client.ReplicaReply;

import java.net.URLEncoder;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

import static java.nio.charset.StandardCharsets.UTF_8;

@FunctionalInterface
public interface HintSender {

    CompletableFuture<ReplicaReply> send(String node, String id, byte[] body);

    static HintSender offloaded(HintSender blocking, Executor executor) {
        return (node, id, body) -> CompletableFuture
            .supplyAsync(() -> blocking.send(node, id, body).join(), executor);
    }

    static String query(String id) {
        return "?id=" + URLEncoder.encode(id, UTF_8).replace("+", "%20");
    }
}
