package ru.vk.itmo.test.solution.client;

import java.util.Collection;

public enum NodeClientType {
    JDK,
    ONENIO,
    ;

    public NodeClient create(
            Collection<String> nodes,
            int clientThreads,
            int connections,
            int queueCapacity,
            int timeoutMillis
    ) {
        return switch (this) {
            case JDK -> new JdkNodeClient(nodes, clientThreads, connections, queueCapacity, timeoutMillis);
            case ONENIO -> new OneNioNodeClient(nodes, connections, timeoutMillis);
        };
    }
}
