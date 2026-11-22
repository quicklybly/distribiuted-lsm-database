package ru.vk.itmo.test.solution.client;

import one.nio.http.HttpClient;
import one.nio.http.HttpException;
import one.nio.http.Request;
import one.nio.http.Response;
import one.nio.net.ConnectionString;
import one.nio.pool.PoolException;

import java.io.IOException;
import java.net.SocketTimeoutException;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;

public final class OneNioNodeClient implements NodeClient {

    private static final byte[] EMPTY = new byte[0];

    private final Map<String, HttpClient> clients = new HashMap<>();

    public OneNioNodeClient(Collection<String> nodes, int poolSize, int timeoutMillis) {
        for (final String node : nodes) {
            clients.put(node, new HttpClient(new ConnectionString(
                    node + "?timeout=" + timeoutMillis + "&clientMaxPoolSize=" + poolSize + "&bufferSize=1024"
            )));
        }
    }

    @Override
    public CompletableFuture<ReplicaReply> invoke(String node, String method, String uri, Optional<byte[]> body) {
        final HttpClient client = clients.get(node);
        if (client == null) {
            return CompletableFuture.failedFuture(new IllegalArgumentException("Unknown node " + node));
        }
        try {
            return CompletableFuture.completedFuture(call(client, method, uri, body));
        } catch (IOException | RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return CompletableFuture.failedFuture(e);
        }
    }

    private static ReplicaReply call(HttpClient client, String method, String uri, Optional<byte[]> body)
            throws IOException, InterruptedException {
        final Request request = client.createRequest(methodCode(method), uri);
        body.ifPresent(bytes -> {
            request.addHeader("Content-Length: " + bytes.length);
            request.setBody(bytes);
        });

        try {
            final Response response = client.invoke(request);
            final byte[] responseBody = response.getBody();
            return new ReplicaReply(response.getStatus(), responseBody == null ? EMPTY : responseBody);
        } catch (PoolException e) {
            if (e.getCause() == null) {
                throw new RejectedExecutionException(e);
            }
            if (e.getCause() instanceof SocketTimeoutException) {
                final SocketTimeoutException timeout = new SocketTimeoutException(e.getMessage());
                timeout.initCause(e);
                throw timeout;
            }
            throw new IOException(e);
        } catch (HttpException e) {
            throw new IOException(e);
        }
    }

    private static int methodCode(String method) {
        return switch (method) {
            case "GET" -> Request.METHOD_GET;
            case "PUT" -> Request.METHOD_PUT;
            case "DELETE" -> Request.METHOD_DELETE;
            default -> throw new IllegalArgumentException("Unsupported method " + method);
        };
    }

    @Override
    public void close() {
        for (final HttpClient client : clients.values()) {
            client.close();
        }
    }
}
