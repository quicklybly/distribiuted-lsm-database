package ru.vk.itmo.test.solution.client;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

public final class JdkNodeClient implements NodeClient {

    private final ExecutorService executor;
    private final HttpClient client;
    private final Map<String, InFlightLimiter> limiters = new HashMap<>();
    private final Duration timeout;

    public JdkNodeClient(
            Collection<String> nodes,
            int threads,
            int connections,
            int queueCapacity,
            int timeoutMillis
    ) {
        this.timeout = Duration.ofMillis(timeoutMillis);
        for (final String node : nodes) {
            limiters.put(node, new InFlightLimiter(connections, queueCapacity));
        }
        this.executor = Executors.newFixedThreadPool(threads, threadFactory("client"));
        this.client = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(timeout)
                .executor(executor)
                .build();
    }

    private static ThreadFactory threadFactory(String name) {
        final AtomicInteger index = new AtomicInteger();
        return r -> new Thread(r, name + "-" + index.incrementAndGet());
    }

    @Override
    public CompletableFuture<ReplicaReply> invoke(String node, String method, String uri, Optional<byte[]> body) {
        final InFlightLimiter limiter = limiters.get(node);
        if (limiter == null) {
            return CompletableFuture.failedFuture(new IllegalArgumentException("Unknown node " + node));
        }
        final HttpRequest.Builder request;
        try {
            request = HttpRequest.newBuilder(URI.create(node + uri))
                    .method(method, body.map(HttpRequest.BodyPublishers::ofByteArray)
                            .orElseGet(HttpRequest.BodyPublishers::noBody));
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
        final long deadline = System.nanoTime() + timeout.toNanos();
        final CompletableFuture<ReplicaReply> reply = new CompletableFuture<>();
        if (!limiter.submit(() -> send(limiter, request, deadline, reply))) {
            reply.completeExceptionally(new RejectedExecutionException("Too many requests queued to " + node));
        }
        return reply;
    }

    @SuppressWarnings("FutureReturnValueIgnored")
    private void send(
            InFlightLimiter limiter,
            HttpRequest.Builder request,
            long deadline,
            CompletableFuture<ReplicaReply> reply
    ) {
        final long remaining = deadline - System.nanoTime();
        if (remaining <= 0) {
            limiter.release();
            reply.completeExceptionally(new HttpTimeoutException("Request timed out waiting for a connection"));
            return;
        }
        try {
            client.sendAsync(request.timeout(Duration.ofNanos(remaining)).build(),
                            HttpResponse.BodyHandlers.ofByteArray())
                    .whenComplete((response, error) -> {
                        limiter.release();
                        if (error == null) {
                            reply.complete(new ReplicaReply(response.statusCode(), response.body()));
                        } else {
                            reply.completeExceptionally(error);
                        }
                    });
        } catch (RuntimeException e) {
            limiter.release();
            reply.completeExceptionally(e);
        }
    }

    @Override
    public void close() {
        try {
            client.close();
            limiters.values().forEach(InFlightLimiter::close);
        } finally {
            executor.close();
        }
    }
}
