package ru.vk.itmo.test.solution;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.vk.itmo.test.solution.breaker.CircuitBreaker;
import ru.vk.itmo.test.solution.client.NodeClient;
import ru.vk.itmo.test.solution.client.ReplicaReply;

import java.io.Closeable;
import java.io.IOException;
import java.net.SocketTimeoutException;
import java.net.http.HttpTimeoutException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Function;

import static java.net.HttpURLConnection.HTTP_BAD_GATEWAY;
import static java.net.HttpURLConnection.HTTP_GATEWAY_TIMEOUT;
import static java.net.HttpURLConnection.HTTP_INTERNAL_ERROR;
import static java.net.HttpURLConnection.HTTP_UNAVAILABLE;

final class ClusterRouter implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(ClusterRouter.class);

    private final Map<String, CircuitBreaker> breakers = new HashMap<>();
    private final NodeClient client;
    private final LongAdder proxied = new LongAdder();
    private final LongAdder failures = new LongAdder();
    private final LongAdder rejected = new LongAdder();

    ClusterRouter(
            List<String> clusterUrls,
            String selfUrl,
            NodeClient client,
            Function<String, CircuitBreaker> breakerFactory
    ) {
        this.client = client;
        for (final String url : clusterUrls) {
            if (!url.equals(selfUrl)) {
                breakers.put(url, breakerFactory.apply(url));
            }
        }
    }

    CompletableFuture<ReplicaReply> forward(String owner, String method, String uri, Optional<byte[]> body) {
        final CircuitBreaker breaker = breakers.get(owner);
        if (!breaker.tryAcquire()) {
            rejected.increment();
            return CompletableFuture.completedFuture(ReplicaReply.of(HTTP_UNAVAILABLE));
        }
        proxied.increment();
        return client.invoke(owner, method, uri, body).handle((reply, error) -> {
            if (error == null) {
                if (reply.status() == HTTP_UNAVAILABLE) {
                    breaker.onFailure();
                } else {
                    breaker.onSuccess();
                }
                return reply;
            }
            return failure(owner, breaker, unwrap(error));
        });
    }

    private ReplicaReply failure(String owner, CircuitBreaker breaker, Throwable error) {
        failures.increment();
        if (error instanceof SocketTimeoutException || error instanceof HttpTimeoutException) {
            breaker.onFailure();
            return failure(HTTP_GATEWAY_TIMEOUT, owner, error);
        }
        if (error instanceof IOException) {
            breaker.onFailure();
            return failure(HTTP_BAD_GATEWAY, owner, error);
        }
        breaker.release();
        if (error instanceof RejectedExecutionException || error instanceof InterruptedException) {
            return failure(HTTP_UNAVAILABLE, owner, error);
        }
        log.error("Proxy to {} failed", owner, error);
        return ReplicaReply.of(HTTP_INTERNAL_ERROR);
    }

    private static ReplicaReply failure(int status, String owner, Throwable error) {
        log.debug("Proxy to {} failed", owner, error);
        return ReplicaReply.of(status);
    }

    private static Throwable unwrap(Throwable error) {
        Throwable cause = error;
        while (cause instanceof CompletionException && cause.getCause() != null) {
            cause = cause.getCause();
        }
        return cause;
    }

    @Override
    public void close() {
        client.close();
        log.info("Requests: proxied {}, proxy failures {}, rejected {}", proxied.sum(), failures.sum(), rejected.sum());
    }
}
