package ru.vk.itmo.test.solution;

import one.nio.http.Request;
import one.nio.http.Response;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.vk.itmo.test.solution.client.NodeClient;
import ru.vk.itmo.test.solution.sharding.ShardingStrategy;

import java.io.Closeable;
import java.io.IOException;
import java.net.SocketTimeoutException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Function;

import static one.nio.http.Response.BAD_GATEWAY;
import static one.nio.http.Response.EMPTY;
import static one.nio.http.Response.GATEWAY_TIMEOUT;
import static one.nio.http.Response.SERVICE_UNAVAILABLE;

final class ClusterRouter implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(ClusterRouter.class);

    private static final String PROXIED_HEADER = "X-Proxied:";

    private final ShardingStrategy sharding;
    private final String selfUrl;
    private final Map<String, Remote> remotes = new HashMap<>();
    private final LongAdder local = new LongAdder();
    private final LongAdder proxied = new LongAdder();
    private final LongAdder failures = new LongAdder();
    private final LongAdder rejected = new LongAdder();

    ClusterRouter(
            ShardingStrategy sharding,
            List<String> clusterUrls,
            String selfUrl,
            Function<String, NodeClient> clients,
            int backoffMillis
    ) {
        this.sharding = sharding;
        this.selfUrl = selfUrl;
        final long backoffNanos = TimeUnit.MILLISECONDS.toNanos(backoffMillis);
        for (final String url : clusterUrls) {
            if (!url.equals(selfUrl)) {
                remotes.put(url, new Remote(url, clients.apply(url), backoffNanos));
            }
        }
    }

    static boolean isProxied(Request request) {
        return request.getHeader(PROXIED_HEADER) != null;
    }

    Optional<String> remoteOwner(String id, Request request) {
        if (!isProxied(request)) {
            final String owner = sharding.ownerOf(id);
            if (!owner.equals(selfUrl)) {
                return Optional.of(owner);
            }
        }
        local.increment();
        return Optional.empty();
    }

    Response forward(String owner, Request request) {
        final Remote remote = remotes.get(owner);
        if (!remote.tryAcquire()) {
            rejected.increment();
            return new Response(SERVICE_UNAVAILABLE, EMPTY);
        }
        proxied.increment();
        try {
            final Response response = remote.client.invoke(request, PROXIED_HEADER + " 1");
            remote.succeeded();
            return response;
        } catch (SocketTimeoutException e) {
            return remoteFailure(GATEWAY_TIMEOUT, remote, e);
        } catch (IOException e) {
            return remoteFailure(BAD_GATEWAY, remote, e);
        } catch (RejectedExecutionException e) {
            return failure(SERVICE_UNAVAILABLE, owner, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return failure(SERVICE_UNAVAILABLE, owner, e);
        }
    }

    private Response remoteFailure(String status, Remote remote, Exception e) {
        remote.failed();
        return failure(status, remote.url, e);
    }

    private Response failure(String status, String owner, Exception e) {
        failures.increment();
        log.debug("Proxy to {} failed", owner, e);
        return new Response(status, EMPTY);
    }

    @Override
    public void close() {
        for (final Remote remote : remotes.values()) {
            remote.client.close();
        }
        log.info("Requests: local {}, proxied {}, proxy failures {}, rejected {}",
                local.sum(), proxied.sum(), failures.sum(), rejected.sum());
    }

    private static final class Remote {
        final String url;
        final NodeClient client;
        private final long backoffNanos;
        private final AtomicLong retryAt = new AtomicLong();
        private volatile boolean failing;

        Remote(String url, NodeClient client, long backoffNanos) {
            this.url = url;
            this.client = client;
            this.backoffNanos = backoffNanos;
        }

        boolean tryAcquire() {
            if (!failing) {
                return true;
            }
            final long at = retryAt.get();
            final long now = System.nanoTime();
            return now - at >= 0 && retryAt.compareAndSet(at, now + backoffNanos);
        }

        void succeeded() {
            if (failing) {
                failing = false;
                log.info("{} is available again", url);
            }
        }

        void failed() {
            retryAt.set(System.nanoTime() + backoffNanos);
            if (!failing) {
                failing = true;
                log.warn("{} is unavailable, failing fast for {} ms", url, TimeUnit.NANOSECONDS.toMillis(backoffNanos));
            }
        }
    }
}
