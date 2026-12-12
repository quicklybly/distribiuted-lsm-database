package ru.vk.itmo.test.solution.liveness;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.vk.itmo.test.solution.client.NodeClient;
import ru.vk.itmo.test.solution.client.ReplicaReply;

import java.io.Closeable;
import java.net.URLEncoder;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * All-to-all heartbeats: every tick checks the detector and pings each peer that has no ping in flight.
 * Uses its own {@link NodeClient}, so pings never queue behind data requests or trip the data-plane breaker.
 * A ping names its sender and generation, so the receiver also learns that the sender is alive: a restarted node
 * announces itself with its first round instead of waiting for its peers' next pings.
 */
public final class Heartbeat implements Closeable {

    public static final String PATH = "/v0/internal/ping";
    public static final String FROM_PARAM = "from=";
    public static final String GENERATION_PARAM = "generation=";

    private static final Logger log = LoggerFactory.getLogger(Heartbeat.class);

    private static final int HTTP_OK = 200;
    private static final long STOP_TIMEOUT_MS = 5_000;

    private final FailureDetector detector;
    private final NodeClient client;
    private final List<String> peers;
    private final long intervalMs;
    private final String uri;
    private final Set<String> inFlight = ConcurrentHashMap.newKeySet();
    private final ScheduledExecutorService scheduler =
            Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().name("heartbeat").daemon(true).factory());

    public Heartbeat(
            FailureDetector detector,
            NodeClient client,
            String self,
            long generation,
            Collection<String> peers,
            long intervalMs
    ) {
        this.detector = detector;
        this.client = client;
        this.peers = List.copyOf(peers);
        this.intervalMs = intervalMs;
        this.uri = PATH + "?" + FROM_PARAM + URLEncoder.encode(self, UTF_8) + "&" + GENERATION_PARAM + generation;
    }

    public static byte[] encodeGeneration(long generation) {
        return ByteBuffer.allocate(Long.BYTES).putLong(generation).array();
    }

    public static Optional<Long> decodeGeneration(byte[] body) {
        return body.length == Long.BYTES ? Optional.of(ByteBuffer.wrap(body).getLong()) : Optional.empty();
    }

    /**
     * Runs the first round on the caller and waits for it at most one interval, so the peers know this node is
     * alive before it starts coordinating requests.
     */
    @SuppressWarnings("FutureReturnValueIgnored")
    public void start() {
        final CompletableFuture<Void> first = tick();
        scheduler.scheduleWithFixedDelay(this::tick, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
        try {
            first.get(intervalMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException | TimeoutException e) {
            log.debug("The first heartbeat round did not finish in {} ms", intervalMs, e);
        }
    }

    public CompletableFuture<Void> tick() {
        final List<CompletableFuture<Void>> pings = new ArrayList<>(peers.size());
        try {
            detector.check();
            for (final String peer : peers) {
                if (inFlight.add(peer)) {
                    pings.add(ping(peer));
                }
            }
        } catch (RuntimeException e) {
            log.error("Heartbeat tick failed", e);
        }
        return CompletableFuture.allOf(pings.toArray(CompletableFuture[]::new));
    }

    private CompletableFuture<Void> ping(String peer) {
        CompletableFuture<ReplicaReply> reply;
        try {
            reply = client.invoke(peer, "GET", uri, Optional.empty());
        } catch (RuntimeException e) {
            reply = CompletableFuture.failedFuture(e);
        }
        return reply.handle((response, error) -> {
            try {
                if (error == null && response.status() == HTTP_OK) {
                    decodeGeneration(response.body()).ifPresent(generation -> detector.heard(peer, generation));
                } else {
                    log.trace("Ping to {} failed: {}", peer, response, error);
                }
            } finally {
                inFlight.remove(peer);
            }
            return null;
        });
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
        try {
            if (!scheduler.awaitTermination(STOP_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
                log.warn("Heartbeat did not stop in {} ms", STOP_TIMEOUT_MS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            client.close();
        }
    }
}
