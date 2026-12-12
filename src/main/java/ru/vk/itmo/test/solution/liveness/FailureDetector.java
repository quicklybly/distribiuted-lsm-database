package ru.vk.itmo.test.solution.liveness;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Heartbeat based failure detector: a peer is alive while it answered a ping during the last
 * {@code failureDetectionMs}. Every peer starts UP (optimistic start), so nodes started one after another
 * do not reject the first requests.
 */
public final class FailureDetector implements Liveness {

    private static final Logger log = LoggerFactory.getLogger(FailureDetector.class);

    private static final long UNKNOWN_GENERATION = Long.MIN_VALUE;

    private final String self;
    private final long lagNanos;
    private final LongSupplier nanoClock;
    private final Map<String, Peer> peers = new LinkedHashMap<>();
    private final List<LivenessListener> listeners = new CopyOnWriteArrayList<>();

    public record Settings(long heartbeatIntervalMs, long failureDetectionMs) {
        public Settings {
            if (heartbeatIntervalMs < 0 || (heartbeatIntervalMs > 0 && failureDetectionMs <= heartbeatIntervalMs)) {
                throw new IllegalArgumentException("Invalid liveness settings: heartbeat " + heartbeatIntervalMs
                        + " ms, failure detection " + failureDetectionMs
                        + " ms (must be > heartbeat, heartbeat 0 disables the detector)");
            }
        }

        public boolean enabled() {
            return heartbeatIntervalMs > 0;
        }
    }

    public FailureDetector(String self, Collection<String> nodes, long failureDetectionMs, LongSupplier nanoClock) {
        this.self = self;
        this.lagNanos = TimeUnit.MILLISECONDS.toNanos(failureDetectionMs);
        this.nanoClock = nanoClock;
        final long now = nanoClock.getAsLong();
        for (final String node : nodes) {
            if (!node.equals(self)) {
                peers.put(node, new Peer(now));
            }
        }
    }

    @Override
    public boolean isAlive(String node) {
        if (node.equals(self)) {
            return true;
        }
        final Peer peer = peers.get(node);
        return peer == null || nanoClock.getAsLong() - peer.lastSeenNanos <= lagNanos;
    }

    @Override
    public void subscribe(LivenessListener listener) {
        listeners.add(listener);
    }

    /**
     * A ping to {@code node} succeeded. Fires {@code onUp} if the node was down or restarted
     * (its generation changed), even if the restart was faster than the detection lag.
     */
    public void heard(String node, long generation) {
        final Peer peer = peers.get(node);
        if (peer == null) {
            return;
        }
        final boolean wasUp;
        final boolean restarted;
        synchronized (peer) {
            peer.lastSeenNanos = nanoClock.getAsLong();
            restarted = peer.generation != UNKNOWN_GENERATION && peer.generation != generation;
            peer.generation = generation;
            wasUp = peer.up;
            peer.up = true;
        }
        if (!wasUp || restarted) {
            log.info("Node {} is UP, generation {}{}", node, generation, restarted ? " (restarted)" : "");
            for (final LivenessListener listener : listeners) {
                try {
                    listener.onUp(node);
                } catch (RuntimeException e) {
                    log.error("Liveness listener failed on UP of {}", node, e);
                }
            }
        }
    }

    /**
     * Turns the UP peers that were not heard for longer than the detection lag DOWN.
     */
    public void check() {
        final long now = nanoClock.getAsLong();
        for (final Map.Entry<String, Peer> entry : peers.entrySet()) {
            final Peer peer = entry.getValue();
            final long silentNanos;
            synchronized (peer) {
                silentNanos = now - peer.lastSeenNanos;
                if (!peer.up || silentNanos <= lagNanos) {
                    continue;
                }
                peer.up = false;
            }
            log.warn("Node {} is DOWN, not heard for {} ms", entry.getKey(), TimeUnit.NANOSECONDS.toMillis(silentNanos));
            for (final LivenessListener listener : listeners) {
                try {
                    listener.onDown(entry.getKey());
                } catch (RuntimeException e) {
                    log.error("Liveness listener failed on DOWN of {}", entry.getKey(), e);
                }
            }
        }
    }

    private static final class Peer {
        private volatile long lastSeenNanos;
        private long generation = UNKNOWN_GENERATION;
        private boolean up = true;

        Peer(long lastSeenNanos) {
            this.lastSeenNanos = lastSeenNanos;
        }
    }
}
