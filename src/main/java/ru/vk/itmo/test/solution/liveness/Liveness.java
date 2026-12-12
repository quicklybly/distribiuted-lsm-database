package ru.vk.itmo.test.solution.liveness;

/**
 * Whether a cluster node is believed to be alive.
 */
@FunctionalInterface
public interface Liveness {

    /**
     * Every node is always alive and no events ever fire: the behavior without a failure detector.
     */
    Liveness ALWAYS_ALIVE = _ -> true;

    boolean isAlive(String node);

    /**
     * Registers a listener for UP / DOWN transitions. A liveness that never changes its answer never calls it.
     */
    default void subscribe(LivenessListener listener) {
        // Nothing ever changes
    }
}
