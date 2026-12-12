package ru.vk.itmo.test.solution.liveness;

/**
 * Called on the heartbeat thread: implementations must not block.
 */
public interface LivenessListener {

    void onUp(String node);

    void onDown(String node);
}
