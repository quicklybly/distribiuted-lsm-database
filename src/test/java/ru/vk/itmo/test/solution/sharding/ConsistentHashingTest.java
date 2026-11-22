package ru.vk.itmo.test.solution.sharding;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConsistentHashingTest {

    private static final String A = "http://localhost:8080";
    private static final String B = "http://localhost:8081";
    private static final String C = "http://localhost:8082";
    private static final String D = "http://localhost:8083";

    @Test
    void singleNodeOwnsEveryKey() {
        final ConsistentHashing ring = ring(List.of(A), 4);
        for (int i = 0; i < 1_000; i++) {
            assertEquals(A, owner(ring, "k" + i));
        }
    }

    @Test
    void ownerDoesNotDependOnNodeOrder() {
        final ConsistentHashing direct = ring(List.of(A, B, C), 256);
        final ConsistentHashing reversed = ring(List.of(C, B, A), 256);
        for (int i = 0; i < 10_000; i++) {
            assertEquals(owner(direct, "k" + i), owner(reversed, "k" + i));
        }
    }

    @Test
    void keysAreSpreadEvenly() {
        final Map<String, Integer> counts = counts(ring(List.of(A, B, C), 256), 100_000);
        for (final String node : List.of(A, B, C)) {
            final double share = counts.getOrDefault(node, 0) / 100_000.0;
            assertTrue(share >= 0.25 && share <= 0.42, node + " " + share);
        }
    }

    @Test
    void addingNodeMovesKeysOnlyToIt() {
        final ConsistentHashing before = ring(List.of(A, B, C), 256);
        final ConsistentHashing after = ring(List.of(A, B, C, D), 256);
        int moved = 0;
        for (int i = 0; i < 100_000; i++) {
            final String key = "k" + i;
            if (!owner(before, key).equals(owner(after, key))) {
                assertEquals(D, owner(after, key), key);
                moved++;
            }
        }
        assertTrue(moved >= 15_000 && moved <= 35_000, "moved " + moved);
    }

    @Test
    void removingNodeMovesOnlyItsKeys() {
        final ConsistentHashing before = ring(List.of(A, B, C), 256);
        final ConsistentHashing after = ring(List.of(A, B), 256);
        for (int i = 0; i < 100_000; i++) {
            final String key = "k" + i;
            final String owner = owner(before, key);
            if (!owner.equals(C)) {
                assertEquals(owner, owner(after, key), key);
            }
        }
    }

    @Test
    void keyAboveLastPointWrapsToFirst() {
        final HashFunction fake = Map.of(
                "a#0", 100L, "b#0", 200L,
                "between", 150L, "aboveLast", 250L, "onPoint", 100L, "belowFirst", 50L
        )::get;
        final ConsistentHashing ring = new ConsistentHashing(List.of("a", "b"), 1, fake);
        assertEquals("b", owner(ring, "between"));
        assertEquals("a", owner(ring, "aboveLast"));
        assertEquals("a", owner(ring, "onPoint"));
        assertEquals("a", owner(ring, "belowFirst"));
    }

    @Test
    void equalPointsGoToSmallerUrl() {
        final HashFunction fake = Map.of("a#0", 100L, "b#0", 100L, "c#0", 300L, "onTie", 100L, "belowTie", 50L)::get;
        final ConsistentHashing ring = new ConsistentHashing(List.of("c", "b", "a"), 1, fake);
        assertEquals("a", owner(ring, "onTie"));
        assertEquals("a", owner(ring, "belowTie"));
    }

    @Test
    void rejectsInvalidConfiguration() {
        assertThrows(IllegalArgumentException.class, () -> ring(List.of(), 1));
        assertThrows(IllegalArgumentException.class, () -> ring(List.of(A), 0));
        assertThrows(IllegalArgumentException.class, () -> ring(List.of(A, A), 1));
    }

    @Test
    void rejectsNullNodes() {
        final NullPointerException e = assertThrows(
                NullPointerException.class,
                () -> new ConsistentHashing(null, 1, new Murmur3HashFunction())
        );
        assertEquals("nodes", e.getMessage());
    }

    @Test
    void replicasAreDistinctAndExtendEachOther() {
        final ConsistentHashing ring = ring(List.of(A, B, C, D), 256);
        for (int i = 0; i < 10_000; i++) {
            final List<String> all = ring.replicasOf("k" + i, 4);
            assertEquals(4, all.size());
            assertEquals(Set.of(A, B, C, D), Set.copyOf(all));
            for (int n = 1; n < 4; n++) {
                assertEquals(all.subList(0, n), ring.replicasOf("k" + i, n));
            }
        }
    }

    @Test
    void replicasFollowRingClockwise() {
        final HashFunction fake = Map.of("a#0", 100L, "b#0", 200L, "c#0", 300L, "x", 150L, "y", 350L)::get;
        final ConsistentHashing ring = new ConsistentHashing(List.of("a", "b", "c"), 1, fake);
        assertEquals(List.of("b", "c", "a"), ring.replicasOf("x", 3));
        assertEquals(List.of("a", "b"), ring.replicasOf("y", 2));
    }

    @Test
    void rejectsInvalidReplicaCount() {
        final ConsistentHashing ring = ring(List.of(A, B), 4);
        assertThrows(IllegalArgumentException.class, () -> ring.replicasOf("k", 0));
        assertThrows(IllegalArgumentException.class, () -> ring.replicasOf("k", 3));
    }

    private static ConsistentHashing ring(List<String> nodes, int virtualNodes) {
        return new ConsistentHashing(nodes, virtualNodes, new Murmur3HashFunction());
    }

    private static String owner(ConsistentHashing ring, String key) {
        return ring.replicasOf(key, 1).getFirst();
    }

    private static Map<String, Integer> counts(ConsistentHashing ring, int keys) {
        final Map<String, Integer> counts = new HashMap<>();
        for (int i = 0; i < keys; i++) {
            counts.merge(owner(ring, "k" + i), 1, Integer::sum);
        }
        return counts;
    }
}
