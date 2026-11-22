package ru.vk.itmo.test.solution.sharding;

import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.Objects;

public final class ConsistentHashing implements ShardingStrategy {

    private final HashFunction hashFunction;
    private final long[] points;
    private final String[] owners;

    public ConsistentHashing(Collection<String> nodes, int virtualNodes, HashFunction hashFunction) {
        Objects.requireNonNull(nodes, "nodes");
        if (nodes.isEmpty()) {
            throw new IllegalArgumentException("No nodes");
        }
        if (virtualNodes < 1) {
            throw new IllegalArgumentException("Virtual nodes must be positive: " + virtualNodes);
        }
        if (new HashSet<>(nodes).size() != nodes.size()) {
            throw new IllegalArgumentException("Duplicate nodes: " + nodes);
        }
        this.hashFunction = Objects.requireNonNull(hashFunction);

        final VirtualNode[] ring = new VirtualNode[Math.multiplyExact(nodes.size(), virtualNodes)];
        int next = 0;
        for (final String node : nodes) {
            for (int replica = 0; replica < virtualNodes; replica++) {
                ring[next++] = new VirtualNode(hashFunction.hash(node + "#" + replica), node);
            }
        }
        Arrays.sort(ring, Comparator.comparingLong(VirtualNode::point).thenComparing(VirtualNode::node));

        final long[] sortedPoints = new long[ring.length];
        final String[] sortedOwners = new String[ring.length];
        int size = 0;
        for (final VirtualNode virtualNode : ring) {
            if (size == 0 || sortedPoints[size - 1] != virtualNode.point()) {
                sortedPoints[size] = virtualNode.point();
                sortedOwners[size] = virtualNode.node();
                size++;
            }
        }
        this.points = Arrays.copyOf(sortedPoints, size);
        this.owners = Arrays.copyOf(sortedOwners, size);
    }

    @Override
    public String ownerOf(String key) {
        final int found = Arrays.binarySearch(points, hashFunction.hash(key));
        final int index = found >= 0 ? found : -found - 1;
        return owners[index == points.length ? 0 : index];
    }

    private record VirtualNode(long point, String node) {
    }
}
