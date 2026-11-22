package ru.vk.itmo.test.solution.sharding;

import java.util.List;

@FunctionalInterface
public interface ShardingStrategy {
    List<String> replicasOf(String key, int count);
}
