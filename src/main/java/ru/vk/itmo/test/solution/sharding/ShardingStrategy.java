package ru.vk.itmo.test.solution.sharding;

@FunctionalInterface
public interface ShardingStrategy {
    String ownerOf(String key);
}
