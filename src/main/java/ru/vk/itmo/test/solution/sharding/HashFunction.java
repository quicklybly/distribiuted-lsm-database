package ru.vk.itmo.test.solution.sharding;

@FunctionalInterface
public interface HashFunction {
    long hash(String value);
}
