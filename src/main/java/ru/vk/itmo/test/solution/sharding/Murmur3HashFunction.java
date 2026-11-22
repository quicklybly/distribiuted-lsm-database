package ru.vk.itmo.test.solution.sharding;

import one.nio.util.Hash;

/**
 * Murmur3 (x86, 32 bit) from one-nio over the string's chars, no allocation.
 */
public final class Murmur3HashFunction implements HashFunction {

    @Override
    public long hash(String value) {
        return Hash.murmur3(value);
    }
}
