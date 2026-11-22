package ru.vk.itmo.test.solution.sharding;

import one.nio.util.Hash;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class Murmur3HashFunctionTest {

    @Test
    void delegatesToOneNioMurmur3() {
        final HashFunction hash = new Murmur3HashFunction();
        for (final String s : List.of("", "key", "k123456", "ключ", "http://localhost:8080#0")) {
            assertEquals(Hash.murmur3(s), hash.hash(s), s);
        }
    }
}
