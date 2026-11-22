package ru.vk.itmo.test.solution.replication;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;

class QuorumTest {

    @ParameterizedTest
    @CsvSource({"1, 1, 1", "2, 2, 2", "3, 2, 3", "4, 3, 4", "5, 3, 5"})
    void defaultsToQuorumOfWholeCluster(int clusterSize, int ack, int from) {
        assertEquals(Optional.of(new Quorum(ack, from)), Quorum.parse(null, null, clusterSize));
    }

    @Test
    void fillsMissingParameter() {
        assertEquals(Optional.of(new Quorum(1, 2)), Quorum.parse("1", "2", 3));
        assertEquals(Optional.of(new Quorum(2, 3)), Quorum.parse(null, "3", 5));
        assertEquals(Optional.of(new Quorum(3, 3)), Quorum.parse("3", null, 3));
    }

    @ParameterizedTest
    @CsvSource(nullValues = "null", value = {
        "0, 2", "3, 2", "-1, 2", "1, 4", "2, 0", "4, null", "abc, 2", "1, x", "'', 2", "1.5, 2"
    })
    void rejectsInvalid(String ack, String from) {
        assertEquals(Optional.empty(), Quorum.parse(ack, from, 3));
    }
}
