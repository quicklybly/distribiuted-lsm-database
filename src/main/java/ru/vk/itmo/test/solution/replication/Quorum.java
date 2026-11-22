package ru.vk.itmo.test.solution.replication;

import javax.annotation.Nullable;
import java.util.Optional;

public record Quorum(int ack, int from) {

    public static Optional<Quorum> parse(@Nullable String ack, @Nullable String from, int clusterSize) {
        final int replicas;
        final int acks;
        try {
            replicas = from == null ? clusterSize : Integer.parseInt(from);
            acks = ack == null ? replicas / 2 + 1 : Integer.parseInt(ack);
        } catch (NumberFormatException e) {
            return Optional.empty();
        }
        if (acks < 1 || acks > replicas || replicas > clusterSize) {
            return Optional.empty();
        }
        return Optional.of(new Quorum(acks, replicas));
    }
}
