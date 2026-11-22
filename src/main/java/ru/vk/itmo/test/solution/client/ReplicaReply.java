package ru.vk.itmo.test.solution.client;

import java.util.Arrays;

@SuppressWarnings("ArrayRecordComponent")
public record ReplicaReply(int status, byte[] body) {

    private static final byte[] EMPTY = new byte[0];

    public static ReplicaReply of(int status) {
        return new ReplicaReply(status, EMPTY);
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof ReplicaReply other && status == other.status && Arrays.equals(body, other.body);
    }

    @Override
    public int hashCode() {
        return 31 * Integer.hashCode(status) + Arrays.hashCode(body);
    }

    @Override
    public String toString() {
        return "ReplicaReply[status=" + status + ", body=" + body.length + " bytes]";
    }
}
