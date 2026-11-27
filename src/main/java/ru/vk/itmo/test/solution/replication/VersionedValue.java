package ru.vk.itmo.test.solution.replication;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.ByteOrder;

public record VersionedValue(long timestamp, boolean tombstone, MemorySegment value) {

    private static final ValueLayout.OfLong TIMESTAMP = ValueLayout.JAVA_LONG_UNALIGNED.withOrder(ByteOrder.BIG_ENDIAN);
    private static final int FLAG_OFFSET = Long.BYTES;
    private static final int HEADER = Long.BYTES + 1;
    private static final byte VALUE = 0;
    private static final byte TOMBSTONE = 1;

    public static byte[] encode(long timestamp, byte[] value) {
        final byte[] stored = header(timestamp, VALUE, value.length);
        System.arraycopy(value, 0, stored, HEADER, value.length);
        return stored;
    }

    public static byte[] encodeTombstone(long timestamp) {
        return header(timestamp, TOMBSTONE, 0);
    }

    public static VersionedValue decode(byte[] stored) {
        return decode(MemorySegment.ofArray(stored));
    }

    public static VersionedValue decode(MemorySegment segment) {
        return new VersionedValue(
                segment.get(TIMESTAMP, 0),
                segment.get(ValueLayout.JAVA_BYTE, FLAG_OFFSET) == TOMBSTONE,
                segment.asSlice(HEADER)
        );
    }

    public boolean newerThan(VersionedValue other) {
        if (timestamp != other.timestamp) {
            return timestamp > other.timestamp;
        }
        return tombstone && !other.tombstone;
    }

    private static byte[] header(long timestamp, byte flag, int valueLength) {
        final byte[] stored = new byte[HEADER + valueLength];
        final MemorySegment segment = MemorySegment.ofArray(stored);
        segment.set(TIMESTAMP, 0, timestamp);
        segment.set(ValueLayout.JAVA_BYTE, FLAG_OFFSET, flag);
        return stored;
    }
}
