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

    public static long timestamp(MemorySegment stored) {
        return stored.get(TIMESTAMP, 0);
    }

    public static long timestamp(byte[] stored) {
        return timestamp(MemorySegment.ofArray(stored));
    }

    public static boolean isTombstone(MemorySegment stored) {
        return stored.get(ValueLayout.JAVA_BYTE, FLAG_OFFSET) == TOMBSTONE;
    }

    public static boolean wellFormed(MemorySegment stored) {
        return stored.byteSize() >= HEADER;
    }

    public static int compareStored(MemorySegment left, MemorySegment right) {
        final int byHeader = compareHeaders(timestamp(left), isTombstone(left), timestamp(right), isTombstone(right));
        return byHeader != 0 ? byHeader : compareBytes(left, HEADER, right, HEADER);
    }

    public boolean newerThan(VersionedValue other) {
        final int byHeader = compareHeaders(timestamp, tombstone, other.timestamp, other.tombstone);
        return (byHeader != 0 ? byHeader : compareBytes(value, 0, other.value, 0)) > 0;
    }

    private static int compareHeaders(long leftTs, boolean leftTombstone, long rightTs, boolean rightTombstone) {
        final int byTimestamp = Long.compare(leftTs, rightTs);
        return byTimestamp != 0 ? byTimestamp : Boolean.compare(leftTombstone, rightTombstone);
    }

    private static int compareBytes(MemorySegment left, long leftFrom, MemorySegment right, long rightFrom) {
        final long mismatch = MemorySegment.mismatch(
                left, leftFrom, left.byteSize(), right, rightFrom, right.byteSize()
        );
        if (mismatch == -1L) {
            return 0;
        }
        if (mismatch == left.byteSize() - leftFrom) {
            return -1;
        }
        if (mismatch == right.byteSize() - rightFrom) {
            return 1;
        }
        return Byte.compareUnsigned(
                left.get(ValueLayout.JAVA_BYTE, leftFrom + mismatch),
                right.get(ValueLayout.JAVA_BYTE, rightFrom + mismatch)
        );
    }

    private static byte[] header(long timestamp, byte flag, int valueLength) {
        final byte[] stored = new byte[HEADER + valueLength];
        final MemorySegment segment = MemorySegment.ofArray(stored);
        segment.set(TIMESTAMP, 0, timestamp);
        segment.set(ValueLayout.JAVA_BYTE, FLAG_OFFSET, flag);
        return stored;
    }
}
