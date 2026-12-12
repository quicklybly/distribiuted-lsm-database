package ru.vk.itmo.test.solution.replication;

import org.junit.jupiter.api.Test;

import java.lang.foreign.MemorySegment;
import java.util.List;

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static ru.vk.itmo.test.solution.replication.VersionedValue.decode;
import static ru.vk.itmo.test.solution.replication.VersionedValue.encode;
import static ru.vk.itmo.test.solution.replication.VersionedValue.encodeTombstone;

class VersionedValueTest {

    @Test
    void roundTripsValuesAndTombstones() {
        check(decode(encode(42L, new byte[]{1, 2, 3})), 42L, false, new byte[]{1, 2, 3});
        check(decode(encode(43L, new byte[0])), 43L, false, new byte[0]);
        check(decode(encodeTombstone(Long.MAX_VALUE)), Long.MAX_VALUE, true, new byte[0]);
    }

    @Test
    void newerTimestampWinsAndTombstoneWinsTie() {
        final VersionedValue v1 = decode(encode(1, new byte[]{1}));
        final VersionedValue v2 = decode(encode(2, new byte[]{2}));
        final VersionedValue t1 = decode(encodeTombstone(1));
        assertTrue(v2.newerThan(v1));
        assertFalse(v1.newerThan(v2));
        assertTrue(t1.newerThan(v1));
        assertFalse(v1.newerThan(t1));
        assertTrue(v2.newerThan(t1));
        assertFalse(v1.newerThan(v1));
    }

    @Test
    void newerThanAgreesWithCompareStored() {
        final List<byte[]> values = List.of(
                encode(1, new byte[]{1}), encode(1, new byte[]{2}), encode(1, new byte[]{(byte) 0x80}),
                encode(1, new byte[]{1, 0}), encode(1, new byte[0]), encodeTombstone(1),
                encode(2, new byte[]{0}), encodeTombstone(2)
        );
        for (final byte[] left : values) {
            for (final byte[] right : values) {
                final int order = VersionedValue.compareStored(MemorySegment.ofArray(left), MemorySegment.ofArray(right));
                assertEquals(order > 0, decode(left).newerThan(decode(right)));
                assertEquals(order < 0, decode(right).newerThan(decode(left)));
            }
        }
    }

    private static void check(VersionedValue value, long timestamp, boolean tombstone, byte[] bytes) {
        assertEquals(timestamp, value.timestamp());
        assertEquals(tombstone, value.tombstone());
        assertArrayEquals(bytes, value.value().toArray(JAVA_BYTE));
    }
}
