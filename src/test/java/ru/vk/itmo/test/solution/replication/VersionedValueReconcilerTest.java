package ru.vk.itmo.test.solution.replication;

import org.junit.jupiter.api.Test;
import ru.vk.itmo.dao.BaseEntry;
import ru.vk.itmo.dao.Entry;

import java.lang.foreign.MemorySegment;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class VersionedValueReconcilerTest {

    @Test
    void decodesHeaderInPlace() {
        final MemorySegment value = MemorySegment.ofArray(VersionedValue.encode(0x0102030405060708L, bytes("v")));
        final MemorySegment tombstone = MemorySegment.ofArray(VersionedValue.encodeTombstone(42));
        assertEquals(0x0102030405060708L, VersionedValue.timestamp(value));
        assertFalse(VersionedValue.isTombstone(value));
        assertEquals(42, VersionedValue.timestamp(tombstone));
        assertTrue(VersionedValue.isTombstone(tombstone));
    }

    @Test
    void higherTimestampWinsInEitherOrder() {
        final Entry<MemorySegment> older = value(10, "zzz");
        final Entry<MemorySegment> newer = value(20, "a");
        assertSame(newer, reconcile(older, newer));
        assertSame(newer, reconcile(newer, older));
    }

    @Test
    void tombstoneWinsTimestampTie() {
        final Entry<MemorySegment> value = value(10, "v");
        final Entry<MemorySegment> tombstone = tombstone(10);
        assertSame(tombstone, reconcile(value, tombstone));
        assertSame(tombstone, reconcile(tombstone, value));
    }

    @Test
    void newerTombstoneWinsAndNewerValueBeatsTombstone() {
        assertTrue(VersionedValue.isTombstone(reconcile(value(10, "v"), tombstone(11)).value()));
        assertFalse(VersionedValue.isTombstone(reconcile(tombstone(11), value(12, "v")).value()));
    }

    @Test
    void greaterValueBytesWinFullTie() {
        final Entry<MemorySegment> small = value(10, "a");
        final Entry<MemorySegment> big = value(10, "b");
        final Entry<MemorySegment> longer = value(10, "bb");
        final Entry<MemorySegment> unsigned = new BaseEntry<>(key(), MemorySegment.ofArray(
                VersionedValue.encode(10, new byte[]{(byte) 0x80})));
        assertSame(big, reconcile(small, big));
        assertSame(big, reconcile(big, small));
        assertSame(longer, reconcile(longer, big));
        assertSame(longer, reconcile(big, longer));
        assertSame(unsigned, reconcile(unsigned, longer));
        assertSame(unsigned, reconcile(longer, unsigned));
    }

    @Test
    void identicalValuesKeepNewerLayer() {
        final Entry<MemorySegment> first = value(10, "same");
        final Entry<MemorySegment> second = value(10, "same");
        assertSame(second, reconcile(first, second));
        assertSame(first, reconcile(second, first));
    }

    @Test
    void storageTombstonesAndMalformedValuesFallBackToRecency() {
        final Entry<MemorySegment> removed = new BaseEntry<>(key(), null);
        final Entry<MemorySegment> malformed = new BaseEntry<>(key(), MemorySegment.ofArray(new byte[]{1}));
        final Entry<MemorySegment> value = value(10, "v");
        assertSame(removed, reconcile(value, removed));
        assertSame(value, reconcile(removed, value));
        assertSame(malformed, reconcile(value, malformed));
        assertSame(value, reconcile(malformed, value));
    }

    private static Entry<MemorySegment> reconcile(Entry<MemorySegment> older, Entry<MemorySegment> newer) {
        return VersionedValueReconciler.INSTANCE.reconcile(older, newer);
    }

    private static Entry<MemorySegment> value(long timestamp, String value) {
        return new BaseEntry<>(key(), MemorySegment.ofArray(VersionedValue.encode(timestamp, bytes(value))));
    }

    private static Entry<MemorySegment> tombstone(long timestamp) {
        return new BaseEntry<>(key(), MemorySegment.ofArray(VersionedValue.encodeTombstone(timestamp)));
    }

    private static MemorySegment key() {
        return MemorySegment.ofArray(bytes("k"));
    }

    private static byte[] bytes(String value) {
        return value.getBytes(UTF_8);
    }
}
