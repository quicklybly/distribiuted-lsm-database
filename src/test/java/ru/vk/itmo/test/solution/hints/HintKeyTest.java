package ru.vk.itmo.test.solution.hints;

import one.nio.http.Request;
import org.junit.jupiter.api.Test;

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HintKeyTest {

    private static final Comparator<MemorySegment> UNSIGNED = (left, right) -> {
        final long mismatch = left.mismatch(right);
        if (mismatch == -1) {
            return 0;
        }
        if (mismatch == left.byteSize()) {
            return -1;
        }
        if (mismatch == right.byteSize()) {
            return 1;
        }
        return Byte.compareUnsigned(left.get(JAVA_BYTE, mismatch), right.get(JAVA_BYTE, mismatch));
    };

    @Test
    void roundTrip() {
        for (final HintKey key : List.of(
                new HintKey("http://localhost:8080", "key", 1_700_000_000_000_000L),
                new HintKey("http://h:1", "", 0),
                new HintKey("http://h:1", "ключ \u0000 with nul", Long.MAX_VALUE),
                new HintKey("", "😀", 1)
        )) {
            assertEquals(key, HintKey.decode(key.encode()));
        }
    }

    @Test
    void prefixRangeIsolatesUrlsThatArePrefixesOfEachOther() {
        final List<String> targets = List.of("http://h:808", "http://h:8081", "http://h:80810", "http://h:809");
        for (final String target : targets) {
            final MemorySegment from = HintKey.prefix(target);
            final MemorySegment to = HintKey.prefixEnd(target);
            for (final String other : targets) {
                for (final String id : List.of("", "a", "\u0000", "￿")) {
                    final MemorySegment key = new HintKey(other, id, 5).encode();
                    final boolean inRange = UNSIGNED.compare(from, key) <= 0 && UNSIGNED.compare(key, to) < 0;
                    assertEquals(other.equals(target), inRange, target + " vs " + other + " / " + id);
                }
            }
        }
    }

    @Test
    void hintsOfOneIdAreAdjacentAndOrderedByTimestamp() {
        final List<MemorySegment> keys = new ArrayList<>();
        for (final String id : List.of("a", "a\u0000", "ab", "b")) {
            for (final long timestamp : List.of(3L, 1L, 2L, 1L << 40)) {
                keys.add(new HintKey("http://h:1", id, timestamp).encode());
            }
        }
        keys.sort(UNSIGNED);
        final List<HintKey> decoded = keys.stream().map(HintKey::decode).toList();
        final List<String> ids = decoded.stream().map(HintKey::id).distinct().toList();
        assertEquals(4, ids.size());
        for (int i = 0; i < decoded.size(); i += 4) {
            final List<Long> timestamps = decoded.subList(i, i + 4).stream().map(HintKey::timestamp).toList();
            assertEquals(List.of(1L, 2L, 3L, 1L << 40), timestamps);
            assertEquals(1, decoded.subList(i, i + 4).stream().map(HintKey::id).distinct().count());
        }
    }

    @Test
    void successorIsTheSmallestGreaterKey() {
        final MemorySegment key = new HintKey("http://h:1", "a", 1).encode();
        final MemorySegment next = HintKey.successor(key);
        assertTrue(UNSIGNED.compare(key, next) < 0);
        assertEquals(key.byteSize() + 1, next.byteSize());
        assertEquals(0, next.get(JAVA_BYTE, key.byteSize()));
    }

    @Test
    void rejectsTooLongTarget() {
        assertThrows(IllegalArgumentException.class, () -> HintKey.prefix("h".repeat(0x10000)));
    }

    @Test
    void replayQueryRoundTripsThroughOneNioDecoder() {
        for (final String id : List.of("plain", "with space", "plus+sign", "%41", "ключ&id=x", "a=b?c#d", "\u0000")) {
            final Request request = new Request(Request.METHOD_PUT, "/v0/internal/entity" + HintSender.query(id), true);
            assertEquals(id, request.getParameter("id="), HintSender.query(id));
        }
    }
}
