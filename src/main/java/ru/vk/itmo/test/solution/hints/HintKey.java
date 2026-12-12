package ru.vk.itmo.test.solution.hints;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.ByteOrder;

import static java.nio.charset.StandardCharsets.UTF_8;

public record HintKey(String target, String id, long timestamp) {

    private static final ValueLayout.OfShort LENGTH16 =
            ValueLayout.JAVA_SHORT_UNALIGNED.withOrder(ByteOrder.BIG_ENDIAN);
    private static final ValueLayout.OfInt LENGTH32 =
            ValueLayout.JAVA_INT_UNALIGNED.withOrder(ByteOrder.BIG_ENDIAN);
    private static final ValueLayout.OfLong TIMESTAMP =
            ValueLayout.JAVA_LONG_UNALIGNED.withOrder(ByteOrder.BIG_ENDIAN);
    private static final int MAX_TARGET_BYTES = 0xFFFF;

    public MemorySegment encode() {
        final byte[] url = targetBytes(target);
        final byte[] key = id.getBytes(UTF_8);
        final int idOffset = Short.BYTES + url.length;
        final int timestampOffset = idOffset + Integer.BYTES + key.length;
        final MemorySegment result = MemorySegment.ofArray(new byte[timestampOffset + Long.BYTES]);
        result.set(LENGTH16, 0, (short) url.length);
        MemorySegment.copy(MemorySegment.ofArray(url), 0, result, Short.BYTES, url.length);
        result.set(LENGTH32, idOffset, key.length);
        MemorySegment.copy(MemorySegment.ofArray(key), 0, result, idOffset + Integer.BYTES, key.length);
        result.set(TIMESTAMP, timestampOffset, timestamp);
        return result;
    }

    public static HintKey decode(MemorySegment key) {
        final int urlLength = Short.toUnsignedInt(key.get(LENGTH16, 0));
        final String target = string(key, Short.BYTES, urlLength);
        final long idOffset = Short.BYTES + (long) urlLength;
        final int idLength = key.get(LENGTH32, idOffset);
        final String id = string(key, idOffset + Integer.BYTES, idLength);
        final long timestamp = key.get(TIMESTAMP, idOffset + Integer.BYTES + idLength);
        return new HintKey(target, id, timestamp);
    }

    public static MemorySegment prefix(String target) {
        final byte[] url = targetBytes(target);
        final byte[] result = new byte[Short.BYTES + url.length];
        MemorySegment.ofArray(result).set(LENGTH16, 0, (short) url.length);
        System.arraycopy(url, 0, result, Short.BYTES, url.length);
        return MemorySegment.ofArray(result);
    }

    public static MemorySegment prefixEnd(String target) {
        final byte[] result = prefix(target).toArray(ValueLayout.JAVA_BYTE);
        for (int i = result.length - 1; i >= 0; i--) {
            if (result[i] != (byte) 0xFF) {
                result[i]++;
                return MemorySegment.ofArray(result).asSlice(0, i + 1L);
            }
        }
        throw new IllegalArgumentException("No upper bound for target " + target);
    }

    public static MemorySegment successor(MemorySegment key) {
        final MemorySegment result = MemorySegment.ofArray(new byte[Math.toIntExact(key.byteSize() + 1)]);
        MemorySegment.copy(key, 0, result, 0, key.byteSize());
        return result;
    }

    private static byte[] targetBytes(String target) {
        final byte[] url = target.getBytes(UTF_8);
        if (url.length > MAX_TARGET_BYTES) {
            throw new IllegalArgumentException("Target url is too long: " + url.length + " bytes");
        }
        return url;
    }

    private static String string(MemorySegment segment, long offset, int length) {
        return new String(segment.asSlice(offset, length).toArray(ValueLayout.JAVA_BYTE), UTF_8);
    }
}
