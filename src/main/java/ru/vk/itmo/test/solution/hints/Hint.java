package ru.vk.itmo.test.solution.hints;

import java.lang.foreign.MemorySegment;

@SuppressWarnings("ArrayRecordComponent")
public record Hint(MemorySegment key, HintKey meta, byte[] value) {

    @Override
    public String toString() {
        return "Hint[" + meta + ", value=" + value.length + " bytes]";
    }
}
