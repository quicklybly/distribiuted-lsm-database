package ru.vk.itmo.test.reference.dao;

import ru.vk.itmo.dao.Entry;

import java.lang.foreign.MemorySegment;
import java.util.Iterator;
import java.util.NavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;

/**
 * Memory table.
 *
 * @author incubos, quicklybly
 */
final class MemTable {
    private final NavigableMap<MemorySegment, Entry<MemorySegment>> map =
        new ConcurrentSkipListMap<>(
            MemorySegmentComparator.INSTANCE);

    boolean isEmpty() {
        return map.isEmpty();
    }

    Iterator<Entry<MemorySegment>> get(
        final MemorySegment from,
        final MemorySegment to) {
        if (from == null && to == null) {
            // All
            return map.values().iterator();
        } else if (from == null) {
            // Head
            return map.headMap(to).values().iterator();
        } else if (to == null) {
            // Tail
            return map.tailMap(from).values().iterator();
        } else {
            // Slice
            return map.subMap(from, to).values().iterator();
        }
    }

    Entry<MemorySegment> get(final MemorySegment key) {
        return map.get(key);
    }

    long upsert(final Entry<MemorySegment> entry, final EntryReconciler reconciler) {
        if (reconciler.newestLayerWins()) {
            return sizeOf(entry) - sizeOf(map.put(entry.key(), entry));
        }

        final Replaced replaced = new Replaced();
        final Entry<MemorySegment> winner =
            map.merge(
                entry.key(),
                entry,
                (old, fresh) -> {
                    replaced.previous = old;
                    return reconciler.reconcile(old, fresh);
                }
            );
        return sizeOf(winner) - sizeOf(replaced.previous);
    }

    static long sizeOf(final Entry<MemorySegment> entry) {
        if (entry == null) {
            return 0L;
        }

        if (entry.value() == null) {
            return entry.key().byteSize();
        }

        return entry.key().byteSize() + entry.value().byteSize();
    }

    private static final class Replaced {
        private Entry<MemorySegment> previous;
    }
}
