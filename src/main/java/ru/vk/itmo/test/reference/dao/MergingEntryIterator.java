package ru.vk.itmo.test.reference.dao;

import ru.vk.itmo.dao.Entry;

import java.lang.foreign.MemorySegment;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.PriorityQueue;
import java.util.Queue;

/**
 * Merges entry {@link Iterator}s.
 *
 * @author incubos, quicklybly
 */
final class MergingEntryIterator implements Iterator<Entry<MemorySegment>> {
    private final Queue<WeightedPeekingEntryIterator> iterators;
    private final EntryReconciler reconciler;

    MergingEntryIterator(
            final List<WeightedPeekingEntryIterator> iterators,
            final EntryReconciler reconciler
    ) {
        assert iterators.stream().allMatch(WeightedPeekingEntryIterator::hasNext);

        this.iterators = new PriorityQueue<>(iterators);
        this.reconciler = reconciler;
    }

    @Override
    public boolean hasNext() {
        return !iterators.isEmpty();
    }

    @Override
    public Entry<MemorySegment> next() {
        if (!hasNext()) {
            throw new NoSuchElementException();
        }

        final WeightedPeekingEntryIterator top = iterators.remove();
        Entry<MemorySegment> result = top.next();

        if (top.hasNext()) {
            // Not exhausted
            iterators.add(top);
        }

        // Remove older versions of the key
        while (true) {
            final WeightedPeekingEntryIterator iterator = iterators.peek();
            if (iterator == null) {
                // Nothing left
                break;
            }

            // Fold entries with the same key
            final Entry<MemorySegment> entry = iterator.peek();
            if (MemorySegmentComparator.INSTANCE.compare(result.key(), entry.key()) != 0) {
                // Reached another key
                break;
            }

            // Drop
            iterators.remove();
            // Fold the older version into the result
            result = reconciler.reconcile(iterator.next(), result);
            if (iterator.hasNext()) {
                // Not exhausted
                iterators.add(iterator);
            }
        }

        return result;
    }
}
