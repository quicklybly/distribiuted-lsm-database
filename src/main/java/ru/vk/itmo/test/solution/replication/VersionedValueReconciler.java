package ru.vk.itmo.test.solution.replication;

import ru.vk.itmo.dao.Entry;
import ru.vk.itmo.test.reference.dao.EntryReconciler;

import java.lang.foreign.MemorySegment;

public final class VersionedValueReconciler implements EntryReconciler {

    public static final EntryReconciler INSTANCE = new VersionedValueReconciler();

    private VersionedValueReconciler() {
    }

    @Override
    public Entry<MemorySegment> reconcile(Entry<MemorySegment> older, Entry<MemorySegment> newer) {
        final MemorySegment olderValue = older.value();
        final MemorySegment newerValue = newer.value();
        if (olderValue == null || newerValue == null
                || !VersionedValue.wellFormed(olderValue) || !VersionedValue.wellFormed(newerValue)) {
            return newer;
        }
        return VersionedValue.compareStored(olderValue, newerValue) > 0 ? older : newer;
    }
}
