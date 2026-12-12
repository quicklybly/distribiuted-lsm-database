package ru.vk.itmo.test.reference.dao;

import ru.vk.itmo.dao.Entry;

import java.lang.foreign.MemorySegment;

public interface EntryReconciler {

    EntryReconciler RECENCY = new EntryReconciler() {
        @Override
        public Entry<MemorySegment> reconcile(Entry<MemorySegment> older, Entry<MemorySegment> newer) {
            return newer;
        }

        @Override
        public boolean newestLayerWins() {
            return true;
        }
    };

    Entry<MemorySegment> reconcile(Entry<MemorySegment> older, Entry<MemorySegment> newer);

    default boolean newestLayerWins() {
        return false;
    }
}
