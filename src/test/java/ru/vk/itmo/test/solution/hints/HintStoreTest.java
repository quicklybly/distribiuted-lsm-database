package ru.vk.itmo.test.solution.hints;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import ru.vk.itmo.dao.Config;
import ru.vk.itmo.dao.Dao;
import ru.vk.itmo.dao.Entry;
import ru.vk.itmo.test.reference.dao.ReferenceDao;
import ru.vk.itmo.test.solution.replication.VersionedValue;

import java.io.IOException;
import java.lang.foreign.MemorySegment;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HintStoreTest {

    private static final String A = "http://localhost:808";
    private static final String B = "http://localhost:8081";

    @TempDir
    Path dir;

    @Test
    void storesListsAndRemoves() throws IOException {
        try (HintStore store = store()) {
            final byte[] value = VersionedValue.encode(10, "v".getBytes(UTF_8));
            store.store(A, "k", value);

            final List<Hint> hints = store.pending(A, Optional.empty(), 10);
            assertEquals(1, hints.size());
            assertEquals(new HintKey(A, "k", 10), hints.getFirst().meta());
            assertArrayEquals(value, hints.getFirst().value());

            store.delivered(hints.getFirst());
            assertEquals(List.of(), store.pending(A, Optional.empty(), 10));
            assertEquals(1, store.stored());
            assertEquals(1, store.delivered());
        }
    }

    @Test
    void targetsAreIsolated() throws IOException {
        try (HintStore store = store()) {
            store.store(A, "a", VersionedValue.encode(1, new byte[]{1}));
            store.store(B, "b", VersionedValue.encode(2, new byte[]{2}));
            store.store(B, "c", VersionedValue.encodeTombstone(3));

            assertEquals(List.of("a"), ids(store.pending(A, Optional.empty(), 10)));
            assertEquals(List.of("b", "c"), ids(store.pending(B, Optional.empty(), 10)));
            assertEquals(List.of(), store.pending("http://localhost:1", Optional.empty(), 10));
        }
    }

    @Test
    void cursorPagesThroughHintsInKeyOrder() throws IOException {
        try (HintStore store = store()) {
            for (int i = 0; i < 10; i++) {
                store.store(A, "k" + i, VersionedValue.encode(i + 1, new byte[]{(byte) i}));
            }
            store.store(A, "k3", VersionedValue.encode(100, new byte[]{3}));

            final List<String> paged = new ArrayList<>();
            Optional<MemorySegment> cursor = Optional.empty();
            while (true) {
                final List<Hint> page = store.pending(A, cursor, 3);
                if (page.isEmpty()) {
                    break;
                }
                page.forEach(hint -> paged.add(hint.meta().id() + "@" + hint.meta().timestamp()));
                cursor = Optional.of(page.getLast().key());
            }
            assertEquals(List.of("k0@1", "k1@2", "k2@3", "k3@4", "k3@100", "k4@5", "k5@6", "k6@7", "k7@8", "k8@9",
                    "k9@10"), paged);
        }
    }

    @Test
    void removedHintsDoNotComeBack() throws IOException {
        try (HintStore store = store()) {
            store.store(A, "a", VersionedValue.encode(1, new byte[]{1}));
            store.store(A, "b", VersionedValue.encode(2, new byte[]{2}));
            final List<Hint> hints = store.pending(A, Optional.empty(), 10);
            store.delivered(hints.get(0));
            store.expired(hints.get(1));
            assertEquals(1, store.expired());
        }
        try (HintStore store = store()) {
            assertEquals(List.of(), store.pending(A, Optional.empty(), 10));
        }
    }

    @Test
    void hintsPersistAcrossReopen() throws IOException {
        try (HintStore store = store()) {
            store.store(A, "a", VersionedValue.encode(1, new byte[]{1}));
            store.store(B, "b", VersionedValue.encode(2, new byte[]{2}));
        }
        try (HintStore store = store()) {
            assertTrue(store.isPending(A));
            assertTrue(store.isPending(B));
            assertEquals(List.of("a"), ids(store.pending(A, Optional.empty(), 10)));
            assertEquals(List.of("b"), ids(store.pending(B, Optional.empty(), 10)));
        }
    }

    @Test
    void pendingFlagIsSetByStoreAndClearedByTake() throws IOException {
        try (HintStore store = store()) {
            assertTrue(store.takePending(A));
            assertFalse(store.isPending(A));
            assertFalse(store.takePending(A));

            store.store(A, "a", VersionedValue.encode(1, new byte[]{1}));
            assertTrue(store.isPending(A));
            assertTrue(store.takePending(A));

            store.markPending(A);
            assertTrue(store.isPending(A));
            assertTrue(store.isPending(B));
        }
    }

    @Test
    void rejectedUpsertDropsHint() throws IOException {
        final Dao<MemorySegment, Entry<MemorySegment>> rejecting = new Dao<>() {
            @Override
            public Iterator<Entry<MemorySegment>> get(MemorySegment from, MemorySegment to) {
                return Collections.emptyIterator();
            }

            @Override
            public void upsert(Entry<MemorySegment> entry) {
                throw new IllegalStateException("Can't keep up with flushing!");
            }
        };
        try (HintStore store = new HintStore(rejecting, List.of(A))) {
            store.takePending(A);

            store.store(A, "k", VersionedValue.encode(1, new byte[]{1}));

            assertEquals(1, store.dropped());
            assertEquals(0, store.stored());
            assertFalse(store.isPending(A));
        }
    }

    private HintStore store() throws IOException {
        return new HintStore(new ReferenceDao(new Config(dir, Long.MAX_VALUE)), List.of(A, B));
    }

    private static List<String> ids(List<Hint> hints) {
        return hints.stream().map(hint -> hint.meta().id()).toList();
    }
}
