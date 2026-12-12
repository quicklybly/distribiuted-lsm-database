package ru.vk.itmo.test.reference.dao;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import ru.vk.itmo.dao.BaseEntry;
import ru.vk.itmo.dao.Config;
import ru.vk.itmo.dao.Entry;
import ru.vk.itmo.test.solution.replication.VersionedValue;
import ru.vk.itmo.test.solution.replication.VersionedValueReconciler;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.foreign.MemorySegment;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

@Timeout(value = 1, unit = TimeUnit.MINUTES)
class ReferenceDaoReconcileTest {

    private static final long SEED = 0x5EED_7L;
    private static final long NO_AUTO_FLUSH = Long.MAX_VALUE;
    private static final int NO_AUTO_COMPACTION = Integer.MAX_VALUE;
    private static final EntryReconciler VERSIONS = VersionedValueReconciler.INSTANCE;

    @TempDir
    Path dir;

    @Test
    void staleUpsertIntoMemTableIsIgnoredAndKeepsSize() {
        final MemTable memTable = new MemTable();
        final Entry<MemorySegment> newer = versioned("k", 20, "new");
        assertEquals(MemTable.sizeOf(newer), memTable.upsert(newer, VERSIONS));

        assertEquals(0, memTable.upsert(versioned("k", 10, "old-and-longer"), VERSIONS));
        assertSame(newer, memTable.get(segment("k")));

        final Entry<MemorySegment> newest = versioned("k", 30, "newest");
        assertEquals(MemTable.sizeOf(newest) - MemTable.sizeOf(newer), memTable.upsert(newest, VERSIONS));
        assertSame(newest, memTable.get(segment("k")));
    }

    @Test
    void staleMemTableValueDoesNotHideNewerSSTableValue() throws Exception {
        try (ReferenceDao dao = dao(NO_AUTO_COMPACTION)) {
            dao.upsert(versioned("k", 20, "new"));
            flushAndAwait(dao, 1);
            dao.upsert(versioned("k", 10, "old"));

            assertEquals("new", value(dao, "k"));
        }
    }

    @Test
    void pointReadReconcilesEverySSTable() throws Exception {
        try (ReferenceDao dao = dao(NO_AUTO_COMPACTION)) {
            dao.upsert(versioned("k", 30, "v30"));
            flushAndAwait(dao, 1);
            dao.upsert(versioned("k", 10, "v10"));
            flushAndAwait(dao, 2);
            dao.upsert(versioned("k", 20, "v20"));
            flushAndAwait(dao, 3);
            dao.upsert(versioned("k", 15, "v15"));

            assertEquals("v30", value(dao, "k"));
        }
    }

    @Test
    void pointReadReconcilesFlushingTable() {
        TableSet tables = TableSet.from(List.of(), VERSIONS);
        tables.upsert(versioned("k", 20, "flushing"));
        tables = tables.flushing();
        tables.upsert(versioned("k", 10, "stale"));

        assertEquals("flushing", string(tables.get(segment("k"))));
        assertEquals(List.of("flushing"), values(tables.get(null, null)));
    }

    @Test
    void rangeReturnsNewestVersionPerKeyAcrossLayers() throws Exception {
        try (ReferenceDao dao = dao(NO_AUTO_COMPACTION)) {
            dao.upsert(versioned("a", 30, "a30"));
            dao.upsert(versioned("b", 10, "b10"));
            dao.upsert(versioned("c", 10, "c10"));
            flushAndAwait(dao, 1);
            dao.upsert(versioned("a", 10, "a10"));
            dao.upsert(versioned("b", 30, "b30"));
            flushAndAwait(dao, 2);
            dao.upsert(versioned("a", 20, "a20"));
            dao.upsert(versioned("c", 5, "c5"));
            dao.upsert(versioned("d", 1, "d1"));

            assertEquals(List.of("a30", "b30", "c10", "d1"), values(dao.all()));
            assertEquals(List.of("b30", "c10"), values(dao.get(segment("b"), segment("d"))));
        }
    }

    @Test
    void compactionKeepsNewestVersion() throws Exception {
        try (ReferenceDao dao = dao(NO_AUTO_COMPACTION)) {
            dao.upsert(versioned("a", 30, "a30"));
            dao.upsert(versioned("b", 10, "b10"));
            flushAndAwait(dao, 1);
            dao.upsert(versioned("a", 10, "a10"));
            dao.upsert(versioned("b", 20, "b20"));
            flushAndAwait(dao, 2);
            dao.compact();
            await(() -> dataFiles().equals(List.of("1.data")));

            assertEquals("a30", value(dao, "a"));
            assertEquals("b20", value(dao, "b"));
        }

        try (ReferenceDao dao = dao(NO_AUTO_COMPACTION)) {
            assertEquals("a30", value(dao, "a"));
            assertEquals("b20", value(dao, "b"));
            assertEquals(List.of("a30", "b20"), values(dao.all()));
        }
    }

    @Test
    void tombstoneWinsTimestampTieInAnyLayerOrder() throws Exception {
        try (ReferenceDao dao = dao(NO_AUTO_COMPACTION)) {
            dao.upsert(tombstone("a", 10));
            dao.upsert(versioned("b", 10, "value"));
            flushAndAwait(dao, 1);
            dao.upsert(versioned("a", 10, "value"));
            dao.upsert(tombstone("b", 10));

            assertTrue(VersionedValue.decode(dao.get(segment("a")).value()).tombstone());
            assertTrue(VersionedValue.decode(dao.get(segment("b")).value()).tombstone());
        }
    }

    @Test
    void equalTimestampTieIsResolvedByValueBytes() throws Exception {
        try (ReferenceDao dao = dao(NO_AUTO_COMPACTION)) {
            dao.upsert(versioned("a", 10, "x"));
            dao.upsert(versioned("b", 10, "y"));
            flushAndAwait(dao, 1);
            dao.upsert(versioned("a", 10, "y"));
            dao.upsert(versioned("b", 10, "x"));

            assertEquals("y", value(dao, "a"));
            assertEquals("y", value(dao, "b"));
            assertEquals(List.of("y", "y"), values(dao.all()));
        }
    }

    @Test
    void concurrentUpsertsKeepMaxVersion() throws Exception {
        final int threads = 4;
        final int writes = 5_000;
        final ExecutorService pool = Executors.newFixedThreadPool(threads);
        try (ReferenceDao dao = dao(NO_AUTO_COMPACTION)) {
            final CountDownLatch go = new CountDownLatch(1);
            final List<Future<Long>> maxima = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                final Random random = new Random(SEED + t);
                maxima.add(pool.submit(() -> {
                    go.await();
                    long max = 0;
                    for (int i = 0; i < writes; i++) {
                        final long version = random.nextLong(1, 1_000_000);
                        max = Math.max(max, version);
                        dao.upsert(versioned("k", version, Long.toString(version)));
                    }
                    return max;
                }));
            }
            go.countDown();
            long expected = 0;
            for (final Future<Long> max : maxima) {
                expected = Math.max(expected, max.get(30, TimeUnit.SECONDS));
            }

            final String message = "seed " + SEED + ", expected max version " + expected;
            assertEquals(Long.toString(expected), value(dao, "k"), message);
            assertEquals(List.of(Long.toString(expected)), values(dao.all()), message);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void recencyLetsNullTombstoneWin() throws Exception {
        try (ReferenceDao dao = new ReferenceDao(new Config(dir, NO_AUTO_FLUSH), NO_AUTO_COMPACTION)) {
            dao.upsert(versioned("a", 20, "a20"));
            dao.upsert(versioned("b", 20, "b20"));
            flushAndAwait(dao, 1);
            dao.upsert(new BaseEntry<>(segment("a"), null));
            dao.upsert(versioned("b", 10, "b10"));

            assertNull(dao.get(segment("a")));
            assertEquals("b10", value(dao, "b"));
            assertEquals(List.of("b10"), values(dao.all()));
        }
    }

    private ReferenceDao dao(int compactionThreshold) throws IOException {
        return new ReferenceDao(new Config(dir, NO_AUTO_FLUSH), compactionThreshold, VERSIONS);
    }

    private static MemorySegment segment(String value) {
        return MemorySegment.ofArray(value.getBytes(StandardCharsets.UTF_8));
    }

    private static Entry<MemorySegment> versioned(String key, long timestamp, String value) {
        return new BaseEntry<>(
                segment(key),
                MemorySegment.ofArray(VersionedValue.encode(timestamp, value.getBytes(StandardCharsets.UTF_8)))
        );
    }

    private static Entry<MemorySegment> tombstone(String key, long timestamp) {
        return new BaseEntry<>(segment(key), MemorySegment.ofArray(VersionedValue.encodeTombstone(timestamp)));
    }

    private static String string(Entry<MemorySegment> entry) {
        return new String(VersionedValue.decode(entry.value()).value().toArray(JAVA_BYTE), StandardCharsets.UTF_8);
    }

    private static String value(ReferenceDao dao, String key) {
        final Entry<MemorySegment> entry = dao.get(segment(key));
        return entry == null ? null : string(entry);
    }

    private static List<String> values(Iterator<Entry<MemorySegment>> entries) {
        final Map<String, String> result = new TreeMap<>();
        while (entries.hasNext()) {
            final Entry<MemorySegment> entry = entries.next();
            final String key = new String(entry.key().toArray(JAVA_BYTE), StandardCharsets.UTF_8);
            if (result.put(key, string(entry)) != null) {
                fail("Duplicate key " + key);
            }
        }
        return List.copyOf(result.values());
    }

    private void flushAndAwait(ReferenceDao dao, int sequence) throws Exception {
        dao.flush();
        await(() -> Files.exists(dir.resolve(sequence + ".data")));
    }

    private List<String> dataFiles() {
        try (Stream<Path> files = Files.list(dir)) {
            return files
                    .map(file -> file.getFileName().toString())
                    .filter(name -> name.endsWith(".data"))
                    .sorted()
                    .toList();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void await(BooleanSupplier condition) throws InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                fail("Condition is not met in 10 seconds: " + dataFiles());
            }
            Thread.sleep(10);
        }
    }
}
