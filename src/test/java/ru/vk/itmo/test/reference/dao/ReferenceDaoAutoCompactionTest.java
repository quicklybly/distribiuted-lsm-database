package ru.vk.itmo.test.reference.dao;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import ru.vk.itmo.dao.BaseEntry;
import ru.vk.itmo.dao.Config;
import ru.vk.itmo.dao.Entry;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static java.lang.Thread.sleep;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

@Timeout(value = 1, unit = TimeUnit.MINUTES)
class ReferenceDaoAutoCompactionTest {
    private static final long NO_AUTO_FLUSH = Long.MAX_VALUE;
    private static final int NO_AUTO_COMPACTION = Integer.MAX_VALUE;
    private static final long AWAIT_SECONDS = 10;
    private static final Path MAPS = Path.of("/proc/self/maps");

    @TempDir
    Path dir;

    @Test
    void flushReachingThresholdCompactsInBackground() throws Exception {
        final Config config = new Config(dir, NO_AUTO_FLUSH);
        try (ReferenceDao dao = new ReferenceDao(config, 3)) {
            dao.upsert(entry("a", "a1"));
            dao.upsert(entry("b", "b1"));
            flushAndAwait(dao, 1);

            dao.upsert(entry("a", "a2"));
            dao.upsert(entry("c", "c2"));
            flushAndAwait(dao, 2);

            dao.upsert(entry("b", null));
            dao.upsert(entry("d", "d3"));
            // reach threshold
            dao.flush();
            await(() -> dataFiles().equals(List.of("1.data")), this::files);

            assertEquals("a2", value(dao, "a"));
            assertNull(value(dao, "b"));
            assertEquals("c2", value(dao, "c"));
            assertEquals("d3", value(dao, "d"));
        }

        try (ReferenceDao dao = new ReferenceDao(config, 3)) {
            assertEquals("a2", value(dao, "a"));
            assertNull(value(dao, "b"));
            assertEquals("c2", value(dao, "c"));
            assertEquals("d3", value(dao, "d"));
        }
    }

    @Test
    void doesNotCompactBelowThreshold() throws Exception {
        final Config config = new Config(dir, NO_AUTO_FLUSH);

        writeTable(config, 3, "key1", "value1");
        writeTable(config, 3, "key2", "value2");

        assertEquals(List.of("1.data", "2.data"), dataFiles());
    }

    @Test
    void compactsWithoutExplicitThreshold() throws Exception {
        final Config config = new Config(dir, NO_AUTO_FLUSH);

        for (int table = 1; table <= ReferenceDao.DEFAULT_COMPACTION_THRESHOLD; table++) {
            try (ReferenceDao dao = new ReferenceDao(config)) {
                dao.upsert(entry("key" + table, "value" + table));
            }
        }

        assertEquals(List.of("1.data"), dataFiles());
    }

    @Test
    void openCompactsPiledUpSSTables() throws Exception {
        final Config config = new Config(dir, NO_AUTO_FLUSH);
        writeTable(config, NO_AUTO_COMPACTION, "key1", "value1");
        writeTable(config, NO_AUTO_COMPACTION, "key2", "value2");
        writeTable(config, NO_AUTO_COMPACTION, "key3", "value3");
        assertEquals(List.of("1.data", "2.data", "3.data"), dataFiles());

        // close() waits for the compaction initiated on open
        new ReferenceDao(config, 3).close();

        assertEquals(List.of("1.data"), dataFiles());
        try (ReferenceDao dao = new ReferenceDao(config, 3)) {
            assertEquals("value1", value(dao, "key1"));
            assertEquals("value2", value(dao, "key2"));
            assertEquals("value3", value(dao, "key3"));
        }
    }

    @Test
    void flushDuringCompactionDoesNotCompactBelowThreshold() throws Exception {
        final Config config = new Config(dir, NO_AUTO_FLUSH);
        // Compaction of these SSTables takes much longer than a flush of a single entry
        for (int table = 1; table <= 3; table++) {
            try (ReferenceDao dao = new ReferenceDao(config, NO_AUTO_COMPACTION)) {
                for (int i = 0; i < 200_000; i++) {
                    dao.upsert(entry("key" + i, "value" + table));
                }
            }
        }

        try (ReferenceDao dao = new ReferenceDao(config, 3)) {
            // Compaction initiated on open is writing its output.
            // If it is already over, the flush is just not concurrent, the outcome is the same
            await(
                    () -> Files.exists(dir.resolve("0.data.tmp")) || dataFiles().equals(List.of("1.data")),
                    this::files);

            dao.upsert(entry("late", "value"));
            flushAndAwait(dao, 4);
        }

        assertEquals(List.of("1.data", "4.data"), dataFiles());
    }

    @Test
    void compactsAfterEverythingWasRemoved() throws Exception {
        final Config config = new Config(dir, NO_AUTO_FLUSH);
        try (ReferenceDao dao = new ReferenceDao(config, 3)) {
            dao.upsert(entry("a", "a1"));
            flushAndAwait(dao, 1);
            dao.upsert(entry("b", "b1"));
            flushAndAwait(dao, 2);
            dao.upsert(entry("a", null));
            dao.upsert(entry("b", null));
            dao.flush();
            await(() -> dataFiles().equals(List.of("1.data")), this::files);
            assertEquals(0, Files.size(dir.resolve("1.data")));

            dao.upsert(entry("c", "c1"));
            flushAndAwait(dao, 4);
            dao.upsert(entry("d", "d1"));
            dao.flush();
            await(() -> dataFiles().equals(List.of("1.data")) && sizeOf("1.data") > 0, this::files);

            assertNull(value(dao, "a"));
            assertNull(value(dao, "b"));
            assertEquals("c1", value(dao, "c"));
            assertEquals("d1", value(dao, "d"));
        }
    }

    @Test
    void explicitCompactionIgnoresThreshold() throws Exception {
        final Config config = new Config(dir, NO_AUTO_FLUSH);
        writeTable(config, 3, "key1", "value1");
        writeTable(config, 3, "key2", "value2");

        try (ReferenceDao dao = new ReferenceDao(config, 3)) {
            dao.compact();
        }

        assertEquals(List.of("1.data"), dataFiles());
    }

    @Test
    void flushSequenceIsNotReusedAfterCompaction() throws Exception {
        final Config config = new Config(dir, NO_AUTO_FLUSH);
        try (ReferenceDao dao = new ReferenceDao(config, 3)) {
            dao.upsert(entry("key1", "value1"));
            flushAndAwait(dao, 1);
            dao.upsert(entry("key2", "value2"));
            flushAndAwait(dao, 2);
            dao.upsert(entry("key3", "value3"));
            dao.flush();
            await(() -> dataFiles().equals(List.of("1.data")), this::files);

            dao.upsert(entry("key4", "value4"));
            dao.flush();
            await(() -> dataFiles().size() == 2, this::files);

            // Compaction owns the files of sequences 1-3 until it finishes: a flush must not write there
            assertEquals(List.of("1.data", "4.data"), dataFiles());
        }
    }

    @Test
    void replacedSSTablesAreUnmapped() throws Exception {
        assumeTrue(Files.isReadable(MAPS), "Mappings of the process are visible only on Linux");

        final Config config = new Config(dir, NO_AUTO_FLUSH);
        try (ReferenceDao dao = new ReferenceDao(config, 3)) {
            dao.upsert(entry("key1", "value1"));
            flushAndAwait(dao, 1);
            dao.upsert(entry("key2", "value2"));
            flushAndAwait(dao, 2);
            dao.upsert(entry("key3", "value3"));
            dao.flush();
            await(() -> dataFiles().equals(List.of("1.data")), this::files);

            // Deleted file keeps its disk space while it is mapped
            await(
                    () -> {
                        System.gc();
                        return mappedFiles().stream().noneMatch(file -> file.endsWith("(deleted)"));
                    },
                    this::mappedFiles);

            // Compacted SSTable is still in use
            assertEquals(List.of("1.data", "1.index"), mappedFiles());
            assertEquals("value1", value(dao, "key1"));
        }
    }

    private List<String> mappedFiles() {
        try (Stream<String> mappings = Files.lines(MAPS)) {
            final String prefix = dir.toRealPath() + "/";
            return mappings
                    .filter(mapping -> mapping.contains(prefix))
                    .map(mapping -> mapping.substring(mapping.indexOf(prefix) + prefix.length()))
                    .distinct()
                    .sorted()
                    .toList();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static void writeTable(
            final Config config,
            final int compactionThreshold,
            final String key,
            final String value) throws IOException {
        try (ReferenceDao dao = new ReferenceDao(config, compactionThreshold)) {
            dao.upsert(entry(key, value));
        }
    }

    private static MemorySegment segment(final String value) {
        return MemorySegment.ofArray(value.getBytes(StandardCharsets.UTF_8));
    }

    private static Entry<MemorySegment> entry(final String key, final String value) {
        return new BaseEntry<>(segment(key), value == null ? null : segment(value));
    }

    private static String value(final ReferenceDao dao, final String key) {
        final Entry<MemorySegment> entry = dao.get(segment(key));
        return entry == null
                ? null
                : new String(entry.value().toArray(ValueLayout.JAVA_BYTE), StandardCharsets.UTF_8);
    }

    private void flushAndAwait(final ReferenceDao dao, final int sequence) throws Exception {
        dao.flush();
        await(() -> Files.exists(dir.resolve(sequence + ".data")), this::files);
    }

    private long sizeOf(final String file) {
        try {
            return Files.size(dir.resolve(file));
        } catch (IOException e) {
            return -1;
        }
    }

    private List<String> dataFiles() {
        return files().stream()
                .filter(name -> name.endsWith(".data"))
                .toList();
    }

    private List<String> files() {
        try (Stream<Path> files = Files.list(dir)) {
            return files
                    .map(file -> file.getFileName().toString())
                    .sorted()
                    .toList();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static void await(
            final BooleanSupplier condition,
            final Supplier<List<String>> state) throws InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(AWAIT_SECONDS);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                fail("Condition is not met in " + AWAIT_SECONDS + " seconds: " + state.get());
            }
            sleep(10);
        }
    }
}
