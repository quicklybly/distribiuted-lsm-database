package ru.vk.itmo.test.reference.dao;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.vk.itmo.dao.Config;
import ru.vk.itmo.dao.Dao;
import ru.vk.itmo.dao.Entry;

import java.io.IOException;
import java.lang.foreign.MemorySegment;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Reference implementation of {@link Dao}.
 *
 * @author incubos, quicklybly
 */
public class ReferenceDao implements Dao<MemorySegment, Entry<MemorySegment>> {
    public static final int DEFAULT_COMPACTION_THRESHOLD = 4;

    private static final Logger log = LoggerFactory.getLogger(ReferenceDao.class);

    private final Config config;
    private final int compactionThreshold;

    private final ReadWriteLock lock = new ReentrantReadWriteLock();
    // Guarded by lock
    private volatile TableSet tableSet;
    private final AtomicInteger nextSequence;

    private final ExecutorService flusher =
            Executors.newSingleThreadExecutor(r -> {
                final Thread result = new Thread(r);
                result.setName("flusher");
                return result;
            });
    private final ExecutorService compactor =
            Executors.newSingleThreadExecutor(r -> {
                final Thread result = new Thread(r);
                result.setName("compactor");
                return result;
            });

    private final AtomicBoolean closed = new AtomicBoolean();

    public ReferenceDao(final Config config) throws IOException {
        this(config, DEFAULT_COMPACTION_THRESHOLD);
    }

    public ReferenceDao(
            final Config config,
            final int compactionThreshold) throws IOException {
        this(config, compactionThreshold, EntryReconciler.RECENCY);
    }

    public ReferenceDao(
            final Config config,
            final int compactionThreshold,
            final EntryReconciler reconciler) throws IOException {
        this.config = config;
        this.compactionThreshold = compactionThreshold;

        // First complete promotion of compacted SSTables
        SSTables.promote(
                config.basePath(),
                0,
                1);

        this.tableSet =
                TableSet.from(
                        SSTables.discover(
                                config.basePath()),
                        reconciler);
        this.nextSequence = new AtomicInteger(tableSet.nextSequence());

        if (tableSet.ssTables.size() >= compactionThreshold) {
            initiateCompaction(true);
        }
    }

    @Override
    public Iterator<Entry<MemorySegment>> get(
            final MemorySegment from,
            final MemorySegment to) {
        return new LiveFilteringIterator(
                tableSet.get(
                        from,
                        to));
    }

    @Override
    public Entry<MemorySegment> get(final MemorySegment key) {
        // Without lock, just snapshot of table set
        return tableSet.get(key);
    }

    @Override
    public void upsert(final Entry<MemorySegment> entry) {
        final boolean autoFlush;
        lock.readLock().lock();
        try {
            if (tableSet.memTableSize.get() > config.flushThresholdBytes()
                    && tableSet.flushingTable != null) {
                throw new IllegalStateException("Can't keep up with flushing!");
            }

            // Upsert and update size estimate
            final long size = tableSet.memTableSize.addAndGet(tableSet.upsert(entry));
            autoFlush = size > config.flushThresholdBytes();
        } finally {
            lock.readLock().unlock();
        }

        if (autoFlush) {
            initiateFlush(true);
        }
    }

    private void initiateFlush(final boolean auto) {
        flusher.execute(logged("Flush", () -> {
            final TableSet currentTableSet;
            lock.writeLock().lock();
            try {
                if (this.tableSet.memTable.isEmpty()) {
                    // Nothing to flush
                    return;
                }

                if (auto && this.tableSet.memTableSize.get() < config.flushThresholdBytes()) {
                    // Not enough data to flush
                    return;
                }

                // Switch memTable to flushing
                currentTableSet = this.tableSet.flushing();
                this.tableSet = currentTableSet;
            } finally {
                lock.writeLock().unlock();
            }

            // Write
            final int sequence = nextSequence.getAndIncrement();
            try {
                new SSTableWriter()
                        .write(
                                config.basePath(),
                                sequence,
                                currentTableSet.flushingTable.get(null, null));
            } catch (IOException e) {
                log.error(e.getMessage(), e);
                Runtime.getRuntime().halt(-1);
                return;
            }

            // Open
            final SSTable flushed;
            try {
                flushed = SSTables.open(
                        config.basePath(),
                        sequence);
            } catch (IOException e) {
                log.error(e.getMessage(), e);
                Runtime.getRuntime().halt(-2);
                return;
            }

            // Switch
            final boolean autoCompact;
            lock.writeLock().lock();
            try {
                this.tableSet = this.tableSet.flushed(flushed);
                autoCompact = this.tableSet.ssTables.size() >= compactionThreshold;
            } finally {
                lock.writeLock().unlock();
            }

            if (autoCompact) {
                initiateCompaction(true);
            }
        }));
    }

    private static Runnable logged(final String name, final Runnable task) {
        return () -> {
            try {
                task.run();
            } catch (RuntimeException e) {
                log.error("{} failed", name, e);
            }
        };
    }

    @Override
    public void flush() throws IOException {
        initiateFlush(false);
    }

    @Override
    public void compact() throws IOException {
        initiateCompaction(false);
    }

    private void initiateCompaction(final boolean auto) {
        compactor.execute(logged("Compaction", () -> {
            final TableSet currentTableSet;
            lock.writeLock().lock();
            try {
                currentTableSet = this.tableSet;
                if (currentTableSet.ssTables.size() < 2) {
                    // Nothing to compact
                    return;
                }

                if (auto && currentTableSet.ssTables.size() < compactionThreshold) {
                    // Not enough SSTables to compact
                    return;
                }
            } finally {
                lock.writeLock().unlock();
            }

            final long startNanos = System.nanoTime();

            // Compact to 0
            try {
                new SSTableWriter()
                        .write(
                                config.basePath(),
                                0,
                                new LiveFilteringIterator(
                                        currentTableSet.allSSTableEntries()));
            } catch (IOException e) {
                e.printStackTrace();
                Runtime.getRuntime().halt(-3);
            }

            // Open 0
            final SSTable compacted;
            try {
                compacted =
                        SSTables.open(
                                config.basePath(),
                                0);
            } catch (IOException e) {
                e.printStackTrace();
                Runtime.getRuntime().halt(-4);
                return;
            }

            // Replace old SSTables with compacted one to
            // keep serving requests
            final Set<SSTable> replaced = new HashSet<>(currentTableSet.ssTables);
            lock.writeLock().lock();
            try {
                this.tableSet =
                        this.tableSet.compacted(
                                replaced,
                                compacted);
            } finally {
                lock.writeLock().unlock();
            }

            // Remove compacted SSTables starting from the oldest ones.
            // If we crash, 0 contains all the data, and
            // it will be promoted on reopen.
            for (final SSTable ssTable : currentTableSet.ssTables.reversed()) {
                try {
                    SSTables.remove(
                            config.basePath(),
                            ssTable.sequence);
                } catch (IOException e) {
                    e.printStackTrace();
                    Runtime.getRuntime().halt(-5);
                }
            }

            // Promote zero to one (possibly replacing)
            try {
                SSTables.promote(
                        config.basePath(),
                        0,
                        1);
            } catch (IOException e) {
                e.printStackTrace();
                Runtime.getRuntime().halt(-6);
            }

            // Replace promoted SSTable
            lock.writeLock().lock();
            try {
                this.tableSet =
                        this.tableSet.compacted(
                                Collections.singleton(compacted),
                                compacted.withSequence(1));
            } finally {
                lock.writeLock().unlock();
            }

            log.info(
                    "Compacted {} SSTables in {} ms",
                    currentTableSet.ssTables.size(),
                    (System.nanoTime() - startNanos) / 1_000_000);
        }));
    }

    @Override
    public void close() throws IOException {
        if (closed.getAndSet(true)) {
            // Already closed
            return;
        }

        // Maybe flush
        flush();

        // Stop all the threads
        flusher.close();
        compactor.close();

        // SSTables are unmapped by GC
    }
}
