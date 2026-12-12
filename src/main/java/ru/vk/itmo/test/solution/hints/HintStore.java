package ru.vk.itmo.test.solution.hints;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.vk.itmo.dao.BaseEntry;
import ru.vk.itmo.dao.Dao;
import ru.vk.itmo.dao.Entry;
import ru.vk.itmo.test.solution.replication.VersionedValue;

import java.io.Closeable;
import java.io.IOException;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public final class HintStore implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(HintStore.class);

    private final Dao<MemorySegment, Entry<MemorySegment>> dao;
    private final Map<String, AtomicBoolean> pending = new ConcurrentHashMap<>();
    private final LongAdder stored = new LongAdder();
    private final LongAdder delivered = new LongAdder();
    private final LongAdder expired = new LongAdder();
    private final LongAdder dropped = new LongAdder();
    private final ReadWriteLock lifecycle = new ReentrantReadWriteLock();
    private boolean closed;

    public HintStore(Dao<MemorySegment, Entry<MemorySegment>> dao, Collection<String> targets) {
        this.dao = dao;
        for (final String target : targets) {
            pending.put(target, new AtomicBoolean(true));
        }
    }

    public void store(String target, String id, byte[] value) {
        final MemorySegment key = new HintKey(target, id, VersionedValue.timestamp(value)).encode();
        lifecycle.readLock().lock();
        try {
            if (closed) {
                dropped.increment();
                log.debug("Hint for {} dropped, the store is closed", target);
                return;
            }
            dao.upsert(new BaseEntry<>(key, MemorySegment.ofArray(value)));
        } catch (IllegalStateException e) {
            dropped.increment();
            final long total = dropped.sum();
            if (Long.bitCount(total) == 1) {
                log.warn("Hint for {} dropped, {} dropped in total", target, total, e);
            }
            return;
        } finally {
            lifecycle.readLock().unlock();
        }
        stored.increment();
        flag(target).set(true);
    }

    public List<Hint> pending(String target, Optional<MemorySegment> afterKey, int limit) {
        lifecycle.readLock().lock();
        try {
            return closed ? List.of() : read(target, afterKey, limit);
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    private List<Hint> read(String target, Optional<MemorySegment> afterKey, int limit) {
        final MemorySegment from = afterKey.map(HintKey::successor).orElseGet(() -> HintKey.prefix(target));
        final Iterator<Entry<MemorySegment>> entries = dao.get(from, HintKey.prefixEnd(target));
        final List<Hint> result = new ArrayList<>(Math.min(limit, 64));
        while (result.size() < limit && entries.hasNext()) {
            final Entry<MemorySegment> entry = entries.next();
            final MemorySegment key = MemorySegment.ofArray(entry.key().toArray(ValueLayout.JAVA_BYTE));
            result.add(new Hint(key, HintKey.decode(key), entry.value().toArray(ValueLayout.JAVA_BYTE)));
        }
        return result;
    }

    public void delivered(Hint hint) {
        if (remove(hint)) {
            delivered.increment();
        }
    }

    public void expired(Hint hint) {
        if (remove(hint)) {
            expired.increment();
        }
    }

    private boolean remove(Hint hint) {
        lifecycle.readLock().lock();
        try {
            if (closed) {
                log.debug("Hint {} is not removed, the store is closed", hint);
                return false;
            }
            dao.upsert(new BaseEntry<>(hint.key(), null));
            return true;
        } catch (IllegalStateException e) {
            log.debug("Hint {} is not removed, it will be replayed again", hint, e);
            return false;
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    public boolean isPending(String target) {
        return flag(target).get();
    }

    public boolean takePending(String target) {
        return flag(target).getAndSet(false);
    }

    public void markPending(String target) {
        flag(target).set(true);
    }

    private AtomicBoolean flag(String target) {
        return pending.computeIfAbsent(target, url -> new AtomicBoolean(true));
    }

    public long stored() {
        return stored.sum();
    }

    public long delivered() {
        return delivered.sum();
    }

    public long expired() {
        return expired.sum();
    }

    public long dropped() {
        return dropped.sum();
    }

    @Override
    public void close() throws IOException {
        lifecycle.writeLock().lock();
        try {
            if (closed) {
                return;
            }
            closed = true;
        } finally {
            lifecycle.writeLock().unlock();
        }
        dao.close();
        log.info("Hints: stored {}, delivered {}, expired {}, dropped {}",
                stored.sum(), delivered.sum(), expired.sum(), dropped.sum());
    }
}
