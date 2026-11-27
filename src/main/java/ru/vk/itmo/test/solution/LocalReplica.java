package ru.vk.itmo.test.solution;

import one.nio.http.Response;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.vk.itmo.dao.BaseEntry;
import ru.vk.itmo.dao.Dao;
import ru.vk.itmo.dao.Entry;
import ru.vk.itmo.test.solution.replication.VersionedValue;

import javax.annotation.Nullable;
import java.lang.foreign.MemorySegment;
import java.util.Iterator;
import java.util.NoSuchElementException;

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.nio.charset.StandardCharsets.UTF_8;
import static one.nio.http.Response.CREATED;
import static one.nio.http.Response.EMPTY;
import static one.nio.http.Response.INTERNAL_ERROR;
import static one.nio.http.Response.NOT_FOUND;
import static one.nio.http.Response.SERVICE_UNAVAILABLE;

final class LocalReplica {

    static final String PATH = "/v0/internal/entity";

    private static final Logger log = LoggerFactory.getLogger(LocalReplica.class);

    private final Dao<MemorySegment, Entry<MemorySegment>> dao;

    LocalReplica(Dao<MemorySegment, Entry<MemorySegment>> dao) {
        this.dao = dao;
    }

    Response read(String id) {
        try {
            final Entry<MemorySegment> entry = dao.get(key(id));
            if (entry == null) {
                return new Response(NOT_FOUND, EMPTY);
            }
            return Response.ok(entry.value().toArray(JAVA_BYTE));
        } catch (Exception e) {
            log.error("Get failed by key: {}", id, e);
            return new Response(INTERNAL_ERROR, EMPTY);
        }
    }

    Response write(String id, byte[] stored) {
        try {
            dao.upsert(new BaseEntry<>(key(id), MemorySegment.ofArray(stored)));
            return new Response(CREATED, EMPTY);
        } catch (IllegalStateException e) {
            log.warn("Upsert rejected: {}", e.getMessage());
            return new Response(SERVICE_UNAVAILABLE, EMPTY);
        } catch (Exception e) {
            log.error("Upsert failed by key: {}", id, e);
            return new Response(INTERNAL_ERROR, EMPTY);
        }
    }

    Iterator<Entry<MemorySegment>> range(String start, @Nullable String end) {
        return new LiveValues(dao.get(key(start), end == null ? null : key(end)));
    }

    private static MemorySegment key(String id) {
        return MemorySegment.ofArray(id.getBytes(UTF_8));
    }

    private static final class LiveValues implements Iterator<Entry<MemorySegment>> {

        private final Iterator<Entry<MemorySegment>> stored;
        private Entry<MemorySegment> next;

        LiveValues(Iterator<Entry<MemorySegment>> stored) {
            this.stored = stored;
            advance();
        }

        private void advance() {
            next = null;
            while (stored.hasNext()) {
                final Entry<MemorySegment> entry = stored.next();
                final VersionedValue value = VersionedValue.decode(entry.value());
                if (!value.tombstone()) {
                    next = new BaseEntry<>(entry.key(), value.value());
                    return;
                }
            }
        }

        @Override
        public boolean hasNext() {
            return next != null;
        }

        @Override
        public Entry<MemorySegment> next() {
            if (next == null) {
                throw new NoSuchElementException();
            }
            final Entry<MemorySegment> result = next;
            advance();
            return result;
        }
    }
}
