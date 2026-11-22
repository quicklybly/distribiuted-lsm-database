package ru.vk.itmo.test.solution;

import one.nio.http.Response;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.vk.itmo.dao.BaseEntry;
import ru.vk.itmo.dao.Dao;
import ru.vk.itmo.dao.Entry;

import java.lang.foreign.MemorySegment;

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

    private static MemorySegment key(String id) {
        return MemorySegment.ofArray(id.getBytes(UTF_8));
    }
}
