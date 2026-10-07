package ru.vk.itmo.test.solution;

import one.nio.http.*;
import one.nio.server.AcceptorConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.vk.itmo.ServiceConfig;
import ru.vk.itmo.dao.BaseEntry;
import ru.vk.itmo.dao.Dao;
import ru.vk.itmo.dao.Entry;

import java.io.IOException;
import java.lang.foreign.MemorySegment;

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.nio.charset.StandardCharsets.UTF_8;
import static one.nio.http.Request.*;
import static one.nio.http.Response.*;

public class HttpServerImpl extends HttpServer {

    private static final Logger log = LoggerFactory.getLogger(HttpServerImpl.class);

    private final Dao<MemorySegment, Entry<MemorySegment>> dao;

    public HttpServerImpl(ServiceConfig config, Dao<MemorySegment, Entry<MemorySegment>> dao) throws IOException {
        super(httpServerConfig(config));
        this.dao = dao;
    }

    private static HttpServerConfig httpServerConfig(ServiceConfig config) {
        final var acceptor = new AcceptorConfig();
        acceptor.port = config.selfPort();
        acceptor.reusePort = true;

        final var httpConfig = new HttpServerConfig();
        httpConfig.acceptors = new AcceptorConfig[]{acceptor};
        httpConfig.closeSessions = true;

        return httpConfig;
    }

    @Path("/v0/entity")
    @RequestMethod(METHOD_GET)
    public Response get(final @Param(value = "id", required = true) String id) {
        if (id.isBlank()) {
            return new Response(BAD_REQUEST, EMPTY);
        }
        try {
            final var entry = dao.get(toMs(id));

            if (entry == null) {
                return new Response(NOT_FOUND, EMPTY);
            }

            return Response.ok(entry.value().toArray(JAVA_BYTE));
        } catch (Exception e) {
            log.error("Get failed by key: {}", id, e);
            return new Response(INTERNAL_ERROR, EMPTY);
        }
    }

    @Path("/v0/entity")
    @RequestMethod(METHOD_PUT)
    public Response put(final @Param(value = "id", required = true) String id, Request request) {
        final var body = request.getBody();
        if (id.isBlank() || body == null) {
            return new Response(BAD_REQUEST, EMPTY);
        }

        return upsert(new BaseEntry<>(toMs(id), toMs(body)), CREATED);
    }

    @Path("/v0/entity")
    @RequestMethod(METHOD_DELETE)
    public Response delete(@Param(value = "id", required = true) String id) {
        if (id.isBlank()) {
            return new Response(BAD_REQUEST, EMPTY);
        }

        return upsert(new BaseEntry<>(toMs(id), null), ACCEPTED);
    }

    @Override
    public void handleDefault(Request request, HttpSession session) throws IOException {
        String status = "/v0/entity".equals(request.getPath()) ? METHOD_NOT_ALLOWED : BAD_REQUEST;
        session.sendResponse(new Response(status, Response.EMPTY));
    }

    private Response upsert(Entry<MemorySegment> entry, String successStatus) {
        try {
            dao.upsert(entry);
            return new Response(successStatus, EMPTY);
        } catch (IllegalStateException e) {
            log.warn("Upsert rejected: {}", e.getMessage());
            return new Response(SERVICE_UNAVAILABLE, EMPTY);
        } catch (Exception e) {
            log.error("Upsert failed", e);
            return new Response(INTERNAL_ERROR, EMPTY);
        }
    }

    private static MemorySegment toMs(String s) {
        return toMs(s.getBytes(UTF_8));
    }

    private static MemorySegment toMs(byte[] bytes) {
        return MemorySegment.ofArray(bytes);
    }
}
