package ru.vk.itmo.test.solution;

import one.nio.http.HttpException;
import one.nio.http.HttpServer;
import one.nio.http.HttpServerConfig;
import one.nio.http.HttpSession;
import one.nio.http.Param;
import one.nio.http.Path;
import one.nio.http.Request;
import one.nio.http.RequestMethod;
import one.nio.http.Response;
import one.nio.server.AcceptorConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.vk.itmo.ServiceConfig;
import ru.vk.itmo.dao.BaseEntry;
import ru.vk.itmo.dao.Dao;
import ru.vk.itmo.dao.Entry;

import java.io.IOException;
import java.lang.foreign.MemorySegment;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.Supplier;

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.nio.charset.StandardCharsets.UTF_8;
import static one.nio.http.Request.METHOD_DELETE;
import static one.nio.http.Request.METHOD_GET;
import static one.nio.http.Request.METHOD_PUT;
import static one.nio.http.Response.ACCEPTED;
import static one.nio.http.Response.BAD_REQUEST;
import static one.nio.http.Response.CREATED;
import static one.nio.http.Response.EMPTY;
import static one.nio.http.Response.INTERNAL_ERROR;
import static one.nio.http.Response.METHOD_NOT_ALLOWED;
import static one.nio.http.Response.NOT_FOUND;
import static one.nio.http.Response.SERVICE_UNAVAILABLE;

public class HttpServerImpl extends HttpServer {

    private static final Logger log = LoggerFactory.getLogger(HttpServerImpl.class);

    private final Dao<MemorySegment, Entry<MemorySegment>> dao;
    private final RequestExecutor storage;
    private final RequestExecutor coordinators;
    private final ClusterRouter router;

    public HttpServerImpl(
            ServiceConfig config,
            Dao<MemorySegment, Entry<MemorySegment>> dao,
            RequestExecutor storage,
            RequestExecutor coordinators,
            ClusterRouter router,
            int selectors
    ) throws IOException {
        super(httpServerConfig(config, selectors));
        this.dao = dao;
        this.storage = storage;
        this.coordinators = coordinators;
        this.router = router;
    }

    private static HttpServerConfig httpServerConfig(ServiceConfig config, int selectors) {
        final var acceptor = new AcceptorConfig();
        acceptor.port = config.selfPort();
        acceptor.reusePort = true;

        final var httpConfig = new HttpServerConfig();
        httpConfig.acceptors = new AcceptorConfig[]{acceptor};
        httpConfig.selectors = selectors;
        httpConfig.closeSessions = true;

        return httpConfig;
    }

    @Override
    public void handleRequest(Request request, HttpSession session) throws IOException {
        final var executor = ClusterRouter.isProxied(request) ? storage : coordinators;
        if (executor == null) {
            super.handleRequest(request, session);
            return;
        }

        try {
            executor.execute(() -> process(request, session), () -> expire(session));
        } catch (RejectedExecutionException e) {
            session.sendResponse(new Response(SERVICE_UNAVAILABLE, EMPTY));
        }
    }

    private void expire(HttpSession session) {
        try {
            session.sendResponse(new Response(SERVICE_UNAVAILABLE, EMPTY));
        } catch (IOException e) {
            log.debug("Cannot send response", e);
            session.close();
        }
    }

    private void process(Request request, HttpSession session) {
        try {
            super.handleRequest(request, session);
        } catch (IOException e) {
            log.debug("Cannot send response", e);
            session.close();
        } catch (Exception e) {
            final boolean badRequest = e instanceof HttpException;
            if (!badRequest) {
                log.error("Request processing failed: {}", request.getURI(), e);
            }
            try {
                session.sendResponse(new Response(badRequest ? BAD_REQUEST : INTERNAL_ERROR, EMPTY));
            } catch (IOException ioe) {
                log.debug("Cannot send error response", ioe);
                session.close();
            }
        }
    }

    @Path("/v0/entity")
    @RequestMethod(METHOD_GET)
    public Response get(final @Param(value = "id", required = true) String id, Request request) {
        if (id.isBlank()) {
            return new Response(BAD_REQUEST, EMPTY);
        }
        final Optional<String> owner = router.remoteOwner(id, request);
        if (owner.isPresent()) {
            return router.forward(owner.get(), request);
        }
        return local(request, () -> read(id));
    }

    @Path("/v0/entity")
    @RequestMethod(METHOD_PUT)
    public Response put(final @Param(value = "id", required = true) String id, Request request) {
        final var body = request.getBody();
        if (id.isBlank() || body == null) {
            return new Response(BAD_REQUEST, EMPTY);
        }
        final Optional<String> owner = router.remoteOwner(id, request);
        return owner
            .map(s -> router.forward(s, request))
            .orElseGet(() -> local(request, () -> upsert(new BaseEntry<>(toMs(id), toMs(body)), CREATED)));
    }

    @Path("/v0/entity")
    @RequestMethod(METHOD_DELETE)
    public Response delete(@Param(value = "id", required = true) String id, Request request) {
        if (id.isBlank()) {
            return new Response(BAD_REQUEST, EMPTY);
        }
        final Optional<String> owner = router.remoteOwner(id, request);
        return owner
            .map(s -> router.forward(s, request))
            .orElseGet(() -> local(request, () -> upsert(new BaseEntry<>(toMs(id), null), ACCEPTED)));
    }

    @Override
    public void handleDefault(Request request, HttpSession session) throws IOException {
        String status = "/v0/entity".equals(request.getPath()) ? METHOD_NOT_ALLOWED : BAD_REQUEST;
        session.sendResponse(new Response(status, Response.EMPTY));
    }

    private Response local(Request request, Supplier<Response> operation) {
        if (storage == null || ClusterRouter.isProxied(request)) {
            return operation.get();
        }
        final FutureTask<Response> task = new FutureTask<>(operation::get);
        try {
            storage.execute(task, () -> task.cancel(false));
            return task.get();
        } catch (RejectedExecutionException | CancellationException e) {
            return new Response(SERVICE_UNAVAILABLE, EMPTY);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new Response(SERVICE_UNAVAILABLE, EMPTY);
        } catch (ExecutionException e) {
            log.error("Local operation failed: {}", request.getURI(), e);
            return new Response(INTERNAL_ERROR, EMPTY);
        }
    }

    private Response read(String id) {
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
