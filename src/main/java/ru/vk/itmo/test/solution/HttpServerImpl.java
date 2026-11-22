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
import ru.vk.itmo.test.solution.replication.Quorum;

import javax.annotation.Nullable;
import java.io.IOException;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;

import static one.nio.http.Request.METHOD_DELETE;
import static one.nio.http.Request.METHOD_GET;
import static one.nio.http.Request.METHOD_PUT;
import static one.nio.http.Response.BAD_REQUEST;
import static one.nio.http.Response.EMPTY;
import static one.nio.http.Response.INTERNAL_ERROR;
import static one.nio.http.Response.METHOD_NOT_ALLOWED;
import static one.nio.http.Response.SERVICE_UNAVAILABLE;

public class HttpServerImpl extends HttpServer {

    private static final Logger log = LoggerFactory.getLogger(HttpServerImpl.class);

    private final ReplicaCoordinator coordinator;
    private final LocalReplica local;
    private final RequestExecutor storage;
    private final RequestExecutor coordinators;
    private final int clusterSize;

    public HttpServerImpl(
            ServiceConfig config,
            ReplicaCoordinator coordinator,
            LocalReplica local,
            @Nullable RequestExecutor storage,
            @Nullable RequestExecutor coordinators,
            int selectors
    ) throws IOException {
        super(httpServerConfig(config, selectors));
        this.coordinator = coordinator;
        this.local = local;
        this.storage = storage;
        this.coordinators = coordinators;
        this.clusterSize = config.clusterUrls().size();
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
        final var executor = LocalReplica.PATH.equals(request.getPath()) ? storage : coordinators;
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

    private static void expire(HttpSession session) {
        send(session, new Response(SERVICE_UNAVAILABLE, EMPTY));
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
            send(session, new Response(badRequest ? BAD_REQUEST : INTERNAL_ERROR, EMPTY));
        }
    }

    @Path("/v0/entity")
    @RequestMethod(METHOD_GET)
    public void get(
            @Param(value = "id", required = true) String id,
            @Param("ack") String ack,
            @Param("from") String from,
            Request request,
            HttpSession session
    ) {
        if (id.isBlank()) {
            send(session, badRequest());
            return;
        }
        reply(session, Quorum.parse(ack, from, clusterSize).map(quorum -> coordinator.get(id, quorum, request)));
    }

    @Path("/v0/entity")
    @RequestMethod(METHOD_PUT)
    public void put(
            @Param(value = "id", required = true) String id,
            @Param("ack") String ack,
            @Param("from") String from,
            Request request,
            HttpSession session
    ) {
        final byte[] body = request.getBody();
        if (id.isBlank() || body == null) {
            send(session, badRequest());
            return;
        }
        reply(session, Quorum.parse(ack, from, clusterSize)
                .map(quorum -> coordinator.upsert(id, body, quorum, request)));
    }

    @Path("/v0/entity")
    @RequestMethod(METHOD_DELETE)
    public void delete(
            @Param(value = "id", required = true) String id,
            @Param("ack") String ack,
            @Param("from") String from,
            Request request,
            HttpSession session
    ) {
        if (id.isBlank()) {
            send(session, badRequest());
            return;
        }
        reply(session, Quorum.parse(ack, from, clusterSize).map(quorum -> coordinator.delete(id, quorum, request)));
    }

    @SuppressWarnings("FutureReturnValueIgnored")
    private static void reply(HttpSession session, Optional<CompletableFuture<Response>> result) {
        if (result.isEmpty()) {
            send(session, badRequest());
            return;
        }
        result.get().whenComplete((response, error) -> {
            if (error == null) {
                send(session, response);
            } else {
                log.error("Request coordination failed", error);
                send(session, new Response(INTERNAL_ERROR, EMPTY));
            }
        });
    }

    private static void send(HttpSession session, Response response) {
        try {
            session.sendResponse(response);
        } catch (IOException e) {
            log.debug("Cannot send response", e);
            session.close();
        }
    }

    @Path(LocalReplica.PATH)
    @RequestMethod(METHOD_GET)
    public Response internalGet(@Param(value = "id", required = true) String id) {
        return local.read(id);
    }

    @Path(LocalReplica.PATH)
    @RequestMethod(METHOD_PUT)
    public Response internalPut(@Param(value = "id", required = true) String id, Request request) {
        final byte[] body = request.getBody();
        return body == null ? badRequest() : local.write(id, body);
    }

    @Override
    public void handleDefault(Request request, HttpSession session) throws IOException {
        String status = "/v0/entity".equals(request.getPath()) ? METHOD_NOT_ALLOWED : BAD_REQUEST;
        session.sendResponse(new Response(status, Response.EMPTY));
    }

    private static Response badRequest() {
        return new Response(BAD_REQUEST, EMPTY);
    }
}
