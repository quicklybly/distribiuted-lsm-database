package ru.vk.itmo.test.solution.stream;

import one.nio.http.HttpServer;
import one.nio.http.HttpSession;
import one.nio.http.Request;
import one.nio.http.Response;
import one.nio.net.Socket;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

public class StreamingSession extends HttpSession {

    private static final Logger log = LoggerFactory.getLogger(StreamingSession.class);

    private boolean streamKeepAlive;

    public StreamingSession(Socket socket, HttpServer server) {
        super(socket, server);
    }

    synchronized void startStream(Response headers) throws IOException {
        final Request current = handling;
        if (current == null) {
            throw new IOException("Out of order response");
        }
        server.incRequestsProcessed();
        streamKeepAlive = keepAlive(current);
        headers.addHeader(streamKeepAlive ? "Connection: Keep-Alive" : "Connection: close");
        writeResponse(headers, true);
    }

    @SuppressWarnings("ReferenceEquality")
    synchronized void finishStream() {
        if (!streamKeepAlive) {
            scheduleClose();
        }
        final Request next = pipeline.pollFirst();
        handling = next;
        if (next == null) {
            return;
        }
        if (next == FIN) {
            scheduleClose();
            return;
        }
        try {
            server.handleRequest(next, this);
        } catch (IOException e) {
            log.debug("Cannot handle pipelined request", e);
            close();
        }
    }

    private static boolean keepAlive(Request request) {
        final String connection = request.getHeader("Connection:");
        return request.isHttp11()
                ? !"close".equalsIgnoreCase(connection)
                : "Keep-Alive".equalsIgnoreCase(connection);
    }
}
