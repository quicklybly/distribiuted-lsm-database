package ru.vk.itmo.test.solution.client;

import one.nio.http.HttpClient;
import one.nio.http.HttpException;
import one.nio.http.Request;
import one.nio.http.Response;
import one.nio.net.ConnectionString;
import one.nio.pool.PoolException;

import java.io.IOException;
import java.net.SocketTimeoutException;
import java.util.concurrent.RejectedExecutionException;

import static one.nio.http.Response.EMPTY;

public final class OneNioNodeClient implements NodeClient {

    private final HttpClient client;

    public OneNioNodeClient(String url, int poolSize, int timeoutMillis) {
        this.client = new HttpClient(new ConnectionString(
                url + "?timeout=" + timeoutMillis + "&clientMaxPoolSize=" + poolSize + "&bufferSize=1024"
        ));
    }

    @Override
    public Response invoke(Request request, String... headers) throws IOException, InterruptedException {
        final Request proxy = client.createRequest(request.getMethod(), request.getURI(), headers);
        final byte[] body = request.getBody();
        if (body != null) {
            proxy.addHeader("Content-Length: " + body.length);
            proxy.setBody(body);
        }

        try {
            final Response response = client.invoke(proxy);
            final byte[] responseBody = response.getBody();
            return new Response(response.getHeaders()[0], responseBody == null ? EMPTY : responseBody);
        } catch (PoolException e) {
            if (e.getCause() == null) {
                throw new RejectedExecutionException(e);
            }
            if (e.getCause() instanceof SocketTimeoutException) {
                final SocketTimeoutException timeout = new SocketTimeoutException(e.getMessage());
                timeout.initCause(e);
                throw timeout;
            }
            throw new IOException(e);
        } catch (HttpException e) {
            throw new IOException(e);
        }
    }

    @Override
    public void close() {
        client.close();
    }
}
