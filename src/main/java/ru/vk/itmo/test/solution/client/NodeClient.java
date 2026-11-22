package ru.vk.itmo.test.solution.client;

import one.nio.http.Request;
import one.nio.http.Response;

import java.io.Closeable;
import java.io.IOException;

public interface NodeClient extends Closeable {

    Response invoke(Request request, String... headers) throws IOException, InterruptedException;

    @Override
    void close();
}
