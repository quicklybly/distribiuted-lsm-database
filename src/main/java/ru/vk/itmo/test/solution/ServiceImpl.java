package ru.vk.itmo.test.solution;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.vk.itmo.Service;
import ru.vk.itmo.ServiceConfig;
import ru.vk.itmo.dao.Config;
import ru.vk.itmo.dao.Dao;
import ru.vk.itmo.dao.Entry;
import ru.vk.itmo.test.reference.dao.ReferenceDao;

import java.io.IOException;
import java.lang.foreign.MemorySegment;
import java.util.concurrent.CompletableFuture;

import static java.lang.System.nanoTime;

public class ServiceImpl implements Service {

    private static final Logger log = LoggerFactory.getLogger(ServiceImpl.class);

    private static final long DEFAULT_FLUSH_THRESHOLD_MB = 16;
    private static final long FLUSH_THRESHOLD_BYTES = flushThresholdBytes();

    private final ServiceConfig config;
    private Dao<MemorySegment, Entry<MemorySegment>> dao;
    private HttpServerImpl server;

    public ServiceImpl(ServiceConfig config) {
        this.config = config;
    }

    private static long flushThresholdBytes() {
        final String mb = System.getenv("FLUSH_THRESHOLD_MB");
        final long thresholdMb = mb == null || mb.isBlank() ? DEFAULT_FLUSH_THRESHOLD_MB : Long.parseLong(mb.trim());
        return thresholdMb << 20;
    }

    @Override
    public CompletableFuture<Void> start() throws IOException {
        final var daoConfig = new Config(config.workingDir(), FLUSH_THRESHOLD_BYTES);
        dao = new ReferenceDao(daoConfig);
        server = new HttpServerImpl(config, dao);
        server.start();
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletableFuture<Void> stop() throws IOException {
        if (server == null) {
            return CompletableFuture.completedFuture(null);
        }
        server.stop();
        server = null;

        final long startNanos = nanoTime();
        log.info("Compacting on shutdown");
        dao.compact();
        dao.close();
        dao = null;
        log.info("DAO closed in {} ms", (nanoTime() - startNanos) / 1_000_000);

        return CompletableFuture.completedFuture(null);
    }
}
