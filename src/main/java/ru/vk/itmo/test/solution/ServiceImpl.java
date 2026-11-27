package ru.vk.itmo.test.solution;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.vk.itmo.Service;
import ru.vk.itmo.ServiceConfig;
import ru.vk.itmo.dao.Config;
import ru.vk.itmo.dao.Dao;
import ru.vk.itmo.dao.Entry;
import ru.vk.itmo.test.reference.dao.ReferenceDao;
import ru.vk.itmo.test.solution.breaker.CircuitBreakerSettings;
import ru.vk.itmo.test.solution.breaker.CircuitBreaker;
import ru.vk.itmo.test.solution.breaker.WindowedCircuitBreaker;
import ru.vk.itmo.test.solution.client.NodeClientType;
import ru.vk.itmo.test.solution.sharding.ConsistentHashing;
import ru.vk.itmo.test.solution.sharding.Murmur3HashFunction;
import ru.vk.itmo.test.solution.sharding.ShardingStrategy;

import java.io.IOException;
import java.lang.foreign.MemorySegment;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static java.lang.System.nanoTime;

public class ServiceImpl implements Service {

    private static final Logger log = LoggerFactory.getLogger(ServiceImpl.class);

    private static final long DEFAULT_FLUSH_THRESHOLD_MB = 16;
    private static final long FLUSH_THRESHOLD_BYTES = flushThresholdBytes();

    private static final int WORKERS = intEnv("WORKERS", 2 * Runtime.getRuntime().availableProcessors());
    private static final int COORDINATORS = intEnv("COORDINATORS", Runtime.getRuntime().availableProcessors());
    // 0: one-nio default, a selector per available processor
    private static final int SELECTORS = intEnv("SELECTORS", 0);
    private static final int QUEUE_CAPACITY = intEnv("QUEUE_CAPACITY", 1024);
    private static final QueueType QUEUE_TYPE = enumEnv("QUEUE_TYPE", QueueType.TRANSFER);
    // Max time a request may wait in the queue, 0: no limit
    private static final int QUEUE_TIMEOUT_MS = intEnv("QUEUE_TIMEOUT_MS", 1000);
    private static final long STOP_TIMEOUT_MS = 30_000;

    static final int DEFAULT_VNODES = 256;
    private static final int VNODES = intEnv("VNODES", DEFAULT_VNODES);
    private static final int RANGE_CHUNK_BYTES = intEnv("RANGE_CHUNK_BYTES", 64 * 1024);
    private static final int PROXY_TIMEOUT_MS = intEnv("PROXY_TIMEOUT_MS", 1000);
    private static final NodeClientType NODE_CLIENT = enumEnv("NODE_CLIENT", NodeClientType.JDK);
    private static final int CLIENT_THREADS = intEnv("CLIENT_THREADS", Runtime.getRuntime().availableProcessors());
    private static final int NODE_CONNECTIONS = intEnv("NODE_CONNECTIONS", 32);
    private static final int NODE_QUEUE_CAPACITY = intEnv("NODE_QUEUE_CAPACITY", 1024);
    private static final boolean BREAKER_ENABLED = Boolean.parseBoolean(System.getenv("BREAKER_ENABLED"));
    private static final CircuitBreakerSettings BREAKER = new CircuitBreakerSettings(
        intEnv("BREAKER_WINDOW_MS", 1000),
        intEnv("BREAKER_MIN_CALLS", 20),
        intEnv("BREAKER_FAILURE_PERCENT", 50),
        intEnv("BREAKER_CONSECUTIVE_FAILURES", 20),
        intEnv("BREAKER_BACKOFF_MS", 100),
        intEnv("BREAKER_MAX_BACKOFF_MS", 5000)
    );

    private final ServiceConfig config;
    private final ShardingStrategy sharding;
    private Dao<MemorySegment, Entry<MemorySegment>> dao;
    private HttpServerImpl server;
    private RequestExecutor workers;
    private RequestExecutor coordinators;
    private ClusterRouter router;
    private CompletableFuture<Void> stopping = CompletableFuture.completedFuture(null);

    public ServiceImpl(ServiceConfig config) {
        if (!config.clusterUrls().contains(config.selfUrl())) {
            throw new IllegalArgumentException(
                "Self url " + config.selfUrl() + " is not in cluster urls " + config.clusterUrls()
            );
        }
        this.config = config;
        this.sharding = new ConsistentHashing(config.clusterUrls(), VNODES, new Murmur3HashFunction());
    }

    private static long flushThresholdBytes() {
        final String mb = System.getenv("FLUSH_THRESHOLD_MB");
        final long thresholdMb = mb == null || mb.isBlank() ? DEFAULT_FLUSH_THRESHOLD_MB : Long.parseLong(mb.trim());
        return thresholdMb << 20;
    }

    private static int intEnv(String name, int defaultValue) {
        final String value = System.getenv(name);
        return value == null || value.isBlank() ? defaultValue : Integer.parseInt(value.trim());
    }

    private static <E extends Enum<E>> E enumEnv(String name, E defaultValue) {
        final String value = System.getenv(name);
        return value == null || value.isBlank()
            ? defaultValue
            : Enum.valueOf(defaultValue.getDeclaringClass(), value.trim().toUpperCase(Locale.ROOT));
    }

    private static RequestExecutor createExecutor(String name, int threads) {
        return threads == 0
            ? null
            : new RequestExecutor(name, threads, QUEUE_TYPE, QUEUE_CAPACITY, QUEUE_TIMEOUT_MS, STOP_TIMEOUT_MS);
    }

    @Override
    public CompletableFuture<Void> start() throws IOException {
        final var daoConfig = new Config(config.workingDir(), FLUSH_THRESHOLD_BYTES);
        dao = new ReferenceDao(daoConfig);
        workers = createExecutor("worker", WORKERS);
        coordinators = createExecutor("coordinator", COORDINATORS);
        final List<String> remotes = config.clusterUrls().stream()
            .filter(url -> !url.equals(config.selfUrl()))
            .toList();
        router = new ClusterRouter(
            config.clusterUrls(), config.selfUrl(),
            NODE_CLIENT.create(remotes, CLIENT_THREADS, NODE_CONNECTIONS, NODE_QUEUE_CAPACITY, PROXY_TIMEOUT_MS),
            url -> BREAKER_ENABLED ? new WindowedCircuitBreaker(url, BREAKER, System::nanoTime) : CircuitBreaker.DISABLED
        );
        log.info("Selectors: {}, workers: {}, coordinators: {}, queue: {} x {}, queue timeout: {} ms, "
                + "vnodes: {}, node client: {}, client threads: {}, node connections: {}, node queue: {}, "
                + "proxy timeout: {} ms, breaker: {}, range chunk: {} bytes",
            SELECTORS == 0 ? "default" : SELECTORS, WORKERS, COORDINATORS, QUEUE_TYPE, QUEUE_CAPACITY,
            QUEUE_TIMEOUT_MS, VNODES, NODE_CLIENT, CLIENT_THREADS, NODE_CONNECTIONS, NODE_QUEUE_CAPACITY,
            PROXY_TIMEOUT_MS, BREAKER_ENABLED ? BREAKER : "disabled", RANGE_CHUNK_BYTES);
        final LocalReplica local = new LocalReplica(dao);
        final ReplicaCoordinator coordinator =
            new ReplicaCoordinator(sharding, config.selfUrl(), router, local, workers);
        server = new HttpServerImpl(
            config, coordinator, local, workers, coordinators, SELECTORS, RANGE_CHUNK_BYTES
        );
        server.start();
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletableFuture<Void> stop() {
        if (server == null) {
            return stopping;
        }
        final var stoppedServer = server;
        final var stoppedWorkers = workers;
        final var stoppedCoordinators = coordinators;
        final var stoppedRouter = router;
        final var stoppedDao = dao;
        server = null;
        workers = null;
        coordinators = null;
        router = null;
        dao = null;

        stopping = CompletableFuture.runAsync(
            () -> stopAll(stoppedServer, stoppedWorkers, stoppedCoordinators, stoppedRouter, stoppedDao)
        );
        return stopping;
    }

    static void stopAll(
        HttpServerImpl server,
        RequestExecutor workers,
        RequestExecutor coordinators,
        ClusterRouter router,
        Dao<MemorySegment, Entry<MemorySegment>> dao
    ) {
        // dao should be closed in order not to lose memtable
        try {
            try {
                stopPool(coordinators);
            } finally {
                stopPool(workers);
            }
        } finally {
            try (router) {
                server.stop();
            }
        }
        closeDao(dao);
    }

    private static void stopPool(RequestExecutor pool) {
        if (pool != null) {
            pool.stop();
        }
    }

    private static void closeDao(Dao<MemorySegment, Entry<MemorySegment>> dao) {
        final long startNanos = nanoTime();
        try {
            dao.close();
        } catch (IOException e) {
            throw new CompletionException(e);
        }
        log.info("DAO closed in {} ms", (nanoTime() - startNanos) / 1_000_000);
    }
}
