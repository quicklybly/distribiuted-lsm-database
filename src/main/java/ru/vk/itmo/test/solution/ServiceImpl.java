package ru.vk.itmo.test.solution;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.vk.itmo.Service;
import ru.vk.itmo.ServiceConfig;
import ru.vk.itmo.dao.Config;
import ru.vk.itmo.dao.Dao;
import ru.vk.itmo.dao.Entry;
import ru.vk.itmo.test.reference.dao.ReferenceDao;
import ru.vk.itmo.test.solution.breaker.CircuitBreaker;
import ru.vk.itmo.test.solution.breaker.CircuitBreakerSettings;
import ru.vk.itmo.test.solution.breaker.WindowedCircuitBreaker;
import ru.vk.itmo.test.solution.client.NodeClient;
import ru.vk.itmo.test.solution.client.NodeClientType;
import ru.vk.itmo.test.solution.hints.HintDispatcher;
import ru.vk.itmo.test.solution.hints.HintSender;
import ru.vk.itmo.test.solution.hints.HintStore;
import ru.vk.itmo.test.solution.liveness.FailureDetector;
import ru.vk.itmo.test.solution.liveness.Heartbeat;
import ru.vk.itmo.test.solution.liveness.Liveness;
import ru.vk.itmo.test.solution.replication.VersionedValueReconciler;
import ru.vk.itmo.test.solution.sharding.ConsistentHashing;
import ru.vk.itmo.test.solution.sharding.Murmur3HashFunction;
import ru.vk.itmo.test.solution.sharding.ShardingStrategy;

import java.io.IOException;
import java.lang.foreign.MemorySegment;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.UnaryOperator;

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

    private static final boolean HINTS_ENABLED = booleanEnv("HINTS_ENABLED", true);
    private static final HintDispatcher.Settings HINTS = new HintDispatcher.Settings(
        intEnv("HINT_INTERVAL_MS", 500),
        intEnv("HINT_BATCH", 64),
        intEnv("HINT_BATCH_PAUSE_MS", 0),
        longEnv("HINT_TTL_MS", 3 * 60 * 60 * 1000L),
        STOP_TIMEOUT_MS
    );
    private static final long HINTS_FLUSH_THRESHOLD_BYTES = longEnv("HINTS_FLUSH_THRESHOLD_MB", 4) << 20;
    private static final int HINTS_COMPACTION_THRESHOLD =
        intEnv("HINTS_COMPACTION_THRESHOLD", ReferenceDao.DEFAULT_COMPACTION_THRESHOLD);
    static final String HINTS_DIR = "hints";

    // HEARTBEAT_INTERVAL_MS=0 disables the failure detector: every peer is always alive
    private static final FailureDetector.Settings LIVENESS = new FailureDetector.Settings(
        intEnv("HEARTBEAT_INTERVAL_MS", 200),
        intEnv("FAILURE_DETECTION_MS", 1000)
    );
    private static final int HEARTBEAT_QUEUE_CAPACITY = 16;

    private final ServiceConfig config;
    private final ShardingStrategy sharding;
    private final UnaryOperator<NodeClient> clientDecorator;
    private Optional<Heartbeat> heartbeat = Optional.empty();
    private Optional<FailureDetector> detector = Optional.empty();
    private Dao<MemorySegment, Entry<MemorySegment>> dao;
    private Optional<HintStore> hints = Optional.empty();
    private Optional<HintDispatcher> dispatcher = Optional.empty();
    private Optional<ExecutorService> hintSendPool = Optional.empty();
    private HttpServerImpl server;
    private RequestExecutor workers;
    private RequestExecutor coordinators;
    private ClusterRouter router;
    private ReplicaCoordinator coordinator;
    private CompletableFuture<Void> stopping = CompletableFuture.completedFuture(null);

    public ServiceImpl(ServiceConfig config) {
        this(config, UnaryOperator.identity());
    }

    ServiceImpl(ServiceConfig config, UnaryOperator<NodeClient> clientDecorator) {
        if (!config.clusterUrls().contains(config.selfUrl())) {
            throw new IllegalArgumentException(
                "Self url " + config.selfUrl() + " is not in cluster urls " + config.clusterUrls()
            );
        }
        this.config = config;
        this.clientDecorator = clientDecorator;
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

    private static long longEnv(String name, long defaultValue) {
        final String value = System.getenv(name);
        return value == null || value.isBlank() ? defaultValue : Long.parseLong(value.trim());
    }

    private static boolean booleanEnv(String name, boolean defaultValue) {
        final String value = System.getenv(name);
        return (value == null || value.isBlank()) ? defaultValue : Boolean.parseBoolean(value.trim());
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
        try {
            open();
        } catch (IOException | RuntimeException e) {
            try {
                stopAll(takeSteps());
            } catch (CompletionException cleanup) {
                e.addSuppressed(cleanup);
            }
            throw e;
        }
        heartbeat.ifPresent(Heartbeat::start);
        dispatcher.ifPresent(HintDispatcher::start);
        return CompletableFuture.completedFuture(null);
    }

    private void open() throws IOException {
        final long generation = System.currentTimeMillis();
        final var daoConfig = new Config(config.workingDir(), FLUSH_THRESHOLD_BYTES);
        dao = new ReferenceDao(
            daoConfig, ReferenceDao.DEFAULT_COMPACTION_THRESHOLD, VersionedValueReconciler.INSTANCE
        );
        workers = createExecutor("worker", WORKERS);
        coordinators = createExecutor("coordinator", COORDINATORS);
        final List<String> remotes = config.clusterUrls().stream()
            .filter(url -> !url.equals(config.selfUrl()))
            .toList();
        final Optional<FailureDetector> heardBy = openLiveness(remotes, generation);
        detector = heardBy;
        final Liveness liveness = heardBy.<Liveness>map(d -> d).orElse(Liveness.ALWAYS_ALIVE);
        router = new ClusterRouter(
            config.clusterUrls(), config.selfUrl(),
            clientDecorator.apply(
                NODE_CLIENT.create(remotes, CLIENT_THREADS, NODE_CONNECTIONS, NODE_QUEUE_CAPACITY, PROXY_TIMEOUT_MS)
            ),
            url -> BREAKER_ENABLED
                ? new WindowedCircuitBreaker(url, BREAKER, System::nanoTime)
                : CircuitBreaker.DISABLED
        );
        log.info("Selectors: {}, workers: {}, coordinators: {}, queue: {} x {}, queue timeout: {} ms, "
                + "vnodes: {}, node client: {}, client threads: {}, node connections: {}, node queue: {}, "
                + "proxy timeout: {} ms, breaker: {}, range chunk: {} bytes, liveness: {}, hints: {}",
            SELECTORS == 0 ? "default" : SELECTORS, WORKERS, COORDINATORS, QUEUE_TYPE, QUEUE_CAPACITY,
            QUEUE_TIMEOUT_MS, VNODES, NODE_CLIENT, CLIENT_THREADS, NODE_CONNECTIONS, NODE_QUEUE_CAPACITY,
            PROXY_TIMEOUT_MS, BREAKER_ENABLED ? BREAKER : "disabled", RANGE_CHUNK_BYTES,
            LIVENESS.enabled() ? LIVENESS : "disabled",
            HINTS_ENABLED
                ? HINTS + ", flush " + HINTS_FLUSH_THRESHOLD_BYTES + " bytes, compaction " + HINTS_COMPACTION_THRESHOLD
                : "disabled");
        if (HINTS_ENABLED) {
            openHints(remotes, liveness);
        }
        final LocalReplica local = new LocalReplica(dao);
        coordinator =
            new ReplicaCoordinator(sharding, config.selfUrl(), router, local, workers, hints, liveness);
        server = new HttpServerImpl(
            config, coordinator, local, workers, coordinators, SELECTORS, RANGE_CHUNK_BYTES, generation,
            (node, nodeGeneration) -> heardBy.ifPresent(d -> d.heard(node, nodeGeneration))
        );
        server.start();
    }

    private Optional<FailureDetector> openLiveness(List<String> remotes, long generation) {
        if (!LIVENESS.enabled()) {
            return Optional.empty();
        }
        final FailureDetector failureDetector =
            new FailureDetector(config.selfUrl(), remotes, LIVENESS.failureDetectionMs(), System::nanoTime);
        final int interval = Math.toIntExact(LIVENESS.heartbeatIntervalMs());
        // A dedicated client: pings never wait behind data requests and never count toward the breaker
        final NodeClient client =
            clientDecorator.apply(NODE_CLIENT.create(remotes, 1, 1, HEARTBEAT_QUEUE_CAPACITY, interval));
        heartbeat = Optional.of(new Heartbeat(failureDetector, client, config.selfUrl(), generation, remotes, interval));
        return Optional.of(failureDetector);
    }

    private void openHints(List<String> remotes, Liveness liveness) throws IOException {
        final Path dir = Files.createDirectories(config.workingDir().resolve(HINTS_DIR));
        final HintStore store = new HintStore(
            new ReferenceDao(new Config(dir, HINTS_FLUSH_THRESHOLD_BYTES), HINTS_COMPACTION_THRESHOLD),
            remotes
        );
        hints = Optional.of(store);
        final ClusterRouter hintRouter = router;
        final HintSender direct = (node, id, body) ->
            hintRouter.forward(node, "PUT", LocalReplica.PATH + HintSender.query(id), Optional.of(body));
        final HintSender sender;
        if (NODE_CLIENT == NodeClientType.ONENIO) {
            final ExecutorService pool = Executors.newFixedThreadPool(
                HINTS.batch(), Thread.ofPlatform().name("hint-sender-", 0).daemon(true).factory()
            );
            hintSendPool = Optional.of(pool);
            sender = HintSender.offloaded(direct, pool);
        } else {
            sender = direct;
        }
        dispatcher = Optional.of(
            new HintDispatcher(store, sender, remotes, liveness, HINTS, System::currentTimeMillis)
        );
    }

    // for testing
    boolean isAlive(String node) {
        return detector.map(d -> d.isAlive(node)).orElse(true);
    }

    @Override
    public CompletableFuture<Void> stop() {
        if (server == null) {
            return stopping;
        }
        final List<AutoCloseable> steps = takeSteps();
        stopping = CompletableFuture.runAsync(() -> stopAll(steps));
        return stopping;
    }

    private List<AutoCloseable> takeSteps() {
        final List<AutoCloseable> steps = new ArrayList<>();
        heartbeat.ifPresent(steps::add);
        dispatcher.ifPresent(steps::add);
        hintSendPool.ifPresent(pool -> steps.add(stopExecutor(pool)));
        steps.add(stopPool(coordinators));
        steps.add(stopPool(workers));
        if (server != null) {
            steps.add(server::stop);
        }
        if (coordinator != null) {
            final ReplicaCoordinator forwards = coordinator;
            steps.add(() -> forwards.awaitWriteForwards(STOP_TIMEOUT_MS));
        }
        if (router != null) {
            steps.add(router);
        }
        if (dao != null) {
            steps.add(closeDao(dao));
        }
        hints.ifPresent(steps::add);
        server = null;
        workers = null;
        coordinators = null;
        router = null;
        coordinator = null;
        dao = null;
        hints = Optional.empty();
        heartbeat = Optional.empty();
        detector = Optional.empty();
        dispatcher = Optional.empty();
        hintSendPool = Optional.empty();
        return steps;
    }

    static AutoCloseable stopExecutor(ExecutorService pool) {
        return () -> {
            pool.shutdownNow();
            if (!pool.awaitTermination(STOP_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
                log.warn("Executor did not stop in {} ms", STOP_TIMEOUT_MS);
            }
        };
    }

    static void stopAll(List<AutoCloseable> steps) {
        CompletionException failure = null;
        for (final AutoCloseable step : steps) {
            try {
                step.close();
            } catch (Exception e) {
                if (failure == null) {
                    failure = new CompletionException(e);
                } else {
                    failure.addSuppressed(e);
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    static AutoCloseable stopPool(RequestExecutor pool) {
        return () -> {
            if (pool != null) {
                pool.stop();
            }
        };
    }

    static AutoCloseable closeDao(Dao<MemorySegment, Entry<MemorySegment>> dao) {
        return () -> {
            final long startNanos = nanoTime();
            dao.close();
            log.info("DAO closed in {} ms", (nanoTime() - startNanos) / 1_000_000);
        };
    }
}
