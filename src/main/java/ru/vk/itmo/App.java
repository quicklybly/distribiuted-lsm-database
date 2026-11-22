package ru.vk.itmo;

import ch.qos.logback.classic.LoggerContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.vk.itmo.test.solution.ServiceFactoryImpl;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

public class App {

    private static final Logger log = LoggerFactory.getLogger(App.class);

    static void main() throws IOException, ExecutionException, InterruptedException {
        final var service = new ServiceFactoryImpl().create(createConfig(System.getenv()));
        log.info("Starting service");
        service.start().get();
        log.info("Service started");

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                service.stop().get();
            } catch (Exception e) {
                log.error("Failed to stop service", e);
            } finally {
                // flush the async appender
                if (LoggerFactory.getILoggerFactory() instanceof LoggerContext context) {
                    context.stop();
                }
            }
        }, "shutdown hook"));
    }

    static ServiceConfig createConfig(Map<String, String> env) throws IOException {
        final int port = Integer.parseInt(env(env, "PORT", "8080"));
        final String selfUrl = env(env, "SELF_URL", "http://localhost:" + port);
        final List<String> clusterUrls = Arrays.stream(env(env, "CLUSTER_URLS", selfUrl).split(","))
                .map(String::trim)
                .filter(url -> !url.isEmpty())
                .toList();
        final var path = Path.of(env(env, "DATA_DIR", "."), "/data");
        Files.createDirectories(path);
        return new ServiceConfig(port, selfUrl, clusterUrls, path);
    }

    private static String env(Map<String, String> env, String name, String defaultValue) {
        final String value = env.get(name);
        return value == null || value.isBlank() ? defaultValue : value.trim();
    }
}
