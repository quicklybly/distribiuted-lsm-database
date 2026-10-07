package ru.vk.itmo;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.vk.itmo.test.solution.ServiceFactoryImpl;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.ExecutionException;

public class App {

    private static final Logger log = LoggerFactory.getLogger(App.class);

    static void main() throws IOException, ExecutionException, InterruptedException {
        final var service = new ServiceFactoryImpl().create(createConfig());
        log.info("Starting service");
        service.start().get();
        log.info("Service started");

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                service.stop().get();
            } catch (Exception e) {
                log.error("Failed to stop service", e);
            }
        }, "shutdown hook"));
    }

    private static ServiceConfig createConfig() throws IOException {
        int port = 8080;
        final var path = Path.of(System.getenv("DATA_DIR"), "/data");
        Files.createDirectories(path);
        return new ServiceConfig(
                port,
                "http://localhost:" + port,
                List.of("http://localhost:" + port),
                path
        );
    }
}
