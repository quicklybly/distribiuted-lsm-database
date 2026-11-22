package ru.vk.itmo;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AppTest {

    @Test
    void defaultsToSingleLocalNode(@TempDir Path dir) throws Exception {
        final ServiceConfig config = App.createConfig(
                Map.of("DATA_DIR", dir.toString(), "PORT", " ", "SELF_URL", "", "CLUSTER_URLS", "")
        );
        assertEquals(8080, config.selfPort());
        assertEquals("http://localhost:8080", config.selfUrl());
        assertEquals(List.of("http://localhost:8080"), config.clusterUrls());
        assertEquals(dir.resolve("data"), config.workingDir());
        assertTrue(Files.isDirectory(config.workingDir()));
    }

    @Test
    void selfUrlFollowsPort(@TempDir Path dir) throws Exception {
        final ServiceConfig config = App.createConfig(Map.of("DATA_DIR", dir.toString(), "PORT", "9090"));
        assertEquals(9090, config.selfPort());
        assertEquals("http://localhost:9090", config.selfUrl());
        assertEquals(List.of("http://localhost:9090"), config.clusterUrls());
    }

    @Test
    void readsClusterFromEnv(@TempDir Path dir) throws Exception {
        final ServiceConfig config = App.createConfig(Map.of(
                "DATA_DIR", dir.toString(),
                "SELF_URL", "http://node1:8080",
                "CLUSTER_URLS", " http://node1:8080, ,http://node2:8080,"
        ));
        assertEquals(8080, config.selfPort());
        assertEquals("http://node1:8080", config.selfUrl());
        assertEquals(List.of("http://node1:8080", "http://node2:8080"), config.clusterUrls());
    }
}
