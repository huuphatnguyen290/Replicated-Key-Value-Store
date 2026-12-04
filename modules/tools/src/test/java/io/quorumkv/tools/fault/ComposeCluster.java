package io.quorumkv.tools.fault;

import io.quorumkv.client.*;
import io.quorumkv.protocol.NodeStatus;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

final class ComposeCluster implements AutoCloseable {
    final KvClient client;
    final ProxyLinks links = new ProxyLinks();
    final List<String> nodes;
    private final Path root;
    private final String project = System.getenv().getOrDefault("QKV_TEST_PROJECT", "quorumkv");

    ComposeCluster() throws IOException {
        Path current = Path.of("").toAbsolutePath();
        while (current != null && !Files.isRegularFile(current.resolve("docker-compose.yml"))) current = current.getParent();
        if (current == null) throw new IOException("Could not locate Compose project");
        root = current;
        var targets = System.getenv("QKV_ENDPOINTS");
        var endpoints = targets == null ? Endpoint.localhost() : Endpoint.parse(targets);
        nodes = endpoints.stream().map(Endpoint::id).toList();
        var options = new ClientOptions(Duration.ofSeconds(6), Duration.ofMillis(600), 20, 128,
                System.getenv().getOrDefault("QKV_CLIENT_TOKEN", ""), false, null, null, null);
        client = new KvClient(endpoints, options, UUID.randomUUID().toString());
    }

    String leader(Collection<String> candidates) throws Exception {
        return waitFor("leader", () -> {
            var answers = candidates.stream().map(id -> client.statusAsync(id)
                    .exceptionally(ignored -> NodeStatus.getDefaultInstance())).toList();
            return answers.stream().map(KvClient::await).filter(status -> status.getRole().equals("LEADER"))
                    .max(Comparator.comparingLong(status -> status.getLeader().getTerm()))
                    .map(NodeStatus::getId).orElse(null);
        });
    }

    List<String> except(String excluded) { return nodes.stream().filter(node -> !node.equals(excluded)).toList(); }

    static <T> T waitFor(String what, Supplier<T> condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        RuntimeException lastError = null;
        while (System.nanoTime() - deadline < 0) {
            try {
                T value = condition.get();
                if (value != null && !Boolean.FALSE.equals(value)) return value;
            } catch (RuntimeException failure) {
                lastError = failure;
            }
            Thread.sleep(35);
        }
        throw new AssertionError("Timed out waiting for " + what, lastError);
    }

    void command(String... args) throws Exception {
        var argv = new ArrayList<>(List.of("docker", "compose", "-p", project));
        argv.addAll(List.of(args));
        var process = new ProcessBuilder(argv).directory(root.toFile()).inheritIO().start();
        if (!process.waitFor(45, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            throw new IOException("Compose command timed out " + argv);
        }
        if (process.exitValue() != 0) throw new IOException("Compose command failed " + argv);
    }

    @Override public void close() { client.close(); }
}
