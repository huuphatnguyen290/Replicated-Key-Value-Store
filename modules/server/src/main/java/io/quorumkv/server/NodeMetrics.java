package io.quorumkv.server;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.grpc.Attributes;
import io.grpc.ServerTransportFilter;
import io.quorumkv.protocol.NodeStatus;
import io.quorumkv.raft.RaftNode;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;

final class NodeMetrics implements AutoCloseable {
    private static final Attributes.Key<Boolean> COUNTED = Attributes.Key.create("counted-client-transport");
    private static final double[] LATENCY_BUCKETS = {
        .0005, .001, .002, .004, .008, .012, .02, .05, .1, .25, .5, 1, 2, 5
    };
    private final RaftNode node;
    private final HttpServer http;
    private final Path data;
    private final LongAdder clientConnections = new LongAdder();
    private final Map<String, Operation> operations = Map.of(
            "read", new Operation(), "stale_read", new Operation(), "write", new Operation());

    NodeMetrics(RaftNode node, Settings settings) throws IOException {
        this.node = node;
        data = settings.data();
        http = HttpServer.create(new InetSocketAddress(settings.metricsBind(), settings.metricsPort()), 16);
        http.createContext("/healthz", exchange -> reply(exchange, node.healthy() ? 200 : 503,
                node.healthy() ? "ok\n" : "unavailable\n"));
        http.createContext("/metrics", this::collect);
        http.start();
    }

    void record(String kind, long start, boolean success) {
        var operation = operations.get(kind);
        (success ? operation.success : operation.failure).increment();
        long elapsed = System.nanoTime() - start;
        for (int i = 0; i < LATENCY_BUCKETS.length; i++) {
            if (elapsed <= LATENCY_BUCKETS[i] * 1_000_000_000) operation.buckets[i].increment();
        }
        operation.totalNanos.add(elapsed);
        operation.count.increment();
    }

    private void collect(HttpExchange exchange) throws IOException {
        var output = new StringBuilder();
        try {
            NodeStatus status = node.status().get(1, TimeUnit.SECONDS);
            output.append("qkv_raft_term ").append(status.getLeader().getTerm()).append('\n');
            for (String role : List.of("FOLLOWER", "CANDIDATE", "LEADER")) {
                output.append("qkv_raft_role{role=\"").append(role).append("\"} ")
                        .append(role.equals(status.getRole()) ? 1 : 0).append('\n');
            }
            output.append("qkv_leader_info{leader=\"").append(status.getLeader().getId()).append("\"} 1\n");
            output.append("qkv_commit_index ").append(status.getCommitIndex()).append('\n');
            output.append("qkv_applied_index ").append(status.getLastApplied()).append('\n');
            output.append("qkv_snapshot_index ").append(status.getSnapshotIndex()).append('\n');
            output.append("qkv_log_entries ").append(status.getLastLogIndex() - status.getSnapshotIndex()).append('\n');
            output.append("qkv_elections_started_total ").append(status.getElectionsStarted()).append('\n');
            output.append("qkv_elections_won_total ").append(status.getElectionsWon()).append('\n');
            output.append("qkv_election_seconds_total ").append(status.getElectionNanos() / 1e9).append('\n');
            output.append("qkv_append_replies_total ").append(status.getAppendReplies()).append('\n');
            output.append("qkv_append_reply_seconds_total ").append(status.getAppendNanos() / 1e9).append('\n');
            output.append("qkv_snapshot_installs_total ").append(status.getInstalledSnapshots()).append('\n');
            output.append("qkv_snapshot_install_seconds_total ").append(status.getSnapshotInstallNanos() / 1e9).append('\n');
            output.append("qkv_snapshot_payload_bytes ").append(status.getSnapshotBytes()).append('\n');
            status.getMatchIndicesMap().forEach((peer, index) -> output.append("qkv_replication_lag{peer=\"")
                    .append(peer).append("\"} ").append(status.getLastLogIndex() - index).append('\n'));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException unavailable) {
            output.append("qkv_consensus_status_available 0\n");
        }
        var disk = node.diskMetrics();
        output.append("qkv_wal_transactions_total ").append(disk.journalWrites()).append('\n');
        output.append("qkv_wal_transaction_seconds_total ").append(disk.journalNanos() / 1e9).append('\n');
        output.append("qkv_checkpoints_total ").append(disk.checkpoints()).append('\n');
        output.append("qkv_checkpoint_seconds_total ").append(disk.checkpointNanos() / 1e9).append('\n');
        output.append("qkv_pending_requests ").append(node.pendingRequests()).append('\n');
        output.append("qkv_mailbox_queue_depth ").append(node.queueDepth()).append('\n');
        output.append("qkv_client_connections ").append(clientConnections.sum()).append('\n');
        output.append("qkv_wal_files_bytes ").append(walBytes()).append('\n');
        output.append("qkv_jvm_heap_used_bytes ").append(ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed()).append('\n');
        output.append("qkv_jvm_threads ").append(ManagementFactory.getThreadMXBean().getThreadCount()).append('\n');
        long gcMillis = ManagementFactory.getGarbageCollectorMXBeans().stream()
                .mapToLong(bean -> Math.max(0, bean.getCollectionTime())).sum();
        output.append("qkv_jvm_gc_seconds_total ").append(gcMillis / 1000.0).append('\n');
        if (ManagementFactory.getOperatingSystemMXBean() instanceof com.sun.management.OperatingSystemMXBean os
                && os.getProcessCpuTime() >= 0) {
            output.append("qkv_process_cpu_seconds_total ").append(os.getProcessCpuTime() / 1e9).append('\n');
        }
        output.append("# TYPE qkv_request_duration_seconds histogram\n");
        operations.forEach((kind, op) -> describe(output, kind, op));
        reply(exchange, 200, output.toString());
    }

    private static void describe(StringBuilder output, String kind, Operation operation) {
        String label = "{operation=\"" + kind + "\"";
        output.append("qkv_operations_total").append(label).append(",outcome=\"success\"} ")
                .append(operation.success.sum()).append('\n');
        output.append("qkv_operations_total").append(label).append(",outcome=\"failure\"} ")
                .append(operation.failure.sum()).append('\n');
        for (int i = 0; i < LATENCY_BUCKETS.length; i++) {
            output.append("qkv_request_duration_seconds_bucket").append(label).append(",le=\"")
                    .append(LATENCY_BUCKETS[i]).append("\"} ").append(operation.buckets[i].sum()).append('\n');
        }
        long count = operation.count.sum();
        output.append("qkv_request_duration_seconds_bucket").append(label).append(",le=\"+Inf\"} ").append(count).append('\n');
        output.append("qkv_request_duration_seconds_count").append(label).append("} ").append(count).append('\n');
        output.append("qkv_request_duration_seconds_sum").append(label).append("} ")
                .append(operation.totalNanos.sum() / 1e9).append('\n');
    }

    private static void reply(HttpExchange exchange, int code, String message) throws IOException {
        byte[] bytes = message.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "text/plain; version=0.0.4; charset=utf-8");
        try (exchange) {
            exchange.sendResponseHeaders(code, bytes.length);
            exchange.getResponseBody().write(bytes);
        }
    }

    @Override public void close() { http.stop(0); }

    ServerTransportFilter clientConnections() {
        return new ServerTransportFilter() {
            @Override public Attributes transportReady(Attributes attributes) {
                clientConnections.increment();
                return attributes.toBuilder().set(COUNTED, true).build();
            }

            @Override public void transportTerminated(Attributes attributes) {
                if (Boolean.TRUE.equals(attributes.get(COUNTED))) clientConnections.decrement();
            }
        };
    }

    private long walBytes() {
        try (var files = Files.walk(data)) {
            return files.filter(path -> path.getFileName().toString().endsWith(".wal"))
                    .mapToLong(path -> {
                        try {
                            return Files.size(path);
                        } catch (IOException rotated) {
                            return 0;
                        }
                    }).sum();
        } catch (IOException | java.io.UncheckedIOException unavailable) {
            return 0;
        }
    }

    private static final class Operation {
        final LongAdder success = new LongAdder();
        final LongAdder failure = new LongAdder();
        final LongAdder count = new LongAdder();
        final LongAdder totalNanos = new LongAdder();
        final LongAdder[] buckets = java.util.stream.IntStream.range(0, LATENCY_BUCKETS.length)
                .mapToObj(i -> new LongAdder()).toArray(LongAdder[]::new);
    }
}
