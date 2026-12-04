package io.quorumkv.server;

import io.quorumkv.engine.RequestLimits;
import io.quorumkv.raft.RaftConfig;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;

record Settings(RaftConfig raft, Map<String, String> peers, String bind, String raftBind,
                String metricsBind, int clientPort, int raftPort, int metricsPort, Path data,
                long segmentBytes, Duration peerDeadline, Duration snapshotDeadline,
                Duration requestDeadline, RequestLimits limits, String clientToken, String raftToken,
                Tls clientTls, Tls raftTls) {
    record Tls(Path certificate, Path privateKey, Path trust) {
        Tls {
            if ((certificate == null) != (privateKey == null)) {
                throw new IllegalArgumentException("TLS certificate and key must be configured together");
            }
        }
    }

    static Settings from(Map<String, String> env) throws IOException {
        String id = env.getOrDefault("QKV_NODE_ID", "node-1");
        int voterCount = integer(env, "VOTERS", 5);
        var peers = new LinkedHashMap<String, String>();
        String peerList = voterCount == 1 ? env.getOrDefault("QKV_PEERS", "") : required(env, "QKV_PEERS");
        for (String peer : peerList.isBlank() ? new String[0] : peerList.split(",")) {
            String[] pair = peer.strip().split("=", 2);
            if (pair.length != 2 || pair[0].equals(id) || pair[1].isBlank() || peers.containsValue(pair[1])
                    || peers.putIfAbsent(pair[0], pair[1]) != null) {
                throw new IllegalArgumentException("QKV_PEERS must contain distinct voter IDs and endpoints");
            }
        }
        var voters = new ArrayList<>(peers.keySet());
        voters.add(id);
        if (voters.size() != voterCount) throw new IllegalArgumentException("QKV_PEERS does not match QKV_VOTERS");
        Collections.sort(voters);
        var limits = new RequestLimits(integer(env, "KEY_BYTES", 1024), integer(env, "VALUE_BYTES", 1024 * 1024),
                integer(env, "REQUEST_BYTES", 2 * 1024 * 1024), integer(env, "BATCH_SIZE", 128));
        int appendBytes = integer(env, "APPEND_BYTES", 2 * 1024 * 1024);
        if (appendBytes < limits.requestBytes()) throw new IllegalArgumentException("APPEND_BYTES must cover REQUEST_BYTES");
        var raft = new RaftConfig(id, voters, millis(env, "HEARTBEAT_MS", 50), millis(env, "ELECTION_MIN_MS", 250),
                millis(env, "ELECTION_MAX_MS", 500), millis(env, "TICK_MS", 1), integer(env, "APPEND_ENTRIES", 128),
                appendBytes, integer(env, "MAX_PENDING", 1024), integer(env, "MAX_UNCOMMITTED_BYTES", 32 * 1024 * 1024),
                integer(env, "SNAPSHOT_ENTRIES", 10000),
                integer(env, "SNAPSHOT_BYTES", 128 * 1024 * 1024));
        return new Settings(raft, Map.copyOf(peers), env.getOrDefault("QKV_CLIENT_BIND", "127.0.0.1"),
                env.getOrDefault("QKV_RAFT_BIND", "127.0.0.1"), env.getOrDefault("QKV_METRICS_BIND", "127.0.0.1"),
                port(env, "CLIENT_PORT", 50051), port(env, "RAFT_PORT", 7001), port(env, "METRICS_PORT", 9101),
                Path.of(env.getOrDefault("QKV_DATA", "data/" + id)), integer(env, "SEGMENT_MIB", 64) * 1024L * 1024,
                millis(env, "PEER_DEADLINE_MS", 150), millis(env, "SNAPSHOT_DEADLINE_MS", 15000),
                millis(env, "REQUEST_DEADLINE_MS", 1200), limits, token(env, "CLIENT_TOKEN"), token(env, "RAFT_TOKEN"),
                tls(env, "QKV_CLIENT_TLS_"), tls(env, "QKV_RAFT_TLS_"));
    }

    private static String required(Map<String, String> env, String key) {
        String value = env.get(key);
        if (value == null || value.isBlank()) throw new IllegalArgumentException("Missing " + key);
        return value;
    }

    private static int port(Map<String, String> env, String key, int fallback) {
        int value = integer(env, key, fallback);
        if (value > 65535) throw new IllegalArgumentException("Invalid port " + key);
        return value;
    }

    private static Duration millis(Map<String, String> env, String key, int fallback) {
        return Duration.ofMillis(integer(env, key, fallback));
    }

    private static int integer(Map<String, String> env, String key, int fallback) {
        int value = Integer.parseInt(env.getOrDefault("QKV_" + key, Integer.toString(fallback)));
        if (value <= 0) throw new IllegalArgumentException("QKV_" + key + " must be positive");
        return value;
    }

    private static String token(Map<String, String> env, String key) throws IOException {
        String file = env.get("QKV_" + key + "_FILE");
        if (file != null) return Files.readString(Path.of(file)).strip();
        return env.getOrDefault("QKV_" + key, "");
    }

    private static Tls tls(Map<String, String> env, String prefix) {
        return new Tls(path(env.get(prefix + "CERT")), path(env.get(prefix + "KEY")), path(env.get(prefix + "CA")));
    }

    private static Path path(String value) { return value == null ? null : Path.of(value); }
}
