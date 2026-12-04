package io.quorumkv.raft;

import com.google.protobuf.ByteString;
import io.quorumkv.engine.Journal;
import io.quorumkv.engine.SegmentedJournal;
import io.quorumkv.engine.SnapshotCodec;
import io.quorumkv.protocol.*;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiConsumer;
import java.util.function.Predicate;

final class SimulatedCluster implements AutoCloseable {
    static final List<String> VOTERS = List.of("a", "b", "c", "d", "e");
    final Path root;
    final Random schedule;
    final Map<String, Member> nodes = new LinkedHashMap<>();
    final ArrayDeque<Runnable> events = new ArrayDeque<>();
    final List<Packet> network = new ArrayList<>();
    final Map<String, String> aliases = new HashMap<>();
    Set<String> isolated = Set.of();
    Predicate<AppendRequest> dropAppend = request -> false;
    long now;
    boolean duplicate;
    private final int compactAfter;

    SimulatedCluster(Path root, long seed, int compactAfter) throws IOException {
        this.root = root;
        this.compactAfter = compactAfter;
        schedule = new Random(seed);
        for (String voter : VOTERS) start(voter);
    }

    void start(String id) throws IOException {
        nodes.put(id, new Member(id, schedule.nextLong()));
    }

    void crash(String id) throws IOException {
        nodes.remove(id).journal.close();
    }

    void partition(Set<String> group) { isolated = Set.copyOf(group); }
    void heal() { isolated = Set.of(); }

    void advance(int millis) {
        for (int i = 0; i < millis; i++) {
            now += Duration.ofMillis(1).toNanos();
            for (Member member : List.copyOf(nodes.values())) member.core.tick();
            drain();
        }
    }

    private void drain() {
        while (!events.isEmpty()) events.removeFirst().run();
        // Keep some packets in flight between ticks and deliver in a seeded order.
        int deliveryCount = schedule.nextInt(network.size() + 1);
        for (int i = 0; i < deliveryCount; i++) {
            network.remove(schedule.nextInt(network.size())).deliver.run();
            while (!events.isEmpty()) events.removeFirst().run();
        }
    }

    NodeStatus status(String node) {
        var result = new CompletableFuture<NodeStatus>();
        nodes.get(node).core.status(result);
        return result.join();
    }

    String leader(Set<String> candidates) {
        return VOTERS.stream().filter(id -> candidates.contains(id) && nodes.containsKey(id))
                .filter(id -> status(id).getRole().equals("LEADER"))
                .max(Comparator.comparingLong(id -> status(id).getLeader().getTerm())).orElseThrow();
    }

    CompletableFuture<CommandResult> write(String node, long sequence, String value) {
        var future = new CompletableFuture<CommandResult>();
        nodes.get(node).core.write(command(sequence, value), future);
        return future;
    }

    CompletableFuture<Value> read(String node, boolean local) {
        var future = new CompletableFuture<Value>();
        nodes.get(node).core.read("key", local, future);
        return future;
    }

    static Command command(long seq, String value) {
        return Command.newBuilder().setRequestId(RequestId.newBuilder().setClientId("sim").setSequence(seq))
                .addMutations(Mutation.newBuilder().setKind(Mutation.Kind.PUT).setKey("key")
                        .setValue(ByteString.copyFromUtf8(value))).build();
    }

    @Override public void close() throws IOException {
        for (var member : nodes.values()) member.journal.close();
        nodes.clear();
    }

    private record Packet(Runnable deliver) {}

    final class Member implements RaftRuntime, RaftTransport {
        final String id;
        final Journal journal;
        final RaftCore core;

        Member(String id, long seed) throws IOException {
            this.id = id;
            journal = new SegmentedJournal(root.resolve(id), 4096);
            var config = new RaftConfig(id, VOTERS, Duration.ofMillis(10), Duration.ofMillis(50),
                    Duration.ofMillis(100), Duration.ofMillis(1), 32, 4096, 128, 8192, compactAfter, 1024 * 1024);
            core = new RaftCore(config, this, this, new Random(seed), journal.recover());
        }

        public long now() { return now; }
        public void dispatch(Runnable action) {
            events.add(() -> { if (nodes.get(id) == this) action.run(); });
        }
        public void write(List<JournalRecord> changes, Runnable durable) {
            try {
                journal.write(changes);
                durable.run();
            } catch (IOException failure) { throw new AssertionError(failure); }
        }
        public void checkpoint(Journal.Image image, Runnable durable) {
            try {
                journal.checkpoint(image);
                durable.run();
            } catch (IOException failure) { throw new AssertionError(failure); }
        }

        private <T> CompletableFuture<T> send(String peer, boolean drop, BiConsumer<RaftCore, CompletableFuture<T>> rpc) {
            var result = new CompletableFuture<T>();
            String routedPeer = aliases.getOrDefault(id + "->" + peer, peer);
            var target = nodes.get(routedPeer);
            network.add(new Packet(() -> {
                if (drop || nodes.get(id) != this || target == null || nodes.get(routedPeer) != target
                        || isolated.contains(id) != isolated.contains(routedPeer)) {
                    result.completeExceptionally(new IOException("Link unavailable in simulation"));
                } else {
                    rpc.accept(target.core, result);
                    if (duplicate && schedule.nextBoolean()) {
                        rpc.accept(target.core, new CompletableFuture<>());
                    }
                }
            }));
            return result;
        }

        public CompletableFuture<VoteResponse> vote(String peer, VoteRequest request) {
            return send(peer, false, (target, result) -> target.vote(request, result));
        }
        public CompletableFuture<AppendResponse> append(String peer, AppendRequest request) {
            return send(peer, dropAppend.test(request), (target, result) -> target.append(request, result));
        }
        public CompletableFuture<SnapshotResponse> snapshot(String peer, long term, String leader, long index,
                                                             long snapshotTerm, ByteString bytes) {
            return send(peer, false, (target, result) -> {
                try {
                    target.install(term, leader, SnapshotCodec.decode(bytes), result);
                } catch (IOException problem) { result.completeExceptionally(problem); }
            });
        }
    }
}
