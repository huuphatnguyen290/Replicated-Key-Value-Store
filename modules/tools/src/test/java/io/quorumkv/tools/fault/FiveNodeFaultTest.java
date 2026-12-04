package io.quorumkv.tools.fault;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.quorumkv.client.KvClient;
import io.quorumkv.protocol.*;
import io.quorumkv.tools.history.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static io.quorumkv.tools.fault.ComposeCluster.waitFor;
import static io.quorumkv.tools.history.Operation.Kind.*;
import static io.quorumkv.tools.history.Operation.Outcome.*;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfSystemProperty(named = "qkv.faults", matches = "true")
class FiveNodeFaultTest {
    private ComposeCluster cluster;

    @BeforeEach void connect() throws Exception {
        cluster = new ComposeCluster();
        cluster.leader(cluster.nodes);
    }

    @AfterEach void disconnect() {
        if (cluster != null) cluster.close();
    }

    @Test void checksConcurrentGrpcHistoryAndBinaryBatchSemantics() throws Exception {
        var history = new HistoryRecorder();
        String namespace = fixture();
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var starts = new CountDownLatch(1);
            var tasks = IntStream.range(0, 18).mapToObj(i -> workers.submit(() -> {
                starts.await();
                String key = namespace + "-" + i % 3;
                var val = text("payload-" + i);
                String id = "op-" + i;
                switch (i % 4) {
                    case 0 -> record(history, id, key, PUT, null, val, () -> cluster.client.put(key, val));
                    case 1 -> record(history, id, key, GET, null, null, () -> cluster.client.get(key));
                    case 2 -> record(history, id, key, CAS, null, val, () -> cluster.client.compareAndSwap(key, null, val));
                    case 3 -> record(history, id, key, DELETE, null, null, () -> cluster.client.delete(key));
                    default -> throw new AssertionError();
                }
                return null;
            })).toList();
            starts.countDown();
            for (var task : tasks) task.get();
        }
        Path report = Path.of(System.getProperty("qkv.history", "target/compose-history.csv"));
        history.write(report);
        assertEquals(18, history.snapshot().size());
        assertTrue(history.snapshot().stream().noneMatch(event -> event.outcome() == UNKNOWN));
        assertEquals(RegisterChecker.Verdict.LINEARIZABLE, new RegisterChecker(24, 100_000).check(history.snapshot()));

        var bytes = ByteString.copyFrom(new byte[]{0, 1, -1});
        var first = Mutation.newBuilder().setKind(Mutation.Kind.PUT).setKey(namespace).setValue(bytes).build();
        var second = Mutation.newBuilder().setKind(Mutation.Kind.COMPARE_AND_SWAP).setKey(namespace)
                .setExpected(bytes).setValue(ByteString.EMPTY).build();
        assertTrue(cluster.client.batch(List.of(first, second)).getApplied());
        assertTrue(cluster.client.exists(namespace));
        assertEquals(ByteString.EMPTY, cluster.client.get(namespace).getValue());
    }

    @Test void preservesAcknowledgedWritesAfterKillingTheLeader() throws Exception {
        String leader = cluster.leader(cluster.nodes);
        String prefix = fixture();
        for (int i = 0; i < 16; i++) assertTrue(cluster.client.put(prefix + i, text("before-" + i)).getApplied());
        var record = new ConcurrentHashMap<String, ByteString>();
        var timedOut = new AtomicInteger();
        var writing = new AtomicBoolean(true);
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var writer = executor.submit(() -> {
                for (int i = 0; writing.get(); i++) {
                    String key = prefix + "-continuous-" + i;
                    ByteString value = text("continuing-" + i);
                    try {
                        if (cluster.client.put(key, value).getApplied()) record.put(key, value);
                    } catch (StatusRuntimeException unavailable) {
                        if (!Set.of(Status.Code.UNAVAILABLE, Status.Code.DEADLINE_EXCEEDED)
                                .contains(unavailable.getStatus().getCode())) throw unavailable;
                        timedOut.incrementAndGet();
                    }
                }
            });
            try {
                waitFor("first write in the continuous stream", () -> !record.isEmpty());
                long start = System.nanoTime();
                cluster.command("kill", "-s", "SIGKILL", leader);
                String elected = cluster.leader(cluster.except(leader));
                double electionMillis = (System.nanoTime() - start) / 1e6;
                assertNotEquals(leader, elected);
                assertTrue(cluster.client.put(prefix + "-after", text("resumed")).getApplied());
                System.out.printf(Locale.ROOT, "fault=leader_crash election_observed_ms=%.1f write_resumed_ms=%.1f%n",
                        electionMillis, (System.nanoTime() - start) / 1e6);
            } finally {
                writing.set(false);
            }
            writer.get(8, TimeUnit.SECONDS);
            for (int i = 0; i < 16; i++) assertEquals(text("before-" + i), cluster.client.get(prefix + i).getValue());
            for (var entry : record.entrySet()) {
                assertEquals(entry.getValue(), cluster.client.get(entry.getKey()).getValue());
            }
            System.out.printf(Locale.ROOT, "fault=acknowledgment_audit checked=%d lost=0 unknown=%d%n",
                    16 + record.size(), timedOut.get());
        } finally {
            cluster.command("start", leader);
        }
    }

    @Test void preventsMinorityReadsAndWritesDuringAThreeTwoPartition() throws Exception {
        verifyPartition(false);
    }

    @Test void preventsAnIsolatedFormerLeaderFromServingLinearizableReads() throws Exception {
        verifyPartition(true);
    }

    private void verifyPartition(boolean single) throws Exception {
        String old = cluster.leader(cluster.nodes);
        String key = fixture();
        assertTrue(cluster.client.put(key, text("before")).getApplied());
        Set<String> minority = single ? Set.of(old) : Set.of(old, cluster.except(old).getFirst());
        List<String> majority = cluster.nodes.stream().filter(node -> !minority.contains(node)).toList();
        cluster.links.partition(minority);
        try {
            assertNotEquals(old, cluster.leader(majority));
            assertTrue(cluster.client.put(key, text("majority")).getApplied());
            assertUnavailable(() -> KvClient.await(cluster.client.readFromAsync(old, key)));
            var request = PutRequest.newBuilder().setId(cluster.client.nextRequestId()).setKey(key)
                    .setValue(text("minority")).build();
            assertUnavailable(() -> KvClient.await(cluster.client.writeToAsync(old, request)));
            assertEquals(text("majority"), cluster.client.get(key).getValue());
        } finally {
            cluster.links.heal();
        }
        waitFor("old leader repair", () ->
                text("majority").equals(KvClient.await(cluster.client.localReadAsync(old, key)).getValue()));
    }

    @Test void requiresThreeVotersAndRecoversWhenQuorumReturns() throws Exception {
        String leader = cluster.leader(cluster.nodes);
        List<String> stopped = cluster.except(leader).subList(0, 3);
        String key = fixture();
        assertTrue(cluster.client.put(key, text("safe")).getApplied());
        cluster.command("stop", "--timeout", "3", stopped.get(0), stopped.get(1));
        try {
            assertEquals(text("safe"), cluster.client.get(key).getValue());
            assertTrue(cluster.client.put(key, text("quorum-of-three")).getApplied());
            cluster.command("stop", "--timeout", "3", stopped.get(2));
            assertUnavailable(() -> KvClient.await(cluster.client.readFromAsync(leader, key)));
            var write = PutRequest.newBuilder().setId(cluster.client.nextRequestId()).setKey(key)
                    .setValue(text("no-quorum")).build();
            assertUnavailable(() -> KvClient.await(cluster.client.writeToAsync(leader, write)));
        } finally {
            cluster.command("start", stopped.get(0), stopped.get(1), stopped.get(2));
        }
        cluster.leader(cluster.nodes);
        // The timed-out write may become committed after quorum returns.
        assertTrue(cluster.client.get(key).hasValue());
    }

    @Test void reconnectsAFollowerThroughStreamedSnapshotAndSuffix() throws Exception {
        String leader = cluster.leader(cluster.nodes);
        String follower = cluster.except(leader).getFirst();
        long previous = waitFor("follower available before disconnection", () ->
                cluster.client.status(follower).getLastApplied());
        String key = fixture();
        cluster.command("stop", "--timeout", "3", follower);
        try {
            for (int i = 0; i < 90; i++) assertTrue(cluster.client.put(key, text("v" + i)).getApplied());
            waitFor("leader compaction", () -> cluster.client.status(leader).getSnapshotIndex() > previous);
        } finally {
            cluster.command("start", follower);
        }
        long start = System.nanoTime();
        waitFor("snapshot installed", () -> cluster.client.status(follower).getSnapshotIndex() > previous);
        double snapshotMillis = (System.nanoTime() - start) / 1e6;
        waitFor("suffix applied", () -> text("v89").equals(KvClient.await(cluster.client.localReadAsync(follower, key)).getValue()));
        System.out.printf(Locale.ROOT, "fault=follower_recovery snapshot_observed_ms=%.1f suffix_applied_ms=%.1f%n",
                snapshotMillis, (System.nanoTime() - start) / 1e6);
    }

    @Test void restoresCommittedValuesAndDeduplicationAfterFullRestart() throws Exception {
        String key = fixture();
        RequestId id = cluster.client.nextRequestId();
        assertTrue(KvClient.await(cluster.client.compareAndSwapAsync(id, key, null, text("first"))).getApplied());
        assertTrue(cluster.client.put(key, text("final")).getApplied());
        cluster.command("stop", "--timeout", "3", "node-1", "node-2", "node-3", "node-4", "node-5");
        cluster.command("start", "node-1", "node-2", "node-3", "node-4", "node-5");
        cluster.leader(cluster.nodes);
        assertTrue(KvClient.await(cluster.client.compareAndSwapAsync(id, key, null, text("first"))).getApplied());
        assertEquals(text("final"), cluster.client.get(key).getValue());
    }

    @Test void retainsCommittedDataUnderDelayedAndInterruptedLinks() throws Exception {
        String leader = cluster.leader(cluster.nodes);
        int from = Integer.parseInt(leader.substring(5));
        int to = Integer.parseInt(cluster.except(leader).getFirst().substring(5));
        String key = fixture();
        assertTrue(cluster.client.put(key, text("baseline")).getApplied());
        try {
            for (int delay : new int[]{50, 100, 250}) {
                cluster.links.latency(from, to, delay, delay / 5);
                long start = System.nanoTime();
                assertTrue(cluster.client.put(key, text("latency-" + delay)).getApplied());
                long written = System.nanoTime();
                assertEquals(text("latency-" + delay), cluster.client.get(key).getValue());
                System.out.printf(Locale.ROOT, "fault=link_latency delay_ms=%d write_ms=%.2f read_ms=%.2f%n",
                        delay, (written - start) / 1e6, (System.nanoTime() - written) / 1e6);
                cluster.links.clear(from, to);
            }
            cluster.links.timeout(from, to, 100);
            assertEquals(text("latency-250"), cluster.client.get(key).getValue());
        } finally {
            cluster.links.clear(from, to);
        }
    }

    private static void assertUnavailable(Runnable action) {
        var error = assertThrows(StatusRuntimeException.class, action::run);
        assertTrue(Set.of(Status.Code.DEADLINE_EXCEEDED, Status.Code.UNAVAILABLE).contains(error.getStatus().getCode()),
                () -> error.getStatus().toString());
    }

    private static void record(HistoryRecorder history, String id, String key, Operation.Kind kind,
                               ByteString expected, ByteString input, Supplier<?> action) {
        long start = history.time();
        var outcome = OK;
        ByteString value = null;
        try {
            Object result = action.get();
            if (result instanceof Value read && read.hasValue()) value = read.getValue();
            if (result instanceof CommandResult command && !command.getApplied()) outcome = CAS_MISMATCH;
        } catch (StatusRuntimeException unknown) {
            if (unknown.getStatus().getCode() != Status.Code.DEADLINE_EXCEEDED
                    && unknown.getStatus().getCode() != Status.Code.UNAVAILABLE) throw unknown;
            outcome = UNKNOWN;
        }
        history.record(new Operation(id, id, kind, key, expected, input, value, start, history.time(), outcome));
    }

    private static String fixture() { return "fault-" + UUID.randomUUID(); }
    private static ByteString text(String value) { return ByteString.copyFromUtf8(value); }
}
