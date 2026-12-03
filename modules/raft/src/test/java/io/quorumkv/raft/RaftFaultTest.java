package io.quorumkv.raft;

import io.quorumkv.protocol.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;

class RaftFaultTest {
    @TempDir Path root;
    private static final Set<String> ALL = Set.copyOf(SimulatedCluster.VOTERS);

    @Test void electsAtMostOneLeaderPerTermAcrossSeededReorderedAndDuplicateTraffic() throws Exception {
        for (int seed = 0; seed < 12; seed++) {
            try (var c = cluster(seed, 100)) {
                c.duplicate = true;
                var leaders = new HashMap<Long, String>();
                for (int i = 0; i < 30; i++) {
                    if (i % 7 == 1) c.partition(Set.of("a", "b"));
                    if (i % 7 == 5) c.heal();
                    c.advance(24);
                    for (String id : ALL) {
                        NodeStatus status = c.status(id);
                        if (!status.getRole().equals("LEADER")) continue;
                        long term = status.getLeader().getTerm();
                        assertEquals(id, leaders.computeIfAbsent(term, ignored -> id), "seed " + seed);
                    }
                }
                assertFalse(leaders.isEmpty());
            }
        }
    }

    @Test void preservesCommittedWriteAcrossLeaderCrashAndCompleteRestart() throws Exception {
        try (var c = cluster(13, 100)) {
            c.advance(300);
            String leader = c.leader(ALL);
            var write = c.write(leader, 1, "committed");
            c.advance(100);
            assertTrue(write.join().getApplied());
            c.crash(leader);
            c.advance(300);
            var read = c.read(c.leader(ALL), false);
            c.advance(50);
            assertEquals("committed", read.join().getValue().toStringUtf8());
            c.start(leader);
            for (String id : ALL) c.crash(id);
            for (String id : ALL) c.start(id);
            c.advance(300);
            read = c.read(c.leader(ALL), false);
            c.advance(50);
            assertEquals("committed", read.join().getValue().toStringUtf8());
        }
    }

    @Test void minorityCannotCommitOrReadAndItsDivergentSuffixIsRepaired() throws Exception {
        try (var c = cluster(22, 100)) {
            c.advance(300);
            String old = c.leader(ALL);
            String other = ALL.stream().filter(id -> !old.equals(id)).findFirst().orElseThrow();
            Set<String> minority = Set.of(old, other);
            var majority = new HashSet<>(ALL);
            majority.removeAll(minority);
            c.partition(minority);
            var stale = c.write(old, 1, "minority");
            var unsafeRead = c.read(old, false);
            c.advance(350);
            assertFalse(stale.isDone());
            assertFalse(unsafeRead.isDone());
            var accepted = c.write(c.leader(majority), 2, "majority");
            c.advance(100);
            assertTrue(accepted.join().getApplied());
            c.heal();
            c.advance(300);
            assertTrue(stale.isCompletedExceptionally());
            assertTrue(unsafeRead.isCompletedExceptionally());
            for (String id : ALL) assertEquals("majority", c.read(id, true).join().getValue().toStringUtf8());
        }
    }

    @Test void catchesUpDisconnectedFollowerAfterCompaction() throws Exception {
        try (var c = cluster(41, 3)) {
            c.advance(300);
            String leader = c.leader(ALL);
            String follower = ALL.stream().filter(id -> !leader.equals(id)).findFirst().orElseThrow();
            c.crash(follower);
            for (int i = 1; i <= 10; i++) {
                var result = c.write(leader, i, "value-" + i);
                c.advance(25);
                assertTrue(result.join().getApplied());
            }
            assertTrue(c.status(leader).getSnapshotIndex() >= 8);
            c.start(follower);
            c.advance(500);
            assertTrue(c.status(follower).getSnapshotIndex() >= 8);
            assertEquals("value-10", c.read(follower, true).join().getValue().toStringUtf8());
        }
    }

    @Test void neverGrantsTwoVotesInOneTermAcrossRestart() throws Exception {
        try (var c = cluster(52, 100)) {
            var vote = VoteRequest.newBuilder().setCandidateId("b").setTerm(4).build();
            var response = new CompletableFuture<VoteResponse>();
            c.nodes.get("a").core.vote(vote, response);
            assertTrue(response.join().getGranted());
            c.crash("a");
            c.start("a");
            var second = new CompletableFuture<VoteResponse>();
            c.nodes.get("a").core.vote(vote.toBuilder().setCandidateId("c").build(), second);
            assertFalse(second.join().getGranted());
            assertEquals(4, second.join().getTerm());
        }
    }

    @Test void rejectsASecondVoteFromTheSamePhysicalPeerBehindAnAlias() throws Exception {
        try (var c = cluster(61, 100)) {
            for (String voter : Set.of("c", "d", "e")) c.crash(voter);
            c.aliases.put("a->c", "b");
            c.aliases.put("b->c", "a");
            c.advance(500);
            assertNotEquals("LEADER", c.status("a").getRole());
            assertNotEquals("LEADER", c.status("b").getRole());
        }
    }

    @Test void boundsDurableUncommittedBytesEvenAfterAClientCancels() throws Exception {
        try (var c = cluster(62, 100)) {
            c.advance(300);
            String leader = c.leader(ALL);
            c.partition(Set.of(leader));
            var pending = c.write(leader, 1, "a".repeat(5000));
            c.advance(20);
            assertFalse(pending.isDone());
            assertTrue(pending.cancel(false));
            var rejected = c.write(leader, 2, "b".repeat(5000));
            var error = assertThrows(java.util.concurrent.CompletionException.class, rejected::join);
            assertTrue(assertInstanceOf(RaftUnavailable.class, error.getCause()).overloaded());
        }
    }

    @Test void requiresACurrentTermEntryBeforeApplyingAnInheritedMajorityEntry() throws Exception {
        try (var c = cluster(58, 100)) {
            for (String id : ALL) {
                var result = new CompletableFuture<AppendResponse>();
                String sender = id.equals("a") ? "b" : "a";
                c.nodes.get(id).core.append(AppendRequest.newBuilder().setLeaderId(sender).setTerm(1)
                        .addEntries(LogEntry.newBuilder().setIndex(1).setTerm(1)
                                .setCommand(SimulatedCluster.command(1, "inherited"))).build(), result);
                assertTrue(result.join().getSuccess());
            }
            c.dropAppend = request -> request.getEntriesCount() > 0;
            c.advance(300);
            String leader = c.leader(ALL);
            assertEquals(0, c.status(leader).getCommitIndex());
            assertFalse(c.read(leader, true).join().hasValue());
            c.dropAppend = request -> false;
            c.advance(150);
            assertTrue(c.status(c.leader(ALL)).getCommitIndex() >= 2);
            assertEquals("inherited", c.read(c.leader(ALL), true).join().getValue().toStringUtf8());
        }
    }

    private SimulatedCluster cluster(int seed, int compactAfter) throws Exception {
        return new SimulatedCluster(root.resolve("seed-" + seed), seed, compactAfter);
    }
}
