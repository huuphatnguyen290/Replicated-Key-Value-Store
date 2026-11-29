package io.quorumkv.raft;

import io.quorumkv.protocol.*;
import java.util.List;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class RaftLogTest {
    @Test void reportsTheFullRangeOfAConflictingTerm() {
        var log = new RaftLog(SnapshotState.getDefaultInstance(),
                List.of(entry(1, 1), entry(2, 3), entry(3, 3), entry(4, 4)));
        assertEquals(2, log.firstIndexOfTerm(3));
        assertEquals(3, log.lastIndexOfTerm(3));
        assertEquals(-1, log.lastIndexOfTerm(2));
    }

    @Test void keepsTheMatchingPrefixAndRejectsCommittedTruncation() {
        var log = new RaftLog(SnapshotState.getDefaultInstance(), List.of(entry(1, 1), entry(2, 2)));
        var append = AppendRequest.newBuilder().setPrevIndex(1).addEntries(entry(2, 3)).build();
        assertThrows(IllegalStateException.class, () -> log.reconcile(append, 2));
        log.update(log.reconcile(append, 1));
        assertEquals(1, log.term(1));
        assertEquals(3, log.term(2));
    }

    @Test void retainsOnlyASuffixThatMatchesTheSnapshotBoundary() {
        var log = new RaftLog(SnapshotState.getDefaultInstance(), List.of(entry(1, 1), entry(2, 2)));
        assertEquals(List.of(entry(2, 2)), log.suffix(SnapshotState.newBuilder().setIndex(1).setTerm(1).build()));
        assertEquals(List.of(), log.suffix(SnapshotState.newBuilder().setIndex(1).setTerm(3).build()));
    }

    private static LogEntry entry(long index, long term) {
        return LogEntry.newBuilder().setIndex(index).setTerm(term).setCommand(Command.getDefaultInstance()).build();
    }
}
