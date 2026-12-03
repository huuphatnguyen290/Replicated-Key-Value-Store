package io.quorumkv.engine;

import io.quorumkv.protocol.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.io.IOException;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class SegmentedJournalTest {
    @TempDir Path dir;

    @Test void preservesVotesAndDistinguishesCommittedEntries() throws Exception {
        try (var journal = open()) {
            journal.write(List.of(term(), entries(0, 1, 2), commit(1)));
        }
        try (var journal = open()) {
            var image = journal.recover();
            assertEquals("n1", image.hardState().getVotedFor());
            assertEquals(1, image.commitIndex());
            assertEquals(2, image.entries().size());
        }
    }

    @Test void truncatesAnIncompleteTailAndKeepsDurableFrames() throws Exception {
        try (var journal = open()) {
            journal.write(List.of(term(), entries(0, 1), commit(1)));
        }
        Path segment = firstSegment();
        long validSize = Files.size(segment);
        Files.write(segment, new byte[]{1, 2, 3}, StandardOpenOption.APPEND);
        try (var journal = open()) {
            assertEquals(1, journal.recover().commitIndex());
            assertEquals(validSize, Files.size(segment));
        }
    }

    @Test void reportsACorruptCompleteFrame() throws Exception {
        try (var journal = open()) {
            journal.write(List.of(term()));
        }
        try (var channel = FileChannel.open(firstSegment(), StandardOpenOption.WRITE)) {
            channel.write(ByteBuffer.wrap(new byte[]{0}), 12);
        }
        assertThrows(IOException.class, () -> {
            try (var ignored = open()) { }
        });
    }

    @Test void checkpointsAndReplaysTheSuffix() throws Exception {
        try (var journal = open()) {
            journal.write(List.of(term(), entries(0, 1, 2), commit(1)));
            var image = journal.recover();
            var snapshot = SnapshotState.newBuilder().setVersion(1).setIndex(1).setTerm(1).build();
            journal.checkpoint(new Journal.Image(image.hardState(), snapshot, image.entries().subList(1, 2), 1));
            journal.write(List.of(entries(2, 3), commit(3)));
        }
        try (var journal = open()) {
            var image = journal.recover();
            assertEquals(1, image.snapshot().getIndex());
            assertEquals(List.of(2L, 3L), image.entries().stream().map(LogEntry::getIndex).toList());
            assertEquals(3, image.commitIndex());
        }
    }

    @Test void rotatesSegmentsAndReplacesUncommittedSuffix() throws Exception {
        try (var journal = new SegmentedJournal(dir, 28)) {
            journal.write(List.of(term(), entries(0, 1), entries(1, 2), entries(1, 2, 3), commit(3)));
        }
        try (var journal = open()) {
            assertEquals(3, journal.recover().entries().size());
            try (var segments = Files.list(generation())) {
                assertTrue(segments.filter(path -> path.getFileName().toString().endsWith(".wal")).count() >= 2);
            }
        }
    }

    private SegmentedJournal open() throws IOException {
        return new SegmentedJournal(dir, 2048);
    }

    private Path generation() throws IOException {
        String value = Files.readString(dir.resolve("CURRENT")).strip();
        return dir.resolve(value.startsWith("1 ") ? value.substring(2) : value);
    }

    private Path firstSegment() throws IOException {
        return generation().resolve("00000000000000000000.wal");
    }

    @Test void failsClosedWhenAnExistingGenerationLosesItsPointer() throws Exception {
        try (var journal = open()) { journal.write(List.of(term(), entries(0, 1), commit(1))); }
        Files.delete(dir.resolve("CURRENT"));
        assertThrows(IOException.class, () -> { try (var ignored = open()) { } });
    }

    @Test void failsClosedWhenTheActiveSegmentIsMissing() throws Exception {
        try (var journal = new SegmentedJournal(dir, 28)) {
            journal.write(List.of(term(), entries(0, 1), commit(1)));
        }
        int tail = Integer.parseInt(Files.readString(generation().resolve("TAIL")).strip());
        assertTrue(tail > 0);
        Files.delete(generation().resolve(String.format(java.util.Locale.ROOT, "%020d.wal", tail)));
        assertThrows(IOException.class, () -> { try (var ignored = open()) { } });
    }

    @Test void doesNotOpenAnEmptyPublishedGeneration() throws Exception {
        try (var ignored = open()) { }
        try (var channel = FileChannel.open(firstSegment(), StandardOpenOption.TRUNCATE_EXISTING,
                StandardOpenOption.WRITE)) { channel.force(true); }
        assertThrows(IOException.class, () -> { try (var ignored = open()) { } });
    }

    @Test void ignoresAnEmptySegmentFromAnInterruptedRotation() throws Exception {
        try (var journal = open()) { journal.write(List.of(term(), entries(0, 1), commit(1))); }
        Files.createFile(generation().resolve("00000000000000000001.wal"));
        try (var journal = open()) { assertEquals(1, journal.recover().commitIndex()); }
        assertFalse(Files.exists(generation().resolve("00000000000000000001.wal")));
    }

    private static JournalRecord term() {
        return JournalRecord.newBuilder().setHardState(HardState.newBuilder().setTerm(1).setVotedFor("n1")).build();
    }

    private static JournalRecord entries(long keep, long... indices) {
        var update = LogUpdate.newBuilder().setKeepThrough(keep);
        for (long index : indices) {
            update.addEntries(LogEntry.newBuilder().setIndex(index).setTerm(1)
                    .setCommand(Command.getDefaultInstance()));
        }
        return JournalRecord.newBuilder().setLogUpdate(update).build();
    }

    private static JournalRecord commit(long index) {
        return JournalRecord.newBuilder().setCommitIndex(index).build();
    }
}
