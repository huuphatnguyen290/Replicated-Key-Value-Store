package io.quorumkv.engine;

import io.quorumkv.protocol.*;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.UUID;

import static java.nio.file.StandardOpenOption.*;

/** A single writer owns the directory lock and the open WAL segment. */
public final class SegmentedJournal implements Journal {
    private static final String FORMAT = "1 ";
    private final Path root;
    private final long segmentBytes;
    private final FileChannel lockChannel;
    private final FileLock lock;
    private Path generation;
    private SegmentWriter writer;
    private JournalReplay replay;
    private boolean closed;

    public SegmentedJournal(Path root, long segmentBytes) throws IOException {
        if (segmentBytes <= 0) throw new IllegalArgumentException("Segment size must be positive");
        this.root = Files.createDirectories(root);
        this.segmentBytes = segmentBytes;
        lockChannel = FileChannel.open(root.resolve("LOCK"), CREATE, WRITE);
        try {
            lock = lockChannel.tryLock();
            if (lock == null) throw new IOException("Data directory already has a writer");
            open();
        } catch (IOException | RuntimeException failure) {
            lockChannel.close();
            throw failure;
        }
    }

    private void open() throws IOException {
        Path current = root.resolve("CURRENT");
        if (Files.notExists(current)) {
            try (var children = Files.list(root)) {
                if (children.anyMatch(path -> path.getFileName().toString().startsWith("wal-"))) {
                    throw new IOException("CURRENT is missing from an existing WAL directory");
                }
            }
            checkpoint(Image.empty());
            return;
        }
        String pointer = Files.readString(current).strip();
        boolean legacy = !pointer.startsWith(FORMAT);
        String name = legacy ? pointer : pointer.substring(FORMAT.length());
        if (!name.matches("wal-[0-9a-f-]{36}")) throw new IOException("Invalid WAL generation pointer");
        generation = root.resolve(name);
        replay = new JournalReplay();
        List<Path> segments;
        try (var contents = Files.list(generation)) {
            segments = contents.filter(path -> path.getFileName().toString().endsWith(".wal"))
                    .sorted().toList();
        }
        if (segments.isEmpty()) throw new IOException("Missing WAL segments");
        int tail = legacy ? segments.size() - 1 : readTail(generation);
        if (segments.size() <= tail) throw new IOException("Missing active WAL segment " + tail);
        for (int number = 0; number < segments.size(); number++) {
            Path path = segments.get(number);
            if (!path.equals(segment(generation, number))) throw new IOException("Missing WAL segment " + number);
            if (number > tail) {
                if (number != tail + 1 || Files.size(path) != 0) {
                    throw new IOException("Unexpected WAL segment after active tail");
                }
                Files.delete(path);
                syncDirectory(generation);
            } else {
                readSegment(path, number == tail);
            }
        }
        if (!replay.hasCommitWatermark()) throw new IOException("WAL generation is missing its commit watermark");
        if (legacy) {
            publish(generation, "TAIL", Integer.toString(tail));
            publish(root, "CURRENT", FORMAT + name);
        }
        writer = new SegmentWriter(generation, tail, false);
    }

    private static int readTail(Path directory) throws IOException {
        String value = Files.readString(directory.resolve("TAIL")).strip();
        try {
            int number = Integer.parseInt(value);
            if (number < 0) throw new NumberFormatException(value);
            return number;
        } catch (NumberFormatException invalid) {
            throw new IOException("Invalid WAL tail pointer", invalid);
        }
    }

    private void readSegment(Path path, boolean last) throws IOException {
        try (var file = FileChannel.open(path, READ, WRITE)) {
            while (file.position() < file.size()) {
                long start = file.position();
                try {
                    replay.apply(WalFrame.read(file));
                } catch (EOFException incomplete) {
                    if (!last) throw new IOException("Incomplete sealed WAL segment " + path, incomplete);
                    file.truncate(start).force(true);
                    return;
                }
            }
        }
    }

    @Override public Image recover() {
        return replay.image();
    }

    @Override public void write(List<JournalRecord> changes) throws IOException {
        for (var record : changes) {
            replay.apply(record);
            writer.append(record);
        }
        writer.force();
    }

    @Override public void checkpoint(Image image) throws IOException {
        Path next = Files.createDirectory(root.resolve("wal-" + UUID.randomUUID()));
        var nextReplay = new JournalReplay();
        SegmentWriter nextWriter = new SegmentWriter(next, 0, true);
        try {
            record(nextWriter, nextReplay, JournalRecord.newBuilder().setHardState(image.hardState()).build());
            if (image.snapshot().getIndex() > 0) {
                record(nextWriter, nextReplay, JournalRecord.newBuilder().setSnapshot(image.snapshot()).build());
            }
            long index = image.snapshot().getIndex();
            for (int from = 0; from < image.entries().size(); ) {
                int end = from;
                long bytes = 0;
                do {
                    bytes += image.entries().get(end++).getSerializedSize() + 8L;
                } while (end < image.entries().size() && bytes < 16L * 1024 * 1024);
                var update = LogUpdate.newBuilder().setKeepThrough(index)
                        .addAllEntries(image.entries().subList(from, end)).build();
                record(nextWriter, nextReplay, JournalRecord.newBuilder().setLogUpdate(update).build());
                index = image.entries().get(end - 1).getIndex();
                from = end;
            }
            record(nextWriter, nextReplay, JournalRecord.newBuilder().setCommitIndex(image.commitIndex()).build());
            nextWriter.force();
            syncDirectory(next);
            publish(root, "CURRENT", FORMAT + next.getFileName());
        } catch (IOException | RuntimeException failure) {
            nextWriter.close();
            throw failure;
        }
        Path previous = generation;
        if (writer != null) writer.close();
        writer = nextWriter;
        generation = next;
        replay = nextReplay;
        if (previous != null) reclaim(previous);
    }

    private static void record(SegmentWriter writer, JournalReplay replay, JournalRecord record)
            throws IOException {
        replay.apply(record);
        writer.append(record);
    }

    private static void reclaim(Path previous) {
        try (var contents = Files.walk(previous)) {
            for (Path path : contents.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(path);
        } catch (IOException ignored) {
            // A previous generation is inert once CURRENT has switched.
        }
    }

    private static Path segment(Path generation, long number) {
        return generation.resolve(String.format(Locale.ROOT, "%020d.wal", number));
    }

    private static void publish(Path directory, String name, String value) throws IOException {
        Path temporary = directory.resolve(name + ".tmp");
        try (var pointer = FileChannel.open(temporary, CREATE, TRUNCATE_EXISTING, WRITE)) {
            WalFrame.write(pointer, StandardCharsets.US_ASCII.encode(value + "\n"));
            pointer.force(true);
        }
        Files.move(temporary, directory.resolve(name), StandardCopyOption.ATOMIC_MOVE,
                StandardCopyOption.REPLACE_EXISTING);
        syncDirectory(directory);
    }

    private static void syncDirectory(Path directory) throws IOException {
        // Windows does not expose directory fsync through FileChannel.
        if (System.getProperty("os.name").startsWith("Windows")) return;
        try (var channel = FileChannel.open(directory, READ)) {
            channel.force(true);
        }
    }

    @Override public void close() throws IOException {
        if (closed) return;
        closed = true;
        try {
            writer.close();
        } finally {
            try {
                lock.close();
            } finally {
                lockChannel.close();
            }
        }
    }

    private final class SegmentWriter implements AutoCloseable {
        private final Path directory;
        private long number;
        private FileChannel channel;

        SegmentWriter(Path directory, long number, boolean create) throws IOException {
            this.directory = directory;
            this.number = number;
            if (create) activate();
            else channel = FileChannel.open(segment(directory, number), WRITE, APPEND);
        }

        void append(JournalRecord record) throws IOException {
            if (channel.size() > 0 && channel.size() + WalFrame.size(record) > segmentBytes) {
                force();
                channel.close();
                number++;
                activate();
            }
            WalFrame.append(channel, record);
        }

        void force() throws IOException {
            channel.force(true);
        }

        private void activate() throws IOException {
            channel = FileChannel.open(segment(directory, number), CREATE_NEW, WRITE);
            try {
                channel.force(true);
                syncDirectory(directory);
                publish(directory, "TAIL", Long.toString(number));
            } catch (IOException | RuntimeException problem) {
                channel.close();
                throw problem;
            }
        }

        @Override public void close() throws IOException {
            channel.close();
        }
    }
}
