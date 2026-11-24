package io.quorumkv.engine;

import io.quorumkv.protocol.*;
import java.io.IOException;
import java.util.List;

public interface Journal extends AutoCloseable {
    record Image(HardState hardState, SnapshotState snapshot, List<LogEntry> entries, long commitIndex) {
        public Image {
            entries = List.copyOf(entries);
        }

        public static Image empty() {
            return new Image(HardState.getDefaultInstance(), SnapshotState.getDefaultInstance(), List.of(), 0);
        }
    }

    Image recover() throws IOException;
    void write(List<JournalRecord> changes) throws IOException;
    void checkpoint(Image image) throws IOException;
    @Override void close() throws IOException;
}
