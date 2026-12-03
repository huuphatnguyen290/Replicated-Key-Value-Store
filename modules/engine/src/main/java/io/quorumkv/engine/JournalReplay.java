package io.quorumkv.engine;

import io.quorumkv.protocol.*;
import java.io.IOException;
import java.util.ArrayList;

final class JournalReplay {
    private HardState hardState = HardState.getDefaultInstance();
    private SnapshotState snapshot = SnapshotState.getDefaultInstance();
    private final ArrayList<LogEntry> entries = new ArrayList<>();
    private long commitIndex;
    private boolean commitWatermarkSeen;

    void apply(JournalRecord record) throws IOException {
        switch (record.getChangeCase()) {
            case HARD_STATE -> {
                HardState updated = record.getHardState();
                if (updated.getTerm() < hardState.getTerm()
                        || (updated.getTerm() == hardState.getTerm() && !hardState.getVotedFor().isEmpty()
                        && !hardState.getVotedFor().equals(updated.getVotedFor()))) {
                    throw new IOException("Invalid persisted term or vote");
                }
                hardState = updated;
            }
            case SNAPSHOT -> {
                SnapshotState updated = record.getSnapshot();
                if (snapshot.getIndex() != 0 || !entries.isEmpty() || commitIndex != 0
                        || updated.getVersion() != 1 || updated.getIndex() <= 0 || updated.getTerm() <= 0
                        || updated.getTerm() > hardState.getTerm()) {
                    throw new IOException("Invalid checkpoint snapshot");
                }
                snapshot = updated;
                commitIndex = updated.getIndex();
            }
            case LOG_UPDATE -> apply(record.getLogUpdate());
            case COMMIT_INDEX -> {
                long updated = record.getCommitIndex();
                if (updated < commitIndex || updated > lastIndex()) {
                    throw new IOException("Invalid commit index " + updated);
                }
                commitIndex = updated;
                commitWatermarkSeen = true;
            }
            case CHANGE_NOT_SET -> throw new IOException("Unknown WAL record");
        }
    }

    private void apply(LogUpdate update) throws IOException {
        long keep = update.getKeepThrough();
        if (keep < commitIndex || keep > lastIndex()) {
            throw new IOException("Log update truncates a committed entry or leaves a gap");
        }
        int retained = Math.toIntExact(keep - snapshot.getIndex());
        long precedingTerm = retained == 0 ? snapshot.getTerm() : entries.get(retained - 1).getTerm();
        entries.subList(retained, entries.size()).clear();
        long index = keep;
        for (LogEntry entry : update.getEntriesList()) {
            if (entry.getIndex() != ++index || entry.getTerm() <= 0 || entry.getTerm() < precedingTerm
                    || entry.getTerm() > hardState.getTerm() || !entry.hasCommand()) {
                throw new IOException("Invalid WAL entry at index " + index);
            }
            entries.add(entry);
            precedingTerm = entry.getTerm();
        }
    }

    private long lastIndex() {
        return snapshot.getIndex() + entries.size();
    }

    Journal.Image image() {
        return new Journal.Image(hardState, snapshot, entries, commitIndex);
    }

    boolean hasCommitWatermark() {
        return commitWatermarkSeen;
    }
}
