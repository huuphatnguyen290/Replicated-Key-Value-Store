package io.quorumkv.raft;

import io.quorumkv.protocol.*;
import java.util.ArrayList;
import java.util.List;

final class RaftLog {
    private SnapshotState snapshot;
    private final List<LogEntry> entries;

    RaftLog(SnapshotState snapshot, List<LogEntry> entries) {
        this.snapshot = snapshot;
        this.entries = new ArrayList<>(entries);
    }

    SnapshotState snapshot() { return snapshot; }
    long firstIndex() { return snapshot.getIndex(); }
    long lastIndex() { return firstIndex() + entries.size(); }

    long term(long index) {
        if (index == firstIndex()) return snapshot.getTerm();
        if (index < firstIndex() || index > lastIndex()) return -1;
        return entry(index).getTerm();
    }

    LogEntry entry(long index) {
        return entries.get(offset(index));
    }

    private int offset(long index) {
        return Math.toIntExact(index - firstIndex() - 1);
    }

    long firstIndexOfTerm(long index) {
        long term = term(index);
        while (index > firstIndex() && term(index - 1) == term) index--;
        return index;
    }

    long lastIndexOfTerm(long wantedTerm) {
        for (long index = lastIndex(); index >= firstIndex(); index--) {
            long term = term(index);
            if (term == wantedTerm) return index;
            if (term < wantedTerm) break;
        }
        return -1;
    }

    List<LogEntry> from(long index, int maxEntries, int maxBytes) {
        int start = offset(index);
        int end = start;
        long bytes = 0;
        while (end < entries.size() && end - start < maxEntries) {
            int next = entries.get(end).getSerializedSize() + 8;
            if (end > start && bytes + next > maxBytes) break;
            bytes += next;
            end++;
        }
        return List.copyOf(entries.subList(start, end));
    }

    LogUpdate reconcile(AppendRequest request, long commitIndex) {
        long keep = request.getPrevIndex();
        List<LogEntry> incoming = request.getEntriesList();
        for (int i = 0; i < incoming.size(); i++) {
            LogEntry entry = incoming.get(i);
            if (term(entry.getIndex()) != entry.getTerm()) {
                if (keep < commitIndex) throw new IllegalStateException("Attempt to replace a committed entry");
                return LogUpdate.newBuilder().setKeepThrough(keep)
                        .addAllEntries(incoming.subList(i, incoming.size())).build();
            }
            if (!entry.equals(entry(entry.getIndex()))) {
                throw new IllegalStateException("Entries with equal term and index differ");
            }
            keep = entry.getIndex();
        }
        return null;
    }

    void update(LogUpdate update) {
        int keep = Math.toIntExact(update.getKeepThrough() - firstIndex());
        entries.subList(keep, entries.size()).clear();
        entries.addAll(update.getEntriesList());
    }

    List<LogEntry> suffix(SnapshotState replacement) {
        if (term(replacement.getIndex()) != replacement.getTerm()) return List.of();
        return List.copyOf(entries.subList(offset(replacement.getIndex() + 1), entries.size()));
    }

    void replace(SnapshotState replacement, List<LogEntry> suffix) {
        snapshot = replacement;
        entries.clear();
        entries.addAll(suffix);
    }
}
