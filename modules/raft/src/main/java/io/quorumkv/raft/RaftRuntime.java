package io.quorumkv.raft;

import io.quorumkv.engine.Journal;
import io.quorumkv.protocol.JournalRecord;
import java.util.List;

interface RaftRuntime {
    long now();
    void dispatch(Runnable action);
    void write(List<JournalRecord> changes, Runnable durable);
    void checkpoint(Journal.Image image, Runnable durable);
    default void event(String name, long term, long index) { }
}
