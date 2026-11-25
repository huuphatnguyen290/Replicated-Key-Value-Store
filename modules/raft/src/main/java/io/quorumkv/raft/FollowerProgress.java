package io.quorumkv.raft;

final class FollowerProgress {
    long next;
    long match;
    long sentAt;
    boolean inFlight;
    boolean snapshotting;
    boolean probing;
    long readContext;

    FollowerProgress(long next) {
        this.next = next;
    }
}
