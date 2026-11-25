package io.quorumkv.raft;

public final class RaftUnavailable extends RuntimeException {
    private final String leader;
    private final boolean overloaded;

    private RaftUnavailable(String message, String leader, boolean overloaded) {
        super(message);
        this.leader = leader;
        this.overloaded = overloaded;
    }

    static RaftUnavailable notLeader(String leader) {
        return new RaftUnavailable("Request requires the current leader", leader, false);
    }

    static RaftUnavailable overload() {
        return new RaftUnavailable("Node request capacity reached", "", true);
    }

    static RaftUnavailable stopped() {
        return new RaftUnavailable("Node is stopped or storage is unavailable", "", false);
    }

    public String leader() {
        return leader;
    }

    public boolean overloaded() {
        return overloaded;
    }
}
