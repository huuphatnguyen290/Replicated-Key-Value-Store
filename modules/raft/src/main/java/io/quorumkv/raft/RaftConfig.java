package io.quorumkv.raft;

import java.time.Duration;
import java.util.List;
import java.util.Set;

public record RaftConfig(String id, List<String> voters, Duration heartbeat, Duration electionMin,
                         Duration electionMax, Duration tick, int appendEntries, int appendBytes,
                         int maxPending, int snapshotEntries, int snapshotBytes) {
    public RaftConfig {
        voters = List.copyOf(voters);
        if (voters.size() != 5 || Set.copyOf(voters).size() != 5 || !voters.contains(id)
                || voters.stream().anyMatch(voter -> !voter.matches("[a-zA-Z0-9_-]{1,32}"))) {
            throw new IllegalArgumentException("Exactly five unique voter IDs, including self, are required");
        }
        if (tick.isZero() || tick.isNegative() || heartbeat.compareTo(tick) < 0
                || electionMin.compareTo(heartbeat.multipliedBy(2)) <= 0
                || electionMax.compareTo(electionMin) <= 0 || appendEntries < 1
                || appendBytes < 1024 || appendBytes > 32 * 1024 * 1024
                || maxPending < 1 || snapshotEntries < 1 || snapshotBytes < 1024
                || snapshotBytes > 512 * 1024 * 1024) {
            throw new IllegalArgumentException("Invalid Raft timing or resource limits");
        }
    }

    public List<String> peers() {
        return voters.stream().filter(voter -> !voter.equals(id)).toList();
    }

    public int majority() {
        return voters.size() / 2 + 1;
    }
}
