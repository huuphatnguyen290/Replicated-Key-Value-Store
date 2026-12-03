# Raft consensus

The implementation follows Sections 5–8 of the [extended Raft paper](https://raft.github.io/raft.pdf). Five voters require a majority of three. The timer uses a monotonic clock and draws a fresh randomized delay when beginning an election, granting a vote, or accepting current leader traffic.

```mermaid
stateDiagram-v2
  [*] --> FOLLOWER
  FOLLOWER --> CANDIDATE: Election timeout
  CANDIDATE --> CANDIDATE: Split vote and timeout
  CANDIDATE --> LEADER: Three votes in the same term
  CANDIDATE --> FOLLOWER: Recognize a leader or newer term
  LEADER --> FOLLOWER: Observe a newer term
```

```mermaid
sequenceDiagram
  participant C as Candidate
  participant Disk as Candidate WAL
  participant A as Voter A
  participant B as Voter B
  C->>Disk: Force new term and self vote
  par Send RequestVote
    C->>A: Term and last log index and term
  and
    C->>B: Term and last log index and term
  end
  A-->>C: Grant after saving vote
  B-->>C: Grant after saving vote
  C->>Disk: Force current-term no-op
  C->>A: Replicate the no-op
  C->>B: Replicate the no-op
```

Log freshness compares the last term before the last index. A higher term supersedes the local term. A stale AppendEntries request never extends the election deadline. Election replies from an earlier candidacy cannot elect the node. The new leader appends a no-op in its term before it can authorize quorum reads.

```mermaid
sequenceDiagram
  participant Client
  participant L as Leader
  participant A as Follower A
  participant B as Follower B
  Client->>L: Write with stable request ID
  Note over L: Append and force the write batch
  par Replicate matching entries
    L->>A: AppendEntries
  and
    L->>B: AppendEntries
  end
  A-->>L: Durable match index
  B-->>L: Durable match index
  Note over L: Force commit marker and apply in order
  L-->>Client: Command result
  L->>A: Carry commit index in later replication
  L->>B: Carry commit index in later replication
```

A follower first compares the previous index and term. A mismatch can return the first index of the conflicting term or the next available index. The leader uses the conflict term when it appears in its own log and otherwise jumps to the follower's hint. The follower never truncates a committed entry. Entries with matching term and index must contain the same command.

Each voter has one data replication RPC in flight. The leader advances commit to the median match index only when that entry is from its current term. Inherited entries become committed as part of the resulting prefix. The follower advances at most through the last entry matched by the incoming RPC, then applies in index order. An installable snapshot can supply an earlier committed prefix when the leader has compacted it.

| Safety property | Enforced by | Test evidence |
| --- | --- | --- |
| Election Safety | Persisted vote per term, majority intersection, and term checks on replies | Seeded reorder and duplicate schedules and vote restart test |
| Leader Append-Only | New entries append after the current last index, and suffix repair happens in follower handling | Divergent isolated-leader recovery |
| Log Matching | Previous-index and term validation before incoming entries and matching boundary before snapshot suffix retention | Log unit tests and partition convergence |
| Leader Completeness | A candidate needs a fresh log, and leaders commit via a current-term entry | Current-term commitment test and crash recovery |
| State Machine Safety | Only committed prefixes apply, and every command executes deterministically | Applied value checks after faults and history checking |

The protocol assumes stable identities, trusted peers, and a filesystem that honors force and atomic publication. Five members may tolerate two unavailable voters. A disconnected minority cannot confirm leadership for linearizable reads or commit new writes.
