# 30 technical interview questions and answers

## Java, networking, and RPC

### 1. Why separate the consensus executor from the disk executor?

A single consensus owner can update term, role, indices, and outstanding requests together. Running `force(true)` on a second executor keeps the consensus thread from sleeping in a filesystem call and gives the implementation one place to enforce durable ordering. A completion event transfers control back to the consensus mailbox, which defers dependent transitions until the operation is durable. The serialized dependency can still add latency when the storage path slows.

### 2. How do JDK futures and async gRPC callbacks preserve correctness?

A network completion carries data back to the owner executor. Before it updates election or follower progress, the owner compares the reply term and the sending term with the current state. A reply from a retired leader tenure may still carry evidence of a higher term, yet it cannot advance replication in the new tenure.

### 3. What can go wrong with an unbounded queue during a partition?

RPCs continue arriving while writes and read confirmations stall. A queue that retains every submission consumes memory and exposes requests to growing wait times. QuorumKV uses admission permits and retains a permit until both the future and its mailbox admission are finished. Releasing on cancellation alone would leave deferred work unbounded.

### 4. What is the difference between a TCP connection, an HTTP/2 stream, and a gRPC channel?

A TCP connection carries an ordered byte stream. HTTP/2 multiplexes independently framed logical streams over that connection. A gRPC channel routes calls and manages connectivity and reconnection. A channel can be reused even when an underlying connection changes.

### 5. Why use protobuf message presence for bytes?

Stored empty bytes are a legitimate value. GET uses an optional bytes field to keep missing distinct from empty. CAS similarly uses omitted expected bytes for an absent key, and present empty bytes for an existing empty value. Presence prevents the wire default from silently changing operation semantics.

### 6. How can protobuf messages evolve while data remains on disk?

Preserve existing field numbers and meanings. Add fields with new numbers and make readers tolerate old representations. The deduplication migration adds an ID and fingerprint while retaining support for snapshots containing the original command. Rolling mixed-version clusters require a separate compatibility analysis because old binaries may ignore semantics provided by the new fields.

### 7. What does DEADLINE_EXCEEDED mean for a mutation?

The caller did not receive success in time. The leader might never have accepted it, or it might have committed before the response was lost. Retrying the identical command with its original identity lets the replicated state machine return the stored outcome if it already executed.

## Raft and replicated state

### 8. Why does a cluster of five tolerate two unavailable voters?

Every operation that needs consensus must obtain three voters. Three remain after two fail, assuming the survivors can communicate. Two different majorities always intersect, so a durable decision has evidence in any later majority. This assumes the crashing voters respect the durable vote and log protocol when they return.

### 9. What would break if a candidate compared only log length?

A follower holding an older-term suffix could vote for a longer, older candidate and allow loss of a more recent committed prefix. Raft compares last term first and breaks ties using last index. Together with vote persistence and the current-term commitment rule, that ordering supports Leader Completeness.

### 10. Why persist term and vote before responding?

A crash can erase volatile memory. If a node grants a vote and loses that decision before restart, it could grant another vote in the same term. Two candidates might then both be able to count a majority. Hard-state changes are forced before corresponding replies.

### 11. What does the election timer do?

A follower usually hears from the leader before its deadline. If the deadline passes, it tries a new term and sends vote requests. Randomized retries reduce repeated ties. A higher term indicates an obsolete election or leadership claim. Lower-term heartbeats do not restart the timer.

### 12. What are `nextIndex` and `matchIndex`?

A leader guesses which entry a follower needs next and separately tracks which prefix that follower durably confirmed. On conflict it adjusts the next attempt. The match index is durable progress evidence used for commitment and does not fall when an ordinary replication attempt fails.

### 13. What does a conflict term buy over decrementing the next index?

A follower reports the first index of a conflicting term. A leader that has that term can jump to the end of its own copies of that term. Otherwise it uses the follower's index hint. One failed RPC can skip a run of entries instead of probing each index.

### 14. Why can't a leader directly commit inherited entries by replica count?

An earlier-term entry can transiently appear on a majority without having the ordering protection of a current-term commit, as shown by Figure 8 of the Raft paper. A leader instead commits a replicated entry from its own term. The prior prefix then becomes committed as a consequence of log matching and leader election rules.

### 15. What does the new leader's no-op accomplish?

It gives the new leader a current-term entry to replicate even if clients are idle. Committing it commits the inherited safe prefix and supplies the current-term prerequisite for ReadIndex. The empty command leaves the key-value state unchanged.

### 16. Why keep append, replicate, commit, and apply as separate stages?

Append assigns a local ordered position. Replication provides durable acknowledgments from peers. Commitment determines the agreed prefix, and apply runs the command against prior committed state. CAS can return its final decision only after apply. A local append can disappear after a leadership change.

### 17. How does the system prevent a stale leader from answering GET?

A read first waits for a committed entry in the leader's term. The read round then solicits new confirmations that carry its context. A minority leader cannot intersect a majority of current-term confirmations. The local state must also be applied through the captured read index before the read returns.

### 18. Where does an atomic CAS batch evaluate its conditions?

During deterministic application on every node. A batch stages effects in a temporary map and each later mutation sees earlier staged effects. A failed CAS returns a mismatch before publishing any change. The log orders the whole batch at one index.

### 19. Why can a quorum read safely return a newer applied value?

Its captured read index is a lower bound. Quorum confirmation establishes a point during the read at which leadership was valid, and commands applied by the owner are ordered. If a concurrent write applies while the read is in progress, the read can be placed after that write. It still respects writes completed before its invocation.

### 20. How do you handle a 3–2 split containing the original leader on the minority side?

The majority elects a higher-term leader and can commit new operations. The original leader may keep its local role and receive public requests, but it cannot complete write or read confirmation. After healing, higher-term traffic makes the old leader step down and matching checks repair its uncommitted suffix.

## Storage, testing, and performance

### 21. How does the WAL distinguish a torn tail from corruption?

Frames carry magic, length, complemented length, and a CRC32C payload checksum. EOF inside an otherwise plausible final frame may indicate a torn append. A malformed complete frame, bad CRC, or EOF within a sealed segment is treated as corruption and prevents recovery.

### 22. Why persist a commit watermark?

It tells restart which durable entries are safe to replay. Some entries survive a crash even though they were never committed. An intact node starts as a follower, applies only the durable committed prefix, and learns later commit progress from Raft.

### 23. How does atomic snapshot publication survive process termination?

A node writes and forces a new generation before the pointer changes. In Linux it also forces the relevant directory metadata. A crash before publication leaves the previous generation selected. A crash after publication leaves a complete new generation selected, even if obsolete files still exist.

### 24. Why does a snapshot include the last included term?

The receiver uses index and term together to establish whether its retained suffix follows the same prefix. A matching index with a different term cannot anchor that suffix. With a match, later log entries can still be valid and be retained for normal reconciliation.

### 25. How can exactly-once behavior be approximated over an at-least-once transport?

Give each logical mutation a stable identity and execute it at most once within the replicated state machine. Keep the result so repeat calls receive the original decision. This scope is the retained request identity and state, and persistent client IDs must avoid reusing sequences for different operations.

### 26. What does the linearizability checker search?

It decomposes independent register operations by key and tries sequential executions that respect observed real-time precedence. Each candidate must reproduce read results and CAS outcomes. An unknown write may have executed or may be absent. The checker distinguishes a legal history, a contradiction, and exhausted search bounds.

### 27. Why combine deterministic simulation with Docker fault tests?

Simulations efficiently exercise delayed, duplicated, and reordered messages under repeatable seeds. They can assert term and suffix invariants at precise moments. Docker tests exercise independent processes, real networking, fsync behavior, interrupted endpoints, and lifecycle recovery. Either layer alone leaves important behaviors untested.

### 28. How should latency percentiles and throughput be reported together?

Use the same measured interval and workload. Retain counts, end-to-end histograms, and error totals. Merge histograms before calculating aggregate percentiles. Distinguish successes per second from attempted load, and record concurrency, duration, placement, hardware, and durability settings.

### 29. How would you find a bottleneck when throughput is low and p99 is high?

Start with request count, queue depth, role churn, and replication lag. Compare leader and follower CPU, garbage collection, WAL time, and socket behavior. Sample the JVM with JFR under comparable load. Make one justified change where possible, rerun, and verify failure behavior stayed correct.

### 30. Where would you optimize this implementation next?

Use measurements to decide between snapshot contention, protobuf allocations, and read-round queueing. Background snapshot publication could shorten pauses if a carefully ordered write path kept the capture and installation boundaries consistent. Multiple outstanding replication RPCs could improve throughput, but would require generation-aware progress accounting. Any change should preserve the original commit and read quorum conditions.
