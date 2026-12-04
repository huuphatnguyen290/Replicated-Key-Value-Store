# Consistency and retries

Successful mutations are linearizable. The leader acknowledges after durable majority replication, advancement through a current-term entry, and local application. Each atomic batch has one log index and can depend on earlier mutations in that batch.

Default reads and EXISTS use a ReadIndex-style quorum round. On election the leader first commits a no-op in its new term. A round captures a committed index and batches requests that were already waiting when it starts. A follower reply can count only when it is from the current term, confirms log consistency, and echoes the specific read context. Three votes including the leader confirm the round. The leader returns values from state applied through at least the captured index.

```mermaid
sequenceDiagram
  participant Client
  participant L as Leader
  participant A as Follower A
  participant B as Follower B
  Client->>L: Get
  Note over L: Capture commit index after a current-term commit
  par Send one read context
    L->>A: AppendEntries for read round
  and
    L->>B: AppendEntries for read round
  end
  A-->>L: Confirm matching prefix and context
  B-->>L: Confirm matching prefix and context
  Note over L: Read from state applied through captured index
  L-->>Client: Value and applied index
```

A local stale read explicitly skips quorum confirmation and can observe an earlier applied state. Use it to inspect follower catch-up. Public status and leader discovery are also advisory.

```mermaid
flowchart LR
  subgraph Majority
    A[Node 1] <--> B[Node 2]
    B <--> C[Node 3]
    C <--> A
  end
  subgraph Minority
    D[Former leader] <--> E[Node 5]
  end
  Majority -. Blocked peer links .- Minority
```

With a 3–2 partition, the majority can elect and commit while the minority cannot meet the read or write quorum. Once traffic resumes, uncommitted divergent entries can be overwritten. A valid normal request that times out still has an **unknown outcome**. Applications that retry a logical write should retain the request ID and send the original payload. A request that rejected validation has a definite outcome. The SDK reuses IDs for its own retries, and callers can provide IDs for retries spanning SDK calls or process restarts.

The bounded history checker models independent binary-valued registers for GET, PUT, DELETE, and CAS. A completed operation must precede a later invocation. An unknown mutation may be omitted or take effect after its invocation without a known completion bound. Search exhaustion returns an inconclusive verdict. Multi-key batches are tested for atomicity separately. The checker does not prove linearizability for executions outside its recorded histories.
