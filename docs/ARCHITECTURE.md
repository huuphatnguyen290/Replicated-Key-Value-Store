# Architecture

QuorumKV runs five fixed Raft voters. Each voter is an independent JVM with its own storage directory. Clients reuse one gRPC channel per configured endpoint. Each node publishes a public key-value listener and a separate internal Raft listener. Compose routes internal peer traffic over individually controlled Toxiproxy links.

```mermaid
flowchart LR
  App[Application or kvctl] --> SDK[Java client SDK]
  SDK --> N1[Node 1]
  SDK --> N2[Node 2]
  SDK --> N3[Node 3]
  SDK --> N4[Node 4]
  SDK --> N5[Node 5]
  N1 <--> Links[Directed peer gRPC links]
  N2 <--> Links
  N3 <--> Links
  N4 <--> Links
  N5 <--> Links
  N1 --- D1[(Volume 1)]
  N2 --- D2[(Volume 2)]
  N3 --- D3[(Volume 3)]
  N4 --- D4[(Volume 4)]
  N5 --- D5[(Volume 5)]
  Prom[Prometheus] --> N1
  Prom --> N2
  Prom --> N3
  Prom --> N4
  Prom --> N5
  Grafana --> Prom
```

| Module | Responsibility |
| --- | --- |
| protocol | Versioned protobuf messages, public and internal gRPC stubs, journal records |
| engine | State-machine commands, request limits, checksummed segments, checkpoint recovery |
| raft | Clock-driven elections, the replication protocol, quorum reads, and the consensus mailbox |
| server | Netty gRPC listeners and transport, authentication, TLS, metrics, and process lifecycle |
| client | Reusable Java SDK with stable request identities and bounded redirects and retries |
| tools | CLI, mixed-workload generator, operation histories, and Docker fault tests |

The consensus mailbox owns the role, term in use, leader identity, replicated log, follower progress, pending requests, and applied state. A second single-writer executor owns NIO file channels. Disk operations turn into completion events before dependent messages are processed. The mailbox defers transitions while a durable operation is outstanding, so no reply can observe half of a term or log transition. Outbound RPCs are asynchronous. Every replication completion checks its sending term before changing follower progress.

The state machine stores immutable byte strings and processes commands in log order. One command can contain an atomic list of mutations. Request deduplication state belongs to the state machine and is included in snapshots.

Processes are crash-fault tolerant under normal filesystem durability guarantees. Ports and credentials are configured independently of Raft voter IDs. No automatic membership changes, cross-cluster federation, sharding, or multi-tenant access control are implemented.
