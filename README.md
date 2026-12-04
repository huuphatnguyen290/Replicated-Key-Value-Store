# QuorumKV

QuorumKV is a replicated key-value store built in Java 21 with Raft, gRPC, and a durable write-ahead log. Five independent servers can tolerate two unavailable voters as long as three can communicate. The project includes a Java SDK, CLI, a Docker fault lab, and Prometheus and Grafana monitoring.

## Run locally

Install Docker with Compose v2, a Java 21 JDK, and Maven 3.9.

```sh
docker compose up -d --build --wait
mvn -B -ntp clean package
java -jar modules/tools/target/tools-0.1.0-SNAPSHOT-all.jar status
```

The same commands run in PowerShell. The five public endpoints are on loopback ports `50051`–`50055`. Metrics are on `9101`–`9105`. Each member has its own named volume. `docker compose down` stops the cluster and retains those volumes.

```sh
./scripts/kvctl.sh put user:1001 Ryan
./scripts/kvctl.sh get user:1001
./scripts/kvctl.sh cas user:1001 Ryan Alex
./scripts/kvctl.sh exists user:1001
./scripts/kvctl.sh delete user:1001
./scripts/kvctl.sh leader
```

Use `java -jar modules/tools/target/tools-0.1.0-SNAPSHOT-all.jar` before the same subcommands on Windows. `batch FILE` accepts tab-separated operations. `@hex:` and `@base64:` accept binary data, and `@missing` expresses an absent CAS expectation.

## How it works

```mermaid
flowchart LR
  Client[SDK or CLI] --> GRPC[Public gRPC endpoints]
  GRPC --> Leader[Current leader]
  Leader <-->|Raft peer gRPC| Q[Four independent followers]
  Leader --> A[(Leader WAL and snapshot)]
  Q --> B[(One volume per follower)]
  Leader --> M[Prometheus and Grafana]
  Q --> M
```

- **Election and replication.** Voters persist term and vote before granting a vote. The leader appends a current-term no-op and batches outgoing log entries. It acknowledges mutations only after majority durability, commitment, and local application. Divergent uncommitted suffixes are repaired after a leader change. [Raft design](docs/RAFT_CONSENSUS.md)
- **Consistency.** GET and EXISTS use quorum-confirmed read rounds. A former leader can't return a successful linearizable read from an isolated minority. CAS and batches execute inside the deterministic state machine. The SDK uses stable request IDs across retries. [Consistency model](docs/CONSISTENCY_MODEL.md)
- **Storage.** Segmented Java NIO WAL files use CRC32C frames and forced writes. An atomic generation pointer publishes checkpoints. Snapshot transfer lets a lagging follower restore a compacted prefix and resume ordinary log replication. [Storage design](docs/STORAGE_ENGINE.md)
- **API.** The public gRPC service accepts UTF-8 keys and arbitrary bytes. The peer service uses a separate listener and supports separate credentials. [Wire protocol](docs/GRPC_PROTOCOL.md)

## Verify, break, and observe

```sh
mvn -B -ntp verify
./scripts/test-faults.sh
docker compose --profile monitoring up -d
```

On Windows, run `powershell -NoProfile -ExecutionPolicy RemoteSigned -File scripts/test-faults.ps1`. The tests run a separate fault cluster with directed Toxiproxy links and check majority loss, leader crashes, minority reads, streamed snapshots, history consistency, and full restart. [Fault lab](docs/FAULT_INJECTION.md)

The monitoring profile provisions the **QuorumKV cluster** Grafana dashboard at loopback port 3000 and exposes Prometheus on port 9090. [Configuration and monitoring](docs/OPERATIONS.md)

The best of three five-minute durability trials delivered **7,241 successful ops/sec at 42.1 ms p99** with 100 concurrent clients and 80% linearizable reads. Across the trials, throughput ranged from 6,173 to 7,241 ops/sec and p99 from 42.1 to 86.3 ms. The 12,000 ops/sec and 8 ms p99 targets were unmet. [Raw benchmark results and reproduction commands](docs/BENCHMARKS.md)

## Repository guide

- [Architecture](docs/ARCHITECTURE.md)
- [Java SDK and node configuration](docs/OPERATIONS.md)
- [Learning guide](docs/LEARNING_GUIDE.md)
- [30 technical interview questions](docs/INTERVIEW.md)
- [Verification and delivery report](docs/DELIVERY.md)

QuorumKV is designed for a trusted local environment. It uses fixed membership and an in-memory map. Long-lived deployments need a bounded client-session retention policy, authenticated certificate lifecycle management, and storage monitoring. The implementation bounds one snapshot transfer per node and currently checkpoints through the same serialized durability boundary as WAL updates.
