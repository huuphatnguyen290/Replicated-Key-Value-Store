# QuorumKV delivery report

QuorumKV runs a durable, fixed five-voter Java 21 cluster over gRPC. It implements leader election, term and vote persistence, batched replication, conflict repair, current-term commitment, and quorum-confirmed reads. The API exposes binary key-value mutations, atomic batches, CAS, presence checks, and node status. The Java SDK reuses channels, retries with stable request IDs, and propagates cancellation. Prometheus scrapes each node and Grafana shows live cluster metrics.

## Repository and protocol

The Maven reactor contains `protocol`, `engine`, `raft`, `server`, `client`, `tools`, and `microbench`. Docker Compose starts one JVM and one storage volume per voter. The public gRPC listener is separate from the authenticated internal Raft listener. Toxiproxy intercepts the twenty directed peer routes. [Architecture](ARCHITECTURE.md)

The consensus mailbox orders writes, log repair, elections, and read rounds. Durable acknowledgments wait for the WAL executor. Majority replication and a current-term entry establish commitment. After local apply, the leader can acknowledge the mutation. Read rounds associate gRPC responses with a captured read context and applied index. Snapshot installation atomically replaces the committed prefix and retains a matching suffix. [Raft design](RAFT_CONSENSUS.md) · [Consistency model](CONSISTENCY_MODEL.md) · [Storage engine](STORAGE_ENGINE.md)

## Verification

| Check | Result |
| --- | --- |
| Clean Maven verification | 41 unit, simulated Raft, SDK, and gRPC stream tests passed |
| Independent Docker JVMs | Five healthy voters, separate persistent volumes, real gRPC peer traffic |
| Compose fault verification | 8 additional scenarios passed |
| Leader crash | Replacement observed in 519.3 ms, a write completed after 529.8 ms |
| Acknowledged-write audit | 38 successful writes read back, 0 lost, 0 unknown in the audit |
| Snapshot catch-up | Installation observed 2,413.0 ms after `docker compose start` returned, suffix verified at 2,419.4 ms |
| Bounded linearizability | 18 recorded gRPC operations checked, 0 detected violations |
| Full restart | Values and prior request outcomes recovered |

Failover and snapshot measurements include polling and client-visible reconnection. The snapshot measurement starts after the Compose start command returns. Snapshot JVM-local encode/decode smoke results for 10,000 keys were 536.8 and 579.3 µs/op respectively. The smoke test used one JMH fork and one measured iteration. [Fault timings and JMH summary](../benchmarks/results/final-faults) · [Recorded operation history](../benchmarks/histories/compose-concurrent-20261204.csv)

## Performance

The best full durability run delivered **7,240.50 successful operations per second** with **10.14 ms p50, 20.58 ms p95, and 42.07 ms p99**. It served 5,791.51 reads/sec and 1,448.99 writes/sec, with zero final RPC errors in that trial. The three runs used 100 concurrent clients, 80% linearizable reads, 128-byte values, 100,000 possible keys, 60 seconds of warm-up, and 300 measured seconds per trial. The 12,000 ops/sec and 8 ms p99 goals were unmet.

The highest observed five-voter throughput was 18,273.23 successful ops/sec at 118.82 ms p99 in a separate four-second diagnostic with 500 clients. The [diagnostic matrix](../benchmarks/results/sweep-20261204/results.csv) contains 24 cases, including one- and three-voter comparisons, value sizes, batching, and rate-controlled load.

Across the full trials, the highest node sample used 258.85% CPU and the highest node memory sample was 648.6 MiB. The highest corresponding client samples were 258.95% CPU and 201.5 MiB. Docker statistics use 100% for approximately one logical CPU. The initial profile traced measurable work through Raft scheduling, protobuf serialization, WAL framing, and garbage collection. [Raw benchmark runs and environment](BENCHMARKS.md)

## Launch

```sh
docker compose up -d --build --wait
mvn -B -ntp clean verify
java -jar modules/tools/target/tools-0.1.0-SNAPSHOT-all.jar status
docker compose --profile monitoring up -d
```

## Scope and engineering trade-offs

The normal cluster uses five fixed voters and assumes trusted peers and persistent, correctly attached storage. Separate one- and three-voter lab deployments use fresh storage for comparison. The implementation retains deduplication outcomes for the life of the data and transfers snapshots with a bounded in-memory receive buffer. It serializes checkpoint publication with WAL updates. Snapshot work and the single consensus mailbox can contribute to tail latency under load.

Useful next steps include replicated client-session expiration, an independently scheduled checkpoint writer, and pipelined follower replication with explicit ordering. Pre-vote would improve availability under some persistent one-way network failures. The monitoring interface is Grafana. The optional React explorer and fault dashboard remain outside this delivery.

## Evidence-backed résumé bullets

- Built a five-node Java and gRPC key-value store with Raft leader election, durable majority replication, and quorum-confirmed reads.
- Verified partition safety, crash recovery, and streamed snapshot catch-up with 8 Docker fault tests and a bounded checker for concurrent gRPC histories.
- Measured 7,241 successful ops/sec at 42.1 ms p99 in the best five-minute durable run, with recorded HDR histograms, JVM profiling, and container resource samples.
