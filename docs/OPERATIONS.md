# SDK, configuration, and monitoring

## Java SDK

```java
import com.google.protobuf.ByteString;
import io.quorumkv.client.Endpoint;
import io.quorumkv.client.KvClient;

try (var client = KvClient.connect(Endpoint.localhost())) {
    var id = client.nextRequestId();
    KvClient.await(client.putAsync(id, "user:1001", ByteString.copyFromUtf8("Ryan")));
    var value = client.get("user:1001");
    if (value.hasValue()) {
        System.out.println(value.getValue().toStringUtf8());
    }
}
```

Applications can pass a caller-managed request ID to resume an interrupted mutation from another process. The SDK keeps one channel per member, learns the leader from successful responses and redirects, backs off with jitter, and bounds the number and duration of attempts. For a CLI configured outside the default Compose ports, set `QKV_ENDPOINTS` to comma-separated `id=host:port` values.

## Node settings

Environment variable names use the `QKV_` prefix.

| Variable | Default | Purpose |
| --- | --- | --- |
| NODE_ID, PEERS | `node-1`, four required peer targets | Stable voter identity and directed peer endpoints |
| VOTERS | 5 | Static size. Separate experimental deployments accept 1 or 3 with fresh volumes. |
| CLIENT_BIND, RAFT_BIND, METRICS_BIND | `127.0.0.1` outside Compose | Bind each listener independently |
| CLIENT_PORT, RAFT_PORT, METRICS_PORT | 50051, 7001, 9101 | Ports inside a node |
| DATA | `data/<node-id>` | One durable directory per node |
| HEARTBEAT_MS, ELECTION_MIN_MS, ELECTION_MAX_MS | 50, 250, 500 | Monotonic Raft timers |
| TICK_MS, PEER_DEADLINE_MS | 1, 150 | Scheduling tick and unary Raft RPC deadline |
| SNAPSHOT_DEADLINE_MS, REQUEST_DEADLINE_MS | 15000, 1200 | Transfer and public request deadlines |
| APPEND_ENTRIES, APPEND_BYTES | 128, 2097152 | Replication batch targets |
| KEY_BYTES, VALUE_BYTES, REQUEST_BYTES | 1024, 1048576, 2097152 | UTF-8 key, value, and request limits |
| BATCH_SIZE, MAX_PENDING | 128, 1024 | Batch length and node admission |
| MAX_UNCOMMITTED_BYTES | 33554432 | Upper byte bound on queued payloads and the leader's uncommitted suffix |
| SEGMENT_MIB, SNAPSHOT_ENTRIES, SNAPSHOT_BYTES | 64, 10000, 134217728 | Segment target, applied-entry interval, and transfer limit |
| CLIENT_TOKEN, RAFT_TOKEN | Empty outside Compose | Separate bearer credentials with optional `_FILE` variants |
| CLIENT_TLS_CERT, CLIENT_TLS_KEY, CLIENT_TLS_CA | Unset | PEM server certificate, key, and client trust |
| RAFT_TLS_CERT, RAFT_TLS_KEY, RAFT_TLS_CA | Unset | Peer listener and channel TLS settings |

Compose also accepts node CPU, memory, JVM options, and per-node host port overrides. Each initialized volume records its voter ID and fixed membership. Keep it attached to that voter throughout its lifetime. Treat the bundled peer token and Grafana access as local demonstration settings. Set your own credentials and transport security for networks outside that scope.

## Monitoring

```sh
docker compose --profile monitoring up -d
```

- Grafana at `http://127.0.0.1:3300` provisions the QuorumKV cluster dashboard. Set `QKV_GRAFANA_PORT` to change the host port.
- Prometheus at `http://127.0.0.1:9090` scrapes all five processes.
- `/healthz` describes local process availability. Use a linearizable request to check cluster quorum.
- `/metrics` includes operation rate and latency, role and term, elections, replication and applied indices, lag, snapshots, WAL transactions, queue depth, active connections, JVM heap, and GC.
- Metrics use bounded dimensions such as role, peer, operation, and outcome. Request IDs belong in the debug log.

## Recovering a process

```sh
docker compose restart node-3
docker compose logs --tail 100 node-3
```

A restarted process reopens the same volume, checks its journal, and starts as a follower. On a corruption error, retain a copy of the volume and keep that voter offline. Resume the original identity only with intact durable Raft state. Reintroducing a wiped voter would discard its previous votes and log, which can break quorum safety. This fixed-membership deployment requires recovery of the original storage or creation of a separate new cluster from independently verified data.
