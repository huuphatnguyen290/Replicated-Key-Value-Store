# Fault injection

Docker Compose creates twenty directed peer links on Toxiproxy. Each pair of distinct voters has its own link named `nSOURCE-nTARGET`. Client endpoints remain reachable during a peer partition, so the tests can address an isolated former leader directly. The proxy administration listener is published on loopback for local experiments.

## Run the fault suite

```sh
./scripts/test-faults.sh
```

```powershell
powershell -NoProfile -ExecutionPolicy RemoteSigned -File scripts/test-faults.ps1
```

The suite runs a separate project on ports 51051–51055 with a 32-entry checkpoint threshold. It leaves its data volumes intact when containers are removed. It captures a concurrent history in `modules/tools/target/compose-history.csv`.

| Scenario | What the test verifies |
| --- | --- |
| Follower outage and snapshot recovery | Leader compacts while a follower is offline. The follower installs the snapshot, applies the suffix, and reports the committed value. |
| Leader crash | A kill during writes causes election and client recovery. An acknowledgment audit reads unique keys back from the replacement leader. |
| Two failures | Three connected voters still read and write. |
| Majority loss | Direct reads and writes to the original leader fail or time out. Bringing back quorum restores operation. |
| 3–2 partition | Majority commits a new value. Minority cannot return a successful quorum read or durable write. |
| Isolated former leader | Four connected voters replace the old leader and reconcile it after healing. |
| 50, 100, and 250 ms delay with jitter | A delayed directed link leaves alternative followers available. The test reads back the acknowledged mutation. |
| Connection timeout toxic | A blocked directed link does not erase a previous acknowledged decision. |
| Full restart | Values and original request outcomes recover from persistent state. |
| Concurrent history | Eighteen real gRPC mutations and reads pass the bounded register and CAS checker. |

JUnit also exercises seeded message reorder, drop, and duplication. A separate test terminates a partial gRPC snapshot stream and verifies a successful retry. Delay tests model byte-stream latency and interruption. Toxiproxy does not directly emulate raw TCP packet loss.

## Manual experiments

```sh
docker compose stop node-2
docker compose start node-2
./scripts/kill-leader.sh
./scripts/partition-cluster.sh 4 5
./scripts/heal-cluster.sh
./scripts/fault.sh isolate 1
./scripts/fault.sh latency 1 3 100 15
./scripts/fault.sh clear-latency 1 3
./scripts/fault.sh restart-all
```

```powershell
powershell -NoProfile -ExecutionPolicy RemoteSigned -File scripts/fault.ps1 -Action partition -From 4 -To 5
powershell -NoProfile -ExecutionPolicy RemoteSigned -File scripts/fault.ps1 -Action heal
```

Run `kvctl status` to see term, role, commits, applied state, and the checkpoint boundary. A minority former leader can keep reporting its old role until the newer term reaches it. Check actual RPC results to measure availability.
