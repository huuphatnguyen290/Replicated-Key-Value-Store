# Benchmarks

The acceptance experiment ran five separate Java processes with durable WAL synchronization and Raft majority commitment. Each of three trials started from fresh Compose volumes and used 100 concurrent clients, 80% linearizable reads, 20% durable writes, uniform access across 100,000 possible UTF-8 keys, and 128-byte values. Warm-up ran for 60 seconds and measurement for 300 seconds. Throughput and latency come from the same interval.

The client ran on the same Docker network as the node processes. It paced a closed-loop workload to a ceiling of 12,000 operations per second. Each worker kept one operation active. Throughput counts successful responses, including reads of absent keys. The HDR histograms measure end-to-end latency for successful operations, including SDK routing and retry time. Errors are counted separately. Closed-loop backpressure reduces offered load during slow periods.

The program can also run rate-controlled open-loop tests. With `--mode open --target-ops N`, the scheduler offers requests according to the intended clock. Latency starts at the intended dispatch time. It counts offers rejected by the concurrency bound, offers missed before the measurement cutoff, RPC failures, retries, and writes with unknown outcomes. Open-loop and closed-loop values should be interpreted with their recorded load model.

## Acceptance results

| Trial | Successful ops/sec | Reads/sec | Writes/sec | p50 | p95 | p99 | RPC errors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| [42](../benchmarks/results/acceptance-20261204-1/summary.json) | 6,173.12 | 4,939.03 | 1,234.09 | 10.58 ms | 22.79 ms | 65.21 ms | 500 |
| [43](../benchmarks/results/acceptance-20261204-2/summary.json) | 7,240.50 | 5,791.51 | 1,448.99 | 10.14 ms | 20.58 ms | 42.07 ms | 0 |
| [44](../benchmarks/results/acceptance-20261204-3/summary.json) | 6,380.75 | 5,104.62 | 1,276.13 | 10.53 ms | 25.38 ms | 86.31 ms | 0 |

The best five-minute run delivered **7,240.50 successful ops/sec at 42.07 ms p99**. None of the trials met either acceptance threshold. Throughput varied from 6,173.12 to 7,240.50 ops/sec, and p99 from 42.07 to 86.31 ms. The 500 errors in the first trial were deadline expirations. Their individual write outcomes were outside the scope of that recorded workload. The acknowledged-write audit and history checker run separately in the fault suite.

The highest observed node CPU sample was 258.85% of one logical CPU. The highest observed node memory sample was 648.6 MiB. Client peaks were 258.95% and 201.5 MiB. Peaks are periodic Docker samples and may occur in different intervals or trials.

These trials measured the performance revision with WAL frame gathering, compact request outcomes, and checkpoint scheduling under sustained load. Later review changes hardened disk metadata and voter identity and added open-loop instrumentation. The shorter diagnostic sweeps exercise the later image separately.

## Diagnostic sweeps

The sweeps used 2 seconds of warm-up and 4 measured seconds per case. The [24-case matrix](../benchmarks/results/sweep-20261204/results.csv) covers 1–500 concurrent clients, read shares from 0% to 95%, values from 64 bytes to 16 KiB, three static replication factors, batching, and open-loop load. Per-case histograms and container CPU, memory, network, and block-I/O samples are in the same directory.

| Diagnostic | Successful ops/sec | p99 |
| --- | ---: | ---: |
| Maximum tested five-voter throughput, 500 clients | 18,273.23 | 118.82 ms |
| 95% read mix, 100 clients | 10,672.25 | 14.80 ms |
| 16 KiB values, 100 clients | 2,649.01 | 97.12 ms |
| One voter, 30 clients | 7,932.66 | 8.02 ms |
| Three voters, 30 clients | 3,080.45 | 16.41 ms |
| Five voters, 30 clients | 3,056.74 | 22.82 ms |
| Write-only, 25 clients, batching enabled | 1,077.84 | 468.19 ms |
| Write-only, 25 clients, one entry per append | 226.63 | 123.34 ms |
| Open-loop offer rate of 12,000/sec, concurrency cap 100 | 4,394.99 | 1,028.13 ms |

The open-loop run rejected 30,352 of 48,000 offers at the concurrency bound. Intended-start p99 includes dispatch lateness. The cases are short, and the five-voter sweep shares its cluster across cases. Different JVM warm-up and checkpoint histories limit causal comparisons. The one- and three-voter lab configurations use their own fresh volumes. All cases force the WAL. The one-entry setting constrains local batches and replication together.

## Reproduce

```sh
mvn -B -ntp package
docker compose up -d --build --wait
./scripts/run-benchmarks.sh --clients 100 --target-ops 12000 --warmup-seconds 60 --duration 300 --output benchmarks/results/local
```

```powershell
$env:QKV_NODE_CPUS = '3'
$env:QKV_NODE_MEMORY = '1024m'
$env:QKV_JAVA_OPTIONS = '-XX:ActiveProcessorCount=3 -XX:MaxRAMPercentage=65'
$env:QKV_ELECTION_MIN_MS = '500'
$env:QKV_ELECTION_MAX_MS = '1000'
$env:QKV_PEER_DEADLINE_MS = '250'
powershell -NoProfile -ExecutionPolicy RemoteSigned -File scripts/run-acceptance.ps1 -Run local-acceptance
```

The PowerShell experiment starts each trial on a fresh project, runs a separate client container, and records resource samples and JVM and host settings. Use a fresh run label to repeat it. The short diagnostic sweeps use the same tools with independently initialized fixed-membership clusters for the one- and three-voter comparisons. Multiple load generators can target one cluster using separate output paths. Start them together and retain their independent timings and histograms.

```powershell
powershell -NoProfile -ExecutionPolicy RemoteSigned -File scripts/run-sweep.ps1 -Run local-sweep
```

JMH measures JVM-local snapshot encoding and decoding separately.

```sh
java -jar modules/microbench/target/microbench-0.1.0-SNAPSHOT-all.jar SnapshotBenchmark
```

## Profiling

The baseline run used a Windows host client and the initial 2-CPU, 768-MiB node settings. The JFR profile sampled a leader during 50 seconds of mixed load. Of 110 Java execution samples, 45 were on the Raft thread and 29 on the WAL thread. Top frames included protobuf UTF-8 and message serialization. JFR also recorded 32 garbage collections and 1,312 thread park events. Native method and allocation samples are retained in the profile summary.

The implementation now gathers WAL frame writes into one channel operation, propagates committed indices in regular replication instead of forcing a heartbeat to all peers on every commit, and stores request fingerprints and outcomes in snapshots. The short candidate run also moved the client to the Compose network and increased per-node resources. Because several variables changed, its results do not isolate the contribution of any one optimization.

The long trials ran on an AMD Ryzen 7 7800X3D with 8 physical cores and 16 logical processors, approximately 31.1 GiB host RAM, and a TEAM TM8FPD001T SSD. Windows 11 Pro and Docker Desktop used a WSL2 VM with 16 visible CPU threads and approximately 15.2 GiB of memory. Both client and nodes ran Temurin 21.0.13.1. Node containers were capped at 3 CPUs and 1 GiB of memory, with 65% maximum RAM for the Java heap. The client was capped at 3 CPUs and 768 MiB. Exact settings and periodic samples accompany each result.
