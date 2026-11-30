package io.quorumkv.tools;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.quorumkv.client.ClientOptions;
import io.quorumkv.client.Endpoint;
import io.quorumkv.client.KvClient;
import org.HdrHistogram.Histogram;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

final class Benchmark {
    private Benchmark() {}

    static void run(String[] args, List<Endpoint> endpoints) throws Exception {
        if (Arrays.asList(args).contains("--help")) {
            System.out.println("bench --clients 100 --duration 300 --warmup-seconds 60 --target-ops 12000");
            System.out.println("      --read-ratio 0.8 --key-count 100000 --key-size 16 --value-size 128");
            System.out.println("      --max-in-flight 256 --seed 42 --distribution uniform|hot|zipf --output DIRECTORY");
            return;
        }
        var workload = Workload.parse(args);
        try (var client = new KvClient(endpoints, ClientOptions.defaults().withMaxInFlight(workload.maxInFlight()),
                UUID.randomUUID().toString())) {
            KvClient.await(client.leaderAsync());
            var sampler = workload.sampler();
            if (workload.warmup() > 0) {
                System.out.printf("Warming up for %d seconds%n", workload.warmup());
                phase(client, workload, sampler, workload.warmup(), workload.seed() ^ -1L);
            }
            System.out.printf("Measuring for %d seconds%n", workload.duration());
            Results result = phase(client, workload, sampler, workload.duration(), workload.seed());
            result.save(workload);
        }
    }

    private static Results phase(KvClient client, Workload workload, Workload.Sampler sampler,
                                 int seconds, long seed) throws Exception {
        int workers = Math.min(workload.clients(), workload.maxInFlight());
        var startSignal = new CountDownLatch(1);
        var ready = new CountDownLatch(workers);
        var slots = new AtomicLong();
        var start = new AtomicLong();
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var results = new ArrayList<Future<Results>>();
            for (int worker = 0; worker < workers; worker++) {
                final long workerSeed = seed + worker;
                results.add(executor.submit(() -> {
                    ready.countDown();
                    startSignal.await();
                    return load(client, workload, sampler, new SplittableRandom(workerSeed), start.get(), seconds, slots);
                }));
            }
            ready.await();
            start.set(System.nanoTime());
            startSignal.countDown();
            var total = new Results();
            for (var result : results) total.merge(result.get());
            total.nanos = Math.max(TimeUnit.SECONDS.toNanos(seconds), total.lastCompletion - start.get());
            return total;
        }
    }

    private static Results load(KvClient client, Workload workload, Workload.Sampler sampler, SplittableRandom rng,
                                long start, int seconds, AtomicLong slots) {
        var result = new Results();
        long end = start + TimeUnit.SECONDS.toNanos(seconds);
        byte[] payload = new byte[workload.valueSize()];
        rng.nextBytes(payload);
        var value = ByteString.copyFrom(payload);
        while (System.nanoTime() - end < 0) {
            if (workload.targetOps() > 0) {
                long slot = slots.getAndIncrement();
                long due = start + (long) (slot * (1_000_000_000.0 / workload.targetOps()));
                if (due - end >= 0) break;
                long wait;
                while ((wait = due - System.nanoTime()) > 0) LockSupport.parkNanos(wait);
                if (System.nanoTime() - end >= 0) break;
            }
            boolean read = rng.nextDouble() < workload.readRatio();
            String key = workload.key(sampler.key(rng));
            long invoked = System.nanoTime();
            try {
                if (read) client.get(key);
                else client.put(key, value);
                long completed = System.nanoTime();
                (read ? result.reads : result.writes).recordValue(completed - invoked);
                result.lastCompletion = completed;
            } catch (RuntimeException failure) {
                result.lastCompletion = System.nanoTime();
                result.errors.merge(Status.fromThrowable(failure).getCode(), 1L, Long::sum);
            }
        }
        return result;
    }

    static final class Results {
        final Histogram reads = new Histogram(TimeUnit.MINUTES.toNanos(1), 3);
        final Histogram writes = new Histogram(TimeUnit.MINUTES.toNanos(1), 3);
        final EnumMap<Status.Code, Long> errors = new EnumMap<>(Status.Code.class);
        long lastCompletion;
        long nanos;

        void merge(Results other) {
            reads.add(other.reads);
            writes.add(other.writes);
            other.errors.forEach((code, count) -> errors.merge(code, count, Long::sum));
            lastCompletion = Math.max(lastCompletion, other.lastCompletion);
        }

        void save(Workload workload) throws IOException {
            Files.createDirectories(workload.output());
            var all = reads.copy();
            all.add(writes);
            double seconds = nanos / 1e9;
            long failed = errors.values().stream().mapToLong(Long::longValue).sum();
            String errorObject = errors.entrySet().stream().map(entry -> "\"" + entry.getKey() + "\":" + entry.getValue())
                    .collect(java.util.stream.Collectors.joining(","));
            String summary = String.format(Locale.ROOT, """
                    {
                      "mode": "durable-linearizable",
                      "configured_seconds": %d, "elapsed_seconds": %.6f, "warmup_seconds": %d,
                      "clients": %d, "max_in_flight": %d, "target_ops_per_second": %d,
                      "read_ratio": %.4f, "key_count": %d, "key_size": %d, "value_size": %d,
                      "distribution": "%s", "seed": %d,
                      "successful_reads": %d, "successful_writes": %d, "errors": %d, "status_errors": {%s},
                      "successful_ops_per_second": %.2f, "read_ops_per_second": %.2f, "write_ops_per_second": %.2f,
                      "p50_ms": %.4f, "p95_ms": %.4f, "p99_ms": %.4f
                    }
                    """, workload.duration(), seconds, workload.warmup(), workload.clients(),
                    Math.min(workload.clients(), workload.maxInFlight()), workload.targetOps(), workload.readRatio(),
                    workload.keyCount(), workload.keySize(), workload.valueSize(), workload.distribution(), workload.seed(),
                    reads.getTotalCount(), writes.getTotalCount(), failed, errorObject, all.getTotalCount() / seconds,
                    reads.getTotalCount() / seconds, writes.getTotalCount() / seconds,
                    all.getValueAtPercentile(50) / 1e6, all.getValueAtPercentile(95) / 1e6, all.getValueAtPercentile(99) / 1e6);
            Files.writeString(workload.output().resolve("summary.json"), summary);
            histogram(workload.output().resolve("all.hgrm"), all);
            histogram(workload.output().resolve("reads.hgrm"), reads);
            histogram(workload.output().resolve("writes.hgrm"), writes);
            System.out.print(summary);
        }

        private static void histogram(Path path, Histogram histogram) throws IOException {
            try (var output = new PrintStream(Files.newOutputStream(path), false, StandardCharsets.UTF_8)) {
                histogram.outputPercentileDistribution(output, 5, 1_000_000.0);
            }
        }
    }
}
