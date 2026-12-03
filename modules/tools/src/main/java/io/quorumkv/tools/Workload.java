package io.quorumkv.tools;

import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.SplittableRandom;

record Workload(int clients, int duration, int warmup, int targetOps, double readRatio, int keyCount,
                int keySize, int valueSize, int maxInFlight, long seed, Distribution distribution, Mode mode,
                Path output) {
    enum Distribution { UNIFORM, HOT, ZIPF }
    enum Mode { CLOSED, OPEN }

    Workload {
        int minimumKeySize = Integer.toString(keyCount - 1, 36).length() + 2;
        if (clients < 1 || clients > 10000 || duration < 1 || duration > 86400 || warmup < 0 || warmup > 86400
                || targetOps < 0 || targetOps > 10_000_000 || !Double.isFinite(readRatio)
                || readRatio < 0 || readRatio > 1 || keyCount < 1 || keyCount > 10_000_000
                || keySize < minimumKeySize || keySize > 1024 || valueSize < 0 || valueSize > 1024 * 1024
                || maxInFlight < 1 || maxInFlight > 10000 || (mode == Mode.OPEN && targetOps == 0)) {
            throw new IllegalArgumentException("Invalid workload limits or key size");
        }
    }

    static Workload parse(String[] args) {
        Map<String, String> values = new LinkedHashMap<>(Map.ofEntries(
                Map.entry("clients", "100"), Map.entry("duration", "300"), Map.entry("warmup-seconds", "60"),
                Map.entry("target-ops", "0"), Map.entry("read-ratio", "0.8"), Map.entry("key-count", "100000"),
                Map.entry("key-size", "16"), Map.entry("value-size", "128"), Map.entry("max-in-flight", "256"),
                Map.entry("seed", "42"), Map.entry("distribution", "uniform"), Map.entry("mode", "closed"),
                Map.entry("write-ratio", ""), Map.entry("output", "benchmarks/results/local")));
        boolean readsSpecified = false;
        for (int i = 0; i < args.length; i += 2) {
            String flag = args[i];
            if (!flag.startsWith("--") || !values.containsKey(flag.substring(2)) || i + 1 >= args.length) {
                throw new IllegalArgumentException("Unknown flag or missing value: " + flag);
            }
            if (flag.equals("--read-ratio")) readsSpecified = true;
            values.put(flag.substring(2), args[i + 1]);
        }
        double readRatio = Double.parseDouble(values.get("read-ratio"));
        if (!values.get("write-ratio").isEmpty()) {
            double writeRatio = Double.parseDouble(values.get("write-ratio"));
            if (!Double.isFinite(writeRatio) || writeRatio < 0 || writeRatio > 1
                    || (readsSpecified && Math.abs(readRatio + writeRatio - 1) > 1e-9)) {
                throw new IllegalArgumentException("Read and write ratios must total one");
            }
            if (!readsSpecified) readRatio = 1 - writeRatio;
        }
        return new Workload(number(values, "clients"), number(values, "duration"), number(values, "warmup-seconds"),
                number(values, "target-ops"), readRatio, number(values, "key-count"),
                number(values, "key-size"), number(values, "value-size"), number(values, "max-in-flight"),
                Long.parseLong(values.get("seed")), Distribution.valueOf(values.get("distribution").toUpperCase(java.util.Locale.ROOT)),
                Mode.valueOf(values.get("mode").toUpperCase(java.util.Locale.ROOT)),
                Path.of(values.get("output")));
    }

    private static int number(Map<String, String> values, String key) { return Integer.parseInt(values.get(key)); }

    String key(int index) {
        String suffix = Integer.toString(index, 36);
        return "k-" + "0".repeat(keySize - 2 - suffix.length()) + suffix;
    }

    Sampler sampler() { return new Sampler(); }

    final class Sampler {
        private final double[] cumulative;
        Sampler() {
            if (distribution != Distribution.ZIPF) {
                cumulative = new double[0];
                return;
            }
            cumulative = new double[keyCount];
            double sum = 0;
            for (int i = 0; i < keyCount; i++) {
                sum += 1.0 / Math.pow(i + 1.0, 1.1);
                cumulative[i] = sum;
            }
        }

        int key(SplittableRandom rng) {
            return switch (distribution) {
                case UNIFORM -> rng.nextInt(keyCount);
                case HOT -> rng.nextDouble() < .9 ? rng.nextInt(Math.max(1, keyCount / 100)) : rng.nextInt(keyCount);
                case ZIPF -> {
                    int position = java.util.Arrays.binarySearch(cumulative,
                            rng.nextDouble(cumulative[cumulative.length - 1]));
                    yield position >= 0 ? position : -position - 1;
                }
            };
        }
    }
}
