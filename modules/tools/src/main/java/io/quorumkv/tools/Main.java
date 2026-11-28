package io.quorumkv.tools;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.quorumkv.client.*;
import io.quorumkv.protocol.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;

public final class Main {
    private Main() {}

    public static void main(String[] args) throws Exception {
        if (args.length == 0 || args[0].equals("help") || args[0].equals("--help")) {
            System.out.println("kvctl put KEY VALUE | get KEY | get-local NODE KEY | delete KEY | exists KEY");
            System.out.println("kvctl cas KEY EXPECTED VALUE | batch FILE | status | leader | bench --help");
            System.out.println("Use @hex:HEX or @base64:VALUE for binary data, and @missing for a CAS expectation.");
            return;
        }
        if (args[0].equals("bench")) {
            Benchmark.run(java.util.Arrays.copyOfRange(args, 1, args.length), endpoints());
            return;
        }
        try (var client = KvClient.connect(endpoints())) {
            switch (args[0]) {
                case "put" -> { count(args, 3); System.out.println(client.put(args[1], bytes(args[2])).getApplied()); }
                case "get" -> { count(args, 2); show(client.get(args[1])); }
                case "get-local" -> { count(args, 3); show(KvClient.await(client.localReadAsync(args[1], args[2]))); }
                case "exists" -> { count(args, 2); System.out.println(client.exists(args[1])); }
                case "delete" -> { count(args, 2); System.out.println(client.delete(args[1]).getApplied()); }
                case "cas" -> {
                    count(args, 4);
                    var expected = args[2].equals("@missing") ? null : bytes(args[2]);
                    System.out.println(client.compareAndSwap(args[1], expected, bytes(args[3])).getApplied());
                }
                case "batch" -> {
                    count(args, 2);
                    List<Mutation> mutations = Files.readAllLines(Path.of(args[1])).stream()
                            .filter(line -> !line.isBlank()).map(Main::mutation).toList();
                    System.out.println(client.batch(mutations).getApplied());
                }
                case "leader" -> { count(args, 1); System.out.println(KvClient.await(client.leaderAsync()).getId()); }
                case "status" -> {
                    count(args, 1);
                    for (var endpoint : endpoints()) {
                        try {
                            var status = client.status(endpoint.id());
                            System.out.printf("%s %s term=%d leader=%s commit=%d applied=%d snapshot=%d%n",
                                    status.getId(), status.getRole(), status.getLeader().getTerm(),
                                    status.getLeader().getId(), status.getCommitIndex(), status.getLastApplied(),
                                    status.getSnapshotIndex());
                        } catch (StatusRuntimeException unavailable) {
                            System.out.printf("%s %s%n", endpoint.id(), Status.fromThrowable(unavailable).getCode());
                        }
                    }
                }
                default -> throw new IllegalArgumentException("Unknown command " + args[0]);
            }
        } catch (StatusRuntimeException failed) {
            var status = failed.getStatus();
            System.err.println(status);
            if (status.getCode() == Status.Code.DEADLINE_EXCEEDED || status.getCode() == Status.Code.UNAVAILABLE) {
                System.err.println("A timed-out write may have committed.");
            }
            System.exit(1);
        }
    }

    private static List<Endpoint> endpoints() {
        String env = System.getenv("QKV_ENDPOINTS");
        return env == null ? Endpoint.localhost() : Endpoint.parse(env);
    }

    private static void count(String[] args, int count) {
        if (args.length != count) throw new IllegalArgumentException("Wrong number of arguments for " + args[0]);
    }

    private static void show(Value value) {
        if (!value.hasValue()) {
            System.out.println("(missing)");
            return;
        }
        ByteString payload = value.getValue();
        if (payload.isValidUtf8() && payload.toStringUtf8().codePoints().noneMatch(Character::isISOControl)) {
            System.out.println(payload.toStringUtf8());
        } else {
            System.out.println("@base64:" + Base64.getEncoder().encodeToString(payload.toByteArray()));
        }
    }

    static ByteString bytes(String raw) {
        if (raw.startsWith("@hex:")) return ByteString.copyFrom(HexFormat.of().parseHex(raw.substring(5)));
        if (raw.startsWith("@base64:")) return ByteString.copyFrom(Base64.getDecoder().decode(raw.substring(8)));
        return ByteString.copyFromUtf8(raw);
    }

    private static Mutation mutation(String line) {
        String[] fields = line.split("\t", -1);
        var mutation = Mutation.newBuilder();
        if (fields.length == 3 && fields[0].equals("put")) {
            return mutation.setKind(Mutation.Kind.PUT).setKey(fields[1]).setValue(bytes(fields[2])).build();
        }
        if (fields.length == 2 && fields[0].equals("delete")) {
            return mutation.setKind(Mutation.Kind.DELETE).setKey(fields[1]).build();
        }
        if (fields.length == 4 && fields[0].equals("cas")) {
            mutation.setKind(Mutation.Kind.COMPARE_AND_SWAP).setKey(fields[1]).setValue(bytes(fields[3]));
            if (!fields[2].equals("@missing")) mutation.setExpected(bytes(fields[2]));
            return mutation.build();
        }
        throw new IllegalArgumentException("Invalid batch row. Use tab-separated put, delete, or cas fields.");
    }
}
