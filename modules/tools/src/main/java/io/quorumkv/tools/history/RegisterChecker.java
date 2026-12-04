package io.quorumkv.tools.history;

import com.google.protobuf.ByteString;
import java.util.*;

public final class RegisterChecker {
    public enum Verdict { LINEARIZABLE, VIOLATION, INCONCLUSIVE }

    private final int maxOperationsPerKey;
    private final int statesPerKey;

    public RegisterChecker(int maxOperationsPerKey, int statesPerKey) {
        if (maxOperationsPerKey < 1 || maxOperationsPerKey > 62 || statesPerKey < 1) {
            throw new IllegalArgumentException("Invalid checker bounds");
        }
        this.maxOperationsPerKey = maxOperationsPerKey;
        this.statesPerKey = statesPerKey;
    }

    public Verdict check(List<Operation> history) {
        return check(history, Map.of());
    }

    public Verdict check(List<Operation> history, Map<String, ByteString> initial) {
        Map<String, List<Operation>> registers = new HashMap<>();
        for (Operation operation : history) {
            if (operation.outcome() == Operation.Outcome.REJECTED
                    || (operation.outcome() == Operation.Outcome.UNKNOWN && operation.kind() == Operation.Kind.GET)) {
                continue;
            }
            registers.computeIfAbsent(operation.key(), key -> new ArrayList<>()).add(operation);
        }
        Verdict verdict = Verdict.LINEARIZABLE;
        for (var register : registers.entrySet()) {
            List<Operation> operations = register.getValue();
            Verdict result = operations.size() > maxOperationsPerKey ? Verdict.INCONCLUSIVE
                    : new Search(operations, statesPerKey).run(0, initial.get(register.getKey()));
            if (result == Verdict.VIOLATION) return result;
            if (result == Verdict.INCONCLUSIVE) verdict = result;
        }
        return verdict;
    }

    private record State(long used, ByteString value) {}

    private static final class Search {
        final List<Operation> operations;
        final int limit;
        final long[] predecessors;
        final long all;
        final Set<State> seen = new HashSet<>();

        Search(List<Operation> operations, int limit) {
            this.operations = operations;
            this.limit = limit;
            all = (1L << operations.size()) - 1;
            predecessors = new long[operations.size()];
            for (int i = 0; i < operations.size(); i++) {
                for (int j = 0; j < operations.size(); j++) {
                    Operation earlier = operations.get(j);
                    if (i != j && earlier.outcome() != Operation.Outcome.UNKNOWN
                            && earlier.completed() <= operations.get(i).invoked()) {
                        predecessors[i] |= 1L << j;
                    }
                }
            }
        }

        Verdict run(long used, ByteString value) {
            if (used == all) return Verdict.LINEARIZABLE;
            if (seen.size() >= limit) return Verdict.INCONCLUSIVE;
            if (!seen.add(new State(used, value))) return Verdict.VIOLATION;
            for (int i = 0; i < operations.size(); i++) {
                long flag = 1L << i;
                if ((used & flag) != 0 || (predecessors[i] & ~used) != 0) continue;
                Operation op = operations.get(i);
                if (op.outcome() == Operation.Outcome.UNKNOWN) {
                    // An unknown RPC may disappear, or take effect any time after invocation.
                    Verdict omitted = run(used | flag, value);
                    if (omitted != Verdict.VIOLATION) return omitted;
                }
                boolean casMatch = Objects.equals(op.expected(), value);
                boolean valid = switch (op.kind()) {
                    case GET -> Objects.equals(op.output(), value);
                    case CAS -> op.outcome() == Operation.Outcome.UNKNOWN
                            || (op.outcome() == Operation.Outcome.OK) == casMatch;
                    case PUT, DELETE -> true;
                };
                if (!valid) continue;
                ByteString next = switch (op.kind()) {
                    case PUT -> op.input();
                    case DELETE -> null;
                    case GET -> value;
                    case CAS -> casMatch ? op.input() : value;
                };
                Verdict visited = run(used | flag, next);
                if (visited != Verdict.VIOLATION) return visited;
            }
            return Verdict.VIOLATION;
        }
    }
}
