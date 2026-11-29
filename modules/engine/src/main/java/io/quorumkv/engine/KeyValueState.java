package io.quorumkv.engine;

import com.google.protobuf.ByteString;
import io.quorumkv.protocol.*;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/** Owned by the consensus loop. A null value denotes an absent key. */
public final class KeyValueState {
    private final Map<String, ByteString> values = new HashMap<>();
    private final Map<RequestId, SavedRequest> requests = new HashMap<>();

    public CommandResult apply(Command command) {
        if (!command.hasRequestId() && command.getMutationsCount() == 0) {
            return result(true);
        }
        SavedRequest saved = requests.get(command.getRequestId());
        if (saved != null) {
            return saved.getCommand().equals(command) ? saved.getResult()
                    : CommandResult.newBuilder().setRequestIdConflict(true).build();
        }
        CommandResult result = execute(command);
        requests.put(command.getRequestId(), SavedRequest.newBuilder()
                .setCommand(command).setResult(result).build());
        return result;
    }

    private CommandResult execute(Command command) {
        Map<String, ByteString> changes = new HashMap<>();
        for (Mutation mutation : command.getMutationsList()) {
            String key = mutation.getKey();
            switch (mutation.getKind()) {
                case PUT -> changes.put(key, mutation.getValue());
                case DELETE -> changes.put(key, null);
                case COMPARE_AND_SWAP -> {
                    ByteString previous = changes.containsKey(key) ? changes.get(key) : values.get(key);
                    ByteString expected = mutation.hasExpected() ? mutation.getExpected() : null;
                    if (!Objects.equals(expected, previous)) {
                        return result(false);
                    }
                    changes.put(key, mutation.getValue());
                }
                default -> throw new IllegalArgumentException("Unknown mutation kind");
            }
        }
        changes.forEach((key, value) -> {
            if (value == null) {
                values.remove(key);
            } else {
                values.put(key, value);
            }
        });
        return result(true);
    }

    private static CommandResult result(boolean applied) {
        return CommandResult.newBuilder().setApplied(applied).build();
    }

    public ByteString get(String key) {
        return values.get(key);
    }

    public SnapshotState snapshot(long index, long term) {
        return SnapshotState.newBuilder().setVersion(1).setIndex(index).setTerm(term)
                .putAllValues(values).addAllRequests(requests.values()).build();
    }

    public void restore(SnapshotState snapshot) {
        values.clear();
        requests.clear();
        values.putAll(snapshot.getValuesMap());
        snapshot.getRequestsList().forEach(request -> requests.put(request.getCommand().getRequestId(), request));
    }
}
