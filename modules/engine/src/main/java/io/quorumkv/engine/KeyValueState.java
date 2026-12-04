package io.quorumkv.engine;

import com.google.protobuf.ByteString;
import io.quorumkv.protocol.*;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/** Owned by the consensus loop. A null value denotes an absent key. */
public final class KeyValueState {
    private final Map<String, ByteString> values = new HashMap<>();
    private final Map<RequestId, SavedRequest> requests = new HashMap<>();
    private final MessageDigest digest = sha256();

    public CommandResult apply(Command command) {
        if (!command.hasRequestId() && command.getMutationsCount() == 0) {
            return result(true);
        }
        ByteString fingerprint = fingerprint(command);
        SavedRequest saved = requests.get(command.getRequestId());
        if (saved != null) {
            return saved.getFingerprint().equals(fingerprint) ? saved.getResult()
                    : CommandResult.newBuilder().setRequestIdConflict(true).build();
        }
        CommandResult result = execute(command);
        requests.put(command.getRequestId(), SavedRequest.newBuilder()
                .setId(command.getRequestId()).setFingerprint(fingerprint).setResult(result).build());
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
        for (SavedRequest request : snapshot.getRequestsList()) {
            var compact = normalize(request);
            requests.put(compact.getId(), compact);
        }
    }

    @SuppressWarnings("deprecation")
    private SavedRequest normalize(SavedRequest request) {
        if (!request.hasCommand()) return request;
        Command command = request.getCommand();
        return request.toBuilder().clearCommand().setId(command.getRequestId())
                .setFingerprint(fingerprint(command)).build();
    }

    private ByteString fingerprint(Command command) {
        return ByteString.copyFrom(digest.digest(command.toByteArray()));
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException("The Java runtime lacks SHA-256", unavailable);
        }
    }
}
