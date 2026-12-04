package io.quorumkv.engine;

import io.quorumkv.protocol.Command;
import io.quorumkv.protocol.Mutation;
import java.nio.charset.StandardCharsets;

public record RequestLimits(int keyBytes, int valueBytes, int requestBytes, int batchSize) {
    public RequestLimits {
        if (keyBytes < 1 || valueBytes < 1 || requestBytes < 1 || batchSize < 1
                || keyBytes > requestBytes || valueBytes > requestBytes || requestBytes > 16 * 1024 * 1024) {
            throw new IllegalArgumentException("Invalid key-value limits");
        }
    }

    public void key(String key) {
        if (key.isEmpty() || key.getBytes(StandardCharsets.UTF_8).length > keyBytes) {
            throw new IllegalArgumentException("Invalid UTF-8 key length");
        }
    }

    public void command(Command command) {
        var id = command.getRequestId();
        if (id.getClientId().isBlank() || id.getClientId().getBytes(StandardCharsets.UTF_8).length > 128
                || id.getSequence() <= 0) {
            throw new IllegalArgumentException("A bounded client ID and positive sequence are required");
        }
        if (command.getSerializedSize() > requestBytes || command.getMutationsCount() < 1
                || command.getMutationsCount() > batchSize) {
            throw new IllegalArgumentException("Invalid command or batch size");
        }
        for (Mutation mutation : command.getMutationsList()) {
            key(mutation.getKey());
            if (mutation.getValue().size() > valueBytes || mutation.getExpected().size() > valueBytes) {
                throw new IllegalArgumentException("Value exceeds the byte limit");
            }
            switch (mutation.getKind()) {
                case PUT -> {
                    if (mutation.hasExpected()) throw new IllegalArgumentException("PUT cannot specify an expectation");
                }
                case DELETE -> {
                    if (mutation.hasExpected() || !mutation.getValue().isEmpty()) {
                        throw new IllegalArgumentException("DELETE accepts only a key");
                    }
                }
                case COMPARE_AND_SWAP -> { }
                default -> throw new IllegalArgumentException("Unsupported mutation kind");
            }
        }
    }
}
