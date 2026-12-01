package io.quorumkv.tools.history;

import com.google.protobuf.ByteString;
import java.util.Objects;

public record Operation(String id, String client, Kind kind, String key, ByteString expected, ByteString input,
                        ByteString output, long invoked, long completed, Outcome outcome) {
    public enum Kind { PUT, DELETE, GET, CAS }
    public enum Outcome { OK, CAS_MISMATCH, UNKNOWN, REJECTED }

    public Operation {
        Objects.requireNonNull(id);
        Objects.requireNonNull(client);
        Objects.requireNonNull(kind);
        Objects.requireNonNull(key);
        Objects.requireNonNull(outcome);
        if (completed < invoked || ((kind == Kind.PUT || kind == Kind.CAS) && input == null)
                || (outcome == Outcome.CAS_MISMATCH && kind != Kind.CAS)) {
            throw new IllegalArgumentException("Invalid history operation " + id);
        }
    }
}
