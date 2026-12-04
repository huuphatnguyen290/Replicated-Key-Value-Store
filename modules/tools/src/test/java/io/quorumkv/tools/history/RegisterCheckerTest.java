package io.quorumkv.tools.history;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import java.util.List;

import static io.quorumkv.tools.history.Operation.Kind.*;
import static io.quorumkv.tools.history.Operation.Outcome.*;
import static io.quorumkv.tools.history.RegisterChecker.Verdict.*;
import static org.junit.jupiter.api.Assertions.*;

class RegisterCheckerTest {
    private final RegisterChecker checker = new RegisterChecker(16, 5000);
    private final ByteString a = ByteString.copyFromUtf8("a");
    private final ByteString b = ByteString.copyFromUtf8("b");

    @Test void detectsACompletedWriteFollowedByAStaleRead() {
        assertEquals(VIOLATION, checker.check(List.of(
                event("w", PUT, null, a, null, 1, 2, OK),
                event("r", GET, null, null, null, 3, 4, OK))));
    }

    @Test void allowsAnOverlappingReadToPrecedeAWrite() {
        assertEquals(LINEARIZABLE, checker.check(List.of(
                event("w", PUT, null, a, null, 1, 3, OK),
                event("r", GET, null, null, null, 2, 4, OK))));
    }

    @Test void mayApplyATimedOutWriteLater() {
        assertEquals(LINEARIZABLE, checker.check(List.of(
                event("w", PUT, null, a, null, 1, 2, UNKNOWN),
                event("r1", GET, null, null, null, 3, 4, OK),
                event("r2", GET, null, null, a, 5, 6, OK))));
    }

    @Test void rejectsTwoSuccessfulCasOperationsOnAnAbsentKey() {
        assertEquals(VIOLATION, checker.check(List.of(
                event("c1", CAS, null, a, null, 1, 4, OK),
                event("c2", CAS, null, b, null, 2, 3, OK))));
    }

    @Test void reportsAnExhaustedSearchSeparatelyFromAViolation() {
        var checker = new RegisterChecker(1, 5);
        assertEquals(INCONCLUSIVE, checker.check(List.of(
                event("w", PUT, null, a, null, 1, 2, OK),
                event("r", GET, null, null, a, 3, 4, OK))));
    }

    private static Operation event(String id, Operation.Kind kind, ByteString expected, ByteString input,
                                   ByteString output, long start, long end, Operation.Outcome outcome) {
        return new Operation(id, id, kind, "key", expected, input, output, start, end, outcome);
    }
}
