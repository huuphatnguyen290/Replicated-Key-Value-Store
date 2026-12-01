package io.quorumkv.engine;

import com.google.protobuf.ByteString;
import io.quorumkv.protocol.*;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class KeyValueStateTest {
    private final KeyValueState state = new KeyValueState();

    @Test
    void appliesBinaryValuesAndDeletes() {
        ByteString value = ByteString.copyFrom(new byte[]{0, -1, 3});
        state.apply(command(1, mutation(Mutation.Kind.PUT, "雪").setValue(value).build()));
        assertEquals(value, state.get("雪"));
        state.apply(command(2, mutation(Mutation.Kind.DELETE, "雪").build()));
        assertNull(state.get("雪"));
    }

    @Test
    void failedCompareAndSwapRollsBackTheWholeBatch() {
        var put = mutation(Mutation.Kind.PUT, "a").setValue(ByteString.EMPTY).build();
        var cas = mutation(Mutation.Kind.COMPARE_AND_SWAP, "b")
                .setExpected(ByteString.EMPTY).setValue(ByteString.copyFromUtf8("x")).build();
        assertFalse(state.apply(command(1, put, cas)).getApplied());
        assertNull(state.get("a"));
    }

    @Test
    void batchObservesItsOwnWrites() {
        var put = mutation(Mutation.Kind.PUT, "a").setValue(ByteString.EMPTY).build();
        var cas = mutation(Mutation.Kind.COMPARE_AND_SWAP, "a")
                .setExpected(ByteString.EMPTY).setValue(ByteString.copyFromUtf8("x")).build();
        assertTrue(state.apply(command(1, put, cas)).getApplied());
        assertEquals(ByteString.copyFromUtf8("x"), state.get("a"));
    }

    @Test
    void snapshotPreservesTheOriginalRequestResult() {
        var first = command(1, mutation(Mutation.Kind.COMPARE_AND_SWAP, "a")
                .setValue(ByteString.copyFromUtf8("first")).build());
        assertTrue(state.apply(first).getApplied());
        state.apply(command(2, mutation(Mutation.Kind.DELETE, "a").build()));
        var restored = new KeyValueState();
        restored.restore(state.snapshot(8, 3));
        assertTrue(restored.apply(first).getApplied());
        assertNull(restored.get("a"));
        assertTrue(restored.apply(command(1, mutation(Mutation.Kind.PUT, "a").build()))
                .getRequestIdConflict());
    }

    private static Mutation.Builder mutation(Mutation.Kind kind, String key) {
        return Mutation.newBuilder().setKind(kind).setKey(key);
    }

    @Test
    @SuppressWarnings("deprecation")
    void restoresDeduplicationFromAnEarlierSnapshotEncoding() {
        var original = command(3, mutation(Mutation.Kind.PUT, "legacy").build());
        var prior = SavedRequest.newBuilder().setCommand(original)
                .setResult(CommandResult.newBuilder().setApplied(true)).build();
        state.restore(SnapshotState.newBuilder().setVersion(1).setIndex(10).setTerm(4)
                .addRequests(prior).build());
        assertTrue(state.apply(original).getApplied());
        assertNull(state.get("legacy"));
        var saved = state.snapshot(10, 4).getRequests(0);
        assertFalse(saved.hasCommand());
        assertEquals(original.getRequestId(), saved.getId());
        assertEquals(32, saved.getFingerprint().size());
    }

    private static Command command(long sequence, Mutation... mutations) {
        return Command.newBuilder().setRequestId(RequestId.newBuilder().setClientId("client")
                .setSequence(sequence)).addAllMutations(java.util.List.of(mutations)).build();
    }
}
