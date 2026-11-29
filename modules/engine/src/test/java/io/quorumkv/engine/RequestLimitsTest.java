package io.quorumkv.engine;

import com.google.protobuf.ByteString;
import io.quorumkv.protocol.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class RequestLimitsTest {
    private final RequestLimits limits = new RequestLimits(3, 4, 128, 2);

    @Test void measuresKeysInUtf8Bytes() {
        assertDoesNotThrow(() -> limits.key("雪"));
        assertThrows(IllegalArgumentException.class, () -> limits.key("雪a"));
    }

    @Test void rejectsOversizedValuesAndMissingIdentity() {
        var mutation = Mutation.newBuilder().setKey("a").setKind(Mutation.Kind.PUT)
                .setValue(ByteString.copyFromUtf8("12345")).build();
        assertThrows(IllegalArgumentException.class, () -> limits.command(Command.newBuilder()
                .setRequestId(RequestId.newBuilder().setClientId("x").setSequence(1))
                .addMutations(mutation).build()));
        assertThrows(IllegalArgumentException.class, () -> limits.command(Command.getDefaultInstance()));
    }
}
