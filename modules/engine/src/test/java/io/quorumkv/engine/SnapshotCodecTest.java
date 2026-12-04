package io.quorumkv.engine;

import com.google.protobuf.ByteString;
import io.quorumkv.protocol.SnapshotState;
import org.junit.jupiter.api.Test;
import java.io.IOException;
import static org.junit.jupiter.api.Assertions.*;

class SnapshotCodecTest {
    @Test void validatesSnapshotBytesAndMetadata() throws Exception {
        var state = SnapshotState.newBuilder().setVersion(1).setIndex(12).setTerm(4)
                .putValues("a", ByteString.copyFromUtf8("value")).build();
        var bytes = SnapshotCodec.encode(state);
        assertEquals(state, SnapshotCodec.decode(bytes));
        assertThrows(IOException.class, () -> SnapshotCodec.decode(bytes.substring(0, bytes.size() - 1)));
        assertThrows(IOException.class, () -> SnapshotCodec.decode(SnapshotCodec.encode(state.toBuilder()
                .setVersion(2).build())));
    }
}
