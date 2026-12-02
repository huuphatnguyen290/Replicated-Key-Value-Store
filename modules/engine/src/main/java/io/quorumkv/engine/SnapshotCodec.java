package io.quorumkv.engine;

import com.google.protobuf.ByteString;
import io.quorumkv.protocol.SnapshotState;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.zip.CRC32C;

public final class SnapshotCodec {
    private SnapshotCodec() {}

    public static ByteString encode(SnapshotState snapshot) {
        ByteString payload = snapshot.toByteString();
        return payload.concat(ByteString.copyFrom(ByteBuffer.allocate(Integer.BYTES).putInt(checksum(payload)).flip()));
    }

    public static SnapshotState decode(ByteString bytes) throws IOException {
        int length = bytes.size() - Integer.BYTES;
        if (length <= 0) throw new IOException("Incomplete snapshot payload");
        ByteString payload = bytes.substring(0, length);
        if (bytes.substring(length).asReadOnlyByteBuffer().getInt() != checksum(payload)) {
            throw new IOException("Snapshot checksum mismatch");
        }
        SnapshotState snapshot = SnapshotState.parseFrom(payload);
        if (snapshot.getVersion() != 1 || snapshot.getIndex() <= 0 || snapshot.getTerm() <= 0) {
            throw new IOException("Unsupported snapshot metadata");
        }
        return snapshot;
    }

    private static int checksum(ByteString bytes) {
        var crc = new CRC32C();
        bytes.asReadOnlyByteBufferList().forEach(crc::update);
        return (int) crc.getValue();
    }
}
