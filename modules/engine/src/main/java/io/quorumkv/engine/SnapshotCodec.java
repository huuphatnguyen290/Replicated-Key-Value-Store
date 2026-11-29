package io.quorumkv.engine;

import com.google.protobuf.ByteString;
import io.quorumkv.protocol.SnapshotState;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.zip.CRC32C;

public final class SnapshotCodec {
    private SnapshotCodec() {}

    public static ByteString encode(SnapshotState snapshot) {
        byte[] payload = snapshot.toByteArray();
        return ByteString.copyFrom(ByteBuffer.allocate(payload.length + Integer.BYTES)
                .put(payload).putInt(checksum(payload, payload.length)).flip());
    }

    public static SnapshotState decode(ByteString bytes) throws IOException {
        byte[] data = bytes.toByteArray();
        int length = data.length - Integer.BYTES;
        if (length <= 0 || ByteBuffer.wrap(data, length, Integer.BYTES).getInt() != checksum(data, length)) {
            throw new IOException("Snapshot checksum mismatch");
        }
        SnapshotState snapshot = SnapshotState.parseFrom(ByteString.copyFrom(data, 0, length));
        if (snapshot.getVersion() != 1 || snapshot.getIndex() <= 0 || snapshot.getTerm() <= 0) {
            throw new IOException("Unsupported snapshot metadata");
        }
        return snapshot;
    }

    private static int checksum(byte[] bytes, int length) {
        var crc = new CRC32C();
        crc.update(bytes, 0, length);
        return (int) crc.getValue();
    }
}
