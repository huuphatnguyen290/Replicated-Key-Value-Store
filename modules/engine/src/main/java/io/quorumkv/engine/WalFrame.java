package io.quorumkv.engine;

import io.quorumkv.protocol.JournalRecord;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.util.zip.CRC32C;

final class WalFrame {
    private static final int MAGIC = 0x514b5731;
    private static final int HEADER_BYTES = 12;
    private static final int CHECKSUM_BYTES = 4;
    private static final int MAX_PAYLOAD = 512 * 1024 * 1024;

    private WalFrame() {}

    static int size(JournalRecord record) {
        return HEADER_BYTES + record.getSerializedSize() + CHECKSUM_BYTES;
    }

    static void append(FileChannel file, JournalRecord record) throws IOException {
        byte[] payload = record.toByteArray();
        if (payload.length == 0 || payload.length > MAX_PAYLOAD) {
            throw new IOException("WAL payload size is out of range");
        }
        ByteBuffer header = ByteBuffer.allocate(HEADER_BYTES);
        header.putInt(MAGIC).putInt(payload.length).putInt(~payload.length).flip();
        ByteBuffer[] frame = {header, ByteBuffer.wrap(payload),
                ByteBuffer.allocate(CHECKSUM_BYTES).putInt(checksum(payload)).flip()};
        while (frame[2].hasRemaining()) file.write(frame);
    }

    static JournalRecord read(FileChannel file) throws IOException {
        long position = file.position();
        ByteBuffer header = ByteBuffer.allocate(HEADER_BYTES);
        readFully(file, header);
        int magic = header.getInt();
        int length = header.getInt();
        if (magic != MAGIC || header.getInt() != ~length || length <= 0 || length > MAX_PAYLOAD) {
            throw new IOException("Invalid WAL header at offset " + position);
        }
        if (file.size() - file.position() < (long) length + CHECKSUM_BYTES) {
            throw new EOFException("Incomplete WAL payload");
        }
        byte[] payload = new byte[length];
        readFully(file, ByteBuffer.wrap(payload));
        ByteBuffer crc = ByteBuffer.allocate(CHECKSUM_BYTES);
        readFully(file, crc);
        if (checksum(payload) != crc.getInt()) {
            throw new IOException("WAL checksum mismatch at offset " + position);
        }
        return JournalRecord.parseFrom(payload);
    }

    static void write(FileChannel file, ByteBuffer buffer) throws IOException {
        while (buffer.hasRemaining()) file.write(buffer);
    }

    private static void readFully(FileChannel file, ByteBuffer buffer) throws IOException {
        while (buffer.hasRemaining()) {
            if (file.read(buffer) == -1) throw new EOFException("Incomplete WAL frame");
        }
        buffer.flip();
    }

    private static int checksum(byte[] payload) {
        var checksum = new CRC32C();
        checksum.update(payload, 0, payload.length);
        return (int) checksum.getValue();
    }
}
