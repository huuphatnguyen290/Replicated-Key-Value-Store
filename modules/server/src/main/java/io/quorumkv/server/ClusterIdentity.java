package io.quorumkv.server;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;

final class ClusterIdentity {
    private ClusterIdentity() {}

    /** Called with the journal directory's exclusive writer lock held. */
    static void verify(Settings settings) throws IOException {
        Path directory = settings.data();
        Path identity = directory.resolve("MEMBERSHIP");
        String expected = settings.raft().id() + "\n"
                + String.join(",", settings.raft().voters().stream().sorted().toList()) + "\n";
        if (Files.exists(identity)) {
            if (!Files.readString(identity).equals(expected)) {
                throw new IOException("Storage belongs to another voter or fixed membership");
            }
            return;
        }
        Path temporary = directory.resolve("MEMBERSHIP.tmp");
        try (var file = FileChannel.open(temporary, StandardOpenOption.WRITE, StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
            var data = StandardCharsets.US_ASCII.encode(expected);
            while (data.hasRemaining()) file.write(data);
            file.force(true);
        }
        Files.move(temporary, identity, StandardCopyOption.ATOMIC_MOVE);
        if (!System.getProperty("os.name").startsWith("Windows")) {
            try (var file = FileChannel.open(directory, StandardOpenOption.READ)) {
                file.force(true);
            }
        }
    }
}
