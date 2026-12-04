package io.quorumkv.tools.history;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;

public final class HistoryRecorder {
    private final ConcurrentLinkedQueue<Operation> events = new ConcurrentLinkedQueue<>();
    private final long origin = System.nanoTime();

    public long time() { return System.nanoTime() - origin; }

    public void record(Operation event) { events.add(event); }

    public List<Operation> snapshot() { return List.copyOf(events); }

    public void write(Path path) throws IOException {
        Path directory = path.toAbsolutePath().getParent();
        Files.createDirectories(directory);
        try (var writer = Files.newBufferedWriter(path)) {
            writer.write("id,client,kind,key,expected,input,output,invoke_ns,complete_ns,outcome\n");
            for (Operation event : snapshot()) {
                writer.write(String.join(",", quote(event.id()), quote(event.client()), event.kind().name(),
                        quote(event.key()), value(event.expected()), value(event.input()), value(event.output()),
                        Long.toString(event.invoked()), Long.toString(event.completed()), event.outcome().name()));
                writer.newLine();
            }
        }
    }

    private static String value(ByteString value) {
        return value == null ? "" : quote("b64:" + Base64.getEncoder().encodeToString(value.toByteArray()));
    }

    private static String quote(String text) { return "\"" + text.replace("\"", "\"\"") + "\""; }
}
