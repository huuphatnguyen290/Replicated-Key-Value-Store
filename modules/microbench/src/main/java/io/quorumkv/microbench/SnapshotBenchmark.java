package io.quorumkv.microbench;

import com.google.protobuf.ByteString;
import io.quorumkv.engine.SnapshotCodec;
import io.quorumkv.protocol.SnapshotState;
import org.openjdk.jmh.annotations.*;

import java.io.IOException;
import java.util.concurrent.TimeUnit;

@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(2)
@State(Scope.Thread)
public class SnapshotBenchmark {
    @Param({"1000", "10000"})
    public int keys;
    private SnapshotState snapshot;
    private ByteString bytes;

    @Setup
    public void prepare() {
        var builder = SnapshotState.newBuilder().setVersion(1).setIndex(keys + 1L).setTerm(4);
        var value = ByteString.copyFrom(new byte[128]);
        for (int i = 0; i < keys; i++) builder.putValues("snapshot-key-" + i, value);
        snapshot = builder.build();
        bytes = SnapshotCodec.encode(snapshot);
    }

    @Benchmark public ByteString encode() {
        return SnapshotCodec.encode(snapshot);
    }

    @Benchmark public SnapshotState decode() throws IOException {
        return SnapshotCodec.decode(bytes);
    }
}
