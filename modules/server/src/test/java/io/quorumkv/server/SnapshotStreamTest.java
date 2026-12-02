package io.quorumkv.server;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import io.quorumkv.engine.SegmentedJournal;
import io.quorumkv.engine.SnapshotCodec;
import io.quorumkv.protocol.*;
import io.quorumkv.raft.RaftNode;
import io.quorumkv.raft.RaftTransport;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;

class SnapshotStreamTest {
    @TempDir Path data;

    @Test void incompleteTransferDoesNotPublishAndCanBeRetried() throws Exception {
        var settings = settings(7001);
        try (var journal = new SegmentedJournal(data, 32 * 1024);
             var node = new RaftNode(settings.raft(), journal, unavailableTransport())) {
            var server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                    .addService(new RaftRpc(node, settings)).build().start();
            var channel = NettyChannelBuilder.forAddress("127.0.0.1", server.getPort()).usePlaintext().build();
            try {
                var failed = new CompletableFuture<SnapshotResponse>();
                var stream = RaftServiceGrpc.newStub(channel).withDeadlineAfter(4, TimeUnit.SECONDS)
                        .installSnapshot(observer(failed));
                stream.onNext(SnapshotChunk.newBuilder().setIndex(5).setSnapshotTerm(3).setTerm(4)
                        .setLeaderId("node-2").setData(ByteString.copyFromUtf8("partial")).build());
                stream.onCompleted();
                var failure = assertThrows(ExecutionException.class, () -> failed.get(4, TimeUnit.SECONDS));
                assertEquals(Status.Code.INVALID_ARGUMENT, Status.fromThrowable(failure.getCause()).getCode());
                assertEquals(0, node.status().get(2, TimeUnit.SECONDS).getSnapshotIndex());

                byte[] payload = new byte[150_000];
                payload[9999] = 33;
                var snapshot = SnapshotState.newBuilder().setVersion(1).setIndex(5).setTerm(3)
                        .putValues("blob", ByteString.copyFrom(payload)).build();
                try (var transport = new GrpcRaftTransport(settings(server.getPort()))) {
                    var installed = transport.snapshot("node-2", 4, "node-2", 5, 3, SnapshotCodec.encode(snapshot))
                            .get(5, TimeUnit.SECONDS);
                    assertTrue(installed.getInstalled());
                    assertEquals(5, installed.getIndex());
                    assertEquals(ByteString.copyFrom(payload), node.read("blob", true).get(2, TimeUnit.SECONDS).getValue());
                }
            } finally {
                channel.shutdownNow();
                server.shutdownNow();
                assertTrue(server.awaitTermination(3, TimeUnit.SECONDS));
            }
        }
    }

    private static Settings settings(int port) throws Exception {
        String peers = "node-2=127.0.0.1:" + port + ",node-3=127.0.0.2:" + port
                + ",node-4=127.0.0.3:" + port + ",node-5=127.0.0.4:" + port;
        return Settings.from(Map.of("QKV_PEERS", peers,
                "QKV_ELECTION_MIN_MS", "10000", "QKV_ELECTION_MAX_MS", "20000"));
    }

    private static RaftTransport unavailableTransport() {
        return new RaftTransport() {
            private <T> CompletableFuture<T> fail() {
                return CompletableFuture.failedFuture(Status.UNAVAILABLE.asRuntimeException());
            }
            public CompletableFuture<VoteResponse> vote(String peer, VoteRequest request) { return fail(); }
            public CompletableFuture<AppendResponse> append(String peer, AppendRequest request) { return fail(); }
            public CompletableFuture<SnapshotResponse> snapshot(String peer, long term, String leader, long index,
                                                                 long snapshotTerm, ByteString bytes) { return fail(); }
        };
    }

    private static StreamObserver<SnapshotResponse> observer(CompletableFuture<SnapshotResponse> future) {
        return new StreamObserver<>() {
            public void onNext(SnapshotResponse value) { future.complete(value); }
            public void onError(Throwable error) { future.completeExceptionally(error); }
            public void onCompleted() { }
        };
    }
}
