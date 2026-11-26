package io.quorumkv.server;

import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.*;
import io.quorumkv.protocol.*;
import io.quorumkv.raft.RaftTransport;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

final class GrpcRaftTransport implements RaftTransport, AutoCloseable {
    private static final int CHUNK_BYTES = 64 * 1024;
    private final Settings settings;
    private final Map<String, ManagedChannel> channels = new HashMap<>();
    private final Map<String, RaftServiceGrpc.RaftServiceStub> stubs = new HashMap<>();

    GrpcRaftTransport(Settings settings) throws IOException {
        this.settings = settings;
        try {
            for (var peer : settings.peers().entrySet()) {
                var builder = NettyChannelBuilder.forTarget(peer.getValue()).disableRetry();
                RpcSecurity.configure(builder, settings.raftTls());
                var channel = builder.build();
                channels.put(peer.getKey(), channel);
                stubs.put(peer.getKey(), RpcSecurity.attach(RaftServiceGrpc.newStub(channel), settings.raftToken()));
            }
        } catch (IOException | RuntimeException failure) {
            close();
            throw failure;
        }
    }

    @Override public CompletableFuture<VoteResponse> vote(String peer, VoteRequest request) {
        return unary(observer -> peerStub(peer).requestVote(request, observer));
    }

    @Override public CompletableFuture<AppendResponse> append(String peer, AppendRequest request) {
        return unary(observer -> peerStub(peer).appendEntries(request, observer));
    }

    private RaftServiceGrpc.RaftServiceStub peerStub(String peer) {
        return stubs.get(peer).withDeadlineAfter(settings.peerDeadline().toNanos(), TimeUnit.NANOSECONDS);
    }

    @Override public CompletableFuture<SnapshotResponse> snapshot(String peer, long term, String leader,
            long index, long snapshotTerm, ByteString bytes) {
        var result = new CompletableFuture<SnapshotResponse>();
        var observer = new ClientResponseObserver<SnapshotChunk, SnapshotResponse>() {
            private int offset;
            private boolean sent;

            @Override public void beforeStart(ClientCallStreamObserver<SnapshotChunk> stream) {
                stream.setOnReadyHandler(() -> {
                    while (!sent && stream.isReady() && !result.isDone()) {
                        int end = Math.min(bytes.size(), offset + CHUNK_BYTES);
                        boolean last = end == bytes.size();
                        stream.onNext(SnapshotChunk.newBuilder().setTerm(term).setLeaderId(leader)
                                .setIndex(index).setSnapshotTerm(snapshotTerm).setOffset(offset)
                                .setData(bytes.substring(offset, end)).setLast(last).build());
                        offset = end;
                        if (last) {
                            sent = true;
                            stream.onCompleted();
                        }
                    }
                });
            }
            @Override public void onNext(SnapshotResponse response) { result.complete(response); }
            @Override public void onError(Throwable error) { result.completeExceptionally(error); }
            @Override public void onCompleted() { completeIfEmpty(result); }
        };
        try {
            stubs.get(peer).withDeadlineAfter(settings.snapshotDeadline().toNanos(), TimeUnit.NANOSECONDS)
                    .installSnapshot(observer);
        } catch (RuntimeException failure) {
            result.completeExceptionally(failure);
        }
        return result;
    }

    private static <T> CompletableFuture<T> unary(Consumer<StreamObserver<T>> call) {
        var result = new CompletableFuture<T>();
        try {
            call.accept(new StreamObserver<>() {
                @Override public void onNext(T value) { result.complete(value); }
                @Override public void onError(Throwable error) { result.completeExceptionally(error); }
                @Override public void onCompleted() { completeIfEmpty(result); }
            });
        } catch (RuntimeException failure) {
            result.completeExceptionally(failure);
        }
        return result;
    }

    private static void completeIfEmpty(CompletableFuture<?> result) {
        if (!result.isDone()) result.completeExceptionally(new IOException("No Raft response"));
    }

    @Override public void close() { channels.values().forEach(ManagedChannel::shutdownNow); }
}
