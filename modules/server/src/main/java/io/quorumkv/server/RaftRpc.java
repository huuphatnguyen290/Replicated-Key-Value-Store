package io.quorumkv.server;

import io.grpc.Status;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import io.quorumkv.engine.SnapshotCodec;
import io.quorumkv.protocol.*;
import io.quorumkv.raft.RaftNode;
import com.google.protobuf.ByteString;
import java.io.IOException;
import java.util.concurrent.Semaphore;

final class RaftRpc extends RaftServiceGrpc.RaftServiceImplBase {
    private final RaftNode node;
    private final Settings settings;
    private final Semaphore snapshots = new Semaphore(1);

    RaftRpc(RaftNode node, Settings settings) {
        this.node = node;
        this.settings = settings;
    }

    @Override public void requestVote(VoteRequest request, StreamObserver<VoteResponse> response) {
        RpcReply.send(node.vote(request), response);
    }

    @Override public void appendEntries(AppendRequest request, StreamObserver<AppendResponse> response) {
        RpcReply.send(node.append(request), response);
    }

    @Override public StreamObserver<SnapshotChunk> installSnapshot(StreamObserver<SnapshotResponse> response) {
        if (!snapshots.tryAcquire()) {
            response.onError(Status.RESOURCE_EXHAUSTED.withDescription("Snapshot transfer already active")
                    .asRuntimeException());
            return new StreamObserver<>() {
                public void onNext(SnapshotChunk ignored) {}
                public void onError(Throwable ignored) {}
                public void onCompleted() {}
            };
        }

        var stream = (ServerCallStreamObserver<SnapshotResponse>) response;
        stream.disableAutoRequest();
        stream.request(1);
        return new StreamObserver<>() {
            private final ByteString.Output bytes = ByteString.newOutput();
            private SnapshotChunk header;
            private boolean end;
            private boolean done;

            @Override public void onNext(SnapshotChunk chunk) {
                if (done) return;
                if (header == null) header = chunk.toBuilder().clearData().build();
                if (end || chunk.getData().isEmpty() || chunk.getData().size() > 64 * 1024
                        || !settings.peers().containsKey(chunk.getLeaderId()) || chunk.getTerm() <= 0
                        || chunk.getIndex() <= 0 || chunk.getSnapshotTerm() <= 0
                        || chunk.getTerm() != header.getTerm() || !chunk.getLeaderId().equals(header.getLeaderId())
                        || chunk.getIndex() != header.getIndex() || chunk.getSnapshotTerm() != header.getSnapshotTerm()
                        || chunk.getOffset() != bytes.size()
                        || bytes.size() + (long) chunk.getData().size() > settings.raft().snapshotBytes()) {
                    reject(Status.INVALID_ARGUMENT.withDescription("Invalid snapshot chunk"));
                    return;
                }
                try {
                    chunk.getData().writeTo(bytes);
                    end = chunk.getLast();
                    stream.request(1);
                } catch (IOException badChunk) {
                    reject(Status.DATA_LOSS.withDescription("Snapshot chunk could not be read"));
                }
            }

            @Override public void onCompleted() {
                if (done) return;
                if (!end) {
                    reject(Status.INVALID_ARGUMENT.withDescription("Incomplete snapshot stream"));
                    return;
                }
                try {
                    SnapshotState state = SnapshotCodec.decode(bytes.toByteString());
                    if (state.getIndex() != header.getIndex() || state.getTerm() != header.getSnapshotTerm()) {
                        reject(Status.INVALID_ARGUMENT.withDescription("Snapshot metadata mismatch"));
                        return;
                    }
                    done = true;
                    var install = node.install(header.getTerm(), header.getLeaderId(), state);
                    install.whenComplete((ignored, failure) -> snapshots.release());
                    RpcReply.send(install, response);
                } catch (IOException badSnapshot) {
                    reject(Status.DATA_LOSS.withDescription("Invalid snapshot checksum or payload"));
                }
            }

            @Override public void onError(Throwable ignored) {
                if (!done) {
                    done = true;
                    snapshots.release();
                }
            }

            private void reject(Status status) {
                done = true;
                snapshots.release();
                response.onError(status.asRuntimeException());
            }
        };
    }
}
