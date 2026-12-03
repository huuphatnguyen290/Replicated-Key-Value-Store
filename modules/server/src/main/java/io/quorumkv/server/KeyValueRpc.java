package io.quorumkv.server;

import io.grpc.stub.StreamObserver;
import io.quorumkv.engine.RequestLimits;
import io.quorumkv.protocol.*;
import io.quorumkv.raft.RaftNode;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

final class KeyValueRpc extends KeyValueServiceGrpc.KeyValueServiceImplBase {
    private static final System.Logger LOG = System.getLogger(KeyValueRpc.class.getName());
    private final RaftNode node;
    private final RequestLimits limits;
    private final Duration deadline;
    private final NodeMetrics metrics;
    private final String nodeId;

    KeyValueRpc(RaftNode node, Settings settings, NodeMetrics metrics) {
        this.node = node;
        limits = settings.limits();
        deadline = settings.requestDeadline();
        this.metrics = metrics;
        nodeId = settings.raft().id();
    }

    @Override public void put(PutRequest request, StreamObserver<CommandResult> response) {
        write(request.getId(), List.of(Mutation.newBuilder().setKind(Mutation.Kind.PUT)
                .setKey(request.getKey()).setValue(request.getValue()).build()), response);
    }

    @Override public void delete(DeleteRequest request, StreamObserver<CommandResult> response) {
        write(request.getId(), List.of(Mutation.newBuilder().setKind(Mutation.Kind.DELETE)
                .setKey(request.getKey()).build()), response);
    }

    @Override public void compareAndSwap(CasRequest request, StreamObserver<CommandResult> response) {
        var mutation = Mutation.newBuilder().setKind(Mutation.Kind.COMPARE_AND_SWAP)
                .setKey(request.getKey()).setValue(request.getValue());
        if (request.hasExpected()) mutation.setExpected(request.getExpected());
        write(request.getId(), List.of(mutation.build()), response);
    }

    @Override public void batchWrite(BatchRequest request, StreamObserver<CommandResult> response) {
        write(request.getId(), request.getMutationsList(), response);
    }

    private void write(RequestId id, List<Mutation> mutations, StreamObserver<CommandResult> response) {
        var command = Command.newBuilder().setRequestId(id).addAllMutations(mutations).build();
        CompletableFuture<CommandResult> result;
        long start = System.nanoTime();
        try {
            limits.command(command);
            if (LOG.isLoggable(System.Logger.Level.DEBUG)) {
                String client = java.util.Base64.getUrlEncoder().withoutPadding().encodeToString(
                        id.getClientId().getBytes(java.nio.charset.StandardCharsets.UTF_8));
                LOG.log(System.Logger.Level.DEBUG, "event=write_received node_id={0} client_id_b64={1} sequence={2} rpc=write",
                        nodeId, client, Long.toString(id.getSequence()));
            }
            result = timed(node.write(command));
        } catch (IllegalArgumentException invalid) {
            result = CompletableFuture.failedFuture(invalid);
        }
        result.whenComplete((value, failure) ->
                metrics.record("write", start, failure == null && !value.getRequestIdConflict()));
        RpcReply.send(result, response);
    }

    @Override public void get(GetRequest request, StreamObserver<Value> response) {
        RpcReply.send(read(request), response);
    }

    @Override public void exists(GetRequest request, StreamObserver<ExistsResponse> response) {
        RpcReply.send(read(request), value -> ExistsResponse.newBuilder().setExists(value.hasValue())
                .setAppliedIndex(value.getAppliedIndex()).setNodeId(value.getNodeId()).build(), response);
    }

    private CompletableFuture<Value> read(GetRequest request) {
        long start = System.nanoTime();
        CompletableFuture<Value> result;
        try {
            limits.key(request.getKey());
            result = timed(node.read(request.getKey(), request.getAllowStale()));
        } catch (IllegalArgumentException invalid) {
            result = CompletableFuture.failedFuture(invalid);
        }
        result.whenComplete((value, failure) -> metrics.record(
                request.getAllowStale() ? "stale_read" : "read", start, failure == null));
        return result;
    }

    @Override public void getClusterStatus(StatusRequest request, StreamObserver<NodeStatus> response) {
        RpcReply.send(timed(node.status()), response);
    }

    @Override public void getLeader(StatusRequest request, StreamObserver<Leader> response) {
        RpcReply.send(timed(node.status()), NodeStatus::getLeader, response);
    }

    private <T> CompletableFuture<T> timed(CompletableFuture<T> future) {
        return future.orTimeout(deadline.toNanos(), TimeUnit.NANOSECONDS);
    }
}
