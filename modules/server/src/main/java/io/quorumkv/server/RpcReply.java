package io.quorumkv.server;

import io.grpc.*;
import io.grpc.stub.StreamObserver;
import io.quorumkv.protocol.CommandResult;
import io.quorumkv.raft.RaftUnavailable;
import java.util.concurrent.*;
import java.util.function.Function;

final class RpcReply {
    private static final Metadata.Key<String> LEADER = Metadata.Key.of("qkv-leader", Metadata.ASCII_STRING_MARSHALLER);

    private RpcReply() {}

    static <T> void send(CompletableFuture<T> result, StreamObserver<T> observer) {
        send(result, Function.identity(), observer);
    }

    static <T, R> void send(CompletableFuture<T> result, Function<T, R> mapper, StreamObserver<R> observer) {
        Context context = Context.current();
        Context.CancellationListener listener = ignored -> result.cancel(false);
        context.addListener(listener, Runnable::run);
        result.whenComplete((value, failure) -> {
            context.removeListener(listener);
            if (context.isCancelled()) return;
            if (failure != null) {
                observer.onError(status(failure));
            } else if (value instanceof CommandResult command && command.getRequestIdConflict()) {
                observer.onError(Status.ALREADY_EXISTS.withDescription("Request ID was used for another command")
                        .asRuntimeException());
            } else {
                observer.onNext(mapper.apply(value));
                observer.onCompleted();
            }
        });
    }

    private static StatusRuntimeException status(Throwable failure) {
        Throwable error = failure instanceof CompletionException ? failure.getCause() : failure;
        if (error instanceof RaftUnavailable unavailable) {
            var headers = new Metadata();
            if (!unavailable.leader().isEmpty()) headers.put(LEADER, unavailable.leader());
            Status kind = unavailable.overloaded() ? Status.RESOURCE_EXHAUSTED : Status.UNAVAILABLE;
            return kind.withDescription(error.getMessage()).asRuntimeException(headers);
        }
        if (error instanceof TimeoutException) return Status.DEADLINE_EXCEEDED.asRuntimeException();
        if (error instanceof IllegalArgumentException) {
            return Status.INVALID_ARGUMENT.withDescription(error.getMessage()).asRuntimeException();
        }
        return Status.INTERNAL.withDescription("Request could not be completed").asRuntimeException();
    }
}
