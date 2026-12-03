package io.quorumkv.client;

import com.google.common.util.concurrent.*;
import com.google.protobuf.ByteString;
import io.grpc.*;
import io.quorumkv.protocol.*;
import java.io.IOException;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.Function;

/** A thread-safe client with one reusable channel per configured endpoint. */
public final class KvClient implements AutoCloseable {
    private static final Metadata.Key<String> LEADER = Metadata.Key.of("qkv-leader", Metadata.ASCII_STRING_MARSHALLER);
    private final List<String> nodes;
    private final ClientOptions options;
    private final ClientChannels channels;
    private final String clientId;
    private final AtomicLong sequence = new AtomicLong();
    private final AtomicInteger cursor = new AtomicInteger();
    private final AtomicReference<String> preferred = new AtomicReference<>();
    private final LongAdder retryAttempts = new LongAdder();
    private final ScheduledThreadPoolExecutor retries;
    private final Set<CompletableFuture<?>> active = ConcurrentHashMap.newKeySet();
    private final Semaphore capacity;
    private final AtomicBoolean closed = new AtomicBoolean();

    public KvClient(List<Endpoint> endpoints, ClientOptions options, String clientId) throws IOException {
        if (endpoints.isEmpty() || clientId.isBlank()) throw new IllegalArgumentException("Endpoints and a client ID are required");
        this.options = options;
        this.clientId = clientId;
        nodes = endpoints.stream().map(Endpoint::id).toList();
        channels = new ClientChannels(endpoints, options);
        capacity = new Semaphore(options.maxInFlight());
        retries = new ScheduledThreadPoolExecutor(1, Thread.ofPlatform().name("kv-retries").daemon().factory());
        retries.setRemoveOnCancelPolicy(true);
    }

    public static KvClient connect(List<Endpoint> endpoints) throws IOException {
        return new KvClient(endpoints, ClientOptions.defaults(), UUID.randomUUID().toString());
    }

    public RequestId nextRequestId() {
        return RequestId.newBuilder().setClientId(clientId).setSequence(sequence.incrementAndGet()).build();
    }

    public long retryAttempts() {
        return retryAttempts.sum();
    }

    public CommandResult put(String key, ByteString value) { return await(putAsync(key, value)); }
    public Value get(String key) { return await(getAsync(key)); }
    public boolean exists(String key) { return await(existsAsync(key)).getExists(); }
    public CommandResult delete(String key) { return await(deleteAsync(key)); }
    public CommandResult compareAndSwap(String key, ByteString expected, ByteString value) {
        return await(compareAndSwapAsync(key, expected, value));
    }
    public CommandResult batch(List<Mutation> mutations) { return await(batchAsync(nextRequestId(), mutations)); }
    public NodeStatus status(String node) { return await(statusAsync(node)); }

    public CompletableFuture<CommandResult> putAsync(String key, ByteString value) {
        return putAsync(nextRequestId(), key, value);
    }

    public CompletableFuture<CommandResult> putAsync(RequestId id, String key, ByteString value) {
        var request = PutRequest.newBuilder().setId(id).setKey(key).setValue(value).build();
        return routed(true, stub -> stub.put(request));
    }

    public CompletableFuture<Value> getAsync(String key) {
        var request = GetRequest.newBuilder().setKey(key).build();
        return routed(true, stub -> stub.get(request));
    }

    public CompletableFuture<Value> localReadAsync(String node, String key) {
        var request = GetRequest.newBuilder().setKey(key).setAllowStale(true).build();
        return direct(node, stub -> stub.get(request));
    }

    public CompletableFuture<Value> readFromAsync(String node, String key) {
        var request = GetRequest.newBuilder().setKey(key).build();
        return direct(node, stub -> stub.get(request));
    }

    public CompletableFuture<CommandResult> writeToAsync(String node, PutRequest request) {
        return direct(node, stub -> stub.put(request));
    }

    public CompletableFuture<ExistsResponse> existsAsync(String key) {
        var request = GetRequest.newBuilder().setKey(key).build();
        return routed(true, stub -> stub.exists(request));
    }

    public CompletableFuture<CommandResult> deleteAsync(String key) {
        return deleteAsync(nextRequestId(), key);
    }

    public CompletableFuture<CommandResult> deleteAsync(RequestId id, String key) {
        var request = DeleteRequest.newBuilder().setId(id).setKey(key).build();
        return routed(true, stub -> stub.delete(request));
    }

    public CompletableFuture<CommandResult> compareAndSwapAsync(String key, ByteString expected, ByteString value) {
        return compareAndSwapAsync(nextRequestId(), key, expected, value);
    }

    public CompletableFuture<CommandResult> compareAndSwapAsync(RequestId id, String key,
                                                                 ByteString expected, ByteString value) {
        var request = CasRequest.newBuilder().setId(id).setKey(key).setValue(value);
        if (expected != null) request.setExpected(expected);
        var immutable = request.build();
        return routed(true, stub -> stub.compareAndSwap(immutable));
    }

    public CompletableFuture<CommandResult> batchAsync(RequestId id, List<Mutation> mutations) {
        var request = BatchRequest.newBuilder().setId(id).addAllMutations(mutations).build();
        return routed(true, stub -> stub.batchWrite(request));
    }

    public CompletableFuture<NodeStatus> statusAsync(String node) {
        return direct(node, stub -> stub.getClusterStatus(StatusRequest.getDefaultInstance()));
    }

    public CompletableFuture<Leader> leaderAsync() {
        // A status lookup is advisory. Ask every reachable member so a partitioned old leader is not preferred.
        List<CompletableFuture<Leader>> calls = nodes.stream()
                .map(node -> direct(node, stub -> stub.getLeader(StatusRequest.getDefaultInstance()))).toList();
        List<CompletableFuture<Leader>> answers = calls.stream()
                .map(call -> call.exceptionally(ignored -> Leader.getDefaultInstance())).toList();
        var discovery = CompletableFuture.allOf(answers.toArray(CompletableFuture[]::new)).thenApply(ignored -> answers.stream()
                .map(CompletableFuture::join).filter(candidate -> !candidate.getId().isEmpty())
                .max(Comparator.comparingLong(Leader::getTerm))
                .orElseThrow(() -> Status.UNAVAILABLE.withDescription("No leader reported").asRuntimeException()));
        discovery.whenComplete((ignored, error) -> {
            if (discovery.isCancelled()) calls.forEach(call -> call.cancel(false));
        });
        return discovery;
    }

    private <T> CompletableFuture<T> routed(boolean preferLeader,
            Function<KeyValueServiceGrpc.KeyValueServiceFutureStub, ListenableFuture<T>> call) {
        return start(null, preferLeader, call);
    }

    private <T> CompletableFuture<T> direct(String target,
            Function<KeyValueServiceGrpc.KeyValueServiceFutureStub, ListenableFuture<T>> call) {
        if (!nodes.contains(target)) throw new IllegalArgumentException("Unknown node " + target);
        return start(target, false, call);
    }

    private <T> CompletableFuture<T> start(String fixed, boolean routed,
            Function<KeyValueServiceGrpc.KeyValueServiceFutureStub, ListenableFuture<T>> call) {
        if (closed.get()) return CompletableFuture.failedFuture(Status.CANCELLED.asRuntimeException());
        if (!capacity.tryAcquire()) return CompletableFuture.failedFuture(Status.RESOURCE_EXHAUSTED
                .withDescription("Client capacity reached").asRuntimeException());
        var operation = new Operation<>(fixed, routed, call);
        active.add(operation.result);
        operation.result.whenComplete((ignored, error) -> {
            active.remove(operation.result);
            capacity.release();
            operation.stop();
        });
        if (closed.get()) operation.result.cancel(false);
        else operation.tryNode();
        return operation.result;
    }

    private final class Operation<T> {
        final CompletableFuture<T> result = new CompletableFuture<>();
        final long deadline = System.nanoTime() + options.timeout().toNanos();
        final Function<KeyValueServiceGrpc.KeyValueServiceFutureStub, ListenableFuture<T>> call;
        final String fixed;
        final boolean routed;
        final AtomicReference<Future<?>> inFlight = new AtomicReference<>();
        final AtomicReference<Future<?>> timer = new AtomicReference<>();
        final int start = cursor.getAndIncrement();
        int attempt;
        String hint;

        Operation(String fixed, boolean routed,
                  Function<KeyValueServiceGrpc.KeyValueServiceFutureStub, ListenableFuture<T>> call) {
            this.fixed = fixed;
            this.routed = routed;
            this.call = call;
            if (routed) hint = preferred.get();
        }

        void tryNode() {
            if (result.isDone()) return;
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                result.completeExceptionally(Status.DEADLINE_EXCEEDED.asRuntimeException());
                return;
            }
            String node = fixed != null ? fixed : hint != null ? hint : nodes.get(Math.floorMod(start + attempt, nodes.size()));
            hint = null;
            if (attempt > 0) retryAttempts.increment();
            attempt++;
            ListenableFuture<T> request;
            try {
                request = call.apply(channels.stub(node).withDeadlineAfter(
                        Math.min(options.attemptTimeout().toNanos(), remaining), TimeUnit.NANOSECONDS));
            } catch (RuntimeException error) {
                result.completeExceptionally(error);
                return;
            }
            inFlight.set(request);
            if (result.isDone()) request.cancel(true);
            Futures.addCallback(request, new FutureCallback<>() {
                @Override public void onSuccess(T value) {
                    if (routed) preferred.set(node);
                    result.complete(value);
                }

                @Override public void onFailure(Throwable error) {
                    if (result.isDone()) return;
                    var code = Status.fromThrowable(error).getCode();
                    if (fixed != null || attempt >= options.maxAttempts()
                            || (code != Status.Code.UNAVAILABLE && code != Status.Code.DEADLINE_EXCEEDED
                            && code != Status.Code.RESOURCE_EXHAUSTED)) {
                        result.completeExceptionally(error);
                        return;
                    }
                    preferred.compareAndSet(node, null);
                    Metadata headers = Status.trailersFromThrowable(error);
                    String redirect = headers == null ? null : headers.get(LEADER);
                    if (redirect != null && !redirect.equals(node) && nodes.contains(redirect)) hint = redirect;
                    long delay = hint != null ? 0 : Math.min(250, 5L << Math.min(6, attempt - 1));
                    long jitter = delay == 0 ? 0 : ThreadLocalRandom.current().nextLong(delay / 2 + 1);
                    long nanos = Math.max(0, Math.min(TimeUnit.MILLISECONDS.toNanos(delay + jitter),
                            deadline - System.nanoTime()));
                    try {
                        Future<?> scheduled = retries.schedule(Operation.this::tryNode, nanos, TimeUnit.NANOSECONDS);
                        timer.set(scheduled);
                        if (result.isDone()) scheduled.cancel(false);
                    } catch (RejectedExecutionException stopped) {
                        result.cancel(false);
                    }
                }
            }, MoreExecutors.directExecutor());
        }

        void stop() {
            Future<?> request = inFlight.get();
            if (request != null) request.cancel(true);
            Future<?> scheduled = timer.get();
            if (scheduled != null) scheduled.cancel(false);
        }
    }

    public static <T> T await(CompletableFuture<T> result) {
        try {
            return result.get();
        } catch (InterruptedException interrupted) {
            result.cancel(false);
            Thread.currentThread().interrupt();
            throw Status.CANCELLED.withCause(interrupted).asRuntimeException();
        } catch (ExecutionException failed) {
            if (failed.getCause() instanceof RuntimeException error) throw error;
            throw new CompletionException(failed.getCause());
        }
    }

    @Override public void close() {
        if (!closed.compareAndSet(false, true)) return;
        active.forEach(result -> result.cancel(false));
        retries.shutdownNow();
        channels.close();
    }
}
