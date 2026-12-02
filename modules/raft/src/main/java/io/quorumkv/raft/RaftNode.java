package io.quorumkv.raft;

import io.quorumkv.engine.Journal;
import io.quorumkv.protocol.*;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.random.RandomGenerator;

/** Bridges RPC threads, the consensus mailbox, and the durable journal writer. */
public final class RaftNode implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(RaftNode.class.getName());
    private final Journal journal;
    private final ScheduledThreadPoolExecutor loop;
    private final ExecutorService disk;
    private final ArrayDeque<Runnable> deferred = new ArrayDeque<>();
    private final Set<CompletableFuture<?>> pending = ConcurrentHashMap.newKeySet();
    private final Semaphore clients;
    private final Semaphore internal;
    private final Semaphore clientBytes;
    private final Semaphore peerBytes;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final RaftCore core;
    private final String id;
    private final LongSupplier clock;
    private final ScheduledFuture<?> timer;
    private boolean awaitingDisk;
    private volatile Throwable failure;
    private volatile int pendingMailbox;
    private volatile long journalWrites;
    private volatile long journalNanos;
    private volatile long checkpoints;
    private volatile long checkpointNanos;

    public RaftNode(RaftConfig config, Journal journal, RaftTransport transport) throws IOException {
        this(config, journal, transport, System::nanoTime, new SplittableRandom());
    }

    RaftNode(RaftConfig config, Journal journal, RaftTransport transport, LongSupplier clock,
             RandomGenerator random) throws IOException {
        this.journal = Objects.requireNonNull(journal);
        this.clock = clock;
        id = config.id();
        Journal.Image image = journal.recover();
        clients = new Semaphore(config.maxPending());
        internal = new Semaphore(64);
        clientBytes = new Semaphore(config.maxUncommittedBytes());
        peerBytes = new Semaphore(config.maxUncommittedBytes());
        loop = new ScheduledThreadPoolExecutor(1, Thread.ofPlatform().daemon().name("raft-" + id).factory());
        loop.setRemoveOnCancelPolicy(true);
        disk = Executors.newSingleThreadExecutor(Thread.ofPlatform().daemon().name("wal-" + id).factory());
        core = new RaftCore(config, new Runtime(), transport, random, image);
        long tick = config.tick().toNanos();
        timer = loop.scheduleWithFixedDelay(() -> {
            if (!awaitingDisk) run(core::tick);
        }, tick, tick, TimeUnit.NANOSECONDS);
    }

    public CompletableFuture<VoteResponse> vote(VoteRequest request) {
        return submit(internal, response -> core.vote(request, response));
    }

    public CompletableFuture<AppendResponse> append(AppendRequest request) {
        return submit(internal, peerBytes, request.getSerializedSize(), response -> core.append(request, response));
    }

    public CompletableFuture<SnapshotResponse> install(long term, String leader, SnapshotState state) {
        return submit(internal, response -> core.install(term, leader, state, response));
    }

    public CompletableFuture<CommandResult> write(Command command) {
        return submit(clients, clientBytes, command.getSerializedSize(), response -> core.write(command, response));
    }

    public CompletableFuture<Value> read(String key, boolean stale) {
        return submit(clients, response -> core.read(key, stale, response));
    }

    public CompletableFuture<NodeStatus> status() {
        return submit(internal, core::status);
    }

    public boolean healthy() {
        return !closed.get() && failure == null;
    }

    public record DiskMetrics(long journalWrites, long journalNanos, long checkpoints, long checkpointNanos) { }

    public DiskMetrics diskMetrics() {
        return new DiskMetrics(journalWrites, journalNanos, checkpoints, checkpointNanos);
    }

    public int pendingRequests() {
        return pending.size();
    }

    public int queueDepth() {
        return loop.getQueue().size() + pendingMailbox;
    }

    private <T> CompletableFuture<T> submit(Semaphore admission, Consumer<CompletableFuture<T>> action) {
        return submit(admission, null, 0, action);
    }

    private <T> CompletableFuture<T> submit(Semaphore admission, Semaphore bytes, int size,
                                            Consumer<CompletableFuture<T>> action) {
        if (!healthy()) return CompletableFuture.failedFuture(RaftUnavailable.stopped());
        if (!admission.tryAcquire()) return CompletableFuture.failedFuture(RaftUnavailable.overload());
        if (bytes != null && !bytes.tryAcquire(size)) {
            admission.release();
            return CompletableFuture.failedFuture(RaftUnavailable.overload());
        }
        var result = new CompletableFuture<T>();
        var references = new AtomicInteger(2);
        Runnable release = () -> {
            if (references.decrementAndGet() == 0) {
                if (bytes != null) bytes.release(size);
                admission.release();
            }
        };
        pending.add(result);
        result.whenComplete((ignored, error) -> {
            pending.remove(result);
            release.run();
        });
        if (!healthy()) {
            release.run();
            result.completeExceptionally(RaftUnavailable.stopped());
        } else {
            post(() -> {
                try {
                    if (!result.isDone()) action.accept(result);
                } finally {
                    release.run();
                }
            });
        }
        return result;
    }

    private void post(Runnable action) {
        try {
            loop.execute(() -> {
                if (!healthy()) return;
                if (awaitingDisk) {
                    deferred.addLast(action);
                    pendingMailbox = deferred.size();
                } else run(action);
            });
        } catch (RejectedExecutionException stopped) {
            if (!closed.get()) fail(stopped);
        }
    }

    private void run(Runnable action) {
        if (!healthy()) return;
        try {
            action.run();
        } catch (RuntimeException problem) {
            fail(problem);
        }
    }

    private void beginDisk(IoAction write, Runnable durable, boolean checkpoint) {
        if (awaitingDisk) throw new IllegalStateException("Overlapping journal transactions");
        awaitingDisk = true;
        disk.execute(() -> {
            long start = clock.getAsLong();
            try {
                write.run();
                long elapsed = clock.getAsLong() - start;
                if (checkpoint) {
                    checkpointNanos += elapsed;
                    checkpoints++;
                } else {
                    journalNanos += elapsed;
                    journalWrites++;
                }
                loop.execute(() -> {
                    awaitingDisk = false;
                    run(durable);
                    while (healthy() && !awaitingDisk && !deferred.isEmpty()) {
                        Runnable queued = deferred.removeFirst();
                        pendingMailbox = deferred.size();
                        run(queued);
                    }
                });
            } catch (IOException | RuntimeException problem) {
                if (!closed.get()) fail(problem);
            }
        });
    }

    private void fail(Throwable cause) {
        failure = cause;
        LOG.log(System.Logger.Level.ERROR, "event=node_failed node_id=" + id, cause);
        pending.forEach(response -> response.completeExceptionally(RaftUnavailable.stopped()));
    }

    @Override public void close() throws IOException {
        if (!closed.compareAndSet(false, true)) return;
        timer.cancel(false);
        pending.forEach(response -> response.completeExceptionally(RaftUnavailable.stopped()));
        loop.shutdown();
        disk.shutdown();
        try {
            if (!disk.awaitTermination(30, TimeUnit.SECONDS)) {
                disk.shutdownNow();
                throw new IOException("Journal writer did not stop");
            }
            journal.close();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while stopping journal writer", interrupted);
        }
    }

    @FunctionalInterface
    private interface IoAction { void run() throws IOException; }

    private final class Runtime implements RaftRuntime {
        @Override public long now() { return clock.getAsLong(); }
        @Override public void dispatch(Runnable action) { post(action); }
        @Override public void write(List<JournalRecord> changes, Runnable durable) {
            beginDisk(() -> journal.write(changes), durable, false);
        }
        @Override public void checkpoint(Journal.Image image, Runnable durable) {
            beginDisk(() -> journal.checkpoint(image), durable, true);
        }
        @Override public void event(String name, long term, long index) {
            LOG.log(System.Logger.Level.INFO, "event={0} node_id={1} term={2} log_index={3}", name, id,
                    Long.toString(term), Long.toString(index));
        }
    }
}
