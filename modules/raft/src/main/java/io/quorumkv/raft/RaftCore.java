package io.quorumkv.raft;

import com.google.protobuf.ByteString;
import io.quorumkv.engine.Journal;
import io.quorumkv.engine.KeyValueState;
import io.quorumkv.engine.SnapshotCodec;
import io.quorumkv.protocol.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.BiConsumer;
import java.util.random.RandomGenerator;

/** Every method and completion runs through the same serialized runtime. */
final class RaftCore {
    private record Write(Command command, CompletableFuture<CommandResult> response, int bytes) {}

    private final RaftConfig config;
    private final RaftRuntime runtime;
    private final RaftTransport transport;
    private final RandomGenerator random;
    private final KeyValueState machine = new KeyValueState();
    private final RaftLog log;
    private final List<String> peers;
    private final Set<String> votes = new HashSet<>();
    private final Map<String, FollowerProgress> followers = new HashMap<>();
    private final List<Write> writes = new ArrayList<>();
    private final Map<Long, CompletableFuture<CommandResult>> applying = new HashMap<>();
    private final List<ReadRound.Request> reads = new ArrayList<>();

    private HardState hardState;
    private NodeRole role = NodeRole.FOLLOWER;
    private String leader = "";
    private long electionDeadline;
    private long commitIndex;
    private long applied;
    private long nextReadContext;
    private long snapshotAttemptIndex;
    private long queuedWriteBytes;
    private long uncommittedBytes;
    private long electionStartedAt;
    private long electionsStarted;
    private long electionsWon;
    private long electionNanos;
    private long appendReplies;
    private long appendNanos;
    private long installedSnapshots;
    private long snapshotInstallNanos;
    private ReadRound round;
    private ByteString encodedSnapshot;

    RaftCore(RaftConfig config, RaftRuntime runtime, RaftTransport transport,
             RandomGenerator random, Journal.Image image) {
        this.config = config;
        this.runtime = runtime;
        this.transport = transport;
        this.random = random;
        peers = config.peers();
        hardState = image.hardState();
        log = new RaftLog(image.snapshot(), image.entries());
        machine.restore(image.snapshot());
        applied = log.firstIndex();
        snapshotAttemptIndex = applied;
        applyThrough(image.commitIndex());
        resetElection();
    }

    private long term() { return hardState.getTerm(); }

    private void resetElection() {
        long duration = random.nextLong(config.electionMin().toNanos(), config.electionMax().toNanos());
        electionDeadline = runtime.now() + duration;
    }

    void tick() {
        if (role != NodeRole.LEADER) {
            if (runtime.now() - electionDeadline >= 0) startElection();
            else maybeCompact();
            return;
        }
        writes.removeIf(write -> {
            if (!write.response().isDone()) return false;
            queuedWriteBytes -= write.bytes();
            return true;
        });
        applying.values().removeIf(CompletableFuture::isDone);
        reads.removeIf(read -> read.response().isDone());
        if (round != null && !round.hasRequests()) round = null;
        if (startReadRound()) replicate(false);
        if (maybeCompact()) return;
        if (!writes.isEmpty()) {
            flushWrites();
            return;
        }
        replicate(false);
    }

    private void startElection() {
        long newTerm = term() + 1;
        electionStartedAt = runtime.now();
        persistHardState(newTerm, config.id(), () -> {
            becomeFollower("");
            role = NodeRole.CANDIDATE;
            electionsStarted++;
            runtime.event("election_started", term(), log.lastIndex());
            resetElection();
            votes.add(config.id());
            if (votes.size() >= config.majority()) {
                becomeLeader();
                return;
            }
            VoteRequest request = VoteRequest.newBuilder().setTerm(term()).setCandidateId(config.id())
                    .setLastLogIndex(log.lastIndex()).setLastLogTerm(log.term(log.lastIndex())).build();
            for (String peer : peers) {
                receive(transport.vote(peer, request), (response, error) -> {
                    if (error != null || !peer.equals(response.getResponderId())) return;
                    if (response.getTerm() > term()) {
                        observeHigherTerm(response.getTerm());
                    } else if (role == NodeRole.CANDIDATE && term() == request.getTerm()
                            && response.getTerm() == term() && response.getGranted()
                            && votes.add(peer) && votes.size() >= config.majority()) {
                        becomeLeader();
                    }
                });
            }
        });
    }

    void vote(VoteRequest request, CompletableFuture<VoteResponse> response) {
        if (!peers.contains(request.getCandidateId()) || request.getTerm() <= 0
                || request.getLastLogIndex() < 0 || request.getLastLogTerm() < 0
                || request.getLastLogTerm() > request.getTerm() || request.getTerm() < term()) {
            response.complete(voteResponse(false));
            return;
        }
        boolean higher = request.getTerm() > term();
        String votedFor = higher ? "" : hardState.getVotedFor();
        long lastTerm = log.term(log.lastIndex());
        boolean fresh = request.getLastLogTerm() > lastTerm
                || (request.getLastLogTerm() == lastTerm && request.getLastLogIndex() >= log.lastIndex());
        boolean grant = fresh && (votedFor.isEmpty() || votedFor.equals(request.getCandidateId()));
        Runnable finish = () -> {
            if (higher) becomeFollower("");
            if (grant) resetElection();
            response.complete(voteResponse(grant));
        };
        if (higher || (grant && votedFor.isEmpty())) {
            persistHardState(request.getTerm(), grant ? request.getCandidateId() : "", finish);
        } else {
            finish.run();
        }
    }

    private VoteResponse voteResponse(boolean granted) {
        return VoteResponse.newBuilder().setTerm(term()).setGranted(granted).setResponderId(config.id()).build();
    }

    private void observeHigherTerm(long higher) {
        persistHardState(higher, "", () -> {
            becomeFollower("");
            resetElection();
        });
    }

    private void persistHardState(long newTerm, String votedFor, Runnable continuation) {
        HardState update = HardState.newBuilder().setTerm(newTerm).setVotedFor(votedFor).build();
        runtime.write(List.of(JournalRecord.newBuilder().setHardState(update).build()), () -> {
            hardState = update;
            continuation.run();
        });
    }

    private void becomeFollower(String nextLeader) {
        role = NodeRole.FOLLOWER;
        leader = nextLeader;
        votes.clear();
        followers.clear();
        var failure = RaftUnavailable.notLeader(nextLeader);
        writes.forEach(write -> write.response().completeExceptionally(failure));
        writes.clear();
        queuedWriteBytes = 0;
        applying.values().forEach(response -> response.completeExceptionally(failure));
        applying.clear();
        reads.forEach(read -> read.response().completeExceptionally(failure));
        reads.clear();
        if (round != null) {
            round.requests.forEach(read -> read.response().completeExceptionally(failure));
            round = null;
        }
    }

    private void becomeLeader() {
        role = NodeRole.LEADER;
        leader = config.id();
        electionsWon++;
        electionNanos += runtime.now() - electionStartedAt;
        runtime.event("leader_elected", term(), log.lastIndex());
        uncommittedBytes = 0;
        for (long index = commitIndex + 1; index <= log.lastIndex(); index++) {
            uncommittedBytes += entryBytes(log.entry(index).getCommand());
        }
        peers.forEach(peer -> followers.put(peer, new FollowerProgress(log.lastIndex() + 1)));
        LogEntry noop = LogEntry.newBuilder().setIndex(log.lastIndex() + 1).setTerm(term())
                .setCommand(Command.getDefaultInstance()).build();
        var update = LogUpdate.newBuilder().setKeepThrough(log.lastIndex()).addEntries(noop).build();
        runtime.write(List.of(logRecord(update)), () -> {
            log.update(update);
            uncommittedBytes += entryBytes(noop.getCommand());
            if (peers.isEmpty()) advanceCommit();
            else replicate(true);
        });
    }

    void write(Command command, CompletableFuture<CommandResult> response) {
        int bytes = entryBytes(command);
        if (role != NodeRole.LEADER) {
            response.completeExceptionally(RaftUnavailable.notLeader(leader));
        } else if (log.lastIndex() - commitIndex + writes.size() >= config.maxPending()
                || uncommittedBytes + queuedWriteBytes + bytes > config.maxUncommittedBytes()) {
            response.completeExceptionally(RaftUnavailable.overload());
        } else {
            writes.add(new Write(command, response, bytes));
            queuedWriteBytes += bytes;
        }
    }

    private void flushWrites() {
        var builder = LogUpdate.newBuilder().setKeepThrough(log.lastIndex());
        long index = log.lastIndex();
        long bytes = 0;
        int count = 0;
        for (Write write : writes) {
            if (count > 0 && (count >= config.appendEntries() || bytes + write.bytes() > config.appendBytes())) break;
            builder.addEntries(LogEntry.newBuilder().setIndex(++index).setTerm(term()).setCommand(write.command()));
            applying.put(index, write.response());
            count++;
            bytes += write.bytes();
        }
        writes.subList(0, count).clear();
        queuedWriteBytes -= bytes;
        long batchBytes = bytes;
        LogUpdate update = builder.build();
        runtime.write(List.of(logRecord(update)), () -> {
            log.update(update);
            uncommittedBytes += batchBytes;
            if (peers.isEmpty()) advanceCommit();
            else replicate(false);
        });
    }

    void append(AppendRequest request, CompletableFuture<AppendResponse> response) {
        if (!peers.contains(request.getLeaderId()) || request.getTerm() <= 0 || request.getTerm() < term()
                || !validAppend(request)) {
            response.complete(rejection(0, 0));
            return;
        }
        if (request.getTerm() > term()) {
            persistHardState(request.getTerm(), "", () -> appendCurrent(request, response));
        } else {
            appendCurrent(request, response);
        }
    }

    private static boolean validAppend(AppendRequest request) {
        if (request.getPrevIndex() < 0 || request.getPrevTerm() < 0
                || request.getPrevTerm() > request.getTerm() || request.getLeaderCommit() < 0) return false;
        long expected = request.getPrevIndex();
        long previousTerm = request.getPrevTerm();
        for (LogEntry entry : request.getEntriesList()) {
            if (entry.getIndex() != ++expected || entry.getTerm() < previousTerm
                    || entry.getTerm() <= 0 || entry.getTerm() > request.getTerm() || !entry.hasCommand()) return false;
            previousTerm = entry.getTerm();
        }
        return true;
    }

    private void acceptLeader(String nextLeader) {
        if (role != NodeRole.FOLLOWER || !leader.equals(nextLeader)) becomeFollower(nextLeader);
        resetElection();
    }

    private void appendCurrent(AppendRequest request, CompletableFuture<AppendResponse> response) {
        acceptLeader(request.getLeaderId());
        long prev = request.getPrevIndex();
        if (prev < log.firstIndex()) {
            response.complete(rejection(log.firstIndex() + 1, 0));
            return;
        }
        long previousTerm = log.term(prev);
        if (previousTerm == -1) {
            response.complete(rejection(log.lastIndex() + 1, 0));
            return;
        }
        if (previousTerm != request.getPrevTerm()) {
            response.complete(rejection(log.firstIndexOfTerm(prev), previousTerm));
            return;
        }
        LogUpdate update = log.reconcile(request, commitIndex);
        long matched = prev + request.getEntriesCount();
        long newCommit = Math.max(commitIndex, Math.min(request.getLeaderCommit(), matched));
        var changes = new ArrayList<JournalRecord>(2);
        if (update != null) changes.add(logRecord(update));
        if (newCommit > commitIndex) changes.add(commitRecord(newCommit));
        Runnable finish = () -> {
            if (update != null) log.update(update);
            applyThrough(newCommit);
            response.complete(AppendResponse.newBuilder().setTerm(term()).setSuccess(true).setMatchIndex(matched)
                    .setReadContext(request.getReadContext()).setResponderId(config.id()).build());
        };
        if (changes.isEmpty()) finish.run();
        else runtime.write(changes, finish);
    }

    private AppendResponse rejection(long index, long conflictTerm) {
        return AppendResponse.newBuilder().setTerm(term()).setConflictIndex(index)
                .setConflictTerm(conflictTerm).setResponderId(config.id()).build();
    }

    private void replicate(boolean force) {
        for (var follower : followers.entrySet()) {
            var progress = follower.getValue();
            long context = round == null ? 0 : round.context;
            boolean heartbeat = runtime.now() - progress.sentAt >= config.heartbeat().toNanos();
            if (progress.snapshotting && heartbeat && !progress.probing) {
                probeSnapshotFollower(follower.getKey(), progress);
            }
            if (!progress.inFlight && (force || heartbeat || progress.next <= log.lastIndex()
                    || (context != 0 && context != progress.readContext))) {
                sendAppend(follower.getKey(), progress, context);
            }
        }
    }

    private void sendAppend(String peer, FollowerProgress progress, long context) {
        if (progress.next <= log.firstIndex()) {
            sendSnapshot(peer, progress);
            return;
        }
        long prev = progress.next - 1;
        long sentTerm = term();
        var request = AppendRequest.newBuilder().setTerm(sentTerm).setLeaderId(config.id())
                .setPrevIndex(prev).setPrevTerm(log.term(prev)).setLeaderCommit(commitIndex)
                .setReadContext(context)
                .addAllEntries(log.from(progress.next, config.appendEntries(), config.appendBytes())).build();
        progress.inFlight = true;
        progress.sentAt = runtime.now();
        long launched = progress.sentAt;
        progress.readContext = context;
        receive(transport.append(peer, request), (response, error) -> {
            boolean validPeer = error == null && peer.equals(response.getResponderId());
            if (validPeer) {
                appendReplies++;
                appendNanos += runtime.now() - launched;
            }
            if (validPeer && response.getTerm() > term()) {
                observeHigherTerm(response.getTerm());
                return;
            }
            if (role != NodeRole.LEADER || term() != sentTerm) return;
            progress.inFlight = false;
            if (!validPeer || response.getTerm() != sentTerm) return;
            if (response.getSuccess()) {
                long sentThrough = prev + request.getEntriesCount();
                if (response.getMatchIndex() != sentThrough) return;
                progress.match = Math.max(progress.match, sentThrough);
                progress.next = progress.match + 1;
                if (round != null && context == round.context && response.getReadContext() == context
                        && round.confirm(peer, config.majority())) finishReadRound();
                advanceCommit();
            } else {
                long conflict = response.getConflictIndex();
                long sameTerm = response.getConflictTerm() == 0 ? -1 : log.lastIndexOfTerm(response.getConflictTerm());
                long proposed = sameTerm >= 0 ? sameTerm + 1 : conflict;
                if (proposed == progress.next || proposed < 1) proposed = progress.next - 1;
                progress.next = Math.max(progress.match + 1, Math.min(log.lastIndex() + 1, proposed));
            }
        });
    }

    private void advanceCommit() {
        long[] matched = new long[followers.size() + 1];
        matched[0] = log.lastIndex();
        int i = 1;
        for (var progress : followers.values()) matched[i++] = progress.match;
        Arrays.sort(matched);
        long candidate = matched[matched.length - config.majority()];
        if (candidate <= commitIndex || log.term(candidate) != term()) return;
        runtime.write(List.of(commitRecord(candidate)), () -> {
            applyThrough(candidate);
            startReadRound();
            replicate(false);
        });
    }

    private void applyThrough(long index) {
        commitIndex = index;
        while (applied < commitIndex) {
            LogEntry entry = log.entry(++applied);
            if (role == NodeRole.LEADER) uncommittedBytes -= entryBytes(entry.getCommand());
            CommandResult result = machine.apply(entry.getCommand());
            var future = applying.remove(applied);
            if (future != null) future.complete(result);
        }
    }

    void read(String key, boolean stale, CompletableFuture<Value> response) {
        if (stale) {
            response.complete(value(key));
        } else if (role != NodeRole.LEADER) {
            response.completeExceptionally(RaftUnavailable.notLeader(leader));
        } else {
            reads.add(new ReadRound.Request(key, response));
        }
    }

    private boolean startReadRound() {
        if (round != null || reads.isEmpty() || log.term(commitIndex) != term()) return false;
        round = new ReadRound(++nextReadContext, commitIndex, reads, config.id());
        reads.clear();
        if (peers.isEmpty()) {
            finishReadRound();
            return false;
        }
        return true;
    }

    private void finishReadRound() {
        if (applied < round.index) throw new IllegalStateException("Read index must be applied first");
        round.requests.forEach(read -> read.response().complete(value(read.key())));
        round = null;
    }

    private Value value(String key) {
        ByteString bytes = machine.get(key);
        var result = Value.newBuilder().setAppliedIndex(applied).setNodeId(config.id());
        if (bytes != null) result.setValue(bytes);
        return result.build();
    }

    void status(CompletableFuture<NodeStatus> response) {
        var status = NodeStatus.newBuilder().setId(config.id()).setRole(role.name())
                .setLeader(Leader.newBuilder().setId(leader).setTerm(term()))
                .setCommitIndex(commitIndex).setLastApplied(applied).setLastLogIndex(log.lastIndex())
                .setSnapshotIndex(log.firstIndex()).addAllVoters(config.voters())
                .setElectionsStarted(electionsStarted).setElectionsWon(electionsWon).setElectionNanos(electionNanos)
                .setAppendReplies(appendReplies).setAppendNanos(appendNanos)
                .setInstalledSnapshots(installedSnapshots).setSnapshotInstallNanos(snapshotInstallNanos)
                .setSnapshotBytes(log.snapshot().getSerializedSize());
        followers.forEach((peer, progress) -> status.putMatchIndices(peer, progress.match));
        response.complete(status.build());
    }

    private boolean maybeCompact() {
        if (applied - snapshotAttemptIndex < config.snapshotEntries()) return false;
        snapshotAttemptIndex = applied;
        SnapshotState snapshot = machine.snapshot(applied, log.term(applied));
        if (snapshot.getSerializedSize() + 4L > config.snapshotBytes()) return false;
        var suffix = log.suffix(snapshot);
        runtime.checkpoint(new Journal.Image(hardState, snapshot, suffix, commitIndex), () -> {
            log.replace(snapshot, suffix);
            encodedSnapshot = null;
        });
        return true;
    }

    private void sendSnapshot(String peer, FollowerProgress progress) {
        if (encodedSnapshot == null) encodedSnapshot = SnapshotCodec.encode(log.snapshot());
        long sentTerm = term();
        SnapshotState snapshot = log.snapshot();
        progress.inFlight = true;
        progress.snapshotting = true;
        progress.sentAt = runtime.now();
        receive(transport.snapshot(peer, sentTerm, config.id(), snapshot.getIndex(),
                snapshot.getTerm(), encodedSnapshot), (response, error) -> {
            boolean validPeer = error == null && peer.equals(response.getResponderId());
            if (validPeer && response.getTerm() > term()) {
                observeHigherTerm(response.getTerm());
                return;
            }
            if (role != NodeRole.LEADER || term() != sentTerm) return;
            progress.inFlight = false;
            progress.snapshotting = false;
            if (validPeer && response.getTerm() == term() && response.getInstalled()
                    && response.getIndex() == snapshot.getIndex()) {
                progress.match = Math.max(progress.match, snapshot.getIndex());
                progress.next = progress.match + 1;
            }
        });
    }

    private void probeSnapshotFollower(String peer, FollowerProgress progress) {
        progress.sentAt = runtime.now();
        progress.probing = true;
        var request = AppendRequest.newBuilder().setTerm(term()).setLeaderId(config.id())
                .setPrevIndex(log.firstIndex()).setPrevTerm(log.snapshot().getTerm())
                .setLeaderCommit(commitIndex).build();
        receive(transport.append(peer, request), (response, error) -> {
            progress.probing = false;
            if (error == null && peer.equals(response.getResponderId()) && response.getTerm() > term()) {
                observeHigherTerm(response.getTerm());
            }
        });
    }

    void install(long incomingTerm, String sender, SnapshotState snapshot,
                 CompletableFuture<SnapshotResponse> response) {
        if (incomingTerm < term() || !peers.contains(sender) || snapshot.getTerm() > incomingTerm) {
            response.complete(snapshotResponse(false, 0));
            return;
        }
        Runnable current = () -> {
            acceptLeader(sender);
            if (snapshot.getIndex() <= commitIndex) {
                response.complete(snapshotResponse(true, snapshot.getIndex()));
                return;
            }
            var suffix = log.suffix(snapshot);
            long started = runtime.now();
            runtime.checkpoint(new Journal.Image(hardState, snapshot, suffix, snapshot.getIndex()), () -> {
                machine.restore(snapshot);
                log.replace(snapshot, suffix);
                encodedSnapshot = null;
                applied = snapshot.getIndex();
                commitIndex = applied;
                snapshotAttemptIndex = applied;
                resetElection();
                installedSnapshots++;
                snapshotInstallNanos += runtime.now() - started;
                runtime.event("snapshot_installed", term(), applied);
                response.complete(snapshotResponse(true, applied));
            });
        };
        if (incomingTerm > term()) persistHardState(incomingTerm, "", current);
        else current.run();
    }

    private SnapshotResponse snapshotResponse(boolean installed, long index) {
        return SnapshotResponse.newBuilder().setTerm(term()).setInstalled(installed).setIndex(index)
                .setResponderId(config.id()).build();
    }

    private <T> void receive(CompletionStage<T> stage, BiConsumer<T, Throwable> action) {
        stage.whenComplete((response, error) -> runtime.dispatch(() -> action.accept(response, error)));
    }

    private static JournalRecord logRecord(LogUpdate update) {
        return JournalRecord.newBuilder().setLogUpdate(update).build();
    }

    private static int entryBytes(Command command) {
        return command.getSerializedSize() + 48;
    }

    private static JournalRecord commitRecord(long index) {
        return JournalRecord.newBuilder().setCommitIndex(index).build();
    }
}
