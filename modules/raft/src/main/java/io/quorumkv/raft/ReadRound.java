package io.quorumkv.raft;

import io.quorumkv.protocol.Value;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

final class ReadRound {
    record Request(String key, CompletableFuture<Value> response) {}

    final long context;
    final long index;
    final List<Request> requests;
    private final Set<String> confirmed = new HashSet<>();

    ReadRound(long context, long index, List<Request> requests, String self) {
        this.context = context;
        this.index = index;
        this.requests = List.copyOf(requests);
        confirmed.add(self);
    }

    boolean confirm(String peer, int majority) {
        confirmed.add(peer);
        return confirmed.size() >= majority;
    }

    boolean hasRequests() {
        return requests.stream().anyMatch(request -> !request.response().isDone());
    }
}
