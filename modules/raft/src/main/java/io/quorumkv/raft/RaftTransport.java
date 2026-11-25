package io.quorumkv.raft;

import com.google.protobuf.ByteString;
import io.quorumkv.protocol.*;
import java.util.concurrent.CompletionStage;

public interface RaftTransport {
    CompletionStage<VoteResponse> vote(String peer, VoteRequest request);
    CompletionStage<AppendResponse> append(String peer, AppendRequest request);
    CompletionStage<SnapshotResponse> snapshot(String peer, long term, String leader, long index,
                                                long snapshotTerm, ByteString bytes);
}
