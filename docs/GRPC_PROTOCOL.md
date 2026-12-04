# gRPC protocol

`kv.proto` defines `quorumkv.v1.KeyValueService`. `raft.proto` defines `quorumkv.v1.RaftService`. `model.proto` carries versioned protobuf commands, results, log entries, and snapshots.

| Public method | Input | Result |
| --- | --- | --- |
| Put | Request ID, UTF-8 key, bytes | Applied |
| Get | Key, optional stale mode | Optional bytes, serving node, applied index |
| Exists | Same read options as Get | Presence, serving node, applied index |
| Delete | Request ID and key | Applied, even if the key was already absent |
| CompareAndSwap | Request ID, key, optional expected bytes, replacement bytes | Applied or expected value mismatch |
| BatchWrite | Request ID and ordered mutations | Applied or entire batch rolled back |
| GetClusterStatus | Empty | Local role, term, last known leader, indices, voters, and leader-side match indices |
| GetLeader | Empty | Local leader observation and term |

A request ID is a client ID and a positive sequence. Retries reuse both. Reuse of an ID with a different command produces `ALREADY_EXISTS`. An omitted CAS expectation matches a missing key. A present empty expectation matches a stored empty value. DELETE is idempotent, and batch mutations observe preceding mutations within the same batch. CAS mismatch returns a successful RPC with `applied=false`.

| Internal method | Important fields |
| --- | --- |
| RequestVote | Candidate ID, term, last log index and term. Reply carries term and grant. |
| AppendEntries | Leader ID, term, previous index and term, leader commit index, entries, read context. Reply carries matched index or conflict information and the applicable read context. |
| InstallSnapshot | Streamed chunks with consistent leader, term, boundary, and offset plus a final marker. Reply carries term and installation index. |

Each peer reply includes the responder's voter ID. The consensus loop checks it against the RPC target before counting a vote or replication confirmation.

Malformed input returns `INVALID_ARGUMENT`. Limits or admission pressure may return `RESOURCE_EXHAUSTED`. Wrong leader or transient connectivity returns `UNAVAILABLE` with an advisory `qkv-leader` trailer when known. Unavailable quorum expires at an RPC deadline. Caller-side cancellation stops waiting. It can race with a write that has already been appended or committed.

Public and internal listeners support separate bearer tokens. Seed them through environment variables or mounted secret files using `QKV_CLIENT_TOKEN_FILE` and `QKV_RAFT_TOKEN_FILE`. Server TLS uses paired `QKV_CLIENT_TLS_CERT` and `QKV_CLIENT_TLS_KEY` PEM files with optional `QKV_CLIENT_TLS_CA` for client certificate authentication. The peer listener and channels use the analogous `QKV_RAFT_TLS_*` settings. Peer certificates must match the names used in peer targets, including proxy targets when enabled. The SDK takes a TLS configuration through `ClientOptions`.

The snapshot transfer has one active inbound stream per node. Each chunk is at most 64 KiB and offsets must follow the accumulated length. The receiver buffers up to the configured snapshot limit, validates the payload, and publishes the checkpoint only after the stream ends successfully.
