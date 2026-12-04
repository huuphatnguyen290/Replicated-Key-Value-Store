# Storage and recovery

Each volume has a writer lock, a `CURRENT` pointer, and a generation directory such as `wal-<uuid>`. A generation contains numbered WAL segments and a durable `TAIL` pointer to the active segment. A single process can hold the writer lock for the volume.

Every frame is encoded in big-endian order.

| Field | Contents |
| --- | --- |
| Magic | Four bytes, `0x514b5731` |
| Length | Four-byte protobuf payload length |
| Inverted length | Bitwise complement of the length |
| Payload | One `JournalRecord` protobuf |
| Integrity | CRC32C over the payload |

A journal change records term and vote, a contiguous log update, a commit watermark, or a checkpoint snapshot. A log update specifies the last index to retain and the contiguous entries to add. Persisting changes in this order permits a torn multi-record transaction to retain a valid prefix. Acknowledgments wait for `FileChannel.force(true)`. The force is shared across changes in a batch. Segments roll once the next frame would cross the configured target size.

Recovery may truncate an incomplete final frame in the active segment. A malformed complete frame, invalid checksum, missing segment or pointer, missing checkpoint watermark, invalid term change, or inconsistent index progression stops recovery. An unpublished initial generation without a `CURRENT` pointer requires inspection before reuse.

```mermaid
flowchart TD
  Start[Acquire volume writer lock] --> Head[Read CURRENT]
  Head --> Check[Validate segments and checksums]
  Check --> State[Restore snapshot and request outcomes]
  State --> Apply[Replay through durable commit watermark]
  Apply --> Follower[Start as follower]
  Follower --> Reconcile[Match leader log and apply newly committed suffix]
```

Snapshot state contains the boundary index and term, format version, values, and request outcomes. Recent versions represent each request with its ID, SHA-256 command fingerprint, and cached result. Recovery also accepts earlier snapshots that embed the full deduplicated command. Snapshots are triggered by applied-entry count, and a size limit bounds a transfer. The live log keeps a suffix only when the replacement snapshot's boundary term matches.

Checkpoint publication writes a fresh generation, forces its segments, and forces directory metadata on Linux. It then atomically replaces `CURRENT` and synchronizes its parent. Reclaiming obsolete files follows publication. An interruption can leave an inert generation directory. Host-native Windows does not support directory force through this NIO path. Docker's Linux volumes exercise the directory-force path used for the durability tests.

```mermaid
sequenceDiagram
  participant L as Leader with compacted log
  participant F as Behind follower
  participant D as Follower disk
  L->>F: Stream offset-checked snapshot chunks
  F->>F: Validate checksum and metadata
  F->>D: Write and force a new generation
  F->>D: Publish CURRENT atomically
  F-->>L: Snapshot index installed
  L->>F: Append remaining entries
```

The state machine keeps request outcomes for the lifetime of its data. This preserves retry semantics across failover but increases memory and snapshot size. Long-lived workloads need a replicated expiration or client-session policy before deduplication storage can be bounded safely.
