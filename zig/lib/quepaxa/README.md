# QuePaxa

The goal is to replace Raft for Antfly's distributed metadata group and replicated data shards. The library implements fixed-membership agreement, durable payload custody, and recovery of an ordered command log. Antfly currently serves distributed traffic through Raft.

## Single-slot contract

`Slot(Value, voters)` implements the interval summary register and four-phase proposer from [Tennage et al., SOSP 2023, algorithms 3 and 4](https://bford.info/pub/os/quepaxa/quepaxa.pdf). The host supplies a stable ordered voter set for each configuration epoch. Voter zero has the first-round fast path. A different ordering requires a safely installed new configuration. The crash-fault model assumes authenticated, non-Byzantine peers. The host must check the authenticated sender against that configuration before passing its voter index to the core.

The slot key contains the group, configuration epoch and log index. The host must route replies to the proposer that originated the request. The proposer counts each voter once per step, selects a majority, and reuses its per-recorder priority on retry. A preferred proposer's initial value must be durably bound before its first send. Reopening the slot recovers that value even if the retried client request differs. All recorders persist a changed summary before replying. The ordered log supplies payload custody, decision persistence and contiguous-prefix delivery. The host schedules hedging, transports payloads and decisions, and connects the application state machine.

`WalStore` adapts this contract to Antfly's ordered WAL under one serialized owner per replica. It uses a dedicated WAL starting at LSN 1, with stable replica identity and a fixed value-ID width and voter count. Each frame includes a format version, group, configuration and slot. The underlying WAL supplies frame integrity. The store synchronizes each append and stops serving after an ambiguous write or sync failure. Recovery checks every LSN before accepting requests. This first format replays the complete history into memory. Compaction and the format upgrade path must precede deployment.

## Ordered log

`ReplicaLog(voters, Wal)` stores the command bytes, recorder transitions and learned decisions in one dedicated replica WAL. Provision a fresh replica with `create` and use `recover` on restart. Its first record binds the group, configuration epoch, local node and ordered voter list. A different voter ordering fails recovery.

Commands carry a client-supplied, group-scoped 128-bit request ID. The SHA-256 value covers that ID and the exact command bytes. `retain` verifies and persists content before a vote. A replica missing a payload returns `MissingPayload` so the host can fetch it from a peer. `receive` persists the local quorum decision before returning it. `catchUp` validates the sending member, slot identity and content before installing a remote decision.

`receipt` reports the first index of an exact request only after all earlier slots have decisions. `applyOne` resumes at the application sink's durable index. Each entry records whether to execute, consume a duplicate, or reject reuse of a request ID with different content. The sink must atomically publish its state change, any cached client result, and the new applied index. The log stores payloads on disk and retains their locations, per-slot decisions and request history in memory.

## Peer transport and application

Antfly's optional `POST /quepaxa/v1/peer` endpoint mounts one fixed-membership group. Each versioned frame authenticates both endpoints, the slot and its contents with HMAC-SHA256 under a dedicated group key. Responses bind to the MAC of the exact request. The key is shared by trusted crash-fault replicas. Transport confidentiality and key provisioning belong to the host.

`QuePaxaPeer` fans recorder requests out concurrently, installs decisions locally, and supports explicit announcement and pull-based catch-up. A caller can retry a bounded attempt with the same request ID. The host must drive dissemination, scheduling and client routing. `QuePaxaApply` feeds consecutive entries into Antfly's existing state-machine interface. Its cursor must reflect durable completion of every mounted apply delegate. The configuration number in a replayed entry is never an ownership token.

## Replacement qualification

| Deliverable | Evidence required to advance |
| --- | --- |
| Recoverable ordered log | Three and five replicas on independent WALs. Acknowledged batches and payloads survive a minority failure and an unclean restart. VOPR checks identical applied prefixes, validity, request deduplication and eventual catch-up after healing. |
| Reads and work ownership | Linearizability histories cover reads during partitions and restarts. Committed per-group ownership epochs fence publication at the shard and any external effect destination. Metadata reconciliation, enrichment and transaction recovery pass handoff tests. |
| Membership, snapshots and bounds | A configuration transition preserves quorum intersection or seals the old configuration before activating the successor. Snapshot restore, compaction, learner catch-up, rolling restarts and disk exhaustion preserve all acknowledged writes. Memory, queues and retained WAL have tested bounds. |
| Host integration | Both metadata and data exercise real transport, storage, application and operational diagnostics. Run the existing split, merge, transaction, backup, restore and disaster-recovery suites against both engines. |
| Migration and release | A per-group migration records the final Raft prefix and a durable handoff. Mixed versions fail closed. Restart at each cutover boundary and test recovery in both directions without two active writers. Compare p99, longest commit gap, throughput, bytes, fsync cost and resource use under the same workload. Change defaults only after this evidence and operational review. |

The three- and five-voter WAL tests retain eight decided slots, discard all process memory, and restart a surviving majority with the preferred proposer unavailable. The survivors recover the original bytes in reverse slot order. Rejoining replicas install and reopen the same prefix with matching duplicate and conflict outcomes. A separate VOPR scenario runs 32 seeds with competing recovery proposals, a second replica restart, reordered learning, application and rejoin. It checks acknowledged values and application outcomes at every transition and exactly replays each trace. Its vote transitions complete one recorder round trip at a time. The single-slot scenario separately exercises arbitrary packet ordering.

The HTTP qualification uses three real loopback listeners and a separate Antfly WAL for each replica. It stops the preferred proposer after acknowledgment and before announcement. The two survivors recover that command and commit the next one. The test delivers decisions out of order, checks exact retries and conflicts, and requires a lone survivor to refuse a new commit. It reopens the third replica's WAL and shard projection between applications and checks the stored rows and cursor. Run this target where local TCP listeners are available.

Production qualification still requires multi-group client routing, the native document and metadata apply paths, independent model checking, power-loss testing and deployment-scale measurements.

## Verification

From `zig/`, run:

```sh
zig build quepaxa-test quepaxa-wal-test quepaxa-http-test shard-consensus-bench -Doptimize=ReleaseSafe
```

The library also builds independently with `zig build test` from this directory. The [comparison and methodology](../../bench/consensus/README.md) describe the seeded three-replica schedules and their timing assumptions.
