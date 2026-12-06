# QuePaxa

The goal is to replace Raft for Antfly's distributed metadata group and replicated data shards. The first library slice implements fixed-membership, single-slot agreement and recorder recovery. Antfly currently serves distributed traffic through Raft.

## Single-slot contract

`Slot(Value, voters)` implements the interval summary register and four-phase proposer from [Tennage et al., SOSP 2023, algorithms 3 and 4](https://bford.info/pub/os/quepaxa/quepaxa.pdf). The host supplies a stable ordered voter set for each configuration epoch. Voter zero has the first-round fast path. A different ordering requires a safely installed new configuration. The crash-fault model assumes authenticated, non-Byzantine peers. The host must check the authenticated sender against that configuration before passing its voter index to the core.

The slot key contains the group, configuration epoch and log index. The host must route replies to the proposer that originated the request. The proposer counts each voter once per step, selects a majority, and reuses its per-recorder priority on retry. A preferred proposer's initial value must be durably bound before its first send. Reopening the slot recovers that value even if the retried client request differs. All recorders persist a changed summary before replying. The host owns payload availability, hedging, decision dissemination and application of a contiguous prefix.

`WalStore` adapts this contract to Antfly's ordered WAL under one serialized owner per replica. It uses a dedicated WAL starting at LSN 1, with stable replica identity and a fixed value-ID width and voter count. Each frame includes a format version, group, configuration and slot. The underlying WAL supplies frame integrity. The store synchronizes each append and stops serving after an ambiguous write or sync failure. Recovery checks every LSN before accepting requests. This first format replays the complete history into memory. Compaction and the format upgrade path must precede deployment.

## Replacement qualification

| Deliverable | Evidence required to advance |
| --- | --- |
| Recoverable ordered log | Three and five replicas on independent WALs. Acknowledged batches and payloads survive a minority failure and an unclean restart. VOPR checks identical applied prefixes, validity, request deduplication and eventual catch-up after healing. |
| Reads and work ownership | Linearizability histories cover reads during partitions and restarts. Committed per-group ownership epochs fence publication at the shard and any external effect destination. Metadata reconciliation, enrichment and transaction recovery pass handoff tests. |
| Membership, snapshots and bounds | A configuration transition preserves quorum intersection or seals the old configuration before activating the successor. Snapshot restore, compaction, learner catch-up, rolling restarts and disk exhaustion preserve all acknowledged writes. Memory, queues and retained WAL have tested bounds. |
| Host integration | Both metadata and data exercise real transport, storage, application and operational diagnostics. Run the existing split, merge, transaction, backup, restore and disaster-recovery suites against both engines. |
| Migration and release | A per-group migration records the final Raft prefix and a durable handoff. Mixed versions fail closed. Restart at each cutover boundary and test recovery in both directions without two active writers. Compare p99, longest commit gap, throughput, bytes, fsync cost and resource use under the same workload. Change defaults only after this evidence and operational review. |

The WAL recovery tests cover a dropped shutdown flush and five independent on-disk replica stores. The five-voter test recovers eight acknowledged slot values with the original proposer and one additional voter unavailable. The library currently recovers each slot independently. A production qualification also needs an independent protocol model, fault-injected power-loss testing and deployment-scale measurements.

## Verification

From `zig/`, run:

```sh
zig build quepaxa-test quepaxa-wal-test shard-consensus-bench -Doptimize=ReleaseSafe
```

The library also builds independently with `zig build test` from this directory. The [comparison and methodology](../../bench/consensus/README.md) describe the seeded three-replica schedules and their timing assumptions.
