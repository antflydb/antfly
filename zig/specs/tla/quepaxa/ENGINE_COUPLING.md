# Consensus-engine coupling of the TLA+ models

QuePaxa (`lib/quepaxa`, opt-in; Raft is still the default) has no leader
with a term. This file records, for every model in this tree that predates
QuePaxa, what it assumes from Raft and what it would take to state it for
QuePaxa. The interface the host needs from either engine is
`../replication/ReplicatedGroup.tla`. Read its header for the definitions of
owner, generation, and the two fences.

Classes:

- **a**: engine-agnostic already.
- **b**: needs only the seam (replace "leader" with "holder of the last
  committed grant"; QuePaxa: `jobs.WorkToken`).
- **c**: Raft-only; it stays as is, and QuePaxa needs nothing or a separate model.
- **d**: QuePaxa has a different mechanism that needs a new model.

The survey was done by reading the specs and the Zig code on this branch
(upstream `c9583c4bbe`, #2093). Through upstream `78a0ae8151` the QuePaxa
code changed by one capability flag in `quepaxa_catalog_http.zig`, so the
survey still applies. QuePaxa work is still landing (#2102 is open), so
expect this table to change. Claims marked *(checked)* were re-read against
the code. The rest come from one reading pass and should be confirmed before a
model is changed.

| Model | Raft assumption | Safety depends on it? | QuePaxa counterpart | Class |
|---|---|---|---|---|
| `etcdraft`, `MCetcdraft`, `Traceetcdraft` | the whole protocol | yes | `QuePaxaSlot`, `QuePaxaRound`, `QuePaxaSlowRecovery` | c |
| `raft/AntflyRaftReadyPipeline` | term, Ready, heartbeats, conf change | yes | none. QuePaxa has no Ready; durability before the reply is in `WalStore` / `ReplicaLog.receive` | c |
| `raft/AntflyManagedHostLifecycle` | Raft host catalog (`FileReplicaCatalog`, multi-raft descriptors) | mechanism only | `data/quepaxa_replica.zig`, `data/quepaxa_shards.zig` (claim, WAL manifest, checkpoint, serving marker, retirement) | c + d |
| `AntflySnapshotTransfer` | leader creates and pushes MsgSnap | only for who sends | `quepaxa/checkpoint.zig` export/restore over a matching prefix; full history via `ReplicaLog.installSuccessor`. The model's anchors are already Go-era | c |
| `metadata/AntflyPlacementReadiness` | leader report is authoritative; joint consensus | yes (`StablePlacementReady`) | `quepaxa_split_reconciliation.zig` readiness quorum + `quepaxa_split_cutover.zig` signed receipts | c + d |
| `metadata/AntflyPlacementRepair` | `isLeader` proof for source retirement | proof half yes; planner half no | stop-sign successor: `quepaxa_successor_plan.zig`, `quepaxa_successor_reconciliation.zig`, readiness receipts. Protocol level: `QuePaxaMembership` | planner a; proof c + d |
| `metadata/AntflyShardSplit` | metadata leader and source leader as workers; delta sequence = Raft index | no: stale RPCs already land late, invariants are apply-time | `quepaxa_split_reconciliation.Reconciler.step(work: WorkToken)` *(checked)*. `quepaxa_table.zig` finalize requires `ack.delta_sequence == observation.delta_sequence` at the authorizing prefix and refuses ordinary writes during a split *(checked)* | b |
| `metadata/AntflyShardMerge` (online) | none in the online actions | no | `quepaxa_online_merge.zig`, `replication/online_merge_write.zig`, `checkMergeAuthority` | b |
| `metadata/AntflyShardMerge` (ordinary, race) | per-term coordinator, term-scoped write gate, `required_local_term` | yes (`NoAckedWriteLost`) | no QuePaxa ordinary merge found (grep only) | c |
| `metadata/AntflyNodeDrainLifecycle` | `LeaderChange` drops in-flight proposals | no: apply-time checks in one ordered log | `quepaxa_catalog_http.zig` node lifecycle, linearizable admin reads | a |
| `storage/db/*`, `AntflyLsmLifecycle`, `serverless/*`, `storage/hot_standby/*` | none (local storage, DB lease epoch, object-store CAS, Kubernetes Lease) | no | `data/quepaxa_recovery.zig` drives the same transaction recovery | a |

## Raft's own ownership fence

Raft orders the log by term, but a proposal carries no expected term, and
`pkg/antfly/src/raft/leader_runtime.zig` tracks leadership as a boolean per
group. A node that loses and regains leadership between polls emits no
event, and work it prepared before can still be appended. In seam terms,
Raft provides `Fence = "leader"`, not `"generation"`
(`ReplicatedGroupBadLeadRaftLeaderCheckOnly`). Models above Raft get single
ownership from apply-time checks such as split and merge attempt epochs.
A class b model moved onto the seam should name the apply-time check it
relies on, not "the leader".

## What each class b–d change would be

- **AntflyShardSplit**: rename the metadata leader to the catalog WorkToken
  holder and the source leader to the shard work-assignment holder
  (`data/quepaxa_work.zig`). The QuePaxa host pins the authorizing prefix
  (seam `Fence = "slot"`), which is stronger than what the Raft path has.
  `BadFinalizeWithoutAckCheck` documents a guard that QuePaxa's finalize
  already enforces.
- **AntflyShardMerge, online lane**: same seam substitution. Leave the
  ordinary lane Raft-only.
- **AntflyPlacementReadiness**: QuePaxa has no authoritative leader report.
  A new model would cover the readiness quorum (signed member probes, a cut,
  signed receipts from both groups). `QuePaxaSplitPlacement` treats
  readiness as one atomic fact and does not cover this.
- **AntflyPlacementRepair**: keep the planner invariants. The retirement
  proof needs a QuePaxa counterpart: a majority of readiness receipts for one
  cut, then activation.
- **AntflyManagedHostLifecycle**: QuePaxa needs its own enrollment model:
  directory claim → WAL manifest → checkpoint → serving marker, an admission
  marker that stops a second import after WAL loss, and retirement that
  drains both routes.

## Overlap between the QuePaxa models and the existing suite

- `QuePaxaJobOwner` is the QuePaxa instance of the seam's ownership rule
  (`PinSlot` is `Fence = "slot"`).
- `QuePaxaRead.FreshAppliedPrefix` is the premise behind
  `AntflyNodeDrainLifecycle`'s positive status read.
- `QuePaxaSplitPlacement` overlaps with `AntflyPlacementReadiness` (readiness
  before transition) and with `AntflyPlacementRepair` (reserve → seal →
  activate). It does not duplicate `AntflyShardSplit`'s delta and ack safety.
- `QuePaxaApplication` and `QuePaxaResult` state for QuePaxa what
  `AntflyRaftReadyPipeline` states for Raft's apply path. The properties are
  analogous; the mechanisms are not shared.

## Trace modules that name Raft leader or term events

`Traceetcdraft`, `TraceAntflyRaftReadyPipeline`, `TraceAntflyShardSplit` and
`TraceAntflyShardMerge` (`fault.metadata_leader`), and
`TraceAntflyPlacementReadiness`. Their VOPR exports come from Raft-backed
runs. A QuePaxa-backed VOPR scenario would need its own event vocabulary.
`TraceAntflyNodeDrainLifecycle` lists `metadata_leader_change` but never
emits it.

## Open questions

- Does the QuePaxa node-shutdown status endpoint go through the
  linearizable admin snapshot? The adapter does; the route was not traced.
- Is there really no QuePaxa ordinary merge? This was checked by grep only.
- Is the QuePaxa split delta sequence a slot index?
