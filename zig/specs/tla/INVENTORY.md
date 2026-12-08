# TLA+ Model Inventory

One row per model in this tree. Code anchors are paths under `zig/` plus
function or type names; check ids are what `make tla-check CHECK=<id>` takes
(`make tla-list` prints them all). See `README.md` for the check format and
for what each evidence layer does and does not show.

Evidence column:

- **trace-backed**: CI replays NDJSON emitted by the Zig implementation through
  the model's `Trace*` module (raft and local transactions only).
- **test-backed**: named Zig tests exercise the same rules; nothing checks the
  correspondence mechanically.
- **hand-modeled**: derived from reading the code; no executable link.
- **awaiting simulator export**: a `Trace*` module defines the event
  vocabulary, but no producer exists yet.

Every model has bounded TLC checks; the mutant count is the number of `Bad*`
sections, each of which must fail on the named property.

## Models

| Domain | Model / checks | Evidence | Code anchors | Invariants (mutant) | Known gaps |
|---|---|---|---|---|---|
| Raft consensus | `etcdraft.tla`, `MCetcdraft.tla`, `Traceetcdraft.tla` (vendored from etcd; plain `.cfg`) | trace-backed: `make tla-trace-raft` on `antfly-raft-test` traces | `lib/raft/src/core/raft.zig`; trace logger `pkg/antfly/src/tracing/raft_trace_logger.zig` | `TraceMatched`, `etcdSpec`, `LogInv`, `ElectionSafetyInv`, `LogMatchingInv`, `QuorumLogInv`, `LeaderCompletenessInv`, `MoreThanOneLeaderInv`, `MoreUpToDateCorrectInv`, `CommittedIsDurableInv` (no mutants) | Not in the model-check gate; checked only through live traces. Segments that cannot be validated independently are dropped. |
| Local transactions | `storage/db/AntflyTransaction.tla` via `MC.tla`; `AntflyTransaction` (core), 1 mutant; `TraceAntflyTransaction.tla` | trace-backed: `make tla-trace-txn` on `antfly-storage-db-txn-test` traces | `pkg/antfly-embedded/src/storage/transactions.zig` `TxnManager` (`initTransactionWithParticipants`, `writeIntents`, `checkVersionPredicates`, `checkIntentConflicts`, `resolveIntents`, `recoverTransactions`, `getUnresolvedParticipants`); `pkg/antfly/src/storage/server_transaction_recovery.zig` `runRecoveryWithConfig` | `OCCSerializationInvariant` (`BadSkipIntentConflict`), `AtomicityInvariant`, `NoOrphanedIntents`, `LWWConsistency`, `SerializableReads`; liveness `EventualCompletion`, `EventualCleanup`, `EventualDecision`, `EventualPendingResolution` | Known drift: read guards and SQL range/index-span guards in OCC; externally decided (`external_decision_owner`, `source_purpose`, `dag_prepared`) and prepared-follower records are never auto-aborted; cleanup also waits for `nativeLockCleanupReady`, terminal retention, and the replication outbox. `SerializableReads` cannot fail with two transactions (version-0 snapshots are exempt). Live traces drop recovery lifecycles. Only one mutant; `AtomicityInvariant`, `NoOrphanedIntents`, `LWWConsistency` have none. |
| Placement repair | `metadata/AntflyPlacementRepair.tla`; `AntflyPlacementRepair` (fast), `-heavy-liveness` (heavy), 11 mutants | test-backed (placement_planner and reconciler tests named in the header) | `pkg/antfly/src/metadata/placement_planner.zig` (duplicate-id recovery, stable target, repair serialization); `pkg/antfly/src/metadata/reconciler.zig` `MembershipTransitionIndex` | `ReplacementTargetLatched`, `SurvivorReplicaIdentityPreserved`, `MandatoryRepairIsSerialized`, `DeclaredReplicaIdsUnique`, `AdvancedDuplicateIsRetained`, `FinalMembershipIsLatched`, `AcceptedProofIsAuthoritative` (3 mutants), `SourceRetirementRequiresFinalLeaderProof`; liveness `SourceEventuallyRetires` (`BadWaitForAllFollowers`), `RepairEventuallyApplies` | One scripted scenario with constant memberships, so several mutants are close to decision-table checks. `PlacementCountPreserved` and `RepairEventuallyApplies` have no mutant. Private and native-local owners (pinned by the planner) are out of scope. |
| Placement readiness | `metadata/AntflyPlacementReadiness.tla`; `AntflyPlacementReadiness` (fast), `-heavy-liveness` (heavy), 2 mutants; `TraceAntflyPlacementReadiness.tla` | test-backed; trace module awaiting simulator export | `pkg/antfly/src/metadata/table_manager.zig` `VoterSetEvidence`; `metadata/state.zig` `mergeHealthyGroupStatuses`; `metadata/reconciler.zig` `mergeHealthyGroupStatusFallback`, `StoreEvidenceIndex.hasFullHealthyPlacement`; `metadata/service.zig` `transitionStatusStablePlacementReadiness` | `UnknownReportsDoNotCreateAuthoritativeConflict` (`BadUnknownReportLatchesAmbiguity`), `TransitionRequiresStablePlacement` (`BadLeaderAloneAdmitsTransition`), `KnownAndAmbiguousAreExclusive`; liveness `EvidenceEventuallyRecoversReadiness`, `TransitionEventuallyStarts` | Both safety invariants read ghost flags that only the mutant branches set, so the mutants test the toggle rather than a reachable interleaving; restating them over the evidence variables is the follow-up. `KnownAndAmbiguousAreExclusive` has no mutant. `VoterSetEvidence.resolve`'s leader preference is folded into flags. |
| Snapshot transfer | `AntflySnapshotTransfer.tla` via `SnapshotTransferMC.tla`; `AntflySnapshotTransfer-safety` (core, `SYMMETRY`), `-liveness` (manual) | hand-modeled | Header anchors are Go-era (`src/raft/raft.go`, `src/snapstore`); today's code is under `pkg/antfly/src/raft` | `TypeOK`, `AppliedSnapshotIsValid`, `GCSafety`, `RetryBound`, `NoFetchingWithoutNeed`, `SnapshotIDsMonotonic`; liveness `EventualTransferResolution`, `EventualPermanentDetection` (no mutants) | Describes the pull-based transfer protocol, not today's push delivery (submit ownership, completion fencing, generation-checked chunks). Kept as on main; a new model of push delivery would replace it. |
| LSM lifecycle | `AntflyLsmLifecycle.tla`; `AntflyLsmLifecycle` (core) | hand-modeled | Cache entry retirement, `Backend.snapshotMutableState` / `invalidateMutableReadSnapshot`, `IndexWriter.removeSegments` (header cites `pkg/antfly/src`; the LSM now lives in `pkg/antfly-embedded/src/storage/lsm`) | `Safety`, `CacheActiveLeaseReachable`, `CacheNoRetiredEntryWithoutLease`, `CachePublishedEntryHasRetireCapacity`, `CacheDestroyedHasNoLease`, `SnapshotActiveReaderReachable`, `SnapshotPublishedHasRetireCapacity`, `SnapshotNoRetiredWithoutReader`, `IndexNoTempLeak`, `IndexFailedOpFreedTemps` (no mutants) | Kept as on main. No mutants; the OOM paths are also covered by allocation-failure tests. Header anchors predate the move to `antfly-embedded`. |
<!-- REWORK:AntflyShardSplit -->
<!-- REWORK:AntflyShardMerge -->
<!-- REWORK:AntflyManagedHostLifecycle -->
<!-- REWORK:AntflyNodeDrainLifecycle -->
<!-- REWORK:AntflyRaftReadyPipeline -->
<!-- REWORK:AntflyDistributedTransactionRecovery -->
<!-- REWORK:AntflyDerivedReplay -->
<!-- REWORK:AntflyIndexLifecycle -->
<!-- REWORK:AntflyEnrichmentLease -->
<!-- REWORK:AntflyHAFailoverHandoff -->
<!-- REWORK:AntflyServerlessPublication -->
<!-- Seeded inputs to the reworks above, to be replaced or given rows:
     storage/ha/AntflyHAFailoverSafety, storage/ha/AntflyHAGateTransitions,
     storage/ha/AntflyHAPartitionFence (-> AntflyHAFailoverHandoff),
     storage/lite/AntflyLitePublication (-> AntflyServerlessPublication),
     storage/db/AntflyDbSplitVisibility (-> AntflyShardMerge). -->

## Removed

- `occ-2pc.tla` / `occ-2pc.cfg`: the Go-era Piledriver spec of 2PC + OCC. SANY
  could not load it (its module name did not match the file name), no target
  ran it, and `AntflyTransaction` carries its lost-update check.

## Budget

Measured on a 15-core laptop (2026-12): the core tier is dominated by
`AntflySnapshotTransfer-safety` (about 4.6M distinct states, 15-60 s depending
on load); `AntflyTransaction` is about 11k states (2-5 s); every placement
check and mutant explores under 100 states (well under 1 s of TLC time plus JVM
startup).
