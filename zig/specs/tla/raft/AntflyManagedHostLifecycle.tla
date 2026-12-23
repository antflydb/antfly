\* Copyright 2026 Antfly, Inc.
\*
\* Licensed under the Apache License, Version 2.0 (the "License");
\* you may not use this file except in compliance with the License.
\* You may obtain a copy of the License at
\*
\*     http://www.apache.org/licenses/LICENSE-2.0
\*
\* Unless required by applicable law or agreed to in writing, software
\* distributed under the License is distributed on an "AS IS" BASIS,
\* WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
\* See the License for the specific language governing permissions and
\* limitations under the License.

---------------------- MODULE AntflyManagedHostLifecycle ----------------------
(*
  One raft host's replica lifecycle against its durable replica catalog:
  phased reconciliation (admit / publish / retire), catalog-preserving
  initial-FK retirement, backup-restore bootstrap, group quarantine, and
  crash/restart recovery from the catalog.

  Code anchors:
  - zig/pkg/antfly/src/raft/reconciler.zig: Reconciler.prepare (desired
    snapshot, ensures, catalog upserts, removals, catalog token);
    PreparedReconcile.beginPreparation / prepareDurable / classifyAdmissions /
    commitAdmissionsDurable / publishLive / prepareRetirementsDurable /
    commitRetirementsDurable / finish / abortDurable / suppressRetirements.
    A quarantined or active replica is not re-ensured (lifecycle_incomplete).
  - zig/pkg/antfly/src/raft/host.zig: Host.prepareReplicaUnpublished,
    classifyPreparedReplicaAdmission / observeReplicaAdmissionConflict,
    installPreparedReplica, commitReplicaCatalog, prepareReplicaCatalog,
    removePreparedReplica, retireReplicaPreservingCatalog,
    restoreReplicasFromCatalog, acceptsReplicaRecord,
    cancelReplicaBootstrapPreparation, noteBootstrap* (BootstrapStatusPhase),
    resumeQuarantinedGroup, status (HostedReplicaStatus.quarantined).
  - zig/pkg/antfly/src/raft/storage/catalog.zig: FileReplicaCatalog
    prepareBatch (staging image + fsync, non-authoritative) and
    PreparedBatch.commitOpaque (revision CAS, rename, dir sync); applyBatch.
  - zig/lib/raft/src/runtime/multi_raft.zig: installReplicaDescriptor (an
    existing group is resumed, never replaced), replicaAdmissionConflict,
    removeReplica (group_storage.retireGroup), retireReplicaPreservingCatalog,
    resumeQuarantinedGroup (incident fence); scheduler.zig quarantineGroup
    (per-process next_quarantine_incident_id).
  - zig/pkg/antfly/src/raft/managed_host.zig: backup-restore bootstrapper
    (artifact_sha256/size binding) and restore-from-catalog at host init.
  - zig/pkg/antfly/src/data/fk_retirement_worker.zig: Worker.process (journal
    `prepared` -> quiesce -> rename to trash + journal `unlinked` ->
    remove_catalog_exact -> ack -> done tombstone), blocksReplica.
  - zig/pkg/antfly/src/data/runtime.zig: DataServer.quiesceInitialFkRetirement
    / removeInitialFkRetirementCatalog (retire preserving catalog, exact
    point-token catalog removal), acquireInitialFkRetirement (tryLock of
    data_raft_reconcile_mutex), DataDescriptorFactory.acceptsRecord.
  - zig/pkg/antfly/src/metadata/service.zig: the placement_epoch checks that
    abort before classification and suppress retirements before publish and
    inside the placement_catalog_gate barrier.

  What it checks:
  - LiveReplicaCatalogBound: a live replica's identity is the cataloged one
    (admission is durable before publication; a conflicting identity is never
    cataloged over a live replica), so restart cannot open a second identity
    over the same group.
  - RecoverableCatalog: every restorable catalog entry has its on-disk
    artifact, at every crash point (retire removes the catalog entry before
    destroying storage; FK unlink happens only after the journal tombstone).
  - TombstonedNeverLive: a retired (journaled) identity is never live again,
    including after restart from a catalog that still lists it.
  - NoUnauthorizedDestroy: storage of an identity that is still desired is
    destroyed only under an FK retirement tombstone (epoch fence on stale
    retirement plans).
  - LiveBackedByVerifiedArtifact: restore activates only a verified artifact.
  - NoStrandedBootstrapStatus: an aborted/finished plan leaves no `preparing`.
  - QuarantineClearMatchesIncident: only an acknowledgement of the current
    incident clears a quarantine; re-ensure does not resume it.
  - EventuallyConverged (liveness): once the environment is quiet every group
    is converged with desired placement, or is reported blocked (identity
    conflict, unavailable restore artifact).

  Deliberate omissions: the catalog revision CAS is not modeled because every
  catalog writer is serialized (reconcile plans with each other; FK retirement
  takes data_raft_reconcile_mutex); runtime-policy (restart-required)
  conflicts, replica_id changes for the same local node, peer routes,
  membership convergence, retry backoff, bootstrap `durability_pending`, and
  sidecar retirement cleanup are omitted; orphaned prepared storage is leaked,
  not modeled as garbage collection. Restore at restart re-runs successfully
  when the artifact is on disk. The operator is assumed to re-list quarantines
  after a host restart (see report: incident ids restart per process).

  Bounds: Groups = {g1, g2}; Ids = {a (fresh), b (backup restore)};
  MaxEnv desired changes, MaxCrashes crashes, MaxIncidents quarantines;
  FK retirement on FkGroups, quarantine on QGroups.

  Check ids: AntflyManagedHostLifecycle (positive, safety + liveness), and
  AntflyManagedHostLifecycleBad{SkipAdmissionClassify, PublishBeforeAdmit,
  TeardownBeforeCatalogRetire, UnlinkBeforeJournal, NoEpochFence,
  RestoreIgnoresTombstone, AcceptMismatchedArtifact, AbortKeepsPreparing,
  StaleQuarantineResume, EnsureResumesQuarantine, FinishSkipsLiveTeardown}.

  Correspondence tier: trace-backed for the paths the metadata VOPR campaign
  reaches (host start from the catalog, the phased reconcile admitting
  groups); hand-modeled otherwise. TraceAntflyManagedHostLifecycle.tla checks
  exported production events (vopr tla --domain host-lifecycle) against this
  model; its header has the implemented event mapping. The vocabulary below
  is the original proposal.

  Trace event vocabulary (simulator export; fields in parentheses):
    desired_update(group, identity, epoch)          -> SetDesired / AckFk
    reconcile_plan(epoch, ensures, upserts, removals) -> Plan
    replica_prepare(group, identity, ok, restore)   -> Prepare
    reconcile_classify(epoch, conflicts, aborted)   -> Classify
    catalog_admit(groups, revision)                 -> CommitAdmissions
    replica_publish(group, identity, suppressed)    -> Publish
    catalog_retire_prepare(groups)                  -> PrepareRetirements
    catalog_retire_commit(groups, suppressed)       -> CommitRetirementsAndFinish
    replica_teardown(group, identity)               -> CommitRetirementsAndFinish
    fk_retire(group, identity, phase=prepared|quiesced|unlinked|catalog_removed|done)
                                                    -> Fk* actions
    host_restart(restored_groups)                   -> CrashRestart
    group_quarantine(group, incident)               -> Quarantine
    quarantine_resume(group, expected, ok)          -> Resume
*)

EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    BuggySkipAdmissionClassify,
    BuggyPublishBeforeAdmit,
    BuggyTeardownBeforeCatalogRetire,
    BuggyUnlinkBeforeJournal,
    BuggyNoEpochFence,
    BuggyRestoreIgnoresTombstone,
    BuggyAcceptMismatchedArtifact,
    BuggyAbortKeepsPreparing,
    BuggyStaleQuarantineResume,
    BuggyEnsureResumesQuarantine,
    BuggyFinishSkipsLiveTeardown,
    MaxEnv,
    MaxCrashes,
    MaxIncidents,
    FkGroups,
    QGroups

Groups == {"g1", "g2"}
Ids == {"a", "b"}          \* "b" carries a backup_restore_bootstrap record
None == "none"
Slot == Ids \cup {None}
Statuses == {"none", "preparing", "failed", "succeeded"}
Pcs == {"idle", "planned", "prepared", "classified", "admitted",
        "published", "retPrepared"}
FkPhases == {"none", "prepared", "unlinked", "done"}
MaxEpoch == MaxEnv + Cardinality(FkGroups)

VARIABLES
    \* authoritative placement (metadata) for this host
    desired, epoch, envChanges,
    \* durable host state
    cat, disk, bad, tomb, destroyed,
    \* volatile runtime state
    live, q, nextInc, opAck, qclear, status,
    \* in-flight reconcile plan
    pc, planEpoch, planRec, planEnsure, planUpsert, planRemove, prepErr,
    suppressed,
    \* initial-FK retirement worker
    fk, fkId, fkLock,
    \* environment
    crashes, artifactGood

desiredVars == <<desired, epoch, envChanges>>
durableVars == <<cat, disk, bad, tomb, destroyed>>
runtimeVars == <<live, q, nextInc, opAck, qclear, status>>
planVars == <<pc, planEpoch, planRec, planEnsure, planUpsert, planRemove,
              prepErr, suppressed>>
fkVars == <<fk, fkId, fkLock>>
envVars == <<crashes, artifactGood>>
vars == <<desiredVars, durableVars, runtimeVars, planVars, fkVars, envVars>>

Init ==
    /\ desired = [g \in Groups |-> None]
    /\ epoch = 0
    /\ envChanges = 0
    /\ cat = [g \in Groups |-> None]
    /\ disk = {}
    /\ bad = {}
    /\ tomb = {}
    /\ destroyed = {}
    /\ live = [g \in Groups |-> None]
    /\ q = [g \in Groups |-> 0]
    /\ nextInc = 1
    /\ opAck = [g \in Groups |-> 0]
    /\ qclear = <<0, 0>>
    /\ status = [g \in Groups |-> "none"]
    /\ pc = "idle"
    /\ planEpoch = 0
    /\ planRec = [g \in Groups |-> None]
    /\ planEnsure = {}
    /\ planUpsert = {}
    /\ planRemove = {}
    /\ prepErr = {}
    /\ suppressed = FALSE
    /\ fk = [g \in Groups |-> "none"]
    /\ fkId = [g \in Groups |-> None]
    /\ fkLock = FALSE
    /\ crashes = 0
    /\ artifactGood \in BOOLEAN

ClearPlan ==
    /\ planRec' = [g \in Groups |-> None]
    /\ planEnsure' = {}
    /\ planUpsert' = {}
    /\ planRemove' = {}
    /\ prepErr' = {}
    /\ suppressed' = FALSE

Restore(g, id) == id = "b"

\* ---------------------------------------------------------------------------
\* Metadata placement (environment)

\* A metadata placement change for this host. Identities whose storage was
\* destroyed or tombstoned are never handed out again (fresh replica ids).
\* While an FK retirement is in flight metadata keeps the hidden intent until
\* the worker ACKs.
SetDesired(g, v) ==
    /\ envChanges < MaxEnv
    /\ v # desired[g]
    /\ v # None => <<g, v>> \notin destroyed \cup tomb
    /\ fk[g] \in {"none", "done"}
    /\ desired' = [desired EXCEPT ![g] = v]
    /\ epoch' = epoch + 1
    /\ envChanges' = envChanges + 1
    /\ UNCHANGED <<durableVars, runtimeVars, planVars, fkVars, envVars>>

\* ---------------------------------------------------------------------------
\* Phased reconciliation (Reconciler.prepare + PreparedReconcile stages)

PlanWith(reEnsure, reUpsert) ==
    /\ pc' = "planned"
    /\ planEpoch' = epoch
    /\ planRec' = desired
    /\ planEnsure' = reEnsure \cup
        {g \in Groups:
            /\ desired[g] # None
            /\ \/ live[g] # desired[g]
               \/ BuggyEnsureResumesQuarantine /\ q[g] # 0}
    /\ planUpsert' = reUpsert \cup
        {g \in Groups: desired[g] # None /\ cat[g] # desired[g]}
    /\ planRemove' = {g \in Groups: desired[g] = None /\
                                    (live[g] # None \/ cat[g] # None)}
    /\ prepErr' = {}
    /\ suppressed' = FALSE
    \* beginPreparation: restore bootstraps for groups not yet hosted
    /\ status' = [g \in Groups |->
                    IF g \in planEnsure' /\ live[g] = None /\
                       Restore(g, desired[g])
                    THEN "preparing" ELSE status[g]]
    /\ UNCHANGED <<desiredVars, durableVars, live, q, nextInc, opAck, qclear,
                   fkVars, envVars>>

\* Reconciler.prepare also re-ensures a group that is already live with the
\* desired identity (its intent hash changed, or its lifecycle is incomplete)
\* and rewrites a catalog record whose identity is unchanged (other record
\* fields differ): reEnsure and reUpsert. Neither changes identities.
Plan ==
    /\ pc = "idle"
    /\ ~fkLock
    /\ \E reEnsure \in SUBSET {g \in Groups: desired[g] # None /\ live[g] = desired[g]},
          reUpsert \in SUBSET {g \in Groups: desired[g] # None /\ cat[g] = desired[g]}:
         PlanWith(reEnsure, reUpsert)

\* prepareDurable -> prepareReplicaUnpublished (unlocked): acceptsRecord
\* (retirement tombstone), restore bootstrap with artifact verification,
\* descriptor + storage generation. Per-entry failures disable the catalog
\* upsert for that entry.
PrepOk(g) ==
    /\ <<g, planRec[g]>> \notin tomb
    /\ ~Restore(g, planRec[g]) \/ artifactGood \/ BuggyAcceptMismatchedArtifact

Prepare ==
    /\ pc = "planned"
    /\ LET ok == {g \in planEnsure: PrepOk(g)}
           failed == planEnsure \ ok
           corrupt == {<<g, planRec[g]>>: g \in
                         {h \in ok: Restore(h, planRec[h]) /\ ~artifactGood}}
       IN /\ disk' = disk \cup {<<g, planRec[g]>>: g \in ok}
          /\ bad' = bad \cup corrupt
          /\ prepErr' = failed
          /\ planUpsert' = planUpsert \ failed
    /\ pc' = "prepared"
    /\ UNCHANGED <<desiredVars, cat, tomb, destroyed, runtimeVars, planEpoch,
                   planRec, planEnsure, planRemove, suppressed, fkVars,
                   envVars>>

\* classifyAdmissions under the owner lock, after the metadata service's
\* placement-epoch check (a changed epoch aborts: abortDurable cancels
\* bootstrap preparation for groups that are not hosted).
Classify ==
    /\ pc = "prepared"
    /\ IF epoch # planEpoch
       THEN /\ pc' = "idle"
            /\ status' = [g \in Groups |->
                            IF status[g] = "preparing" /\ live[g] = None /\
                               ~BuggyAbortKeepsPreparing
                            THEN "none" ELSE status[g]]
            /\ ClearPlan
            /\ UNCHANGED <<live, q, qclear, planEpoch>>
       ELSE LET conflict == {g \in planEnsure \ prepErr:
                                live[g] \notin {None, planRec[g]}}
            IN /\ pc' = "classified"
               /\ prepErr' = IF BuggySkipAdmissionClassify THEN prepErr
                             ELSE prepErr \cup conflict
               /\ planUpsert' = IF BuggySkipAdmissionClassify THEN planUpsert
                                ELSE planUpsert \ conflict
               \* mutant: publish into the live runtime before admission is durable
               /\ live' = IF BuggyPublishBeforeAdmit
                          THEN [g \in Groups |->
                                  IF g \in planEnsure \ (prepErr \cup conflict) /\
                                     live[g] = None
                                  THEN planRec[g] ELSE live[g]]
                          ELSE live
               /\ UNCHANGED <<status, planEpoch, planRec, planEnsure,
                              planRemove, suppressed, q, qclear>>
    /\ UNCHANGED <<desiredVars, durableVars, nextInc, opAck, fkVars, envVars>>

\* commitAdmissionsDurable (unlocked): one catalog batch of enabled upserts.
CommitAdmissions ==
    /\ pc = "classified"
    /\ cat' = [g \in Groups |-> IF g \in planUpsert THEN planRec[g] ELSE cat[g]]
    /\ pc' = "admitted"
    /\ UNCHANGED <<desiredVars, disk, bad, tomb, destroyed, runtimeVars,
                   planEpoch, planRec, planEnsure, planUpsert, planRemove,
                   prepErr, suppressed, fkVars, envVars>>

\* publishLive under the owner lock; the epoch check suppresses retirements.
\* installReplicaDescriptor resumes an existing group and never replaces it;
\* it does not clear a hard quarantine.
Publish ==
    /\ pc = "admitted"
    /\ suppressed' = (epoch # planEpoch)
    /\ live' = [g \in Groups |->
                  IF g \in planEnsure \ prepErr /\ live[g] = None
                  THEN planRec[g] ELSE live[g]]
    /\ LET resumed == {g \in planEnsure \ prepErr:
                         BuggyEnsureResumesQuarantine /\ q[g] # 0}
       IN /\ q' = [g \in Groups |-> IF g \in resumed THEN 0 ELSE q[g]]
          /\ qclear' = IF resumed = {} THEN qclear
                       ELSE <<q[CHOOSE g \in resumed: TRUE], 0>>
    /\ status' = [g \in Groups |->
                    IF g \in planEnsure /\ Restore(g, planRec[g]) /\
                       status[g] = "preparing"
                    THEN IF g \in prepErr THEN "failed" ELSE "succeeded"
                    ELSE status[g]]
    /\ pc' = "published"
    /\ UNCHANGED <<desiredVars, durableVars, nextInc, opAck, planEpoch,
                   planRec, planEnsure, planUpsert, planRemove, prepErr,
                   fkVars, envVars>>

Teardown(g) ==
    /\ disk' = disk \ {<<g, live[g]>>}
    /\ bad' = bad \ {<<g, live[g]>>}
    /\ destroyed' = destroyed \cup {<<g, live[g]>>}

\* prepareRetirementsDurable (unlocked): staging image + fsync only; a crash
\* here leaves the authoritative catalog untouched. The mutant tears down live
\* storage before the retirement catalog commit.
PrepareRetirements ==
    /\ pc = "published"
    /\ pc' = "retPrepared"
    /\ IF BuggyTeardownBeforeCatalogRetire /\ ~suppressed /\ epoch = planEpoch
       THEN LET gone == {g \in planRemove: live[g] # None} IN
            /\ disk' = disk \ {<<g, live[g]>>: g \in gone}
            /\ bad' = bad \ {<<g, live[g]>>: g \in gone}
            /\ destroyed' = destroyed \cup {<<g, live[g]>>: g \in gone}
            /\ live' = [g \in Groups |-> IF g \in gone THEN None ELSE live[g]]
            /\ q' = [g \in Groups |-> IF g \in gone THEN 0 ELSE q[g]]
       ELSE UNCHANGED <<disk, bad, destroyed, live, q>>
    /\ UNCHANGED <<desiredVars, cat, tomb, nextInc, opAck, qclear, status,
                   planEpoch, planRec, planEnsure, planUpsert, planRemove,
                   prepErr, suppressed, fkVars, envVars>>

\* commitRetirementsDurable + finish inside the placement_catalog_gate barrier
\* (placement applies hold the same gate, so desired cannot change inside).
\* Catalog removal commits first; live teardown follows (removePreparedReplica
\* -> group_storage.retireGroup).
CommitRetirementsAndFinish ==
    /\ pc = "retPrepared"
    /\ LET fenced == (suppressed \/ epoch # planEpoch) /\ ~BuggyNoEpochFence
           gone == IF fenced \/ BuggyFinishSkipsLiveTeardown THEN {}
                   ELSE {g \in planRemove: live[g] # None}
       IN /\ cat' = IF fenced THEN cat
                    ELSE [g \in Groups |-> IF g \in planRemove THEN None
                                           ELSE cat[g]]
          /\ disk' = disk \ {<<g, live[g]>>: g \in gone}
          /\ bad' = bad \ {<<g, live[g]>>: g \in gone}
          /\ destroyed' = destroyed \cup {<<g, live[g]>>: g \in gone}
          /\ live' = [g \in Groups |-> IF g \in gone THEN None ELSE live[g]]
          /\ q' = [g \in Groups |-> IF g \in gone THEN 0 ELSE q[g]]
          /\ status' = [g \in Groups |-> IF g \in gone THEN "none"
                                         ELSE status[g]]
    /\ pc' = "idle"
    /\ planEpoch' = planEpoch
    /\ ClearPlan
    /\ UNCHANGED <<desiredVars, tomb, nextInc, opAck, qclear, fkVars,
                   envVars>>

\* ---------------------------------------------------------------------------
\* Initial-FK physical retirement (fk_retirement_worker.Worker.process). The
\* worker holds data_raft_reconcile_mutex from acquire through catalog removal.

\* Ticket for the exact cataloged live identity; observe + persist journal
\* `prepared` (which blocksReplica treats as a tombstone).
FkPrepare(g) ==
    /\ g \in FkGroups
    /\ pc = "idle"
    /\ ~fkLock
    /\ fk[g] = "none"
    /\ live[g] # None
    /\ cat[g] = live[g]
    /\ desired[g] = live[g]
    /\ fk' = [fk EXCEPT ![g] = "prepared"]
    /\ fkId' = [fkId EXCEPT ![g] = live[g]]
    /\ fkLock' = TRUE
    /\ tomb' = IF BuggyUnlinkBeforeJournal THEN tomb
               ELSE tomb \cup {<<g, live[g]>>}
    /\ UNCHANGED <<desiredVars, cat, disk, bad, destroyed, runtimeVars,
                   planVars, envVars>>

\* Worker.recover after a restart re-acquires the reconcile mutex.
FkReacquire(g) ==
    /\ g \in FkGroups
    /\ pc = "idle"
    /\ ~fkLock
    /\ fk[g] \in {"prepared", "unlinked"}
    /\ fkLock' = TRUE
    /\ UNCHANGED <<desiredVars, durableVars, runtimeVars, planVars, fk, fkId,
                   envVars>>

\* quiesceInitialFkRetirement: exact catalog match, then
\* retireReplicaPreservingCatalog (live stops, catalog entry kept as proof).
FkQuiesce(g) ==
    /\ fkLock
    /\ fk[g] = "prepared"
    /\ cat[g] = fkId[g]
    /\ live[g] = fkId[g]
    /\ live' = [live EXCEPT ![g] = None]
    /\ q' = [q EXCEPT ![g] = 0]
    /\ status' = [status EXCEPT ![g] = "none"]
    /\ UNCHANGED <<desiredVars, durableVars, nextInc, opAck, qclear,
                   planVars, fkVars, envVars>>

\* Continuation: rename the group root to trash, persist journal `unlinked`.
FkUnlink(g) ==
    /\ fkLock
    /\ fk[g] = "prepared"
    /\ cat[g] = fkId[g]
    /\ live[g] # fkId[g]
    /\ disk' = disk \ {<<g, fkId[g]>>}
    /\ bad' = bad \ {<<g, fkId[g]>>}
    /\ destroyed' = destroyed \cup {<<g, fkId[g]>>}
    /\ fk' = [fk EXCEPT ![g] = "unlinked"]
    /\ UNCHANGED <<desiredVars, cat, tomb, runtimeVars, planVars, fkId,
                   fkLock, envVars>>

\* removeInitialFkRetirementCatalog: exact point-token removal; never removes
\* a replacement admitted after the unlink. Releases the mutex.
FkRemoveCatalog(g) ==
    /\ fkLock
    /\ fk[g] = "unlinked"
    /\ cat' = IF cat[g] = fkId[g] THEN [cat EXCEPT ![g] = None] ELSE cat
    /\ tomb' = tomb \cup {<<g, fkId[g]>>}   \* idempotent; the mutant's late journal
    /\ fk' = [fk EXCEPT ![g] = "done"]
    /\ fkLock' = FALSE
    /\ UNCHANGED <<desiredVars, disk, bad, destroyed, runtimeVars, planVars,
                   fkId, envVars>>

\* Metadata applies the ACK and drops the hidden placement intent.
AckFk(g) ==
    /\ fk[g] = "done"
    /\ desired[g] = fkId[g]
    /\ desired' = [desired EXCEPT ![g] = None]
    /\ epoch' = epoch + 1
    /\ UNCHANGED <<envChanges, durableVars, runtimeVars, planVars, fkVars,
                   envVars>>

\* ---------------------------------------------------------------------------
\* Quarantine (scheduler hard quarantine; in-memory per process)

Quarantine(g) ==
    /\ g \in QGroups
    /\ live[g] # None
    /\ q[g] = 0
    /\ nextInc <= MaxIncidents
    /\ q' = [q EXCEPT ![g] = nextInc]
    /\ nextInc' = nextInc + 1
    /\ UNCHANGED <<desiredVars, durableVars, live, opAck, qclear, status,
                   planVars, fkVars, envVars>>

\* Operator lists quarantines and records the incident id it acknowledges.
ListQuarantine(g) ==
    /\ q[g] # 0
    /\ opAck[g] # q[g]
    /\ opAck' = [opAck EXCEPT ![g] = q[g]]
    /\ UNCHANGED <<desiredVars, durableVars, live, q, nextInc, qclear, status,
                   planVars, fkVars, envVars>>

\* resumeQuarantinedGroup(expected_incident_id).
Resume(g) ==
    /\ live[g] # None
    /\ q[g] # 0
    /\ opAck[g] # 0
    /\ q[g] = opAck[g] \/ BuggyStaleQuarantineResume
    /\ q' = [q EXCEPT ![g] = 0]
    /\ qclear' = <<q[g], opAck[g]>>
    /\ UNCHANGED <<desiredVars, durableVars, live, nextInc, opAck, status,
                   planVars, fkVars, envVars>>

\* ---------------------------------------------------------------------------
\* Crash and restart: volatile state is lost; Host init runs
\* restoreReplicasFromCatalog over every accepted (non-tombstoned) record,
\* independent of desired placement. Prepared catalog staging files are not
\* authoritative and are ignored.
CrashRestart ==
    /\ crashes < MaxCrashes
    /\ crashes' = crashes + 1
    /\ live' = [g \in Groups |->
                  IF cat[g] # None /\
                     (<<g, cat[g]>> \notin tomb \/ BuggyRestoreIgnoresTombstone)
                  THEN cat[g] ELSE None]
    /\ q' = [g \in Groups |-> 0]
    /\ nextInc' = 1
    /\ opAck' = [g \in Groups |-> 0]
    /\ status' = [g \in Groups |-> "none"]
    /\ pc' = "idle"
    /\ ClearPlan
    /\ planEpoch' = planEpoch
    /\ fkLock' = FALSE
    /\ UNCHANGED <<desiredVars, durableVars, qclear, fk, fkId, artifactGood>>

\* ---------------------------------------------------------------------------

Reconcile ==
    \/ Plan \/ Prepare \/ Classify \/ CommitAdmissions \/ Publish
    \/ PrepareRetirements \/ CommitRetirementsAndFinish

Next ==
    \/ Reconcile
    \/ CrashRestart
    \/ \E g \in Groups:
        \/ \E v \in Slot: SetDesired(g, v)
        \/ FkPrepare(g) \/ FkReacquire(g) \/ FkQuiesce(g) \/ FkUnlink(g)
        \/ FkRemoveCatalog(g) \/ AckFk(g)
        \/ Quarantine(g) \/ ListQuarantine(g) \/ Resume(g)

Spec == Init /\ [][Next]_vars

\* The reconciler and FK worker keep running; metadata applies FK ACKs.
\* Environment and operator actions have no fairness (and are bounded).
Fairness ==
    /\ WF_vars(Reconcile)
    /\ \A g \in Groups:
        /\ SF_vars(FkReacquire(g))     \* tryLock retried against a busy reconciler
        /\ WF_vars(FkQuiesce(g))
        /\ WF_vars(FkUnlink(g))
        /\ WF_vars(FkRemoveCatalog(g))
        /\ WF_vars(AckFk(g))

FairSpec == Spec /\ Fairness

\* ---------------------------------------------------------------------------
\* Properties

TypeOK ==
    /\ desired \in [Groups -> Slot]
    /\ epoch \in 0..MaxEpoch
    /\ cat \in [Groups -> Slot]
    /\ disk \subseteq Groups \X Ids
    /\ bad \subseteq disk
    /\ tomb \subseteq Groups \X Ids
    /\ destroyed \subseteq Groups \X Ids
    /\ live \in [Groups -> Slot]
    /\ q \in [Groups -> 0..MaxIncidents]
    /\ status \in [Groups -> Statuses]
    /\ pc \in Pcs
    /\ fk \in [Groups -> FkPhases]
    /\ fkId \in [Groups -> Slot]
    /\ fkLock \in BOOLEAN

\* No group is live under one identity while the catalog binds another (or
\* nothing): restart would otherwise open a different identity over it.
LiveReplicaCatalogBound ==
    \A g \in Groups: live[g] # None => cat[g] = live[g]

\* Every catalog entry that restart would restore has its storage on disk.
RecoverableCatalog ==
    \A g \in Groups:
        (cat[g] # None /\ <<g, cat[g]>> \notin tomb) => <<g, cat[g]>> \in disk

\* A journaled (retired) identity is never live again: the only live
\* tombstoned replica is the one the FK worker is quiescing under the mutex.
TombstonedNeverLive ==
    \A g \in Groups:
        (live[g] # None /\ <<g, live[g]>> \in tomb) =>
            /\ fkLock
            /\ fk[g] = "prepared"
            /\ fkId[g] = live[g]

\* Storage of a still-desired identity is destroyed only under a tombstone.
NoUnauthorizedDestroy ==
    \A p \in destroyed: desired[p[1]] = p[2] => p \in tomb

\* Restore never activates an unverified artifact.
LiveBackedByVerifiedArtifact ==
    \A g \in Groups:
        live[g] # None => <<g, live[g]>> \in disk \ bad

\* No bootstrap status is left `preparing` once no plan is in flight.
NoStrandedBootstrapStatus ==
    pc = "idle" => \A g \in Groups: status[g] # "preparing"

\* Clearing a live quarantine requires acknowledging that same incident.
QuarantineClearMatchesIncident ==
    qclear[1] = qclear[2]

Converged(g) ==
    LET d == desired[g] IN
    \/ d = None /\ live[g] = None /\ cat[g] = None
    \/ d # None /\ live[g] = d /\ cat[g] = d
    \/ d # None /\ live[g] \notin {None, d}               \* admission conflict
    \/ d # None /\ Restore(g, d) /\ ~artifactGood /\ live[g] = None

EventuallyConverged ==
    <>[](\A g \in Groups: Converged(g))

=============================================================================
