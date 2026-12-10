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

---------------------------- MODULE AntflyIndexLifecycle ----------------------------
(*
  Durable index repair / generation rebuild for one index: a shadow candidate
  C is built and caught up behind the serving predecessor P, activated under
  the apply fence, validated and cleaned up, or rolled back to P after it
  fails to load. Crash/restart and lost scheduler wakes interleave with all
  of it.

  Code anchors (zig/pkg/antfly-embedded/src/storage/db/ unless noted):
  - derived/index_repair_state.zig Phase (detected .. terminal, rolling_back),
    Trigger (12 values), IndexRepairIntent (candidate_applied_sequence,
    target_sequence, previous_pointer_captured, revision).
  - db.zig rebuildIndexWithShadowReplacementOwned: snapshot build (Build),
    catchUpShadowReplacement (ShadowCatchUp), ready manifest (MarkReady),
    then under lockApply: final_target = nextDerivedSequence (AcquireFence),
    catch-up to final_target (FinalCatchUp), `reached_target < final_target
    -> ShadowIndexCatchUpIncomplete`, dense coverage check ->
    RepairSourceCoverageIncomplete (CoverageFail), intent `activating`
    (Activate), installAdoptedReplacementIndex (PublishPointer), intent
    `validating` (MarkValidating), saveAppliedSequence(final_target) + clean
    projection checkpoint + unlock + worker reinstall (CommitCheckpoint),
    destroyDetachedReplacementIndex (RetirePredecessor), `cleanup` +
    removeIndexRepairIntentAndPin (Cleanup).
  - db.zig advanceIndexRepairIntentOwned -> reconcileActivatedIndexRepair
    (Reconcile, NotActiveResume) and rollbackUnavailableActivatedIndexRepair
    (BeginRollback: `rolling_back` checkpointed before the pointer moves;
    FinishRollback: restoreActiveIndexRootPointer /
    catalog/index_manager.zig rollbackUncertifiedActiveIndexRoot, predecessor
    reload, discardInactiveIndexRepairCandidate, resume from preflight).
  - index_repair_scheduler.zig retryableTerminalPhase:
    RepairSourceCoverageIncomplete -> detected for the listed triggers
    (RetryableTrigger); classForIntent.
  - zig/pkg/antfly/src/data/runtime.zig maybeRequestProvisionedIndexRepair /
    indexRepairScanDue: an exact wake (dirty / immediate) admits the
    executor; otherwise bounded fallback discovery. Before the executor has
    ever run (last_run_at_ms == 0), first_discovery_at_ms arms one discovery
    interval (DiscoveryTick / Rediscover).

  Folded satellites (origin/tla-modeling-suite): AntflyRepairCoverageRetry
  (incomplete coverage never activates; coverage lag retries via
  retryableTerminalPhase) and AntflyRepairArtifactRecovery (durable debt is
  rediscovered after restart). Their name-scoped-counter and planner details
  are not modeled: they are value checks, not interleavings.

  What it checks:
  - NoFreshServeBehind: a served generation is classified fresh (its
    applied watermark has reached accepted writes) only if its data really
    contains every accepted write. This is the core question.
  - ServedWatermarkNeverAheadOfData: the runtime applied watermark of the
    served generation never exceeds what that generation contains, across
    crash, reconcile and rollback.
  - ActivatedCandidateCoversFenceTarget: an activated candidate's certified
    sequence reaches the fenced final target.
  - IncompleteGenerationNeverActivates: activation only with complete source
    coverage.
  - RolledBackCandidateNeverReactivated: after rollback restores the
    predecessor, that candidate is never resumed and published again.
  - LostWakeEventuallyRediscovered, BuildEventuallyConverges (liveness).

  Assumption (see report lead): after rollback the restored predecessor
  resumes from its own durable boundary (predData), not from the per-name
  applied key that CommitCheckpoint advanced for the candidate.

  Environment constant ShadowWritesNameApplied (not a mutant): TRUE is
  today's code as read. db.zig saveShadowReplacementAppliedSequence saves the
  shadow's build floor and every catch-up window to the per-name applied key
  of the live index name in self.core.store (exact `.set`), the same key the
  serving predecessor's non-WAL-authoritative consumers read
  (mutation_commit.zig loadManagedAppliedSequenceContext) and that
  catchUpShadowReplacement resumes from. For operator_generation_rebuild,
  storage_format_migration and artifact_baseline_adoption the predecessor
  keeps serving during construction (indexRepairIntentBlocksService). The
  positive sections set it FALSE (the shadow's progress stays private until
  CommitCheckpoint); BadLeadShadowWritesNameApplied sets it TRUE.

  Deliberate omissions: preflight/catching_up/waiting_for_convergence are
  folded into building/ready; activation admission (gap/pause budgets) is an
  always-admissible abstraction; pause/cancel, operator jobs, owner epochs
  and the scheduler Directory's revision-exact progress waits (one owner per
  process, no concurrent owners modeled); per-kind queryability proofs
  (progressive publication, dense cardinality certificates); replay pins and
  journal retention (see AntflyDerivedReplay); the source guard
  (RepairSourceChanged). Serving is over-approximated: any loaded, unfenced,
  non-failed generation answers queries.

  Bounds: MaxSeq accepted writes, MaxCrashes, MaxLoadFailures (candidate
  fails to load after restart), MaxFallbackTicks.

  Checks (cfgs): AntflyIndexLifecycle (positive, FairSpec), heavy variant,
  and Bad* mutants, each pinned to one named invariant or property;
  BadLeadShadowWritesNameApplied flips ShadowWritesNameApplied (today's code
  as read) and fails ServedWatermarkNeverAheadOfData.

  Correspondence: hand-modeled from the anchors above. VOPR scenarios
  generation-lifecycle, managed-index-readiness and
  db-index-managed-admission-race cover overlapping ground on real code.

  Trace event vocabulary (for a future simulator export):
    write(seq)                                  -> Write
    repair.wake(kind=exact|fallback|first_discovery) -> Admit / Rediscover
    repair.intent(phase, revision, candidate_applied_sequence,
                  target_sequence, trigger)     -> every phase-changing action
    repair.fence(acquired|released, final_target)
                                                -> AcquireFence / CommitCheckpoint
    repair.pointer(index, generation=candidate|predecessor)
                                                -> PublishPointer / FinishRollback
    index.applied(index, generation, sequence)  -> WorkerStep / CommitCheckpoint
    index.load(index, generation, ok|failed)    -> Crash (restart)
    index.serve(index, generation, applied, accepted)
                                                -> state predicate NoFreshServeBehind
*)

EXTENDS Naturals, TLC

CONSTANTS
    MaxSeq, MaxCrashes, MaxLoadFailures, MaxFallbackTicks,
    RetryableTrigger,
    ShadowWritesNameApplied,
    BuggySwapIncompleteShadow,
    BuggyIgnoreCoverage,
    BuggyRollbackKeepsCandidateWatermark,
    BuggyRollbackResumesCandidate,
    BuggyNoFirstDiscovery

Phases == {"none", "detected", "building", "ready", "activating",
           "validating", "rolling_back", "terminal"}
Activated == {"activating", "validating", "rolling_back"}

VARIABLES
    accepted,        \* journal head (nextDerivedSequence)
    predData,        \* P's durable data boundary
    candData,        \* C's durable data boundary (shadow checkpoint)
    nameApplied,     \* per-name applied key / projection checkpoint
    ptr,             \* durable active-root pointer: "P" | "C"
    predExists,      \* P's files still on disk
    candExists,      \* a candidate exists
    rolledBackCand,  \* the current candidate is one a rollback retired
    phase,           \* durable intent phase ("none" = no intent)
    candSeq,         \* intent.candidate_applied_sequence
    finalTarget,     \* fenced final_target (intent.target_sequence)
    activatedCoverage, \* coverage observed by the last activation
    coverageOK,      \* source artifact coverage complete (environment)
    act,             \* "no" | "fenced" (apply lock held) | "post" (committed)
    loaded,          \* runtime loaded generation: "P" | "C" | "none"
    failedLoad,      \* the active pointer's generation failed to load
    workerOn,        \* ordinary derived worker installed
    ownerActive,     \* repair owner holds a turn
    wakeQueued,      \* exact durable wake visible to the executor
    executorRan,     \* last_run_at_ms != 0 in this process
    fallbackTicks,   \* discovery intervals elapsed without a wake
    crashes, loadFailures

vars == <<accepted, predData, candData, nameApplied, ptr, predExists,
          candExists, rolledBackCand, phase, candSeq, finalTarget,
          activatedCoverage, coverageOK, act, loaded, failedLoad, workerOn,
          ownerActive, wakeQueued, executorRan, fallbackTicks, crashes,
          loadFailures>>

Data(g) == IF g = "P" THEN predData ELSE candData
Max2(a, b) == IF a > b THEN a ELSE b

Runnable == phase \in {"detected", "building", "ready"} \cup Activated
Servable == loaded # "none" /\ ~failedLoad /\ act # "fenced"
Fresh == Servable /\ nameApplied >= accepted

Init ==
    /\ accepted = 0 /\ predData = 0 /\ candData = 0 /\ nameApplied = 0
    /\ ptr = "P" /\ predExists = TRUE /\ candExists = FALSE
    /\ rolledBackCand = FALSE
    /\ phase = "detected" /\ candSeq = 0 /\ finalTarget = 0
    /\ activatedCoverage = TRUE
    /\ coverageOK \in BOOLEAN
    /\ act = "no" /\ loaded = "P" /\ failedLoad = FALSE /\ workerOn = TRUE
    /\ ownerActive = FALSE
    /\ wakeQueued \in BOOLEAN     \* the creating wake may already be lost
    /\ executorRan = FALSE /\ fallbackTicks = 0
    /\ crashes = 0 /\ loadFailures = 0

-----------------------------------------------------------------------------
\* Environment: writes, artifact production, the ordinary derived worker.

Write ==
    /\ act # "fenced"
    /\ accepted < MaxSeq
    /\ accepted' = accepted + 1
    /\ coverageOK' \in {coverageOK, FALSE}
    /\ UNCHANGED <<predData, candData, nameApplied, ptr, predExists,
                  candExists, rolledBackCand, phase, candSeq, finalTarget,
                  activatedCoverage, act, loaded, failedLoad, workerOn,
                  ownerActive, wakeQueued, executorRan, fallbackTicks,
                  crashes, loadFailures>>

ArtifactsCatchUp ==
    /\ ~coverageOK
    /\ coverageOK' = TRUE
    /\ UNCHANGED <<accepted, predData, candData, nameApplied, ptr, predExists,
                  candExists, rolledBackCand, phase, candSeq, finalTarget,
                  activatedCoverage, act, loaded, failedLoad, workerOn,
                  ownerActive, wakeQueued, executorRan, fallbackTicks,
                  crashes, loadFailures>>

\* Apply then persist the applied watermark for the loaded generation.
WorkerStep ==
    /\ workerOn /\ act # "fenced"
    /\ loaded # "none" /\ ~failedLoad
    /\ nameApplied < accepted
    /\ LET s == nameApplied + 1 IN
       /\ nameApplied' = s
       /\ predData' = IF loaded = "P" THEN Max2(predData, s) ELSE predData
       /\ candData' = IF loaded = "C" THEN Max2(candData, s) ELSE candData
    /\ UNCHANGED <<accepted, ptr, predExists, candExists, rolledBackCand,
                  phase, candSeq, finalTarget, activatedCoverage, coverageOK,
                  act, loaded, failedLoad, workerOn, ownerActive, wakeQueued,
                  executorRan, fallbackTicks, crashes, loadFailures>>

-----------------------------------------------------------------------------
\* Scheduling (data/runtime.zig maybeRequestProvisionedIndexRepair).

schedVars == <<ownerActive, wakeQueued, executorRan, fallbackTicks>>
stateVars == <<accepted, predData, candData, nameApplied, ptr, predExists,
               candExists, rolledBackCand, phase, candSeq, finalTarget,
               activatedCoverage, coverageOK, act, loaded, failedLoad,
               workerOn, crashes, loadFailures>>

Admit ==
    /\ Runnable /\ wakeQueued /\ ~ownerActive
    /\ ownerActive' = TRUE /\ wakeQueued' = FALSE
    /\ executorRan' = TRUE /\ fallbackTicks' = 0
    /\ UNCHANGED stateVars

DiscoveryArmed == executorRan \/ ~BuggyNoFirstDiscovery

DiscoveryTick ==
    /\ Runnable /\ ~wakeQueued /\ ~ownerActive /\ DiscoveryArmed
    /\ fallbackTicks < MaxFallbackTicks
    /\ fallbackTicks' = fallbackTicks + 1
    /\ UNCHANGED <<ownerActive, wakeQueued, executorRan>>
    /\ UNCHANGED stateVars

Rediscover ==
    /\ Runnable /\ ~wakeQueued /\ ~ownerActive /\ DiscoveryArmed
    /\ fallbackTicks = MaxFallbackTicks
    /\ wakeQueued' = TRUE /\ fallbackTicks' = 0
    /\ UNCHANGED <<ownerActive, executorRan>>
    /\ UNCHANGED stateVars

\* The owner gives up its turn; the follow-up wake may be lost.
Release == /\ ownerActive' = FALSE /\ wakeQueued' \in BOOLEAN

-----------------------------------------------------------------------------
\* Repair owner: build and catch up.

Build ==
    /\ ownerActive /\ act = "no" /\ phase = "detected"
    /\ phase' = "building"
    /\ candExists' = TRUE /\ rolledBackCand' = FALSE
    /\ candData' = accepted           \* snapshot at the build floor
    /\ nameApplied' = IF ShadowWritesNameApplied THEN accepted ELSE nameApplied
    /\ UNCHANGED <<accepted, predData, ptr, predExists, candSeq,
                  finalTarget, activatedCoverage, coverageOK, act, loaded,
                  failedLoad, workerOn, crashes, loadFailures>>
    /\ UNCHANGED schedVars

ShadowCatchUp ==
    /\ ownerActive /\ act = "no" /\ phase \in {"building", "ready"}
    /\ candData < accepted
    /\ candData' = candData + 1
    /\ nameApplied' = IF ShadowWritesNameApplied THEN candData + 1 ELSE nameApplied
    /\ UNCHANGED <<accepted, predData, ptr, predExists,
                  candExists, rolledBackCand, phase, candSeq, finalTarget,
                  activatedCoverage, coverageOK, act, loaded, failedLoad,
                  workerOn, crashes, loadFailures>>
    /\ UNCHANGED schedVars

MarkReady ==
    /\ ownerActive /\ act = "no" /\ phase = "building"
    /\ phase' = "ready"
    /\ UNCHANGED <<accepted, predData, candData, nameApplied, ptr, predExists,
                  candExists, rolledBackCand, candSeq, finalTarget,
                  activatedCoverage, coverageOK, act, loaded, failedLoad,
                  workerOn, crashes, loadFailures>>
    /\ UNCHANGED schedVars

-----------------------------------------------------------------------------
\* Fenced activation.

AcquireFence ==
    /\ ownerActive /\ act = "no" /\ phase = "ready"
    /\ act' = "fenced" /\ finalTarget' = accepted /\ workerOn' = FALSE
    /\ UNCHANGED <<accepted, predData, candData, nameApplied, ptr, predExists,
                  candExists, rolledBackCand, phase, candSeq,
                  activatedCoverage, coverageOK, loaded, failedLoad, crashes,
                  loadFailures>>
    /\ UNCHANGED schedVars

FinalCatchUp ==
    /\ act = "fenced" /\ phase = "ready"
    /\ candData < finalTarget
    /\ candData' = candData + 1
    /\ nameApplied' = IF ShadowWritesNameApplied THEN candData + 1 ELSE nameApplied
    /\ UNCHANGED <<accepted, predData, ptr, predExists,
                  candExists, rolledBackCand, phase, candSeq, finalTarget,
                  activatedCoverage, coverageOK, act, loaded, failedLoad,
                  workerOn, crashes, loadFailures>>
    /\ UNCHANGED schedVars

Activate ==
    /\ act = "fenced" /\ phase = "ready"
    /\ candData = finalTarget \/ BuggySwapIncompleteShadow
    /\ coverageOK \/ BuggyIgnoreCoverage
    /\ phase' = "activating"
    /\ candSeq' = candData
    /\ activatedCoverage' = coverageOK
    /\ UNCHANGED <<accepted, predData, candData, nameApplied, ptr, predExists,
                  candExists, rolledBackCand, finalTarget, coverageOK, act,
                  loaded, failedLoad, workerOn, crashes, loadFailures>>
    /\ UNCHANGED schedVars

\* RepairSourceCoverageIncomplete: the inactive candidate is discarded and,
\* for a retryable trigger, the durable owner resumes from detected.
CoverageFail ==
    /\ act = "fenced" /\ phase = "ready"
    /\ candData = finalTarget /\ ~coverageOK /\ ~BuggyIgnoreCoverage
    /\ act' = "no" /\ workerOn' = (loaded # "none")
    /\ candExists' = FALSE
    /\ phase' = IF RetryableTrigger THEN "detected" ELSE "terminal"
    /\ Release
    /\ UNCHANGED <<accepted, predData, candData, nameApplied, ptr, predExists,
                  rolledBackCand, candSeq, finalTarget, activatedCoverage,
                  coverageOK, loaded, failedLoad, crashes, loadFailures>>
    /\ UNCHANGED <<executorRan, fallbackTicks>>

PublishPointer ==
    /\ act = "fenced" /\ phase = "activating" /\ ptr = "P"
    /\ ptr' = "C" /\ loaded' = "C"
    /\ UNCHANGED <<accepted, predData, candData, nameApplied, predExists,
                  candExists, rolledBackCand, phase, candSeq, finalTarget,
                  activatedCoverage, coverageOK, act, failedLoad, workerOn,
                  crashes, loadFailures>>
    /\ UNCHANGED schedVars

MarkValidating ==
    /\ act = "fenced" /\ phase = "activating" /\ ptr = "C"
    /\ phase' = "validating"
    /\ UNCHANGED <<accepted, predData, candData, nameApplied, ptr, predExists,
                  candExists, rolledBackCand, candSeq, finalTarget,
                  activatedCoverage, coverageOK, act, loaded, failedLoad,
                  workerOn, crashes, loadFailures>>
    /\ UNCHANGED schedVars

\* saveAppliedSequence(final_target), clean checkpoint, unlock, reinstall the
\* worker at final_target.
CommitCheckpoint ==
    /\ act = "fenced" /\ phase = "validating"
    /\ nameApplied' = finalTarget
    /\ act' = "post" /\ workerOn' = TRUE
    /\ UNCHANGED <<accepted, predData, candData, ptr, predExists, candExists,
                  rolledBackCand, phase, candSeq, finalTarget,
                  activatedCoverage, coverageOK, loaded, failedLoad, crashes,
                  loadFailures>>
    /\ UNCHANGED schedVars

RetirePredecessor ==
    /\ act = "post" /\ phase = "validating" /\ predExists
    /\ predExists' = FALSE
    /\ UNCHANGED <<accepted, predData, candData, nameApplied, ptr, candExists,
                  rolledBackCand, phase, candSeq, finalTarget,
                  activatedCoverage, coverageOK, act, loaded, failedLoad,
                  workerOn, crashes, loadFailures>>
    /\ UNCHANGED schedVars

Cleanup ==
    /\ act = "post" /\ phase = "validating" /\ ~predExists
    /\ phase' = "none" /\ act' = "no"
    /\ ownerActive' = FALSE
    /\ UNCHANGED <<accepted, predData, candData, nameApplied, ptr, predExists,
                  candExists, rolledBackCand, candSeq, finalTarget,
                  activatedCoverage, coverageOK, loaded, failedLoad, workerOn,
                  crashes, loadFailures>>
    /\ UNCHANGED <<wakeQueued, executorRan, fallbackTicks>>

-----------------------------------------------------------------------------
\* Crash and restart. Durable: data, pointer, intent, applied key. Runtime
\* state resets; the restart wake may be lost; the active candidate may fail
\* to load (quarantined).

Crash ==
    /\ crashes < MaxCrashes
    /\ crashes' = crashes + 1
    /\ act' = "no"
    /\ \/ /\ ptr = "P"
          /\ loaded' = IF predExists THEN "P" ELSE "none"
          /\ failedLoad' = FALSE /\ loadFailures' = loadFailures
       \/ /\ ptr = "C"
          /\ loaded' = "C" /\ failedLoad' = FALSE /\ loadFailures' = loadFailures
       \/ /\ ptr = "C" /\ phase \in Activated
          /\ loadFailures < MaxLoadFailures
          /\ loaded' = "none" /\ failedLoad' = TRUE
          /\ loadFailures' = loadFailures + 1
    /\ workerOn' = (loaded' # "none")
    /\ ownerActive' = FALSE /\ wakeQueued' \in BOOLEAN
    /\ executorRan' = FALSE /\ fallbackTicks' = 0
    /\ UNCHANGED <<accepted, predData, candData, nameApplied, ptr, predExists,
                  candExists, rolledBackCand, phase, candSeq, finalTarget,
                  activatedCoverage, coverageOK>>

-----------------------------------------------------------------------------
\* Restart recovery of activated intents (advanceIndexRepairIntentOwned).

\* reconcileActivatedIndexRepair: the published candidate loaded; certify it
\* and commit applied = max(checkpoint, candidate_applied_sequence).
Reconcile ==
    /\ ownerActive /\ act = "no" /\ phase \in Activated
    /\ ptr = "C" /\ loaded = "C" /\ ~failedLoad
    /\ nameApplied' = Max2(nameApplied, candSeq)
    /\ phase' = "none" /\ predExists' = FALSE /\ workerOn' = TRUE
    /\ ownerActive' = FALSE
    /\ UNCHANGED <<accepted, predData, candData, ptr, candExists,
                  rolledBackCand, candSeq, finalTarget, activatedCoverage,
                  coverageOK, act, loaded, failedLoad, crashes, loadFailures>>
    /\ UNCHANGED <<wakeQueued, executorRan, fallbackTicks>>

\* `activating` was durable but the pointer never moved: resume convergence.
NotActiveResume ==
    /\ ownerActive /\ act = "no" /\ phase = "activating" /\ ptr = "P"
    /\ phase' = "ready"
    /\ UNCHANGED <<accepted, predData, candData, nameApplied, ptr, predExists,
                  candExists, rolledBackCand, candSeq, finalTarget,
                  activatedCoverage, coverageOK, act, loaded, failedLoad,
                  workerOn, crashes, loadFailures>>
    /\ UNCHANGED schedVars

BeginRollback ==
    /\ ownerActive /\ act = "no" /\ phase \in {"activating", "validating"}
    /\ ptr = "C" /\ failedLoad
    /\ phase' = "rolling_back"
    /\ UNCHANGED <<accepted, predData, candData, nameApplied, ptr, predExists,
                  candExists, rolledBackCand, candSeq, finalTarget,
                  activatedCoverage, coverageOK, act, loaded, failedLoad,
                  workerOn, crashes, loadFailures>>
    /\ UNCHANGED schedVars

\* Restore the captured pointer; reload P if it is retained, else the index
\* stays unavailable until a rebuild (rebuild_required). Discard C and resume
\* the durable repair from preflight.
FinishRollback ==
    /\ ownerActive /\ act = "no" /\ phase = "rolling_back"
    /\ ptr = "C" /\ failedLoad
    /\ ptr' = "P"
    /\ failedLoad' = FALSE
    /\ IF predExists
       THEN /\ loaded' = "P" /\ workerOn' = TRUE
            /\ nameApplied' = IF BuggyRollbackKeepsCandidateWatermark
                              THEN nameApplied ELSE predData
       ELSE /\ loaded' = "none" /\ workerOn' = FALSE
            /\ UNCHANGED nameApplied
    /\ IF BuggyRollbackResumesCandidate
       THEN /\ phase' = "ready" /\ candExists' = TRUE /\ rolledBackCand' = TRUE
       ELSE /\ phase' = "detected" /\ candExists' = FALSE /\ rolledBackCand' = FALSE
    /\ Release
    /\ UNCHANGED <<accepted, predData, candData, predExists, candSeq,
                  finalTarget, activatedCoverage, coverageOK, act, crashes,
                  loadFailures>>
    /\ UNCHANGED <<executorRan, fallbackTicks>>

-----------------------------------------------------------------------------

OwnerActions ==
    \/ Build \/ ShadowCatchUp \/ MarkReady \/ AcquireFence \/ FinalCatchUp
    \/ Activate \/ CoverageFail \/ PublishPointer \/ MarkValidating
    \/ CommitCheckpoint \/ RetirePredecessor \/ Cleanup
    \/ Reconcile \/ NotActiveResume \/ BeginRollback \/ FinishRollback

Next ==
    \/ Write \/ ArtifactsCatchUp \/ WorkerStep
    \/ Admit \/ DiscoveryTick \/ Rediscover
    \/ OwnerActions
    \/ Crash

Spec == Init /\ [][Next]_vars

(*
  Fairness: the executor, discovery timer, artifact producer, derived
  worker and repair owner keep running. Crashes and writes are bounded
  environment actions without fairness.
*)
Fairness ==
    /\ WF_vars(Admit) /\ WF_vars(DiscoveryTick) /\ WF_vars(Rediscover)
    /\ WF_vars(ArtifactsCatchUp) /\ WF_vars(WorkerStep)
    /\ WF_vars(Build) /\ WF_vars(ShadowCatchUp) /\ WF_vars(MarkReady)
    /\ WF_vars(AcquireFence) /\ WF_vars(FinalCatchUp) /\ WF_vars(Activate)
    /\ WF_vars(CoverageFail) /\ WF_vars(PublishPointer)
    /\ WF_vars(MarkValidating) /\ WF_vars(CommitCheckpoint)
    /\ WF_vars(RetirePredecessor) /\ WF_vars(Cleanup)
    /\ WF_vars(Reconcile) /\ WF_vars(NotActiveResume)
    /\ WF_vars(BeginRollback) /\ WF_vars(FinishRollback)

FairSpec == Spec /\ Fairness

LostWakeEventuallyRediscovered ==
    (Runnable /\ ~wakeQueued /\ ~ownerActive) ~> (ownerActive \/ ~Runnable)

BuildEventuallyConverges ==
    <>[](phase = "none" /\ Servable /\ nameApplied = accepted
         /\ Data(loaded) = accepted)

-----------------------------------------------------------------------------

TypeOK ==
    /\ accepted \in 0..MaxSeq /\ predData \in 0..MaxSeq
    /\ candData \in 0..MaxSeq /\ nameApplied \in 0..MaxSeq
    /\ ptr \in {"P", "C"} /\ predExists \in BOOLEAN /\ candExists \in BOOLEAN
    /\ rolledBackCand \in BOOLEAN
    /\ phase \in Phases /\ candSeq \in 0..MaxSeq /\ finalTarget \in 0..MaxSeq
    /\ activatedCoverage \in BOOLEAN /\ coverageOK \in BOOLEAN
    /\ act \in {"no", "fenced", "post"}
    /\ loaded \in {"P", "C", "none"} /\ failedLoad \in BOOLEAN
    /\ workerOn \in BOOLEAN /\ ownerActive \in BOOLEAN
    /\ wakeQueued \in BOOLEAN /\ executorRan \in BOOLEAN
    /\ fallbackTicks \in 0..MaxFallbackTicks
    /\ crashes \in 0..MaxCrashes /\ loadFailures \in 0..MaxLoadFailures

\* Core: fresh classification implies the served data has every accepted write.
NoFreshServeBehind ==
    Fresh => Data(loaded) >= accepted

ServedWatermarkNeverAheadOfData ==
    Servable => nameApplied <= Data(loaded)

ActivatedCandidateCoversFenceTarget ==
    phase \in Activated => candSeq >= finalTarget

IncompleteGenerationNeverActivates ==
    (phase \in Activated \/ ptr = "C") => activatedCoverage

RolledBackCandidateNeverReactivated ==
    ptr = "C" => ~rolledBackCand

=============================================================================
