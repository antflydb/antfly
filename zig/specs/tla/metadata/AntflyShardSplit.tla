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

------------------------------ MODULE AntflyShardSplit ------------------------------
(*
Replicated online shard split: metadata transition controller + source data
group + destination data group, with client writes, a range query, crashes of
each actor, and metadata leader change.

Code anchors (zig/pkg/...):
  - antfly/src/metadata/transition_controller.zig TransitionController.planSplit,
    splitTag, splitDecisionForTag (observation-driven; terminal observation is
    authoritative over a late rollback request).
  - antfly/src/raft/transition_service.zig TransitionService.stepPending
    (observeSplit, then stepSplitObserved executes the planned action: the
    observe->act window modelled by CtrlPlan/ExecInflight).
  - antfly/src/data/storage/range_transition.zig deriveSplitStatus (cutover_ready
    == bootstrapped and dest_delta_sequence >= source_delta_sequence).
  - antfly/src/data/runtime.zig observeReplicatedSplit (bootstrapped == a source
    acknowledgement exists for this attempt; dest seq == acknowledged seq),
    planReplicatedSplitTransition, replicateSplitSourceTransition,
    localFinalizeSplitSource, replicateSplitBootstrapBudgeted,
    replicateSplitCatchUpBudgeted, replicateSplitSourceAcknowledgement.
  - antfly/src/data/storage/shard_state_store.zig appendOperationEffects:
    prepare_split, start_split (narrow range, zero delta seq), put/delete
    (validateSplitAwareOwnership + delta capture while .splitting),
    flush_split_delta (delta seq = raft index), acknowledge_split
    (SplitAcknowledgementAheadOfSource, monotone), finalize_split
    (validateFinalizeSplit, appendFinalizeSplitDeletes, appendSplitDeltaClears,
    split_terminal .finalized), rollback_split (range restore, ack clear,
    split_terminal .rolled_back).  attempt_epoch / split_terminal identity
    checks make stale commands idempotent.
  - antfly/src/raft/hosted_shard_ops.zig requireGroupReadyForTransition before
    bootstrap/catch-up of the destination.
  - antfly/src/data/storage/db_split_handoff.zig SyncCoordinator.finalizeSource
    (local, non-replicated path: re-derives status and requires cutover_ready
    immediately before applying finalize_split, under the group transition
    activity gate in runtime.runKernelLocalTransition).
  - antfly-embedded/src/storage/db/db.zig applyRangeFinalization (same Raft
    entry as finalize_split on the source DB: range narrow, history SplitCut,
    graph split fence, relational topology drain).  Modelled as part of the
    atomic FinalizeApply step: none of it reads split delta progress.
  - antfly/src/metadata/reconciler.zig (terminal observation -> record upsert),
    table_manager.zig applyProjectedTerminalTransitions /
    materializeFinalizedSplit / removeSplitIntent, control_loop.zig
    applyObservedTransitionOutcomes (fold from observation), state.zig
    seedDesiredFromProjected (terminal fold on leader seed).
  - antfly/src/api/table_writes.zig acquireRoutedWriteAdmission (route fence is
    validated at admission, not at apply).

What this checks (safety):
  NoAckedWriteLost              the group that owns the right range holds the
                                last acknowledged write (sequence-level delta
                                safety across cutover).
  AckNeverAheadOfDestination    source ack <= destination applied delta seq.
  DestinationIsSequencePrefix   destination state == start state + exactly the
                                deltas with seq <= dest seq (no duplicate or
                                out-of-order replay).
  RouteChildRequiresFinalizedCaughtUp  child routed only after the source
                                terminal says finalized and the destination
                                covers the final source delta sequence.
  RollbackKeepsParentOwner      a rolled-back attempt never leaves the right
                                range unowned by the parent or routed to child.
  BootstrapOnlyOnReadyDestination  bootstrap copy only into a ready group.
  TerminalTopologyPublished     a finalized intent is not dropped before the
                                child route is materialized.
  QueryNeverMissesDocs          a range query that completes saw every doc.
  (No double-read: routed ranges are disjoint, so a doc is read from exactly
   one group per route snapshot; structural, not a checked invariant.)
Liveness (FairSpec): EventuallyTerminal -- an admitted attempt eventually has
its metadata record finalized or rolled back and folded.

IMPORTANT -- how the constants relate to main:
  BuggyFinalizeWithoutAckCheck = TRUE is main's REPLICATED finalize path:
    finalize_split applies with only validateFinalizeSplit (phase check); no
    apply-time check that the acknowledgement covers source_delta_sequence.
    FALSE adds that check at apply (equivalent to what SyncCoordinator does in
    the local path).  TLC loses an acknowledged write with TRUE.
  BuggyRollbackNoopWithoutSourceState = TRUE is main's behaviour when a
    rollback is requested before prepare_split ever applied:
    planReplicatedSplitTransition returns .idempotent, no terminal is written,
    observation stays "prepare", and the controller re-issues rollback forever.
    FALSE writes a rolled_back terminal.  TLC finds the stall with TRUE.
  The positive sections therefore check the protocol WITH those two guards;
  the corresponding Bad* sections reproduce main.  All other Buggy* constants
  are ordinary mutants (FALSE == main).

Deliberate omissions:
  - Raft internals: each group's applied state is durable and linearizable;
    a leader crash only loses leader-local volatile work (transition lane,
    in-flight RPC, unapplied client proposal).
  - Byte ranges/keys: one static left doc and RightKeys; deltas for left keys
    are not shipped (filtered by the destination range).
  - Bootstrap copy is atomic at the captured base sequence (the real copy is a
    fuzzy page scan; later deltas re-apply in order, same final state).
  - Relational coordinated-constraint tables (integrity fence/drain,
    distributed_quiescent_v1 admission, IntegrityHandoffSequenceChanged), graph
    fence and history SplitCut contents: they gate ordering inside the finalize
    entry but read no delta progress.  Transactions are omitted (they are
    blocked by validateTransactionTopologyStable while a split is active).
  - One in-flight controller RPC at a time; an old leader's RPC may land after a
    metadata leader change (inflight survives MetaLeaderChange).
  - Query read path: a group read is assumed to fail (retry) when the group no
    longer owns the requested key; plus a post-read topology epoch check.  The
    ownership check is NOT verified against table_reads.zig (see report).

State bounds (ShardSplitMC): one left doc, one right key, MaxWrites writes,
MaxAttempts attempts, MaxFaults crashes/RPC drops, MaxAborts operator aborts.

Check ids: AntflyShardSplit (fast), AntflyShardSplit-heavy (heavy),
AntflyShardSplit-liveness (fast), AntflyShardSplitBad* (negative).
Correspondence tier: hand-modeled from code; no emitter.  Event vocabulary for a
future simulator export is given at the end of this module.
*)

EXTENDS Integers, FiniteSets

CONSTANTS
    LeftKey,                     \* doc that stays on the parent
    RightKeys,                   \* docs in the split-off range
    MaxWrites,
    MaxAttempts,
    MaxFaults,
    MaxAborts,
    BuggyFinalizeWithoutAckCheck,        \* TRUE == main (replicated path)
    BuggyRollbackNoopWithoutSourceState, \* TRUE == main
    BuggyReplayDuplicates,
    BuggyAckBeforePush,
    BuggyFoldOnCutoverReady,
    BuggyRecordRollbackOnRequest,
    BuggyBootstrapUnready,
    BuggySeedDropsTerminal,
    BuggyReadIgnoresOwnership,
    BuggyCatchUpNeverAcks

ASSUME /\ LeftKey \notin RightKeys
       /\ RightKeys # {}
       /\ MaxWrites \in Nat /\ MaxAttempts \in Nat \ {0}
       /\ MaxFaults \in Nat /\ MaxAborts \in Nat
       /\ \A b \in {BuggyFinalizeWithoutAckCheck, BuggyRollbackNoopWithoutSourceState,
                    BuggyReplayDuplicates, BuggyAckBeforePush, BuggyFoldOnCutoverReady,
                    BuggyRecordRollbackOnRequest, BuggyBootstrapUnready,
                    BuggySeedDropsTerminal, BuggyReadIgnoresOwnership,
                    BuggyCatchUpNeverAcks} : b \in BOOLEAN

AllKeys == {LeftKey} \cup RightKeys
Absent == -1                   \* document deleted / never copied
Vals == {Absent} \cup (0..MaxWrites)   \* 0 == pre-split document
Seqs == 0..MaxWrites
Epochs == 0..MaxAttempts

NoAck == [epoch |-> 0, seq |-> 0]
NoTerminal == [epoch |-> 0, outcome |-> "none"]
IdleLane == [kind |-> "idle", epoch |-> 0, cursor |-> 0, target |-> 0]
NoInflight == [act |-> "none", epoch |-> 0]
NoWrite == [w |-> 0, key |-> LeftKey, grp |-> "none"]

VARIABLES
    \* --- source data group (durable applied state) ---
    srcPhase,      \* AppliedSplitState.phase: "none" | "prepare" | "splitting"
    srcEpoch,      \* attempt_epoch of the active split state
    srcTerminal,   \* split_terminal record [epoch, outcome]
    srcOwnsRight,  \* source accepts/serves right-range keys
    srcDocs,       \* document state
    srcSeq,        \* data_group_split_delta_seq
    deltaHist,     \* split deltas of the current attempt {[seq, key, val]}
    srcAck,        \* data_group_split_ack [epoch, seq]
    \* --- destination data group ---
    dstEpoch,      \* attempt of the bootstrap checkpoint
    dstComplete,   \* destination_complete checkpoint (range set)
    dstDocs,
    dstSeq,        \* applied delta sequence
    dstReady,      \* requireGroupReadyForTransition
    \* --- source leader volatile work (replicated_transition_action_lanes) ---
    lane,
    \* --- metadata ---
    metaRec,       \* split record [epoch, rollback, phase]
    intent,        \* table_manager split intent present
    route,         \* published routing for the right range: "parent" | "child"
    inflight,      \* dispatched controller action not yet executed
    \* --- clients ---
    cw, nextW, lastAcked,
    \* --- range query ---
    qState, qRoute, qRead, qFound,
    \* --- bookkeeping / ghosts ---
    faults, aborts, startVal, finalSeq, bootUnready

srcVars == <<srcPhase, srcEpoch, srcTerminal, srcOwnsRight, srcDocs, srcSeq, deltaHist, srcAck>>
dstVars == <<dstEpoch, dstComplete, dstDocs, dstSeq, dstReady>>
metaVars == <<metaRec, intent, route, inflight>>
clientVars == <<cw, nextW, lastAcked>>
queryVars == <<qState, qRoute, qRead, qFound>>
ghostVars == <<faults, aborts, startVal, finalSeq, bootUnready>>
vars == <<srcVars, dstVars, lane, metaVars, clientVars, queryVars, ghostVars>>

TypeOK ==
    /\ srcPhase \in {"none", "prepare", "splitting"}
    /\ srcEpoch \in Epochs
    /\ srcTerminal \in [epoch : Epochs, outcome : {"none", "finalized", "rolled_back"}]
    /\ srcOwnsRight \in BOOLEAN
    /\ srcDocs \in [AllKeys -> Vals]
    /\ srcSeq \in Seqs
    /\ deltaHist \subseteq [seq : 1..MaxWrites, key : RightKeys, val : 1..MaxWrites]
    /\ srcAck \in [epoch : Epochs, seq : Seqs]
    /\ dstEpoch \in Epochs /\ dstComplete \in BOOLEAN
    /\ dstDocs \in [RightKeys -> Vals] /\ dstSeq \in Seqs /\ dstReady \in BOOLEAN
    /\ lane \in [kind : {"idle", "boot", "catchup"}, epoch : Epochs, cursor : Seqs, target : Seqs]
    /\ metaRec \in [epoch : 1..MaxAttempts, rollback : BOOLEAN,
                    phase : {"active", "finalized", "rolled_back"}]
    /\ intent \in BOOLEAN /\ route \in {"parent", "child"}
    /\ inflight \in [act : {"none", "prepare", "start", "bootstrap", "catch_up",
                            "finalize", "rollback"}, epoch : Epochs]
    /\ cw \in [w : 0..MaxWrites, key : AllKeys, grp : {"none", "src", "dst"}]
    /\ nextW \in 1..(MaxWrites + 1)
    /\ lastAcked \in [RightKeys -> Vals]
    /\ qState \in {"idle", "reading", "done"} /\ qRoute \in {"parent", "child"}
    /\ qRead \subseteq AllKeys /\ qFound \subseteq AllKeys
    /\ faults \in 0..MaxFaults /\ aborts \in 0..MaxAborts
    /\ startVal \in [RightKeys -> Vals] /\ finalSeq \in Seqs /\ bootUnready \in BOOLEAN

Init ==
    /\ srcPhase = "none" /\ srcEpoch = 0 /\ srcTerminal = NoTerminal
    /\ srcOwnsRight = TRUE /\ srcDocs = [k \in AllKeys |-> 0]
    /\ srcSeq = 0 /\ deltaHist = {} /\ srcAck = NoAck
    /\ dstEpoch = 0 /\ dstComplete = FALSE /\ dstDocs = [k \in RightKeys |-> Absent]
    /\ dstSeq = 0 /\ dstReady = FALSE
    /\ lane = IdleLane
    /\ metaRec = [epoch |-> 1, rollback |-> FALSE, phase |-> "active"]
    /\ intent = TRUE /\ route = "parent" /\ inflight = NoInflight
    /\ cw = NoWrite /\ nextW = 1 /\ lastAcked = [k \in RightKeys |-> 0]
    /\ qState = "idle" /\ qRoute = "parent" /\ qRead = {} /\ qFound = {}
    /\ faults = 0 /\ aborts = 0 /\ startVal = [k \in RightKeys |-> 0]
    /\ finalSeq = 0 /\ bootUnready = FALSE

-----------------------------------------------------------------------------
(* Observation and controller (observeReplicatedSplit + splitTag) *)

CurEpoch == metaRec.epoch
Bootstrapped == srcAck.epoch = CurEpoch /\ CurEpoch # 0

ObsTag ==
    IF srcTerminal.epoch = CurEpoch /\ srcTerminal.outcome # "none"
        THEN srcTerminal.outcome                    \* authoritative terminal
    ELSE IF metaRec.rollback THEN "rolling_back"
    ELSE IF srcPhase = "none" \/ srcEpoch # CurEpoch THEN "await_prepare"
    ELSE IF srcPhase = "prepare" THEN "await_start"
    ELSE IF ~Bootstrapped THEN "bootstrapping"
    ELSE IF srcAck.seq < srcSeq THEN "replay_blocked"
    ELSE "ready_to_finalize"

ActionFor(tag) ==
    CASE tag = "await_prepare"     -> "prepare"
      [] tag = "await_start"       -> "start"
      [] tag = "bootstrapping"     -> "bootstrap"
      [] tag = "replay_blocked"    -> "catch_up"
      [] tag = "ready_to_finalize" -> "finalize"
      [] tag = "rolling_back"      -> "rollback"
      [] OTHER                     -> "none"

\* TransitionService.stepPending: observe, plan, dispatch.  A terminal
\* observation is recorded in the metadata record (reconciler upsert).
CtrlPlan ==
    /\ metaRec.phase = "active"
    /\ inflight = NoInflight
    /\ LET tag == ObsTag IN
       IF tag \in {"finalized", "rolled_back"}
       THEN /\ metaRec' = [metaRec EXCEPT !.phase = tag]
            /\ UNCHANGED inflight
       ELSE /\ inflight' = [act |-> ActionFor(tag), epoch |-> CurEpoch]
            \* Mutant: metadata treats cutover_ready (destination_ready_for_reads)
            \* as the terminal outcome and publishes the child route from it.
            /\ metaRec' = IF BuggyFoldOnCutoverReady /\ tag = "ready_to_finalize"
                          THEN [metaRec EXCEPT !.phase = "finalized"]
                          ELSE metaRec
    /\ UNCHANGED <<srcVars, dstVars, lane, intent, route, clientVars, queryVars, ghostVars>>

-----------------------------------------------------------------------------
(* Source-side execution of a dispatched action (source leader) *)

FinalizeGuardOK(e) ==
    BuggyFinalizeWithoutAckCheck \/ (srcAck.epoch = e /\ srcAck.seq >= srcSeq)

ExecPrepare(e) ==
    IF srcTerminal.epoch >= e \/ srcPhase # "none"
    THEN UNCHANGED srcVars                                  \* idempotent / conflict
    ELSE /\ srcPhase' = "prepare" /\ srcEpoch' = e /\ srcAck' = NoAck
         /\ UNCHANGED <<srcTerminal, srcOwnsRight, srcDocs, srcSeq, deltaHist>>

ExecStart(e) ==
    IF srcPhase = "prepare" /\ srcEpoch = e
    THEN /\ srcPhase' = "splitting" /\ srcSeq' = 0 /\ deltaHist' = {}
         /\ UNCHANGED <<srcEpoch, srcTerminal, srcOwnsRight, srcDocs, srcAck>>
    ELSE UNCHANGED srcVars

ExecFinalize(e) ==
    IF srcTerminal.epoch = e \/ ~(srcPhase = "splitting" /\ srcEpoch = e) \/ ~FinalizeGuardOK(e)
    THEN UNCHANGED srcVars                                  \* idempotent / rejected
    ELSE \* finalize_split + applyRangeFinalization in one Raft entry
         /\ srcPhase' = "none" /\ srcEpoch' = 0
         /\ srcTerminal' = [epoch |-> e, outcome |-> "finalized"]
         /\ srcOwnsRight' = FALSE
         /\ srcDocs' = [k \in AllKeys |-> IF k \in RightKeys THEN Absent ELSE srcDocs[k]]
         /\ srcSeq' = 0                                     \* appendSplitDeltaClears
         /\ UNCHANGED <<deltaHist, srcAck>>

ExecRollback(e) ==
    IF srcTerminal.epoch = e
    THEN UNCHANGED srcVars                                  \* idempotent / Conflicting
    ELSE IF srcPhase \in {"prepare", "splitting"} /\ srcEpoch = e
    THEN /\ srcPhase' = "none" /\ srcEpoch' = 0
         /\ srcTerminal' = [epoch |-> e, outcome |-> "rolled_back"]
         /\ srcOwnsRight' = TRUE /\ srcSeq' = 0 /\ srcAck' = NoAck
         /\ UNCHANGED <<srcDocs, deltaHist>>
    ELSE IF srcPhase = "none" /\ ~BuggyRollbackNoopWithoutSourceState
    THEN /\ srcTerminal' = [epoch |-> e, outcome |-> "rolled_back"]
         /\ UNCHANGED <<srcPhase, srcEpoch, srcOwnsRight, srcDocs, srcSeq, deltaHist, srcAck>>
    ELSE UNCHANGED srcVars                                  \* main: .idempotent no-op

ExecInflight ==
    /\ inflight # NoInflight
    /\ LET a == inflight.act
           e == inflight.epoch IN
       IF lane # IdleLane
       THEN /\ UNCHANGED <<srcVars, dstVars, lane, startVal, finalSeq, bootUnready>>   \* TransitionOperationBusy
       ELSE CASE a = "prepare" ->
                    /\ ExecPrepare(e)
                    /\ UNCHANGED <<dstVars, lane, startVal, finalSeq, bootUnready>>
              [] a = "start" ->
                    /\ ExecStart(e)
                    /\ startVal' = IF srcPhase = "prepare" /\ srcEpoch = e
                                   THEN [k \in RightKeys |-> srcDocs[k]] ELSE startVal
                    /\ UNCHANGED <<dstVars, lane, finalSeq, bootUnready>>
              [] a = "bootstrap" ->
                    \* replicateSplitBootstrapBudgeted: capture base, destination
                    \* begin checkpoint, page copy, destination_complete; the
                    \* source acknowledgement follows in a separate entry (BootAck).
                    IF (dstReady \/ BuggyBootstrapUnready) /\ srcPhase = "splitting" /\ srcEpoch = e
                    THEN /\ dstEpoch' = e /\ dstComplete' = TRUE
                         /\ dstDocs' = [k \in RightKeys |-> srcDocs[k]]
                         /\ dstSeq' = srcSeq
                         /\ lane' = [kind |-> "boot", epoch |-> e, cursor |-> srcSeq, target |-> srcSeq]
                         /\ bootUnready' = (bootUnready \/ ~dstReady)
                         /\ UNCHANGED <<srcVars, dstReady, startVal, finalSeq>>
                    ELSE UNCHANGED <<srcVars, dstVars, lane, startVal, finalSeq, bootUnready>>
              [] a = "catch_up" ->
                    IF dstReady /\ srcPhase = "splitting" /\ srcEpoch = e /\ srcAck.epoch = e
                    THEN /\ lane' = [kind |-> "catchup", epoch |-> e,
                                     cursor |-> srcAck.seq, target |-> srcSeq]
                         /\ UNCHANGED <<srcVars, dstVars, startVal, finalSeq, bootUnready>>
                    ELSE UNCHANGED <<srcVars, dstVars, lane, startVal, finalSeq, bootUnready>>
              [] a = "finalize" ->
                    /\ ExecFinalize(e)
                    /\ finalSeq' = IF srcPhase' = "none" /\ srcPhase = "splitting" THEN srcSeq ELSE finalSeq
                    /\ UNCHANGED <<dstVars, lane, startVal, bootUnready>>
              [] a = "rollback" ->
                    /\ ExecRollback(e)
                    /\ UNCHANGED <<dstVars, lane, startVal, finalSeq, bootUnready>>
              [] OTHER -> UNCHANGED <<srcVars, dstVars, lane, startVal, finalSeq, bootUnready>>
    /\ inflight' = NoInflight
    /\ UNCHANGED <<metaRec, intent, route, clientVars, queryVars, faults, aborts>>

LaneActive == lane.kind # "idle" /\ srcPhase = "splitting" /\ srcEpoch = lane.epoch

\* Source acknowledgement of the bootstrap base (replicateSplitSourceAcknowledgement).
BootAck ==
    /\ lane.kind = "boot" /\ LaneActive
    /\ srcAck' = IF srcAck.epoch = lane.epoch /\ srcAck.seq >= lane.target
                 THEN srcAck ELSE [epoch |-> lane.epoch, seq |-> lane.target]
    /\ lane' = IdleLane
    /\ UNCHANGED <<srcPhase, srcEpoch, srcTerminal, srcOwnsRight, srcDocs, srcSeq, deltaHist,
                   dstVars, metaVars, clientVars, queryVars, ghostVars>>

DeltaAt(s) == CHOOSE d \in deltaHist : d.seq = s

\* replicateSplitDestinationBatch for one delta (split_replication.sequence).
\* The destination skips a sequence it already applied.
CatchUpPush ==
    /\ lane.kind = "catchup" /\ LaneActive /\ dstReady
    /\ lane.cursor < lane.target
    /\ LET d == DeltaAt(lane.cursor + 1) IN
       IF dstEpoch = lane.epoch /\ d.seq > dstSeq
       THEN /\ dstDocs' = [dstDocs EXCEPT ![d.key] = d.val]
            /\ dstSeq' = d.seq
       ELSE IF BuggyReplayDuplicates /\ dstEpoch = lane.epoch
       THEN /\ dstDocs' = [dstDocs EXCEPT ![d.key] = d.val]
            /\ UNCHANGED dstSeq
       ELSE UNCHANGED <<dstDocs, dstSeq>>
    /\ lane' = [lane EXCEPT !.cursor = lane.cursor + 1]
    /\ UNCHANGED <<srcVars, dstEpoch, dstComplete, dstReady, metaVars, clientVars, queryVars, ghostVars>>

\* Page-boundary source acknowledgement (acknowledge_split apply).
CatchUpAck ==
    /\ lane.kind = "catchup" /\ LaneActive /\ ~BuggyCatchUpNeverAcks
    /\ LET to == IF BuggyAckBeforePush THEN lane.target ELSE lane.cursor IN
       /\ to > srcAck.seq /\ to <= srcSeq
       /\ srcAck' = [epoch |-> lane.epoch, seq |-> to]
    /\ UNCHANGED <<srcPhase, srcEpoch, srcTerminal, srcOwnsRight, srcDocs, srcSeq, deltaHist,
                   dstVars, lane, metaVars, clientVars, queryVars, ghostVars>>

CatchUpDone ==
    /\ lane.kind = "catchup" /\ LaneActive
    /\ lane.cursor = lane.target
    /\ (srcAck.seq >= lane.target \/ BuggyCatchUpNeverAcks)
    /\ lane' = IdleLane
    /\ UNCHANGED <<srcVars, dstVars, metaVars, clientVars, queryVars, ghostVars>>

\* requireReplicatedTransitionActionActive / validateReplicatedSplitTransfer fail.
LaneAbort ==
    /\ lane.kind # "idle" /\ ~LaneActive
    /\ lane' = IdleLane
    /\ UNCHANGED <<srcVars, dstVars, metaVars, clientVars, queryVars, ghostVars>>

-----------------------------------------------------------------------------
(* Metadata fold, abort, retry *)

\* applyProjectedTerminalTransitions: materialize then remove intent.
MetaFold ==
    /\ intent /\ metaRec.phase # "active"
    /\ route' = IF metaRec.phase = "finalized" THEN "child" ELSE route
    /\ intent' = FALSE
    /\ UNCHANGED <<srcVars, dstVars, lane, metaRec, inflight, clientVars, queryVars, ghostVars>>

\* MetadataControlLoop.applyObservedTransitionOutcomes (control_loop.zig): the
\* control loop folds a terminal source observation into the topology
\* (applyFinalizedSplit / applyRolledBackSplit) while the transition record is
\* still pre-terminal; the record catches up at the next CtrlPlan.
MetaFoldObserved ==
    /\ intent /\ metaRec.phase = "active"
    /\ srcTerminal.epoch = metaRec.epoch /\ srcTerminal.outcome # "none"
    /\ route' = IF srcTerminal.outcome = "finalized" THEN "child" ELSE route
    /\ intent' = FALSE
    /\ UNCHANGED <<srcVars, dstVars, lane, metaRec, inflight, clientVars, queryVars, ghostVars>>

OperatorAbort ==
    /\ aborts < MaxAborts
    /\ metaRec.phase = "active" /\ ~metaRec.rollback
    /\ metaRec' = IF BuggyRecordRollbackOnRequest
                  THEN [metaRec EXCEPT !.rollback = TRUE, !.phase = "rolled_back"]
                  ELSE [metaRec EXCEPT !.rollback = TRUE]
    /\ aborts' = aborts + 1
    /\ UNCHANGED <<srcVars, dstVars, lane, intent, route, inflight, clientVars, queryVars,
                   faults, startVal, finalSeq, bootUnready>>

\* A new attempt after rollback (attempt_epoch + 1).
MetaRetry ==
    /\ metaRec.phase = "rolled_back" /\ ~intent /\ metaRec.epoch < MaxAttempts
    /\ metaRec' = [epoch |-> metaRec.epoch + 1, rollback |-> FALSE, phase |-> "active"]
    /\ intent' = TRUE
    /\ UNCHANGED <<srcVars, dstVars, lane, route, inflight, clientVars, queryVars, ghostVars>>

-----------------------------------------------------------------------------
(* Faults (bounded) *)

SourceLeaderCrash ==
    /\ faults < MaxFaults /\ faults' = faults + 1
    /\ lane' = IdleLane
    /\ inflight' = NoInflight
    /\ cw' = IF cw.grp = "src" THEN NoWrite ELSE cw
    /\ UNCHANGED <<srcVars, dstVars, metaRec, intent, route, nextW, lastAcked, queryVars,
                   aborts, startVal, finalSeq, bootUnready>>

DestinationCrash ==
    /\ faults < MaxFaults /\ faults' = faults + 1
    /\ dstReady' = FALSE
    /\ lane' = IF lane.kind = "catchup" THEN IdleLane ELSE lane
    /\ cw' = IF cw.grp = "dst" THEN NoWrite ELSE cw
    /\ UNCHANGED <<srcVars, dstEpoch, dstComplete, dstDocs, dstSeq, metaRec, intent, route,
                   inflight, nextW, lastAcked, queryVars, aborts, startVal, finalSeq, bootUnready>>

\* New metadata leader: cached observation lost, desired state re-seeded from
\* projected records (seedDesiredFromProjected).  An RPC already dispatched by
\* the old leader may still land, so inflight is kept.
MetaLeaderChange ==
    /\ faults < MaxFaults /\ faults' = faults + 1
    /\ IF intent /\ metaRec.phase = "finalized"
       THEN /\ route' = IF BuggySeedDropsTerminal THEN route ELSE "child"
            /\ intent' = FALSE
       ELSE IF intent /\ metaRec.phase = "rolled_back"
       THEN intent' = FALSE /\ UNCHANGED route
       ELSE UNCHANGED <<route, intent>>
    /\ UNCHANGED <<srcVars, dstVars, lane, metaRec, inflight, clientVars, queryVars,
                   aborts, startVal, finalSeq, bootUnready>>

RpcDrop ==
    /\ faults < MaxFaults /\ inflight # NoInflight
    /\ faults' = faults + 1 /\ inflight' = NoInflight
    /\ UNCHANGED <<srcVars, dstVars, lane, metaRec, intent, route, clientVars, queryVars,
                   aborts, startVal, finalSeq, bootUnready>>

DestinationReady ==
    /\ ~dstReady /\ dstReady' = TRUE
    /\ UNCHANGED <<srcVars, dstEpoch, dstComplete, dstDocs, dstSeq, lane, metaVars,
                   clientVars, queryVars, ghostVars>>

-----------------------------------------------------------------------------
(* Client writes: route snapshot at admission, ownership check at apply *)

ClientRoute(k) ==
    /\ cw = NoWrite /\ nextW <= MaxWrites
    /\ cw' = [w |-> nextW, key |-> k, grp |-> IF route = "child" THEN "dst" ELSE "src"]
    /\ nextW' = nextW + 1
    /\ UNCHANGED <<srcVars, dstVars, lane, metaVars, lastAcked, queryVars, ghostVars>>

\* put apply on the source: validateSplitAwareOwnership, delta capture while
\* splitting (flush_split_delta assigns the next sequence).
ClientApplySource ==
    /\ cw.grp = "src"
    /\ IF srcOwnsRight
       THEN /\ srcDocs' = [srcDocs EXCEPT ![cw.key] = cw.w]
            /\ lastAcked' = [lastAcked EXCEPT ![cw.key] = cw.w]
            /\ IF srcPhase = "splitting"
               THEN /\ srcSeq' = srcSeq + 1
                    /\ deltaHist' = deltaHist \cup {[seq |-> srcSeq + 1, key |-> cw.key, val |-> cw.w]}
               ELSE UNCHANGED <<srcSeq, deltaHist>>
       ELSE UNCHANGED <<srcDocs, lastAcked, srcSeq, deltaHist>>   \* KeyOutOfRange, not acked
    /\ cw' = NoWrite
    /\ UNCHANGED <<srcPhase, srcEpoch, srcTerminal, srcOwnsRight, srcAck, dstVars, lane,
                   metaVars, nextW, queryVars, ghostVars>>

ClientApplyDestination ==
    /\ cw.grp = "dst"
    /\ IF dstComplete
       THEN /\ dstDocs' = [dstDocs EXCEPT ![cw.key] = cw.w]
            /\ lastAcked' = [lastAcked EXCEPT ![cw.key] = cw.w]
       ELSE UNCHANGED <<dstDocs, lastAcked>>
    /\ cw' = NoWrite
    /\ UNCHANGED <<srcVars, dstEpoch, dstComplete, dstSeq, dstReady, lane, metaVars, nextW,
                   queryVars, ghostVars>>

-----------------------------------------------------------------------------
(* Range query: route snapshot, per-group reads, post-read epoch check *)

QueryBegin ==
    /\ qState = "idle"
    /\ qState' = "reading" /\ qRoute' = route /\ qRead' = {} /\ qFound' = {}
    /\ UNCHANGED <<srcVars, dstVars, lane, metaVars, clientVars, ghostVars>>

QueryRead(k) ==
    /\ qState = "reading" /\ k \notin qRead
    /\ LET toDst == k \in RightKeys /\ qRoute = "child"
           owns  == IF toDst THEN dstComplete ELSE (k = LeftKey \/ srcOwnsRight)
           val   == IF toDst THEN dstDocs[k] ELSE srcDocs[k] IN
       IF ~owns /\ ~BuggyReadIgnoresOwnership
       THEN qState' = "idle" /\ UNCHANGED <<qRead, qFound>>          \* retry
       ELSE /\ qRead' = qRead \cup {k}
            /\ qFound' = IF val # Absent THEN qFound \cup {k} ELSE qFound
            /\ UNCHANGED qState
    /\ UNCHANGED <<qRoute, srcVars, dstVars, lane, metaVars, clientVars, ghostVars>>

QueryFinish ==
    /\ qState = "reading" /\ qRead = AllKeys
    /\ qState' = IF route = qRoute THEN "done" ELSE "idle"
    /\ UNCHANGED <<qRoute, qRead, qFound, srcVars, dstVars, lane, metaVars, clientVars, ghostVars>>

QueryReset ==
    /\ qState = "done" /\ qState' = "idle"
    /\ UNCHANGED <<qRoute, qRead, qFound, srcVars, dstVars, lane, metaVars, clientVars, ghostVars>>

-----------------------------------------------------------------------------

Progress ==
    \/ CtrlPlan \/ ExecInflight \/ BootAck \/ CatchUpPush \/ CatchUpAck
    \/ CatchUpDone \/ LaneAbort \/ MetaFold \/ DestinationReady

Next ==
    \/ Progress
    \/ OperatorAbort \/ MetaRetry \/ MetaFoldObserved
    \/ SourceLeaderCrash \/ DestinationCrash \/ MetaLeaderChange \/ RpcDrop
    \/ \E k \in RightKeys : ClientRoute(k)
    \/ ClientApplySource \/ ClientApplyDestination
    \/ QueryBegin \/ (\E k \in AllKeys : QueryRead(k)) \/ QueryFinish \/ QueryReset

Spec == Init /\ [][Next]_vars

FairSpec ==
    /\ Spec
    /\ WF_vars(CtrlPlan) /\ WF_vars(ExecInflight) /\ WF_vars(BootAck)
    /\ WF_vars(CatchUpPush) /\ WF_vars(CatchUpAck) /\ WF_vars(CatchUpDone)
    /\ WF_vars(LaneAbort) /\ WF_vars(MetaFold) /\ WF_vars(DestinationReady)

-----------------------------------------------------------------------------
(* Invariants *)

OwnerValue(k) == IF srcOwnsRight THEN srcDocs[k] ELSE dstDocs[k]

NoAckedWriteLost ==
    \A k \in RightKeys : OwnerValue(k) = lastAcked[k]

AckNeverAheadOfDestination ==
    (srcAck.epoch # 0 /\ srcAck.epoch = dstEpoch) => srcAck.seq <= dstSeq

ValueAt(k, s) ==
    LET ds == {d \in deltaHist : d.key = k /\ d.seq <= s} IN
    IF ds = {} THEN startVal[k]
    ELSE (CHOOSE d \in ds : \A o \in ds : o.seq <= d.seq).val

DestinationIsSequencePrefix ==
    (dstComplete /\ srcPhase = "splitting" /\ dstEpoch = srcEpoch)
        => \A k \in RightKeys : dstDocs[k] = ValueAt(k, dstSeq)

RouteChildRequiresFinalizedCaughtUp ==
    route = "child" =>
        /\ srcTerminal = [epoch |-> metaRec.epoch, outcome |-> "finalized"]
        /\ dstEpoch = metaRec.epoch /\ dstComplete
        /\ dstSeq >= finalSeq

RollbackKeepsParentOwner ==
    metaRec.phase = "rolled_back" => (route = "parent" /\ srcOwnsRight)

BootstrapOnlyOnReadyDestination == ~bootUnready

TerminalTopologyPublished ==
    (metaRec.phase = "finalized" /\ ~intent) => route = "child"

QueryNeverMissesDocs == qState = "done" => qFound = AllKeys

(* Liveness *)
EventuallyTerminal ==
    [](metaRec.phase = "active" => <>(metaRec.phase # "active" /\ ~intent))

-----------------------------------------------------------------------------
(*
Trace event vocabulary (for a future simulator export; one NDJSON object per
event, all carrying transition_id and attempt_epoch):
  split.observe        {tag, source_phase, source_seq, ack_seq}      -> CtrlPlan
  split.dispatch       {action}                                      -> CtrlPlan
  split.record_terminal{outcome}                                     -> CtrlPlan
  split.exec           {action, result: applied|idempotent|rejected|busy} -> ExecInflight
  split.bootstrap_copy {base_seq, destination_group_id}              -> ExecInflight(bootstrap)
  split.source_ack     {seq}                                         -> BootAck / CatchUpAck
  split.delta_push     {seq, previous_seq, applied: bool}            -> CatchUpPush
  split.catchup_done   {target_seq}                                  -> CatchUpDone
  split.lane_abort     {}                                            -> LaneAbort
  split.finalize_apply {source_seq, ack_seq, raft_index}             -> ExecInflight(finalize)
  split.rollback_apply {}                                            -> ExecInflight(rollback)
  split.fold           {route}                                       -> MetaFold / MetaLeaderChange
  split.abort_request  {}                                            -> OperatorAbort
  split.retry          {new_attempt_epoch}                           -> MetaRetry
  write.route          {write_id, key_side, group}                   -> ClientRoute
  write.apply          {write_id, group, accepted, delta_seq?}       -> ClientApply*
  fault.{source_leader|destination|metadata_leader|rpc_drop}         -> fault actions
  query.{begin|read|finish} {route_epoch, group, found}              -> Query*
*)
=============================================================================
