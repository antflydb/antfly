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

---------------- MODULE AntflyDistributedTransactionRecovery ----------------
(*
  Cross-group two-phase commit with TWO decision lanes, and the recovery that
  races each of them.

  Lane "coord" (first-participant decision). The durable decision is the
  status of the first participant's TxnRecord. Code anchors:
    - zig/pkg/antfly/src/api/distributed_txn.zig
        executeMultiTableCommitOnce (BEGIN coordinator, BEGIN fan-out, PREPARE
        fan-out, validateParticipantEpochs, coordinator resolve fenced by
        decision_epoch, follower phase two), resolveCoordinatorDecisionAfterFailure
        (status probe after an ambiguous decision: pending => CommitDecisionUnknown),
        abortParticipantsWithOptions / abortParticipantsWithContactMask
        (coordinator abort must be durable before a failure is reported,
        otherwise AbortDecisionNotDurable), runResolveFollowerFanout,
        acknowledgeFollowerWindow.
    - zig/pkg/antfly-embedded/src/storage/transactions.zig
        TxnManager.recoverTransactionSummariesWithExtraBatchHooksAndOptions
        (stale pending auto-abort; prepared non-coordinators never presume
        abort; external_decision_owner / source_purpose / dag_prepared records
        are never timed out), applyResolveDecision (CAS on the record status),
        initTransactionWithParticipants... (idempotent BEGIN, DecisionConflict
        on a terminal record), terminalRetentionElapsed.
    - zig/pkg/antfly/src/storage/server_transaction_recovery.zig
        runRecoveryPageWithConfig (coordinator-owned replicated abort of a
        stale coordinator record, phase-two push to unresolved participants,
        acknowledgement, cleanup_transaction_fn only after every participant
        resolved and the retained window elapsed).

  Lane "meta" (metadata ExternalAuthority decision). The durable decision is
  the metadata prepared-transaction registry record. Code anchors:
    - zig/pkg/antfly/src/system_catalog/prepared_transactions.zig
        Record.phase preparing/locking/prepared/decided/active/resolved/retired,
        advance (.prepare, .commit, .abort, .activate, .resolve,
        .native_locks_released, .handoff), recoveryDecision (only an expired
        PREPARING record may be aborted by time).
    - zig/pkg/antfly/src/api/distributed_txn.zig
        ExternalPreparation.prepare (admit, BEGIN, lock custody, vote,
        advance(.prepare)), ExternalFanoutTask (.activate then .resolve),
        recoverExternalTransaction (activation, resolution, lock release,
        participant ACK, handoff).
    - zig/pkg/antfly-embedded/src/storage/transactions.zig
        activateExternalDecision (external_commit_started barrier),
        resolveIntentsWithExtraBatchStagedAndLegacy (external owner required to
        resolve a pending record; commit needs activation; abort after
        activation is a DecisionConflict), fenceMissingExternalAbort (ABORT
        before BEGIN writes an aborted tombstone), external_expiry_floor_key
        (a deleted record still rejects a late BEGIN), nativeLockCleanupReady.
    - zig/pkg/antfly-embedded/src/storage/pessimistic_lock/transaction.zig
        lock reference persisted at BEGIN; cleanupReady.

  What it checks (all properties are over reachable interleavings of the
  driver, delayed messages, recovery timers, client deciders and cleanup):
    Agreement                    no participant commits while another aborts.
    PreparedAbortJustified       a participant that voted yes is aborted only
                                 if its lane's durable decision is abort
                                 (local stale-pending recovery must not presume
                                 abort against a decision in either lane).
    DecisionNeverReverses        the live decision record never contradicts
                                 the first durable decision.
    CommitUnderAdmittedTopology  a coordinator commit is applied only while
                                 the admitted topology epoch is current.
    NoFalseFailure               the client is never told "failed" when a
                                 commit decision exists.
    LocksReleasedAfterResolution SQL lock custody is retired only after the
                                 decision reached that participant and the
                                 metadata record is resolved.
    DecisionOutlivesPrepared     the decision record is not deleted/retired
                                 while any participant still holds a vote.
    PreparedEventuallyResolves   (liveness) every prepared participant
                                 resolves once recovery and the decider run.
    LocksEventuallyRetired       (liveness) lock custody is eventually retired.

  Faults: the driver (API coordinator process / SQL session) can crash at any
  step; every driver RPC can succeed, fail definitely, apply with its reply
  lost, or (BEGIN and the coordinator decision) sit in a Raft log and apply
  or drop later. Participant crash/restart is folded into those outcomes: all
  modeled participant state is durable, and recovery timers fire at any time
  (cutoff/expiry are nondeterministic, i.e. "stale" timers). The topology
  epoch can advance at any time.

  Deliberate omissions: OCC/intent conflicts and read guards (AntflyTransaction
  owns them; here a participant may simply vote no); visibility barriers and
  propagation-pending response classes; the v3 completion-admission lane
  (completion_admission.zig) and DAG/source-purpose votes (modeled only as
  "never timed out", which is the same rule as external owners); publication
  capture; catalog participants; lock wait queues (AntflyTransaction /
  a future lock model); every meta-lane participant is modeled as holding
  SQL lock custody (Participant.sql_locks), so the LOCKING phase is always
  used. Session-commit autoCommit recovery is covered by ClientDecide.
  Follower records in the coord lane are never deleted
  (record GC there is not decision-relevant). Delayed messages must drain
  before the retained-terminal retry window closes (retention >> Raft
  proposal lifetime); without that bound a late BEGIN could resurrect a
  deleted coordinator record.

  Bounds: Participants = {p1, p2, p3} with Coord = p1, MaxEpoch = 2,
  MaxRetry = 1 (heavy: MaxEpoch = 3, MaxRetry = 2). Mutants use 2
  participants. Both lanes and both retention modes are chosen
  nondeterministically at Init so one run covers all of them.

  Checks (.cfgs sections): AntflyDistributedTransactionRecovery (safety),
  -live (liveness under recovery/decider fairness), -server (replicated
  server recovery: presume_abort_distributed = false), -vopr (decision record
  without intents, as in the VOPR scenario), -heavy, and one Bad* section per
  Buggy* constant. BadUnfencedMissingAbortAck is today's code, not a
  hypothetical mutant: see MissingAbort below. BadDecideOverDecided pins
  DecisionNeverReverses in the meta lane (BadCleanupDuringRetryWindow pins
  it in the coord lane).

  Correspondence tier: hand-modeled from code; TraceAntflyDistributedTransactionRecovery
  consumes the VOPR "distributed-transaction-lifecycle" export
  (vopr tla --domain transaction), which exercises the coord lane only;
  `make tla-conformance` runs it over generated histories.

  Trace event vocabulary (TxnManager trace writer, shardId = participant):
    InitTransaction(s)                 BEGIN applied on s (driver or delayed)
    CheckPredicates(s)                 no state change (snapshot step)
    WriteIntentOnShard(s)              PREPARE applied on s (vote yes)
    WriteIntentFails(s)                vote no on s (no state change)
    CommitTransaction(s)/AbortTransaction(s)
                                       s becomes terminal: on Coord this is the
                                       durable coord-lane decision; elsewhere it
                                       is phase-two delivery (driver or recovery)
                                       or tombstone; idempotent repeats allowed
    ResolveIntentsOnShard(s, reason)   companion of the previous line
    ResolveDecisionConflict(s)         a conflicting decision attempt was
                                       rejected by the record CAS
    RecoveryResolve(s, auto-abort-stale) LocalAutoAbort(s)
    CleanupTxnRecord(s)                decision/participant record deleted
  The metadata lane has no trace emitter yet; a future exporter would need
  events for advance(.prepare/.commit/.abort/.activate/.resolve/
  .native_locks_released/.handoff) and activateExternalDecision.
*)

EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    Participants,
    Coord,
    Lanes,              \* subset of {"coord", "meta"}
    RetainedModes,      \* subset of BOOLEAN: retained (stable-id) vs ephemeral ids
    CoordinatorWrites,  \* FALSE: decision record holds no intents (VOPR layout)
    FollowerPresumeAbort, \* TRUE: embedded presume_abort_distributed=true
    MaxEpoch,
    MaxRetry,
    \* Mutants. Each removes one guard that exists in the code today.
    BuggyFollowerPresumesAbort,   \* prepared non-coordinator times out to abort
    BuggyAutoAbortExternal,       \* stale-pending abort ignores external owner
    BuggyCleanupDuringRetryWindow,\* coordinator record GC ignores retain_terminal
    BuggyNoApplyEpochFence,       \* decision resolve ignores decision_epoch
    BuggyFailOnPendingProbe,      \* pending after ambiguous commit => "failed"
    BuggyMetaFailOnLostPrepare,   \* lost advance(.prepare) reply => "failed"
    BuggyEarlyLockRelease,        \* native lock release before phase resolved
    BuggyCleanupBeforeAcks,       \* coordinator record GC before all ACKs
    BuggyNoAbortTombstone,        \* ABORT before BEGIN leaves no fence
    BuggyCoordNeverPresumesAbort, \* stale coordinator record is never aborted
    BuggyHandoffSkipsLocks,       \* .handoff retires before lock release
    BuggyUnfencedMissingAbortAck, \* TODAY'S coord-lane behavior (lead): ABORT
                                  \* to a missing record ACKs without a fence
    BuggyDecideOverDecided        \* client decider's CAS ignores DECIDED

ASSUME Coord \in Participants
ASSUME Lanes \subseteq {"coord", "meta"} /\ Lanes # {}
ASSUME RetainedModes \subseteq BOOLEAN /\ RetainedModes # {}
ASSUME MaxEpoch >= 1 /\ MaxRetry >= 0

Followers == Participants \ {Coord}
PrepSet == IF CoordinatorWrites THEN Participants ELSE Followers
CommitReadyState == IF CoordinatorWrites THEN "prepared" ELSE "begun"

RecStates == {"none", "begun", "prepared", "committed", "aborted", "deleted"}
Terminals == {"committed", "aborted"}
Pending(s) == s \in {"begun", "prepared"}
MetaPhases == {"absent", "preparing", "locking", "prepared", "decided",
               "active", "resolved", "retired"}
PcStates == {"idle", "beginC", "beginF", "prepare", "validate", "decide",
             "probe", "phase2", "abortC", "abortF",
             "mbegin", "mvote", "mprepare", "mcommit", "done", "crashed"}
Outcomes == {"none", "committed", "failed", "unknown"}
MsgOps == {"begin", "decide"}
Messages == MsgOps \X Participants \X (0..MaxEpoch)

VARIABLES
    \* configuration chosen at Init
    lane, retained,
    \* participant durable state
    rec,          \* TxnRecord status per participant ("deleted" = GC'd)
    activated,    \* external_commit_started barrier (meta lane)
    lock,         \* SQL lock custody reference per participant (meta lane)
    \* coord-lane decision-record roster
    coordAcked,   \* followers acknowledged on the coordinator record
    \* metadata registry record (meta lane)
    meta, mdec, mact, mres, pAck,
    \* environment
    epoch, net, retryOpen,
    \* driver (API coordinator process or SQL session)
    pc, todo, attempt, outcome, admitted,
    \* observation-only history (never read by an action guard)
    res,          \* first terminal status each participant reached
    everPrepared, \* participants that ever voted yes
    decided,      \* first durable decision of the active lane
    commitAt      \* <<fence, epoch>> when the coord decision first committed

cfgVars == <<lane, retained>>
partVars == <<rec, activated, lock>>
metaVars == <<meta, mdec, mact, mres, pAck>>
envVars == <<epoch, net, retryOpen>>
drvVars == <<pc, todo, attempt, outcome, admitted>>
ghostVars == <<res, everPrepared, decided, commitAt>>
vars == <<cfgVars, partVars, coordAcked, metaVars, envVars, drvVars, ghostVars>>

-----------------------------------------------------------------------------
\* Record update helper: every participant status change goes through here so
\* the observation history stays in sync.

SetRec(p, s, fence) ==
    /\ rec' = [rec EXCEPT ![p] = s]
    /\ res' = IF s \in Terminals /\ res[p] = "none"
              THEN [res EXCEPT ![p] = s] ELSE res
    /\ everPrepared' = IF s = "prepared" THEN everPrepared \cup {p}
                       ELSE everPrepared
    /\ decided' = IF lane = "coord" /\ p = Coord /\ s \in Terminals
                     /\ decided = "none"
                  THEN s ELSE decided
    /\ commitAt' = IF lane = "coord" /\ p = Coord /\ s = "committed"
                      /\ commitAt = <<>>
                   THEN <<fence, epoch>> ELSE commitAt

KeepRec == UNCHANGED <<rec, res, everPrepared, decided, commitAt>>

\* Meta lane: `decided` keeps the first durable decision; mdec is the live
\* record, so DecisionNeverReverses compares the two.
FirstDecision(d) == IF decided = "none" THEN d ELSE decided

\* BEGIN applied on p. Coord lane: creates a record if none (also after GC),
\* idempotent on pending, DecisionConflict on terminal. Meta lane: a terminal
\* tombstone or a GC'd record (expiry floor) rejects BEGIN.
BeginOk(p) ==
    IF lane = "coord" THEN rec[p] \in {"none", "deleted", "begun", "prepared"}
    ELSE rec[p] \in {"none", "begun", "prepared"}

ApplyBegin(p) ==
    /\ IF rec[p] \in {"none", "deleted"}
       THEN SetRec(p, "begun", 0) ELSE KeepRec
    /\ lock' = IF lane = "meta" /\ rec[p] = "none"
               THEN [lock EXCEPT ![p] = "held"] ELSE lock

\* Coord-lane commit resolve on the decision record with a topology fence.
DecideResult(fence) ==
    IF rec[Coord] = "committed" THEN "ok"
    ELSE IF rec[Coord] = CommitReadyState
         THEN IF ~BuggyNoApplyEpochFence /\ fence # 0 /\ fence # epoch
              THEN "notProposed" ELSE "commit"
    ELSE IF rec[Coord] = "aborted" THEN "conflict"
    ELSE "notFound"

\* Coord-lane ABORT delivered to a participant with no record. Today the
\* TxnNotFound branch of resolveTransactionIntentsPreparedScopedWithLegacy
\* (storage/db/mutation_commit.zig) is a no-op that lets recovery ACK the
\* participant without fencing a later BEGIN (BuggyUnfencedMissingAbortAck =
\* TRUE). The positive model assumes an aborted tombstone, as the meta lane
\* writes in fenceMissingExternalAbort. See the report lead.
MissingAbort(p) ==
    IF BuggyUnfencedMissingAbortAck THEN KeepRec ELSE SetRec(p, "aborted", 0)

ApplyDecide(fence) ==
    IF DecideResult(fence) = "commit"
    THEN SetRec(Coord, "committed", fence) ELSE KeepRec

-----------------------------------------------------------------------------
Init ==
    /\ lane \in Lanes
    /\ retained \in (IF lane = "coord" THEN RetainedModes ELSE {FALSE})
    /\ rec = [p \in Participants |-> "none"]
    /\ activated = {}
    /\ lock = [p \in Participants |-> "none"]
    /\ coordAcked = {}
    /\ meta = "absent" /\ mdec = "none" /\ mact = {} /\ mres = {} /\ pAck = {}
    /\ epoch = 1 /\ net = {} /\ retryOpen = TRUE
    /\ pc = "idle" /\ todo = {} /\ attempt = 0 /\ outcome = "none"
    /\ admitted = 0
    /\ res = [p \in Participants |-> "none"]
    /\ everPrepared = {}
    /\ decided = "none"
    /\ commitAt = <<>>

Fresh == ~retained \/ attempt = 0

-----------------------------------------------------------------------------
\* Coord lane driver: executeMultiTableCommitOnce.

GoAbort ==
    /\ pc' = "abortC"
    /\ todo' = {}

CStart ==
    /\ lane = "coord" /\ pc = "idle"
    /\ pc' = "beginC" /\ admitted' = epoch
    /\ UNCHANGED <<cfgVars, partVars, coordAcked, metaVars, envVars, todo,
                  attempt, outcome, ghostVars>>

\* BEGIN on the coordinator participant.
CBeginC ==
    /\ lane = "coord" /\ pc = "beginC"
    /\ \/ \* reply received
          /\ BeginOk(Coord)
          /\ ApplyBegin(Coord)
          /\ pc' = "beginF" /\ todo' = Followers
          /\ UNCHANGED <<net, outcome>>
       \/ \* DecisionConflict on a terminal record: probe the decision.
          /\ rec[Coord] \in Terminals
          /\ KeepRec /\ UNCHANGED <<lock, net>>
          /\ IF rec[Coord] = "committed"
             THEN pc' = "phase2" /\ todo' = Followers /\ UNCHANGED outcome
             ELSE pc' = "done" /\ outcome' = "failed" /\ UNCHANGED todo
       \/ \* ambiguous: applied with reply lost, delayed, or not applied
          /\ \/ BeginOk(Coord) /\ ApplyBegin(Coord) /\ UNCHANGED net
             \/ KeepRec /\ UNCHANGED lock
                /\ net' = net \cup {<<"begin", Coord, 0>>}
             \/ KeepRec /\ UNCHANGED <<lock, net>>
          /\ IF retained
             THEN pc' = "done" /\ outcome' = "unknown" /\ UNCHANGED todo
             ELSE GoAbort /\ UNCHANGED outcome
    /\ UNCHANGED <<cfgVars, activated, coordAcked, metaVars, epoch, retryOpen,
                  attempt, admitted>>

CBeginF(p) ==
    /\ lane = "coord" /\ pc = "beginF" /\ p \in todo
    /\ \/ /\ BeginOk(p)
          /\ ApplyBegin(p)
          /\ pc' = IF todo \ {p} = {} THEN "prepare" ELSE pc
          /\ todo' = IF todo \ {p} = {} THEN PrepSet ELSE todo \ {p}
          /\ UNCHANGED <<net, outcome>>
       \/ /\ ~BeginOk(p)
          /\ KeepRec /\ UNCHANGED <<lock, net, outcome>>
          /\ GoAbort
       \/ /\ \/ BeginOk(p) /\ ApplyBegin(p) /\ UNCHANGED net
             \/ KeepRec /\ UNCHANGED lock /\ net' = net \cup {<<"begin", p, 0>>}
             \/ KeepRec /\ UNCHANGED <<lock, net>>
          /\ IF retained
             THEN pc' = "done" /\ outcome' = "unknown" /\ UNCHANGED todo
             ELSE GoAbort /\ UNCHANGED outcome
    /\ UNCHANGED <<cfgVars, activated, coordAcked, metaVars, epoch, retryOpen,
                  attempt, admitted>>

\* PREPARE (vote). A participant may vote no (OCC conflict, modeled in
\* AntflyTransaction); every failure, including an unknown Raft outcome,
\* takes the abort path, which reports failure only after a durable abort.
CPrepare(p) ==
    /\ lane = "coord" /\ pc = "prepare" /\ p \in todo
    /\ \/ /\ Pending(rec[p])
          /\ IF rec[p] = "begun" THEN SetRec(p, "prepared", 0) ELSE KeepRec
          /\ todo' = todo \ {p}
          /\ pc' = IF todo \ {p} = {} THEN "validate" ELSE pc
       \/ /\ \/ Pending(rec[p]) /\ rec[p] = "begun"
                /\ SetRec(p, "prepared", 0)          \* applied, reply lost
             \/ KeepRec                              \* no vote / not applied
          /\ GoAbort
    /\ UNCHANGED <<cfgVars, activated, lock, coordAcked, metaVars, envVars,
                  attempt, outcome, admitted>>

CValidate ==
    /\ lane = "coord" /\ pc = "validate"
    /\ IF epoch = admitted
       THEN pc' = "decide" /\ UNCHANGED todo
       ELSE GoAbort
    /\ UNCHANGED <<cfgVars, partVars, coordAcked, metaVars, envVars, attempt,
                  outcome, admitted, ghostVars>>

\* The irreversible commit decision on the coordinator record.
CDecide ==
    /\ lane = "coord" /\ pc = "decide"
    /\ LET r == DecideResult(admitted) IN
       \/ /\ ApplyDecide(admitted) /\ UNCHANGED <<net, outcome>>
          /\ CASE r \in {"commit", "ok"} ->
                    pc' = "phase2" /\ todo' = Followers
               [] r = "notProposed" ->
                    IF Fresh THEN GoAbort
                    ELSE pc' = "probe" /\ UNCHANGED todo
               [] OTHER -> GoAbort
       \/ /\ \/ ApplyDecide(admitted) /\ UNCHANGED net
             \/ KeepRec /\ net' = net \cup {<<"decide", Coord, admitted>>}
             \/ KeepRec /\ UNCHANGED net
          /\ pc' = "probe" /\ UNCHANGED <<todo, outcome>>
    /\ UNCHANGED <<cfgVars, activated, lock, coordAcked, metaVars, epoch,
                  retryOpen, attempt, admitted>>

\* resolveCoordinatorDecisionAfterFailure: read the decision record.
CProbe ==
    /\ lane = "coord" /\ pc = "probe"
    /\ \/ /\ rec[Coord] = "committed"
          /\ pc' = "phase2" /\ todo' = Followers /\ UNCHANGED outcome
       \/ /\ rec[Coord] = "aborted"
          /\ GoAbort /\ UNCHANGED outcome
       \/ /\ rec[Coord] \notin Terminals
          /\ pc' = "done" /\ UNCHANGED todo
          /\ outcome' = IF BuggyFailOnPendingProbe THEN "failed" ELSE "unknown"
       \/ \* status probe itself failed
          /\ pc' = "done" /\ outcome' = "unknown" /\ UNCHANGED todo
    /\ UNCHANGED <<cfgVars, partVars, coordAcked, metaVars, envVars, attempt,
                  admitted, ghostVars>>

\* Follower phase two after a durable commit; failures leave recovery debt.
CPhase2(p) ==
    /\ lane = "coord" /\ pc = "phase2" /\ p \in todo
    /\ \/ /\ rec[p] \in {"prepared", "committed"}
          /\ IF rec[p] = "prepared" THEN SetRec(p, "committed", 0) ELSE KeepRec
          /\ coordAcked' = coordAcked \cup {p}
       \/ /\ rec[p] = "prepared" /\ SetRec(p, "committed", 0)
          /\ UNCHANGED coordAcked                   \* ack lost
       \/ KeepRec /\ UNCHANGED coordAcked           \* delivery failed
    /\ todo' = todo \ {p}
    /\ UNCHANGED <<cfgVars, activated, lock, metaVars, envVars, pc, attempt,
                  outcome, admitted>>

CFinish ==
    /\ lane = "coord" /\ pc = "phase2" /\ todo = {}
    /\ pc' = "done" /\ outcome' = "committed"
    /\ UNCHANGED <<cfgVars, partVars, coordAcked, metaVars, envVars, todo,
                  attempt, admitted, ghostVars>>

\* abortParticipantsWithOptions: durable coordinator abort first.
CAbortC ==
    /\ lane = "coord" /\ pc = "abortC"
    /\ \/ /\ Pending(rec[Coord]) /\ SetRec(Coord, "aborted", 0)
       \/ KeepRec
    /\ IF rec'[Coord] = "aborted"
       THEN pc' = "abortF" /\ todo' = Followers /\ UNCHANGED outcome
       ELSE pc' = "done" /\ outcome' = "unknown" /\ UNCHANGED todo
    /\ UNCHANGED <<cfgVars, activated, lock, coordAcked, metaVars, envVars,
                  attempt, admitted>>

CAbortF(p) ==
    /\ lane = "coord" /\ pc = "abortF" /\ p \in todo
    /\ \/ /\ rec[p] \in {"none", "begun", "prepared", "aborted"}
          /\ IF Pending(rec[p]) THEN SetRec(p, "aborted", 0)
             ELSE IF rec[p] = "none" THEN MissingAbort(p) ELSE KeepRec
          /\ coordAcked' = coordAcked \cup {p}
       \/ KeepRec /\ UNCHANGED coordAcked
    /\ todo' = todo \ {p}
    /\ UNCHANGED <<cfgVars, activated, lock, metaVars, envVars, pc, attempt,
                  outcome, admitted>>

CAbortDone ==
    /\ lane = "coord" /\ pc = "abortF" /\ todo = {}
    /\ pc' = "done" /\ outcome' = "failed"
    /\ UNCHANGED <<cfgVars, partVars, coordAcked, metaVars, envVars, todo,
                  attempt, admitted, ghostVars>>

\* A retained (stable-id) client retries after an unknown outcome.
CRetry ==
    /\ lane = "coord" /\ retained /\ retryOpen
    /\ attempt < MaxRetry
    /\ pc \in {"done", "crashed"} /\ outcome = "unknown"
    /\ pc' = "beginC" /\ attempt' = attempt + 1 /\ outcome' = "none"
    /\ admitted' = epoch /\ todo' = {}
    /\ UNCHANGED <<cfgVars, partVars, coordAcked, metaVars, envVars, ghostVars>>

-----------------------------------------------------------------------------
\* Meta lane driver: ExternalPreparation.prepare then COMMIT.

MStart ==
    /\ lane = "meta" /\ pc = "idle" /\ meta = "absent"
    /\ meta' = "preparing" /\ pc' = "mbegin" /\ todo' = Participants
    /\ UNCHANGED <<cfgVars, partVars, coordAcked, mdec, mact, mres, pAck,
                  envVars, attempt, outcome, admitted, ghostVars>>

MBegin(p) ==
    /\ lane = "meta" /\ pc = "mbegin" /\ p \in todo
    /\ \/ /\ BeginOk(p) /\ ApplyBegin(p)
          /\ todo' = IF todo \ {p} = {} THEN Participants ELSE todo \ {p}
          /\ pc' = IF todo \ {p} = {} THEN "mvote" ELSE pc
          /\ UNCHANGED <<net, outcome>>
       \/ \* rejected by the abort tombstone / expiry floor
          /\ ~BeginOk(p) /\ KeepRec /\ UNCHANGED <<lock, net, todo>>
          /\ pc' = "done"
          /\ outcome' = IF mdec = "aborted" THEN "failed" ELSE "unknown"
       \/ /\ \/ BeginOk(p) /\ ApplyBegin(p) /\ UNCHANGED net
             \/ KeepRec /\ UNCHANGED lock /\ net' = net \cup {<<"begin", p, 0>>}
             \/ KeepRec /\ UNCHANGED <<lock, net>>
          /\ pc' = "done" /\ outcome' = "unknown" /\ UNCHANGED todo
    /\ UNCHANGED <<cfgVars, activated, coordAcked, metaVars, epoch, retryOpen,
                  attempt, admitted>>

MVote(p) ==
    /\ lane = "meta" /\ pc = "mvote" /\ p \in todo
    /\ \/ /\ Pending(rec[p])
          /\ IF rec[p] = "begun" THEN SetRec(p, "prepared", 0) ELSE KeepRec
          /\ todo' = todo \ {p}
          /\ pc' = IF todo \ {p} = {} THEN "mprepare" ELSE pc
          /\ UNCHANGED <<metaVars, outcome>>
       \/ \* definite no vote: advance(.abort) before reporting failure
          /\ meta = "preparing"
          /\ meta' = "decided" /\ mdec' = "aborted"
          /\ decided' = FirstDecision("aborted")
          /\ UNCHANGED <<res, everPrepared, rec, commitAt>>
          /\ pc' = "done" /\ outcome' = "failed" /\ UNCHANGED todo
          /\ UNCHANGED <<mact, mres, pAck>>
       \/ \* vote reply lost, or participant already resolved by abort
          /\ \/ rec[p] = "begun" /\ SetRec(p, "prepared", 0)
             \/ KeepRec
          /\ pc' = "done" /\ UNCHANGED <<todo, metaVars>>
          /\ outcome' = IF mdec = "aborted" THEN "failed" ELSE "unknown"
    /\ UNCHANGED <<cfgVars, activated, lock, coordAcked, envVars, attempt,
                  admitted>>

\* advance(.prepare): CAS on the PREPARING revision. Every modeled meta-lane
\* participant holds SQL locks, so PREPARING -> LOCKING; MLockHandoff then
\* completes the custody transfer (LOCKING -> PREPARED).
MPrepare ==
    /\ lane = "meta" /\ pc = "mprepare"
    /\ \/ /\ meta = "preparing"
          /\ meta' = "locking"
          /\ pc' = "mcommit" /\ UNCHANGED outcome
       \/ /\ meta # "preparing"
          /\ UNCHANGED meta
          /\ pc' = "done"
          /\ outcome' = IF mdec = "aborted" THEN "failed" ELSE "unknown"
       \/ /\ \/ meta = "preparing" /\ meta' = "locking"
             \/ UNCHANGED meta
          /\ pc' = "done"
          /\ outcome' = IF BuggyMetaFailOnLostPrepare THEN "failed"
                        ELSE "unknown"
    /\ UNCHANGED <<cfgVars, partVars, coordAcked, mdec, mact, mres, pAck,
                  envVars, todo, attempt, admitted, ghostVars>>

\* The session's own COMMIT (session_commit / COMMIT PREPARED).
MCommit ==
    /\ lane = "meta" /\ pc = "mcommit" /\ meta \notin {"preparing", "locking"}
    /\ \/ /\ meta = "prepared"
          /\ \/ /\ meta' = "decided" /\ mdec' = "committed"
                /\ decided' = FirstDecision("committed")
                /\ outcome' = "committed"
             \/ /\ meta' = "decided" /\ mdec' = "committed"
                /\ decided' = FirstDecision("committed")
                /\ outcome' = "unknown"                 \* reply lost
             \/ /\ UNCHANGED <<meta, mdec, decided>>
                /\ outcome' = "unknown"                 \* not applied
       \/ /\ meta # "prepared"                          \* another decider won
          /\ UNCHANGED <<meta, mdec, decided>>
          /\ outcome' = IF mdec = "committed" THEN "committed" ELSE "failed"
    /\ pc' = "done"
    /\ UNCHANGED <<cfgVars, partVars, coordAcked, mact, mres, pAck, envVars,
                  todo, attempt, admitted, res, everPrepared, commitAt>>

CrashDriver ==
    /\ pc \notin {"idle", "done", "crashed"}
    /\ pc' = "crashed" /\ todo' = {}
    /\ outcome' = IF outcome = "none" THEN "unknown" ELSE outcome
    /\ UNCHANGED <<cfgVars, partVars, coordAcked, metaVars, envVars, attempt,
                  admitted, ghostVars>>

-----------------------------------------------------------------------------
\* Recovery and environment (any node, any time: timers may be stale).

\* recoverTransactionSummaries... stale pending rules.
LocalAutoAbort(p) ==
    /\ Pending(rec[p])
    /\ IF lane = "coord"
       THEN \/ p = Coord /\ ~BuggyCoordNeverPresumesAbort
            \/ p # Coord /\ rec[p] = "begun" /\ FollowerPresumeAbort
            \/ p # Coord /\ rec[p] = "prepared" /\ BuggyFollowerPresumesAbort
       ELSE \* external owner: never timed out; the mutant also bypasses the
            \* owner check in resolve, but activation still rejects abort.
            BuggyAutoAbortExternal /\ p = Coord /\ p \notin activated
    /\ SetRec(p, "aborted", 0)
    /\ UNCHANGED <<cfgVars, activated, lock, coordAcked, metaVars, envVars,
                  drvVars>>

\* runRecoveryPageWithConfig: push the coordinator decision to followers.
RecoverPush(p) ==
    /\ lane = "coord" /\ rec[Coord] \in Terminals
    /\ p \in Followers \ coordAcked
    /\ LET d == rec[Coord] IN
       \/ /\ Pending(rec[p]) /\ SetRec(p, d, 0)
       \/ /\ rec[p] = d /\ KeepRec
       \/ /\ rec[p] = "none" /\ d = "aborted" /\ MissingAbort(p)
    /\ coordAcked' = coordAcked \cup {p}
    /\ UNCHANGED <<cfgVars, activated, lock, metaVars, envVars, drvVars>>

\* cleanup_transaction_fn / deleteTransactionMetadataKnownRecord.
CleanupDecision ==
    /\ lane = "coord" /\ rec[Coord] \in Terminals
    /\ coordAcked = Followers \/ BuggyCleanupBeforeAcks
    /\ ~retryOpen \/ BuggyCleanupDuringRetryWindow
    /\ SetRec(Coord, "deleted", 0)
    /\ UNCHANGED <<cfgVars, activated, lock, coordAcked, metaVars, envVars,
                  drvVars>>

DeliverLate(m) ==
    /\ m \in net
    /\ net' = net \ {m}
    /\ IF m[1] = "begin"
       THEN IF BeginOk(m[2]) THEN ApplyBegin(m[2]) ELSE KeepRec /\ UNCHANGED lock
       ELSE ApplyDecide(m[3]) /\ UNCHANGED lock
    /\ UNCHANGED <<cfgVars, activated, coordAcked, metaVars, epoch, retryOpen,
                  drvVars>>

DropLate(m) ==
    /\ m \in net
    /\ net' = net \ {m}
    /\ UNCHANGED <<cfgVars, partVars, coordAcked, metaVars, epoch, retryOpen,
                  drvVars, ghostVars>>

\* Retained terminal window elapses; delayed proposals have long drained.
CloseRetryWindow ==
    /\ retryOpen /\ net = {} /\ pc \in {"done", "crashed"}
    /\ retryOpen' = FALSE
    /\ UNCHANGED <<cfgVars, partVars, coordAcked, metaVars, epoch, net,
                  drvVars, ghostVars>>

AdvanceTopology ==
    /\ lane = "coord" /\ epoch < MaxEpoch
    /\ epoch' = epoch + 1
    /\ UNCHANGED <<cfgVars, partVars, coordAcked, metaVars, net, retryOpen,
                  drvVars, ghostVars>>

\* --- metadata registry (recoverExternalTransaction / client deciders) ---

\* recoveryDecision: only an expired PREPARING admission aborts by time.
MExpireAbort ==
    /\ lane = "meta" /\ meta = "preparing"
    /\ meta' = "decided" /\ mdec' = "aborted"
    /\ decided' = FirstDecision("aborted")
    /\ UNCHANGED <<cfgVars, partVars, coordAcked, mact, mres, pAck, envVars,
                  drvVars, res, everPrepared, commitAt>>

\* Lock custody transfer completes: LOCKING -> PREPARED.
MLockHandoff ==
    /\ lane = "meta" /\ meta = "locking"
    /\ meta' = "prepared"
    /\ UNCHANGED <<cfgVars, partVars, coordAcked, mdec, mact, mres, pAck,
                  envVars, drvVars, ghostVars>>

\* COMMIT PREPARED / ROLLBACK PREPARED from any session (or autoCommit
\* recovery). ROLLBACK is also legal while LOCKING. BuggyDecideOverDecided:
\* the advance CAS also accepts a record that is already DECIDED.
ClientDecide(d) ==
    /\ lane = "meta"
    /\ \/ meta = "prepared"
       \/ meta = "locking" /\ d = "aborted"
       \/ BuggyDecideOverDecided /\ meta = "decided"
    /\ meta' = "decided" /\ mdec' = d /\ decided' = FirstDecision(d)
    /\ UNCHANGED <<cfgVars, partVars, coordAcked, mact, mres, pAck, envVars,
                  drvVars, res, everPrepared, commitAt>>

\* .activate: install external_commit_started on a prepared participant.
MActivate(p) ==
    /\ lane = "meta" /\ meta = "decided" /\ mdec = "committed"
    /\ p \notin mact
    /\ rec[p] = "prepared"
    /\ activated' = activated \cup {p}
    /\ mact' = mact \cup {p}
    /\ meta' = IF mact' = Participants THEN "active" ELSE meta
    /\ UNCHANGED <<cfgVars, rec, lock, coordAcked, mdec, mres, pAck, envVars,
                  drvVars, ghostVars>>

\* .resolve: deliver the metadata decision with the exact owner.
MResolve(p) ==
    /\ lane = "meta" /\ p \notin mres
    /\ \/ mdec = "aborted" /\ meta = "decided"
       \/ mdec = "committed" /\ meta = "active"
    /\ \/ /\ Pending(rec[p])
          /\ mdec = "committed" => p \in activated
          /\ mdec = "aborted" => p \notin activated
          /\ SetRec(p, mdec, 0)
       \/ /\ rec[p] = mdec /\ KeepRec
       \/ /\ rec[p] = "none" /\ mdec = "aborted"
          /\ IF BuggyNoAbortTombstone THEN KeepRec
             ELSE SetRec(p, "aborted", 0)            \* fenceMissingExternalAbort
    /\ mres' = mres \cup {p}
    /\ meta' = IF mres' = Participants THEN "resolved" ELSE meta
    /\ UNCHANGED <<cfgVars, activated, lock, coordAcked, mdec, mact, pAck,
                  envVars, drvVars>>

\* .native_locks_released after requireResolvedExternalLockControl.
MLockRelease(p) ==
    /\ lane = "meta" /\ lock[p] = "held"
    /\ IF BuggyEarlyLockRelease
       THEN meta \in {"decided", "active", "resolved"}
       ELSE meta = "resolved" /\ rec[p] \in Terminals
    /\ lock' = [lock EXCEPT ![p] = "retired"]
    /\ UNCHANGED <<cfgVars, rec, activated, coordAcked, metaVars, envVars,
                  drvVars, ghostVars>>

\* Participant ACKs then .handoff (RESOLVED -> RETIRED).
MHandoff ==
    /\ lane = "meta" /\ meta = "resolved"
    /\ BuggyHandoffSkipsLocks \/ \A p \in Participants : lock[p] # "held"
    /\ pAck' = Participants /\ meta' = "retired"
    /\ UNCHANGED <<cfgVars, partVars, coordAcked, mdec, mact, mres, envVars,
                  drvVars, ghostVars>>

\* Participant record GC: ACKed, lock custody retired, owner expired.
MCleanup(p) ==
    /\ lane = "meta" /\ rec[p] \in Terminals /\ p \in pAck
    /\ lock[p] # "held"
    /\ SetRec(p, "deleted", 0)
    /\ UNCHANGED <<cfgVars, activated, lock, coordAcked, metaVars, envVars,
                  drvVars>>

-----------------------------------------------------------------------------
DriverNext ==
    \/ CStart \/ CBeginC \/ CValidate \/ CDecide \/ CProbe \/ CFinish
    \/ CAbortC \/ CAbortDone \/ CRetry
    \/ MStart \/ MPrepare \/ MCommit
    \/ CrashDriver
    \/ \E p \in Participants :
        CBeginF(p) \/ CPrepare(p) \/ CPhase2(p) \/ CAbortF(p)
        \/ MBegin(p) \/ MVote(p)

EnvNext ==
    \/ CleanupDecision \/ CloseRetryWindow \/ AdvanceTopology
    \/ MExpireAbort \/ MLockHandoff \/ MHandoff
    \/ \E d \in Terminals : ClientDecide(d)
    \/ \E m \in net : DeliverLate(m) \/ DropLate(m)
    \/ \E p \in Participants :
        LocalAutoAbort(p) \/ RecoverPush(p) \/ MActivate(p) \/ MResolve(p)
        \/ MLockRelease(p) \/ MCleanup(p)

Next == DriverNext \/ EnvNext

Spec == Init /\ [][Next]_vars

\* Recovery, the metadata worker and some decider eventually run; delayed
\* messages eventually apply or drop. The driver itself has no fairness.
Fairness ==
    /\ WF_vars(CleanupDecision) /\ WF_vars(CloseRetryWindow)
    /\ WF_vars(MExpireAbort) /\ WF_vars(MLockHandoff) /\ WF_vars(MHandoff)
    /\ WF_vars(\E d \in Terminals : ClientDecide(d))
    /\ \A m \in Messages : WF_vars(DropLate(m))
    /\ \A p \in Participants :
        /\ WF_vars(LocalAutoAbort(p)) /\ WF_vars(RecoverPush(p))
        /\ WF_vars(MActivate(p)) /\ WF_vars(MResolve(p))
        /\ WF_vars(MLockRelease(p)) /\ WF_vars(MCleanup(p))

LiveSpec == Spec /\ Fairness

-----------------------------------------------------------------------------
TypeOK ==
    /\ lane \in {"coord", "meta"} /\ retained \in BOOLEAN
    /\ rec \in [Participants -> RecStates]
    /\ activated \subseteq Participants
    /\ lock \in [Participants -> {"none", "held", "retired"}]
    /\ coordAcked \subseteq Followers
    /\ meta \in MetaPhases /\ mdec \in {"none"} \cup Terminals
    /\ mact \subseteq Participants /\ mres \subseteq Participants
    /\ pAck \subseteq Participants
    /\ epoch \in 1..MaxEpoch /\ net \subseteq Messages
    /\ retryOpen \in BOOLEAN
    /\ pc \in PcStates /\ todo \subseteq Participants
    /\ attempt \in 0..MaxRetry /\ outcome \in Outcomes
    /\ admitted \in 0..MaxEpoch
    /\ res \in [Participants -> {"none"} \cup Terminals]
    /\ everPrepared \subseteq Participants
    /\ decided \in {"none"} \cup Terminals
    /\ commitAt \in {<<>>} \cup ((0..MaxEpoch) \X (1..MaxEpoch))

\* No participant commits while another aborts.
Agreement ==
    ~(\E p, q \in Participants : res[p] = "committed" /\ res[q] = "aborted")

\* A participant that voted yes is aborted only by an abort decision of the
\* lane that owns the decision: local recovery may not presume abort against
\* a coordinator commit or a metadata commit.
PreparedAbortJustified ==
    \A p \in everPrepared : res[p] = "aborted" => decided = "aborted"

\* The live decision record agrees with the first durable decision.
DecisionNeverReverses ==
    /\ lane = "coord" /\ rec[Coord] \in Terminals => rec[Coord] = decided
    /\ lane = "meta" /\ mdec # "none" => mdec = decided

\* The commit decision applied while its admitted topology was current.
CommitUnderAdmittedTopology ==
    commitAt # <<>> => commitAt[1] = commitAt[2]

\* A definite failure is never reported while a commit decision exists.
NoFalseFailure ==
    outcome = "failed" => decided # "committed"

\* SQL lock custody is retired only after the decision reached the
\* participant and the metadata record is resolved.
LocksReleasedAfterResolution ==
    \A p \in Participants :
        lock[p] = "retired" =>
            /\ rec[p] \in Terminals \cup {"deleted"}
            /\ meta \in {"resolved", "retired"}

\* The decision record survives while any participant still holds a vote.
DecisionOutlivesPrepared ==
    /\ lane = "coord" /\ rec[Coord] = "deleted" =>
        \A p \in Participants : rec[p] # "prepared"
    /\ lane = "meta" /\ meta = "retired" =>
        \A p \in Participants : ~Pending(rec[p])

Safety ==
    /\ TypeOK /\ Agreement /\ PreparedAbortJustified /\ DecisionNeverReverses
    /\ CommitUnderAdmittedTopology /\ NoFalseFailure
    /\ LocksReleasedAfterResolution /\ DecisionOutlivesPrepared

\* Liveness.
PreparedEventuallyResolves ==
    \A p \in Participants :
        rec[p] = "prepared" ~> rec[p] \in Terminals \cup {"deleted"}

LocksEventuallyRetired ==
    \A p \in Participants : lock[p] = "held" ~> lock[p] = "retired"

\* Exploration aid (not an invariant): both lanes reach a full commit.
CommitReachable == decided = "committed" /\ outcome = "committed"

=============================================================================
