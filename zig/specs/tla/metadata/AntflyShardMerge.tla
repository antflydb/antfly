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

---------------------------- MODULE AntflyShardMerge ----------------------------
(*
Shard merge (donor range -> receiver range) across the metadata controller,
the donor data-Raft group, and the receiver data-Raft group. One module covers
both protocols that drive a MergeTransitionRecord, selected by `Mode`:

  "ordinary"  controller-driven merge (TransitionController.planMerge) with
              copy attempts, donor finalize fence, receiver checkpoints,
              rollback, and fresh retry under a new transition id.
  "online"    opt-in online merge (record.online != null): admit/retain,
              snapshot, tail, freeze + final fence, final tail, cutover,
              release, and the cancel_receiver/cancel_release path.
  "race"      both: the controller may dispatch ordinary effects while the
              metadata admits the same record online (mode selection race);
              online_topology_arbitration must keep the two exclusive.

Code anchors (no line numbers; names are stable):
  - pkg/antfly/src/metadata/transition_controller.zig: mergeTag,
    mergeDecisionForTag, planMerge (returns none when record.online != null).
  - pkg/antfly/src/metadata/transition_driver.zig: stepMerge
    (error.OnlineMergeUnavailable for online records).
  - pkg/antfly/src/metadata/reconciler.zig: mergeTransitionCanRollback (rollback
    intent is sticky and allowed until record.phase is finalized/rolled_back).
  - pkg/antfly/src/data/runtime.zig (DataServer): localAcceptMergeReceiver,
    localCatchUpMergeReceiver, localFinalizeMerge, localRollbackMerge,
    replicateMergeCopyUnderLease (receipt reuse, begin_copy, rollback deletes,
    snapshot pages, bootstrap_complete), nextMergeCopyAttempt (donor term +
    node-local sequence), qualifyReplicatedMergeCutover, enqueueMergeCutover,
    deriveReplicatedMergeObservation, replicatedMergeAcceptIsObsolete,
    onlineMergeRevokeBatch (legacy tuple rollback vs. topology abort).
  - pkg/antfly/src/api/table_writes.zig: beginGroupTransitionActivity /
    RoutedWriteAdmission (node-local write admission gate shared with
    structural transitions), GroupTransitionActivity.handoffMergeFinalize.
  - pkg/antfly/src/data/storage/range_transition.zig: deriveMergeStatus.
  - pkg/antfly/src/data/storage/shard_state_store.zig: merge_source_transition
    apply (prepare/finalize/rollback, ConflictingMergeTransition), put/delete
    apply returning error.MergeSourceFenced once the donor is finalized,
    merge_copy_fence / merge_page_fence (copyAllowed), topology_guard.
  - pkg/antfly/src/data/storage/raft_apply_store.zig: which entries carry an
    `.ordinary` topology_guard (split/merge controls, merge checkpoints/pages)
    vs. a `.source` guard (online_source commands) vs. `.revoke`.
  - pkg/antfly/src/data/storage/online_topology_arbitration.zig: decide
    (busy/scope_changed), Reservation.released.
  - pkg/antfly-embedded/src/storage/db/merge_contract.zig: Phase, State,
    copyAllowed, planCheckpointApply (accept/begin_copy/bootstrap_complete/
    finalize/qualify_cutover/rollback, retired_transition_ids).
  - pkg/antfly/src/metadata/online_merge.zig: Phase, updateAllowed, decide
    (ordinary_conflict -> cancel_receiver; cancel only before cutover).
  - pkg/antfly/src/metadata/online_merge_driver.zig: observe/execute/cas
    (freeze_and_drain, cancel_source_admission, cutover publish CAS).
  - pkg/antfly/src/metadata/storage/raft_apply_store.zig:
    applyOnlineMergeAdmissionTxn (online only from phase prepare, no rollback).
  - pkg/antfly-embedded/src/storage/db/online_source.zig: final_fence
    (expected_sequence == retained latest), release; mutation_commit.zig
    requireWriteUnfenced (donor writes rejected while a topology fence exists).

What this checks:
  - NoAckedWriteLost: once the donor range routes to the receiver, the
    receiver's copy equals the donor's last acknowledged value (covers lost
    writes and stale/duplicate copy or tail application).
  - NoDoubleServe: routing to the receiver implies the donor is write-fenced
    (finalized merge source or installed topology fence).
  - RolledBackLeavesDonorAuthoritative: a rolled-back/cancelled merge leaves
    routing on the donor, the donor writable, and no donor data at the receiver.
  - AcceptingOnlyCurrentTransition: a receiver can only be accepting for the
    live transition id (stale accepts of a rolled-back id stay inert, so a
    fresh retry is safe).
  - ArbitrationExclusive: an online reservation and an ordinary donor merge
    transition are never both active on the donor group.
  - TerminalReleasesReservation: a completed/cancelled online merge never
    leaves an active reservation (late ambiguous admits are fenced).
  - Liveness (FairSpec): EventuallyTerminal (a started merge eventually
    finalizes or rolls back, unless the model's attempt bound is exhausted),
    RouteFollowsFinalize, FenceResolves (a write-fenced donor is eventually
    either replaced by the receiver or unfenced).

Environment constants (not mutants; they select which environment behaviors
the model admits, see the report for why they exist):
  - PriorTermEntriesMayLand: a donor write proposed by a previous donor leader
    may still commit and apply after a new leader starts a merge copy.
  - LateRollback: a rollback request may arrive while a finalize_merge action
    is in flight or after its donor finalize applied (before the receiver
    finalize).
  - EarlyRollback: a rollback request may arrive before the receiver has any
    merge state for this transition.

Deliberate omissions:
  - Byte ranges, keys, pages: the donor range is one key; "value" is the last
    applied write id. Paging is one page; artifacts and relational integrity
    handoff (coordinated constraints) are not modeled.
  - Online publish/prepare_certificate, acknowledge/reclaim of retained
    frames, artifact catalogs, and drain of prepared transactions are folded
    into neighbouring steps. Topology fence install is modeled as apply-time
    write rejection (requireWriteUnfenced).
  - The receiver group's own topology (a receiver that is also splitting) and
    metadata table-manager folding details beyond "publish route".
  - Raft internals of either group; donor-bound controls apply synchronously,
    receiver-bound proposals apply synchronously unless the proposer dies,
    in which case its one in-flight proposal may commit later (msgs).

State bounds: NWrites client writes, MaxTerm donor leader terms, MaxAttempt
copy attempts, MaxTid transition ids (ordinary fresh retry), MaxCrash
coordinator crashes/aborts.

Check ids (scripts/tla-check.sh run <id>): AntflyShardMerge (ordinary),
AntflyShardMerge-online, AntflyShardMerge-race, AntflyShardMerge-liveness,
AntflyShardMerge-liveness-online (fast); AntflyShardMerge-heavy-liveness and
-heavy-liveness-race (heavy); one AntflyShardMergeBad<X> mutant per Buggy*
constant; and three AntflyShardMergeBadLead* sections that flip an
environment constant (not a Buggy* mutant) and fail on today's protocol as
read: BadLeadPriorTermWriteAfterCopy (NoAckedWriteLost),
BadLeadRollbackRacesFinalize (RolledBackLeavesDonorAuthoritative: the
rollback no-ops on the finalized donor, cleans up the receiver, and leaves
the donor fenced under a rolled-back record), and
BadLeadRollbackBeforeReceiverAccept (EventuallyTerminal). The positive ordinary sections exclude those
environments; see the report that accompanies this model.

Correspondence tier: hand-modeled from the Zig sources above. Unit tests that
pin individual guards: merge_contract.zig "merge cutover qualification binds
to the finalized copy attempt", "rolled back merge receiver admits only a
fresh accept transition"; transition_controller.zig "transition controller
treats observed finalization as authoritative over late rollback";
raft_apply_store.zig "metadata raft apply store online admission rejects
ordinary progress cancellation and contract races". Simulation overlap:
distributed-data and data-server-transition VOPR scenarios (merge under
leader restarts, rollback/fresh retry).

Trace event vocabulary (for a future simulator export; field names are the
model's variables):
  merge.dispatch      {term, act}              -> Dispatch(t)
  merge.source        {kind=prepare|finalize|rollback, tid, term, outcome}
                                               -> AccSrc / FinSrc / RbSrc
  merge.receiver_checkpoint {kind, tid, att, aterm, w, outcome}
                                               -> AccRcv/Cp*/FinRcv/Qualify/Rb*/ApplyMsg
  merge.copy_gate     {term, att, w, reuse}    -> Gate(t)
  write.admit/apply   {w, term, outcome}       -> IssueWrite / ApplyWrite
  raft.leader_change  {group=donor, term}      -> LeaderChange
  merge.action_abort  {term, pc, left_inflight}-> CrashCo(t)
  merge.metadata_cas  {phase, rollback}        -> MetaObserve / RequestRollback / FreshRetry
  merge.route_publish {owner}                  -> PublishRoute / OnCutoverAdvance
  online.cas          {from, to}               -> On*Advance / OnAdmitCAS / OnCancel*
  online.source       {cmd=admit|final_fence|release|revoke, outcome}
                                               -> OnAdmitExec/ApplyAdmit/OnFinalFence/OnReleaseExec/OnCancelSourceExec
  online.receiver     {op=snapshot|tail|cutover|rollback, seq}
                                               -> OnSnapshotExec/OnTailExec/OnCutoverExec/OnCancelReceiverExec
  online.freeze       {}                       -> OnFreezeExec
*)

EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Mode,
    NWrites, MaxTerm, MaxAttempt, MaxTid, MaxCrash,
    PriorTermEntriesMayLand, LateRollback, EarlyRollback,
    BuggyNoWriteGate,
    BuggyIgnoreCopyAttempt,
    BuggyFinalizeWithoutTermCheck,
    BuggyDonorAcceptsAfterFinalize,
    BuggyRouteOnCutoverReady,
    BuggyRollbackKeepsReceiverData,
    BuggyResurrectRolledBack,
    BuggyOnlineSkipFreeze,
    BuggyTailReplay,
    BuggyNoArbitration,
    BuggyLateAdmitAfterCancel,
    BuggyCancelSkipsReceiver,
    BuggyCancelKeepsFence

ASSUME /\ Mode \in {"ordinary", "online", "race"}
       /\ NWrites \in Nat /\ MaxTerm \in Nat \ {0} /\ MaxAttempt \in Nat
       /\ MaxTid \in Nat \ {0} /\ MaxCrash \in Nat
       /\ PriorTermEntriesMayLand \in BOOLEAN /\ LateRollback \in BOOLEAN
       /\ EarlyRollback \in BOOLEAN
       /\ BuggyNoWriteGate \in BOOLEAN /\ BuggyIgnoreCopyAttempt \in BOOLEAN
       /\ BuggyFinalizeWithoutTermCheck \in BOOLEAN
       /\ BuggyDonorAcceptsAfterFinalize \in BOOLEAN
       /\ BuggyRouteOnCutoverReady \in BOOLEAN
       /\ BuggyRollbackKeepsReceiverData \in BOOLEAN
       /\ BuggyResurrectRolledBack \in BOOLEAN
       /\ BuggyOnlineSkipFreeze \in BOOLEAN /\ BuggyTailReplay \in BOOLEAN
       /\ BuggyNoArbitration \in BOOLEAN /\ BuggyLateAdmitAfterCancel \in BOOLEAN
       /\ BuggyCancelSkipsReceiver \in BOOLEAN /\ BuggyCancelKeepsFence \in BOOLEAN

Writes == 1..NWrites
Terms == 1..MaxTerm
None == NWrites + 1          \* receiver holds no donor-range row
V0 == 0                      \* donor's value before any client write
Values == {V0} \cup Writes \cup {None}

OrdinaryOn == Mode \in {"ordinary", "race"}
OnlineOn == Mode \in {"online", "race"}

VARIABLES
    \* client writes against the donor range
    wst, wterm, dlog, term,
    \* donor merge_source state (shard_state_store AppliedMergeSourceState)
    srcPh, srcTid,
    \* receiver merge_receiver state (merge_contract.State) + donor-range row
    rcv,
    \* ordinary coordinators, one per donor leader term (volatile)
    co, rq, nextAtt, crashes,
    \* metadata MergeTransitionRecord
    tid, mPhase, rbReason, route,
    \* online merge
    onPh, resv, osrc, oCut, oFinal, topo, closed, orcv, orcvSeq,
    admitInFlight, oConflict

ordVars == <<srcPh, srcTid, co, rq, nextAtt, crashes>>
onVars == <<onPh, resv, osrc, oCut, oFinal, topo, closed, orcv, orcvSeq,
            admitInFlight, oConflict>>
metaVars == <<tid, mPhase, rbReason, route>>
writeVars == <<wst, wterm, dlog, term>>
vars == <<writeVars, ordVars, rcv, metaVars, onVars>>

Pcs == {"idle", "acc_src", "acc_rcv", "gate", "cp_begin", "cp_del", "cp_page",
        "cp_boot", "fin_src", "fin_rcv", "qualify", "rb_src", "rb_begin",
        "rb_del", "rb_rcv"}
\* Steps during which the coordinator holds the node-local transition
\* activity (beginGroupTransitionActivity) that excludes routed writes.
GatePcs == {"cp_begin", "cp_del", "cp_page", "cp_boot", "fin_src"}
\* Steps whose next effect is a receiver-group proposal.
RcvPcs == {"acc_rcv", "cp_begin", "cp_del", "cp_page", "cp_boot", "fin_rcv",
           "qualify", "rb_begin", "rb_del", "rb_rcv"}

IdleCo == [pc |-> "idle", act |-> "none", tid |-> 0, att |-> 0, w |-> 0]
RcvInit == [tid |-> 0, ph |-> "none", att |-> 0, aterm |-> 0, boot |-> FALSE,
            w |-> 0, qual |-> FALSE, val |-> None]
Msg(k, t, a, at, w, v) == [k |-> k, tid |-> t, att |-> a, aterm |-> at, w |-> w, v |-> v]

DonorVal == IF dlog = <<>> THEN V0 ELSE dlog[Len(dlog)]
ValAt(n) == IF n = 0 THEN V0 ELSE dlog[n]
DonorFenced == srcPh = "finalized" \/ topo = "installed"
Terminal == mPhase \in {"finalized", "rolled_back"}
AttemptsExhausted == nextAtt >= MaxAttempt

------------------------------------------------------------------------------
\* Receiver checkpoint apply: merge_contract.copyAllowed / planCheckpointApply.

CopyAllowed(r, m) ==
    /\ r.tid = m.tid /\ r.ph = "accepting" /\ ~r.boot /\ r.att = m.att

RcvNext(r, m) ==
    CASE m.k = "accept" ->
            IF r.tid < m.tid /\ r.ph \in {"none", "finalized", "rolled_back"}
            THEN [tid |-> m.tid, ph |-> "accepting", att |-> 0, aterm |-> 0,
                  boot |-> FALSE, w |-> 0, qual |-> FALSE, val |-> r.val]
            ELSE IF BuggyResurrectRolledBack /\ r.tid = m.tid /\ r.ph = "rolled_back"
                 THEN [r EXCEPT !.ph = "accepting", !.boot = FALSE]
                 ELSE r
      [] m.k = "begin" ->
            IF r.tid = m.tid /\ r.ph = "accepting" /\ m.att > r.att
            THEN [r EXCEPT !.att = m.att, !.aterm = m.aterm, !.boot = FALSE]
            ELSE r
      [] m.k = "del" ->
            IF CopyAllowed(r, m) THEN [r EXCEPT !.val = None] ELSE r
      [] m.k = "page" ->
            IF CopyAllowed(r, m) \/
               (BuggyIgnoreCopyAttempt /\ r.tid = m.tid /\ r.ph = "accepting")
            THEN [r EXCEPT !.val = m.v] ELSE r
      [] m.k = "boot" ->
            IF r.tid = m.tid /\ r.ph = "accepting" /\ m.att = r.att /\
               ~(r.boot /\ m.w <= r.w)
            THEN [r EXCEPT !.boot = TRUE, !.w = m.w] ELSE r
      [] m.k = "fin" ->
            IF r.tid = m.tid /\ r.ph = "accepting" /\ r.boot /\ m.att = r.att
            THEN [r EXCEPT !.ph = "finalized"] ELSE r
      [] m.k = "qual" ->
            IF r.tid = m.tid /\ r.ph = "finalized" /\ m.att = r.att
            THEN [r EXCEPT !.qual = TRUE] ELSE r
      [] m.k = "rb" ->
            IF r.tid = m.tid /\ r.ph = "accepting" /\ m.att = r.att
            THEN [r EXCEPT !.ph = "rolled_back", !.boot = FALSE] ELSE r
      [] OTHER -> r

\* The receiver proposal a coordinator at `c.pc` is about to make; used when
\* the proposer dies after proposing (the entry may still commit later).
PendingMsg(t, c) ==
    CASE c.pc = "acc_rcv"  -> Msg("accept", c.tid, 0, 0, 0, 0)
      [] c.pc = "cp_begin" -> Msg("begin", c.tid, c.att, t, 0, 0)
      [] c.pc = "cp_del"   -> Msg("del", c.tid, c.att, 0, 0, 0)
      [] c.pc = "cp_page"  -> Msg("page", c.tid, c.att, 0, 0, DonorVal)
      [] c.pc = "cp_boot"  -> Msg("boot", c.tid, c.att, 0, c.w, 0)
      [] c.pc = "fin_rcv"  -> Msg("fin", c.tid, c.att, 0, 0, 0)
      [] c.pc = "qualify"  -> Msg("qual", c.tid, rcv.att, 0, 0, 0)
      [] c.pc = "rb_begin" -> Msg("begin", c.tid, c.att, t, 0, 0)
      [] c.pc = "rb_del"   -> Msg("del", c.tid, c.att, 0, 0, 0)
      [] OTHER             -> Msg("rb", c.tid, c.att, 0, 0, 0)

------------------------------------------------------------------------------
Init ==
    /\ wst = [w \in Writes |-> "new"]
    /\ wterm = [w \in Writes |-> 0]
    /\ dlog = <<>>
    /\ term = 1
    /\ srcPh = "none" /\ srcTid = 0
    /\ rcv = RcvInit
    /\ co = [t \in Terms |-> IdleCo]
    /\ rq = {} /\ nextAtt = 0 /\ crashes = 0
    /\ tid = 1 /\ mPhase = "prepare" /\ rbReason = FALSE /\ route = "donor"
    /\ onPh = "none" /\ resv = "none" /\ osrc = "none" /\ oCut = 0
    /\ oFinal = 0 /\ topo = "none" /\ closed = FALSE /\ orcv = "none"
    /\ orcvSeq = 0 /\ admitInFlight = FALSE /\ oConflict = FALSE

------------------------------------------------------------------------------
\* Client writes and donor leadership.

GateBlocks == co[term].pc \in GatePcs /\ ~BuggyNoWriteGate

IssueWrite(w) ==
    /\ wst[w] = "new" /\ route = "donor" /\ ~GateBlocks
    /\ wst' = [wst EXCEPT ![w] = "pend"]
    /\ wterm' = [wterm EXCEPT ![w] = term]
    /\ UNCHANGED <<dlog, term, ordVars, rcv, metaVars, onVars>>

\* Apply-time fences: shard_state_store put/delete (MergeSourceFenced) and
\* mutation_commit requireWriteUnfenced (topology fence).
ApplyWrite(w) ==
    /\ wst[w] = "pend"
    /\ IF (srcPh = "finalized" /\ ~BuggyDonorAcceptsAfterFinalize) \/ topo = "installed"
       THEN /\ wst' = [wst EXCEPT ![w] = "failed"] /\ UNCHANGED dlog
       ELSE /\ wst' = [wst EXCEPT ![w] = "acked"] /\ dlog' = Append(dlog, w)
    /\ UNCHANGED <<wterm, term, ordVars, rcv, metaVars, onVars>>

LeaderChange ==
    /\ term < MaxTerm
    /\ PriorTermEntriesMayLand \/ \A w \in Writes : wst[w] # "pend"
    /\ term' = term + 1
    /\ UNCHANGED <<wst, wterm, dlog, ordVars, rcv, metaVars, onVars>>

------------------------------------------------------------------------------
\* Ordinary controller-driven merge.

Start(t, act, pc) ==
    co' = [co EXCEPT ![t] = [pc |-> pc, act |-> act, tid |-> tid, att |-> 0, w |-> 0]]

\* TransitionController.mergeTag/mergeDecisionForTag over the replicated
\* observation (deriveReplicatedMergeObservation).
Dispatch(t) ==
    /\ OrdinaryOn /\ t = term /\ co[t].pc = "idle"
    /\ onPh = "none" /\ ~Terminal
    /\ LET cur == rcv.tid = tid
           ph == IF cur THEN rcv.ph ELSE "none"
       IN CASE ph = "finalized" -> ~rcv.qual /\ Start(t, "finalize", "qualify")
            [] ph = "rolled_back" -> FALSE
            [] rbReason -> Start(t, "rollback", "rb_src")
            [] ph = "none" -> Start(t, "accept", "acc_src")
            \* transition_service persists next_phase after each successful
            \* step and tries online admission first while phase = prepare.
            [] mPhase = "prepare" -> FALSE
            [] rcv.boot /\ rcv.w >= Len(dlog) -> Start(t, "finalize", "gate")
            [] OTHER -> Start(t, "catchup", "gate")
    /\ UNCHANGED <<writeVars, srcPh, srcTid, rq, nextAtt, crashes, rcv, metaVars, onVars>>

SetPc(t, pc) == co' = [co EXCEPT ![t].pc = pc]
Abort(t) == co' = [co EXCEPT ![t] = IdleCo]
OrdinaryBusy == resv = "active" /\ ~BuggyNoArbitration

\* localAcceptMergeReceiver: donor merge_source prepare (ordinary topology
\* guard), then receiver accept checkpoint.
AccSrc(t) ==
    LET c == co[t] IN
    /\ c.pc = "acc_src"
    /\ IF \/ OrdinaryBusy
          \* prepare against any finalized donor: ConflictingMergeTransition
          \/ srcPh = "finalized"
          \/ srcTid = c.tid /\ srcPh = "rolled_back"
          \/ srcPh = "accepting" /\ srcTid # c.tid
          \/ rcv.tid > c.tid
          \/ rcv.tid = c.tid /\ rcv.ph \in {"finalized", "rolled_back"}
       THEN Abort(t) /\ UNCHANGED <<srcPh, srcTid>>
       ELSE /\ srcPh' = "accepting" /\ srcTid' = c.tid
            /\ SetPc(t, "acc_rcv")
    /\ UNCHANGED <<writeVars, rq, nextAtt, crashes, rcv, metaVars, onVars>>

RcvStep(t, m, nextPc) ==
    /\ rcv' = RcvNext(rcv, m)
    /\ IF nextPc = "idle" THEN Abort(t) ELSE SetPc(t, nextPc)
    /\ UNCHANGED <<writeVars, srcPh, srcTid, rq, nextAtt, crashes, metaVars, onVars>>

AccRcv(t) ==
    /\ co[t].pc = "acc_rcv"
    /\ RcvStep(t, Msg("accept", co[t].tid, 0, 0, 0, 0), "idle")

\* replicateMergeCopyUnderLease entry: lease (write gate) after draining this
\* node's admitted writes; receipt reuse; else a fresh copy attempt.
Gate(t) ==
    LET c == co[t] IN
    /\ c.pc = "gate" /\ t = term
    /\ \A w \in Writes : ~(wst[w] = "pend" /\ wterm[w] = t)
    /\ IF ~(rcv.tid = c.tid /\ rcv.ph = "accepting")
       THEN Abort(t) /\ UNCHANGED nextAtt
       ELSE IF c.act = "finalize" /\ rcv.boot /\ rcv.w = Len(dlog) /\ rcv.aterm = t
            THEN co' = [co EXCEPT ![t].pc = "fin_src", ![t].att = rcv.att]
                 /\ UNCHANGED nextAtt
            ELSE /\ nextAtt < MaxAttempt
                 /\ nextAtt' = nextAtt + 1
                 /\ co' = [co EXCEPT ![t].pc = "cp_begin", ![t].att = nextAtt + 1,
                                     ![t].w = Len(dlog)]
    /\ UNCHANGED <<writeVars, srcPh, srcTid, rq, crashes, rcv, metaVars, onVars>>

CpBegin(t) == co[t].pc = "cp_begin" /\
    RcvStep(t, Msg("begin", co[t].tid, co[t].att, t, 0, 0), "cp_del")
CpDel(t) == co[t].pc = "cp_del" /\
    RcvStep(t, Msg("del", co[t].tid, co[t].att, 0, 0, 0), "cp_page")
CpPage(t) == co[t].pc = "cp_page" /\
    RcvStep(t, Msg("page", co[t].tid, co[t].att, 0, 0, DonorVal), "cp_boot")
CpBoot(t) == co[t].pc = "cp_boot" /\
    RcvStep(t, Msg("boot", co[t].tid, co[t].att, 0, co[t].w, 0),
            IF co[t].act = "catchup" THEN "idle" ELSE "fin_src")

\* localFinalizeMerge: donor finalize proposed with required_local_term =
\* attempt.donor_term; the committed finalize takes over the write gate.
FinSrc(t) ==
    LET c == co[t] IN
    /\ c.pc = "fin_src"
    /\ IF \/ term # t /\ ~BuggyFinalizeWithoutTermCheck
          \/ OrdinaryBusy
          \/ ~(srcTid = c.tid /\ srcPh \in {"accepting", "finalized"})
       THEN Abort(t) /\ UNCHANGED <<srcPh, srcTid>>
       ELSE /\ srcPh' = "finalized" /\ UNCHANGED srcTid
            /\ SetPc(t, "fin_rcv")
    /\ UNCHANGED <<writeVars, rq, nextAtt, crashes, rcv, metaVars, onVars>>

FinRcv(t) == co[t].pc = "fin_rcv" /\
    RcvStep(t, Msg("fin", co[t].tid, co[t].att, 0, 0, 0), "qualify")

\* qualifyReplicatedMergeCutover (durable job; history retirement assumed ready).
Qualify(t) == co[t].pc = "qualify" /\
    RcvStep(t, Msg("qual", co[t].tid, rcv.att, 0, 0, 0), "idle")

\* localRollbackMerge: donor rollback (term-checked via nextMergeCopyAttempt),
\* then receiver begin_copy(new attempt), deletes, rollback checkpoint. With no
\* receiver state for this transition the action errors (MergeReceiverProjectionNotReady).
\* shard_state_store merge_source_transition apply: a rollback whose
\* transition id matches a finalized or rolled-back donor validates identity
\* and applies as a no-op (the donor stays finalized), and the action goes on
\* to receiver cleanup; a rollback against another transition's finalized
\* donor fails with ConflictingMergeTransition.
RbSrc(t) ==
    LET c == co[t] IN
    /\ c.pc = "rb_src"
    /\ IF \/ term # t
          \/ OrdinaryBusy
          \/ srcTid # c.tid /\ srcPh = "finalized"
       THEN Abort(t) /\ UNCHANGED <<srcPh, srcTid, nextAtt>>
       ELSE /\ IF srcTid = c.tid /\ srcPh \in {"finalized", "rolled_back"}
               THEN UNCHANGED <<srcPh, srcTid>>
               ELSE srcPh' = "rolled_back" /\ srcTid' = c.tid
            /\ IF rcv.tid = c.tid /\ rcv.ph = "accepting" /\ nextAtt < MaxAttempt
               THEN /\ nextAtt' = nextAtt + 1
                    /\ co' = [co EXCEPT ![t].pc = "rb_begin", ![t].att = nextAtt + 1]
               ELSE Abort(t) /\ UNCHANGED nextAtt
    /\ UNCHANGED <<writeVars, rq, crashes, rcv, metaVars, onVars>>

RbBegin(t) == co[t].pc = "rb_begin" /\
    RcvStep(t, Msg("begin", co[t].tid, co[t].att, t, 0, 0), "rb_del")
RbDel(t) == co[t].pc = "rb_del" /\
    IF BuggyRollbackKeepsReceiverData
    THEN SetPc(t, "rb_rcv") /\
         UNCHANGED <<writeVars, srcPh, srcTid, rq, nextAtt, crashes, rcv, metaVars, onVars>>
    ELSE RcvStep(t, Msg("del", co[t].tid, co[t].att, 0, 0, 0), "rb_rcv")
RbRcv(t) == co[t].pc = "rb_rcv" /\
    RcvStep(t, Msg("rb", co[t].tid, co[t].att, 0, 0, 0), "idle")

CoStep(t) ==
    \/ AccSrc(t) \/ AccRcv(t) \/ Gate(t) \/ CpBegin(t) \/ CpDel(t) \/ CpPage(t)
    \/ CpBoot(t) \/ FinSrc(t) \/ FinRcv(t) \/ Qualify(t) \/ RbSrc(t)
    \/ RbBegin(t) \/ RbDel(t) \/ RbRcv(t)

\* Coordinator crash / action error / donor node restart. A receiver-bound
\* proposal already submitted may still commit later.
CrashCo(t) ==
    /\ co[t].pc # "idle" /\ crashes < MaxCrash
    /\ crashes' = crashes + 1
    /\ Abort(t)
    /\ \/ UNCHANGED rq
       \/ co[t].pc \in RcvPcs /\ rq' = rq \cup {PendingMsg(t, co[t])}
    /\ UNCHANGED <<writeVars, srcPh, srcTid, nextAtt, rcv, metaVars, onVars>>

ApplyMsg(m) ==
    /\ m \in rq
    /\ rq' = rq \ {m}
    /\ rcv' = RcvNext(rcv, m)
    /\ UNCHANGED <<writeVars, srcPh, srcTid, co, nextAtt, crashes, metaVars, onVars>>

\* Metadata CAS of record.phase from observation (reconciler merge_steps).
MetaObserve ==
    /\ onPh = "none" /\ rcv.tid = tid
    /\ \/ mPhase = "prepare" /\ rcv.ph = "accepting" /\ mPhase' = "active"
       \/ ~Terminal /\ rcv.ph = "finalized" /\ rcv.qual /\ srcTid = tid
          /\ srcPh = "finalized" /\ mPhase' = "finalized"
       \/ ~Terminal /\ rcv.ph = "rolled_back" /\ rbReason /\ mPhase' = "rolled_back"
    /\ UNCHANGED <<writeVars, ordVars, rcv, tid, rbReason, route, onVars>>

\* Table manager folds the finalized record into routing.
PublishRoute ==
    /\ route = "donor" /\ onPh = "none"
    /\ \/ mPhase = "finalized"
       \/ BuggyRouteOnCutoverReady /\ rcv.tid = tid /\ rcv.ph = "accepting"
          /\ rcv.boot /\ rcv.w >= Len(dlog)
    /\ route' = "receiver"
    /\ UNCHANGED <<writeVars, ordVars, rcv, tid, mPhase, rbReason, onVars>>

RequestRollback ==
    /\ ~rbReason /\ ~Terminal
    /\ \/ LateRollback
       \/ ~(srcTid = tid /\ srcPh = "finalized") /\ \A t \in Terms : co[t].act # "finalize"
    /\ EarlyRollback \/ onPh # "none" \/ (rcv.tid = tid /\ rcv.ph # "none")
    /\ rbReason' = TRUE
    /\ UNCHANGED <<writeVars, ordVars, rcv, tid, mPhase, route, onVars>>

\* A fresh merge attempt after rollback uses a new transition id.
FreshRetry ==
    /\ Mode = "ordinary" /\ mPhase = "rolled_back" /\ tid < MaxTid
    /\ tid' = tid + 1 /\ mPhase' = "prepare" /\ rbReason' = FALSE
    /\ UNCHANGED <<writeVars, ordVars, rcv, route, onVars>>

------------------------------------------------------------------------------
\* Online merge (online_merge.decide + online_merge_driver).

OrdinaryDonorActive == srcPh \in {"accepting", "finalized"}

\* applyOnlineMergeAdmissionTxn: only from an unstarted, uncancelled record.
OnAdmitCAS ==
    /\ OnlineOn /\ onPh = "none" /\ mPhase = "prepare" /\ ~rbReason
    /\ onPh' = "admit"
    /\ UNCHANGED <<writeVars, ordVars, rcv, metaVars, resv, osrc, oCut, oFinal,
                   topo, closed, orcv, orcvSeq, admitInFlight, oConflict>>

OnAdmitExec ==
    /\ onPh = "admit" /\ osrc = "none" /\ ~admitInFlight /\ ~oConflict
    /\ ~(srcTid = tid /\ srcPh = "accepting")
    /\ admitInFlight' = TRUE
    /\ UNCHANGED <<writeVars, ordVars, rcv, metaVars, onPh, resv, osrc, oCut,
                   oFinal, topo, closed, orcv, orcvSeq, oConflict>>

\* online_topology_arbitration.decide for a .source admit command.
ApplyAdmit ==
    /\ admitInFlight
    /\ admitInFlight' = FALSE
    /\ IF (closed /\ ~BuggyLateAdmitAfterCancel) \/ resv # "none"
       THEN UNCHANGED <<resv, osrc, oCut, oConflict>>
       ELSE IF OrdinaryDonorActive /\ ~BuggyNoArbitration
            THEN oConflict' = TRUE /\ UNCHANGED <<resv, osrc, oCut>>
            ELSE /\ resv' = "active" /\ osrc' = "retaining" /\ oCut' = Len(dlog)
                 /\ UNCHANGED oConflict
    /\ UNCHANGED <<writeVars, ordVars, rcv, metaVars, onPh, oFinal, topo, closed,
                   orcv, orcvSeq>>

OnAdmitAdvance ==
    /\ onPh = "admit" /\ osrc = "retaining"
    /\ onPh' = "snapshot"
    /\ UNCHANGED <<writeVars, ordVars, rcv, metaVars, resv, osrc, oCut, oFinal,
                   topo, closed, orcv, orcvSeq, admitInFlight, oConflict>>

\* decide: ordinary_conflict at admit, or rollback intent before cutover.
OnCancel ==
    /\ \/ onPh = "admit" /\ (oConflict \/ (srcTid = tid /\ srcPh = "accepting"))
       \/ rbReason /\ onPh \in {"admit", "snapshot", "tail", "freeze", "final_tail"}
    /\ onPh' = "cancel_receiver"
    /\ UNCHANGED <<writeVars, ordVars, rcv, metaVars, resv, osrc, oCut, oFinal,
                   topo, closed, orcv, orcvSeq, admitInFlight, oConflict>>

\* Receiver accept + begin_copy + snapshot rows at the certificate cut.
OnSnapshotExec ==
    /\ onPh = "snapshot" /\ orcv = "none"
    /\ rcv.tid <= tid /\ rcv.ph # "accepting"
    /\ rcv' = [tid |-> tid, ph |-> "accepting", att |-> rcv.att, aterm |-> 0,
               boot |-> FALSE, w |-> 0, qual |-> FALSE, val |-> ValAt(oCut)]
    /\ orcv' = "tail" /\ orcvSeq' = oCut
    /\ UNCHANGED <<writeVars, ordVars, metaVars, onPh, resv, osrc, oCut, oFinal,
                   topo, closed, admitInFlight, oConflict>>

OnSnapshotAdvance ==
    /\ onPh = "snapshot" /\ orcv = "tail"
    /\ onPh' = "tail"
    /\ UNCHANGED <<writeVars, ordVars, rcv, metaVars, resv, osrc, oCut, oFinal,
                   topo, closed, orcv, orcvSeq, admitInFlight, oConflict>>

\* tail_page: apply the next retained after-image frame (cursor-fenced).
OnTailExec ==
    /\ onPh \in {"tail", "final_tail"} /\ orcv = "tail"
    /\ rcv.tid = tid /\ rcv.ph = "accepting"
    /\ \/ /\ orcvSeq < Len(dlog)
          /\ rcv' = [rcv EXCEPT !.val = dlog[orcvSeq + 1]]
          /\ orcvSeq' = orcvSeq + 1
          /\ orcv' = IF onPh = "final_tail" /\ orcvSeq + 1 = oFinal THEN "complete" ELSE "tail"
       \/ /\ onPh = "final_tail" /\ orcvSeq = oFinal
          /\ orcv' = "complete" /\ UNCHANGED <<rcv, orcvSeq>>
       \/ /\ BuggyTailReplay /\ orcvSeq >= oCut + 2
          /\ rcv' = [rcv EXCEPT !.val = dlog[orcvSeq - 1]]
          /\ UNCHANGED <<orcv, orcvSeq>>
    /\ UNCHANGED <<writeVars, ordVars, metaVars, onPh, resv, osrc, oCut, oFinal,
                   topo, closed, admitInFlight, oConflict>>

OnTailAdvance ==
    /\ onPh = "tail" /\ orcv = "tail" /\ orcvSeq = Len(dlog)
    /\ onPh' = IF BuggyOnlineSkipFreeze THEN "cutover" ELSE "freeze"
    /\ orcv' = IF BuggyOnlineSkipFreeze THEN "complete" ELSE orcv
    /\ UNCHANGED <<writeVars, ordVars, rcv, metaVars, resv, osrc, oCut, oFinal,
                   topo, closed, orcvSeq, admitInFlight, oConflict>>

\* freeze_and_drain: install the merge_source topology fence on the donor.
OnFreezeExec ==
    /\ onPh = "freeze" /\ topo = "none"
    /\ topo' = "installed"
    /\ UNCHANGED <<writeVars, ordVars, rcv, metaVars, onPh, resv, osrc, oCut,
                   oFinal, closed, orcv, orcvSeq, admitInFlight, oConflict>>

\* final_fence with expected_sequence == observed retained head.
OnFinalFence ==
    /\ onPh = "freeze" /\ topo = "installed" /\ osrc = "retaining"
    /\ \A w \in Writes : wst[w] # "pend"
    /\ osrc' = "fenced" /\ oFinal' = Len(dlog)
    /\ UNCHANGED <<writeVars, ordVars, rcv, metaVars, onPh, resv, oCut, topo,
                   closed, orcv, orcvSeq, admitInFlight, oConflict>>

OnFreezeAdvance ==
    /\ onPh = "freeze" /\ osrc = "fenced"
    /\ onPh' = "final_tail"
    /\ UNCHANGED <<writeVars, ordVars, rcv, metaVars, resv, osrc, oCut, oFinal,
                   topo, closed, orcv, orcvSeq, admitInFlight, oConflict>>

OnFinalTailAdvance ==
    /\ onPh = "final_tail" /\ orcv = "complete"
    /\ onPh' = "cutover"
    /\ UNCHANGED <<writeVars, ordVars, rcv, metaVars, resv, osrc, oCut, oFinal,
                   topo, closed, orcv, orcvSeq, admitInFlight, oConflict>>

\* cutover: receiver bootstrap_complete + finalize (ranges still private).
OnCutoverExec ==
    /\ onPh = "cutover" /\ rcv.tid = tid /\ rcv.ph = "accepting"
    /\ rcv' = [rcv EXCEPT !.ph = "finalized", !.boot = TRUE]
    /\ UNCHANGED <<writeVars, ordVars, metaVars, onPh, resv, osrc, oCut, oFinal,
                   topo, closed, orcv, orcvSeq, admitInFlight, oConflict>>

\* cutover -> release CAS publishes both ranges atomically.
OnCutoverAdvance ==
    /\ onPh = "cutover" /\ rcv.tid = tid /\ rcv.ph = "finalized"
    /\ onPh' = "release" /\ route' = "receiver"
    /\ UNCHANGED <<writeVars, ordVars, rcv, tid, mPhase, rbReason, resv, osrc,
                   oCut, oFinal, topo, closed, orcv, orcvSeq, admitInFlight, oConflict>>

\* cancel_receiver: accept first if absent, then the rollback checkpoint.
OnCancelReceiverExec ==
    /\ onPh = "cancel_receiver"
    /\ ~(rcv.tid = tid /\ rcv.ph = "rolled_back")
    /\ IF rcv.tid = tid /\ rcv.ph = "accepting"
       THEN rcv' = [rcv EXCEPT !.ph = "rolled_back", !.boot = FALSE,
                    !.val = IF BuggyCancelSkipsReceiver THEN rcv.val ELSE None]
       ELSE rcv.tid < tid /\ rcv.ph # "accepting"
            /\ rcv' = [rcv EXCEPT !.tid = tid, !.ph = "accepting", !.boot = FALSE]
    /\ UNCHANGED <<writeVars, ordVars, metaVars, onPh, resv, osrc, oCut, oFinal,
                   topo, closed, orcv, orcvSeq, admitInFlight, oConflict>>

OnCancelReceiverAdvance ==
    /\ onPh = "cancel_receiver" /\ rcv.tid = tid /\ rcv.ph = "rolled_back"
    /\ onPh' = "cancel_release"
    /\ UNCHANGED <<writeVars, ordVars, rcv, metaVars, resv, osrc, oCut, oFinal,
                   topo, closed, orcv, orcvSeq, admitInFlight, oConflict>>

\* cancel_source_admission (onlineMergeRevokeBatch): roll back the exact
\* legacy ordinary tuple first, else abort the topology fence/reservation and
\* permanently close the admission epoch.
OnCancelSourceExec ==
    /\ onPh = "cancel_release" /\ ~closed
    /\ IF srcTid = tid /\ srcPh = "accepting"
       THEN /\ srcPh' = "rolled_back"
            /\ UNCHANGED <<srcTid, co, rq, nextAtt, crashes, topo, closed, resv>>
       ELSE /\ closed' = TRUE
            /\ topo' = IF topo = "installed" /\ ~BuggyCancelKeepsFence THEN "aborted" ELSE topo
            /\ resv' = IF resv = "active" THEN "released" ELSE resv
            /\ UNCHANGED ordVars
    /\ UNCHANGED <<writeVars, rcv, metaVars, onPh, osrc, oCut, oFinal, orcv,
                   orcvSeq, admitInFlight, oConflict>>

OnReleaseExec ==
    /\ \/ onPh = "release"
       \/ onPh = "cancel_release" /\ closed
    /\ osrc \in {"retaining", "fenced"}
    /\ osrc' = "released" /\ resv' = "released"
    /\ UNCHANGED <<writeVars, ordVars, rcv, metaVars, onPh, oCut, oFinal, topo,
                   closed, orcv, orcvSeq, admitInFlight, oConflict>>

OnTerminalAdvance ==
    /\ \/ onPh = "release" /\ osrc = "released" /\ onPh' = "complete"
          /\ mPhase' = "finalized"
       \/ onPh = "cancel_release" /\ closed /\ osrc \in {"none", "released"}
          /\ onPh' = "cancelled" /\ mPhase' = "rolled_back"
    /\ UNCHANGED <<writeVars, ordVars, rcv, tid, rbReason, route, resv, osrc,
                   oCut, oFinal, topo, closed, orcv, orcvSeq, admitInFlight, oConflict>>

OnlineStep ==
    \/ OnAdmitExec \/ ApplyAdmit \/ OnAdmitAdvance \/ OnCancel
    \/ OnSnapshotExec \/ OnSnapshotAdvance \/ OnTailExec \/ OnTailAdvance
    \/ OnFreezeExec \/ OnFinalFence \/ OnFreezeAdvance \/ OnFinalTailAdvance
    \/ OnCutoverExec \/ OnCutoverAdvance \/ OnCancelReceiverExec
    \/ OnCancelReceiverAdvance \/ OnCancelSourceExec \/ OnReleaseExec
    \/ OnTerminalAdvance

------------------------------------------------------------------------------
Next ==
    \/ \E w \in Writes : IssueWrite(w) \/ ApplyWrite(w)
    \/ LeaderChange
    \/ \E t \in Terms : Dispatch(t) \/ CoStep(t) \/ CrashCo(t)
    \/ \E m \in rq : ApplyMsg(m)
    \/ MetaObserve \/ PublishRoute \/ RequestRollback \/ FreshRetry
    \/ OnAdmitCAS \/ OnlineStep

Spec == Init /\ [][Next]_vars

Fairness ==
    /\ \A w \in Writes : WF_vars(ApplyWrite(w))
    /\ \A t \in Terms : WF_vars(Dispatch(t)) /\ WF_vars(CoStep(t))
    /\ WF_vars(\E m \in rq : ApplyMsg(m))
    /\ WF_vars(MetaObserve) /\ WF_vars(PublishRoute)
    /\ WF_vars(IF Mode = "online" THEN OnAdmitCAS ELSE FALSE)
    /\ WF_vars(OnlineStep)

FairSpec == Spec /\ Fairness

------------------------------------------------------------------------------
TypeOK ==
    /\ wst \in [Writes -> {"new", "pend", "acked", "failed"}]
    /\ wterm \in [Writes -> 0..MaxTerm]
    /\ term \in Terms
    /\ srcPh \in {"none", "accepting", "finalized", "rolled_back"}
    /\ rcv.ph \in {"none", "accepting", "finalized", "rolled_back"}
    /\ rcv.val \in Values
    /\ \A t \in Terms : co[t].pc \in Pcs
    /\ mPhase \in {"prepare", "active", "finalized", "rolled_back"}
    /\ route \in {"donor", "receiver"}
    /\ resv \in {"none", "active", "released"}
    /\ osrc \in {"none", "retaining", "fenced", "released"}
    /\ topo \in {"none", "installed", "aborted"}

NoAckedWriteLost == route = "receiver" => rcv.val = DonorVal

NoDoubleServe == route = "receiver" => DonorFenced

RolledBackLeavesDonorAuthoritative ==
    mPhase = "rolled_back" => /\ route = "donor"
                              /\ ~DonorFenced
                              /\ rcv.val = None

AcceptingOnlyCurrentTransition ==
    rcv.ph = "accepting" => rcv.tid = tid /\ mPhase # "rolled_back"

ArbitrationExclusive == ~(resv = "active" /\ OrdinaryDonorActive)

TerminalReleasesReservation ==
    onPh \in {"complete", "cancelled"} => resv # "active"

EventuallyTerminal == <>[](Terminal \/ AttemptsExhausted)
RouteFollowsFinalize == (mPhase = "finalized") ~> (route = "receiver")
FenceResolves == DonorFenced ~> (route = "receiver" \/ ~DonorFenced \/ AttemptsExhausted)

StateBound == Cardinality(rq) <= MaxCrash
=============================================================================
