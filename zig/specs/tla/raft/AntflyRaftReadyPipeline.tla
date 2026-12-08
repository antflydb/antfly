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

------------------------- MODULE AntflyRaftReadyPipeline -------------------------
(*
  The MultiRaft host's Ready pipeline: scheduling Ready work across groups,
  admission, asynchronous persistence and re-admission, message release,
  apply ordering, committed membership changes, and hard quarantine of an
  oversized Ready with operator recovery permits.

  Code anchors (paths relative to zig/):
    - lib/raft/src/runtime/multi_raft.zig
        drainReadyWithDiagnostics (fair pass, then budgeted continuation
          passes that stop after a no-progress pass),
        processReadyIntoOutbox (pending_persistence branch: completion with
          outbound/apply re-admission -> handleAsyncReady, or the wait path
          that releases takeDurabilityIndependentControl heartbeats and
          deferReady; fresh branch: persistence ceiling, pending-persistence
          capacity, backpressure.allowReady, outbound ceiling/capacity, apply
          ceiling/capacity, ReadyRecoveryAttempt.crossIrreversibleBoundary,
          applyCommittedConfChanges, begin_ready -> pending_persistence),
        quiesceOversizedReadyGroups, resumeQuarantinedGroup,
        recoveryPermitAllows, consumeRecoveryPermit, tickGroup (no new
          election while the pending write has not made term/vote durable),
        stepWithDisposition/activityDisposition (inbound dropped while
          quarantined), enqueueApply/PendingApplyTask.conf_state,
        scheduleAppliedLogCompaction/queueSnapshotCandidate,
        flushPendingTransport, hasOutboundCapacity/hasApplyCapacity.
    - lib/raft/src/runtime/scheduler.zig
        beginReadyPass/nextReadyGroup (priority hints bounded by
          priority_remaining, ready_visit_epoch, fallback ready_cursor scan
          on fair passes only), noteReady/noteActivity/enqueueReady,
          deferReady, completeReady, quarantineGroup (incident ids),
          resumeQuarantinedGroup, resumeGroupOnActivity.
    - lib/raft/src/core/raw_node.zig
        prepareReady (all frontier messages become storage_append responses;
          committed entries via nextCommittedEntriesMaxAllow(.., false)),
        acceptAsyncReady (removes only the captured message prefix),
        takeDurabilityIndependentControl/independentControl.
    - pkg/antfly/src/raft/storage/wal_replica_state.zig
        beginReady/AppendTask.start (durable_term is the term durable before
          this write; append_in_progress rejects a second write).
    - pkg/antfly/src/data/runtime.zig and pkg/antfly/src/metadata/runtime.zig
        raftProgressSource: the cadence lane (runRaftProgressOnce ->
          runRound, ticks) and the request lane (runRaftReadyProgressOnce ->
          runProgressRound, no ticks) both run under data_raft_mutex; so do
          the quarantine admin list/resume handlers.

  What this checks:
    Scheduling (absorbs the old AntflyRaftSchedulerFairness model):
      NoDuplicateFairVisit, FairCoverageBeforeContinuation,
      ContinuationRequiresProductiveAdvance, ReadyStepBudgetBounded,
      NoConcurrentGroupProcessing (one lane at a time owns the host), and
      ReadyGroupEventuallyServed (liveness: a group with Ready or pending work
      is eventually drained, even next to a hot group with budget 1).
    Durability:
      DurableMessagesBacked (votes and append acks leave the host only after
      the write they promise is durable), HeartbeatsCarryNoPendingPromise
      (control traffic released while a write is pending carries only the
      already durable term), ApplyRequiresCommitAndDurable,
      AppliedInOrderOnce, ReadmissionBoundsQueues (a completed write is
      re-admitted against outbound/apply capacity before release),
      AcceptedReadyOwned (an accepted Ready is durable or owned by a
      pending write: admission never consumes work it then denies).
    Membership:
      ConfChangeAppliedOnce (a committed conf change mutates Raft only after
      admission), ReadyMessagesPreserved (messages emitted by the conf
      change are kept for the next Ready), SnapshotMembershipMatchesAppliedIndex.
    Quarantine:
      QuarantineFreezesGroup, QuarantinedReadyRetained (the offending Ready
      is kept, not dropped), OversizedReadyNeedsPermit, ResumeFencedByIncident,
      PermitsScopedToRetainedReady (permits are spent at the boundary), and
      QuarantineEventuallyRecovers (liveness: once the operator returns a
      permit, the retained Ready eventually crosses).

  Abstractions and deliberate omissions:
    - The Raft core is an environment: Campaign (new term + vote), Heartbeat
      (control message at the current term), ReceiveAppend (entry + append
      ack), Commit, GrowOversize (an entry whose bytes exceed a ceiling).
      Message records carry type, term and log index only; bytes, peers and
      batching by peer are omitted.
    - Ready size is the set of ceilings it exceeds (OversizeReasons); the
      exact observed_bytes match of a permit is modelled by GrowOversize
      revoking that reason's permit. The configured limits never change.
    - Outbound capacity counts admitted Ready batches; heartbeat batches are
      released without counting (the code clamps them to the remaining
      capacity, which this abstraction does not need).
    - Optional modes (FALSE in every check except -sync and the trace
      conformance module TraceAntflyRaftReadyPipeline):
        SyncPersist: the synchronous persist_ready path (no async writer):
          SyncCross persists, enqueues apply and releases messages at the
          irreversible boundary in one step.
        DynamicGroups: groups start unregistered; AddGroup/RemoveGroup
          (addGroup/removeGroup between rounds; removal discards the
          group's buffers and keeps the fallback cursor position).
        ActivityHints: Touch(g), activity that hints a group without
          changing Raft state.
    - Omitted: the PersistBatch/DiskBatcher path (no production caller sets
      disk_batcher), begin_maintenance
      and snapshot-publication persistence kinds, durable read states,
      snapshot throttle (folded into the generic backpressure denial),
      incoming snapshots, persistence failure (the barrier stays closed),
      log truncation by a new leader, replica incarnations,
      transport refusal, and crashes (durability is checked by ordering:
      what was durable when each message left the host).
    - Backpressure denials and permit expiries are bounded counters so the
      liveness checks range over finite behaviours.

  State bounds: N groups, MaxIndex entries and MaxTerm terms per group,
  MaxReadySteps budget, CapOut/CapApply queue capacities, MaxPendingIO
  concurrent writes, MaxDenials, MaxExpiries, MaxInc incident ids (saturating;
  TypeOK asserts positive runs never reach the bound).

  Checks (from zig/: bash ../scripts/tla-check.sh run <id>):
    AntflyRaftReadyPipeline (fast: pipeline, durability, membership),
    AntflyRaftReadyPipeline-lanes (fast: both lanes contend for the mutex),
    AntflyRaftReadyPipeline-quarantine (fast: two ceilings, operator, expiry),
    AntflyRaftReadyPipeline-liveness (fast: both liveness properties),
    AntflyRaftReadyPipeline-sync (fast: SyncPersist, DynamicGroups,
      ActivityHints),
    AntflyRaftReadyPipeline-heavy and -heavy-liveness (heavy), and one
    AntflyRaftReadyPipelineBad* mutant per named invariant/property (.cfgs).
    BadApplyUnstableEarly needs two Buggy flags: core gating of unstable
    committed entries and the host's retained Ready each mask the other.

  Correspondence tier: trace-backed for the paths the metadata VOPR campaign
  reaches (see Trace conformance below); test-backed otherwise. runtime_test.zig: "backpressure rejects
  async ready before cloning messages", "drainReady continues async pipeline
  without starving peer", "does not retry a no-progress frontier", "reserves
  continuations for productive groups", "apply queue drains with per-round
  budget", "slow async persistence keeps heartbeats live without releasing
  durability acknowledgements", "completed append keeps heartbeats live while
  apply admission is blocked", "async persistence ceiling quarantines without
  consuming Ready and recovery stays fenced", "recovery permit is consumed by
  a failed processing attempt", "election waits for its own durable term and
  vote"; multi_raft.zig: "snapshot candidate keeps configuration at its
  applied index"; scheduler.zig: "scheduler prioritizes each ready group once
  per pass", "scheduler hard quarantine records cause and requires explicit
  resume".

  Trace conformance: TraceAntflyRaftReadyPipeline.tla checks exported
  production Ready-pipeline events (vopr tla --domain raft-ready) against
  this model with SyncPersist and DynamicGroups; its header has the
  implemented event mapping. The list below is the original proposal.

  Trace event vocabulary (for a simulator export; event -> action, fields):
    round_begin{lane, ticked}            -> BeginRound(lane)
    ready_pick{lane, group, pass}        -> FairPick / ContPick
    pass_end{lane, pass, next}           -> FairEnd / ContEnd
    ready_outcome{lane, group, outcome}  -> Process; outcome in
        no_ready | oversized{reason} | deferred{gate} | crossed{persist,
        used_permits, conf_applied} | wait{heartbeats} | completed
    io_complete{group, lo, hi, term}     -> IoComplete(group)
    transport_flush{lane, msgs[{group, type, term, index}]} -> Flush(lane)
    apply{group, lo, hi, conf}           -> ApplyWorker
    quarantine{group, reason, incident}  -> applied inside FairEnd/ContEnd
    quarantine_list{group, incident}     -> List(group)
    quarantine_resume{group, incident, acknowledged} -> Resume(group)
    permit_expire{group, reason}         -> ExpirePermit(group)
    raft_{campaign,heartbeat,append,commit,oversize}{group, term, index}
                                         -> the environment actions
*)

EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    N,
    MaxReadySteps,
    MaxIndex,
    MaxTerm,
    MaxPendingIO,
    CapOut,
    CapApply,
    HotGroup,
    BigGroup,
    ConfGroup,
    ConfIdx,
    OversizeReasons,
    CampaignGroups,
    HeartbeatGroups,
    AppendGroups,
    RequestLane,
    MaxDenials,
    MaxExpiries,
    MaxInc,
    SyncPersist,
    DynamicGroups,
    ActivityHints,
    BuggyRepeatHot,
    BuggyEarlyContinuation,
    BuggyDeniedContinuation,
    BuggyOverBudget,
    BuggyUnlockedProgress,
    BuggySendBeforeDurable,
    BuggyPrepareWhilePending,
    BuggyHeartbeatAnyTerm,
    BuggyPartialCompletion,
    BuggyApplyUnstableEntries,
    BuggyApplyAtAccept,
    BuggySkipReadmission,
    BuggyAcceptBeforeAdmission,
    BuggyApplyConfBeforeAdmission,
    BuggyAliasMessages,
    BuggyUseLiveMembership,
    BuggyIgnoreQuiesced,
    BuggyDropOversized,
    BuggyIgnoreApplyCeiling,
    BuggyStaleResume,
    BuggyPermitReuse,
    BuggyContinuationPreemptsFair,
    BuggyResumeWithoutPermit

Groups == 1..N
AllLanes == {"cadence", "request"}
Lanes == IF RequestLane THEN AllLanes ELSE {"cadence"}
Reasons == {"persist", "outbound", "apply"}

ASSUME
    /\ N >= 1
    /\ MaxReadySteps >= 1 /\ MaxIndex >= 1 /\ MaxTerm >= 1
    /\ MaxPendingIO >= 1 /\ CapOut >= 1 /\ CapApply >= 1
    /\ HotGroup \in 0..N /\ BigGroup \in 0..N /\ ConfGroup \in 0..N
    /\ (HotGroup # 0 => HotGroup \notin {BigGroup, ConfGroup} \cup CampaignGroups \cup HeartbeatGroups \cup AppendGroups)
    /\ ConfIdx \in 1..MaxIndex
    /\ OversizeReasons \subseteq Reasons
    /\ CampaignGroups \subseteq Groups /\ HeartbeatGroups \subseteq Groups
    /\ AppendGroups \subseteq Groups
    /\ RequestLane \in BOOLEAN
    /\ MaxInc >= 2
    /\ SyncPersist \in BOOLEAN /\ DynamicGroups \in BOOLEAN
    /\ ActivityHints \in BOOLEAN

Max(a, b) == IF a >= b THEN a ELSE b
Min(a, b) == IF a <= b THEN a ELSE b
Range(s) == {s[k] : k \in DOMAIN s}
Remove(s, g) == SelectSeq(s, LAMBDA x : x # g)

VARIABLES
    \* Lanes (data_raft_mutex holders) and the current Ready pass.
    lanePhase, cur,
    fairQ, contQ, cursor, visitSeq, prioRem, fbChecked,
    steps, attempts, contLimit, passAttempted, passProgressed,
    fairVisited, productive, scratch,
    \* Per-group Raft core view and the host's pending writes.
    term, durTerm, accTerm, last, accIdx, durSet, stable, commit, applying,
    front, pend,
    \* Transport, apply and snapshot candidates.
    outQ, confSent, applyQ, appliedLog, raftConf, confApplies, cand,
    \* Quarantine, permits and environment budgets.
    over, permits, quar, qr, seen, resumed, nextInc, expiries, denials,
    lastCross,
    \* Registered groups in registration order (scheduler.group_ids).
    reg

laneVars == <<lanePhase, cur>>
passVars == <<fairQ, contQ, cursor, visitSeq, prioRem, fbChecked, steps,
              attempts, contLimit, passAttempted, passProgressed,
              fairVisited, productive, scratch>>
coreVars == <<term, durTerm, accTerm, last, accIdx, durSet, stable, commit,
              applying, front, pend>>
ioVars == <<outQ, confSent, applyQ, appliedLog, raftConf, confApplies, cand>>
quarVars == <<over, permits, quar, qr, seen, resumed, nextInc, expiries,
              denials, lastCross>>
vars == <<laneVars, passVars, coreVars, ioVars, quarVars, reg>>

-----------------------------------------------------------------------------
\* Derived state.

Locked == \E l \in AllLanes : lanePhase[l] # "idle"
Quarantined(g) == quar[g] # 0

\* nextCommittedEntriesMaxAllow(.., allow_unstable = false): committed
\* entries are released only up to the index the core knows is stable.
\* The synchronous path (raft.ready(), no async writes) releases committed
\* entries that are still unstable; they are persisted earlier in the same
\* step (SyncCross), before apply.
CommittedHi(g) ==
    IF BuggyApplyUnstableEntries \/ SyncPersist THEN commit[g]
    ELSE Min(commit[g], stable[g])
RdChi(g) == Max(applying[g], CommittedHi(g))
ReqP(g) == last[g] > accIdx[g] \/ term[g] # accTerm[g]
HasCommitted(g) == RdChi(g) > applying[g]
HasReady(g) == g = HotGroup \/ ReqP(g) \/ front[g] # {} \/ HasCommitted(g)
ConfHit(g) == g = ConfGroup /\ applying[g] < ConfIdx /\ ConfIdx <= RdChi(g)
\* Replication to the added peer; its term plays no role here.
ConfMsg(g) == [ty |-> "append", tm |-> 1, i |-> ConfIdx]
ConfAt(i) == IF ConfGroup # 0 /\ i >= ConfIdx THEN "new" ELSE "old"

DurPrefix(g) ==
    CHOOSE k \in 0..MaxIndex :
        /\ \A i \in 1..k : i \in durSet[g]
        /\ (k = MaxIndex \/ (k + 1) \notin durSet[g])

PendingOps == UNION {{<<g, p>> : p \in pend[g]} : g \in Groups}
ReadyBatches == Cardinality({k \in DOMAIN outQ : outQ[k].k = "ready"})
OutAdmits == ReadyBatches < CapOut \/ outQ = <<>>
ApplyAdmits == Len(applyQ) < CapApply \/ applyQ = <<>>
Readmit(p) == (p.msgs = {} \/ OutAdmits) /\ (p.chi <= p.clo \/ ApplyAdmits)

Work(g) == HasReady(g) \/ pend[g] # {}

-----------------------------------------------------------------------------
\* Scheduler queue operations (scheduler.zig).

Registered(g) == g \in Range(reg)

\* enqueueReady(.fair): quiesced, already-queued and unregistered groups are
\* skipped.
Hint(g) ==
    IF Quarantined(g) \/ g \in Range(fairQ) \/ ~Registered(g) THEN fairQ
    ELSE Append(fairQ, g)

\* deferReady: unlink continuation, enqueue fair.
DeferQ(g) ==
    IF BuggyDeniedContinuation
    THEN [f |-> fairQ,
          c |-> IF g \in Range(contQ) \/ Quarantined(g) THEN contQ ELSE Append(contQ, g)]
    ELSE [f |-> Hint(g), c |-> Remove(contQ, g)]

\* completeReady(has_more): unlink both, enqueue continuation if has_more.
CompleteQ(g, more) ==
    IF more /\ BuggyContinuationPreemptsFair
    THEN [f |-> <<g>> \o Remove(fairQ, g), c |-> Remove(contQ, g)]
    ELSE [f |-> Remove(fairQ, g),
          c |-> IF more THEN Append(Remove(contQ, g), g) ELSE Remove(contQ, g)]

PrioSkip(h, vis) == (Quarantined(h) /\ ~BuggyIgnoreQuiesced) \/ h \in vis
FallbackSkip(h, vis) ==
    (Quarantined(h) /\ ~BuggyIgnoreQuiesced) \/ (h \in vis /\ ~BuggyRepeatHot)

\* nextReadyGroup, priority part: pops at most priority_remaining hints.
RECURSIVE PopPrio(_, _, _)
PopPrio(q, rem, vis) ==
    IF rem = 0 \/ q = <<>> THEN [g |-> 0, q |-> q, rem |-> 0]
    ELSE IF PrioSkip(Head(q), vis) THEN PopPrio(Tail(q), rem - 1, vis)
    ELSE [g |-> Head(q), q |-> Tail(q), rem |-> rem - 1]

\* nextReadyGroup, fallback part (fair passes only): one probe per registered
\* group. The cursor is a 0-based position in reg (scheduler.ready_cursor).
RECURSIVE Fallback(_, _, _)
Fallback(c, checked, vis) ==
    IF checked >= Len(reg) THEN [g |-> 0, cursor |-> c, checked |-> checked]
    ELSE LET h == reg[c + 1]
             nc == (c + 1) % Len(reg)
         IN IF FallbackSkip(h, vis) THEN Fallback(nc, checked + 1, vis)
            ELSE [g |-> h, cursor |-> nc, checked |-> checked + 1]

NextFair ==
    LET p == PopPrio(fairQ, prioRem, Range(visitSeq)) IN
    IF p.g # 0
    THEN [g |-> p.g, q |-> p.q, rem |-> p.rem, cursor |-> cursor, checked |-> fbChecked]
    ELSE LET f == Fallback(cursor, fbChecked, Range(visitSeq)) IN
         [g |-> f.g, q |-> p.q, rem |-> 0, cursor |-> f.cursor, checked |-> f.checked]

\* tickGroup -> noteReady for every active group with Ready work.
RECURSIVE TickFold(_, _)
TickFold(q, k) ==
    IF k > Len(reg) THEN q
    ELSE LET g == reg[k] IN
         TickFold(IF HasReady(g) /\ ~Quarantined(g) /\ g \notin Range(q)
                  THEN Append(q, g) ELSE q, k + 1)

\* quiesceOversizedReadyGroups -> scheduler.quarantineGroup. Only BigGroup
\* can be oversized, so a pass records at most one entry.
QEntry == IF scratch = {} THEN <<0, "none">> ELSE CHOOSE e \in scratch : TRUE
QG == QEntry[1]
QR == QEntry[2]
QNew == QG # 0 /\ (quar[QG] = 0 \/ qr[QG] # QR)
ApplyQuarantine ==
    /\ quar' = IF QG = 0 THEN quar ELSE [quar EXCEPT ![QG] = IF QNew THEN nextInc ELSE @]
    /\ qr' = IF QG = 0 THEN qr ELSE [qr EXCEPT ![QG] = QR]
    /\ nextInc' = IF QNew THEN Min(nextInc + 1, MaxInc) ELSE nextInc
    /\ scratch' = {}
QRemove(s) == IF QG = 0 THEN s ELSE Remove(s, QG)

-----------------------------------------------------------------------------
Init ==
    /\ lanePhase = [l \in AllLanes |-> "idle"]
    /\ cur = [l \in AllLanes |-> 0]
    /\ fairQ = <<>> /\ contQ = <<>> /\ cursor = 0 /\ visitSeq = <<>>
    /\ prioRem = 0 /\ fbChecked = 0 /\ steps = 0 /\ attempts = 0
    /\ contLimit = 0 /\ passAttempted = FALSE /\ passProgressed = FALSE
    /\ fairVisited = {} /\ productive = {} /\ scratch = {}
    /\ term = [g \in Groups |-> 1]
    /\ durTerm = [g \in Groups |-> 1]
    /\ accTerm = [g \in Groups |-> 1]
    /\ last = [g \in Groups |-> 0]
    /\ accIdx = [g \in Groups |-> 0]
    /\ durSet = [g \in Groups |-> {}]
    /\ stable = [g \in Groups |-> 0]
    /\ commit = [g \in Groups |-> 0]
    /\ applying = [g \in Groups |-> 0]
    /\ front = [g \in Groups |-> {}]
    /\ pend = [g \in Groups |-> {}]
    /\ outQ = <<>> /\ confSent = FALSE /\ applyQ = <<>>
    /\ appliedLog = [g \in Groups |-> <<>>]
    /\ raftConf = [g \in Groups |-> "old"]
    /\ confApplies = [g \in Groups |-> 0]
    /\ cand = [idx |-> 0, conf |-> "old"]
    /\ over = [g \in Groups |-> {}]
    /\ permits = [g \in Groups |-> {}]
    /\ quar = [g \in Groups |-> 0]
    /\ qr = [g \in Groups |-> "none"]
    /\ seen = [g \in Groups |-> 0]
    /\ resumed = [g \in Groups |-> <<0, 0>>]
    /\ nextInc = 1 /\ expiries = 0 /\ denials = 0
    /\ lastCross = [g \in Groups |-> [over |-> {}, used |-> {}]]
    /\ reg = IF DynamicGroups THEN <<>> ELSE [i \in 1..N |-> i]

-----------------------------------------------------------------------------
\* Lane rounds: runRound (cadence lane: ticks, then drain) and
\* runProgressRound (request lane: drain only), serialized by the mutex.

BeginRound(l) ==
    /\ l \in Lanes
    /\ lanePhase[l] = "idle"
    /\ ~Locked \/ (BuggyUnlockedProgress /\ l = "request")
    /\ LET q == IF l = "cadence" THEN TickFold(fairQ, 1) ELSE fairQ IN
         /\ fairQ' = q
         /\ prioRem' = Len(q)
    /\ lanePhase' = [lanePhase EXCEPT ![l] = "fair"]
    /\ visitSeq' = <<>> /\ fbChecked' = 0 /\ steps' = 0 /\ attempts' = 0
    /\ productive' = {} /\ scratch' = {} /\ fairVisited' = {} /\ contLimit' = 0
    /\ passAttempted' = FALSE /\ passProgressed' = FALSE
    /\ UNCHANGED <<cur, contQ, cursor, coreVars, ioVars, quarVars, reg>>

FairLoopOK == attempts < Len(reg) /\ (steps < MaxReadySteps \/ BuggyOverBudget)

FairPick(l) ==
    /\ lanePhase[l] = "fair" /\ cur[l] = 0
    /\ FairLoopOK
    /\ LET r == NextFair IN
         /\ r.g # 0
         /\ cur' = [cur EXCEPT ![l] = r.g]
         /\ fairQ' = r.q /\ prioRem' = r.rem
         /\ cursor' = r.cursor /\ fbChecked' = r.checked
         /\ visitSeq' = Append(visitSeq, r.g)
    /\ attempts' = attempts + 1
    /\ UNCHANGED <<lanePhase, contQ, steps, contLimit, passAttempted,
                   passProgressed, fairVisited, productive, scratch,
                   coreVars, ioVars, quarVars, reg>>

\* End of the fair pass: quarantine oversized groups, then either start a
\* continuation pass (budget left, something advanced, hints queued) or flush.
FairEnd(l) ==
    /\ lanePhase[l] = "fair" /\ cur[l] = 0
    /\ LET loop == FairLoopOK
           r == NextFair
           early == BuggyEarlyContinuation /\ contQ # <<>> /\ steps > 0
           fq == QRemove(IF loop /\ r.g = 0 THEN r.q ELSE fairQ)
           cq == QRemove(contQ)
           limit == IF steps < MaxReadySteps THEN MaxReadySteps - steps ELSE 0
           goCont == steps > 0 /\ limit > 0 /\ cq # <<>>
       IN /\ ~loop \/ r.g = 0 \/ early
          /\ fairQ' = fq /\ contQ' = cq
          /\ cursor' = IF loop /\ r.g = 0 THEN r.cursor ELSE cursor
          /\ fbChecked' = IF loop /\ r.g = 0 THEN r.checked ELSE fbChecked
          /\ fairVisited' = Range(visitSeq)
          /\ lanePhase' = [lanePhase EXCEPT ![l] = IF goCont THEN "cont" ELSE "flush"]
          /\ visitSeq' = IF goCont THEN <<>> ELSE visitSeq
          /\ prioRem' = IF goCont THEN Len(cq) ELSE 0
          /\ attempts' = IF goCont THEN 0 ELSE attempts
          /\ contLimit' = limit
          /\ passAttempted' = FALSE /\ passProgressed' = FALSE
    /\ ApplyQuarantine
    /\ UNCHANGED <<cur, steps, productive, coreVars, ioVars, over, permits,
                   seen, resumed, expiries, denials, lastCross, reg>>

ContLoopOK == (steps < MaxReadySteps \/ BuggyOverBudget) /\ attempts < contLimit

ContPick(l) ==
    /\ lanePhase[l] = "cont" /\ cur[l] = 0
    /\ ContLoopOK
    /\ LET r == PopPrio(contQ, prioRem, Range(visitSeq)) IN
         /\ r.g # 0
         /\ cur' = [cur EXCEPT ![l] = r.g]
         /\ contQ' = r.q /\ prioRem' = r.rem
         /\ visitSeq' = Append(visitSeq, r.g)
    /\ attempts' = attempts + 1
    /\ passAttempted' = TRUE
    /\ UNCHANGED <<lanePhase, fairQ, cursor, fbChecked, steps, contLimit,
                   passProgressed, fairVisited, productive, scratch,
                   coreVars, ioVars, quarVars, reg>>

ContEnd(l) ==
    /\ lanePhase[l] = "cont" /\ cur[l] = 0
    /\ LET loop == ContLoopOK
           r == PopPrio(contQ, prioRem, Range(visitSeq))
           cq == QRemove(IF loop THEN r.q ELSE contQ)
           again == /\ passAttempted /\ passProgressed
                    /\ steps > 0 /\ steps < MaxReadySteps
                    /\ attempts < contLimit /\ cq # <<>>
       IN /\ ~loop \/ r.g = 0
          /\ contQ' = cq
          /\ fairQ' = QRemove(fairQ)
          /\ lanePhase' = [lanePhase EXCEPT ![l] = IF again THEN "cont" ELSE "flush"]
          /\ visitSeq' = IF again THEN <<>> ELSE visitSeq
          /\ prioRem' = IF again THEN Len(cq) ELSE 0
          /\ passAttempted' = FALSE /\ passProgressed' = FALSE
    /\ ApplyQuarantine
    /\ UNCHANGED <<cur, cursor, fbChecked, steps, attempts, contLimit,
                   fairVisited, productive, coreVars, ioVars, over, permits,
                   seen, resumed, expiries, denials, lastCross, reg>>

\* flushPendingTransport: the outbox leaves the host (the transport accepts
\* everything; refusal is omitted). The pass locals die with the round.
Flush(l) ==
    /\ lanePhase[l] = "flush" /\ cur[l] = 0
    /\ confSent' = (confSent \/ \E k \in DOMAIN outQ :
                       outQ[k].g = ConfGroup /\ \E m \in outQ[k].ms : m.ty = "append")
    /\ outQ' = <<>>
    /\ lanePhase' = [lanePhase EXCEPT ![l] = "idle"]
    /\ visitSeq' = <<>> /\ prioRem' = 0 /\ fbChecked' = 0 /\ steps' = 0
    /\ attempts' = 0 /\ contLimit' = 0 /\ passAttempted' = FALSE
    /\ passProgressed' = FALSE /\ fairVisited' = {} /\ productive' = {}
    /\ UNCHANGED <<cur, fairQ, contQ, cursor, scratch, coreVars, applyQ,
                   appliedLog, raftConf, confApplies, cand, quarVars, reg>>

-----------------------------------------------------------------------------
\* processReadyIntoOutbox for the group the lane picked. One atomic step: it
\* runs entirely under the mutex; only I/O completion and the apply worker
\* run concurrently with it.

Bookkeep(l, g, processed) ==
    /\ cur' = [cur EXCEPT ![l] = 0]
    /\ steps' = IF processed THEN steps + 1 ELSE steps
    /\ productive' = IF processed THEN productive \cup {g} ELSE productive
    /\ passProgressed' = (passProgressed \/ processed)

ProcUnchanged ==
    UNCHANGED <<lanePhase, cursor, visitSeq, prioRem, fbChecked, attempts,
                contLimit, passAttempted, fairVisited,
                term, durTerm, last, durSet, commit, confSent, appliedLog, cand,
                quar, qr, seen, resumed, nextInc, expiries, reg>>

Task(g, lo, hi, conf) == [g |-> g, lo |-> lo, hi |-> hi, conf |-> conf]
Batch(g, k, ms) == [g |-> g, k |-> k, ms |-> ms]

\* Completed write, re-admitted: operation.complete + handleAsyncReady.
\* handleLocalStorageAppend steps storage_append_response (stable index),
\* releases the retained responses, enqueues apply; completeReady(true).
Complete(l, g, p) ==
    /\ pend' = [pend EXCEPT ![g] = @ \ {p}]
    /\ stable' = [stable EXCEPT ![g] = Max(@, p.hi)]
    /\ applyQ' = IF p.chi > p.clo /\ ~BuggyApplyAtAccept
                 THEN Append(applyQ, Task(g, p.clo, p.chi, raftConf[g])) ELSE applyQ
    /\ outQ' = IF p.msgs # {} THEN Append(outQ, Batch(g, "ready", p.msgs)) ELSE outQ
    /\ LET q == CompleteQ(g, TRUE) IN fairQ' = q.f /\ contQ' = q.c
    /\ Bookkeep(l, g, TRUE)
    /\ UNCHANGED <<scratch, accTerm, accIdx, applying, front, raftConf,
                   confApplies, over, permits, denials, lastCross>>
    /\ ProcUnchanged

\* I/O still running, or completed but not re-admitted: release only
\* durability-independent control traffic, then deferReady.
WaitTake(g, p, m) ==
    /\ m.ty = "hb"
    /\ BuggyHeartbeatAnyTerm \/ (m.tm = p.durT /\ term[g] = p.durT)

Wait(l, g, p) ==
    LET hbs == {m \in front[g] : WaitTake(g, p, m)} IN
    /\ front' = [front EXCEPT ![g] = @ \ hbs]
    /\ outQ' = IF hbs # {} THEN Append(outQ, Batch(g, "ctl", hbs)) ELSE outQ
    /\ LET q == DeferQ(g) IN fairQ' = q.f /\ contQ' = q.c
    /\ Bookkeep(l, g, hbs # {})
    /\ UNCHANGED <<scratch, accTerm, accIdx, stable, applying, pend,
                   applyQ, raftConf, confApplies, over, permits, denials,
                   lastCross>>
    /\ ProcUnchanged

\* Mutant only: hand the retained committed entries to apply, then find the
\* outbound queue full and keep the write pending for a later retry.
Partial(l, g, p) ==
    /\ applyQ' = Append(applyQ, Task(g, p.clo, p.chi, raftConf[g]))
    /\ LET q == DeferQ(g) IN fairQ' = q.f /\ contQ' = q.c
    /\ Bookkeep(l, g, FALSE)
    /\ UNCHANGED <<scratch, accTerm, accIdx, stable, applying, front, 
                   pend, outQ, raftConf, confApplies, over, permits, denials,
                   lastCross>>
    /\ ProcUnchanged

ProcessPending(l, g) ==
    /\ pend[g] # {}
    /\ \E p \in pend[g] :
         LET rdm == Readmit(p) \/ BuggySkipReadmission
             partial == BuggyPartialCompletion /\ p.done /\ ~rdm
                        /\ p.chi > p.clo /\ ApplyAdmits
         IN IF p.done /\ rdm THEN Complete(l, g, p)
            ELSE IF partial THEN Partial(l, g, p)
            ELSE Wait(l, g, p)

NoReady(l, g) ==
    /\ LET q == CompleteQ(g, FALSE) IN fairQ' = q.f /\ contQ' = q.c
    /\ Bookkeep(l, g, FALSE)
    /\ UNCHANGED <<scratch, accTerm, accIdx, stable, applying, front, 
                   pend, outQ, applyQ, raftConf, confApplies, over, permits,
                   denials, lastCross>>
    /\ ProcUnchanged

\* A hard ceiling: record the group for quarantine after the pass. The Ready
\* stays unprepared in Raft (prepareReady does not consume it).
Oversize(l, g, r) ==
    /\ scratch' = scratch \cup {<<g, r>>}
    /\ IF BuggyDropOversized
       THEN /\ accIdx' = [accIdx EXCEPT ![g] = last[g]]
            /\ accTerm' = [accTerm EXCEPT ![g] = term[g]]
            /\ applying' = [applying EXCEPT ![g] = RdChi(g)]
            /\ front' = [front EXCEPT ![g] = {}]
            /\ over' = [over EXCEPT ![g] = {}]
       ELSE UNCHANGED <<accIdx, accTerm, applying, front, over>>
    /\ Bookkeep(l, g, FALSE)
    /\ UNCHANGED <<fairQ, contQ, stable, pend, outQ, applyQ, raftConf,
                   confApplies, permits, denials, lastCross>>
    /\ ProcUnchanged

\* An admission gate denied the Ready: deferReady, Ready untouched.
Defer(l, g, denied) ==
    LET acc == BuggyAcceptBeforeAdmission
        conf == BuggyApplyConfBeforeAdmission /\ ConfHit(g)
    IN
    /\ LET q == DeferQ(g) IN fairQ' = q.f /\ contQ' = q.c
    /\ denials' = IF denied THEN denials + 1 ELSE denials
    /\ accIdx' = IF acc THEN [accIdx EXCEPT ![g] = last[g]] ELSE accIdx
    /\ accTerm' = IF acc THEN [accTerm EXCEPT ![g] = term[g]] ELSE accTerm
    /\ applying' = IF acc THEN [applying EXCEPT ![g] = RdChi(g)] ELSE applying
    /\ over' = IF acc THEN [over EXCEPT ![g] = {}] ELSE over
    /\ front' = [front EXCEPT ![g] = (IF acc THEN {} ELSE @)
                                     \cup (IF conf THEN {ConfMsg(g)} ELSE {})]
    /\ raftConf' = IF conf THEN [raftConf EXCEPT ![g] = "new"] ELSE raftConf
    /\ confApplies' = IF conf THEN [confApplies EXCEPT ![g] = @ + 1] ELSE confApplies
    /\ Bookkeep(l, g, FALSE)
    /\ UNCHANGED <<scratch, stable, pend, outQ, applyQ, permits, lastCross>>
    /\ ProcUnchanged

\* Every gate passed: crossIrreversibleBoundary (spend the permits involved),
\* applyCommittedConfChanges, then begin_ready (write pending, deferReady)
\* or, for a Ready with nothing to persist, apply + send now.
Cross(l, g) ==
    LET used == over[g] \cap permits[g]
        hit == ConfHit(g)
        newConf == IF hit THEN "new" ELSE raftConf[g]
        chi == RdChi(g)
        msgs == front[g]
        frontConf == IF hit THEN front[g] \cup {ConfMsg(g)} ELSE front[g]
        frontAfter == IF BuggyAliasMessages /\ hit THEN {} ELSE frontConf \ msgs
        task == Task(g, applying[g], chi, newConf)
        more == g = HotGroup \/ frontAfter # {}
        op == [lo |-> accIdx[g] + 1, hi |-> last[g], tm |-> term[g],
               durT |-> durTerm[g],
               msgs |-> IF BuggySendBeforeDurable THEN {} ELSE msgs,
               clo |-> applying[g], chi |-> chi, done |-> FALSE]
    IN
    /\ permits' = IF BuggyPermitReuse THEN permits
                  ELSE [permits EXCEPT ![g] = @ \ used]
    /\ lastCross' = [lastCross EXCEPT ![g] = [over |-> over[g], used |-> used]]
    /\ over' = [over EXCEPT ![g] = {}]
    /\ raftConf' = [raftConf EXCEPT ![g] = newConf]
    /\ confApplies' = IF hit THEN [confApplies EXCEPT ![g] = @ + 1] ELSE confApplies
    /\ front' = [front EXCEPT ![g] = frontAfter]
    /\ accIdx' = [accIdx EXCEPT ![g] = last[g]]
    /\ accTerm' = [accTerm EXCEPT ![g] = term[g]]
    /\ applying' = [applying EXCEPT ![g] = chi]
    /\ IF ReqP(g)
       THEN /\ pend' = [pend EXCEPT ![g] = @ \cup {op}]
            /\ outQ' = IF BuggySendBeforeDurable /\ msgs # {}
                       THEN Append(outQ, Batch(g, "ready", msgs)) ELSE outQ
            /\ applyQ' = IF BuggyApplyAtAccept /\ chi > applying[g]
                         THEN Append(applyQ, task) ELSE applyQ
            /\ LET q == DeferQ(g) IN fairQ' = q.f /\ contQ' = q.c
       ELSE /\ applyQ' = IF chi > applying[g] THEN Append(applyQ, task) ELSE applyQ
            /\ outQ' = IF msgs # {} THEN Append(outQ, Batch(g, "ready", msgs)) ELSE outQ
            /\ LET q == CompleteQ(g, more) IN fairQ' = q.f /\ contQ' = q.c
            /\ UNCHANGED pend
    /\ Bookkeep(l, g, TRUE)
    /\ UNCHANGED <<scratch, stable, denials>>
    /\ ProcUnchanged

\* SyncPersist: no begin_ready hook (persist_batch == null and no async
\* storage), so processReadyIntoOutbox persists the Ready inline
\* (persistReady), then enqueues apply, queues the messages and advances Raft
\* in the same step: the Ready is durable before anything leaves the host.
SyncCross(l, g) ==
    LET used == over[g] \cap permits[g]
        hit == ConfHit(g)
        newConf == IF hit THEN "new" ELSE raftConf[g]
        chi == RdChi(g)
        msgs == front[g]
        frontConf == IF hit THEN front[g] \cup {ConfMsg(g)} ELSE front[g]
        frontAfter == IF BuggyAliasMessages /\ hit THEN {} ELSE frontConf \ msgs
        task == Task(g, applying[g], chi, newConf)
        more == g = HotGroup \/ frontAfter # {}
    IN
    /\ permits' = IF BuggyPermitReuse THEN permits
                  ELSE [permits EXCEPT ![g] = @ \ used]
    /\ lastCross' = [lastCross EXCEPT ![g] = [over |-> over[g], used |-> used]]
    /\ over' = [over EXCEPT ![g] = {}]
    /\ raftConf' = [raftConf EXCEPT ![g] = newConf]
    /\ confApplies' = IF hit THEN [confApplies EXCEPT ![g] = @ + 1] ELSE confApplies
    /\ front' = [front EXCEPT ![g] = frontAfter]
    /\ durSet' = [durSet EXCEPT ![g] = @ \cup ((accIdx[g] + 1)..last[g])]
    /\ durTerm' = [durTerm EXCEPT ![g] = Max(@, term[g])]
    /\ stable' = [stable EXCEPT ![g] = Max(@, last[g])]
    /\ accIdx' = [accIdx EXCEPT ![g] = last[g]]
    /\ accTerm' = [accTerm EXCEPT ![g] = term[g]]
    /\ applying' = [applying EXCEPT ![g] = chi]
    /\ applyQ' = IF chi > applying[g] THEN Append(applyQ, task) ELSE applyQ
    /\ outQ' = IF msgs # {} THEN Append(outQ, Batch(g, "ready", msgs)) ELSE outQ
    /\ LET q == CompleteQ(g, more) IN fairQ' = q.f /\ contQ' = q.c
    /\ Bookkeep(l, g, TRUE)
    /\ UNCHANGED <<scratch, denials, pend, lanePhase, cursor, visitSeq,
                   prioRem, fbChecked, attempts, contLimit, passAttempted,
                   fairVisited, term, last, commit, confSent, appliedLog, cand,
                   quar, qr, seen, resumed, nextInc, expiries, reg>>

G1(g) == "persist" \in over[g] /\ ReqP(g) /\ "persist" \notin permits[g]
G2(g) == ReqP(g) /\ Cardinality(PendingOps) >= MaxPendingIO
G4(g) == "outbound" \in over[g] /\ "outbound" \notin permits[g]
G5(g) == front[g] # {} /\ ~OutAdmits
G6(g) == "apply" \in over[g] /\ "apply" \notin permits[g] /\ ~BuggyIgnoreApplyCeiling
G7(g) == HasCommitted(g) /\ ~ApplyAdmits

ProcessFresh(l, g) ==
    /\ pend[g] = {} \/ BuggyPrepareWhilePending
    /\ \E deny \in BOOLEAN :
         /\ deny => denials < MaxDenials
         /\ IF ~HasReady(g) THEN NoReady(l, g)
            ELSE IF G1(g) THEN Oversize(l, g, "persist")
            ELSE IF G2(g) THEN Defer(l, g, FALSE)
            ELSE IF deny THEN Defer(l, g, TRUE)
            ELSE IF G4(g) THEN Oversize(l, g, "outbound")
            ELSE IF G5(g) THEN Defer(l, g, FALSE)
            ELSE IF G6(g) THEN Oversize(l, g, "apply")
            ELSE IF G7(g) THEN Defer(l, g, FALSE)
            ELSE IF SyncPersist THEN SyncCross(l, g)
            ELSE Cross(l, g)

Process(l) ==
    /\ lanePhase[l] \in {"fair", "cont"}
    /\ cur[l] # 0
    /\ ProcessPending(l, cur[l]) \/ ProcessFresh(l, cur[l])

-----------------------------------------------------------------------------
\* Out-of-band actors: the WAL I/O thread and the apply worker.

IoComplete(g) ==
    /\ \E p \in pend[g] :
         /\ ~p.done
         /\ pend' = [pend EXCEPT ![g] = (@ \ {p}) \cup {[p EXCEPT !.done = TRUE]}]
         /\ durSet' = [durSet EXCEPT ![g] = @ \cup (p.lo..p.hi)]
         /\ durTerm' = [durTerm EXCEPT ![g] = Max(@, p.tm)]
    /\ UNCHANGED <<laneVars, passVars, term, accTerm, last, accIdx, stable,
                   commit, applying, front, ioVars, quarVars, reg>>

ApplyWorker ==
    /\ applyQ # <<>>
    /\ LET t == Head(applyQ)
           recs == [k \in 1..(t.hi - t.lo) |->
                      [i |-> t.lo + k, dur |-> (t.lo + k) \in durSet[t.g],
                       cmt |-> t.lo + k <= commit[t.g]]]
       IN /\ appliedLog' = [appliedLog EXCEPT ![t.g] = @ \o recs]
          /\ cand' = IF t.g = ConfGroup
                     THEN [idx |-> t.hi,
                           conf |-> IF BuggyUseLiveMembership THEN raftConf[t.g] ELSE t.conf]
                     ELSE cand
    /\ applyQ' = Tail(applyQ)
    /\ UNCHANGED <<laneVars, passVars, coreVars, outQ, confSent, raftConf,
                   confApplies, quarVars, reg>>

-----------------------------------------------------------------------------
\* The Raft core as an environment. Inbound traffic and proposals run under
\* the mutex and are rejected while the group is quarantined; each one
\* notes activity (a fair hint).

EnvOK(g) == ~Locked /\ ~Quarantined(g) /\ Registered(g)

EnvUnchanged ==
    UNCHANGED <<laneVars, contQ, cursor, visitSeq, prioRem, fbChecked, steps,
                attempts, contLimit, passAttempted, passProgressed,
                fairVisited, productive, scratch, durTerm, accTerm, accIdx,
                durSet, stable, applying, pend, ioVars, qr, quar, seen,
                resumed, nextInc, expiries, denials, lastCross, reg>>

\* tickGroup: no new election while the pending write has not made the
\* current term/vote durable.
Campaign(g) ==
    /\ g \in CampaignGroups /\ EnvOK(g) /\ term[g] < MaxTerm
    /\ \A p \in pend[g] : term[g] = p.durT
    /\ LET m == [ty |-> "vote", tm |-> term[g] + 1, i |-> 0] IN
         /\ term' = [term EXCEPT ![g] = @ + 1]
         /\ front' = [front EXCEPT ![g] = @ \cup {m}]
    /\ fairQ' = Hint(g)
    /\ UNCHANGED <<last, commit, over, permits>>
    /\ EnvUnchanged

Heartbeat(g) ==
    /\ g \in HeartbeatGroups /\ EnvOK(g)
    /\ LET m == [ty |-> "hb", tm |-> term[g], i |-> 0] IN
         /\ m \notin front[g]
         /\ front' = [front EXCEPT ![g] = @ \cup {m}]
    /\ fairQ' = Hint(g)
    /\ UNCHANGED <<term, last, commit, over, permits>>
    /\ EnvUnchanged

AppendEntry(g) ==
    /\ EnvOK(g) /\ last[g] < MaxIndex
    /\ LET m == [ty |-> "appResp", tm |-> term[g], i |-> last[g] + 1] IN
         /\ last' = [last EXCEPT ![g] = @ + 1]
         /\ front' = [front EXCEPT ![g] = @ \cup {m}]
    /\ fairQ' = Hint(g)
    /\ UNCHANGED <<term, commit>>
    /\ EnvUnchanged

ReceiveAppend(g) ==
    /\ g \in AppendGroups
    /\ AppendEntry(g)
    /\ UNCHANGED <<over, permits>>

\* An entry larger than a ceiling. A changed observed size also invalidates
\* that reason's permit (recoveryPermitAllows requires an exact match).
GrowOversize(g, r) ==
    /\ g = BigGroup /\ r \in OversizeReasons
    /\ AppendEntry(g)
    /\ over' = [over EXCEPT ![g] = @ \cup {r}]
    /\ permits' = [permits EXCEPT ![g] = @ \ {r}]

Commit(g) ==
    /\ g \in AppendGroups \cup {BigGroup}
    /\ EnvOK(g) /\ commit[g] < last[g]
    /\ commit' = [commit EXCEPT ![g] = @ + 1]
    /\ fairQ' = Hint(g)
    /\ UNCHANGED <<term, last, front, over, permits>>
    /\ EnvUnchanged

\* ActivityHints: inbound traffic, proposals and other activity note a fair
\* hint (activityDisposition -> noteActivity) even when they leave the group
\* without Ready work.
Touch(g) ==
    /\ ActivityHints /\ EnvOK(g)
    /\ fairQ' = Hint(g)
    /\ UNCHANGED <<term, last, commit, front, over, permits>>
    /\ EnvUnchanged

-----------------------------------------------------------------------------
\* DynamicGroups: addGroup / removeGroup (MultiRaft, scheduler register /
\* unregister), between rounds. A new incarnation recovers term t, the stable
\* log up to s and the commit and applied indexes c and a from storage.
AddGroup(g, t, s, c, a) ==
    /\ DynamicGroups /\ ~Locked /\ ~Registered(g)
    /\ a <= c /\ c <= s
    /\ reg' = Append(reg, g)
    /\ term' = [term EXCEPT ![g] = t]
    /\ durTerm' = [durTerm EXCEPT ![g] = t]
    /\ accTerm' = [accTerm EXCEPT ![g] = t]
    /\ last' = [last EXCEPT ![g] = s]
    /\ accIdx' = [accIdx EXCEPT ![g] = s]
    /\ durSet' = [durSet EXCEPT ![g] = 1..s]
    /\ stable' = [stable EXCEPT ![g] = s]
    /\ commit' = [commit EXCEPT ![g] = c]
    /\ applying' = [applying EXCEPT ![g] = a]
    /\ front' = [front EXCEPT ![g] = {}]
    /\ pend' = [pend EXCEPT ![g] = {}]
    /\ appliedLog' = [appliedLog EXCEPT ![g] = [k \in 1..a |->
                         [i |-> k, dur |-> TRUE, cmt |-> TRUE]]]
    /\ raftConf' = [raftConf EXCEPT ![g] = ConfAt(a)]
    /\ confApplies' = [confApplies EXCEPT ![g] = 0]
    /\ UNCHANGED <<laneVars, passVars, outQ, confSent, applyQ, cand, quarVars>>

\* unregisterGroup: unlinks both queues, keeps the fallback cursor in range,
\* drops the group's pending apply tasks, persistence and permits.
RemoveGroup(g) ==
    /\ DynamicGroups /\ ~Locked /\ Registered(g)
    /\ LET r == Remove(reg, g) IN
         /\ reg' = r
         /\ cursor' = IF Len(r) = 0 THEN 0
                      ELSE IF cursor >= Len(r) THEN cursor % Len(r) ELSE cursor
    /\ fairQ' = Remove(fairQ, g)
    /\ contQ' = Remove(contQ, g)
    /\ applyQ' = SelectSeq(applyQ, LAMBDA t : t.g # g)
    /\ pend' = [pend EXCEPT ![g] = {}]
    /\ front' = [front EXCEPT ![g] = {}]
    /\ over' = [over EXCEPT ![g] = {}]
    /\ permits' = [permits EXCEPT ![g] = {}]
    /\ quar' = [quar EXCEPT ![g] = 0]
    /\ qr' = [qr EXCEPT ![g] = "none"]
    /\ UNCHANGED <<laneVars, visitSeq, prioRem, fbChecked, steps, attempts,
                   contLimit, passAttempted, passProgressed, fairVisited,
                   productive, scratch, term, durTerm, accTerm, last, accIdx,
                   durSet, stable, commit, applying, outQ, confSent, appliedLog,
                   raftConf, confApplies, cand, seen, resumed, nextInc,
                   expiries, denials, lastCross>>

-----------------------------------------------------------------------------
\* Operator: listQuarantines and resumeQuarantinedGroup (under the mutex).

List(g) ==
    /\ ~Locked /\ Quarantined(g) /\ seen[g] # quar[g]
    /\ seen' = [seen EXCEPT ![g] = quar[g]]
    /\ UNCHANGED <<laneVars, passVars, coreVars, ioVars, over, permits, quar,
                   qr, resumed, nextInc, expiries, denials, lastCross, reg>>

\* The incident fence rejects a resume naming an older incident. Resuming
\* grants a one-shot permit for the quarantine reason and unquiesces the
\* group without a hint; the fallback scan or the next tick finds it.
Resume(g) ==
    /\ ~Locked /\ Quarantined(g) /\ seen[g] # 0
    /\ seen[g] = quar[g] \/ BuggyStaleResume
    /\ permits' = IF BuggyResumeWithoutPermit THEN permits
                  ELSE [permits EXCEPT ![g] = @ \cup {qr[g]}]
    /\ resumed' = [resumed EXCEPT ![g] = <<quar[g], seen[g]>>]
    /\ quar' = [quar EXCEPT ![g] = 0]
    /\ qr' = [qr EXCEPT ![g] = "none"]
    /\ UNCHANGED <<laneVars, passVars, coreVars, ioVars, over, seen, nextInc,
                   expiries, denials, lastCross, reg>>

ExpirePermit(g) ==
    /\ expiries < MaxExpiries
    /\ \E r \in permits[g] : permits' = [permits EXCEPT ![g] = @ \ {r}]
    /\ expiries' = expiries + 1
    /\ UNCHANGED <<laneVars, passVars, coreVars, ioVars, over, quar, qr, seen,
                   resumed, nextInc, denials, lastCross, reg>>

-----------------------------------------------------------------------------
Next ==
    \/ \E l \in AllLanes :
         \/ BeginRound(l) \/ FairPick(l) \/ FairEnd(l) \/ ContPick(l)
         \/ ContEnd(l) \/ Process(l) \/ Flush(l)
    \/ ApplyWorker
    \/ \E g \in Groups :
         \/ IoComplete(g) \/ Campaign(g) \/ Heartbeat(g) \/ ReceiveAppend(g)
         \/ Commit(g) \/ List(g) \/ Resume(g) \/ ExpirePermit(g)
         \/ \E r \in Reasons : GrowOversize(g, r)
         \/ Touch(g) \/ AddGroup(g, 1, 0, 0, 0) \/ RemoveGroup(g)

Spec == Init /\ [][Next]_vars

FairSpec ==
    /\ Spec
    /\ WF_vars(BeginRound("cadence"))
    /\ \A l \in Lanes :
         /\ WF_vars(FairPick(l)) /\ WF_vars(FairEnd(l))
         /\ WF_vars(ContPick(l)) /\ WF_vars(ContEnd(l))
         /\ WF_vars(Process(l)) /\ WF_vars(Flush(l))
    /\ WF_vars(ApplyWorker)
    \* The operator needs the mutex between rounds, so it is only
    \* intermittently enabled: strong fairness (the mutex is not starved).
    /\ \A g \in Groups :
         WF_vars(IoComplete(g)) /\ SF_vars(List(g)) /\ SF_vars(Resume(g))

-----------------------------------------------------------------------------
\* Invariants.

TypeOK ==
    /\ lanePhase \in [AllLanes -> {"idle", "fair", "cont", "flush"}]
    /\ cur \in [AllLanes -> 0..N]
    /\ term \in [Groups -> 1..MaxTerm]
    /\ last \in [Groups -> 0..MaxIndex]
    /\ \A g \in Groups : accIdx[g] <= last[g] /\ commit[g] <= last[g]
                         /\ applying[g] <= commit[g]
    /\ nextInc < MaxInc

\* Scheduling.
NoDuplicateFairVisit ==
    \A i, j \in DOMAIN visitSeq : i # j => visitSeq[i] # visitSeq[j]

FairCoverageBeforeContinuation ==
    \A l \in AllLanes : lanePhase[l] = "cont" =>
        \A g \in Range(reg) : ~Quarantined(g) => g \in fairVisited

ContinuationRequiresProductiveAdvance ==
    \A l \in AllLanes : lanePhase[l] = "cont" => Range(contQ) \subseteq productive

ReadyStepBudgetBounded == steps <= MaxReadySteps

NoConcurrentGroupProcessing ==
    \A l1, l2 \in AllLanes : l1 # l2 => (cur[l1] = 0 \/ cur[l1] # cur[l2])

\* Durability. The outbox is what flushPendingTransport hands to the
\* transport; durability only grows, so checking every message while it sits
\* in the outbox checks it at the moment it leaves the host.
DurableMessagesBacked ==
    \A k \in DOMAIN outQ : \A m \in outQ[k].ms :
        /\ m.ty = "vote" => m.tm <= durTerm[outQ[k].g]
        /\ m.ty = "appResp" => m.i <= DurPrefix(outQ[k].g) /\ m.tm <= durTerm[outQ[k].g]

HeartbeatsCarryNoPendingPromise ==
    \A k \in DOMAIN outQ : \A m \in outQ[k].ms :
        m.ty = "hb" => m.tm <= durTerm[outQ[k].g]

AppliedInOrderOnce ==
    \A g \in Groups : \A k \in DOMAIN appliedLog[g] : appliedLog[g][k].i = k

ApplyRequiresCommitAndDurable ==
    \A g \in Groups : \A k \in DOMAIN appliedLog[g] :
        appliedLog[g][k].dur /\ appliedLog[g][k].cmt

ReadmissionBoundsQueues == ReadyBatches <= CapOut /\ Len(applyQ) <= CapApply

AcceptedReadyOwned ==
    \A g \in Groups : \A i \in 1..accIdx[g] :
        i \in durSet[g] \/ \E p \in pend[g] : p.lo <= i /\ i <= p.hi

\* Membership.
ConfChangeAppliedOnce == \A g \in Groups : confApplies[g] <= 1

\* The message a committed conf change emits after the Ready was prepared is
\* kept for the next Ready (acceptAsyncReady drops only the captured prefix).
\* A removed group's buffers are discarded with it; the property covers
\* registered groups.
ReadyMessagesPreserved ==
    \A g \in Groups : Registered(g) /\ confApplies[g] >= 1 =>
        \/ ConfMsg(g) \in front[g]
        \/ \E p \in pend[g] : ConfMsg(g) \in p.msgs
        \/ \E k \in DOMAIN outQ : outQ[k].g = g /\ ConfMsg(g) \in outQ[k].ms
        \/ confSent

SnapshotMembershipMatchesAppliedIndex == cand.conf = ConfAt(cand.idx)

\* Quarantine.
QuarantineFreezesGroup == \A l \in AllLanes : cur[l] # 0 => ~Quarantined(cur[l])

QuarantinedReadyRetained ==
    \A g \in Groups : Quarantined(g) => over[g] # {} /\ HasReady(g)

OversizedReadyNeedsPermit ==
    \A g \in Groups : lastCross[g].over \subseteq lastCross[g].used

ResumeFencedByIncident == \A g \in Groups : resumed[g][1] = resumed[g][2]

PermitsScopedToRetainedReady == \A g \in Groups : permits[g] \subseteq over[g]

-----------------------------------------------------------------------------
\* Liveness (under FairSpec).

ReadyGroupEventuallyServed ==
    \A g \in Groups \ {HotGroup} :
        (Work(g) /\ ~Quarantined(g)) ~> (~Work(g) \/ Quarantined(g))

QuarantineEventuallyRecovers ==
    \A g \in Groups \cap {BigGroup} :
        Quarantined(g) ~> (~Quarantined(g) /\ over[g] = {})


=============================================================================
