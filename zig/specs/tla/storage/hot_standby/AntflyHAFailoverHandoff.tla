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

------------------------- MODULE AntflyHAFailoverHandoff -------------------------
(*
  Hot-standby failover handoff: Kubernetes Lease write authority, old-primary
  watchdog self-fence, public_gate_state publication, and acknowledged-write
  preservation across promotion. One old primary ("old"), the standby that
  receives the Lease ("cand"), and one more standby ("other").

  CODE ANCHORS (zig/pkg/antfly/src unless noted)
  - storage/hot_standby/kubernetes_lease_watchdog.zig
      Watchdog.observe (holder_changed / lease_expired / pending_authority /
      authorized / grace / api_unreachable branches; strictly newer renewal;
      local_deadline_ns = monotonic_ns + min(grace_ns, renew + duration -
      realtime_ns)), Watchdog.noteAPIFailure, Watchdog.latch, Decision,
      FenceReason, max_future_renew_skew_ns, error.LeaseGraceExceedsDuration.
  - standalone/runtime.zig  RuntimeLeaseWatchdog.poll (monotonic and realtime
      sampled AFTER fetchLeaseAlloc returns; hot_standby_lease_request_timeout_ms,
      hot_standby_lease_poll_interval_ns), RuntimeLeaseWatchdog.applyDecision
      (.authorized -> publishExternalAuthorityUntil(local_deadline_ns);
      .fence -> acquireExclusive(mutation barrier), then
      publishExternalAuthority(false) + publishPrimaryFence(true)).
  - storage/hot_standby/public_gate_state.zig  State.checkWriteWithHook
      (externalAuthorityGranted, generation check, role load, second
      generation check), beginPromotion, publishPrimary (generation fetchAdd,
      then configurePrimary), publishPrimaryFence (granted flag chooses
      primary vs transitioning; fenced is sticky), publishExternalAuthorityUntil
      (transitioning -> primary once a primary is configured),
      externalAuthorityGrantedAt (monotonic now < deadline).
  - data/runtime.zig  DataServer.openPromotedPrimaryFromStandbyIfReady
      (beginPromotion ... publishPrimary), hotStandbyPrimaryMirrorFor.
  - antfly-embedded/src/storage/db/mutation_commit.zig (shared mutation barrier
      + enforceReplicationWriteGate at admission) and commit_integration.zig
      waitForDurabilityAndAuthority (remote durability wait, then the final
      write-gate recheck under the transition mutex before success).
  - storage/hot_standby/db_commit.zig evaluateReplicationMirrorCommitGate,
      commit_gate.zig evaluate, primary.zig evaluateDurability (sync ack needs
      `required` eligible standbys at or beyond the LSN).
  - storage/hot_standby/standby.zig Standby.promote (PromotionRequiresForce when
      received/applied < required_lsn), fencing.zig Store.acquirePromotionFence
      (observed_lsn >= required_lsn unless force), operator.zig
      automaticPromotionStandby (candidate = Lease holder, lag vs observed
      primary current_lsn).
  - Operator side (Colony, outside this repo): ha_physical_fence.go
      haPhysicalIsolationWatchdogBarrierElapsed waits WatchdogMaxFenceLatencyMS
      (= the runtime grace) on the controller's monotonic clock, starting no
      earlier than the Lease transfer; haIsolatedPromotionBoundary sets
      required_lsn = max(target, last observed primary LSN, candidate applied).
      These are modeled as OPERATOR ASSUMPTIONS, not as code.

  WHAT IT CHECKS
  - NoSplitBrainWritable: the old primary and the promoted standby never both
    pass checkWrite at the same instant.
  - NoOldPrimaryAckAfterPromotionAllowed: once the operator is permitted to
    promote, the old primary acknowledges no further write.
  - PromotedHasAllSyncAckedWrites: every sync-acknowledged write is on the
    promoted standby.
  - NoStaleGenerationCommit: a writer that pinned a gate generation commits
    only if that generation is still current at the decision point.
  - FailoverCompletes (liveness): once the Lease moves to the candidate and the
    old primary has at least one record, with a live standby and a stable Lease
    service, the candidate becomes writable. Promotion needs a nonzero
    boundary (fencing.zig InvalidFenceLsn), so an empty-log primary is out of
    scope.

  TIME AND THE LOAD-BEARING TIMING ASSUMPTION
  Time is a discrete Tick that ages the Lease and counts down every deadline;
  monotonic clocks run at the true rate, and the old primary's realtime clock
  lags the Lease renewer by Skew (the worst case: it lengthens the old
  primary's view of the remaining Lease; max_future_renew_skew_ns bounds the
  opposite direction). A watchdog observation is split into OldFetch (the API server
  snapshots the Lease) and OldProcess (the response is parsed and the deadline
  computed); at most ResponseLatency ticks pass between them
  (hot_standby_lease_request_timeout_ms bounds this in code).
  Because Watchdog.observe anchors the deadline at the RESPONSE time, an
  authorization whose snapshot predates the Lease transfer can be processed
  after it and still grant a full grace period. The old primary's authority
  therefore ends no later than transfer + ResponseLatency + Grace, and the
  operator must not promote earlier than that. The min(grace, remaining) clamp
  makes Skew and grace <= duration NOT load-bearing for these properties
  (BadDeadlineIgnoresGrace shows the clamp is). With ResponseLatency = 0 the
  operator's actual wait (exactly Grace) is safe; with ResponseLatency >= 1 it
  is not (BadOperatorWaitGraceOnly). The assumption is TimingAssumption below.
  A partitioned old primary is one that never completes another OldFetch; it
  then latches only through OldDeadlineLatch.

  DELIBERATE OMISSIONS
  - Payload bytes, slot lifecycle, retention, durability selection modes
    (SyncRequired counts standbys), timeline_switch records, rejoin/rewind.
  - The non-candidate standby's watchdog (it only ever observes another
    holder), Lease scope/process/generation-rollback fences, sentinel
    persistence and repair receipts, and expiry of the candidate's own
    authority once granted (StableLeaseService).
  - Operator Lease renewals are instantaneous API writes; the operator scrapes
    the old primary's LSN only before the transfer (it fails over because the
    old primary's admin endpoint is unreachable).
  - Candidate fixed to one standby (symmetry); one in-flight writer on the old
    primary; one generation-pinned writer on the candidate, pinned in the
    promotion window.
  - Write admission/append share one gate check; the HA append itself has no
    second gate check in code either (mutation_commit admission only).

  BOUNDS: ResponseLatency=1, SyncRequired=2 (both standbys). Fast safety:
  Grace=1, LeaseDuration=2, OperatorWait=2, Skew=1, MaxWrites=2. Fast
  liveness: the same timing with Skew=0, MaxWrites=1. Heavy: Grace=2,
  LeaseDuration=3, OperatorWait=3, Skew=1, MaxWrites=2 (heavy-liveness-w1:
  Skew=0, MaxWrites=1). Promotion needs a nonzero boundary, so safety needs
  two writes for a promoted candidate to be able to miss one.

  CHECK IDS (bash ../scripts/tla-check.sh run <id>, from zig/)
  AntflyHAFailoverHandoff (fast, safety),
  AntflyHAFailoverHandoff-liveness (fast, safety + FailoverCompletes),
  AntflyHAFailoverHandoff-heavy (heavy, two writes),
  AntflyHAFailoverHandoffBadOperatorWaitGraceOnly,
  AntflyHAFailoverHandoffBadDeadlineIgnoresGrace,
  AntflyHAFailoverHandoffBadNoFinalAuthorityRecheck,
  AntflyHAFailoverHandoffBadAckWithoutStandbyReceipt,
  AntflyHAFailoverHandoffBadAnyOfTwoStaleBoundary,
  AntflyHAFailoverHandoffBadSingleGenerationCheck,
  AntflyHAFailoverHandoffBadNoLateAuthorityUpgrade.

  CORRESPONDENCE TIER: trace-backed for the old-primary watchdog, both gates,
  the write path and promotion: TraceAntflyHAFailoverHandoff replays VOPR
  `ha-lease-handoff` histories (`make tla-conformance SCENARIO=ha-handoff
  DOMAIN=ha-handoff TRACE_MODEL_CONFORMANCE=TraceAntflyHAFailoverHandoff`).
  The operator, Lease service, HTTP boundary, applyDecision and DB commit
  order are played by the scenario driver, not executed.

  TRACE EVENT VOCABULARY (original proposal; the exported names and fields
  are listed in TraceAntflyHAFailoverHandoff)
    clock.tick{}                                   -> Tick
    lease.renew{holder}                            -> OpRenew
    lease.transfer{from,to,transitions}            -> OpTransfer
    operator.primary_lsn{lsn}                      -> OpScrape (opSeenLsn)
    operator.promote{node,required_lsn}            -> OpPromote
    watchdog.fetch{node,holder,renew_age}          -> OldFetch (snapHolder, snapAge)
    watchdog.decision{node,decision,deadline_rem,reason}
                                                   -> OldProcess / CandObserve
    watchdog.fetch_failed{node}                    -> OldFetchFail
    watchdog.deadline_latch{node}                  -> OldDeadlineLatch
    gate.fence_published{node}                     -> ApplyOldFence
    gate.generation_bump{node,generation}          -> AdoptGenBump
    gate.role_published{node,role}                 -> AdoptRole
    write.admit{node} / write.append{lsn} / write.ack{lsn} / write.abort{}
                                                   -> OldAdmit/OldAppend/OldAck/OldAbort
    standby.receive{node,lsn}                      -> Replicate
    gate.check{node,pinned_generation,phase,role}  -> AWPin/AWCheck1/AWReadRole/AWDecide
*)

EXTENDS Naturals, Integers, FiniteSets

CONSTANTS
    Grace,            \* Watchdog cfg.grace_ns, in ticks
    LeaseDuration,    \* Lease spec.leaseDurationSeconds, in ticks
    ResponseLatency,  \* max ticks between API snapshot and response processing
    OperatorWait,     \* ticks the operator waits after the transfer before promotion
    Skew,             \* old primary realtime offset bound vs the Lease renewer
    MaxWrites,
    SyncRequired,     \* standbys whose durable receipt a sync ack requires
    BuggyOperatorWaitGraceOnly,    \* operator waits exactly Grace (Colony's rule)
    BuggyDeadlineIgnoresGrace,     \* deadline = remaining Lease only, no grace clamp
    BuggyNoFinalAuthorityRecheck,  \* ack skips the post-wait checkWrite
    BuggyAckWithoutStandbyReceipt, \* ack without the sync durability condition
    BuggySingleGenerationCheck,    \* checkWrite validates the generation once
    BuggyNoLateAuthorityUpgrade    \* publishExternalAuthorityUntil leaves transitioning

Old == "old"
Cand == "cand"
Other == "other"
Standbys == {Cand, Other}
Writes == 1..MaxWrites

Min(a, b) == IF a < b THEN a ELSE b
Max(a, b) == IF a > b THEN a ELSE b

AgeCap == LeaseDuration + Skew           \* beyond this every view sees expiry
RemCap == Max(Grace, LeaseDuration + Skew)
WaitCap == Max(OperatorWait, Grace)

\* The load-bearing assumption derived from Watchdog.observe + RuntimeLeaseWatchdog.poll.
TimingAssumption == OperatorWait >= Grace + ResponseLatency

ASSUME
    /\ Grace \in Nat \ {0}
    /\ LeaseDuration \in Nat \ {0}
    /\ Grace <= LeaseDuration          \* error.LeaseGraceExceedsDuration
    /\ ResponseLatency \in Nat
    /\ Skew \in Nat
    /\ SyncRequired \in 1..2
    /\ BuggyOperatorWaitGraceOnly \/ TimingAssumption

VARIABLES
    \* Kubernetes Lease and operator
    holder, leaseAge, opWait, opSeenLsn, promoted,
    \* old primary watchdog + in-flight Lease GET
    oSeen, oLatched, oRem, oOff,
    fetch, snapHolder, snapFresh, snapAge, elapsed, renewedSince,
    \* old primary public gate + writer + log
    oRole, oGranted, wState, wLsn, oLog,
    \* standby durable receipt and client acknowledgements
    received, acked, ackedLate,
    \* candidate watchdog + public gate
    cBase, cSeen, cAuth, cRem, cRole, cGen, cConfigured, cGranted, adopt,
    \* candidate writer doing the generation double check
    aw, aPin, aRoleSnap, aCommits

leaseVars == <<holder, leaseAge, opWait, opSeenLsn, promoted>>
oWdVars == <<oSeen, oLatched, oRem, oOff,
             fetch, snapHolder, snapFresh, snapAge, elapsed, renewedSince>>
oVars == <<oRole, oGranted, wState, wLsn, oLog>>
dataVars == <<received, acked, ackedLate>>
cVars == <<cBase, cSeen, cAuth, cRem, cRole, cGen, cConfigured, cGranted, adopt>>
awVars == <<aw, aPin, aRoleSnap, aCommits>>
vars == <<leaseVars, oWdVars, oVars, dataVars, cVars, awVars>>

----------------------------------------------------------------------------
\* Derived predicates

\* State.checkWrite(null) on each node would pass right now.
OldGateOpen == oRole = "primary" /\ oGranted /\ oRem > 0
CandGateOpen == cRole = "primary" /\ cGranted /\ cRem > 0

\* The operator's isolation barrier has elapsed for the transferred Lease.
PromotionAllowed == holder = Cand /\ opWait = 0

EffectiveWait == IF BuggyOperatorWaitGraceOnly THEN Grace ELSE OperatorWait

LocalAuthority(remaining) ==
    IF BuggyDeadlineIgnoresGrace THEN remaining ELSE Min(Grace, remaining)

\* primary.evaluateDurability: `SyncRequired` standbys durably hold the LSN.
SyncSatisfied(l) ==
    BuggyAckWithoutStandbyReceipt
        \/ Cardinality({s \in Standbys : received[s] >= l}) >= SyncRequired

----------------------------------------------------------------------------
Init ==
    /\ holder = Old
    /\ leaseAge = 0
    /\ opWait = 0
    /\ opSeenLsn = 0
    /\ promoted = FALSE
    \* The old primary is already authorized from a fresh renewal.
    /\ oSeen = TRUE
    /\ oLatched = FALSE
    /\ oRem = Grace
    \* Worst case: the old primary's realtime clock lags the renewer by Skew,
    \* which lengthens its view of the remaining Lease.
    /\ oOff = -Skew
    /\ fetch = "idle"
    /\ snapHolder = Old
    /\ snapFresh = FALSE
    /\ snapAge = 0
    /\ elapsed = 0
    /\ renewedSince = FALSE
    /\ oRole = "primary"
    /\ oGranted = TRUE
    /\ wState = "idle"
    /\ wLsn = 0
    /\ oLog = 0
    /\ received = [s \in Standbys |-> 0]
    /\ acked = {}
    /\ ackedLate = {}
    \* The candidate may or may not have an observation baseline yet.
    /\ cBase \in BOOLEAN
    /\ cSeen = cBase
    /\ cAuth = FALSE
    /\ cRem = 0
    /\ cRole = "standby"
    /\ cGen = 1
    /\ cConfigured = FALSE
    /\ cGranted = FALSE
    /\ adopt = "none"
    /\ aw = "idle"
    /\ aPin = 1
    /\ aRoleSnap = "standby"
    /\ aCommits = {}

----------------------------------------------------------------------------
\* Time. Every deadline counts down; the Lease ages.
\* StableLeaseService (environment assumption): once the Lease is with the
\* candidate, each renewal is observed before it expires, and after the
\* candidate is authorized every later renewal reaches it within grace, so its
\* own local deadline never lapses (Tick does not count it down).
StableLeaseService ==
    holder = Cand => (cSeen \/ leaseAge + 1 < LeaseDuration)

Tick ==
    /\ fetch = "inflight" => elapsed < ResponseLatency
    /\ StableLeaseService
    /\ leaseAge' = Min(leaseAge + 1, AgeCap)
    /\ oRem' = Max(oRem - 1, 0)
    /\ cRem' = IF holder = Cand /\ cAuth THEN cRem ELSE Max(cRem - 1, 0)
    /\ opWait' = Max(opWait - 1, 0)
    /\ elapsed' = IF fetch = "inflight" THEN elapsed + 1 ELSE elapsed
    /\ UNCHANGED <<holder, opSeenLsn, promoted, oSeen, oLatched, oOff,
                   fetch, snapHolder, snapFresh, snapAge, renewedSince>>
    /\ UNCHANGED <<oVars, dataVars, cBase, cSeen, cAuth, cRole, cGen,
                   cConfigured, cGranted, adopt, awVars>>

----------------------------------------------------------------------------
\* Operator / Lease service (Colony controller; modeled as assumptions)

\* A renewal writes a strictly newer renewTime for the current holder.
\* Renewals of an authorized candidate are folded into StableLeaseService.
OpRenew ==
    /\ ~(holder = Cand /\ cAuth)
    /\ leaseAge' = 0
    /\ oSeen' = FALSE
    /\ cSeen' = FALSE
    /\ renewedSince' = (renewedSince \/ fetch = "inflight")
    /\ UNCHANGED <<holder, opWait, opSeenLsn, promoted, oLatched, oRem, oOff,
                   fetch, snapHolder, snapFresh, snapAge, elapsed>>
    /\ UNCHANGED <<oVars, dataVars, cBase, cAuth, cRem, cRole, cGen,
                   cConfigured, cGranted, adopt, awVars>>

\* Status scrape of the old primary's current LSN (HAStatus.PrimaryLSN).
OpScrape ==
    /\ holder = Old
    /\ opSeenLsn # oLog
    /\ opSeenLsn' = oLog
    /\ UNCHANGED <<holder, leaseAge, opWait, promoted>>
    /\ UNCHANGED <<oWdVars, oVars, dataVars, cVars, awVars>>

\* Holder transfer: leaseTransitions+1, new renewTime, isolation wait starts.
OpTransfer ==
    /\ holder = Old
    /\ holder' = Cand
    /\ leaseAge' = 0
    /\ oSeen' = FALSE
    /\ cSeen' = FALSE
    /\ renewedSince' = (renewedSince \/ fetch = "inflight")
    /\ opWait' = EffectiveWait
    /\ UNCHANGED <<opSeenLsn, promoted, oLatched, oRem, oOff, fetch,
                   snapHolder, snapFresh, snapAge, elapsed>>
    /\ UNCHANGED <<oVars, dataVars, cBase, cAuth, cRem, cRole, cGen,
                   cConfigured, cGranted, adopt, awVars>>

\* Standby.promote with required_lsn = max(observed primary LSN, candidate
\* progress) after the isolation barrier, then beginPromotion. fencing.zig
\* validateFenceRequest rejects required_lsn = 0 (InvalidFenceLsn), so the
\* candidate needs at least one record (the VOPR driver enables
\* operator_promote only when received_lsn >= max(1, op_seen_lsn)).
OpPromote ==
    /\ PromotionAllowed
    /\ ~promoted
    /\ received[Cand] >= Max(1, opSeenLsn)
    /\ promoted' = TRUE
    /\ cRole' = "transitioning"
    /\ UNCHANGED <<holder, leaseAge, opWait, opSeenLsn>>
    /\ UNCHANGED <<oWdVars, oVars, dataVars, cBase, cSeen, cAuth, cRem, cGen,
                   cConfigured, cGranted, adopt, awVars>>

----------------------------------------------------------------------------
\* Old primary watchdog (Watchdog.observe split at the HTTP boundary)

OldFetch ==
    /\ fetch = "idle"
    /\ ~oLatched
    /\ fetch' = "inflight"
    /\ snapHolder' = holder
    /\ snapFresh' = ~oSeen
    /\ snapAge' = leaseAge
    /\ elapsed' = 0
    /\ renewedSince' = FALSE
    /\ UNCHANGED <<oSeen, oLatched, oRem, oOff>>
    /\ UNCHANGED <<leaseVars, oVars, dataVars, cVars, awVars>>

\* realtime_ns - renew_ns as seen by the old primary when it parses the body.
OldRealAge == snapAge + elapsed + oOff

OldProcess ==
    /\ fetch = "inflight"
    /\ fetch' = "idle"
    /\ IF oLatched THEN UNCHANGED <<oSeen, oLatched, oRem>>
       ELSE IF snapHolder # Old \/ OldRealAge >= LeaseDuration
            THEN \* holder_changed / lease_expired
                 /\ oLatched' = TRUE
                 /\ UNCHANGED <<oSeen, oRem>>
       ELSE IF snapFresh
            THEN \* authorized: deadline anchored at response time
                 /\ oRem' = LocalAuthority(LeaseDuration - OldRealAge)
                 /\ oSeen' = ~renewedSince
                 /\ UNCHANGED oLatched
       ELSE IF oRem > 0
            THEN UNCHANGED <<oSeen, oLatched, oRem>>      \* grace
            ELSE /\ oLatched' = TRUE                      \* api_unreachable
                 /\ UNCHANGED <<oSeen, oRem>>
    /\ UNCHANGED <<oOff, snapHolder, snapFresh, snapAge, elapsed,
                   renewedSince>>
    /\ UNCHANGED <<leaseVars, oVars, dataVars, cVars, awVars>>

\* Request error or timeout: noteAPIFailure.
OldFetchFail ==
    /\ fetch = "inflight"
    /\ fetch' = "idle"
    /\ oLatched' = (oLatched \/ oRem = 0)
    /\ UNCHANGED <<oSeen, oRem, oOff, snapHolder, snapFresh, snapAge,
                   elapsed, renewedSince>>
    /\ UNCHANGED <<leaseVars, oVars, dataVars, cVars, awVars>>

\* A poll after the local deadline whose fetch fails (api_unreachable). A
\* partitioned old primary is one that never completes another OldFetch.
OldDeadlineLatch ==
    /\ ~oLatched
    /\ fetch = "idle"
    /\ oRem = 0
    /\ oLatched' = TRUE
    /\ UNCHANGED <<oSeen, oRem, oOff, fetch, snapHolder, snapFresh,
                   snapAge, elapsed, renewedSince>>
    /\ UNCHANGED <<leaseVars, oVars, dataVars, cVars, awVars>>

\* applyDecision(.fence): exclusive mutation barrier, then
\* publishExternalAuthority(false) and publishPrimaryFence(true). The writer's
\* shared lease covers admission through the HA append only; mutation_commit
\* releases it before waitForDurabilityAndAuthority, so a fence can land while
\* an appended write waits for durability (its final recheck then fails).
ApplyOldFence ==
    /\ oLatched
    /\ oRole # "fenced_primary"
    /\ wState # "admitted"
    /\ oRole' = "fenced_primary"
    /\ oGranted' = FALSE
    /\ UNCHANGED <<wState, wLsn, oLog>>
    /\ UNCHANGED <<leaseVars, oWdVars, dataVars, cVars, awVars>>

----------------------------------------------------------------------------
\* Old primary write path (one in-flight writer; it holds the shared barrier
\* from admission through the HA append)

OldAdmit ==
    /\ wState = "idle"
    /\ oLog < MaxWrites
    /\ OldGateOpen                         \* enforceReplicationWriteGate
    /\ wState' = "admitted"
    /\ UNCHANGED <<oRole, oGranted, wLsn, oLog>>
    /\ UNCHANGED <<leaseVars, oWdVars, dataVars, cVars, awVars>>

OldAppend ==
    /\ wState = "admitted"
    /\ oLog' = oLog + 1
    /\ wLsn' = oLog + 1
    /\ wState' = "appended"
    /\ UNCHANGED <<oRole, oGranted>>
    /\ UNCHANGED <<leaseVars, oWdVars, dataVars, cVars, awVars>>

\* waitForDurabilityAndAuthority: remote durability, then final checkWrite.
OldAck ==
    /\ wState = "appended"
    /\ SyncSatisfied(wLsn)
    /\ BuggyNoFinalAuthorityRecheck \/ OldGateOpen
    /\ acked' = acked \cup {wLsn}
    /\ ackedLate' = IF PromotionAllowed THEN ackedLate \cup {wLsn} ELSE ackedLate
    /\ wState' = "idle"
    /\ UNCHANGED <<oRole, oGranted, wLsn, oLog, received>>
    /\ UNCHANGED <<leaseVars, oWdVars, cVars, awVars>>

\* Preflight reject, sync-wait timeout, or failed final recheck: no ack.
OldAbort ==
    /\ wState \in {"admitted", "appended"}
    /\ wState' = "idle"
    /\ UNCHANGED <<oRole, oGranted, wLsn, oLog>>
    /\ UNCHANGED <<leaseVars, oWdVars, dataVars, cVars, awVars>>

\* Standbys pull the old primary's log (a fenced primary still serves it);
\* the candidate stops following once promoted.
Replicate(s) ==
    /\ received[s] < oLog
    /\ s = Cand => ~promoted
    /\ received' = [received EXCEPT ![s] = @ + 1]
    /\ UNCHANGED <<acked, ackedLate>>
    /\ UNCHANGED <<leaseVars, oWdVars, oVars, cVars, awVars>>

----------------------------------------------------------------------------
\* Candidate watchdog (atomic observation) and gate publication

CandObserve ==
    /\ IF holder # Cand \/ leaseAge >= LeaseDuration
       THEN \* observed / waiting: records the baseline renewal
            /\ ~(cBase /\ cSeen)
            /\ cBase' = TRUE
            /\ cSeen' = TRUE
            /\ UNCHANGED <<cAuth, cRem, cRole, cGranted>>
       ELSE IF ~cBase
       THEN \* pending_authority: first sight of a self-held Lease
            /\ cBase' = TRUE
            /\ cSeen' = TRUE
            /\ UNCHANGED <<cAuth, cRem, cRole, cGranted>>
       ELSE \* authorized on a strictly newer renewal
            /\ ~cSeen
            /\ cSeen' = TRUE
            /\ cAuth' = TRUE
            /\ cRem' = Min(Grace, LeaseDuration - leaseAge)
            /\ cGranted' = TRUE
            /\ cRole' = IF cConfigured /\ cRole = "transitioning"
                              /\ ~BuggyNoLateAuthorityUpgrade
                        THEN "primary" ELSE cRole
            /\ UNCHANGED cBase
    /\ UNCHANGED <<cGen, cConfigured, adopt>>
    /\ UNCHANGED <<leaseVars, oWdVars, oVars, dataVars, awVars>>

\* publishPrimary step 1: generation.fetchAdd.
AdoptGenBump ==
    /\ promoted
    /\ adopt = "none"
    /\ cGen' = cGen + 1
    /\ adopt' = "gen_bumped"
    /\ UNCHANGED <<cBase, cSeen, cAuth, cRem, cRole, cConfigured, cGranted>>
    /\ UNCHANGED <<leaseVars, oWdVars, oVars, dataVars, awVars>>

\* publishPrimary step 2: configurePrimary -> publishPrimaryFence(false).
AdoptRole ==
    /\ adopt = "gen_bumped"
    /\ cConfigured' = TRUE
    /\ cRole' = IF cGranted THEN "primary" ELSE "transitioning"
    /\ adopt' = "done"
    /\ UNCHANGED <<cBase, cSeen, cAuth, cRem, cGen, cGranted>>
    /\ UNCHANGED <<leaseVars, oWdVars, oVars, dataVars, awVars>>

----------------------------------------------------------------------------
\* A candidate-side writer through a generation-pinned DB handle
\* (WriteGate.pinned + State.checkWriteWithHook).

\* One pin per run, taken in the promotion window while the gate still
\* publishes the standby generation (an earlier pin under the same generation
\* is equivalent).
AWPin ==
    /\ aw = "idle"
    /\ promoted
    /\ adopt = "none"
    /\ aw' = "pinned"
    /\ aPin' = cGen
    /\ UNCHANGED <<aRoleSnap, aCommits>>
    /\ UNCHANGED <<leaseVars, oWdVars, oVars, dataVars, cVars>>

AWCheck1 ==
    /\ aw = "pinned"
    /\ aw' = IF cGranted /\ cRem > 0 /\ aPin = cGen THEN "checked" ELSE "done"
    /\ UNCHANGED <<aPin, aRoleSnap, aCommits>>
    /\ UNCHANGED <<leaseVars, oWdVars, oVars, dataVars, cVars>>

AWReadRole ==
    /\ aw = "checked"
    /\ aw' = "role_read"
    /\ aRoleSnap' = cRole
    /\ UNCHANGED <<aPin, aCommits>>
    /\ UNCHANGED <<leaseVars, oWdVars, oVars, dataVars, cVars>>

AWDecide ==
    /\ aw = "role_read"
    /\ aw' = "done"
    /\ aCommits' = IF (aPin = cGen \/ BuggySingleGenerationCheck)
                      /\ aRoleSnap = "primary"
                   THEN aCommits \cup {<<aPin, cGen>>}
                   ELSE aCommits
    /\ UNCHANGED <<aPin, aRoleSnap>>
    /\ UNCHANGED <<leaseVars, oWdVars, oVars, dataVars, cVars>>

----------------------------------------------------------------------------
Next ==
    \/ Tick
    \/ OpRenew \/ OpScrape \/ OpTransfer \/ OpPromote
    \/ OldFetch \/ OldProcess \/ OldFetchFail \/ OldDeadlineLatch
    \/ ApplyOldFence
    \/ OldAdmit \/ OldAppend \/ OldAck \/ OldAbort
    \/ \E s \in Standbys : Replicate(s)
    \/ CandObserve \/ AdoptGenBump \/ AdoptRole
    \/ AWPin \/ AWCheck1 \/ AWReadRole \/ AWDecide

Spec == Init /\ [][Next]_vars

\* Live standby, stable Lease service, a controller that keeps acting.
Fairness ==
    /\ WF_vars(Tick)
    /\ WF_vars(holder = Cand /\ OpRenew)
    /\ WF_vars(CandObserve)
    /\ WF_vars(OpPromote)
    /\ WF_vars(AdoptGenBump)
    /\ WF_vars(AdoptRole)
    /\ WF_vars(OldProcess \/ OldFetchFail)
    /\ \A s \in Standbys : WF_vars(Replicate(s))

FairSpec == Spec /\ Fairness

----------------------------------------------------------------------------
TypeOK ==
    /\ holder \in {Old, Cand}
    /\ leaseAge \in 0..AgeCap
    /\ opWait \in 0..WaitCap
    /\ opSeenLsn \in 0..MaxWrites
    /\ promoted \in BOOLEAN
    /\ oSeen \in BOOLEAN /\ oLatched \in BOOLEAN
    /\ oRem \in 0..RemCap
    /\ oOff \in -Skew..Skew
    /\ fetch \in {"idle", "inflight"}
    /\ snapHolder \in {Old, Cand} /\ snapFresh \in BOOLEAN
    /\ snapAge \in 0..AgeCap /\ elapsed \in 0..ResponseLatency
    /\ renewedSince \in BOOLEAN
    /\ oRole \in {"primary", "fenced_primary"} /\ oGranted \in BOOLEAN
    /\ wState \in {"idle", "admitted", "appended"}
    /\ wLsn \in 0..MaxWrites /\ oLog \in 0..MaxWrites
    /\ received \in [Standbys -> 0..MaxWrites]
    /\ acked \subseteq Writes /\ ackedLate \subseteq acked
    /\ cBase \in BOOLEAN /\ cSeen \in BOOLEAN /\ cAuth \in BOOLEAN
    /\ cRem \in 0..Grace
    /\ cRole \in {"standby", "transitioning", "primary"}
    /\ cGen \in 1..2 /\ cConfigured \in BOOLEAN /\ cGranted \in BOOLEAN
    /\ adopt \in {"none", "gen_bumped", "done"}
    /\ aw \in {"idle", "pinned", "checked", "role_read", "done"}
    /\ aPin \in 1..2
    /\ aRoleSnap \in {"standby", "transitioning", "primary"}
    /\ aCommits \subseteq (1..2) \X (1..2)

\* Never two nodes accepting writes for the same data at the same instant.
NoSplitBrainWritable == ~(OldGateOpen /\ CandGateOpen)

\* The old primary acknowledges nothing once promotion is permitted.
NoOldPrimaryAckAfterPromotionAllowed == ackedLate = {}

\* Every sync-acknowledged write survives on the promoted standby.
PromotedHasAllSyncAckedWrites ==
    promoted => \A w \in acked : w <= received[Cand]

\* A write decision taken through a pinned generation is never stale.
NoStaleGenerationCommit == \A c \in aCommits : c[1] = c[2]

\* Liveness: once the Lease is with the candidate and the old primary has
\* written at least one record, the candidate becomes writable. With an empty
\* log no promotion boundary is valid (InvalidFenceLsn), so the failover of a
\* primary that never wrote cannot complete; that case is excluded here.
FailoverCompletes == (holder = Cand /\ oLog >= 1) ~> CandGateOpen

=============================================================================
