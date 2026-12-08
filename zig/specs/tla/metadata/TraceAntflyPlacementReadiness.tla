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

------------------- MODULE TraceAntflyPlacementReadiness -------------------
(*
  Trace validation of the group-status evidence rules behind
  AntflyPlacementReadiness, against NDJSON exported from VOPR histories of
  two scenarios: placement-evidence (vopr/placement_evidence.zig: three
  stores whose reports the driver perturbs one field at a time, each step
  followed by production mergeHealthyGroupStatuses) and metadata (the
  metadata VOPR smoke workload, whose harness reports are uniform):

    vopr run --scenario placement-evidence --seed <n> --trace-out <h.voprtrace>
    vopr tla --trace <h.voprtrace> --domain placement --out <h.ndjson>
    (zig/pkg/antfly/src/vopr/cli.zig exportPlacementTlaTrace; emitters in
     metadata/placement_trace.zig, called from state.zig
     mergeHealthyGroupStatuses and reconciler.zig
     mergeHealthyGroupStatusFallback)

  Event vocabulary (one NDJSON object per line,
  {"tag":"antfly-trace","event":{"name","group","facts"}}):
    BeginAggregation{State,Reconciler}   a new aggregation pass; evidence
                                         from earlier passes is discarded
    ObserveReport{State,Reconciler}      one fenced report fed to
      VoterSetEvidence.observe and GroupLeaderEvidence.observe
      facts: store, membershipIndex, voterCount, voterSetKnown, fingerprint,
             localLeader, localVoter, raftTerm, jointConsensus
    RecomputeEvidence{State,Reconciler}  the merged status of one group
      facts: voterCountKnown, voterCount, voterSetKnown, fingerprint,
             leaderKnown, leaderStore, healthyVoterReports, jointConsensus,
             and the resolved leader report (leaderVoterSetKnown,
             leaderVoterCount, leaderMembershipIndex, leaderJoint,
             leaderFingerprint; defaults when leaderKnown is false)
    StartTransition                      admission decision (vocabulary
      kept; no emitter, see below)

  Relation to AntflyPlacementReadiness. The base model abstracts evidence to
  "authoritative counts" at one membership index; the code orders evidence
  by raft_membership_index and lets a resolved leader report win. This
  module checks the code-level rules that implement the abstraction, as a
  function of the observed batch (the code documents and tests that
  VoterSetEvidence is order independent):
    - Observe* steps correspond to the base model's Publish* actions (label
      PublishLeaderReport / PublishConvergedFollowerReport /
      PublishUnknownFollowerConflict, SetJointConsensus for a joint report).
    - RecomputeEvidence* corresponds to RecomputePlacementEvidence. It must
      equal what VoterSetEvidence.resolve, GroupLeaderEvidence.resolve and the
      merge projection produce from the batch: a qualified voter set at least
      as new as all fallback evidence stays authoritative, so unknown reports
      never create a conflict (UnknownReportsDoNotCreateAuthoritativeConflict);
      conflicting qualified reports at the newest index fail closed unless the
      resolved leader's qualified report is at least that new; a fallback
      count is never exact voter-set evidence (KnownAndAmbiguousAreExclusive
      holds by construction).
    - StartTransition checks TransitionRequiresStablePlacement on the facts
      it carries. Nothing emits it: no VOPR scenario that runs in a Debug
      vopr build reaches StoreEvidenceIndex.hasFullHealthyPlacement
      (automatic planning is off in the metadata campaign) or
      service.zig transitionStatusStablePlacementReadiness (VOPR fixtures
      substitute their own readiness source).

  Runs against real exports with `make tla-conformance
  SCENARIO=placement-evidence TLA_CONFORMANCE_DOMAIN=placement
  TRACE_MODEL_CONFORMANCE=TraceAntflyPlacementReadiness`
  (scripts/tla-conformance.py); see "Trace conformance" in
  zig/specs/tla/README.md. Single worker, BFS. Every event is matched by
  exactly one deterministic step, so there are no silent steps.
*)

EXTENDS FiniteSets, Json, IOUtils, Naturals, Sequences, TLC

ASSUME TLCGet("config").mode = "bfs"
ASSUME TLCGet("config").worker = 1

JsonFile == IF "JSON" \in DOMAIN IOEnv THEN IOEnv.JSON ELSE "./placement.ndjson"

TraceLog ==
    TLCEval(SelectSeq(ndJsonDeserialize(JsonFile),
                      LAMBDA x: "tag" \in DOMAIN x /\ x.tag = "antfly-trace"))

TraceGroups == TLCEval({TraceLog[i].event.group : i \in 1..Len(TraceLog)})

VARIABLES
    l,    \* index of the next unconsumed log event
    act,  \* label of the last step (names the witness steps)
    obs   \* group -> set of report facts observed in the current pass

traceVars == <<l, act, obs>>

ev == TraceLog[l].event
f == ev.facts
G == ev.group
R == obs[G]

Max(S) == CHOOSE x \in S : \A y \in S : y <= x
MaxOr0(S) == IF S = {} THEN 0 ELSE Max(S)

\* VoterSetEvidence: a report with voter_count = 0 is ignored; fallback
\* evidence is every other report, qualified ("known") evidence only the
\* reports that carry voter_set_known. Each keeps the newest
\* raft_membership_index and is ambiguous when that index disagrees.
Counted == {r \in R : r.voterCount > 0}
FallbackIdx == MaxOr0({r.membershipIndex : r \in Counted})
FallbackCounts ==
    {r.voterCount : r \in {x \in Counted : x.membershipIndex = FallbackIdx}}
Known == {r \in Counted : r.voterSetKnown}
KnownIdx == MaxOr0({r.membershipIndex : r \in Known})
KnownPairs ==
    {<<r.voterCount, r.fingerprint>> :
        r \in {x \in Known : x.membershipIndex = KnownIdx}}
KnownAmbiguous == Cardinality(KnownPairs) > 1
FallbackAmbiguous == Cardinality(FallbackCounts) > 1

\* GroupLeaderEvidence: the candidate is the local_leader report at the
\* highest term; two stores claiming that term make it ambiguous; it
\* resolves only if its membership index is the highest any report carried.
MaxTerm == MaxOr0({r.raftTerm : r \in R})
MaxIdx == MaxOr0({r.membershipIndex : r \in R})
Claims == {r \in R : r.localLeader /\ r.raftTerm = MaxTerm}
ClaimStores == {r.store : r \in Claims}
ExpectLeaderKnown ==
    /\ Cardinality(ClaimStores) = 1
    /\ \E r \in Claims : r.membershipIndex >= MaxIdx
\* The leader report in the event is the claim of that store with the
\* highest membership index.
LeaderReportObserved ==
    \E r \in Claims :
        /\ r.store = f.leaderStore
        /\ r.membershipIndex =
               Max({c.membershipIndex : c \in {x \in Claims : x.store = f.leaderStore}})
        /\ r.membershipIndex = f.leaderMembershipIndex
        /\ r.voterSetKnown = f.leaderVoterSetKnown
        /\ r.voterCount = f.leaderVoterCount
        /\ r.fingerprint = f.leaderFingerprint
        /\ r.jointConsensus = f.leaderJoint

\* VoterSetEvidence.resolve(authoritative_leader): from_leader.
LeaderWins ==
    /\ f.leaderKnown
    /\ f.leaderVoterSetKnown
    /\ f.leaderVoterCount > 0
    /\ (Known = {} \/ f.leaderMembershipIndex >= KnownIdx)

AnyJoint == \E r \in R : r.jointConsensus
HealthyVoters == Cardinality({r.store : r \in {x \in R : x.localVoter}})
ZeroFingerprint == "0000000000000000"

ObservedReport ==
    /\ ev.name \in {"ObserveReportState", "ObserveReportReconciler"}
    /\ obs' = [obs EXCEPT ![G] = @ \cup {f}]
    /\ IF f.voterCount = 0 THEN act' = "IgnoreEmptyReport"
       ELSE IF f.jointConsensus THEN act' = "SetJointConsensus"
       ELSE IF ~f.voterSetKnown THEN act' = "PublishUnknownFollowerConflict"
       ELSE IF f.localLeader THEN act' = "PublishLeaderReport"
       ELSE act' = "PublishConvergedFollowerReport"

Begin ==
    /\ ev.name \in {"BeginAggregationState", "BeginAggregationReconciler"}
    /\ obs' = [g \in TraceGroups |-> {}]
    /\ act' = "BeginAggregation"

Recompute ==
    /\ ev.name \in {"RecomputeEvidenceState", "RecomputeEvidenceReconciler"}
    /\ f.leaderKnown = ExpectLeaderKnown
    /\ f.leaderKnown => LeaderReportObserved
    /\ f.healthyVoterReports = HealthyVoters
    /\ IF LeaderWins
       THEN /\ f.voterCountKnown /\ f.voterSetKnown
            /\ f.voterCount = f.leaderVoterCount
            /\ f.fingerprint = f.leaderFingerprint
            /\ f.jointConsensus = f.leaderJoint
            /\ act' = "RecomputeFromLeader"
       ELSE IF Known # {} /\ KnownIdx >= FallbackIdx
       THEN /\ f.voterCountKnown = ~KnownAmbiguous
            /\ f.voterSetKnown = ~KnownAmbiguous
            /\ <<f.voterCount, f.fingerprint>> \in KnownPairs
            /\ f.jointConsensus = AnyJoint
            /\ IF KnownAmbiguous THEN act' = "RecomputeAmbiguousKnown"
                                 ELSE act' = "RecomputeFromKnown"
       ELSE /\ f.voterCountKnown = (Counted # {} /\ ~FallbackAmbiguous)
            /\ ~f.voterSetKnown
            /\ f.voterCount \in (IF Counted = {} THEN {0} ELSE FallbackCounts)
            /\ f.fingerprint = ZeroFingerprint
            /\ f.jointConsensus = AnyJoint
            /\ IF Counted = {} THEN act' = "RecomputeNoEvidence"
               ELSE IF FallbackAmbiguous THEN act' = "RecomputeAmbiguousFallback"
               ELSE act' = "RecomputeFromFallback"
    /\ UNCHANGED obs

\* Admission requires a known, exact, healthy, non-joint voter set and a
\* placed known leader (TransitionRequiresStablePlacement).
TransitionDecision ==
    /\ ev.name = "StartTransition"
    /\ f.stablePlacement
    /\ f.leaderKnown
    /\ f.leaderPlaced
    /\ f.voterCountKnown
    /\ f.voterSetKnown
    /\ ~f.ambiguous
    /\ ~f.jointConsensus
    /\ f.voterCount = f.expectedVoters
    /\ f.healthyVoterReports = f.expectedVoters
    /\ act' = "StartTransition"
    /\ UNCHANGED obs

TraceInit ==
    /\ l = 1
    /\ act = "(init)"
    /\ obs = [g \in TraceGroups |-> {}]

TraceNext ==
    /\ l <= Len(TraceLog)
    /\ \/ Begin
       \/ ObservedReport
       \/ Recompute
       \/ TransitionDecision
    /\ l' = l + 1

TraceSpec == TraceInit /\ [][TraceNext]_traceVars

TypeOK ==
    /\ l \in 1..(Len(TraceLog) + 1)
    /\ obs \in [TraceGroups -> SUBSET [store : Nat, membershipIndex : Nat,
                                        voterCount : Nat, voterSetKnown : BOOLEAN,
                                        fingerprint : STRING, localLeader : BOOLEAN,
                                        localVoter : BOOLEAN, raftTerm : Nat,
                                        jointConsensus : BOOLEAN]]

\* TLC register 1: some behavior consumed the whole log. Register 2: the
\* largest l reached, i.e. the 1-based index of the first unmatched event.
MarkAccepted ==
    /\ TLCSet(2, IF l > TLCGet(2) THEN l ELSE TLCGet(2))
    /\ (l = Len(TraceLog) + 1 => TLCSet(1, TRUE))

\* On rejection, print the first unmatched event (parsed by
\* scripts/tla-conformance.py; the last field is the group id).
TraceAccepted ==
    \/ TLCGet(1) = TRUE
    \/ /\ PrintT(<<"TraceUnmatched", TLCGet(2),
                   TraceLog[TLCGet(2)].event.name,
                   ToString(TraceLog[TLCGet(2)].event.group)>>)
       /\ FALSE

\* Section "witness": violated by the behavior that consumed the whole log;
\* its counterexample labels every step.
TraceNotFinished == l <= Len(TraceLog)

ASSUME TLCSet(1, FALSE)
ASSUME TLCSet(2, 1)

=============================================================================
