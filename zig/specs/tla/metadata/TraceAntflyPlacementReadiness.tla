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
  Trace refinement wrapper for AntflyPlacementReadiness: checks that each
  observed aggregation batch and transition decision follows the evidence
  rules of VoterSetEvidence (metadata/table_manager.zig).

  Status: awaiting simulator export. Nothing in the tree emits these events
  yet, and no fixture is wired into the gate. The intended source is the
  metadata VOPR harness (metadata/vopr_harness.zig); hook sites would be
  state.zig mergeHealthyGroupStatuses, reconciler.zig
  mergeHealthyGroupStatusFallback, and StoreEvidenceIndex.hasFullHealthyPlacement.

  Event vocabulary (one NDJSON object per line, {"event":{"name","facts"}}):
    ObserveReportState | ObserveReportReconciler -> ObserveReport
      facts: membershipIndex, voterCount, voterSetKnown, fingerprint
    RecomputeEvidenceState | RecomputeEvidenceReconciler -> Recompute
      facts: voterCountKnown, voterSetKnown, voterCount, fingerprint, leaderKnown
    StartTransition -> TransitionDecision
      facts: stablePlacement, leaderKnown, leaderPlaced, voterCountKnown,
             voterSetKnown, ambiguous, jointConsensus, voterCount,
             expectedVoters, healthyVoterReports

  Usage: make tla-trace TRACE_MODEL=TraceAntflyPlacementReadiness TRACE_FILES=...
*)

EXTENDS FiniteSets, Json, IOUtils, Naturals, Sequences, TLC

ASSUME TLCGet("config").mode = "bfs"
ASSUME TLCGet("config").worker = 1

JsonFile == IF "JSON" \in DOMAIN IOEnv THEN IOEnv.JSON ELSE "./placement.ndjson"
TraceLog == ndJsonDeserialize(JsonFile)

VARIABLES l,
          fallbackIndex, fallbackCounts,
          knownIndex, knownCounts, knownFingerprints
vars == <<l,
          fallbackIndex, fallbackCounts,
          knownIndex, knownCounts, knownFingerprints>>

Init ==
    /\ l = 1
    /\ fallbackIndex = 0
    /\ fallbackCounts = {}
    /\ knownIndex = 0
    /\ knownCounts = {}
    /\ knownFingerprints = {}
event == TraceLog[l].event
facts == event.facts

Has(name) == name \in DOMAIN facts
Is(name) == l <= Len(TraceLog) /\ event.name = name

ObserveReport ==
    /\ event.name \in {"ObserveReportState", "ObserveReportReconciler"}
    /\ IF facts.voterCount = 0
       THEN /\ UNCHANGED <<fallbackIndex, fallbackCounts>>
       ELSE IF facts.membershipIndex > fallbackIndex
            THEN /\ fallbackIndex' = facts.membershipIndex
                 /\ fallbackCounts' = {facts.voterCount}
            ELSE IF facts.membershipIndex = fallbackIndex
                 THEN /\ fallbackCounts' = fallbackCounts \cup {facts.voterCount}
                      /\ UNCHANGED fallbackIndex
                 ELSE /\ UNCHANGED <<fallbackIndex, fallbackCounts>>
    /\ IF ~facts.voterSetKnown
       THEN /\ UNCHANGED <<knownIndex, knownCounts, knownFingerprints>>
       ELSE IF facts.membershipIndex > knownIndex \/ Cardinality(knownFingerprints) = 0
            THEN /\ knownIndex' = facts.membershipIndex
                 /\ knownCounts' = {facts.voterCount}
                 /\ knownFingerprints' = {facts.fingerprint}
            ELSE IF facts.membershipIndex = knownIndex
                 THEN /\ knownCounts' = knownCounts \cup {facts.voterCount}
                      /\ knownFingerprints' = knownFingerprints \cup {facts.fingerprint}
                      /\ UNCHANGED knownIndex
                 ELSE /\ UNCHANGED <<knownIndex, knownCounts, knownFingerprints>>

Recompute ==
    /\ event.name \in {"RecomputeEvidenceState", "RecomputeEvidenceReconciler"}
    \* A qualified voter set at least as new as all fallback evidence must
    \* remain authoritative. Unknown reporters may disagree on their fallback
    \* count, but cannot make the resolved voter set unknown (the B1 contract).
    /\ IF Cardinality(knownFingerprints) = 1 /\ knownIndex >= fallbackIndex
       THEN /\ facts.voterCountKnown
            /\ facts.voterSetKnown
            /\ facts.voterCount \in knownCounts
            /\ facts.fingerprint \in knownFingerprints
       ELSE TRUE
    \* With no qualified report, a single fallback count is count evidence,
    \* never exact voter-set evidence.
    /\ IF Cardinality(knownFingerprints) = 0 /\ Cardinality(fallbackCounts) = 1
       THEN /\ facts.voterCountKnown
            /\ ~facts.voterSetKnown
            /\ facts.voterCount \in fallbackCounts
       ELSE TRUE
    \* Conflicting qualified reports fail closed unless a separately resolved
    \* Raft leader supplies the authoritative current report.
    /\ IF Cardinality(knownFingerprints) > 1 /\ ~facts.leaderKnown
       THEN /\ ~facts.voterCountKnown
            /\ ~facts.voterSetKnown
       ELSE TRUE
    /\ fallbackIndex' = 0
    /\ fallbackCounts' = {}
    /\ knownIndex' = 0
    /\ knownCounts' = {}
    /\ knownFingerprints' = {}

TransitionDecision ==
    /\ event.name = "StartTransition"
    /\ facts.stablePlacement
    /\ facts.leaderKnown
    /\ facts.leaderPlaced
    /\ facts.voterCountKnown
    /\ facts.voterSetKnown
    /\ ~facts.ambiguous
    /\ ~facts.jointConsensus
    /\ facts.voterCount = facts.expectedVoters
    /\ facts.healthyVoterReports = facts.expectedVoters
    /\ UNCHANGED <<fallbackIndex, fallbackCounts,
                   knownIndex, knownCounts, knownFingerprints>>

TraceNext ==
    /\ l <= Len(TraceLog)
    /\ \/ ObserveReport
       \/ Recompute
       \/ TransitionDecision
    /\ l' = l + 1

Spec == Init /\ [][TraceNext]_vars
TypeOK ==
    /\ l \in Nat
    /\ fallbackIndex \in Nat
    /\ fallbackCounts \subseteq Nat
    /\ knownIndex \in Nat
    /\ knownCounts \subseteq Nat
    /\ knownFingerprints \subseteq STRING
TraceMatched == [](l <= Len(TraceLog) => [](TLCGet("queue") = 1 \/ l > Len(TraceLog)))

=============================================================================
