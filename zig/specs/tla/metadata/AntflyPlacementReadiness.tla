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

---------------------- MODULE AntflyPlacementReadiness ----------------------
(*
Code anchors (paths relative to zig/pkg/antfly/src):
  - metadata/table_manager.zig VoterSetEvidence.observe / .resolve: per-group
    fallback (any report) and known (voter_set_known reports only) voter-set
    evidence, with separate ambiguity flags.
  - metadata/state.zig mergeHealthyGroupStatuses: projects voter_count_known
    into the merged group status.
  - metadata/reconciler.zig mergeHealthyGroupStatusFallback (independent
    aggregation of the same evidence) and StoreEvidenceIndex.hasFullHealthyPlacement
    (transition admission).
  - metadata/service.zig transitionStatusStablePlacementReadiness and
    raft/hosted_shard_ops.zig (consumers of StablePlacementReadiness).

What this checks:
  - A report that disclaims voter-set knowledge may seed the fallback count but
    cannot create an authoritative conflict (UnknownReportsDoNotCreateAuthoritativeConflict).
  - Transition admission requires a known, exact, healthy, non-joint voter set
    and a correctly placed known leader (TransitionRequiresStablePlacement).
  - Known and ambiguous evidence are exclusive (KnownAndAmbiguousAreExclusive).
  - Liveness (heavy-liveness): once authoritative evidence converges,
    recomputation recovers readiness and the transition starts.
  The seed-versus-conflict rule is implemented today: VoterSetEvidence.observe
  returns before touching known evidence when voter_set_known is false. The
  BadUnknownReportLatchesAmbiguity mutant encodes the July-25 smokeout behavior
  where an unknown follower's smaller count latched voter_count_known = FALSE.

Deliberate omissions:
  - Fingerprint bytes and membership-index ordering beyond "newer replaces";
    VoterSetEvidence.resolve's preference for an authoritative leader report is
    folded into the leaderKnown/leaderPlaced flags.
  - Split replay, routing, and DB cutover (covered by the split models).

State bounds: 2 stores (leader, peer), voter counts 1..2, expected voters 2.

Checks: AntflyPlacementReadiness (fast), AntflyPlacementReadiness-heavy-liveness
(heavy), AntflyPlacementReadinessBadUnknownReportLatchesAmbiguity,
AntflyPlacementReadinessBadLeaderAloneAdmitsTransition.

Correspondence: test-backed ("metadata reconciler requires exact leader voter
evidence for placement readiness"). TraceAntflyPlacementReadiness.tla defines
the trace event vocabulary but has no live source yet.
*)

EXTENDS Naturals, FiniteSets, TLC

CONSTANTS BuggyUnknownReportLatchesAmbiguity,
          BuggyLeaderAloneAdmitsTransition

ASSUME /\ BuggyUnknownReportLatchesAmbiguity \in BOOLEAN
       /\ BuggyLeaderAloneAdmitsTransition \in BOOLEAN

Stores == {"leader", "peer"}
Counts == 1..2
ExpectedVoters == 2

VARIABLES reportPresent, reportKnowsVoterSet, reportCount,
          leaderKnown, leaderPlaced, healthyReports, jointConsensus,
          observedVoterCount, voterCountKnown, ambiguousVoterCount,
          unknownReportLatchedConflict, transitionStarted,
          transitionStartedWithoutStablePlacement

vars ==
    <<reportPresent, reportKnowsVoterSet, reportCount,
      leaderKnown, leaderPlaced, healthyReports, jointConsensus,
      observedVoterCount, voterCountKnown, ambiguousVoterCount,
      unknownReportLatchedConflict, transitionStarted,
      transitionStartedWithoutStablePlacement>>

NoReports == [s \in Stores |-> FALSE]
NoCounts == [s \in Stores |-> 1]

Init ==
    /\ reportPresent = NoReports
    /\ reportKnowsVoterSet = NoReports
    /\ reportCount = NoCounts
    /\ leaderKnown = FALSE
    /\ leaderPlaced = FALSE
    /\ healthyReports = 0
    /\ jointConsensus = FALSE
    /\ observedVoterCount = 0
    /\ voterCountKnown = FALSE
    /\ ambiguousVoterCount = FALSE
    /\ unknownReportLatchedConflict = FALSE
    /\ transitionStarted = FALSE
    /\ transitionStartedWithoutStablePlacement = FALSE

PresentStores ==
    {s \in Stores: reportPresent[s]}

AuthoritativeStores ==
    {s \in Stores:
        reportPresent[s] /\ reportKnowsVoterSet[s]}

AuthoritativeCounts ==
    {c \in Counts:
        \E s \in AuthoritativeStores: reportCount[s] = c}

AllReportedCounts ==
    {c \in Counts:
        \E s \in PresentStores: reportCount[s] = c}

SeedCount ==
    IF reportPresent["leader"]
    THEN reportCount["leader"]
    ELSE IF reportPresent["peer"]
         THEN reportCount["peer"]
         ELSE 0

PublishLeaderReport ==
    /\ ~reportPresent["leader"]
       \/ ~reportKnowsVoterSet["leader"]
       \/ reportCount["leader"] # ExpectedVoters
       \/ ~leaderKnown
       \/ ~leaderPlaced
       \/ healthyReports < ExpectedVoters
    /\ reportPresent' = [reportPresent EXCEPT !["leader"] = TRUE]
    /\ reportKnowsVoterSet' =
        [reportKnowsVoterSet EXCEPT !["leader"] = TRUE]
    /\ reportCount' = [reportCount EXCEPT !["leader"] = ExpectedVoters]
    /\ leaderKnown' = TRUE
    /\ leaderPlaced' = TRUE
    /\ healthyReports' = ExpectedVoters
    /\ UNCHANGED <<jointConsensus, observedVoterCount, voterCountKnown,
                  ambiguousVoterCount, unknownReportLatchedConflict,
                  transitionStarted, transitionStartedWithoutStablePlacement>>

PublishUnknownFollowerConflict ==
    /\ ~reportPresent["peer"]
       \/ reportKnowsVoterSet["peer"]
       \/ reportCount["peer"] # 1
    /\ reportPresent' = [reportPresent EXCEPT !["peer"] = TRUE]
    /\ reportKnowsVoterSet' =
        [reportKnowsVoterSet EXCEPT !["peer"] = FALSE]
    /\ reportCount' = [reportCount EXCEPT !["peer"] = 1]
    /\ UNCHANGED <<leaderKnown, leaderPlaced, healthyReports,
                  jointConsensus, observedVoterCount, voterCountKnown,
                  ambiguousVoterCount, unknownReportLatchedConflict,
                  transitionStarted, transitionStartedWithoutStablePlacement>>

PublishConvergedFollowerReport ==
    /\ ~reportPresent["peer"]
       \/ ~reportKnowsVoterSet["peer"]
       \/ reportCount["peer"] # ExpectedVoters
    /\ reportPresent' = [reportPresent EXCEPT !["peer"] = TRUE]
    /\ reportKnowsVoterSet' =
        [reportKnowsVoterSet EXCEPT !["peer"] = TRUE]
    /\ reportCount' = [reportCount EXCEPT !["peer"] = ExpectedVoters]
    /\ UNCHANGED <<leaderKnown, leaderPlaced, healthyReports,
                  jointConsensus, observedVoterCount, voterCountKnown,
                  ambiguousVoterCount, unknownReportLatchedConflict,
                  transitionStarted, transitionStartedWithoutStablePlacement>>

SetJointConsensus ==
    /\ ~jointConsensus
    /\ jointConsensus' = TRUE
    /\ UNCHANGED <<reportPresent, reportKnowsVoterSet, reportCount,
                  leaderKnown, leaderPlaced, healthyReports,
                  observedVoterCount, voterCountKnown, ambiguousVoterCount,
                  unknownReportLatchedConflict, transitionStarted,
                  transitionStartedWithoutStablePlacement>>

ClearJointConsensus ==
    /\ jointConsensus
    /\ jointConsensus' = FALSE
    /\ UNCHANGED <<reportPresent, reportKnowsVoterSet, reportCount,
                  leaderKnown, leaderPlaced, healthyReports,
                  observedVoterCount, voterCountKnown, ambiguousVoterCount,
                  unknownReportLatchedConflict, transitionStarted,
                  transitionStartedWithoutStablePlacement>>

RecomputePlacementEvidence ==
    LET EvidenceCounts ==
            IF BuggyUnknownReportLatchesAmbiguity
            THEN AllReportedCounts
            ELSE AuthoritativeCounts
        NewAmbiguous == Cardinality(EvidenceCounts) > 1
        NewKnown ==
            /\ Cardinality(AuthoritativeCounts) = 1
            /\ ~NewAmbiguous
        NewObserved ==
            IF Cardinality(AuthoritativeCounts) > 0
            THEN CHOOSE c \in AuthoritativeCounts: TRUE
            ELSE SeedCount
        B1Shape ==
            /\ reportPresent["leader"]
            /\ reportKnowsVoterSet["leader"]
            /\ reportCount["leader"] = ExpectedVoters
            /\ reportPresent["peer"]
            /\ ~reportKnowsVoterSet["peer"]
            /\ reportCount["peer"] # ExpectedVoters
    IN
    /\ \/ observedVoterCount # NewObserved
       \/ voterCountKnown # NewKnown
       \/ ambiguousVoterCount # NewAmbiguous
       \/ (BuggyUnknownReportLatchesAmbiguity
           /\ B1Shape
           /\ ~unknownReportLatchedConflict)
    /\ observedVoterCount' = NewObserved
    /\ voterCountKnown' = NewKnown
    /\ ambiguousVoterCount' = NewAmbiguous
    /\ unknownReportLatchedConflict' =
        (unknownReportLatchedConflict
         \/ (BuggyUnknownReportLatchesAmbiguity /\ B1Shape /\ NewAmbiguous))
    /\ UNCHANGED <<reportPresent, reportKnowsVoterSet, reportCount,
                  leaderKnown, leaderPlaced, healthyReports,
                  jointConsensus, transitionStarted,
                  transitionStartedWithoutStablePlacement>>

StablePlacementReady ==
    /\ leaderKnown
    /\ leaderPlaced
    /\ voterCountKnown
    /\ ~ambiguousVoterCount
    /\ observedVoterCount = ExpectedVoters
    /\ healthyReports >= ExpectedVoters
    /\ ~jointConsensus

StartTransition ==
    /\ ~transitionStarted
    /\ IF BuggyLeaderAloneAdmitsTransition
       THEN leaderKnown /\ leaderPlaced
       ELSE StablePlacementReady
    /\ transitionStarted' = TRUE
    /\ transitionStartedWithoutStablePlacement' =
        (transitionStartedWithoutStablePlacement \/ ~StablePlacementReady)
    /\ UNCHANGED <<reportPresent, reportKnowsVoterSet, reportCount,
                  leaderKnown, leaderPlaced, healthyReports,
                  jointConsensus, observedVoterCount, voterCountKnown,
                  ambiguousVoterCount, unknownReportLatchedConflict>>

Next ==
    \/ PublishLeaderReport
    \/ PublishUnknownFollowerConflict
    \/ PublishConvergedFollowerReport
    \/ SetJointConsensus
    \/ ClearJointConsensus
    \/ RecomputePlacementEvidence
    \/ StartTransition

Spec == Init /\ [][Next]_vars

FairSpec ==
    /\ Spec
    /\ WF_vars(PublishLeaderReport)
    /\ WF_vars(PublishConvergedFollowerReport)
    /\ WF_vars(RecomputePlacementEvidence)
    /\ WF_vars(ClearJointConsensus)
    /\ SF_vars(StartTransition)

TypeOK ==
    /\ reportPresent \in [Stores -> BOOLEAN]
    /\ reportKnowsVoterSet \in [Stores -> BOOLEAN]
    /\ reportCount \in [Stores -> Counts]
    /\ leaderKnown \in BOOLEAN
    /\ leaderPlaced \in BOOLEAN
    /\ healthyReports \in 0..2
    /\ jointConsensus \in BOOLEAN
    /\ observedVoterCount \in 0..2
    /\ voterCountKnown \in BOOLEAN
    /\ ambiguousVoterCount \in BOOLEAN
    /\ unknownReportLatchedConflict \in BOOLEAN
    /\ transitionStarted \in BOOLEAN
    /\ transitionStartedWithoutStablePlacement \in BOOLEAN

UnknownReportsDoNotCreateAuthoritativeConflict ==
    ~unknownReportLatchedConflict

TransitionRequiresStablePlacement ==
    ~transitionStartedWithoutStablePlacement

KnownAndAmbiguousAreExclusive ==
    ~(voterCountKnown /\ ambiguousVoterCount)

EvidenceEventuallyRecoversReadiness ==
    <>StablePlacementReady

TransitionEventuallyStarts ==
    <>transitionStarted

=============================================================================
