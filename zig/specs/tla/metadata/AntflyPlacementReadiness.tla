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
    The healthy-voter count is recomputed from distinct reporting voter
    stores, so a leader report alone never satisfies a two-voter group.
  - Known and ambiguous evidence are exclusive (KnownAndAmbiguousAreExclusive).
  - The healthy-voter count never exceeds the number of stores that have
    reported (HealthyCountNeverExceedsReporters).
  - Liveness (heavy-liveness): once authoritative evidence converges (the
    peer's known report stays, PeerEvidenceConverges), recomputation recovers
    readiness and the transition starts.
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
AntflyPlacementReadinessBadLeaderAloneAdmitsTransition,
AntflyPlacementReadinessBadLeaderReportCountsAllVoters.

Correspondence: test-backed ("metadata reconciler requires exact leader voter
evidence for placement readiness"). TraceAntflyPlacementReadiness.tla defines
the trace event vocabulary but has no live source yet.
*)

EXTENDS Naturals, FiniteSets, TLC

CONSTANTS BuggyUnknownReportLatchesAmbiguity,
          BuggyLeaderAloneAdmitsTransition,
          BuggyLeaderReportCountsAllVoters

ASSUME /\ BuggyUnknownReportLatchesAmbiguity \in BOOLEAN
       /\ BuggyLeaderAloneAdmitsTransition \in BOOLEAN
       /\ BuggyLeaderReportCountsAllVoters \in BOOLEAN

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

\* state.zig mergeHealthyGroupStatuses counts distinct (group, store) reports
\* with local_voter from live, healthy stores. The membership sources
\* (data/runtime.zig GroupMembershipSource) set local_voter only from a known
\* raft conf_state and return voter_set_known = FALSE (and local_voter =
\* FALSE) without one, so here a store is a healthy voter reporter exactly
\* when its report knows the voter set (both modeled stores are voters).
\* BuggyLeaderReportCountsAllVoters: the leader's report stands for every
\* expected voter (this model's behavior before review finding 16).
HealthyVoterReporters ==
    IF BuggyLeaderReportCountsAllVoters /\ "leader" \in AuthoritativeStores
    THEN ExpectedVoters
    ELSE Cardinality(AuthoritativeStores)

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
    /\ reportPresent' = [reportPresent EXCEPT !["leader"] = TRUE]
    /\ reportKnowsVoterSet' =
        [reportKnowsVoterSet EXCEPT !["leader"] = TRUE]
    /\ reportCount' = [reportCount EXCEPT !["leader"] = ExpectedVoters]
    /\ leaderKnown' = TRUE
    /\ leaderPlaced' = TRUE
    /\ UNCHANGED <<healthyReports, jointConsensus, observedVoterCount, voterCountKnown,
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
       \/ healthyReports # HealthyVoterReporters
       \/ ambiguousVoterCount # NewAmbiguous
       \/ (BuggyUnknownReportLatchesAmbiguity
           /\ B1Shape
           /\ ~unknownReportLatchedConflict)
    /\ observedVoterCount' = NewObserved
    /\ voterCountKnown' = NewKnown
    /\ healthyReports' = HealthyVoterReporters
    /\ ambiguousVoterCount' = NewAmbiguous
    /\ unknownReportLatchedConflict' =
        (unknownReportLatchedConflict
         \/ (BuggyUnknownReportLatchesAmbiguity /\ B1Shape /\ NewAmbiguous))
    /\ UNCHANGED <<reportPresent, reportKnowsVoterSet, reportCount,
                  leaderKnown, leaderPlaced,
                  jointConsensus, transitionStarted,
                  transitionStartedWithoutStablePlacement>>

\* service.zig transitionStatusStablePlacementReadiness:
\* healthy_voter_reports < voter_count -> insufficient_healthy_voters.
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

\* The healthy-voter count is a count of distinct stores that reported.
HealthyCountNeverExceedsReporters ==
    healthyReports <= Cardinality(PresentStores)

KnownAndAmbiguousAreExclusive ==
    ~(voterCountKnown /\ ambiguousVoterCount)

\* Environment assumption for liveness: authoritative evidence converges, i.e.
\* the peer eventually reports a known voter set for good. Without it the peer
\* may alternate between converged and unknown reports forever, and the
\* healthy-voter count (distinct reporting voters) never reaches two.
PeerEvidenceConverges ==
    <>[](reportPresent["peer"] /\ reportKnowsVoterSet["peer"])

EvidenceEventuallyRecoversReadiness ==
    PeerEvidenceConverges => <>StablePlacementReady

TransitionEventuallyStarts ==
    PeerEvidenceConverges => <>transitionStarted

=============================================================================
