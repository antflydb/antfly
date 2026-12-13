\* Copyright 2026 Antfly, Inc.
\* SPDX-License-Identifier: Apache-2.0

---------------------- MODULE QuePaxaSplitPlacement ----------------------
(*
  A catalog worker can observe a placement and fetch the split median while
  another worker reserves a voter replacement. The split worker publishes
  conditionally at the catalog cut it observed. Replacement admission checks
  the committed table transition fence before a predecessor can be sealed.
  A replacement split needs decoder readiness from the catalog and both data
  groups before the source may finalize.

  This model treats each successful readiness check as evidence from the
  required voters. It assumes ordered, durable catalog commands. It leaves
  the shard data, the creation of signed receipts, and agreement out of scope.
*)
EXTENDS Naturals
CONSTANTS MaxEpoch, CheckCatalogCut, CheckTransitionFence, CheckDataDecoders
VARIABLES epoch, revision, observed, replacement, split, splitEpoch, ready

vars == <<epoch, revision, observed, replacement, split, splitEpoch, ready>>
Checks == {"catalog", "source", "destination"}
SplitActive == split \in {"admitted", "finalized"}
RequiredChecks == IF splitEpoch = 1 THEN {"catalog"} ELSE Checks

Init ==
    /\ epoch = 1 /\ revision = 1 /\ observed = 0
    /\ replacement = "none" /\ split = "none" /\ splitEpoch = 0
    /\ ready = {}

ObserveSplitCandidate ==
    /\ split = "none" /\ replacement = "none"
    /\ observed' = revision
    /\ UNCHANGED <<epoch, revision, replacement, split, splitEpoch, ready>>

AdmitSplit ==
    /\ split = "none" /\ observed # 0
    /\ (~CheckCatalogCut \/ observed = revision)
    /\ split' = "admitted" /\ splitEpoch' = epoch
    /\ revision' = revision + 1
    /\ UNCHANGED <<epoch, observed, replacement, ready>>

ReserveReplacement ==
    /\ epoch < MaxEpoch /\ replacement = "none"
    /\ (~CheckTransitionFence \/ ~SplitActive)
    /\ replacement' = "reserved" /\ revision' = revision + 1
    /\ UNCHANGED <<epoch, observed, split, splitEpoch, ready>>

SealPredecessor ==
    /\ replacement = "reserved"
    /\ replacement' = "sealed"
    /\ UNCHANGED <<epoch, revision, observed, split, splitEpoch, ready>>

ActivateReplacement ==
    /\ replacement = "sealed"
    /\ epoch' = epoch + 1 /\ replacement' = "none"
    /\ revision' = revision + 1
    /\ UNCHANGED <<observed, split, splitEpoch, ready>>

ObserveReadiness(check) ==
    /\ split = "admitted"
    /\ ready' = ready \cup {check}
    /\ UNCHANGED <<epoch, revision, observed, replacement, split, splitEpoch>>

FinalizeSource ==
    /\ split = "admitted" /\ "catalog" \in ready
    /\ (~CheckDataDecoders \/ RequiredChecks \subseteq ready)
    /\ split' = "finalized"
    /\ UNCHANGED <<epoch, revision, observed, replacement, splitEpoch, ready>>

PublishSplit ==
    /\ split = "finalized"
    /\ split' = "published" /\ revision' = revision + 1
    /\ UNCHANGED <<epoch, observed, replacement, splitEpoch, ready>>

Next == ObserveSplitCandidate \/ AdmitSplit
        \/ ReserveReplacement \/ SealPredecessor \/ ActivateReplacement
        \/ (\E check \in Checks : ObserveReadiness(check))
        \/ FinalizeSource \/ PublishSplit

Spec == Init /\ [][Next]_vars
SplitRetainsPlacement == SplitActive => (epoch = splitEpoch /\ replacement = "none")
FinalizationHasRequiredDecoders ==
    split \in {"finalized", "published"} => RequiredChecks \subseteq ready

=========================================================================
