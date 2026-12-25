\* Copyright 2026 Antfly, Inc.
\* SPDX-License-Identifier: Apache-2.0

---------------------- MODULE QuePaxaSplitPlacement ----------------------
(*
  A catalog worker can observe a placement and fetch the split median while
  another worker reserves a voter replacement. The split worker publishes
  conditionally at the catalog cut it observed. Replacement admission checks
  the committed table transition fence before a predecessor can be sealed.
  A replacement split needs decoder readiness from the catalog and both data
  groups before the source may finalize. The source can report an unsafe
  identity and later recover. A worker may pause between checking identity
  and publishing either rollback or the irreversible finalizing phase.

  This model treats each successful readiness check as evidence from the
  required voters. It assumes ordered, durable catalog commands. It leaves
  the shard data, the creation of signed receipts, and agreement out of scope.
*)
EXTENDS Naturals
CONSTANTS MaxEpoch, CheckCatalogCut, CheckTransitionFence, CheckDataDecoders
VARIABLES epoch, revision, observed, replacement, split, splitEpoch, ready, report, checked, decidedAt

vars == <<epoch, revision, observed, replacement, split, splitEpoch, ready, report, checked, decidedAt>>
Checks == {"catalog", "source", "destination"}
SplitActive == split \in {"admitted", "finalizing", "finalized", "rolling_back"}
RequiredChecks == IF splitEpoch = 1 THEN {"catalog"} ELSE Checks

Init ==
    /\ epoch = 1 /\ revision = 1 /\ observed = 0
    /\ replacement = "none" /\ split = "none" /\ splitEpoch = 0
    /\ ready = {} /\ report = 0 /\ checked = [cut |-> 0, unsafe |-> FALSE] /\ decidedAt = 0

ObserveSplitCandidate ==
    /\ split = "none" /\ replacement = "none"
    /\ observed' = revision
    /\ UNCHANGED <<decidedAt, report, checked, epoch, revision, replacement, split, splitEpoch, ready>>

AdmitSplit ==
    /\ split = "none" /\ observed # 0
    /\ (~CheckCatalogCut \/ observed = revision)
    /\ split' = "admitted" /\ splitEpoch' = epoch
    /\ revision' = revision + 1
    /\ UNCHANGED <<decidedAt, report, checked, epoch, observed, replacement, ready>>

ReserveReplacement ==
    /\ epoch < MaxEpoch /\ replacement = "none"
    /\ (~CheckTransitionFence \/ ~SplitActive)
    /\ replacement' = "reserved" /\ revision' = revision + 1
    /\ UNCHANGED <<decidedAt, report, checked, epoch, observed, split, splitEpoch, ready>>

SealPredecessor ==
    /\ replacement = "reserved"
    /\ replacement' = "sealed"
    /\ UNCHANGED <<decidedAt, report, checked, epoch, revision, observed, split, splitEpoch, ready>>

ActivateReplacement ==
    /\ replacement = "sealed"
    /\ epoch' = epoch + 1 /\ replacement' = "none"
    /\ revision' = revision + 1
    /\ UNCHANGED <<decidedAt, report, checked, observed, split, splitEpoch, ready>>

ObserveReadiness(check) ==
    /\ split = "admitted"
    /\ ready' = ready \cup {check}
    /\ UNCHANGED <<decidedAt, report, checked, epoch, revision, observed, replacement, split, splitEpoch>>

ObserveIdentity ==
    /\ split = "admitted"
    /\ checked' = [cut |-> revision, unsafe |-> report = 1]
    /\ UNCHANGED <<decidedAt, epoch, revision, observed, replacement, split, splitEpoch, ready, report>>

ChangeIdentity ==
    /\ split \in {"admitted", "finalizing", "rolling_back"} /\ report < 2
    /\ report' = report + 1 /\ revision' = revision + 1
    /\ UNCHANGED <<decidedAt, epoch, observed, replacement, split, splitEpoch, ready, checked>>

\* Report 1 is unsafe. Report 2 is the subsequent recovery. The worker
\* acts on its observation even if a new report arrived in the meantime.
CurrentCheck == checked.cut # 0 /\ (~CheckCatalogCut \/ checked.cut = revision)

BeginRollback ==
    /\ split = "admitted" /\ CurrentCheck /\ checked.unsafe
    /\ split' = "rolling_back" /\ decidedAt' = revision
    /\ UNCHANGED <<report, checked, epoch, revision, observed, replacement, splitEpoch, ready>>

BeginFinalizing ==
    /\ CurrentCheck /\ ~checked.unsafe
    /\ split = "admitted" /\ "catalog" \in ready
    /\ (~CheckDataDecoders \/ RequiredChecks \subseteq ready)
    /\ split' = "finalizing" /\ decidedAt' = revision
    /\ UNCHANGED <<report, checked, epoch, revision, observed, replacement, splitEpoch, ready>>

FinalizeSource ==
    /\ split = "finalizing"
    /\ split' = "finalized"
    /\ UNCHANGED <<decidedAt, report, checked, epoch, revision, observed, replacement, splitEpoch, ready>>

PublishSplit ==
    /\ split = "finalized"
    /\ split' = "published" /\ revision' = revision + 1
    /\ UNCHANGED <<decidedAt, report, checked, epoch, observed, replacement, splitEpoch, ready>>

Next == ObserveSplitCandidate \/ AdmitSplit
        \/ ReserveReplacement \/ SealPredecessor \/ ActivateReplacement
        \/ (\E check \in Checks : ObserveReadiness(check))
        \/ ObserveIdentity \/ ChangeIdentity \/ BeginRollback \/ BeginFinalizing
        \/ FinalizeSource \/ PublishSplit

IdentityDecisionCurrent ==
    decidedAt # 0 => decidedAt = checked.cut

Spec == Init /\ [][Next]_vars
SplitRetainsPlacement == SplitActive => (epoch = splitEpoch /\ replacement = "none")
FinalizationHasRequiredDecoders ==
    split \in {"finalized", "published"} => RequiredChecks \subseteq ready

=========================================================================
