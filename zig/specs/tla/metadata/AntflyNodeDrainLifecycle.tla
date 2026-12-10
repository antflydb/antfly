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

-------------------------- MODULE AntflyNodeDrainLifecycle --------------------------
(*
  Node drain / scale-down lifecycle: request, cancel, debt-fenced finalize
  with a durable `finalizing` state, and the apply-time finalize retrigger.

  Code anchors (zig/pkg/antfly/src/metadata/):
  - table_manager.zig: node_lifecycle_active / _draining / _finalizing,
    NodeRecord.lifecycle, StoreRecord.drain_requested, storeHasTerminationDebt
    (group_statuses + runtime_statuses = observational store debt).
  - node_operations.zig: Operations.requestShutdown / cancelShutdown /
    finalizeShutdown; nodeFinalizeUnsafe (preflight on a snapshot: rejects an
    active node, any placement intent on the node, any store debt);
    preserveLifecycleAndDrainIntent (registration keeps a non-active lifecycle).
  - storage/raft_apply_store.zig: applyNodeShutdownRequestTxn (never demotes
    finalizing), applyNodeShutdownCancelTxn, applyNodeShutdownFinalizeTxn
    (active -> no-op; nodeHasPlacementIntentTxn / storeHasTerminationDebt /
    initialFkStoreHasLivePlacementTxn -> persist `finalizing`, else delete node
    and stores), retryPendingNodeShutdownFinalizeTxn (called from store
    reports/heartbeats/upserts, remove_store, remove_replica_intent and
    remove_fk_initial_replica_intent apply), applyPlacementCompareAndUpsertTxn
    (expected_target_drain_requested fence; drained targets accept only
    draining/retiring serving states), applyPlacementRemoveIfVersionTxn,
    encodeRegistrationNodeRecordTxn.
  - admin_read_operations.zig: Operations.nodeShutdownStatus ->
    buildNodeShutdownStatus (safe_to_terminate = not_found or
    administratively draining with zero placement/group/runtime debt). It reads
    source.snapshot() (admin_snapshot), not linearizable_snapshot.
  - http_server.zig: GET/PUT/DELETE /internal/v1/nodes/{id}/shutdown and
    DELETE /internal/v1/nodes/{id} (409 on ActiveNodeFinalizeRejected).
  - zig/SCALING.md "Operator Scale-Down Protocol" / "Shutdown Finalization".

  What it checks:
  - NoDeleteWithPlacement / NoDeleteWithStoreDebt: the node record is never
    deleted while placement or reported store debt remains, including store
    debt that a live node reports between the finalize preflight and apply.
  - FinalizingImpliesDebt: every debt-clearing apply retriggers the parked
    finalize in the same transaction, so `finalizing` never sits debt-free.
  - DrainStateConsistent: node lifecycle and store drain flag agree across
    request, cancel, finalize and re-registration.
  - SafeReportImpliesNoPlacement / TerminatedNodeHasNoPlacement: a
    safe_to_terminate the operator acted on stays true (placement cannot reach
    a draining target past the CAS drain fence).
  - FinalizeCompletesWhilePodAlive (liveness): a parked finalize completes or
    is cancelled once debt clears, across metadata leader changes.

  Deliberate omissions: one node with one store (request/cancel flip every
  store of the node in one transaction, so more stores add no interleaving);
  the reconciler is abstracted to "host while placed, tear down when not";
  raft conf changes behind evacuation are one step guarded by otherVoter;
  store report pages/generations are assumed delivered in order; the
  insufficient-voter "blocked" phase is not modeled separately (evacuation is
  disabled until AddOtherVoter); re-registration after deletion (fresh active
  node with the same id) and requests against an unknown node id are out of
  scope.

  Bounds: Groups = {g1, g2}; MaxLeaderChanges = 1; MaxCancels = 1.

  Check ids: AntflyNodeDrainLifecycle (positive, safety + liveness);
  AntflyNodeDrainLifecycleBadFinalizeSkipsDebtCheck,
  ...BadApplyTrustsPreflight, ...BadNoRetriggerOnReport,
  ...BadRegistrationClearsDrain, ...BadIgnoreDrainFence,
  ...BadIgnoreDrainFenceTerminated, ...BadStaleStatusRead,
  ...BadRequestRegressesFinalizing, ...BadFinalizingVolatile.

  Correspondence tier: hand-modeled from the anchors above. Related tests:
  raft_apply_store "waits for termination debt before finalizing node
  shutdown"; node_operations "preserve pending finalization on shutdown
  retry" and "reject finalization while termination debt remains";
  admin_read_operations "shutdown status exposes pending finalization".

  Trace event vocabulary (simulator export; one event per committed apply or
  operator/runtime step, fields in parentheses):
    node_shutdown_request(node)             -> RequestShutdown
    node_shutdown_cancel(node)              -> CancelShutdown
    node_finalize_preflight(node, ok)       -> FinalizePropose
    node_finalize_apply(node, outcome=noop|finalizing|deleted) -> FinalizeApply
    node_finalize_retry(node, outcome)      -> retrigger inside Evacuate/NodeReport
    placement_cas(group, node, expected_drain, accepted) -> PlacementPropose/Apply
    placement_remove(group, node)           -> EvacuateReplica
    store_report(store, groups)             -> NodeReport
    node_register(node, lifecycle)          -> ReRegister
    node_shutdown_status(node, safe, phase) -> StatusRead
    metadata_leader_change(term)            -> LeaderChange
*)

EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    BuggyFinalizeSkipsDebtCheck,    \* neither preflight nor apply check debt
    BuggyApplyTrustsPreflight,      \* apply deletes without re-checking debt
    BuggyNoRetriggerOnReport,       \* store reports do not retry finalize
    BuggyRegistrationClearsDrain,   \* registration resets lifecycle to active
    BuggyIgnoreDrainFence,          \* placement CAS ignores target drain flag
    BuggyStaleStatusRead,           \* status served from a lagging snapshot
    BuggyRequestRegressesFinalizing,\* request retry demotes finalizing
    BuggyFinalizingVolatile         \* finalizing kept only in leader memory

Groups == {"g1", "g2"}
MaxLeaderChanges == 1
MaxCancels == 1

Lifecycles == {"active", "draining", "finalizing", "deleted"}

VARIABLES
    node,             \* durable NodeRecord.lifecycle, or "deleted"
    storeDrain,       \* durable StoreRecord.drain_requested
    placement,        \* durable placement intents targeting this node
    storeDebt,        \* durable reported group/runtime statuses of the store
    otherVoter,       \* [Groups -> BOOLEAN] another voter exists elsewhere
    hosted,           \* groups the data node actually runs
    podAlive,         \* data node process exists
    scaleDown,        \* operator is in the scale-down flow
    safeSeen,         \* operator observed safe_to_terminate in this flow
    view,             \* snapshot a status read may be served from
    finalizePending,  \* finalize command proposed after a passing preflight
    pendingPlace,     \* placement CAS proposals: group -> expected drain flag
    deletedStoreDebt, \* store debt erased by the delete (history of the apply)
    leaderChanges,
    cancels

vars == <<node, storeDrain, placement, storeDebt, otherVoter, hosted, podAlive,
          scaleDown, safeSeen, view, finalizePending, pendingPlace,
          deletedStoreDebt, leaderChanges, cancels>>

Debt(p, d) == p # {} \/ d # {}

CurrentView == [node |-> node, drain |-> storeDrain,
                placement |-> placement, debt |-> storeDebt]

\* buildNodeShutdownStatus over a snapshot.
SafeIn(v) ==
    \/ v.node = "deleted"
    \/ /\ (v.node \in {"draining", "finalizing"} \/ v.drain)
       /\ ~Debt(v.placement, v.debt)

Init ==
    /\ node = "active"
    /\ storeDrain = FALSE
    /\ placement \in SUBSET Groups
    /\ storeDebt = placement
    /\ hosted = placement
    /\ otherVoter \in [Groups -> BOOLEAN]
    /\ podAlive = TRUE
    /\ scaleDown = FALSE
    /\ safeSeen = FALSE
    /\ view = [node |-> "active", drain |-> FALSE,
               placement |-> placement, debt |-> placement]
    /\ finalizePending = FALSE
    /\ pendingPlace = [g \in {} |-> FALSE]
    /\ deletedStoreDebt = {}
    /\ leaderChanges = 0
    /\ cancels = 0

\* applyNodeShutdownFinalizeTxn on a given post-state of placement/debt.
\* Returns the resulting lifecycle; deletion clears the store.
FinalizeOutcome(lc, p, d) ==
    IF lc \notin {"draining", "finalizing"} THEN lc
    ELSE IF Debt(p, d) /\ ~BuggyFinalizeSkipsDebtCheck /\ ~BuggyApplyTrustsPreflight
         THEN "finalizing"
         ELSE "deleted"

\* retryPendingNodeShutdownFinalizeTxn: only a finalizing node is retried.
Retry(lc, p, d) ==
    IF lc = "finalizing" THEN FinalizeOutcome(lc, p, d) ELSE lc

\* ---------------------------------------------------------------------------
\* Operator / admin API

\* PUT .../shutdown -> applyNodeShutdownRequestTxn (one raft transaction).
RequestShutdown ==
    /\ podAlive
    /\ node # "deleted"
    /\ ~scaleDown
    /\ node' = IF node = "finalizing" /\ ~BuggyRequestRegressesFinalizing
               THEN "finalizing" ELSE "draining"
    /\ storeDrain' = TRUE
    /\ scaleDown' = TRUE
    /\ safeSeen' = FALSE
    /\ UNCHANGED <<placement, storeDebt, otherVoter, hosted, podAlive, view,
                   finalizePending, pendingPlace, deletedStoreDebt,
                   leaderChanges, cancels>>

\* An idempotent request retry while already draining or finalizing.
RetryRequestShutdown ==
    /\ scaleDown
    /\ node \in {"draining", "finalizing"}
    /\ node' = IF node = "finalizing" /\ ~BuggyRequestRegressesFinalizing
               THEN "finalizing" ELSE "draining"
    /\ storeDrain' = TRUE
    /\ UNCHANGED <<placement, storeDebt, otherVoter, hosted, podAlive,
                   scaleDown, safeSeen, view, finalizePending, pendingPlace,
                   deletedStoreDebt, leaderChanges, cancels>>

\* DELETE .../shutdown -> applyNodeShutdownCancelTxn. The operator cancels only
\* while the pod still exists (SCALING.md), and leaves the scale-down flow.
CancelShutdown ==
    /\ podAlive
    /\ node \in {"draining", "finalizing"}
    /\ cancels < MaxCancels
    /\ node' = "active"
    /\ storeDrain' = FALSE
    /\ scaleDown' = FALSE
    /\ safeSeen' = FALSE
    /\ cancels' = cancels + 1
    /\ UNCHANGED <<placement, storeDebt, otherVoter, hosted, podAlive, view,
                   finalizePending, pendingPlace, deletedStoreDebt,
                   leaderChanges>>

\* GET .../shutdown. The linearizable path reads committed state; the
\* mutant reads whatever snapshot a lagging replica last applied.
StatusRead ==
    /\ scaleDown
    /\ safeSeen' = SafeIn(IF BuggyStaleStatusRead THEN view ELSE CurrentView)
    /\ UNCHANGED <<node, storeDrain, placement, storeDebt, otherVoter, hosted,
                   podAlive, scaleDown, view, finalizePending, pendingPlace,
                   deletedStoreDebt, leaderChanges, cancels>>

\* A metadata replica catches up to the committed state.
ViewCatchUp ==
    /\ view # CurrentView
    /\ view' = CurrentView
    /\ UNCHANGED <<node, storeDrain, placement, storeDebt, otherVoter, hosted,
                   podAlive, scaleDown, safeSeen, finalizePending,
                   pendingPlace, deletedStoreDebt, leaderChanges, cancels>>

\* Operator reduces the StatefulSet only after observing safe_to_terminate.
Terminate ==
    /\ podAlive
    /\ scaleDown
    /\ safeSeen
    /\ podAlive' = FALSE
    /\ hosted' = {}
    /\ UNCHANGED <<node, storeDrain, placement, storeDebt, otherVoter,
                   scaleDown, safeSeen, view, finalizePending, pendingPlace,
                   deletedStoreDebt, leaderChanges, cancels>>

\* DELETE /internal/v1/nodes/{id}: nodeFinalizeUnsafe preflight on the leader's
\* snapshot, then a finalize_node_shutdown proposal. The API does not require
\* the pod to be gone, so debt can still appear before the apply.
FinalizePropose ==
    /\ ~finalizePending
    /\ node \in {"draining", "finalizing"}
    /\ BuggyFinalizeSkipsDebtCheck \/ ~Debt(placement, storeDebt)
    /\ finalizePending' = TRUE
    /\ UNCHANGED <<node, storeDrain, placement, storeDebt, otherVoter, hosted,
                   podAlive, scaleDown, safeSeen, view, pendingPlace,
                   deletedStoreDebt, leaderChanges, cancels>>

FinalizeApply ==
    /\ finalizePending
    /\ finalizePending' = FALSE
    /\ LET out == FinalizeOutcome(node, placement, storeDebt) IN
       /\ node' = out
       /\ IF out = "deleted" /\ node # "deleted"
          THEN /\ storeDrain' = FALSE
               /\ storeDebt' = {}
               /\ deletedStoreDebt' = deletedStoreDebt \cup storeDebt
          ELSE UNCHANGED <<storeDrain, storeDebt, deletedStoreDebt>>
    /\ UNCHANGED <<placement, otherVoter, hosted, podAlive, scaleDown,
                   safeSeen, view, pendingPlace, leaderChanges, cancels>>

\* ---------------------------------------------------------------------------
\* Placement controller

\* Planner snapshot sees an active, undrained target and proposes a placement
\* CAS carrying expected_target_drain_requested = FALSE.
PlacementPropose(g) ==
    /\ node = "active"
    /\ ~storeDrain
    /\ g \notin placement
    /\ g \notin DOMAIN pendingPlace
    /\ pendingPlace' = pendingPlace @@ (g :> storeDrain)
    /\ UNCHANGED <<node, storeDrain, placement, storeDebt, otherVoter, hosted,
                   podAlive, scaleDown, safeSeen, view, finalizePending,
                   deletedStoreDebt, leaderChanges, cancels>>

\* applyPlacementCompareAndUpsertTxn: a missing store or a changed drain flag
\* rejects the CAS; a new serving placement cannot target a drained store.
PlacementApply(g) ==
    /\ g \in DOMAIN pendingPlace
    /\ pendingPlace' = [h \in DOMAIN pendingPlace \ {g} |-> pendingPlace[h]]
    /\ placement' =
        IF node # "deleted" /\
           (storeDrain = pendingPlace[g] \/ BuggyIgnoreDrainFence)
        THEN placement \cup {g}
        ELSE placement
    /\ UNCHANGED <<node, storeDrain, storeDebt, otherVoter, hosted, podAlive,
                   scaleDown, safeSeen, view, finalizePending,
                   deletedStoreDebt, leaderChanges, cancels>>

\* Evacuation: a replacement voter exists elsewhere, conf change done, then
\* remove_replica_intent -> applyPlacementRemoveIfVersionTxn + retry.
EvacuateReplica(g) ==
    /\ node \in {"draining", "finalizing"}
    /\ g \in placement
    /\ otherVoter[g]
    /\ placement' = placement \ {g}
    /\ LET out == Retry(node, placement', storeDebt) IN
       /\ node' = out
       /\ IF out = "deleted" /\ node # "deleted"
          THEN /\ storeDrain' = FALSE
               /\ storeDebt' = {}
               /\ deletedStoreDebt' = deletedStoreDebt \cup storeDebt
          ELSE UNCHANGED <<storeDrain, storeDebt, deletedStoreDebt>>
    /\ UNCHANGED <<otherVoter, hosted, podAlive, scaleDown, safeSeen, view,
                   finalizePending, pendingPlace, leaderChanges, cancels>>

\* Operator repair of a single-voter group.
AddOtherVoter(g) ==
    /\ ~otherVoter[g]
    /\ otherVoter' = [otherVoter EXCEPT ![g] = TRUE]
    /\ UNCHANGED <<node, storeDrain, placement, storeDebt, hosted, podAlive,
                   scaleDown, safeSeen, view, finalizePending, pendingPlace,
                   deletedStoreDebt, leaderChanges, cancels>>

\* ---------------------------------------------------------------------------
\* Data node

NodeHost(g) ==
    /\ podAlive
    /\ g \in placement
    /\ g \notin hosted
    /\ hosted' = hosted \cup {g}
    /\ UNCHANGED <<node, storeDrain, placement, storeDebt, otherVoter,
                   podAlive, scaleDown, safeSeen, view, finalizePending,
                   pendingPlace, deletedStoreDebt, leaderChanges, cancels>>

NodeTeardown(g) ==
    /\ podAlive
    /\ g \in hosted
    /\ g \notin placement
    /\ hosted' = hosted \ {g}
    /\ UNCHANGED <<node, storeDrain, placement, storeDebt, otherVoter,
                   podAlive, scaleDown, safeSeen, view, finalizePending,
                   pendingPlace, deletedStoreDebt, leaderChanges, cancels>>

\* Store status report / heartbeat apply, followed by the finalize retry.
NodeReport ==
    /\ podAlive
    /\ node # "deleted"
    /\ storeDebt # hosted
    /\ LET out == IF BuggyNoRetriggerOnReport THEN node
                  ELSE Retry(node, placement, hosted) IN
       /\ node' = out
       /\ IF out = "deleted" /\ node # "deleted"
          THEN /\ storeDrain' = FALSE
               /\ storeDebt' = {}
               /\ deletedStoreDebt' = deletedStoreDebt \cup hosted
          ELSE /\ storeDebt' = hosted
               /\ UNCHANGED <<storeDrain, deletedStoreDebt>>
    /\ UNCHANGED <<placement, otherVoter, hosted, podAlive, scaleDown,
                   safeSeen, view, finalizePending, pendingPlace,
                   leaderChanges, cancels>>

\* Self-registration after a node restart (encodeRegistrationNodeRecordTxn,
\* preserveLifecycleAndDrainIntent). The mutant restores the historical bug
\* where registration reset the lifecycle while store drain flags remained.
ReRegister ==
    /\ podAlive
    /\ node \in {"draining", "finalizing"}
    /\ BuggyRegistrationClearsDrain
    /\ node' = "active"
    /\ UNCHANGED <<storeDrain, placement, storeDebt, otherVoter, hosted,
                   podAlive, scaleDown, safeSeen, view, finalizePending,
                   pendingPlace, deletedStoreDebt, leaderChanges, cancels>>

\* ---------------------------------------------------------------------------
\* Metadata leader change: durable state is untouched; in-flight proposals may
\* be lost. The mutant keeps `finalizing` in leader memory only.
LeaderChange ==
    /\ leaderChanges < MaxLeaderChanges
    /\ leaderChanges' = leaderChanges + 1
    /\ finalizePending' \in {finalizePending, FALSE}
    /\ \E keep \in SUBSET DOMAIN pendingPlace:
          pendingPlace' = [h \in keep |-> pendingPlace[h]]
    /\ node' = IF BuggyFinalizingVolatile /\ node = "finalizing"
               THEN "draining" ELSE node
    /\ UNCHANGED <<storeDrain, placement, storeDebt, otherVoter, hosted,
                   podAlive, scaleDown, safeSeen, view, deletedStoreDebt,
                   cancels>>

Next ==
    \/ RequestShutdown
    \/ RetryRequestShutdown
    \/ CancelShutdown
    \/ StatusRead
    \/ ViewCatchUp
    \/ Terminate
    \/ FinalizePropose
    \/ FinalizeApply
    \/ NodeReport
    \/ ReRegister
    \/ LeaderChange
    \/ \E g \in Groups:
        \/ PlacementPropose(g)
        \/ PlacementApply(g)
        \/ EvacuateReplica(g)
        \/ AddOtherVoter(g)
        \/ NodeHost(g)
        \/ NodeTeardown(g)

Spec == Init /\ [][Next]_vars

\* Progress assumptions: the reconciler, data node, evacuation, operator voter
\* repair and committed proposals all eventually run. Operator choices
\* (request, cancel, finalize, terminate, retry) carry no fairness.
Fairness ==
    /\ WF_vars(NodeReport)
    /\ WF_vars(FinalizeApply)
    /\ WF_vars(ViewCatchUp)
    /\ \A g \in Groups:
        /\ WF_vars(EvacuateReplica(g))
        /\ WF_vars(AddOtherVoter(g))
        /\ WF_vars(NodeHost(g))
        /\ WF_vars(NodeTeardown(g))
        /\ WF_vars(PlacementApply(g))

FairSpec == Spec /\ Fairness

\* ---------------------------------------------------------------------------
\* Properties

TypeOK ==
    /\ node \in Lifecycles
    /\ storeDrain \in BOOLEAN
    /\ placement \subseteq Groups
    /\ storeDebt \subseteq Groups
    /\ otherVoter \in [Groups -> BOOLEAN]
    /\ hosted \subseteq Groups
    /\ podAlive \in BOOLEAN
    /\ scaleDown \in BOOLEAN
    /\ safeSeen \in BOOLEAN
    /\ finalizePending \in BOOLEAN
    /\ DOMAIN pendingPlace \subseteq Groups
    /\ deletedStoreDebt \subseteq Groups
    /\ leaderChanges \in 0..MaxLeaderChanges
    /\ cancels \in 0..MaxCancels

\* Node lifecycle and store drain flags are written in the same transactions.
DrainStateConsistent ==
    /\ node \in {"draining", "finalizing"} => storeDrain
    /\ node = "active" => ~storeDrain

\* Placement is the durable deletion fence; a deleted node keeps no placement.
NoDeleteWithPlacement ==
    node = "deleted" => placement = {}

\* The delete never erased a store that still reported hosted groups.
NoDeleteWithStoreDebt ==
    deletedStoreDebt = {}

\* Every debt-clearing apply retries the parked finalize atomically.
FinalizingImpliesDebt ==
    node = "finalizing" => Debt(placement, storeDebt)

\* The safe_to_terminate the operator is acting on remains true.
SafeReportImpliesNoPlacement ==
    (scaleDown /\ safeSeen) => placement = {}

\* The operator stake: the terminated node owns no placement.
TerminatedNodeHasNoPlacement ==
    ~podAlive => placement = {}

\* Liveness: while the data node keeps running, a parked finalize is
\* eventually completed (or explicitly cancelled). Stale store debt from a
\* terminated pod can park it forever; see the report.
FinalizeCompletesWhilePodAlive ==
    <>[]podAlive =>
        [](node = "finalizing" => <>(node \in {"deleted", "active"}))

=============================================================================
