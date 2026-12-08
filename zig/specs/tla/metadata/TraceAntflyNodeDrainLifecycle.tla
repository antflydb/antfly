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

------------------- MODULE TraceAntflyNodeDrainLifecycle -------------------
(*
  Trace validation of AntflyNodeDrainLifecycle against NDJSON exported from
  the VOPR scenario "node-drain-lifecycle" (zig/pkg/antfly/src/vopr/node_drain.zig):

    vopr run --scenario node-drain --seed <n> --trace-out <h.voprtrace>
    vopr tla --trace <h.voprtrace> --domain drain --out <h.ndjson>

  The scenario applies committed transition commands to the production
  metadata apply store (storage/raft_apply_store.zig:
  applyNodeShutdownRequestTxn / CancelTxn / FinalizeTxn,
  applyPlacementCompareAndUpsertTxn with expected_target_drain_requested,
  applyPlacementRemoveIfVersionTxn, upsert_store, and the
  retryPendingNodeShutdownFinalizeTxn retrigger inside the last two). It
  plays the operator, the placement controller and the data node itself.

  Every event names the model action of its step and carries the durable
  state read back from the apply store afterwards:
    {"tag":"antfly-trace","event":{"name","group","state":{
       "node": active|draining|finalizing|deleted, "drain": bool,
       "placement": [groups on the node], "debt": [groups the store reports]}}}
  Event names: Init (setup, first line), RequestShutdown,
  RetryRequestShutdown, CancelShutdown, FinalizePropose (the driver's copy of
  the nodeFinalizeUnsafe preflight passed), FinalizeApply,
  PlacementPropose(g), PlacementApply(g), EvacuateReplica(g), NodeHost(g),
  NodeTeardown(g), NodeReport. Group ids 41/42 are exported as g1/g2.

  Each event must match its named action with the observed post-state for
  node, storeDrain, placement and storeDebt; every other variable (hosted,
  otherVoter, pendingPlace, finalizePending, ...) is left to the model.
  There are no silent steps: the scenario performs no status read,
  termination, leader change or registration, so StatusRead, ViewCatchUp,
  Terminate, LeaderChange and ReRegister are never used.

  Runs against real exports with `make tla-conformance SCENARIO=node-drain
  TLA_CONFORMANCE_DOMAIN=drain
  TRACE_MODEL_CONFORMANCE=TraceAntflyNodeDrainLifecycle`.
*)

EXTENDS AntflyNodeDrainLifecycle, Json, IOUtils, Sequences, TLC

ASSUME TLCGet("config").mode = "bfs"
ASSUME TLCGet("config").worker = 1

JsonFile == IF "JSON" \in DOMAIN IOEnv THEN IOEnv.JSON ELSE "./drain.ndjson"

TraceLog ==
    TLCEval(SelectSeq(ndJsonDeserialize(JsonFile),
                      LAMBDA x: "tag" \in DOMAIN x /\ x.tag = "antfly-trace"))

VARIABLES
    l,    \* index of the next unconsumed log event
    act   \* model action of the last step (labels the witness)

traceVars == <<vars, l, act>>

ev == TraceLog[l].event

SetOf(s) == {s[i] : i \in DOMAIN s}

ObservedPost(s) ==
    /\ node' = s.node
    /\ storeDrain' = s.drain
    /\ placement' = SetOf(s.placement)
    /\ storeDebt' = SetOf(s.debt)

Matched ==
    LET g == ev.group IN
    /\ CASE ev.name = "RequestShutdown" ->
              RequestShutdown /\ act' = "RequestShutdown"
         [] ev.name = "RetryRequestShutdown" ->
              RetryRequestShutdown /\ act' = "RetryRequestShutdown"
         [] ev.name = "CancelShutdown" ->
              CancelShutdown /\ act' = "CancelShutdown"
         [] ev.name = "FinalizePropose" ->
              FinalizePropose /\ act' = "FinalizePropose"
         [] ev.name = "FinalizeApply" ->
              FinalizeApply /\ act' = "FinalizeApply"
         [] ev.name = "PlacementPropose" ->
              PlacementPropose(g) /\ act' = "PlacementPropose"
         [] ev.name = "PlacementApply" ->
              PlacementApply(g) /\ act' = "PlacementApply"
         [] ev.name = "EvacuateReplica" ->
              EvacuateReplica(g) /\ act' = "EvacuateReplica"
         [] ev.name = "NodeHost" ->
              NodeHost(g) /\ act' = "NodeHost"
         [] ev.name = "NodeTeardown" ->
              NodeTeardown(g) /\ act' = "NodeTeardown"
         [] ev.name = "NodeReport" ->
              NodeReport /\ act' = "NodeReport"
         [] OTHER -> FALSE
    /\ ObservedPost(ev.state)

TraceInit ==
    /\ Init
    /\ TraceLog[1].event.name = "Init"
    /\ node = TraceLog[1].event.state.node
    /\ storeDrain = TraceLog[1].event.state.drain
    /\ placement = SetOf(TraceLog[1].event.state.placement)
    /\ storeDebt = SetOf(TraceLog[1].event.state.debt)
    /\ l = 2
    /\ act = "(init)"

TraceNext ==
    /\ l <= Len(TraceLog)
    /\ Matched
    /\ l' = l + 1

TraceSpec == TraceInit /\ [][TraceNext]_traceVars

\* TLC register 1: some behavior consumed the whole log. Register 2: the
\* largest l any behavior reached, i.e. the first event no behavior matched.
MarkAccepted ==
    /\ TLCSet(2, IF l > TLCGet(2) THEN l ELSE TLCGet(2))
    /\ (l = Len(TraceLog) + 1 => TLCSet(1, TRUE))

TraceAccepted ==
    \/ TLCGet(1) = TRUE
    \/ /\ PrintT(<<"TraceUnmatched", TLCGet(2),
                   TraceLog[TLCGet(2)].event.name,
                   TraceLog[TLCGet(2)].event.group>>)
       /\ FALSE

\* Section "witness": violated by the behavior that consumed the whole log.
TraceNotFinished == l <= Len(TraceLog)

ASSUME TLCSet(1, FALSE)
ASSUME TLCSet(2, 1)

=============================================================================
