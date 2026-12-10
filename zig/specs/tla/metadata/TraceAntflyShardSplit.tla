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

---------------------- MODULE TraceAntflyShardSplit ----------------------
(*
  Trace validation of AntflyShardSplit against the NDJSON that production
  code emits (zig/pkg/antfly/src/topology_trace.zig) while a VOPR history is
  replayed:

    vopr tla --trace <artifact> --domain split --out <trace.ndjson>
    (cli.zig tlaCommand -> vopr/topology_tla.zig)

  Producer: scenario "standby-scaling" (production DataServers with
  data Raft, the replicated split path in data/runtime.zig, metadata Raft
  with TransitionService, public writes, a metadata-leader restart during
  the split).  Emission points:
    split.observe  raft/transition_service.zig stepPending (metadata leader)
    split.step     same, after TransitionDriver.stepSplitObserved
    split.exec     data/runtime.zig local*Split* handlers (error),
                   replicateSplitSourceTransition (idempotent / proposed),
                   enqueueReplicatedSplitAction (queued: lane acquired)
    split.lane_begin / split.delta_push / split.lane_end
                   replicateSplitBootstrapBudgeted / replicateSplitCatchUpBudgeted
                   / ReplicatedSplitActionJob.run
    split.apply    data/storage/shard_state_store.zig appendOperationEffects
                   (prepare/start/ack/finalize/rollback/delta), first replica
                   to apply only
    split.fold     metadata/table_manager.zig applyProjectedTerminalTransitions
                   and applyFinalizedSplit (control-loop fold from observation)
    fault.*        vopr/production_cluster.zig (scripted restarts)

  Delta sequences are raft indexes in the code and consecutive counts in the
  model; Rank maps a logged sequence to the number of logged deltas of the
  same attempt at or below it.  Every logged watermark (source sequence,
  acknowledgement, lane cursor and target, push bounds) must be 0 or the
  sequence of a logged delta of its attempt (Logged): on that set Rank is
  strictly increasing, so comparing ranks compares the logged values, and a
  watermark that names no logged delta (a finalize at 99 with the ack at 0
  and no delta logged) is rejected instead of collapsing to the same rank.
  An export with no split.observe has no transition to validate and is
  rejected (first unmatched event 1, "(no split.observe)").  Events of other
  transitions are dropped (filter on tid).  Unlogged model actions that may
  happen silently between events: client routing, writes that capture no
  delta, destination writes, destination readiness, RPC drop, operator
  abort, retry.

  The positive and witness sections set BuggyFinalizeWithoutAckCheck = FALSE:
  a real finalize_split that applies while the source acknowledgement is
  behind the source delta sequence is rejected at its split.apply event (the
  open lead in the model header).

  Usage: make tla-conformance SCENARIO=standby-scaling DOMAIN=split
         TRACE_MODEL_CONFORMANCE=TraceAntflyShardSplit
*)

EXTENDS AntflyShardSplit, Json, IOUtils, Sequences, SequencesExt, TLC

ASSUME TLCGet("config").mode = "bfs"
ASSUME TLCGet("config").worker = 1

JsonFile == IF "JSON" \in DOMAIN IOEnv THEN IOEnv.JSON ELSE "./trace.ndjson"

RawLog ==
    TLCEval(SelectSeq(ndJsonDeserialize(JsonFile),
                      LAMBDA x: "tag" \in DOMAIN x /\ x.tag = "antfly-trace"))

Observes == SelectSeq(RawLog, LAMBDA x: x.event.name = "split.observe")

\* The transition this export validates: the first one the controller observed.
\* (ids above 2^31 are exported as strings, so compare as strings)
SplitTid == TLCEval(IF Len(Observes) = 0 THEN "none" ELSE ToString(Observes[1].event.tid))

Keep(x) ==
    \/ x.event.name \in {"fault.metadata_leader", "fault.data_owner"}
    \/ "tid" \in DOMAIN x.event /\ ToString(x.event.tid) = SplitTid

TraceLog == TLCEval(SelectSeq(RawLog, Keep))

Deltas ==
    TLCEval(FoldSeq(LAMBDA x, acc:
                        IF x.event.name = "split.apply" /\ x.event.op = "delta"
                        THEN acc \cup {<<x.event.epoch, x.event.seq>>} ELSE acc,
                    {}, TraceLog))

Rank(ep, v) == Cardinality({d \in Deltas : d[1] = ep /\ d[2] <= v})

\* A watermark Rank can map faithfully: 0 or a logged delta of that attempt.
Logged(ep, v) == v = 0 \/ <<ep, v>> \in Deltas

Count(p(_)) == FoldSeq(LAMBDA x, acc: IF p(x.event) THEN acc + 1 ELSE acc, 0, TraceLog)

\* Bounds derived from the log (plus one spare write for silent routing).
TraceMaxWrites == TLCEval(Cardinality(Deltas) + 1)
TraceMaxAttempts ==
    TLCEval(FoldSeq(LAMBDA x, acc: IF "epoch" \in DOMAIN x.event /\ x.event.epoch > acc
                                   THEN x.event.epoch ELSE acc, 1, TraceLog))
TraceMaxFaults ==
    TLCEval(1 + Count(LAMBDA e: \/ e.name \in {"fault.metadata_leader", "fault.data_owner"}
                                \/ e.name = "split.exec" /\ e.result = "error"
                                \/ e.name = "split.step" /\ ~e.ok      \* dispatch failed: RpcDrop
                                \/ e.name = "split.lane_end" /\ ~e.ok))
TraceMaxAborts ==
    TLCEval(IF Count(LAMBDA e: e.name = "split.observe" /\ e.rollback) > 0 THEN 1 ELSE 0)

VARIABLES
    l,     \* index of the next unconsumed log event
    act    \* model action of the last step (labels the witness; not in VIEW)

traceVars == <<vars, l, act>>

ev == TraceLog[l].event

Detail(e) ==
    IF "op" \in DOMAIN e THEN e.op
    ELSE IF "action" \in DOMAIN e THEN e.action
    ELSE IF "kind" \in DOMAIN e THEN e.kind
    ELSE IF "tag" \in DOMAIN e THEN e.tag
    ELSE ""

Noop == UNCHANGED vars /\ act' = "(no-op)"

\* Controller tag (transition_controller.splitTag) -> model ObsTag.
CodeTag(e) ==
    CASE e.tag = "awaiting_source_start" ->
            IF e.src_phase = "absent" THEN "await_prepare" ELSE "await_start"
      [] e.tag = "bootstrapping_destination" -> "bootstrapping"
      [] e.tag \in {"ready_to_finalize", "finalizing"} -> "ready_to_finalize"
      [] OTHER -> e.tag     \* replay_blocked, rolling_back, finalized, rolled_back

LaneKind(k) == IF k = "bootstrap" THEN "boot" ELSE "catchup"

\* -------- event -> model action --------

ObserveStep ==
    /\ ev.epoch = metaRec.epoch
    /\ ev.rollback = metaRec.rollback
    /\ ObsTag = CodeTag(ev)
    \* sequences are only meaningful while the source split is active
    /\ ev.tag \notin {"finalized", "rolled_back"} =>
           /\ ev.src_phase \in {"prepare", "splitting", "finalizing"}
                  => Logged(ev.epoch, ev.src_seq) /\ srcSeq = Rank(ev.epoch, ev.src_seq)
           /\ ev.bootstrapped =>
                  Logged(ev.epoch, ev.ack_seq) /\ srcAck.seq = Rank(ev.epoch, ev.ack_seq)
    /\ CtrlPlan /\ act' = "CtrlPlan"

StepEvent ==
    /\ ev.ok /\ ev.next_phase \in {"finalized", "rolled_back"}
           => metaRec.phase = ev.next_phase
    /\ Noop

ExecNoChange(a) ==
    /\ inflight.act = a
    /\ ExecInflight /\ act' = "ExecInflight"
    /\ UNCHANGED <<srcPhase, srcEpoch, srcTerminal, srcSeq, srcAck, lane>>

ExecEvent ==
    CASE ev.result = "proposed" ->
            \/ inflight = NoInflight /\ Noop       \* its split.apply came first
            \/ ExecNoChange(ev.action)             \* apply-time no-op
      [] ev.result = "idempotent" -> ExecNoChange(ev.action)
      [] ev.result = "queued" ->
            /\ inflight.act = ev.action
            /\ ExecInflight /\ act' = "ExecInflight"
            /\ lane'.kind = LaneKind(ev.action)
      [] ev.result = "error" ->
            \/ Noop
            \/ RpcDrop /\ act' = "RpcDrop"
            \* TransitionOperationBusy: the action reached the source while a
            \* split lane is running (ExecInflight's busy branch).
            \/ /\ inflight.act = ev.action /\ lane # IdleLane
               /\ ExecInflight /\ act' = "ExecInflight"
      [] OTHER -> FALSE

ApplyEvent ==
    CASE ev.op = "prepare" ->
            /\ inflight.act = "prepare"
            /\ ExecInflight /\ act' = "ExecInflight"
            /\ srcPhase' = "prepare" /\ srcEpoch' = ev.epoch
      [] ev.op = "start" ->
            /\ inflight.act = "start"
            /\ ExecInflight /\ act' = "ExecInflight"
            /\ srcPhase' = "splitting"
      [] ev.op = "finalize" ->
            /\ inflight.act = "finalize"
            /\ Logged(ev.epoch, ev.seq) /\ srcSeq = Rank(ev.epoch, ev.seq)
            /\ ExecInflight /\ act' = "ExecInflight"
            /\ srcTerminal' = [epoch |-> ev.epoch, outcome |-> "finalized"]
      [] ev.op = "rollback" ->
            /\ inflight.act = "rollback"
            /\ ExecInflight /\ act' = "ExecInflight"
            /\ srcTerminal' = [epoch |-> ev.epoch, outcome |-> "rolled_back"]
      [] ev.op = "ack" ->
            /\ Logged(ev.epoch, ev.seq)
            /\ \/ BootAck /\ act' = "BootAck"
               \/ CatchUpAck /\ act' = "CatchUpAck"
            /\ srcAck' = [epoch |-> ev.epoch, seq |-> Rank(ev.epoch, ev.seq)]
      [] ev.op = "delta" ->
            /\ ClientApplySource /\ act' = "ClientApplySource"
            /\ srcPhase = "splitting"
            /\ srcSeq' = Rank(ev.epoch, ev.seq)
      [] OTHER -> FALSE

LaneBeginEvent ==
    /\ lane.kind = LaneKind(ev.kind) /\ lane.epoch = ev.epoch
    /\ Logged(ev.epoch, ev.target) /\ Logged(ev.epoch, ev.cursor)
    /\ lane.target = Rank(ev.epoch, ev.target)
    /\ lane.cursor = Rank(ev.epoch, ev.cursor)
    /\ Noop

DeltaPushEvent ==
    /\ Logged(ev.epoch, ev.prev) /\ Logged(ev.epoch, ev.seq)
    /\ lane.cursor = Rank(ev.epoch, ev.prev)
    /\ CatchUpPush /\ act' = "CatchUpPush"
    /\ lane'.cursor = Rank(ev.epoch, ev.seq)

LaneEndEvent ==
    IF ev.ok
    THEN \/ lane.kind = "catchup" /\ CatchUpDone /\ act' = "CatchUpDone"
         \/ lane = IdleLane /\ Noop          \* bootstrap lane ended at BootAck
    ELSE \/ LaneAbort /\ act' = "LaneAbort"
         \/ lane # IdleLane /\ SourceLeaderCrash /\ act' = "SourceLeaderCrash"
         \/ lane.kind = "catchup" /\ DestinationCrash /\ act' = "DestinationCrash"
         \/ lane = IdleLane /\ Noop

FoldEvent ==
    \/ /\ metaRec.phase = ev.outcome
       /\ \/ MetaFold /\ act' = "MetaFold"
          \/ ~intent /\ Noop                  \* already folded by a leader seed
    \* control loop fold from a finalized source observation, ahead of the record
    \/ /\ ev.outcome = "finalized" /\ srcTerminal.outcome = "finalized"
       /\ MetaFoldObserved /\ act' = "MetaFoldObserved"

Observed ==
    CASE ev.name = "split.observe" -> ObserveStep
      [] ev.name = "split.step" -> StepEvent
      [] ev.name = "split.exec" -> ExecEvent
      [] ev.name = "split.apply" -> ApplyEvent
      [] ev.name = "split.lane_begin" -> LaneBeginEvent
      [] ev.name = "split.delta_push" -> DeltaPushEvent
      [] ev.name = "split.lane_end" -> LaneEndEvent
      [] ev.name = "split.fold" -> FoldEvent
      [] ev.name = "fault.metadata_leader" -> MetaLeaderChange /\ act' = "MetaLeaderChange"
      [] ev.name = "fault.data_owner" ->
            \/ SourceLeaderCrash /\ act' = "SourceLeaderCrash"
            \/ DestinationCrash /\ act' = "DestinationCrash"
            \/ Noop
      [] OTHER -> FALSE

\* Model actions that log nothing in the export.
Silent ==
    \/ \E k \in RightKeys : ClientRoute(k) /\ act' = "ClientRoute"
    \/ ClientApplySource /\ srcSeq' = srcSeq /\ act' = "ClientApplySource"
    \/ ClientApplyDestination /\ act' = "ClientApplyDestination"
    \/ DestinationReady /\ act' = "DestinationReady"
    \/ RpcDrop /\ act' = "RpcDrop"
    \/ OperatorAbort /\ act' = "OperatorAbort"
    \/ MetaRetry /\ act' = "MetaRetry"
    \* applyRolledBackSplit removes the intent without emitting split.fold
    \/ srcTerminal.outcome = "rolled_back" /\ MetaFoldObserved /\ act' = "MetaFoldObserved"

\* An export without split.observe validates nothing: no initial state, so
\* TraceAccepted fails and reports it.
NoObservation == Len(Observes) = 0

TraceInit == ~NoObservation /\ l = 1 /\ act = "(init)" /\ Init

TraceNext ==
    \/ l <= Len(TraceLog) /\ Observed /\ l' = l + 1
    \/ Silent /\ UNCHANGED l

TraceSpec == TraceInit /\ [][TraceNext]_traceVars

TraceView == <<vars, l>>

\* TLC register 1: some behavior consumed the whole log. Register 2: the
\* largest l reached, i.e. the 1-based index of the first unmatched event.
MarkAccepted ==
    /\ TLCSet(2, IF l > TLCGet(2) THEN l ELSE TLCGet(2))
    /\ (l = Len(TraceLog) + 1 => TLCSet(1, TRUE))

TraceAccepted ==
    \/ TLCGet(1) = TRUE
    \/ /\ PrintT(IF NoObservation
                  THEN <<"TraceUnmatched", 1, "(no split.observe)", "">>
                  ELSE <<"TraceUnmatched", TLCGet(2),
                         TraceLog[TLCGet(2)].event.name,
                         Detail(TraceLog[TLCGet(2)].event)>>)
       /\ FALSE

TraceNotFinished == l <= Len(TraceLog)

ASSUME TLCSet(1, FALSE)
ASSUME TLCSet(2, 1)

=============================================================================
