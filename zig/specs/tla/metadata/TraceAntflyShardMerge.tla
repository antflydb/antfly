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

---------------------- MODULE TraceAntflyShardMerge ----------------------
(*
  Trace validation of AntflyShardMerge (Mode = "ordinary") against the
  NDJSON that production code emits (zig/pkg/antfly/src/topology_trace.zig)
  while a VOPR history is replayed:

    vopr tla --trace <artifact> --domain merge --out <trace.ndjson>

  Producer: scenario "standby-scaling" (the automatic merge of the split
  siblings after the split finalizes).  Emission points:
    merge.observe   raft/transition_service.zig (metadata leader dispatch)
    merge.step      same, after TransitionDriver.stepMergeObserved
    merge.exec      data/runtime.zig localAccept/CatchUp/Finalize/RollbackMerge
                    (begin, error)
    merge.source    data/storage/shard_state_store.zig merge_source_transition
                    apply (prepare/finalize/rollback)
    merge.receiver  same, merge_receiver_checkpoint apply, with the resulting
                    receiver state (ph, boot, qual, state_tid)
    merge.fold      metadata/table_manager.zig applyProjectedTerminalTransitions
    fault.*         vopr/production_cluster.zig (scripted restarts)

  Client writes, the copy gate, and copy deletes/pages log nothing and are
  silent model steps; write identities are therefore unconstrained by the
  trace (NWrites is small).  Events of other transitions are dropped.

  Usage: make tla-conformance SCENARIO=standby-scaling DOMAIN=merge
         TRACE_MODEL_CONFORMANCE=TraceAntflyShardMerge
*)

EXTENDS AntflyShardMerge, Json, IOUtils, Sequences, SequencesExt, TLC

ASSUME TLCGet("config").mode = "bfs"
ASSUME TLCGet("config").worker = 1

JsonFile == IF "JSON" \in DOMAIN IOEnv THEN IOEnv.JSON ELSE "./trace.ndjson"

RawLog ==
    TLCEval(SelectSeq(ndJsonDeserialize(JsonFile),
                      LAMBDA x: "tag" \in DOMAIN x /\ x.tag = "antfly-trace"))

Observes == SelectSeq(RawLog, LAMBDA x: x.event.name = "merge.observe")

\* The transition this export validates: the first one the controller observed
\* (ids above 2^31 are exported as strings, so compare as strings).
MergeTid == TLCEval(IF Len(Observes) = 0 THEN "none" ELSE ToString(Observes[1].event.tid))

IsTid(v) == ToString(v) = MergeTid

Keep(x) ==
    \/ x.event.name \in {"fault.metadata_leader", "fault.data_owner"}
    \/ "tid" \in DOMAIN x.event /\ IsTid(x.event.tid)

\* Drop fault events before the first kept merge event (the split's faults).
FirstMerge ==
    TLCEval(LET idx == {i \in 1..Len(RawLog) :
                         "tid" \in DOMAIN RawLog[i].event /\ IsTid(RawLog[i].event.tid)}
            IN IF idx = {} THEN Len(RawLog) + 1
               ELSE CHOOSE i \in idx : \A j \in idx : i <= j)

TraceLog ==
    TLCEval(SelectSeq(SubSeq(RawLog, FirstMerge, Len(RawLog)), Keep))

Count(p(_)) == FoldSeq(LAMBDA x, acc: IF p(x.event) THEN acc + 1 ELSE acc, 0, TraceLog)

\* Bounds derived from the log.
TraceMaxTerm == TLCEval(1 + Count(LAMBDA e: e.name = "fault.data_owner"))
TraceMaxAttempt ==
    TLCEval(1 + Count(LAMBDA e: e.name = "merge.receiver" /\ e.kind = "begin_copy"))
TraceMaxCrash ==
    TLCEval(1 + Count(LAMBDA e: \/ e.name = "fault.data_owner"
                                \/ e.name = "merge.exec" /\ e.result = "error"))

VARIABLES
    l,     \* index of the next unconsumed log event
    act    \* model action of the last step (labels the witness; not in VIEW)

traceVars == <<vars, l, act>>

ev == TraceLog[l].event

Detail(e) ==
    IF "kind" \in DOMAIN e THEN e.kind
    ELSE IF "action" \in DOMAIN e THEN e.action
    ELSE IF "tag" \in DOMAIN e THEN e.tag
    ELSE IF "outcome" \in DOMAIN e THEN e.outcome
    ELSE ""

Noop == UNCHANGED vars /\ act' = "(no-op)"

\* Controller tag (transition_controller.mergeTag) -> model dispatch act.
CodeAct(tag) ==
    CASE tag = "awaiting_receiver_acceptance" -> "accept"
      [] tag \in {"bootstrapping_receiver", "replay_blocked"} -> "catchup"
      [] tag \in {"ready_to_finalize", "finalizing", "finalized"} -> "finalize"
      [] tag \in {"rolling_back"} -> "rollback"
      [] OTHER -> "none"

\* The receiver state an applied checkpoint left (merge_contract.State).
RcvMatches(e) ==
    /\ (IsTid(e.state_tid) <=> rcv'.tid = tid)
    /\ IsTid(e.state_tid) =>
           /\ rcv'.ph = (IF e.ph = "rolling_back" THEN "accepting" ELSE e.ph)
           /\ rcv'.boot = e.boot
           /\ rcv'.qual = e.qual

\* -------- event -> model action --------

ObserveStep ==
    \/ /\ CodeAct(ev.tag) # "none"
       /\ Dispatch(term) /\ co'[term].act = CodeAct(ev.tag)
       /\ act' = "Dispatch"
    \* nothing to dispatch: a coordinator is still running, the record is
    \* terminal, or the controller is waiting for the record phase to move.
    \/ Noop

StepEvent == Noop

ExecEvent ==
    IF ev.result = "begin"
    THEN Noop
    ELSE \/ \E t \in Terms : CrashCo(t) /\ act' = "CrashCo"
         \* a coordinator step that found a conflict and stopped
         \/ \E t \in Terms : /\ co[t].pc \in {"acc_src", "gate", "fin_src", "rb_src"}
                             /\ CoStep(t) /\ co'[t].pc = "idle"
                             /\ UNCHANGED <<rcv, srcPh>> /\ act' = "CoAbort"
         \/ Noop

CoAct(A(_), name) == \E t \in Terms : A(t) /\ act' = name

SourceEvent ==
    CASE ev.kind = "prepare" ->
            CoAct(AccSrc, "AccSrc") /\ srcPh' = "accepting"
      [] ev.kind = "finalize" ->
            CoAct(FinSrc, "FinSrc") /\ srcPh' = "finalized"
      [] ev.kind = "rollback" ->
            CoAct(RbSrc, "RbSrc") /\ srcPh' = "rolled_back"
      [] OTHER -> FALSE

\* Receiver checkpoint: a running coordinator's step, or a proposal left by a
\* crashed coordinator that commits now.
ReceiverEvent ==
    /\ CASE ev.kind = "accept" ->
               \/ CoAct(AccRcv, "AccRcv")
               \/ \E m \in rq : m.k = "accept" /\ ApplyMsg(m) /\ act' = "ApplyMsg"
         [] ev.kind = "begin_copy" ->
               \/ CoAct(CpBegin, "CpBegin")
               \/ CoAct(RbBegin, "RbBegin")
               \/ \E m \in rq : m.k = "begin" /\ ApplyMsg(m) /\ act' = "ApplyMsg"
         [] ev.kind = "bootstrap_complete" ->
               \/ CoAct(CpBoot, "CpBoot")
               \/ \E m \in rq : m.k = "boot" /\ ApplyMsg(m) /\ act' = "ApplyMsg"
         [] ev.kind = "finalize" ->
               \/ CoAct(FinRcv, "FinRcv")
               \/ \E m \in rq : m.k = "fin" /\ ApplyMsg(m) /\ act' = "ApplyMsg"
         [] ev.kind = "qualify_cutover" ->
               \/ CoAct(Qualify, "Qualify")
               \/ \E m \in rq : m.k = "qual" /\ ApplyMsg(m) /\ act' = "ApplyMsg"
         [] ev.kind = "rollback" ->
               \/ CoAct(RbRcv, "RbRcv")
               \/ \E m \in rq : m.k = "rb" /\ ApplyMsg(m) /\ act' = "ApplyMsg"
         [] OTHER -> FALSE
    /\ RcvMatches(ev)

FoldEvent ==
    IF ev.outcome = "finalized"
    THEN PublishRoute /\ act' = "PublishRoute"
    ELSE mPhase = "rolled_back" /\ Noop

Observed ==
    CASE ev.name = "merge.observe" -> ObserveStep
      [] ev.name = "merge.step" -> StepEvent
      [] ev.name = "merge.exec" -> ExecEvent
      [] ev.name = "merge.source" -> SourceEvent
      [] ev.name = "merge.receiver" -> ReceiverEvent
      [] ev.name = "merge.fold" -> FoldEvent
      [] ev.name = "fault.metadata_leader" -> Noop
      [] ev.name = "fault.data_owner" ->
            \/ LeaderChange /\ act' = "LeaderChange"
            \/ Noop
      [] OTHER -> FALSE

\* Model actions that log nothing in the export.
Silent ==
    \/ \E w \in Writes : IssueWrite(w) /\ act' = "IssueWrite"
    \/ \E w \in Writes : ApplyWrite(w) /\ act' = "ApplyWrite"
    \/ \E t \in Terms : Gate(t) /\ act' = "Gate"
    \/ \E t \in Terms : CpDel(t) /\ act' = "CpDel"
    \/ \E t \in Terms : CpPage(t) /\ act' = "CpPage"
    \/ \E t \in Terms : RbDel(t) /\ act' = "RbDel"
    \/ MetaObserve /\ act' = "MetaObserve"
    \/ RequestRollback /\ act' = "RequestRollback"

TraceInit == l = 1 /\ act = "(init)" /\ Init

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
    \/ /\ PrintT(<<"TraceUnmatched", TLCGet(2),
                   TraceLog[TLCGet(2)].event.name,
                   Detail(TraceLog[TLCGet(2)].event)>>)
       /\ FALSE

TraceNotFinished == l <= Len(TraceLog)

ASSUME TLCSet(1, FALSE)
ASSUME TLCSet(2, 1)

=============================================================================
