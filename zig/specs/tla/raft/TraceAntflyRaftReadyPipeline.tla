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

------------------- MODULE TraceAntflyRaftReadyPipeline -------------------
(*
  Trace validation of AntflyRaftReadyPipeline against the Ready pipeline
  observations of one production MultiRaft host in the metadata VOPR
  campaign (three ManagedHttpHosts; `vopr run --scenario metadata`):

    vopr tla --trace <artifact> --domain raft-ready[-n<node>] --out <x.ndjson>
    (vopr/cli.zig tlaReadyCommand ->
     metadata/vopr_harness.zig replayMetadataVoprCampaignToReadyTrace;
     events from lib/raft/src/runtime/ready_trace.zig via
     RuntimeHooks.ready_trace, written by tracing/ready_trace_writer.zig)

  The host side is checked action by action: every round (BeginRound), every
  pick (FairPick/ContPick, including priority vs fallback), every Ready
  outcome (Process: NoReady / Defer / SyncCross), every pass end
  (FairEnd/ContEnd, including the continuation decision and both ready
  queues), every apply (ApplyWorker, exact index range) and every flush
  (Flush), plus group registration (AddGroup/RemoveGroup) and the scheduler
  queues and fallback cursor at each round start. Nothing host-side is
  silent: there are no unlogged steps.

  The Raft core is the environment. It is not replayed through the model's
  Campaign/Heartbeat/AppendEntry/Commit actions; instead each observation of
  a group (activity after an inbound step or proposal, a tick, a newly
  registered group) sets term, last index and commit index to the observed
  values (EnvJump). Pending outbound messages become one control message
  ("hb") at the observed term, and any other readiness the model has no word
  for (soft/hard-state-only changes, read states) becomes a marker ("st").
  The host-owned fields are never set from observation; they are checked:
  the stable index, the applied index, and whether the group has Ready work
  must agree with the model at every observation. EnvJump hints the group
  like the model's environment actions do (activity always, a tick when it
  left Ready work).

  The campaign uses the file-image replica backend without async storage
  writes, so the model runs with SyncPersist (persist inline at the
  irreversible boundary) and DynamicGroups. A host restart (host_init) starts
  a fresh model incarnation (crashes are outside the model). Events the
  model cannot represent are rejected, not skipped: async persistence
  outcomes, oversized Readies and quarantine, idle quiescence, hints from
  maintenance, and log truncation into the committed or applied prefix or
  under a pending write. Truncation of the persisted uncommitted tail by a
  new leader's append is accepted (EnvJump).

  Usage (single worker, BFS): see TraceAntflyRaftReadyPipeline.cfgs, or
    make tla-conformance SCENARIO=metadata DOMAIN=raft-ready \
      TRACE_MODEL_CONFORMANCE=TraceAntflyRaftReadyPipeline
*)

EXTENDS AntflyRaftReadyPipeline, Json, IOUtils, Sequences, SequencesExt, TLC

ASSUME TLCGet("config").mode = "bfs"
ASSUME TLCGet("config").worker = 1

JsonFile == IF "JSON" \in DOMAIN IOEnv THEN IOEnv.JSON ELSE "./trace.ndjson"

TraceLog ==
    TLCEval(SelectSeq(ndJsonDeserialize(JsonFile),
                      LAMBDA x: "tag" \in DOMAIN x /\ x.tag = "antfly-trace"))

\* Groups are numbered by first appearance on the node (writer field "g").
TraceN ==
    TLCEval(FoldSeq(LAMBDA x, acc:
                        IF "g" \in DOMAIN x.event /\ x.event.g > acc
                        THEN x.event.g ELSE acc,
                    1, TraceLog))

TraceMaxReadySteps ==
    TLCEval(LET rb == SelectSeq(TraceLog, LAMBDA x: x.event.name = "round_begin")
            IN IF rb = <<>> THEN 1 ELSE rb[1].event.max_ready_steps)

VARIABLES
    l,    \* index of the next unconsumed log event
    act,  \* model action of the last step (labels the witness; not in VIEW)
    tl    \* lane of the round in progress

traceVars == <<vars, l, act, tl>>

ev == TraceLog[l].event

-----------------------------------------------------------------------------
\* Environment observations.

Ctl(t) == [ty |-> "hb", tm |-> t, i |-> 0]
St(t) == [ty |-> "st", tm |-> t, i |-> 0]
HasCtl(f) == \E m \in f : m.ty = "hb"

\* HasReady(g) with the Raft-core fields replaced (host-owned fields as now,
\* except the stable index st, which a truncation lowers).
ReadyWithStable(g, t, s, c, f, st) ==
    \/ g = HotGroup
    \/ s > (IF st < accIdx[g] THEN st ELSE accIdx[g]) \/ t # accTerm[g]
    \/ f # {}
    \/ (IF BuggyApplyUnstableEntries \/ SyncPersist THEN c
        ELSE IF c <= st THEN c ELSE st) > applying[g]

ReadyWith(g, t, s, c, f) == ReadyWithStable(g, t, s, c, f, stable[g])

\* Front after observing snapshot s: pending messages as one control message,
\* other readiness as a marker.
FrontObs(g, s) ==
    LET f0 == front[g] \cup (IF s.msgs > 0 THEN {Ctl(s.term)} ELSE {})
    IN f0 \cup (IF s.has_ready /\ ~ReadyWithStable(g, s.term, s.last, s.commit, f0, s.stable)
                THEN {St(s.term)} ELSE {})

\* The Raft core moved to snapshot s. Host-owned state must already agree,
\* except that an append from a new leader may truncate the persisted,
\* uncommitted, unapplied tail (raft log.zig truncateAndAppend lowers
\* stable_index); the next Ready rewrites it. Truncation needs no pending
\* write and never reaches the previously committed or the applied index.
\* The same append may commit its replacement entries before they are
\* persisted, so the new commit index can be ahead of the lowered stable
\* index (log.zig test "raft log replacement waits for its own persistence
\* identity").
EnvJump(g, s) ==
    LET f == FrontObs(g, s)
        cut == s.stable < stable[g]
    IN
    /\ Registered(g) /\ ~Quarantined(g) /\ ~Locked
    /\ s.term >= term[g] /\ s.commit >= commit[g]
    /\ s.applied = applying[g]
    /\ s.stable <= stable[g]
    /\ cut => /\ pend[g] = {}
              /\ s.stable >= commit[g]
              /\ s.stable >= applying[g]
              /\ s.last > s.stable
    /\ s.last >= (IF cut THEN s.stable ELSE accIdx[g])
    /\ (s.msgs = 0) = ~HasCtl(f)
    /\ s.has_ready = ReadyWithStable(g, s.term, s.last, s.commit, f, s.stable)
    /\ term' = [term EXCEPT ![g] = s.term]
    /\ last' = [last EXCEPT ![g] = s.last]
    /\ commit' = [commit EXCEPT ![g] = s.commit]
    /\ front' = [front EXCEPT ![g] = f]
    /\ stable' = [stable EXCEPT ![g] = s.stable]
    /\ accIdx' = IF cut THEN [accIdx EXCEPT ![g] = s.stable] ELSE accIdx
    /\ durSet' = IF cut THEN [durSet EXCEPT ![g] = @ \cap 1..s.stable] ELSE durSet

EnvRest ==
    UNCHANGED <<laneVars, contQ, cursor, visitSeq, prioRem, fbChecked, steps,
                attempts, contLimit, passAttempted, passProgressed,
                fairVisited, productive, scratch, durTerm, accTerm,
                applying, pend, ioVars, quarVars, reg>>

\* The model agrees with a snapshot taken at a round start (no change since
\* the last observation).
Agrees(s) ==
    LET g == s.g IN
    /\ term[g] = s.term /\ last[g] = s.last /\ commit[g] = s.commit
    /\ stable[g] = s.stable /\ applying[g] = s.applied
    /\ HasReady(g) = s.has_ready
    /\ (s.msgs = 0) = ~HasCtl(front[g])
    /\ Quarantined(g) = s.quarantined

\* addGroup: the model's AddGroup with the recovered state (term, stable log,
\* commit and applied indexes from storage), composed with an EnvJump to the
\* observed unstable tail and readiness.
AddObserved(g, s) ==
    LET f0 == IF s.msgs > 0 THEN {Ctl(s.term)} ELSE {}
        rdy == s.last > s.stable \/ s.commit > s.applied \/ f0 # {}
    IN
    /\ DynamicGroups /\ ~Locked /\ ~Registered(g)
    /\ s.applied <= s.commit /\ s.stable <= s.last
    /\ s.has_ready \/ ~rdy
    /\ reg' = Append(reg, g)
    /\ term' = [term EXCEPT ![g] = s.term]
    /\ durTerm' = [durTerm EXCEPT ![g] = s.term]
    /\ accTerm' = [accTerm EXCEPT ![g] = s.term]
    /\ last' = [last EXCEPT ![g] = s.last]
    /\ accIdx' = [accIdx EXCEPT ![g] = s.stable]
    /\ durSet' = [durSet EXCEPT ![g] = 1..s.stable]
    /\ stable' = [stable EXCEPT ![g] = s.stable]
    /\ commit' = [commit EXCEPT ![g] = s.commit]
    /\ applying' = [applying EXCEPT ![g] = s.applied]
    /\ front' = [front EXCEPT ![g] = f0 \cup
                     (IF s.has_ready /\ ~rdy THEN {St(s.term)} ELSE {})]
    /\ pend' = [pend EXCEPT ![g] = {}]
    /\ appliedLog' = [appliedLog EXCEPT ![g] = [k \in 1..s.applied |->
                         [i |-> k, dur |-> TRUE, cmt |-> TRUE]]]
    /\ raftConf' = [raftConf EXCEPT ![g] = ConfAt(s.applied)]
    /\ confApplies' = [confApplies EXCEPT ![g] = 0]
    /\ UNCHANGED <<laneVars, passVars, outQ, confSent, applyQ, cand, quarVars>>

\* A host restart: every variable back to its Init value (written out, as
\* TLC does not evaluate a primed Init as an assignment).
Reset ==
    /\ lanePhase' = [x \in AllLanes |-> "idle"]
    /\ cur' = [x \in AllLanes |-> 0]
    /\ fairQ' = <<>> /\ contQ' = <<>> /\ cursor' = 0 /\ visitSeq' = <<>>
    /\ prioRem' = 0 /\ fbChecked' = 0 /\ steps' = 0 /\ attempts' = 0
    /\ contLimit' = 0 /\ passAttempted' = FALSE /\ passProgressed' = FALSE
    /\ fairVisited' = {} /\ productive' = {} /\ scratch' = {}
    /\ term' = [g \in Groups |-> 1]
    /\ durTerm' = [g \in Groups |-> 1]
    /\ accTerm' = [g \in Groups |-> 1]
    /\ last' = [g \in Groups |-> 0]
    /\ accIdx' = [g \in Groups |-> 0]
    /\ durSet' = [g \in Groups |-> {}]
    /\ stable' = [g \in Groups |-> 0]
    /\ commit' = [g \in Groups |-> 0]
    /\ applying' = [g \in Groups |-> 0]
    /\ front' = [g \in Groups |-> {}]
    /\ pend' = [g \in Groups |-> {}]
    /\ outQ' = <<>> /\ confSent' = FALSE /\ applyQ' = <<>>
    /\ appliedLog' = [g \in Groups |-> <<>>]
    /\ raftConf' = [g \in Groups |-> "old"]
    /\ confApplies' = [g \in Groups |-> 0]
    /\ cand' = [idx |-> 0, conf |-> "old"]
    /\ over' = [g \in Groups |-> {}]
    /\ permits' = [g \in Groups |-> {}]
    /\ quar' = [g \in Groups |-> 0]
    /\ qr' = [g \in Groups |-> "none"]
    /\ seen' = [g \in Groups |-> 0]
    /\ resumed' = [g \in Groups |-> <<0, 0>>]
    /\ nextInc' = 1 /\ expiries' = 0 /\ denials' = 0
    /\ lastCross' = [g \in Groups |-> [over |-> {}, used |-> {}]]
    /\ reg' = IF DynamicGroups THEN <<>> ELSE [i \in 1..N |-> i]

-----------------------------------------------------------------------------
\* Host steps.

OutcomeStep ==
    LET g == cur[tl]
        o == ev.outcome
        quiet == /\ ~G1(g) /\ ~G2(g)
    IN
    /\ g = ev.g
    /\ lanePhase[tl] \in {"fair", "cont"}
    /\ pend[g] = {}
    /\ CASE o \in {"no_ready", "empty_ready"} ->
              ~HasReady(g) /\ ProcessFresh(tl, g) /\ act' = "NoReady"
         [] o = "deferred_backpressure" ->
              HasReady(g) /\ quiet /\ ProcessFresh(tl, g)
              /\ denials' = denials + 1 /\ act' = "Defer"
         [] o = "deferred_outbound" ->
              HasReady(g) /\ quiet /\ ~G4(g) /\ G5(g)
              /\ ProcessFresh(tl, g) /\ denials' = denials /\ act' = "Defer"
         [] o = "deferred_apply" ->
              HasReady(g) /\ quiet /\ ~G4(g) /\ ~G5(g) /\ ~G6(g) /\ G7(g)
              /\ ProcessFresh(tl, g) /\ denials' = denials /\ act' = "Defer"
         [] o = "crossed" ->
              /\ HasReady(g) /\ SyncPersist
              /\ ProcessFresh(tl, g) /\ steps' = steps + 1
              /\ act' = "SyncCross"
              \* the observed Ready matches the model's
              /\ (ev.msgs > 0) = HasCtl(front[g])
              /\ ev.conf = ConfHit(g)
              /\ IF ev.committed > 0
                 THEN ev.clo = applying[g] + 1 /\ ev.chi = applying'[g]
                 ELSE applying'[g] = applying[g]
              \* completeReady(has_more) and the post state
              /\ ev.has_more = (g \in Range(contQ'))
              /\ ev.snap.stable = stable'[g] /\ ev.snap.applied = applying'[g]
         [] OTHER -> FALSE

ApplyStep ==
    IF ev.entries = 0
    THEN \* a read-state-only apply task: read states are outside the model
         /\ ev.reads > 0 /\ ~ev.snapshot
         /\ UNCHANGED vars /\ act' = "ReadStates"
    ELSE /\ applyQ # <<>>
         /\ Head(applyQ).g = ev.g
         /\ Head(applyQ).lo + 1 = ev.lo /\ Head(applyQ).hi = ev.hi
         \* the task carried every entry of its range, none missing
         /\ ev.entries = ev.hi - ev.lo + 1
         /\ ApplyWorker /\ act' = "ApplyWorker"

Observed ==
    CASE ev.name = "host_init" ->
            Reset /\ tl' = "cadence" /\ act' = "Restart"
      [] ev.name = "group_added" ->
            AddObserved(ev.g, ev.snap) /\ UNCHANGED tl /\ act' = "AddGroup"
      [] ev.name = "group_removed" ->
            RemoveGroup(ev.g) /\ UNCHANGED tl /\ act' = "RemoveGroup"
      [] ev.name = "activity" ->
            IF ev.quarantined
            THEN Quarantined(ev.g) /\ UNCHANGED <<vars, tl>> /\ act' = "Dropped"
            ELSE /\ EnvJump(ev.g, ev.snap) /\ fairQ' = Hint(ev.g) /\ EnvRest
                 /\ UNCHANGED tl /\ act' = "EnvActivity"
      [] ev.name = "tick" ->
            /\ ~ev.skipped
            /\ ev.hinted = ev.snap.has_ready
            /\ EnvJump(ev.g, ev.snap)
            /\ fairQ' = IF ev.hinted THEN Hint(ev.g) ELSE fairQ
            /\ EnvRest /\ UNCHANGED tl /\ act' = "EnvTick"
      [] ev.name = "round_begin" ->
            \* consistency check at the round start, then the lane is known
            /\ ~Locked
            /\ reg = [k \in 1..Len(ev.groups) |-> ev.groups[k].g]
            /\ \A k \in 1..Len(ev.groups) : Agrees(ev.groups[k])
            /\ fairQ = ev.fair_q /\ contQ = ev.cont_q
            /\ cursor = ev.ready_cursor
            \* apply tasks and transport batches still queued
            /\ Len(applyQ) = ev.pending_apply
            /\ (outQ = <<>>) = (ev.pending_outbox = 0)
            /\ UNCHANGED vars /\ tl' = ev.lane /\ act' = "RoundStart"
      [] ev.name = "drain_begin" ->
            /\ ev.lane = tl
            /\ BeginRound(tl)
            /\ fairQ' = ev.fair_q /\ contQ' = ev.cont_q
            /\ UNCHANGED tl /\ act' = "BeginRound"
      [] ev.name = "ready_pick" ->
            /\ IF ev.pass = "fair"
               THEN /\ FairPick(tl)
                    /\ ev.fallback = (PopPrio(fairQ, prioRem, Range(visitSeq)).g = 0)
                    /\ act' = "FairPick"
               ELSE ContPick(tl) /\ act' = "ContPick"
            /\ cur'[tl] = ev.g
            /\ UNCHANGED tl
      [] ev.name = "ready_outcome" ->
            OutcomeStep /\ UNCHANGED tl
      [] ev.name = "pass_end" ->
            /\ IF ev.pass = "fair"
               THEN FairEnd(tl) /\ act' = "FairEnd"
               ELSE ContEnd(tl) /\ act' = "ContEnd"
            /\ ev.steps = steps
            /\ (lanePhase'[tl] = "cont") = ev.next_continuation
            /\ fairQ' = ev.fair_q /\ contQ' = ev.cont_q
            /\ UNCHANGED tl
      [] ev.name = "apply" ->
            ApplyStep /\ UNCHANGED tl
      [] ev.name = "transport_flush" ->
            /\ (ev.msgs > 0) = \E k \in DOMAIN outQ : HasCtl(outQ[k].ms)
            /\ Flush(tl) /\ UNCHANGED tl /\ act' = "Flush"
      \* Not representable by the model (see header): rejected.
      [] OTHER -> FALSE

TraceInit == l = 1 /\ act = "(init)" /\ tl = "cadence" /\ Init

TraceNext == l <= Len(TraceLog) /\ Observed /\ l' = l + 1

TraceSpec == TraceInit /\ [][TraceNext]_traceVars

TraceView == <<vars, l, tl>>

\* TLC register 1: some behavior consumed the whole log. Register 2: the
\* largest l any behavior reached, i.e. the 1-based index of the first event
\* no behavior could match.
MarkAccepted ==
    /\ TLCSet(2, IF l > TLCGet(2) THEN l ELSE TLCGet(2))
    /\ (l = Len(TraceLog) + 1 => TLCSet(1, TRUE))

EventWhere(e) ==
    "node" \o ToString(e.node)
        \o (IF "g" \in DOMAIN e THEN " g" \o ToString(e.g) ELSE "")
        \o " seq" \o ToString(e.seq)

TraceAccepted ==
    \/ TLCGet(1) = TRUE
    \/ /\ PrintT(<<"TraceUnmatched", TLCGet(2),
                   TraceLog[TLCGet(2)].event.name,
                   EventWhere(TraceLog[TLCGet(2)].event)>>)
       /\ FALSE

TraceNotFinished == l <= Len(TraceLog)

ASSUME TLCSet(1, FALSE)
ASSUME TLCSet(2, 1)

=============================================================================
