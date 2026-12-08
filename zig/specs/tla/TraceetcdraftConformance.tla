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

------------------------- MODULE TraceetcdraftConformance -------------------------
(*
  Traceetcdraft (vendored from etcd, unchanged) with the verdict and witness
  scheme of scripts/tla-conformance.py, for Raft histories from the VOPR
  metadata campaign:

    vopr run --scenario metadata --seed <s> --transitions <n> --trace-out <a>
    vopr tla --trace <a> --domain raft --out <raft.ndjson>
    (pkg/antfly/src/metadata/vopr_harness.zig
     replayMetadataVoprCampaignToRaftTrace; logger
     pkg/antfly/src/tracing/raft_trace_logger.zig)

  That export traces only the metadata Raft group (nodes 1-3, with node
  restarts as InitState), so each export is checked whole.

  Adds one silent environment step, SilentDuplicate (see below), and:
    act            label of the step: the etcd action family the consumed log
                   line maps to in Traceetcdraft's TraceNext (not in VIEW)
    MarkAccepted / TraceAccepted / TraceNotFinished, as in
                   TraceAntflyDistributedTransactionRecovery.
  Acceptance is unchanged: each log line must be consumed by the same
  Traceetcdraft disjunct as under `make tla-trace-raft`, and etcdSpec (every
  step is an etcdraft NextDynamic step) and the safety invariants still hold.
*)

EXTENDS Traceetcdraft

VARIABLE act

LabelEv == TraceLog[l].event

\* Pre-state label of a TraceNext step.
Label ==
    CASE l > Len(TraceLog) -> act' = "Drain"
      [] l \in BootstrapLogIndices -> act' = "Bootstrap"
      [] LabelEv.name = "BecomeCandidate" -> act' = "Timeout"
      [] LabelEv.name \in {"SendRequestVoteRequest", "SendRequestVoteResponse"} ->
            act' = "RequestVote"
      [] LabelEv.name = "BecomeLeader" -> act' = "BecomeLeader"
      [] LabelEv.name = "Replicate" -> act' = "ClientRequest"
      [] LabelEv.name = "Commit" -> act' = "AdvanceCommitIndex"
      [] LabelEv.name = "SendAppendEntriesRequest" /\ LabelEv.msg.type = "MsgApp" ->
            act' = "AppendEntries"
      [] LabelEv.name = "SendAppendEntriesRequest" /\ LabelEv.msg.type = "MsgHeartbeat" ->
            act' = "Heartbeat"
      [] LabelEv.name = "SendAppendEntriesRequest" /\ LabelEv.msg.type = "MsgSnap" ->
            act' = "SendSnapshot"
      [] LabelEv.name = "SendAppendEntriesResponse" -> act' = "AppendEntriesResponse"
      [] LabelEv.name = "ReceiveAppendEntriesRequest" -> act' = "HandleAppendEntriesRequest"
      [] LabelEv.name = "ReceiveAppendEntriesResponse" -> act' = "HandleAppendEntriesResponse"
      [] LabelEv.name = "ReceiveRequestVoteRequest" -> act' = "HandleRequestVoteRequest"
      [] LabelEv.name = "ReceiveRequestVoteResponse" -> act' = "HandleRequestVoteResponse"
      [] LabelEv.name = "ReceiveSnapshot" -> act' = "HandleSnapshot"
      [] LabelEv.name = "ChangeConf" -> act' = "ChangeConf"
      [] LabelEv.name = "ApplyConfChange" -> act' = "ApplySimpleConfChange"
      [] LabelEv.name = "Ready" -> act' = "Ready"
      [] LabelEv.name = "InitState" -> act' = "Restart"
      [] LabelEv.name = "BecomeFollower" -> act' = "StepDownToFollower"
      [] LabelEv.name = "ReduceNextIndex" -> act' = "ReduceNextIndex"
      [] OTHER -> act' = "(other)"

\* The VOPR network duplicates messages (etcdraft's DuplicateMessage, part of
\* NextUnreliable and so of etcdSpec) and logs nothing when it does. Allow
\* that step silently, only for the message the current log line receives,
\* only if the log receives that message more often than it sends it, and
\* only while one copy is in flight (the guard NextUnreliable uses): a later
\* receive of the same message then finds the copy.
MsgKey(e) == <<e.msg.type, e.msg.from, e.msg.to, e.msg.term, e.msg.logTerm,
               e.msg.index, e.msg.commit, e.msg.reject>>

IsSend(e) == "msg" \in DOMAIN e /\ e.name \in {"SendAppendEntriesRequest",
    "SendAppendEntriesResponse", "SendRequestVoteRequest", "SendRequestVoteResponse"}
IsReceive(e) == "msg" \in DOMAIN e /\ e.name \in ReceiveMessageTraceNames

\* Messages the log receives more often than it sends: only these can have
\* been duplicated by the network (derived from the trace, like Server).
DuplicatedKeys == TLCEval(
    LET recv == {MsgKey(TraceLog[i].event) : i \in {j \in 1..Len(TraceLog) : IsReceive(TraceLog[j].event)}}
        Count(k, P(_)) == Cardinality({i \in 1..Len(TraceLog) :
                                         P(TraceLog[i].event) /\ MsgKey(TraceLog[i].event) = k})
    IN {k \in recv : Count(k, IsReceive) > Count(k, IsSend)})

SilentDuplicate ==
    /\ l <= Len(TraceLog)
    /\ IsReceive(LabelEv)
    /\ MsgKey(LabelEv) \in DuplicatedKeys
    /\ LoglineIsEvents(ReceiveMessageTraceNames)
    \* an ignored vote request is dropped with DropMessage, which etcdSpec
    \* allows only for a single copy
    /\ ~LoglineIsIgnoredHigherTermVoteRequest
    /\ \E m \in DOMAIN messages :
        /\ LoglineIsReceivedMessage(m)
        /\ messages[m] = 1
        /\ DuplicateMessage(m)
    /\ UNCHANGED <<l, pl>>
    /\ act' = "DuplicateMessage"

ConfInit == TraceInit /\ act = "(init)"
ConfSpec == ConfInit /\ [][(TraceNext /\ Label) \/ SilentDuplicate]_<<l, pl, vars, act>>

MarkAccepted ==
    /\ TLCSet(2, IF l > TLCGet(2) THEN l ELSE TLCGet(2))
    /\ (l = Len(TraceLog) + 1 => TLCSet(1, TRUE))

TraceAccepted ==
    \/ TLCGet(1) = TRUE
    \/ /\ PrintT(<<"TraceUnmatched", TLCGet(2),
                   TraceLog[TLCGet(2)].event.name,
                   TraceLog[TLCGet(2)].event.nid>>)
       /\ FALSE

TraceNotFinished == l <= Len(TraceLog)

ASSUME TLCSet(1, FALSE)
ASSUME TLCSet(2, 1)

==================================================================================
