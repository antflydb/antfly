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

--------------------------- MODULE TraceAntflyTransaction ---------------------------
(*
  Trace validation spec for Antfly's local transaction protocol: NDJSON
  events from the Zig TxnManager (writer:
  pkg/antfly-embedded/src/tracing/antfly_trace_writer.zig) must be a
  behavior of the AntflyTransaction specification.

  Two producers:
    - Live unit-test traces (antfly-storage-db-txn-test built with
      -Dwith_tla=true) through `make tla-trace-txn`, which first applies
      scripts/tla-filter-txn-trace.py (drops lifecycles the spec does not
      model, plus key-connected transactions) and
      scripts/tla-segment-txn-trace.py.
    - VOPR scenario "transaction-occ-recovery"
      (pkg/antfly/src/vopr/transaction_occ.zig): three concurrent OCC
      transactions on one production TxnManager with stale-pending recovery,
      unfiltered, through `make tla-conformance SCENARIO=transaction-occ
      TRACE_MODEL_CONFORMANCE=TraceAntflyTransaction`. It adds two client
      events TxnManager cannot see: ReadSnapshot and ClientCrash.

  All TLA+ constants (Txns, Shards, Keys, TxnShards, TxnKeys, TxnReadSet,
  TxnCoord, MaxTimestamp, StalePendingThreshold) are derived from the trace
  itself. Each logged event is explained by one named model action (see
  Observed); the only silent step is OrchestratorDone. Sections: positive
  (POSTCONDITION TraceAccepted; on rejection TLC prints
  <<"TraceUnmatched", index, name, shardId>>) and witness (adds
  TraceNotFinished, whose counterexample labels each step with act).

  Usage (from zig/):
    make tla-trace-txn TRACE_FILES=<raw trace files>
    make tla-trace TRACE_MODEL=TraceAntflyTransaction TRACE_FILES=<segments>
    make tla-conformance SCENARIO=transaction-occ TRACE_MODEL_CONFORMANCE=TraceAntflyTransaction

  The trace file must be ndjson where each line has:
    {"tag":"antfly-trace","event":{"name":"...","txnId":"...","shardId":"...","state":{...}}}
*)

EXTENDS AntflyTransaction, Json, IOUtils, Sequences, SequencesExt, TLC

-------------------------------------------------------------------------------------

\* Trace validation requires BFS and single worker.
ASSUME TLCGet("config").mode = "bfs"
ASSUME TLCGet("config").worker = 1

-------------------------------------------------------------------------------------
\* Helpers

\* Convert a TLA+ sequence (from JSON array) to a set.
LOCAL SeqToSet(seq) == {seq[i] : i \in 1..Len(seq)}

-------------------------------------------------------------------------------------
\* Read and filter the trace log

JsonFile ==
    IF "JSON" \in DOMAIN IOEnv THEN IOEnv.JSON ELSE "./trace.ndjson"

\* Parse ndjson, keep only antfly-trace tagged lines
OriginTraceLog ==
    SelectSeq(
        ndJsonDeserialize(JsonFile),
        LAMBDA l: "tag" \in DOMAIN l /\ l.tag = "antfly-trace")

TraceLog ==
    TLCEval(
        IF "MAX_TRACE" \in DOMAIN IOEnv
        THEN SubSeq(OriginTraceLog, 1, atoi(IOEnv.MAX_TRACE))
        ELSE OriginTraceLog)

-------------------------------------------------------------------------------------
\* Derive all constants from the trace

\* Set of transaction IDs mentioned in the trace
TraceTxns == TLCEval(FoldSeq(
    LAMBDA x, acc: acc \cup {x.event.txnId},
    {}, TraceLog))

\* Set of shard IDs mentioned in the trace (non-empty shardId only)
TraceShards == TLCEval(FoldSeq(
    LAMBDA x, acc: acc \cup IF x.event.shardId /= "" THEN {x.event.shardId} ELSE {},
    {}, TraceLog))

\* Set of all keys from WriteIntentOnShard and WriteIntentFails events
TraceKeys == TLCEval(FoldSeq(
    LAMBDA x, acc:
        IF x.event.name \in {"WriteIntentOnShard", "WriteIntentFails"}
           /\ "state" \in DOMAIN x.event
           /\ "writeKeys" \in DOMAIN x.event.state
        THEN acc \cup SeqToSet(x.event.state.writeKeys)
                  \cup SeqToSet(x.event.state.deleteKeys)
                  \cup IF "predicateKeys" \in DOMAIN x.event.state
                      THEN SeqToSet(x.event.state.predicateKeys) ELSE {}
        ELSE acc,
    {}, TraceLog))

\* TxnShards[t]: set of shards touched by txn t (from any event with non-empty shardId)
TraceTxnShards == TLCEval(FoldSeq(
    LAMBDA x, acc:
        IF x.event.shardId /= "" THEN
            [acc EXCEPT ![x.event.txnId] = @ \cup {x.event.shardId}]
        ELSE acc,
    [t \in TraceTxns |-> {}], TraceLog))

\* TxnKeys[<<t, s>>]: keys written by txn t on shard s
\* (from WriteIntentOnShard and WriteIntentFails events)
TraceTxnKeys == TLCEval(FoldSeq(
    LAMBDA x, acc:
        IF x.event.name \in {"WriteIntentOnShard", "WriteIntentFails"}
           /\ "state" \in DOMAIN x.event
           /\ "writeKeys" \in DOMAIN x.event.state
        THEN LET pair == <<x.event.txnId, x.event.shardId>>
                 keys == SeqToSet(x.event.state.writeKeys)
                         \cup SeqToSet(x.event.state.deleteKeys)
             IN [acc EXCEPT ![pair] = @ \cup keys]
        ELSE acc,
    [p \in TraceTxns \X TraceShards |-> {}], TraceLog))

\* TxnReadSet[t]: OCC predicate keys for txn t
\* (union of predicateKeys from WriteIntentOnShard/WriteIntentFails events)
TraceTxnReadSet == TLCEval(FoldSeq(
    LAMBDA x, acc:
        IF x.event.name \in {"WriteIntentOnShard", "WriteIntentFails"}
           /\ "state" \in DOMAIN x.event
           /\ "predicateKeys" \in DOMAIN x.event.state
        THEN [acc EXCEPT ![x.event.txnId] = @ \cup SeqToSet(x.event.state.predicateKeys)]
        ELSE acc,
    [t \in TraceTxns |-> {}], TraceLog))

\* TxnCoord[t]: coordinator shard for txn t (shard where InitTransaction fired)
TraceTxnCoord == TLCEval(FoldSeq(
    LAMBDA x, acc:
        IF x.event.name = "InitTransaction" THEN
            [acc EXCEPT ![x.event.txnId] = x.event.shardId]
        ELSE acc,
    [t \in TraceTxns |-> ""], TraceLog))

\* MaxTimestamp: bound on the abstract model clock.
\* The spec clock is NOT the real nanosecond timestamp — it just counts
\* actions. Len(TraceLog) * 2 provides room for trace steps + TickClock.
TraceMaxTimestamp == Len(TraceLog) * 2 + 2

\* StalePendingThreshold: minimum clock ticks before auto-abort.
\* Set to 1 (the minimum) since trace validation uses a bounded clock.
TraceStalePendingThreshold == 1

-------------------------------------------------------------------------------------
\* Trace cursor and witness labels

VARIABLES
    l,       \* index of the next unconsumed log event
    act,     \* model action of the last step (labels the witness; not in VIEW)
    lastObs  \* <<action, txn>> of the last event that changed a txn record

traceVars == <<vars, l, act, lastObs>>

ev == TraceLog[l].event
T == ev.txnId
S == ev.shardId

\* An event with no state effect (validation marker, idempotent repeat,
\* rejected CAS).
Noop == UNCHANGED <<vars, lastObs>> /\ act' = "(no-op)"

\* A record-changing event explained by model action `name`.
Rec(name) == act' = name /\ lastObs' = <<name, T>>

-------------------------------------------------------------------------------------
\* Event -> model action. Each logged event must be explained by the named
\* action(s) on the logged txn/shard; nothing else may change in that step.
\*
\*   InitTransaction(t,s)      InitTransaction(t)
\*   ReadSnapshot(t)           CheckPredicates(t): the client read whose
\*                             versions become the WriteIntent predicates
\*                             (scenario driver event, VOPR transaction-occ)
\*   CheckPredicates(t,s)      TxnManager emits it inside writeIntents, just
\*                             before validation. Without a ReadSnapshot it is
\*                             CheckPredicates(t); after one it is a no-op.
\*   WriteIntentOnShard(t,s)   WriteIntentOnShard(t,s)
\*   WriteIntentFails(t,s)     WriteIntentFails(t,s)
\*   CommitTransaction(t,s)    CommitTransaction(t); a repeat on a committed
\*                             record is a no-op
\*   AbortTransaction(t,s)     AbortTransaction(t) after a failed vote,
\*                             DirectAbort(t) (client abort, or recovery
\*                             aborting a live client's stale record),
\*                             RecoveryAutoAbort(t) (client crashed); a
\*                             repeat on an aborted record is a no-op
\*   ResolveIntentsOnShard(t,s,reason)
\*                             companion of the decision line before it: the
\*                             record must equal reason; ResolveIntentsOnShard
\*                             or RecoveryResolve
\*   RecoveryResolve(t,s,auto-abort-stale)
\*                             emitted by recovery after the abort it performed,
\*                             so it checks that the last record change of t
\*                             was an abort
\*   ResolveDecisionConflict   a conflicting decision on a terminal record
\*   CleanupTxnRecord(t,s)     CleanupTxnRecord(t)
\*   ClientCrash(t)            OrchestratorCrashPrepare(t) (scenario driver
\*                             event); a no-op once recovery has aborted t
\* Silent steps (no event): OrchestratorDone, which changes only the
\* orchestrator's own status. TickClock stays disabled: InitTransaction
\* advances the clock, which is all RecoveryAutoAbort needs.

Observed ==
    CASE ev.name = "InitTransaction" ->
            InitTransaction(T) /\ Rec("InitTransaction")
      [] ev.name = "ReadSnapshot" ->
            CheckPredicates(T) /\ act' = "CheckPredicates" /\ UNCHANGED lastObs
      [] ev.name = "CheckPredicates" ->
            \/ CheckPredicates(T) /\ act' = "CheckPredicates" /\ UNCHANGED lastObs
            \/ txnStatus[T] = "predicatesChecked" /\ Noop
      [] ev.name = "WriteIntentOnShard" ->
            WriteIntentOnShard(T, S) /\ act' = "WriteIntentOnShard" /\ UNCHANGED lastObs
      [] ev.name = "WriteIntentFails" ->
            WriteIntentFails(T, S) /\ act' = "WriteIntentFails" /\ UNCHANGED lastObs
      [] ev.name = "CommitTransaction" ->
            \/ CommitTransaction(T) /\ Rec("CommitTransaction")
            \/ txnRecords[T] = "committed" /\ Noop
      [] ev.name = "AbortTransaction" ->
            \/ AbortTransaction(T) /\ Rec("AbortTransaction")
            \/ DirectAbort(T) /\ Rec("DirectAbort")
            \/ RecoveryAutoAbort(T) /\ Rec("RecoveryAutoAbort")
            \/ txnRecords[T] = "aborted" /\ Noop
      [] ev.name = "ResolveIntentsOnShard" ->
            /\ txnRecords[T] \in {"committed", "aborted"}
            /\ "state" \in DOMAIN ev => txnRecords[T] = ev.state.reason
            /\ \/ ResolveIntentsOnShard(T, S) /\ act' = "ResolveIntentsOnShard"
                  /\ UNCHANGED lastObs
               \/ RecoveryResolve(T, S) /\ act' = "RecoveryResolve"
                  /\ UNCHANGED lastObs
               \/ intents[T, S] = "resolved" /\ Noop
      [] ev.name = "RecoveryResolve" ->
            /\ txnRecords[T] = "aborted"
            /\ lastObs \in {<<a, T>> : a \in {"AbortTransaction", "DirectAbort",
                                              "RecoveryAutoAbort"}}
            /\ Noop
      [] ev.name = "ResolveDecisionConflict" ->
            txnRecords[T] \in {"committed", "aborted"} /\ Noop
      [] ev.name = "CleanupTxnRecord" ->
            CleanupTxnRecord(T) /\ Rec("CleanupTxnRecord")
      [] ev.name = "ClientCrash" ->
            \/ OrchestratorCrashPrepare(T) /\ act' = "OrchestratorCrashPrepare"
               /\ UNCHANGED lastObs
            \/ txnRecords[T] \in {"aborted", "deleted"} /\ Noop
      [] OTHER -> FALSE

Silent ==
    /\ \E t \in Txns : OrchestratorDone(t)
    /\ act' = "OrchestratorDone"
    /\ UNCHANGED lastObs

-------------------------------------------------------------------------------------

TraceInit ==
    /\ l = 1
    /\ act = "(init)"
    /\ lastObs = <<"(init)", "">>
    /\ Init

TraceNext ==
    \/ l <= Len(TraceLog) /\ Observed /\ l' = l + 1
    \/ Silent /\ UNCHANGED l

TraceSpec == TraceInit /\ [][TraceNext]_traceVars

\* act is a label only; lastObs is read by RecoveryResolve, so it stays in.
TraceView == <<vars, l, lastObs>>

-------------------------------------------------------------------------------------
\* Verdicts (same scheme as TraceAntflyDistributedTransactionRecovery).
\* TLC register 1: some behavior consumed the whole log. Register 2: the
\* largest l any behavior reached, i.e. the 1-based index of the first event
\* no behavior could match. MarkAccepted is listed as an invariant so it runs
\* on every state; it is always TRUE.
MarkAccepted ==
    /\ TLCSet(2, IF l > TLCGet(2) THEN l ELSE TLCGet(2))
    /\ (l = Len(TraceLog) + 1 => TLCSet(1, TRUE))

TraceAccepted ==
    \/ TLCGet(1) = TRUE
    \/ /\ PrintT(<<"TraceUnmatched", TLCGet(2),
                   TraceLog[TLCGet(2)].event.name,
                   TraceLog[TLCGet(2)].event.shardId>>)
       /\ FALSE

\* Section "witness": violated by the first (shortest) behavior that consumed
\* the whole log; its counterexample is the explanation, with act labels.
TraceNotFinished == l <= Len(TraceLog)

ASSUME TLCSet(1, FALSE)
ASSUME TLCSet(2, 1)

=============================================================================
