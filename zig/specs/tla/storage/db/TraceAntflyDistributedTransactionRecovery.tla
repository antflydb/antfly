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

---------------- MODULE TraceAntflyDistributedTransactionRecovery ----------------
(*
  Trace validation of AntflyDistributedTransactionRecovery (coord lane)
  against the NDJSON exported from the VOPR scenario
  "distributed-transaction-lifecycle":

    vopr tla --trace <artifact> --domain transaction --out <trace.ndjson>
    (zig/pkg/antfly/src/vopr/cli.zig tlaCommand ->
     domain_vopr.replayDistributedTransactionToTrace)

  That export carries only TxnManager events (shardId = "coordinator",
  "table-a", "table-b"); the VOPR scenario itself plays the driver. Every
  logged event must match one model step that changes exactly the logged
  participant record (or a stutter for companion/no-op events). Driver,
  recovery and network steps that change no participant record are silent
  and may occur between logged events.

  Constants are derived from the trace: Participants = the shard ids,
  Coord = the shard of the first InitTransaction. The model has one
  transaction: TraceTxn, the txnId of the first InitTransaction. Every event
  must carry that txnId; an event for another transaction is unmatched.
  The VOPR decision record holds no intents, so CoordinatorWrites = FALSE.

  Usage (single worker, BFS):
    env JSON=trace.ndjson java -cp tla2tools.jar:CommunityModules-deps.jar \
      tlc2.TLC TraceAntflyDistributedTransactionRecovery \
      -config <positive section of TraceAntflyDistributedTransactionRecovery.cfgs> \
      -workers 1

  Runs against real exports with `make tla-conformance` (zig/Makefile,
  scripts/tla-conformance.py); see "Trace conformance" in
  zig/specs/tla/README.md. The metadata lane has no exporter.

  The scenario also logs its own driver and fault steps (traceDriver in
  domain_vopr.zig): DriverAbort, PhaseTwoDelivered, RecoveryPushed and
  PhaseTwoRetried pin which model action explained the record change just
  before them (CAbortC, CPhase2/CAbortF, RecoverPush); ParticipantRestart,
  AmbiguousResponse, LeaseAdopt and StaleOwnerAttempt change no record.

  Known limits of the mapping: the model has no voluntary driver abort, so
  DriverAbort is explained by a failure path that reaches CAbortC (usually
  a lost PREPARE reply). The scenario never crashes the driver itself, runs
  no TxnManager recovery, and delays no proposal. The base model never deletes a coord-lane
  follower record, so a CleanupTxnRecord on a follower would be rejected;
  the scenario never emits one. RecoveryResolve is emitted after the abort
  it performed, so it is checked against lastObs rather than replayed.
*)

EXTENDS AntflyDistributedTransactionRecovery, Json, IOUtils, Sequences,
        SequencesExt, TLC

ASSUME TLCGet("config").mode = "bfs"
ASSUME TLCGet("config").worker = 1

JsonFile == IF "JSON" \in DOMAIN IOEnv THEN IOEnv.JSON ELSE "./trace.ndjson"

TraceLog ==
    TLCEval(SelectSeq(ndJsonDeserialize(JsonFile),
                      LAMBDA x: "tag" \in DOMAIN x /\ x.tag = "antfly-trace"))

TraceParticipants ==
    TLCEval(FoldSeq(LAMBDA x, acc:
                        IF x.event.shardId # "" THEN acc \cup {x.event.shardId}
                        ELSE acc,
                    {}, TraceLog))

TraceCoord ==
    TLCEval(LET inits == SelectSeq(TraceLog,
                            LAMBDA x: x.event.name = "InitTransaction")
            IN inits[1].event.shardId)

TraceTxn ==
    TLCEval(LET inits == SelectSeq(TraceLog,
                            LAMBDA x: x.event.name = "InitTransaction")
            IN inits[1].event.txnId)

VARIABLES
    l,       \* index of the next unconsumed log event
    act,     \* model action of the last step (labels the witness; not in VIEW)
    lastObs  \* model action that matched the last state-changing event

traceVars == <<vars, l, act, lastObs>>

ev == TraceLog[l].event
Shard == ev.shardId

\* Next of the base model, split into its named actions so every step of a
\* witness says which action explained it. Must stay in sync with DriverNext
\* and EnvNext: a missing action makes conformance stricter, never looser.
Step ==
    \/ CStart /\ act' = "CStart"
    \/ CBeginC /\ act' = "CBeginC"
    \/ CValidate /\ act' = "CValidate"
    \/ CDecide /\ act' = "CDecide"
    \/ CProbe /\ act' = "CProbe"
    \/ CFinish /\ act' = "CFinish"
    \/ CAbortC /\ act' = "CAbortC"
    \/ CAbortDone /\ act' = "CAbortDone"
    \/ CRetry /\ act' = "CRetry"
    \/ MStart /\ act' = "MStart"
    \/ MPrepare /\ act' = "MPrepare"
    \/ MCommit /\ act' = "MCommit"
    \/ CrashDriver /\ act' = "CrashDriver"
    \/ CleanupDecision /\ act' = "CleanupDecision"
    \/ CloseRetryWindow /\ act' = "CloseRetryWindow"
    \/ AdvanceTopology /\ act' = "AdvanceTopology"
    \/ MExpireAbort /\ act' = "MExpireAbort"
    \/ MLockHandoff /\ act' = "MLockHandoff"
    \/ MHandoff /\ act' = "MHandoff"
    \/ \E d \in Terminals : ClientDecide(d) /\ act' = "ClientDecide"
    \/ \E m \in net : DeliverLate(m) /\ act' = "DeliverLate"
    \/ \E m \in net : DropLate(m) /\ act' = "DropLate"
    \/ \E p \in Participants :
        \/ CBeginF(p) /\ act' = "CBeginF"
        \/ CPrepare(p) /\ act' = "CPrepare"
        \/ CPhase2(p) /\ act' = "CPhase2"
        \/ CAbortF(p) /\ act' = "CAbortF"
        \/ MBegin(p) /\ act' = "MBegin"
        \/ MVote(p) /\ act' = "MVote"
        \/ LocalAutoAbort(p) /\ act' = "LocalAutoAbort"
        \/ RecoverPush(p) /\ act' = "RecoverPush"
        \/ MActivate(p) /\ act' = "MActivate"
        \/ MResolve(p) /\ act' = "MResolve"
        \/ MLockRelease(p) /\ act' = "MLockRelease"
        \/ MCleanup(p) /\ act' = "MCleanup"

\* The logged participant moves from one of `from` to `to`; nothing else
\* about participant records changes in the same step.
RecStep(s, from, to) ==
    /\ Step
    /\ rec[s] \in from
    /\ rec'[s] = to
    /\ \A q \in Participants \ {s} : rec'[q] = rec[q]
    /\ lastObs' = <<act', s>>

\* An event with no state effect (companion line, rejected CAS, no-op).
Noop == UNCHANGED <<vars, lastObs>> /\ act' = "(no-op)"

Observed ==
    CASE ev.name = "InitTransaction" ->
            RecStep(Shard, {"none", "deleted"}, "begun")
      [] ev.name = "WriteIntentOnShard" ->
            RecStep(Shard, {"begun"}, "prepared")
      [] ev.name \in {"CommitTransaction", "AbortTransaction"} ->
            LET d == IF ev.name = "CommitTransaction" THEN "committed"
                     ELSE "aborted"
            IN \/ RecStep(Shard, {"begun", "prepared", "none"}, d)
               \/ rec[Shard] = d /\ Noop            \* idempotent re-resolve
      [] ev.name = "ResolveIntentsOnShard" ->
            \* companion of the Commit/Abort line just before it; the writer
            \* nests reason under state
            rec[Shard] = ev.state.reason /\ Noop
      [] ev.name = "ResolveDecisionConflict" ->
            rec[Shard] \in Terminals /\ Noop
      [] ev.name = "RecoveryResolve" ->
            \* emitted after the resolve it performed, so the record is
            \* already aborted and that abort must have been LocalAutoAbort
            /\ rec[Shard] = "aborted"
            /\ lastObs = <<"LocalAutoAbort", Shard>>
            /\ Noop
      [] ev.name = "CleanupTxnRecord" ->
            RecStep(Shard, Terminals, "deleted")
      [] ev.name \in {"CheckPredicates", "WriteIntentFails"} -> Noop
      \* Scenario driver/fault events (DistributedTransactionScenario.traceDriver),
      \* each emitted after the step it names.
      [] ev.name = "DriverAbort" ->
            \* the coordinator abort the driver just made durable
            lastObs = <<"CAbortC", Coord>> /\ Noop
      [] ev.name = "PhaseTwoDelivered" ->
            \* driver phase two (commit or abort fan-out) to Shard
            lastObs \in {<<"CPhase2", Shard>>, <<"CAbortF", Shard>>} /\ Noop
      [] ev.name = "RecoveryPushed" ->
            \* recovery repair pushed the coordinator decision to Shard
            lastObs = <<"RecoverPush", Shard>> /\ Noop
      [] ev.name = "PhaseTwoRetried" ->
            \* idempotent re-delivery to an already resolved participant
            rec[Shard] \in Terminals /\ Noop
      [] ev.name = "StaleOwnerAttempt" ->
            \* a stale owner's conflicting decision, rejected by the CAS
            rec[Shard] \in Terminals /\ Noop
      [] ev.name \in {"ParticipantRestart", "AmbiguousResponse", "LeaseAdopt"} ->
            \* TxnManager reopen over its durable store, a lost reply flag, a
            \* coordinator-lease handoff: none changes a participant record
            Noop
      [] OTHER -> FALSE

Silent == Step /\ UNCHANGED <<rec, lastObs>>

TraceInit == l = 1 /\ act = "(init)" /\ lastObs = <<"(init)", "">> /\ Init

TraceNext ==
    \/ l <= Len(TraceLog) /\ ev.txnId = TraceTxn /\ Observed /\ l' = l + 1
    \/ Silent /\ UNCHANGED l

TraceSpec == TraceInit /\ [][TraceNext]_traceVars

\* act is a label only; leaving it out keeps the state space of the base
\* model. lastObs is read by RecoveryResolve, so it stays in.
TraceView == <<vars, l, lastObs>>

\* TLC register 1: some behavior consumed the whole log. Register 2: the
\* largest l any behavior reached, i.e. the 1-based index of the first event
\* no behavior could match. MarkAccepted is listed as an invariant so it runs
\* on every state; it is always TRUE.
MarkAccepted ==
    /\ TLCSet(2, IF l > TLCGet(2) THEN l ELSE TLCGet(2))
    /\ (l = Len(TraceLog) + 1 => TLCSet(1, TRUE))

\* Checked once BFS is exhausted (section "positive"). On rejection it prints
\* the first unmatched event, which tla-conformance.py parses.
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
