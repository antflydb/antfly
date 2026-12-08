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
  Coord = the shard of the first InitTransaction. The VOPR decision record
  holds no intents, so CoordinatorWrites = FALSE.

  Usage (single worker, BFS):
    env JSON=trace.ndjson java -cp tla2tools.jar:CommunityModules-deps.jar \
      tlc2.TLC TraceAntflyDistributedTransactionRecovery \
      -config <positive section of TraceAntflyDistributedTransactionRecovery.cfgs> \
      -workers 1

  Not yet validated against a real export in this change (no Zig build was
  run). The metadata lane has no exporter.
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

VARIABLE l
traceVars == <<vars, l>>

ev == TraceLog[l].event
Shard == ev.shardId

\* The logged participant moves from one of `from` to `to`; nothing else
\* about participant records changes in the same step.
RecStep(s, from, to) ==
    /\ Next
    /\ rec[s] \in from
    /\ rec'[s] = to
    /\ \A q \in Participants \ {s} : rec'[q] = rec[q]

\* An event with no state effect (companion line, rejected CAS, no-op).
Noop == UNCHANGED vars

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
            rec[Shard] \in Terminals /\ Noop
      [] ev.name = "ResolveDecisionConflict" ->
            rec[Shard] \in Terminals /\ Noop
      [] ev.name = "RecoveryResolve" ->
            /\ LocalAutoAbort(Shard)
      [] ev.name = "CleanupTxnRecord" ->
            RecStep(Shard, Terminals, "deleted")
      [] ev.name \in {"CheckPredicates", "WriteIntentFails"} -> Noop
      [] OTHER -> FALSE

Silent == Next /\ UNCHANGED rec

TraceInit == l = 1 /\ Init

TraceNext ==
    \/ l <= Len(TraceLog) /\ Observed /\ l' = l + 1
    \/ Silent /\ UNCHANGED l

TraceSpec == TraceInit /\ [][TraceNext]_traceVars

TraceView == <<vars, l>>

\* Some behavior consumed the whole log. Checked once BFS is exhausted.
\* MarkAccepted is listed as an invariant so it runs on every state.
MarkAccepted == l = Len(TraceLog) + 1 => TLCSet(1, TRUE)

TraceAccepted == TLCGet(1) = TRUE

ASSUME TLCSet(1, FALSE)

=============================================================================
