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

------------------- MODULE TraceAntflyHAFailoverHandoff -------------------
(*
  Trace validation of AntflyHAFailoverHandoff against the NDJSON exported
  from the VOPR scenario "ha-lease-handoff":

    vopr run --scenario ha-handoff --seed <n> --trace-out <artifact>
    vopr tla --trace <artifact> --domain ha-handoff --out <trace.ndjson>
    (zig/pkg/antfly/src/vopr/ha_lease_handoff.zig, Scenario.TraceContext)

  The scenario runs the production Watchdog (observe / noteAPIFailure /
  persistFence), public_gate_state.State, MutationBarrier, hot-standby
  Primary (append, evaluateDurability), two Standby receivers, the promotion
  fence, and Standby.promote on virtual clocks (one tick = one second). The
  driver plays the Lease service and operator, the HTTP boundary of
  RuntimeLeaseWatchdog.poll, applyDecision, and the DB commit order.

  Every model action is logged, so there are NO silent steps: each event
  must match exactly one model step (or a stutter for events with no model
  effect), and its observed fields must equal the model's values. Variables
  the scenario cannot observe stay free (only cBase in Init).

  Event -> action (shardId carries the node):
    clock.tick{old_open,cand_open}          Tick; both gates' checkWrite(null)
                                            after the tick = OldGateOpen' /
                                            CandGateOpen'
    lease.stable_renew{outcome}             stutter: holder = Cand /\ cAuth
                                            (StableLeaseService renewals);
                                            outcome must be "authorized"
    lease.renew(node)                       OpRenew, holder = node
    lease.transfer                          OpTransfer
    operator.primary_lsn{lsn}               OpScrape, opSeenLsn' = lsn
    operator.promote{required_lsn}          OpPromote, required_lsn =
                                            Max(opSeenLsn, received[Cand])
    watchdog.fetch(old){holder,fresh}       OldFetch, snapHolder'/snapFresh'
    watchdog.decision(old){outcome,deadline_rem}
                                            OldProcess, branch = outcome,
                                            authorized => oRem' = deadline_rem
    watchdog.fetch_failed(old){outcome}     OldFetchFail, branch = outcome
    watchdog.poll_failed(old){outcome}      OldDeadlineLatch (api_unreachable)
                                            or stutter with oRem > 0 (grace)
    gate.fence_published(old)               ApplyOldFence
    write.admit / write.reject              OldAdmit / stutter with
                                            ~OldGateOpen
    write.append{lsn} / write.ack{lsn}      OldAppend / OldAck
    write.abort{stage}                      OldAbort; stage "admitted",
                                            "timeout" (~SyncSatisfied) or
                                            "recheck" (SyncSatisfied /\
                                            ~OldGateOpen)
    standby.receive(node){lsn}              Replicate(node), received' = lsn
    watchdog.decision(cand){outcome,deadline_rem}
                                            CandObserve (branch = outcome,
                                            authorized => cRem' =
                                            deadline_rem) or, when the model
                                            disables it (cBase /\ cSeen), a
                                            stutter with the stutter outcome
    gate.generation_bump{generation}        AdoptGenBump, cGen' = generation
    gate.role_published{role}               AdoptRole, cRole' = role
    gate.check{phase=pin,generation}        AWPin, aPin' = generation
    gate.check{phase=check1,pass}           AWCheck1, (aw' = "checked") = pass
    gate.check{phase=read_role,role}        AWReadRole, aRoleSnap' = role
    gate.check{phase=decide,committed}      AWDecide, commit iff committed

  Fidelity limits (see the scenario header): publishPrimary and
  checkWriteWithHook are single calls in a single-threaded simulator, so
  AdoptGenBump/AdoptRole and AWCheck1/AWReadRole/AWDecide are logged
  back-to-back and never interleaved with other steps; the candidate's
  cRem is not compared after cAuth (the model freezes it under
  StableLeaseService, the code refreshes it on each stable renewal).

  Usage: `make tla-conformance SCENARIO=ha-handoff DOMAIN=ha-handoff
  TRACE_MODEL_CONFORMANCE=TraceAntflyHAFailoverHandoff` from zig/, or
  `bash ../scripts/tla-check.sh trace TraceAntflyHAFailoverHandoff <ndjson>`.
*)

EXTENDS AntflyHAFailoverHandoff, Json, IOUtils, Sequences, SequencesExt, TLC

ASSUME TLCGet("config").mode = "bfs"
ASSUME TLCGet("config").worker = 1

JsonFile == IF "JSON" \in DOMAIN IOEnv THEN IOEnv.JSON ELSE "./trace.ndjson"

TraceLog ==
    TLCEval(SelectSeq(ndJsonDeserialize(JsonFile),
                      LAMBDA x: "tag" \in DOMAIN x /\ x.tag = "antfly-trace"))

VARIABLES
    l,     \* index of the next unconsumed log event
    act    \* model action of the last step (labels the witness; not in VIEW)

traceVars == <<vars, l, act>>

ev == TraceLog[l].event
Node == ev.shardId

Noop == UNCHANGED vars /\ act' = "(stutter)"

\* Branch of OldProcess the model takes from the current state.
OldOutcome ==
    IF oLatched THEN "latched"
    ELSE IF snapHolder # Old THEN "holder_changed"
    ELSE IF OldRealAge >= LeaseDuration THEN "lease_expired"
    ELSE IF snapFresh THEN "authorized"
    ELSE IF oRem > 0 THEN "grace"
    ELSE "api_unreachable"

\* Watchdog.noteAPIFailure from the current state.
OldFailOutcome ==
    IF oLatched THEN "latched"
    ELSE IF oRem > 0 THEN "grace"
    ELSE "api_unreachable"

CandExpiredOrOther == holder # Cand \/ leaseAge >= LeaseDuration

\* Branch of CandObserve (code Decision) from the current state.
CandOutcome ==
    IF CandExpiredOrOther
    THEN IF leaseAge >= LeaseDuration THEN "waiting" ELSE "observed"
    ELSE IF ~cBase THEN "pending_authority"
    ELSE IF ~cSeen THEN "authorized"
    ELSE IF cAuth THEN "grace" ELSE "pending_authority"

Observed ==
    CASE ev.name = "clock.tick" ->
            /\ Tick /\ act' = "Tick"
            /\ OldGateOpen' = ev.old_open
            /\ CandGateOpen' = ev.cand_open
      [] ev.name = "lease.stable_renew" ->
            /\ holder = Cand /\ cAuth
            /\ ev.outcome = "authorized"
            /\ Noop
      [] ev.name = "lease.renew" ->
            /\ holder = Node
            /\ OpRenew /\ act' = "OpRenew"
      [] ev.name = "lease.transfer" ->
            OpTransfer /\ act' = "OpTransfer"
      [] ev.name = "operator.primary_lsn" ->
            /\ OpScrape /\ act' = "OpScrape"
            /\ opSeenLsn' = ev.lsn
      [] ev.name = "operator.promote" ->
            /\ ev.required_lsn = Max(opSeenLsn, received[Cand])
            /\ OpPromote /\ act' = "OpPromote"
      [] ev.name = "watchdog.fetch" ->
            /\ Node = Old
            /\ OldFetch /\ act' = "OldFetch"
            /\ snapHolder' = ev.holder
            /\ snapFresh' = ev.fresh
      [] ev.name = "watchdog.decision" /\ Node = Old ->
            /\ OldOutcome = ev.outcome
            /\ OldProcess /\ act' = "OldProcess"
            /\ ev.outcome = "authorized" => oRem' = ev.deadline_rem
      [] ev.name = "watchdog.fetch_failed" ->
            /\ OldFailOutcome = ev.outcome
            /\ OldFetchFail /\ act' = "OldFetchFail"
      [] ev.name = "watchdog.poll_failed" ->
            /\ OldFailOutcome = ev.outcome
            /\ fetch = "idle"
            /\ IF ev.outcome = "api_unreachable"
               THEN OldDeadlineLatch /\ act' = "OldDeadlineLatch"
               ELSE Noop
      [] ev.name = "gate.fence_published" ->
            ApplyOldFence /\ act' = "ApplyOldFence"
      [] ev.name = "write.admit" ->
            OldAdmit /\ act' = "OldAdmit"
      [] ev.name = "write.reject" ->
            /\ wState = "idle" /\ ~OldGateOpen
            /\ Noop
      [] ev.name = "write.append" ->
            /\ OldAppend /\ act' = "OldAppend"
            /\ wLsn' = ev.lsn
      [] ev.name = "write.ack" ->
            /\ wLsn = ev.lsn
            /\ OldAck /\ act' = "OldAck"
      [] ev.name = "write.abort" ->
            /\ CASE ev.stage = "admitted" -> wState = "admitted"
                 [] ev.stage = "timeout" ->
                        wState = "appended" /\ ~SyncSatisfied(wLsn)
                 [] ev.stage = "recheck" ->
                        wState = "appended" /\ SyncSatisfied(wLsn) /\ ~OldGateOpen
                 [] OTHER -> FALSE
            /\ OldAbort /\ act' = "OldAbort"
      [] ev.name = "standby.receive" ->
            /\ Node \in Standbys
            /\ Replicate(Node) /\ act' = "Replicate"
            /\ received'[Node] = ev.lsn
      [] ev.name = "watchdog.decision" /\ Node = Cand ->
            /\ CandOutcome = ev.outcome
            /\ IF cBase /\ cSeen
               THEN Noop
               ELSE /\ CandObserve /\ act' = "CandObserve"
                    /\ ev.outcome = "authorized" => cRem' = ev.deadline_rem
      [] ev.name = "gate.generation_bump" ->
            /\ AdoptGenBump /\ act' = "AdoptGenBump"
            /\ cGen' = ev.generation
      [] ev.name = "gate.role_published" ->
            /\ AdoptRole /\ act' = "AdoptRole"
            /\ cRole' = ev.role
      [] ev.name = "gate.check" /\ ev.phase = "pin" ->
            /\ AWPin /\ act' = "AWPin"
            /\ aPin' = ev.generation
      [] ev.name = "gate.check" /\ ev.phase = "check1" ->
            /\ AWCheck1 /\ act' = "AWCheck1"
            /\ (aw' = "checked") = ev.pass
      [] ev.name = "gate.check" /\ ev.phase = "read_role" ->
            /\ AWReadRole /\ act' = "AWReadRole"
            /\ aRoleSnap' = ev.role
      [] ev.name = "gate.check" /\ ev.phase = "decide" ->
            /\ AWDecide /\ act' = "AWDecide"
            /\ (aCommits' # aCommits) = ev.committed
      [] OTHER -> FALSE

TraceInit == l = 1 /\ act = "(init)" /\ Init

TraceNext == l <= Len(TraceLog) /\ Observed /\ l' = l + 1

TraceSpec == TraceInit /\ [][TraceNext]_traceVars

TraceView == <<vars, l>>

\* TLC register 1: some behavior consumed the whole log. Register 2: the
\* largest l any behavior reached (1-based index of the first event no
\* behavior could match). Listed as an invariant so it runs on every state.
MarkAccepted ==
    /\ TLCSet(2, IF l > TLCGet(2) THEN l ELSE TLCGet(2))
    /\ (l = Len(TraceLog) + 1 => TLCSet(1, TRUE))

\* Checked once BFS is exhausted. On rejection it prints the first unmatched
\* event, which scripts/tla-conformance.py parses.
TraceAccepted ==
    \/ TLCGet(1) = TRUE
    \/ /\ PrintT(<<"TraceUnmatched", TLCGet(2),
                   TraceLog[TLCGet(2)].event.name,
                   TraceLog[TLCGet(2)].event.shardId>>)
       /\ FALSE

\* Section "witness": violated by the first (shortest) behavior that consumed
\* the whole log; its counterexample labels each step with its action.
TraceNotFinished == l <= Len(TraceLog)

ASSUME TLCSet(1, FALSE)
ASSUME TLCSet(2, 1)

=============================================================================
