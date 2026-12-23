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

------------------ MODULE TraceAntflyManagedHostLifecycle ------------------
(*
  Trace validation of AntflyManagedHostLifecycle against the replica
  lifecycle of one production raft host (ManagedHttpHost -> raft Host and
  Reconciler) in the metadata VOPR campaign (`vopr run --scenario metadata`):

    vopr tla --trace <artifact> --domain host-lifecycle[-n<node>] --out <x.ndjson>
    (vopr/cli.zig tlaReadyCommand -> metadata/vopr_harness.zig
     replayMetadataVoprCampaignToReadyTrace(.lifecycle); events from
     raft/lifecycle_trace.zig via HostDeps.lifecycle_trace, written by
     tracing/lifecycle_trace_writer.zig)

  Event -> model action:
    host_start{catalog, restored, skipped, live} -> CrashRestart (host init
        restores every accepted catalog record; the first start has an
        empty catalog). The catalog, the restored and skipped groups, and
        the live set are checked.
    plan{intents, catalog, live, ensures, bootstrap, upserts, removals}
        -> two steps: Desire (the desired snapshot the plan read: SetDesired
        for every changed group at once), then Plan (PlanWith with the
        observed re-ensures and re-upserts). The catalog and live set the
        plan read, and every plan set, are checked.
    prepared{failed}                   -> Prepare (failed = prepErr)
    classified{failed, policy_blocked} -> Classify (failed = prepErr,
        including admission conflicts; restart-policy blocks are outside
        the model and rejected)
    aborted                            -> Classify (epoch changed)
    admitted{upserts}                  -> CommitAdmissions (= planUpsert)
    published{failed, live}            -> Publish (live set checked)
    retire_prepared{removals, suppressed} -> PrepareRetirements
    finished{removals, catalog_committed, suppressed, live}
                                       -> CommitRetirementsAndFinish
    ensure_direct{replica, live}       -> DirectEnsure (Host.ensureReplica:
        catalog admission inside preparation, then install; an existing
        group is resumed, never replaced). Not in the base model.
    remove_direct{g, live}             -> DirectRemove (Host.removeReplica:
        catalog removal, then live teardown). Not in the base model.
    plan_failed{stage}                 -> rejected (plan-level durability
        failures are outside the model).

  Groups and identities are numbered by first appearance on the node
  (writer fields "g" and "id"); an identity is (replica id, local node,
  initial-FK generation, restore flag). The model's Groups, Ids, None and
  Restore are overridden from the trace in the .cfgs. FK retirement and
  quarantine are not reached by the campaign; their actions are never
  taken (no event maps to them, and there are no silent steps).
*)

EXTENDS AntflyManagedHostLifecycle, Json, IOUtils, Sequences, SequencesExt

ASSUME TLCGet("config").mode = "bfs"
ASSUME TLCGet("config").worker = 1

JsonFile == IF "JSON" \in DOMAIN IOEnv THEN IOEnv.JSON ELSE "./trace.ndjson"

TraceLog ==
    TLCEval(SelectSeq(ndJsonDeserialize(JsonFile),
                      LAMBDA x: "tag" \in DOMAIN x /\ x.tag = "antfly-trace"))

\* Every replica record in the log.
TraceReplicas ==
    TLCEval(FoldSeq(LAMBDA x, acc:
        acc \cup UNION {IF f \in DOMAIN x.event
                        THEN {x.event[f][k] : k \in DOMAIN x.event[f]}
                        ELSE {} : f \in {"catalog", "intents"}}
            \cup (IF "replica" \in DOMAIN x.event THEN {x.event.replica} ELSE {}),
        {}, TraceLog))

TraceMaxG ==
    TLCEval(FoldSeq(LAMBDA x, acc:
        LET gs == UNION {IF f \in DOMAIN x.event /\ f \notin {"catalog", "intents"}
                         THEN {x.event[f][k] : k \in DOMAIN x.event[f]}
                         ELSE {} : f \in {"restored", "skipped", "live", "ensures",
                                          "bootstrap", "upserts", "removals",
                                          "failed", "policy_blocked"}}
                  \cup {r.g : r \in TraceReplicas}
                  \cup (IF "g" \in DOMAIN x.event THEN {x.event.g} ELSE {})
        IN IF gs = {} THEN acc
           ELSE LET m == CHOOSE v \in gs : \A w \in gs : v >= w
                IN IF m > acc THEN m ELSE acc,
        1, TraceLog))

TraceGroups == 1..TraceMaxG
TraceIds == {r.id : r \in TraceReplicas} \cup {1}
TraceNone == 0
TraceRestoreIds == {r.id : r \in {s \in TraceReplicas : s.restore}}
TraceRestore(g, id) == id \in TraceRestoreIds

VARIABLES
    l,     \* index of the next unconsumed log event
    act,   \* model action of the last step (labels the witness; not in VIEW)
    half   \* the plan event's Desire step was taken; Plan is next

traceVars == <<vars, l, act, half>>

ev == TraceLog[l].event

Set(s) == {s[k] : k \in DOMAIN s}
LiveSet(lv) == {g \in Groups : lv[g] # None}

\* Group -> identity map of a replica list (None where absent).
MapOf(rs) ==
    [g \in Groups |-> IF \E k \in DOMAIN rs : rs[k].g = g
                      THEN rs[CHOOSE k \in DOMAIN rs : rs[k].g = g].id
                      ELSE None]

-----------------------------------------------------------------------------
\* Steps outside the base model.

\* Metadata's desired snapshot as Reconciler.prepare read it: one
\* SetDesired per changed group, taken together (no plan is in flight).
Desire(d) ==
    /\ pc = "idle"
    /\ \A g \in Groups : d[g] # desired[g] =>
          /\ d[g] # None => <<g, d[g]>> \notin destroyed \cup tomb
          /\ fk[g] \in {"none", "done"}
    /\ desired' = d
    /\ epoch' = IF d = desired THEN epoch ELSE epoch + 1
    /\ UNCHANGED <<envChanges, durableVars, runtimeVars, planVars, fkVars,
                   envVars>>

\* Host.ensureReplica: prepareReplica writes the catalog record, then
\* installPreparedReplica creates the group or resumes the existing one.
DirectEnsure(g, id) ==
    /\ pc = "idle"
    /\ <<g, id>> \notin tomb                  \* acceptsReplicaRecord
    /\ ~Restore(g, id) \/ artifactGood
    /\ cat' = [cat EXCEPT ![g] = id]
    /\ disk' = disk \cup {<<g, id>>}
    /\ live' = IF live[g] = None THEN [live EXCEPT ![g] = id] ELSE live
    /\ UNCHANGED <<desiredVars, bad, tomb, destroyed, q, nextInc, opAck,
                   qclear, status, planVars, fkVars, envVars>>

\* Host.removeReplica: catalog removal is durable before live teardown.
DirectRemove(g) ==
    /\ pc = "idle"
    /\ live[g] # None
    /\ cat' = [cat EXCEPT ![g] = None]
    /\ disk' = disk \ {<<g, live[g]>>}
    /\ bad' = bad \ {<<g, live[g]>>}
    /\ destroyed' = destroyed \cup {<<g, live[g]>>}
    /\ live' = [live EXCEPT ![g] = None]
    /\ q' = [q EXCEPT ![g] = 0]
    /\ status' = [status EXCEPT ![g] = "none"]
    /\ UNCHANGED <<desiredVars, tomb, nextInc, opAck, qclear, planVars,
                   fkVars, envVars>>

-----------------------------------------------------------------------------

PlanObserved ==
    LET ens == Set(ev.ensures)
        ups == Set(ev.upserts)
    IN
    /\ pc = "idle" /\ ~fkLock
    /\ ens \subseteq {g \in Groups : desired[g] # None}
    /\ ups \subseteq {g \in Groups : desired[g] # None}
    /\ LET reE == {g \in ens : live[g] = desired[g]}
           reU == {g \in ups : cat[g] = desired[g]}
       IN PlanWith(reE, reU)
    /\ planEnsure' = ens
    /\ planUpsert' = ups
    /\ planRemove' = Set(ev.removals)
    /\ Set(ev.bootstrap) = {g \in ens : live[g] = None /\ Restore(g, desired[g])}

Step(a) == act' = a /\ l' = l + 1 /\ half' = FALSE

Observed ==
    CASE ev.name = "host_start" ->
            /\ MapOf(ev.catalog) = cat
            /\ crashes' = crashes + 1
            /\ live' = [g \in Groups |->
                          IF cat[g] # None /\ <<g, cat[g]>> \notin tomb
                          THEN cat[g] ELSE None]
            /\ q' = [g \in Groups |-> 0]
            /\ nextInc' = 1
            /\ opAck' = [g \in Groups |-> 0]
            /\ status' = [g \in Groups |-> "none"]
            /\ pc' = "idle"
            /\ ClearPlan
            /\ planEpoch' = planEpoch
            /\ fkLock' = FALSE
            /\ UNCHANGED <<desiredVars, durableVars, qclear, fk, fkId, artifactGood>>
            /\ Set(ev.restored) = LiveSet(live')
            /\ Set(ev.skipped) = {g \in Groups : cat[g] # None /\ <<g, cat[g]>> \in tomb}
            /\ Set(ev.live) = LiveSet(live')
            /\ Step("CrashRestart")
      [] ev.name = "plan" /\ ~half ->
            /\ MapOf(ev.catalog) = cat
            /\ Set(ev.live) = LiveSet(live)
            /\ Desire(MapOf(ev.intents))
            /\ act' = "Desire" /\ half' = TRUE /\ UNCHANGED l
      [] ev.name = "plan" /\ half ->
            PlanObserved /\ Step("Plan")
      [] ev.name = "prepared" ->
            Prepare /\ prepErr' = Set(ev.failed) /\ Step("Prepare")
      [] ev.name = "classified" ->
            /\ ev.policy_blocked = <<>>
            /\ Classify /\ pc' = "classified"
            /\ prepErr' = Set(ev.failed)
            /\ Step("Classify")
      [] ev.name = "aborted" ->
            Classify /\ pc' = "idle" /\ Step("Abort")
      [] ev.name = "admitted" ->
            /\ CommitAdmissions /\ Set(ev.upserts) = planUpsert
            /\ Step("CommitAdmissions")
      [] ev.name = "published" ->
            /\ Publish /\ Set(ev.failed) = prepErr
            /\ Set(ev.live) = LiveSet(live')
            /\ Step("Publish")
      [] ev.name = "retire_prepared" ->
            /\ PrepareRetirements
            /\ Set(ev.removals) = planRemove /\ ev.suppressed = suppressed
            /\ Step("PrepareRetirements")
      [] ev.name = "finished" ->
            /\ CommitRetirementsAndFinish
            /\ Set(ev.removals) = planRemove
            /\ ev.suppressed = suppressed
            /\ ev.catalog_committed = ~(suppressed \/ epoch # planEpoch)
            /\ Set(ev.live) = LiveSet(live')
            /\ Step("CommitRetirementsAndFinish")
      [] ev.name = "ensure_direct" ->
            /\ DirectEnsure(ev.replica.g, ev.replica.id)
            /\ Set(ev.live) = LiveSet(live')
            /\ Step("DirectEnsure")
      [] ev.name = "remove_direct" ->
            /\ DirectRemove(ev.g)
            /\ Set(ev.live) = LiveSet(live')
            /\ Step("DirectRemove")
      \* plan_failed and anything else: outside the model, rejected.
      [] OTHER -> FALSE

TraceInit == l = 1 /\ act = "(init)" /\ half = FALSE /\ Init

TraceNext == l <= Len(TraceLog) /\ Observed

TraceSpec == TraceInit /\ [][TraceNext]_traceVars

TraceView == <<vars, l, half>>

\* TLC register 1: some behavior consumed the whole log. Register 2: the
\* largest l any behavior reached, i.e. the 1-based index of the first event
\* no behavior could match.
MarkAccepted ==
    /\ TLCSet(2, IF l > TLCGet(2) THEN l ELSE TLCGet(2))
    /\ (l = Len(TraceLog) + 1 => TLCSet(1, TRUE))

EventWhere(e) ==
    "node" \o ToString(e.node) \o " seq" \o ToString(e.seq)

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
