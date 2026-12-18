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

----------------- MODULE TraceAntflyServerlessPublication -----------------
(*
  Trace validation of AntflyServerlessPublication against the NDJSON exported
  from the VOPR scenario "serverless-publication-race"
  (zig/pkg/antfly/src/vopr/serverless_publication.zig):

    vopr run --scenario serverless-publication --seed N --trace-out h.json
    vopr tla --trace h.json --domain serverless --out h.ndjson

  The scenario runs production code: two publishers (ManagedRuntime.runOnce
  with ObjectWorkLeaseStore leases; procs p1, p2), one retention worker
  (Pruner.pruneNamespaceUntil; vac) and one reader (QueryRuntime.
  openHeadSession; reader), interleaved by VOPR at every object-store
  protocol operation, with worker crashes and lease expiry. The exporter
  logs each committed protocol operation from the store client of the
  worker that issued it, so every event names its proc.

  MAPPING (event -> model step; the step must be by ev.proc)
    head_write      a HEAD conditional write: AcqPut / Prepare / Heartbeat /
                    CasPut / Release / VacBarrierPut / VacBarrierRelease, in
                    its writing branch; rec' must equal the logged record
                    (head, owner, token, released, expired). Real fencing
                    tokens are renamed in acquisition order (tmap). An
                    acquisition's real token must exceed every token
                    acquired before it (reserveFencingToken is monotonic
                    and retention compares tokens numerically), so the
                    renaming preserves order and is exact.
    manifest_put    PutManifest: pver' = version, the new manifest's token
                    and parent equal the logged ones.
    artifact_put    Upload (first object of the attempt) or a no-op while
                    the publisher is between Upload and PutManifest.
    head_read       vac: VacBarrierRead (acquire read), VacReadHead
                    (getHead) or a no-op; reader: RReadHead or a no-op when
                    HEAD is 0. Every read must equal the model's record.
    floor_write     VacAdvanceFloor with floor' = logged floor.
    floor_read      no-op checking floor; reader: RPreCheck / RCheckStep.
    manifest_get    reader: RReadManifest (found = Present, pinned chooses
                    "pin" vs "reading"); vac: no-op checking Present.
    pin_write       reader: RPinStep; publisher: FactsPin (catalog
                    enrichmentCompletionAlloc pins HEAD in the worker process).
    pin_read        no-op checking membership in pins (vac: VacReadPins, or
                    pin pruning after the manifest deletes); found means the
                    pin exists and protects under the pruner's lease clock.
    pins_expired    the final driver step moving the pruner's lease clock past
                    every pin: PinExpire of each listed version (silent steps
                    just before the event), then none of them is in pins.
    pin_delete      vac pin pruning of an expired pin: no-op, not in pins.
    artifact_delete no-op while the vacuum is in its sweep phase.
    artifact_get    no-op; the reader must be reading and the object found.
    manifest_delete VacDeleteManifest(version).
    lease_expired   LeaseExpire of the logged owner/token.
    crash           Crash / VacCrash (or a no-op if the worker is idle).
    round_end       the worker's model process is idle (reader: RClose).
    round_start, ingest, fence_write  no-ops.
  Silent (unlogged) steps are limited to actions that write nothing
  observable: AcqRead, CasRead, failed AcqPut/CasPut/Prepare/Release,
  Abandon, Upload, VacList, VacReadPins, VacMark, VacSweepDone,
  VacManifestsDone, an unchanged-floor VacAdvanceFloor, a reused-pin
  RPinStep, and the ghost artifact deletions VacDeleteArtifact.

  NOT CHECKED: model artifacts are per-attempt ghosts, while real artifacts
  are content-addressed objects; artifact identity is not matched (the
  scenario checks HEAD artifact presence directly as a VOPR property).
  Reads by publishers, WAL, catalog, GC watermark and HEAD_FENCE reads are
  not logged.

  Usage (single worker, BFS): see TraceAntflyServerlessPublication.cfgs and
  `make tla-conformance SCENARIO=serverless-publication DOMAIN=serverless
  TRACE_MODEL_CONFORMANCE=TraceAntflyServerlessPublication`.
*)

EXTENDS AntflyServerlessPublication, Json, IOUtils, Sequences, SequencesExt, TLC

ASSUME TLCGet("config").mode = "bfs"
ASSUME TLCGet("config").worker = 1

JsonFile == IF "JSON" \in DOMAIN IOEnv THEN IOEnv.JSON ELSE "./trace.ndjson"

TraceLog ==
    TLCEval(SelectSeq(ndJsonDeserialize(JsonFile),
                      LAMBDA x: "tag" \in DOMAIN x /\ x.tag = "antfly-trace"))

\* Constants from the trace: one attempt per publisher acquisition, versions
\* up to the largest manifest version, one barrier per vacuum acquisition.
AcqTokens(procs) ==
    TLCEval(FoldSeq(LAMBDA x, acc:
                        IF x.event.name = "head_write" /\ x.event.proc \in procs
                           /\ ~x.event.released
                        THEN acc \cup {x.event.token} ELSE acc,
                    {}, TraceLog))

MaxVersionInTrace ==
    TLCEval(FoldSeq(LAMBDA x, acc:
                        IF x.event.name = "manifest_put" /\ x.event.version > acc
                        THEN x.event.version ELSE acc,
                    0, TraceLog))

TraceMaxAttempts ==
    LET n == Cardinality(AcqTokens({"p1", "p2"}))
        m == IF n > MaxVersionInTrace THEN n ELSE MaxVersionInTrace
    IN IF m = 0 THEN 1 ELSE m

TraceMaxBarriers == Cardinality(AcqTokens({"vac"}))

VARIABLES
    l,      \* index of the next unconsumed log event
    act,    \* model action of the last step (witness label; not in VIEW)
    who,    \* proc of the last step (label; not in VIEW)
    tmap    \* real fencing token -> model token, assigned at acquisition

traceVars == <<vars, l, act, who, tmap>>

ev == TraceLog[l].event
Proc == IF "proc" \in DOMAIN ev THEN ev.proc ELSE ""
PinsExpiring == {ev.versions[i] : i \in DOMAIN ev.versions}

Own(o) == IF o = "" THEN NoOwner ELSE o
\* 1000: an unmapped token, never a model token.
TokOf(t) == IF t = 0 THEN 0 ELSE IF t \in DOMAIN tmap THEN tmap[t] ELSE 1000
NonNeg(x) == IF x < 0 THEN 0 ELSE x

\* Next of the base model split into named actions; act' labels the step and
\* who' names its proc. Must list every disjunct of Next: a missing action
\* makes conformance stricter, never looser.
Step ==
    \/ \E p \in Pubs :
        /\ who' = p
        /\ \/ AcqRead(p) /\ act' = "AcqRead"
           \/ AcqPut(p) /\ act' = "AcqPut"
           \/ Upload(p) /\ act' = "Upload"
           \/ PutManifest(p) /\ act' = "PutManifest"
           \/ Prepare(p) /\ act' = "Prepare"
           \/ CasRead(p) /\ act' = "CasRead"
           \/ LateRenew(p) /\ act' = "LateRenew"
           \/ CasPut(p) /\ act' = "CasPut"
           \/ CasApply(p) /\ act' = "CasApply"
           \/ Release(p) /\ act' = "Release"
           \/ Heartbeat(p) /\ act' = "Heartbeat"
           \/ Abandon(p) /\ act' = "Abandon"
           \/ Crash(p) /\ act' = "Crash"
    \/ who' = "env" /\ LeaseExpire /\ act' = "LeaseExpire"
    \/ who' = "env" /\ AdminPublish /\ act' = "AdminPublish"
    \/ /\ who' = Vac
       /\ \/ VacBarrierRead /\ act' = "VacBarrierRead"
          \/ VacBarrierPut /\ act' = "VacBarrierPut"
          \/ VacBarrierRelease /\ act' = "VacBarrierRelease"
          \/ VacReadHead /\ act' = "VacReadHead"
          \/ VacList /\ act' = "VacList"
          \/ VacAdvanceFloor /\ act' = "VacAdvanceFloor"
          \/ VacReadPins /\ act' = "VacReadPins"
          \/ VacMark /\ act' = "VacMark"
          \/ VacSweepDone /\ act' = "VacSweepDone"
          \/ \E v \in Vers : VacDeleteManifest(v) /\ act' = "VacDeleteManifest"
          \/ VacManifestsDone /\ act' = "VacManifestsDone"
          \/ \E a \in Atts : VacDeleteArtifact(a) /\ act' = "VacDeleteArtifact"
          \/ VacCrash /\ act' = "VacCrash"
    \/ /\ who' = "reader"
       /\ \/ RReadHead /\ act' = "RReadHead"
          \/ RReadManifest /\ act' = "RReadManifest"
          \/ RPreCheck /\ act' = "RPreCheck"
          \/ RPinStep /\ act' = "RPinStep"
          \/ RCheckStep /\ act' = "RCheckStep"
          \/ RClose /\ act' = "RClose"
    \/ who' = "env" /\ \E v \in Vers : PinExpire(v) /\ act' = "PinExpire"
    \/ who' = "env" /\ \E v \in Vers : FactsPin(v) /\ act' = "FactsPin"

Noop == UNCHANGED <<vars, tmap>> /\ act' = "(no-op)" /\ who' = Proc

\* The step is action `name` by proc `p` (or one of `names`).
By(p, names) == Step /\ who' = p /\ act' \in names

\* The model's record equals a logged HEAD record (reads and writes).
RecIs(r, e) ==
    /\ r.head = e.head
    /\ r.owner = Own(e.owner)
    /\ r.released = e.released
    /\ r.expired = e.expired
    /\ (e.token = 0 \/ r.tok = TokOf(e.token))

AcqActs == {"AcqPut", "VacBarrierPut"}
WriteActs == AcqActs \cup {"Prepare", "Heartbeat", "CasPut", "Release", "VacBarrierRelease"}

HeadWrite ==
    /\ By(Proc, WriteActs)
    \* the writing branch: a renew may leave rec unchanged, but only a holder writes
    /\ rec' # rec \/ (act' \in {"Prepare", "Heartbeat", "LateRenew"} /\ Holder(Proc))
    /\ rec'.head = ev.head
    /\ rec'.owner = Own(ev.owner)
    /\ rec'.released = ev.released
    /\ rec'.expired = ev.expired
    /\ IF act' \in AcqActs
         THEN /\ \A t \in DOMAIN tmap : ev.token > t
              /\ tmap' = tmap @@ (ev.token :> rec'.tok)
         ELSE /\ rec'.tok = TokOf(ev.token)
              /\ UNCHANGED tmap

ManifestPut ==
    /\ Proc \in Pubs
    /\ ev.version \in Vers
    /\ By(Proc, {"PutManifest"})
    /\ pver'[Proc] = ev.version
    /\ mv'[ev.version] # NoM
    /\ mv'[ev.version].tok = TokOf(ev.token)
    /\ mv'[ev.version].parent = NonNeg(ev.parent)
    /\ UNCHANGED tmap

ArtifactPut ==
    /\ Proc \in Pubs
    /\ \/ pc[Proc] = "upload" /\ By(Proc, {"Upload"}) /\ UNCHANGED tmap
       \/ pc[Proc] = "manifest" /\ Noop

HeadRead ==
    /\ RecIs(rec, ev)
    /\ CASE Proc = Vac ->
              \/ vpc = "idle" /\ By(Vac, {"VacBarrierRead"}) /\ UNCHANGED tmap
              \/ vpc = "head" /\ By(Vac, {"VacReadHead"}) /\ UNCHANGED tmap
              \/ vpc \notin {"head"} /\ Noop
         [] Proc = "reader" ->
              \/ ev.head # 0 /\ rpc = "idle" /\ By("reader", {"RReadHead"}) /\ UNCHANGED tmap
              \/ ev.head = 0 /\ Noop
         [] OTHER -> FALSE

FloorRead ==
    /\ NonNeg(ev.floor) = floor
    /\ CASE Proc = Vac -> Noop
         [] Proc = "reader" ->
              \/ rpc = "pin" /\ rv < floor /\ By("reader", {"RPreCheck"}) /\ UNCHANGED tmap
              \/ rpc = "pin" /\ ~(rv < floor) /\ Noop
              \/ rpc = "check" /\ By("reader", {"RCheckStep"}) /\ UNCHANGED tmap
         [] OTHER -> FALSE

ManifestGet ==
    /\ ev.version \in Vers
    /\ ev.found = Present(ev.version)
    /\ CASE Proc = Vac ->
              vpc \in {"floor", "pins", "mark", "sweep", "manifests"} /\ Noop
         [] Proc = "reader" ->
              /\ rpc = "gothead" /\ rv = ev.version
              /\ By("reader", {"RReadManifest"})
              /\ ev.found => rpc' = IF ev.pinned THEN "pin" ELSE "reading"
              /\ UNCHANGED tmap
         [] OTHER -> FALSE

PinRead ==
    /\ ev.found = (ev.version \in pins)
    \* vac: VacReadPins phase, or pruneManifestReadDeadlines after the last
    \* manifest delete (the model's vacuum is idle by then).
    /\ CASE Proc = Vac -> vpc \in {"pins", "idle"} /\ Noop
         [] Proc = "reader" -> rpc \in {"pin", "check"} /\ rv = ev.version /\ Noop
         [] OTHER -> FALSE

Observed ==
    CASE ev.name = "head_write" -> HeadWrite
      [] ev.name = "manifest_put" -> ManifestPut
      [] ev.name = "artifact_put" -> ArtifactPut
      [] ev.name = "head_read" -> HeadRead
      [] ev.name = "floor_write" ->
            Proc = Vac /\ By(Vac, {"VacAdvanceFloor"}) /\ floor' = ev.floor /\ UNCHANGED tmap
      [] ev.name = "floor_read" -> FloorRead
      [] ev.name = "manifest_get" -> ManifestGet
      [] ev.name = "pin_write" ->
            CASE Proc = "reader" ->
                   rv = ev.version /\ By("reader", {"RPinStep"}) /\ UNCHANGED tmap
              [] Proc \in Pubs ->
                   /\ ev.version \in Vers
                   /\ By("env", {"FactsPin"}) /\ pins' = pins \cup {ev.version}
                   /\ UNCHANGED tmap
              [] OTHER -> FALSE
      \* pin pruning deletes only pins that no longer protect (already expired)
      [] ev.name = "pin_delete" ->
            Proc = Vac /\ ev.version \notin pins /\ Noop
      \* the listed pins stop protecting; their PinExpire steps run silently
      \* just before this event (SilentPinExpire)
      [] ev.name = "pins_expired" ->
            PinsExpiring \cap pins = {} /\ Noop
      [] ev.name = "pin_read" -> PinRead
      [] ev.name = "artifact_delete" -> Proc = Vac /\ vpc = "sweep" /\ Noop
      [] ev.name = "artifact_get" ->
            Proc = "reader" /\ rpc = "reading" /\ ev.found /\ Noop
      [] ev.name = "manifest_delete" ->
            /\ Proc = Vac /\ ev.version \in Vers
            /\ By(Vac, {"VacDeleteManifest"})
            /\ mv[ev.version] # NoM /\ mv'[ev.version] = NoM
            /\ UNCHANGED tmap
      [] ev.name = "lease_expired" ->
            /\ rec.owner = Own(ev.owner) /\ rec.tok = TokOf(ev.token)
            /\ By("env", {"LeaseExpire"}) /\ UNCHANGED tmap
      [] ev.name = "crash" ->
            CASE Proc \in Pubs ->
                   \/ pc[Proc] # "idle" /\ By(Proc, {"Crash"}) /\ UNCHANGED tmap
                   \/ pc[Proc] = "idle" /\ Noop
              [] Proc = Vac ->
                   \/ vpc # "idle" /\ By(Vac, {"VacCrash"}) /\ UNCHANGED tmap
                   \/ vpc = "idle" /\ Noop
              [] OTHER -> FALSE
      [] ev.name = "round_end" ->
            CASE Proc \in Pubs -> pc[Proc] = "idle" /\ Noop
              [] Proc = Vac -> vpc = "idle" /\ Noop
              [] Proc = "reader" ->
                   \/ rpc = "reading" /\ By("reader", {"RClose"}) /\ UNCHANGED tmap
                   \/ rpc = "idle" /\ Noop
              [] OTHER -> FALSE
      [] ev.name = "fence_write" -> ev.token \notin DOMAIN tmap /\ Noop
      [] ev.name \in {"round_start", "ingest"} -> Noop
      [] OTHER -> FALSE

\* PinExpire of a version listed by the next pins_expired event.
SilentPinExpire ==
    /\ l <= Len(TraceLog)
    /\ ev.name = "pins_expired"
    /\ Step /\ act' = "PinExpire"
    /\ \E v \in PinsExpiring \cap pins : pins' = pins \ {v}
    /\ UNCHANGED tmap

SilentActs ==
    {"AcqRead", "AcqPut", "Upload", "PutManifest", "Prepare", "CasRead", "CasPut",
     "Release", "Abandon", "VacBarrierPut", "VacBarrierRelease", "VacList",
     "VacAdvanceFloor", "VacReadPins", "VacMark", "VacSweepDone",
     "VacManifestsDone", "VacDeleteArtifact", "RPinStep"}

\* An unlogged step writes nothing the exporter would have logged.
Silent ==
    /\ Step
    /\ act' \in SilentActs
    /\ UNCHANGED <<rec, nextTok, mv, floor, pins, tmap>>
    /\ act' = "Prepare" => ~Holder(who')

TraceInit ==
    /\ l = 1 /\ act = "(init)" /\ who = "" /\ tmap = <<>>
    /\ Init

TraceNext ==
    \/ l <= Len(TraceLog) /\ Observed /\ l' = l + 1
    \/ Silent /\ UNCHANGED l
    \/ SilentPinExpire /\ UNCHANGED l

TraceSpec == TraceInit /\ [][TraceNext]_traceVars

\* act and who are labels only; tmap is part of the state.
TraceView == <<vars, l, tmap>>

\* TLC register 1: some behavior consumed the whole log. Register 2: the
\* largest l any behavior reached (1-based index of the first unmatched event).
MarkAccepted ==
    /\ TLCSet(2, IF l > TLCGet(2) THEN l ELSE TLCGet(2))
    /\ (l = Len(TraceLog) + 1 => TLCSet(1, TRUE))

TraceAccepted ==
    \/ TLCGet(1) = TRUE
    \/ /\ PrintT(<<"TraceUnmatched", TLCGet(2),
                   TraceLog[TLCGet(2)].event.name,
                   IF "proc" \in DOMAIN TraceLog[TLCGet(2)].event
                   THEN TraceLog[TLCGet(2)].event.proc ELSE "">>)
       /\ FALSE

\* Section "witness": violated by the shortest behavior that consumed the log.
TraceNotFinished == l <= Len(TraceLog)

ASSUME TLCSet(1, FALSE)
ASSUME TLCSet(2, 1)

=============================================================================
