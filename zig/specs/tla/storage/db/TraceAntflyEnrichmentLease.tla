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

---------------------------- MODULE TraceAntflyEnrichmentLease ----------------------------
(*
  Trace validation of AntflyEnrichmentLease against NDJSON exported from the
  production VOPR scenario "managed-index-readiness" (one enrichment runtime,
  owner "vopr-managed-index", which is model owner "a"):

    vopr run --scenario managed-index-readiness --seed N --trace-out h.voprtrace
    vopr tla --trace h.voprtrace --domain derived --out h.ndjson

  Events (tracing/antfly_trace_writer.zig protocolEvent):
    replay.append{seq,hints}            docstore.zig writeReplayEntries
    replay.retire{up_to,through,all_through,keys,done}
                                        docstore.zig retireReplaySlice
    lease.cached{key,owner,epoch}       ownership.zig ensureLease fast path
    lease.acquire{key,owner,acquired,kind,epoch}
                                        ownership.zig ensureLease, durable path
    lease.release{key,owner,epoch,released}
                                        ownership.zig release (DB close)
    pass.begin{owner,epoch,refreshed,generation,scanned,applied,tickets,due,target}
    discovery.window{owner,from,through,groups,pending}
    scheduler.saved{owner,epoch,generation,scanned,tickets,completed}
    applied.published{owner,generation,completed,applied}
                                        enrichment_runtime.zig
                                        runForegroundCatchUpPassOwned
  Only lease events on the enrichment lease key count (other runtimes use
  their own keys).

  Mapping:
    replay.append      -> Reserve then Commit(seq, 0 \in hints) (one step:
                          bit 0 is the enrichment hint)
    lease.acquire      -> remembered; the next pass.begin is BeginRenew
                          (kind=renewed) or BeginTakeover (acquired/takeover).
                          During a pass: SideAcquire.
    lease.cached       -> remembered; the next pass.begin is BeginCached
    pass.begin         -> Begin*(a) with the logged epoch, generation,
                          scan cursor, applied, ticket and due counts
    discovery.window   -> Discover(a) from the logged cursor, pending count
    scheduler.saved    -> Save(a) with the logged cursor, ticket count and
                          completed watermark
    applied.published  -> PublishApplied(a) to the logged watermark
    lease.release      -> Expire then Crash(a): the clean close releases the
                          durable lease and drops volatile state
    replay.retire      -> Truncate to the logged target up_to (capped at the
                          committed cut: rows above it do not exist). Not
                          guarded by the model's clamp: the step takes the
                          logged watermark as is, so a retirement past
                          enrichment's applied watermark fails
                          WatermarksOrdered / PendingReplayRetained instead
                          of being silently unmatched. A slice with
                          done=false may stop short of up_to; taking up_to
                          for it is conservative (stricter).
  Silent steps: RetryDue / ProcessNew (provider outcomes are not logged),
  PublishApplied that leaves applied unchanged (production logs only an
  advancing publish), Expire right before a logged takeover, and Tick.
*)

EXTENDS AntflyEnrichmentLease, Json, IOUtils, Sequences, SequencesExt, TLC

ASSUME TLCGet("config").mode = "bfs"
ASSUME TLCGet("config").worker = 1

JsonFile == IF "JSON" \in DOMAIN IOEnv THEN IOEnv.JSON ELSE "./trace.ndjson"

PassNames == {"pass.begin", "discovery.window", "scheduler.saved", "applied.published"}
LeaseNames == {"lease.cached", "lease.acquire", "lease.release"}

Raw == TLCEval(SelectSeq(ndJsonDeserialize(JsonFile),
                         LAMBDA x: "tag" \in DOMAIN x /\ x.tag = "antfly-trace"))

\* The enrichment lease key: the key of the last lease event before the
\* first pass.begin (ensureLease runs right before every pass).
FirstPass == TLCEval(CHOOSE k \in DOMAIN Raw :
                        /\ Raw[k].event.name = "pass.begin"
                        /\ \A j \in 1..(k - 1) : Raw[j].event.name # "pass.begin")
EnrichKey == TLCEval(LET ks == {k \in 1..FirstPass : Raw[k].event.name \in LeaseNames}
                     IN Raw[CHOOSE k \in ks : \A j \in ks : j <= k].event.key)

TraceLog ==
    TLCEval(SelectSeq(Raw, LAMBDA x:
        \/ x.event.name \in {"replay.append", "replay.retire"}
        \/ x.event.name \in PassNames
        \/ x.event.name \in LeaseNames /\ x.event.key = EnrichKey))

SetOf(s) == {s[k] : k \in DOMAIN s}
MaxOf(S) == IF S = {} THEN 0 ELSE CHOOSE x \in S : \A y \in S : y <= x

TraceMaxSeq == TLCEval(MaxOf({TraceLog[k].event.seq : k \in
                    {j \in DOMAIN TraceLog : TraceLog[j].event.name = "replay.append"}}))
TraceMaxEpoch == TLCEval(1 + MaxOf({TraceLog[k].event.epoch : k \in
                    {j \in DOMAIN TraceLog : TraceLog[j].event.name \in LeaseNames}}))
TraceReleases == TLCEval(Cardinality({k \in DOMAIN TraceLog :
                    TraceLog[k].event.name = "lease.release"}))
GenBase == TLCEval(Raw[FirstPass].event.generation)

O == "a"

\* Production counts document groups; the model has one document per replay
\* sequence (a deliberate omission), and one batch can write several
\* documents at one sequence. A logged count n matches a set S of sequences
\* when both are empty or n >= |S| > 0.
Covers(n, S) == (n = 0) = (S = {}) /\ n >= Cardinality(S)

VARIABLES
    l,        \* index of the next unconsumed log event
    act,      \* model action of the last step (labels the witness; not in VIEW)
    acq,      \* acquisition the next pass.begin uses: none|cached|renew|take
    acqEpoch  \* epoch of that acquisition

traceVars == <<vars, l, act, acq, acqEpoch>>

ev == TraceLog[l].event

KeepAcq == UNCHANGED <<acq, acqEpoch>>
Hold(label) == UNCHANGED <<vars, acq, acqEpoch>> /\ act' = label

ObsAppend ==
    LET s == ev.seq IN
    /\ s = nextSeq
    /\ s <= MaxSeq
    /\ s > Cut
    /\ nextSeq' = s + 1
    /\ status' = [status EXCEPT ![s] = "committed"]
    /\ needs' = IF 0 \in SetOf(ev.hints) THEN needs \cup {s} ELSE needs
    /\ UNCHANGED <<leaseVars, truncated, outVars, schedVars, ckptVars,
                  ownerVars, budgetVars, ghostVars>>
    /\ KeepAcq
    /\ act' = "Reserve+Commit"

ObsAcquire ==
    /\ ev.acquired
    /\ IF pc[O] = "idle"
       THEN IF acq = "none"
            THEN /\ IF ev.kind = "renewed"
                    THEN /\ lease.live /\ lease.holder = O
                         /\ lease.epoch = ev.epoch
                         /\ acq' = "renew"
                    ELSE /\ ~lease.live
                         /\ ev.epoch = lease.epoch + 1
                         /\ acq' = "take"
                 /\ acqEpoch' = ev.epoch
                 /\ UNCHANGED vars
                 /\ act' = "(acquire)"
            ELSE \* a second ensureLease before the pass starts
                 /\ ev.kind = "renewed" /\ ev.epoch = acqEpoch
                 /\ Hold("(acquire again)")
       ELSE /\ SideAcquire(O)
            /\ held'[O] = ev.epoch
            /\ KeepAcq
            /\ act' = "SideAcquire"

ObsCached ==
    IF pc[O] = "idle" /\ acq = "none"
    THEN /\ held[O] = ev.epoch
         /\ acq' = "cached"
         /\ acqEpoch' = ev.epoch
         /\ UNCHANGED vars
         /\ act' = "(cached)"
    ELSE /\ ev.epoch = IF pc[O] = "idle" THEN acqEpoch ELSE held[O]
         /\ Hold("(cached again)")

ObsPassBegin ==
    /\ acq # "none"
    /\ CASE acq = "cached" -> BeginCached(O) /\ act' = "BeginCached"
         [] acq = "renew"  -> BeginRenew(O) /\ act' = "BeginRenew"
         [] acq = "take"   -> BeginTakeover(O) /\ act' = "BeginTakeover"
    /\ pEpoch'[O] = ev.epoch
    /\ ev.epoch = acqEpoch
    /\ ev.generation = GenBase + gen
    /\ lScan'[O] = ev.scanned
    /\ applied = ev.applied
    /\ Covers(ev.tickets, lTickets'[O])
    /\ Covers(ev.due, work'[O])
    /\ acq' = "none"
    /\ acqEpoch' = 0

ObsDiscovery ==
    /\ Discover(O)
    /\ lScan[O] = ev.from
    /\ Covers(ev.pending, work'[O])
    /\ KeepAcq
    /\ act' = "Discover"

ObsSaved ==
    /\ Save(O)
    /\ pEpoch[O] = ev.epoch
    /\ ev.generation = GenBase + gen
    /\ dScanned' = ev.scanned
    /\ Covers(ev.tickets, dTickets')
    /\ AppliedThrough(lScan[O], lTickets[O]) = ev.completed
    /\ KeepAcq
    /\ act' = "Save"

ObsPublished ==
    /\ PublishApplied(O)
    /\ applied' = ev.applied
    /\ applied' # applied
    /\ ev.generation = GenBase + gen
    /\ KeepAcq
    /\ act' = "PublishApplied"

\* retireReplaySlice deleted the journal rows through its target. Taken as
\* logged; the invariants judge it.
ObsRetire ==
    LET t == IF ev.up_to < Cut THEN ev.up_to ELSE Cut
    IN /\ truncated' = IF t > truncated THEN t ELSE truncated
       /\ UNCHANGED <<leaseVars, nextSeq, status, needs, outVars, schedVars,
                     ckptVars, ownerVars, budgetVars, ghostVars>>
       /\ KeepAcq
       /\ act' = "Truncate"

\* DB close: releaseFenced clears the durable lease (Expire) and the runtime
\* is dropped (Crash).
ObsRelease ==
    /\ ev.released
    /\ lease.live /\ lease.holder = O /\ lease.epoch = ev.epoch
    /\ crashes < MaxCrashes
    /\ pc[O] # "idle" \/ held[O] # 0
    /\ lease' = [lease EXCEPT !.live = FALSE]
    /\ ResetOwner(O)
    /\ held' = [held EXCEPT ![O] = 0]
    /\ denials' = [denials EXCEPT ![O] = 0]
    /\ tries' = [tries EXCEPT ![O] = [s \in Seqs |-> 0]]
    /\ crashes' = crashes + 1
    /\ UNCHANGED <<journalVars, outVars, schedVars, ckptVars, failures,
                  rewinds, ghostVars>>
    /\ acq' = "none" /\ acqEpoch' = 0
    /\ act' = "Expire+Crash"

Observed ==
    CASE ev.name = "replay.append" -> ObsAppend
      [] ev.name = "replay.retire" -> ObsRetire
      [] ev.name = "lease.acquire" -> ObsAcquire
      [] ev.name = "lease.cached" -> ObsCached
      [] ev.name = "lease.release" -> ObsRelease
      [] ev.name = "pass.begin" -> ObsPassBegin
      [] ev.name = "discovery.window" -> ObsDiscovery
      [] ev.name = "scheduler.saved" -> ObsSaved
      [] ev.name = "applied.published" -> ObsPublished
      [] OTHER -> FALSE

Silent ==
    \/ \E s \in Seqs : RetryDue(O, s) /\ act' = "RetryDue"
    \/ \E s \in Seqs : ProcessNew(O, s) /\ act' = "ProcessNew"
    \/ PublishApplied(O) /\ UNCHANGED applied /\ act' = "PublishApplied"
    \/ \E s \in Seqs : Tick(s) /\ act' = "Tick"
    \/ /\ l <= Len(TraceLog)
       /\ ev.name = "lease.acquire" /\ ev.kind = "takeover"
       /\ Expire /\ act' = "Expire"

TraceInit ==
    /\ l = 1
    /\ act = "(init)"
    /\ acq = "none"
    /\ acqEpoch = 0
    /\ Init

TraceNext ==
    \/ l <= Len(TraceLog) /\ Observed /\ l' = l + 1
    \/ Silent /\ KeepAcq /\ UNCHANGED l

TraceSpec == TraceInit /\ [][TraceNext]_traceVars

TraceView == <<vars, l, acq, acqEpoch>>

MarkAccepted ==
    /\ TLCSet(2, IF l > TLCGet(2) THEN l ELSE TLCGet(2))
    /\ (l = Len(TraceLog) + 1 => TLCSet(1, TRUE))

TraceAccepted ==
    \/ TLCGet(1) = TRUE
    \/ /\ PrintT(<<"TraceUnmatched", TLCGet(2),
                   TraceLog[TLCGet(2)].event.name,
                   IF "owner" \in DOMAIN TraceLog[TLCGet(2)].event
                   THEN TraceLog[TLCGet(2)].event.owner ELSE "">>)
       /\ FALSE

TraceNotFinished == l <= Len(TraceLog)

ASSUME TLCSet(1, FALSE)
ASSUME TLCSet(2, 1)

=============================================================================
