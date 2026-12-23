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

----------------------------- MODULE TraceAntflyDerivedReplay -----------------------------
(*
  Trace validation of AntflyDerivedReplay against NDJSON exported from the
  production VOPR scenario "managed-index-readiness":

    vopr run --scenario managed-index-readiness --seed N --trace-out h.voprtrace
    vopr tla --trace h.voprtrace --domain derived --out h.ndjson
    (zig/pkg/antfly/src/vopr/derived_trace_export.zig)

  The events come from production code through
  tracing/antfly_trace_writer.zig protocolEvent:
    replay.append{seq,hints,shared}     docstore.zig writeReplayEntries
    replay.retire{up_to,through,all_through,keys,done}
                                        docstore.zig retireReplaySlice
    replay.probe{hint,from,through,via,none}
                                        replay_source.zig noMatchingRecordThrough
    derived.open{index,kind,role,site,from,target}
    derived.close{index,role,via,to,last,target}
                                        db.zig: the foreground replay,
                                        replayPendingDerivedBatchesContext and
                                        catchUpShadowReplacement call sites
    derived.record{index,seq}           derived_worker.zig replayChunkConsumeRecord
    derived.applied{index,seq,site}     core.zig saveAppliedSequence,
                                        mutation_commit.zig saveAppliedSequencesBatchContext
  Other names in the export (repair.*, lease.*, pass.*, ...) belong to the
  other Trace modules and are skipped here.

  A consumer is index/role ("live" or "shadow"). Its hint is the bit of its
  index kind. Consumers are the model's Indexes; LegacyLen = 0 (the scenario
  starts from an empty store); Cap is above the journal (credit refusal is
  never logged).

  Mapping. Every logged event is one step that must match the named model
  action with the logged fields:
    replay.append   -> Append(hints) at journalSeq + 1 = seq
    derived.open    -> BeginCatchUp(c) from applied[c] = from, or a no-op
                       call when target <= from
    derived.record  -> ScanStep(c) that applies record seq (the next hinted
                       row the cursor can reach)
    derived.close   -> EndCatchUp(c) leaving applied[c] = to; via=target
                       must pass the model's NoApplicable check
    replay.retire   -> RetireHintRows* RetireAllRow* through the logged cut
                       (one step; each component obeys the model guards)
    replay.probe    -> no state change; the answer must be true of the
                       journal (recBits ghost)
  Silent steps between events: ScanSteps that apply nothing (a filtered-lane
  record without the hint), which change no observed variable, and
  BeginCatchUp / EndCatchUp for the threaded derived runtime, whose calls
  log only the records they consume (see SilentCall).
  The trace-only steps Join and ExternalApplied (below) are the documented
  gaps of the model, counted separately in the witness labels.
*)

EXTENDS AntflyDerivedReplay, Json, IOUtils, Sequences, SequencesExt, TLC

ASSUME TLCGet("config").mode = "bfs"
ASSUME TLCGet("config").worker = 1

JsonFile == IF "JSON" \in DOMAIN IOEnv THEN IOEnv.JSON ELSE "./trace.ndjson"

DerivedNames == {"replay.append", "replay.retire", "replay.probe",
                 "derived.open", "derived.close", "derived.record",
                 "derived.applied"}

TraceLog ==
    TLCEval(SelectSeq(ndJsonDeserialize(JsonFile),
                      LAMBDA x: "tag" \in DOMAIN x /\ x.tag = "antfly-trace"
                                /\ x.event.name \in DerivedNames))

KindBit == [k \in {"full_text", "dense_vector", "sparse_vector", "graph", "algebraic"} |->
              CASE k = "full_text" -> 1 [] k = "dense_vector" -> 2
                [] k = "sparse_vector" -> 3 [] k = "graph" -> 4 [] OTHER -> 5]

ConsumerOf(e) == e.index \o "/" \o e.role

Opens == TLCEval(SelectSeq(TraceLog, LAMBDA x: x.event.name = "derived.open"))

TraceConsumers == TLCEval({ConsumerOf(Opens[k].event) : k \in DOMAIN Opens})

ConsumerBit ==
    TLCEval([c \in TraceConsumers |->
               LET k == CHOOSE k \in DOMAIN Opens : ConsumerOf(Opens[k].event) = c
               IN KindBit[Opens[k].event.kind]])

IndexOf(c) == CHOOSE n \in {Opens[k].event.index : k \in DOMAIN Opens} :
                 \E r \in {"live", "shadow"} : n \o "/" \o r = c

Appends == TLCEval(SelectSeq(TraceLog, LAMBDA x: x.event.name = "replay.append"))

TraceMaxSeq ==
    TLCEval(FoldSeq(LAMBDA x, m: IF x.event.seq > m THEN x.event.seq ELSE m, 0, Appends))

TraceLayout ==
    TLCEval(IF Len(Appends) > 0 /\ Appends[1].event.shared THEN "shared" ELSE "base")

SetOf(s) == {s[k] : k \in DOMAIN s}

VARIABLES
    l,        \* index of the next unconsumed log event
    act,      \* model action of the last step (labels the witness; not in VIEW)
    recBits,  \* ghost: every hint bit each appended record carries
    joined,   \* consumer's applied watermark has been observed
    noopCall  \* consumer has an open call that the model treats as no-op

traceVars == <<vars, l, act, recBits, joined, noopCall>>

ev == TraceLog[l].event

Keep == UNCHANGED <<recBits, joined, noopCall>>
Noop(label) == UNCHANGED <<vars, recBits, joined, noopCall>> /\ act' = label

\* An ScanStep that applies nothing: cursor movement over a filtered-lane
\* record without the hint. Changes no observed variable.
SilentScan ==
    \E c \in Indexes :
        /\ ScanStep(c)
        /\ UNCHANGED <<applied, appliedRecords>>
        /\ act' = "ScanStep"
        /\ Keep

\* Trace-only: the first observation of a consumer's watermark. The index
\* was created (or its shadow built) by admission/repair, which covered
\* every record up to x; AntflyIndexLifecycle owns that step.
Join(c, x) ==
    /\ ~joined[c]
    /\ phase[c] = "idle"
    /\ x <= journalSeq
    /\ applied' = [applied EXCEPT ![c] = x]
    /\ appliedRecords' = [appliedRecords EXCEPT ![c] =
          @ \cup {s \in 1..x : c \in recHints[s]}]
    /\ joined' = [joined EXCEPT ![c] = TRUE]
    /\ UNCHANGED <<journalSeq, recHints, allLane, hintRows, marker,
                  hintRetired, credit, workerVars, recBits, noopCall>>
    /\ act' = "Join"

\* Trace-only: a watermark write outside the three instrumented catch-up
\* call sites (admission, repair commit, inline apply). Taken as given.
ExternalApplied(c, x) ==
    /\ joined[c]
    /\ phase[c] = "idle"
    /\ x <= journalSeq
    /\ x # applied[c]
    /\ applied' = [applied EXCEPT ![c] = x]
    /\ appliedRecords' = [appliedRecords EXCEPT ![c] =
          @ \cup {s \in 1..x : c \in recHints[s]}]
    /\ UNCHANGED <<journalSeq, recHints, allLane, hintRows, marker,
                  hintRetired, credit, workerVars, recBits, joined, noopCall>>
    /\ act' = "ExternalApplied"

HintsOf(bits) == {c \in Indexes : ConsumerBit[c] \in bits}

ObsAppend ==
    /\ ev.seq = journalSeq + 1
    /\ Append(HintsOf(SetOf(ev.hints)))
    /\ recBits' = [recBits EXCEPT ![ev.seq] = SetOf(ev.hints)]
    /\ UNCHANGED <<joined, noopCall>>
    /\ act' = "Append"

ObsOpen ==
    LET c == ConsumerOf(ev) IN
    /\ joined[c]
    /\ phase[c] = "idle"
    /\ ~noopCall[c]
    /\ applied[c] = ev.from
    /\ IF ev.target > ev.from
       THEN /\ BeginCatchUp(c)
            /\ ev.role = "live" => target'[c] = ev.target
            /\ act' = "BeginCatchUp"
            /\ Keep
       ELSE /\ noopCall' = [noopCall EXCEPT ![c] = TRUE]
            /\ UNCHANGED <<vars, recBits, joined>>
            /\ act' = "(empty call)"

ObsRecord ==
    \E c \in Indexes :
        /\ IndexOf(c) = ev.index
        /\ phase[c] = "scan"
        /\ ScanStep(c)
        /\ pos'[c] = ev.seq
        /\ applied'[c] = ev.seq
        /\ act' = "ScanStep"
        /\ Keep

ObsClose ==
    LET c == ConsumerOf(ev) IN
    \/ /\ noopCall[c]
       /\ ev.to = applied[c]
       /\ noopCall' = [noopCall EXCEPT ![c] = FALSE]
       /\ UNCHANGED <<vars, recBits, joined>>
       /\ act' = "(empty call)"
    \/ /\ ~noopCall[c]
       /\ EndCatchUp(c)
       /\ applied'[c] = ev.to
       /\ act' = "EndCatchUp"
       /\ Keep

\* Watermark writes name the live index. Inside an open call the close event
\* that follows carries the value; with no consumer for the index (it never
\* opened a catch-up call) the write is outside this model.
\* derived.record is logged when a record is collected into a window, before
\* the window is applied, and is credited to applied[c] here. An in-call
\* checkpoint (persist after a window, or the save before derived.close) can
\* therefore cover at most what the call has collected or scanned past
\* (pos[c]), or, if it collected nothing, the call's target (via=target).
InCallCheckpoint(c, x) ==
    \/ x <= pos[c]
    \/ ~appliedInCall[c] /\ x = target[c]

ObsApplied ==
    LET c == ev.index \o "/live" IN
    IF c \notin Indexes THEN Noop("(applied, no consumer)")
    ELSE \/ joined[c] /\ applied[c] = ev.seq /\ Noop("(applied)")
         \/ /\ phase[c] = "scan"
            /\ InCallCheckpoint(c, ev.seq)
            /\ Noop("(applied in call)")
         \/ Join(c, ev.seq)
         \/ ExternalApplied(c, ev.seq)

\* RetireCeiling over consumers that exist: production clamps to the
\* applied watermarks of existing consumers only.
JoinedCeiling ==
    LET js == {applied[i] : i \in {j \in Indexes : joined[j]}}
    IN IF js = {} THEN journalSeq ELSE Min(js)

\* retireReplaySlice: hint lanes first, then the replay-all lane, each
\* through the logged sequence, clamped like RetireHintRows / RetireAllRow.
ObsRetire ==
    LET h == ev.through
        a == ev.all_through
        gone == {s \in allLane : s <= a}
    IN /\ ev.done
       /\ h <= journalSeq
       /\ a <= h
       /\ h <= JoinedCeiling
       /\ hintRetired' = IF h > hintRetired THEN h ELSE hintRetired
       /\ hintRows' = [i \in Indexes |-> {s \in hintRows[i] : s > h}]
       /\ allLane' = allLane \ gone
       /\ credit' = credit - Cardinality(gone)
       /\ UNCHANGED <<journalSeq, recHints, marker, applied, appliedRecords,
                     workerVars, recBits, joined, noopCall>>
       /\ act' = "Retire"

\* noMatchingRecordThrough: the answer must be true of the journal.
ObsProbe ==
    LET hits == {s \in (ev.from + 1)..ev.through :
                    s \in DOMAIN recBits /\ ev.hint \in recBits[s]}
    IN /\ (ev.none <=> hits = {})
       /\ Noop("(probe)")

Observed ==
    CASE ev.name = "replay.append" -> ObsAppend
      [] ev.name = "derived.open" -> ObsOpen
      [] ev.name = "derived.record" -> ObsRecord
      [] ev.name = "derived.close" -> ObsClose
      [] ev.name = "derived.applied" -> ObsApplied
      [] ev.name = "replay.retire" -> ObsRetire
      [] ev.name = "replay.probe" -> ObsProbe
      [] OTHER -> FALSE

\* The threaded derived runtime (io_threaded_runtime.zig, a persistent
\* replay cursor) calls catchUpIndexFromMatchingCursor outside the three
\* instrumented call sites: its call boundaries are not logged, only the
\* records it consumes. Those calls open and close silently, through the
\* model's own BeginCatchUp / EndCatchUp guards.
SilentCall ==
    \E c \in Indexes :
        /\ joined[c]
        /\ ~noopCall[c]
        /\ \/ BeginCatchUp(c) /\ act' = "BeginCatchUp"
           \/ EndCatchUp(c) /\ act' = "EndCatchUp"
        /\ Keep

\* A consumer's first event joins it at the logged watermark (not consuming).
JoinBeforeOpen ==
    /\ l <= Len(TraceLog)
    /\ ev.name = "derived.open"
    /\ ConsumerOf(ev) \in Indexes
    /\ ~joined[ConsumerOf(ev)]
    /\ Join(ConsumerOf(ev), ev.from)

TraceInit ==
    /\ l = 1
    /\ act = "(init)"
    /\ recBits = [s \in 1..MaxSeq |-> {}]
    /\ joined = [c \in Indexes |-> FALSE]
    /\ noopCall = [c \in Indexes |-> FALSE]
    /\ Init

TraceNext ==
    \/ l <= Len(TraceLog) /\ Observed /\ l' = l + 1
    \/ JoinBeforeOpen /\ UNCHANGED l
    \/ SilentScan /\ UNCHANGED l
    \/ SilentCall /\ UNCHANGED l

TraceSpec == TraceInit /\ [][TraceNext]_traceVars

TraceView == <<vars, l, recBits, joined, noopCall>>

MarkAccepted ==
    /\ TLCSet(2, IF l > TLCGet(2) THEN l ELSE TLCGet(2))
    /\ (l = Len(TraceLog) + 1 => TLCSet(1, TRUE))

TraceAccepted ==
    \/ TLCGet(1) = TRUE
    \/ /\ PrintT(<<"TraceUnmatched", TLCGet(2),
                   TraceLog[TLCGet(2)].event.name,
                   IF "index" \in DOMAIN TraceLog[TLCGet(2)].event
                   THEN TraceLog[TLCGet(2)].event.index ELSE "">>)
       /\ FALSE

TraceNotFinished == l <= Len(TraceLog)

\* The model's invariants, for consumers whose watermark has been observed
\* (an index that does not exist yet has no watermark to protect).
TraceNoAppliedSkipsTargetedReplay ==
    \A i \in Indexes : joined[i] =>
        \A s \in 1..applied[i] : i \in recHints[s] => s \in appliedRecords[i]

TraceTruncationKeepsNeededReplay ==
    \A i \in Indexes : joined[i] =>
        \A s \in Seqs :
            (s <= journalSeq /\ s > applied[i] /\ i \in recHints[s]) =>
                (s \in allLane /\ s > hintRetired)


ASSUME TLCSet(1, FALSE)
ASSUME TLCSet(2, 1)

=============================================================================
