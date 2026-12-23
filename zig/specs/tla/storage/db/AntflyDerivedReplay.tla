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

--------------------------- MODULE AntflyDerivedReplay ---------------------------
(*
  Primary-store replay journal and hinted derived catch-up, in both journal
  layouts that ship today.

  Code anchors (zig/pkg/antfly-embedded/src/storage/):
  - docstore.zig writeReplayEntries / writeOriginalReplayHintEntries: one
    append transaction. Credit-ledger admission (JournalCreditCapacityExceeded)
    runs before any key is written. Then the replay-all row and its latest key
    are written, plus per hint:
      Layout = "base"   (keepsBaseReplayLayout, every backend but Lite): a
                        filtered payload row in the hint lane AND the per-hint
                        latest-sequence key.
      Layout = "shared" (DocStore.sharedReplayLane, Lite; also
                        lite/docstore.zig writeReplayEntries): an EMPTY index
                        entry in the hint lane and NO per-hint latest key.
  - replay_journal_format.zig upgrade: an older journal is upgraded in place.
    Per-hint latest keys are raised to the head and replay_hint_index_floor_key
    is set to next_sequence ("records before `next` may lack hint-lane
    entries"). LegacyLen models that pre-upgrade prefix.
  - docstore.zig latestReplaySequenceForOrdinal: base layout reads the per-hint
    latest key; shared layout returns the producer head (the per-hint key is
    a frozen leftover). This is the catch-up target (TargetOf).
  - db/derived/replay_source.zig primaryStoreOpenMatchingCursor /
    primaryStoreMatchingCursorForEachNext: base layout scans the hint lane,
    or the filtered replay-all lane when the hint lane has nothing after the
    cursor. Shared layout always scans the filtered replay-all lane
    (fallback_all from the start). Filtered scans are budgeted
    (primaryStoreFallbackScanBudget) and report scan_budget_exhausted.
  - db/derived/derived_worker.zig catchUpIndexFromReplaySource,
    catchUpIndexFromMatchingCursor, CatchUpStats.shouldTryTargetAdvance /
    targetAdvanceFromSequence; db.zig canAdvanceDerivedToTargetAfterReplayAsync
    -> replayRangeHasManagedIndexApplicableRecord (forEachReplayLaneFrom on the
    hint ordinal: hint-lane rows in base, the filtered shared lane in Lite).
    A call that applied nothing may jump `applied` to the target only if that
    check finds no record for the hint in the unvisited suffix.
  - replay_source.zig Source.noMatchingRecordThrough +
    primaryStoreHintRecordBetween -> DocStore.replayHintRecordBetween: the
    one-seek probe answers from the hint index only from the floor on; below
    it (or on a legacy-format journal) it falls back to a cursor scan that
    keeps scanning while a batch is scan_budget_exhausted. Used by
    mutation_commit / db.zig to advance enrichment progress.
  - docstore.zig serviceRetirement / retireReplaySlice / planReplayRetirement:
    retirement is clamped to minAppliedSequenceAcrossAllConsumers, deletes
    hint lanes ahead of the replay-all lane, and recredits the ledger in the
    same write batch.

  What it checks:
  - NoAppliedSkipsTargetedReplay: a consumer's applied watermark never passes
    a record that carries its hint and was not applied. This is the core
    question: stale hint metadata, a missing hint row, an empty hint lane, a
    below-floor index probe, or an exhausted scan batch must never let
    `applied` skip real work.
  - HintIndexComplete: from the index floor on, every live hinted record has
    its hint-lane row or index entry (both layouts).
  - ReplayPublicationOrdered: a hint row never outlives its replay-all row.
  - TruncationKeepsNeededReplay: retirement never deletes a row a consumer
    has not applied.
  - LedgerMatchesLiveRows: the credit ledger charges exactly the live rows.
  - CatchupEventuallyCompletes (liveness, FairSpec): every hinted record is
    eventually applied by its consumer.

  Deliberate omissions: payload bytes and hint-mask decoding (a record's
  hints are a set); window/byte budgets other than the filtered scan budget;
  partial full-text record cursors; in-memory cursors kept across calls by
  io_threaded_runtime (every call here reopens at `applied`, as
  catchUpIndexWithOptions does); the base-revision binary writing after an
  upgrade (baseWroteSince); per-entry charge sizes (one credit unit per
  record). The base-layout legacy prefix is assumed to have complete hint
  lanes (the journal-format notes say base appends always wrote every
  lane); the shared-layout legacy prefix may lack any hint entry.

  Bounds: Indexes, MaxSeq, LegacyLen, Cap (ledger capacity in records).

  Checks (cfgs): AntflyDerivedReplay (base), AntflyDerivedReplay-shared,
  heavy variants, and Bad* mutants, each pinned to one named invariant or
  property. BadSingleWindowReopenStall is not an injected bug: it is the
  cooperative shadow-repair configuration (max_windows_per_call = 1, cursor
  reopened every call) and fails liveness. See the report lead.

  Correspondence: hand-modeled from the anchors above. No live trace exists.

  Trace event vocabulary (for a future simulator export; one event per
  action, fields in parentheses):
    replay.append(seq, hints, layout)           -> Append
    replay.append_refused(seq, ledger, cap)     -> (no state change)
    derived.catch_up_open(index, from, lane, target, target_source)
                                                -> BeginCatchUp
    derived.scan_record(index, seq, matched)    -> ScanStep
    derived.catch_up_close(index, applied_entries, last_sequence,
                           target_advance)      -> EndCatchUp
    replay.probe(index, from, through, via=index|scan, answer)
                                                -> ProbeAdvance
    replay.retire(lane=hint|all, through, keys) -> RetireHintRows/RetireAllRow
*)

EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    Layout,         \* "base" or "shared"
    Indexes,        \* hinted consumers (one per TargetHint in the model)
    MaxSeq,         \* journal length bound
    LegacyLen,      \* records written before an in-place format upgrade
    Cap,            \* journal credit capacity, in records
    SingleWindowCalls, \* a catch-up call ends after one scan window
    BuggyMissingHintPublication,
    BuggyTrustFrozenHintMarker,
    BuggyProbeIgnoresFloor,
    BuggyBudgetExhaustedMeansEmpty,
    BuggyRetireUnclamped,
    BuggyRetireAllLaneFirst,
    BuggyRetireWithoutCredit

ASSUME Layout \in {"base", "shared"}
ASSUME LegacyLen \in 0..MaxSeq
ASSUME Cap \in Nat /\ Cap >= LegacyLen

Seqs == 1..MaxSeq
Min(S) == CHOOSE s \in S : \A t \in S : s <= t
MinOr(S, d) == IF S = {} THEN d ELSE Min(S)
In(lo, hi, S) == {s \in S : lo < s /\ s <= hi}

\* replay_hint_index_floor_key: written by the in-place upgrade. 0 = absent.
HintFloor == IF LegacyLen > 0 THEN LegacyLen + 1 ELSE 0
\* From which sequence hint rows are complete. Base-layout legacy lanes are
\* complete; shared-layout legacy lanes are not.
CompleteFrom == IF Layout = "shared" /\ LegacyLen > 0 THEN LegacyLen + 1 ELSE 1

VARIABLES
    journalSeq,     \* producer head (next_sequence - 1)
    recHints,       \* ghost: hints each record carries (never deleted)
    allLane,        \* live replay-all rows
    hintRows,       \* live hint-lane rows (base) / index entries (shared)
    marker,         \* per-hint latest-sequence key (0 = absent)
    hintRetired,    \* hint lanes retired through this sequence
    credit,         \* journal credit ledger, in records
    applied,        \* durable applied watermark per consumer
    appliedRecords, \* ghost: records actually applied per consumer
    phase,          \* "idle" | "scan": a catch-up call is open
    mode,           \* "hint" | "all": lane the open cursor reads
    pos,            \* cursor position (last visited sequence)
    target,         \* target observed when the call opened
    appliedInCall,  \* CatchUpStats.applied_entries > 0
    stepped         \* the call completed at least one scan window

vars == <<journalSeq, recHints, allLane, hintRows, marker, hintRetired, credit,
          applied, appliedRecords, phase, mode, pos, target, appliedInCall,
          stepped>>

workerVars == <<phase, mode, pos, target, appliedInCall, stepped>>

MatchAll(i) == {s \in allLane : i \in recHints[s]}

\* latestReplaySequenceForOrdinal.
TargetOf(i) ==
    IF Layout = "base"
    THEN IF marker[i] = 0 THEN journalSeq ELSE marker[i]
    ELSE IF BuggyTrustFrozenHintMarker /\ marker[i] # 0
         THEN marker[i]
         ELSE journalSeq

\* replayRangeHasManagedIndexApplicableRecord negated: no record for i in
\* (lo, hi] in the lane that check reads.
NoApplicable(i, lo, hi) ==
    IF Layout = "base"
    THEN In(lo, hi, hintRows[i]) = {}
    ELSE In(lo, hi, MatchAll(i)) = {}

RetireCeiling ==
    IF BuggyRetireUnclamped
    THEN journalSeq
    ELSE MinOr({applied[i] : i \in Indexes}, journalSeq)

Init ==
    /\ journalSeq = LegacyLen
    /\ \E legacy \in [1..LegacyLen -> SUBSET Indexes] :
         recHints = [s \in Seqs |-> IF s <= LegacyLen THEN legacy[s] ELSE {}]
    /\ allLane = 1..LegacyLen
    /\ hintRows \in [Indexes -> SUBSET (1..LegacyLen)]
    /\ \A i \in Indexes :
         LET full == {s \in 1..LegacyLen : i \in recHints[s]}
         IN IF Layout = "base" THEN hintRows[i] = full ELSE hintRows[i] \subseteq full
    \* The upgrade raises every per-hint latest key to the head.
    /\ marker = [i \in Indexes |-> LegacyLen]
    /\ hintRetired = 0
    /\ credit = LegacyLen
    /\ applied = [i \in Indexes |-> 0]
    /\ appliedRecords = [i \in Indexes |-> {}]
    /\ phase = [i \in Indexes |-> "idle"]
    /\ mode = [i \in Indexes |-> "all"]
    /\ pos = [i \in Indexes |-> 0]
    /\ target = [i \in Indexes |-> 0]
    /\ appliedInCall = [i \in Indexes |-> FALSE]
    /\ stepped = [i \in Indexes |-> FALSE]

-----------------------------------------------------------------------------
\* Producer.

\* writeReplayEntries. `omit` is the hint whose lane row the mutant drops (the
\* pre-fix decode-failure path); the good path omits nothing.
AppendWith(hints, omit) ==
    /\ journalSeq < MaxSeq
    /\ credit < Cap
    /\ LET s == journalSeq + 1 IN
       /\ journalSeq' = s
       /\ recHints' = [recHints EXCEPT ![s] = hints]
       /\ allLane' = allLane \cup {s}
       /\ hintRows' = [i \in Indexes |->
             IF i \in hints \ omit THEN hintRows[i] \cup {s} ELSE hintRows[i]]
       /\ marker' = IF Layout = "base"
                    THEN [i \in Indexes |-> IF i \in hints THEN s ELSE marker[i]]
                    ELSE marker
       /\ credit' = credit + 1
    /\ UNCHANGED <<hintRetired, applied, appliedRecords, workerVars>>

Append(hints) == AppendWith(hints, {})

AppendMissingHint(hints, i) ==
    /\ BuggyMissingHintPublication
    /\ i \in hints
    /\ AppendWith(hints, {i})

-----------------------------------------------------------------------------
\* Hinted catch-up (catchUpIndexFromReplaySource).

BeginCatchUp(i) ==
    /\ phase[i] = "idle"
    /\ TargetOf(i) > applied[i]
    /\ phase' = [phase EXCEPT ![i] = "scan"]
    /\ target' = [target EXCEPT ![i] = TargetOf(i)]
    /\ pos' = [pos EXCEPT ![i] = applied[i]]
    /\ mode' = [mode EXCEPT ![i] =
          IF Layout = "base" /\ {s \in hintRows[i] : s > applied[i]} # {}
          THEN "hint" ELSE "all"]
    /\ appliedInCall' = [appliedInCall EXCEPT ![i] = FALSE]
    /\ stepped' = [stepped EXCEPT ![i] = FALSE]
    /\ UNCHANGED <<journalSeq, recHints, allLane, hintRows, marker,
                  hintRetired, credit, applied, appliedRecords>>

LaneAhead(i) ==
    {s \in (IF mode[i] = "hint" THEN hintRows[i] ELSE allLane) : s > pos[i]}

\* One cursor step. A matching record is applied and its window persists
\* `applied`. In the filtered lane a non-matching record is skipped; the
\* window can end there with scan_budget_exhausted, persisting nothing.
ScanStep(i) ==
    /\ phase[i] = "scan"
    /\ LaneAhead(i) # {}
    /\ ~(SingleWindowCalls /\ stepped[i])
    /\ LET s == Min(LaneAhead(i)) IN
       /\ pos' = [pos EXCEPT ![i] = s]
       /\ IF mode[i] = "hint" \/ i \in recHints[s]
          THEN /\ applied' = [applied EXCEPT ![i] = s]
               /\ appliedRecords' = [appliedRecords EXCEPT ![i] = @ \cup {s}]
               /\ appliedInCall' = [appliedInCall EXCEPT ![i] = TRUE]
          ELSE UNCHANGED <<applied, appliedRecords, appliedInCall>>
    /\ stepped' = [stepped EXCEPT ![i] = TRUE]
    /\ UNCHANGED <<journalSeq, recHints, allLane, hintRows, marker,
                  hintRetired, credit, phase, mode, target>>

\* The call ends when the cursor is exhausted, or after one window when calls
\* are single-window. A call that applied nothing may advance to its target
\* only if the unvisited suffix holds no record for the hint.
EndCatchUp(i) ==
    /\ phase[i] = "scan"
    /\ LaneAhead(i) = {} \/ (SingleWindowCalls /\ stepped[i])
    /\ phase' = [phase EXCEPT ![i] = "idle"]
    /\ LET scanFrom == IF pos[i] < target[i] THEN pos[i] ELSE target[i]
           from == IF applied[i] > scanFrom THEN applied[i] ELSE scanFrom
       IN IF /\ ~appliedInCall[i]
             /\ target[i] > applied[i]
             /\ NoApplicable(i, from, target[i])
          THEN applied' = [applied EXCEPT ![i] = target[i]]
          ELSE UNCHANGED applied
    /\ UNCHANGED <<journalSeq, recHints, allLane, hintRows, marker,
                  hintRetired, credit, appliedRecords, mode, pos, target,
                  appliedInCall, stepped>>

-----------------------------------------------------------------------------
\* noMatchingRecordThrough: advance `applied` to the target when no record for
\* the hint lies in (applied, target].
ProbeSaysNone(i, through) ==
    LET from == applied[i] IN
    IF BuggyProbeIgnoresFloor \/ HintFloor = 0 \/ from + 1 >= HintFloor
    THEN In(from, through, hintRows[i]) = {}            \* one seek
    ELSE IF Layout = "base" /\ {s \in hintRows[i] : s > from} # {}
         THEN In(from, through, hintRows[i]) = {}       \* unbudgeted hint lane
         ELSE IF BuggyBudgetExhaustedMeansEmpty
              THEN \E cut \in (from + 1)..through : In(from, cut, MatchAll(i)) = {}
              ELSE In(from, through, MatchAll(i)) = {}

ProbeAdvance(i) ==
    /\ phase[i] = "idle"
    /\ TargetOf(i) > applied[i]
    /\ ProbeSaysNone(i, TargetOf(i))
    /\ applied' = [applied EXCEPT ![i] = TargetOf(i)]
    /\ UNCHANGED <<journalSeq, recHints, allLane, hintRows, marker,
                  hintRetired, credit, appliedRecords, workerVars>>

-----------------------------------------------------------------------------
\* Retirement (serviceRetirement / retireReplaySlice).

RetireHintRows ==
    /\ hintRetired < journalSeq
    /\ hintRetired + 1 <= RetireCeiling
    /\ hintRetired' = hintRetired + 1
    /\ hintRows' = [i \in Indexes |-> hintRows[i] \ {hintRetired + 1}]
    /\ UNCHANGED <<journalSeq, recHints, allLane, marker, credit, applied,
                  appliedRecords, workerVars>>

RetireAllRow ==
    /\ allLane # {}
    /\ LET s == Min(allLane) IN
       /\ s <= RetireCeiling
       /\ s <= hintRetired \/ BuggyRetireAllLaneFirst
       /\ allLane' = allLane \ {s}
       /\ credit' = IF BuggyRetireWithoutCredit THEN credit ELSE credit - 1
    /\ UNCHANGED <<journalSeq, recHints, hintRows, marker, hintRetired,
                  applied, appliedRecords, workerVars>>

-----------------------------------------------------------------------------

Next ==
    \/ \E hints \in SUBSET Indexes : Append(hints)
    \/ \E hints \in SUBSET Indexes : \E i \in Indexes : AppendMissingHint(hints, i)
    \/ RetireHintRows
    \/ RetireAllRow
    \/ \E i \in Indexes :
        \/ BeginCatchUp(i)
        \/ ScanStep(i)
        \/ EndCatchUp(i)
        \/ ProbeAdvance(i)

Spec == Init /\ [][Next]_vars

(*
  Fairness: the derived worker for each consumer keeps getting turns. Scan
  steps are enabled only while a call is open, so they need strong fairness.
  Appends and retirement are environment actions and need no fairness:
  appends are bounded by MaxSeq, and refused appends do not block catch-up.
*)
Fairness ==
    \A i \in Indexes :
        /\ WF_vars(BeginCatchUp(i))
        /\ SF_vars(ScanStep(i))
        /\ WF_vars(EndCatchUp(i))

FairSpec == Spec /\ Fairness

CatchupEventuallyCompletes ==
    \A i \in Indexes :
        <>[](\A s \in Seqs : (s <= journalSeq /\ i \in recHints[s]) => s \in appliedRecords[i])

-----------------------------------------------------------------------------

TypeOK ==
    /\ journalSeq \in 0..MaxSeq
    /\ recHints \in [Seqs -> SUBSET Indexes]
    /\ allLane \subseteq 1..journalSeq
    /\ hintRows \in [Indexes -> SUBSET Seqs]
    /\ marker \in [Indexes -> 0..MaxSeq]
    /\ hintRetired \in 0..MaxSeq
    /\ credit \in 0..MaxSeq
    /\ applied \in [Indexes -> 0..MaxSeq]
    /\ \A i \in Indexes : applied[i] <= journalSeq
    /\ appliedRecords \in [Indexes -> SUBSET Seqs]
    /\ phase \in [Indexes -> {"idle", "scan"}]
    /\ mode \in [Indexes -> {"hint", "all"}]
    /\ pos \in [Indexes -> 0..MaxSeq]
    /\ target \in [Indexes -> 0..MaxSeq]
    /\ appliedInCall \in [Indexes -> BOOLEAN]
    /\ stepped \in [Indexes -> BOOLEAN]

\* Core safety: applied never passes an unapplied record for the hint.
NoAppliedSkipsTargetedReplay ==
    \A i \in Indexes : \A s \in 1..applied[i] :
        i \in recHints[s] => s \in appliedRecords[i]

\* From the completeness floor on, every live hinted record has its hint
\* row (base) or index entry (shared) until hint retirement passes it.
HintIndexComplete ==
    \A i \in Indexes : \A s \in allLane :
        (s >= CompleteFrom /\ s > hintRetired /\ i \in recHints[s]) => s \in hintRows[i]

ReplayPublicationOrdered ==
    \A i \in Indexes : hintRows[i] \subseteq allLane

TruncationKeepsNeededReplay ==
    \A i \in Indexes : \A s \in Seqs :
        (s <= journalSeq /\ s > applied[i] /\ i \in recHints[s]) =>
            (s \in allLane /\ s > hintRetired)

LedgerMatchesLiveRows ==
    credit = Cardinality(allLane)

=============================================================================
