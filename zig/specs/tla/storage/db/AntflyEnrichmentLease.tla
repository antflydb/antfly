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

-------------------------- MODULE AntflyEnrichmentLease --------------------------
(*
  Generated-enrichment worker: durable fenced lease, per-document retry
  tickets, contiguous applied watermark, replay generation (rewind) fence, and
  replay-journal retention. Two runtime processes ("a", "b") share one store.

  CODE ANCHORS (zig/pkg/antfly-embedded/src/storage/...)
  - db/lease.zig: Lease.acquireMatching / tryAcquireFenced (same live owner
    renews the epoch; an expired or released lease is retaken with epoch+1),
    renewFenced, releaseFenced (epoch kept after release).
  - db/ownership.zig: State.ensureLease (in-memory fast path while
    !needsLeaseRefresh), noteAcquireFailure, noteFencedRenewal.
  - db/enrichment/enrichment_runtime.zig:
    runForegroundCatchUpPassGuarded / runForegroundCatchUpPassOwned (one
    pass: validateReplayPassGeneration, ensureLease or sleep
    lease_denied_retry_sleep_ns on denial, ScopedReplay.load, stale-ticket
    prune, due wave via dueWithReferences, discovery via
    collectEnrichmentDocumentGroupsWindow including the empty-window jump to
    target_sequence, scheduler.save, appliedThrough(completedSequence()),
    publishAppliedProgressWithRetry);
    beginReplayPass (EnrichmentRetryInProgress pacing); workerStep;
    appendGeneratedBatchWithRetry + validateEnrichmentWriteFenceTxn /
    requiredRuntimeStoreWriteFence / currentGeneratedWriteFence (in-txn
    owner+epoch+expiry+replay_generation fence); RuntimeLeaseHeartbeatGuard;
    heartbeatEnrichmentLease; maintainIndexDocumentCheckpoints (calls
    ensureLease outside the pass); recordIsolatedRequestErrorGuarded (durable
    repair debt before terminal coverage); rewindAppliedSequenceWithRetry.
  - db/enrichment/enrichment_state.zig: publishAppliedProgressObserved
    (generation CAS, never regresses, NOT lease-fenced), rewindAppliedProgress
    (generation+1, tickets cleared, scanned_sequence = applied).
  - db/enrichment/scoped_retries.zig: State.parkLocated, retire,
    completedSequence, oldestUnresolvedSequence, appliedThrough, selectDue.
  - db/docstore.zig writeReplayEntries: an append below the committed replay
    cut is rejected (reserved-but-uncommitted holes can never fill later).
  - db/db.zig truncateReplaySequenceAsync: truncation clamped to the
    persisted enrichment applied sequence.
  - zig/pkg/antfly/src/raft/enrichment_runtime.zig only starts/stops the
    worker on leadership + readable lease; it is the outer gate, not the
    fence, and is abstracted to "either process may run a pass".

  WHAT IT CHECKS
  - NoStaleArtifactPublication: generated artifacts / repair debt are only
    committed under the durable live tenure that the writer holds.
  - AppliedCoversOnlyFinishedWork: every committed enrichment source at or
    below the durable applied watermark is published or has durable repair
    debt, across crash/restart, takeover, late (hidden) replay commits and
    rewinds.
  - DurableScanCovered: the durable scan cursor never passes a document that
    is neither published, in debt, nor ticketed (tickets survive restart).
  - PendingReplayRetained (folded from AntflyReplayEnrichmentBridge): replay
    needed by unfinished enrichment is never truncated.
  - ExhaustedRetryHasDurableRepairDebt (folded from the bridge).
  - DeniedAcquireHasWaitBoundary (folded from AntflyLeaseRetryBackoff) and
    TicketRetriedOnlyWhenDue: no immediate-retry hot loop on lease denial or
    on a failed ticket.
  - EnrichmentEventuallyDrains (liveness): under weak fairness for each
    process and for ticket deadlines, with bounded failures, crashes, lease
    expiries and rewinds, applied reaches the replay cut with no tickets.

  OBSERVATIONS (checked ad hoc, not in the .cfgs; see the report):
  - AppliedOnlyUnderLiveTenure is violated by the code as modeled: the
    applied checkpoint publish is generation-CAS'd and monotone but not
    lease-fenced, so a stale owner can still advance it. The semantic
    invariants above still hold.
  - ArtifactWritesUnderAdmittedTenure is violated: per-write fences read the
    current in-memory epoch, which maintainIndexDocumentCheckpoints can
    re-acquire during a foreground pass.

  DELIBERATE OMISSIONS
  - One document per replay sequence; no source replacement
    (retireSuperseded, source guards), config-hash replans, sleeper pages,
    discovery slot limits, lane pipelines or boundary-recovery reservations.
  - Time is abstract: Expire (lease TTL passes without renewal) and Tick
    (ticket deadline elapses) are environment steps. The heartbeat guard is
    a liveness aid only and is not modeled; the in-txn fence is.
  - Two processes never share an owner_id (shared ids would share a tenure).
  - Provider outcomes are nondeterministic: published | parked | terminal.

  BOUNDS: MaxSeq=2, MaxFailures=1, MaxCrashes=1, MaxRewinds=1; MaxEpoch=2
  for fast safety, 3 for heavy. Liveness (fast) uses MaxEpoch=2, no rewind.
  CHECK IDS: AntflyEnrichmentLease (safety, fast),
  AntflyEnrichmentLease-liveness (fast), AntflyEnrichmentLease-heavy-liveness
  (heavy, full bounds), AntflyEnrichmentLeaseBad* mutants, each pinned to one
  named invariant or property.
  CORRESPONDENCE TIER: hand-modeled from code (no trace replay yet).

  TRACE EVENT VOCABULARY (simulator export -> action):
    lease.acquired{owner,epoch,kind=renewed|takeover} -> BeginRenew/BeginTakeover
    lease.acquired{owner,epoch,kind=side}             -> SideAcquire
    lease.denied{owner,holder_epoch}                  -> BeginDenied
    lease.denial_sleep_done{owner}                    -> SleepDone
    lease.expired{epoch}                              -> Expire
    pass.begin{owner,epoch,generation,scanned,applied,tickets,due} -> Begin*
    ticket.attempt{owner,seq,outcome}                 -> RetryDue
    ticket.deadline_elapsed{seq}                      -> Tick
    discovery.window{owner,from,through,seqs}         -> Discover
    request.outcome{owner,seq,outcome}                -> ProcessNew
    scheduler.saved{owner,epoch,generation,scanned,tickets} -> Save
    applied.published{owner,generation,completed,applied} -> PublishApplied
    pass.fence_lost{owner,epoch,generation}           -> Abort
    replay.reserved{seq} / replay.committed{seq,needs}-> Reserve / Commit
    replay.truncated{through}                         -> Truncate
    runtime.rewound{sequence,generation}              -> Rewind
    process.crash{owner}                              -> Crash
*)

EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    MaxSeq,
    MaxEpoch,
    MaxFailures,
    MaxCrashes,
    MaxRewinds,
    BuggyUnfencedArtifactWrite,
    BuggyAppliedIgnoresTickets,
    BuggyLateReplayCommit,
    BuggyIgnoreGeneration,
    BuggyEarlyScanCursor,
    BuggyDropRepairDebt,
    BuggyTruncateIgnoresEnrichment,
    BuggyNoDenialSleep,
    BuggyIgnoreTicketDeadline,
    BuggyDueOnlyWithNewWork

Owners == {"a", "b"}
NoOwner == "none"
Seqs == 1..MaxSeq
Phases == {"idle", "denied", "due", "scan", "saved"}

Max(S) == CHOOSE x \in S : \A y \in S : y <= x
Min(S) == CHOOSE x \in S : \A y \in S : x <= y
Max2(x, y) == IF x >= y THEN x ELSE y

VARIABLES
    \* durable lease record: lease.zig LeaseRecord (live abstracts expires_at_ms > now)
    lease,
    \* replay journal
    nextSeq, status, needs, truncated,
    \* durable generated outputs
    published, debt, exhausted,
    \* durable scoped-retry scheduler + ticket deadline clock
    dScanned, dTickets, ticketDue,
    \* durable projection checkpoint
    applied, gen,
    \* per-process volatile state
    pc, held, pEpoch, pGen, lScan, lTickets, work, denials, tries,
    \* environment budgets
    failures, crashes, rewinds,
    \* history variables
    staleWrite, staleApplied, tenureDrift

leaseVars == <<lease>>
journalVars == <<nextSeq, status, needs, truncated>>
outVars == <<published, debt, exhausted>>
schedVars == <<dScanned, dTickets, ticketDue>>
ckptVars == <<applied, gen>>
ownerVars == <<pc, held, pEpoch, pGen, lScan, lTickets, work, denials, tries>>
budgetVars == <<failures, crashes, rewinds>>
ghostVars == <<staleWrite, staleApplied, tenureDrift>>
vars == <<leaseVars, journalVars, outVars, schedVars, ckptVars, ownerVars,
          budgetVars, ghostVars>>

Committed == {s \in Seqs : status[s] = "committed"}
Cut == IF Committed = {} THEN 0 ELSE Max(Committed)
Required == Committed \cap needs
AllTickets == dTickets \cup UNION {lTickets[o] : o \in Owners}

\* The writer still holds the durable live tenure it believes it holds.
DurableTenure(o) ==
    /\ held[o] # 0
    /\ lease.holder = o
    /\ lease.epoch = held[o]
    /\ lease.live

\* validateEnrichmentWriteFenceTxn: replay_generation + owner + epoch + expiry.
WriteFence(o) == gen = pGen[o] /\ DurableTenure(o)

\* Artifact/debt publication (appendGeneratedBatchWithRetry, failure_fn).
\* The mutant trusts the cached in-memory ownership instead of the record.
ArtifactFence(o) ==
    IF BuggyUnfencedArtifactWrite
    THEN gen = pGen[o] /\ held[o] # 0
    ELSE WriteFence(o)

\* scoped_retries.State.appliedThrough(completedSequence()).
AppliedThrough(scan, tix) ==
    IF BuggyAppliedIgnoresTickets \/ tix = {} THEN scan
    ELSE IF scan < Min(tix) - 1 THEN scan ELSE Min(tix) - 1

LoadScan == Max2(dScanned, applied)
LoadTickets == {t \in dTickets : t > applied}

\* workerStep / beginReplayPass: run a pass for new replay, a due ticket, or
\* an applied cut that a crashed pass saved but never published.
HasWork ==
    \/ Cut > LoadScan
    \/ dTickets \cap ticketDue # {}
    \/ applied < AppliedThrough(LoadScan, LoadTickets)

DueSelection ==
    LET eligible == IF BuggyIgnoreTicketDeadline THEN LoadTickets
                    ELSE LoadTickets \cap ticketDue
    IN IF BuggyDueOnlyWithNewWork /\ Cut <= LoadScan THEN {} ELSE eligible

ResetOwner(o) ==
    /\ pc' = [pc EXCEPT ![o] = "idle"]
    /\ lScan' = [lScan EXCEPT ![o] = 0]
    /\ lTickets' = [lTickets EXCEPT ![o] = {}]
    /\ work' = [work EXCEPT ![o] = {}]
    /\ pEpoch' = [pEpoch EXCEPT ![o] = 0]
    /\ pGen' = [pGen EXCEPT ![o] = 0]

Init ==
    /\ lease = [holder |-> NoOwner, epoch |-> 0, live |-> FALSE]
    /\ nextSeq = 1
    /\ status = [s \in Seqs |-> "free"]
    /\ needs = {}
    /\ truncated = 0
    /\ published = {}
    /\ debt = {}
    /\ exhausted = {}
    /\ dScanned = 0
    /\ dTickets = {}
    /\ ticketDue = {}
    /\ applied = 0
    /\ gen = 0
    /\ pc = [o \in Owners |-> "idle"]
    /\ held = [o \in Owners |-> 0]
    /\ pEpoch = [o \in Owners |-> 0]
    /\ pGen = [o \in Owners |-> 0]
    /\ lScan = [o \in Owners |-> 0]
    /\ lTickets = [o \in Owners |-> {}]
    /\ work = [o \in Owners |-> {}]
    /\ denials = [o \in Owners |-> 0]
    /\ tries = [o \in Owners |-> [s \in Seqs |-> 0]]
    /\ failures = 0
    /\ crashes = 0
    /\ rewinds = 0
    /\ staleWrite = FALSE
    /\ staleApplied = FALSE
    /\ tenureDrift = FALSE

-----------------------------------------------------------------------------
\* Environment: replay journal writers (DocStore reserve + writeReplayEntries).

Reserve ==
    /\ nextSeq <= MaxSeq
    /\ status' = [status EXCEPT ![nextSeq] = "reserved"]
    /\ nextSeq' = nextSeq + 1
    /\ UNCHANGED <<leaseVars, needs, truncated, outVars, schedVars, ckptVars,
                  ownerVars, budgetVars, ghostVars>>

\* notifySequence follows the commit; target is the committed cut (Cut).
Commit(s, n) ==
    /\ status[s] = "reserved"
    /\ s > Cut \/ BuggyLateReplayCommit
    /\ status' = [status EXCEPT ![s] = "committed"]
    /\ needs' = IF n THEN needs \cup {s} ELSE needs
    /\ UNCHANGED <<leaseVars, nextSeq, truncated, outVars, schedVars, ckptVars,
                  ownerVars, budgetVars, ghostVars>>

\* truncateReplaySequenceAsync clamps to the persisted enrichment applied.
Truncate ==
    LET floor == IF BuggyTruncateIgnoresEnrichment THEN Cut ELSE applied
    IN /\ floor > truncated
       /\ truncated' = floor
       /\ UNCHANGED <<leaseVars, nextSeq, status, needs, outVars, schedVars,
                     ckptVars, ownerVars, budgetVars, ghostVars>>

\* Lease TTL elapses without a successful renewal (stall, partition, crash).
Expire ==
    /\ lease.live
    /\ lease.epoch < MaxEpoch
    /\ lease' = [lease EXCEPT !.live = FALSE]
    /\ UNCHANGED <<journalVars, outVars, schedVars, ckptVars, ownerVars,
                  budgetVars, ghostVars>>

\* A parked ticket's deadline_ms elapses.
Tick(s) ==
    /\ s \in AllTickets
    /\ s \notin ticketDue
    /\ ticketDue' = ticketDue \cup {s}
    /\ tries' = [o \in Owners |-> [tries[o] EXCEPT ![s] = 0]]
    /\ UNCHANGED <<leaseVars, journalVars, outVars, dScanned, dTickets,
                  ckptVars, pc, held, pEpoch, pGen, lScan, lTickets, work,
                  denials, budgetVars, ghostVars>>

\* Process crash/restart: volatile state (including per-process retry pacing)
\* is lost; the durable lease and tickets stay.
Crash(o) ==
    /\ crashes < MaxCrashes
    /\ pc[o] # "idle" \/ held[o] # 0
    /\ ResetOwner(o)
    /\ held' = [held EXCEPT ![o] = 0]
    /\ denials' = [denials EXCEPT ![o] = 0]
    /\ tries' = [tries EXCEPT ![o] = [s \in Seqs |-> 0]]
    /\ crashes' = crashes + 1
    /\ UNCHANGED <<leaseVars, journalVars, outVars, schedVars, ckptVars,
                  failures, rewinds, ghostVars>>

\* EnrichmentRuntime.resumeFrom -> rewindAppliedProgress (restore repair):
\* generated work after x must be regenerated.
Rewind(x) ==
    /\ rewinds < MaxRewinds
    /\ x \in truncated..applied
    /\ applied' = x
    /\ gen' = gen + 1
    /\ dScanned' = x
    /\ dTickets' = {}
    /\ published' = {s \in published : s <= x}
    /\ debt' = {s \in debt : s <= x}
    /\ exhausted' = {s \in exhausted : s <= x}
    /\ rewinds' = rewinds + 1
    /\ UNCHANGED <<leaseVars, journalVars, ticketDue, ownerVars, failures,
                  crashes, ghostVars>>

-----------------------------------------------------------------------------
\* Worker pass: runForegroundCatchUpPassOwned.

StartPass(o, e) ==
    /\ held' = [held EXCEPT ![o] = e]
    /\ pEpoch' = [pEpoch EXCEPT ![o] = e]
    /\ pGen' = [pGen EXCEPT ![o] = gen]
    /\ lScan' = [lScan EXCEPT ![o] = LoadScan]
    /\ lTickets' = [lTickets EXCEPT ![o] = LoadTickets]
    /\ work' = [work EXCEPT ![o] = DueSelection]
    /\ pc' = [pc EXCEPT ![o] = "due"]
    /\ denials' = [denials EXCEPT ![o] = 0]

\* ensureLease in-memory fast path (no durable read while !needsLeaseRefresh).
BeginCached(o) ==
    /\ pc[o] = "idle"
    /\ HasWork
    /\ held[o] # 0
    /\ StartPass(o, held[o])
    /\ UNCHANGED <<leaseVars, journalVars, outVars, schedVars, ckptVars, tries,
                  budgetVars, ghostVars>>

\* tryAcquireFenced by the live holder: renewed, same epoch.
BeginRenew(o) ==
    /\ pc[o] = "idle"
    /\ HasWork
    /\ lease.live
    /\ lease.holder = o
    /\ StartPass(o, lease.epoch)
    /\ UNCHANGED <<leaseVars, journalVars, outVars, schedVars, ckptVars, tries,
                  budgetVars, ghostVars>>

\* tryAcquireFenced on an expired/released record: takeover, epoch + 1.
BeginTakeover(o) ==
    /\ pc[o] = "idle"
    /\ HasWork
    /\ ~lease.live
    /\ lease.epoch < MaxEpoch
    /\ lease' = [holder |-> o, epoch |-> lease.epoch + 1, live |-> TRUE]
    /\ StartPass(o, lease.epoch + 1)
    /\ UNCHANGED <<journalVars, outVars, schedVars, ckptVars, tries,
                  budgetVars, ghostVars>>

\* Denied by a live foreign lease: noteAcquireFailure, then sleep
\* lease_denied_retry_sleep_ns before returning.
BeginDenied(o) ==
    /\ pc[o] = "idle"
    /\ HasWork
    /\ lease.live
    /\ lease.holder # o
    /\ denials[o] < 2
    /\ held' = [held EXCEPT ![o] = 0]
    /\ denials' = [denials EXCEPT ![o] = @ + 1]
    /\ pc' = [pc EXCEPT ![o] = IF BuggyNoDenialSleep THEN "idle" ELSE "denied"]
    /\ UNCHANGED <<leaseVars, journalVars, outVars, schedVars, ckptVars, pEpoch,
                  pGen, lScan, lTickets, work, tries, budgetVars, ghostVars>>

SleepDone(o) ==
    /\ pc[o] = "denied"
    /\ pc' = [pc EXCEPT ![o] = "idle"]
    /\ denials' = [denials EXCEPT ![o] = 0]
    /\ UNCHANGED <<leaseVars, journalVars, outVars, schedVars, ckptVars, held,
                  pEpoch, pGen, lScan, lTickets, work, tries, budgetVars,
                  ghostVars>>

\* maintainIndexDocumentCheckpoints -> ensureLease from workerStep while a
\* foreground pass is in flight: takes over an expired record.
SideAcquire(o) ==
    /\ pc[o] \in {"due", "scan", "saved"}
    /\ ~lease.live
    /\ lease.epoch < MaxEpoch
    /\ lease' = [holder |-> o, epoch |-> lease.epoch + 1, live |-> TRUE]
    /\ held' = [held EXCEPT ![o] = lease.epoch + 1]
    /\ UNCHANGED <<journalVars, outVars, schedVars, ckptVars, pc, pEpoch, pGen,
                  lScan, lTickets, work, denials, tries, budgetVars, ghostVars>>

\* History for fenced generated writes.
NoteWrite(o) ==
    /\ staleWrite' = (staleWrite \/ ~DurableTenure(o))
    /\ tenureDrift' = (tenureDrift \/ held[o] # pEpoch[o])

\* Outcome of one provider request for s (due ticket or new document).
\*   published: generated artifact committed under the write fence.
\*   parked:    retryable failure; ticket kept locally with a new deadline.
\*   terminal:  durable repair debt first, then the ticket is retired.
Publish(o, s) ==
    /\ ArtifactFence(o)
    /\ published' = published \cup {s}
    /\ lTickets' = [lTickets EXCEPT ![o] = @ \ {s}]
    /\ NoteWrite(o)
    /\ UNCHANGED <<debt, exhausted, ticketDue, failures>>

Park(o, s) ==
    /\ failures < MaxFailures
    /\ failures' = failures + 1
    /\ lTickets' = [lTickets EXCEPT ![o] = @ \cup {s}]
    /\ ticketDue' = ticketDue \ {s}
    /\ UNCHANGED <<published, debt, exhausted, ghostVars>>

Terminal(o, s) ==
    /\ failures < MaxFailures
    /\ ArtifactFence(o)
    /\ failures' = failures + 1
    /\ debt' = IF BuggyDropRepairDebt THEN debt ELSE debt \cup {s}
    /\ exhausted' = exhausted \cup {s}
    /\ lTickets' = [lTickets EXCEPT ![o] = @ \ {s}]
    /\ NoteWrite(o)
    /\ UNCHANGED <<published, ticketDue>>

\* Due wave: retry a ticket selected by dueWithReferences at pass start.
RetryDue(o, s) ==
    /\ pc[o] = "due"
    /\ s \in work[o]
    /\ work' = [work EXCEPT ![o] = @ \ {s}]
    /\ \/ Publish(o, s) /\ UNCHANGED tries
       \/ /\ tries[o][s] < 2
          /\ Park(o, s)
          /\ tries' = [tries EXCEPT ![o][s] = @ + 1]
       \/ Terminal(o, s) /\ UNCHANGED tries
    /\ UNCHANGED <<leaseVars, journalVars, dScanned, dTickets, ckptVars, pc,
                  held, pEpoch, pGen, lScan, denials, crashes, rewinds,
                  staleApplied>>

\* collectEnrichmentDocumentGroupsWindow from the scan cursor; the window's
\* end (last_sequence, or target_sequence on an empty window) becomes the
\* local scan position. The mutant persists the cursor before the window's
\* outcomes are durable (cf. saveReplayCursorForIdleStreams).
Discover(o) ==
    /\ pc[o] = "due"
    /\ work[o] = {}
    /\ LET window == {s \in Required : lScan[o] < s /\ s <= Cut}
           newScan == Max2(lScan[o], Cut)
       IN /\ work' = [work EXCEPT ![o] = window]
          /\ lScan' = [lScan EXCEPT ![o] = newScan]
          /\ IF BuggyEarlyScanCursor /\ WriteFence(o)
             THEN /\ dScanned' = newScan
                  /\ dTickets' = lTickets[o]
             ELSE UNCHANGED <<dScanned, dTickets>>
    /\ pc' = [pc EXCEPT ![o] = "scan"]
    /\ UNCHANGED <<leaseVars, journalVars, outVars, ticketDue, ckptVars, held,
                  pEpoch, pGen, lTickets, denials, tries, budgetVars, ghostVars>>

ProcessNew(o, s) ==
    /\ pc[o] = "scan"
    /\ s \in work[o]
    /\ work' = [work EXCEPT ![o] = @ \ {s}]
    /\ \/ Publish(o, s) /\ UNCHANGED tries
       \/ /\ Park(o, s)
          /\ tries' = [p \in Owners |-> [tries[p] EXCEPT ![s] = IF p = o THEN 1 ELSE 0]]
       \/ Terminal(o, s) /\ UNCHANGED tries
    /\ UNCHANGED <<leaseVars, journalVars, dScanned, dTickets, ckptVars, pc,
                  held, pEpoch, pGen, lScan, denials, crashes, rewinds,
                  staleApplied>>

\* ScopedReplay.save: fenced, precedes the contiguous watermark.
Save(o) ==
    /\ pc[o] = "scan"
    /\ work[o] = {}
    /\ WriteFence(o)
    /\ dScanned' = lScan[o]
    /\ dTickets' = lTickets[o]
    /\ pc' = [pc EXCEPT ![o] = "saved"]
    /\ UNCHANGED <<leaseVars, journalVars, outVars, ticketDue, ckptVars, held,
                  pEpoch, pGen, lScan, lTickets, work, denials, tries,
                  budgetVars, ghostVars>>

\* publishAppliedProgressObserved: generation CAS, monotone, no lease check.
PublishApplied(o) ==
    /\ pc[o] = "saved"
    /\ LET c == AppliedThrough(lScan[o], lTickets[o])
           ok == (gen = pGen[o] \/ BuggyIgnoreGeneration) /\ c > applied
       IN /\ applied' = IF ok THEN c ELSE applied
          /\ staleApplied' = (staleApplied \/ (ok /\ ~DurableTenure(o)))
    /\ ResetOwner(o)
    /\ UNCHANGED <<leaseVars, journalVars, outVars, schedVars, gen, held,
                  denials, tries, budgetVars, staleWrite, tenureDrift>>

\* A fenced write fails (EnrichmentLeaseFenceLost / EnrichmentSourceChanged):
\* the pass aborts; a lost tenure forces a durable refresh next time.
Abort(o) ==
    /\ pc[o] \in {"due", "scan"}
    /\ ~WriteFence(o)
    /\ ResetOwner(o)
    /\ held' = [held EXCEPT ![o] = IF DurableTenure(o) THEN held[o] ELSE 0]
    /\ UNCHANGED <<leaseVars, journalVars, outVars, schedVars, ckptVars,
                  denials, tries, budgetVars, ghostVars>>

-----------------------------------------------------------------------------

OwnerStep(o) ==
    \/ BeginCached(o)
    \/ BeginRenew(o)
    \/ BeginTakeover(o)
    \/ BeginDenied(o)
    \/ SleepDone(o)
    \/ \E s \in Seqs : RetryDue(o, s) \/ ProcessNew(o, s)
    \/ Discover(o)
    \/ Save(o)
    \/ PublishApplied(o)
    \/ Abort(o)

Next ==
    \/ \E o \in Owners : OwnerStep(o) \/ SideAcquire(o) \/ Crash(o)
    \/ Reserve
    \/ \E s \in Seqs, n \in BOOLEAN : Commit(s, n)
    \/ \E s \in Seqs : Tick(s)
    \/ \E x \in 0..MaxSeq : Rewind(x)
    \/ Truncate
    \/ Expire

Spec == Init /\ [][Next]_vars

\* Each process keeps stepping, and ticket deadlines keep elapsing. Failures,
\* crashes, expiries (bounded by MaxEpoch) and rewinds are finite, so the
\* lease is eventually stable.
Fairness ==
    /\ \A o \in Owners : WF_vars(OwnerStep(o))
    /\ \A s \in Seqs : WF_vars(Tick(s))

FairSpec == Spec /\ Fairness

-----------------------------------------------------------------------------

TypeOK ==
    /\ lease.holder \in Owners \cup {NoOwner}
    /\ lease.epoch \in 0..MaxEpoch
    /\ lease.live \in BOOLEAN
    /\ nextSeq \in 1..(MaxSeq + 1)
    /\ status \in [Seqs -> {"free", "reserved", "committed"}]
    /\ needs \subseteq Seqs
    /\ truncated \in 0..MaxSeq
    /\ published \subseteq Seqs
    /\ debt \subseteq Seqs
    /\ exhausted \subseteq Seqs
    /\ dScanned \in 0..MaxSeq
    /\ dTickets \subseteq Seqs
    /\ ticketDue \subseteq Seqs
    /\ applied \in 0..MaxSeq
    /\ gen \in 0..MaxRewinds
    /\ pc \in [Owners -> Phases]
    /\ held \in [Owners -> 0..MaxEpoch]
    /\ pEpoch \in [Owners -> 0..MaxEpoch]
    /\ pGen \in [Owners -> 0..MaxRewinds]
    /\ lScan \in [Owners -> 0..MaxSeq]
    /\ lTickets \in [Owners -> SUBSET Seqs]
    /\ work \in [Owners -> SUBSET Seqs]
    /\ denials \in [Owners -> 0..2]
    /\ tries \in [Owners -> [Seqs -> 0..2]]
    /\ failures \in 0..MaxFailures
    /\ crashes \in 0..MaxCrashes
    /\ rewinds \in 0..MaxRewinds

WatermarksOrdered ==
    /\ truncated <= applied \/ BuggyTruncateIgnoresEnrichment
    /\ applied <= Cut

NoStaleArtifactPublication == ~staleWrite

AppliedCoversOnlyFinishedWork ==
    \A s \in Required : s <= applied => s \in published \cup debt

DurableScanCovered ==
    \A s \in Required : s <= dScanned => s \in published \cup debt \cup dTickets

PendingReplayRetained ==
    \A s \in Required \ (published \cup debt) : s > truncated

ExhaustedRetryHasDurableRepairDebt == exhausted \subseteq debt

DeniedAcquireHasWaitBoundary == \A o \in Owners : denials[o] <= 1

\* tries[o][s]: failed attempts by process o since s's deadline last elapsed.
\* A replay of an already-published ticket after a crash or fence loss is not
\* a hot loop and is not counted.
TicketRetriedOnlyWhenDue == \A o \in Owners : \A s \in Seqs : tries[o][s] <= 1

EnrichmentEventuallyDrains == <>[](applied = Cut /\ dTickets = {})

\* Observations (expected to FAIL against the code as modeled; run ad hoc).
AppliedOnlyUnderLiveTenure == ~staleApplied
ArtifactWritesUnderAdmittedTenure == ~tenureDrift

=============================================================================
