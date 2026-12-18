---------------------------- MODULE QuePaxaSlot ----------------------------
(*
  Multi-round agreement for one QuePaxa slot, following the Zig contract in
  lib/quepaxa/src/root.zig (Slot.Recorder.after, Slot.Proposer.request and
  Slot.Proposer.receive) and algorithms 3 and 4 of Tennage et al., "QuePaxa:
  Escaping the Tyranny of Timeouts in Consensus", SOSP 2023.

  QuePaxaRound covers round 1 through phase 2 from fixed starting states and
  QuePaxaSlowRecovery covers steps 6 to 10 from one durable slow decision.
  This model is the general case those two slice: any number of competing
  proposers run any number of rounds (bounded by MaxRound), each backup draws
  its per-recorder priorities nondeterministically, and proposers may crash
  and restart with a new client value.

  Scope and modeling choices:
    - Recorders are durable. Recorder.record saves a changed state before the
      reply escapes, so a recorder crash loses nothing and is not modeled.
    - A proposer crash loses everything except the preferred voter's binding
      (store.bind). The restarted proposer starts again at step 4.
    - A request, once sent, may be delivered to its recorder at any later
      time, any number of times, or never.
    - Exchange delivers a request and counts its reply in one action. A reply
      that waits in the network before being counted by the same proposer
      incarnation is equivalent to an earlier Exchange: the proposer reads
      only its own state, its sends commute earlier, and the order of counted
      replies only matters for the newest-reply tie, which Exchange chooses
      nondeterministically. A reply sent before a proposer crash and counted
      after its restart has no such reduction, so Deliver may keep the reply
      in `inflight` while a crash remains in the budget, for requests whose
      step is in HeldSteps. HeldSteps limits coverage; it is not a sound
      reduction. A restarted incarnation can catch up to a later step with
      the same proposal and accept a held reply recorded there, and a reply
      to a request delivered after the last restart can also wait. Held
      replies multiply the state space, so only the manual `held-replies`
      section holds any. A pre-crash request delivered only after the
      restart needs no held reply: Exchange counts it against the new
      incarnation, which is the case Proposer.receive's `submitted`
      comparison rejects (BadIgnoreSubmitted).
    - Priorities come from 1..High-1 for backups and High for the preferred
      voter's step-4 request, as in Proposer.request. Ties between backups
      are broken by author and then value, as in Proposal.best. High = 2
      makes every backup draw equal; High = 3 gives two levels, which is the
      least that exposes BadKeepPreviousOnSkip; three distinct draws need
      High = 4.
    - Proposer i is first offered value i % 2, or 1 when SameInput holds.
      This is not a symmetry reduction: with more than two proposers, or
      after restarts, which proposers share a value matters.
    - Proposer.decide is volatile until ReplicaLog.receive persists the
      decision, so a proposer may restart after deciding; `decisions` keeps
      every value it returned.
    - Liveness is probabilistic in QuePaxa (each leaderless round decides
      with probability >= 1/2 against a content-oblivious scheduler), so it
      is not checked here.

  Buggy* constants each remove one mechanism from the Zig code, and each has
  a Bad* section in QuePaxaSlot.cfgs that must produce two decided values.
*)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    Recorders,      \* recorder (voter) identities, symmetric
    Proposers,      \* proposer ids; 0 is the preferred voter
    Values,         \* client values (natural numbers)
    High,           \* the reserved fast-path priority; backups draw 1..High-1
    MaxRound,       \* last round explored; steps run 4 .. 4*MaxRound+3
    MaxCrashes,     \* proposer restarts across the whole run
    Crashable,      \* proposers that may crash and restart
    HeldSteps,      \* steps whose replies the network may hold across a restart
    SameInput,      \* every proposer is first offered value 1 (checks Validity)
    BuggyForgetBinding,       \* restarted preferred proposer offers a new value
    BuggyFastAny,             \* fast path on any high reply, not all of a quorum
    BuggyNoCarry,             \* phase 3 keeps its own proposal, not best previous
    BuggySingleQuorum,        \* one reply completes a step
    BuggyKeepPreviousOnSkip,  \* a recorder skipping steps keeps its old aggregate
    BuggyIgnoreSubmitted      \* count a reply without matching what this incarnation sent

ASSUME /\ SameInput \in BOOLEAN /\ Recorders # {} /\ 0 \in Proposers /\ Proposers \subseteq Nat
       /\ Values \subseteq Nat /\ {0, 1} \subseteq Values
       /\ High \in Nat /\ High >= 2 /\ MaxRound \in Nat \ {0} /\ MaxCrashes \in Nat
       /\ Crashable \subseteq Proposers

Preferred == 0
FirstStep == 4
MaxStep == 4 * MaxRound + 3
Steps == FirstStep .. MaxStep
ASSUME HeldSteps \subseteq Steps
Quorum == IF BuggySingleQuorum THEN 1 ELSE Cardinality(Recorders) \div 2 + 1
BackupPriorities == 1 .. (High - 1)

(* Proposal.best: priority, then author, then value. Zero is the empty
   proposal `.{}`; every valid proposal has a nonzero priority. *)
Zero == [pri |-> 0, auth |-> 0, val |-> 0]
Proposal(p, a, v) == [pri |-> p, auth |-> a, val |-> v]
Above(a, b) == \/ a.pri > b.pri
               \/ a.pri = b.pri /\ a.auth > b.auth
               \/ a.pri = b.pri /\ a.auth = b.auth /\ a.val > b.val
Best(a, b) == IF Above(b, a) THEN b ELSE a
ValidProposal(p) == p.pri # 0 /\ p.auth \in Proposers /\ (p.pri # High \/ p.auth = Preferred)

EmptyRecorder == [step |-> 0, first |-> Zero, current |-> Zero, previous |-> Zero]

VARIABLES
    rec,        \* durable recorder state per recorder
    prop,       \* volatile proposer state per proposer
    bound,      \* the preferred voter's durable binding (store.bind)
    sent,       \* every request ever sent
    inflight,   \* replies held in the network across a proposer restart
    decisions,  \* [val, step] for every decision any proposer returned
    inputs,     \* every client value offered to any proposer (for Validity)
    crashes     \* proposer restarts so far

vars == <<rec, prop, bound, sent, inflight, decisions, inputs, crashes>>

(* Proposer.request for every recorder at once: the host broadcasts each
   step's request to all voters (Action.broadcast). Phase 0 requests of
   backups, and of every proposer after round 1, carry a priority drawn per
   recorder; retransmission reuses it, so one draw per step suffices. *)
Drawn(i, s) == s % 4 = 0 /\ (s # FirstStep \/ i # Preferred)
PriorityVectors(i, s, proposal) ==
    IF Drawn(i, s) THEN [Recorders -> BackupPriorities]
    ELSE {[j \in Recorders |-> proposal.pri]}
Requests(i, s, proposal, pv) ==
    {[from |-> i, to |-> j, step |-> s, proposal |-> [proposal EXCEPT !.pri = pv[j]]] : j \in Recorders}

NoReply == [step |-> 0, first |-> Zero]
Entering(s, proposal, pv) ==
    [step |-> s, proposal |-> proposal, seen |-> {}, newest |-> NoReply,
     first |-> Zero, previous |-> Zero, allHigh |-> TRUE, prio |-> pv, decided |-> FALSE]

(* Proposer.init: the template carries priority High; Proposer.request
   replaces it in drawn steps. *)
Start(i, v, pv) ==
    LET proposal == Proposal(High, i, v)
    IN /\ pv \in PriorityVectors(i, FirstStep, proposal)
       /\ prop' = [prop EXCEPT ![i] = Entering(FirstStep, proposal, pv)]
       /\ sent' = sent \cup Requests(i, FirstStep, proposal, pv)

(* With two proposers the first values conflict unless SameInput holds;
   restarts may offer any value. *)
InitialValue(i) == IF SameInput THEN 1 ELSE i % 2

Init ==
    /\ rec = [j \in Recorders |-> EmptyRecorder]
    /\ \E pvs \in [Proposers -> [Recorders -> 1 .. High]] :
          /\ \A i \in Proposers : pvs[i] \in PriorityVectors(i, FirstStep, Proposal(High, i, InitialValue(i)))
          /\ prop = [i \in Proposers |-> Entering(FirstStep, Proposal(High, i, InitialValue(i)), pvs[i])]
          /\ sent = UNION {Requests(i, FirstStep, Proposal(High, i, InitialValue(i)), pvs[i]) : i \in Proposers}
    /\ bound = InitialValue(Preferred)
    /\ inputs = {InitialValue(i) : i \in Proposers}
    /\ inflight = {}
    /\ decisions = {}
    /\ crashes = 0

(* Recorder.after. A request for an older step leaves the recorder alone. *)
After(r, s, p) ==
    IF s > r.step
    THEN [step |-> s, first |-> p, current |-> p,
          previous |-> IF s = r.step + 1 \/ BuggyKeepPreviousOnSkip THEN r.current ELSE Zero]
    ELSE IF s = r.step THEN [r EXCEPT !.current = Best(@, p)]
    ELSE r

ReplyFor(r, req) ==
    [to |-> req.from, from |-> req.to, rstep |-> req.step, submitted |-> req.proposal,
     step |-> r.step, first |-> r.first, previous |-> r.previous]

----------------------------------------------------------------------------
(* Delivery without counting: a lost reply, a reply to a proposer that has
   moved on, or a reply held across that proposer's restart. *)
Deliver(req, keep) ==
    LET r == After(rec[req.to], req.step, req.proposal)
    IN /\ rec' = [rec EXCEPT ![req.to] = r]
       /\ IF keep
          THEN /\ crashes < MaxCrashes /\ req.from \in Crashable
               /\ req.step \in HeldSteps
               /\ inflight' = inflight \cup {ReplyFor(r, req)}
          ELSE /\ r # rec[req.to]
               /\ UNCHANGED inflight
       /\ UNCHANGED <<prop, bound, sent, decisions, inputs, crashes>>

(* Proposer.receive drops a reply for another step, a second reply from one
   recorder, and a reply whose submitted proposal is not what this
   incarnation sent (a delayed reply from before a crash). *)
Accepts(i, rep) ==
    LET p == prop[i] IN
    /\ ~p.decided /\ p.step <= MaxStep
    /\ rep.to = i /\ rep.rstep = p.step /\ rep.from \notin p.seen
    /\ \/ BuggyIgnoreSubmitted
       \/ rep.submitted = [p.proposal EXCEPT !.pri = p.prio[rep.from]]

(* Proposer.receive for one accepted reply. `tie` picks whether a reply at
   the same step as the current newest replaces it, covering both arrival
   orders. On reaching a quorum the proposer decides, catches up to the
   newest step, or advances one step, and then broadcasts. *)
Count(i, rep, tie) ==
    LET p == prop[i]
        newest == IF p.seen = {} \/ rep.step > p.newest.step \/ (rep.step = p.newest.step /\ tie)
                  THEN [step |-> rep.step, first |-> rep.first] ELSE p.newest
        first == Best(p.first, rep.first)
        previous == Best(p.previous, rep.previous)
        allHigh == p.allHigh /\ rep.first.pri = High
        anyHigh == first.pri = High
        fast == IF BuggyFastAny THEN anyHigh ELSE allHigh
        seen == p.seen \cup {rep.from}
        phase == p.step % 4
        catchUp == newest.step > p.step
        decideNow == /\ ~catchUp
                     /\ \/ phase = 0 /\ fast
                        \/ phase = 2 /\ p.proposal = previous
        decidedValue == IF phase = 0 THEN first.val ELSE p.proposal.val
        nextProposal == CASE catchUp -> newest.first
                          [] phase = 0 -> first
                          [] phase = 3 /\ ~BuggyNoCarry -> previous
                          [] OTHER -> p.proposal
        nextStep == IF catchUp THEN newest.step ELSE p.step + 1
        partial == [p EXCEPT !.seen = seen, !.newest = newest, !.first = first,
                             !.previous = previous, !.allHigh = allHigh]
    IN IF Cardinality(seen) < Quorum
       THEN /\ prop' = [prop EXCEPT ![i] = partial]
            /\ UNCHANGED <<decisions, sent>>
       ELSE IF decideNow
       THEN /\ prop' = [prop EXCEPT ![i] = [partial EXCEPT !.decided = TRUE]]
            /\ decisions' = decisions \cup {[val |-> decidedValue, step |-> p.step]}
            /\ UNCHANGED sent
       ELSE IF nextStep > MaxStep
       THEN /\ prop' = [prop EXCEPT ![i] = Entering(nextStep, nextProposal, [j \in Recorders |-> 0])]
            /\ UNCHANGED <<decisions, sent>>
       ELSE /\ \E pv \in PriorityVectors(i, nextStep, nextProposal) :
                 /\ prop' = [prop EXCEPT ![i] = Entering(nextStep, nextProposal, pv)]
                 /\ sent' = sent \cup Requests(i, nextStep, nextProposal, pv)
            /\ UNCHANGED decisions

(* Deliver a sent request and count its reply in one step. *)
Exchange(req, tie) ==
    LET r == After(rec[req.to], req.step, req.proposal)
        rep == ReplyFor(r, req)
    IN /\ Accepts(req.from, rep)
       /\ rec' = [rec EXCEPT ![req.to] = r]
       /\ Count(req.from, rep, tie)
       /\ UNCHANGED <<bound, inflight, inputs, crashes>>

(* Count a reply that was held in the network across a restart. *)
Receive(rep, tie) ==
    /\ Accepts(rep.to, rep)
    /\ inflight' = inflight \ {rep}
    /\ Count(rep.to, rep, tie)
    /\ UNCHANGED <<rec, bound, inputs, crashes>>

(* Proposer.init after a crash. The preferred voter's store.bind returns the
   value bound before its first send; any other proposer may now be offered
   a different client value. A proposer may also restart after returning a
   decision, before ReplicaLog.receive persisted it. *)
Restart(i, v, pv) ==
    /\ crashes < MaxCrashes /\ i \in Crashable
    /\ (i = Preferred /\ ~BuggyForgetBinding) => v = bound
    /\ Start(i, v, pv)
    /\ inputs' = inputs \cup {v}
    /\ crashes' = crashes + 1
    /\ UNCHANGED <<rec, bound, inflight, decisions>>

Next ==
    \/ \E req \in sent : \/ \E keep \in BOOLEAN : Deliver(req, keep)
                         \/ \E tie \in BOOLEAN : Exchange(req, tie)
    \/ \E rep \in inflight, tie \in BOOLEAN : Receive(rep, tie)
    \/ \E i \in Proposers, v \in Values, pv \in [Recorders -> 1 .. High] : Restart(i, v, pv)

Spec == Init /\ [][Next]_vars

RecorderSymmetry == Permutations(Recorders)

----------------------------------------------------------------------------
(* Properties *)

TypeOK ==
    /\ \A j \in Recorders : rec[j].step \in {0} \cup Steps
    /\ \A i \in Proposers : prop[i].step \in Steps \cup {MaxStep + 1}
    /\ \A d \in decisions : d.val \in Values /\ d.step \in Steps
    /\ crashes \in 0..MaxCrashes
    /\ \A req \in sent : req.step \in Steps /\ ValidProposal(req.proposal)

(* Consensus agreement: every decision any proposer returns has one value. *)
Agreement == \A d1, d2 \in decisions : d1.val = d2.val

(* Validity: a decided value was offered to some proposer. Meaningful only
   when some value is not offered, as in the same-input section: the empty
   proposal carries value 0. *)
Validity == \A d \in decisions : d.val \in inputs

(* The preferred voter never sends two values at step 4. This is what the
   durable binding buys; without it a restarted preferred proposer can win a
   second fast quorum. *)
OneFastValue ==
    \A r1, r2 \in sent : r1.from = Preferred /\ r2.from = Preferred
                         /\ r1.step = FirstStep /\ r2.step = FirstStep
                         => r1.proposal.val = r2.proposal.val

(* Once a value is decided, every request for a later round carries it.
   A fast decision at step 4 fixes every later step; a slow decision in
   phase 2 of round r fixes everything from the start of round r+1. This is
   the inductive core of the paper's safety proof (Appendix B) and is what
   makes Agreement hold for decisions in later rounds. *)
LockFrom(s) == IF s = FirstStep THEN FirstStep + 1 ELSE s + 2
DecisionLocks ==
    \A d \in decisions : \A req \in sent :
        req.step >= LockFrom(d.step) => req.proposal.val = d.val

(* A recorder's aggregate for its step dominates the first value it saw. *)
RecorderAggregateCoversFirst == \A j \in Recorders : Best(rec[j].current, rec[j].first) = rec[j].current

(* Recorder.after never moves a recorder back: its step does not decrease,
   and within one step first and previous are fixed and the aggregate only
   grows. *)
RecorderProgress ==
    [][\A j \in Recorders :
         /\ rec'[j].step >= rec[j].step
         /\ rec'[j].step = rec[j].step =>
               /\ rec'[j].first = rec[j].first
               /\ rec'[j].previous = rec[j].previous
               /\ Best(rec[j].current, rec'[j].current) = rec'[j].current]_rec

Safety == TypeOK /\ Agreement /\ Validity /\ OneFastValue /\ DecisionLocks /\ RecorderAggregateCoversFirst

=============================================================================
\* Copyright 2026 Antfly, Inc.
\* SPDX-License-Identifier: Apache-2.0
