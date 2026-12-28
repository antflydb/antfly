\* Copyright 2026 Antfly, Inc.
\* SPDX-License-Identifier: Apache-2.0

---------------------- MODULE QuePaxaSlowRecovery ----------------------
(*
  Two cold backups start after a slow decision whose proposer stopped before
  announcing it. The initial durable state comes from the slow-decision case
  in lib/quepaxa/src/contracts.zig: both recorders in the winning majority
  counted the higher-priority value at step six, and the remaining recorder
  counted a competing value. Both decisions and recorders concern one slot.

  A request may reach a recorder without the proposer counting its reply.
  A proposer counts a fresh reply to the same request on retransmission.
  Uncounted requests, including requests from before the restart, can arrive
  in any order. Spec and PairedSpec use fixed per-recorder priorities.
  DrawSpec explores independent phase-zero draws with paired delivery.
  LastStep bounds the model. Retire a posted request only when every recorder
  is already past it and its proposer is no longer counting replies for it.
*)
EXTENDS Naturals, FiniteSets
CONSTANTS CarryPrevious, LastStep
Voters == 1..3
Proposers == 1..2
Steps == 4..LastStep
Done == LastStep + 1
Pack(priority, author, value) == 8 * priority + 2 * author + value
Winner == Pack(3, 1, 0)
Loser == Pack(1, 2, 1)
Ranks == <<<<3, 1, 2>>, <<1, 3, 2>>>>
Max(a,b) == IF a > b THEN a ELSE b
Value(v) == v % 2

Reply(r) == [s |-> r.s, first |-> r.first, prev |-> r.prev]
Clear(s,v) == [s |-> s, v |-> v, seen |-> {}, reply |-> [s |-> 0, first |-> 0, prev |-> 0]]
VARIABLES rec, prop, issued, decisions
vars == <<rec, prop, issued, decisions>>

Init ==
    /\ rec = [j \in Voters |-> LET prior == IF j = 3 THEN Loser ELSE Winner
                              IN [s |-> 6, first |-> prior, best |-> prior, prev |-> prior]]
    /\ prop = [i \in Proposers |-> Clear(4, Pack(4, i, 1))]
    /\ issued = [i \in Proposers |-> [s \in Steps |-> IF s = 4 THEN prop[i].v ELSE 0]]
    /\ decisions = {Value(Winner)}

Request(i,j,s) ==
    IF s % 4 = 0 THEN 8 * Ranks[i][j] + (issued[i][s] % 8) ELSE issued[i][s]

Record(r,s,v) ==
    IF s > r.s THEN [s |-> s, first |-> v, best |-> v,
                      prev |-> IF s = r.s+1 THEN r.best ELSE 0]
    ELSE IF s = r.s THEN [r EXCEPT !.best = Max(@,v)] ELSE r

RetainIssued(messages, recorders, proposers) ==
    [i \in Proposers |-> [s \in Steps |->
        IF s = proposers[i].s \/ (\E j \in Voters : s >= recorders[j].s)
        THEN messages[i][s]
        ELSE 0]]

Post(i,j,s) ==
    /\ issued[i][s] # 0
    /\ LET r == Record(rec[j],s,Request(i,j,s))
       IN /\ r # rec[j] /\ rec' = [rec EXCEPT ![j] = r]
    /\ issued' = RetainIssued(issued,rec',prop)
    /\ UNCHANGED <<prop,decisions>>

PostBeforeCrash(j,v) ==
    /\ LET r == Record(rec[j],6,v)
       IN /\ r # rec[j] /\ rec' = [rec EXCEPT ![j] = r]
    /\ issued' = RetainIssued(issued,rec',prop)
    /\ UNCHANGED <<prop,decisions>>

DrawRequest(p,draw) == IF p.s % 4 = 0 THEN 8 * draw + (p.v % 8) ELSE p.v

CountReply(i,j,tie,draw,r) ==
    LET p == prop[i]
        first == Max(p.reply.first,r.first)
        prior == Max(p.reply.prev,r.prev)
        newest == IF r.s > p.reply.s \/ (r.s = p.reply.s /\ tie) THEN Reply(r) ELSE p.reply
        decide == newest.s = p.s /\ p.s % 4 = 2 /\ p.v = prior
        nextValue == CASE p.s % 4 = 0 -> first
                       [] p.s % 4 = 3 /\ CarryPrevious -> prior
                       [] OTHER -> p.v
    IN /\ p.s \in Steps /\ j \notin p.seen
       /\ IF p.seen = {}
          THEN /\ prop' = [prop EXCEPT ![i].seen = {j}, ![i].reply = Reply(r)]
               /\ issued' = IF draw = 0 THEN RetainIssued(issued,rec',prop') ELSE issued
               /\ UNCHANGED decisions
          ELSE /\ prop' = [prop EXCEPT ![i] =
                   IF decide THEN Clear(Done,0)
                   ELSE IF newest.s > p.s THEN Clear(newest.s,newest.first)
                   ELSE Clear(p.s+1,nextValue)]
               /\ LET messages == IF prop'[i].s \in Steps
                                   THEN [issued EXCEPT ![i][prop'[i].s] = prop'[i].v]
                                   ELSE issued
                   IN issued' = IF draw = 0 THEN RetainIssued(messages,rec',prop') ELSE issued
               /\ decisions' = IF decide THEN decisions \cup {Value(p.v)} ELSE decisions

CountWith(i,j,tie,draw) ==
    LET p == prop[i]
        sent == IF draw = 0 THEN Request(i,j,p.s)
                ELSE DrawRequest(p,draw)
        r == Record(rec[j],p.s,sent)
    IN /\ rec' = [rec EXCEPT ![j] = r]
       /\ CountReply(i,j,tie,draw,r)

\* Fixed-rank requests read issued[i][s], which has no entry for Done.
Count(i,j,tie) == prop[i].s \in Steps /\ CountWith(i,j,tie,0)

Next == (\E j \in Voters, v \in {Winner,Loser} : PostBeforeCrash(j,v))
     \/ (\E i \in Proposers, j \in Voters :
           (\E s \in Steps : Post(i,j,s)) \/ (\E tie \in BOOLEAN : Count(i,j,tie)))
Spec == Init /\ [][Next]_vars
\* Longer recovery horizon with atomic request/reply delivery after restart.
\* Both backups may still race, change quorums, and observe delayed requests
\* from the original decision. Spec above also covers uncounted requests.
PairedNext == (\E j \in Voters, v \in {Winner,Loser} : PostBeforeCrash(j,v))
           \/ (\E i \in Proposers, j \in Voters, tie \in BOOLEAN : Count(i,j,tie))
PairedSpec == Init /\ [][PairedNext]_vars

\* Paired delivery counts each recorder at most once per proposer step.
\* No retransmission can observe an earlier draw, so sample at delivery.
\* This spec never posts uncounted backup requests and needs no issued
\* history. Delayed pre-crash votes can still change any step-six recorder.
DrawNext == (\E j \in Voters, v \in {Winner,Loser} : PostBeforeCrash(j,v))
         \/ (\E i \in Proposers, j \in Voters, tie \in BOOLEAN :
                \E d \in (IF prop[i].s % 4 = 0 THEN 1..2 ELSE {1}) :
                    CountWith(i,j,tie,d))
DrawSpec == Init /\ [][DrawNext]_vars

Agreement == decisions = {Value(Winner)}
ReachedLastStep == \E i \in Proposers : prop[i].s = LastStep
BeforeLastStep == ~ReachedLastStep
=========================================================================
