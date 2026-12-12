\* Copyright 2026 Antfly, Inc.
\* SPDX-License-Identifier: Apache-2.0

---------------------- MODULE QuePaxaSlowRecovery ----------------------
(*
  Two cold backups start after a slow decision whose proposer stopped before
  announcing it. The initial durable state comes from the slow-decision case
  in lib/quepaxa/src/contracts.zig: both recorders in the winning majority
  counted the higher-priority value at step six, and the remaining recorder
  counted a competing value. Both decisions and recorders concern one slot.

  The state space separates delivery to a recorder from counting a reply.
  Previously issued requests, including requests from before the restart, can
  be delivered in a different order from the counted replies. Phase-zero draws
  use one fixed set of per-recorder priorities. The model ends at step ten.
*)
EXTENDS Naturals, FiniteSets
CONSTANT CarryPrevious
Voters == 1..3
Proposers == 1..2
Steps == 4..10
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

Post(i,j,s) ==
    /\ issued[i][s] # 0
    /\ LET r == Record(rec[j],s,Request(i,j,s))
       IN /\ r # rec[j] /\ rec' = [rec EXCEPT ![j] = r]
    /\ UNCHANGED <<prop,issued,decisions>>

PostBeforeCrash(j,v) ==
    /\ LET r == Record(rec[j],6,v)
       IN /\ r # rec[j] /\ rec' = [rec EXCEPT ![j] = r]
    /\ UNCHANGED <<prop,issued,decisions>>

Count(i,j,tie) ==
    LET p == prop[i]
        r == Record(rec[j],p.s,Request(i,j,p.s))
        first == Max(p.reply.first,r.first)
        prior == Max(p.reply.prev,r.prev)
        newest == IF r.s > p.reply.s \/ (r.s = p.reply.s /\ tie) THEN Reply(r) ELSE p.reply
        decide == newest.s = p.s /\ p.s % 4 = 2 /\ p.v = prior
        nextValue == CASE p.s % 4 = 0 -> first
                       [] p.s % 4 = 3 /\ CarryPrevious -> prior
                       [] OTHER -> p.v
    IN /\ p.s \in Steps /\ j \notin p.seen
       /\ rec' = [rec EXCEPT ![j] = r]
       /\ IF p.seen = {}
          THEN /\ prop' = [prop EXCEPT ![i].seen = {j}, ![i].reply = Reply(r)]
               /\ UNCHANGED <<issued,decisions>>
          ELSE /\ prop' = [prop EXCEPT ![i] =
                   IF decide THEN Clear(11,0)
                   ELSE IF newest.s > p.s THEN Clear(newest.s,newest.first)
                   ELSE Clear(p.s+1,nextValue)]
               /\ issued' = IF prop'[i].s \in Steps
                            THEN [issued EXCEPT ![i][prop'[i].s] = prop'[i].v]
                            ELSE issued
               /\ decisions' = IF decide THEN decisions \cup {Value(p.v)} ELSE decisions

Next == (\E j \in Voters, v \in {Winner,Loser} : PostBeforeCrash(j,v))
     \/ (\E i \in Proposers, j \in Voters :
           (\E s \in Steps : Post(i,j,s)) \/ (\E tie \in BOOLEAN : Count(i,j,tie)))
Spec == Init /\ [][Next]_vars
Agreement == decisions = {Value(Winner)}
=========================================================================
