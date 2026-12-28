\* Copyright 2026 Antfly, Inc.
\* SPDX-License-Identifier: Apache-2.0

----------------------- MODULE QuePaxaDelayedReply ----------------------
EXTENDS QuePaxaSlowRecovery

\* Split one backup's delivery into a durable record and a later receive.
\* The other backup continues to change the recorder in the meantime.
\* A retransmission can beat the old reply, but must use the same draw.
VARIABLE held
Empty == [voter |-> 0, draw |-> 0, reply |-> [s |-> 0, first |-> 0, prev |-> 0]]
DelayedVars == <<vars, held>>
Draws(i) == IF prop[i].s % 4 = 0 THEN 1..2 ELSE {1}

Hold(j,d) ==
    LET p == prop[1]
        r == Record(rec[j],p.s,DrawRequest(p,d))
    IN /\ held = Empty /\ p.s \in Steps /\ j \notin p.seen
       /\ rec' = [rec EXCEPT ![j] = r]
       /\ held' = [voter |-> j, draw |-> d, reply |-> Reply(r)]
       /\ UNCHANGED <<prop, issued, decisions>>

Receive(tie) ==
    /\ held # Empty
    /\ UNCHANGED rec
    /\ CountReply(1,held.voter,tie,held.draw,held.reply)
    /\ held' = Empty

Deliver(i,j,tie) ==
    LET retry == i = 1 /\ held.voter = j
    IN /\ \E d \in (IF retry THEN {held.draw} ELSE Draws(i)) : CountWith(i,j,tie,d)
       \* A late duplicate after counting this voter or advancing is ignored.
       /\ held' = IF retry \/ prop'[1].s # prop[1].s THEN Empty ELSE held

DelayedNext ==
    (\E j \in Voters, v \in {Winner,Loser} : PostBeforeCrash(j,v) /\ UNCHANGED held)
    \/ (\E j \in Voters, d \in Draws(1) : Hold(j,d))
    \/ (\E tie \in BOOLEAN : Receive(tie))
    \/ (\E i \in Proposers, j \in Voters, tie \in BOOLEAN : Deliver(i,j,tie))

DelayedSpec == (Init /\ held = Empty) /\ [][DelayedNext]_DelayedVars
=========================================================================
