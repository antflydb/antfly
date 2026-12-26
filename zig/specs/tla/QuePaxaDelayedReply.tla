\* Copyright 2026 Antfly, Inc.
\* SPDX-License-Identifier: Apache-2.0

----------------------- MODULE QuePaxaDelayedReply ----------------------
EXTENDS QuePaxaSlowRecovery

\* Split one backup's delivery into a durable record and a later receive.
\* The other backup continues to change the recorder in the meantime.
\* A retransmission can beat the old reply, but must use the same draw.
VARIABLE held
Empty == [voter |-> 0, draw |-> 0, reply |-> [s |-> 0, first |-> 0, prev |-> 0]]
NoneHeld == [i \in Proposers |-> Empty]
DelayedVars == <<vars, held>>
Draws(i) == IF prop[i].s % 4 = 0 THEN 1..2 ELSE {1}

Hold(i,j,d) ==
    LET p == prop[i]
        r == Record(rec[j],p.s,DrawRequest(p,d))
    IN /\ held[i] = Empty /\ p.s \in Steps /\ j \notin p.seen
       /\ rec' = [rec EXCEPT ![j] = r]
       /\ held' = [held EXCEPT ![i] = [voter |-> j, draw |-> d, reply |-> Reply(r)]]
       /\ UNCHANGED <<prop, issued, decisions>>

Receive(i,tie) ==
    /\ held[i] # Empty
    /\ UNCHANGED rec
    /\ CountReply(i,held[i].voter,tie,held[i].draw,held[i].reply)
    /\ held' = [held EXCEPT ![i] = Empty]

Deliver(i,j,tie) ==
    LET retry == held[i].voter = j
    IN /\ \E d \in (IF retry THEN {held[i].draw} ELSE Draws(i)) : CountWith(i,j,tie,d)
       \* A late duplicate after counting this voter or advancing is ignored.
       /\ held' = IF retry \/ prop'[i].s # prop[i].s
                  THEN [held EXCEPT ![i] = Empty] ELSE held

DelayedNext(holdSteps) ==
    (\E j \in Voters, v \in {Winner,Loser} : PostBeforeCrash(j,v) /\ UNCHANGED held)
    \/ (\E i \in Proposers :
          /\ prop[i].s \in holdSteps[i]
          /\ \E j \in Voters, d \in Draws(i) : Hold(i,j,d))
    \/ (\E i \in Proposers, tie \in BOOLEAN : Receive(i,tie))
    \/ (\E i \in Proposers, j \in Voters, tie \in BOOLEAN : Deliver(i,j,tie))

DelayedSpec == (Init /\ held = NoneHeld) /\ [][DelayedNext([i \in Proposers |-> IF i = 1 THEN Steps ELSE {}])]_DelayedVars

\* Both backups can hold replies during the step-nine stall and the
\* next priority draw, including replies from the same recorder.
OverlapSpec == (Init /\ held = NoneHeld) /\ [][DelayedNext([i \in Proposers |-> {9,12}])]_DelayedVars

\* Complete another draw round before admitting simultaneous delays.
\* Either proposer can retry a held request or catch up on the other voters.
LaterOverlapSpec == (Init /\ held = NoneHeld) /\ [][DelayedNext([i \in Proposers |-> {13,16}])]_DelayedVars
=========================================================================
