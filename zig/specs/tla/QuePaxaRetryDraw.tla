\* Copyright 2026 Antfly, Inc.
\* SPDX-License-Identifier: Apache-2.0

----------------------- MODULE QuePaxaRetryDraw -----------------------
EXTENDS QuePaxaSlowRecovery

\* Allow one outstanding reply loss per backup. Each backup
\* independently retains its own draw, even at the same recorder. Advancing
\* without the reply retires only that backup's cached request.
VARIABLE pending
None == [voter |-> 0, rank |-> 0]
Empty == [i \in Proposers |-> None]
RetryVars == <<vars, pending>>

Lose(i,j,d) ==
    LET p == prop[i]
        r == Record(rec[j],p.s,DrawRequest(p,d))
    IN /\ pending[i] = None
       /\ p.s \in Steps /\ j \notin p.seen
       /\ r # rec[j]
       /\ rec' = [rec EXCEPT ![j] = r]
       /\ pending' = [pending EXCEPT ![i] = [voter |-> j, rank |-> d]]
       /\ UNCHANGED <<prop, issued, decisions>>

Deliver(i,j,tie) ==
    LET retry == pending[i].voter = j
        ranks == IF retry THEN {pending[i].rank}
                 ELSE IF prop[i].s % 4 = 0 THEN 1..2 ELSE {1}
    IN /\ \E d \in ranks : CountWith(i,j,tie,d)
       /\ pending' = IF retry \/ prop'[i].s # prop[i].s
                     THEN [pending EXCEPT ![i] = None] ELSE pending

RetryNext(concurrent,allPhases) ==
    (\E j \in Voters, v \in {Winner,Loser} :
        PostBeforeCrash(j,v) /\ UNCHANGED pending)
    \/ (\E i \in Proposers, j \in Voters :
        (/\ (concurrent \/ pending = Empty)
         /\ IF prop[i].s % 4 = 0 THEN \E d \in 1..2 : Lose(i,j,d)
            ELSE allPhases /\ Lose(i,j,1))
        \/ (\E tie \in BOOLEAN : Deliver(i,j,tie)))

RetrySpec == (Init /\ pending = Empty) /\ [][RetryNext(FALSE,FALSE)]_RetryVars
ConcurrentSpec == (Init /\ pending = Empty) /\ [][RetryNext(TRUE,FALSE)]_RetryVars
AllPhaseSpec == (Init /\ pending = Empty) /\ [][RetryNext(TRUE,TRUE)]_RetryVars
=======================================================================
