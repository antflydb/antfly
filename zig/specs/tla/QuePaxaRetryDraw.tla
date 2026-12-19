\* Copyright 2026 Antfly, Inc.
\* SPDX-License-Identifier: Apache-2.0

----------------------- MODULE QuePaxaRetryDraw -----------------------
EXTENDS QuePaxaSlowRecovery

\* Both cold backups draw independently. One phase-zero request at a
\* time can be recorded without counting its reply. The proposer can
\* retransmit to that recorder or use the other two replies to advance.
\* Repeated losses of the same request leave the recorder unchanged.
VARIABLE pending
None == [owner |-> 0, voter |-> 0, rank |-> 0]
RetryVars == <<vars, pending>>

Lose(i,j,d) ==
    LET p == prop[i]
        r == Record(rec[j],p.s,8*d + (p.v % 8))
    IN /\ pending = None
       /\ p.s \in Steps /\ p.s % 4 = 0 /\ j \notin p.seen
       /\ r # rec[j]
       /\ rec' = [rec EXCEPT ![j] = r]
       /\ pending' = [owner |-> i, voter |-> j, rank |-> d]
       /\ UNCHANGED <<prop, issued, decisions>>

Deliver(i,j,tie) ==
    LET retry == pending.owner = i /\ pending.voter = j
        ranks == IF retry THEN {pending.rank}
                 ELSE IF prop[i].s % 4 = 0 THEN 1..2 ELSE {1}
    IN /\ \E d \in ranks : CountWith(i,j,tie,d)
       /\ pending' = IF retry \/ (pending.owner = i /\ prop'[i].s # prop[i].s)
                     THEN None ELSE pending

RetryNext == (\E j \in Voters, v \in {Winner,Loser} :
                  PostBeforeCrash(j,v) /\ UNCHANGED pending)
          \/ (\E i \in Proposers, j \in Voters :
                  (\E d \in 1..2 : Lose(i,j,d))
               \/ (\E tie \in BOOLEAN : Deliver(i,j,tie)))

RetrySpec == (Init /\ pending = None) /\ [][RetryNext]_RetryVars
=======================================================================
