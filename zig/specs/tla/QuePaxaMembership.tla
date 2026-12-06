----------------------- MODULE QuePaxaMembership -----------------------
(*
 A potential cut at slot k and a contested slot k+1. The old group can
 agree on a normal command or either successor at k. A recorder can vote
 at k+1 before other members learn k. Its votes survive delay and crash.
 Single-slot agreement within each configuration and durable storage are
 premises. New configurations may have no old voting member in common.
 A successor learner imports commands and verifies the terminal slot before
 its activation record. A crash retains durable progress at any boundary.
*)
EXTENDS Naturals, FiniteSets
CONSTANTS Voters, Successors, PrefixGate, CheckSuccessor, CheckImport, FenceRead
VARIABLES cut, cutVotes, learned, oldVotes, copied, active, probes, served
vars == <<cut, cutVotes, learned, oldVotes, copied, active, probes, served>>

Quorum(S) == 2 * Cardinality(S) > Cardinality(Voters)
Init ==
    /\ cut = "unknown" /\ cutVotes = {} /\ probes = {} /\ served = FALSE
    /\ learned = {}
    /\ oldVotes = {}
    /\ copied = [s \in Successors |-> [v \in Voters |-> 0]]
    /\ active = [s \in Successors |-> {}]

ChooseCut(c,q) ==
    /\ cut = "unknown" /\ Quorum(q) /\ cutVotes' = q /\ cut' = c
    /\ UNCHANGED <<learned, oldVotes, copied, active, probes, served>>

LearnCut(v) ==
    /\ cut # "unknown"
    /\ learned' = learned \cup {v}
    /\ UNCHANGED <<cut, cutVotes, oldVotes, copied, active, probes, served>>

VoteOld(v) ==
    /\ (~PrefixGate \/ (v \in learned /\ cut = "normal"))
    /\ oldVotes' = oldVotes \cup {v}
    /\ UNCHANGED <<cut, cutVotes, learned, copied, active, probes, served>>

Copy(s,v) ==
    /\ cut \in Successors /\ learned # {}
    /\ (~CheckSuccessor \/ s = cut)
    /\ copied[s][v] < 2
    /\ copied' = [copied EXCEPT ![s][v] = @ + 1]
    /\ UNCHANGED <<cut, cutVotes, learned, oldVotes, active, probes, served>>

Activate(s,v) ==
    /\ copied[s][v] >= 1
    /\ (~CheckImport \/ copied[s][v] = 2)
    /\ active' = [active EXCEPT ![s] = @ \cup {v}]
    /\ UNCHANGED <<cut, cutVotes, learned, oldVotes, copied, probes, served>>

(* A fresh read starts after a successor quorum can serve. Any recorder
   that voted for the cut reports a bound reaching k even before learning
   the decision. Repair through that bound discovers the terminal entry. *)
Probe(v) ==
    /\ (\E s \in Successors : Quorum(active[s]))
    /\ probes' = probes \cup {v}
    /\ UNCHANGED <<cut, cutVotes, learned, oldVotes, copied, active, served>>

ServeOld ==
    /\ Quorum(probes)
    /\ (~FenceRead \/ probes \cap (cutVotes \cup learned) = {})
    /\ served' = TRUE
    /\ UNCHANGED <<cut, cutVotes, learned, oldVotes, copied, active, probes>>

Next == (\E c \in Successors \cup {"normal"}, q \in SUBSET Voters : ChooseCut(c,q))
     \/ ServeOld
     \/ (\E v \in Voters : LearnCut(v) \/ VoteOld(v) \/ Probe(v)
                        \/ (\E s \in Successors : Copy(s,v) \/ Activate(s,v)))
Spec == Init /\ [][Next]_vars
OnlyOneWriter == Cardinality({s \in Successors : Quorum(active[s])}) +
                 (IF Quorum(oldVotes) THEN 1 ELSE 0) <= 1
HistoricalPrefix == \A s \in Successors : \A v \in active[s] : s = cut /\ copied[s][v] = 2
NoStaleRead == ~served
OldSuffix == cut \in Successors => ~Quorum(oldVotes)

=========================================================================
