--------------------------- MODULE QuePaxaRead ---------------------------
(*
   Fixed-configuration read barrier above a crash-fault agreement protocol.
   A chosen slot needs durable recorder votes from a write quorum. Agreement
   on its value is a premise. We model the index of that value and allow
   decisions, learner notifications and application to occur independently.
   Crashes may suppress any reply or notification. Every returning recorder
   retains its votes. Only responses to this invocation count in replies.
*)
EXTENDS Integers, FiniteSets

CONSTANTS Members, LastSlot, WriteQuorum, ReadQuorum
Slots == 1..LastSlot
MaxOf(s) == CHOOSE x \in s : \A y \in s : y <= x
Prefix(s) == MaxOf({i \in 0..LastSlot : (1..i) \subseteq s})

VARIABLES votes, chosen, learned, cursor, phase, floor, replies, target
vars == <<votes, chosen, learned, cursor, phase, floor, replies, target>>
Responders == {n \in Members : replies[n] >= 0}

Init ==
    /\ votes = [n \in Members |-> {}]
    /\ chosen = {} /\ learned = {} /\ cursor = 0
    /\ phase = "idle" /\ floor = 0
    /\ replies = [n \in Members |-> -1] /\ target = 0

Vote(n, i) ==
    /\ i \notin votes[n]
    /\ votes' = [votes EXCEPT ![n] = @ \cup {i}]
    /\ UNCHANGED <<chosen, learned, cursor, phase, floor, replies, target>>

Decide(i) ==
    /\ i \notin chosen
    /\ Cardinality({n \in Members : i \in votes[n]}) >= WriteQuorum
    /\ chosen' = chosen \cup {i}
    /\ UNCHANGED <<votes, learned, cursor, phase, floor, replies, target>>

Learn(i) ==
    /\ i \in chosen \ learned
    /\ learned' = learned \cup {i}
    /\ UNCHANGED <<votes, chosen, cursor, phase, floor, replies, target>>

Apply ==
    /\ cursor + 1 \in learned /\ cursor' = cursor + 1
    /\ UNCHANGED <<votes, chosen, learned, phase, floor, replies, target>>

BeginRead ==
    /\ phase = "idle" /\ phase' = "probing"
    /\ floor' = Prefix(chosen)
    /\ UNCHANGED <<votes, chosen, learned, cursor, replies, target>>

Probe(n) ==
    /\ phase = "probing" /\ n \notin Responders
    /\ replies' = [replies EXCEPT ![n] = MaxOf(votes[n] \cup {0})]
    /\ UNCHANGED <<votes, chosen, learned, cursor, phase, floor, target>>

Seal ==
    /\ phase = "probing" /\ Cardinality(Responders) >= ReadQuorum
    /\ target' = MaxOf({replies[n] : n \in Responders})
    /\ phase' = "applying"
    /\ UNCHANGED <<votes, chosen, learned, cursor, floor, replies>>

Return ==
    /\ phase = "applying" /\ cursor >= target /\ phase' = "done"
    /\ UNCHANGED <<votes, chosen, learned, cursor, floor, replies, target>>

Next ==
    \/ \E n \in Members, i \in Slots : Vote(n, i)
    \/ \E i \in Slots : Decide(i) \/ Learn(i)
    \/ \E n \in Members : Probe(n)
    \/ BeginRead \/ Apply \/ Seal \/ Return

Spec == Init /\ [][Next]_vars
QuorumCoversPrefix == phase \in {"applying", "done"} => target >= floor
FreshAppliedPrefix == phase = "done" => cursor >= floor /\ (1..cursor) \subseteq chosen

=========================================================================
