------------------------- MODULE QuePaxaJobOwner -------------------------
(*
   One fixed group with an agreed durable prefix. A worker keeps its grant
   across pauses and may authorize a publication at any already-known prefix.
   A successful handoff writes the next slot as its generation. A prepared
   publication may be delayed across arbitrarily many other appends, including
   a return to its original node. Crashes that preserve the log can discard
   or retain the worker's pending operation. Slot agreement and durable
   application are premises of this model.
*)
EXTENDS Integers, Sequences

CONSTANTS Nodes, LastSlot, PinSlot
VARIABLES log, grant, pending
vars == <<log, grant, pending>>

LastGrant(prefix) ==
    LET S == {i \in 1..prefix : log[i].kind = "grant"} \cup {0}
    IN CHOOSE i \in S : \A j \in S : i >= j

Entry(kind, node, generation) == [kind |-> kind, node |-> node, generation |-> generation]

Init ==
    /\ log = <<>>
    /\ grant = [n \in Nodes |-> 0]
    /\ pending = [n \in Nodes |-> -1]

Claim(n) ==
    /\ Len(log) < LastSlot
    /\ log' = Append(log, Entry("grant", n, Len(log) + 1))
    /\ UNCHANGED <<grant, pending>>

TakeGrant(n) ==
    LET g == LastGrant(Len(log))
    IN /\ g > 0 /\ log[g].node = n
       /\ pending[n] = -1
       /\ grant' = [grant EXCEPT ![n] = g]
       /\ UNCHANGED <<log, pending>>

Prepare(n, prefix) ==
    /\ grant[n] > 0 /\ LastGrant(prefix) = grant[n]
    /\ pending[n] = -1
    /\ pending' = [pending EXCEPT ![n] = prefix]
    /\ UNCHANGED <<grant, log>>

Publish(n) ==
    /\ Len(log) < LastSlot /\ pending[n] >= 0
    /\ (~PinSlot \/ pending[n] = Len(log))
    /\ log' = Append(log, Entry("publish", n, grant[n]))
    /\ pending' = [pending EXCEPT ![n] = -1]
    /\ UNCHANGED grant

Discard(n) ==
    /\ pending[n] >= 0
    /\ pending' = [pending EXCEPT ![n] = -1]
    /\ UNCHANGED <<grant, log>>

Next == \E n \in Nodes : Claim(n) \/ TakeGrant(n) \/ Publish(n) \/ Discard(n)
                        \/ (\E prefix \in 0..Len(log) : Prepare(n, prefix))

Spec == Init /\ [][Next]_vars

PublicationFenced ==
    \A i \in 1..Len(log) : log[i].kind = "publish" =>
        LET g == LastGrant(i - 1)
        IN g > 0 /\ log[i].node = log[g].node /\ log[i].generation = g

=========================================================================
