----------------------- MODULE QuePaxaReceiptWindow -----------------------
(* Model a shard whose request identity includes a catalog incarnation and
   the committed slot observed when the caller obtained its retry key.
   Ordered application, rather than the earlier ingress check, determines
   whether a delayed command can execute. The receipt window advances in
   committed slots, including ordinary writes.

   Single-slot agreement and durable preservation of the selected prefix
   across a voter replacement are premises. Seen is the specification's
   unpruned record of effects and is not an implementation table. *)
EXTENDS Integers, FiniteSets
CONSTANTS LastSlot, Window, Nonces, RecheckAtApply, PreserveLive

Incarnations == 1..2
Values == {"A", "B"}
Keys == [inc : Incarnations, issued : 0..LastSlot, nonce : Nonces]

VARIABLES incarnation, head, compactedAt, retained, seen, pending, duplicate
vars == <<incarnation, head, compactedAt, retained, seen, pending, duplicate>>

Init ==
    /\ incarnation = 1 /\ head = 0 /\ compactedAt = 0
    /\ retained = [key \in Keys |-> "absent"]
    /\ seen = [key \in Keys |-> "absent"]
    /\ pending = {} /\ duplicate = FALSE

Live(key) == key.inc = incarnation /\ key.issued <= head /\ head < key.issued + Window

ReceiptResult(table, key, value) ==
    IF key.inc # incarnation THEN "wrong-incarnation"
    ELSE IF key.issued > head THEN "future"
    ELSE IF ~Live(key) THEN "expired"
    ELSE IF table[key] = "absent" THEN "new"
    ELSE IF table[key] = value THEN "replay"
    ELSE "conflict"

Admit(key, value) ==
    /\ pending = {} /\ Live(key)
    /\ pending' = {[key |-> key, value |-> value]}
    /\ UNCHANGED <<incarnation, head, compactedAt, retained, seen, duplicate>>

Apply(request) ==
    /\ request \in pending
    /\ LET key == request.key
           mayExecute == head < LastSlot /\ key.inc = incarnation
                         /\ (IF RecheckAtApply
                             THEN ReceiptResult(retained, key, request.value) = "new"
                             ELSE retained[key] = "absent")
       IN IF mayExecute
          THEN /\ head' = head + 1
               /\ duplicate' = (duplicate \/ seen[key] # "absent")
               /\ seen' = [seen EXCEPT ![key] = request.value]
               /\ retained' = [retained EXCEPT ![key] = request.value]
          ELSE UNCHANGED <<head, retained, seen, duplicate>>
    /\ pending' = {}
    /\ UNCHANGED <<incarnation, compactedAt>>

OtherCommand ==
    /\ head < LastSlot /\ head' = head + 1
    /\ UNCHANGED <<incarnation, compactedAt, retained, seen, pending, duplicate>>

Compact ==
    /\ retained' = [key \in Keys |-> IF PreserveLive /\ Live(key) THEN retained[key] ELSE "absent"]
    /\ compactedAt' = head
    /\ UNCHANGED <<incarnation, head, seen, pending, duplicate>>

Crash ==
    /\ pending' \in {pending, {}}
    /\ UNCHANGED <<incarnation, head, compactedAt, retained, seen, duplicate>>

RestoreNewIncarnation ==
    /\ incarnation = 1 /\ incarnation' = 2 /\ head' = 0 /\ compactedAt' = 0
    /\ retained' = [key \in Keys |-> "absent"]
    /\ UNCHANGED <<seen, pending, duplicate>>

Next == (\E key \in Keys, value \in Values : Admit(key, value))
        \/ (\E request \in pending : Apply(request))
        \/ OtherCommand \/ Compact \/ Crash \/ RestoreNewIncarnation
Spec == Init /\ [][Next]_vars

ExactlyOnce == ~duplicate
ReceiptContract == \A key \in Keys, value \in Values :
    ReceiptResult(retained, key, value) = ReceiptResult(seen, key, value)
(* A compacted index holds only the live window. Each subsequent slot
   can add one receipt before the next compaction. *)
RetainedReceiptBound ==
    Cardinality({key \in Keys : retained[key] # "absent"}) <= Window + (head - compactedAt)
=============================================================================
