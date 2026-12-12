------------------------ MODULE QuePaxaApplication ------------------------
(*
  A single local application of an agreed log of counter increments. Both
  storage destinations commit independently. The native destination records
  the slot and increments the counter in the same transaction. A receipt
  rename without directory sync may resolve to either name after restart.
  Quorum agreement and the durability of each individual store are premises.
*)
EXTENDS Integers

CONSTANTS LastSlot, Deduplicate, FinishLocal
VARIABLES chosen, raw, doc, count, receipt, phase, probe, view
vars == <<chosen, raw, doc, count, receipt, phase, probe, view>>

Init ==
    /\ chosen = 0 /\ raw = 0 /\ doc = 0 /\ count = 0 /\ receipt = 0
    /\ phase = "idle" /\ probe = -1 /\ view = <<0, 0, 0>>

Choose ==
    /\ chosen < LastSlot /\ chosen' = chosen + 1
    /\ UNCHANGED <<raw, doc, count, receipt, phase, probe, view>>

Project ==
    /\ phase = "idle" /\ receipt < chosen
    /\ raw' = receipt + 1 /\ phase' = "raw"
    /\ UNCHANGED <<chosen, doc, count, receipt, probe, view>>

Mutate ==
    /\ phase = "raw" /\ doc' = receipt + 1
    /\ count' = IF Deduplicate /\ doc = doc' THEN count ELSE count + 1
    /\ phase' = "document"
    /\ UNCHANGED <<chosen, raw, receipt, probe, view>>

Rename ==
    /\ phase = "document" /\ phase' = "renamed"
    /\ UNCHANGED <<chosen, raw, doc, count, receipt, probe, view>>

Sync ==
    /\ phase = "renamed" /\ receipt' = doc /\ phase' = "idle"
    /\ UNCHANGED <<chosen, raw, doc, count, probe, view>>

(* Recovery also models an apply error that releases the lock with an old
   receipt. A rename error fences the running instance until cold reopen. *)
Recover ==
    /\ phase # "idle"
    /\ receipt' \in (IF phase = "renamed" THEN {receipt, doc} ELSE {receipt})
    /\ phase' = "idle"
    /\ UNCHANGED <<chosen, raw, doc, count, probe, view>>

BeginRead ==
    /\ probe = -1 /\ probe' = chosen
    /\ UNCHANGED <<chosen, raw, doc, count, receipt, phase, view>>

Capture ==
    /\ phase = "idle" /\ probe >= 0 /\ receipt >= probe
    /\ (~FinishLocal \/ receipt = chosen)
    /\ view' = <<receipt, raw, doc>> /\ probe' = -1
    /\ UNCHANGED <<chosen, raw, doc, count, receipt, phase>>

Next == Choose \/ Project \/ Mutate \/ Rename \/ Sync \/ Recover \/ BeginRead \/ Capture
Spec == Init /\ [][Next]_vars
DurablePrefix == receipt <= doc /\ doc <= raw /\ raw <= chosen
ExactlyOnce == count = doc
ConsistentView == view[1] = view[2] /\ view[2] = view[3]
=========================================================================
