--------------------------- MODULE QuePaxaResult ---------------------------
(*
  Four agreed entries in one participant. The same prepare bytes at slots
  two and four have distinct request identities. Slot three releases the
  competing intent. The native store durably records successful mutations
  by slot. A rejected prepare leaves the intent and its native marker alone.
  The table delegate can skip an exact entry completed by a previous Ready
  in the same process. Its registered waiter retains the semantic result.
*)
EXTENDS Integers, Sequences
CONSTANTS KeepWaiter, SyncResults, ReadOriginal
Commands == <<"takeA", "takeB", "releaseA", "takeB">>
Expected == <<"ok", "conflict", "ok", "ok">>
VARIABLES owner, native, localSlot, waiter, journal, cursor, phase, reply
vars == <<owner, native, localSlot, waiter, journal, cursor, phase, reply>>

Init ==
    /\ owner = "free" /\ native = 0 /\ localSlot = 0 /\ waiter = "ok"
    /\ journal = <<>> /\ cursor = 0 /\ phase = "idle" /\ reply = <<0, "ok">>

Execute ==
    LET i == cursor + 1
        cmd == Commands[i]
        replay == i = native \/ i = localSlot
        accepted == cmd = "releaseA" \/ owner = "free"
    IN /\ phase = "idle" /\ i <= Len(Commands) /\ Len(journal) = cursor
       /\ waiter' = IF i = localSlot THEN waiter
                    ELSE IF i = native \/ accepted THEN "ok" ELSE "conflict"
       /\ native' = IF ~replay /\ accepted THEN i ELSE native
       /\ owner' = IF replay \/ ~accepted THEN owner
                   ELSE CASE cmd = "takeA" -> "A"
                          [] cmd = "takeB" -> "B"
                          [] OTHER -> "free"
       /\ localSlot' = i /\ phase' = "applied"
       /\ UNCHANGED <<journal, cursor, reply>>

RetryableFailure ==
    /\ phase = "applied" /\ phase' = "idle"
    /\ waiter' = IF KeepWaiter THEN waiter ELSE "ok"
    /\ UNCHANGED <<owner, native, localSlot, journal, cursor, reply>>

Write ==
    /\ phase = "applied" /\ phase' = "written"
    /\ UNCHANGED <<owner, native, localSlot, waiter, journal, cursor, reply>>

Sync ==
    /\ phase = "written" /\ phase' = "synced"
    /\ journal' = Append(journal, waiter)
    /\ UNCHANGED <<owner, native, localSlot, waiter, cursor, reply>>

Resume ==
    /\ phase = "idle" /\ Len(journal) = cursor + 1
    /\ phase' = "synced"
    /\ UNCHANGED <<owner, native, localSlot, waiter, journal, cursor, reply>>

Rename ==
    /\ phase = "synced" \/ (~SyncResults /\ phase = "written")
    /\ phase' = IF phase = "synced" THEN "renamed" ELSE "unsyncedRename"
    /\ UNCHANGED <<owner, native, localSlot, waiter, journal, cursor, reply>>

Publish ==
    /\ phase = "renamed" /\ cursor' = cursor + 1 /\ phase' = "idle"
    /\ UNCHANGED <<owner, native, localSlot, waiter, journal, reply>>

Crash ==
    /\ journal' \in (IF phase \in {"written", "unsyncedRename"}
                      THEN {journal, Append(journal, waiter)} ELSE {journal})
    /\ cursor' \in (IF phase \in {"renamed", "unsyncedRename"}
                     THEN {cursor, cursor + 1} ELSE {cursor})
    /\ phase' = "idle" /\ localSlot' = 0 /\ waiter' = "ok"
    /\ UNCHANGED <<owner, native, reply>>

Respond(i) ==
    /\ i <= Len(journal)
    /\ reply' = <<i, IF ReadOriginal THEN journal[i] ELSE "ok">>
    /\ UNCHANGED <<owner, native, localSlot, waiter, journal, cursor, phase>>

Next == Execute \/ RetryableFailure \/ Write \/ Sync \/ Resume \/ Rename
        \/ Publish \/ Crash \/ (\E i \in 1..cursor : Respond(i))
Spec == Init /\ [][Next]_vars
PublishedResult == cursor <= Len(journal) /\ \A i \in 1..Len(journal) : journal[i] = Expected[i]
ClientResult == reply[1] = 0 \/ reply[2] = Expected[reply[1]]
=============================================================================
