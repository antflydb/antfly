--------------------------- MODULE ReplicatedGroup ---------------------------
(*
  The contract Antfly's host code needs from a consensus engine, stated once
  so that models above consensus do not name Raft or QuePaxa.

  An engine provides an agreed, totally ordered log of decided entries.
  Agreement itself is a premise here; etcdraft.tla proves it for Raft and
  quepaxa/QuePaxaSlot.tla for one QuePaxa slot. On top of the log the host
  needs three things:

    1. Ownership. Background work (reconciliation, splits, merges, repairs,
       jobs) runs under exactly one owner at a time. An owner is defined by
       the log, not by a timer: the node of the last decided `grant` entry.
       Its generation is that entry's index.
         - Raft: the grant is the first entry a leader commits in its term
           (the term-start no-op); generation order is term order.
           (lib/raft/src/core/raft.zig; pkg/antfly/src/raft/leader_runtime.zig)
         - QuePaxa: the grant is an explicit command in the decided log
           (pkg/antfly/src/metadata/quepaxa_owner.zig, quepaxa_jobs.zig;
           QuePaxaJobOwner.tla models it). There is no leader to inherit.

    2. Owner-gated entries. An owner prepares work from its applied state and
       proposes a `work` entry stamped with its generation. The engine or the
       host must ensure such an entry takes effect only inside its own
       grant's interval. Two mechanisms exist:
         - Fence = "generation" (Raft): the entry can be decided only while
           no later grant has been decided. Raft provides this
           structurally: a deposed leader's uncommitted entries are
           overwritten, and committed ones precede the next term's first
           entry. Other entries (client commands) may interleave between
           prepare and publish.
         - Fence = "slot" (QuePaxa): the publication pins the exact slot after
           the prefix it was prepared on (QuePaxaJobOwner's PinSlot). Nothing
           may interleave.
         - Fence = "none" is the bug both prevent.

    3. Fresh reads. A read that starts after an entry was decided returns
       state that includes it (Raft ReadIndex; QuePaxa read barrier,
       QuePaxaRead.tla).

  Properties a model above the seam may assume:
    - OwnerOrdered: every effective work entry lies after its own grant and
      before the next grant, and came from that grant's node. Both fences
      give this.
    - PreparedOnCurrentState: the work entry immediately follows the prefix
      it was prepared on. Only Fence = "slot" gives this; a model that needs
      it is relying on QuePaxa's pin, not on anything Raft provides.
    - FreshRead.
*)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Nodes,
    MaxLen,     \* bound on the decided log
    Fence,      \* "generation" | "slot" | "none"
    BuggyServeEarly \* serve a read before applying its floor

ASSUME Fence \in {"generation", "slot", "none"}

VARIABLES
    log,        \* decided entries: [kind, node, gen, basis]
    applied,    \* per-node applied prefix length
    pending,    \* per-node prepared work: [gen, basis] or NoWork
    read,       \* one fresh read in progress: [node, floor] or NoRead
    staleServed \* a read was served below its floor (history variable)

vars == <<log, applied, pending, read, staleServed>>

NoWork == [gen |-> 0, basis |-> 0]
NoRead == [node |-> "none", floor |-> 0]

GrantsIn(k) == {i \in 1..k : log[i].kind = "grant"}
LastGrant(k) == IF GrantsIn(k) = {} THEN 0
                ELSE CHOOSE i \in GrantsIn(k) : \A j \in GrantsIn(k) : j <= i
Owner(k) == IF LastGrant(k) = 0 THEN "none" ELSE log[LastGrant(k)].node

Init ==
    /\ log = <<>>
    /\ applied = [n \in Nodes |-> 0]
    /\ pending = [n \in Nodes |-> NoWork]
    /\ read = NoRead
    /\ staleServed = FALSE

Decide(e) ==
    /\ Len(log) < MaxLen
    /\ log' = Append(log, e)
    /\ UNCHANGED <<applied, read, staleServed>>

(* Any node may ask to own: a Raft candidate winning an election, or a
   QuePaxa node proposing a grant. The decided order picks the winner. *)
Claim(n) ==
    /\ Decide([kind |-> "grant", node |-> n, gen |-> Len(log) + 1, basis |-> Len(log)])
    /\ UNCHANGED pending

(* A client command, routed through any node; which node does not matter. *)
Command ==
    /\ Decide([kind |-> "cmd", node |-> "client", gen |-> 0, basis |-> 0])
    /\ UNCHANGED pending

Apply(n) ==
    /\ applied[n] < Len(log)
    /\ applied' = [applied EXCEPT ![n] = @ + 1]
    /\ UNCHANGED <<log, pending, read, staleServed>>

(* A node that sees itself as owner in its applied state prepares work. *)
Prepare(n) ==
    /\ pending[n] = NoWork
    /\ Owner(applied[n]) = n
    /\ pending' = [pending EXCEPT ![n] = [gen |-> LastGrant(applied[n]), basis |-> applied[n]]]
    /\ UNCHANGED <<log, applied, read, staleServed>>

Admissible(w) ==
    CASE Fence = "generation" -> LastGrant(Len(log)) = w.gen
      [] Fence = "slot"       -> Len(log) = w.basis
      [] Fence = "none"       -> TRUE

Publish(n) ==
    /\ pending[n] # NoWork
    /\ Admissible(pending[n])
    /\ Decide([kind |-> "work", node |-> n, gen |-> pending[n].gen, basis |-> pending[n].basis])
    /\ pending' = [pending EXCEPT ![n] = NoWork]

(* A paused worker may drop prepared work at any time (crash, cancel, a
   failed conditional append). *)
Discard(n) ==
    /\ pending[n] # NoWork
    /\ pending' = [pending EXCEPT ![n] = NoWork]
    /\ UNCHANGED <<log, applied, read, staleServed>>

BeginRead(n) ==
    /\ read = NoRead
    /\ read' = [node |-> n, floor |-> Len(log)]
    /\ UNCHANGED <<log, applied, pending, staleServed>>

(* The read barrier: serve only once this node has applied the decided
   prefix that existed when the read began. *)
Serve ==
    /\ read # NoRead
    /\ BuggyServeEarly \/ applied[read.node] >= read.floor
    /\ staleServed' = (staleServed \/ applied[read.node] < read.floor)
    /\ read' = NoRead
    /\ UNCHANGED <<log, applied, pending>>

Next ==
    \/ Serve \/ Command
    \/ \E n \in Nodes : Claim(n) \/ Apply(n) \/ Prepare(n)
                        \/ Publish(n) \/ Discard(n) \/ BeginRead(n)

Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------
TypeOK ==
    /\ Len(log) <= MaxLen
    /\ \A n \in Nodes : applied[n] \in 0..Len(log)

OwnerOrdered ==
    \A i \in 1..Len(log) : log[i].kind = "work" =>
        /\ LastGrant(i - 1) = log[i].gen
        /\ log[i].node = Owner(i - 1)

PreparedOnCurrentState ==
    \A i \in 1..Len(log) : log[i].kind = "work" => log[i].basis = i - 1

(* Every read served reflected every entry decided before it began. *)
FreshRead == ~staleServed

=============================================================================
\* Copyright 2026 Antfly, Inc.
\* SPDX-License-Identifier: Apache-2.0
