\* Copyright 2026 Antfly, Inc.
\* SPDX-License-Identifier: Apache-2.0

-------------------------- MODULE QuePaxaMaintenance --------------------------
(* Planned drains of an otherwise healthy, fixed voter set. Replies are
   sampled independently and can be counted after their source marks or
   unmounts. Starting a new attempt discards all prior replies. Unexpected
   crashes and topology changes are outside this maintenance invariant. *)
EXTENDS FiniteSets, Naturals, TLC

CONSTANTS Voters, ExcludePending
VARIABLES phase, replies

vars == <<phase, replies>>
Need == Cardinality(Voters) \div 2 + 1
Symmetry == Permutations(Voters)

Init ==
    /\ phase = [v \in Voters |-> "ready"]
    /\ replies = [v \in Voters |-> {}]

Start(v) ==
    /\ phase[v] = "ready"
    /\ phase' = [phase EXCEPT ![v] = "probing"]
    /\ UNCHANGED replies

Probe(v, peer) ==
    /\ phase[v] = "probing"
    /\ peer # v
    /\ peer \notin replies[v]
    /\ IF ExcludePending THEN phase[peer] = "ready" ELSE phase[peer] # "offline"
    /\ replies' = [replies EXCEPT ![v] = @ \cup {peer}]
    /\ UNCHANGED phase

Admit(v) ==
    /\ phase[v] = "probing"
    /\ Cardinality(replies[v]) >= Need
    /\ phase' = [phase EXCEPT ![v] = "admitted"]
    /\ replies' = [replies EXCEPT ![v] = {}]

Unmount(v) ==
    /\ phase[v] = "admitted"
    /\ phase' = [phase EXCEPT ![v] = "offline"]
    /\ UNCHANGED replies

ReopenOrDefer(v) ==
    /\ phase[v] \in {"offline", "probing"}
    /\ phase' = [phase EXCEPT ![v] = "ready"]
    /\ replies' = [replies EXCEPT ![v] = {}]

Next ==
    \E v \in Voters :
        Start(v) \/ (\E peer \in Voters : Probe(v, peer)) \/
        Admit(v) \/ Unmount(v) \/ ReopenOrDefer(v)

Spec == Init /\ [][Next]_vars

QuorumRetained ==
    Cardinality({v \in Voters : phase[v] \in {"ready", "probing"}}) >= Need
=============================================================================
