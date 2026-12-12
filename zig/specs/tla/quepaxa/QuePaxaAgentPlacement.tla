----------------------- MODULE QuePaxaAgentPlacement -----------------------
(*
   Two independent source metadata histories can use the same numeric group ID.
   Both hosts mount the same destination group and incarnation. A legacy source
   reservation may exist without confirming the destination. Local proofs can
   be observed at different times and forgotten on restart. A worker can retain
   a pending publication across those restarts. Consensus agreement, durable
   per-group application and identity-preserving recovery are premises.
*)
EXTENDS FiniteSets, Naturals

CONSTANTS Sources, NoSource, PinFirstSlot, VerifyDestination, FenceRaft
ASSUME NoSource \notin Sources

VARIABLES binding, reserved, raftRows, localSource, localDest, pending, published
vars == <<binding, reserved, raftRows, localSource, localDest, pending, published>>

Init ==
    /\ binding = NoSource
    /\ reserved = {} /\ raftRows = {}
    /\ localSource = {} /\ localDest = {} /\ pending = {} /\ published = {}

Bind(s) ==
    /\ ~PinFirstSlot \/ binding = NoSource
    /\ binding' = s
    /\ UNCHANGED <<reserved, raftRows, localSource, localDest, pending, published>>

Reserve(s) ==
    /\ s \notin raftRows
    /\ reserved' = reserved \cup {s}
    /\ UNCHANGED <<binding, raftRows, localSource, localDest, pending, published>>

ApplyRaftJob(s) ==
    /\ ~FenceRaft \/ s \notin reserved
    /\ raftRows' = raftRows \cup {s}
    /\ UNCHANGED <<binding, reserved, localSource, localDest, pending, published>>

ObserveSource(s) ==
    /\ s \in reserved
    /\ localSource' = localSource \cup {s}
    /\ UNCHANGED <<binding, reserved, raftRows, localDest, pending, published>>

ObserveDestination(s) ==
    /\ binding = s
    /\ localDest' = localDest \cup {s}
    /\ UNCHANGED <<binding, reserved, raftRows, localSource, pending, published>>

RestartHost(s) ==
    /\ localSource' = localSource \ {s}
    /\ localDest' = localDest \ {s}
    /\ UNCHANGED <<binding, reserved, raftRows, pending, published>>

Mounted(s) == s \in localSource /\ (~VerifyDestination \/ s \in localDest)

StartWork(s) ==
    /\ Mounted(s)
    /\ pending' = pending \cup {s}
    /\ UNCHANGED <<binding, reserved, raftRows, localSource, localDest, published>>

Publish(s) ==
    /\ s \in pending /\ Mounted(s)
    /\ published' = published \cup {s}
    /\ pending' = pending \ {s}
    /\ UNCHANGED <<binding, reserved, raftRows, localSource, localDest>>

Next ==
    \E s \in Sources : Bind(s) \/ Reserve(s) \/ ApplyRaftJob(s)
        \/ ObserveSource(s) \/ ObserveDestination(s) \/ RestartHost(s)
        \/ StartWork(s) \/ Publish(s)

Spec == Init /\ [][Next]_vars
PublicationAuthorized == \A s \in published : binding = s /\ s \in reserved
SingleSource == Cardinality(published) <= 1
RaftNamespaceFenced == reserved \intersect raftRows = {}
=============================================================================
