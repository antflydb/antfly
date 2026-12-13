----------------------- MODULE QuePaxaRaftHandoff -----------------------
(*
 Cold migration of a fixed Raft group. All voters start with the same
 applied prefix. Raft can still accept one more command. Its replication
 acknowledgements may be delayed past a voter's process stop. A local seal
 excludes the ordinary writer on restart and signs one (cut, destination)
 plan. Lost replies can be recovered from durable state. Each destination
 verifies seals before writing its manifest, then publishes a generation
 containing its snapshot, cursor and origin, before opening for requests.

 Raft log matching and snapshot integrity, unforgeable source receipts,
 exclusive local WAL ownership and a single provisioned source incarnation
 are assumptions. Two target identities model conflicting plans. A target
 represents a voter admitted to serve that plan; all peers run the same
 checks. State records only durable steps, so process crashes between them
 stutter. This checks safety, not availability of a partially sealed group.
*)
EXTENDS Naturals, FiniteSets
CONSTANTS Voters, Targets, CleanTail, AllSources, BindPlan, DurableSeal, CheckImage
VARIABLES accepted, applied, seals, delivered, manifest, image, serving
vars == <<accepted, applied, seals, delivered, manifest, image, serving>>
Plans == [cut : {0,1}, target : Targets]
Quorum(s) == 2 * Cardinality(s) > Cardinality(Voters)
Open == [cut |-> 2, target |-> CHOOSE t \in Targets : TRUE]
Sealed == {v \in Voters : seals[v] # Open}
Init ==
    /\ accepted = {} /\ applied = {}
    /\ seals = [v \in Voters |-> Open] /\ delivered = {}
    /\ manifest = {} /\ image = {} /\ serving = {}

Accept(v) ==
    /\ v \notin Sealed /\ accepted' = accepted \cup {v}
    /\ UNCHANGED <<applied, seals, delivered, manifest, image, serving>>

Apply(v) ==
    /\ v \in accepted /\ Quorum(accepted) /\ v \notin Sealed
    /\ applied' = applied \cup {v}
    /\ UNCHANGED <<accepted, seals, delivered, manifest, image, serving>>

Seal(v,p) ==
    /\ v \notin Sealed /\ (p.cut = 1) = (v \in applied)
    /\ (~CleanTail \/ (p.cut = 1) = (v \in accepted))
    /\ seals' = [seals EXCEPT ![v] = p]
    /\ UNCHANGED <<accepted, applied, delivered, manifest, image, serving>>

Deliver(v) ==
    /\ v \in Sealed /\ delivered' = delivered \cup {<<v,seals[v]>>}
    /\ UNCHANGED <<accepted, applied, seals, manifest, image, serving>>

RestartOld(v) ==
    /\ ~DurableSeal /\ v \in Sealed
    /\ seals' = [seals EXCEPT ![v] = Open]
    /\ UNCHANGED <<accepted, applied, delivered, manifest, image, serving>>

Witnesses(p) == {v \in Voters : \E s \in Plans :
    <<v,s>> \in delivered /\ s.cut = p.cut /\ (~BindPlan \/ s.target = p.target)}
WriteManifest(p) ==
    /\ IF AllSources THEN Witnesses(p) = Voters ELSE Quorum(Witnesses(p))
    /\ manifest' = manifest \cup {p}
    /\ UNCHANGED <<accepted, applied, seals, delivered, image, serving>>

PublishImage(p) ==
    /\ p \in manifest /\ image' = image \cup {p}
    /\ UNCHANGED <<accepted, applied, seals, delivered, manifest, serving>>
Mount(p) ==
    /\ p \in manifest /\ (~CheckImage \/ p \in image)
    /\ serving' = serving \cup {p}
    /\ UNCHANGED <<accepted, applied, seals, delivered, manifest, image>>

Next == (\E v \in Voters : Accept(v) \/ Apply(v) \/ Deliver(v) \/ RestartOld(v)
            \/ (\E p \in Plans : Seal(v,p)))
     \/ (\E p \in Plans : WriteManifest(p) \/ PublishImage(p) \/ Mount(p))
Spec == Init /\ [][Next]_vars
OldOwnersFenced == serving # {} => Sealed = Voters
OneDestination == Cardinality(serving) <= 1
PreservedPrefix == \A p \in serving : (p.cut = 1) = Quorum(accepted)
MountedImage == serving \subseteq image
=========================================================================
