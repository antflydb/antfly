--------------------------- MODULE QuePaxaToRaft ---------------------------
(*
 Cold return to Raft after QuePaxa has served writes. One client increment
 may be decided on the QuePaxa side. A terminal QuePaxa decision binds the
 cut and destination. This model abstracts single-slot agreement and stable
 quorum storage into Commit and Seal. A destination can install its manifest,
 snapshot and replay receipt in separate durable steps. A crash between
 those steps stutters. The destination may receive a retry of the original
 increment after mount. Prior Raft roots hold the zero image.

 Source and destination incarnations, image authentication and ordered
 application are assumptions. Destination names represent distinct Raft
 histories. Integer 0 means the increment is absent, and 1 means applied.
*)
EXTENDS Naturals, FiniteSets
CONSTANTS Destinations, BindDestination, BindImage, RequireImage, RequireReceipt, DurableSourceFence
VARIABLES decided, terminal, sourceFenced, manifest, image, receipt, mounted, value
vars == <<decided, terminal, sourceFenced, manifest, image, receipt, mounted, value>>
Plans == [target : Destinations, cut : 0..1]
None == [target |-> CHOOSE d \in Destinations : TRUE, cut |-> 2]
Init ==
    /\ decided = 0 /\ terminal = None /\ sourceFenced = FALSE
    /\ manifest = {} /\ image = {} /\ receipt = {} /\ mounted = {}
    /\ value = [d \in Destinations |-> 0]

Commit ==
    /\ decided = 0 /\ ~sourceFenced
    /\ decided' = 1
    /\ UNCHANGED <<terminal, sourceFenced, manifest, image, receipt, mounted, value>>

Seal(p) ==
    /\ terminal = None /\ p.cut = decided
    /\ terminal' = p /\ sourceFenced' = TRUE
    /\ UNCHANGED <<decided, manifest, image, receipt, mounted, value>>

ForgetFence ==
    /\ ~DurableSourceFence /\ sourceFenced
    /\ sourceFenced' = FALSE
    /\ UNCHANGED <<decided, terminal, manifest, image, receipt, mounted, value>>

Provision(d) ==
    /\ terminal # None
    /\ ~BindDestination \/ d = terminal.target
    /\ manifest' = manifest \cup {d}
    /\ UNCHANGED <<decided, terminal, sourceFenced, image, receipt, mounted, value>>

InstallImage(d,cut) ==
    /\ d \in manifest /\ d \notin image /\ d \notin mounted
    /\ ~BindImage \/ cut = terminal.cut
    /\ image' = image \cup {d} /\ value' = [value EXCEPT ![d] = cut]
    /\ UNCHANGED <<decided, terminal, sourceFenced, manifest, receipt, mounted>>

InstallReceipt(d) ==
    /\ d \in manifest /\ terminal.cut = 1
    /\ receipt' = receipt \cup {d}
    /\ UNCHANGED <<decided, terminal, sourceFenced, manifest, image, mounted, value>>

Mount(d) ==
    /\ d \in manifest
    /\ ~RequireImage \/ d \in image
    /\ ~RequireReceipt \/ terminal.cut = 0 \/ d \in receipt
    /\ mounted' = mounted \cup {d}
    /\ UNCHANGED <<decided, terminal, sourceFenced, manifest, image, receipt, value>>

Retry(d) ==
    /\ d \in mounted /\ d \notin receipt
    /\ value' = [value EXCEPT ![d] = @ + 1]
    /\ receipt' = receipt \cup {d}
    /\ UNCHANGED <<decided, terminal, sourceFenced, manifest, image, mounted>>

Next == Commit \/ ForgetFence \/ (\E p \in Plans : Seal(p))
    \/ (\E d \in Destinations : Provision(d) \/ InstallReceipt(d) \/ Mount(d) \/ Retry(d)
        \/ (\E cut \in 0..1 : InstallImage(d,cut)))
Spec == Init /\ [][Next]_vars
SingleDestination == Cardinality(mounted) <= 1
SourceFenced == mounted # {} => sourceFenced
MountedImage == mounted \subseteq image
PreservedEffect == \A d \in mounted : decided <= value[d] /\ value[d] <= 1
ReceiptPreserved == \A d \in mounted : terminal.cut = 1 => d \in receipt
=============================================================================
