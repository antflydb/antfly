# QuePaxa

The goal is to replace Raft for Antfly's distributed metadata group and replicated data shards. The library implements agreement within an epoch, durable payload custody, recovery of an ordered command log, and transfer between voting configurations. The production servers can opt in to QuePaxa for both metadata and data. Raft remains the default.

QuePaxa will debut in the next Antfly release. See [replacement qualification](#replacement-qualification) for the first-release criteria.

Antfly's QuePaxa host adapters live in [src/quepaxa](../../pkg/antfly/src/quepaxa). The shared application, snapshot and cross-engine handoff contracts live in [src/replication](../../pkg/antfly/src/replication). [src/raft](../../pkg/antfly/src/raft) owns opening and staging Raft WALs, including staging a verified return from QuePaxa.

## Single-slot contract

`Slot(Value, voters)` implements the interval summary register and four-phase proposer from [Tennage et al., SOSP 2023, algorithms 3 and 4](https://bford.info/pub/os/quepaxa/quepaxa.pdf). The host supplies a stable ordered voter set for each configuration epoch. Voter zero has the first-round fast path. A different ordering requires a safely installed new configuration. The crash-fault model assumes authenticated, non-Byzantine peers. The host must check the authenticated sender against that configuration before passing its voter index to the core.

The slot key contains the group, configuration epoch and log index. The host must route replies to the proposer that originated the request. The proposer counts each voter once per step, selects a majority, and reuses its per-recorder priority on retry. A preferred proposer's initial value must be durably bound before its first send. Reopening the slot recovers that value even if the retried client request differs. All recorders persist a changed summary before replying. The ordered log supplies payload custody, decision persistence and contiguous-prefix delivery. The host schedules hedging, transports payloads and decisions, and connects the application state machine.

`WalStore` adapts this contract to Antfly's ordered WAL under one serialized owner per replica. It uses a dedicated WAL starting at LSN 1, with stable replica identity and a fixed value-ID width and voter count. Each frame includes a format version, group, configuration and slot. The underlying WAL supplies frame integrity. Before replying, the store requires the frame and its assigned LSN to be recoverable. On a persistent native WAL with synchronous commits, `appendSynced` uses the commit’s own durability boundary. With asynchronous commits it forces a sync. Adapters exposing only `append` and `sync` must complete both. An ambiguous write or sync failure stops the replica until recovery. Recovery checks every LSN before accepting requests. This first format replays the complete history into memory. Compaction and the format upgrade path must precede deployment.

The [first-round agreement model](../../specs/tla/QuePaxaRound.tla) follows two competing proposers at three recorders through the fast decision at step 4 and the slow decision at step 6. It includes delayed and repeated requests, different quorums, catch-up to a higher step and every relative ordering of the backup's three priorities. A second set of initial states starts immediately after a fast quorum and a crash before announcement. The preferred proposer restarts with a different client value, and messages issued before the crash can still arrive. TLC explored 653,356 distinct states across both scenarios and found agreement throughout. Changing `Need` to 1, `FastAll` to `FALSE`, or `RememberBinding` to `FALSE` produced conflicting decisions. The Zig contract test replays the changed-quorum restart against three reopened WAL stores. A second Zig contract forces two backups to disagree at step four. One decides at step six and loses its announcement. After all recorders reopen, a different majority recovers that decision at step six or step ten depending on reply order. For each of the three intersection voters, the test also copies the recovered recorder states and tries every ordered two-voter quorum at each step of a single backup’s recovery through step ten. Every branch decides the original value. A negative control that omits the step-seven carry decides the competing value. Agreement beyond bounded recovery schedules and liveness remain release gates.

The repeated-recovery test interrupts the first recovery proposer at each step from 6 through 10. One recorder saves its request before it stops. Another request arrives after a fresh proposer starts with a different client value. Across three choices of the original quorum intersection and all six ordered surviving pairs per step, each of the 90 schedules decides the original value. The test copies recorder state from the recovered history at each interruption. [Single-slot recovery tests](src/contracts.zig)

The packet-order tests drop and reorder requests and replies and reopen
voter WALs throughout each schedule. Each suite must reach at least the
decision step listed below. In the seven-voter suite, every fourth seed
retains the high broadcast rate used for smaller groups. The other seeds
give the network more opportunities to deliver requests and replies.

| Voters | Fixed seeds | Minimum deepest decision step | Majorities per seed | First recoveries | Second recoveries |
| --- | --- | --- | --- | --- | --- |
| 3 | 96 | 14 | 3 | 288 | 1,152 |
| 5 | 1,024 | 18 | 10 | 10,240 | 61,440 |
| 7 | 128 | 14 | 35 | 4,480 | 35,840 |

Every surviving majority gets an independent copy of its voters' WAL records
and must recover a submitted value. If any proposer already decided, every
recovery must return that value. Each branch loses the decision announcement
and all volatile state. A different proposer then starts from a majority
with just one recorder from the first recovery. Each possible overlapping
recorder is tried independently, including the original recovery proposer.

Each second recovery runs twice with identical random draws. One run has
no old traffic. The other delivers each surviving voter's highest-step
pending request from the original schedule, if available, before recording
its first new request. Both must preserve the first recovery decision, even
if the original schedule ended without a decision.
Disabling the previous-value carry after phase three produced conflicting
decisions in the five-voter schedule at seed 8.
[Single-slot recovery tests](src/contracts.zig)

The [slow-decision recovery model](../../specs/tla/QuePaxaSlowRecovery.tla)
starts with an unannounced durable decision at step six and follows two cold
backups through step fourteen. It uses fixed per-recorder priorities and
allows requests to arrive without their replies being counted. The model
drops issued requests once every recorder is past their step and the
originating proposer has stopped counting replies for it. Checking
`BeforeLastStep` separately produces a reachability witness. The Zig test
replays that schedule through reopened recorder WALs and decides the original
value at step fourteen. TLC checked 8,580,473 distinct states with agreement
throughout. Disabling the phase-three carry produced conflicting decisions.
Run the agreement check from `zig/` with
`make tla-check-quepaxa-slow-recovery`.

The [paired recovery check](../../specs/tla/QuePaxaSlowRecoveryPaired.cfg)
extends the horizon to step eighteen. After restart it delivers each
request and its reply together. Both backups can race and change majorities,
and requests from before the crash can still arrive. The step-fourteen
check above retains the broader message schedule. Checking `BeforeLastStep`
separately produced a trace in which the first backup stalls at step nine
and catches up to step twelve. The [WAL replay](src/contracts.zig) follows
that trace and decides the original value at step eighteen. TLC explored
3,323,797 distinct states to depth 53 without an agreement violation.
With `CarryPrevious = FALSE`, TLC found both values decided.
Run `make tla-check-quepaxa-slow-recovery-paired` from `zig/`.

The [independent draw check](../../specs/tla/QuePaxaSlowRecoveryDraws.cfg)
explores both priority ranks for each phase-zero delivery through step
fourteen. With paired delivery each proposer counts a recorder at most
once per step. This lets the model choose at delivery while preserving
the rule that a retransmission keeps its original draw. TLC checked
1,515,164 distinct states to depth 35. Disabling the phase-three carry
produced conflicting decisions. The [Zig replay](src/contracts.zig)
uses the step-fourteen witness with a tied draw at step eight and a
changed draw at step twelve. The bounds here cover two backup proposers,
three recorders and two draw ranks.
Run `make tla-check-quepaxa-slow-recovery-draws` from `zig/`.

The [delayed reply model](../../specs/tla/QuePaxaDelayedReply.tla) lets
the first of two cold backups hold one reply from any of three recorders
in any phase. The other backup can advance that recorder before delivery.
The waiting backup can count the old reply, count a retry with the same
draw, or advance on the other two voters. TLC checked agreement through
step 14 with two draw ranks, visiting 9,701,758 distinct states to depth
36. Disabling phase-three carry produced conflicting decisions at depth
14. The [WAL test](src/contracts.zig) reopens the recorder and delivers
its original step-nine reply and its step-twelve retry in both orders.
Both orders converge at step twelve and the original decision survives
through step eighteen. This covers one delayed reply at a time.
Run `make tla-check-quepaxa-delayed-reply` from `zig/`.

The [overlap configuration](../../specs/tla/QuePaxaDelayedReplyOverlap.cfg)
allows both backups to hold one reply each at steps nine and twelve.
Other steps pair requests with replies. A separate reachability check
found a step-nine reply and a step-twelve reply outstanding together at
depth 22. TLC checked agreement through step fourteen over 9,234,684
distinct states to depth 36. Disabling the phase-three carry produced
conflicting decisions at depth 14. The [WAL replay](src/contracts.zig)
races the step-nine reply against a retry while the other backup holds
a step-twelve reply, reopens the affected recorders and recovers the
original winner at step eighteen. Run
`make tla-check-quepaxa-delayed-overlap` from `zig/`.

The [later overlap configuration](../../specs/tla/QuePaxaDelayedReplyLater.cfg)
pairs deliveries until step thirteen, then allows either backup to hold
a reply at steps thirteen and sixteen. A reachability check found both
steps outstanding together at depth 33. TLC checked agreement through
step eighteen over 10,991,640 distinct states to depth 47. Disabling
the phase-three carry produced conflicting decisions at depth 14.
The [WAL replay](src/contracts.zig) reopens the recorders and races the
step-thirteen reply against its retry
in both delivery orders while the other backup holds a step-sixteen reply.
Both backups recover the original winner at step eighteen. Run
`make tla-check-quepaxa-delayed-later` from `zig/`.

The [lost reply model](../../specs/tla/QuePaxaRetryDraw.tla) adds a
phase-zero request whose recorder saves the vote before its reply is lost.
One such request can be outstanding at a time. The proposer can advance
on the other two replies or retry using the same draw. Through step
fourteen, TLC explored 3,239,300 distinct states to depth 36 with agreement
throughout. Disabling the phase-three carry produced conflicting decisions.
The [WAL replay](src/contracts.zig) reopens the recorder at step eight,
checks the retransmission and reply byte fields, ignores a late duplicate
and recovers the original decision. Run `make tla-check-quepaxa-retry-draw`
from `zig/`.

The [concurrent retry configuration](../../specs/tla/QuePaxaRetryDrawConcurrent.cfg)
allows each backup to lose one state-changing phase-zero reply at a time.
A backup retains its own draw until it counts that recorder or advances.
Through step fourteen, TLC explored 3,545,548 distinct states to depth 36
without finding conflicting decisions. Disabling the phase-three carry
produced both decisions. The corresponding WAL test loses two replies at
step eight, reopens each affected recorder, and advances one proposer while
the other's reply is outstanding. Both retries must match the original
requests and replies. The proposer that decides at step fourteen must return
the original winner. Run `make tla-check-quepaxa-retry-draw-concurrent`
from `zig/`.

The [later concurrent retry check](../../specs/tla/QuePaxaRetryDrawLater.cfg)
extends this bound through step 22. TLC visited 8,691,212 distinct
states to depth 58 without an agreement violation. With phase-three carry
disabled the same check found conflicting decisions. The WAL regressions
hold one lost reply per backup at step 12, reopen each recorder, check the
retried requests and replies, and deliver both late duplicates. One trace
decides the original winner at step 18. The other repeats the losses at
step 16 with different draw ranks, delivers the higher draw to a voter
first at step 17, and decides the original winner at step 22. This check
covers three voters, two backup proposers and two draw ranks. It leaves
unbounded agreement and liveness open.
Run `make tla-check-quepaxa-retry-draw-later` from `zig/`.

The [extended retry model](../../specs/tla/QuePaxaRetryDrawExtended.cfg)
checks the same two cold backups through step 26. TLC generated 130,206,195
states and visited 11,264,044 distinct states to depth 70 without finding
an agreement violation. A control run with `CarryPrevious = FALSE`
produced conflicting decisions after 83,217 distinct states. Run
`make tla-check-quepaxa-retry-draw-extended` from `zig/`.

The [all-phase retry model](../../specs/tla/QuePaxaRetryAllPhases.cfg)
allows each backup to lose one outstanding reply in any of the four
phases through step 18. A retransmission uses the original request even
if the recorder advanced. TLC generated 305,482,083 states and visited
26,424,200 distinct states to depth 49 without finding a disagreement.
Disabling phase-three carry produced conflicting decisions at depth 14.
The corresponding WAL test reopens the recorder before retrying, including
on the deciding quorum, and checks that a delayed duplicate has no effect.
Run `make tla-check-quepaxa-retry-all-phases` from `zig/`.

The [step 22 configuration](../../specs/tla/QuePaxaRetryAllPhasesLater.cfg)
extends the same all-phase search. TLC generated 440,359,779 states,
visited 38,096,892 distinct states and exhausted its queue at depth 61
without finding a disagreement. With carry disabled the same bound yielded
conflicting decisions at depth 14. This checks bounded agreement only.
Run `make tla-check-quepaxa-retry-all-phases-later` from `zig/`.

The [step 26 configuration](../../specs/tla/QuePaxaRetryAllPhasesExtended.cfg)
exhausted the queue at depth 73 after generating 575,237,475 states and
visiting 49,769,584 distinct states. TLC found no agreement violation
within this bound. Disabling carry produced conflicting decisions at
depth 14. Run `make tla-check-quepaxa-retry-all-phases-extended` from `zig/`.

A separate [WAL regression](src/contracts.zig) repeats one schedule for
64 consecutive rounds with lost replies, cold recorder reopens and late
duplicates. Both backups retry their exact requests. When contention ends,
the surviving proposer recovers the original decision at step 270.
This trace does not establish agreement for every schedule at that depth.

## Ordered log

The log supports windowed command IDs composed of an issuing prefix index and
a nonce. The caller must bind the ID to the group's incarnation. A command
can execute once in the next 1,048,576 slots after issuance. A retry lookup
requires a quorum-confirmed prefix. Once the last eligible slot is committed,
the lookup returns an expiry error even after the in-memory index evicts the
ID. Windowed IDs have their own digest and WAL frame so existing opaque IDs
with the same bits retain their receipts. Once the installed checkpoint
covers both the decision and the expiry boundary, compaction can discard
the nonce and command bytes. The authenticated record retains the issuing
index and decision digest for prefix verification and voter catch-up.

Each voter keeps one copy of the full decision digest in a paged payload
index. Dense and out-of-order decisions refer to that copy by a local
32-bit position. Lookup compares the full digest. Rehydrating a payload
preserves its position, including references from out-of-order decisions.
The voter reserves index capacity before appending to the WAL. Replay and
compaction rebuild the positions independently, so snapshots and peer
messages never depend on another voter's allocation order.

Application result compaction replaces expired windowed outcomes before the
checkpoint boundary with an expiry marker. Snapshots preserve that marker
and validate its eligibility against the committed history and snapshot cut.
A lookup of a retired outcome returns the expiry error. Opaque outcomes and
the outcome at the checkpoint boundary remain available from the archive.
The archive stores a compact per-block expiry bitmap and allocates
result codes only for retained rejections. It retains each slot's decision
digest to verify the committed prefix.
The compaction fixture uses the real log at the retry boundary and restores
the snapshot against a reopened compacted voter. It checks that the
expired result is retired, a live rejection keeps its original effect
flag, and an opaque receipt with the same request bits stays readable.
Compaction that captures a local snapshot also omits the expired results
from the transferable checkpoint on the same pass. Mounted compaction
uses the private rewritten log to make that decision while the source
voter continues applying writes.
On a grouped-append WAL, a follower can persist a predecessor's decision
and the next vote in one durability barrier when their windowed IDs differ.
If both carry the same ID, the follower learns the predecessor before
validating the next vote against its receipt.
The mounted table write queue accepts an authenticated, incarnation-scoped
windowed key and returns the durable result for the matching admitted batch.
The internal `batch-windowed-v1` endpoint carries the group and incarnation
to the destination and reports expired keys as a terminal retry error.

For a single-shard document batch, send `POST /tables/{table}/batch` with a
JSON body and `Idempotency-Key: issue:{group}`. A gateway uses the current
QuePaxa roster to obtain a key from a voter. The response contains a signed
`idempotency_key` and the issuance request performs no mutation. Use the
returned key in the `Idempotency-Key` header on the write and every retry. The public handler
binds the token to the table and credential. An expired key returns HTTP
410. Existing group-and-client-key headers keep their original semantics.

Paired agent backups stream the pinned catalog, job projection and command
history into one private file. The authenticated trailer carries the two
projection lengths. The writer checks the remaining byte budget at each
stage and publishes only after sync. Metadata shutdown signals cancellation
to the backup worker. WAL replay and history export poll that signal, and a
final check after file sync prevents publication if cancellation arrived
during the sync. Readers also accept the earlier
header-length layouts. Each projection still needs space for its validated
rows during encoding.

The paired agent backup's command-history export preserves opaque,
slot-bound, and windowed identities. The restore path recomputes the
original digest for each slot and compares the recovered prefix to the
authenticated backup cut. The command-history export requires an
uncompacted initial voting configuration.

`ReplicaLog(voters, Wal)` stores the command bytes, recorder transitions and learned decisions in one dedicated replica WAL. Provision a fresh replica with `create` and use `recover` on restart. Its first record binds the group, configuration epoch, local node and ordered voter list. A different voter ordering fails recovery. Groups with application ID zero retain the original QPL1 manifest and peer authentication. An explicitly provisioned application writes a QPL2 manifest containing its protocol ID. Its peer key is derived from the shared key, group, epoch, ordered voter set and application ID. A mismatched replica fails WAL recovery or HTTP authentication before taking part in the group.

Commands carry a client-supplied, group-scoped 128-bit request ID. The SHA-256 value covers that ID and the exact command bytes. `retain` verifies and persists content before a vote. A replica missing a payload returns `MissingPayload` so the host can fetch it from a peer. `receive` persists the local quorum decision before returning it. `catchUp` validates the sending member, slot identity and content before installing a remote decision.

`receipt` reports the first index of an exact request only after all earlier slots have decisions. `applyOne` resumes at the application sink's durable index. Each entry records whether to execute, consume a duplicate, or reject reuse of a request ID with different content. The sink must durably complete the state change and any cached client result before advancing the applied index. When the outputs span transactions, each destination must tolerate replay at the original group, epoch and index. The log stores payloads on disk and retains their locations, per-slot decisions and request history in memory.

## Membership changes

Provision an epoch-one group with `Config.ordered_membership = true` to enable membership changes. Its QPL3 manifest and peer key bind the protocol, group, epoch, application, ordered voters and parent history. Existing QPL1 and QPL2 groups use their original formats. A live conversion from those formats requires a separate cutover.

`QuePaxaPeer.reconfigure(next_members, ...)` proposes a terminal entry naming the ordered voters of the next epoch. Terminal entries have a separate BLAKE3 identifier and WAL record type. All 128-bit client request IDs, including zero, retain their existing meaning. Each recorder requires a committed predecessor before voting, and a replica that learns the terminal entry refuses later slots. A lagging recorder asks for its first missing decision. The proposer supplies up to its configured number of prefix entries per vote attempt. A failed proposal can therefore make durable catch-up progress. Across competing changes, one terminal entry can win. Retrying its membership returns the original index. Fresh reads on the old configuration must recover the terminal decision or fail. This follows the stop-sign approach to reconfiguration described by Lamport, Malkhi and Zhou. [Reconfiguring a State Machine](https://www.microsoft.com/en-us/research/publication/reconfiguring-a-state-machine/)

A member of the named successor calls `ReplicaLog.installSuccessor` with a private WAL and either a serialized local predecessor or an authenticated `QuePaxaPeer.HandoffClient`. The host provisions the predecessor group, epoch, donor address and a receiver-specific read-only key from `Config.handoffKey`. The donor serves history only after learning the terminal entry and checking the receiver against it. The successor verifies the exact roster and copies ordered decisions, original epochs and command bytes. A SHA-256 chain binds the imported prefix to the authenticated terminal index and digest in its manifest. The transfer keeps one payload at a time in transit. Each voter syncs its activation record before serving. A failed transfer resumes from its durable prefix with any sealed donor from that history. `recoverInstalled` can reopen a fully installed voter using its local WAL and configured identity after all predecessor nodes have stopped.

Replay retains request receipts and slot numbers across epochs. Application consumes each terminal entry as a no-op at its original epoch and index. Metadata job grants acquired at or before the inherited cut expire. The successor must commit a fresh grant before a worker can publish, including on a retained member with an existing metadata projection.

The [cold successor test](src/contracts.zig) drives 132 epochs with only a majority online in three-, five- and seven-voter configurations. Each new majority installs from separate cold donors. Successive visits to the same roster alternate between majorities that share one voter. On alternate visits a backup proposer must decide both an edit and the terminal seal while the preferred proposer is offline. The sequence includes disjoint replacements, overlapping replacements and reuse of an earlier roster. It checks receipt conflicts, original slot epochs, sealed donors and rejection of delayed vote requests and replies from every earlier use of the roster before any WAL append. A seal at slot 256 crosses the decision-page and hash-anchor boundary. The final cold majority verifies that anchor and rebuilds the full 264-slot hash from a pinned prefix proof. This deterministic history complements the per-record crash tests. It does not model all concurrent reconfiguration schedules.

The compacted variant runs the same rosters with a distinct plan for
each seal. Every new voter opens a snapshot through the prior edit and
must replay the terminal seal before serving reads. The test checks that
every inherited edit requires the snapshot to read its payload while its
receipt still resolves to the original slot. Each new majority recovers
from the preceding majority's WALs, including previously compacted donors.

For catalog-driven transitions, a planned seal also commits the digest of
the ordered predecessor and successor physical-root assignments. The
proposer checks support from a live quorum before issuing this terminal
record, so one offline voter can be replaced. Data-replica enrollment checks
the catalog plan against the ordered physical-root assignment, derives the
next epoch, and checks the reserved plan digest and authorized sealed prefix
before importing history. A cold open checks the plan digest in the retained
terminal decision before exposing replica routes, even with the donor offline.
The data-replica host can stage the WAL and apply the sealed prefix while
the predecessor still serves that history. The staged replica exposes no
peer or table route and cannot start its follower. Route publication is a
separate step for the placement controller.

The QuePaxa metadata catalog reserves the first plan for an initial
placement's predecessor epoch. It checks the current placement and the
successor stores' registered physical roots in the same transaction as the
reservation. Retries return the original digest, and a conflicting plan is
rejected. The reservation survives metadata replay and snapshot restore.
The internal catalog calls `reserve_quepaxa_successor` and
`quepaxa_successor_plan` require both service authentication and a
body-bound administrative grant.

A staged voter can sign readiness once it has verified the plan and
durably applied the sealed cut. The catalog accepts receipts from a
majority of distinct enrolled successor roots for exactly one cut per
reservation. A repeated submission for that cut returns the committed
result. Catalog snapshot restore verifies the recorded receipts against the
reservation. The internal calls
`record_quepaxa_successor_readiness` and `quepaxa_successor_ready_cut`
require a body-bound administrative grant. The separate
`activate_quepaxa_successor` call rechecks the recorded cut, the current
predecessor placement, and the target roots. It commits the first successor
roster and its activation together. Data servers reconcile the changed
placement against a linearizable catalog read and reopen an already staged
epoch directory. A voter that has never been admitted to the active epoch
can import the sealed predecessor prefix from a serving successor. Its
history-transfer key authorizes only that cut. It then follows the current
configuration for later entries. Loss of an admitted voter's WAL leaves
that voter unavailable.
The internal data-server route
`/internal/v1/groups/{group}/tables/{table}/quepaxa-successor` seals a
reserved predecessor or stages a named successor from the sealed cut.
Both actions require service authentication, a body-bound administrative
grant, and an `X-Antfly-Timeout-Ms` request deadline. Staging a retained voter drains its old
application route, keeps its history route available, and preserves the
applied cursor and application results. A new voter imports and applies
the sealed history. The stage response is the physical root's signed
readiness receipt. The reconciler finishes a staging pass across the roster
before activating a majority. It retries explicit provisioning-lock contention
with bounded backoff. An unavailable minority can still catch up after activation.

The [distributed recovery suite](../../e2e/antfly/test_backup_restore.py)
replaces voters after a restore and a split. In the serial drain scenario,
each spare joins before its drain is requested. The continuous repair worker
acts on committed shutdown state without scheduling a global rebalance that
could consume the next spare. Explicit reallocation remains available. Once all
original voters and one successor are offline, the two remaining successors
must serve strong reads and return the original receipts for both an opaque
key and a server-issued windowed key. Reusing either key with different
contents must fail, and a later update to the same row must survive.
The test then crashes both successors and reopens only those two disks.
It checks the restored rows, repeats both replay and conflict checks,
verifies the later update survived, and commits a new write.

Voter replacement reconstructs a published restore's identity from the
job and checks the destination catalog incarnation at admission and
snapshot recovery. Backup restores bind an artifact descriptor. SQL
`TRUNCATE` binds an empty generation to the predecessor table, shard and
range. `CREATE TABLE AS SELECT` and materialized views bind a sealed query
capture. For a transaction that retained two images, only the current
image can authorize replacement. Native loss recovery and schema-only
snapshots have separate origin proofs and remain ineligible for this handoff.

The [relational drain test](../../e2e/antfly/test_relational_integrity_recovery.py)
writes before and after publication, replaces a voter, restarts the
catalog and forces reads and a new write through a quorum that includes
the replacement. It checks that the first row survives a copy and stays
absent after truncation. The refresh case checks that the public view ID
survives a backing table change and that later source writes stay invisible
until the next refresh.

A backup coordinator can run on a gateway without a local shard. It sends
checkpoint pin and cleanup requests to the capture node recorded at admission.
If the seal reply is lost, the coordinator retries once against the same node
with the same fence and deadline. A lost export reply leaves the attempt
reserved for reconciliation. The [backup fault tests](../../e2e/antfly/test_online_merge_recovery.py)
check both outcomes for portable and native backups on Raft and QuePaxa.
They also drop the successful release reply and verify that the original
owner durably recorded the handle digest and removed the pinned directory.
A separate case kills the backup coordinator before the release reaches
the owner. A surviving server resumes cleanup from the catalog, leaving
the committed manifest unchanged and recording the release only on the
original capture node.

A newly placed shard may accept a document write before its topology
reader is available. The [backup coordinator](../../pkg/antfly/src/api/backup_cohort_driver.zig)
retains the original fence, owner cursor and deadline while freeze admission
waits for that reader. A temporary read failure while polling drain status
keeps the same phase. An unknown commit outcome still interrupts preparation.
The [public restore test](../../e2e/antfly/test_system_catalog.py) exercises
immediate backup after a write and verifies destination identity and replay.

A crash before seal delivery leaves the shard frozen. The test requires a
write to report an integrity topology conflict before it simulates reservation
expiry. The surviving coordinator must cancel the freeze and record a
tombstone on the capture node even though no pin was created. The same write
must then commit and appear in a strong read.

Another case kills the coordinator after shard export and before aggregate
publication. The fixture simulates expiration of the cluster reservation
and then the table writer lease. Cleanup must preserve the pin and exported
bytes while the writer lease is live. After both expire it must retire the
pin and remove the unpublished artifact. When an attempt marker disappears,
recovery rechecks the aggregate manifest on local and remote repositories.
An oversized remote record or a read error prevents cancellation.

The shared host enrollment binds a fresh disk to an independently authorized
successor configuration and sealed predecessor cut. Its directory claim and
WAL encode that same identity. The host may reopen an activated successor WAL
with the donor offline, resume application replay from its durable checkpoint,
and publish readiness once the checkpoint reaches the inherited cut.
The data-replica host checks the successor configuration against the assigned
table, ordered voters, and local physical root. It resumes bounded
application replay through the inherited cut before mounting the peer and
table routes together. The data-server root retains an epoch-specific
admission marker so a later lost WAL cannot trigger another predecessor import.

This protocol pauses new writes between the terminal decision and activation of a successor majority. A fresh data voter can install the full sealed history or use an authenticated native application snapshot. Snapshot-backed staging retains decision identities, request fingerprints, and the replay suffix. The voter stays fenced until the installed application checkpoint matches the snapshot's prefix. Peer transfer bounds each chunk by the frame budget and streams up to 16 GiB per handoff package. The receiver can retry with the earlier 1 GiB or 256 MiB limits before accepting the first chunk.

Before draining a voter for a restored shard or a shard with a foreign key
reservation, configure protected snapshot transfer on the data voters and
the replacement. Supply `ANTFLY_QUEPAXA_DATA_SNAPSHOT_KEYRING` and a common
`ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE`. The predecessor checks that a retained
majority supports the generation transfer before issuing an irreversible
seal. An unconfigured voter cannot count toward that majority. Keep the
old voters online until the drain reports `safe_to_terminate`.

Learner pre-copy and sealed successor transfer can resume from a synced
offset after interruption. The learner keeps one partial file per local
replica. A changed plan or checkpoint index invalidates its saved offset.
Sealed transfer also binds progress to the cut hash. A donor serving a
different image restarts the transfer at byte zero. Both paths authenticate
the completed package and verify its cut before publication. A learner
still needs confirmation of its prefix against sealed history before the
successor can adopt its checkpoint.

The stripped Debug build passed both hosted learner replacement scenarios
on December 20, 2026. The first recovered the original receipt and a new
write after donor loss. The second activated the successor while the
learner was offline and recovered both writes on its return. A separate
transport test interrupted a copy, reopened the partial file, and verified
that only the same plan and index could reuse its offset.

When a compacted voter retires, the data host publishes a sealed read-only archive before reclaiming its replica WAL. Once the archive verifies and the old WAL is fenced, the host releases redundant links to its verified snapshot package from the retired root. On cold start, the host takes the archive publication lock and removes staging directories left by interrupted publications. The host retains a published archive through its immediate successor epoch. It only reclaims that archive after a linearizable read in the same catalog incarnation confirms the next activation. The catalog records that activation after a majority of the new voter set attests to the sealed cut. The host renames the archive durably, drains its peer route, and resumes any interrupted deletion on restart. A fresh voter can also recover inherited history from an active successor that retains the snapshot. Keep a donor for the sealed cut available until a successor majority has installed it durably. A surviving old majority can recover a chosen terminal entry whose proposer crashed before announcing it. [Hosted replacement trials](../../bench/consensus/README.md#quepaxa-voter-replacement) measure the public write interruption during automatic replacement and verify cold recovery after restoring an admitted voter's original WAL. A compacted predecessor advertises its checkpoint boundary, and successor staging requests bounded pages of authenticated history through the sealed cut. For a reserved placement change, the metadata worker can copy a checkpoint to a new voter root while the predecessor serves writes. The copy stays outside the voter WAL until the destination checks its prefix against the sealed history. Download authorization belongs to the running donor. A cold donor deletes its expired source package and any partial export. The destination keeps its completed copy for sealed staging. If pre-copy is unavailable, staging can still use a sealed donor.

`ReplicaLog.writeCompactedVoter` prepares a private WAL for the same ordered
voter and epoch. It keeps request receipts, the replay suffix, any available
command at the snapshot cut, unresolved recorder transitions, and payloads
already retained for other voters. An authenticated completion record covers
every staged frame. Recovery checks the committed cut and requires a durable
application checkpoint before accepting new votes. Old slots retain their
decisions and reject delayed proposals. Shard work ownership verifies the
projection's claim against its original decision digest, request, and epoch.
That check survives compaction of the claim's payload. Fingerprint-aware archives
authenticate whether each pruned command carried a logical retry fingerprint.
The absence record saves 33 bytes per such command and requires no entry in
the in-memory fingerprint array. Each archived fingerprint occupies one
32-byte array entry referenced by its existing payload entry. Rehydrating
command bytes preserves the original fingerprint or authenticated absence.
Readers accept the earlier zero-filled absence records. Exact request IDs
and their original decisions remain available through the compacted history.
For an ordered voter, the retry index stores the first slot for a request.
The lookup compares the entire request key against the payload metadata
already resident at that slot. WAL replay rebuilds the index, including
decisions inherited from predecessor epochs.

An active successor advertises the compaction boundary of its inherited
history. A retained voter that missed sealing can install the successor's
authenticated checkpoint before replaying that history, including when
its predecessor projection stopped before the checkpoint cut.

Ordinary data batches without a caller-provided idempotency key can use a
slot-bound command. The command digest includes the position and an invocation
nonce, so independent identical batches remain distinct. Voters reject the same
scoped command in another slot and compaction preserves its original position
and outcome without adding a reusable request key to the lookup index.

The same rule covers physical and logical closes on a statement timeline,
all routed mutations without a client identity, worker publications and
internal maintenance of installed policies. Closing an idle timeline advances the durable prefix
without issuing a new retry key. The log retains the evidence needed to
verify a specific position. This bounds the lookup cost for these operations
but does not impose an expiry on caller-provided keys.

Identified API requests continue to use their durable logical keys. The
public batch key is scoped to the authenticated principal and shard group.
For that group and catalog incarnation, a retry of the original batch
recovers its result, and reuse for different contents conflicts. Compaction
and voter replacement preserve this evidence. An opaque caller-chosen key
has no expiry. For bounded retries, the [server-issued key](#ordered-log)
binds its validity to an ordered slot range. Voters reject expired keys
before execution, including after a cold restart.

The job voter group recovers claims, source grants, conditional writes
and deletions from its replicated job projection. It binds these internal
commands to their positions, including when ownership returns to the
original node. The data group does the same for timeline drains and
installation and for decoder barriers. A keyed transaction recovery command
retains its deterministic request ID.

Hosted data workers also bind private split imports, restore staging, hidden
foreign-key child mutations, schema publication, and retired merge source
release to their executing slots. Their callers recover from the durable
progress or ownership state. Changefeed controls look up their typed result
at the original ordered position. Shard work claims still recover the exact
assignment from the projection and verify its decision after compaction.

The hosted metadata catalog also uses slot-bound proposals for journaled
SQL catalog mutations, native index changes, extension lifecycle, authorization,
sequence DDL and counters, named types, casts, and routines. Their catalog
journals record exact outcomes under the original operation identities.
The metadata server verifies the executing slot and prefix before reading the
applied journal. The journal holds the retry key and its admission window
controls which operations can still be observed.

Cast and routine snapshots require a capability check even when the
lookup finds no custom cast. By default, all voters must prove support.
To keep these reads available on a cold majority, follow the
[ranked SQL activation procedure](../../../docs/design/tenant-placement-controller.md#replicated-ranked-sql-activation)
while all voters are online. The [shared SQL catalog test](../../e2e/antfly/test_system_catalog.py)
checks the original cast, named types, and DDL receipts on two reopened
voters without reactivation. A separate test leaves the default policy in
place and requires SQLSTATE `53300` until the missing voter returns.

The logical publication and connected subscription coordinators use the
committed catalog work assignment. Catalog mutations recheck that assignment
when accepting worker effects. QuePaxa data owners sign publication capture,
collection, and subscription receipts against their certified applied prefix.
New replicated subscription targets derive a shared custody identity from the
committed target. Each data voter still signs with its own enrolled root, and
each new event must match the exact marker retained for the previous event.
The metadata and data decoder barriers gate the new receipt and custody
formats.

The matched public SQL suite exercises empty and table-backed publications,
relation writes, and catalog receipts across a cold restart. The connected
subscription case uses a PostgreSQL publisher to check initial copy,
streamed writes, recovery after cold metadata and data majorities, and
upstream slot cleanup. With Antfly authentication enabled, the recovered worker
checks the retained credential against its original issuer's live user store.
New upstream work pauses while that issuer is unavailable. Run the authenticated
case with `ANTFLY_E2E_PG_PASSWORD_AUTH=1` and a PostgreSQL test DSN that uses
password authentication.
[Distributed catalog tests](../../e2e/antfly/test_system_catalog.py)

When the compacted cut contains a decision for a slot, the voter drops bytes
it held for other proposals bound to that slot. Catch-up from a donor
checkpoint uses the donor's verified decisions to make the same check.
Payloads held for unresolved slots remain available to their recorders.
After compaction, a voter rejects delayed payloads for losing proposals in
that cut. A proposer that observes a locally learned decision finishes from
the verified history without sending another vote round.

For a slot-bound command covered by the voter's snapshot, the compacted WAL
packs the nonce and digest into a 44-byte frame. Recovery derives the slot
from its position in the history and requires the authenticated completion
record before opening the voter. Current readers also open the earlier
two-frame representation. Reopening a disk generation that contains packed
frames requires a reader that supports them.

When voter compaction discards an identified command's payload in the current
epoch, it packs the request ID and decision digest into one 52-byte frame.
A retained logical fingerprint brings the frame to 84 bytes. The previous
representation used 128 and 161 bytes across the identity and decision frames.
Compacted voter recovery authenticates the whole prefix before exposing
the receipt. Transfer between voters carries the same receipt fields.

Compacted successors store each inherited request ID and decision digest in
one record. The record carries a MAC bound to its slot, epoch, and handoff
manifest so a voter can safely resume importing an interrupted prefix.
The inherited record uses 84 bytes, or 116 with a logical fingerprint.
The previous identity and decision frames used 136 and 169 bytes together.

The data host can stage and verify a WAL and native snapshot for an offline
single voter under its replica-root lock. It syncs both before replacing the
generation pointer. Restart verifies the selected generation and its application
checkpoint before publishing the peer and table routes. Startup fails closed
when the selected generation is incomplete or missing. Live and cold retirement
use that same selection to archive the sealed history and native snapshot.
Live compaction pins the local durable applied checkpoint. The rewrite keeps
the committed tail and outstanding votes beyond that cut. Publication still
requires fresh placement admission and a surviving maintenance quorum.
If snapshot capture finds an index mismatch while a committed entry is still
unapplied, the next durable application checkpoint can wake the retry before
its usual cooldown expires.
For a compacted archive, publication, cold recovery, and WAL reclamation
authenticate the package and check its retained receipts against the WAL
using bounded reads.
The archive verifies the sealed cut before reclaiming the selected journal.
The generation pointer continues to fence the root after reclamation.
Normal startup settles the selected pointer and verifies the WAL, snapshot,
and application cursor before reclaiming superseded WAL directories. An
incomplete selected generation leaves the prior generation on disk.
The [WAL recovery test](../../bench/consensus/wal_recovery_test.zig) injects
a full disk at each publication sync. The first four failures leave the old
selector visible. If the final directory sync fails after replacement, the
new selector may already be visible. The test reopens that WAL, checks both
write receipts and verifies that a failed cleanup barrier preserves the old
generations. This exercises reported sync errors. Physical power interruption
still needs separate qualification.

Live catalog compaction and snapshot catch-up can discard their private
generation if staging fails before the selector rename starts. The old
WAL remains authoritative. Once the rename has been attempted, any error
during publication or projection installation fences the voter and keeps
both generations for recovery. The [metadata HTTP test](../../bench/consensus/metadata_replication_test.zig)
injects a capacity failure while syncing the temporary selector, then
creates another table and retries compaction without restarting the voter.

`ReplicaLog.writeCaughtUpVoter` stages the committed prefix covered by a newer
snapshot from an authenticated voter in the same ordered configuration. It
checks the recipient's overlapping history, preserves payloads it holds outside
the imported history, and writes the staged WAL at its identity. The snapshot
covers every slot the recipient could have voted on. Donor recorder state is
outside the stream. Voters advertise the verified native image selected by
their compacted WAL. The HTTP client uses the current configuration key and
binds the history and snapshot chunks to the offered cut. The receiving voter
verifies the image and durable outcomes against the staged WAL before voting.
The data host can select a verified snapshot and replacement WAL while the
recipient is offline. It leaves the existing projection untouched before
publication. Startup resumes installation from the selected generation even
if the donor has stopped, publishes the application cursor and outcomes
after native installation, and admits voting only after both agree with the
WAL. When a scheduled follower requests a pruned entry, the donor can send an
authenticated snapshot hint. Other followers can still advance the local
prefix. Placement reconciliation checks current admission and probes the donor
again before taking the lagging voter offline. Each data host stages at most
one repair in the background while reconciliation continues. A later
reconciliation round rechecks the placement version and catalog incarnation
before selecting the replacement WAL. The host reopens the voter through
normal startup, which installs the selected native image and resolves any
ambiguous selection. Staging authenticates the downloaded file and verifies
the embedded receipts against the WAL in bounded reads. A cold reopen after a
completed installation authenticates the same durable package claim and
verifies its receipts from disk. First and interrupted native installations
borrow the package from a read-only file mapping for the storage installer.
A subsequent offline compaction copies the restored voter's durable cursor and
result journal into the new generation. Startup uses the existing projection
and verifies the copied cursor before dropping the previous generation. A
restart with the original WAL still selected also
clears stages left by crashes before publication. During compaction, recorder
scans begin after the last durable decision or inherited-prefix activation.
The compactor still verifies the rewritten history and preserves unresolved
votes and their payloads. It can use an authenticated native image exported
while a voter is serving. Offline publication verifies the image against the
local applied prefix and keeps commands and receipts committed after capture
in the replacement WAL.

The library can pin a voter WAL prefix and stage its rewrite while the source
continues appending. The host must retain the source WAL and use a backend that
supports concurrent reads. With source mutations paused, the final catch-up
copies the later decisions, payloads, and unresolved votes into the private WAL.
It restores pruned payloads when a later vote or decision needs them and keeps
the replacement fenced until the application checkpoint is confirmed. An
incomplete stage can be discarded because the source remains authoritative.
The data host can stage a replacement while the voter serves and consume
the stage under fresh placement admission. Cutover drains the source routes,
copies the tail and current checkpoint, and durably selects the replacement
generation. The host then remounts the verified WAL and apply cursor under a
fresh route generation. If the private rewrite runs out of space or quota
before the selector rename starts, the host remounts the healthy source
and reports the failure for reconciliation backoff. An uncertain rename
or failed remount requires startup verification before serving again.
The [mounted voter test](../../pkg/antfly/src/data_runtime_test_root.zig)
injects the same capacity error at the temporary selector sync and at the
root directory sync after rename. It checks route fencing, retention of
the selected WAL and replay of the original write receipt.

A QuePaxa data server schedules WAL compaction after 4,096 durably applied
slots beyond the latest snapshot cut. A fresh voter starts at zero or its
installed base. Reopening a compacted voter derives the next threshold from
the selected snapshot, including any applied suffix the compaction retained.
Set `--quepaxa-compact-after-slots N` to change the interval or set it to zero
to disable automatic scheduling. `--quepaxa-compact-group ID` requests one
compaction independently of the threshold.

The server stages one rewrite at a time. Automatic candidates first probe
the other voters before capturing a snapshot. Cutover checks current placement
admission, marks the candidate, and obtains a fresh quorum from other voters
with no drain pending. The candidate keeps serving while it probes. If the
probe falls short, it clears its mark. An automatic compaction releases the
staging slot and retries after a per-shard backoff. An explicit request can
retain its staged WAL. Live compaction writes the pinned native image
directly to the staging file. Stage verification and local reopen
authenticate the complete file in 64 KiB chunks and check its cut against
the WAL. Under the peer lock, a native snapshot pins a receipt file
handle, the committed endpoints, and the inherited epoch boundaries.
Outside the lock, it reconstructs the committed prefix from the receipt
frames and compares it with the pinned endpoint. It then packs the
verified outcomes and checks the original journal digest before signing
the package. Later appends are outside the pinned cut. Native snapshots write one byte per
successful outcome and preserve each rejection tag and its effect flag.
On recovery, the authenticated package and the retained committed log
reconstruct the local result journal. Readers also accept earlier native
snapshots containing full receipt frames. New hosted voters write 128-byte
local frames with stable rejection IDs, full decision and prefix digests,
and a checksum. A cursor records the journal format, and existing voter
roots keep reading their recorded journal format. Compaction of a
compact-format voter stages the snapshot's receipt prefix as an immutable
archive in blocks of 16 slots. Each full block stores 36 bytes per outcome
plus 74 bytes of prefix, epoch and checksum information. Readers verify the
block at its original position and reconstruct the requested slot’s exact
prefix. A sequential snapshot scan reads up to 16 blocks in one positional
read and verifies each block before decoding it.
The 84-byte and 52-byte record formats remain readable. The writable
journal starts at the archive cut and retains the applied suffix. Recovery verifies the archive anchor
against the retained WAL and checks archived records when serving a
retry. Receipt history remains available across later compactions.
The new cursor is durable before the selector changes, and startup
reclaims superseded local files after verifying the selected generation.
The streamed application snapshot package is capped at 16 GiB. Inline handoff
images are capped at 256 MiB. The server logs the time from drain to reopen
as `cutover_ms`. The linked transfer tests stream and authenticate a native
package just above 1 GiB. An HTTP 413 can trigger a smaller history
transfer. A refusal or malformed request ends the attempt. An authenticated
snapshot-unavailable reply can still prompt a check for a replacement
image before discarding a partial download. The learner test
also resumes a sparse file halfway through its final tag at 16 GiB,
discards a torn tail and checks the durable offset and file length. The full transfer also passed on macOS arm64 in stripped Debug.
It resumed after interruption, authenticated all 17,179,869,184 bytes and
rejected a changed byte 4 KiB from the end. The fixture streams a synthetic
native body with a native header and real journal receipts. Database restore
at this size remains a separate check. [Snapshot transfer tests](../../pkg/antfly/src/quepaxa/handoff_client.zig)

To run the full test from `zig/`, allow more than 32 GiB of free space for
the archive and receiver spool. Check for the byte count in the test output.

```sh
ANTFLY_TEST_QUEPAXA_MAX_SNAPSHOT=1 zig build antfly-data-runtime-test \
  -Dstrip=true -Dlocal-inference=false -Doptimize=Debug -Dtest-filter='QuePaxa streams and authenticates'
```

The [maintenance model](../../specs/tla/QuePaxaMaintenance.tla) explores
delayed probes, deferral, unmount, and reopen on fixed three- and five-voter
groups. A majority stays outside admitted drains even when probes overlap.
Allowing a probe to count an admitted drain violates the invariant with
three voters. Run the five-voter model with
`make tla-check-quepaxa-maintenance` from `zig/`.

## Peer transport and application

Antfly's `HttpHostDeps.quepaxa_peer` accepts a `QuePaxaRouter` executor. A single `POST /quepaxa/v1/peer` listener can serve multiple metadata or data groups and both epochs during a handoff. The router reads the group, epoch and recipient to locate a mounted replica. That replica authenticates the original bytes before processing them. Mounting a replica returns a registration bound to that route and mount generation. Its unmount operation closes inbound admission and waits for admitted peer calls to finish. A delayed registration cannot retire a later mount of the same peer. Other mounted groups continue serving. Before closing the WAL, the host must also drain its local proposers, readers and apply workers. Each versioned frame authenticates both endpoints, the slot and its contents with HMAC-SHA256 under a dedicated group key. Responses bind to the MAC of the exact request. The key is shared by trusted crash-fault replicas. Transport confidentiality and key provisioning belong to the host.

`QuePaxaPeer` fans recorder requests out concurrently, installs decisions locally, and supports explicit announcement and pull-based catch-up. On the first voting step, one verified WAL read supplies the payload for all remote voters. The sender keeps those bytes until every RPC task returns, including tasks canceled after a quorum replies. Later steps fetch missing content on demand. A canceled payload read can be retried on the live replica. Once a local durable mutation starts, the peer defers caller cancellation until it can finish the WAL or application checkpoint operation. A caller can retry a bounded attempt with the same request ID. The host must drive dissemination, scheduling and client routing. `QuePaxaApply` feeds consecutive entries into Antfly's existing state-machine interface. Its cursor must reflect durable completion of every mounted apply delegate. The configuration number in a replayed entry is never an ownership token.

When the peer executor cannot start another task, the caller retains
the unsent RPC arguments for this operation. It counts replies from
started tasks first and issues outstanding calls itself only as needed.
Votes retain their exact step and priority. Reads, repair and decoder
checks use the same fallback and keep their original voter requirements.
This requires a functioning transport. With no spare peer tasks, a slow
endpoint can delay the next call until its RPC deadline. The
[HTTP recovery tests](../../bench/consensus/http_replication_test.zig)
exercise a cold reader with zero and one spare task, an offline proposer,
and a subsequent loss of quorum.

A managed host can pass `MetadataView.peerResolver()` to the peer's `config.peer_resolver` and to a handoff client's `peer_resolver`. Each remote RPC looks up the persisted group and destination node and uses the first advertised HTTP-capable address. Route replacement or withdrawal applies to subsequent calls. An in-flight RPC owns its resolved URI and still verifies the reply against the original recipient, epoch and frame. A handoff reads the predecessor's donor route, which must remain published while a receiver imports its history. Hosts with static membership addresses can supply full RPC URIs during bootstrap. The process recovery suite publishes voter addresses through the metadata view. The HTTP suite moves the only reachable remote voter to another listener, withdraws its route, and checks that a group on the same physical hosts keeps committing.

A host can attach `QuePaxaFollower` after mounting a replica and configuring its routes. Remote polls pull decided entries in order. A local poll drains the durable application prefix even when peers are unavailable. The standalone driver starts a task for each voter, while the data host schedules polls across a shared worker pool. The host supplies an idle interval and an entry budget. Each turn checks the application cursor, and local storage or apply failures surface through `check`. Call `stop` before closing the peer, WAL or application. Construct a fresh follower for each host start. A failed source can be retried independently. The follower only imports authenticated decisions. Finishing an unannounced vote after the proposer disappears still requires the ordinary quorum protocol. Idle polling traffic grows with the number of groups and voting peers. [Follower implementation](../../pkg/antfly/src/quepaxa/follower.zig).

For a shard with a raw projection and a native table database, `QuePaxaCheckpointedApply` holds an exclusive directory lock and publishes a checksummed completion record after both delegates return. Recovery checks the group, application profile, index and ordered history hash against the replica WAL. If writing the receipt or publishing the checkpoint returns `NoSpaceLeft`, the running voter retries the same publication against the committed history. Reads, snapshots and later entries wait for the completion cursor, and command effects are applied once. Other ambiguous publication failures require a verified reopen. The checkpoint and the durable outputs must be provisioned and backed up together. Restoring an individual database behind a valid checkpoint requires a separate rebuild.

A host that promises local application on a successful write can use `submitApplied`. It waits for the original request index to be committed and applied, reading the same durable cursor as the read barrier. A bounded attempt can exhaust its application budget after committing. Retrying the same ID and bytes resumes from the durable cursor and returns the original index, including when later writes have already applied.

A table command can reach the applied cursor with a semantic rejection such as `IntentConflict`. Call `submitResult` when the client needs that outcome. It waits for local application and looks up the original request’s result by committed index, value digest and history hash. The table adapter registers the ordinary Raft outcome waiter before applying the composite state machine, including during read repair. It retains the waiter through retryable storage errors.

Groups provisioned with `QuePaxaCheckpointedApply.openWithResults` sync a checksummed result record for each applied slot before publishing a QPC2 checkpoint. The compact journal uses 128 bytes per record and the legacy journal uses 256. An intact unpublished record can complete checkpoint recovery. A torn unpublished record requires replay of its committed slot. A missing published record, an incompatible format or an unknown rejection tag fails the corresponding operation. The original QPC1 format supports progress-only groups. Use distinct application IDs when the result contract differs. Back up results at the same committed cut as the log. Compaction can retire expired windowed results. Opaque receipts and the per-slot history proof still grow with the log. An in-memory prefix hash every 256 slots bounds lookup of a historical command’s hash to at most 255 extensions after cold recovery.

## Reads

Within an epoch, `QuePaxaPeer.readBarrier` obtains fresh responses from a majority. Each recorder reports the highest slot for which it has a durable vote or decision, including slots above a gap. WAL replay reconstructs this number before the recorder answers. A probe carries a random 256-bit challenge, and the response authenticates the exact request. The largest reported index covers every pre-read decision because each decision's voting majority intersects the read majority. A local commit index alone can lag an acknowledged write when its proposer crashes before announcement.

The hosted metadata catalog and data shards batch readers waiting when
a voter starts its next quorum probe. The voter closes the batch before generating
the nonce. Readers arriving during the exchange need a later probe, even
if the current one succeeds. Each caller retains its own repair budget and
snapshot capture. A failed quorum supplies no read authority. Cancellation
of the caller performing the probe leaves the other readers free to retry.
All-voter SQL capability checks use a separate queue and share evidence
only for identical feature masks. Activated SQL majority reads batch at
the catalog gate, which also verifies the activation generation. Both
queues fall back to fresh probes on ticket exhaustion. Frozen prefix
validation always issues a separate probe.

For ordinary batched reads, the first exchange contacts every voter.
The next exchange starts with the remote voters that answered for the
previous majority. The remaining calls start on the first failure or
after 4 ms or one eighth of the peer timeout, whichever comes first.
Each exchange still creates a fresh nonce and requires a majority of
authenticated replies. The hint
contains only voter positions and clears when the quorum fails. This
avoids canceling a redundant HTTP request on every healthy TLS connection.

The [queued read model](../../specs/tla/QuePaxaReadBatch.tla) adds three
reader tickets to the three-voter, two-slot read model. It permits a
waiter to observe a newer completed batch, a failed quorum to invalidate
the previous bound, and a canceled exchange to leave earlier results
intact. `make -C zig tla-check-quepaxa-read-batch` checked 3,693,139
distinct states at depth 34. A negative control that closed membership
after collecting responses admitted a second reader at prefix 1 with a
bound of 0. The invocation coverage invariant rejected that trace.

The reader fills its prefix up to that index. It can learn an existing decision from a peer or re-propose a recorder's retained candidate at the original slot and wait for consensus. It applies entries in order and checks the state machine's durable cursor. Callers must open a fresh, consistent snapshot of the same local state machine after the barrier succeeds. Every subsequent linearizable read needs its own barrier. An isolated reader returns an error even with a current local cursor. An unfinished write can be completed during repair. The entry and round budgets limit work per call and a retry keeps durable progress. With Antfly's concurrent HTTP executor, a replica missing a candidate or its payload queries the other voters concurrently. The first usable authenticated reply supplies the bytes. The normal consensus round still determines the outcome when that reply contains only a vote.

A cold reader may yield the replica lock when a storage writer is busy.
The apply sink must confirm that retrying the entry is safe. The reader
resumes at the durable cursor using the same quorum bound, entry budget
and repair rounds. It waits at most 32 times per read, capped by the
entry budget, and checks cancellation between attempts. An uncertain
checkpoint or an exhausted retry budget returns the error to the caller
without opening a snapshot.

The routed table mount supplies Antfly’s existing `ReadSafetyBarrier` to both the provisioned read source and the linked storage owner. A strong document lookup or range scan repairs the local applied prefix and checks the table ID, metadata group and incarnation against authoritative routing before opening the local read. Both `read_index` and `leader_lease` require a fresh quorum on this mount. An explicit stale read can use the local projection during quorum loss. Deadlines and cancellation interrupt peer waits. An in-flight local WAL mutation or application checkpoint finishes before the canceled operation releases its resources. For a frozen SQL read the mount binds the applied index and prefix hash to the
replica incarnation and configuration. Validation checks the local prefix
before and after a fresh quorum probe. It cannot advance the state machine
while storage publication is frozen. A retained snapshot permits repair
before checking the historical prefix hash.
[Peer recovery test](../../bench/consensus/http_replication_test.zig) · [Table adapter](../../pkg/antfly/src/data/quepaxa_table.zig)

A failed ReadIndex barrier on a hosted lookup, scan, search or artifact
read propagates to the caller. Tenant lookups that opt into voter retries
can try the next active placement under the original route and deadline.
A failed attempt cannot establish that a grant is absent. On Raft, a newly
elected leader first commits an entry in its own term before it can
answer a local or forwarded ReadIndex request. This covers writes that
the previous leader acknowledged before it could advertise the new commit
position to its successor.

Both Raft metadata services bind each read to the group and service
incarnation. The receiving replica waits for its own state machine to
install the snapshot or apply entries through the returned index. A proof
that arrives first stops further ReadIndex requests while local application
continues under the original deadline. On restart the service seeds this
check from the replica's completed installation marker.
[Metadata service](../../pkg/antfly/src/metadata/service.zig) ·
[Apply observer](../../pkg/antfly/src/raft/state_machine/router.zig)

A quorum read can finish before a local index catches up. For graph-only
queries the [hosted reader](../../pkg/antfly/src/api/table_reads.zig) can
route the initial generation lookup and traversal to the assigned projection
worker. The worker still checks the requested read barrier and index
visibility. A pending enrichment returns a retryable availability error
through the internal HTTP client. Stale reads keep their original route.

During schema activation, each replica must prove its own target index is
ready. The [repair queue](../../pkg/antfly/src/data/schema_repair_schedule.zig)
reopens a completed group if backfill restarts, replay falls behind, or a
fresh observation of the same root and range shows fewer indexed documents
than live primary rows. Chunk documents may raise the count above that
minimum. Debt on an older index cannot reopen the target, and a pending
repair keeps its existing backoff.

The scheduler gives catalog lookup and storage work separate budgets.
Remote descriptor admission starts the 25 ms build slice once, within a
one-second ordinary repair turn or the remaining 100 ms schema pass. The
worker still checks foreground waiters, cancellation and ownership. The
[discovery fault suite](../../e2e/antfly/test_metadata_mutation_discovery.py)
delays catalog reads by 50 ms and checks index queries before and after a
cold backup and restore on each engine. It also drops a committed schema
reply and verifies that a cold quorum recovers the original version without
resubmission.

The [storage owner](../../pkg/antfly/src/api/kernel_owner_source.zig) also uses the barrier when a catalog or coordinator decision can arrive ahead of the local shard log.

- Before a cold open installs a versioned schema from an ordinary catalog observation, the voter catches up through a fresh quorum read. It holds neither the registry lock nor an open reservation during replay. It rechecks the descriptor after the wait. This prevents a new CHECK constraint from rejecting an earlier committed insert on a lagging replica. Ordered replay uses the descriptor in the command and bypasses the wait.
- Before sealing a backup, the selected capture voter catches up locally even if another voter already observed the freeze and drain. A temporarily busy writer can delay the proof within the request deadline. Native capture still verifies the exact topology fence. Releasing or canceling a pin does not require a new quorum read.

For a read spanning multiple local stores, `readSnapshot` first obtains the same fresh quorum. It completes the locally committed prefix and calls the host’s snapshot capture under the mutex that serializes apply. This also finishes any newer local entry whose earlier apply attempt stopped between destinations. The capture callback must copy its result or pin all of its storage snapshots before returning. Budget exhaustion or an uncertain checkpoint prevents capture.

The [application recovery model](../../specs/tla/QuePaxaApplication.tla) explores interrupted applies, both rename outcomes, and a read overlapping a later commit. TLC checked 680 distinct states with four counter increments. Disabling destination replay protection produces a double increment. Allowing capture at just the earlier probe index exposes a partial write.

The [typed result model](../../specs/tla/QuePaxaResult.tla) follows two conflicting transaction prepares through retries, process loss, result-file sync and checkpoint publication. TLC checked 117 distinct states. Dropping the waiter on a retry, publishing before result sync, or answering solely from the cursor each produced a counterexample.

The [bounded TLA+ model](../../specs/tla/QuePaxaRead.tla) separates durable votes, decisions, learning, application and individual probe responses. TLC checked all 35,034 distinct states with three replicas and two slots. Reducing the read quorum to one produces a counterexample with an already-chosen prefix. The model assumes single-slot agreement, durable votes across restart and fresh authenticated probes. It checks read-prefix safety within those assumptions.

## Replicated writes

A caller binds a `GroupWriter` to a mounted group and requests a minimum guarantee for each command. The receipt type follows the requested guarantee. [Write contract](../../pkg/antfly/src/common/replicated_write.zig)

| Guarantee | Successful receipt | Evidence |
| --- | --- | --- |
| `accepted` | `accepted_index` | Raft assigned a local proposal index. QuePaxa waits until the command wins a slot because a competing proposer can take its attempted slot. |
| `committed` | `committed_index` | The command reached a quorum. Its effects may still be pending locally. |
| `applied` | `applied_index` | The local application completed the command, including a deterministic rejection. |
| `result` | `applied_index` and optional `rejection` | The application identified the outcome of this exact command. `requireSuccess()` propagates its rejection. Missing evidence, storage failure and an unsupported result capability return errors. |

The shared `RoutedBatchWriter` bounds participant writes by the earlier of the caller’s deadline and the forwarding budget. Local callbacks preserve cancellation and carry that absolute deadline through nested operations, including DAG source fencing. When forwarding over HTTP, the client caps both the forwarding and catalog admission headers at the remaining transport timeout. A zero budget or a catalog route for a different group fails before dispatch. The existing `RoutedRaftBatchWriter` name remains an alias for callers of the same callback interface. [Routed participant writes](../../pkg/antfly/src/api/internal_group_operations.zig)

When a gateway loses the reply to a coordinator abort, it can read the
decision for the original transaction under one recovery deadline. A pending
decision permits another abort attempt. A definitive commit or abort
ends recovery. If the deadline expires before the gateway can establish
the decision, the client receives an unknown outcome. The gateway never
reruns the SQL statement to discover its result.

A prepare rejection can carry a version mismatch alongside the existing
conflict message. The gateway can then identify the failed read guard
after it proves the abort. A participant that sends only the message
reports a generic conflict. Duplicate, contradictory or unrecognized
details cannot prove a version mismatch or establish non-admission.
The [transaction tests](../../e2e/antfly/test_transactions.py) commit a
competing write after preflight and interrupt both decision and status
replies.

The [ordinary DDL journal](../../pkg/antfly/src/api/sql/catalog/ordinary_catalog.zig)
can resolve a lost reply while the catalog is still applying the change.
After an uncertain submission the gateway makes at most three observations,
checking current authorization each time. Transient read failures and
missing entries share that budget. A malformed result stops recovery.
If the result remains unknown, submit the original recovery token to
`POST /db/v1/sql/operations/status`. An empty journal entry alone cannot
prove rejection. The [paired fault test](../../e2e/antfly/test_metadata_mutation_discovery.py)
drops the committed reply and blocks the initiating gateway's observations
before restarting a majority without the replying metadata voter.

Two proposals for the same foreign key plan can target the same revision.
For example, provisioning a child and canceling it can both pass validation
before either commits. The losing entry applies as a no-op. For an initial
foreign key, the [catalog](../../pkg/antfly/src/system_catalog/operations.zig)
compares the stored publication with a digest of the exact bytes produced
by the [preflight transaction](../../pkg/antfly/src/metadata/storage/apply_store.zig).
A later or different publication leaves the outcome unknown. Subsequent
changes to a populated table must match the action and owner receipt where
one is required. Standalone and replicated catalogs use the same checks.

During public batch preparation, a new table can be visible before the
catalog publishes its foreign key directory. Both engines can repeat the
[read](../../pkg/antfly/src/api/status_source.zig) on
`CatalogOccupancyNotReady` for name resolution, write validation, trigger
snapshots and graph preparation. The request keeps its original deadline.
The three possible delays are 10, 25 and 50 ms. The
[graph vote](../../pkg/antfly/src/api/sql/execution/graph_vote.zig) converts
the remaining interval to the catalog clock before checking the witness.

The [batch response](../../pkg/antfly/src/api/public_table_http.zig) depends
on how far the request progressed. If the required integrity read fails
before dispatch, HTTP 503 with `transaction_precommit_read_unavailable`
confirms that no mutation was admitted. After possible submission, the
same catalog error yields HTTP 409 with `write outcome unknown`. Reconcile
the original command before issuing another write.

The [QuePaxa statement queue](../../pkg/antfly/src/data/quepaxa_table.zig)
can order writes from several callers together. A prepared transaction
can lock one document in the batch. An increment can detect the conflict
before submission while preparing its postimage. A blind write can first
encounter the lock during ordered apply. In the latter case, splitting
and retrying the original requests under their own deadlines requires the
matching command result to certify that no primary row changed. The queue
never resubmits a possibly effective write on the strength of an error.

A stalled changefeed can fill the retained history budget. Waiting at the
head of the log would also block the consumer acknowledgments that release
space. For an ordinary document batch the [storage owner](../../pkg/antfly/src/data/statement_entry.zig)
aborts the row transaction and durably records the refusal at that position.
An identified write also retains its rejection under the original request
identity. Before either engine reports completion, the projection discards
its root proof and replaces any speculative split delta at the same index
with an empty barrier. A split can stream only through completed apply.

For grouped QuePaxa writes the durable result carries evidence that the
entire command had no row effects. A matching capacity refusal completes
all waiting requests with backpressure. This keeps consumer acknowledgments
from waiting behind another proposal for each row. A missing witness after
submission leaves the grouped outcome unknown.

After a definite `429 table_backpressured` rejection, a client can retry
with a fresh identity. If an earlier attempt lost its reply, recover that
outcome first. Later throttling does not prove that earlier attempt failed.
Failure to persist the refusal stalls apply. A committed participant
decision cannot be rejected to free history space.

Cancellation can arrive during the last application step. The
[peer](../../pkg/antfly/src/quepaxa/peer.zig) checks the durable cursor
while the operation is protected and returns when it reaches the target.
It still releases the lock and observes cancellation between entries.
After an interrupted row proposal or apply wait, the caller joins the
task and tries the replica lock once. An interrupted proposal can check
only the next slot after its admitted prefix. During apply the writer
checks the slot it already won. This covers fresh queued rows and
identified row requests. A windowed key must also have a live receipt
at that slot in the same group and incarnation.
The [checkpoint](../../pkg/antfly/src/quepaxa/checkpoint.zig)
must cover that slot. The [journal](../../pkg/antfly/src/quepaxa/results.zig)
must match its history prefix and the digest of the original request ID
and command bytes. This lookup can return a success or a deterministic
rejection. It never advances the log. A busy replica or missing, corrupt
or mismatched evidence leaves the outcome unknown.

The [process test](../../bench/consensus/process_recovery.py) interrupts a
counter increment immediately after the durable checkpoint advances. With
the matching receipt available, the gateway confirms the increment. With
the receipt hidden, the same interruption returns an unknown outcome.
After each interruption a cold majority excluding the proposer must
recover exactly one increment and agree on its document version.

For schema changes, extension lifecycle commands, enrichment definitions
and table restores, the [data gateway](../../pkg/antfly/src/data/runtime.zig)
uses the same mutation routing rules with both engines. Discovery and direct
delivery share one deadline. The [metadata client](../../pkg/antfly/src/metadata/http_client.zig)
sends once per candidate. Another attempt requires evidence that the request
was never sent, the peer refused admission, or the atomic command lost its
slot without taking effect. If the reply is lost after delivery or the
required result cannot be decoded, the gateway reports an unknown outcome
and invalidates cached catalog observations. Read the current state before
deciding whether to issue another mutation.

The Raft table mount runs ordinary batches through the data server's admission and apply waiter. Its commit wait verifies the original group instance and term, and requires a completed Ready or a quorum-committed entry at the matching durable WAL position. The QuePaxa group writer verifies result receipts against the command digest and history hash. Callers of that interface can recover a result by retrying the same request ID and bytes. [Raft data path](../../pkg/antfly/src/data/runtime.zig) and [QuePaxa group](../../pkg/antfly/src/quepaxa/peer.zig)

A QuePaxa table mount accepts routed inserts, deletes and transforms from the provisioned table write source. Each voter binds its manifest to the table name, table ID, metadata group, metadata incarnation and supported row protocol. The first chosen command records that binding in full and activates protocol 43. The receiver checks every key against the authoritative range map, performs storage admission, and passes the timestamp and revision scheme to the shared row encoder. A competing command at the authorized slot forces a fresh read and validation of the original route. The compiled owner descriptor must match the catalog authority and revision used to admit the keys. Ordinary writes pause while a split or merge is active in the shard projection. The hosted shard-operation adapter prepares, starts and rolls back QuePaxa split attempts with a committed work token and a matching linearizable catalog record. It activates protocol 79 before prepare so a surviving quorum can still roll back after voter loss. Rollback records a terminal attempt even if prepare never reached the source, so a delayed prepare cannot reopen it. During destination bootstrap, the mounted source can page rows from the reconciled native projection. Each page verifies the work token, split attempt, range and applied source index. A continuation with an obsolete index fails so the transfer can restart at a fresh cut. The catalog can reserve three destination voters against the active split attempt. Data servers mount those voters for peer traffic and bind each durable history to that attempt. The destination stays unavailable to public reads and writes during bootstrap. Rollback revokes the reservation and retires its placement intents, and the retained genesis prevents the destination group ID from being reused. A private destination can durably apply the shared split begin and completion checkpoints, bounded row batches, and ordered deltas with a fenced work token. An all-voter barrier activates decoder 80 before the first import. The mounted test covers owner loss during bootstrap, replay after cold reopen, and stale work and sequence rejection. The hosted bootstrap worker streams the bounded baseline through authenticated, catalog-scoped requests to the reserved destination. It acknowledges the source only after the destination applies the completion checkpoint. The mounted integration case uses separate voter groups and a data HTTP listener. Hosted catch-up replays bounded pages of committed source deltas through the same transport and advances the source acknowledgement after destination apply. The mounted test verifies recovery when the destination commits a delta but its success reply is lost. The hosted source can finalize once the catalog authorizes finalization and the committed destination acknowledgement covers the source sequence. The finalized source rejects reads requiring a fresh proof and ordinary writes against the older range. The mounted test verifies this fence, owner handoff, and an idempotent finalization retry. The catalog cutover command requires signed receipts from a quorum of each shard for the same split attempt and sequence. It shortens the source range, publishes the destination, and marks the transition finalized in one transaction. Decoder enrollment lets a surviving metadata quorum publish after a voter fails. Data voters can issue root-signed receipts through the authenticated split control endpoint. The source checks its durable terminal record and retained acknowledgement. The destination checks the native import marker, range and replay sequence together. Both use a quorum-confirmed applied prefix. The catalog retains the certified cut after retiring the transition. A destination reuses the same application identity and WAL on reopen, and starts public service after its local checkpoint and native import state match the catalog cut. For an admitted split, the catalog work owner follows the shared transition controller for preparation, bootstrap, replay, and rollback. It commits each required phase before dispatching its data-side action. To publish the cutover, it finalizes the source, collects matching receipts from both shards, and uses its current ownership token. A new work owner can resume from the retained source acknowledgement. [Routed table mount](../../pkg/antfly/src/data/quepaxa_table.zig)

The mounted native writer accepts an explicit request ID for a document batch with the `write` guarantee. It records a digest of the batch before admission alongside the exact committed command, including its admission timestamp. An identified retry repairs a quorum prefix, verifies the digest, and returns the durable result without applying the mutation again. Reusing an ID with a different batch fails. Identified writes keep their own consensus command so coalescing cannot replace their identity. The public `POST /db/v1/tables/{table}/batch` route accepts `Idempotency-Key: <shard-group>:<client-key>` for document batches submitted with `"sync_level":"write"`. The key is scoped to the authenticated credential and named shard. All mutations must route to that shard, and the route must have a mounted QuePaxa writer. A changed batch or a different selected shard returns HTTP 409. Unsupported batches are rejected before mutation.

A storage node can register several local table groups with `TableHost`. The host checks each peer's node, table binding and metadata incarnation before exposing it through the shared read barrier, routed batcher and authenticated group batch receiver. Each group needs its own WAL, apply checkpoint and command-result observer. Groups can share the compiled storage owner and application projection. The receiver uses Antfly's routed batch codec and honors the decoded document-version scheme, including the legacy scheme for an unmarked forwarded batch. Use `mountReplica` to register the application and peer routes together. A peer-route collision leaves the prior application registration and group identity intact. Retirement closes application admission, waits for admitted local callers, then closes and drains inbound peer traffic. The group stays reserved until both drains finish, and sibling groups continue serving. The host retains one table identity per group number for its lifetime because the read interface identifies a shard by that number. A registration can retire only the mount that issued it. A replacement voter must recover the same durable history or complete the consensus handoff.

`data.quepaxa_replica.Replica` owns those local lifecycle steps for a catalog-bound voter. Provisioning requires an authorized bootstrap. A cold open verifies the manifest and application checkpoint before exposing either route. The replica stops its catch-up worker and drains both routes before releasing the root. The Raft WAL and file-image storage providers take the same exclusive root lock and refuse roots with a QuePaxa enrollment marker. The data server supplies the shared listener, projection and storage owner.

Table voters can enroll with `quepaxa_table.Genesis` under a durable storage root. Before opening storage, the host creates or reserves an empty child directory, locks it and records the digest of the exact local WAL manifest. It syncs both the directory and its parent. After a crash, the same claim can resume with an absent WAL or its single manifest frame and finish the zero-index application checkpoint. The host syncs a serving marker before opening the peer route. Subsequent starts, including repeated provision requests, require both the matching WAL and the existing application checkpoint. A pre-enrollment voter can use strict recovery against its existing files. All processes eligible to provision or serve a newly enrolled directory must honor the enrollment lock and markers. Hold the directory lock through shutdown and keep the complete replica directory together on restore. [Voter provisioning](../../pkg/antfly/src/quepaxa/genesis.zig)

An explicit single-replica tablespace can place each data range on one QuePaxa voter. This is a durable local quorum of one. Writes and strong reads use the same WAL, statement timeline and receipt checks as larger groups. No other node can serve the range if its voter stops. An online maintenance drain cannot take that last voter offline. A cold restart must reopen the same durable root. The metadata quorum is independent of this setting. [Shared placement widths](../../pkg/antfly/src/metadata/initial_placement.zig)

A data process shares four catch-up workers per multi-voter group size across its mounted QuePaxa shards. Single-voter groups have no remote catch-up work. At most three workers can poll remote nodes at once. This leaves one worker available for local application even if different shards have different unreachable voters. Across shards the scheduler counts remote polls by node ID, regardless of voter-list order. A three-voter pool allows two polls per remote node and a five-voter pool allows one. A shared failed minority therefore leaves capacity for a healthy remote source as well. When different minorities occupy all three remote slots, other remote calls wait for completion or an RPC deadline. Each source voter has at most one poll in flight per shard. Unmount removes queued polls and waits for in-flight work before closing the replica. [Follower scheduler](../../pkg/antfly/src/quepaxa/follower.zig)

Each unkeyed table call gets a fresh invocation nonce bound to its proposed slot, so two callers submitting identical increments perform two mutations. A dropped response can leave the caller with an unknown outcome. Retrying that public invocation can repeat the increment. Routed writes use the caller’s deadline and cancellation while waiting for a read quorum, profile activation or a row decision. If the wait ends before row dispatch, the caller can retry. After dispatch, an interruption without a matching durable result leaves the outcome unknown, even when a revoked admission reports a normally retryable error. A successful `propose` waits for a winning slot. A successful `write` requires the matching application result. The higher visibility levels also wait on the local storage owner. Prepared enrichment packets, SQL and retained-history protocol upgrades still need separate qualification.

From `zig/`, run `zig build raft-mounted-batch-writer-test quepaxa-shard-http-test shard-consensus-write-receipts-test quepaxa-process-test quepaxa-mounted-table-test -Dstrip=true -Dlocal-inference=false`. The routed process case uses three independent WALs and native databases. It exercises concurrent increments, a competing decision during catalog replacement, a key routed to another shard, majority loss, a kill after apply, loss of the durable decision response, and refusal to reopen under a different metadata incarnation. A separate test mounts two single-voter ranges of the same table on one compiled storage owner. It pauses an admitted read, drains its group and sends a signed batch to the sibling through the internal HTTP client. It holds a signed peer RPC open after the admitted read completes and checks that the group cannot remount while that RPC drains. It also checks mount rollback, wrong-range and stale-incarnation writes, public strong lookups and scans during retirement, and stale registration handles after remount. With one decided row still awaiting application and no repair budget, strong lookups return HTTP 503. After reopening both WALs and checkpoints, the test reads both ranges and checks the original row revision.

### Statement routes and retained transactions

A [statement route](../../pkg/antfly/src/api/kernel_owner_source.zig)
identifies the table, shard, range and catalog fence. It names the group's
current storage root. Each voter resolves the root generation when opening
its local apply lease. Installing a snapshot can change that generation on
one voter without changing the replicated route. A sealed voter that
refuses admission triggers a routing refresh. Once submission is possible
the caller must reconcile an uncertain result before replaying a write.

Both distributed data servers use the [participant service](../../pkg/antfly/src/api/distributed_txn.zig)
for transactions in the live catalog. If an ordinary, unretained
coordinator loses its BEGIN reply before any PREPARE, the service can
check the same group for a pending transaction. The gateway sends
the original fenced BEGIN for confirmation under the remaining request
deadline. A pending status by itself cannot authorize PREPARE.

On the [statement route](../../pkg/antfly/src/data/statement_entry.zig),
the current owner checks the transaction ID, timestamp and ordered roster
against the original request. In one storage snapshot it reads both that
roster and [proof of ordinary coordinator ownership](../../pkg/antfly-embedded/src/storage/transactions.zig).
The record must still have its original creation time, with no retention,
intents, completion or retirement. A match confirms the existing BEGIN
without appending another command. A failed check preserves the first
uncertain outcome, even if confirmation failed before dispatch.

The [paired recovery case](../../e2e/antfly/test_online_merge_recovery.py)
withholds an applied reply at the owner proxy. It requires a pending
observation, matching coordinator confirmation and preparation on both
shards from one public batch request. Private restore groups continue
to use their local staging catalog.

For ordinary document mutations the [mounted table](../../pkg/antfly/src/data/quepaxa_table.zig)
pins one mount, samples a quorum prefix once per submission attempt and checks
the receipt at that prefix. A durable identity can refer to a row written
before the mount was activated. Only a proven absence in the current store
permits lookup in the earlier log. A replay returns the original result
without advancing the shard. A conflicting payload fails. Transactions and
worker publications still validate the prefix used to prepare their plan.

A [document join](../../pkg/antfly/src/api/distributed_join.zig) captures
the right table's document view and any text index needed by its filters
under the same statement fence. Each owner checks that its text projection
covers the primary documents and has applied the required sequence.
It returns a digest of the predicate it evaluated. This applies even on
an empty shard. An owner with a lagging projection cannot report an empty
match. Separate scans of the same snapshot get independent cursors.

A [ranked graph query](../../pkg/antfly/src/api/distributed_graph_retrievers.zig)
selects its traversal seeds from the global ranking of the requested list.
Each shard returns the candidates and original scores for each text or
dense list. A pinned vector search applies `distance_under` and
`distance_over` before ranking and fusion. Both bounds are exclusive.
A candidate outside the interval cannot consume a place in the list.
The coordinator keeps the vector list's requested window even when the
final page is smaller. Traversal, MATCH and document lookup check
the shard owners and generations captured by the ranked read. If an owner
changes, the coordinator must restart the read before combining results.
A stored field missing from the postings can be checked in the pinned
primary transaction. Each list filter narrows the shared document scope.

For a [retained transaction](../../pkg/antfly/src/api/completion_admission.zig),
every participant must agree on whether statement ordering applies. When
it does, the coordinator collects the durable prepare votes in the frozen
roster's order, starting with its own vote. It records the largest vote
as the commit timestamp with the decision. Recovery checks the original
owner even when it routes an acknowledgment through a newer topology.

A cross-table statement identifies each participant by group and statement
lineage. The terminal session record retains that lineage until the
coordinator acknowledges delivery. Recovery uses the original member ID
even after a cold restart. A table name alone cannot identify that member.

A [tenant SQL transaction](../../pkg/antfly/src/api/sql/execution/tenant_block.zig)
can include a relational table without statement ordering and a grant table
with it. The shared [prepared transaction registry](../../pkg/antfly/src/system_catalog/prepared_transactions.zig)
binds both to one decision under one catalog revision and incarnation.
All participants must prepare. Only ranges with statement ordering supply
clock votes. A range that requires ordering but lacks its timeline cannot
join as an ordinary participant. Both consensus engines check decoder
version 401 before admission.

For an explicit tenant transaction the gateway seals the original session
and the execution plan before submitting the decision. Recovery resumes
that decision under the original transaction ID. A gateway principal can
only write to its authorized table. The gateway rechecks the signed target
and pins the grant key, version and digest in the control participant.
The service coordinates that transaction without granting a SQL login.

## Work ownership

The [background publication audit](worker-fencing-audit.md) traces worker
claims to their destinations. It distinguishes rejection of a former owner
from safe retries of a durable intent and lists unresolved handoff tests.

QuePaxa reads a merge or split plan and its assigned worker at one
applied prefix. A report arriving between separate quorum reads used to
invalidate the plan even if ownership was unchanged. The capture rejects
an obsolete incarnation or assignment before opening the projection.
Publication still checks the assignment and the expected catalog cut.
Returning ownership to the same voter requires a new assignment.

Both engines deliver ordered commands to Antfly's existing state machine. The data and metadata namespaces each expose `ApplyStore` and `ApplyStoreConfig`, with the previous Raft-prefixed spellings available to callers. Reads can use Antfly's `ReadSafetyBarrier` contract.

Research and retrieval jobs capture a `GroupWorkAuthority` token when claiming an attempt. Every result chunk and the final job row carry that original token to the publication destination. The token binds the consensus engine, group ID, metadata incarnation, node and assignment. Raft compares the term and identity under its proposal lock. QuePaxa compares the committed owner and identity at the prefix on which it conditions the next slot. Restoring a rolled-back history requires provisioning a fresh incarnation before workers resume. [Worker claims and publication](../../pkg/antfly/src/api/research_jobs.zig)

A restore can validate foreign keys across hidden shards before their
routes appear in the public catalog. The [transaction coordinator](../../pkg/antfly/src/api/distributed_txn.zig)
retains the plan ID and each participant's scope in the transaction record.
After deciding, it can repeat delivery to a follower twice on transient
failure using the same transaction ID, version and outcome. A failed
delivery leaves the participant enlisted for recovery.

The [recovery worker](../../pkg/antfly/src/data/runtime.zig) verifies that
both participants belong to the same plan. Each target validates its own
scope against the plan. QuePaxa checks the worker assignment at the exact
prefix used to order coordinator resolution, acknowledgments and cleanup.
A transfer that advances the prefix invalidates the pending proposal.
The [mounted restore test](../../pkg/antfly/src/data_runtime_test_root.zig)
changes ownership during validation and verifies that only the current
worker can resolve at the current prefix, then reopens the voter.

The first context worker requires explicit support from every voter, even
if unrelated features have advanced the decoder version. After applying
the required barrier it records activation in the
[shard assignment](../../pkg/antfly/src/data/quepaxa_work.zig). This advances
the generation and fences work captured before activation. Within that
configuration a cold majority can recover the decision and transfer ownership.
A successor configuration must obtain its own all-voter confirmation.

Context maintenance captures shard authority before planning. The worker
uses the same token for source proposals and outbox acknowledgments. Raft
checks the local incarnation and term at proposal. QuePaxa validates the
committed assignment through `batchOwned`. A dependent shard deduplicates
inbox notices by digest, so a new source worker can retry delivery after
a lost acknowledgment. The [shared context test](../../e2e/antfly/test_context_sources.py)
reopens only a cold majority of metadata and data voters, leaving the original
gateway offline. Updating the source alone rebuilds the dependent artifact
on both engines. Each surviving gateway must return the new artifact on a
read-index request and report current dependency history. During replay,
a voter may receive a publication before it mounts the enrichment definition.
[Ordered apply](../../pkg/antfly-embedded/src/storage/db/db.zig) checks the
output digest against the durable intent in the artifact transaction.
A missing or superseded intent rejects a context-bound publication even on
a voter without a local worker. [Data runtime](../../pkg/antfly/src/data/runtime.zig)

The [artifact queue](../../pkg/antfly/src/storage/artifact_publication_dispatch.zig)
shares a live attempt receipt only for the same group, namespace, command
and work token. Identical output from a replacement worker gets its own
attempt. The server rechecks the original authority at proposal. The Raft
test replaces a replica at the same term. The QuePaxa test delivers a
delayed copy to the successor while its own matching command is queued.
[Raft incarnation test](../../pkg/antfly/src/data/runtime.zig) ·
[QuePaxa voter handoff test](../../pkg/antfly/src/data_runtime_test_root.zig)

The [hosted enrichment handoff test](../../e2e/antfly/test_context_sources.py)
holds the first generator response and pauses the shard worker. After another
voter takes ownership and requests the same input, the test resumes the old
worker and sends its result first. Strong reads through all three gateways
must show no published artifact while the replacement response is held.
After release, each gateway must return the replacement result. The source
revision stays unchanged throughout the test on both engines.

A second test returns ownership to the original voter before releasing
the first response. It verifies a higher Raft term or a higher QuePaxa
assignment generation on that voter. The QuePaxa check also verifies the
same group incarnation and configuration. Both dispatch paths retain the
producer's original token even when the caller discards the receipt.
Replicated servers reject provider output without that token. Catalog
updates, recovery hints and validated maintenance pages can acquire fresh
authority because ordered apply checks their durable preconditions.

The in-memory output cache keys both pending attempts
and completed outputs by the rendered input and work token. This lets a retry
reuse the response within one assignment and prevents a later assignment
from resubmitting that response under fresh authority.

Antfly's QuePaxa metadata job adapter supplies the existing replicated job persistence interface. All four job application versions store the current worker node and generation in the metadata projection. Groups provisioned for `AFMJOBS2`, `AFMJOBS3`, or `AFMJOBS4` require a committed metadata incarnation to issue tokens and require a token to mutate agent job rows. The earlier `AFMJOBS1` retains its generation-only contract. A successful handoff assigns its committed slot index as the new generation. The adapter reserves the ownership key and admits document and agent job keys. The host owns the local apply cursor and chooses when a member should claim a new generation. [Metadata job adapter](../../pkg/antfly/src/metadata/quepaxa_jobs.zig).

Managed metadata job voters use `quepaxa_jobs.Voter` with an ordered `AFMJOBS3` or `AFMJOBS4` group and a control-plane-provisioned metadata incarnation. The QPL5 WAL manifest includes all 32 bytes of that identity. It binds the directory claim and peer authentication key before the first vote. The first worker grant requires the matching incarnation in the replicated projection. A joining voter checks the authenticated donor incarnation against its assignment and carries it into the successor WAL. Existing unscoped configurations retain their original manifest, wire encoding and keys. Every voter joining the scoped group must support QPL5. Provision it in a fresh directory or recover its original QPL5 directory. An existing unscoped metadata history needs an explicit migration before it can use this profile.

At startup, only a pending directory claim can enroll an empty metadata projection. A ready voter validates its existing checkpoint against the local log before mounting the peer route. The process suite interrupts enrollment at the directory claim, WAL manifest, projection checkpoint and serving marker. It crosses two pristine WALs, misroutes a voter to another incarnation’s live majority, and checks delayed worker publication through handoff and cold restart. [Metadata voter](../../pkg/antfly/src/metadata/quepaxa_jobs.zig) · [Process recovery](../../bench/consensus/process_recovery.py)

For a research or retrieval job lookup, any enrolled voter can probe a quorum, recover the required log prefix and capture the row under its replica lock. The lookup verifies the projected incarnation, and the job store returns the row only for its recorded owner. A voter that loses its majority reports a read availability error even for a locally present row. Discovery scans still require a local worker assignment, and publication validates the worker token at the destination.

The metadata server installs a binding that checks the source metadata grant before forwarding research and retrieval requests to the mounted voter. Research and retrieval use the same group context for reads, work grants and publication. Document and restore jobs continue to use their metadata provider. A new worker generation resets the due-scan cursor. The agent group controls worker handoff independently of Raft restore leadership. The native API kernel advertises this startup operation as an optional function-table capability.

The distributed metadata executable accepts an opt-in `--quepaxa-agents PROFILE.json` on a three-member metadata cluster. Supply the same dedicated peer secret to all three nodes through the Antfly secret store key `antfly.quepaxa.peer_key` or its environment fallback `ANTFLY_QUEPAXA_PEER_KEY`. The key is 32 random bytes encoded as 64 hexadecimal characters. Each process uses its own existing Raft peer listener and the three configured metadata peer URLs. It keeps the voter WAL, enrollment and metadata projection together in a sibling of its source replica root named `<replica-root>.quepaxa-agents`.

For a fresh cluster, provide a profile like this one on the intended first worker. Choose a fresh destination incarnation per group history. On the two other nodes omit `claim_from_generation`.

```json
{"group":901,"incarnation":"0123456789abcdef0123456789abcdef","mode":"provision","claim_from_generation":0}
```

The source leader binds the destination and reserves the empty agent namespace. Followers verify both grants as they catch up. Change the profile mode to `recover` for normal restarts. A worker nomination can also run on a source follower. To transfer ownership, start the designated node with `claim_from_generation` set to the generation from the latest committed `agent worker assigned` log entry. A later restart with an obsolete nomination preserves the newer assignment. Retain both replica roots together with the metadata catalog and snapshots for recovery. An existing unsealed Raft root or populated agent namespace requires migration.

From `zig/`, build the metadata executable with `zig build runtime-artifact -Druntime-artifact-role=metadata -Dstrip=true` and run `python3 bench/consensus/hosted_agent_recovery.py zig-out/bin/antfly-metadata`. Any metadata participant with a quorum can serve research job reads and forward REST mutations to the committed worker. The dedicated agent profile also exposes `/mcp/v1`. Stateless MCP research and retrieval task creation and cancellation follow the same worker assignment. A forwarded mutation carries the remaining request budget and makes at most one hop. The recovery test submits through a follower, verifies that an isolated worker cannot submit or cancel, and recovers the acknowledged job from a cold majority. Once the old worker rejoins, requests sent there reach the successor.

The public research-job comparison uses both backends in the same metadata executable. It measures job creation, lookup and cancellation, then rereads every acknowledged job from a cold majority that excludes the original worker. [Method and measurements](../../bench/consensus/README.md#public-research-job-lifecycle)

A fresh distributed agent namespace uses `quepaxa_jobs.bound_application_id` (`AFMJOBS4`). Pass `voter.metadataHostMount(.provision)` when opening each fresh metadata host. After the source metadata group has initialized its own incarnation, the provisioner runs:

```zig
const grant = try source.requestedAgentPlacement();
try voter.jobs.provisionSource(grant);
try source.reserveAgentPlacement();
```

The first destination decision records the metadata group and incarnation alongside the agent group and incarnation. It initializes the projected destination incarnation and checkpoints the hash of those exact command bytes in one transaction. Competing source claims contend for slot one. A retry of the winning claim can recover on any voter. A crash between destination binding and source reservation leaves the destination dedicated to that source and public jobs unavailable until the source grants it.

On the source leader, `reserveAgentPlacement()` verifies the destination decision, checks metadata voter support for protocol 267 and reserves an empty Raft agent namespace. Each serving host compares both decisions before dispatching research or retrieval work. When either grant is missing or the two histories disagree, public research job requests return HTTP 503. The server never redirects these requests into the source job namespace. Check the placement and incarnation on both groups before retrying a persistent failure. Normal reads and worker publications still use the destination quorum. A returning destination voter recovers the binding from its own verified WAL, including after snapshot installation.

The bounded placement model follows two independent source histories with the same numeric group ID, delayed workers, separately observed grants and host restarts. TLC explored all 176 reachable states. Removing the first-slot restriction or the destination check allowed a publication to lose its source binding. Removing the source apply fence allowed a reserved Raft namespace to accept a job. This model assumes durable slot agreement and identity-preserving recovery.

The source apply transaction orders the reservation against job creation and retirement. A prior retained agent row prevents reservation. Once the reservation wins, later Raft agent mutations have no effect and Raft workers cannot acquire or publish using the former assignment. The placement is immutable across leadership changes. Snapshots of a reserved metadata group use AFMS version 2, and installation into an already reserved group requires the same grant. Other groups continue to emit version 1.

On restart, use `.recover` with the original binding. Back up the entire metadata host replica root, including its `antfly-agent-placement` directory, and the destination voter histories. Serving binaries and storage owners must understand the reservation before this feature is provisioned. Earlier job application versions retain their existing histories and require migration to join a source-bound public namespace. The [paired backup](../../pkg/antfly/src/metadata/agent_backup.zig) verifies both groups against a common cut for supported configurations. Its command-history export requires an uncompacted initial voting configuration.

For history-verified job groups, the voter reserves an empty metadata projection with a durable checkpoint at index zero. Enrollment checks the group’s snapshot key ranges and rejects existing rows without a matching consensus checkpoint. Standalone commands, catalog updates, standby effect replay, and Raft apply check the destination group in storage. Other groups in the same store keep their existing writer. The first consensus entry still occupies slot one. Any binary that can open this projection for writes must understand the enrollment checkpoint before the group is provisioned.

Both history-verified applications commit the QuePaxa prefix hash in the same storage transaction as each job mutation and its applied index. On reopen and before serving work, the adapter compares that checkpoint with the local consensus history. A crossed projection with a matching numeric index is rejected. `AFMJOBS1` and `AFMJOBS2` keep their original formats. Provision a fresh projection or recover the matching projection and WAL together. An index-only projection or an imported Raft snapshot needs a separate migration before it can serve this profile.

Version-three and version-four voters can export snapshots of their applied metadata. The exporter pins a storage transaction at the verified index, materializes its rows in memory, and authenticates the rows, group, index and prefix with the configuration's peer key. A receiving voter must already have the corresponding committed prefix in its own WAL. The install transaction publishes the snapshot rows, owner counts, scheduling indexes, history checkpoint and retry receipt together. The next owner check applies any newer handoff through a fresh quorum. Replaying the same snapshot after later writes preserves those writes. Deploy snapshot-capable readers on receiving voters before using this format. Portable snapshots support one existing group configuration. Cross-engine migration and WAL compaction have separate requirements.

A job mutation takes a quorum read, checks the worker generation and job preconditions, then proposes only at the next slot with `submitAfter`. If a concurrent handoff or another command takes that slot, the adapter must read again and recheck the original generation before retrying. The assignment, row mutations, quota and due indexes use the existing metadata state machine. Within an uninterrupted group history, returning to the same node still produces a different generation. The v7 job persistence interface supplies the authority callbacks. A v6 provider retains its original vtable and generation-only behavior.

The research-job integration exercises admission, discovery of queued work, reclaiming a running attempt by ID, publication and conditional deletion through this adapter. As in the Raft-backed store, a running job stays out of the due index until its lease deadline. A request for the known job can reclaim it immediately under a new generation. It pauses an authorized mutation while another member takes ownership, then hands the group back without touching the job row. The old attempt still matches the row and fails on the group generation. The surviving members recover the eventual terminal result after a cold reopen of the first owner's WAL and metadata projection. The Raft case uses the research store mounted by the public API on a three-voter metadata cluster and transfers leadership twice. Another test copies the exact running job row into an independent QuePaxa group with equal group, node and generation. The old claim cannot publish a checkpoint or the first result chunk. A new claim recovers the complete 300 KiB result. Run the Raft handoff and QuePaxa metadata tests from `zig/` with `zig build raft-agent-work-authority-test quepaxa-metadata-http-test quepaxa-public-agent-test`. The hosted three-voter profile routes public REST mutations and stateless MCP task mutations to the assigned worker. External effects still require destination fencing or durable operation identities.

The bounded owner model checks authorization between a worker's observation and the chosen slot. It assumes single-slot agreement and a durable log. With two workers and five slots TLC checked 3,669 distinct states. Allowing a delayed publication to move to another slot yields a counterexample in which the same node publishes under a superseded generation. [Job ownership model](../../specs/tla/QuePaxaJobOwner.tla).

### Graph metric maintenance

Distributed pause and resume use the same catalog transition on Raft and
QuePaxa. The gateway reads the current index definition, checks the metric,
and conditionally replaces the definition with a new control revision before
contacting the shard owners. A failed dispatch can therefore leave a
committed control pending local application. Reconciliation replays it on
replacement replicas. The local graph store records the revision in the same
batch as the pause or resume. Paired HITS metrics share a revision fence.

The index incarnation separates replacement indexes from delayed commands.
Retrying the same index definition preserves the control. Private control
fields stay out of the storage configuration fingerprint and public index
responses. This protocol governs maintenance scheduling only. It does not
provide a global ranking across independently materialized shards.

### Privacy scan ownership

A public gateway forwards policy changes and scan requests to the catalog
worker over authenticated internal routes. A voter can explicitly refuse
before dispatch. The gateway may then try another voter. A lost response
after dispatch leaves the submission outcome unknown.

The catalog worker resolves the shard’s assigned projection worker for
artifact replay. The data destination checks its own assignment. The catalog
worker saves scan progress under the generation it captured before the page
started, including when it retries a conditional update after an unrelated
catalog change. If ownership moves away and back, the old page cannot
publish. Large cursor values use the replicated job store.

### Document extraction replay

Hosted replay records the target generation, receipt, and producer work in one
ordered transaction. The public acceptance sequence comes from that transaction.
The gateway releases its storage lease before polling for the exact command
digest. A worker that refused admission before submission returns a distinct
internal response. The gateway can then resolve the worker again and retry
once within the routing budget. Once queued, the gateway only observes the
result. A timeout leaves the outcome unknown. An older worker's generic
pending response also leaves the outcome unknown.

A worker captures the current work assignment, primary revision, catalog,
previous output head, and receipt. Selection checks those guards again. A
selection that arrives before the last staging page leaves the previous
generation visible. A completed directory with a missing ordinal is corrupt.
Failed attempts may retain successful units only when the authenticated names
and payload digests match. A document delete clears replay intents and receipts while retaining
the private generation directory. Graph retirement and extraction ordinals
share a historical key prefix. Cleanup checks the full relationship key
before removing a retirement marker, including when an extraction producer
is named `graph`. Recreation compares that exact head and requires a different
input before selecting the first public generation.

For selective PDF repair, the worker checks the current manifest again after
the range scan releases its lease. A review request binds the selected reasons
to the command digest. The receipt retains those reasons through retries.
A zero mask selects every review reason. Incomplete and review requests both
guard the manifest and output head. Resume reads each saved page from that
generation and verifies its fingerprint before reuse. If the head changes,
the worker discards the stale input. A preview reads the quality summary
without submitting a replay.

If the worker stops after the final page commits, its successor can publish
the staged result without calling OCR again. It matches the catalog authority,
source and receipt digest, target generation and replay sequence, then verifies
the directory and root under one storage snapshot. Selection still checks the
current worker token and the previous output guards. A crash before staging
completes can require another provider call. For the first extraction, the
worker can resume a complete staged generation with sequence zero only when
there is no previous manifest, state, repair or pending replay. A change to
the catalog authority or source invalidates the staged work.

QuePaxa carries the decoder version required by the artifact catalog from
admission through the write queue. A coalesced batch activates the highest
required version before encoding. This also applies to catalogs with OCR
region recovery and no DAG activation.

Synchronous PDF extraction records the SHA-256 of the downloaded bytes in
the manifest and page provenance, as background extraction does. Review
requires this binding even if the source URL and version are unchanged.

For ordered PDF region recovery, the worker rechecks its source, replay
receipt and output guards and negotiates decoder support before calling OCR.
A queued upgrade defers OCR until the worker can recapture the catalog.
If a voter cannot confirm support, the worker keeps the regional transcript
and legacy diagnostics without writing the new recovery record. The decoder
decision lasts through the provider call. Ordinary text sources on the same
table do not initiate this PDF upgrade.

The [hosted extraction tests](../../e2e/antfly/test_distributed_artifact_replay.py)
interrupt a first publication after a page append and block its head proposal
from reaching another voter. The two other data voters reopen from disk and
select generation one without another OCR request. A separate test blocks
only decoder probes involving one voter. The review retains the original
serial number and legacy diagnostics. After probes resume, a second review
records the rejected candidate in the recovery field. Each review makes one
reader call. This exercises failed capability discovery with current binaries.

The shared replay worker tracks the OCR catalog proposal separately from the
reader provenance upgrade. A queued proposal defers review until its dispatch
finishes. The worker then checks the applied decoder fence again. This avoids
discarding recovery details when the proposal is still waiting for a voter.

A later source edit can carry a completed replay sequence forward only when
the guarded prior manifest records the same sequence. Selection updates the
directory and navigation summary and removes obsolete navigation blocks in
the same transaction. For materialized chunks, replacement requires complete
child counts and local ownership of the ranges. Within the same namespace, a
later catalog epoch can reuse the ranges when the prior root carries a
receiver-verified digest of the same chunk definitions. A missing digest
allows replacement only under the original authority.

The unit census checks live and removed scopes against the selected head.
A primary update can invalidate that head while a child job awaits receipt
retirement. Replay then runs the parent producer and keeps the child job
durable. Only a verified receipt or proof from the new head that the job is
obsolete can release the replay cursor.

Chunk and chunk embedding workers capture the shard assignment before running
the provider. The destination checks that assignment on publication. A unit
reconciliation command can acquire current authority at admission because it
rechecks existing receipts and carries no provider output.

For an embedding over document units, the completion plan schedules the unit
jobs before their consumers. The vector scan joins its observation with the
verified unit inventory at the same document revision. Each receiver repeats
that check against its own physical root, including for empty replacements.

The AVP3 census record tracks whether any accepted member produced a live
vector. The ordered transaction updates the index's per-document coverage
marker and counters with the final page. A retry cannot increment coverage
twice. AVP2 records lack the live-output flag, so the receiver scans those
prefixes again before deriving coverage.

Dense projection evidence for journaled rows requires a clean replay
checkpoint and a matching durable and query-visible index generation. The
receiver holds the catalog and index apply locks through the certificate
commit. The certificate is scoped to the physical root and projection
lifecycle. Unjournaled rows still require separate baseline evidence.

When an index is added to a populated table, each replica needs its own
exact count of stored vectors. After checking the group, physical root
generation, active catalog, and index configuration, a chunk-vector replica
can initialize the count from a pinned snapshot plus concurrent artifact
changes. Replay needs this count even while producers are still running.
The scan cannot advance the source cursor, run a provider, or start a shadow
rebuild. Admission can retire only after ordered outcomes cover the current
source range and the local projection worker proves its serving generation.

## Cold migration of a Raft raw shard

The host provisions a unique migration ID, a source group and voter set, an ordered destination roster and the hash of the exported raw application snapshot. It drains work and stops every source voter. Each source acquires the same exclusive WAL lock that its Raft runtime holds while serving. Preparation checks the stored voter set, final log term, committed and completed application indexes, absence of an uncommitted suffix and the digest of the local application image. The controller can hold all preparations and abort by releasing them before it seals the first voter.

After the first seal, the controller must keep the sources stopped and finish the same plan. Each voter appends its authenticated terminal record to its own WAL and syncs it before returning a receipt. Reopening that voter can recover a lost receipt. The destination verifies every original voter's receipt and compares the plan digest to the current control-plane authorization. The host provisions the verification key and authorized digest independently of the migration package. This requires access to every source disk, including the disk of a previous leader. Preserve the package and snapshot through cold recovery and fence backup restores and external workers separately.

A fresh destination uses a separate directory. Its QPL4 manifest binds the receiving group to the migration digest and starts the ordered log at the final Raft index. The application snapshot and its origin marker publish together. A retry can resume after either the manifest or projection was written. The first new command takes the next index. Historical Raft commands and their request IDs are outside the imported QuePaxa log. The current host path supports a fixed-membership raw shard. Native document and metadata migration and destination-validated worker tokens still require qualification.

The [handoff model](../../specs/tla/QuePaxaRaftHandoff.tla) explores an in-flight source entry and competing destinations. TLC checked 968 distinct states. Removing a clean source tail, all-source receipts, durable seals, destination identity binding or snapshot verification produces a counterexample.

For native document shards, the offline source seal binds a catalog
incarnation, table identity, routed application, and named image producer in a
separate plan format. The source and destination rosters must be disjoint.
Every old voter locks its Raft WAL and verifies the same fully applied cut. The
producer also checks the native snapshot bytes and application manifest against
the approved plan. Native destination preflight requires an independently
approved digest, an enrolled target voter, all old seals, and the exact image.
It yields the origin for the new history at the old Raft index. The destination
uses a QPL6 manifest to persist the imported base separately from any later
membership cut. Successors retain the same base when they transfer the
post-import history, and older WAL readers refuse the new manifest. A pending
destination can resume with the same authenticated package. It publishes its
application checkpoint after the image installer completes, and its result
journal begins with the first QuePaxa command after the imported cut. Offline
staging uses the native storage kernel to install the physical table and its
replicated projection. It checks both persisted origin markers before marking
the replica ready. Tests cover interruption before checkpoint publication,
durable result replay, and successor recovery. The linked storage test uses a
real native image with fixture source seals and checks idempotent staging, a
write above the imported cut, and persistence after a cold reopen. Operator
entry points and metadata placement publication are outside current qualification.
[Native bootstrap tests](../../bench/consensus/handoff_fixture.zig) ·
[Linked storage test](../../pkg/antfly/src/data_runtime_test_root.zig)

## Replacement qualification

The opt-in native-first table profile binds a distinct application identity at enrollment. For ordinary mutations on simple physical tables, it checks the shard projection’s predecessor and ownership before applying the native mutation. The projection then records the result, original committed entry and watermark in one durable transaction. A certified rejection advances the watermark without projecting its puts or deletes. If the native write finished before a crash, its ordered receipt makes replay idempotent. If the projection finished, recovery checks the original term, index and bytes and reuses the recorded outcome. The shared checkpoint advances after both stores finish. This profile still requires deployment and snapshot transfer qualification.

The table checkpoint can package two application images and the complete result journal at an authenticated cut. The receiving voter must independently retain the matching committed history. Restore checks the value and prefix hash of every result, including typed rejections, before touching the destination. A pending checkpoint fences startup while an offline installer restores both images. An interrupted install can resume with the same authenticated package. The restored checkpoint publishes after the images and results are durable and remains readable across subsequent applies. Older binaries refuse the pending and restored checkpoint formats. The transfer path still needs the physical table image capture and installation wired into the replica lifecycle.

The [cold return model](../../specs/tla/QuePaxaToRaft.tla) describes a return to a fresh Raft history after QuePaxa accepts a write. It assumes a durable terminal QuePaxa decision, authenticated snapshot and ordered application. Raft admission requires both the snapshot at the terminal cut and the original request receipt. Otherwise a late retry can increment a value already included in the snapshot. TLC checked all 24 reachable states for one increment and two possible destinations. Disabling any individual check produced a counterexample covering a competing destination, a crossed snapshot, a missing image, a repeat increment, or an unfenced source. The model is a specification for the reverse migration path.

An ordered QuePaxa group can choose a `QPR1` terminal record at one exact cut. The record carries a digest of the host-authorized Raft plan. Voting, decision and replay all check the cut. A successful seal closes the old epoch and authorizes no QuePaxa successor or history receiver. Hosts can recover the winning plan reference from the sealed WAL. Every source voter must support `QPR1` before a host attempts this operation. Raft imports the image with its original request receipts under a durable startup guard.

The return-package verifier authenticates the source and destination incarnations, the pre-seal history hash, the snapshot bytes and the ordered receipt stream. For a plan without a named image source, each signer checks the image it captures at the applied cut and reads each original command result from its durable application journal. The receiver requires a source majority and checks a separately authorized plan digest. A cold raw-shard test stages the image from two independently recovered source projections, reopens the returned Raft storage, and replays an original request through guarded admission. [Return package and tests](../../pkg/antfly/src/replication/handoff.zig)

When a committed command carries a logical request fingerprint, each signing voter derives it from its own log. The signed receipt set commits that fingerprint separately from the exact command digest. Returned Raft hosts can use the canonical batch to look up the imported outcome without proposing those bytes. Exact-only packages and receipt stores retain their original encoding. The identified receipt manifest uses a new version so an older return reader refuses it during startup.

The source peer can draft a return package from a locally applied prefix. It pins the snapshot and reads the receipt journal under the apply lock, then materializes the image outside the lock. A draft has caller-supplied limits on scanned entries and exported image bytes. The controller authorizes the resulting digest independently. If a command advances the prefix before the seal, the source refuses the stale cut. [Source export](../../pkg/antfly/src/replication/return_export.zig)

Native data shards export the pinned native database and raw projection as one return image. The plan binds the payload and any application manifest, and the export limit covers both. A plan can name a source voter whose image is independently approved and bound into the terminal decision. That voter attests to the exact bytes at the application cut just before the seal. Other voters attest to their durable sealed history and original command results. The receiver requires a majority that includes the named source, so voters with different physical layouts can certify the same handoff. Retain the approved image and its source attestation for retries. Independent logical verification of the full physical image remains open.

The raw shard importer stages the verified image and replay receipts in one durable projection generation. Its first Raft WAL record is a durable startup guard recognized by older readers. The initial Raft checkpoint is written after the projection publishes and carries those receipts from its first snapshot. A retry verifies the exact same authorized plan and snapshot. Subsequent Raft snapshots carry a receipt manifest and the original outcomes in request-ID order. The importer checks the count and digest and rejects a replacement that omits or changes a previously mounted receipt set. Ordinary Raft startup refuses the directory before and after WAL compaction. Guarded startup refuses a return whose payload has reached disk but whose checkpoint has yet to reach the WAL. It preserves the staged payload and manifest so an exact retry can finish the checkpoint. Every new checkpoint carries the guard, and the explicit return opener checks the separately supplied plan digest and the projection’s complete receipt set. [Storage staging tests](../../bench/consensus/handoff_fixture.zig)

The managed Raft host can mount an explicitly authorized raw-shard return with the same durable application used for apply and snapshots. Identified local proposals check the mounted plan and exact command digest. An imported command returns its original index and stable result, including deterministic rejection. Reusing an imported request ID with different bytes fails before append. The Raft leader rejects byte-only appends to the returned shard, including batches and forwarded proposals. Fresh proposals still carry the ordinary Raft acceptance guarantee. The host drops forwarded proposals before stepping Raft because the peer wire carries no request identity. Membership changes are fenced because a new voter needs the same durable startup guard before it can lead. Startup checks the authorized roster against the durable configuration and rejects retained membership entries. The loopback test stages three separate Raft voters, reopens a majority with the former leader offline, and verifies the original receipt and fresh writes on the new leader. The linked native test stages a disjoint three-voter Raft group. It applies an ordinary document write, cold-starts a majority with the former leader offline, replays the imported request on the new leader, rejects a changed payload, and applies another write. When the former leader rejoins from its older disk, it catches up over Raft HTTP. A native return plan can opt into local identified Raft proposals with `identified_rows`. The option changes the signed plan digest and must be staged on every target voter. For each entry, ordered apply checks the receipt journal before mutating the native database. Repeated keys consume their committed slots and preserve the original result. A changed payload records a conflict in its own slot. The public HTTP batch route accepts fresh keys for single-shard document writes with `sync_level=write` under an authorized `identified_rows` plan. It waits for application and responds to retries from the receipt journal. A key reused with a different batch returns HTTP 409. A returned Raft follower forwards the request identity and catalog fence to the elected replica over a separate authenticated endpoint. A peer that lacks this endpoint cannot accept the request through the ordinary batch route. On a mixed-engine data server, an authorized native return reserves its target route before the listener starts. It exposes Raft routing after the authorized persisted replica has completed durable reconciliation and joined the live Raft host. Failed reconciliation keeps the target unavailable, and subsequent rounds preserve an already published route. Deployment cutover orchestration remains open. [Raw admission integration test](../../bench/consensus/http_replication_test.zig) · [Native handoff integration test](../../pkg/antfly/src/data_runtime_test_root.zig)

The hosted WAL client requests a synced append through the storage-owner ABI. A synchronous backend can acknowledge the native commit directly. An asynchronous backend must complete the native sync before returning the assigned log position. The device test crashes immediately after that receipt and reopens the WAL in both configurations. It also injects a failed sync and checks that the owner clears the output receipt. Replacing synced append with ordinary append in a negative control lost the acknowledged entry in the asynchronous configuration. [Storage-owner power-loss test](../../pkg/antfly/src/storage/kernel_wal_owner.zig)

The storage-client compatibility check linked the provider and client from opposite sides of the synced-append change (`a24309d026` and `fce3f2656c`). With asynchronous durability enabled, the previous provider rejected the candidate client's synced append and its last log position stayed at zero. Both combinations then accepted a positioned append at 7 and an ordinary append at 8. This checks the private storage ABI independently of rolling whole metadata executables. [Append request layout](../../pkg/antfly-embedded/src/storage/kernel_owner_abi.zig)

| Deliverable | Evidence required to advance |
| --- | --- |
| Shared deterministic campaigns | Run [the paired VOPR gate](../../VOPR.md#paired-raft-and-quepaxa-campaigns) before release. Transaction, topology, recovery and worker histories must replay exactly on both engines and agree at the application boundary. Require the full 24-schedule topology matrix, including the hosted HTTP cross-check. A missing schedule, a failing seed or a divergent replay blocks qualification. |
| Recoverable ordered log | Three and five replicas on independent WALs. Acknowledged batches and payloads survive a minority failure and an unclean restart. VOPR checks identical applied prefixes, validity, request deduplication and eventual catch-up after healing. |
| Reads and work ownership | Linearizability histories cover reads during partitions and restarts. Committed per-group ownership epochs fence publication at the shard and any external effect destination. Metadata reconciliation, enrichment and transaction recovery pass handoff tests. |
| Membership, snapshots and bounds | A configuration transition preserves quorum intersection or seals the old configuration before activating the successor. Snapshot restore, compaction, learner catch-up, rolling restarts and disk exhaustion preserve all acknowledged writes. Memory, queues and retained WAL have tested bounds. |
| Host integration | Both metadata and data exercise real transport, storage, application and operational diagnostics. Run the existing split, merge, transaction, backup, restore and disaster-recovery suites against both engines. |
| Compatibility and release | Preserve Raft upgrade coverage, recover QuePaxa state written by the release build, and fail closed on unsupported formats or features. Compare p99, longest commit gap, throughput, bytes, fsync cost and resource use under the same workload. Change defaults only after this evidence and operational review. |

Replacement covers the full Antfly data and metadata API surface. Use the existing distributed suites through the normal server entry points with each engine. The workloads below identify which consensus-dependent guarantees those suites need to exercise.

| Workload | Qualification through normal entry points |
| --- | --- |
| Data mutations and queries | Document and SQL writes, conditional writes, deletes, bulk requests, lookups, scans, query and index visibility. Verify request deadlines, cancellation, results after retry, and consistency across writer loss. The [row benchmark](../../bench/consensus/README.md#server-side-batch-limit-sweep) covers the first throughput workload. |
| Metadata catalog and topology | Table, schema and index lifecycle, system catalog transitions, node and store registration, replica placement, split, merge and retirement. Verify read barriers, exact transition receipts, concurrent changes and reconciliation after an ownership handoff. The [hosted catalog adapter](../../pkg/antfly/src/metadata/quepaxa_catalog_http.zig) and [Raft metadata service](../../pkg/antfly/src/metadata/service.zig) are the two server paths under qualification. |
| Distributed coordination | Cross-shard transactions, recovery and cleanup, enrichment and index work, agent jobs and changefeeds. Pause workers between obtaining authority and publishing, move ownership, then verify that destinations reject stale publications. The [agent voter host](../../pkg/antfly/src/metadata/agent_voter_host.zig) and [transaction recovery adapter](../../pkg/antfly/src/data/quepaxa_recovery.zig) give starting points for the shared host tests. |
| Operations and recovery | Replica addition and removal, rolling restarts, catch-up, backup and disaster recovery. Verify the application image, retained request outcomes and ownership fences at the same cut using the [data server's QuePaxa table mount](../../pkg/antfly/src/data/quepaxa_table.zig). |

This is the first release of QuePaxa. Qualify fresh clusters, rolling restarts,
and recovery from WALs, snapshots and backups written by the release build.
That build establishes the QuePaxa compatibility baseline for future rolling
upgrades. Prerelease QuePaxa formats and migration between replication modes
are outside this release qualification.

Compare both engines on matched acknowledged outcomes and consistency settings. Measure independent and contended data writes, mixed reads and writes, catalog changes under data load, and the duration of interruptions during topology and ownership changes.

The public register history test checks the same strong read and write
operations across a consensus network cut, writer loss, and a cold
restart on both stacks. It checks real-time ordering for one or two
writers and concurrent readers of a single document, including when
the public client loses a committed write's reply.
[Public register history](../../bench/consensus/README.md#public-register-history-across-a-consensus-partition)

The metadata-only fixture compares exact SQL catalog receipts after a
lost reply, loss of quorum, and two cold majority restarts. It checks
the physical table IDs and descriptions through both recovered voters.
It also creates, renames, and drops a query source through the prepared
catalog path. Both survivors must return the original receipt for each
operation after the source is gone.
[Catalog receipt recovery](../../bench/consensus/README.md#metadata-catalog-replies-after-writer-loss)

### Public catalog admission

The [metadata control plane](../../pkg/antfly/src/metadata/METADATA.md#adding-a-catalog-operation)
binds the same application handlers to Raft and QuePaxa. The
[operation policy](../../pkg/antfly/src/system_catalog/operation_policy.zig)
declares the required grant, read consistency, retry behavior, submission
boundary, wire envelope and decoder for each command. These entry points
use that policy through the shared dispatcher.

| Entry point | Public operations and admission |
| --- | --- |
| [Resource HTTP](../../pkg/antfly/src/api/system_catalog_http.zig) and [table creation](../../pkg/antfly/src/api/httpx_handler.zig) | Ordinary mutations cover tables, databases, namespaces, tablespaces, graphs and query sources. Tablespace assignment and clearing have routes for tables, namespaces and databases. Graph definition changes require decoder activation. |
| [Ordinary SQL](../../pkg/antfly/src/api/sql/catalog/ordinary_catalog.zig) | Database and schema comments use ordinary mutations. Table and column descriptions use relation commands. Views and security labels carry their typed payloads. Collation create, rename and drop go through preparation and durable admission. |
| [SQL lifecycle](../../pkg/antfly/src/api/sql/catalog/catalog.zig) | Coordinated database retirement owns SQL DROP DATABASE. The ordinary REST restricted drop has a separate content and owner check. |
| [Replication DDL](../../pkg/antfly/src/api/sql/catalog/replication_ddl.zig) | Publication DDL carries its own envelope. Subscription create, alter and drop use prepared commands. |

[Security labels](../../pkg/antfly/src/system_catalog/security_labels.zig)
use envelope revision 13. Admission checks both the revision and the
payload before selecting a decoder. Ordinary labels require version 233.
An SELinux approval or authority update requires version 388. Unknown
envelopes still require the current decoder.

A [journaled SQL mutation](../../pkg/antfly/src/api/sql/recovery/catalog_recovery.zig)
can report an upgrade requirement immediately when the catalog proves that
it rejected the request before submission. A bare HTTP 426 does not prove
that. After possible submission, the gateway checks the original receipt
and returns a recovery token if the outcome remains uncertain.

[Managed table reads](../../pkg/antfly/src/system_catalog/replicated_reads.zig)
share administrative authorization and projection for point routes, range
plans, enrollment status and readiness. Each engine obtains a quorum read
before consulting the local catalog. An ordinary table returns JSON `null`
for all four calls, including after a cold restart. A voter that cannot
establish a quorum must report unavailability even when no grant exists.

Native primary point routing, backup plans, backup routes and drop target
lookups also read the shared projection. Preparation, writer and resume
cuts, retirement routes and canceled restore range and mount lookups use
the same quorum check. Restore destinations and publication
observations require administrative authority and the stored topology
activation. [Paired document recovery](../../e2e/antfly/test_replication_recovery.py)
checks that ordinary documents never acquire native destinations, backup
plans, reclaim cuts or drop targets. Drain scope and retirement support
verification also require a current read. File offers, enrollment tickets,
work pages and cohort attestations retain the store signature and purpose
checks. Checkpoint authority requires an administrator.

### Catalog routing and discovery

A [data gateway](../../pkg/antfly/src/data/runtime.zig) that needs a
linearizable table route shares the caller's deadline across metadata
voters. When the budget allows more than 500 ms per voter, it caps the
first pass at 500 ms each. A second pass can use the remaining budget.
A successful reply must still prove the current route. Permission
failures and cancellation end the lookup immediately. A single voter
can use the entire budget from the first attempt.

Both metadata processes register [the same catalog routes](../../pkg/antfly/src/metadata/http_server.zig).
The [compact peer and planning views](../../pkg/antfly/src/metadata/compact_snapshot.zig)
share placement and store evidence. The peer view supplies registered addresses
and a revision for worker callbacks. The planning view retains table identity,
SQL persistence, ranges and merged group status while omitting definitions.
Neither view replaces a complete admin snapshot.

A restarted data voter may keep its identity and move to a different peer
port. A public read can route through another replica while the local writer
still has the old address. If the admission read for a direct row mutation
cannot obtain a quorum, the writer checks the registered peer addresses
once within the request deadline. It can update an existing route for the
same group and metadata incarnation. A newer local update takes precedence
over a delayed reply, and discovery cannot reopen a removed route.

Only an address change permits a new admission attempt. The writer still
has to verify the mount, establish a fresh quorum and check the receipt
against the applied prefix. This path ends before proposal. After possible
submission an uncertain outcome still requires reconciliation.

A routing notification wakes waiters to read the durable cursor. A caller
that needs proof of absence must also pass the backend's read barrier.
Graph journal admission returns the active decoder version, metadata group
and incarnation after checking the membership. A cached activation alone
cannot authorize publication during quorum loss.

The [paired recovery workload](../../e2e/antfly/test_replication_recovery.py)
checks these views against full inventory, route ownership and retirement
checks before and after reopening cold metadata and data majorities.

### Catalog lifecycle

The shared dispatcher selects [the lifecycle handler](../../pkg/antfly/src/metadata/catalog_lifecycle.zig)
at compile time for managed storage and native primary commands. Register
the handler there once after defining the call. A new transition must
also declare its decoder requirement. The registry derives the required version from the
wire payload, including rotation and restore variants. QuePaxa requires a
matching membership activation and a conditional proposal at the validated
prefix. Each adapter supplies its own read barrier and application receipt.

The [request session](../../pkg/antfly/src/metadata/catalog_session.zig)
carries the backend through preflight, submission and observation. Wait for
application outside the admission lock. A failed observation after admission
leaves the outcome unknown. Only retry a single conditional mutation when
the backend proves it lost its slot. Multi-step workflows recover from
their durable state. Worker reads and proposals retain the original work
token across those steps.

QuePaxa requires the managed document confirmation decoder (383) for
publication, including SQL grant binding to the catalog cut (382). All
catalog voters must support that floor. Existing routes also require a
current activation before they can issue grants. The older publication
wire format alone cannot establish the revocation guarantees.

Both servers resume unfinished enrollment through the same bounded sweep.
The scheduler captures the assignment before dispatch and discards the
cursor when the owner generation or incarnation changes. A local candidate
only triggers work. The session checks the reservation at an authorized cut.
The [paired process tests](../../e2e/antfly/test_managed_enrollment.py)
exercise client disconnect, grant revocation, data leader replacement,
an interrupted drain, and replay of an old deletion after name reuse.

The server supplies the replica HTTP executor and credentials separately.
A QuePaxa catalog can coordinate existing Raft data voters. Native mounts,
fences and checkpoint approvals still need data voter proofs. Catalog
activation alone does not grant permission to serve data. Qualify the
encrypted lifecycle separately for each supported data voter configuration.

Managed relational writes keep their [operation ticket](../../pkg/antfly/src/api/sql/execution/managed_relation.zig)
across metadata ownership changes and data checkpoint installation.
The issuer can route a fresh journal read to the new owner while a
previously opened compare stays fenced. After a lost response, observe
the original ticket with the same principal, statement and bound values.
An unavailable observation leaves the outcome unresolved. A committed
zero-row result remains final even if a matching row appears later.
The [checkpoint runner](../../e2e/antfly/README.md#packaged-transport-and-recovery-qualification)
checks the default and AES-GCM file ciphers under both catalogs. The
QuePaxa catalog cases run with both Raft and QuePaxa ordinary shard hosts.
In all three profiles, the protected files have a separate Raft cohort.

The [paired catalog tests](../../e2e/antfly/test_system_catalog.py) cover
cold recovery for these SQL payloads. Connected subscriptions require
a dedicated PostgreSQL logical publisher. Both engines passed initial
copy, WAL replay, credential issuer loss, disable across cold restarts,
re-enable and slot removal against PostgreSQL 18. These external cases
run separately from the self-contained recovery matrix.

### Rolling recovery

The shared rolling restart test runs the full metadata and data stack on
each engine. It requires a document commit, SQL DDL commit, and strong read
while each voter is offline, then verifies acknowledged state and exact
catalog receipts after reopening cold majorities.
[Distributed rolling restarts](../../bench/consensus/README.md#rolling-restarts-of-the-distributed-servers)

The [backlog variant](../../e2e/antfly/test_replication_recovery.py)
adds eight writes while each data voter is offline. Each write inserts a
unique row and overwrites the same shared row. After a cold restart both
surviving gateways must return all 31 rows by strong lookup, SQL and
full-text search. The search also checks that superseded terms are gone.

An interrupted index rebuild must resume from its own snapshot and repair
intent. The serving index can advance under the same name while the
candidate is paused. Borrowing its position caused one QuePaxa voter to
report complete replay with five of seven documents. The [storage tests](../../pkg/antfly-embedded/src/storage/db/db.zig)
force that ordering during replay and activation. With separate checkpoints
the original rolling scenario passed 32 consecutive QuePaxa runs.

Raft placement fallback now leaves the receiving voter time for a leader
hop before starting a blind forward. An observed 58 ms transport budget
left just 8 ms after the response reserve. A timeout after possible
delivery still returns an unknown outcome. Both rolling scenarios passed
on each engine with the combined changes, followed by ten more Raft runs
of the original scenario. These were stripped Debug correctness checks.

The public transaction suite runs the same cross-table optimistic transaction on three metadata voters and three data voters, with Raft or QuePaxa in both roles. It verifies two separate shard groups and checks that each publishes its committed row at the default sync level and at `write`. It also submits a write-level transaction through an API process that hosts neither group. [Public transaction suite](../../e2e/antfly/test_transactions.py)

A shared foreign-key cascade test passes for both engines when a participant voter crashes after the coordinator commits or when the proxy drops the reply to an applied participant decision. QuePaxa also passes when the submitting API process is killed after the durable decision with participant delivery still blocked. The test checks that the original rows disappear on all voters and that the same key can be reused with UNIQUE and foreign-key enforcement active. In QuePaxa, a recovery attempt holds one committed shard ownership token through delivery, acknowledgement, and cleanup. A stale token is rejected at publication and the current owner can finish the work. [Foreign-key recovery suite](../../e2e/antfly/test_relational_integrity_recovery.py) · [Shard work handoff test](../../pkg/antfly/src/data_runtime_test_root.zig)

The distributed backup suite runs the same workloads against Raft and QuePaxa in six server processes. Both engines restore a three-shard table after loss of the metadata process that coordinates its job. With both portable and native archives, the mixed workload verifies ordinary documents, expression-index query results, and row versions after a coordinator crash and a later data-voter crash. When a pinned artifact is missing, both engines fail the damaged restore and can restore the explicitly selected healthy table. QuePaxa can provision a private owner for an unplaced shard during cancellation so it can record the required cleanup receipt. The catalog records support for this command after all voters advertise its decoder. [Distributed backup suite](../../e2e/antfly/test_backup_restore.py)

The same suite verifies that an incomplete selection stays out of backup
discovery across a cold metadata quorum restart. Both engines can reuse that
backup ID once the missing table exists. The retry publishes native and
portable manifests bound to the original table and shard identities.

The [hosted recovery harness](../../bench/consensus/README.md#mixed-reads-and-writes-through-the-public-api) covers indexed writes and strong point reads through the data server with either engine. The same foreign-key scenario passed with Raft metadata and data and with QuePaxa metadata and data. It verifies durable catalog publication, constraint enforcement after cold metadata and data restarts, and a child insert racing a parent delete. The SQL runs also recovered sequence allocations and retirement after cold metadata restarts. The mixed-engine run published `ALTER COLUMN … SET NOT NULL` through QuePaxa metadata and verified enforcement on Raft data after cold metadata recovery.

The `AFMCATL1` catalog group commits the configured metadata incarnation before admitting catalog commands. Its storage transaction publishes the catalog changes and verified history checkpoint together. The committed receipt binds the request ID, command digest, committed prefix and catalog incarnation. A second voter can verify the receipt and apply the command using its own WAL, catching up from a quorum if needed. The catalog service retains its own admission and result interpretation. The metadata HTTP fixture creates a table and range, completes the create using its receipt on a surviving quorum, drops them, and verifies the drop receipt after reopening the WAL and projection. [Catalog adapter](../../pkg/antfly/src/metadata/quepaxa_catalog.zig)

The adapter can also condition a write on the prefix used to authorize it. It checks the cut's catalog incarnation and history hash, then proposes only in the next slot. An intervening decision requires the caller to repeat its catalog or ownership check before admitting new work. The lifecycle fixture checks that a stale cut and a crossed prefix fail before the table is removed.

Catalog worker assignment uses a dedicated row in the same ordered projection. The controller supplies the expected predecessor generation, and the assignment's committed index becomes the new generation. A worker token identifies its engine, group, incarnation, node and generation. The destination reads the assignment at an applied quorum cut and conditions publication on the next slot. An inherited assignment expires when a new configuration activates. The HTTP test transfers work away and back and checks that the first token cannot publish even after its node regains the assignment.

The hosted catalog owner runs the shared SQL notification reclaimer within a
bounded maintenance pass. The catalog checks the worker token before proposal,
and the SQL lock reducer checks the journal cut before applying cleanup. The
linked test transfers ownership after the first worker reads a reclaimable
block, rejects its delayed publication, and verifies reclamation on both stores
after the successor commits it. Raft captures the catalog incarnation, local
node and term before the scan and rechecks them under the proposal lock.
Both adapters reject cleanup without a worker token. The Raft test also
transfers leadership away and back before resuming the old publication.
[Metadata replication tests](../../bench/consensus/metadata_replication_test.zig) ·
[Raft leadership transfer](../../pkg/antfly/src/metadata/agent_authority_test.zig)

The managed catalog voter uses the shared replica directory claim and serving marker. It verifies the catalog checkpoint against its WAL before it registers the peer. Recovery requires the enrolled projection and can finish applying a receipt that committed before shutdown.

Hosted catalog compaction writes the authenticated checkpoint to a staged generation file from a pinned projection. A lagging voter verifies the file and its WAL anchor before selecting the generation. At publication, the checkpoint must still cover the recipient’s latest observed slot and agree with its committed prefix. The recipient copies any additional payload custody into the staged WAL before making it visible.

On hosts with file mapping, restart and live catch-up borrow the authenticated checkpoint bytes while applying rows in the metadata store's installation transaction. Capture validates the pinned catalog rows in memory and streams their binary encoding into the authenticated file. Current peers cap each transfer at 16 GiB.

During data and catalog repair, the donor pins one open checkpoint per
requesting voter. Compaction can replace the current generation while the
receiver reads the pinned file. The pin expires after a minute without
forward progress. Duplicate requests do not extend it.

The receiver keeps one partial image in its replica root. It syncs the
image before recording progress at intervals of at least 64 MiB, at the
last chunk and on recoverable interruptions. A restart discards any tail
beyond the synced offset. Resuming requires the same enrollment, checkpoint
index, history prefix and image identity. A different donor can continue
an identical image. The host still verifies the full image and history
before selecting the new WAL generation.
[Voter repair tests](../../bench/consensus/README.md#live-voter-snapshot-repair)

Stripped ReleaseFast data and metadata servers from `e038941a8e` passed
live and cold recovery of a lagging QuePaxa catalog voter after compaction.
The same builds passed the catalog rename and identity recovery workload
on Raft and QuePaxa. [Catalog recovery tests](../../e2e/antfly/test_system_catalog.py)

The catalog and hosted agent voters share the replica host for opening the WAL, metadata projection and peer registration. The host can borrow a listener's router and drains only its own registration on shutdown. The hosted catalog test uses three existing HTTP listeners, stops a catalog voter without stopping the other group on that listener, and reopens the voter to recover its committed receipt and worker assignment.

The hosted catalog can supply the existing authoritative routing HTTP handlers. Each routing projection, change token, owner-readiness check and decision-admission check starts with a quorum read, then reads the existing metadata projection under the caller's budget. The hosted test uses the normal metadata HTTP client after proposer loss and checks that a survivor with a warm projection refuses an authoritative read after losing quorum. [Catalog routing adapter](../../pkg/antfly/src/metadata/quepaxa_catalog_http.zig)

Both hosts enter the [same dispatcher](../../pkg/antfly/src/system_catalog/operations.zig).
The request session keeps voter reconfiguration, assigned restore execution
and replicated session journal primitives behind explicit protocol requirements.
For shared projection reads carrying metadata
work authority, the quorum read verifies the assignment before opening
the projection. The [catalog test](../../bench/consensus/metadata_replication_test.zig)
reads the write-validation revision, reopens a surviving voter and
transfers ownership. The previous token fails with `NotLeader` and the
current token returns the same revision as an ordinary quorum read.
Store retirement tickets still require a signed, store-bound request.

The hosted catalog also supplies the existing table create and drop HTTP handlers. They use the shared topology admission, derive the range and retirement fences from the catalog, and condition each proposal on the applied read cut used for admission. The application profile covers the table lifecycle decoder, including lake index cleanup during drops. Commands that require a newer decoder are rejected before proposal. Success follows exact receipt verification, durable application and projection checks. The HTTP test creates a sharded table, drops it, and recreates it with fresh range identities.

The hosted catalog serves the shared table-retirement workflow for manifest preparation, reservation, work discovery, and exact outcome lookup. Submissions use the existing binary route and administrative grant, with admission fenced by the QuePaxa catalog prefix. The metadata HTTP suite reserves and cancels a retirement on a surviving quorum. A repeated cancellation returns its original receipt. The data worker acquires ordered shard authority before committing a source fence. The catalog publishes the removal after validating the owner receipt against the reserved plan.

SQL `TRUNCATE` uses the restore job's durable plan to replace the selected
table generation. On QuePaxa, metadata reconstructs the expected source
fence, handoff seal or external parent command from the admitted plan. It
checks the command digest, phase, placement and current job worker. The data
voter checks the shard assignment at ordered publication. An external parent
keeps its fence until the owner verifies the activation decision and then
the published receipt. The
[distributed scenario](../../e2e/antfly/test_relational_integrity_recovery.py)
truncates a referencing child, reuses the parent key and checks the new
reference after a cold restart of both voter groups.

The QuePaxa metadata process runs the same database and schema retirement
coordinator as the Raft-backed API. Each background catalog transition uses
the committed worker assignment, durable scope identity, and expected
revision. Shard effects remain with the data owners. The metadata HTTP suite
submits an empty database retirement through the signed scope-retirement
route and retries it through a different voter. After a worker handoff, the
former worker's drain is rejected and the new worker removes the database.
Raft metadata workers bind the catalog group, incarnation, node and term
before scanning retirement, abandoned temporary namespace, lock expiry and
prepared transaction work. The proposal path rechecks that token under the
Raft runtime lock. A resumed pass cannot exchange its old token for a new
term on the same node. Concurrent data workers retain their separate
participant and registry revision checks.
[Scope coordinator](../../pkg/antfly/src/api/scope_retirement_coordinator.zig) ·
[Transaction maintenance](../../pkg/antfly/src/api/sql/session/prepared_coordinator.zig)

The [production process fixture](../../bench/consensus/README.md)
also exercises populated `DROP SCHEMA CASCADE` and `DROP DATABASE` through
both engines. It checks publication and recovers the same committed receipt
after a cold metadata majority restart.
Transaction session forwarding tracks whether the request may have reached
the execution owner. A gateway may take over an expired session and execute
a mutation locally only when the forward was never sent. If the owner is
unreachable while its lease is active, a pre-dispatch rejection returns
HTTP 503 with `Retry-After`. A lost response after possible delivery returns
an unknown outcome without retry advice. Reconcile the transaction ID before
attempting another mutation. The [session recovery scenario](../../e2e/antfly/test_transactions.py)
stages increments on either side of a savepoint and reopens cold metadata
and data majorities. QuePaxa recovers the session from metadata with the
issuer offline. Raft keeps its session on the issuer's disk, so a surviving
gateway must reject rollback until that process reopens. Both cases roll
back the second increment, commit and retry through another gateway. The
final balance must include the first increment exactly once.

The [remote journal](../../pkg/antfly/src/metadata/remote_transaction_sessions.zig)
checks a cached SQL session with a point read of at most 128 bytes. The
catalog reads the session prefix and its cache watermark together. An
unrelated heartbeat can advance the journal while the gateway is admitting
a rollback. In that case the catalog must prove the requested key stayed
unchanged through every intervening epoch. The lease still has to match
the original owner and tenure. A missing change record, a replaced key or
a wider scan invalidates the stale read. Only admission can start again
from a fresh cut. The gateway cannot replay a statement on this evidence.

For a scoped rollback the [SQL coordinator](../../pkg/antfly/src/api/sql/session/prepared_coordinator.zig)
checks the retained seal, the terminal decision and the release acknowledgment
in one durable observation. A previously aborted session can still own locks.
The coordinator must finish that release before detaching the transaction.
Once both steps succeed a second journal read could expire and falsely
report an unknown outcome. The gateway uses the completed rollback directly.

Once a statement has durably published a rollback command, a gateway can
observe that command again after losing its reply. It checks the original
ticket, principal and execution instance before advancing the outbox.
The owner, command source and work marker share one catalog read. A change
to any observed key still invalidates the write. All delivery attempts
share the cleanup deadline. The [lock ownership scenario](../../e2e/antfly/test_sql_population.py)
passed on both engines at `a734928d74` with four statement timeouts,
rollback, a prepared transaction and a cold majority restart.

For [distributed transactions](../../pkg/antfly/src/api/distributed_txn.zig)
the first participant holds the decision. After a committed decision,
acknowledging follower delivery uses the remaining foreground budget,
including any fallback to individual acknowledgements. If delivery cannot
be confirmed, the coordinator retains the participants for recovery. It
can report pending propagation without inviting a new transaction.

The [catalog session test](../../e2e/antfly/test_system_catalog.py) stages
a write, renames its table and creates a replacement under the original name.
A second stage targeting the replacement must conflict. After both quorums
restart, a commit and its retry must preserve the original response name and
write only to the renamed table. The test runs with the transaction protocol
already active and with ordinary marker writes only. In the latter case
QuePaxa must complete its first transaction on the surviving majority. Raft
can require the missing data voter to activate a new protocol version. If
BEGIN returns an unknown outcome, the test checks the durable session
status, restarts that voter and retries the same transaction ID.

The [SQL population and lock scenario](../../e2e/antfly/test_sql_population.py)
provisions a shared administrator instance on fresh authenticated servers.
A data gateway submits table copies and materialized view jobs, and the
metadata worker checks that principal against its local grants. The scenario
holds prepared row and table locks and session advisory locks across a cold
restart of both majorities. Both engines passed the paired run in 410.49
seconds on macOS arm64 with stripped Debug binary SHA-256
`bbf41f6e2078cd471a1f414ace7bc9647aae577299dca23083c0e88efea61a56`.
This is a separate run from the 94-scenario matrix below.

Remote SQL sessions pin a catalog incarnation and session epoch. A lagging
replica can trigger one quorum read at the same cut. A newer projection can
answer a point lookup only when every intervening epoch proves the key
unchanged. The [session record](../../pkg/antfly/src/metadata/transaction_session_record.zig)
retains up to 16 such proofs per group, each covering up to 64 keys.
Missing history and fingerprint collisions invalidate the proof. An exact
presence probe bounds a keys-only seek to the single key, so it can use the
same proof without transferring a sealed session payload. General scans
and counts require the exact epoch. Session admission can reopen a conflicting
read before execution and must check the original owner and any supplied
tenure again. An uncertain SQL mutation is never replayed by this path.

The stripped ReleaseFast servers at `e038941a8e` also passed the shared
SQL scope-retirement test on both backends. The test checks that schema
retirement preserves a sibling table, then drops the database with
`FORCE` and verifies the recreated database identity and both operation
receipts after cold metadata and data restarts.
[Distributed SQL scope test](../../e2e/antfly/test_system_catalog.py)

The [SQL command journal](../../pkg/antfly/src/api/sql/session/command_producer.zig)
separates control acknowledgments from permission to execute SQL. A fresh
read of the exact command record and its work marker can confirm a lost
registration, BEGIN, readiness or FINISH reply. Only a successful TAKE
grants permission to run the statement. A dispatcher that loses that
reply before handing off the statement can surrender its own permit.
Its private nonce prevents it from surrendering another dispatcher's
permit. An abandoned admission shares one five-second budget across
all probes and guarded writes. Once the executor holds the permit,
[FINISH](../../pkg/antfly/src/api/sql/session/command_execution.zig)
has its own ten-second cleanup deadline. Each FINISH compare reserves
one third of the remaining time, capped at two seconds, for a fresh
journal read. Only the exact unchanged EXECUTING record permits a
second compare with the same revision, digest and nonce. An unresolved
outcome never authorizes SQL replay.
The [fault tests](../../pkg/antfly/src/api/sql/testing/command_producer_test.zig)
drop control replies and interrupt receipt recovery across cold starts.

The January 1 UTC [managed enrollment run](../../e2e/antfly/test_managed_enrollment.py)
passed six relational checkpoint transfers. Each cluster compacted history,
restarted the donor, issued further pgwire writes and reopened the transferred
checkpoint. Both the default file cipher and AES-256-GCM passed with strict
post-quantum transport in each deployment.

| Catalog | Ordinary shards | Protected files |
| --- | --- | --- |
| Raft | Raft | Raft cohort |
| QuePaxa | Raft | Raft cohort |
| QuePaxa | QuePaxa | Raft cohort |

All six runs used the same stripped Debug executable on macOS arm64 with
local inference disabled. Its Zig sources match `6a5e18af62` and its SHA-256
is `d0e0059c3d9f8ac274b9e0d89a869e1ee214e31d2ccdcf2f71f89b3f961d3200`.
The metadata listener recorded SQL execution and prepared statement creation,
execution and deletion on both engines.

SQL relation boot claims and lifetime reads use the shared catalog handlers.
The first authorized operation activates the required catalog decoder.
Boot claims bind the enrolled physical root and current reporter incarnation.
The catalog worker can also reserve retirement of a temporary namespace
after its SQL owner is fenced. The handoff test rejects the former worker's
delayed reservation and checks that the new worker reserves the ended
namespace while a second live namespace stays available.
[Metadata replication tests](../../bench/consensus/metadata_replication_test.zig)

For `DROP DATABASE WITH (FORCE)`, it restarts metadata while the receipt is
pending and two data voters are paused. Both engines finish retirement when
the data quorum returns. After recreating the database under the same name,
the fixture checks that the old connection is rejected and a new one works.
The same harness verifies that a prepared transaction spanning two shard
groups still blocks database retirement after cold metadata and data majority
restarts. With the original data process offline, both engines can roll back
and preserve the original rows or commit and recover both new values after a
second cold restart. QuePaxa data workers drive the replicated lock cleanup so
forced retirement can finish while the original process is still offline.
The prepared-transaction worker also resumes a recorded decision after the
SQL request disconnects. In Raft it runs on the metadata leader. QuePaxa data
servers advance the same durable record using its expected revision and the
native participant checks. The process fixture kills the resolver after a
durable commit or abort and verifies that recovery finishes without a second
SQL request. In the abort case, both original values survive another cold
restart and both rows accept new writes. Recovery leaves private completion
with the originating command while its lease is active.

The [cold voter rejoin scenario](../../bench/consensus/README.md#cold-rejoin-of-a-lagging-data-voter)
uses an original three-voter placement on each engine. A stopped voter misses
32 acknowledged inserts, an update and a delete. It and an up-to-date voter
then reopen their own storage while the original writer stays offline. The
fixture checks the recovered voter's local applied position against the
writer's applied position and reads all affected rows from the recovered voter.
The log-loss variant parks that voter's shard directory and leaves its
durable enrollment marker in place. The affected shard refuses strong reads
when only one healthy voter remains. An unrelated shard on the same servers
continues serving reads and commits another write. Returning the parked
directory lets the original voter catch up.

Ordinary SQL views use the shared prepared catalog journal. The production recovery harness checks that a table and its nested views disappear in one catalog revision when `DROP TABLE … CASCADE` completes. It recovers the same committed operation receipt after a cold metadata majority restart. [Production recovery harness](../../bench/consensus/README.md#production-sql-reads)

The shared SQL sequence test drops the metadata reply after a successful
`CREATE SEQUENCE` and blocks the submitting gateway's outcome lookup.
The gateway returns a recovery token. A different gateway uses that token
after a cold metadata restart that excludes the responding voter. Both
engines recover the original sequence identity, generation, and catalog
revision from the receipt and accept a new catalog write.
[Metadata transport fault tests](../../e2e/antfly/test_metadata_mutation_discovery.py)

Logical table renames use the shared catalog mutation in Raft and QuePaxa. The distributed catalog test renames a table through REST and SQL, then renames its namespace and database. After restarting two voters in each role and stopping the remaining original voters, it verifies the original catalog identities, shard ranges, indexed rows, and the SQL comments on the database and namespace. It also updates a row through the renamed path and reads it from the other restarted data voter. [Distributed catalog test](../../e2e/antfly/test_system_catalog.py)

Schema updates and stamped definition replacements share Raft's catalog validation and outcome checks. QuePaxa conditions the replacement on the applied prefix used for validation. Its configuration epoch fills the existing receipt field named `term`, which identifies the replay position together with the index and catalog incarnation. The process fixture races two schema mutations at the same expected version and checks stale definition replacement in both engines. If another QuePaxa decision supersedes a stamped replacement, the metadata response proves non-application. The data server can retry the exact expected and replacement records within its request budget. A lost or inconclusive response still requires observation before replay.

The [shared catalog tests](../../e2e/antfly/test_system_catalog.py) use three
gateways to write documents, change the schema and observe the new revision.
The gateway checks ordinary documents against the catalog even when the
storage owner prepares rows atomically. A mixed batch containing one invalid
document must leave both keys absent. The test repeats that check after
cold quorum recovery. Native row preparation retains responsibility for
relational defaults and generated values.

The metadata executable can start this catalog with `--quepaxa-catalog PROFILE.json`. Give either three or five metadata processes the same fixed `--cluster` peer map, QuePaxa peer key and fresh catalog incarnation. Set the profile's `group` to `9223372036854775809`, the main metadata group, and choose a distinct local replica root on each node. Use `"mode":"provision"` for empty roots and `"mode":"recover"` to reopen each root with its WAL and projection. The dedicated peer key uses the same secret setting as hosted agent voters. The admin listener requires signed internal service requests for routing reads, administrative catalog snapshots and table lifecycle operations. Administrative snapshots capture persisted catalog records at a quorum-confirmed applied index. The listener reports ready after catalog activation. Agent dispatch, placement reconciliation, and distributed data service have separate qualification work.

With the distributed native secret store configured, each catalog voter
can handle the public secret routes. Configure the same scope and keyring
on every metadata voter and explicit reader grants for data nodes. Reads
cross a quorum barrier. Writes encrypt the collection before replication
and check its revision against the observed catalog prefix. If a later
revision obscures the result, inspect the current revision before retrying.
The [distributed secret tests](../../e2e/antfly/test_secrets.py) cover
concurrent publication, voter recovery, rotation and grant enforcement.

Metadata discovery and node and store registration use the existing signed metadata routes. Store decoder readiness publishes an activation tied to the catalog incarnation and voter membership. Registration checks the same store admission rules as Raft, conditions each command on the observed prefix, and verifies the applied store identity before acknowledging the request. For a combined registration, the store command follows the committed node receipt. If the store phase loses authority, the client receives an uncertain outcome and can inspect the catalog before retrying.

Store reports use the existing heartbeat, sparse update and chunked baseline routes. Both engines run the same update and baseline admission code and apply the same commands. QuePaxa conditions each write on the quorum-confirmed catalog prefix. An acknowledged retry returns the applied cursor. Reading the canonical report basis requires the same signed setting-authority grant as Raft. Both engines accept sparse embedding activity without advancing the durable report cursor. The hosted QuePaxa case checks that an isolated voter can accept a local sample and that the sample disappears when that voter restarts. [Catalog resilience tests](../../e2e/antfly/test_catalog_resilience.py)

A catalog profile can enable `"initial_placement": true` once every metadata voter runs a binary that supports the placement command. The hosted catalog uses Antfly's placement planner to select an initial voter set from registered stores. The complete set is published in one applied transaction, conditional on the planning prefix, and each replica receives a durable placement version. Existing placement history blocks a second bootstrap for the same shard. Initial placement waits for the configured replica count.

The shared autoscaling planner admits an oversized shard on its original
three-voter QuePaxa configuration after fresh reports agree on the voter set.
The median-key read requires a quorum. The catalog worker publishes admission
against the same catalog revision it used for planning, and cutover requires
signed receipts from both the source and destination quorums. The shared
process test runs Raft and QuePaxa on separate three-by-three clusters and
checks every seeded row after an automatic split and a cold data-majority
restart. It then commits an update and delete in each resulting range with one
cross-shard batch and verifies the effects through both surviving voters.
One scenario warms the transaction path before the restart. A second reopens
both data and catalog on cold majorities and commits its first cross-shard
write with a voter still offline in each role. It also checks that a
transaction using earlier document versions aborts across both ranges.
Raft's destination checkpoint activates the split decoder floor before
publication, while every voter can confirm support.
[Automatic split recovery test](../../e2e/antfly/test_backup_restore.py)

Automatic splits of tables with unique constraints or foreign keys use
the shared `distributed_quiescent_v1` handoff. Admission requires every
data store to advertise the coordinated integrity protocol and rejects
an in-progress schema migration. The source fences new mutations and
drains transactions before the destination imports the baseline.
The [relational split scenarios](../../e2e/antfly/test_relational_integrity_recovery.py)
restart a cold majority and check uniqueness across the new boundary,
claim reuse after deletion, and cascading deletes for references on
both sides of a child split.

A published restore retains its bootstrap identity. Split planning checks
the published owner against the current placement. The first split prepare
can initialize missing projection bounds from the ordered owner descriptor.
An explicitly stored range, including a full-keyspace range, takes precedence.
On cold reopen the storage owner authenticates the original bootstrap against
the bytes on disk. The published voter checks its current placement bounds
against the live catalog route. This preserves a narrower split source or
a wider merge receiver while rejecting a replacement bootstrap under the
same restore scope. Restore controls continue to check the plan bounds.
Overwrite publication retires the replaced table's QuePaxa placements in
the catalog transaction that removes its ranges. A pending voter replacement
and an overwrite reservation exclude each other.

The [restore scenarios](../../e2e/antfly/test_backup_restore.py) exercise
online merge and automatic split on restored three-range tables with both
engines. The split cases read the restored documents and all 96 later writes
through every data endpoint. The bounded middle-range split and the merge
then reopen cold catalog and data majorities and issue cross-range writes
with both minorities offline. The five-voter QuePaxa overwrite case checks
that the old physical owner has no remaining placement intents.

The hosted outage-replacement case stops a voter, allows metadata to reserve and
activate a replacement, and reopens a cold successor quorum. The quorum recovers
the original request receipt and accepts a new write.
[Hosted replacement scenario](../../bench/consensus/README.md#quepaxa-voter-replacement)

The QuePaxa data placement command records the ordered roster and each member's physical store-root identity in that transaction. The signed internal admission read resolves this genesis, the member's current placement, and its registered root in one catalog read transaction. The replica checks these records against its local root before opening either route. Removing a placement ends admission and retains the genesis record, which also survives metadata snapshot recovery.

For a fixed three-voter QuePaxa data shard, enable `"initial_placement_backend": "quepaxa"` alongside `"initial_placement": true` on the catalog. Start each data node in the placement pool with `--quepaxa-data` and the same dedicated peer key. Data nodes use their existing advertised peer addresses. The data process records successful enrollment outside the per-shard directory, so losing that directory requires recovery. The default placement backend is Raft.

From `zig/`, build the metadata executable with `zig build runtime-artifact -Druntime-artifact-role=metadata` and run `python3 bench/consensus/hosted_catalog_recovery.py zig-out/bin/antfly-metadata`. The process test provisions three voters, creates a table through one voter, restarts the other two voters on their original disks, and verifies decoder readiness, registered identities, a recovered report cursor, the administrative snapshot and table removal on the recovered quorum. It also checks service authentication, quorum enforcement and refusal to mount the enrolled root with Raft.

To exercise a five-voter metadata catalog, build with
`zig build runtime-artifact -Druntime-artifact-role=metadata -Dstrip=true`
and run `python3 bench/consensus/hosted_catalog_recovery.py zig-out/bin/antfly-metadata --five-voter-catalog`.
The scenario checks the quorum threshold, exact table recovery, a new
committed worker generation, and refusal to reopen an enrolled root with
a different voter map.

Build the normal data executable with `zig build runtime-artifact -Druntime-artifact-role=data` and add `--data-binary zig-out/bin/antfly-data` to test a replicated insert, follower point read, scan and query on a Raft shard placed by QuePaxa metadata. Both data modes patch the schema through the public API, observe it in table details and listings, and verify that the old publication contract is rejected. Also pass `--quepaxa-data` to reopen a QuePaxa shard with the two voters that did not originate the insert, verify an update and a post-publication delete, and check that point reads, scans and queries fail after the shard loses quorum. The test starts an additional data node outside the shard's placement and submits an identified mutation through its public API. The ingress routes to a placed voter over the authenticated batch endpoint. Retries through either node preserve the original outcome, and a changed payload returns HTTP 409.

For fixed five-voter data shards, set `"five_voter_shards":true` in each
QuePaxa metadata profile that runs initial QuePaxa placement. Enable it after
upgrading the data servers. Create a table in a tablespace with
`desired_replica_count` set to five. The catalog places the full roster
before opening the shard and data-store reports use the mounted roster.
The public overwrite-restore test verifies that the replacement table keeps
five voters for each shard and serves the backed-up rows on every voter.
New hidden five-voter restore placement requires all configured metadata
peers to advertise decoder support. Automatic five-voter splits place the
destination on the source roster and require three matching signed receipts
from each shard before publishing the new range. The catalog enrolls decoder
support across its voters before admission so an in-flight split can complete
on a metadata quorum. The process test cold-starts three of five data voters,
reads the recovered rows, and submits the first cross-shard update and delete.
Five-voter online merges use the same fenced donor and receiver workflow.
Upgraded owners check the five-voter merge capability across their group
before admission. The merge process test cold-starts three of five data voters
after cutover, leaving the worker that held the original donor-release token
offline. A different worker takes over with a fresh token and durably releases
the donor. The test drops that successful reply and verifies that the donor
is retired and the merged rows remain readable.
Worker discovery checks the five-voter merge capability for online transfers.
For tables with a statement timeline, metadata authorizes a merge barrier
against the pending transition. Before ordering the barrier, each parent
checks the statement decoder profile of its entire voter set. A missing
profile leaves the merge in prepare so the live table can still accept
writes. Installation checks the successor roster again. Ordinary split
barriers and read-only inspections retain quorum availability.

The [rolling data test](../../e2e/antfly/test_online_merge_recovery.py)
uses one build because this is the first QuePaxa release. It withholds
statement capability replies while restarting the five voters in turn.
With one voter still pending, the test observes a fresh refusal and writes
to the donor. After the last restart it verifies cutover and the contents
of the merged table, including the write acknowledged during the upgrade.
Five-voter live replacement requires three signed readiness receipts from the
successor roster. The process test verifies that the drained voter loses work
authority, checks the sealed predecessor archive, and recovers the activated
roster on a cold metadata majority. A cold data majority that includes the
spare recovers the original write receipt and commits a new write.
The outage variant kills one voter and exercises automatic failure detection
before the same cold recovery checks.
The mixed-version case keeps the predecessor writable until every catalog
voter supports reservation and a majority of retained data voters supports
replacement. After upgrade, cold majorities recover the writes accepted while
both checks were pending, along with the original receipt.
The hosted fixed-roster scenario uses stripped metadata and data binaries
with `--five-voter-data --quepaxa-data --data-binary zig-out/bin/antfly-data`.
It writes with only three voters online, recovers the original receipt on a
cold quorum that shares one voter with the writer's quorum, and requires
strong reads and writes to fail after another voter stops. A second cold
quorum shares one voter with the first. Retrying the minority increment
through two of its voters applies it once, as verified by strong reads
on all three.

The native WAL device model discards all unsynced state immediately after a vote reply and again after an injected sync error on the next vote. It checks the durable preferred binding, the acknowledged recorder state, refusal to serve after the error and recovery of the next vote on retry. It exercises synchronous commits and an asynchronous WAL that requires an explicit barrier. The replica starts in a newly created nested directory. Recovery checks that the entire path to its WAL survives the crash.

A three-voter test exhausts the proposer’s modeled disk separately while retaining a payload, recording a vote and persisting a decision. The surviving pair recovers the acknowledged prefix. When a majority already recorded the second value, a backup proposing a different command recovers the original choice. The same three cuts also crash the proposer after syncing seven bytes of a physical WAL record and after syncing the entire record before its caller receives success. Before catch-up, the cold voter checks exactly which payload, vote and decision survived. After it rejoins, all three replicas agree on both receipts and the prefix hash. [WAL recovery tests](../../bench/consensus/wal_recovery_test.zig)

The three- and five-voter WAL tests retain eight decided slots, discard all process memory, and restart a surviving majority with the preferred proposer unavailable. The survivors recover the original bytes in reverse slot order. Rejoining replicas install and reopen the same prefix with matching duplicate and conflict outcomes. The [ordered recovery simulation](../../bench/consensus/ordered_recovery_vopr.zig)
runs 32 seeds each with three and five voters and replays each trace exactly.
Each voter can crash once between recording a remote vote and returning its
reply. For each group size, at least one trace must restart every surviving
voter this way before the original minority rejoins. The simulation reopens
independent in-memory WALs and retains the applied state machine across
restarts. It checks acknowledged values, duplicate execution, read quorum
coverage and convergence. It removes the maximum minority after two client acknowledgements and interleaves competing recovery proposals, a surviving voter restart, reordered learning, application and rejoin. It checks acknowledged values and application outcomes at every transition and exactly replays each trace. Its vote transitions complete one recorder round trip at a time. The single-slot scenario separately exercises arbitrary packet ordering.

The HTTP qualification uses three real loopback listeners and a separate Antfly WAL for each replica. It stops the preferred proposer after acknowledgment and before announcement. The two survivors recover that command and commit the next one. The test delivers decisions out of order, checks exact retries and conflicts, and requires a lone survivor to refuse a new commit. It reopens the third replica's WAL and shard projection between applications and checks the stored rows and cursor. The read test recovers two unannounced writes with the preferred proposer offline and verifies the actual shard row. A separate register history records invocation and completion order for one writer and two readers on the surviving replicas. Run these tests where local TCP listeners are available.

For upgrades after the first release, the rolling WAL compatibility test takes a baseline and candidate `quepaxa-test-replica` executable. From `zig/`, run `python3 bench/consensus/rolling_wal_recovery.py PREVIOUS CANDIDATE`. It upgrades each voter on its original WAL, rolls back all three, and cold-reopens a mixed-version majority excluding the last writer. At every restart, the survivors must write and the returning voter must recover the original receipts and reject conflicting request IDs. During development, four trials between the extra-sync implementation at `3af20b85ee` and the native synced-append implementation recovered all 13 receipts per trial.

The POSIX process test starts three voting processes on loopback with separate WALs and shard projections. The controller sends SIGKILL after an acknowledged write. It also kills replicas after a recorder syncs its vote, after a proposer syncs its decision and after the shard applies the command. The last three cuts occur before the corresponding reply. The controller restarts different majorities from the original directories, checks exact request receipts and verifies rows and cursors. A solo replica must reject a fresh quorum read. A full-cluster restart checks the same six-entry prefix on every member. The isolated preferred proposer then votes alone at slot seven. After a different majority decides that slot, the returning proposer must apply the majority’s command and move its own request to slot eight. Two proposers then receive the same request ID with different bytes. Only one command can succeed, and all three replicas must recover the same receipt and value after another full restart. This exercises process and socket loss on one host. Machine power loss and independent storage devices require separate tests.

The five-voter process test starts separate WAL-backed voters over loopback.
It acknowledges two 4 KiB payloads on one majority, then SIGKILLs its
members. Two voters reject a fresh quorum read and write. A third voter
forms a cold majority that overlaps the first at one voter and recovers
the original payloads. The controller then kills the next proposer after
it syncs a decision and before it announces the result. A different cold
majority recovers that decision and its exact request receipt. All five
voters converge and retain the same projection after a full cold restart.
The test then visits all ten three-voter majorities, restarting processes
between writes. Each consecutive pair shares one voter. A returning voter
reads the last value and retries the previous request before overwriting
the same key. After a final restart all five voters must return the last
value and the original receipt for each of the ten writes.
Run `zig build quepaxa-five-voter-process-test -Dstrip=true` to exercise
this scenario. It also runs under `quepaxa-process-test`.

A stalled-voter regression stops the preferred process with SIGSTOP while its TCP listener remains open. A cold voter must recover two missing entries from the other survivor, return the original write receipt and observe a subsequent write. The controller requires a reply within 30 seconds and gives individual peer RPCs a 120-second timeout. After SIGCONT, the preferred voter must catch up to the same rows.

The cross-shard case runs six voting processes on loopback against two native document stores replicated in independent groups. The coordinator scans one page with Antfly's production replicated transaction recovery worker. It rejects a solo quorum read and requires explicit scheduling ownership. The hosted participant worker resolves the recorded table and group, signs the internal HTTP request, and waits for the participant's durable application result. A co-located route must supply its participant service address and uses the same signed RPC. The coordinator then proposes its acknowledgement conditional on the prefix that authorized the pass. An intervening write leaves the acknowledgement outstanding. A fresh pass can safely repeat the delivery. [Recovery adapter](../../pkg/antfly/src/data/quepaxa_recovery.zig).

The process test kills the coordinator after its decision reaches native storage, the participant after resolution but before its HTTP reply, and the replacement coordinator after it applies an acknowledgement. It checks commits, aborts, failed delivery, stale acknowledgements, bounded scan resumption, coordinator-only presumed abort, terminal record cleanup and the rows on all six voters. A negative control injects incompatible terminal records and requires another majority to retain the failed delivery after restart. The controller supplies endpoint discovery, scheduling ownership and crash timing. The listener mounts the internal resolve route and the native provisioned write dispatcher. Deployment discovery, automatic scheduling and the full HTTP server lifecycle still need integration.

The metadata case runs the existing binary job-state compare-and-set commands through the same peer transport and Antfly's durable metadata state machine. Two surviving replicas reopen their metadata stores and WALs after a handoff. Each consumes delayed commands that reference the first attempt, both during a later attempt and after that attempt publishes its result. The stored job result and checkpoint are verified at each slot. This uses the job row's existing content-hash precondition and distinct attempt values. General worker fencing needs a durable generation that cannot be reused, including after deletion or restore.

The document process fixture mounts the data runtime’s physical table writer. It replicates an insert and counter increments, kills the proposer after the raw projection, after the native mutation, and after the shared completion record. On restart it compares the two cursors with the stored document, retries the lost replies, and verifies the counter on a different majority. A disjoint successor group mounts one complete, stopped application image and rebuilds two fresh databases from the authenticated log. The harness checks that all three preserve the same counter and old request receipts after restarting in the new epoch. The same fixture prepares two transactions against one document. The losing prepare returns its original conflict after the winning intent resolves, after restart and on fresh successor voters. Identical prepare bytes with a new request ID can then succeed. The stored document is checked after each resolution. The fixture supplies its own catalog and peer addresses. A separate three-voter table read case stops the last writer before its acknowledged row reaches the reader. A strong lookup and range scan recover the row. With its remaining peer paused, the reader honors a short deadline. With that peer offline, strong lookups for both existing and missing keys fail. The cancellation test interrupts repair after the native mutation and checks the durable cursor and the next read. Deployment placement and discovery still need qualification.

The membership suite covers a three-to-five-to-three voter change, preserving both terminal entries and request deduplication. It restarts an import at each WAL-record boundary, tests mismatched voter order and corrupted parent hashes, and rejects voting from a partial import. The native suites exercise disjoint shard voters and a retained metadata worker. The process harness kills a seal proposer, an importing receiver and a receiver immediately after its activation sync. It reopens both groups from disk and checks which group can serve reads and writes.

The [bounded membership model](../../specs/tla/QuePaxaMembership.tla) assumes single-slot agreement and durable vote/learn state. TLC checked all 7,621 distinct states for a potential cut, a following slot, three voters per configuration, two candidate successors and an old-group read after successor activation. Disabling the predecessor check or the successor-identity check permits two writing quorums. Disabling import completion permits a voter to activate with a partial prefix. Ignoring the terminal decision during quorum read repair allows a stale old-group read.

The five-voter membership check extends the same invariants to three competing
successors at a single cut. TLC explored 6,417,217 distinct states without
an invariant violation. Run `make -C zig tla-check-quepaxa-membership-five`
from the repository root. The model assumes durable single-slot agreement.

## Production qualification

### Hidden restore and graph publication

An import page receipt proves the primary mutation and cursor. A later
page may still carry artifacts. Before validation and publication, the
[storage owner](../../pkg/antfly-embedded/src/storage/db/db.zig) checks
that the generated dense indexes have successful producer outcomes or
documented skips for every source row. For chunked embeddings it checks
the number of physical vectors separately. Validation reads the counters
in the transaction that would record the phase change.

The [server tests](../../pkg/antfly/src/storage/server_db_integration_test.zig)
replay each page twice through ordered application and standby ingress.
If an imported vector lacks source evidence, the owner remains hidden
after replay and cold reopen. A rejected validation leaves the ordered
receipt or standby LSN on the last imported page. The same fixture
checks that a LEANN graph copied from a foreign root needs an ordered
record covering its bindings. An existing committed record can be
reused only when it covers the installed graph and the publication
guard verifies its baseline.

### January 1 UTC managed document catch-up

The [managed checkpoint test](../../e2e/antfly/test_managed_enrollment.py)
ran with strict post-quantum transport under three catalog and data
configurations. All three used Raft cohorts for the protected files.
The test exercised checkpoint transfer after compaction, then
reopened voters after shutdown and checked the recovered values and versions.

| Catalog / ordinary data | Confirmed before transfer | Unknown before transfer | Confirmed after transfer |
| --- | ---: | ---: | ---: |
| Raft / Raft | 4,152 | 8 | 65 |
| QuePaxa / Raft | 4,140 | 20 | 65 |
| QuePaxa / QuePaxa | 4,159 | 1 | 65 |

All 29 unknown writes were present after restart. Each had returned
HTTP 409 with an explicit unknown outcome. The client read those keys
without repeating any writes. The runs used the same stripped Debug
binary at `69bd753468` with the test fixture from `1620962432`.
Earlier runs missed the checkpoint deadline or the 4,096-confirmation
threshold. These repeats establish recovery for the observed histories.
They leave the frequency of deadline failures under load open.

### Matched data and metadata failover

The [January 1 comparison](../../bench/consensus/README.md#matched-release-trials-on-january-1)
verified 28 trials with the same ReleaseFast server on all six voters.
After one data voter stopped, QuePaxa acknowledged a fresh insert in
19 and 26 ms. Raft took 3.54 and 5.03 s. Both engines recovered every
acknowledged insert. One Raft insert with no definitive response was
present after restart. The [observations](../../bench/consensus/results/hosted-matched-2027-01-01-release-macos-arm64.jsonl)
separate interrupted writes from fresh dispatches on surviving voters.
These shared-host runs leave deployment-scale performance open.

### Recovery with an active full-text index

[The five-voter repair test](../../bench/consensus/hosted_catalog_recovery.py)
retries a counter increment with its original identity, verifies a fresh
increment and checks every document and full-text match after a cold restart.
A receipt lookup can switch local owners during recovery. Closing the old
owner used to wait for a full index merge, and opening its replacement
scanned every dictionary block to count terms.

[Owner shutdown](../../pkg/antfly-embedded/src/storage/db/maintenance/text_merge_runtime.zig)
now cancels unpublished merges at dictionary and checksum boundaries.
It discards the staged output and keeps the inputs eligible for merging.
[Index admission](../../pkg/antfly-embedded/src/index.zig) and merge
budgeting use section sizes. Local status reads compute exact term counts
on demand and cache them on the immutable segment. For v40 directories
all blocks before the final pair have 48 entries each. Only the final
pair can be rebalanced. The 16,384-term test bounds the number of range
reads required for the count.

An [applying voter](../../pkg/antfly/src/quepaxa/peer.zig) holds the
replica lock. During that interval a fresh authenticated read probe can
observe the highest durable vote. The voter clears this bound before
releasing the lock on every exit. The reader still needs a quorum and
must recover and apply the prefix. The [regression](../../bench/consensus/http_replication_test.zig)
stops one voter, stalls another during apply and then fails its storage
callback. The reader recovers both decisions. The stalled voter retains
its prior application cursor and its next probe observes a newer vote.

A storage callback can hold a lease needed by that apply. Its capability
probe can use the same published bound, including on the local voter.
Every voter must still advertise the required decoder. A missing voter,
an unsupported feature, or an occupied recorder outside apply gives
the worker no permission to publish. When a statement audience check
finds a busy reader, the worker waits without advancing its cursor and
checks ownership again.

The context callback keeps the storage owner alive until the consumer
has finished. This prevents retiring the owner from inside its own
enrichment task. When a catalog change invalidates a statement page,
the [issuer](../../pkg/antfly/src/api/context_statement_transport.zig)
returns a retryable failure. A new request checks the caller’s current
permissions. The prior response cannot satisfy the new request.

### Storage contention after a decision

If the local writer is busy, a [QuePaxa reader](../../pkg/antfly/src/quepaxa/peer.zig)
keeps the same quorum bound. It yields outside the voter lock for 1, 2,
4 and then up to 8 ms at a time. Progress resets the delay. The retry
budget remains at most 32 yields, or 239 ms of requested sleep. Time
spent fetching entries and applying them is separate. The [HTTP regression](../../bench/consensus/http_replication_test.zig)
holds the first of two entries busy for all 33 attempts and verifies
that the reader collected exactly one quorum. After a new barrier the
follower applies both entries in order.

A [table writer](../../pkg/antfly/src/data/quepaxa_table.zig) waiting for
a chosen slot uses the same delays within the original batch deadline.
On both direct and statement routes, the gateway joins an interrupted
submission and releases local admission before checking the attempted
position. It can also check the chosen position after an interrupted
apply. A single nonblocking probe must match the durable result, command,
position and prefix. A windowed request also needs a live receipt for
the same incarnation. A busy voter, a mismatched result or a decision
that has yet to apply leaves the outcome unknown. The probe never
submits the write again.

### Statement reads during application

A voter can record a new vote between a quorum read and the local
snapshot. While storage is frozen, the reader can check the applied
prefix but cannot repair it. In the [HTTP test](../../bench/consensus/http_replication_test.zig),
the reader records a vote for slot one with the third voter offline.
Four capture attempts leave its committed and applied positions at zero.
A fresh quorum read applies the command. The reader can then certify
slot one and still rejects the old proof.

The [shared statement reader](../../pkg/antfly/src/api/search_cohort.zig)
keeps the other shards pinned. After two failed prefix checks on a
local owner, it repeats admission once for that shard outside the
storage fence. A busy capture between the two misses consumes a retry
without advancing or resetting the prefix check. The original floor,
retry budget and deadline still apply.

The [encrypted merge test](../../e2e/antfly/test_encrypted_mixed_merge.py)
previously returned HTTP 504 during setup. The case passed on both
engines at `bfa56880dd`. Three more QuePaxa runs returned HTTP 200 for
all 750 timed queries. The longest took 2.83 seconds. These runs used
a stripped Debug server and the original five-second admission budget.

### WAL compaction during catch-up

On both engines the [active journal](../../pkg/antfly/src/storage/wal_runtime.zig)
writes uncompressed blocks to avoid recompressing large entries during an
inline flush. Sealed history keeps its compression. The [WAL](../../pkg/antfly-embedded/src/storage/wal.zig)
also separates the next LSN from sequential entries during compaction.
Writing that cursor into every sorted run used to make all runs overlap.
The cursor and payload still share an atomic transaction. Key encoding,
encryption and sync policy are unchanged.

With 320 synced 256 KiB entries in a local stripped Debug experiment,
peak compaction input fell from 73.5 MiB to 14.0 MiB. Total input fell
from 211.9 MiB to 71.8 MiB across 45 flushes. Both runs recovered every
entry. The WAL tests bound compaction input on a smaller fixture and
reopen mixed runs after truncation, replacement and an unclean close.
A retry of a truncated entry still returns its original LSN and a
conflicting digest still fails.

The modeled device test injects a sync failure after 96 idempotent
appends, compaction and truncation through entry 48. After a simulated
power loss, entry 97 may have survived or disappeared. The cursor must
agree with its payload. A retry resolves to 97 in either case. A second
power loss checks all 97 original identities and the next cursor.
The [live repair run](../../bench/consensus/README.md#live-voter-snapshot-repair)
also interrupted a 308,393,158-byte checkpoint and verified a cold
restart on each receiver. The second recovered with the original donor
offline.

### Public reads after ownership changes

The [tenant pool test](../../e2e/antfly/test_tenant_failover.py) pins
the copy, source and grant table IDs, shard groups and voter rosters.
After cutover a follower can report a higher applied index before the
leader reports it. Each catalog replica must observe current leadership.
The test checks placement throughout that wait and never reissues SQL.

The [graph resolution tests](../../e2e/antfly/test_resolution.py) check
text, vector and hybrid ranking across one and three shards. Each list
applies its filters before fusion. Only the seed has a vector. A neighbor
with a higher text score cannot replace it as the vector source. The
coordinator checks owner and generation again when loading graph bindings
and stored fields, then paginates the global result.

### Statement audience after a cold Raft election

A hosted statement stores its batch as a JSON string in `statement_rows`.
After a cold election, the new leader looked only for the unescaped
audience flag in a plain batch. With one voter down, each retry reached
a majority and then missed the committed intent. Both surviving gateways
kept serving the original enrichment after the source changed.

After an active majority answers, the leader can check the prior intent
against the retained log. It pins the group incarnation, voter set, term,
index and digest, then opens the committed bytes outside the Raft lock.
Stamped entries must decode under the projected route for that exact
entry. An entry covered by a predecessor cut cannot establish support
on the successor.
A later publication can carry the same flag. The search skips it and
continues back to the intent, sharing one byte budget and deadline.
The leader rechecks the pin before use. A reachable voter that
reports an incompatible reader still stops admission.

The [context tests](../../e2e/antfly/test_context_sources.py) ran on
stripped Debug binary `ccf96af21294` on macOS arm64. Both engines passed
the live and cold majority cases. Four more cold Raft runs passed.
Each cold run checked that both surviving gateways returned the new
enrichment without the previous source value. Eight more cases passed
across both engines, covering worker handoff, ownership returning to the
same node and request deadlines.

### Released Raft and hot standby upgrades

A stripped macOS arm64 ReleaseFast build of `2bfc171cba`
(binary SHA-256 prefix `c7c77bd96258`) passed 38 cases from v0.3.9 and 38 from v0.3.12.
For each pinned release, the [Raft upgrade suite](../../e2e/antfly/test_backup_restore.py)
ran 32 rolling upgrades and four verifier upgrades. The [standby suite](../../e2e/antfly/test_standby.py)
ran two verifier upgrades. These checks cover the released storage and
verifier formats. The first QuePaxa release will establish its own baseline.

### SQL owner recovery across generation changes

When a private foreign-key parent loses its image, another relation in
the cohort can still have a live native owner. That owner must fence the
old image before installing the replacement. The data server rebuilds
the command from the catalog decision and checks the phase, catalog
incarnation, store, generation and group fence. It pins the destination
through installation and verification of the native receipt. A lost
predecessor still needs its loss proof.

A pooled socket can outlive the native owner process. In the released
parent case, both engines observed a truncated response on the first
child insert after recovery. A strong read can make one more signed
request on the same pinned route after a disconnect, subject to the
original deadline and cancellation. HTTP refusals end the attempt.
This retry never resubmits the insert.

The [shared recovery matrix](../../e2e/antfly/replication_recovery_matrix.txt)
includes 15 pairs from the [SQL boot suite](../../e2e/antfly/test_sql_boot_enrollment.py).
Each pair needs a successful SQL request on both data listeners. The
pre-stamp crash injection runs separately on Debug builds. On stripped
Debug build
`bd1501d89b52886ee7867865e3c725755d1cf7882c58294ef29d212f7364579e`,
both engines passed the parent-only loss cases at staging, activation
and release. Both also passed a separate release-point run that counted
disconnects.

### Encrypted voter replacement

The [enrolled-owner test](../../e2e/antfly/test_sql_boot_enrollment.py)
puts a native SQL owner on the incoming store, replaces a voter, checks
the copied rows and verifies that the owner's initialized binding survived.
In the Raft run it deliberately drains the leader. The outgoing store
cannot issue a directory grant. Waiting for learner admission before
transferring leadership left the learner in replay.

Raft now checks the outgoing store, the incumbent voter set and the
single-slot replacement before transferring to an active retained voter.
The new leader must still satisfy the snapshot grant and admission checks.
Both engines passed on stripped Debug build
`d176f200829fbde40bc08dfa01a7419e40596226bc6bcd3370a3cad10d2b7b7a`,
as did four further runs that drained the current Raft leader.

### December 31 UTC catalog admission and listener shutdown

Replaying the three metadata WALs from an interrupted create showed that
the preferred voter had already bound a different value to the next slot.
All three voters chose that value. A fresh caller now helps the incumbent
without storing or sending its own payload. It must recheck admission at
the next cut. If its own proposal may have started, it still reports an
unknown outcome. This applies to both fresh catalog IDs and fresh journal
nonces. Retrying an existing identity still uses its original receipt path.

The [HTTP catalog test](../../bench/consensus/metadata_replication_test.zig)
reproduced the incorrect unknown outcome for both forms of fresh request.
All 53 checks passed after the fix. An independent
[listener regression](../../pkg/antfly-embedded/src/common/http/std_http_listener.zig)
reproduced a timeout when the stop path could not connect to its own
listening address. The listener now cancels the accept task and joins it
before releasing the socket. All 33 focused checks passed.

Stripped Debug build
`41bf14affb334948b08c563e8678db69c4fec9b692b96f71f33b4e60704a4917`
passed the six generated DAG recovery cases. Three repetitions of the
[remote transaction test](../../e2e/antfly/test_transactions.py)
lost the first owner reply independently for each participant. Each table
retried on a different voter, including when the responses interleaved.

### December 31 UTC encrypted managed SQL recovery

All three [relational checkpoint scenarios](../../e2e/antfly/test_managed_enrollment.py)
passed on stripped Debug build
`c5318e55f136482f18381d82899fd29a67b81bf36bf6bf39a5b926f6fd3dae5a`
with AES file encryption and strict PQ enabled. The catalog and ordinary
shard hosts ran Raft/Raft, QuePaxa/Raft and QuePaxa/QuePaxa. The managed
file cohort replicates independently. Each run issued 4,160 writes, restored
a lagging voter, elected a cold majority, transferred the checkpoint and
checked both later writes and reopen.

With the default file cipher and strict PQ, the same 4,160-write
workload passed on QuePaxa/QuePaxa (`499e27d7a4ad`) and on both
QuePaxa/Raft and Raft/Raft (`d176f200829f`). These runs include
the revised receipt lookup budget.

### December 31 UTC splitting a table with an active DAG

The ordered split checkpoint carries the destination's producer bindings.
Admission checks the table incarnation, index definitions and generations,
source and destination groups, transition attempt and sequence. The private
child keeps the roster with its bootstrap marker. The ordered successor
installs it before the new range becomes public. The parent and child use
different producer identities and retain a common cycle authority.

Both [active split cases](../../e2e/antfly/test_graph.py) initially stalled
while the child tried to acquire the catalog mutex a second time. The
successor now retires the parent cuts under the lock it already holds.
Stripped Debug binary
`e7b134dc94d701518d191fcb492788039ced749826fa3a958fa8fb5bf968d030`
passed both cases with a withheld write reply, a cold quorum restart,
receipt replay, cycle rejection and a legal edge reversal. The same binary
passed ten Raft and QuePaxa cases covering authority loss, blocked delivery
and missing prepare, commit and cleanup replies across replica sets.
The retry tests require explicit precommit rejection and limit backoff
to the original deadline. An unknown result or a lost connection stops
automatic replay.

### December 31 UTC split siblings and owner changes

A split preserves document ordinals, so the document namespace alone cannot
identify a merge participant. The ordered copy now binds each side to its
physical group and freezes the donor's storage identity before copying a page.
The receiver checks that identity again before applying a page on either engine.
The [cold quorum cases](../../e2e/antfly/test_statement_merge.py) passed all
eight combinations of Raft and QuePaxa with a left or right receiver, including
split siblings and lost acknowledgments. The same stripped Debug binary
`9e69d552175eec3883f5379eb3fc9e914ae090ab107c4e31dec354474362c131`
passed four [identified writes](../../e2e/antfly/test_graph.py) with an
active or retired index and eleven [graph handoff cases](../../e2e/antfly/test_online_merge_recovery.py),
including three five-voter QuePaxa handoffs.

Twelve [owner change](../../e2e/antfly/test_relational_integrity_recovery.py)
and merge regressions passed with stripped Debug binary
`a0d637f7628d8b0b3cd89b375d1e72657cd54affdeb409c2e1b5770814eacf30`.
Both engines rejected a delayed TTL publication when ownership moved to
another node and when it returned to the original node. The merge cases
covered one-page and multi-page metadata failover, rollback of an ineligible
page and cold recovery of a split receiver.


The [DAG sibling tests](../../e2e/antfly/test_online_merge_recovery.py) split a
single root twice before activating a DAG. They verify a cross-shard chain,
interrupt a frozen copy and check cycle rejection after cold restart. The
authority can be the donor, receiver or a third shard. Stripped Debug binary
`2023e2bcd8ff4d7becc590b71cb67fa5dd47552a9cf0c77b72a7e65a3a46fb08`
passed all three Raft roles and all three QuePaxa roles on a repeat run.
The first QuePaxa run timed out waiting for a copy, reading an index and
submitting a split. The fixture now observes the exact transition on an
unmarked gateway timeout and retries read-only traversal within its existing
convergence period. These passes do not establish a failover latency bound.

The six sibling cases passed together on the updated base with stripped
Debug binary
`c5318e55f136482f18381d82899fd29a67b81bf36bf6bf39a5b926f6fd3dae5a`.
Both engines also passed the [reallocation checks](../../e2e/antfly/test_scaling.py)
for a single request and for a queued request across cold restart. Eight
additional cases on this build covered the replication spool listener,
provisioned catalog identity and [tenant writes](../../e2e/antfly/test_tenant_failover.py)
after a writer barrier, including mixed pgwire transactions.

### December 31 UTC changefeed recovery

The [PostgreSQL replication suite](../../e2e/antfly/test_pgwire_replication.py)
passed 21 cases on macOS arm64 with PostgreSQL 18.7. Seventeen used
`pg_recvlogical` to resume a stream across restart. They included exported
snapshots, multiple tables, cross-node reads, protected spool recovery and
split or merge. The other four checked listener protection markers and
cold mounts. The server now releases the stream before sending CopyDone.
After a lost slot-drop reply, a new attempt needs evidence that the old
revision can no longer close the slot.

All 14 [native changefeed cases](../../e2e/antfly/test_online_merge_recovery.py)
passed on the same stripped Debug server
`cf9c7936c2a96f53268ec6147625842156ba507006d103febf7765ef6e84a9b8`.
Each engine recovered snapshots and streams on a cold metadata quorum,
rotated the provider on reseed and completed a checkpoint-owner merge
with interruptions at begin, chunk transfer, seal and acceptance.

### December 30 UTC journaled SQL and foreign keys

The [catalog fault tests](../../e2e/antfly/test_metadata_mutation_discovery.py)
dropped successful replies to role, named type, function, cast and sequence
creation. They also blocked the issuing gateway's outcome lookups during admission.
Each gateway returned an unknown receipt. A second gateway recovered the
original object ID, generation and revision from a cold quorum that excluded
the responding metadata voter. The test also checked the original token
after another creation, including reuse of the same cast name. All ten
Raft and QuePaxa cases passed. The QuePaxa function and cast cases enabled
ranked SQL before removing a voter.

The [foreign-key cases](../../e2e/antfly/test_relational_integrity_recovery.py)
and [type retirement](../../e2e/antfly/test_system_catalog.py) passed on
both engines. The six scenarios covered child split, partition creation,
cold restart with an unvalidated constraint, parent support indexes, drain
and cascading retirement. Both runs used stripped Debug server
`0bc8722f5487f9f013c1346dc387179d472367b98b0520372bdb4716c2e84f68`
for the metadata, data and CLI processes.

### December 30 UTC encrypted recovery and graph handoff

The [receipt recovery](../../e2e/antfly/test_replication_conformance.py)
and [DAG handoff](../../e2e/antfly/test_graph.py) runs passed 40 distinct
cases on stripped Debug server
`a1ff38ccbe9e2049e6099cd854f8d1e4b4ddc85bebd40fb0ae0cb05ec9756aa3`.
The first run passed 36 cases. A second run enabled disposable encrypted
APFS volumes for the four remaining cases.

Raft, QuePaxa and hot standby recovered an older receipt while preserving
a newer four-row image. QuePaxa installed a compacted donor checkpoint
and rotated the transfer key. Both consensus engines replayed an identified
batch across DAG activation and preserved a receipt through an online merge
with the index active or retired. These runs check correctness on one host.

### December 30 UTC concurrent document increments

The [shared recovery tests](../../e2e/antfly/test_replication_conformance.py)
passed eight cases on stripped Debug build
`1ba783a6c7e54f0429392f1f3cc28b28461f0ddd34f4ff2ced7f85640763d6f4`.
On Raft and QuePaxa, 16 ordinary increments raced through one gateway and
16 more through all three. Each increment added a distinct power of two
to a second field. After a cold restart the count was 32, the sum was
4,294,967,295 and the document version matched the last pre-restart read.
Standalone and hot standby repeated the two bursts at the primary and
verified the same results after reopening or promotion. The identified
write cases raced two copies of one increment, then reused its key for
both a replay and a conflicting payload. Only one increment took effect.

### December 30 UTC ranked queries and document joins

The [join scenarios](../../e2e/antfly/test_joins.py) passed five of five
cases on a stripped Debug server with SHA-256
`c7b0d11c3c79526b193f923bb34911b4d500701253d418fbc28c5f3ca8c9bedf`.
On both Raft and QuePaxa, an outer join kept 40 matches and one unmatched
customer after a text filter. Adding a tenant condition left 40 matches.
Combining the text predicate with primary keys left only the unmatched
customer. A ranked query with two eligible keys, one exclusion and a
one-row limit returned the remaining document and an exact total of one.
Both engines repeated the checks after cold quorum recovery.

The same binary passed all six [scoped catalog join
cases](../../e2e/antfly/test_system_catalog.py) at one and eight shards.
They distinguish a scoped SQL table from a literal document table with a
similar name and check the public plan for leaked physical names.

### December 30 UTC graph writes and catalog recovery

All seven [Cypher scenarios](../../e2e/antfly/test_cypher_cluster.py) passed
on both engines, including authenticated mutations, postimage authorization
and recovering the receipt after owner loss during index publication.
A separate test reproduced the graph vote timeout with two different clock
origins. A postimage request once failed with `CatalogOccupancyNotReady`.
That trace did not identify the exact catalog read.

The same stripped Debug executable passed six other
[paired scenarios](../../e2e/antfly/replication_matrix.py) that had failed
on at least one engine in an earlier run. These covered cold agent handoff,
two restore identity cases, a failed PDF replacement, managed enrollment
after pgwire disconnect and extension recovery on a cold catalog quorum.
All 26 executions used server SHA-256
`121b1a67c95b0279ff49ddb593c8aae08ca0b38ccc097b3d7aa254a6952f1fce`.

### December 29 UTC checkpoint and backup recovery

The [managed relational tests](../../e2e/antfly/test_managed_enrollment.py)
ran 4,160 writes per configuration, forced checkpoint transfer to a lagging
voter, then reopened the encrypted APFS volumes and checked the original
receipt and selected rows using new SQL connections. Both runs used a
QuePaxa catalog and Raft managed cohorts. The Raft data host passed in
1,837 seconds and the QuePaxa data host in 1,859 seconds. The first key
and the catch-up writes used pgwire. The bulk load used the data owner.

A [session test](../../pkg/antfly/src/api/sql/testing/command_producer_test.zig)
reproduced a command observing one completed lease renewal and a second
pending renewal. The [producer](../../pkg/antfly/src/api/sql/session/command_producer.zig)
checks the renewal chain and the rest of the durable session before
retaining the original execution permit. The earlier failed checkpoint
run lacked sufficient diagnostics to attribute it to that race.

The same server passed 20 [cold catalog publication cases](../../e2e/antfly/test_backup_publication.py)
and four standalone cases on private MinIO volumes. Both engines recovered
native and portable backups after lost replies, failed conditional writes
and replacement of a cleanup reservation. A stale cleanup must lose its
conditional PUT. Some stores accept a stale conditional DELETE, so release
writes a fresh vacant lease that changes the object's ETag. The server
SHA-256 was
`a908cdbc034fe4163fd33e0746dd335b13b5eb9f81fcc4baf01de1cf2602ddf9`.

After merging `b0f31d975d`, the combined run passed all 24 cases on cold
catalogs, 12 on each engine. Four additional cases rejected the initial
marker PUT with HTTP 507 and verified that only the successor was listed.
A separate 512 MiB APFS image reproduced MinIO's storage refusal with the
public backup API. The log reported `InsufficientStorage`. After capacity
was restored, a new backup completed and restored the original row.
This build also passed all four TTL handoffs below. Both builds used
macOS arm64 Debug, `-Dstrip=true` and `-Dlocal-inference=false`. The
second server SHA-256 was
`df5e2b55bbf229e21d90c4b6f30077b9f664a49c70d5f37d7b43a06c714be22d`.

### December 29 UTC worker handoff during TTL deletion

All four [ownership handoff cases](../../e2e/antfly/test_relational_integrity_recovery.py)
passed on the same macOS arm64 server with Raft and QuePaxa. They paused
a TTL worker after it captured authority, transferred ownership, then
resumed it. In the two return cases the original node held the group
again under a newer assignment when it resumed the old work.

The [transaction coordinator](../../pkg/antfly/src/api/distributed_txn.zig)
uses an ordinary group route at BEGIN and PREPARE. The decision route is
reserved for resolving an existing decision. This distinction lets a
forwarded request reach the worker fence. The stale PREPARE returned
`GroupLeaderUnavailable` on Raft and `ShardWorkChanged` on QuePaxa.
Both expired rows were still readable at that point. After the current
worker ran, all three voters reported both rows absent and both live
controls present.

This [test](../../e2e/antfly/README.md#live-ownership-transfer-during-relational-ttl)
used a Debug server built with `-Dtest-ttl-handoff=true -Dstrip=true`
and `-Dlocal-inference=false`. The server SHA-256 was
`a908cdbc034fe4163fd33e0746dd335b13b5eb9f81fcc4baf01de1cf2602ddf9`.

### December 29 UTC partition recovery across gateways

The [paired partition tests](../../e2e/antfly/test_relational_integrity_recovery.py)
passed all ten cases on the stripped macOS arm64 Debug server with local
inference disabled, SHA-256
`00bd638488b36a752b49dd2c8508026a09ebca62678a1f9b6a54841fe0437b1c`.
Each engine ran one replicated partition case and four UNLOGGED child
cases covering native and replicated parents, with and without an
interrupted provisioning receipt.

In the interrupted cases the proxy withheld the child's receipt until
two metadata voters reopened on their original disks. Recovery finished
the reservation under its original table ID without another CREATE.
After a further catalog restart, a second gateway checked constraint
readiness, rejected a missing reference with SQLSTATE `23503`, accepted
a valid row and read both expected rows through the parent. The UNLOGGED
owner stayed online throughout. Owner loss has a separate reset contract.

### December 29 UTC managed checkpoint publication

Opening a SQL session can advance the catalog between checkpoint approval
and publication. The [catalog session](../../pkg/antfly/src/metadata/catalog_session.zig)
allows a signed publication to follow unrelated decisions. QuePaxa checks
the original certified prefix, incarnation and decoder activation before
submission. At application the state machine checks the predecessor and
the approved decision against the live policy. A stale comparison leaves
the policy unchanged. The operator must observe the exact publication to
report success. Worker proposals still require the immediate successor of
their ownership proof.

The [encrypted checkpoint suite](../../e2e/antfly/test_managed_checkpoint_replacement.py)
passed all six cases on encrypted APFS volumes with Raft and QuePaxa
catalogs. Each catalog completed a replacement during concurrent pgwire
queries, superseded an earlier decision after an election, and sealed a
surviving voter. Cold reopening verified the replacement, a later write
and grant revocation. The managed files use a Raft cohort in both profiles.
The stripped arm64 macOS Debug server had local inference disabled and
SHA-256 `b2cf4fb05738dab513e3bc6bb76be7888f1de51ba5437f04d3f5d64c327a90af`.

### December 29 UTC partition owner loss

The [partition fixture](../../bench/consensus/README.md) passed with Raft,
QuePaxa and a QuePaxa catalog serving Raft data. It killed the parent
owner after its ready receipt, restarted a catalog majority and checked
that the successor adopted the original work on a new physical root.
The survivors created another partition and rejected an orphan insert.
Each cold data majority recovered both valid rows without the former
owner and rejected deletion of the referenced parent.

QuePaxa completed both writes while the voter was down. The new Raft
group needed that voter's decoder confirmation. Both Raft data runs
verified an idle, retryable SQL refusal and an empty leaf before rejoining
the voter and retrying the insert. Previously the coordinator skipped
this preflight on cross-table writes and reported an unknown outcome.
These three runs used the stripped arm64 macOS Debug server with local
inference disabled, SHA-256
`b91133b6ea03a696edd9efcf122a5c97ca7c6243d67524fa05d5c3151cd9dc1a`.

### December 29 UTC gateway sessions and managed receipts

Concurrent connections can change the same replicated directory. A
rejected comparison allows a fresh read and another guarded edit within
the original request deadline. A lost reply requires an observation of
the exact record before startup can succeed. A gateway that has learned
the connection identity but lacks the owner's endpoint refreshes its
view before forwarding the statement.

The [gateway test](../../e2e/antfly/test_system_catalog.py) passed on five
fresh clusters per engine. Each gateway opens a connection concurrently,
then another gateway issues the first query. After concurrent closes the
same requests must return SQLSTATE `08003`. The clients issue each request
once. The paired run also passed session mutations across gateways, MCP
creation with a foreign key and delayed drop delivery after name reuse
and cold quorum recovery.

Both relational cases in the
[managed checkpoint suite](../../e2e/antfly/test_managed_enrollment.py)
passed with AES-GCM file encryption and strict post-quantum transport.
Both profiles use a QuePaxa catalog. Ordinary shards run on Raft in
one profile and QuePaxa in the other. Protected files use a dedicated
Raft cohort in both. A receipt probe can move past
a stale voter while its caller still has time. Losing a response to the
write does not authorize a new write identity.

The gateway and initial checkpoint runs used the stripped arm64 macOS
Debug server with local inference disabled, SHA-256
`034d3cb2275a354cbc4127828d2aca74b1fa4de561321961a93e293193052b09`.
The initial run checked file encryption only. Both relational catch-up
profiles then passed on verified encrypted APFS volumes with the same
build options and SHA-256
`17d202679f2ad237cb2d59c6d5b93863cc66fb9bc1fd33ca6c36f26c9956c1ca`.
Each exercised 4,160 writes while compacting and transferring a checkpoint.

The [SQL command tests](../../pkg/antfly/src/api/sql/testing/command_producer_test.zig)
exercise lost registration, readiness and completion replies. Recovery
checks the exact command record and its work marker at a single cut.
Only the gateway that received a successful admission can execute the
statement. Observing an executing ticket after a lost reply cannot
authorize another dispatch. The gateway surrenders an unused ticket
even when its caller has canceled. Shutdown uses one deadline across
the scan and conditional journal edits. If a busy writer exhausts that
budget, shutdown reports incomplete recovery and keeps the outstanding
record for a later pass.

SQL savepoints, failed-transaction rollback and private relation
publication use the routed session journal for both the predecessor
and its guarded update. A gateway can keep its socket after the catalog
has moved. A test leaves its former store empty, expires one request
and rejects the next attempt before the writer opens. The successor
retains exactly one savepoint.

The [notification test](../../e2e/antfly/test_replication_recovery.py)
passed four consecutive times per engine. It stops all metadata voters
inside a savepoint, reopens the two peers of the former owner, and rolls
back through another gateway. After a second cold restart it checks the
unacknowledged page and excludes the rolled-back notification. The same
stripped arm64 macOS Debug server passed 18 paired SQL lifecycle and
recovery cases with local inference disabled, SHA-256
`2e5a526e5ad5df6ad5beb1b851f03aa525089dcb12ac490e8e0e26168eb7ef56`.

### December 29 UTC encrypted split recovery

During final shadow-index catch-up the database already owns the exclusive
apply lock. Replay coverage now checks the remaining insert and delete
proofs under that lock. An earlier split stalled trying to acquire the
same lock twice. A regression exercises activation with the lock held and
checks that incomplete or surplus coverage cannot advance the watermark.

The [split fixture](../../e2e/antfly/test_encrypted_mixed_split.py) first
checks postings directly on each shard and then checks rankings through
each serving gateway. Both checks share the original 45-second deadline.
Each gateway now has its own connection and starts its ranking checks
concurrently, so an earlier gateway cannot consume the entire remaining
budget before the last gateway sends a request.

Four consecutive encrypted APFS runs on arm64 macOS passed the row-grant
scenario on fresh QuePaxa clusters with stripped Debug CLI
`89e89f5ef3984c65d821feb9b4252239de75d635c38fc348b80fe3b92ec1815a`
and local inference disabled. The runs included a journal publication
interruption, writes with one voter offline, cold quorums and offline
index verification. An earlier run also timed out on direct generated
and sparse index reads after a rebuild response. That timeout has not
recurred in these runs and its cause remains unconfirmed.

### December 29 UTC encrypted merge and checkpoint recovery

The [guarded merge test](../../e2e/antfly/test_encrypted_mixed_merge.py)
discards the first successful proof adoption reply, holds the certified
finish, and restarts both the data and metadata voters. During this window
the receiver may already have the donor's documents. A pending proof
for the current copy attempt excludes those documents from provider
prefetch and retries. The receiver's existing range remains eligible.
Completing the transfer still requires the original proofs and final cut.

The encrypted APFS run passed guarded adoption, Raft mixed-index rejoin,
split row grants and tenant grant withdrawal on stripped Debug CLI
`c2e4207fd14fe3d7805a63b3814d0ede2fe685b8842d485a07027ead8da6e419`.
An additional run under load missed the finish replay deadline and the
child's generated-index coverage deadline. Both passed on separate reruns.
The successful runs alone do not establish a recovery time bound.

After changing planning to use one ownership read and pacing retries of
topology-fenced artifact controls, the two scenarios passed together on
stripped Debug CLI
`7ef66dd98759f9bd3b8a1f791b420b61f17615fd4c13c22123774e6757573b32`.
The receiver retried the withheld page 210 ms after the metadata restart
helper returned. The split checked postings four times, including on
the majority with the previously offline voter. Neither scenario made
another provider request after the cutoff. The trace still recorded 223
deferred artifact proposals during the split and nine during the merge.
These counts depend on timing and concurrent work on the test host.

The same CLI passed all 32 encrypted secondary-index recovery cases on
APFS, including cold graph and vector recovery on both engines and
five-voter QuePaxa split and merge recovery. In a live LEANN probe,
publishing a new graph file between native verification and independent
hashing invalidates that observation. The [live verifier](../../../scripts/recovery/encrypted_indexes.py)
starts over at the authenticated selector only for a replacement inode on
the same device with unchanged controls. Offline inventory verification
still rejects a generation change.

Mixed vector workloads also check generated receipts for rows without
content. A write acknowledgment and a correct nearest neighbor can both
precede a skip receipt. The [recovery check](../../e2e/antfly/replication_recovery_workload.py)
polls the status endpoint for up to 45 seconds and requires healthy
coverage with exact source, skip and production counts. A split must
report the correct counts for each shard in a single response.

The [frozen checkpoint scenarios](../../e2e/antfly/test_backup_restore.py)
exercise an offline Raft voter and a new replacement voter. A local
fault-injection run suppressed successful SQL replies at updates 54, 73
and 93 in each case. Each run issued 40 distinct updates once apiece and
recovered the checkpoint. This readback works because the fixture controls
the only writer and assigns each value once. When the server supplies a
transaction ID, the fixture also requires its durable committed decision.
An arbitrary production write cannot infer commitment from a matching row.

### December 28 gateway recovery and cross-shard reads

Both engines passed the [catalog discovery scenarios](../../e2e/antfly/test_metadata_mutation_discovery.py)
on the same stripped Debug server. One case returns HTTP 503 before
admission, permits delivery after fresh discovery, then substitutes a second
503 for the committed reply. The gateway reports an unknown outcome. After a
cold restart without the voter that replied, both surviving gateways observe
schema version 1. The proxy records any additional delivery.

In a separate Raft timing check, a gateway submitted an extension enable
request with only one metadata voter listening. The second voter began
restarting 600 ms later. All 12 repetitions completed in 3.15 to 3.70
seconds within the original five-second budget. QuePaxa waits for a majority
before reporting readiness. Both engines passed the [ordinary cold extension
lifecycle](../../e2e/antfly/test_replication_recovery.py).

The [context tests](../../e2e/antfly/test_context_sources.py) use a document
outside the first range of a three-shard table. The coordinator sends the
empty-key control read to the document's captured group. A gateway can
select another voter for a read-index request while work ownership changes.
The receiving voter still verifies the route and read barrier. Both engines
passed live and cold-majority checks, including the
[artifact replacement cases](../../e2e/antfly/test_distributed_artifact_replay.py).
The [managed SQL test](../../e2e/antfly/test_managed_enrollment.py) also
kept the issuing session alive across a metadata handoff and a full lease
interval before checking revocation.

### December 28 checkpoint repair and backup admission

The [catalog recovery cases](../../e2e/antfly/test_system_catalog.py)
forced a gap behind the retained log and exercised both live and cold
catch-up. The receiver discarded a torn progress record and recovered the
tables committed before and after compaction. The
[interrupted data transfer](../../bench/consensus/README.md#live-voter-snapshot-repair)
also recovered a valid progress record and relayed the repaired checkpoint
to a second voter with the donor offline.

The first backup of a newly placed shard can race a voter opening its
route. Decoder discovery now spends at most two seconds and at most half
the remaining request time waiting for that voter. Incompatible decoders
stop admission immediately. All voters must support the decoder before
the first freeze. The [backup admission cases](../../e2e/antfly/test_backup_restore.py)
passed for table, cluster and forwarded table requests. Both engines also
preserved destination identity in ordinary and scoped restores. Repeating
both QuePaxa restores passed on the same stripped Debug binary.

### December 28 catalog replay across Raft delivery boundaries

The [tenant outage scenario](../../e2e/antfly/test_tenant_failover.py)
exposed a follower that had applied the same Raft log as its peers but
reported an empty catalog. Replaying the captured history through index
120 in batches of 1, 2 or 4 entries recovered two tables and two ranges at
catalog revision 75. Batches of 16, 24 or 120 entries stopped reconciliation
at revision 24. The follower prepared several dependent steps against the
same old catalog and consumed valid later steps as stale proposals.

The [metadata apply store](../../pkg/antfly/src/metadata/storage/apply_store.zig)
now commits the predecessor before preparing the next reconciliation step.
All six replays recovered both tables and ranges at revision 75. QuePaxa
already applies one certified catalog entry at a time. The shared invariant
is that the ordered history determines the catalog, regardless of how it
arrives. The regression runs with
`zig build raft-metadata-snapshot-compat-test -Dstrip=true` from `zig/`.

### December 28 table creation and resolver retirement

The [catalog reply tests](../../e2e/antfly/test_metadata_mutation_discovery.py)
passed all four creation cases on stripped Debug servers. The proxy drops
the catalog's successful reply after commit. The gateway checks the exact
scoped table binding against the per-request physical name. When the proxy
also withholds this read, the gateway reports an unknown outcome. Both
engines recovered the same table ID on a cold quorum without resubmission.
Restore cleanup still requires the original creation receipt.

An entity promotion can re-enter the storage registry to check the
source document and discover a newer schema. Retirement pauses new
proposals and cancels outstanding reads before the control worker closes
the owner. Waiting for the last callback outside that callback prevents
the worker from joining itself. The [retired resolver tests](../../e2e/antfly/test_resolver_curation.py)
passed five Raft runs of both namespace variants. The [shared source
scenario](../../e2e/antfly/test_source_knowledge_recovery.py) passed twice
on each backend.

The recipe migration case also changes generated extraction relations
before merging two entities. A replica can repair a graph with dynamic
edge types from its committed inputs. It must still verify the current
source revision before making the graph visible. A refusal to publish
on a follower delays only publication. If a concurrent apply holds the
writer, the [scheduler](../../pkg/antfly-embedded/src/storage/db/artifact_producer_scheduler.zig)
retries the interrupted verification page on the next active maintenance
tick. A completed sweep without progress keeps the idle retry interval.

If a publication registers a document behind a persisted scan cursor, the
receiver checks the enrollment revision at the end of the sweep and starts
another pass. A [stream completion](../../pkg/antfly-embedded/src/storage/db/artifact_completion_progress.zig)
can also clear local debt at apply. The receiver captures the pending
revision with each verified producer requirement. It rechecks the witnesses
and retires only those exact revisions in the checkpoint transaction. New
obligations, including concurrent changes to the same document, stay pending.

### December 28 encrypted backups and vector recovery

The [encrypted recovery suite](../../e2e/antfly/test_backup_restore.py)
passed ten cases on stripped Debug servers on macOS arm64. Both backends
restored document and relational backups after the original disks and
keys were removed. Both also reopened encrypted vector indexes after
immediate creation, backfill and a restart with a resident index.

Four additional volume-loss cases passed on both engines with encrypted
generated vectors alongside LEANN's exact buffer or persisted graph. After
a crash a read can succeed through another voter while a local writer is
still recovering. The [volume-loss test](../../e2e/antfly/test_backup_restore.py)
waits for each affected writer to advance before stopping the process
again. It then verifies the authenticated WAL extent against the stopped
files and checks that recovery made no new embedding requests.

A backup can freeze writes while a replica still needs to finish its
local index projection. The [storage owner](../../pkg/antfly/src/api/kernel_owner_source.zig)
now drains that work while holding the backup lease. A follower may
reconstruct the index from committed vectors. It cannot call an embedding
provider or publish a new schema under that lease.

The [encrypted split drill](../../bench/consensus/packaged_voter_recovery.py)
also passed for both QuePaxa storage layouts on CLI `a4350c33b155`.
The audit covered 30 live stores and eight retained copies across four
data roots in each layout. It reported 40 dependencies on the retiring
keys before rotation and none after cold verification. The corresponding
Raft two-shard outage drill checked the session, apply and consensus WAL
controls on the replacement voter.

### December 28 mixed-version writes and replica readiness

The [rolling Raft upgrade](../../e2e/antfly/test_backup_restore.py)
from v0.3.12 failed in all 16 cases when a restarted voter had to forward
ordinary writes to released peers. The [protocol check](../../pkg/antfly/src/common/data_raft_protocol.zig)
now recognizes both released decoder ceilings, 31 and 34. Old activation
barriers cannot enable the new history or completion controls. All 16
cases passed on stripped Debug CLI `4135d63ff657` on macOS arm64 with
restarted-voter ingress, one or three shards, document or relational
storage and four restart orders. Each roll ended with a cold restart.
The same 16 cases passed from v0.3.9 after the fixture began checking
both seed rows on every voter before inspecting the replica directories.
The v0.3.12 verifier upgrade also passed four Raft rolls with the stronger
check, plus the standalone standby upgrade.

A cold read quorum can form before every voter answers a decoder probe.
The [QuePaxa table host](../../pkg/antfly/src/data/quepaxa_table.zig)
rechecks transient failures before the first backup freeze and during
restore. A single probe round still needs every voter, and an incompatible
decoder stops admission immediately. The seven backup checks included
cleanup when a voter stayed offline.

PageRank scores are local to each replica. The [rename test](../../e2e/antfly/test_system_catalog.py)
now waits for a strong query on each voter to return the expected scores
before pausing computation. It checks the pause and both table identities
after two cold majority restarts. It passed with Raft, QuePaxa and
standalone storage.

### December 28 interrupted writes and cold recovery

The [hosted register histories](../../bench/consensus/README.md#public-register-history-across-a-consensus-partition)
passed on both engines with one and two writers on stripped Debug servers
on macOS arm64. Each history included 25 acknowledged writes, 63 reads
and two writes whose replies the proxy dropped. In one QuePaxa run the
isolated voter reported an unknown outcome with HTTP 409. After a cold
restart both surviving voters returned that write. Callers must inspect
the outcome before retrying. The HTTP status alone cannot establish
that a proposal was refused.

The [session tests](../../e2e/antfly/test_backup_restore.py) passed four
encrypted-volume cases covering expiry on both engines, a QuePaxa
reconnect and Raft rollback retention. Concurrent session comparisons
can apply in the same metadata batch. The [apply store](../../pkg/antfly/src/metadata/storage/apply_store.zig)
retains the last 64 comparison results per group. A waiter requires an
exact log position and term. If its result has expired, a later success
cannot establish the outcome. Snapshot installation and cold reopen
preserved a success and a rejection from the same batch.

Both engines passed the [native foreign key recovery scenarios](../../bench/consensus/hosted_catalog_recovery.py)
after losing either the unlogged image or the local store. The unlogged
table reopened empty and enforced its check and self-referencing foreign
key. Separate [cancellation tests](../../e2e/antfly/test_relational_integrity_recovery.py)
took a voter offline before provisioning and after parent admission.
Recovery must reclaim only the canceled child's physical identity, even
when that voter never created a local root.

In a five-voter QuePaxa repair, a receiver installed a 68,415,876-byte
checkpoint, restarted and repaired another voter with the original donor
offline. The scenario checked 260 documents, full-text results and the
original write receipt. A separate capacity test deferred index admission
on an APFS volume and recovered all 32 documents after space returned.

### December 28 catalog, checkpoint and graph recovery

A replacement voter can observe a foreign key in schema version zero
before it has applied the initial child provision. Both distributed
engines now wait for local replay before a cold catalog open installs
that schema. The wait releases the owner registry lock and rechecks
the catalog revision on return. The [owner tests](../../pkg/antfly/src/api/kernel_owner_source.zig)
passed all 123 cases. The paired [foreign-key drain scenario](../../e2e/antfly/test_relational_integrity_recovery.py)
passed on both engines, with three more successful Raft runs.

The [model rotation scenarios](../../e2e/antfly/test_distributed_artifact_replay.py)
passed all six cases on stripped Debug servers. Each engine changed the
model through the public data gateway and advanced a reprocessing job.
The scenarios cover resuming a three-shard job on the original gateway,
rebuilding a dependent artifact and replacing a document while its
previous PDF reader invocation is still running.

The [managed enrollment suite](../../e2e/antfly/test_managed_enrollment.py)
passed two runs of all four relational checkpoint catch-up cases on
macOS arm64 with stripped Debug servers. Each engine ran with the default
file cipher and with AES-256-GCM. The fixture disconnects the pgwire
client, catches up a lagging voter from a compacted checkpoint and checks
the original write receipt. A failed receipt read only permits another
read. After a lost completion, the fixture can resubmit the same ticket
only if a successful lookup explicitly reports an unknown outcome.
It requires a committed, applied receipt before advancing.

With QuePaxa serving both the catalog and ordinary shards, four more
checkpoint transfers passed for document and relational tables. Eight
other enrollment cases passed on those hosts, including leader loss,
separate field roles and local compaction. Each protected file still
uses its own three-voter Raft group.

The [resolver recovery tests](../../e2e/antfly/test_resolver_curation.py)
replace a retired graph index and check its edges on all three data
voters before and after restarting them together. Both engines passed
with and without a namespace scope. QuePaxa passed three additional
repetitions of both cases. The paired [online merge tests](../../e2e/antfly/test_online_merge_recovery.py)
also passed with active graph and DAG indexes, including a DAG spanning
a third shard. These checks exercise the physical index after recovery.
A producer receipt alone cannot establish that a replacement index
contains the corresponding edges.

The [disk-full tests](../../bench/consensus/README.md#a-full-disk-on-a-data-voter)
verify that a replica with a full table store refuses local strong reads
while its gateway continues to serve the committed value. An application
can defer a replay-safe projection until space returns. A failed consensus
WAL write still requires recovery before the voter can authorize work.

### December 27 catalog identity and failover checks

The stripped Debug [catalog tests](../../e2e/antfly/test_relational_integrity_recovery.py)
passed on Raft and QuePaxa. They create a table with an initial foreign
key through REST and MCP, restart a cold quorum and check enforcement.
The REST case also passed with five QuePaxa voters. The
[lost drop reply test](../../e2e/antfly/test_metadata_mutation_discovery.py)
checks the table ID on the forwarded mutation, replays it after a new
table takes the same name, requires HTTP 409 and checks the replacement
again after a cold metadata restart. Both engines passed.

The [data peer TLS tests](../../e2e/antfly/test_post_quantum_ingress.py)
passed in five configurations on macOS arm64. Both engines rolled
certificate issuers, writing a marker after each listener change and
checking that returning replicas had applied missed writes. QuePaxa
also passed cold replacement. Raft passed full-cluster and data-only
TLS. These process-level checks use stripped Debug builds. Performance
measurements use separate optimized binaries.

The [recovery matrix](../../e2e/antfly/replication_recovery_matrix.txt)
includes manual and size-triggered splits, a requested merge with three
replicas, generated DAG publication across shards, cold changefeed replay
and interrupted native and portable backups. Each pair must exercise a
common public route on the same role with identical binaries. The
single-replica scaling fixture and internal-only store reports run separately.

### December 25 restore and rolling restart checks

The [distributed restore suite](../../e2e/antfly/test_backup_restore.py)
exposed an intermittent Raft scan failure after a cold restore. The first
release build passed 16 of 17 cases. A gateway had started a successful
NDJSON response before a later shard returned
`StorageReadTemporarilyUnavailable`. The client saw a truncated stream.

At `7a4515b0ef`, the [public document handler](../../pkg/antfly/src/api/httpx_handler.zig)
defers HTTP status for a limited scan while its response fits in 32 KiB.
A temporary refusal during that window returns 503 without partial rows.
Unbounded scans and pages beyond the byte limit still stream. A failure
after publication interrupts the stream. Clients must verify completion
before treating the response as a complete page.

The stripped ReleaseFast binary on macOS arm64 had SHA-256
`04a3b7d4c3a032f0a513e57c46761981c96afcc5463bd9c79779560451285367`.
With `ANTFLY_E2E_QUEPAXA=1`, all 17 cases passed, including native and
portable recovery after coordinator and owner loss, damaged backup
rejection and a five-voter QuePaxa overwrite. Six further public API
restore scans passed per engine. The same six repetitions per engine
passed on stripped Debug. The client still treats an interrupted stream
as a failure.

All four [rolling restart checks](../../e2e/antfly/test_replication_recovery.py)
passed from the stripped ReleaseFast build at `91a74a7ee1` to this binary.
Each engine restarted metadata and data voters with live writes, then
repeated with an index backlog. These were development revisions within
the first QuePaxa release series. The [matched performance trials](../../bench/consensus/README.md#mixed-workloads-after-checkpoint-changes)
used the preceding server build, before the scan change.

On December 24 the stripped Debug build with the bounded Raft checkpoint
change passed the [history pressure workload](../../e2e/antfly/test_changefeed_cluster.py)
on both engines. Each run wrote 29 documents of 9 MiB, verified rejection
of the expired changefeed cursor, killed all three data voters and checked
all 29 ordinal fields through another gateway with read-index consistency.
A lost write reply requires reconciliation by reading the marker. The
fixture never resubmits an ambiguous write.

The [Raft WAL](../../pkg/antfly/src/raft/storage/wal_replica_state.zig)
keeps durable deltas when the retained entries exceed the 63 MiB budget
for a routine fold. This avoids a single checkpoint mutation larger than
the LSM commit limit, including at shutdown. Recovery may have to replay
more deltas until snapshot compaction advances the retained prefix.
Required snapshot publication still uses its own admission checks.

The [tenant outage workload](../../e2e/antfly/test_tenant_failover.py)
orders results by cosine similarity. Its QuePaxa fixture uses
[replicated ranked SQL activation](../../../docs/design/tenant-placement-controller.md#replicated-ranked-sql-activation)
before taking the catalog and data owners offline. Without activation the
live compatibility check needs every catalog voter and refuses ranked
reads during the outage. Three activated runs passed with maximum gaps
between successful probes of 1.54, 1.42 and 1.36 seconds respectively
(rounded up to hundredths). Each surviving ingress checked both an
authorized read and a denied one. The fixture checks the activation
epoch again after rejoin. These are local correctness runs.

The [December 21 indexed restore build](../../bench/consensus/README.md#indexed-restore-follow-up-on-macos-arm64-december-21)
passed 16 matched performance trials, both rolling restarts from
`21bcb8676e` and nine [backup and recovery cases](../../e2e/antfly/test_backup_restore.py).
This stripped ReleaseFast build at `490d1c0143` also recovered a five-voter
QuePaxa shard after 272 MiB of indexed writes with one voter offline.
The quorum served the expected count after 34.89 seconds and all 1,088
documents matched on the repaired voter after a cold restart. The shared
key workload still had lower throughput and higher write p99 than Raft
in both rounds. Raft remains the default.

A [larger five-voter repair](../../bench/consensus/README.md#live-voter-snapshot-repair)
with the private full-text merge fix at `2770c5337d` installed a
1,131,341,423-byte native snapshot. The witness served a quorum read
after 317.80 seconds. All 4,224 documents and their full-text results
matched locally after a cold restart. An earlier attempt lost a voter
before compaction. The 16 GiB stream limit is still above the largest
indexed restore demonstrated here.

The December 21 follow-up [public matrix](../../e2e/antfly/replication_matrix.py)
at `375a370410` on macOS arm64 **failed** with 226 of 234 cases passing in
8,137 seconds. It recorded 239 paired successes and eight paired rejections
across 249 routes. Both unmatched routes were graph metric actions. The
cold-majority SQL connection scenario passed on both engines in this run.

| Scenario | Failure in the full run |
|---|---|
| Graph metric after rename | Raft did not publish a fresh metric before the deadline. |
| Session binding after name reuse | QuePaxa returned 503 at commit and required reconciliation by transaction ID. |
| SQL native index recovery | The QuePaxa full-text query timed out before restart. |
| Changefeed history pressure | Raft returned write unavailable. |
| Tenant metadata partition | The client failed to allocate a local socket on Raft. |
| Tenant PostgreSQL writes | Raft returned an unknown setup write outcome. The QuePaxa client failed to allocate a local socket. |
| Native tenant policy transfer | The Raft setup write outcome was unknown. |

On stripped Debug servers, the first four scenarios passed all ten focused
cases at `3b18d8ea7e`, including both session binding variants. The last
three passed all six paired cases at `72a5ac3925` after the other local
clusters stopped. An earlier concurrent partition run passed five of six
cases and timed out on a Raft SQL read. The focused runs do not resolve
the original failures or establish the cause of the unknown write outcomes.

The December 21 stripped Debug [public matrix](../../e2e/antfly/replication_matrix.py)
at `21bcb8676e` passed 233 of 234 cases on macOS arm64. Across 249 routes,
241 succeeded on both engines and eight returned the expected rejections.
The matrix failed because opening the third SQL connection timed out on
QuePaxa during the [cold-majority lock scenario](../../e2e/antfly/test_sql_population.py).
An instrumented repeat also exposed a connection revision conflict. Neither
failure established that the server could safely replay the request.

The same scenario passed on both engines at `375a370410` with the original
ten-second connection timeout. The slowest of three connection creations
took 256 ms on Raft and 414 ms on QuePaxa. The binary SHA-256 was
`c08cbd0227e25dafea63588afd918348593adec7749bf6dbe84a79b6c622862f`.
This focused run does not establish the cause of the original timeout.

* SQL admission rechecks an idle source after a racing renewal. A pending
  or completed renewal must account for the revision change and preserve
  the owner's identity and command sequence. Both interleavings admitted
  exactly one command in the [producer suite](../../pkg/antfly/src/api/sql/testing/command_producer_test.zig)
  (65 passed).
* SQL upkeep and [legacy transaction recovery](../../pkg/antfly/src/api/transactions.zig)
  resume interrupted scans after the last visited key. Queued work requires
  a fresh ownership check and recovery candidates are rechecked before
  index publication. The transaction test groups passed 90 and 154 cases.

On December 21, 2026, the stripped Debug server on macOS arm64
(`ffc3b6353486e8f3bd7fbf2821d772e23699d2cb1137559d9cba041740febb6e`)
passed the following focused checks after the routing change in `4ef98c87a6`.
The fixtures include the relocation and CDC corrections through `2ff07092ab`.

| Suite | Result |
|---|---|
| Shared recovery and ownership | 22 passed. Raft skipped the QuePaxa-specific donor-owned DAG case. The run covered enrichment returning to the same node, cold document recovery, active graphs, privacy, changefeed pressure and FK relocation. All three five-voter QuePaxa DAG authority placements passed. |
| Catalog and data receipts | 12 passed, including cold voter repair, windowed retry through a nonvoter, identified DAG retries across splits and merges, and SQL validation and sequence recovery. |
| [PostgreSQL CDC](../../e2e/antfly/test_online_merge_recovery.py) | All eight engine and interruption combinations and three proxy regressions passed. An uncertain seal can be confirmed by an authoritative read of the same upload from the same owner. |
| [Mounted table](../../pkg/antfly/build/tests.zig) | All 25 linked tests passed, including expired result compaction, retained rejection recovery and dual ownership checks on rewrite donors. |
| WAL and process recovery | 14 WAL tests and six storage owner tests passed. The process tests passed with three voters and all ten cold five-voter majorities. Device failure tests model the loss of unsynced writes. Physical power interruption remains unverified. |

The December 21 stripped Debug matrix at `7ec2d20e14` passed 232 of 234
cases. QuePaxa returned a metadata authority error during a cross-gateway
transaction and timed out during SQL PREPARE. Both scenarios passed on both
engines at `9cc01a39ab` with the original timeouts. The session adapter
retains the same compare and deadline for one more discovery pass only when
the authority rejects the request before submission. The PREPARE timeout
remains unexplained. The rerun supplies separate evidence for the six
transaction routes missing from the first report.

The [counter batching comparison](../../bench/consensus/README.md#matched-raft-comparison-with-counter-batching-december-21)
verified 16 matched ReleaseFast trials and both rolling restart scenarios.
QuePaxa led shared-key throughput in both rounds and used more peak memory.

The [stripped ReleaseFast comparison](../../bench/consensus/README.md#routing-snapshot-follow-up-on-macos-arm64-december-21)
records two interrupted runs and one complete run. The measured executable
also passed both rolling restart cases and nine [backup and recovery cases](../../e2e/antfly/test_backup_restore.py)
covering coordinator failure, damaged selections, a five-voter overwrite,
and native and portable relational restore after coordinator and owner loss.
The shared-host measurements leave contention and unknown write outcomes
open for release qualification. Raft remains the default.

On December 19, 2026, the [extended public matrix](../../e2e/antfly/README.md#matched-public-route-observations)
passed all 156 tests in one run on macOS arm64. The runner used 78 scenarios
with both Raft and QuePaxa for data and metadata. Of 249 public database
operations, 241 succeeded on both engines and eight returned the
[expected rejections](../../e2e/antfly/replication_matrix.py) on both.
The CLI, data servers and metadata servers used one ReleaseFast executable
built with `-Dstrip=true` and SHA-256
`ac65d2e8a6ed16f3abb7cc15a734954c688490cf1da4b7df6cbc1fc36d2019ec`.
Run with `--include-recovery` and Wasmtime C API v45.0.2 to include the
SQL extension and recovery cases. The passing run took 55 minutes 22 seconds.
The [route report](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-public-matrix-2026-12-19-macos-arm64.json)
records the role and scenario for each observation. An earlier stripped build passed
[16 matched performance and failover trials](../../bench/consensus/README.md#paired-releasefast-results-on-macos-arm64-december-19).
The independent-document workload favored QuePaxa in both rounds. Shared
document performance varied by round, and QuePaxa used more resident memory.

The restore scenarios exercise two availability boundaries. A restore poll
that loses its catalog proof can return HTTP 503 without authorizing a
mutation retry. A backup freeze rejected before dispatch retries under the
same fence and request deadline. An unknown commit outcome still stops the
freeze attempt. After cold restart the truncate scenario reads both related
tables before checking that a single parent delete fails with SQLSTATE 23503.
A separate privacy check simulates a lost scan reply and verifies that the
client finds the accepted scan ID without submitting a second request.

In separate stress runs on the matrix binary, the resolver namespace
migration case passed all 12 times. Schema check repair passed 39 of 40
times. One unscoped Raft run timed out after 90 seconds with two of three
schema acknowledgments. The third voter reported replay at sequence 2
with a target of 3. The CHECK scan had already enforced the constraint.

A later [stripped Debug run](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-public-matrix-2026-12-19-debug-macos-arm64.json)
at `f25d3faaa4` passed all 156 tests in 1 hour 3 minutes 13 seconds. It
covered the same 249 operations and exercised SQL foreign-key validation
after cold restart. The paired schema repair stress run at `ea15972b7a`
passed 40 of 40 cases. A previous Debug run stalled on Raft resolver
promotion with resolution at sequence 15 and the accepted decision at 17.
Five additional repetitions per engine passed at `f25d3faaa4`.

Two subsequent investigations narrowed the stalled stages.

- **Schema repair.** The missing acknowledgment was on the voter still
  rebuilding `full_text_index_v1`. A shorter Raft reproduction had the same
  one-record debt and one repair attempt in 18 completed scheduler runs.
  Its diagnostic checkpoint recorded `ReplayDocumentNotVisible` during
  catch-up. Since `d885a01f33`, when an ordinary initial text build has
  a newer primary sequence and cannot replay the old input, it discards
  the inactive candidate and takes a fresh snapshot. The
  [storage regression](../../pkg/antfly-embedded/src/storage/write.zig)
  injects that error after updating a row and checks the completion gate,
  the new and untouched terms, and absence of the old term.
- **Resolver promotion.** The Raft promotion cursor already covered the
  target (19 vs 18). Resolution was at 15 awaiting the accepted source
  receipt for `kg` on `doc-1`. A QuePaxa reproduction also had resolution
  at 15, promotion at 18 and the same missing receipt. Its two-document
  producer page kept retrying with zero completions. An earlier copy can
  wait for graph planning that depends on a later input in the page.
  Since `aa3ea66ba1` that wait parks only the affected input. The
  [scoped retry regression](../../pkg/antfly-embedded/src/storage/db/enrichment/enrichment_runtime.zig)
  reloads the parked ticket, checks admission of the next document and
  holds the applied cursor until the first ticket retires.

On December 22, two stripped Debug runs each passed 40 schema repairs
and 20 resolver promotions, split evenly across both engines. The second
run traced the recovery branches in the normal servers. A Raft voter
parked copy sequence 20 and a QuePaxa voter parked sequence 17. Each
reported the missing `kg` receipt for `doc-1` on that same voter and
completed promotion. Four additional unscoped Raft repairs passed.
The fourth reproduced the original voter 5 replay position of 2 of 3.
It logged `ReplayDocumentNotVisible`, restarted the initial text build
and completed the test body in 4.20 seconds.

These observations verify recovery from both reproduced conditions.
The original failures lacked the per-request traces needed to identify
the exact initiating interleavings retroactively.

The [merge suite](../../e2e/antfly/test_online_merge_recovery.py) at
`aad114420c` passed 16 cases after internal graph reads began preserving
temporary storage contention across HTTP. The Raft donor-owned DAG case was
skipped because the fixture requires QuePaxa shard ownership. All three
five-voter DAG placements passed, as did four additional paired repetitions
of the active graph cutover. The full matrix above predates this read fix.

The [90-scenario stripped Debug run](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-public-matrix-2026-12-19-90-debug-macos-arm64.json)
at `6f1fe42d3f` passed all 180 cases on December 19, 2026 on macOS arm64
in 1 hour 20 minutes 27 seconds. The executable SHA-256 was
`c4688009d63c1cc70515e7b128966fda901b0ac71cc3a501b0a858c53ff72be0`.
Run `python replication_matrix.py --include-recovery --binary <antfly> --report <report.json>`
from `zig/e2e/antfly` with the Wasmtime library configured as above.
The report covers all 249 public operations with 241 paired successes
and eight expected paired rejections. It predates the restore dispatcher
fix and tenant gateway merge. A separate run on `66d392e69e` passed the
eight new cases for the gateway SDK, tools, data-only outage and snapshot
log.

The [94-scenario stripped Debug run](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-public-matrix-2026-12-20-94-debug-macos-arm64.json)
on December 20, 2026 passed all 188 cases on macOS arm64 in 1 hour
29 minutes 24 seconds. All three roles used the same executable built
at `66d392e69e` with SHA-256
`0b1c6f981bb52df89062f82b01db3e9ee4f3e39f6d73f1d227636a3b7f14a6f5`.
The fixtures at `527e9b5837` recorded 241 paired successes and eight
expected paired rejections across 249 routes. This run includes tenant
policy enforcement and the gateway contract. It predates the shared admin
bootstrap and the SQL population and lock recovery scenario.

The next matrix run used the stripped Debug build of `4d279a4bfb` and
passed 200 of 202 cases across 101 scenarios. It recorded 241 paired
successes and eight expected paired rejections. Two QuePaxa cases failed.
The enrichment fixture now probes the intended returning author first,
since discovery can itself transfer ownership. Three paired reruns passed
on the same executable. The SQL lock case exposed a lease renewal delay
when a busy maintenance worker skipped a scheduled pass. After charging
the interval when the worker starts and running renewal before cleanup,
both engines passed the lock, rollback and cold recovery scenario.
These focused reruns leave the full matrix result at 200 of 202.

The matrix at `7d47fdd818` collects 108 scenarios per engine. The seven
additional tenant backup, restore and transfer scenarios passed all 14
cases in 738 seconds on the stripped Debug build of `6401a66de2` (SHA-256
`2c74f54b40eeb06fb9f8c61efb644700e11cf49bc8f612a7c730699443409f35`).
Earlier Raft restore runs hit the shutdown watchdog during metadata
reads. HTTP-only servers now drain SQL maintenance on shutdown even
when the PostgreSQL listener is disabled.

The 109th scenario covers remote SQL snapshot renewal. The first Raft
run lost the snapshot after 32 seconds without foreground requests.
The renewal pass had required a transferable session lease even on
gateways that own their sessions locally. Both engines passed in 114
seconds on the stripped Debug server with SHA-256
`02c0fe43b152a4038c9ab763894c370d72cf7d4e80985105c147765b65bcddc2`.
The test also verifies that changing isolation after the first
read-committed query returns SQLSTATE `25001`.

A second paired run passed in 112 seconds after snapshot installation
began checking the original session tenure at publication. An adoption
test moves a session to another node and back before attempting to install
a native or imported snapshot from the first tenure. Both installations
must fail without locking the new owner's transaction characteristics.

The [tenant recovery suite](../../e2e/antfly/README.md#tenant-recovery-across-replication-backends)
used a stripped Debug build of `66d392e69e` on macOS arm64. The Go SDK
stream and log checks passed all six cases, including a fresh restore of
138 rows. The operator recovery rerun passed all six cases with offline
and live grant reconciliation. The 17 quota, backup, policy transfer and
Wasmtime cases passed. The three-shard portable QuePaxa restore also
passed 12 consecutive repetitions. If admission explicitly reports an
unknown outcome, the client repeats the same request with the same key
and checks that the returned job ID is unchanged.

The quota handoff case also passed through Raft metadata ingress and
through both engines' data gateways on the stripped Debug build of
`8b5eb89c6b`. Before another tenant request can change the ledger, the
test reads the last released version and its full contents after losing
the grant shard owner and again after losing the catalog owner. The
recovery matrix now includes the two data gateway cases.

The [source knowledge suite](../../e2e/antfly/README.md#source-knowledge-on-distributed-owners)
passed all six cases in 336 seconds on December 20, 2026. Both engines
used the same stripped Debug executable on macOS arm64 (SHA-256
`1c7205b86f259865dd89094bb6f3c3f2d0daf622471c39c39aa8c5b519b98fb3`).
The permission case checked the first successful response at each data
gateway after narrowing access. The other cases checked domain isolation
and recipe changes with cold majorities of both metadata and data voters.
During historical graph replay, a missing producer can be reconciled
from the serving catalog only for the same physical root and range.

Rolling tenant upgrades from `6f1fe42d3f` to `66d392e69e` passed on Raft
metadata ingress and both data gateways. One earlier Raft data gateway
run returned SQLSTATE `XX000` with `RuntimeBoundaryFailure` during restart.
Six additional Raft repetitions passed. A separate Raft operator run
failed the clean shutdown assertion. Both failures remain unexplained.
These two Debug builds exercise a development upgrade within the first
QuePaxa release series.

The [117-scenario stripped ReleaseFast run](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-public-matrix-2026-12-21-117-releasefast-macos-arm64.json)
used the macOS arm64 counter benchmark executable from `9cc01a39ab` with
fixtures at `11acf5b11a`. All 234 cases passed in 6,137.51 seconds with
recovery enabled. Both engines succeeded on 241 routes. Eight routes have
only paired rejection coverage. Cross-gateway transaction sessions and SQL
prepared lock custody passed on both engines.

An earlier scoped Raft table create was refused during catalog publication.
The fixture retries creation only with explicit proof of non-admission.
A separate QuePaxa retirement request returned HTTP 503 `WriteUnavailable`
on both scoped and unscoped tables. The original response did not identify
the failing call. Since `72da6628e3`, the server retries transient status
reads up to three times within the original deadline, checks cancellation
before publication, and logs preparation and publication failures separately.
The fixture submits retirement once. Ten fresh pairs of scoped and unscoped
cases passed in Debug and another ten pairs passed in ReleaseFast. The
paired retirement and owner-loss suite also passed all six Debug cases.

At `e2baa972b6`, the production split replay injects leader loss during
routing and immediately after proposal acceptance. A fresh row batch
refused before dispatch returns a retryable aborted result with zero
proposals. After acceptance the gateway reports an unknown outcome and
the row becomes readable with exactly one proposal. Both exact replays
passed, including graph reads after cutover. The [matched crash trials](../../bench/consensus/README.md#dispatch-and-recovery-december-22)
also checked acknowledged and unacknowledged writes on cold quorums.

The [December 22 stripped ReleaseFast run](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-public-matrix-2026-12-22-117-releasefast-macos-arm64.json)
used the macOS arm64 server from `e2baa972b6` and fixtures at `5be88e462a`.
All 117 scenarios passed on both engines with recovery enabled (234 cases
in 6,359.44 seconds). Both engines succeeded on 241 routes. Eight routes
had paired rejection coverage only. Two earlier runs each failed one case.
The resolver fixture now retries a temporarily refused artifact read after
namespace migration. The SQL fixture rolls back and restarts a fresh
read-committed transaction once if its first read receives the retryable
snapshot refusal (SQLSTATE `40001`). The original repeatable-read snapshot
check still runs once.

The [December 22 stripped Debug run](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-public-matrix-2026-12-22-120-debug-macos-arm64.json)
at `3675dc1e5f` passed all 120 pairs with recovery enabled (240 cases
in 7,488.05 seconds). Both engines succeeded on 241 routes and had
rejection coverage only on eight. The run includes the rolling index
backlog case after isolating replacement replay progress and reserving
time for the Raft leader hop. Server SHA-256 was
`5d74a9af87564b0725f30c634f494e37c86bb52db704c044bf5ae5b8cd6559ae`.
The 12 catalog pairs added in `e3f93ab13d` passed separately on that
binary, along with two mixed-backend cases and six PostgreSQL cases.
The archived report covers the 120 pairs selected at launch.

The [December 23 stripped Debug run](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-public-matrix-2026-12-23-137-debug-macos-arm64.json)
at `6ca611ee1e` passed all 137 pairs with recovery enabled (274 cases in
8,354.86 seconds). The metadata, data and CLI processes used SHA-256
`47b79a7e0d8094a3e58827e22343e8e0e01d9f509d3090cc37e3bc84d73bf75c`.
The engines succeeded on 241 shared routes. Eight additional routes
have paired rejection coverage only.

This run includes cold PDF recovery, grouped-source reordering after
restart, schema rewrite under three delivery faults and the wide tenant
transaction. The latter allows one replay with the same ID and payload
after an explicit unknown outcome. It checks visibility on every table
and verifies that the log fragments contain every inserted key exactly
once. A passing run does not imply every request succeeded on its first
attempt. A later grouped-source timeout preserved evidence of different
catalog installation schedules on the same shard. The owner installed
two enrichments in separate transactions and reached a ready baseline
at incarnation 2. Both followers installed them together and stayed at
incarnation 1. They discarded the owner's backfill pages, leaving a
partition read waiting for readiness.

The [catalog installer](../../pkg/antfly-embedded/src/storage/db/catalog/index_manager.zig)
now restarts the retirement sweep on every semantic change and advances
the fence once per removed grouped definition. The catalog digest still
binds retirement pages to the active plan. The [baseline regression](../../pkg/antfly-embedded/src/storage/db/group_source_baseline.zig)
covers combined and separate installs before identity pinning, a sibling
removal after pinning, and stale pages after progress collection. This
change prevents the observed divergence on fresh installs. It does not
repair counters that already diverged in earlier builds.

The [December 24 stripped Debug run](https://github.com/antflydb/antfly/blob/d27f72234f7c4fce1e6a865ce02961a3e2b32918/zig/bench/consensus/results/hosted-public-matrix-2026-12-24-137-debug-macos-arm64.json)
passed 274 cases in 7,744.32 seconds with recovery enabled. The combined
executable had SHA-256
`3131c93f3bbe2376b9d8233eef28526c75421dba14147e33fcdd9dd777ce5b31`.
Both engines passed the same 137 workflows, including cold lock ownership,
grouped-source recovery and changefeed history pressure. The coverage
gate recorded 241 successful route pairs and eight rejection-only pairs.
The fixtures were loaded at `2dceb856c1`. A separate rerun at `962853233f`
injected a worker routing refusal before anonymous schema rewrite on
Raft, QuePaxa and mixed metadata/data clusters. All three still required
an authorization denial before the authenticated rewrite could run.

The matrix checks outcomes within each workflow's deadline. Earlier runs
observed read timeouts, temporary projection unavailability and delayed
resolver progress. A cold savepoint test also received a precommit abort.
The fixture now verifies the committed balance on the recovering owner
before rollback. Read retries preserve the expected status and row contents.
In the grouped-source test, recovery confirms the original transaction
decision separately from enrichment visibility. An unconfirmed decision
still fails the test. These checks establish neither a latency bound nor
coverage of every operation variant.

Both engines now replicate grouped-source acknowledgements and finishes
against each receiver's storage sequence. The receiver checks the logical
invalidation or the snapshot revision and input digest before clearing work.
Raft requires batch protocol 102 before logging either local-cut command.
QuePaxa already supports these commands. Standalone and older log entries
retain exact sequence comparisons. The [grouped-source scenario](../../e2e/antfly/test_grouped_sources.py)
attempts to change the grouping key while a graph still reads the generated
claims. The [recovery matrix](../../e2e/antfly/replication_matrix.py) requires
both data gateways to report HTTP 409 with `artifact_producer_in_use`.
The scenario checks the original grouping key before and after restarting
a data majority. Both engines accepted the unchanged input again without
another model invocation.

The production-process scenarios in the table run against the same Antfly
API and state machines used by the default Raft backend. Each passing
scenario establishes the behavior described in that row.

| Area | Verified scenarios |
| --- | --- |
| Named inference connections | Both engines listed a configured connection without revealing its key. A second gateway served the same embedding request after cold data recovery. Both rejected all five personal connection operations with the connector disabled. [Connection scenarios](../../e2e/antfly/test_shared_inference_credentials.py) |
| Secret rotation | Both engines preserved the credential revision across a cold metadata majority. A local provider verified that a gateway used the updated credential, then used the file fallback after deletion and another cold metadata recovery. [Credential scenarios](../../e2e/antfly/test_shared_inference_credentials.py) |
| Destination authorization | Both engines returned the public table name on authorization and again from another gateway after cold data and metadata recovery. The resolver retained its revision and namespace corrections. [Curation scenarios](../../e2e/antfly/test_resolver_curation.py) |
| Agent requests | Both engines served query planning, retrieval and evaluation through the public API. A local deterministic provider exercised research clarification. Cancelled jobs stayed terminal after cold metadata recovery. [Agent scenarios](../../e2e/antfly/test_replication_recovery.py) |
| Store enrollment | After a cold metadata quorum restart a different gateway returned the enrolled store root identity. [Enrollment scenario](../../e2e/antfly/test_backup_restore.py) |
| Index maintenance | Both engines replayed a repair proof and retried a failed backfill through short and database-qualified paths. The retry advanced the index epoch once. [Lifecycle scenarios](../../e2e/antfly/test_relational_lifecycle.py) |
| Table restore | Both engines restored a table through short and database-qualified paths. Replaying the request returned the same job. The destination had a distinct table ID and the source remained readable. [Catalog scenarios](../../e2e/antfly/test_system_catalog.py) |
| CHECK repair | One gateway inserted a row and another added a CHECK constraint. All three gateways on both engines returned the row and reported the violation before repair. Both engines refused a stale retry and accepted a versioned repair. After reactivation a new invalid insert failed and a quorum read confirmed its absence. The catalog preflight covers rows without generated columns or column defaults. [Lifecycle scenarios](../../e2e/antfly/test_relational_lifecycle.py) |
| SQL setting administration | A second gateway read a custom setting before and after cold metadata recovery. Removing it through that gateway made the original gateway return SQLSTATE `42704`. [Catalog scenarios](../../e2e/antfly/test_system_catalog.py) |
| Constraint retirement | Both engines retired a unique constraint on a populated table through both catalog addresses. Cold metadata and data majorities preserved the original row and accepted a second row with the same value. Once the offline data voter returned, both engines reported the new schema enforced and the retirement job cleared. [Lifecycle scenarios](../../e2e/antfly/test_relational_lifecycle.py) |
| Extraction repair | Both engines exposed the document, index, artifact and fetch error in the repair ledger. A queued control job could be cancelled. Publishing a healthy replacement cleared the issue, and a later repair job reported no remaining failures. After a failed replacement, the diagnosis and artifact identity survived cold metadata and data majorities. Replay sequences are local to each replica. [Artifact scenarios](../../e2e/antfly/test_distributed_artifact_replay.py) |
| Iceberg commit retry | Both engines preserved the original outcome across cold majorities and rejected a different payload under the same commit ID. A SQL read saw one row. [Recovery scenarios](../../e2e/antfly/test_online_merge_recovery.py) |
| Multi-table writes and reads | Both configurations accept a single multi-table batch and return both projections through a different gateway after cold metadata and data majority restarts. The fixture retries transient read unavailability without reissuing the batch. [Batch and query scenario](../../e2e/antfly/test_transactions.py) |
| Public data and routing | The matched full-stack benchmark exercised indexed document updates and strong reads with Raft and QuePaxa. Cold data majorities recovered all acknowledged counters. [Workload and measurements](../../bench/consensus/README.md#mixed-reads-and-writes-through-the-public-api) |
| Cold and rolling process recovery | Stripped ReleaseFast data and metadata servers built from `e038941a8e` on macOS arm64 passed all four shared cases. Both engines recovered document mutations through cold data and metadata majorities and preserved live writes and catalog receipts through rolling restarts. [Public recovery tests](../../e2e/antfly/test_replication_recovery.py) |
| Catalog and index lifecycle | Both backends passed the shared SQL scope-retirement scenario. The QuePaxa data and metadata servers passed the distributed table index lifecycle. [SQL scope tests](../../e2e/antfly/test_system_catalog.py) · [Index lifecycle tests](../../e2e/antfly/test_index_lifecycle.py) |
| Document schema rebuild | Both backends rebuilt the full-text index for 1,000 documents, retired the old index, and applied a schema patch enabling type enforcement. After cold data and metadata quorum recovery through another gateway, a malformed write failed without leaving a row and a text query returned the exact original key set. [Shared rebuild scenario](../../e2e/antfly/test_schema_migration.py) |
| Graph metric controls | Both backends recovered a paused PageRank metric after a table rename and a cold majority restart. A different majority including a voter that missed resume recovered the resumed state. The scenario also checks immutable table identity, rejection of the obsolete name, and that private controls stay out of public index responses. [Catalog scenarios](../../e2e/antfly/test_system_catalog.py) |
| Scoped catalog operations | Both engines passed restricted database deletion, rejection of nonempty namespaces and databases, tablespace binding and in-use errors, and scoped index isolation. Tables with the same name in two namespaces inherit different shard counts. A table override takes precedence. The shared pagination scenario reads across three gateways and detects intervening DDL. [Catalog scenarios](../../e2e/antfly/test_system_catalog.py) |
| Index alias cutover | Both backends switched an alias between two vector indexes during ingestion. The query oracle checks the resolved index and expected hits from all three shards on every query. Every gateway served the current target after the metadata worker was killed. Cold metadata and data majorities returned the exact receipt for an earlier swap, preserved the active target, and committed a new cutover. After conditional deletion, both the default and qualified routes recovered the old receipt without recreating the alias. A fresh creation returned the same ETag through both routes. [Index alias qualification](../../e2e/antfly/test_index_alias_qualification.py) |
| SQL type catalog | Both backends created an enum, domain, SQL function, and user-defined cast through the public SQL endpoint. A cold metadata majority returned the original create receipts and named-type identities. It also added an enum label and dropped the cast. [Distributed catalog tests](../../e2e/antfly/test_system_catalog.py) |
| SQL native index lifecycle | Both backends created full-text and GIN indexes over existing relational rows. Fenced local repair completed the schema-derived GIN backfill. Cold majorities of metadata and data voters recovered the create receipts and index definitions. The named full-text query found an updated row, and both indexes could be dropped afterward. [Distributed catalog tests](../../e2e/antfly/test_system_catalog.py) |
| SQL roles and grants | Both backends granted table access through a SQL role to an authenticated user. A cold metadata majority retained the grants and the original receipts. Revoking membership denied the same query before and after a second cold restart. The reader could not retrieve the administrator's receipt. [Distributed catalog tests](../../e2e/antfly/test_system_catalog.py) |
| SQL extension packages | Both backends loaded configured packages and applied the on-disk default promotion through metadata. The installed version stayed pinned until SQL updated it. Two cold metadata restarts recovered the original create and update receipts and replayed the promotion. Dropping and reinstalling the extension used the promoted version and produced a fresh identity. [Distributed catalog tests](../../e2e/antfly/test_system_catalog.py) |
| SQL table schema and comments | The shared catalog journal handles nullable column addition and drop, and table and column comments. The QuePaxa metadata worker retires the old read layout after every host acknowledges the target version at one catalog revision. The process test runs with matched backends and with QuePaxa metadata over Raft data. It checks committed receipts, stable identities for retained columns, and rows written on either side of the schema change. It restarts cold metadata and data majorities and clears the column comment while preserving the schema version. [Distributed catalog tests](../../e2e/antfly/test_system_catalog.py) |
| Privacy scans | Both three-voter backends install a policy on an empty table, process a null source, and recover policy, coverage and findings after cold metadata and data majorities. A new scan stages an 8 KiB range boundary and completes in monitor and redaction modes. The original policy ETag still works and stale replacements fail. [Privacy recovery tests](../../e2e/antfly/test_distributed_privacy.py) |
| SQL schema validation | With the data voters’ signing roots enrolled, both backends reject a new NOT NULL constraint on a populated column containing NULL. After repair, a different gateway observes the completed validation. Cold majorities recover its receipt and enforce the constraint. [Schema validation tests](../../e2e/antfly/test_sql_schema_validation.py) |
| Foreign keys and generated identities | Both engines create a referencing table directly and by copying a definition. The direct case recovers a unique index publication token through the default route after observing it through a qualified route. Cold majorities preserve the original rows and assign a new identity with the correct parent key. [Relational recovery tests](../../e2e/antfly/test_relational_integrity_recovery.py) |
| Changefeed worker handoff | The shared scenario acknowledges a delivered row, then suspends the metadata expiry worker. While the replacement owns maintenance, one feed renews and a second feed expires. The former worker resumes and observes both decisions. A cold majority that includes it retains the exact advanced cursor and renewed lease. Resuming at that cursor delivers only the row written after recovery. [Distributed changefeed tests](../../e2e/antfly/test_changefeed_cluster.py) |
| Cross-shard changefeed recovery | Both backends replay the same event page and cursor after a cold data restart. A separate fault drops the durable COMMIT reply before participant resolution. The QuePaxa case first makes one voter explicitly reject the decision before proposal. The ingress resends the same command to another serving voter, then reports an unknown outcome when that voter’s accepted reply is lost. The recovered feed publishes the transaction with the original transaction ID, one event per row, and no remaining events after acknowledgment. [Distributed changefeed tests](../../e2e/antfly/test_changefeed_cluster.py) |
| Changefeed snapshot and retention pressure | Both backends replay a partitioned snapshot after the data voters restart. A stalled feed crosses the soft history quota, requires resynchronization, and releases enough retained history for writes to continue past the hard quota. [Distributed changefeed tests](../../e2e/antfly/test_changefeed_cluster.py) |
| Entity resolution and promotion | The shared hosted Autograph workload checks prefix and exact-key candidate reads, commits canonical entities to another shard, and hydrates graph mentions. Its restart case reopens all data voters after the source write. A promotion transaction enlists the source with a compare predicate and orders its prepare under the work authority captured before replay. [Hosted resolution tests](../../e2e/antfly/test_resolution.py) |
| Resolver artifact replay | Each gateway on both backends accepted a single-document replay and returned a sequence. A coordinator paged through three documents with a limit of one, returned the expected continuation keys and preserved the final result on another advance. Cancellation before work left the scanned count at zero. A separate storage test rejects a stale worker. After enrichment replay consumes a late dispatch, the scheduler can check it once in the current durable retry round. Verified outputs are skipped. The job handle remains local to the coordinating gateway. [Shared resolver scenario](../../e2e/antfly/test_resolver_curation.py) |
| Document extraction replay | The shared three-voter scenarios check the exact accepted sequence on a malformed PDF, a terminal hierarchy error, raw text manifests, and a paginated replay job. A failed replacement keeps the prior successful units through cold majority restart. Replay before and after deletion verifies a new source fingerprint, absence of the prior receipt and a new accepted sequence after recreation. A three-page PDF is replayed, shrunk to two pages, and expanded to four with exact unit key checks. The three-shard chunk search case replaces one parent with a shorter document, then checks that the old term disappears, the new one resolves to that parent and both neighboring shards retain their hits. The PDF replacement also removes a page and checks that only the retained pages remain searchable. Both engines build a chunk vector index before ingestion and over existing chunks. Both orders require exact searchable counts, full coverage, and hits for every source. The shared vector replacement case reprocesses a changed document, checks that its old keyword disappears, and verifies semantic ranking against a second document with decoy source text. Both rows must have complete vector coverage. [Hosted extraction tests](../../e2e/antfly/test_distributed_artifact_replay.py) |
| Resolver replacement | On both three-voter backends, a populated graph rejected a conflicting resolver until explicit namespace migration. Every gateway reported three edges and returned exactly the two new traversal keys before and after a cold restart of all data voters. These checks run before explicit reprocessing. [Shared resolver scenarios](../../e2e/antfly/test_resolver_curation.py) |
| Entity curation and review | Both engines applied namespace corrections across multiple source tables. A later consumer inherited the correction. An open proposal survived cold metadata and data majority restarts. Separate resolution and promotion tests suppressed three successive reviews, checked the source journal sequence, then verified that the review queue remained empty through a different gateway after both majorities restarted. [Shared resolver scenarios](../../e2e/antfly/test_resolver_curation.py) |
| Direct enrichment writes | Both backends publish prepared extraction results with inserts, transforms, deletes, and cross-table commits. A producer failure aborts both participants and preserves their existing documents. After all data voters stop, a cold majority recovers the original extraction manifest, the committed rows, and the original rows from the aborted transaction. If the local producer catalog lags the committed authority, QuePaxa gives a bounded catalog refresh priority over replaying that entry. Catalog publication requested during owner open acquires its work token in the background job, so the owner can finish opening before quorum replay needs it. On the cold majority, retrying an identified prepared increment returns its original outcome, and reusing its key for a different increment returns HTTP 409. [Prepared enrichment tests](../../e2e/antfly/test_commit_requirements.py) |
| Cross-shard transactions and restore | Both backends passed the cross-table OCC commit cases for default, explicit write, and remote write execution. If a QuePaxa owner qualification read fails on one voter, the remote ingress can ask another serving voter for a fresh quorum proof within the original deadline. The process test loses the first qualification reply and verifies that the same request commits after qualifying through another voter. Cold metadata and data majorities reject a stale read version captured before the winning transaction, preserve both of the winner’s rows, and allow a fresh transaction to write both participants. Both recovered an in-progress restore after the coordinator process crashed. [Transaction tests](../../e2e/antfly/test_transactions.py) · [Restore tests](../../e2e/antfly/test_backup_restore.py) |
| Foreign-key publication on populated and partitioned tables | QuePaxa publishes `NOT VALID` foreign keys through REST and SQL, keeps historical orphans, rejects new orphans, and cascades existing and new references. The shared partition test verifies an inherited foreign key on an authenticated leaf write and reads the partition family after cold metadata and data recovery. [Distributed integrity tests](../../e2e/antfly/test_relational_integrity_recovery.py) |
| Foreign-key recovery under pgwire pool pressure | Both backends finish a cross-shard cascade after a lost participant resolution reply with every data voter's pgwire transaction slot occupied. The test verifies row deletion on all voters, reuse of the released unique claim, enforcement of the foreign key, and continued pool saturation until the original SQL clients roll back. [Distributed integrity tests](../../e2e/antfly/test_relational_integrity_recovery.py) |
| Coordinated TTL after cold quorum recovery | Both backends reopen two data voters and delete an expired parent’s child on a separate shard. The live parent and child remain visible. The Raft case leaves the parent group’s last reported leader offline. [Distributed integrity tests](../../e2e/antfly/test_relational_integrity_recovery.py) |
| Topology and voter recovery | Both backends automatically split an oversized shard and recovered both ranges on a cold data majority. QuePaxa automatically replaced an unavailable voter, recovered an original write receipt, split the successor shard, and recovered both ranges after cold restarts of the metadata and data majorities. [Split test](../../e2e/antfly/test_backup_restore.py) · [Voter replacement scenarios](../../bench/consensus/README.md) |
| Planned data node removal | The shared scaling test drains the data node with the most placements in a five-node deployment with five shards and three replicas per shard. Both engines mark the node safe to stop before the test stops and removes it. A cold metadata majority agrees on three serving replicas per shard and keeps the removed node, its stores, and its placement intents absent. Strong reads recover the documents seeded into each shard, and new writes succeed on every shard before the third metadata voter rejoins. [Scaling test](../../e2e/antfly/test_scaling.py) |
| Data node scale-out | The shared scaling test adds a fourth data node to a cluster with eight shards and three replicas per shard. Both metadata engines accept the reallocation request and place replicas on the new node. QuePaxa uses the existing sealed successor handoff when moving a replica reduces placement imbalance without worsening failure-domain diversity. The test checks six serving replicas on each QuePaxa node, verifies a second request leaves those placements in place, and reads and updates a document in every shard through both engines. Each engine also finishes scale-out after a cold metadata majority restart with the original owner offline. QuePaxa recovers the exact accepted request. Raft recovers the request or the placements it already published. Both engines verify reads and updates through the recovered placement while the original owner stays offline. [Scaling test](../../e2e/antfly/test_scaling.py) |
| Online merge metadata | The shared driver's QuePaxa catalog adapter admits merges and advances phases using committed work tokens. The HTTP suite checks decoder enrollment, stale catalog cuts, stale tokens at apply, and progress with a surviving metadata quorum. Both engines passed the shared process scenarios for online admission and donor release after cutover. QuePaxa discovers the current worker on each shard through authenticated data-server probes scoped to the catalog incarnation, table and placement revision. The voter-replacement process test verifies this discovery on a cold data quorum and rejects anonymous and mismatched requests. The shared driver now submits merge effects with that assignment. The mounted data test rejects the former worker, a stale metadata revision and mismatched receiver bounds, then verifies durable receiver accept and rollback by the current owner. The signed owner read uses a fresh QuePaxa quorum and rejects missing or forged assignments on the normal data server. The mounted suite also checks receiver status after a worker handoff and refusal to read without quorum. The receiver can accept ordinary writes in its original range while it imports the donor range. The mounted test checks inserts, deletes, an identified update and cold replica catch-up across acceptance and rollback. The cold donor scenario restarts the data voters after the public donor route is removed, drops the successful release reply, and checks that the production scheduler completes retirement without losing the merged rows. [Cold donor recovery test](../../e2e/antfly/test_online_merge_recovery.py) · [Metadata HTTP tests](../../bench/consensus/metadata_replication_test.zig) · [Merge process tests](../../e2e/antfly/test_backup_restore.py) · [Replacement process test](../../bench/consensus/hosted_catalog_recovery.py) · [Mounted data tests](../../pkg/antfly/src/data_runtime_test_root.zig) |

The stripped ReleaseFast servers at `e038941a8e` passed all six matched
changefeed cases covering lease expiry after metadata owner loss, renewal
through worker handoff and cold restart, and recovery of a transaction
after loss of the committed reply.
[Distributed changefeed tests](../../e2e/antfly/test_changefeed_cluster.py)

Successor snapshots use the shard bounds pinned with the native checkpoint
when the projection has no range record. Snapshot creation rejects conflicting
recorded bounds, and installation still verifies the snapshot against the
current catalog and the physical checkpoint. A receiver restarted on the new
binary can resume a package staged by the previous binary with both projection
bounds empty. It uses the catalog bounds only for storage installation, after
authenticating the original package and checking its committed prefix. An
eight-shard process run upgraded the affected receiver with the package already
staged, recovered the same authenticated claim, and strongly read the original
document in every shard.

The [WAL fault tests](../../bench/consensus/wal_recovery_test.zig) run the
native LSM WAL in synchronous and explicitly synced asynchronous modes.
In one test, only the first majority hears two writes. The proposer
acknowledges the first, then its decision sync fails after a majority has
voted for the second. Each voter's modeled device loses all unsynced
writes. Every possible cold majority in three- and five-voter groups has
to recover the original commands in the face of competing proposals.
After a second power loss, the ordinary and windowed receipts must still
identify separate writes even though they share the same numeric ID.
Reusing the windowed key with different bytes must fail.

The recovered majority then acknowledges a third write. Its proposer
goes offline before announcing the decision. After another loss of
volatile state, exactly one follower in the next majority has the vote
and command bytes. No member has a receipt for this write. A returning
voter proposes a different command and must recover the acknowledged
one. A final cold restart checks the prefix, the three receipts and the
absence of a receipt for the competing proposal. All 46 combinations
passed across the 13 initial recovery majorities, both sync modes and
each possible surviving follower. These are modeled device failures.
Physical power interruption remains a deployment check.

Other cases inject a failed sync, a full device, exhausted quota
and a torn write separately during a grouped predecessor decision, payload
and vote.
Each fault suppresses the reply and fences the local replica for both
ordinary and windowed requests.
Cold recovery preserves the acknowledged prefix. After the fault clears, the
same request succeeds and a second crash preserves the new decision, vote,
and payload. The same faults interrupt catch-up from a compacted donor
after the recipient has copied its first history page. Its original WAL
still serves the acknowledged receipt at this point. After modeled power
loss the partial WAL still contains records, but recovery rejects it as an
incomplete voter. The original voter recovers its acknowledged receipt and
retries into a fresh generation. A second power loss preserves all 35 receipts. A data voter fenced by a full WAL filesystem can reopen in
the running server after space returns. The host checks current catalog
placement, drains the old routes, and releases the fenced WAL owner
without flushing its in-memory state. It replays the selected generation
before registering a fresh mount. The [production data-voter test](../../bench/consensus/README.md#a-full-disk-on-a-data-voter)
exercises real disk exhaustion on an isolated macOS filesystem and checks
writes through the recovered voter before and after a cold restart. The [production metadata-voter test](../../bench/consensus/README.md#a-full-disk-on-a-quepaxa-metadata-voter)
checks real WAL exhaustion and mutation outcome headers. After space
returns, the catalog replays the selected WAL generation in the same
process. It checks the previous durable log position, committed prefix,
and active application checkpoint and incarnation before resuming votes.
For a compacted generation it also verifies the authenticated snapshot.
If a batch exceeds the receiving HTTP client's response limit or the
donor returns HTTP 413, follower catch-up and strong read repair request
the same slot individually. The single reply must still fit the limit
and pass authentication before the voter can use it.
The test verifies strong reads and new writes through the live voter,
then checks exact receipt and catalog recovery after a cold restart.

After `NoSpaceLeft`, a data or metadata voter that recorded the free space
at failure waits for at least the size of the failed frames in additional
space. With no observation, or after `DiskQuota`, it checks the current
available space against that size. A quota can recover without any change
in reported free blocks.

In both cases, the voter writes and syncs a temporary file in the selected
WAL directory before draining the old owner. The
[probe](../../pkg/antfly/src/quepaxa/voter_wal.zig) uses at most 64 KiB and
discards the file without publication. A failed probe keeps the voter
fenced. A successful probe permits a replay attempt. Recovery still has
to verify the durable history before serving requests, and a larger
append can exhaust capacity again.

For a completed application awaiting receipt or checkpoint persistence,
both errors keep reads fenced while the voter retries only the unfinished
publication. The [HTTP regression](../../bench/consensus/http_replication_test.zig)
alternates the errors across a partial receipt and directory sync, then
checks the original result before and after restart. Quota faults are
injected in tests. The filesystem exhaustion tests exercise actual ENOSPC.
The [December 30 results](../../bench/consensus/README.md#a-full-disk-on-a-data-voter)
cover 25 live recovery and cold restart checks at `9976d5058a` on APFS
and Linux tmpfs. Each platform repeated both the dedicated WAL and the
full voter case three times.

When a split rolls back, the catalog revokes the hidden destination and
keeps its genesis as a permanent reservation. The source can clear its
relational write fence without reaching that destination. Its durable abort
record rejects delayed starts for the canceled attempt. A delayed abort
cannot release a newer attempt's fence.
[Storage tests](../../pkg/antfly-embedded/src/storage/db/relational/integrity/integration_test.zig)

For a requested split, QuePaxa derives the default destination from the table,
source, split key, and attempt. Retrying an active request reuses its assignment.
Before reserving a destination, the catalog checks that a quorum of the
source voters has enrolled its store roots. A missing quorum returns HTTP
409 with a pre-proposal rejection. Enroll the current roots before requesting
the split again. A lost reply requires checking the source group, table ID,
split key and attempt epoch in the catalog.
After rollback the next attempt gets a new group. A request that explicitly
names a reserved group fails before proposal. The [catalog test](../../bench/consensus/metadata_replication_test.zig)
checks these outcomes after reopening a surviving majority.

With background shard allocation disabled, an explicit reallocation request
still triggers range planning. After placement balancing, the QuePaxa worker
checks the same request ID and catalog cut before planning splits or merges.
Every placed voter must report a disk observation for that request. Missing
reports, pending transitions, or a change of ownership keep the request live.
The [scaling suite](../../e2e/antfly/test_scaling.py) exercises an oversized
shard and a balanced cluster with one paused voter on both engines. A second
request queued while that voter is paused survives a cold metadata restart.
The test pauses a different voter before resuming the first and verifies
that the promoted request needs its own observations. On both engines an
explicit scan also merges two undersized ranges with automatic allocation
disabled. After the request and transition retire, strong reads recover the
donor document and a new write in the former donor range.

The same suite stops all QuePaxa data processes after the source prepares
a split on a table with a unique constraint. It reports a required identity
rebuild through the store status API, waits for the catalog to revoke the
hidden destination, then kills and reopens the voters. The source must
accept new writes and reject a duplicate. Retrying the split must use a new
destination and preserve the unique claim across the two ranges.

Automatic splits use the source's durable attempt epoch to select a fresh
set of up to eight destination candidates after rollback. The
[planner regression](../../pkg/antfly/src/metadata/reconciler.zig) keeps the
median key fixed through twelve attempts with three and five voters.

Before finalization the split worker checks the source's indexed identity
reports against the admitted range and attempt. A namespace conflict,
reassignment, rebuild, or exhausted ordinal space triggers rollback. Both
rollback for identity failure and entry into finalization require the
catalog cut used for the check to remain current. Once finalization is
committed the worker must complete cutover even if later reports change.

The bounded [split placement model](../../specs/tla/QuePaxaSplitPlacement.tla)
checks the race between split admission and replacement reservation. It also
checks that a replacement shard's source can finalize only after the catalog,
source, and destination report decoder readiness. Run it from `zig/` with
`make tla-check-quepaxa-split-placement`.

The [shared online merge driver](../../pkg/antfly/src/metadata/online_merge_driver.zig)
checks the donor's final history cut before publishing the merged range.
An outstanding changefeed acknowledgement keeps that donor available.
QuePaxa checks the committed work assignment. A Raft leader verifies the
exact transition, donor namespace and cut digest against a linearizable
catalog snapshot and rechecks its term and replica incarnation before
submission. Both engines validate the durable source fence during apply.

The initial foreign-key suite passed on both engines with stripped
ReleaseFast data and metadata servers from `f22a34c6e4`. The four cases
cover pending parent support indexes, SQL identity counters, definition
copy, and enforcement through a newly created partition.
[Initial foreign-key tests](../../e2e/antfly/test_relational_integrity_recovery.py)

The shared foreign-key merge suite recovers parent and published child
shards after donor restart and recovers a lost release reply. Both backends
preserve claims, references, and retained cascades during copy. They also
complete a new cascade after cutover. QuePaxa orders a receiver publication
receipt before retiring the catalog transition. Its five-voter cold recovery
test completes with three voters and a lost release reply.

After donor retirement, the cold recovery test updates rows from both original
ranges through the receiver and checks them with strong reads. In the QuePaxa
variants, a retry of the receiver's pre-merge identified batch returns its
original outcome and leaves the later update intact. Changing the payload
conflicts, and the retired donor's shard-scoped key fails on the new route.
[Foreign-key and cold donor tests](../../e2e/antfly/test_online_merge_recovery.py)

The graph-index retirement case reclaims the retired artifacts and copies the
donor's catalog. After applying the donor's final tail, the hosted driver
requests one proof at a time from the receiver. Each successful adoption
records a receipt bound to the merge attempt, source pin, and receiver
catalog. The receiver certifies the final page when its witness set is empty
or it has durable coverage for every witness. Native apply verifies that
proof before publishing the completed page. Unsupported evidence keeps
the receiver in the final tail until it can account for that evidence.
The lost-reply test increments a counter before merging its shard. One
variant retires the DAG index first. The other moves the active ledger.
After both quorums restart, every surviving gateway must return the
original receipt on retry, reject a changed payload and leave the counter
at one. Both variants passed on both engines in the December 30 stripped
Debug run. The QuePaxa cases also verify that public and retained admissions
can no longer reopen the donor.
[Graph merge recovery test](../../e2e/antfly/test_graph.py)

A pinned graph export checks each in-range artifact against the ordered
catalog generation and the retained-effect capability at the same cut before
issuing its certificate. The receiver rebinds artifacts from a certified
transfer to its own graph generation and checks the postimage against the
donor proof before adopting it. The ordered apply test covers
a changed postimage, the receiver revision, a cold reopen, and completion
using the adopted proof.

For a statement merge, the donor and receiver bind the same ordered DAG
catalog, domain generations and current authority to the document copy.
Authority can stay on the receiver or on a third shard. If the donor owns
cycle detection, its reversible range seal freezes the ledger. The
[receiver](../../pkg/antfly-embedded/src/storage/db/timeline_dag_handoff.zig)
imports the manifest, adjacency, membership, contributions, archived votes
and terminal outcomes in bounded pages. Before proposal, the receiver
stages each page against its current cursor in a transaction that it
aborts. It checks the catalog incarnation and matches the manifest and
copied rows to the signed donor seal before ordering the first page.
The ordered entry installs the page and advances the durable cursor in
one transaction. The receiver verifies the completed ledger against
the donor's signed copy before sealing. Cancellation
discards the private import. Installing the successor publishes the new
owner and its range together. Other shards switch their graph producers
when they install their own successor.

The shared test changes an edge before the seal and interrupts the copy.
When the donor owns the ledger, the test blocks the first remote ledger
row request or drops a colocated receiver's seal reply. It kills every
data process, reopens the original files and requires another request
for the same transition digest before healing the link. After cutover,
reverse edges must fail in both DAGs before another write could rebuild
either ledger. A new link from the unmerged range must succeed despite
an opposite prerequisite in the other DAG. That link must then participate
in cycle detection. The test stops all data voters again and reopens an exact
majority without the surviving group's previous Raft leader or QuePaxa
work owner. That majority must serve the edge and reject cycles within
and across ranges. Both restarts passed with three voters on each engine
and with five voters on QuePaxa in the December 30 stripped Debug run.
[Active graph merge test](../../e2e/antfly/test_online_merge_recovery.py)

Stripped ReleaseFast data and metadata servers from `e038941a8e` passed
the donor-owned QuePaxa DAG snapshot recovery case and the QuePaxa
foreign-key snapshot-owner recovery case with the opt-in backend enabled.
The same builds passed the Raft foreign-key snapshot-owner case and
the active DAG snapshot recovery case on both backends. With stripped
ReleaseFast servers from `f22a34c6e4`, the shared active graph matrix passed
all four QuePaxa cases and both Raft DAG cases. The Raft graph-only case returned
HTTP 500 on a post-cutover traversal during the matrix and passed three isolated
reruns. That revision skipped the Raft donor-owned case.
[Distributed merge scenarios](../../e2e/antfly/test_online_merge_recovery.py)

The [foreign-key relocation scenario](../../e2e/antfly/test_relational_integrity_recovery.py)
passed twice on both engines with stripped Debug servers. It exercises a
cascade while the entire group can negotiate decoder support, drains a
voter, restarts the remaining original voters with only one online and
reads through the replacement. A new insert keeps its identity sequence,
an orphan fails, and a second cascade removes the surviving rows. Raft
defers public catalog setup on the replaying target so the private child
bootstrap runs first. If deletes reduce the document count below the
relocation watermark, a healthy existing voter must confirm the same count
at the same applied index and voter configuration before cutover.

For merges outside the statement timeline, the online handoff protocol
seals a quiescent donor domain
against its catalog incarnation, transition, owner epoch, and accepted
revision. The ordered donor command requires a published snapshot, an
acknowledged final merge cut, and the exact domain roster from the donor's
catalog. It commits the domain seals and a receipt for that command in the
same transaction. Checkpoint pages carry the adjacency, membership,
contributor state, terminal receipts, and archived votes. Transaction cleanup preserves
votes in the sealed donor and the staging receiver. A cursor can resume
against the same sealed donor after restart, even when cleanup removed an
unrelated vote at the cursor position. The donor can reopen its published
graph projection under the merge fence while the sealed ledger denies new
cycle reservations. Private export reads verify the exact ordered seal
receipt. The donor records a cut-bound manifest scan cursor and rolling
digest after each bounded step. After restart, the coordinator recovers
the exact seal and completed domain manifests before binding the
publication to the catalog transition. The receiver verifies its completed
row-copy cut before accepting ordered ledger pages. It records scan
progress across unrelated archive rows and resumes oversized rows at the
durable byte offset. It commits each completed row with its manifest
progress and activates at the next owner epoch only after matching the
authenticated manifest. The old epoch still serves historical
receipts. Ordered data publication activates
the receiver ledger, redirects each fenced producer to the new authority,
and rebuilds its field-write plan before releasing the fence. Its receipt
binds the catalog incarnation, transition, domain manifests, and producer
catalog. Surviving producers fence that publication before rebinding.
The catalog range update requires matching publication receipts from the
receiver and every other surviving range at its current incarnation.
The coordinator drives the donor seal and manifest scan through receiver
activation. It reads the surviving ranges from an authoritative catalog cut
and persists a digest of their confirmed publication receipts. A restarted
coordinator rechecks that prefix against the current roster and resumes at
the first unconfirmed range. The catalog verifies the full receipt set when
it publishes the range change. In this protocol, moving a donor-owned
ledger requires the QuePaxa work assignment and matching enrollment
from both owners. The receiver
qualifies cutover against its durable activation receipt after
rebinding the graph writers to the new owner.

A resolver policy edit and its content-bound receipt are committed together.
After local application, the owner checks the receipt for the requested table.
A confirmed comparison failure travels as HTTP 409 with the internal
`not-applied-v1` outcome. The gateway can refresh the catalog and rebuild the
edit if the catalog generation changed. It preserves the caller's expected
revision and returns a resolver revision conflict to the caller. A lost
reply or an unavailable receipt carries no such proof.
[Resolver authority](../../pkg/antfly/src/metadata/resolver_authority.zig) ·
[Forwarding checks](../../pkg/antfly/src/metadata/http_client.zig)

PostgreSQL CDC routes keep the destination's public name for live permission
checks. The catalog resolves the storage name at admission and includes it
in the signed source configuration. Snapshot replay, streaming, producer
counts and retirement use that binding. Reseeding preserves it. A staged
restore resolves destinations within the restore plan before consulting
the live catalog. A caller cannot supply a storage binding in a public route.

[Source control](../../pkg/antfly/src/metadata/source_control.zig) binds a
nonempty change batch to its provider commit time at reservation. The
publisher records when it observed destination completion in the same
catalog command that advances the committed checkpoint. Replays and idle
polls leave both times unchanged. Decoder 400 adds this evidence. It
preserves the separate requirement for named statement decoder votes.

A range merge first records its prepare phase and asks the source actor
to transfer its checkpoint. An in-flight coordinator can deliver an
existing decision to the participants in its frozen roster while new
decisions remain fenced. Transfer waits for participant acknowledgments
and, on commit, the matching publication proof. Cutover requires both
the incoming and outgoing checkpoint records to agree with the merge
attempt. Rollback reopens the donor only against the recorded attempt.

The [PostgreSQL interruption test](../../e2e/antfly/test_online_merge_recovery.py)
restarts the metadata coordinator during upload start, chunk transfer,
sealing and acceptance. At acceptance the test observes an ordered
transfer on the source actor before healing the link. All eight cases
passed on stripped Debug servers, four per engine. The [recovery
matrix](../../e2e/antfly/replication_recovery_matrix.txt) runs the same
cases against release candidates.

The [hosted grant scenarios](../../e2e/antfly/test_online_merge_recovery.py)
cover creating a source with its table and attaching one through the managed
sources API. Both engines copied the initial row, lost the metadata worker,
and delivered the next row through its successor. After grant revocation
the source reported a terminal authorization error, a strong read confirmed
the next row was absent, and reseed returned HTTP 403. Restoring the grant
and reseeding delivered that row. These checks cover changes submitted after
revocation and do not establish cancellation of an already admitted delivery.

The release gates include broader shard merge and relocation coverage, production
worker fencing across every publishing path, larger membership and
reconfiguration histories, snapshot compaction, rolling restarts of the
release build, model checking across later agreement rounds, disk
exhaustion across deployment targets, power loss, and deployment-scale
performance under failover.

The data server runs graph endpoint cleanup on both engines. Raft binds the
cleanup plan to the local replica incarnation and election term and checks
both before accepting the proposal. A QuePaxa worker uses a local read to
discover pending work, obtains the shard work token, and plans and publishes
a bounded cleanup page against the current quorum and catalog route. The
linked test rejects a former owner's page and
an ordinary document deletion carried as cleanup. The shared process fixture
deletes an endpoint with 520 incoming edges, then recreates it and checks
that retired edges stay gone on a cold data quorum.
[Graph tests](../../e2e/antfly/test_graph.py)

The QuePaxa apply path accepts owned DAG activation commands using the
existing source-fence, scan, and catalog formats. The proposer checks the
target namespace and decoder floor before dispatch. The linked test transfers
ownership after a voter reopens and verifies that it can resume the pinned
scan while rejecting a former owner's release and a competing activation.
It also checks that an identified row write applies after the protocol
barrier enables timestamped history entries.
The hosted scheduler carries its QuePaxa work token through the job
checkpoint, scan, catalog publication, and source release. Raft ties the
same authority-shard proposals to the term and local replica incarnation
captured by the worker. It also checks that authority before dispatching
commands to other source shards.
The shared graph test
checks that an existing cycle produces a durable rejection on both engines
and that both survivors report it after a cold data restart. An active
field-backed DAG also rebuilds its local graph index from committed rows on
each voter. The shared acyclic case finds the existing edge before restart
and on both cold survivors. The replica-local rebuild rejects source
artifacts that need an ordered generation binding. Single-shard public
DAG batches share the existing transaction coordinator. QuePaxa activates
the graph registry after its metadata voters report decoder support, and
data proposals enforce the shared DAG command floor. Both engines commit
an acyclic field update and reject cycles submitted through field and
explicit-edge writes. After cold metadata and data restarts, another
reversal is rejected and both surviving data voters return the original
target row. Generated graph publication uses the committed shard assignment
while planning and staging an upload. The asset producer retains its token
across execution. The recovery worker validates the exact upload incarnation.
When the source and graph authority are on separate shards, the shared
transaction coordinator seals the staged source and orders the authority vote.
Seal admission requires the work assignment captured before planning. QuePaxa
checks the committed assignment at the source. Raft checks the term and local
replica incarnation before appending. After a seal, the durable transaction
record and exact decision authorize recovery. Discarding an aborted upload
on QuePaxa requires the source's current work assignment.
Ordered apply verifies the abort and upload incarnation before deleting bytes.
The shared hosted test exercises cycle rejection, repaired publication, and
traversal on both cold data survivors on one- and two-shard tables. The
two-shard QuePaxa case assigns the source and authority to different work
owners. [Hosted graph tests](../../e2e/antfly/test_graph.py)

Cross-shard activation sends each source fence change through authenticated
group batch delivery. On both engines, the source owner verifies its namespace,
the authority's committed activation phase, and the pinned plan. The source
rebuilds release bindings from that plan. QuePaxa orders the command with its
shard work token. Raft checks the source leader's term and replica incarnation
again before append. The applied release prevents a delayed acquire from
reopening the same attempt. The shared three-shard test preassigns three
different QuePaxa work owners. It exercises a cycle across all three shards
and accepts an atomic batch that removes the conflicting edge, after a
cold QuePaxa data restart or Raft authority leader loss.

DAG source seals and exact resolutions use catalog-routed participant
delivery when the QuePaxa process does not mount the source. The receiver
requires service authentication for the seal and verifies the source's
ordered transaction evidence. A data host recovers each graph transaction
under the first source shard's current scheduling authority. The metadata
revision serializes decision progress, and the participants accept only the
exact recorded decision and source evidence. The shared hosted suite
commits one mutation across three- and five-voter graph shards through
an ingress that mounts neither group. It separately loses an applied
resolution reply and blocks source delivery until the metadata majority and
both data majorities reopen. It verifies both rows after recovery, checks that
a subsequent cycle aborts the whole two-table transaction, and then reparents
both sources through a surviving gateway. In the QuePaxa blocked-delivery case,
the first endpoint selected for a post-recovery evidence read closes without
replying. The gateway retries that read on another replica under the same
catalog fence and deadline. Before dispatching a participant write, the router
skips endpoints that recently failed a read. A single public submission reaches
cycle validation and neither table publishes the rejected changes.
[Hosted graph tests](../../e2e/antfly/test_graph.py)

The data server exposes routed writes and participant delivery through
`ReplicatedBatcher`. A `write` waits for the applied command outcome.
Legacy `propose` callers receive the selected engine's earlier acknowledgement.
Strong reads use `ReadSafetyBarrier`. Both engines select the internal
`replicated` route kind. Catalog route encoding retains the historical
`raft` tag where an explicit tag is needed.
An interrupted DAG evidence lookup returns the retryable graph-read
response. The hosted lost-reply case checks that a fresh attempt can
reject a cycle after the data quorum reopens.

The native graph suite verifies that ordered abort discards a sealed upload.
An unsealed upload survives reopen until its exact abort owner discards it.
The retry stages the same bytes under a new upload identity and a delayed
discard for the old upload leaves the new one available for publication.

Incremental initial placement counts replicas assigned in earlier passes.
The six-node hosted test observes two disjoint three-voter shards after
creating a two-shard table. [Hosted placement test](../../e2e/antfly/test_backup_restore.py)

The generated graph suite runs on two disjoint three-voter QuePaxa shards
with the index declared at table creation and with the index added after
placement. Both cases reject a generated cycle, accept repaired output, and
recover traversal through cold shard quorums while metadata still advertises
the stopped voters. On an endpoint connection failure, the data server briefly
prefers another catalog-admitted voter and can restart the query within its
original retry budget. The new attempt obtains its own shard read proofs.
The test also verifies that losing a shard quorum makes the traversal
unavailable. When a public create request enters a data server, the routed
index coordinator sends the catalog-fenced target to each shard and waits
for resident observations. Mixed local and remote graph reads keep the
local shard on its mounted voter across query phases.
[Hosted graph tests](../../e2e/antfly/test_graph.py)

A QuePaxa row write committed before DAG activation can replay its original
receipt after activation and a cold restart of both quorums. The test discards
the first successful reply, verifies that the replay leaves the increment
applied once, and rejects a changed payload under the same key. Fresh writes
still require the graph coordinator when a DAG constraint is active. The
coordinator binds the shard-scoped idempotency key to the request fingerprint
and records the terminal outcome in metadata. That receipt survives removing
the index and restarting both quorums. If a split moves the rows or divides
the original batch across shards, retrying with the original key recovers its
recorded outcome. A changed payload gets a conflict. Fresh requests still
have to meet the current single-shard routing requirement.
[Hosted graph tests](../../e2e/antfly/test_graph.py)

When the DAG coordinator loses the successful metadata handoff reply, it
reads the exact command's durable journal outcome. The process test routes
every data voter through the fault proxy and drops the handoff reply for the
graph operation admitted after the fault is armed. Raft and QuePaxa must both
report that the transaction committed, including when visibility is still
pending. With the responding metadata voter offline, a cold quorum returns
the exact original handoff result. Strong reads from both cold data voters
verify the source document and the new endpoint.

A lost source seal reply can leave a participant durably prepared. The public
batch reports a retryable abort after the catalog confirms the abort for that
exact transaction. The hosted test withholds the successful seal reply on
Raft and QuePaxa, restarts both quorums, checks that the prepared edits stayed
invisible, and submits the same batch successfully from a surviving gateway.
The catalog fault test also drops the successful abort reply itself. When the
exact outcome lookup is available, the caller receives the cycle rejection.
When that lookup is withheld, the caller receives `transaction_outcome_unknown`
with retries disabled. In both cases a cold metadata majority recovers the exact
abort receipt and cold data voters preserve the original rows.
[Metadata handoff fault test](../../e2e/antfly/test_metadata_mutation_discovery.py)

Before sealing a configuration, the data service checks decoder support.
A majority of retained physical roots can authorize the seal even if a
spare is offline. When an incompatible decoder prevents that majority,
the seal waits for the upgrade. When too few roots overlap or a retained
voter is unreachable, the coordinator must confirm a decoder quorum of
the current voters and independently contact a majority of the planned
destinations. Each destination checks the applied plan, enrolled root
identity and decoder before staging. These checks only admit the seal.
Activation still requires signed receipts for the same sealed prefix
from a majority of the new voters.

The hosted disjoint replacement test reserves a completely fresh compacted
voter roster, rejects predecessor work tokens on the cold successor, and
verifies exact retries through a retired API listener. After all predecessor
processes stop, a late successor catches up from one compacted voter and
commits a new write that survives a cold restart. Stripped ReleaseFast
servers from `f22a34c6e4` passed this scenario with QRA4 compaction.
[Hosted disjoint replacement](../../bench/consensus/README.md#quepaxa-voter-replacement)

The repeated compacted replacement fixture races two catalog reservations for
one predecessor epoch during an identified write. It verifies that the losing
reservation remains rejected and that the cold successor can recover the
unread reply without repeating the effect. The background repair worker
restarts its scan on a fresh catalog cut when a concurrent reservation or
placement change invalidates its candidate.
[Competing replacement scenarios](../../bench/consensus/README.md#quepaxa-voter-replacement)

The fixture completed 32 consecutive replacements of one shard with
`--replacement-count 32`. The last 30 ran with public writes and strong
reads in flight. After each, a cold
metadata quorum replays every activation and retains the newest roster. A
cold data majority replays the old receipt and all acknowledged increments
from all 30 live cutovers. The fixture compares the exact responses for all 120
inserts and 413 increments. A voter that missed those 30 cutovers recovers
with one current peer, accepts a new increment and recovers its receipt in
a second cold majority without the peer that repaired it.

The cross-shard scenario also runs two consecutive
automatic drains across the same pair of transaction shards with cold recovery
between drains. Both newly recovered data voters agree on the terminal row pairs
for the full transaction history. Recovery under sustained placement churn
at deployment scale remains a release gate.
[Cross-shard replacement](../../bench/consensus/README.md#quepaxa-voter-replacement)

The routed writer can batch ordinary document mutations on default-schema
tables with uncustomized full-text indexes, including user-created indexes.
The mounted statement path queues eligible requests before observing a
prefix. A batch must share the table, route, catalog revision and statement
timeline. Waiting for admission and observing a new prefix after a competing
decision both consume the original deadline. A competing decision permits a
new attempt only when the previous proposal is known to have lost.

Concurrent counter updates to one key can share a decision when each request
contains one non-upserting transform with a top-level `$inc` and optionally
other top-level `$inc` or `$set` operations. The queue retains each transform
in arrival order. Storage resolves each against the previous result and
publishes one final document revision and index update for the batch. There
is no separately observable intermediate revision for those concurrent calls.
A conflicting insert, delete, or ineligible transform stops collection.
Identified requests, fenced worker commands and requests that wait for index
visibility run separately. The queue uses the earliest deadline and never
replays an uncertain batch as individual requests.
[Queue and ordering tests](../../pkg/antfly/src/data/quepaxa_table.zig) ·
[Storage coalescing](../../BATCH.md#intra-batch-semantics) ·
[Named full-text workload](../../bench/consensus/README.md#indexed-document-lifecycles)

The shared public recovery workload verifies a named full-text index and its
search results after cold Raft and QuePaxa metadata and data quorum restarts.
Both engines create the index on populated data before the fault. The hot
standby fixture seeds the index through a checkpoint and runs the same search
assertions after promotion, including removal of a deleted document.
The QuePaxa case withholds a successful identified document write reply before
creating the index. After a later update and both cold restarts, each surviving
gateway returns the original public receipt and rejects a changed payload with
the same key. The document and index still reflect the later update.
[Quorum recovery tests](../../e2e/antfly/test_replication_recovery.py) ·
[Standby promotion tests](../../e2e/antfly/test_standby.py)

The partial backup tests keep the backup ID through a cold metadata restart
and issue the retry through a different data gateway. Both engines publish
one complete manifest for each of the native and portable formats. A separate
test kills the restore coordinator, waits for a surviving voter to finish the
same job under a higher attempt number, and compares the public job list to
the individual job while the original coordinator remains offline.

Distributed restore jobs run on metadata voters. Send restore admission
and status requests to the metadata API even when a data gateway produced
the backup. Keep the same idempotency key when following a worker change.
Both engines use committed store reports, schema progress, restore progress
and job changes to wake waiting work. An indexed owner receipt signals
progress only when it advances the plan. Replaying that receipt leaves the
wait unchanged. A wakeup does not grant authority or reset failure backoff.
[Hosted QuePaxa catalog](../../pkg/antfly/src/metadata/quepaxa_hosted_catalog.zig) ·
[Restore job scheduling](../../pkg/antfly/src/api/restore_jobs.zig)

A QuePaxa mixed native restore in the 108-scenario matrix remained
running after coordinator loss. An independent rerun passed. A dispatch
audit identified a failure window between dequeue and authority capture.
If a cooperative continuation still matches the durable attempt, the
worker now retains the permit across backoff. Once consumed, that permit
cannot authorize recovery with an unknown attempt ID. Three repetitions
of the native and portable crash cases passed on both engines (12 cases)
on stripped Debug build `9e1e03049d78b6a5b9fdb61f35faf7d838c2b8b40cf8be0351a83ba647b4cb08`.
The original timeout lacked a trace proving that this window caused it.

The [tenant recovery scenarios](../../e2e/antfly/test_tenant_failover.py)
restore portable and native backups into a new cluster. They check that
protected rows stay unavailable through a data restart until the original
policy is installed. Reissuing selected grants must leave withdrawn tenants
without access. These scenarios use the same engine at both ends.

The QuePaxa replacement scenario tests a cold majority consisting of
the replacement voter and one surviving voter. With the other survivor
offline, the replacement must serve the original tenant's rows and deny
an ungranted tenant before the full group rejoins.

The distributed backup tests update, insert, and delete indexed documents
after capturing a three-shard backup. After a cold restart, Raft and QuePaxa
restore the checkpoint's rows and full-text results on every gateway. A
five-voter QuePaxa case applies the same assertions to an overwrite restore.
The populated standby seed test verifies rows from the checkpoint before
connecting upstream, then verifies the replayed rows and index after restart
and fenced promotion.
[Distributed backup tests](../../e2e/antfly/test_backup_restore.py) ·
[Populated standby seed test](../../e2e/antfly/test_standby_empty_bootstrap.py)

The shared schema lifecycle suite recovers the original rewrite job, replacement
shard, updated row, and catalog receipt after cold metadata and data restarts.
It passes with Raft throughout, QuePaxa throughout, and QuePaxa metadata with
Raft data. Mixed-backend hidden placement checks the exact restore plan and
requires all metadata voters to support its decoder before first use. If the
replacement shard already has a newer schema on restart, QuePaxa verifies the
exact published restore on the existing root without reconciling its schema and
index definitions to the original plan.

The shared six-shard test recovers from coordinator loss and a dropped
publication reply.
It checks that an acknowledged concurrent update is retained and that the
replacement shards rebuild generated values and enforce uniqueness, foreign
keys, and cascading deletes. QuePaxa orders donor mutations through the signed shard
work route. The data shard checks the committed assignment, and the metadata
quorum checks the requested action against the exact rewrite scope, current
restore worker, donor placement, and durable phase. The donor refuses reads
without a quorum and a replacement worker recovers the same proof after a cold
restart.
[Schema lifecycle tests](../../e2e/antfly/test_system_catalog.py) ·
[Dependency cohort recovery tests](../../e2e/antfly/test_relational_integrity_recovery.py)

## Verification

Run the protocol, recovery and transport checks in stripped Debug from `zig/`.
The [encrypted replica and index scenarios](../../ENCRYPTION.md) use supplied
vectors and HTTP embedding fixtures, so their server build can omit local
inference. Keep both flags on the Antfly build for repeatable comparisons.

```sh
zig build quepaxa-test quepaxa-wal-test quepaxa-http-test \
  raft-metadata-snapshot-compat-test quepaxa-process-test \
  quepaxa-successor-reconciliation-test -Dstrip=true -Dlocal-inference=false
zig build antfly -Dstrip=true -Dlocal-inference=false -j1
make tla-check-quepaxa-round tla-check-quepaxa-read tla-check-quepaxa-owner tla-check-quepaxa-placement tla-check-quepaxa-application tla-check-quepaxa-result tla-check-quepaxa-membership
```

The separate migration experiments use `zig build quepaxa-raft-handoff-test -Doptimize=ReleaseSafe -Dstrip=true` and `make tla-check-quepaxa-raft-handoff`.

The library also builds independently with `zig build test -Dstrip=true` from
this directory. Run the comparison from `zig/` with
`zig build shard-consensus-bench -Doptimize=ReleaseFast -Dstrip=true`.
The [comparison and methodology](../../bench/consensus/README.md) describe
the seeded three-replica schedules and their timing assumptions.
