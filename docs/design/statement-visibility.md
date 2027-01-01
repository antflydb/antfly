# Statement visibility and replay coverage

Design target for [#2172](https://github.com/antflydb/antfly/issues/2172)
on main. Track deployment and evidence in the
[release checklist](published-search-reads.md). On main, Raft and QuePaxa use
one visibility protocol for distributed document tables. Lite retains
its existing file format and native single-statement reads.

## Initialization and recovery

CREATE reserves the table identity and writes a durable initialization
key in the same metadata transaction. The key survives PREPARE, owner
changes and metadata snapshots. The final transaction publishes the
verified timeline, records the receipt and removes the key. A new
coordinator resumes the bounded initialization queue and any pending
split or merge steps from their durable records.
No table scan, name-based enrollment, read-triggered metadata write or
inference from unrelated local counters is permitted.

An eligible distributed table cannot serve while initialization is
pending. Missing work, conflicting placement and incomplete decoder or
ownership evidence fail closed. The owner registration authenticates a
physical storage root. The table reservation is mandatory. The same
executable handles both initial creation and recovery. Rollback to a decoder unable to verify the
persisted protocol is unsupported.

A replicated document CREATE requires a generation fence and a timeline
reservation. Apply checks the same invariant for new tables submitted
through the system catalog, raw upsert and extension commands. DROP
attests to the exact range membership with a fixed-size digest and count.
The retired unfenced CREATE and explicit-list DROP encodings are invalid.
Storage and schema determine this requirement. A document table owned by
the memory service or a SQL principal has the same visibility rules as
any other document table. A new memory binding waits for write readiness
before initializing its control row. Relational storage, persisted SQL
relations, materialized SQL views and object storage use their native
visibility rules. Standalone databases keep their existing ownership.

Admission waits until the initial timeline is installed before starting
a split. Replicated apply also rejects an obsolete split plan that arrives
during initialization. Bootstrap placement and recovery of an admitted
split must still progress. A restore or schema rewrite reserves the fresh
identity for every replacement document table before any owner work.
This includes document dependencies of a SQL rewrite. The predecessor
keeps its old identity and the full reservation shares the catalog
incarnation checked at admission.

Linked Raft WAL storage dispatches ordered work through bounded workers.
The Raft driver still owns placement installation and snapshots. File-image
hosts and QuePaxa retain their storage-specific application contracts.

## Qualification controls

`-Dstatement-terminal-trace=true` enables diagnostics. Tests that pause
storage or suppress transaction delivery must also pass
`-Dstatement-test-faults=true`. Fault injection requires tracing. Only use
fault-enabled binaries on isolated fixtures. Build release and performance
controls without injection. The disabled benchmark arm uses a separate
pre-cutover revision documented in the release checklist.

## Decision and evidence

Move the proof of visibility to commit and replay. A new coordinator must
be able to read a previously unseen cut from the participants alone.

| Question | Finding and decision |
| --- | --- |
| Can we use the existing commit version? | No. Embedded `api/table_writes.zig:nextTxnTimestamp` uses realtime for recovery age. Main's `api/transaction_contract.zig:commitVersion` and the v0.3.x table write paths derive begin plus one. Starts can collide and decisions can reorder. Preserve these fields for recovery. |
| Can both write paths share an order? | Use the same range-local admission rule on fast Raft commits and distributed prepares. Reuse the durable decision in `antfly/src/api/distributed_txn.zig`. Only participating ranges exchange bounds. |
| Which history can we read? | Today the storage APIs retain exact pins. Advertise disjoint points first. Widen only with proof of unchanged visibility or complete version reconstruction. |
| What advances safety? | Replicated admission floors, applied prefixes, resolved transactions and gap-free replay. A leader's wall clock, a local replay high-water mark or a decision ACK alone is insufficient. |
| Must queries write metadata? | No. Owners advance floors on writes and idle heartbeats. Read admission inspects existing state and takes bounded native references. Explicitly requested retained snapshots have their own lifetime. |

Data owners establish distributed document visibility at commit and
apply. A new coordinator needs the descriptor and current owner proofs.
No remembered combination of local revisions or read-triggered metadata
write can establish this proof. Missing or foreign lineage fails admission.
Only the separately built historical control measures the previous path.

## Mutation admission and execution

The write counterpart of a statement transaction is one authorized mutation
plan. A caller supplies an authenticated principal, target, original effects
and requested durability. This contract applies to single-primary storage,
including [hot standby](local-replication-boundary.md#client-retries-and-promotion),
and to distributed document groups.

The API selects a participant plan from one authoritative routing cut.
Every participating table keeps its name and ID, including tables used only
for a version predicate. Only a source with row or edge effects enrolls a
DAG authority. Coalesce logical aliases by physical table before acquiring
a route. Collect the complete source and guard group set before discovering
authorities once per table. A prebound authority roster skips discovery.
Keep the strongest commit requirement and reject conflicting credentials,
owners or signed manifests. Ordinary and registry transactions use the same
row, edge, predicate and integrity routing. An edge follows its producing
document. Keep the first-enlistment order of each durable format.

After reading any earlier decision, compare the measured
cohort with that plan before BEGIN. An identified source can enlist remote
voters, but every writer must still match both the reserved table and group.

The constraint plan in `api/mutation_constraints.zig` owns reservation
recovery, rejection and the meaning of a terminal receipt. A successful
no-op when closing a reservation tells us only that a decision already
exists. Read that decision in the same metadata incarnation and check the
principal, database and request fingerprint. Report an unknown outcome if
the receipt cannot be established. Only a new removal decision or its
zero-participant receipt proves that the index was removed.

The prepared coordinator validates publication eligibility for every
stateless plan before sealing the roster. A reservation stays in the
catalog incarnation in which the request was first observed. A competing
admission there can win while PREPARE is in flight. Once a caller selects
a pending job, only that admission's receipt can settle its delivery.

An operation ID locates a row. The caller supplies the sealed decision
owner, which binds the catalog incarnation, operation ID, admission digest
and expiry. The digest covers the original plan and participant roster.
Every recovery pass compares that owner before native retirement, vote
collection, expiry, automatic commit or participant delivery. Reusing a
key must leave the successor untouched. Generated uploads rebuild the
cohort from the same observation that selected the owner. Resuming an
existing upload can only read its admission. A missing job cannot be
recreated by that worker. A conditional rejection requires the original
undecided preparation at its observed revision.

The foreground worker and the recovery driver may both advance a decided
job. If a compare-and-set loses, the caller can resume at a strictly
newer durable revision of the same admission. It keeps the winning commit
version, verifies any decision it already saw and sends only the remaining
participant work. A lost delivery reply can be ignored only when the
same decision certifies every missing participant in the relevant phase.
Retain any index repair outcome recorded by the winner. If no participant
replied, one read can check for a competing acknowledgement. A missing
job, an unchanged revision or a different owner cannot prove progress.
The original deadline and the per-pass work limit still apply.

A participant vote is an observation. If a connection closes before the
vote arrives, the observer may ask another voter on the captured route
under the original deadline. Validate the reply against the sealed
request. Stop on cancellation, invalid replies and TLS errors. Exhausting
the voters leaves the vote unknown. For a mutation, the same disconnect
can follow a successful write. Only proof of non-delivery or a confirmed
abort permits a new attempt.

A busy graph binding read can reacquire its owner and issue another
ReadIndex against the same catalog fence. Release the route and forwarding
lane before waiting. All attempts share the original deadline, cancellation
and evidence byte limit. Only transport failures count against an endpoint.
An absent binding, stale fence or rejected constraint still stops admission.
The read loop cannot repeat PREPARE, submit a mutation or deliver a decision.

A lost handoff requires proof of retirement. For a SQL session, observe
the receipt again under the original seal and deadline. Use the outcome
and the acknowledgement from that same observation. A competing
handoff must never authorize submitting the command again.

For an anonymous stateless write, the caller may already hold proof of
the committed rows and requested index coverage when another worker
removes the operation. After all participant releases, use that exact
resolved decision, including any repair requirement, for the write
response. Only a successful handoff can return a retired record. An
initially missing row proves neither outcome. Identified writes still
require retirement or the original request receipt.

The storage owner provides a receipt at the applied prefix. For an
imported history the signed cut already covers the result. For a live
quorum log the reader checks scope, expiry, prefix coverage and the result
at the exact command position. Both use the same resolution policy. A
windowed identity ends with its retention window and never creates a
durable client marker.

A statement mutation attempt first prepares any new row effects outside
the proposal lock. It then checks the selected prefix, encodes the command
and calls the adapter once. Only failures before dispatch can invalidate
the observation. Raft installs a byte-specific permit under the existing
driver guard and records the waiter in the same critical section. QuePaxa
chooses conditionally at the sampled slot and releases the admission gate
before applying. Both confirm the effect after application.

Batch admission pins the published group while one storage read transaction
checks the protocol floor, split state, split outcome and both sides of
merge ownership. A concurrent append may publish a newer prefix. The
conditional proposal must still match its sampled predecessor. A live
point probe across these keys could combine states from different commits.
Store replacement therefore keeps its exclusion fence, and operations
that change topology still require a transition-ready watermark.

A local policy refusal after a receipt miss is provisional. QuePaxa
rechecks the applied prefix after releasing the routing guard. A mounted
replica can do that without reopening a stale storage descriptor. A
log-only replica uses its existing quorum repair barrier. If the prefix
changed, reconsider the receipt before returning any policy error.
Cancellation and the original deadline bound every attempt.

1. Check current authorization, role and target scope. The credential and
   shard qualify a public key. Freeze the logical request fingerprint before
   expanding transforms, assigning timestamps or preparing index inputs.
2. At an authoritative applied cut, compare that identity with durable
   history. A match replays the original outcome. A different payload is a
   conflict. A prior graph claim resumes its original registry operation.
   Missing evidence of completion requires a retry or an unknown outcome.
   Only a proven absence permits a new proposal.
3. For new work, collect constraint owners and participants from the same
   metadata view. A single ordinary range can use one ordered mutation.
   DAG, integrity, source and multi-range requirements use the corresponding
   authoritative owners. Preserve the frozen participant set through recovery.
4. Recheck the route, schema, owner and predecessor under conditional
   submission. If they changed before dispatch, discard the plan. An
   ambiguous acknowledgement requires receipt recovery. The HTTP layer
   cannot turn an error into a second proposal or a different transaction.
5. Record the outcome with the ordered effects. A durable decision can
   precede participant resolution and index coverage. A caller requesting
   full index visibility still waits for that coverage. Recovery can advance
   bookkeeping without applying the same logical effects a second time.

The database owns these decisions in the embedded mutation admission policy,
the table write planner and the transaction executor. A replication adapter
supplies authoritative history, an applied barrier, conditional ordering and
completion. Raft proves a term, group incarnation and applied prefix.
QuePaxa proves a configuration and quorum prefix. A change of leader cannot
authorize a new command using a stale proof of absence. Windowed keys stay
bound to their issuing history. They cannot silently become registry keys.

### One submission and one result

A coordinated constraint and a row mutation may race for the same client
key. The planner sends one intent through the routed batch interface.
The owner answers with the actual claim from the ordered prefix. A request
for a reservation can recover a completed increment. A request for rows can
recover a reservation after a DAG disappears. Only a row claim proves row
success. A reservation requires the original registry decision. An absent
response, an unrecognized claim or an ambiguous outcome cannot authorize
another submission. Authenticated peers forward the original identity and
intent on the identified batch route and propagate the confirmed claim.
Windowed identities keep their explicit shard scope.

Both protocols bind the original row bytes before preparation, look up
durable history at the applied predecessor and validate new work under
their submission fence. The statement encoder uses that cut to replay a
claim or build one ordered command. Only new row effects require freezing
the transforms. A returning Raft group also consults the verified owner
of the prior prefix for the same logical key. The handoff permit and
incarnation fence still apply to the first new proposal. Return history
cannot authorize a different command or a new durable identity.

A preparation failure also depends on the observed prefix. Suppose two
copies see no receipt for a conditional increment. The first command
reaches storage before the second evaluates its condition. The duplicate
now sees a version conflict. Before exposing that rejection, Raft checks
the original mount, applied and committed positions and the absence of an
accepted suffix. QuePaxa rechecks its applied quorum prefix. If the cut
changed, observe history again under the same deadline. Never use this
rule to redispatch an ambiguous proposal.

Validate current access, route and key ownership on every attempt. Check
the primary document schema and new constraint requirements **after**
establishing receipt absence. An acknowledged insert must replay after a
schema change. A new invalid insert consumes neither an id nor a graph
reservation. The writer declares whether it can make this check at the
authoritative owner. Ingress keeps extension and access checks.

Read dependencies are participants too. A guarded read on a graph table
and an update to a second table require a predicate vote on the first
and a row vote on the second. Only changed graph sources enlist graph
authority. Bind the exact predicates into the ordered PREPARE body
and retain their read guards through transaction resolution. A read-only
participant produces no enrichment packet. Validate the version and
digest fields before ordering. Reject hidden write effects or a
substituted read set. The storage boundary checks the same rule for both
literal and frozen row stamps. Only a participant vote can have predicates,
including a predicate on a different key than the deleted document.

After an abort the decision, phase, reason and participant remain authoritative.
A version lookup can add diagnostics within the original request budget.
Version zero means an observed absence. On a failed lookup, leave the
current version unknown and return the conflict. An ambiguous predicate
failure must never attribute the result to an arbitrary key.
For an identified graph operation, both fresh planning and recovered
manifests require exactly one source on the claimed group and one table
across source and authority votes.

The catalog planner and the conditional owner check use
`Constraints.routed` on the request and their own route. Only the planner
constructs the participant set. An owner that observes a changed route
rejects the incompatible intent before dispatch. The ordered participant
format still names the authority that must validate its effects. Adding
a constraint that needs a new durable vote also requires defining how
to validate and recover that vote.

For a time-limited key the authoritative history is the issuing quorum
log. Both local and forwarded writes use the same stamped statement
admission. Check group, incarnation, expiry and the original fingerprint
against the recovered prefix before freezing rows. Recheck the prefix
and configuration atomically when ordering the command. The log owns
the result for its retry window. Applying this stamp creates no permanent
client marker and cannot reserve graph authority.

A mounted primary can follow already applied entries in the same
QuePaxa group. On proven absence of a durable client marker, check the
issuing log through the recovered prefix. Never substitute log history
for an unavailable, pending or rejected primary result. Validate the
current restore namespace, route and key ownership before returning any
replay or payload conflict. An older durable request can replay after
the baseline even if the table schema has since changed.

### Return to Raft

A slot-bound nonce, windowed key and durable request can all have the
same numeric ID. Export only durable commands into the destination's
request namespace. Bind the ordered positions, values and outcomes of
the other commands to the return plan. Every voter checks the complete
prefix and the outcomes against its own application journal. A conflicting
voter cannot authorize the image. An old nonempty return authorization
cannot establish the class of its exported requests on remount. Reject
it and require a newly verified return. Empty plans remain compatible.
This pre-release cutover is confined to distributed returns.

A historical graph replay can use an old physical owner only for the
exact applied receipt. An incomplete proof must not authorize serving
traffic. A split can drain a metadata-owned transaction without a native
ordinal only after the exact participant roster has acknowledged the
durable terminal decision. A historical reset must still reject state
that would orphan a retained decision.

### Index activation and owner handoff

Validate the catalog incarnation, schema, index definition and the
entire table topology before publishing a reconciliation result, including
a terminal failure. A node working on its own replicas waits only for
those replicas. A dispatcher waits for the groups it dispatched. A
placement change on the same node still requires a new replica check.

An acknowledgement establishes the target identity for its group. It
can also carry evidence of a serving generation. A cached row with the
same index name and generation cannot supply missing serving evidence
from a replacement owner. An exact live observation from outside the
local group set can update its own status, but cannot complete the local
handoff. Reject old observations on either side of a placement change.
A failed target stays visible across retries of that target. A change in
desired identity, including a drop, starts with its own outcome.

## Replication conformance

The [shared workload](../../zig/e2e/antfly/test_replication_conformance.py)
uses the public HTTP interface. The fixture starts a database, discovers
the real shard group, waits for a writable authority and drives recovery.
The assertions belong to the workload. Every backend must pass each row.

| Contract | Observable result |
| --- | --- |
| Acknowledged increment and lost response | Two keys produce two increments. Replaying either key returns its original response without changing the document version. Changing its payload returns 409. |
| Independent increments | Two waves of 16 callers send one increment each, first through one gateway and then through all serving gateways. The count, sum of distinct powers of two and exact version must survive recovery. |
| Simultaneous retries | Two open HTTP requests race to apply one increment. Both report the original result. A conflicting retry fails, and the exact row version survives recovery. |
| Constraint change | A committed key retains its result. A fresh key obeys the current schema and admission rules. |
| Concurrent statement | A sorted page, projected fields, full aggregation and page aggregation all come from the same replacement. Every successful full-index replacement becomes visible. |

The concurrent workload uses separate connections and, on distributed
deployments, separate gateways. Each connection sends all but the last byte
of its request before either body can finish. The assertion covers competing
clients even when the database correctly serializes execution internally.

For standalone recovery, reopen the local files. For hot standby, verify
remote apply, restart the standby and promote it with a verified fence.
For both consensus protocols, restart a majority without the original
serving voter. A backend that cannot install a DAG must reject that DDL
explicitly and preserve the same receipt contract. Only a backend with
DAG support must also reject a new cyclic edge after activation.

Use the same public assertions on fresh Raft and QuePaxa groups. Discard
the reply to an increment, install a DAG, retry from a different voter,
then retry a changed payload. Repeat with a DAG mutation and a rejected
cycle, remove the DAG, restart both majorities and read the final rows.
Split and merge tests must move ownership between proposal and recovery.
The [checklist](published-search-reads.md) records outstanding coverage.

## Write protocol

1. Track a persistent logical clock and closed-through floor per range
   incarnation. Order logical instants lexicographically by physical tick
   and logical counter with checked overflow. Equal instants on disjoint
   ranges form one visibility boundary. Use transaction IDs for identity.
   Import causal dependencies and prior session floors. Independent local
   sequences are never compared. This provides snapshot visibility without
   claiming external real-time ordering.
2. Serialize proposal admission with floor advancement in the Raft state
   machine. A single-range write chooses an instant strictly above its
   dependencies, last assignment and floor. Validate at apply, rejecting
   or reproposing stale assignments before success. Atomically persist
   versions, tombstones, identity changes and replay input with that instant.
   Include transforms, direct batches, background writes and schema changes.
3. Multi-range prepare reserves keys and durably records each participant's
   earliest legal instant before voting. The coordinator takes the maximum
   of all votes and dependencies, records one immutable decision with that
   instant and participant set, then resolves everywhere idempotently.
   Preserve conflict ordering through resolution. A late resolution can
   install an older reserved version. A close cannot invalidate a vote.
   Never advance past an unresolved lower bound until resolution is applied.
   A lost response requires decision recovery, never timestamp reassignment.
4. A replicated close through C bars new reservations and writes at or
   below C. Replicas require the corresponding applied Raft position.
   The exclusive visibility upper is the lesser of successor(C) and the
   earliest unresolved reservation, also capped by incomplete apply work.
   A durable decision waiting on local installation still counts as debt.
   Retain the highest contiguous completed prefix even when replay processes
   events out of order. Idle owners close periodically without query traffic.
5. Snapshot, restore, leader transfer and splits carry floors, unresolved
   votes, lineage, retention bounds and replay positions. Fence stale leaders.
   Merge only after reconciling all parent debts and proving complete key
   coverage. Replacement owners catch up before advertising readiness.
   Revalidate placement and schema on admission. Retry the whole acquisition
   on mismatch. Never splice a new owner into an executing statement.

### Transactions spanning document tables

The transaction keeps a single logical decision across all participants.
A single-table roster uses its owner table name and the ordered group IDs.
For a batch across tables the roster binds each group to the lineage
derived from its physical table ID, catalog incarnation and activation
epoch. Only a complete roster from the same authoritative catalog
generation can enter BEGIN. Each receiving owner verifies its own slot.

Batch admission uses one authoritative view of all tables under the
original deadline when choosing a graph coordinator. A cached route
can still show a pending second table, or miss a graph added after
activation. A child of a pinned catalog cannot refresh independently.
A mounted timeline proves support for producer-labelled BEGIN and
PREPARE through its installation barrier. Omit the separate producer
version probe for that roster. Each owner still checks placement,
catalog identity and the mounted decoder before admitting a command.

Commands, participant probes and compact retirement receipts carry the
same ordered membership through failover. Replay reconstructs the exact
roster without reading mutable catalog names. For delivery a new coordinator
selects current physical names and fences from one routing generation.
An absent participant can establish purge only at its original lineage.
Changing leaders preserves authority. A restore with a new lineage cannot
complete or discard a previous transaction. A read-only recovery probe
divides its remaining budget across eligible QuePaxa voters. A stalled
endpoint cannot consume the entire window when other voters can serve.
A timeout never licenses resubmission of an ambiguous mutation.

A one-table receipt only describes one table. Cross-table proposals wait
for participant application and take the ordinary seal and retirement path.
Indexed writes wait for each required projection after delivery. Recovery
uses the original durable decision and rechecks each destination before
delivery. A missing BEGIN permits only an abort certified by the coordinator.

The append path binds the collected votes to the participant roster already
held by the writer. It compares that binding again before copying the groups
and lineages into the command. Only a missing participant needs the full
abort roster in the proposal plan. A replacement reads durable roster data
without the original writer's in-memory binding.

If a QuePaxa mount moves, a local leader hint cannot stand in for a vote.
Consult the current serving members under the original route fence,
deadline and cancellation signal. A partial or mixed roster cannot certify
membership. Only a refused admission or a conditional proposal known to
have lost its slot permits the next candidate to try BEGIN. After an
uncertain dispatch, resolve the original identity before attempting a new
write. Resolution installs commit observers before writing visibility,
receipt or outbox data so all evidence and the postimage commit together.

### SQL locks on replicated document tables

Once a range has a statement timeline, an SQL lock operation occupies
a metadata position in that timeline. It carries no document timestamp.
The accepting owner checks the authority for the current table, range,
catalog incarnation, topology and timeline. Raft binds admission to its
current leadership. QuePaxa binds it to the observed prefix and checks
authority again if that prefix changes before dispatch.

A successful apply persists the lock ledger, any document revision
reservation, the ordered receipt and the statement head atomically.
A deterministic lock refusal advances the position with its exact
recorded outcome. Neither outcome changes the row clock or the closed
read frontier. Replay uses the committed admission time and returns the
recorded refusal even if the owner has since changed. Storage failures
leave the command pending.

A failed QuePaxa quorum read before proposal is an availability error.
After dispatch, loss of a response can leave an unknown outcome. Clients
must reconcile that command before trying to issue another one.

### Decisions owned by the prepared transaction registry

A transaction can include a document owner, a graph authority and a
catalog participant. The metadata registry owns this decision. It uses the
same range reservations and statement head as a single-table write. There
is no extra generation for reading the graph. The registry identifies the
transaction using the metadata incarnation, immutable manifest and exact
decision owner. A replication-source permit has its own protocol and
cannot enter through ordinary document admission.

BEGIN establishes the owner. PREPARE writes the participant's reservation
with its intents, including an authority vote without row writes. The
coordinator collects one durable reservation per timeline participant in
manifest order. The metadata compare-and-swap checks coverage and records
the latest vote as the common logical time. A missing vote leaves the
cohort unprepared. Lock handoff and a replacement coordinator must use
that same assignment. The external commit version and a graph preview's
version serve different purposes and can both differ from the logical time.

COMMIT advances the statement head with the row and graph effects. ABORT
removes the reservation or fences an unstarted participant. A participant
checks its installed root, namespace and decision owner before applying
either. An acknowledgment or receipt release must prove the same member
and terminal state. Duplicate delivery checks the durable outcome before
relying on any source packet that may already have been reclaimed.

During DAG activation the index can first be opened only after the
source fence and activation certificate are installed. Decode each
ordered effect before requesting graph readers. The isolated control
records that create the certificate can run without the new index.
A native participant decision contains the outcome and votes. Materialize
or discard its durable intents under the prepared graph definitions.
Storage validates the required generations and definition digests. The
decision still invalidates speculative row projections. Requiring a DAG
declared after PREPARE would make the decision wait for certification
while certification waits for that decision to remove its intents.

New votes, row postimages, registry resolutions, receipt release and
merge pages require the applicable catalog. The metadata registry
holds the participant tables against definition changes until handoff.
Its resolutions can also carry DAG effects. A rejected mutation must
leave an ordered rejection proof before apply advances past it.

## Replicated storage owner boundary

A prepared range identifies both a physical root and its logical namespace.
While holding the descriptor lease, sample the binding for the drain plan.
Apply the ordered baseline only to that planned domain and predecessor.
Sign the resulting installed baseline. Inspection and progress probes are
read-only and cannot substitute for this installation receipt. Preserve
the full 128 bits of each logical instant across the kernel boundary.

A nonblocking owner probe can miss its apply turn. Treat that as
contention and resample before submission. An absent durable baseline
is a distinct failure. Never construct a new baseline or submit an
abort based on a missed sample. A local response callback belongs to
the proposing process and cannot enter replicated effect validation.

Literal distributed PREPARE votes use a one-second physical tick. Each
owner takes the later of that tick and the successor of its dependency,
last assignment and closed floor. This keeps a run of dependent writes
on successive logical counters. Single-range row stamps, expiration
clocks, decision recovery and replay of older votes keep their original
times. Wall-clock ordering across independent ranges is outside this
contract.

An idle sibling that already needs a close for a new decision can cover
more counters with the same proposal. On the first exact dispatch, when
the owner has no later open assignment, it can close through counter
65,535 at the decision's own physical tick. Use this ceiling only if it
exceeds the decision and is strictly below the frozen clock sample.
A decision above that counter stays exact. This fixed ceiling cannot
ratchet with each write or carry into another physical tick. A formerly
idle range joining the next write can still propose a logical successor
reachable by a stationary peer at that tick. The schedule credits only
the actual decision. A retry or a periodic sample never depends on the
extension. The ordinary receipt and unresolved-vote checks still apply.
No close is submitted solely to extend coverage.

An idle-close dispatch can reuse an authoritative routing snapshot for
consecutive ranges of one table. Drop it on a table change or dispatch
exit. Only the route lookup is shared. Each close requires fresh local
evidence, write admission, placement validation and a matching Raft prefix.
Finish the sweep before revisiting a contended range. A missed append
window shortens the next idle pause without involving a query coordinator.

A local append can disappear on leader transfer. Keep the highest reachable
logical instant per scheduling slot separate from the pending maximum.
For example, at a stationary physical tick P a future decision at P+1
must leave a decision at (P, 1) runnable. The sweep freezes its target
before the first range, retains the future hint, and rechecks existing
progress on each visit. A sampled pass also honors each owner's later
assignment. A follower waits for ordinary maintenance instead of polling
the same leader. A cold worker can recover a scheduling bound from an
installed participant's last assignment during a sweep. Previously visited
siblings see it on the next pass. These fixed-size hints grant no read or
write authority. Each owner must still prove its current route, mount,
admission and completed prefix. Unresolved votes still cap visibility.

A new leader can own none of the ranges that applied a decision.
Normally the next clock sample covers earlier logical counters. If the
rounded periodic clock stops or moves backward, the close worker samples
the committed row time of each range of a distributed table, including
remote placements. A volume of ordinary notifications cannot start
these probes. Each visit has its own bounded sampling budget, even
after slow route discovery. A failed sample waits for a later periodic
pass. The QuePaxa target rotates across eligible voters on each pass.
Each scheduling slot keeps its greatest eligible observation and the
greatest logical suffix at the nearest future tick. Recheck both at the
next physical sample. This handles a voter that reports a high tick only
when the local clock is low, even after a much higher local reservation.
An observation ahead of local time cannot trigger a proposal by itself.

A local sample tries the resident owner registry once and checks the
mount under the apply fence. A busy registry defers the sample. Hosted
workers return the pin through the apply control lane to avoid closing
a retired database in the sampling callback. An authenticated peer
request carries the same table, timeline, route and deadline checks.
Cancellation is checked before borrowing and after the sampled read. Its receiver reads only its own
owner. It cannot forward, submit a close or acknowledge a write. The
native probe checks the applied receipt and returns the row lower bound
(`row_since`). A later prepare and abort can advance `last`, while a
heartbeat can advance `closed`. Neither changes the committed rows.
A discarded, late or stale sample cannot certify any reader. The next
sweep must still acquire and validate each range independently.

Keep the exact reader after retrying a displaced owner or aligning windows.
The planner may fall back to scanning that reader when a projection is
pending. Discarding the whole cut to seek acceleration can starve reads.

For row and idle-close entries, acquire the route and descriptor for the
log position independently of the command. Reject mixed legacy envelopes
at every decoder. Validate the stamp against the route again inside the
owner, then advance the primary receipt and timeline in the same commit.
An unavailable probe yields to the apply driver. After restart derive
progress from durable state and the matching applied receipt.

This interface is internal. Verify every member preserves these invariants
through append, projection, retry, terminal rejection, transaction decision,
split, standby and restore. A successful
owner test alone does not qualify a live data group.

## One read transaction

Each participant describes the logical times it can serve in a common
lineage and schema epoch. For dense history, [since, upper) includes since
and excludes upper. Since reflects reclamation. Upper is the first instant
without proven completeness. A retained point T covers [T, successor(T)).
Two pins with a gap never license reads inside it. One pin can cover an
unchanged span only if the owner proves no relevant mutation throughout.

Intersect these sets across primary rows, identities, schema, all ranges
and required operators. For dense sets choose the predecessor of the
minimum upper if it meets the maximum since and requested floor. For
sparse sets walk backward over gaps until every component contains the
same instant. Reject a missing participant or incomparable lineage.
Revalidate and pin that instant atomically at each owner before execution.
On a race release every reference and rediscover under the same deadline.
No apply lock spans execution. A slow reader can delay reclamation.

- **Visibility** fixes the rows and atomic batches at the chosen instant.
  Ranked, scoped, hybrid and aggregation-only plans share it through joins,
  statistics, highlighting, hydration and distributed reduction.
- **Coverage** describes how each operator answers at that instant.
  Accept a complete reader, a base plus complete bounded changes, or an exact
  scan of the pinned rows. Mask deletes and superseded identities, repair
  corpus statistics, merge pending vectors and subtract old temporal bucket
  contributions. A replacement or missing materialization cannot move the
  hourly histogram to a newer transaction. Reject unsupported partial plans.
- **Freshness** reports the observed opaque revision and lag separately.
  Published chooses the newest provable common view. At-least enforces a
  database-issued lower bound, releasing insufficient pins before waiting.
  A revision token owns no storage. Snapshot reuse checks expiry, scope,
  current permissions and retention budget. Recheck revocation before output.

### Revision floors across owner replacement

An activated statement issues an opaque minimum revision containing the
table identity, the Raft descriptor's timeline lineage and the selected
128-bit logical instant. The encoding checksum detects damage. It grants
no authority. Admission derives the required lineage independently from
the pinned metadata incarnation and table descriptor, then validates
every owner against it. A reader must reach the requested instant on
the common interval or release the entire cohort before bounded waiting.
Delivery checks the selected instant and lineage again.

Replica-local sequence domains remain useful for diagnostics and older
physical tokens. Never translate a local counter to another replica's
counter. A new leader on the same timeline can honor a logical floor
even when its storage identity differs. A restored or recreated history
must reject a foreign lineage. Idle closes may advance the logical floor
without changing any row. Clients must not compare token bytes for data
equality. No reader or coordinator history is retained by this token.


Lite retains a checkpoint and redo boundary. LSM retains mutable visibility,
memtables and runs. Lake retains manifest, objects and WAL boundary. Text
and vector readers retain compatible immutable segments, graphs and masks.
Charge shared resources once, including obsolete files and compaction debt.
Coalesce replay targets, retain a usable predecessor during replacement and
release on cancellation, timeout or last reference. Sparse points alone
may have empty intersection even on healthy shards. Before activation,
prove overlapping retention under skew or provide exact reconstruction.

### First-page failure and durable cursor ownership

A partially captured join can hold both apply fences and retained
cursors. On failure, release local ownership and prioritize remote
apply fences before spending the remaining cleanup allowance on
immutable readers. Share that allowance across all relations and
partially opened aliases. Dispose every local handle even if the
remote lease must expire. No remote cleanup path may extend an apply
fence or require successful memory allocation during cancellation.

An ordinary statement releases its native readers on unwind. A sorted
first page can also create a durable continuation before reranking or
final authorization. The following ownership protocol is required before
that path qualifies for release.

1. Track every newly minted descriptor at the outer operation, including
   all composed leaves. Record the original namespace, physical generation
   ID and expiry per range before dispatch. Exclude borrowed tokens.
2. At the last authorization check, transfer only the tokens selected
   for delivery. Treat uncertain delivery as exposure. Preserve those
   generations through expiry, including after transport failure.
3. On failure before handoff, fence late publishers and reuse. Under
   the namespace guard, check aliases and active readers before retiring
   a physical generation. Equal expiry does not imply shared ownership.
   Object storage requires conditional retirement of the exact manifest.
4. Reclaim within a separate cleanup budget. Compare the inventory and
   expiry when releasing the matching ledger entry. On uncertainty,
   preserve the charge and let bounded recovery finish after restart.

A one-slot test must admit an unrelated first page immediately after a
failed rerank, preserve an exposed cursor through another failure, and
deny a competing allocation while that cursor remains usable.

A retained file image and a statement can each start with a different
lock. An ordinary cursor producer must relinquish the query directory
and publication guards before waiting on a statement's primary fence.
After waking, it repeats discovery under the original deadline. A fenced
producer that encounters another publisher releases its attempt. It may
roll back only a directory created by that attempt. This lets a statement
seal, open or dispose of its own image while another producer is pending.

### Permission changes and field projection

A statement owns its data history. Each delivery still requires current
authorization. Bind authorization to the caller and the pinned logical
document before selecting output fields. For a row with a tenant field
and a display name, requesting the name alone must evaluate the tenant
predicate on the full logical row. Load primary columns and derived
fields through that same read transaction. Require the remote owner to
acknowledge the filter. If it cannot, withhold the row.

For continued reads, recheck the current grant on each request and at
the delivery boundary. Revocation invalidates reuse even if the snapshot
remains readable. Do not renew a permission lease by reissuing a revision
token or reloading the same historical row. A query that fails before
delivering a new cursor must release its own provisional references.
A failed continuation cannot invalidate a different caller's readers.

Each adapter that wraps a delivery must carry the caller's authorization
through to the consumer. At handoff, validate the remote owner first,
then the local caller. Only then may a native graph consumer, typed
row consumer or response writer receive results. A streamed grant can
expire after headers have been sent. Stop writing on denial, cancellation
or timeout, preserve the cause internally and close the incomplete stream.
Do not attempt another response on a partially delivered stream.

## Range persistence and activation boundary

GlobalReplayKind reserves each store-wide replay family in one enum.
Refused extraction keeps `0x5d`, context dependencies keep `0x5e` and the
distributed timeline uses `0x5f`. A timeline intent without a head blocks
recovery. Other families must never trigger that check, and context
replication must never claim timeline records. Recreate experimental
distributed fixtures written with either earlier draft timeline key.
Existing Lite stores require no conversion.

The timeline stores
one checksummed head per physical range incarnation, one vote keyed by
transaction ID and one ordered entry keyed by big-endian vote and ID.
Only unresolved transactions occupy the two vote indexes. An owner reads
the oldest reservation by seeking the ordered prefix in its native read
transaction. It checks the reverse mapping before using the result.
The range head binds the lineage, incarnation, last assignment, close,
close position, local ordered receipt, outstanding count and oldest
vote. Reject a mismatch between this minimum and the ordered index.
At 65,536 unresolved votes a range refuses another prepare. Qualify
backpressure and reclamation at that limit before release. Each physical
reader separately proves which versions it can serve. Never infer those
versions from the head.

The first PREPARE persists its vote in the batch that installs intents.
Resolution retires both keys in the batch that commits or aborts those
intents.
The decision may predate a subsequent close because its reservation
continues to cap visibility. Replaying the same ordered receipt is a
no-op at the dispatcher. A discontinuity with the previous timeline
receipt invalidates the range until recovery. A dropped acknowledgment
must never generate another decision time.

The participant stores the chosen logical instant with its terminal
record. Zero represents a recorded abort. Absence represents no evidence.
The value is checksummed with the transaction ID. A retry at a later log
position verifies the outcome and advances the ordered receipt without
reinstalling data or consuming a second reservation. Metadata cleanup
retires the outcome with the transaction. The sidecar answers a decision
recovery question only. It cannot certify a read frontier or substitute
for the coordinator's immutable roster and decision.

Use the same ordered entry and decision contract for every distributed
write. The coordinator sends the exact decision time to each participant.
Only a durable decision can recover a vote. No read can bootstrap a range.

An ordered acknowledgment or metadata cleanup advances the applied
position without changing logical time, reservations or close. Compute
the paired receipt and range head under the owner apply lock, then commit
them with the metadata change, including skipped cleanup or a missing
transaction. Reject a discontinuity. The protocol must authenticate
remote completion before accepting an ACK and fence stale retries after
metadata retirement.

### Installation and recovery after compaction

A pending preparation describes the logical cut and the currently selected
physical owners. The maintenance leader reloads that preparation by table
ID. A destination independently reads the preparation, derives the
post-activation routing epoch over all sorted ranges and verifies the
mounted primary identity. Its Raft leader observes the predecessor and
checks the decoder capabilities of every applying member. Recheck term,
mount, catalog revision, configuration and the exact applied prefix at
proposal. Discard the observation on a change. Keep metadata RPCs and
owner acquisition outside the Raft mutex.

An accepted proposal can outlive its caller. Recover its signed reply from
the applied route and the native installation receipt, even after the log
is pruned. The raw projection tracks the last required native effect
separately from the installed route. A later no-op can advance the applied
cursor without moving that effect. Reject a restored primary older than
the required effect. A missing route permits a first installation only
after checking the native owner for an existing timeline and transaction
debt. Storage errors must propagate.

### Ordered history and source controls

An installed shard orders history consumers, source plans, scope changes,
retirement and producer closure at the same physical prefix as rows.
The control keeps its typed inner protocol. Every stamped command
carries a physical route and a required catalog cut. The route binds the
mounted root, placement and document identity. The cut binds the catalog
revision, schema and index definitions used to prepare that command.
Schema and index edits advance the cut without replacing the shard.
Admission checks the live owner. Followers reject an older cut, a missing
projection or different definitions at the same revision. Replay applies
the recorded definitions to the verified route, even after further edits.
It never consults a newer catalog.
A legacy transaction resolver can change rows and cannot enter this path.

Raft installs a one-proposal permit after revalidating the current
leader, applied prefix and mount. QuePaxa checks the pinned generation,
membership, prefix and deadline before starting a proposal. A control
receipt names a chosen slot. A lost acknowledgment cannot supply that
receipt merely because a worker was dispatched. After selection, resolve
the existing slot before reporting the typed outcome.

The ordered worker writes the control result, physical receipt and
timeline predecessor in one storage transaction, even for a durable
rejection. The assignment clock, document visibility and unresolved
transactions stay unchanged. This permits asynchronous snapshot work
without letting a second group wait on the first group's storage.

### Ordered participant entries

BEGIN and PREPARE use the same fenced log position and owner as a row
commit. A participant command binds an ordered roster of unique Raft
groups to the table, the transaction and the operation. Derive participant
names from that roster on the receiver. Before proposing a reservation,
validate current-term leadership and the mounted owner, drain the log
suffix and check the assignment against durable progress. A follower
must reject a changed roster before staging the reservation or intents.

Keep private command bytes separate from the committed batch projection.
Raw split replay may run before native apply. It must never treat a vote
as a row. A commit needs an authoritative resolved image for projection,
including retries after native apply. Do not independently reconstruct
postimages from the proposal or replay a second ordinary write. On roots
with producer enforcement, replicated BEGIN and PREPARE must agree on
ordinary producer identity.

Transaction routing needs a single authoritative view of transition
records, timeline identity and sorted ranges. Remote owners must not
derive BEGIN or decision epochs from the diagnostic cache. A coordinator
may repeat a read-only observation of a busy peer under the same deadline.
After fanout it samples the local prefix again and discards the plan
if the participant, binding, owner, leadership, mount or catalog changed.
A newer applied prefix alone can carry the same immutable vote through
an idle close. The proposal gate validates that refreshed prefix again
at append. An ambiguous mutation response never licenses a fresh write.

A decision attempt may borrow the ordered range map to choose its
participants. Every Raft and QuePaxa receiver validates the assignment
both before reading storage and after the read. Only then does it confirm
the mount and applied prefix. A split can keep the old group ID while
moving the key to its successor. Discard that observation, release the
borrow and resolve the original transaction before any new attempt.
Never substitute a different group in a prepared roster.

The leader encodes a literal PREPARE outside the shared Raft mutex.
It validates duplicate keys and serializes borrowed immutable rows once
per attempt. Encoding grants no authority to append. Inside the lock,
the leader checks the exact prefix and current-term barrier, owner
digest, participant, transaction ID, row slices and negotiated envelope.
The buffer belongs to the attempt until a successful check transfers
it once. Cancellation or resampling frees any unconsumed buffer.

### Delivery and retirement

A linked runtime and its caller may assign different numbers to the same
Zig error. Use the checked callback boundary in both directions. The
producer validates the call contract and translates errors to stable
statuses. The receiver decodes into its own error set. A callback with
the local dispatcher can call its typed implementation directly. Carry
the producer's dispatcher when forwarding an existing callback and use
a local one when introducing a wrapper. API kernel ABI 62 covers
installation, participant reads, handoff, retirement, scheduling and
query delivery. Keep the API and data runtimes on compatible builds.

Map pre-dispatch mount failures to portable admission errors inside
the storage worker. A coordinator can rediscover a live voter only for
a known availability failure with time left on the original deadline.
An expired deadline, cancellation or a proposal without a receipt must
preserve its distinct outcome through the runtime callback and the
private HTTP response. Never assert that a decision was unproposed
based on a failed resolve or status request. A recovered coordinator
must consult the durable decision before acting on ambiguous delivery.

Forward a relative budget to the next process. Its receiver converts
the remaining time to its own monotonic clock and applies the earliest
local bound to owner discovery, proposal admission and visibility.
A synchronous callback may borrow the receiver's cancellation token.
Async work owns its own deadline and cannot retain that pointer. An
RPC timeout after dispatch leaves completion unknown. Reconcile the
transaction ID against durable state before resuming.

Treat an acknowledgement as a request to inspect durable state. Seal the
decision after every participant reports the matching roster, ordinal,
outcome and timestamp. Followers verify the coordinator seal before
retiring. The coordinator retires last. Cleanup on a follower preserves
a compact receipt bound to its storage identity so a replacement
coordinator can verify retirement after a lost reply. To reclaim that
receipt, first fence retries and verify the coordinator's exact retired
decision. Until all followers finish reclamation the coordinator must
retain the evidence. Absence never proves delivery or retirement.

After delivery, a duplicate cleanup hint may share an existing job only
when a durable recovery scan can find the work again. The job may have
already passed the decision or may disappear before dispatch. The seal
and participant receipts remain authoritative through process loss.
Do not defer participant delivery or the requested index barrier on
this basis. Capacity exhaustion, failed dispatch and owners without
recovery still require an explicit fallback.

A fully delivered timeline transaction may reuse its committed participant
on the projection pass. This optimization is local to the synchronous
caller. Keep the original delivery route in that call only and discard the
hint on forwarding. Admit the current decision descriptor normally. Check
the matching transaction, roster position, commit version and unretired
outcome against the current Raft prefix or mounted QuePaxa prefix. A
partial delivery, missing record or topology change still needs ordinary
confirmation or recovery. This path cannot decide or acknowledge a write.

Kernel owner ABI 157 returns the local journal sequence alongside a live
participant. Validate it in the same primary read and bind it to the
physical root. A lease change must preserve the root, the timeout and any
publication cut already captured for grouped enrichment. Without sequence
evidence, capture the current owner head once. A replacement root requires
a new observation. Never send a local replay position as a peer receipt
or a logical revision.

### Cold recovery and coverage

In the participant-coordinator protocol the durable BEGIN roster fixes
the participant order. The first participant coordinates. Validate all
vote identities against that roster in the transaction applying the
decision. Each must match the transaction, occur exactly once and carry a
valid instant. Verify the local vote against its reservation. The maximum
is the only acceptable commit time. Recover the terminal status,
logical instant, legacy version and ordered roster from one pinned
primary read. Only a trusted decision channel may propagate this value.
The storage hook does not authenticate network messages.

A coordinator can abort after BEGIN and before every participant votes.
Only a known pending record with no prepare and zero intent revision
may take the unprepared abort path. Persist its abort and receipt in
one transaction. Leave other reservations untouched. A prepared record
with a missing vote is inconsistent and cannot take this path. An
identical retry at a later position confirms the original outcome.

A recovery page distinguishes legacy rows, pending work, participants,
valid decisions and inconsistent evidence. Bind a terminal decision to
its owner, transaction ID, status, version, logical instant and ordered
roster. Recheck them under one native read before delivery. A terminal
abort has an explicit outcome with no commit time. Carry its durable
finalization timestamp separately from its zero commit version. Validate
the timestamp on page reread, duplicate replay and confirmation at a
later position so a retry cannot reset the retention clock. An absent outcome
cannot substitute for an abort. Follow the original authenticated
decision path through acknowledgment and retirement. Defer delivery
if the receiving executor cannot process logical decisions.

For the current primary root, keep the assignment clock separate from
the greatest committed row instant. The former orders proposals. The
latter bounds which versions the current image contains. Compute the
half-open primary interval from the pinned head and the same transaction's
verified debt index.

    since = max(baseline, all installed row commit instants)
    upper = min(successor(durable close), first unresolved vote or infinity)

A vote at 6 after a baseline at 1 and a close at 9 allows reads in
[1, 6). A new row at 8 empties this interval. A late decision at 7
cannot move the lower endpoint back from 8. Aborting the vote removes
its constraint without inventing a row change. The reader still needs
a compatible immutable index and identity mapping. An empty interval
requires older compatible history or bounded waiting. An ordinary
legacy participant with no clock proof still blocks admission.

### Contention during acquisition

Complete expensive owner admission before collecting the first native
fence. Once any fence is held a descriptor drain, registry collision
or busy cold-open slot must release the partial cohort before waiting.
Waiting for a writer can otherwise block that same writer on an earlier
shard. Keep the same deadline across retries. Never classify a timeout
as permission to omit a shard, skip a prepared transaction or return
an incompatible generation.

A failed attempt owns no pins. A queued peer may need different indexes
or bounds, so give it a turn before retrying the failed acquisition.
Distinguish contention on primary mutation and replay gates from durable
transaction debt at the native owner. Report lock and transaction causes
separately from coordinator queue delay. These signals diagnose admission.
A reader still needs a valid visibility interval on every participant.

A routed point descriptor belongs to a specific catalog generation.
After its TTL expires the coordinator still fetches the routes. It can
retain the generation and its point descriptors only if both responses
contained a matching authority and revision token and every compact
definition and range agrees. A synthesized token cannot extend a lease.
The comparison holds a reference outside the cache mutex. Publication
checks the invalidation ticket, pointer and deadline again. The owner
still samples live storage at admission.

### Independent capture after activation

The catalog fixes the lineage before contacting any owner. A bounded
set of workers admits, captures, pins and validates independent ranges.
Each releases its fence before claiming another range. Only immutable
readers survive that boundary. Join every worker before intersecting
the proven intervals and checking schema, namespace and revision floors.
On failure, drain in-flight captures and release all acquired references.
An absent or foreign window on an activated route is a hard failure.
The admission profile counts busy captures across all workers and records
the subset that could not establish a prefix. A busy pin, an owner
remount and a failed validation each have separate accounting.
Distinguish contention in the owner registry, a descriptor transition
and a cold-open reservation from failure to enter the primary or replay
gate. During pinning, distinguish a native miss from an applied prefix
that cannot cover the pinned cut. Gate samples are observational and
cannot grant a lease or replace a proof.

This path bypasses the table-wide capture queue. Keep overlapping fences
on legacy routes even if a participant unexpectedly returns a window.
A reader cannot choose independent acquisition based on a partial reply.

A displaced prefix or a busy range during independent capture can
retry that participant with a fresh admission while retaining earlier
immutable windows. Release its rejected reader, fence and unused remote
preparation before reusing the participant. Never retry a changed
lineage or a wrong owner as contention. Bound both attempts and total
elapsed time by the original admission budget.

Each worker services untouched ranges before retrying a busy one.
Park only the slot and its next eligible attempt time. Visits to other
ranges consume the cooldown. Once all slots have an owner, retry in
first-in, first-out order within each worker. A terminal failure stops
deferred work. Join in-flight attempts and release every completed pin,
including those after a gap in the original range order.
Attribute a range's cumulative attempt time only to its own captures.
Track queue delay and worker time separately. Operations on a sibling
range can hide a cooldown but do not belong to the retried range.

When the limiting shard cannot register an apply notification, recheck
its completed position once. A strictly newer position permits one
immediate attempt, even if it represents a non-row log entry. The new
reader still has to prove an interval. A repeated position, missing
prefix or regression keeps the original pacing. At the retry ceiling
allow an early wake to refresh just the changed ranges. Probe the
others at the deadline for the next full check. Replay lag, explicit
minimums and short deadlines retain authoritative checks.

An untouched range may have no visibility summary. Establish emptiness
through the pinned ordinal head and the absence of both primary and
identity keys in the same transaction. A missing summary by itself
cannot prove that materialized counts cover all visible documents.
A stale or ambiguous directory still needs an exact scan.

Decode the histogram plan once per owner capture. Use those same
requests for eligibility, predicate coverage and execution. A parsed
plan cannot override per-document authorization or exclusions.

Temporal reductions reuse those same pins. Workers claim their next
range when ready so one slow range cannot delay independent ranges in
a later batch. Keep one scratch arena per active reduction, bound copied
payload bytes before allocating and fold in keyspace order. A permission
or storage error takes precedence over a recoverable transfer decline.
A declined reduction may only scan rows from the same statement.
Before using maintained counts, resolve the time field, grouping keys,
filters and measures to the exact source paths read by the scan. The
configured algebraic name alone cannot establish equivalence. A predicate
on the JSON Pointer /event/ts can select the nested path event.ts, while
/event.ts selects one literal key. Unrepresentable selectors require
evaluation on pinned rows.
Flat scalar objects can supply borrowed columns for the current row.
Nested objects and escaped strings use the ordinary projection machinery.
A partial decode never enters an accumulator.

Resolve live ordinals through one read scope on the pinned primary.
Reset it after copying each page of ordinals. If the adapter lacks
reset support, close the scope at that boundary. An LSM prefix skip
can establish the next key from adjacent entries in the same snapshot
or leased block. Retain the normal lower-bound lookup across blocks,
for long suffixes and for mutable sources. Resolve duplicate keys and
tombstones through the same merge heap in either case.

For this schedule a wave is one dispatch and join. The tail CPU and
service times cover the last-finishing worker's entire sequence of ranges.
`longest_wave_last_shard` identifies its final range. Use `slowest_shard`
for the largest individual reduction including its initial queue wait.
CPU time across workers overlaps with elapsed time.

When windows do not intersect, keep compatible readers while recapturing
the lagging participants. If progress stops through the bounded backoff,
release the entire cohort before reacquiring. Retaining a healthy reader
can otherwise prevent catalog replacement or participant repair required
by another range. This happens before execution. A running operator can
never splice a newer reader into the statement.

### Temporal coverage on replicas

Give each runnable repair one turn. Inspect a bounded queue window,
then resume at the selected entry’s successor even when that entry
retains its place. A structural lease can interrupt the worker before
admission or during repair. Its final release wakes only the interrupted
generation. Preserve recent deliveries, removals and durable retry
deadlines. Charge failure backoff only for genuine failures. An
unrelated cancellation still requires independent error handling.

A replica that removes a local index retires its storage through the
same durable cleanup queue as any other catalog removal. Atomically
reserve the retired name at deletion and wake cleanup after leaving
the apply section. An idle startup worker cannot substitute for this
wake. Admission must respect the reservation until cleanup finalizes
it. Do not start resolver backfills or invalidate graph replacements
on behalf of a follower.

For scheduled repair of an unstaged owner, start the work slice after
the final descriptor check under group admission. Include both catalog
lookups in the outer deadline. Check cancellation and foreground demand
again before touching storage. A slow lookup must neither consume the
entire repair slice before it starts nor extend the operation deadline.

A replica without the maintenance assignment may rebuild an index only
from local committed data. Fixed schema-bound timestamp counts qualify
when every recipe is deterministic and local. A join, grouped recipe,
adaptive materialization or external dependency disqualifies the entire
index from that repair path. Preserve declarations when rederiving the
schema and validate their dependencies before replacing the live plan.

A physical owner may miss a catalog revision. Reconcile withdrawn
definitions before checking surviving recipes against the new schema.
Prepare all changed plans and their name maps before publishing any
of them. Exchange the validated set under catalog ownership and advance
the write-plan generation once. Failed validation keeps the previous
set intact.

An empty managed namespace can prove coverage while admission still
holds the primary visibility fence. Persist that proof in the generation
before clearing admission. A crash before the proof leaves activation
to the fenced repair worker. An ordinary index add or a caught-up
cursor alone cannot authorize a new projection.

Cold reopen may lose an in-memory pairing of primary rows and dense
postings. An unscoped standalone dense search with no timeline may use
a previously validated empty publication without reading any newer
primary state. The clean checkpoint, root-local validation, configuration,
generation and native zero-count snapshot must agree on the exact revision.
The minimum and lag limits still apply. Return the observed revision
and current target separately. This never advances replay or repairs
a corrupt artifact.

The threaded executor can apply document-only algebraic replay during a
statement capture when storage supplies snapshot isolation and atomic
batches. Each effect transaction commits the prior-fact removal, replacement
facts, cells and applied generation together. A separate worker callback
advances contiguous progress. An intermediate pin can therefore see the
effects before the checkpoint. Sample the worker before opening the
transaction. Validate its configuration, status and effect ceiling on the
pinned root. Correct a bounded gap only when both journal changes and
before-images prove the result. Otherwise scan the same pinned primary.

Replay holds the physical side of admission until its final lease retires.
This excludes file images. It also increments the mutation revision and
maintains the active count so optimistic readers can detect overlap. A
native statement needs only logical exclusion for replay and retains the
versions through storage. Manual executors, shadow builds, artifact
metadata and indexes with unversioned effects still require logical
exclusion. Storage admission counters sample the relevant lock directly.

A replay cursor at the target says nothing about a shadow generation's
publication. Use a retained serving namespace if valid. Otherwise fold
the exact rows of the pinned primary, distinguishing a missing index from
a repair in progress. After a restart, resume the durable cursor under
the current ownership fence. No new write or reader is required for
progress. Check physical replicas independently of frontend routing.

An exact temporal scan can walk the primary and live ordinal directory
with two cursors from one pinned transaction. Require full encoded key
equality for each identity. Seek again after a gap or ordering change.
Do not infer an ordinal from position or share borrowed key bytes past
cursor advancement. Release both cursors and their current blocks on
failure or cancellation. A projected row can share a parsed instant
between a predicate and a bucket only for the same field value. Preserve
array and nested predicate semantics on fallback.

### Aligning participating readers

When individually valid intervals do not intersect, keep the readers
that can still cover the latest lower bound. Refresh an empty interval,
one whose exclusive upper bound is at or before that lower bound, or
one beyond the permitted replay lag. Recompute the intersection over
**all** readers after replacement. Use the same bounded workers for the
initial acquisition and for the ordered list of incompatible slots.
A worker may hold one extra pin while checking a replacement. It releases
the superseded reader before claiming another slot. On failure, join the
workers and release what each slot owns, including unchanged slots.
A changed domain, range, publication or schema invalidates
the acquisition. Both the admission deadline and cancellation apply
while aligning. No fence or structural admission survives the wait.
A completed local position can defer recapture of an unchanged, caught-up
range. It cannot certify an interval. Always probe at the pacing limit,
close to a deadline and for explicit minima. If several owners share
the smallest upper bound, fewer owners at that bound counts as progress
only while the lower bound does not rise. Compare with the best round
so oscillating owners do not reset the wait. No hint extends a pin.
This prevents a busy range from moving the target every time an idle
peer catches up. Independent hot ranges can still require retained
history when no combination of current readers overlaps.

### Admission from a pinned range

Use the durable head at the previous **applied primary receipt**. Raft
can skip positions that have no primary effect. A voter derives a row
instant from a separate ordered row clock carrying the lineage, physical
sample and imported dependency. Storage checks the lineage and advances
past the dependency, prior assignment and closed floor. A migrated owner
rejects a legacy row command, even one with a nonzero document timestamp.
Keep document times for TTL and versioning. The Raft sender must validate
the dependency and route before proposing the clock. Every writer and
recovery path must carry this evidence.
A prepared transaction instead takes its
instant from the shared decision. Never substitute the local clock at
replay, or use a document version as a transaction timestamp.

Commit the new head, ordered receipt and row effects together. A repeated
increment cannot execute twice. The fast duplicate check validates the
same incarnation and receipt in one probe. A metadata acknowledgment
moves the receipt without inventing a row instant. A single-range commit
can close through its own assignment since all future local assignments
must exceed it. Outstanding reservations still limit readable coverage.

For idle ranges a leader samples the clock and proposes a close through
the greater of that sample and the last assignment only when it advances
the floor. An ordinary heartbeat carries no ordered position. An ordered
close overtaken by a newer floor consumes its receipt without weakening
the floor. A close after pinning cannot widen a reader's proof. The
storage apply operation alone does not schedule a proposal. Leader
scheduling, capability negotiation and fencing during topology changes
remain activation prerequisites.

The recovery scan classifies each record against the ordered head in
its own native read. A pending vote cannot authorize an abort. A terminal
coordinator decision binds its transaction, version, logical time, owner
and a digest of the original ordered participant list. Recheck those
bindings on a fresh read before delivery. The replicated recovery adapter
must authenticate the active coordinator and send the original decision
to each participant. Without this adapter, keep the debt outstanding.
The version-only resolver cannot represent this decision.

### Closing a distributed decision

When a participant applies a commit at T, persist the row changes,
decision, receipt and a floor of at least T together. Future proposals
must exceed the local assignment and closed floor. Previously reserved
votes still cap the exclusive upper bound at the oldest unresolved vote.
A follower that has already closed past T keeps that stronger floor.
Until all necessary participants resolve, the coordinator must reject
an empty intersection. Once they resolve, a fully covered batch can
be read without waiting for another heartbeat. Untouched ranges still
advance through ordered idle closes.

A commit notification can race delivery to other participants. For an
exact target T, a range with an assignment above its closed floor and
at or below T may still be waiting for that decision. Move its first
visit behind the other ranges in the same bounded dispatch. Retain only
the original work item, its deadline and detached target. Recheck the
owner and applied prefix on resumption. If delivery closed through T
there is nothing to append. Otherwise perform the usual close, including
after abort. This hint cannot certify a read, spend a conflict retry or
defer the range twice. Count the reorder separately from proposals.

A displaced observation before proposal can be sampled again after
releasing all admission state. A receipt that might have reached Raft
requires decision recovery. A displaced reader releases every acquired
pin before waiting. A retained reader verifies the same mount, term,
authority and completed prefix under its original deadline.

The scheduler distinguishes a commit notification from a clock sample.
A periodic sweep may narrow its target after observing every local range
in the same layout. A new decision discovered too late for earlier
ranges remains eligible for a prompt follow-up. A busy range retries the
last target selected for it, even if the next preflight fails. If no
preflight succeeded and there was no exact decision, retain the need
for periodic repair without crediting the clock as an attempted close.
Otherwise a new commit below that clock could wait for the entire regular
tick. Losing leadership or a mount invalidates duplicate suppression.
These scheduling hints never certify visibility.

### Binding an idle close to cached readers

An unchanged replay sequence does not prove row equality. A participant
can resolve at its vote instant and install rows without appending to the
ordinary replay journal. Store the last row-changing receipt in the owner
head together with the greatest row instant (STL3) in the same primary commit. Baseline, row apply and committed
resolution advance it. Prepare, abort, ACK and idle close preserve it.
A distributed head without an explicit row position and row instant is
invalid. Reject STL1 and STL2 even when the checksum is valid. Lite owners
without a distributed timeline continue to use their native transaction.

A fresh statement can use a later close with an immutable cached reader
when the admission transaction proves equal row position, replay sequence,
identity generation, schema and physical owner. The probe must support
stable cursor reads of unresolved votes. The statement copies the proven
interval before releasing admission and keeps the original mapping and
index readers. Never widen an issued proof, including a retained cursor.
When rows differ, retain the cached proof. A hole in coverage stays a hole.

### Preparing and recovering a participant

An existing BEGIN fixes the participant roster and coordinator role.
For literal writes and deletes, the native ordered owner enters the
replicated intent pipeline with a separate typed vote. Reuse the schema,
predicate and index checks there. The transaction manager stages the
reservation, prepared rows and the sole ordered receipt atomically.
Neither a marker-only completion nor the ordinary row projector may
acknowledge a prepare. A duplicate immutable Raft entry may skip work
after the decision. A lost **vote reply** requires a separate read of
the mounted owner, pending record, exact roster and original reservation
in one transaction. A resolved vote cannot be reissued.

A ranked reader can safely encounter an unresolved reservation if the
pinned visibility interval ends at or before that vote. An ordinary
intent without such evidence still blocks capture. When the coordinator
already exposes the decision but another owner is awaiting delivery,
their current primary intervals may be disjoint. Refresh incompatible
readers first. If progress stalls, release the cohort and retry admission
within the original budget. Recovery delivers the same logical
decision even when both owners have since advanced their closes.

This database interface does not authorize network callers to choose
timestamps. Bind the vote to the participant's authenticated route and
Raft entry before exposing it through the distributed worker. Keep
prepared intents out of split row projections. Only resolution may
publish committed post-images. External decision owners, provisional
graph writes and publication commands need their own effect validation.

The BEGIN receipt advances the physical cursor and preserves the row
interval in the same batch as the roster. A recoverable reservation stores
the vote time and local roster ordinal. Check both the ordered debt key
and the participant identity when recovering it. Old time-only entries
can resolve, but cannot issue a new reply. A coordinator-role bit alone
cannot distinguish two followers.

On resolution, move the participant ordinal into the outcome in the
same transaction that removes its reservation. Include it in the checksum.
The original 24-byte outcome is valid only for an unbound legacy retry.
A 28-byte outcome includes its ordinal, including zero for the coordinator.
An acknowledgment must match the roster, ordinal, status, timestamp and
logical decision even when the ordered receipt covers the entry. A
confirmation at a later log position checks the same evidence. Missing
destination evidence cannot downgrade a routed delivery into a legacy one.

To redeliver, pin the coordinator's durable authority and decision together.
Identify the receiving group from its authenticated route and look it up
in the recovered roster. Reject absent or repeated members, coordinator
loopback and unrelated timelines. The owner of the receiving range has
its own physical incarnation. It must not inherit the coordinator's local
receipt position.

The coordinator entry carries votes in BEGIN order. Its chosen logical
time equals the maximum verified reservation. A follower receives the
stored decision without votes and validates its own reservation. Neither
the transport nor a retry supplies a new commit time. PREPARE never
projects user rows. A committed participant invalidates the raw split
projection proof in the same batch as the raw cursor. Before handoff,
reconcile the projection from the applied native owner, including deletes.
An active split must exclude new enlistment before append.

A lost BEGIN requires a durable negative decision at the participant.
An authenticated abort records the terminal state and roster, prevents
late enlistment and advances the visibility receipt atomically. Only an
exact terminal outcome at every enlisted owner permits retiring delivery
debt. An append receipt alone cannot establish that fact. After replacement
reconstruct completion from the durable outcomes. Keep enough evidence to
reject late deliveries until the transaction identity can no longer recur.

The coordinator seals delivery at an ordered position before issuing
any follower release. A 29-byte coordinator outcome adds a certification
byte covered by the checksum, retaining the original logical time and
ordinal zero. A seal advances the ordered cursor and leaves the roster
unresolved so ordinary GC cannot remove it. Restarted delivery reads
the seal without requiring a follower that has already retired to
reconstruct its terminal state. Release followers first and retire the
coordinator last. A covered immutable Raft entry can skip mutation after
cleanup. A new acknowledgement still requires its exact local outcome.

At admission, the baseline drain and atomic prohibition on unstamped
prepares allow a ranked owner to verify the oldest debt once per root.
An activated owner must still prove its interval from the actual pin.
The external read barrier remains authoritative. Avoid walking all votes
under the apply fence or imposing the external transaction count limit
on ordinary ranked reads.

The remote `ranked_fence` operation requires a timeline-bound route.
It retains ordinary ownership, cancellation, lease and sequence validation.
The compiled provider and remote registry reject converting that fence
into a relational scan, snapshot or graph traversal. Legacy routes keep
the existing capture operation. No public query flag selects this path.

### Durable phase two and idle progress

For a stamped decision, the native transaction manager owns the only
ordered receipt. Commit the row mutations, replay append, reservation
release and terminal evidence together. This rule includes an abort
before preparation and a commit that discovers another resolver already
removed the intents. A duplicate receipt alone proves position, not the
decision. Before acknowledging a retry, verify the mounted lineage and
the durable transaction outcome, logical commit and document version.
If the evidence has been reclaimed, return an error. Recovery must use
the durable transaction protocol rather than infer an outcome.

The leader reads participant state through a deadline-bound, authenticated
internal request. Bind the reply to the request digest, table, group,
transaction, timeline and route. Revalidate the read barrier after the
owner returns. The primary read includes the ordered roster, ordinal,
vote or decision, and the resolved participant set. A terminal record
without resolution entries still owes acknowledgments. A missing
transaction never counts as a vote or a delivery receipt.

A COMMIT uses the maximum durable reservation on the exact BEGIN roster.
A follower verifies its slot and the coordinator decision before local
delivery. An ABORT can arrive before a follower's BEGIN. Persist a
negative outcome at that slot to reject a delayed BEGIN. After verifying
delivery everywhere, persist a coordinator seal. A follower can then
retire its own recovery debt. The coordinator requires evidence of each
follower's retirement before it can release its own record. A lost reply
between follower cleanup and coordinator retirement still requires a
durable retirement proof or coordinated retention. Before release, verify
that a newly elected recovery worker can finish this case.

The maintenance worker admits eight range visits per turn within
100 ms. A fast batch can use a second slice with the same projection.
Before each extra visit require that the next range belongs to the
same table, less than half the budget has elapsed and fewer than
sixteen visits have started. Yield at the first failed check. Keep the
cursor and dirty target across yields, releasing the projection at
the dispatch boundary. Count projection loads and measure their time as
a subset of catalog work. The cursor is only a discovery hint. Share
one authoritative point projection across that table's batch, including
the initial owner lookup. Check the issuing catalog and reject a compact
or eventual projection as a source of physical descriptors. The ordinary
owner watermark and stale refresh rules still apply. Release the lease
before peer I/O or proposal. Take routed write admission and revalidate
the catalog. Under proposal serialization
require a current-term barrier, an unchanged mount, an empty Raft suffix
and the exact replicated target. Compare the canonical descriptor and
stamp identity independent of the command payload. A new worker can
therefore suppress another close after a lost reply without remembering
a prior proposal. Unresolved votes continue to bound readable time.

A participant applies its decision and closes through the logical commit
in storage. Notify local maintenance of the exact committed time after
successful application. Coalesce repeated notifications in a fixed set
of slots using the maximum logical value. Compare both clock and counter
against the last attempted instant. A new decision in the same physical
tick qualifies for early scheduling. Once a sweep takes an attainable
decision, late participants close themselves at apply. Repeated deliveries
of that exact decision need no new sweep. Check at dispatch, after taking
the pending work. Only the sweep worker can tell whether its clock had
reached the decision. If different table IDs publish in the same slot,
disable this optimization for that slot. An older decision after clock
rollback, a newly attainable time, a pending announcement or a deferred
retry still gets a turn. Periodic recovery remains independent.
Space new early sweeps by at least 5 ms,
resume interrupted sweeps without that delay, and leave the periodic
control deadline unchanged. A slot collision can cause an additional
probe, never a claim that a range is safe. Skip a proposal when the
durable prefix already covers the requested decision. Prefix and seal
checks still apply on both consensus engines.

Each sweep detaches the work and samples one clock. An unknown row
assignment requires the later of the exact hint and the applicable
clock. The same rule applies to cold and incomplete periodic sweeps.
Round a mounted range's idle clock to the maintenance quantum. A Raft
range on the same server uses the original clock.

A periodic pass can avoid closing every idle range just because time
elapsed. The close worker records the maximum durable assignment from
the preceding pass only when it observed all authoritative range
ordinals locally. It uses a 64-bit mask per scheduling slot. Larger
tables keep the ordinary sweep. A new metadata authority, catalog
revision, table, topology or timeline revokes the hint. The optimization
is disabled during clock rollback, unknown changes and retries.

For one pass, target the later of the eligible detached decision and
that maximum. Still check every owner and honor its own later assignment.
If the last observation reveals an assignment beyond an earlier range's
closure, queue that exact target. If leadership moves, an owner goes
missing or an assignment exceeds the local clock, schedule one ordinary
clock sweep at the next control tick. An incomplete sample cannot renew
itself. No scheduling observation enters a read token or replaces any
admission, transaction debt, placement or quorum check. The counter
`antfly_statement_close_periodic_bounded_total` counts visits whose
speculative clock target was reduced. Compare accepted proposals
separately to measure actual write savings.

A lagging clock postpones the exact target. A retry preserves the requested
floor and reacquires authority. When an exact decision arrives mid-sweep,
an unvisited range can use the higher target if the local clock permits.
Check again after each owner cooldown, including for a clock rollback.
Keep the detached minimum for retry accounting and leave the newer hint
pending so earlier ranges receive a second pass.
On that pass the applied prefix can suppress another close. The hint alone
never establishes coverage.
Bound pre-dispatch owner contention to three attempts within the original
deadline. Keep the floor pending even if the busy range was the last visit.
After an uncertain submission, read the prefix again on a later pass.
A cold coordinator or a host that missed every notification can still
derive its progress from durable state during an ordinary periodic sweep.
No read submits metadata or creates a new committed timestamp.

Charge interrupted catalog lookups a cooldown from completion. Preserve
the detached target, the cursor and any concurrent notifications for
the next attempt. Measure close visits in disjoint stages across both
consensus engines. Capture, catalog lookup, storage observation, admission,
validation, append and release share one elapsed clock. An interrupted
visit charges its last stage. A mounted owner may combine admission
and validation with its append. Compare deltas across distinct metric
generations and report attempts per committed replacement.

The maintenance dispatch has its own trace span. Compare the
`statement_close_queue` histogram with `statement_close` execution.
Worker CPU starts at dispatch entry and the slow-operation threshold
includes queue time. Keep consensus apply and projection queues separate.
Count visits that raise their target with
`antfly_statement_close_raised_targets_total`. A raised target can still
be rejected or already covered. Only accepted proposals count as writes.

The progress barrier borrows the registration of each dirty worker
until its callback returns. Concurrent waiters share the publication
and retain independent deadlines. Recheck the roster after releasing
the mutex. The slowest durable registration bounds journal retirement,
including workers outside a selected wait.

A structural repair pauses the worker before taking the publication
fence. Drain foreground progress callbacks and scheduled replay first.
If the attempt yields before the pointer swap, resume the original
registration with its live and persisted positions intact. After the
swap, discard the old cursor and use the validated manifest position
for replay. Only a saved progress checkpoint can confer retirement
credit. Preserve notifications for later targets across the pause.

Manual and threaded executors use the same retirement rule. A live
inline advance, or a generation swap with an unfinished checkpoint,
may leave replay ahead of durability. Recheck each requested watermark
when capturing a coalesced batch under shared apply. An aborted session
can withdraw its own progress while another worker waits for admission.

A split preserves the source index registrations. Serialize the roster
with catalog mutations and drain workers before taking exclusive apply.
Otherwise a visibility callback waiting for shared apply can deadlock
with a split waiting for its worker. A write that overtakes the drain
requires releasing the fence, resuming workers and acquiring a new cut.
On success the same registrations resume on the retained range.

A committed full-index request still waits for all required projections.
Launch projection work only after all participants confirm delivery.
As each worker finishes, it claims the next owner without waiting for a
whole group to finish. Bound concurrency to eight and join every worker
before reading its result. Refresh the reporting worker's view of index
status after coverage. Sending that update to the catalog can proceed
independently of the acknowledgement. Interrupted waits and retryable
projection responses may hand retirement to the bounded
background queue. Return the pending result to the caller. Never infer
delivery from a visibility error during transaction resolution, or
treat a terminal projection failure as success. Queue saturation still
uses the ordered inline path. The durable decision remains recoverable
until the last acknowledgement is sealed.

Background retirement uses the durable maintenance executor. A parent
occupies one slot. After the coordinator seal, follower workers may
borrow at most half the retirement budget. Count all parents and
followers together against the same ceiling. The parent sends the last
delivery of each window inline. One free child slot lets it progress
with two deliveries at once. If dispatch accepts only a prefix,
return capacity for the unsubmitted suffix before the parent attempts
inline delivery. Hold each accepted worker’s permit through the join.
Return all permits before rediscovery, failure propagation or retirement.
Recovery retains its own admission slots. Health and shutdown probes
keep their reserved control executor.

The slow commit event records placement, participant setup, completion
and protocol checks within the routing interval. Measure a request’s
remaining routing time by subtraction on that same event. Do not add
phase percentiles or attribute an unpaired slow event to a nearby write.

Cold owners, split and restore exclusion, leader churn, shutdown under
contention and automatic progress without any queries require live
qualification before enabling distributed activation by default.

### Aligning disjoint published readers

A locally held, caught-up primary has a durable applied position. If the
position is unchanged, a disjoint range can skip a redundant capture in
the early part of a retry. The signal can only postpone work. It cannot
extend a window, certify an owner or satisfy a minimum. A lagging index
can advance without a new commit. Always probe lagging or empty readers,
explicit minimum reads, and owners with missing progress information.

Measure retry intervals from the start of the previous capture. At the
maximum interval or near the operation deadline, ignore the signal and
perform a full capture. Revalidate replacements against the original
table, range and generation. Only the common interval of pinned readers
can admit the statement.

A local reader waiting for a limiting range may park against that
group's applied epoch. Check the position and arm the wait under the
same publication mutex, then drop the mutex before parking. Charge
elapsed wait to the existing budget. An epoch change permits another
capture. Only a fresh pinned receipt and a common interval authorize
a read. Keep bounded polling for other ranges, replay-only progress
and missing watches. Never use the hint as evidence of commit.

### Routed row admission

For an activated Raft group, preflight the resident owner and obtain its
progress under the routed mutation admission. Verify the completed
current-term barrier and the same local mount at append. The physical
clock sample seeds the logical assignment. Apply advances the assignment
past the durable prior row and close even if another row overtook the
probe. The optional history timestamp remains a separate field.
Scope the in-process permit to the exact stamped bytes and installed
target. Never downgrade a failed stamped write to legacy encoding.

A literal row entry that passes these checks uses the same per-group
ordered worker as transaction participants. Its apply receipt, owner
invalidation and completion notification must finish in order. A
projection alone cannot release an indexed write or advance the applied
frontier. A worker blocked on one range must leave other ranges free
to drive consensus, commit rows and serve reads.

A timeline row with active derived workers and a separate visibility
barrier leaves algebraic updates in the ordered replay journal even if
the previous index cursor was caught up. This preserves a single
durable mutation and its replay hints after redelivery. The full-index
barrier still waits for the target sequence. An engine with no worker
retains inline publication. Client-side retries cannot establish the
outcome of a write whose response was lost.

Qualification still excludes identified return requests, transforms,
predicates, policy-bound batches and transaction control commands. These
require an authoritative ordered outcome before projecting effects.
Require them and topology handoff in release qualification.

### Internal range commands

Use the ordered route at the entry's position to validate the internal
stamp. ATS1 binds the table timeline, topology epoch, metadata group,
owner group, range and identity namespace. The clock sample, caller
dependency and optional history timestamp are independent. Bind an idle
close to the same identity. Each replica derives the physical incarnation
from its own admitted root. The checksum detects corruption. Authority
comes from the replicated route, owner lease and authenticated proposal.

Do not enable issuance on the strength of a numeric protocol version.
Both branches must negotiate explicit writer and recovery capabilities,
including the linked owner ABI, before accepting a tagged envelope.
Legacy apply must reject that envelope before row projection. A split
must transfer the row position and unresolved reservations or drain
during the ownership handoff. A restore into a new history requires a
new activation. Never infer these transitions from a wall clock.

For readers already bound to the exact primary revision by native
statement admission, carry the owner's closed suffix in the internal
ranked-read reply. Every timeline-bound prepare and pin
requires a logical window. An independent remote published read must
also support pinning at the owner's applied prefix. Reject incomplete
proofs before acquiring readers. A combined graph or join capture still
needs the matching companion fence.

Encode endpoints as fixed-width, big-endian logical instants. Bind each
window to the range incarnation, routing and table lineage. Missing
evidence is a protocol error. An empty suffix supplies no usable instant.
Never interpolate history across a gap. A future reader that does its own
delta evaluation must first prove complete coverage at that revision.

After releasing acquisition fences, intersect the pinned intervals.
A nonempty intersection supplies the latest common instant. Preserve
each owner's independent revision and target for freshness. When any
participant advertises a logical window, require one from every owner.
Validate lineage, incarnation and applied close positions even for empty
histories. Equal read and target revisions on every owner do not prove
atomic decision visibility. If the intervals are disjoint or empty, or
a minimum excludes a reader, release every pin before bounded admission
retries. A cohort without a logical timeline must align all participants
to overlapping physical fences. A sole published reader may serve its
own compatible versions when no other operator needs a common cut.
Minimum revisions still apply.

### Retirement of query-driven publication

Statement acquisition neither records nor looks up combinations of shard
revisions. A newly started coordinator uses current storage evidence.
Shard application persists visibility and index replay reports coverage.
The read transaction intersects those intervals and owns the acquired
readers. A query never writes a certificate. The pre-release publication
archive, its projections and its voter negotiation have been removed.
Reserved command numbers stay unused. A reader cannot promote an older
experimental archive to timeline authority.

CREATE queues an eligible table ID with its definition.
Raft and QuePaxa check the reservation even when the topology change
is nested in a system catalog command. QuePaxa enrolls the voter
configuration before either an ordinary or a journaled proposal.
Enrollment itself advances the prefix. No user request was submitted,
so admission must start from a new cut. A restart can reuse the
enrollment only for the same configuration and a capable quorum.
Probe every voter for the initial marker. After enrollment, check a live
quorum once when encoding the reservation. A timeout or a voter in
recovery contributes no vote. If the missing responses could change the
result, retry admission without reporting an upgrade requirement. An
observed version mismatch that rules out the required votes still blocks
the operation. A lost reply after dispatch still has an unknown outcome.

Before PREPARE the metadata leader rechecks identity, eligibility, locks
and ownership. The queue cannot activate another incarnation, an incomplete
restore or an unmarked existing table. A new leader reads the same queue
whether the old leader failed before or after PREPARE. During restore,
the accepted destination plan reserves the required decoder floor. A
subsequent publication that carries only a job ID must observe that floor
before it can initialize any destinations.

## Establishing and recovering the first read cut

The metadata cluster must support the entire statement protocol before
accepting a fresh reservation. Both backends require the exact same
ordered entry decoder from `common/data_raft_protocol.zig`. Raft reports
it through `statement_v1` and QuePaxa through `statement_decoder`.
Both named probes require decoder 138 for the dual-key successor format.
Both engines persist the exact `statement_version` barrier 137 before
draining a document group. Versions 126 through 136 and the decoder
number 138 are invalid directory markers. A peer must also advertise a compatible batch
decoder. Raft requires every applying peer to match the group's ordinary
or portable batch format. QuePaxa checks each enrolled peer with its
dedicated statement probe. A split destination can stage a copy under
the split protocol alone. It must install the statement barrier before
publishing the successor.

Installation, resolution, backup and retirement share this decoder.
Check the exact version and authoritative lineage at admission, apply,
cold reopen and snapshot import. A batch ceiling, an older draft, a
future version or a snapshot capability alone cannot authorize the
group. Reject a missing clock proof even if all replacement replicas
omit it.

An ordered control has two outcomes. Either the mutation and position
become durable together, or the owner discards staged effects and
atomically records the classified refusal with the applied position.
Neither advances document time. Redelivery of a refused position must
report the recorded cause even if the catalog has since changed.
Temporary writer contention and local replay lag leave the slot pending.

Backup, SQL retirement and replacement fences use one topology stamp.
Only the backup command can enter by ordinary routing. The retirement
worker binds the physical owner, work lease and exact schema digest.
A replacement uses the predecessor namespace, command digest and
current handoff authority. A repeated retirement preserves the first
fence position. Once sealed, a handoff cannot be canceled. Refresh
the leader's roster proof before append and never forward a sampled
leader clock as part of a new control request.

Fresh groups may lack a numeric native snapshot floor. Keep inspection
read-only. After verifying the durable preparation, placement and replica
capabilities, serialize a protocol barrier with the existing group upgrade
owner. Wait for application outside the Raft mutex. Reacquire the mount,
position, signed plan and membership evidence before installing. On a
follower the barrier and install can share a Ready. Check the floor in log
order inside the projection transaction. A later barrier cannot admit an
earlier command.

Check the decoder in the existing batch capability round across
the union of current and outgoing voters, learners and next learners.
Never cache a positive result across attempts. Under proposal
serialization recheck membership, leader term, mount and deadline.
An unapplied or co-proposed configuration invalidates an installation.
Joining replicas must have compatible decoders before receiving the
activated log. The preflight result alone cannot authorize an append.

Both catalogs order PREPARE, any witness pages and ACTIVATE through the
same [activation worker](../../zig/pkg/antfly/src/metadata/service.zig).
Raft fences each proposal by leader term. The
[QuePaxa worker](../../zig/pkg/antfly/src/metadata/quepaxa_catalog_runtime.zig)
checks its work generation and proposes against the observed catalog
prefix. Both wait for apply and confirm that the table accepted the
expected cut. A committed log position alone cannot prove that the
compare-and-swap succeeded.

1. Confirm statement support on every protected member. Raft accepts
   exactly one `X-Antfly-Statement-Decoder` header with value `2` per
   remote vote and requires metadata decoder 402. A numeric version alone
   confers no authority. QuePaxa requires every catalog voter to support
   the decoder at initial enrollment and checks a live quorum against
   that enrollment when proposing an activation command.
2. Reserve a nonreusable epoch under the expected metadata incarnation,
   table generation and definition fingerprint. Replicate a pending fence
   with the ordered contiguous range cover, owner placements and baseline
   instant. CREATE keeps public work fenced throughout preparation.
   A successor must resume this intent after a lost reply.
3. Each owner rechecks outstanding transaction debt in the same primary write
   transaction that installs the baseline and ordered apply receipt.
   A pending BEGIN is debt even without any rows. A duplicate baseline
   must match the instant and the original ordered position. Each Raft
   data owner signs its applied term and index. Each QuePaxa data owner
   signs its configuration, index and prefix hash at installation.
   This per-range proof is independent of the catalog's own log position.
   Bind the reply to the prepared route, enrolled root and document namespace.
4. Metadata apply rechecks the frozen cut, each placement and every
   acknowledgment against the enrolled keys. Replace the fence with
   the active lineage and invalidate cached routes atomically. No partial
   cut is readable. After the first owner adopts the baseline, recovery
   must roll forward or explicitly restore to a new lineage. Never clear
   the fence on timeout.

### Enrolling the owners

[Enroll each physical store root](../operations/store-root-enrollment.md)
before creating distributed tables. A registered address tells the leader
where to ask for a proof. The metadata owner verifies that proof against
the current placement, root enrollment and, for QuePaxa, the voter roster
in one read transaction. A missing enrollment stops an activation attempt
before PREPARE. Replicated application still checks the signer and placement
independently. A missing or displaced signer prevents activation even
when replay advances the decoder floor. Retry the marked table after
enrollment, including after a restart.

### Bounded statement proofs

Every owner, copy, freeze and acknowledgment uses the statement
[seal](../../zig/pkg/antfly/src/metadata/storage/statement_seal.zig).
The shared [ConsensusProof](../../zig/pkg/antfly/src/metadata/detached_proof.zig)
binds the proof family, classical public key, ML-DSA-87 key fingerprint
and payload digest. Both Ed25519 and ML-DSA-87 sign that commitment.
Verify the classical key and the ML-DSA-87 key fingerprint against the
same physical enrollment. A compact record has a 64-byte Ed25519
signature and a 32-byte commitment to that signature and its witness.
Each binary witness contains a 2,592-byte verifier and a 4,627-byte
signature. Direct RPCs carry the complete witness as 9,626 characters of
unpadded base64. An empty witness cannot authorize an installation.

Up to 64 ranges carry inline witnesses. Larger covers use the counted
[proof pages](../../zig/pkg/antfly/src/metadata/storage/statement_evidence.zig)
and one compact command. The same rule applies to activation, split or
merge decisions, publication and retirement. The number of ranges
determines the representation. There is no classical-only command.

1. Recheck catalog authority, deadline and decoder admission while
   replicating each page. Tag 153 carries an `SWP1` page with up to
   64 witnesses and a 57-byte header. Each page identifies its kind,
   metadata group, table, count, starting ordinal and command commitment.
2. On activation retry, reload PREPARE and collect a complete set of
   acknowledgments again. Reuse only matching pages in the bounded slots.
   Before resending a page, compare the SHA-256 digest of its complete
   encoded header and witnesses to the page in that slot. An exact match
   saves a write. The comparison grants no authority and holds no storage
   transaction open during consensus.
   Staging does not change the decoder floor or make a cut readable.
   Missing, mixed, stale or damaged pages leave activation pending.
3. At apply, reassemble the witnesses in cover order and check each
   signature against the enrolled signer. Commit the new authority only
   after the complete cover verifies. A committed decision freezes its
   pages until publication. A checkpoint can preserve a partial upload,
   but import must verify every witness of a committed decision.
4. A successor receives the compact decision and the one or two parent
   witnesses selected by its route. A merge can straddle a page boundary.
   The receiver checks its identity, parent order, original enrollment
   and signatures. A projected delivery cannot enter the committed slot.
   Successful activation, publication or rollback removes the completed
   operation's pages in the same metadata transaction.

At 4,096 ranges a vector uses 64 pages of 462,073 bytes each. A
publication can temporarily coexist with the entire decision vector.
The per-message 4 MiB bound also reserves space for both parent witnesses
when validating a proposed freeze. A retry may have written more slots
than the committed vector needs. Commit removes the unused slots. Restore
checks the exact number and identity of committed pages and honors
cancellation between pages and between signature checks.

The quick tests use 65 signed ranges per backend. Separate codec tests
check all four compact wire layouts at 4,096 ranges. The
[scale fixtures](../../zig/pkg/antfly/src/metadata/storage/apply_store.zig)
use 4,096 distinct acknowledgments across three enrolled roots. They
checkpoint after page 63, try missing, stale and damaged evidence, and
require the correct final page before activation. They also check that a
classical key paired with another root's ML-DSA fingerprint fails at the
page boundary. The QuePaxa case seeds three voters for each data group
and checks that changing the prefix hash at the same index invalidates
the acknowledgment.

The [earlier local measurements](../plans/encryption-follow-up.md#december-31-utc-checks-after-the-json-wire-merge)
used standalone metadata apply and a common snapshot installer for both
data placement profiles. They measure complete transition frames and the
partial metadata snapshot before transport framing.

| Data placement | PREPARE | Largest framed page | ACTIVATE | Partial checkpoint |
| --- | ---: | ---: | ---: | ---: |
| Raft | 1,041,867 | 462,083 | 1,278,074 | 32,014,455 |
| QuePaxa | 1,792,801 | 462,083 | 1,278,074 | 37,908,503 |

The compact activation payload is 1,278,064 bytes before framing.
Each command must fit within 4 MiB. A checkpoint spans multiple records
and travels through the snapshot path with its own storage budget.

Ordered recovery requires separate evidence. Install the partial snapshot
at the last applied catalog index in an independently keyed store. Reopen
the recipient, confirm the applied index and retry the exact snapshot.
QuePaxa also authenticates the snapshot and persists the catalog prefix
with the projection. Reject a different prefix at the same snapshot index
and a continuation with the wrong predecessor.

The earlier measurements do not establish ordered recovery. The local
fixture supplies the catalog log positions and the expected QuePaxa
prefix. Production [snapshot installation](../../zig/pkg/antfly/src/metadata/quepaxa_snapshot.zig)
checks the prefix against the retained log. Live quorum admission,
4,096-range RPC fan-out and network throughput require cluster tests.
Run both local cases from
`zig/` with `zig build antfly-statement-proof-scale-test -Dstrip=true -Dlocal-inference=false -j1`.

### Recovering the activation plan

Both catalogs use tag 147 for the JSON PREPARE intent and tag 148 for
the binary `SAP1` ACTIVATE command. The pending record binds the metadata
incarnation, table, definition, transition generation, ordered range
cover and baseline. Each range binds its logical document identity,
bounds, placement version, enrolled store root and physical database
root. The acknowledgment covers the data owner's ordered position.
Derive the visibility domain from the database root and document
namespace. Resolve placement under the owner lease and
compare the mounted database inside ordered apply. Reissuing a receipt
requires the same durable baseline. Validate the current enrolled key at
apply. A retry with an obsolete owner or an incomplete set of signatures
must leave the pending fence intact.

A remote data owner may retain one immutable, validated multi-range
preparation per metadata source. The first read has a 4 MiB response
limit. Before using the same vector again, obtain a fresh linearizable
confirmation of the table name and ID, metadata group and incarnation,
and full preparation digest. Metadata checks the pending record, logical
range cover, table definition and transition fence in one read transaction.
The 1 KiB confirmation bounds the reply size. Validation still reads the
full cover. A stale placement stays visible so a replacement coordinator
can rebind it. The data owner checks its actual mount, and metadata
rechecks each physical assignment and enrollment at PREPARE and ACTIVATE.
A failed or canceled confirmation cannot authorize an install. Replacing
the cached vector releases it once existing readers finish.

Apply the ordered baseline to every replica using the member, store
and physical database resolved under the local apply lease. Match the
group, shard, range and bounds against the committed plan. A follower
uses its own incarnation and cannot acknowledge the selected placement.
When it takes over, rebind the placement in metadata before signing the
existing receipt. Never transfer a signature or reuse a peer's root.

On activation the metadata transaction replaces the pending value
with one fixed-size receipt for the active cut. Its digest binds the
logical plan independently of placement. A retried activation must
compare this receipt even when the derived timeline matches. Snapshot
installation preserves it and dropping the table removes it. This is
one record per active table, independent of queries and replay progress.

The pre-release SAC2 receipt retains the original definition hash and
baseline alongside the cut digest. On cold install, group the incoming
ranges by activated table, sort by lower key and recompute that digest
using the incoming group IDs, document identity namespaces and bounds.
Reject a missing, shifted or extra range even if the activation epoch and
voter set still match. A later schema change cannot invalidate the
original baseline. The current membership count alone cannot prove it.

Legacy range commands cannot transfer that proof. Keep the range cover
fixed across prepare and activation until a successor protocol installs
and verifies a replacement cut. Replaying an already materialized split
or merge must leave the active ranges unchanged. Only the ordered successor path can change an active cover.

A recovery job can advance the coordinator log itself by sealing a
decision and retiring it. Check the current completed position against
the last one seen by the worker. Require monotone completion, unchanged
term, incarnation and local mount, local leadership and a current-term
entry. This check establishes continuity between operations only. Do
not reuse it as proposal authority. Reread the decision and roster and
use exact append admission at each destination.

Idle close dispatch has a short scheduling window. Once a lookup starts,
give each owner operation a separate deadline. Recovery is bounded by
the validated roster and at most three follower passes. Revalidate the
initial leader and mount between operations, stop on cancellation or
authority loss and resume from durable participant records. Never make
the time to reread completed participants a single timeout for a roster.

An unbound transaction must carry the same timeline as a transaction
with explicit range guards. Resolve the route from the snapshot that
selected each participant. If an abort reaches a participant before
BEGIN, preserve the coordinator group across every forwarding hop.
The receiver reads the decision and confirms roster membership before
applying it. A forwarded group number alone grants no authority.

### Resuming on another metadata leader

The activation worker seeks one queued table at a time with an exclusive
cursor. A fresh process starts at the beginning. A pass admits up to eight
tables and stops admitting work after 250 ms or an incomplete activation.
Each selected table starts with a five-second budget. After validating
the range count the worker adds two seconds per range to the deadline.
Cancellation and loss of authority still stop the attempt.

The leader resolves the exact node, store and enrolled root before
sending the table name, table ID, group and plan digest over authenticated
internal transport. The data leader independently reads that preparation
from the metadata leader before installation and repeats the check after
decoder negotiation. Recheck term, placement and native storage receipt
on recovery. Signed acknowledgements are verified against the selected
root and checked again in the metadata state machine. A missing reply
cannot authorize promotion. A changed placement requires a new signed
round for the same logical cut.

### Serializing installation with data membership

Reserve the canonical install discriminator in the statement envelope.
An installation may originate only on the current leader under the
prepared configuration. Bind authorization to the exact proposed bytes
within that leader turn. A peer's forwarded proposal cannot carry this
authority. Reject joint configurations, unacknowledged projection state,
missing retained history, overlapping merges and concurrent membership
changes in either append order. Track the pending installation by
folding the retained suffix on every relevant append. This survives
leader change and disappears on log truncation without a side table.

After apply, read the checksummed group route and watermark under one
store lock. Removal and joint exit remain legal. Additions and merge
acquisition need a new decoder proof and ordered handoff.

The local append helper rechecks the mount, a completed current-term
barrier, configuration fingerprint, peer decoder floor, preparation
digest and deadline. Its permit covers exactly one synchronous proposal
and is cleared on every return. Each replica derives its own physical
root from its mount and validates the range against the frozen route.
The raw projection folds a committed install before later operations
in the same Ready. These checks do not themselves authorize activation.
The maintenance caller identifies a table by metadata incarnation,
table ID, expected transition generation and definition fingerprint.
The metadata leader obtains the sorted range cover and validates it
against the durable membership in a single storage read. A new lineage
starts at tick one independently of the local consensus positions.
Hidden restore rows belong to this initial baseline. No ordinary query
can initialize an unmarked table.

Before reserving a table, probe each serving data leader. Check all
applying peers, the current configuration and outstanding transactions.
A probe signs the logical cut, table, group, term, placement and primary
root. It cannot certify installation. The leader repeats admission at
installation because writes and configuration changes can race discovery.
A lost reply may leave an installed primary behind a still-pending catalog.
Compare its descriptor with the projected activation epoch before asking
for a new receipt.

### Fencing writes before activation

The CREATE reservation rejects ordinary reads and writes until every
owner attests the same installation. The metadata leader dispatches the
prepared cover directly. There is no separate cluster-wide drain round.

Raft accepts only a local exact-slot install with a matching permit,
a current leader, an empty unapplied suffix and the required decoder
floor. An install in the suffix immediately fences forwarded writers.
Projection stages the logical digest, route, head and apply watermark
together. A conflicting marker or missing predecessor rejects the cut.

A QuePaxa voter first seals its work-token prefix under the accepted
intent. It rechecks the mounted prefix at install. A retry can recover
a sealed prefix or an applied receipt, including after owner replacement.
A replacement needs the current signed placement before it can install.
Both engines reject snapshots that drop the digest or change its cut.
A discovery response cannot substitute for an installation receipt.

Host recovery can revisit an install after native rows or idle closes
already committed. Require exact agreement with the projected install,
physical identity, bounds, ordered marker and native visibility head.
A later matching head allows replay to skip the install. It can never
sign a baseline acknowledgment. A version increase on the same mounted
replica is acceptable for replay only.

When an owner moves, verify its enrollment and signature against the
pending digest. Rediscover every signer in a single round so simultaneous
leader changes can converge. Advance the placement epoch by compare-and-swap and
discard the entire old acknowledgment round. A replacement metadata
leader needs only the durable preparation and a fresh round of signed
receipts. On completion require the activation receipt and active table
lineage. Replaying the same maintenance request must avoid every data RPC.
A conflicting request must fail even after the original reply was lost.

Test and production roots advertise the same decoder. Qualification
must exercise failover, admission, replay, topology and resource limits
using the same ordered execution path.

The installation envelope carries the frozen preparation, its digest,
the owner descriptor, the route, the decoder profile and the previous
ordered primary receipt index. The previous receipt may precede the
previous Raft index because control entries need not touch the database.
Use the committed entry for the installation term and index. In one
Ready, the projection fold uses the new route only for subsequent
entries. Stage the control with the watermark and all projected effects.
On retry, skip already projected entries and require their recorded
identity before native apply. A follower derives its physical database
root from its own lease and its placement from the local replica catalog.
Only the selected member may attest the installation. A follower may
replay the same command but must never adopt the selected member's root.
The ordered command does not by itself authorize an append. The leader
must still recheck the pending cut, peer capabilities, mount, term and
membership under proposal serialization.

### Replay across owner changes

The data group owns one current route record for the applied prefix.
Install the table name, replicated catalog fence, storage descriptor and
installation term and index together with the activation watermark.
A checksum detects damaged storage. Authority comes from ordered
installation after the metadata preparation and member validation.
Neither a checksum nor a descriptor copied from a row can confer it.

Replay resolves the binding effective immediately before the entry.
A position at or before installation, a regressing term or a foreign
group fails closed. Preserve the control in the same snapshot as the
native primary. A pending topology transition needs an ordered handoff
before it may change this binding. Recovery of an older prefix requires
its matching snapshot. Current routing caches cannot supply missing
history. Query execution never writes this record.

The raw projection retains the entry identity with its applied watermark.
Private projection operation 16 accepts a group, term, index and exact
normal-entry bytes. Missing or pruned identities fail closed. A matching
entry may recover only the installed route effective at that position.
The native owner rechecks the stamp, table and descriptor before applying
the ordered receipt. A close has no split delta or document notification.

Bind the approved range digest to the native installation and its raw
control. Check the live database bounds under the apply lock before
persisting a baseline, including duplicate delivery. A matching namespace
and physical root can survive a range change. A first-open range hint
alone is insufficient. Repeat the bounds check on the staged database
before a restored primary is allowed to serve.

On snapshot transfer, verify the installation position against the
snapshot cursor. Before publishing either owner, open the staged primary
and compare its durable head, ordered receipt, namespace and physical
visibility domain with the route. An installed owner requires both
the route and the matching timeline head, even on a fresh follower.
An uninitialized pair grants no permission to serve a reserved table.

Initialization requires a coordinated baseline and a complete decoder
proof. Ownership changes use ordered topology transitions. Limit
raw-first row projection to literal changes. Conditional writes, policy
checks and transforms require the durable native outcome, including
rejections and resolved post-images, before publishing split deltas.
A deterministic refusal cannot be treated as successful replay or
retried indefinitely. Before release, verify recovery of in-flight
outcomes after a crash between the two stores.

Recover the pending record from the metadata owner under a bounded read
transaction. Check the logical cover even if a signer has moved. Rebind
with a compare-and-swap on the previous digest and the next placement
epoch. Require fresh acknowledgments over that digest. A split changes
the logical cover and must wait. Keep ordinary topology and definition
edits fenced. Release the fence and remove the intent in the same write
that activates the table.

Activation may wait for a busy local Raft round within its existing
operation deadline when it holds no frozen apply fence. Wait only for
the mutex. Recheck the original term, placement, configuration and
ordered receipt under their normal guards. A competing activation that
already holds the protocol mutex keeps the nonblocking lock order.
Query capture always tries once, then releases the cohort on contention.
No mutex wait authorizes a replay of a proposal or a relaxation of proof
requirements.


An activation record cannot certify a query. It establishes the shared
lineage once. Each subsequent statement selects a time from the owners'
readable intervals without recording a query or a successful combination.
Qualify owner admission, ordered replay, crash recovery and replacement
as a unit.

Persist a server-owned format, monotonic activation epoch and lineage.
Derive the lineage once from the metadata incarnation, table ID, epoch
and format. Preserve it across placement changes. A restore that forks
history needs a fresh lineage. Ordinary schema updates must preserve it.
Include activation in the routing epoch, compact projections, borrowed
routes and participant fences. A coordinator must know the required
lineage before collecting pins. Agreement among replacement replicas
alone cannot establish which history is authoritative.

During metadata snapshot install, validate every encoded table identity
against its key and the snapshot's metadata incarnation before taking
the apply lock. Activated tables require the cluster decoder floor.
Under the serialized install recheck compare each surviving active table
ID with the incoming timeline. Missing activation or a different epoch
invalidates the whole snapshot. Dropping an ID and creating a distinct
ID is separate from changing a surviving table's lineage. On a cold
replica, classify the authored schema before projection. An unmarked
local document table is invalid under the native format. An unmarked
standalone image cannot seed a distributed replica. A pending CREATE
must retain its reservation and initialization work across restore.
Authenticated snapshot provenance remains necessary.

Fence admission while installing matching owner receipts at the first
baseline. Reject pre-baseline publications. Keep an interrupted
transition fenced until recovery verifies every receipt against the
committed descriptor. Reject old freshness tokens and retained snapshots
across this boundary, even when the physical sequence numbers coincide.
Test complete owner replacement with absent proofs and with unanimous
proofs for another lineage. Neither case may use a cached witness.

Version the Raft command, durable decision, replay record and storage
snapshot together. Require every writer and recovery path to support the
protocol. Before publishing the new lineage, establish a fenced baseline
for every range. Reject writers without that lineage. Test restoration,
rollback and rejection of incompatible replicas before release.

Prepare A, decide B first, interleave a fast single-range write, delay A's
last resolution and restart the coordinator. Vary replay order and replace
an owner. Every admitted view must see all or none of A. Repeat with clock
rollback, a stale proposal, a missing history point, split and compaction.
Check that ordinary reads append zero metadata commands and that idle
frontiers advance. Compare #2164 hourly buckets and batch versions with an
exact statement oracle under ingestion and replacement on Raft and QuePaxa.


### Standalone copy and finalization

A standalone split lacks the streamed handoff's delta receiver. Before
copying, drain pending intents and record the split key and original
bounds under apply. The parent continues reading its range and can write
the retained half. It must reject writes and new votes for the moving
half. After the child stores sync, mark the copy ready on the parent.
Only then may finalization retire graph ownership and publish the smaller
range. The caller can retry an interrupted copy or clear its incomplete
intent. A ready child can already have independent writes. Resume
finalization without recopying or canceling it.

The parent stores copying and ready as private tags `0x80` and `0x81`
within the existing split intent. Finish the split before downgrading.
A legacy unmarked PREPARE has no proof of a complete standalone copy.
Reconcile ownership before clearing that intent or starting a streamed
handoff. Streamed splits keep their existing bootstrap and journal
protocol. Unsplit stores retain their original format.

### QuePaxa split authority

A mounted placement uses the same statement interval and successor
rules as a Raft placement. The proof of the installed prefix comes
from the consensus engine that owns the range. A reader can inspect a
mounted prefix without starting a campaign. Advancing the prefix,
installing a successor and undoing a freeze require ordered commands.

Metadata protocol 397 covers the entire statement contract, including
parent prefixes and both physical cutover receipts. The mounted split
vote binds authorization to the voter identities and their incarnations.
Enroll the full roster before reserving new work. An existing reservation can recover with a quorum
of the enrolled configuration. A version number alone cannot enroll
a voter, and changing the default engine cannot discard an accepted
placement.

1. Reserve the split against the current table epoch and bind the
   actual parent roster. A replacement owner must identify the same
   range, placement and configuration. Evidence for a frozen prefix
   remains bound to its signer.
2. Drain outstanding decisions and order the freeze. The SSF2 record
   binds the parent cuts and the daughter copy to this attempt. Finish
   any earlier copy steps before admitting the final image. A racing
   write that changes the copy invalidates the handoff.
3. Recover the SSD2 decision from the catalog before delivering any
   successors. Collect matching receipts for each physical successor
   and verify their installed cuts against the logical cover. SSP2
   publishes both quorums and the statement cover atomically. Until
   then the private daughter cannot serve public reads.
4. If the selected signer disappears before SSD2, rediscover the
   enrolled parent on the original activation. A verified alternate
   can initiate a rollback. Recheck the attempt, generation and absence
   of a decision at apply. A timeout alone grants no authority.
   Recover a rollback using the matching ordered release and SSR2
   receipt. Late receipts from another attempt cannot publish a child
   or undo a newer freeze.

Every cover uses the same binary receipt frames, including a cover
composed entirely of Raft groups. Raft positions carry zero prefix hashes.
Only a cover with mounted QuePaxa voters can carry mounted evidence.
Decoders reject JSON, empty rosters and swapped frame types. This is a
clean format boundary for new clusters. All voters must run the same
protocol before any distributed table is created.

These records certify a topology transition. Ordinary searches only
pin the resulting storage readers. A new coordinator needs no history
of queries against the parent.

### Replacing an activated range

The catalog topology epoch covers the entire partition map. A split or
merge therefore rotates the admission target of every surviving group,
including groups whose bounds stay unchanged. The transition must bind the
previous logical cut, the proposed cover, the attempt and both route epochs.
Freeze the affected participant set before copying the final rows. Exclude
idle closes and new enlistment while resolving prior work. Under the mount
lock check the physical owner and bounds and pin the primary transaction.
Release the lock before inspecting transaction journals. A reservation,
unretired decision, or unacknowledged delivery blocks handoff even when
the visible rows already match.

A drained owner records the ordered freeze with the prior term and index, plan,
original bounds and optional copy digest in the checksummed STF1 head.
Freezing advances only the applied cursor. The row image and its safe
interval stay readable. New row mutations, votes and idle closes are fenced
until a matching ordered release (STR1) or a verified successor replaces
the head. A lost reply can be recovered after reopening. Release is valid
only under the committed decision for that same plan. A stale seal by
itself cannot authorize a child after rollback.

A controller poll can deliver a rollback while the executor has already
advanced beyond the phase in that poll. For the same split attempt, keep
the local phase and latch the first rollback request. Clear the forward
retry delay once. A subsequent stale projection cannot undo rollback or
restart the retry clock. A new attempt discards the old observations.

Derive a split from the active Raft receipt and the original ordered
range cover. Replace exactly one range by its left and right intervals.
Preserve the activation lineage and the identities of all other ranges.
A split preserves the parent document namespace on the right. A distinct
database root and group identify its new owner. Bind both complete
preparations, the transition, attempt, source and destination groups,
active table fence generation and both topology epochs in the plan
digest. Compute the epochs with the same ordered range hash as routing.
A physical range ID change can move that epoch even when the logical
document namespace survives unchanged.

Before consuming frozen proofs, read the active split record, source
attempt, table contract, complete range cover and signer enrollments
in the same metadata transaction. Require cutover pending with a single
active transition. Releasing a seal after rollback must retire the
attempt. A new attempt needs new signatures even on unchanged routes.
Obtain fresh authority after a placement change. Every survivor must advance its route fence,
because the topology epoch covers the entire table. Deriving this plan
does not grant permission to propose it.

The group owner checks for uncommitted freezes and releases before
admitting a new proposal, including after leader replacement. Followers
persist any prefix before evaluating a freeze. This lets them read the
same final delta and acknowledgment even when Raft groups entries
differently across replicas. The raw projection retains the seal alongside
the ordered position. Checkpoint transfer must verify the timeline, seal,
and exact split evidence before installing the projection. Repair may only
publish the projection after checking the native owner and matching seal.

The Raft delegate verifies each replayed entry against its stored identity
before dispatching it. Equal positions require the exact same seal bytes.
A newer verified native head may already contain a subsequent release and
another transaction. Replaying the older prefix must leave that head alone
and cannot require the newer transaction to drain.

During a split, the routing boundary and document boundary differ. A
checkpoint must restore the original document span through finalization
while keeping the raw left-hand route intact. Losing right-hand documents
would make resumed transfers incomplete even with a valid sequence.

Require one signed frozen position for every group in the previous cover.
The next cover gains a destination which cannot substitute for a parent.
The enrolled signer attests the plan, namespace, physical root, original
bounds, copy digest, Raft term and index, last assignment and closed time.
Verify these in cover order using enrollment keys resolved at metadata
apply. A changed attempt, parent or delta invalidates collection.
A complete frozen cover is necessary for preparing successors. Publication
also needs evidence of their installation and a committed metadata decision.

Store one decision per table while a split is committed and unpublished.
Both engines use SSF2 for a split freeze and SSD2 for the decision.
Merges use SMF1 and SMD1 with the same per-range representation. Each
range carries a configuration slot and each frozen proof a prefix slot.
Raft leaves those slots zero. QuePaxa requires the matching configuration
and prefix. Untagged split envelopes are rejected at the decoder.

The SSD2 command binds the old activation, ordered placements, copied
sequence, transition boundaries and signed parent positions. Decode keys
as bytes. Recompute ownership, seals and the successor from those inputs.
Resolve live placement keys on admission and immutable root enrollments
on a cold snapshot. A failed or competing command cannot overwrite a
decision. A committed decision requires forward recovery.

Keep the current routing receipt until the successor cover is complete.
No reader writes this record. The decision authorizes installation only.
The final publication must atomically replace the routing receipt and
range membership, consume the decision and retire the split. Snapshot
replacement must reject a missing or changed in-flight decision unless
it can prove that publication. Qualify online splits with leader loss
before and after the durable decision.

Publication requires the enrolled receiving owners to attest the same
decision at their mounted positions. The applied metadata index alone
cannot confirm success because a stale proposal can apply as a no-op.
The leader reads back the decision identity from the installed receipt.

SAC5 stores one 137-byte record and one 32-byte freeze digest per
successful split or merge. Each record binds the predecessor, decision,
transition fence, two group IDs and both physical topology epochs. A merge
also records the donor identities and the location of its boundary bytes.
On snapshot installation, reconstruct the prior ranges in reverse and
recompute the physical and logical cuts. Existing lineage, freeze digests
and boundary bytes must be exact prefixes. The first new record must
consume any local decision. A cold replica validates the partition and
lineage from replicated state. Limit each history to 4,095 successful
changes and the 4 MiB record budget. Check both limits before freezing.
A split records its parent and both children. A merge records both
adjacent parents and the retained receiver. The next transition checks
the bounded, reversible lineage before reserving space. No query or
ordinary write creates a topology record.

### Two-parent merge

The metadata leader nominates adjacent ranges from a single installed
cover. Both must use the same consensus engine. A committed freeze binds
the previous cover, attempt and both roles. The donor seals first. Its
signed progress includes the copy digest, ordered position and placement.
The receiver obtains pages only for that frozen donor and checks the
ordered primary bytes, original timestamp and version information. An
empty donor still carries the high-water mark for deleted versions.

The receiver keeps its old public bounds. An ordered checkpoint reserves
the disjoint interval and clears abandoned private rows before accepting
the first page. A retry can omit a previously copied document. Remove
both references to its adopted single-output proof with the deletion
itself, after verifying the current authority, both revision stamps,
receipt and reference keys. Keep the primary and artifact tombstones.
Each ordered page commits its last key with the rows.

A hidden page cannot reserve or consume a replay position. Date the
receiver's new ordinals from the committed journal head in its storage
transaction. The receiver's old bounds exclude those ordinals from
public reads. A speculative reservation can disappear on restart. Even
the first unreserved position could belong to the next ordinary delete
if the successor has no index to feed. Both delete paths reject an
ordinal whose tombstone predates its creation before encoding it.

Reacquiring the same attempt resumes at that durable key. Before sealing
the receiver, the storage owner checks the complete copy with one pinned
read. The signed proof binds the source cut and receiver progress. Both
consensus engines use this protocol and check their own leadership or
quorum prefix. A fresh metadata leader recovers the work from the
replicated transition, freeze, decision and per-owner progress.

Under the same catalog fence, replay the receiver's mapping over each
incoming row, even when its sidecar list is empty. Active authored fields
and external vectors must reproduce the exact set of artifact keys and
bytes. Where the store issues publication receipts, require a positive
source version for those outputs. Before ordered apply can advance the
copy cursor, every active authored vector must have a prepared acceptance
bound to its primary row, timestamp and artifact. Preserve historical
artifacts outside the active plan. A replica that has yet to open its ordered index plan
cannot attest that the donor is incompatible.

One index incarnation has the same coverage generation on all voters.
An unchanged producer refresh may submit a subset of definitions.
Compare the **complete** installed set, including producers declared
inline by indexes, against the ordered inventory. Reorder only an exact
permutation of the same recipes under the current source authority and
transfer fences. A different generation or definition stays fenced.
An observer cannot synthesize producer evidence by running inference.

Treat a caller-supplied output on a generated field as authored only if
the pinned inventory attests a self-owned output. Validate the raw field,
its primary revision and the acceptance record together. Preserve the
authored value even on a replica without the inference provider. An
absent or damaged generated receipt never qualifies as an override.

An edit to a source row can retain an external vector. Validate the
existing receipt, source version, catalog and output bytes on the writing
owner, including when the local reader is quarantined. Revalidate the
receipt and output revision at commit before binding it to the actual
source postimage. Conversely a vector-only write retains the pinned
input position and checks it again inside the output transaction. A
change of input aborts the edit even if the document bytes are identical.
Require the explicit writer's bytes to equal the final output. A later
replacement or deletion wins.

Keep both physical positions independent. ANA2 receipts still describe
an input and output written together. For a partial edit, ANA3 binds the
document key and input position together and keeps the output position
in the retirement slot. Both use the same bounded record and compare
against the current pinned revision keys. The unchanged stream gets no
synthetic revision or replay work. A header alone never confers authorship.
A generated vector still requires the producer proof for its exact input.

Each row carries the exact authored vector bytes and, for a generated
base vector, a producer proof bound to that source revision, definition,
generation and output. Vector bytes contribute to the same ordered image
digest as the primary row. Transfer pages preserve binary keys and version
clocks. Ordinary writes cannot supply these fields. A receiver checks the
producer catalog and donor pin before proposal and repeats validation on
ordered apply. The receiver issues a local proof at the new receipt and
keeps the donor evidence as provenance. Private copy pages do not count
toward public coverage. The successor credits a verified output once in
the range expansion transaction. Missing outputs go through ordinary
producer classification. Cleanup outside the active range discards
retained markers without decrementing already narrowed live counts.

Bind the output kind to the installed recipe. Dense output must have the
expected width. Sparse output must contain a canonical posting, which can
be empty. A fixed dense width and a sparse posting are not interchangeable.
Use the same generated frame for both. Verify the producer reference,
source revision, reverse reference, receipt and output bytes together.
A malformed certificate or a dangling producer reference on a frozen cut
refuses that image. A failed storage read or unavailable authority cannot
certify a refusal.

QuePaxa requires atomic publication for generated vectors. Check this
on the donor before the first seal, even with no output rows. Direct
vectors are independent of the producer policy. Raft can also transfer
progressive base vectors. Neither engine may treat a stale cursor as an
incompatible row. Before signing a deterministic refusal the owner
revalidates the exact observed prefix. An overtaken page resumes from
durable progress. On streamed snapshot install, copy the bounded route,
lineage and original split bounds before replaying another control block.
Verify the primary against that route before sealing the generation.

A transient failure leaves the attempt resumable. During a freeze, the
selected signer can lose the expected prefix to a concurrent close or
be waiting for its local catalog. Both the direct call and authenticated
RPC preserve those deferrals. Reinspect from the durable cursor on the
next recovery turn. The same rule applies if the first reply was lost
and the selected voter replies busy to the subsequent inspection. A
faster follower cannot establish that the original signer was lost.

Unsupported auxiliary
rows cannot be dropped to make a copy fit. A verified incompatible-image
reply from a selected parent can start rollback before the decision.
Rollback releases the receiver seal and invalidates its staged attempt
before the donor resumes. After the decision only forward recovery is
legal. Publication requires receipts for the exact successor cover.
It retires the old donor placement and publishes the enlarged receiver
atomically. A cold metadata install must validate both parents, including
the donor absent from the successor cover. Reconciliation reads public
and staged placements, split records and merge records from a single
metadata transaction. Combining an old transition with the new cover
could otherwise reject a completed move during restart.

The delivery RPC addresses the retained parent first. The receiver
maps that identity and the donor to their original positions before
checking the ordered proofs. Only a newly split daughter inherits
the source as its single predecessor. A frozen merge image keeps
its full published interval and its native seal. A split image with
a shortened interval needs its separate split journal.

Copied documents are outside the serving range until the receiver
installs the successor. A replay worker would skip these rows and still
advance its cursor. Only cleanup deletions enter replay during copy.
The receiver reuses its donor proof scan to stage bounded key pages
in the same native transaction as the union, primary source revision,
coverage metadata and applied receipt. The primary keys and versions
are the source of truth. No additional document snapshot is needed.

Reserve journal and replay memory for each page. A failed page, digest
mismatch or preflight abort releases all reservations. With no catalog
consumers, CREATE INDEX can scan the installed range later. After commit
the receiver adopts the bounds, retires prior cuts and transfers each
reservation to ordinary replay. Workers receive the new target after
apply admission is released. Recovery reads the journal without relying
on any notification. A duplicate receipt creates no new target.

Publication reserves the retired group ID with the decision digest
in the same metadata transaction that removes its placements. This
record survives table deletion. An incoming snapshot cannot erase
or change an existing reservation, revive a donor as an active range,
or attach a new replica to it. A later split at the same boundary
derives a fresh group ID from the new topology epoch. A retry of an
outstanding split reuses that attempt. Metadata and data projections
bound their retained successor histories to 4,095 transitions.
Metadata checks the remaining byte and transition budgets before
sealing the parents, including when a merge reduces the range count.

A standalone image with unmarked document tables is local to
standalone storage. Its bytes cannot authorize a first distributed
install. The destination must already have standalone authority on
the main metadata group.

Raft and QuePaxa record the same native statement format in the metadata
incarnation at the first reservation. Extension 14 has a fixed two-byte
marker. Apply, recovery and snapshot installation reject partial extensions
5 through 13. A stale command cannot lower the requirement or clear it when
the last table drops.

Both catalogs use the same [transition tags](../../zig/pkg/antfly/src/metadata/storage/apply_store.zig).
Preparation and activation use 147 and 148. Split and merge steps use 149
and 152 respectively. They share decision tag 150, publication tag 151
and witness page tag 153. Preparation and activation verify each
placement against its actual catalog binding. Split reservation
requires every ordered parent and carries a single bit for
mounted authorization. Later phases cannot substitute a parent list.
Tags 135 through 146 are retired. This boundary only affects pre-release
distributed tables. Lite keeps its existing file format.

Validate the active receipt digest, table fence
generation and source attempt. Compare the preceding phase too, since
the fence generation can remain constant through intermediate steps.
Allow only prepare, peer bootstrap, delta replay and pending cutover in
order. A rollback first wins an ordered transition to rolling back.
A committed decision excludes rollback and subsequent phase changes.
Only catalog publication can finalize the split. Use the ordered
freeze, copy and release operations throughout reconciliation.

For a timeline BEGIN, capture the applied data prefix and then check
the metadata leader's transaction admission index. An active split can
leave both the route and its epoch unchanged. Even a cached route must
pass the transition check. Repeat the check whenever the prefix changes.
The data leader consumes the next empty slot under its Raft mutex.

A reader can encounter the topology change before it has pinned the
entire cohort. Only an acknowledged 503 with the exact owner response
`TopologyChanged` during admission, ranked preparation, fencing or
pinning can restart route acquisition. Poison the failed handle, unwind
all owners and resolve the whole statement under its original deadline.
A refusal during evaluation, including temporal reduction or final
validation, cannot authorize replay. Report loss of the distributed
read as unavailable. An existing snapshot or paging continuation must
report loss of its cut and cannot switch to the new cover.

Before copying, the metadata leader reconstructs the old cover from
the active receipt. It challenges every prior owner on a round bound to
the leader term, transition record, activation and fence generation.
The data leader captures its Raft prefix before asking the metadata
leader for a linearizable grant. That grant requires the exact active
PREPARE row, current round and prior group. A delayed request cannot
obtain a new grant once the round ends.

Each owner reasserts its existing close at the exact next Raft position.
A BEGIN authorized before admission closed has either lost its slot
or left transaction debt visible to the native parent check. A later
PREPARE requires a local BEGIN. The signed result binds the round,
installed activation, mounted root and placement. The leader must verify
the entire roster. A transient read failure cannot attest to debt.
An unresolved transaction requires ordered rollback because decision
delivery can itself need a stable topology. Only a clean round enables
source PREPARE. The term-scoped result is disposable. A new leader
repeats the round from the replicated split record.

The physical table ID, storage name and durable timeline determine
the split protocol. A new leader must be
able to finish that work without resolving the original public alias.
If the active split basis is unavailable, discard stale copy observations
and reject new admissions or cancellation proposals. Never translate
either proposal into an ordinary range mutation.

A placement version is part of the signed owner identity. Serving
placements retain the physical byte watermark from cutover. Compaction
and copying can change disk usage without changing a single document.
Bumping the version for those changes invalidates a frozen owner even
when the same replica remains leader. Logical document count advances
still update the persisted relocation floor in case store reports
disappear. New targets and draining sources sample current evidence.
Membership, store, root and actual serving-state changes still require
the ordinary placement checks.

Before freezing, record the complete decoder vote as
`statement_decoder_v1` in the topology activation with the numeric
floor, cluster incarnation, protected member count and membership
fingerprint. One statement decoder covers the complete native protocol.
A generic numeric proposal cannot create or erase the vote for the same
roster. QuePaxa certifies its mounted quorum through its own enrollment.

Once a freeze is durable, an election can leave the previous leader
unreachable while the source is already sealed. Allow a replacement to
use the proof for a matching decision, ordered rollback, retirement or
publication. Never require a downed voter to sign off on its own absence.
New work still requires a live probe. Recheck current membership and
term under the runtime lock at append. A different roster, incarnation,
legacy activation or mixed decoder requirement needs fresh evidence.
A numeric version alone never proves split support. Installing a
snapshot cannot discard the named proof for the same incarnation and
roster. Before restoring replicas, the executable hosting Raft reads
the applied metadata incarnation and rejects missing statement
support. This also applies with a separate storage process. A stale or
empty local projection cannot establish the cluster's current floor.
Require a rejoin test against the persisted decoder floor before release.

Entering pending cutover stores a canonical SSF2 request and its digest
on the table fence atomically. It records the exact prior placement,
destination, epochs, binary bounds and acknowledged copy sequence. It
authorizes collecting seals while the transition remains pending. Only
the matching signed SSD2 can consume it for installation. Rolling back
keeps SSF2 until every prior owner has retired the request. A replacement
leader reads the descriptor from Raft state even before a decision exists.

Snapshot installation checks the descriptor against the fence, transition
and physical cover. A rollback cannot return to cutover at the same fence.
Every successor requires a nonzero freeze digest, even if a voter missed
the corresponding decision. A merge donor stays retired after the table
is dropped. A follower that missed both merge publication and DROP must
verify the exact decision through the retired donor record, the unchanged
metadata incarnation and an empty inactive fence beyond both operations.

Rollback must retire delayed freezes. Capture the data leader term,
configuration, owner and applied prefix before checking the exact
pending cutover under a linearizable metadata read. A freeze proposal
can consume only the next position on that unchanged prefix. Require
an empty speculative suffix. Discard authorization on a retry.

The coordinator sends the table, group, SSF2 digest and requested action
over the authenticated installation RPC. Each recipient independently
resolves that descriptor at the current metadata leader after capturing
its own applied prefix. It verifies the table identity, phase, descriptor
and active transition before acting. Requests cannot supply a seal,
signing key or purported applied position. The owner checks authority
again before replying. A lost response can be reconstructed from the
exact seal under the same plan.

On Raft, ask the enrolled signer for the exact seal first. After an
election a follower can return the existing committed receipt under
the same grant, placement and copy sequence. It cannot append a seal.
A receiver must still prove the donor's sealed image. Seal the receiver
last, retire it first on rollback and keep the certificate in range
order. A dropped reply or a busy signer leaves the attempt pending.

A data election can replace the physical signer before SSD2. The new
leader may attest the change against the request digest, table and group.
The controller verifies its store root, voter placement, membership
version and signature before requesting rollback. An unreachable peer
alone does not establish replacement. Never transplant a seal into a new
plan. Release checks the original seal and copy sequence with the current
mount's native owner domain. Each changed signer's acknowledgment also
binds the actual store, replica, placement version and primary root. The
terminal metadata check verifies those mounts under the unchanged logical
cut. A committed SSD2 continues through successor installation instead.

Rollback can start before any parent received a freeze. In this case
the leader recovers the logical cut from the activation receipt, ordered
range cover and current transition fence in one metadata transaction.
Each serving voter proves its current mount against that cut. SAR2 carries
the resulting cover, exact rolling-back row digest, attempt, original
interval and binary boundary for a single delivery round. It has no
successor or seal authority. If the first PREPARE never ran, the source
can lack a raw range projection. Validate the interval against the
installed route digest before writing both the missing projection and
cancellation tombstone in the same Raft application. An existing range
must agree after restoring any narrowed suffix. A replay cannot replace
a conflicting projection or reopen the canceled attempt. The leader serves these bytes only in the originating term
and rechecks the durable transition under a linearizable read for every
grant. Losing the bytes or changing a signer requires fresh discovery.
No read or recovery probe writes publication history.

The source can record an ordered cancellation when PREPARE
never arrived. Require the original full range, no seal and no conflicting
attempt. Clear any earlier finalized attempt's acknowledgment when
recording the cancellation. Delayed PREPARE then observes the terminal
record. Between PREPARE and START a snapshot may omit the delta counter
only if there are no deltas or acknowledgments.

After metadata enters rolling back, every original owner needs a new
ordered barrier. Release a matching seal or append a close at the current
floor if unsealed. Both consume a position. An earlier freeze either
won and must be released or can no longer match its captured prefix.
Read the effect position and seal with the raw membership watermark.
Compare them with the native head after apply. A no-op can advance
the watermark without changing the effect position.

Sign the unsealed position against the physical cover digest, fence
generation, exact rolling-back row digest and any retained SSF2. A later
unsealed write at the same owner and term can satisfy readback when both
heads agree. Resample lagging heads within the original deadline without
reproposing. Apply verifies every
signature against current enrolled owners in cover order, in the same
transaction as the active receipt, complete range cover, decision
absence and final transition. Missing evidence leaves rollback pending.
A replacement leader can collect fresh barriers after a lost reply.
These are topology operations only. Ordinary queries need no receipts.

For every step, verify the outcome with a single metadata read
transaction. Compare the expected activation, resulting fence generation,
active count and digest of the exact transition record. Refuse a step if
a decision is already durable. Check leadership before and after this
read. Duplicate delivery can acknowledge the same state without adding
a new admission or consuming another attempt.

The named data-plane `statement_version` covers schema and index changes,
source retirement, replacement fences, drain, installation, persistent
routes, ordered copies and successor publication on Raft and QuePaxa. An ordinary decoder vote cannot prove
statement support. Each mounted peer answers a dedicated probe and the
resulting barrier survives recovery. A voter verifies the same version
on restart. Earlier drafts are invalid barriers. Existing Lite roots keep
their on-disk format. Raft voters agree on a transport before installing
the statement marker. A protected checkpoint still needs a live roster
probe and explicit pins. A new leader cannot infer that permission from
the durable marker. A private split daughter verifies its imported prefix
before ordering the marker. Only a stable placement, primary identity and
copy sequence may sign the resulting cut.

Every applying replica checks the daughter checkpoint position and
narrows the range atomically. Rollback restores the raw source range.
The source orders PREPARE, START and acknowledgments in
close entries. They leave the native document range intact. Admission
samples the data prefix before asking the metadata leader to check the
active receipt, phase, attempt, parent, daughter and split key digest.
A live owner with no unresolved debt must match the raw position. The
permit covers exactly one next log slot. A competing write, configuration
change or leader transfer requires a new sample. Ordinary BEGIN also
samples its slot before checking transition admission, and a vote requires
that participant's BEGIN. No raw FINALIZE command can publish a child.

The retained parent keeps its lineage and incarnation. A complete
participant journal can survive that cut if the ordinal and durable
roster match and every participant is resolved. Ordinal zero also needs
certification. Local follower compaction to a retry receipt must not
change eligibility. Rebinding to a different incarnation still requires
ordered removal of both full and compact evidence. Retry retention is
independent of the split lifetime.

The ordered source PREPARE includes the original range.
The installed digest authenticates both bounds. A voter without a raw
range stages those bounds together with preparation and its watermark.
An existing conflicting range fails admission. This keeps followers
independent of projection seeding done only by the proposing leader.

Replay isolates each source action inside a batched Raft delivery. START
requires the prepared identity. A nonzero acknowledgment must name a
real delta entry because writes to the retained half leave holes in the
Raft positions. Only an acknowledgment at the current delta head can seal.
After a transactional delete, a follower may reach START without having
rebuilt its document projection. The native owner can then repair the
whole original range at the matching effect position while preserving
the narrowed routing range and delta log. The root marker stays absent
until the last repair page commits. A statement route rejects legacy
unverified captures even after a failed repair releases its mutex.
Verified capture requires both the root marker and the current watermark.

Destination checkpoints establish the typed destination protocol before
copy verification. Inspection must never upgrade an owner. An ordered
split starts its private copy at delta sequence zero. A new proposer
can recopy from the first page without changing that reservation.
While the child is hidden, replay all changes since START. Filter puts
and deletes to the child interval and deliver empty sequence barriers
for left-only entries. The final matching acknowledgment is the first
point at which the copy can be sealed.

Standalone metadata voters use the same recovery scans as co-located
voters, with remote delivery for every participant. Each scan has its
own cursor. The ordinary transition driver still observes progress
and schedules preparation and copying. It rechecks the active attempt
before dispatch and leaves publication and rollback to the signed
timeline protocol.

An already committed successor replays against the mounted receipt.
For a source that still owns the pre-split range, compare the complete
frozen parent, including the plan, range and copy digests. The replay
probe uses the parent result layout so these fields survive the storage
ABI. It retains replay's ordered receipt validation and admission rules.
The normal progress probe still refuses sealed ranges.

A raw source can be locally finalized before its peers have installed
the successor. The control loop must not infer a catalog update from
that observation. Only atomic publication can replace the current
ranges, install the new activation and mark the transition finalized.
The same distinction applies to local cancellation and signed retirement.

A catch-up acknowledgment leaves writes enabled. If the source advances
beyond the selected cursor before the ordered seal, the current voter
can sign the higher cursor against the exact freeze request. Metadata
checks the source group, mount, signer and strictly increasing sequence
before ordering rollback. Delayed replies for other cuts and inspection
signatures have no authority to cancel. A timeout leaves the attempt
retryable. If a write wins the next log slot, the seal must resample.

Reconciliation resolves the exact public
binding to its table ID and physical name. It samples the activation
digest and transition fence together in one storage read. Both the
sequential and batched planners submit the same conditional command.
Source preparation, bootstrap and replay advance separately, even if
the first reported copy is caught up. Observations never finalize a
split. A full cover of 4,096 ranges has no room for another daughter.

During replay the metadata leader reconstructs the sorted parent cover.
It requests independent signed positions from the current voters for
the source and hidden destination. The challenge binds the activation,
term, fence, row, attempt, namespaces and binary bounds. The destination
reads its bootstrap marker and cursor through a lease on the exact
hidden mount. The source needs an explicit acknowledgment at its delta
head, even at zero. The roles have distinct signing domains. A new
leader can repeat selection without a history of earlier probes.

These observations guide selection only. The ordered source seal
checks the cursor again. The apply path independently verifies the
old and projected routing epochs, membership and frozen parent
receipts. Each successor checks the native copy before installation.
Only the final metadata command publishes the routes.

The metadata leader requests `restore_and_retire` so an older owner
cannot acknowledge by releasing the seal alone. The source pairs the
ordered release or unsealed close with the exact transition, attempt,
destination, prior cut and binary boundary. Both proposal and replay
check the original range digest against the installed route. Restore
the raw range, remove delta and acknowledgment state and persist the
terminal identity in the same raw batch as the new effect position.
The native owner retained the original range throughout. Wait for its
matching applied position before signing. A retry after a lost reply
uses a new close and requires the matching rolled-back terminal plus
full restored bounds. Other parent groups need only their ordinary
release or close.

A delivery request names a table, group and decision digest. The data
leader resolves the committed SSD2 and historical parent key together
under a metadata read barrier. The daughter uses its source's signer.
The current receiving owner signs its own acknowledgment. Project the
new bounds and descriptor from the old authoritative route and the
committed split. Preflight the raw controls and run the native transition
in an aborted transaction. A probe can reject a proposal but can never
supply an installation receipt.

After peer checks, reread the metadata decision and recheck the exact
data term, mount, configuration and applied prefix. Append one control.
The leader permit is specific to either a sealed predecessor or a copied
destination. It cannot authorize a forwarded entry or a batch. Replicas
derive the successor from the committed bytes and their own local mount.
The raw projection may become durable before the native transaction.
Recovery signs only after both match at the same term and index. Retry a
lost reply by reading back that installation. A stale reply cannot
publish the cover after the decision or receiving enrollment changes.

The receiving group can have an ordered checkpoint before it acquires
a timeline. Read its native predecessor under the projected descriptor.
Bind that position to the successor command, raw installation record,
native receipt and signed acknowledgment. The destination compares its
own checkpoint on apply. Retained owners must instead use the frozen
parent position. No-op entries can make the host applied index larger
than the native checkpoint.

The retained source still has its original native bounds when frozen.
The raw projection has already moved to the left interval and retains
the split marker, delta sequence and acknowledged copy. Validate those
controls before staging raw cleanup together with the new route, ordered
head and applied watermark. The native transaction compares the original
bounds, boundary, signed right interval and copy sequence. It commits
the narrowed range, history cut, index coverage, cardinality and successor
receipt together. Only after commit may the in-memory range change.
A separate finalize entry would consume the predecessor needed by the
successor. On replay, the original range is admissible only with the
exact frozen parent. An already installed receipt requires the new range.

Raw snapshots carry a bounded chain of route changes for lagging replicas.
Each 224-byte transition records the two route digests, original drain,
frozen control and new local position. Check the existing prefix and the
first unseen transition against the local owner before accepting a newer
snapshot. This history changes on topology transitions alone. Ordinary
queries neither append to it nor consult it to choose a read timestamp.

During cold recovery the raw projection may already hold the successor
while consensus redelivers an entry from an earlier range. Match the
entry, including term and payload, with the durable projection and
identify its route in the validated chain. Reject zero parent digests
even on an empty receiver. A gap between freeze and installation is
not evidence of a statement effect. The mounted receipt must match
the exact final frozen parent or belong to the current range between
the installation and the raw projected head. Check both terms for an
equal log position. Coverage lets replay move forward without applying
the entry again. It cannot supply the original outcome of an outstanding
client request.

The successor starts at the greatest logical assignment or close of every
parent. A child receives no history before this instant. A retained parent
database must match the exact drained receipt and clock again at install.
New roots install the same floor through ordinary baseline apply. Both
paths atomically bind the local ordered receipt, row floor and close.
The checksummed STL4 installation head includes the destination bounds,
local predecessor, retained receiver ordinal (if any) and ordered parent
receipts with their owners and both clocks. Truncation cannot turn it
into an initial activation. The next ordered effect replaces this head
with an ordinary STL3 record, reclaiming the 235 extra bytes. All replicas
must recognize the seal, release and installation formats before admitting
handoffs. Validate this head on
duplicate apply and read-only acknowledgment recovery. Equal floors alone
cannot distinguish a different contributing parent or an initial baseline.
The first new assignment must exceed the inherited floor. Never compare
Raft indices from different groups to determine this time.

These storage operations alone do not authorize route publication.
In particular, the split destination can mark a bootstrap complete before
catch-up has finished. A repeated completion can even be a no-op. Seal
the drained source at its final delta sequence. During initial install
the destination verifies the persisted range, completed bootstrap,
transition, attempt, group pair and exact copied sequence in the native
baseline write transaction. The parent proof binds the destination
bounds and copy evidence to the same transition. Duplicate apply and acknowledgment
recovery use that evidence even after bootstrap marker cleanup.
Acknowledging pages cannot substitute for the source seal. Use the raw
Raft split delta sequence, which can advance by sparse log indices. Even
zero requires an explicit sequence and acknowledgment. Validate the
attempt and predecessor at the same cut. The embedded delta allocator can
reserve numbers before commit. A participant decision can invalidate the
projection, so a matching sequence alone is insufficient. Reconcile the
authoritative native rows and verify projection root continuity first.
Metadata must bind the transition attempt and prior activation to the
exact new cover, final copy and destination receipts. Publish the cover,
activation receipt and new route fences together and invalidate the prior
frontier. A partial install cannot expose a child. Keep the old route
fenced while recovering the attempt. Legacy split and merge commands
cannot certify this change and remain blocked on activated tables.
