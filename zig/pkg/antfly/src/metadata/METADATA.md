# Metadata Control Plane

This file is the current-state note for Antfly's metadata/control-plane layer.

See [the roadmap](../../../../ROADMAP.md) for project sequencing,
[Raft](../raft/RAFT.md) for the default replication mode and
[QuePaxa](../../../../lib/quepaxa/README.md) for the opt-in voter profile.
The metadata layer owns application policy for both distributed modes.

## Ownership

The metadata layer owns:

- desired table and range topology
- canonical mutable table semantics required for Go-contract parity
- placement and replica intent policy
- split and merge administration
- reconciliation between desired metadata state and observed replica state
- store membership, liveness, health, and capacity signals
- metadata service/server and admin/status surfaces

Each replication backend owns its own

- hosted group lifecycle
- transition execution/runtime status
- read safety and work assignment proofs
- durable replica state and recovery

## Current Shape

Completed or substantially in place:

- hosted metadata service/runtime boundary
- metadata transition records and transition driver
- real split/merge coordinator-backed execution
- service-owned transition queue and restart recovery
- leader-scoped enrichment runtime with readable-lease gating
- `MetadataService` and HTTP/admin server surfaces
- table/range topology state in
  [state.zig](state.zig)
- desired table/range workflow in
  [table_manager.zig](table_manager.zig)
- pure reconcile planning in
  [reconciler.zig](reconciler.zig)
- placement planning in
  [placement_planner.zig](placement_planner.zig)
- store status observation and liveness/capacity ingestion
- metadata admin/status snapshots for topology, stores, placement, repair, and
  rebalance inspection
- metadata HTTP/admin endpoints in
  [http_server.zig](http_server.zig)
- stepped multi-node metadata VOPR tests in
  [vopr_harness.zig](vopr_harness.zig)

Both distributed engines apply ordered commands to the same durable
[metadata projection](storage/apply_store.zig).

## Adding a catalog operation

1. Define the request in [Call](../system_catalog/server_call.zig) and the
   response in its application module. Keep storage identities and ownership
   proofs explicit.
2. Declare access, authorization, submission tracking, decoder requirements
   and retry behavior in [operation_policy.zig](../system_catalog/operation_policy.zig).
   Ordinary operations use the shared catalog envelope. A new binary format,
   grant or membership proof needs a corresponding contract and tests.
3. Implement the operation in the [shared dispatcher](../system_catalog/operations.zig)
   or its [lifecycle registry](catalog_lifecycle.zig). The
   [request session](catalog_session.zig) supplies the certified read,
   conditional submission and exact applied receipt. Retain the original
   read position throughout validation. Keep waits outside admission locks.
4. Exercise the shared behavior on the two hosted profiles. From `zig/` run
   `zig build antfly-catalog-contract-test -Dstrip=true`. The gate runs the
   catalog and data gateway test roots separately. Each must select the
   declared tests and run without skips. The storage owner's routed history
   barrier is covered by `zig build history-resolution-routed-test -Dstrip=true`.
   For root and receipt changes run
   `zig build antfly-metadata-proof-policy-test -Dstrip=true` and
   `zig build antfly-sql-catalog-command-test -Dstrip=true` for the
   enrollment and cold replay checks.

The ordinary request path needs no new switch in either engine, the gateway
or startup code. An exhaustive policy and handler are required for every
call. The [capability binder](catalog_capabilities.zig) checks production
callbacks at compile time. A gateway enables negotiated features only when
every configured metadata endpoint supports them. Older peers contribute
only the released feature mask.

The [paired process tests](../../../../e2e/antfly/test_replication_recovery.py)
drive public requests through the metadata and data listeners. Each voter
must answer its own capability request without forwarding. The
[paired report](../../../../e2e/antfly/replication_matrix.py) records the
feature mask and routing version range only after a successful teardown.
It compares the complete advertisements for the same executable and host
configuration, including any bit added after the original feature set.

[Gateway delivery](../data/remote_catalog_delivery.zig) pins the endpoint
order and spends one request budget across discovery and delivery.
A compact topology response identifies ordinary coordinators and assigned
workers. A gateway can stop probing at the first suitable endpoint. The hint
grants no authority. The destination still checks the current assignment
before accepting worker commands. Privacy policy writes and scan creation
require this worker because both can stage private scan data.
An endpoint exposing only Raft topology retains the elected-leader preference.
After a cold restart, a voter can answer topology probes before it can
accept writes. Direct requests can repeat discovery while the assignment or
election settles. Each additional pass leaves at least a quarter of the
original budget for delivery. Forwarded requests keep their original hop
and campaign limits.

An unsent request or an explicit rejection before admission can try
another endpoint. A 503 alone supplies no such proof. The
[shared schema recovery test](../../../../e2e/antfly/test_metadata_mutation_discovery.py)
first rejects an attempt before admission, then substitutes a second 503
for a committed reply. The gateway reports an unknown outcome, and cold
recovery must observe exactly one schema version. A rejected
conditional proposal can be rebuilt only when the next attempt carries
the same precondition. A coordinator must consult its own durable step.
Losing a response or failing to copy an applied result invalidates the
cached view without authorizing another write.

[Journaled SQL handlers](../api/sql/recovery/catalog_recovery.zig) pass the
result of the mutation to `journaledReply`. Only `MetadataMutationNotApplied`
proves the command missed admission. After a possible submission, look up
the original request in the catalog journal. If its outcome is still
unknown, return the recovery token to the caller. Creating a new request
identity here could apply the operation twice.

## Request and worker lifetime

[Hosted application startup](hosted_catalog.zig) wires storage sources,
routers, catalog sessions, authentication, the public handler and the
background runtime. The attached session journal determines whether the
host can advertise SQL command ownership. The local API, restore validation
and capability negotiation all use the same restricted source.

An authenticated SQL issuer can outlive its assignment as catalog worker.
`catalog_sessions.zig` selects a journal when each issuer transaction opens.
Local and routed compares share the issuer's write gate. The remote protocol
uses a consistent read cut and a conditional compare bound to the group
incarnation. Work carrying a metadata assignment stays local and must match
the current assignment at admission. An ownership change never transfers an
open compare to another worker.

Advancing a SQL publication and acknowledging collection both require a
local assignment. The [catalog policy](../system_catalog/operation_policy.zig)
marks these calls so the remote client and RPC receiver reject them
before submission. Even a signed administrator request cannot delegate
that assignment. The metadata worker revalidates its token at admission.

The public SQL endpoint admits ordinary statements, prepared execution and
managed receipt lookups on the issuing gateway. Schema rewrites, type
retirement and population jobs acquire the restore assignment when they
need the local job queue. The queue checks the captured generation and
incarnation under its lock before returning a retained result or accepting
new work. Table and cluster restores retain that same assignment across
manifest reads and pinning. Ownership reads that need quorum repair can
be retried before admission. A lost response after submission still
requires observation.

A dedicated PostgreSQL replication spool belongs to the host. The public
handler and replication source worker borrow the same opened store. Both
hosts size their HTTP executors for routed index replies and use the host
transport for SQL peers unless the operator supplies an override. Routed
data clients and SQL forwarding inherit the peer TLS minimum and CA file.
This also applies when the catalog opens a separate client for data RPCs.

A batch can encounter an unavailable catalog while resolving its first
table binding. That lookup and the native route probe run before any
writer is called. They use the same explicit precommit refusal as integrity
reads, with a retry interval. The client must never infer that refusal
from an HTTP status alone or from a timeout after submission.

Both hosts bind scheduling and assignment capture together for catalog
and restore work. [QuePaxa's hosted mount](quepaxa_hosted_catalog.zig) supplies
the application callbacks separately from listener authentication. The
shared issuer lookup checks metadata membership first, then resolves data
gateway issuers through the store router. An unreachable metadata issuer
cannot fall through to a gateway with the same node ID.

During shutdown stop ingress, cancel and join the jobs that call back into
the API, then drain the handler and sessions. Release storage owners only
after the last job borrowing storage has finished. The
[admin listener](http_server.zig) owns outstanding diagnostic and control
snapshot transfer pages. Both hosts use the same constructor and release
those pages on shutdown and partial startup failure.

[Maintenance](catalog_maintenance.zig) captures the full group assignment
once per scheduling pass. A job checks that assignment before planning
and carries it into submission. Every workflow declares its queue, deadline
and dependencies. A saturated queue or a lost reply leaves the next pass
to read durable progress. Control and lease renewal run independently of
remote provisioning and recovery.

[Relation reconciliation](relation_reconciliation_worker.zig) selects the
generation to migrate, prepare or publish from a single applied observation.
Raft drives one nonblocking step during service progress so it can apply its
own pending receipts. QuePaxa queues a bounded burst and placement scan under
one assignment. The certified prefix covers both the assignment and the work.
A transfer, including a return to the original node, invalidates this prefix.
Every replica expires local publication proofs even without an assignment.

[Changefeed pressure recovery](catalog_pressure.zig) runs on its own queue.
The assigned catalog worker scans bounded pages. A candidate needs a fresh
signed observation from the serving data replica before a reset. The same
deadline and assignment cover the probe and the conditional write. Gateways
retain the data-side trigger until all configured metadata peers advertise
the recovery worker. Triggers carry no permission to change a grant.

The [changefeed scheduler](replication_source_schedule.zig) gives snapshot
and streaming work separate scan positions and time budgets. It resets
both positions when the full assignment changes. The durable source
checkpoint still controls what data may be replayed. Shutdown, loss of
authority or an uncertain write stops the current pass.
[Retained delivery](../api/hosted_completion.zig) uses a single catalog
observation to find the serving placement, its health and its address.
Leader-based placements require an eligible leader. QuePaxa placements
require a serving voter. The receiver checks the original route fence.

The [backup cohort client](../api/backup_cohort_catalog.zig) carries the
checkpoint grant on the conditional write and on the reads used to resolve
lost replies. The same three operations are available through a remote
gateway and a colocated API.

The [API recovery driver](../api/catalog_recovery.zig) advances logical
publication, subscription apply and backup cohorts in separate queues. It
passes the queue's cancellation, deadline and work token to the API kernel.
[Publication routing](../api/publication_routing.zig) shares the request
budget across owner lookup, capture, receipt collection and delivery.
The destination validates the assignment. The catalog independently checks
the signed store evidence against the placement before accepting progress.

The [schema and index scheduler](catalog_publication.zig) and the recovery
driver discard their scan positions when the assignment changes, including a
return to the same node. [Restore dispatch](restore_dispatch.zig) opens the
job store for the current assignment before polling. The host records the
progress generation before each poll and checks it again after resetting
the wake event. An apply during the poll triggers another observation.
A QuePaxa worker checks the entire local assignment before polling again.
Progress never extends the interval between ownership checks.

Restore staging carries
the worker assignment through shared dispatch. The same assignment guards
the read and the conditional proposal, including after a lost reply.
[SQL population and native recovery](../api/catalog_population.zig)
share the same catalog call and admission checks. A worker must first open
the queue for the captured assignment. Under the queue lock, admission and
cancellation check the original owner, generation and catalog incarnation.
A retired worker cannot borrow a successor's queue.

[Table retirement](retirement/table/physical.zig) stores source and parent
acknowledgments in checksummed records. The fixed buffer reserves space
for a full native countersignature in addition to the placement and schema
evidence. The wire uses the actual length of the encoded receipt.

A deployment-level standby promotion requires a separate fence.

Both a catalog transition and a prepared transaction can carry a logical
capture proof. [Decoder admission](service.zig) checks the proof in the
encoded command and applies the higher of the operation and proof floors
before submission. Each backend certifies the activated decoder set.
[Managed enrollment](catalog_lifecycle.zig) checks publication readiness at
reservation. A successor must be able to finish publishing a sealed cohort
even when the former owner is unavailable for decoder activation.

[Point routing](../api/managed_point_client.zig) uses the highest reported
term in the enrolled voter set to pick an initial endpoint. The report
can be absent while a file mounts. It grants no permission to write.
The destination checks the signed grant and current assignment.
[Managed point writes](../api/managed_point_operations.zig) have separate
submission and receipt deadlines. Routing and preconditions share one
three-second admission window. A delayed quorum can use up to three more
seconds to report the original term and index. Both deadlines honor the
caller's tighter limit and cancellation. A timeout after possible delivery
leaves the outcome unknown. The gateway may try another voter within the
original admission window if the write was never submitted. For a write
without an operation ID, a voter can also prove that a different entry
replaced its proposal. The same mounted range must have durably committed
and applied a higher-term entry at the exact proposed index. The gateway
requires both `not-applied-v1` and `ManagedWriteSuperseded` on that 503
response. A new leader, a missing receipt or a projection conflict alone
cannot authorize replay. An identified write still needs its original
receipt because an earlier attempt may have committed at another index.

A managed document batch with an uncertain result returns HTTP 409, code
`managed_batch_outcome_unknown`
and `retryable: false`. It also carries the shared `unknown-v1` outcome header.
The [managed enrollment fixture](../../../../e2e/antfly/test_managed_enrollment.py)
closes a voter connection after a successful write and before the gateway
receives the receipt. It requires exactly one committed response at the
voters, no subsequent submission, and an explicit unknown outcome at the
gateway. The checkpoint workload also tracks the first write after election
and the 64 writes following transfer. It checks the public and decrypted
values at the same version after cold restart for all 65 keys. For a
compaction write with an explicit unknown result, it checks visibility
before transfer and again before restart. Once a row is visible it must
retain its value and version. A nonsampled key that never appears needs
matching authorized public and decrypted absence responses with successful
control reads. The fixture records these absences separately. Only direct
confirmations count toward the checkpoint threshold. This comparison works
for fresh keys with a single writer. A general client cannot infer which
operation produced a document from a later read.

For an identified relational write, the SQL client keeps the original
`MANAGED WRITE PREPARE` ticket and bound parameters through `EXECUTE`
and `OBSERVE`. A lost completion needs a fresh, authorized quorum read
of that operation. A failed read supplies no retry evidence. After a
successful execution, the client waits for its exact receipt. The
[checkpoint fixture](../../../../e2e/antfly/test_managed_enrollment.py)
uses the same ticket for an unresolved submission and checks the receipt's
term, index and outcome. An expired or conflicting identity is terminal.

The [range progress relay](../data/managed_range_progress.zig) wakes the
same driver as ordinary data groups on proposal, inbound peer traffic
and WAL completion. A checkpoint replacement attaches the incoming host
before switching owners. Driver shutdown waits for notifications already
in progress and prevents later callbacks from borrowing a stopped driver.

An exported [managed checkpoint](../data/managed_checkpoint_artifact.zig)
can appear on disk before the last voter probe and the durable WAL update.
The donor increments `antfly_raft_managed_checkpoint_compactions_total`
after completing compaction. The restart fixture checks both the new
counter value and the snapshot index on the serving voter before killing
it. The managed native range uses Raft data voters with either catalog.

For each [checkpoint transfer](../raft/transport/managed_snapshot_peer.zig)
the catalog authenticates the bootstrap ticket and checks the file plan,
ordered cohort, proof policy and both peers' pins in one read transaction.
The [authority response](managed_checkpoint_policy.zig) carries the digest
of the exact reservation, including the expected file and installation
digest. The receiver checks this against its mount and rechecks the local
owner epoch, reporter, donor term and voter set before using the identities
in the mounted cohort. A temporary loss of read authority returns HTTP 503.
An invalid peer proof still fails with HTTP 403.

[Table creation](../api/catalog_create.zig) prepares the stored request once
for REST and MCP. An initial foreign key reserves the hidden child and parent
support indexes in one publication plan. Both transports allocate the pending
and uncertain responses before submitting that plan, so either outcome has
the same publication, catalog and child IDs. Observe that identity after a
lost reply. Replaying CREATE can target a different generation.

[Post-commit observation](../api/catalog_observation.zig) sends one
[convergence request](catalog_convergence.zig) through the mounted source.
That request carries the caller's deadline and cancellation. A timeout never
starts a second observation through a weaker source. HTTP and MCP share the
create result, including visibility and repair outcomes. Schema confirmation
checks both table ID and committed version, so a same-name replacement cannot
trigger a repair against the wrong table. REST and MCP retain the resolved
table ID through drop forwarding and pre-admission retries. The catalog
checks that ID under the mutation lock, and only a matching commit receipt
authorizes cleanup. A committed drop waits for the
retired table ID to leave the projection. The name may already belong to
a new table. Even after a request timeout, HTTP and MCP pass storage the
exact cleanup contract. Only a fresh ownership proof permits physical
cleanup. Direct stores without a table ID still wait for name absence.

Restore can reserve a missing table before it writes any rows. If restore
fails before storage commits, cleanup uses the ID and generation from the
[creation receipt](topology_protocol.zig). Physical creates return the table
transition generation. Scoped creates return the committed catalog revision.
The catalog checks this fence before proposing a drop, even when recreating
a physical name would produce the same ID. Without a matching receipt,
cleanup leaves the table in place for reconciliation.

An extension that committed before
observation failed returns a pending result. Dry runs skip observation.

[Catalog watches](catalog_watch.zig) use fixed-size per-group counters.
Both hosts capture the visibility counter before reading. If the projection
changes during the read, they recheck immediately. Placement, restore and
store progress can wake visibility waits without waking routing clients.
Only the durable cursor and the requested read barrier establish routing
changes. A notification alone cannot prove a table is ready.

[Placement readiness](catalog_readiness.zig) is shared by lifecycle waits,
write quorum checks and replication backfill. Each engine checks fresh
data-voter reports against the roster and relocation generation. A routed
Raft table also requires leader evidence. Transition, restore and replay
state can block both paths. Every range needs a placed quorum for write
readiness.

[Table and scope retirement](retirement/submission.zig) share admission,
receipt validation and recovery. Admission checks the prior effect while
holding the catalog gate. The gate is released before waiting. A lost reply
permits one consistent observation under the original request budget.
Table receipts identify the exact transition and effect, including the
owner evidence digest. A scope journal also binds the nonce and command
digest and can carry a durable rejection.

[Store-root control](catalog_store_root.zig) selects the preflight, command
and confirmation together. After a lost proposal or application reply, it
can take one fresh read within the original deadline. Enrollment verifies
the precise root and verifier pins. Replacement also checks the predecessor's
successor. A signed retirement acknowledgment must already be durable.
Checkpoint activation rechecks the voter roster even after a successful
apply. Failure to confirm leaves the outcome unknown.

Decoder preparation can advance an independent protocol floor. Enrollment
tracks submission at the root command itself. A gateway can send the same
proof again only after the catalog proves non-admission or non-application.
A linearizable status read finding no matching receipt returns
`MetadataMutationOutcomeUnknown` immediately. The coordinator may poll for
the same identity. A missing receipt never proves non-application.

The [proof decoder](catalog_proof_decoder.zig) identifies generation
receipts in initial creation, publication, retirement and SQL catalog
commands. QuePaxa checks the activation against the incarnation and voter
fingerprint at submission. A parent receipt accepted during retirement
cannot activate the native child decoder required for initial creation.

[Journaled SQL mutations](../system_catalog/journaled_mutation.zig) check
the nonce, command digest and incarnation before preparing against the
current catalog. Catalog DDL, indexes, extensions, routines, grants, types
and casts share that sequence. A retained rejection survives schema changes
just like success. The same nonce cannot authorize different input.
Standalone checks the same receipts under its catalog lock. Only a new
command triggers local application and a projection refresh.

After an ambiguous submission, recover the exact outcome from the durable
journal or report it as unknown. [Restore control](../api/restore_job_control.zig)
checks the authorized record and owner again at cancellation. A failed
pre-admission lookup can return 503. A lost cancellation acknowledgement
requires a fresh observation before reporting success.

## Listener Topology

Raft and QuePaxa each have a dedicated peer listener. The public API and
internal `/internal/v1` RPCs share the metadata HTTP listener. Internal
requests require their own authentication. [Request admission](catalog_admission.zig)
selects the local worker, forwarding or a read barrier. The listener
authenticates internal privacy requests before consulting the worker.
A denial supplies no retry hint. Only a known pre-admission failure can
tell the gateway to try the assigned worker again.
[Catalog RPC handling](catalog_rpc.zig) validates the operation's transport
and any body-bound grant before dispatch.

## Module Map

- [service.zig](service.zig)
  - Raft metadata service boundary
  - admin proposal helpers
  - projected metadata state access
- [server.zig](server.zig) and [quepaxa_catalog_runtime.zig](quepaxa_catalog_runtime.zig)
  - hosted backend entry points
- [catalog_admin.zig](catalog_admin.zig) and [catalog_client.zig](catalog_client.zig)
  - shared session bindings and typed catalog calls
- [catalog_tables.zig](catalog_tables.zig) and [status_source.zig](../api/status_source.zig)
  - public and internal table callbacks, schema identity and commit receipts
- [remote_catalog.zig](../data/remote_catalog.zig) and [remote_catalog_delivery.zig](../data/remote_catalog_delivery.zig)
  - gateway transport, reply handling and cache invalidation
- [catalog_provisioning.zig](catalog_provisioning.zig)
  - managed cohort preparation, publication and recovery
- [http_server.zig](http_server.zig)
  - metadata HTTP/admin API
- [state.zig](state.zig)
  - metadata table, range, store, status, and projection model
- [table_manager.zig](table_manager.zig)
  - desired table/range topology
  - split/merge admin intent creation
  - table/range validation
- [reconciler.zig](reconciler.zig)
  - pure planning from desired state, committed transition records, observed
    runtime state, and store/candidate state
- [placement_planner.zig](placement_planner.zig)
  - placement and rebalance candidate selection
- [store_observer.zig](store_observer.zig)
  - heartbeat/load/lease-pressure signal merge outside the service boundary
- [control_loop.zig](control_loop.zig)
  - control-loop execution around reconcile/service actions
- [vopr_harness.zig](vopr_harness.zig)
  - multi-node metadata VOPR and HTTP integration convergence coverage

## Control-Plane Shape

The control plane follows the Go-style split:

- planning is pure
- execution is explicit
- desired state lives in metadata
- observed state comes from hosted runtime and status updates

Flow:

1. `TableManager` owns desired topology and admin intents.
2. `Reconciler` computes transition upserts/removals, placement upserts/removals,
   repair/rebalance summaries, and runtime-driving steps.
3. The request session submits each change to the configured catalog group.
4. The hosted transition queue executes runtime work from committed transition
   records.
5. Status/admin surfaces expose projected topology and reconcile state for
   operators and tests.

## Covered Workflows

Current tests and simulations cover:

- table creation and persisted range descriptors
- split and merge intent flows through the real control loop
- metadata leader restart during placement reconcile
- placement convergence after candidate churn
- committed node/store membership as placement-candidate sources
- store status heartbeat/liveness/capacity ingestion
- repair vs rebalance classification
- adding a data node and assigning placements to it
- draining/stopping/finalizing data nodes after replacement
- multi-range placement spread
- placement role constraints under churn
- automatic split/merge planning from runtime status

## Automatic Split And Merge Policy

Automatic range transitions are governed by a size band rather than a single
threshold: shards are split once they exceed a configured maximum size, and
merged back together only once they fall under a configured minimum size,
which defaults to one quarter of the maximum when not set explicitly. That gap
between the two thresholds keeps a shard sitting near either boundary from
being split and then immediately re-merged (or the reverse) as its size
fluctuates slightly.

Planning also throttles how much transition work can be in flight at once:
each table has its own cap on the number of concurrent automatic split/merge
transitions it can have running, and the whole cluster shares a further cap
across all tables, so one table's growth cannot monopolize the reconciler or
trigger a burst of simultaneous transitions. Each shard that finishes a split
or merge (or has one rolled back) also enters a cooldown window before it can
be selected for another automatic transition, which keeps a shard from being
repeatedly re-split or re-merged while its size stabilizes.

An automatic merge only fires between shards that are healthy, adjacent, and
not already mid-transition. Because a merge folds one shard's data into its
neighbor rather than just widening a byte range, the donor's data has to be
moved into the receiver before the donor range is retired from the table's
topology, not the other way around.

## Active Follow-Up

Remaining work is not basic bring-up. It is policy depth and operator/product
hardening:

- placement/rebalance policy maturity
- replica intent repair and disappearance handling
- table/index lifecycle workflows that should live in metadata rather than API
  ad hoc state
- broader operator-facing admin/status parity
- OpenAPI-shaped metadata admin/status surface decisions after in-tree routes
  stabilize
- stronger remote status propagation and diagnostics under split, merge,
  recovery, and placement churn
