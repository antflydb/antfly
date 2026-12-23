# Tenant placement and index selection

## Decision

A tenant is an authorization scope. A table owns a schema, a key space
and a set of indexes. A consensus group owns a range of that key space.
The cardinalities can differ by orders of magnitude. Keep the common case
cheap enough for a long tail of inactive tenants. Ordinary tenants add no
groups, catalog indexes, workers or node reservations. An operator can
change the cost of serving a tenant without changing its credentials.

| Decision | Owner | Default | Optional choice |
| --- | --- | --- | --- |
| Which rows may contribute | Authenticated scope, serving policy, grant and owner | Deny on missing evidence | Further restrict with a credential filter or source ACL |
| How to find candidates | Table configuration and query planner | Exact authorized read | Covered tenant postings, native text or scoped HBC |
| How to store posting lists | Writer in the stream transaction | Adaptive inline or bucketed records | Prefer compact or dedicated lists |
| How to distribute primary data | Metadata range planner | Ordinary size policy | Protect the tenant's two range boundaries |
| Which data nodes to use | Placement planner and membership protocol | Shared eligible nodes | Reserve a pool for a dedicated range or whole physical tables |
| Which table serves a tenant | Replicated owner record | Logical root | Activate an enrolled table, then return to the root |
| When to switch owners | Authorized replica worker | Explicit mode | Sustained measured load within a configured budget |
| How much work to admit | Serving node and optional replicated quota | Existing engine limits | Per-tenant limits independent of placement |

The [tenant isolation design](tenant-isolation.md) defines authorization.
The [operator reference](../reference/auth.md#tenant-placement-and-limits)
defines configuration. The [gateway contract](tenant-gateway.md) describes
rollout. Neither an index hit nor a dedicated range grants access.

See the [placement controller](tenant-placement-controller.md) for catalog
pools, secondary indexes, multi-table cutover, capacity controls, design
precedents and remaining deployment boundaries.

## What makes an index usable

Every access path must answer three questions. Which principal, table,
schema and policy were bound? Which keys or evidence ordinals are eligible
at the read cut? Which generation covers those candidates? Keep those
proofs in the existing owner protocol. A single global generation number
would be ambiguous across independently advancing shards.

* SQL binds the tenant equality on each protected input. Shared indexes can
  narrow the remaining range. Keep the primary span and the caller's
  predicates, including contradictions. Check every primary under the
  retained policy before join, aggregate, projection or limit.
* Document writes change the primary, reverse records, posting directories,
  stream head and coverage checkpoint in a guarded transaction. A partial
  backfill or schema change cannot prove absence. Ordinary requests can
  scan the authorized range subject to existing caps. Check the original
  stream head, catalog, policies and grant again before releasing output.
* Native text uses an exhaustive, unranked filter cursor. The owner checks
  primary coverage, pins analysis and the posting generation and checks
  replay against its primary cut. Tenant reads additionally require the
  signed range and owner policy. ACLs and TTL apply before projection.
  The query uses the configured analyzer, so a missing index cannot be
  replaced with label tokenization. Return a failure on an unavailable cut.
* A native vector shortlist requires explicit approximate consent, complete
  coverage and an unrestricted whole-tenant reader. The owner derives the
  prefix from the signed principal and pins primary, HBC and exact-vector
  generations together. Check both mapping directions and membership.
  Exclude incompatible dimensions, generated embeddings and partial cuts.
  For hybrid requests union with lexical matches before authorized
  hydration and reranking. Fall back to angular candidates when the native
  capability or exact cut is unavailable. Propagate cancellation, resource
  errors and policy failures. A generation match proves freshness, never
  nearest-neighbor recall.
* A retained read acknowledges the actual predicate on every owner,
  including owners that yield no rows. An unused vector option is omitted
  on the wire. The coordinator rejects mismatched digests. Native candidate
  reads and later hydration can span different local transactions. The
  dispatcher stream fence detects intervening managed writes. Keep
  out-of-band writers off participating tables.
* Graph and knowledge searches intersect contribution visibility with
  live source authority before resolution and traversal. Edges require
  the specific visible endpoints. Removing one contribution can change
  labels, scores, entity grouping and reachability. Never cache a resolved
  entity across readers solely by tenant or entity ID. Charge admitted
  evidence rows and payload bytes. An explicit `evidence_bytes` limit
  counts the manifest, access bitmap, directories and lazily loaded vector
  blocks. With no override the publisher and visibility record have
  independent limits. A budget error aborts the
  answer. The [knowledge design](source-knowledge.md#reader-specific-resolution)
  defines the publication and revocation protocol.

## Independent index placement

The private directory is scoped to a physical table, tenant, generation
and term. An inline list holds at most 128 keys. A hot tenant or one above
128 documents promotes on a write. Lists split at 32 keys in this mode.
After activity decays, a tenant with at most 64 documents can return to
compact storage. For a compact tenant, fold a touched directory with at
most 64 old entries only if its contents plus pending changes fit inline.
A dedicated preference splits even a single new posting. The shared
preference retains the hard bound on inline records.

Both directions are incremental. Read and verify the old directory before
publishing a replacement. Stage obsolete bucket deletes in the same
transaction. A failed write leaves the previous directory authoritative.
Do not synchronously sweep every term on a configuration change. Cold
records can keep the previous layout. The statistics distinguish desired
partitioning from the count of live segmented lists. Tenant-local records
continue to use the existing private control table and its replication.

## Range transitions

For a mixed SQL relation, [convert legacy storage keys](../reference/auth.md#converting-an-existing-sql-table-online)
before declaring the table tenant-keyed. Individual tenants can use
prefix scans as their validation passes finish. Keep the physical
range policy unchanged until all owners and physical prefixes have
been checked. The table-wide declaration admits the layout to the range
planner. A successful conversion alone makes no voter reservation.

An active policy binds the exact group IDs and descriptor digests,
including key bounds, at a topology generation. Changing an endpoint
invalidates that proof even if the same nodes still store the bytes.
Both planners query the owner fence before spending a transition slot.
Policy and transaction conflicts defer a candidate. The proposal and
committed apply checks remain authoritative if publication races a plan.
Replica changes inside a group preserve this owner identity.

For new tables, place their physical IDs in `placement.staging_table_ids`
and keep them out of `tables`. Only use this for unserved tenant-keyed
destinations. The profile rejects overlaps with serving pins or the grants
table. Staging participates in split, merge and pool planning and has no
tenant lookup capability. Prepare ranges, verify convergence, publish the
policy on all owners, then replace the staging entry with the serving pin.

For an existing protected table, leave the source policy intact. Use a
separate destination and a coordinated migration. For eligible document
tables, prepare the new bounds first and use the existing
[replication and write handoff](tenant-isolation.md#tenant-replication-and-write-handoff)
after policy installation. Keep the destination off application routes
until the copy and suffix replay are complete. Use `SyncTenantReplica`
and `CutoverTenantReplica` to fence source writes. In the original one-way
protocol an acknowledged handoff is permanent. Moving back requires a new
destination and a new handoff. For other tables, fence writers and validate copied primary data,
dependent postings, stream checkpoints and grants before switching routes.
Keep the protected source through verification. For reversible moves
with a stable application name, use the online owner protocol below.
The range planner leaves the descriptors covered by each policy intact.
Never disable a serving policy for a layout change.

The metadata reconciler compiles explicit rules once per planning pass.
For each table with tenant keys it considers the half-open interval from
`t/<base64url(tenant)>/` to `t/<base64url(tenant)>0`. Sort by encoded
keys. Use the first interior requested boundary, including on a small
range with ordinary size splitting disabled. Repeat after the topology
is published. A tenant can own multiple groups when it grows. Size-based
splits inside the protected interval remain possible.

Respect allocation disablement, replica health, observation freshness,
active operations, cooldown, table limits and global transition budgets.
Keep previously admitted work intact. Never erase a requested edge when
planning a merge. An explicit coalesce rule asks to retire the old edges
when adjacent ranges fit below the configured maximum and satisfy the
normal identity and transition checks. A zero size ceiling leaves merges
disabled. Removing a rule only releases the reservation. Neither action
promises immediate consolidation.

Raft uses the existing transition state machine. QuePaxa requires fresh
matching voter reports and catalog ownership. A split starts with the
source roster. Check the current epoch for a reserved successor before
admitting a size split, a tenant boundary or either side of a merge.
The same check applies to operator-requested merges.
A reservation can seal its source before the new placement is visible.
Blocked groups leave the transition budget available to other ranges.
Online demotion also requires enabled merge admission, serving placements
and a clear table fence.
Publish at the observed catalog cut. The online controller owns replay
and recovery. Keep placement repair enabled for subsequent voter moves.
Followers apply committed membership changes without consulting their
local deployment preferences.

## Capacity and operations

An exclusive node pool for a dedicated range applies only to fully enclosed,
classified data ranges. The partition mode covers every range of an
enrolled physical table. The planner excludes reserved nodes from new
shared placements. Automatic QuePaxa repair and operator-requested
replacement use the same rule for whole relations, staging ranges and
tenant index pages. A new reservation checks every incoming root against
the pool. Existing reservations stay bound to the original roster.

An undersized pool cannot reduce the desired replication factor. Add
eligible nodes with suitable roles and failure domains before reserving a
pool. Repair existing failures before moving healthy voters. If a
relocation temporarily assigns one replica ID to two nodes, the planner
keeps the current roster until enough independent replacements are
available. Losing all eligible stores also preserves the assignments of
existing ranges and unpublished split destinations during recovery.
Once Raft retirement begins, the planner finishes publishing that voter
set to the original surviving stores. A retired source can be selected
again only after a surviving leader confirms the final set and metadata
removes the old placement.

QuePaxa requires a fresh eligible root for each replacement. Existing
placements, in-flight splits and private ranges can temporarily use the old nodes.
Do not claim physical exclusivity until roster inspection confirms every
move. Keep separate capacity for shared ranges, metadata and control data.

Admission limits bound concurrent work per tenant. An optional shared
request budget supports dedicated slots plus borrowing. On completion,
return borrowed slots first regardless of completion order. Account only
for tenants with active requests. Reject excess work before allocating a
queue or a new live counter. Cluster-wide overrides can only tighten the
replicated concurrent and minute-rate limits. A maintenance gate can
reserve foreground headroom when configured below the request cap. SQL
execution takes the minimum of transport and profile limits. Posting
quotas measure logical key and term bytes. Lowering a quota allows
non-growing writes. These are cooperative bounds. For separate CPU and
memory budgets follow [process isolation](#process-isolation). Network,
backup, encryption key and metadata boundaries require additional
deployment controls.

1. Upgrade every participant. Enable adaptive coverage and backfill through
   the managed writer. Verify coverage and compare recall at representative
   selectivities. Measure latency for other tenants under skew.
2. Start with shared groups. Tune admission and index placement separately.
   Reserve a group only for sustained load, recovery or placement needs.
   A service may use workload measurements to propose a change. Only
   administrator-owned configuration authorizes a topology transition.
3. Check the running configuration revision on every ingress. Then inspect
   ranges, group memberships and in-flight operations independently.
   Acknowledging the configuration proves only that the process loaded it.
   In Go, call `sdk.CheckTenantPlacement` with the complete operator
   topology's `Data`, the raw tenant ID, a map of physical table IDs to
   expected voter counts and the reserved node IDs. It checks exact span
   coverage across one or more groups, healthy leader and voter reports,
   matching peer lists, distinct nonzero replica IDs within each group and
   both directions of pool membership. Missing evidence prevents
   confirmation. Each result describes one observation. Check freshness
   and observe again before retiring capacity.
4. To move back, release node reservations with enough shared spare
   capacity, request coalescing where appropriate and verify convergence.
   A placement request leaves tenant IDs, row policies, grant versions
   and application endpoints untouched. Switching physical tables is a
   separate authorization and routing change unless a protected pair
   has been enrolled.

## Verification

With a built CLI, run the six-process Raft test from the repository root.
It checks both dedicated boundaries, three voters per group, convergence
after a rolling demotion, denial of tenant reads on the staging table and
the unchanged serving table. It publishes a new owner policy and reads
all three original images through their own tenant scopes. The QuePaxa
planning and membership tests exercise their own voter and transition rules.

```sh
export ANTFLY_BIN="$PWD/zig/zig-out/bin/antfly"
cd zig/e2e/antfly
uv run pytest -q test_tenant_failover.py::test_tenant_dedicated_range_round_trip
```

## Online owner changes

Use the [partition configuration](../reference/auth.md#moving-a-tenant-between-protected-tables)
for individually provisioned document tenants. Shared groups remain the
default. An operator provisions an empty table with its own Raft or
QuePaxa groups and native engines. Its schema matches the logical root.
The individual physical tables can have different text and HBC indexes.
The application sees one relation through both moves. Only the enrolled
worker may name the destination directly. Never expose administration
or raw storage access to application accounts.

1. Enable the root marker on every ingress before the first move. Keep
   that marker, tenant mapping, table IDs and publication pins in every
   rolling configuration. Each request under the root reads one private
   handoff record per logical table and tenant with a read index.
   Absence selects the root. A missing active target, unexpected binding
   or invalid record stops the request. An application cannot supply a
   physical route or a mode.
2. Keep both policy installations live. Require a restrictive tenant
   boundary plus unconditional PUBLIC permission for all operations on
   both sides. Reject additional predicates and mismatched schemas.
   Local credentials need access on both sides. Gateway assertions
   identify the root and receive only a request-scoped physical alias.
   Validate the publication cuts and the observed owner version before
   returning results. Revalidate prepared bindings. An old owner cannot
   serve an already switched request.
3. The worker pins an intent generation even for an already satisfied
   request. A newer intent invalidates competing steps. Keep the
   generation increasing across rollbacks. Merge both ordered keyspaces,
   replay from the original source head and advance the position with the
   destination writes, postings, grant condition and job progress. If a
   replay entry expires, restart the full merge. A quiet source can
   converge without stopping foreground traffic. For sustained load,
   provision enough replay capacity to close the gap.
4. Compare both stream heads, the intent and owner versions and the worker
   grant when publishing the next epoch. A concurrent writer either
   changes the observed head or conflicts on the owner record. Include
   joined source routes in the commit predicates. Comparing versions
   catches a move away and back to the same ID. Retain the inactive table
   for reverse transfers and operators' verification. After demotion,
   verify the shared owner and drain workers before retiring the copy.
   Preserve the route record and root marker. Never use a configuration
   rollback to reinterpret stored data.
5. Replication writes build each destination's configured indexes. An
   unavailable full-text generation rejects the query. An optional
   vector shortlist can use the documented fallback. A strict dense
   index over an authored array retains the values in the primary row
   for exact scoring, SQL updates and reverse transfers. Account for
   that extra copy when sizing the primary store. Follow physical
   streams by table ID and epoch. Restart external consumers from a new
   authorized snapshot on owner changes. Sequence numbers, archived
   images and backup receipts belong to their physical table.

### Bounded automation

One continuous replica job runs under the pinned worker's authority.
With [managed dispatch](../reference/auth.md#running-placement-workers-automatically),
the publisher enqueues this job in the same transaction as its plan.
Each page rechecks the generation. Explicit moves, return to shared and
retirement have terminal states. A new generation supersedes a running job.
The deployment bounds the number of eligible pairs with
`automatic_slots`. There is no allocation triggered by a new tenant
claim. Count committed batches at the active owner, normalized by
elapsed time. Require consecutive hot or cold windows, separate
thresholds and a cooldown after each switch. Reset after a skipped
window, profile generation change or ownership change. Reject a
backwards sequence. A durable observation and one cluster-wide
migration start record in the grants table serialize decisions across
workers. Losing the response or restarting resumes the same decision.
Stopping the job leaves the last committed owner in service.

### QuePaxa policy publication

Use a data endpoint for public SQL and a catalog voter for linearizable
publication status. Catalog mutations run the same policy validation
and owner checks as Raft. Revalidate on a fresh catalog prefix only
after proven non-application. A mounted voter reads the immutable
installation bundle itself and proposes a single isolated control
command to its group. Reject installation through ordinary forwarded
writes. Ordered apply persists the receipt before the coordinator can
advance to the next phase. A missing receipt leaves the policy pending.

Upgrade every participant before enabling this path. The metadata
catalog profile must enable `repair_placements` for the successor worker
to move existing voters between pools. Every successor requires a fresh
eligible root. A node's original admission file can outlive a change
of membership. Verify current public voters at the new epoch.

A former voter can remain an SQL ingress. Keep the local retirement fence
so that direct owner requests cannot reopen old data. When coordinating
a transaction, use the current QuePaxa roster to ask a serving voter to
verify the catalog route and quorum. If that roster is unavailable or
conflicts with a local Raft replica, fail the operation. The pool test
sends cutover and subsequent writes through a former voter and repeats
the acknowledged cutover to verify that the owner stays in place.

### Process isolation

Choose `consensus_groups: partition` to reserve a pool for entire
physical tables belonging to the tenant. Ordinary ranges, including
the tenant's original prefix, stay outside the pool. Before promotion
check complete range coverage, desired voter counts of at least three,
peer agreement, replay status and absence of other work on the reserved
nodes. Require a distinct nonzero ID for each replica within its group.
Bind each serving replica to its live, healthy, non-draining store in the
same snapshot. A foreign placement still naming a reserved peer
or learner prevents cutover. Raft requires a known leader in the verified roster. QuePaxa
requires three healthy serving voters with a matching voter fingerprint.
Each QuePaxa replica ID must equal its local node’s one-based position
in the peer list on every voter. Raft IDs may be sparse after a relocation.
Antfly also checks that the QuePaxa voters agree on initial or successor
placement in a linearizable administrative snapshot at cutover.

For monitoring, use `sdk.CheckTenantPartitions` for Raft or
`sdk.CheckQuePaxaTenantPartitions` for a known QuePaxa deployment.
Pass a fresh public cluster snapshot and the entire pool inventory.
The `peer_node_ids` list contains voters. Each replica with learners also
reports `learner_node_ids`. A pending restore, non-serving placement or
learner makes a range `transitioning` even before the first health report.
For a restore, metadata joins each current placement to
a receipt for its table, group and node. The logical backup, artifact
attempt, location, snapshot path, content digest and native manifest
identity must all match. A matching primary receipt permits local bootstrap.
Cutover still requires completed runtime repair on every assigned node.
A range with no placement remains pending. Older servers may omit these
signals. A settled range without a health report or a known leader appears
as `unknown`. The backend and voter fingerprint remain private.
Never infer QuePaxa from leader loss.
One successful observation cannot promise future node health.

For a pool with both tenant-keyed spans and complete SQL relations, fetch
one `TenantPlacementTopology` and pass it to `CheckTenantFamily`. Include
the private grants table in the span inventory when moving knowledge
pages. Include all tables with the matching `exclusive_tenant` binding in
the whole-table inventory. The [controller design](tenant-placement-controller.md#moving-sql-relations-and-immutable-indexes)
describes which layouts preserve table identity. The live pool tests
exercise the SDK observation against both consensus backends.

For `partition.isolate`, the deployment controller must use separate
data processes, equal positive CPU and memory requests and limits,
whole CPUs, hard host separation between data pods and enough shared
capacity at minimum scale. This puts the data workers and their caches
in distinct, bounded memory and CPU domains. The flag alone cannot
configure a host. Metadata, ingress, network, backup bandwidth, hardware
caches and other host workloads remain deployment concerns. The shared
owner before promotion and after demotion uses the shared budget.

Run the online transfer and automatic placement tests alongside the
range test above. The pool test uses three metadata processes and six
data processes on the same host to exercise voter placement.

```sh
ANTFLY_E2E_QUEPAXA=1 uv run pytest -q test_tenant_failover.py::test_tenant_partition_round_trip \
  test_tenant_failover.py::test_tenant_partition_automatic \
  test_tenant_failover.py::test_tenant_partition_pool
```
