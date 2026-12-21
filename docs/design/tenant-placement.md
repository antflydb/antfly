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
| Which data nodes to use | Placement planner and membership protocol | Shared eligible nodes | Reserve a pool for a dedicated range |
| How much work to admit | Serving node and optional replicated quota | Existing engine limits | Per-tenant limits independent of placement |

The [tenant isolation design](tenant-isolation.md) defines authorization.
The [operator reference](../reference/auth.md#tenant-placement-and-limits)
defines configuration. The [gateway contract](tenant-gateway.md) describes
rollout. Neither an index hit nor a dedicated range grants access.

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
  evidence rows and payload bytes, including the manifest, access bitmap,
  directories and lazily loaded vector blocks. A budget error aborts the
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
and `CutoverTenantReplica` to fence source writes. An acknowledged
handoff is permanent. Moving back requires a new destination and a new
handoff. For other tables, fence writers and validate copied primary data,
dependent postings, stream checkpoints and grants before switching routes.
Keep the protected source through verification. The placement
planner does not copy tables or change grants. In-place changes would
require a replicated handoff that prepares bundles on every future owner,
records installation receipts against the new descriptors, atomically
publishes routing and policy, and fences stale readers before retirement.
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
source roster. Online demotion also requires enabled merge admission,
serving placements, a clear table fence and no successor reservation.
Publish at the observed catalog cut. The online controller owns replay
and recovery. Keep placement repair enabled for subsequent voter moves.
Followers apply committed membership changes without consulting their
local deployment preferences.

## Capacity and operations

An exclusive node pool applies only to fully enclosed, classified data
ranges. The planner excludes reserved nodes from new shared placements.
An undersized pool cannot reduce the desired replication factor. Add
eligible nodes with suitable roles and failure domains before reserving a
pool. Repair existing failures before moving healthy voters. QuePaxa
requires a fresh eligible root for each replacement. Existing placements,
in-flight splits and private ranges can temporarily use the old nodes.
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
non-growing writes. These are cooperative bounds. A pool does not isolate
the process heap, host CPU, shared caches, network, backups, encryption
keys or metadata service. Use separate deployments when those boundaries
are required.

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
   matching replica lists and both directions of pool membership. Missing
   evidence prevents confirmation. Each result describes one observation.
   Check freshness and observe again before retiring capacity.
4. To move back, release node reservations with enough shared spare
   capacity, request coalescing where appropriate and verify convergence.
   A placement request leaves tenant IDs, row policies, grant versions
   and application endpoints untouched. Switching physical tables is a
   separate authorization and routing change.

## Verification

With a built CLI, run the six-process Raft test from the repository root.
It checks both dedicated boundaries, three voters per group, convergence
after a rolling demotion, denial of tenant reads on the staging table and
the unchanged serving table. It publishes a new owner policy and reads
all three original images through their own tenant scopes. The QuePaxa
planning and membership tests
exercise their own voter and transition rules.

```sh
export ANTFLY_BIN="$PWD/zig/zig-out/bin/antfly"
cd zig/e2e/antfly
uv run pytest -q test_tenant_failover.py::test_tenant_dedicated_range_round_trip
```

## Further boundaries

Dedicated posting directories do not instantiate separate native text or
HBC engines. Their physical indexes remain table-local. Keep a bounded
number of native partitions if introducing that layout later. Require
online copy, catch-up, generation comparison, reader pinning and retirement
before switching readers. Keep node-local admission separate from
replicated quotas. Weighted CPU or I/O scheduling and cache accounting
need attribution across storage workers, including background compactions
that serve multiple tenants. A request counter cannot establish those
guarantees. Capacity-based automatic group promotion would additionally
need a durable decision, expense policy, hysteresis and a bounded migration
rate shared across controllers.
