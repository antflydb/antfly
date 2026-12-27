# Tenant placement controller

Experimental. Read the [isolation contract](tenant-isolation.md), [index and
range rules](tenant-placement.md) and [operator example](../reference/auth.md#catalog-placement)
before enrolling a pair.

## Independent decisions

At admission the server resolves one authenticated tenant, credential,
application table and serving policy. Storage choices never relax those
checks. The stable name belongs to a logical relation. An owner record
selects a physical table, a candidate index can live elsewhere, and each
range has its own replica set. A single busy tenant can span many groups.
A group can hold thousands of small tenants. Both Raft and QuePaxa keep
the range or shard as the replication unit.

These are service intents. The database accepts explicit policy fields.
A deployment may combine them differently for each workload.

| Intent | Typical starting configuration | Evidence before advertising it |
| --- | --- | --- |
| Shared | Tenant-leading keys and SQL indexes, adaptive postings, shared ranges | Serving pins, grants and filtered reads |
| Optimized | Hot posting lists or a text or HBC secondary, shared primary | Current index coverage, recall and query cost |
| Dedicated | Protect both prefix boundaries or move to an exclusive enrolled destination | Complete voter coverage and a committed owner |
| Isolated | Reserve data processes and constrain pod resources and placement | Healthy disjoint voter sets, scheduler and host evidence |
| Private | Separate deployment and administrative, backup and compute domains | Independent deployment verification |

Do not infer exclusivity from a mode name. In a pooled destination
`dedicated` selects the second owner, which may itself serve other tenants.
For a physical index with its own corpus or vector graph, enroll a table
for one tenant. A pooled engine still shares statistics, caches and graph
maintenance. Logical authorization always applies.

## Why choose this boundary

* CockroachDB [replicates ranges](https://www.cockroachlabs.com/docs/stable/architecture/replication-layer) and can
  [split on sustained load](https://www.cockroachlabs.com/docs/stable/load-based-splitting).
  Its [serverless architecture](https://www.cockroachlabs.com/blog/how-we-built-cockroachdb-serverless/)
  separates serving SQL from shared storage. Keep placement and execution
  budgets independent even when a deployment runs them together.
* Elastic's [multi-tenant indexing experience](https://www.elastic.co/blog/found-multi-tenancy)
  illustrates idle shard cost. [Routing partitions](https://www.elastic.co/docs/reference/elasticsearch/mapping-reference/mapping-routing-field)
  narrow fanout. A [filtered alias](https://www.elastic.co/docs/manage-data/data-store/aliases)
  does not filter a direct ID lookup. Enforce identity at every access path.
* [Qdrant tiered multitenancy](https://qdrant.tech/documentation/manage-data/multitenancy/)
  provides a precedent for promotion from a fallback shard.
  [Citus tenant isolation with cascading colocation](https://docs.citusdata.com/en/stable/develop/api_udf.html#isolate-tenant-to-new-shard)
  motivates a declared set of tables that must move together.
* Spanner separates [tenancy patterns](https://docs.cloud.google.com/spanner/docs/implement-multi-tenancy)
  from [hot split measurements](https://docs.cloud.google.com/spanner/docs/introspection/hot-split-statistics).
  A hot split is evidence for a routing decision. It cannot identify a
  tenant without an unambiguous key range.
* [OpenSearch workload groups](https://docs.opensearch.org/latest/tuning-your-cluster/workload-management/workload-group-throttling/)
  motivate separate resource admission for shared searches.
  [Kubernetes CPU Manager](https://kubernetes.io/docs/concepts/resource-management/resource-managers/)
  illustrates why whole CPUs and limits alone cannot prove a host policy.

## Enrollment and desired state

1. Reserve capacity and provision the destination as an operator. Mark
   unserved tables as staging where required. Create the schema and native
   indexes, publish the restrictive policy and pin both immutable table
   IDs. Verify the deployment on every participant. No user request creates
   tables, shards, accounts or placement policy.
2. Choose an exact tenant binding or one pool per root. Exact bindings
   win over a pool. Keep the binding stable through ownership changes.
   Bind the worker to one tenant with a live grant and local permissions.
   Pool workers require replication delegation. The empty configuration
   tenant on a pool never becomes a credential or an unscoped scan.
3. The operator stores a request at
   `c1/<root>/t/<base64url-tenant>/placement` in the private grants table.
   The encoding has no padding. This is sparse state for selected tenants.
   An ordinary tenant needs no request. A worker pins the normalized intent
   at `handoff/intent` under the same prefix. The request includes root,
   target, worker, mode and positive generation. The serving rule sets the
   generation floor. Reject an older generation or a same-generation
   rewrite. Increase the generation for changes to either input.
4. A placement write means **requested**. Profile acknowledgement means
   **loaded**. Job progress and matching stream heads mean **caught up**
   at one instant. Only the committed `handoff` at the logical root
   changes the owner. A topology sample separately establishes physical
   convergence. Neither the proxy nor the controller may invent a route
   from any earlier signal.

## Database and deployment responsibilities

The logical tenant key, physical primary prefix, secondary indexes, write
owner, consensus placement and compute isolation are independent choices.
Declaring a key installs the mandatory row policy. The authenticated SQL
writer can generate the physical prefix. An ordinary query keeps its
logical table name as these choices change.

[Operator SQL](../reference/auth.md#managing-placement-with-sql) edits
existing catalog plans under a deployment opt-in. Exact single-pair slots
can bootstrap from a pinned principal. A pool needs an approved worker
per tenant. Placement SQL cannot nominate a host, table ID or credential.
An update retains the worker, targets and pressure thresholds. It checks
all request versions, content digests and owner epochs in one transaction.
Status reads revalidate that same read set before returning. A read-only
lookup by root follows the enrolled member list through the immutable
profile directory, validates the complete group and avoids catalog probes
for unrelated pools or independent enrollments. Membership
changes require explicit provisioning. A deployment controller supplies
inventory, budgets and placement constraints and may own publication
instead of enabling operator SQL. It never authorizes an application row
from a placement observation.

## Durable maintenance

A plan publisher may request managed workers. Publish the immutable
source and target IDs, approved principal, source name and generation
under `w1/<root>/<tenant-prefix>state` alongside the plan and its queue
marker in the private control table. Resolve physical routing names back
to the public SQL catalog before publishing. Rebind them to the pinned IDs
at execution. Replaying publication at the same generation retains progress.
A higher generation fences old page commits. Existing externally submitted
jobs remain available for unmanaged profiles. On a managed catalog pair,
both job submission and page execution require the managed path. A group
handoff validates every member's live ticket, grant and table permissions
and predicates publication on the ticket versions as well as the checkpoints.
A staged copy alone cannot authorize handoff.

The runtime scans up to eight queue markers per sweep page. It rotates
the starting job and shares existing bounded per-tenant admission and
transfer budgets. Ingress workers rebuild a local basic or API-key
identity for each attempt. A successful page pins the account incarnation,
grant version and digest. A newly enrolled or recovered worker also
acknowledges an already-current copy, without rewriting the checkpoint or
any data pages. Subsequent idle polls leave the ticket alone.
Revocation fences writes through a predicate
in the data transaction. A worker on another ingress without the account
cannot substitute administrator privileges. Give a replacement its own
account and explicitly authorize a new generation. A replacement on a
catalog pair starts a fresh merge of both prefixes, guarded by its grant,
the new intent and the prior checkpoint. A secondary must catch up under
the approved worker before it can serve candidates. Worker failures record
a bounded stage and category conditional on the previously read ticket.
The worker releases page memory before recording a failure under the same
tenant memory limit. A page that exceeds the limit leaves the original
cursor in place and reports `capacity`. A finite SQL job that exceeds the
limit fails and releases its queue entry. A backing allocator failure is
retryable. A missing worker may leave a queued request waiting for its ingress.

Explicit moves finish after observing the requested owner. Retirement
finishes after the inactive prefix drains. Both remove the queue marker
while retaining the operation record. Continuous modes retain the marker.
Status describes worker progress and committed ownership separately.
Owner epochs, policy enforcement and placement readiness checks remain
authoritative even if an administrator has already observed a completed job.

### Online SQL conversion

Use the [migration statements](../reference/auth.md#converting-an-existing-sql-table-online)
on an enrolled permanent SQL relation. The policy declaration and
physical conversion have separate lifetimes. A table can contain many
tenants, and each can move at a different rate. The `online_rekey` writer
requires scoped identities on insert and allows existing identities for
update and delete. The table owner enforces that property across a
rolling deployment. `SET TENANT KEY (...) FOR MIGRATION` publishes a
versioned restrictive boundary through the existing install and serving
barriers. Repeating the plain declaration preserves the version. Catalog
apply refuses removal, replacement and policy disable. A failed or partial
installation cannot authorize a conversion.

The metadata command requires decoder 282. Raft uses coordinated decoder
admission. QuePaxa checks the catalog application decoder on every voter
without changing its table topology ceiling. Owners must decode and
acknowledge the exact bundle. The authenticated `tenant_sql_v1` purpose
binds tenant, physical table, generation and epoch. Both batch application
and distributed prepare index the SQL predicates once, derive one prefix
per participant and reject legacy inserts, missing intent and ordinary
proofs. Updates and deletes still require a visible preimage. A stale
writer cannot introduce another legacy key between validation and the
routing change. This is a permanent table property, independent of the
worker lease, grant, job phase and choice of shared or dedicated ranges.

A job generation belongs to one physical table and tenant. Controllers
submit the approved table ID with `AT` and the observed generation with
`IF GENERATION` on preflight, start, resume and cancellation. The engine
checks the ID against the resolution used to address the ticket, even
when the requested state already matches. This prevents a stale decision
from affecting a successor that has reused a logical name and generation.

Each attempt starts with a bounded inspection under the same worker
permissions. A standalone preflight finishes at `checked` without changing
application rows or enabling prefix pruning. A run repeats inspection
before copying. A tenant-qualified primary key preserves SQL identity.
For a document relation or a relation lacking that key, the operator must
select `running_mapped`. This choice becomes immutable after a committed
move. The control table holds one `rm1/<table>/<tenant-prefix><digest>`
record per moved ID. Its absence predicate and value commit with the
move. Exact old ID comparison and a scoped output check protect lookup.
Storage grows with the number of moved keys. Worker memory stays bounded
by a page. Keep mappings through external reference migration and backup
recovery. The SQL and document read paths never consult this index.

One durable `r1/<table>/<tenant-prefix>state` record owns a primary-order
cursor, schema, policy cut, generation and worker. A legacy ID can occupy
up to 4,096 UTF-8 bytes. The ticket budget includes its worst-case JSON
escaping so a committed cursor remains readable after restart. Each page
visits at most 32 rows and honors smaller transfer limits. For each legacy row the
worker checks complete tenant visibility and ownership, prepares a delete
with the exact source version and digest and an insert with an absence
guard, then submits normalized SQL images to the normal integrity path.
Secondary indexes and unique ownership follow the same transaction.
Allocate fresh scoped IDs with the regular SQL identity generator.
An encoded legacy ID could exceed the physical key bound or collide with
a valid scoped identity. Absence predicates still protect existing rows.

Data, the grant guard and cursor advance together. A concurrent write
invalidates the old preimage and the worker retries the page. A crash
before commit leaves the old cursor. A crash after commit resumes from
the new cursor. No shadow copy or dual-write log needs cleanup.
Cancellation changes the generation and removes the marker. A new pass
starts from the beginning, skipping committed keys. A second independent
scan checks the entire tenant before publishing readiness. Until that
commit the SQL planner keeps mixed-key access under the same row policy.
The marker enables prefix pruning only for the matching table and tenant.
The table ID and application primary key survive. Cancellation retains the
write barrier, mappings and moved rows. A ticket written before the writer
protocol was introduced cannot enable the prefix fast path. Reissue that
conversion after installing the barrier and verifying external references.

#### Mapping retention

[Export and collection](../reference/auth.md#exporting-and-retiring-id-translations)
use the same physical table identity and tenant ticket. Copy charges
logical bytes in the same transaction as each batch. A completed
ticket serializes all decisions on the mapping range. Export walks it
in key order, verifies each full old ID against its storage key and
checks the output scope. It rechecks the ticket after the scan.
Cursor state lives with the consumer. Short pages may occur between
shards. An empty page confirms completion.

The operator owns reference updates and attests completion with an
explicit retention interval. Acknowledgement and each collection
transaction require both table ID and generation. Collection scans
from the first remaining record and commits deletes, byte and row
counters and the next generation together. The ready marker remains
active. Timers never initiate removal. Recover control records with
the application data and reconcile external consumers after restore.

#### Recovery under policy changes

A voter can apply several policy generations while another voter handles
the acknowledgement requests. Replacing the pending local intent records
its phase, generation, ordered position and exact publication digests
in the same transaction. Cold replay can match that evidence without
changing the current gate. Only completion of the local drain can issue
a serving receipt. Exercise both SQL and document migrations by revoking
the worker between pages, stopping the Raft metadata leader or a QuePaxa
catalog voter and checking the durable checkpoint through another ingress
before the voter rejoins.

## Observation, admission and movement

Start in `observe` mode using managed dispatch or a continuous replica job. Each interval measures
committed change sequences and optionally written key and value bytes on
the active owner. With `meter_reads`, successful document lookups, scans
and searches also contribute response bytes, read count, text and vector
queries, measured candidates, posting bytes read and elapsed service
microseconds where available. Service time includes waits. This sample
does not measure CPU usage, disk traffic or all SQL workloads.

The ingress meter has 64 buckets with four identities each. It coalesces
for at least one second, flushes on a later read, expires idle samples at
one minute and can lose samples on eviction, restart or transaction
conflict. Persisting a sample uses the request deadline and a conditional
control write. The meter is off by default. Use durable quotas for
enforcement. Never use an estimate for billing, identity or correctness.

In `automatic` mode, promote after consecutive hot windows on any enabled
dimension. Demote only after all dimensions, including writes, stay cold.
Use a higher promotion threshold, independent cold-window count and
cooldown. Normalize counts by elapsed time. Reset streaks across owner
epochs, generations and long gaps. Observe and verify the thresholds
before enabling automatic movement. Sustained writes may delay handoff.

Admission has independent layers.

* Request slots, reserved slots, per-tenant maintenance limits and optional
  replicated quotas apply at their existing boundaries. Optional
  `document_units` adds a per-process gate and per-tenant ceiling for
  concurrent document work. Each started 64 KiB of request body costs one
  unit, with a minimum of one. Add zero for a lookup, three for a vector
  query or maintenance, and one for other operations. Release the full
  charge on every exit and before scheduling child work. Exhaustion
  returns overload without an unbounded queue. This is an estimate.
* `automatic_slots` bounds enrolled automatic or catalog targets.
  `migration_interval_ms` spaces automatic starts across the deployment.
  The optional transfer ledger at `placement/v1/transfers` limits active
  moves and serialized batch bytes in wall-clock seconds. Pages renew a
  lease in the same transaction as progress. A caught-up or retired
  transfer releases its slot. Expiry permits replacement after a crash.
  It grants no ownership. Single-page transfers also respect saturation.
  Clocks should be synchronized. The ledger bounds committed work and
  cannot prevent speculative reads or count replication amplification.
* Size the byte budget for the largest replay event. The row cap controls
  baseline and retirement pages. Replay consumes one complete source
  event. An oversized batch needs a larger budget or smaller writes.
  The ledger is a shared contention point only for managed transfers.

### Worker scheduling under load

The committed ledger remains the authority for bytes and active transfers.
Inspection and validation do not renew a lease. The final copy page,
completion or retirement can release it. With `page_quantum` enabled the
ledger counts charged pages across workers and drops the lease at the end
of a turn. A page that releases a slot still owes its entire byte charge.
The field is omitted for normal leases. Upgrade every worker before enabling
turns. Drain outstanding leases before a downgrade.

A recovery scan reads at most eight marker keys and rotates its first
choice on successive sweeps. It gives distinct tenants the first pass,
then tries additional jobs for those tenants. This provides opportunities
to run under contention. It cannot guarantee a strict global order across
ingresses, outages or unserviceable tickets. The request admission lock
reserves `foreground_slots` for foreground traffic before a managed job
can start document work. It counts in-flight requests against the reduced
tenant and shared caps. Existing document unit, maintenance and cluster
limits continue to apply independently.

With `target_page_ms` enabled, each ingress keeps 256 fixed-size timing
estimates keyed by job and generation. Only the estimate is lost on a
collision or restart. A successful slow page halves the row count down
to a quarter of its ceiling, bounded below by one. A page faster than
half the target adds up to a sixteenth of the ceiling, rounded down with
a minimum increment of one row. A size rejection can shrink further.
A busy admission or transfer lease backs off without repeatedly splitting
a transaction that would fit. The feedback lock covers no network or
storage operations. The rekey ceiling is 32 and managed replica baseline
pages are capped at 64. The configured row limit can reduce both.
Replay still consumes a complete event.

## Consistency and rollback

Copy a bounded merge of source and destination keys, including deletes,
then replay changes. Restart the merge after a ring gap. Validate source
and target schemas, policy cuts, grant, intent, stream positions and owner
epoch. Commit the final state with predicates covering the observed heads.
On conflict, reread and retry with backoff. A lost response is safe to
resolve by reading the current owner. An old worker cannot reactivate an
old route by writing its cached checkpoint.

* **Index-only placement.** In `indexes` mode, copy the protected documents
  into the enrolled table and maintain its configured native indexes.
  Select text and vector independently. The primary remains the writer.
  A whole-tenant search uses a current secondary only for candidate IDs.
  Verify the pinned request and worker intent, policies, schema, generation
  and both heads. Hydrate and score at the primary. Recheck after the read.
  If the copy lags, use an eligible primary plan or reject a required text
  operation. Replaying until current restores eligibility. This design
  pays for a physical row copy.
* **A group of relations.** Supply the same ordered list of two through
  eight root IDs, destination IDs and source names, mode, worker and
  generation on all members. With external workers, stage each member
  with `SYNC TENANT REPLICA`. Managed workers stage their own copies.
  Sync reports `caught_up` when a member reaches its local head. A grouped
  cutover stays in `replaying` while it applies new events, even if each
  step reaches the current head. It needs a quiet step to verify all
  members and return `cutover`. The Go SDK also allows one confirmation
  after `caught_up` for compatibility with earlier servers.
  The publishing worker resolves every relation again and checks
  permissions and checkpoints in the same direction. Publish all owner
  records and invalidate the positions in one control transaction. A
  concurrent writer holds the group back. In automatic mode any hot
  member can promote the group. Returning to shared requires sustained
  low demand on every member. A cold vote expires after two observation
  windows. The controller records a common direction and the vector of
  owner epochs under the lowest root, in the transaction that reserves
  one migration start. All workers resume that decision across retries.
  An owner change or a higher plan generation invalidates it. Declare
  group dependencies explicitly before enabling movement. Include every
  previous member when updating a group. To add a pair, first bring its
  owner to the same side as the group. The SDK checks these fences in
  the publication transaction. A concurrent move can invalidate a
  preflight check. To recover, publish a higher generation with
  `PreserveGroups` and an explicit `shared` or `dedicated` goal. This
  SDK option reads current membership in the same transaction, retains
  each complete group and leaves independent pairs separate. Owner
  checks apply within each retained group. The transaction updates
  desired plans and worker tickets together. Actual handoffs remain
  independent across groups. Inspect each source until the owners agree,
  then publish the enlarged group at another generation. Index-only and
  retirement plans require a single shared owner.
* **Return and retirement.** Publish a higher-generation `shared` request.
  Reverse the copy and replay before flipping the active owner. Keep the
  old copy during the rollback interval. Use `retire` only after the root
  is active. Each bounded delete is owner-fenced and updates the inactive
  stream and indexes. Stop the worker after `retired`. Preserve the owner
  epoch, enrollment and generation watermark. Retirement leaves physical
  tables, historical logs, backups and external consumers under their own
  retention rules. Never roll back by removing the logical root marker.

## Moving SQL relations and immutable indexes

Choose the unit of movement before allocating storage.

* A document pair in `default.public` can change its logical owner as
  described above. Enroll compatible schemas, active policies and a
  narrowly authorized worker. A deployment allocator can create a fresh
  destination with an operation marker, read back its ID, install both
  policies and wait for the active generation and catalog epoch. Keep
  partial creations offline after an uncertain DDL result. Enrollment,
  granting worker access and dropping drained tables are separate decisions.
* For existing SQL tables use replica relocation. A relation created for
  one tenant can carry an immutable `exclusive_tenant` binding. Every
  range follows the tenant's reserved voters. Keep its table ID, indexes,
  constraints, policy and transaction history in place. The binder checks
  the authenticated tenant on each relation and still verifies the mandatory
  row policy. Do not relabel a mixed table to extract one tenant. A mixed
  relation with tenant keys can move by prefix. Unordered mixed SQL keys
  can use online SQL conversion before individual tenants move.
* A knowledge publication consists of immutable pages and separate live
  grant state. Opt in per publication. Copy bounded vector blocks, then
  their directory and finally the manifest. Verify every content digest and
  destination readback. Switch one grant by its exact row version, retaining
  its approval deadline, visibility bitmap, withdrawals and generation.
  A concurrent authority change wins over a stale copy. An older watcher
  may still reduce access to the same snapshot across a layout change.
  Keep both layouts until all grants and readers have drained. A grant
  selects one layout exclusively. Recovery reads the grant before retrying.
  Source knowledge records and independent graph stores keep their own
  provenance and retention lifecycle.

For a reserved pool, observe the entire family in one cluster snapshot.
`CheckTenantFamily` verifies prefix and whole-table coverage, voter health,
backend-specific convergence and the absence of unrelated replicas on
reserved nodes. A transition can finish at different times for different
ranges. The check is a readiness condition, never an authorization proof.

## Rolling upgrades and voter replacement

Use an immutable build. Run `antfly metadata --check-tenant-upgrade tenant-v1`
in an isolated process before changing a serving image. The command exits
before configuration, credentials, listeners or storage are opened. Require
`quepaxa-recovery-v1` before a disk replacement or upgrade of an already
recovered group. Treat an unknown name, a failed process or an older build
without the probe as unqualified. A successful exit establishes only
binary support. Keep checking live catalog decoders, table writer pins,
gateway capabilities and v12 completion receipts on the serving revision.
Keep admission closed during the transition. A rollback must preserve the
active policy and every durable format already in use.

For bidirectional rolling upgrades of an active tenant profile the minimum
is `tenant-v1`, a live v1 writer barrier, durable v12 completion, and
support for the installed migration and grant formats. The development
baseline for this check is `bc4c8f9ab3`. Run the probe on **each**
destination, including rollback. A receipt for the forward upgrade does
not establish that the predecessor can read a newer format. Once a
replacement is published, require `quepaxa-recovery-v1` even on rollback.
A rejected probe must leave the serving processes and storage intact.

The [v0.3.x storage upgrade](../reference/v03-server-upgrade.md) remains a
separate path. A binary that can reopen a directory can still lack the
managed tenant protocol. Use `ANTFLY_TENANT_INCOMPATIBLE_BIN` with
`test_tenant_incompatible_release` to verify explicit rejection of an
older release. Signals, timeouts and execution failures fail this test.

For v0.3.12, qualify storage and mixed-version RPC before enabling tenant
enforcement. Keep a stopped copy for rollback to that release. Its worker
understands the admitted JSON predicates. A coordinator retries a rejected
binary predicate once as JSON, preserving both the filter and exclusion.
This applies to the shard query, preflight, text statistics and temporal
aggregation, including its final merge. The same deadline and privacy
requirements apply to retries. A reporting worker sends capacity details
only when the metadata peer advertises them and can persist framed index
records. Omission on an older coordinator means the observation is
unavailable. The worker still enforces its local capacity limits.

The v0.3.12 Darwin arm64 release passed the standalone reopen, crash,
update/delete and portable/native restore controls, stopped Raft upgrade
and restart, and both mixed RPC orders. It rejected all three managed
protocol probes. Repeat this matrix with the actual distribution before
deployment.
Use a new evidence directory per command.

```sh
export ANTFLY_BIN="$PWD/zig/zig-out/bin/antfly"
export ANTFLY_TENANT_INCOMPATIBLE_BIN=/path/to/v0.3.12/antfly
for suite in standalone swarm rpc; do
  case "$suite" in
    standalone) set -- ;;
    swarm) set -- --swarm-only ;;
    rpc) set -- --rpc-only ;;
  esac
  python3 scripts/ci/qualify-v03-server-upgrade.py \
    --old-bin "v0.3.12=$ANTFLY_TENANT_INCOMPATIBLE_BIN" \
    --new-bin "$ANTFLY_BIN" --work-dir "zig/zig-out/qualification-$suite" "$@" || exit 1
done
uv run --project zig/e2e/antfly pytest \
  zig/e2e/antfly/test_tenant_failover.py::test_tenant_incompatible_release
```

Set `ANTFLY_BIN` and `ANTFLY_TENANT_PREVIOUS_BIN` to different compatible
executables and `ANTFLY_E2E_QUEPAXA=1` to run `test_tenant_rolling_upgrade`
and the rolling cases of `test_tenant_managed_completion`. Exercise positive
and negative grants after each restart. Both backends authorize cast and
routine snapshot requests before a linearizable catalog read. A missing
cast in a validated snapshot permits ordinary conversion. An unavailable
catalog must never be interpreted as an absent cast.

### Live QuePaxa ranked SQL readiness

Gate the catalog operations that implement the feature. By default every cast and
routine snapshot requires the complete QuePaxa catalog membership to
support both operations, including when a cast resolves to a routine.
The owner sends a capability mask with the fresh, authenticated read
challenge and collects bounds from all voters in the same parallel
round. The reply is bound to that challenge, group and incarnation.
Only a successful identity-stable snapshot carries the internal
`X-Antfly-Catalog-SQL-Snapshots: 1` acknowledgement. An upgraded
QuePaxa ingress requires this or a v2 acknowledgement even on a
successful response from a predecessor. Live mode retains no proof
between reads.

In live mode an older or unreachable voter pauses these snapshots
even if a majority is available. A capability
failure returns retryable SQLSTATE `53300` (HTTP 503) without rows.
The SQL error reports an unavailable consistent statement read. A
compatible catalog snapshot requires voter readiness and, in quorum
mode, an active generation. Check both before retrying.
Cancellation and request deadlines still apply. Other catalog selectors
retain majority reads. Raft and the durable QuePaxa command format are
unchanged. This tradeoff keeps rollback reversible. The check applies
to every caller of the two selectors, regardless of query spelling.

On an authenticated tenant status response, a QuePaxa ingress reports
`X-Antfly-Tenant-Ranked-SQL` using a bounded cast snapshot through the
same path. Require a single `1` from every ingress before promising the
feature. `pending` means retry later. An omitted header supplies no
evidence, including on a legacy ingress. The SDK exposes this distinction
as `TenantGatewayCapabilities.RankedSQL`. Status cannot authorize a later
read. Withdraw the promise before rollback to an older ingress because
a pair of older processes cannot enforce the check.

Run `test_tenant_ranked_catalog_readiness` with data first against both
`bc4c8f9ab3` (no projections) and `b8dc09b438` (projections without a
membership check). Exercise loss, rollback and restart after full
readiness. The catalog-first rolling test also checks positive and
negative grants across mixed data versions. Repeat after replacement.

Preserve the log cursor, prepare a managed reference on the previous
build, require a mixed quorum to pin and complete it, then read it after
rolling back a witness. Repeated acknowledgement and settlement must be idempotent.
Compatibility between two development builds does not qualify a release
that lacks the original migration or completion contract.

### Replicated ranked SQL activation

For deployments with controlled rollouts, enable `quorum_ranked_sql` in
each QuePaxa catalog profile and pass `--quorum-ranked-sql` on each
QuePaxa data process. Preflight the image with
`antfly metadata --check-tenant-upgrade quepaxa-ranked-sql-v1`.
This contract includes recovery support. Keep external admission closed
during the transition. Roll data first. These ingresses require a single
internal snapshot acknowledgement of `2`, so an unactivated catalog or a
successful legacy read cannot qualify. The public status contract stays
the same. Explicit activation is an operator responsibility.

Use authenticated service POSTs to `/internal/v1/catalog/ranked-sql` on
the catalog administration listener. Supply the enrolled `incarnation`,
the current `generation` (empty string before replacement), and an
`action`. Check the version, node, incarnation and generation in every
reply. Serialize desired changes against the deployment owner.

1. Read `status` for the current `epoch` and `active` flag. Only this
   action omits `expected_epoch`. A fresh group starts at zero.
2. Submit `activate` with the observed epoch to one voter. Require fresh
   support from every member and conditionally install the state at
   that exact log prefix. The reserved job record binds protocol v1 to
   the configuration epoch, incarnation, sorted membership and voter
   generation. Concurrent changes require a new observation. After an
   ambiguous result inspect status before retrying.
3. Once committed and applied, each ranked read requires a fresh bound
   from a compatible majority. One unavailable catalog voter is tolerated
   in a three-voter group. The new capability bit is distinct from live
   snapshot support. A replaced catalog generation must activate again,
   even if its checkpoint contains a positive record. A process restart
   on the same generation can recover that record.
4. To downgrade, close external admission and stop activation attempts.
   Commit `deactivate` on one voter with the observed epoch. Even a
   disabled group advances its epoch to fence delayed activation attempts.
   Send `drain` with the new epoch to **each** catalog voter. Each
   acknowledgement waits for prior local snapshot projections and checks
   the disabled state at a linearizable cut. A missing acknowledgement
   blocks the downgrade. Keep the current images and profile until all
   three agree, then withdraw the flags and roll back. Keep old binaries
   fenced from active volumes and services. An unmanaged older process
   cannot enforce a contract introduced after it shipped.

Authorize every request before reuse. Requests queued before a common
read round can share its successful result. Later arrivals require a new
round. A bounded per-catalog cache uses the complete selector and the
applied log index, which also covers outcome changes outside the SQL
schema revision. Each of 16 slots holds at most 512 bytes of key and
4096 bytes of response. Larger projections bypass retention. A write
can cause a miss even if the affected SQL object was unchanged. Never
cache errors or use wall-clock freshness for permission or availability.

Run `test_tenant_ranked_activation` with `ANTFLY_E2E_QUEPAXA=1` for
restart, voter loss, stale control and drain coverage. Set
`ANTFLY_RANKED_SAMPLES=120` and run `test_tenant_ranked_latency` with
pytest `-s` to compare both modes. On hosts with a small ephemeral port
range use `ANTFLY_RANKED_PAUSE=32` between phases and run separately
from other network tests. Only the measured interval contributes to QPS.

### Loss of one QuePaxa voter

An unavailable voter can recover in place on its original root. Permanent
loss requires explicit authorization, a fenced old process and volume,
a blank destination, and both other enrolled voters. Stop if another
identity, service address or authority changed. Never make an empty root
a voting member by starting a fresh cluster. The protocols differ by role.

* For data, allocate a fresh node and store ID and wait for the new physical
  root and live status generation to register. With `repair_placements`
  enabled, submit the authenticated removal intent for the lost node.
  The catalog worker seals the predecessor, stages the successor, checks
  transfer receipts and activates its roster. For each affected group
  verify that all intents agree on the ordered peer IDs and each replica
  ID is its node’s one-based position in that list. The voter fingerprint
  covers membership independently of order. Require a live local voter
  report from the new root. Never reuse the old store ID or transplant
  a recorder's WAL.
* For the fixed three-voter catalog, drain the formation and mount the
  two survivors read-write on a single offline recovery host. Fence
  attachment and network access to the old voter externally. Use the
  original group, incarnation, key and addresses. Set `mode` to `recover`
  and `voter_generation` to a fresh nonzero 16-byte value in lowercase
  hex in all three profiles. On the **new** volume run the normal metadata
  command with the lost ID and `--quepaxa-rebuild /cfg/plan.json`.
  The following plan replaces catalog voter 3 for the first time.

```json
{
  "prior": null,
  "sources": [
    {"node": 1, "root": "/donor-1/replicas"},
    {"node": 2, "root": "/donor-2/replicas"}
  ]
}
```

For a subsequent rebuild supply the previous generation in `prior`.
The recovery process locks both survivors, verifies ordered membership
and the common learned prefix, and aligns their suffixes. It uses the two
durable recorders to settle an outstanding last slot through QuePaxa.
The replacement contributes no vote. A disagreement, missing payload,
sealed configuration or unsupported epoch stops recovery.

Only learned decisions enter the staged log. For a protected catalog,
provide the original `ANTFLY_QUEPAXA_WAL_KEYRING` and
`ANTFLY_QUEPAXA_METADATA_KEYRING` references to the offline command.
The replacement enrolls its own WAL and projection under its own node ID.
It copies the complete decision history and streams a pinned survivor
projection into the replacement in bounded transactions. This preserves
publication proofs without writing a plaintext checkpoint. The replacement
verifies the copied cursor against the log, replays outstanding decisions
and checks the incarnation and final prefix before publication.
Publish the directory atomically and sync
each generation marker. Restart a failed attempt with the identical plan,
generation and claims while all listeners remain down. The new transport
key is derived from the cluster key, incarnation and generation. Old
markers and old peer traffic cannot join the new formation. Preserve the
original disk fencing even after recovery. A party with the cluster key
is trusted. This procedure needs exclusive access to both surviving
disks and enough space for staging. It cannot recover loss of a majority.

For protected catalogs, pass the approved `--voter-generation` to the
[stopped catalog collector and rotation command](../../zig/ENCRYPTION.md#resume-a-stopped-quepaxa-metadata-rotation).
Keep the retired disk in the retained inventory. Rewrapping its keys
does not enroll it into the new voter generation.

Enroll the original data voters before taking one offline. Register and
enroll the replacement under its new node and store IDs before requesting
removal of the old voter. Reusing an API address does not transfer signing
authority.

Run `test_tenant_catalog_replacement` and `test_tenant_data_replacement`
with the QuePaxa fixture enabled. The catalog case retries interrupted
publication, rejects the retired root and commits a new table with one
donor offline. The protected case also rotates the shared WAL key across
catalog and data voters. It verifies a local read on each data voter
after cold recovery and reconciles the retained catalog disk with the
six live voters. See the [data rotation procedure](../../zig/ENCRYPTION.md#resume-a-stopped-quepaxa-data-wal-and-apply-rotation).
The data case reuses the service address, changes the
physical owner and checks both grant decisions on the successor.

## Scope and validation

For stronger resource isolation, collect per-tenant queue, CPU, cache,
compaction, disk and tail-latency signals at the execution and storage
owners. Calibrate admission against measured costs and split execution
pools when separate scheduling or failure domains are required. Enforce
volume, zone and process placement in the deployment layer. Use a private
deployment when shared ingress, metadata, storage or backup resources
violate the service contract.

Run the [placement suites](tenant-placement.md#verification) and
`test_tenant_placement_catalog`, `test_tenant_group_cutover`,
`test_tenant_online_rekey`, `test_tenant_document_rekey` and
`test_tenant_managed_placement` in
`zig/e2e/antfly/test_tenant_failover.py`. The 100,000-identity unit test
bounds meter state only. For capacity qualification, measure 1k, 10k and
100k registered tenants with a skewed hot set. Compare throughput, p99
latency and recall against exact authorized search during promotion and
demotion. Exercise ring wrap, duplicate workers, revocation, lost replies
and interrupted group moves with deterministic fault schedules. Repeat
the operator rollout on Kind and verify actual host losses on separate
machines before claiming cross-host isolation.

### Concurrent conversion and placement

Run `test_tenant_migration_capacity` from `zig/e2e/antfly` with a built
runtime. The default six-process regression registers eight tenants and
moves two 48-row relations for the hot tenant. It issues writes with the
migration barrier active and checks the rows after both conversions.
Two clients query the hot tenant and a rotating neighbour throughout
copy, promotion, indexed operation, demotion and validation. Each query
checks its top result against the expected tenant and requests exact
recall auditing. A run must observe an indexed plan on the dedicated
owner. This fixture uses Linux or macOS process counters.

```sh
ANTFLY_MIGRATION_TENANTS=1000 ANTFLY_MIGRATION_ROWS=128 \
ANTFLY_MIGRATION_REPORT=move.json \
uv run pytest -s test_tenant_failover.py::test_tenant_migration_capacity
```

Increase tenant count and rows per relation independently up to 100,000.
The report records phase durations, successful requests per second,
rounded-up p99 latency including retries, neighbour p99 relative to
baseline, retries, plans, minimum recall and sampled aggregate resident
memory. It also records completed rows per second across the entire move
and the ratio of process writes to source key and compact JSON bytes.
This ratio includes replication, background work and owner changes.
It differs from the logical mapping size. Memory peaks are sampled
between requests and can miss short spikes. Short phases have few samples.
Use repeated runs on comparable hosts for sizing.

Set `ANTFLY_MIGRATION_LIMITS` to a JSON object with any of `min_qps`,
`max_other_p99_ratio`, `max_retry_responses`, `max_peak_rss_bytes`,
`max_rss_growth_bytes` or `max_write_amplification`. Thresholds apply per
phase except for write amplification, which covers the entire move.
Correctness checks apply even without performance limits.

### Sampling maintenance work

Sample `SHOW TENANT MAINTENANCE` on each public process at both boundaries.
Subtract per process before aggregating. Reject a changed process set,
restart, or regressing counter. The SQL result has a single string column
named `maintenance` containing JSON. Counters are monotonic process totals
with no tenant labels. Sampling is approximate across concurrent writes.

| Fields | Interpretation |
| --- | --- |
| `raft_bytes`, `raft_checkpoint_bytes` | Encoded Raft persistence including the checkpoint subset |
| `quepaxa_bytes` | Synced QuePaxa log frame payloads |
| `wal_payload_bytes`, `lsm_wal_bytes` | Generic WAL payloads and LSM WAL appends at different layers |
| `manifest_bytes`, `flush_bytes`, `compaction_bytes` | LSM metadata, flushed runs and compaction outputs |
| `posting_bytes`, `ticket_bytes`, `mapped_bytes` | Prepared index and control records, including attempts that can lose a race |
| `pages`, `rows`, `reduced_pages` | Successful local worker calls, row progress and calls below the configured ceiling |
| `retries`, `throttled` | Failed worker calls and the subset blocked by capacity |

These layers overlap. Never sum them to estimate device writes. All
co-located workloads contribute. Catalog-only processes are outside the
SQL sample. Use process or device measurements for total amplification.
The benchmark samples each phase and the full operation separately,
including gaps for control statements only in the full interval.

Run matched controls with the same size, worker settings and minimum
seconds per phase. `read_only` keeps both datasets stationary.
`conversion` runs only the legacy rewrites. `placement` only changes
owner. `combined` runs both and is the default. A run with no conversion
reports zero moved rows and null rewrite amplification.

```sh
for control in read_only conversion placement combined
do
  ANTFLY_MIGRATION_CONTROL="$control" ANTFLY_MIGRATION_TENANTS=1000 \
  ANTFLY_MIGRATION_ROWS=512 ANTFLY_MIGRATION_SECONDS=30 \
  ANTFLY_MIGRATION_REPORT="$control.json" \
  uv run pytest -s test_tenant_failover.py::test_tenant_migration_capacity || exit 1
done
```

Use `ANTFLY_MIGRATION_TARGET_MS` and `ANTFLY_MIGRATION_QUANTUM` to change
the default test values of 2000 and 2. A minimum window keeps issuing
foreground reads after a fast phase completes. Increase the copy size
until the migration itself spans the desired measurement interval.
`min_moves_per_second` and `max_` followed by any counter name apply to
the whole operation. Set application thresholds using repeated runs on
the intended hardware.

### Raft persistence and recovery limits

The WAL replica uses its existing Ready deltas between full checkpoints.
This applies to the general replica store, including migrations. A small
insert need only persist its delta and the required consensus state.
The default fold triggers at 2,048 records or the previous image size
clamped to 256 KiB through 8 MiB. A record may cross the byte threshold.
After replaying at least 16 deltas the measured decode rate can lower
the next record limit toward a 25 ms target with a floor of 64. This is a
local estimate of decode cost. It excludes storage latency and image load.
Snapshot publication and clean shutdown retain explicit durability barriers.

When stopping a metadata process, join the session scheduler before the
SQL drain closes its worker queue. Keep Raft progress available while
admitted SQL finishes. During teardown, cancel outstanding read barriers
and reject new ones before joining the remaining maintenance workers.
Otherwise a lost quorum can impose a fresh timeout on each cleanup scan.
Cancellation never supplies a read result or changes a proposal outcome.

Before copying any retained log payload, the owner measures the encoded
header, entry descriptors, payload lengths and asynchronous task storage.
A deferred checkpoint or compaction reports that full charge to the host
without allocating the tail or starting I/O. An admitted operation copies
the retained entries directly into one immutable buffer. Snapshot payload
lifetime stays with the caller until persistence joins.

On reopen, first locate the newest checkpoint and check transfer fences.
Then decode that image and its contiguous tail using borrowed WAL entries.
A gap in the suffix fails recovery. Async publication makes the checkpoint
durable before scheduling prefix truncation as independent maintenance.
A restart between those steps rediscovers the reclaimable prefix. A later
append cannot expand the old truncation bound. The synchronous path still
reclaims inline. The file-image backend keeps its existing format.

The suffixes of `raft_checkpoint_records`, `raft_checkpoint_size`,
`raft_checkpoint_time`, `raft_checkpoint_snapshot` and
`raft_checkpoint_flush` identify triggers. Each counts folds.
`raft_folded_records` counts incorporated deltas, independently of
physical reclamation. `raft_retained_entries` and `raft_retained_bytes`
sum retained entries and payload bytes across images. Compare
`raft_incremental_syncs` with `raft_replay_bytes` and `raft_replay_ns`
when tuning the tradeoff between steady writes and restart time. Sample
counters on the same process. A mixed set of binaries may omit new fields.

### Matched migration controls

A six-process local Raft run used 1,000 registrations, two 512-row
relations, a ten-second minimum per phase, a 32-row ceiling, a two-second
page target, a two-page turn and two reserved foreground slots. Each
control includes its own baseline. The intervals differ in length because
they follow the work to completion. Treat these byte totals as observations
of complete operations. Subtracting them would mix different durations
and different amounts of foreground work.

| Control | Process writes | Raft | Of which checkpoints | LSM WAL | Flush | Compaction | Rows/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| read_only | 18,776,064 | 9,143,278 | 7,851,247 | 10,857,229 | 1,005,935 | 1,422,422 | — |
| placement | 210,165,760 | 93,817,880 | 86,680,620 | 107,822,343 | 10,396,333 | 10,602,425 | — |
| conversion | 1,115,906,048 | 542,897,080 | 510,493,262 | 608,844,670 | 59,286,564 | 59,395,915 | 5.91 |
| combined | 1,383,354,368 | 682,092,713 | 642,333,015 | 761,782,271 | 72,830,602 | 72,888,466 | 4.86 |

In the combined run, 1,024 source rows comprised 68,388 bytes. The mapping
used 171,008 bytes. All searches returned the expected first result and one
foreground request retried. Neighbour p99 rose from 94.5 ms at baseline to
218.5 ms during promotion. The workers completed 146 calls, four with
smaller page budgets. Of 38 unsuccessful calls, 34 reported capacity
pressure.

Checkpoints accounted for 94% of measured Raft bytes in that run. Total
process writes reached 20,228 times the small logical source payload. Measure
checkpoint frequency and size on a representative deployment before raising
worker limits. These single-host debug runs shared resources with builds
and other tests. They do not establish sustainable throughput. The earlier
measurements below predate this scheduler and its counters.

### Repeating the controls with bounded Raft replay

The following repeat used the settings above on the same local host.
It compared the previous 64-record fold policy with the adaptive policy.
Both runs used development builds. The repeat overlapped a Linux image
build and other tests. These are whole-operation samples, with one run
per control, so the timings include competition for the host.

| Control | Process writes | Raft | Of which checkpoints | LSM WAL | Flush | Compaction | Rows/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| read_only | 8,208,384 | 1,081,734 | 0 | 2,580,504 | 175,372 | 954,608 | — |
| placement | 198,828,032 | 37,207,507 | 25,985,829 | 57,944,889 | 4,918,255 | 18,691,661 | — |
| conversion | 663,969,792 | 109,168,955 | 73,696,506 | 178,810,031 | 15,178,865 | 65,890,091 | 5.43 |
| combined | 900,059,136 | 139,651,613 | 91,133,937 | 233,439,363 | 19,503,727 | 93,614,203 | 3.82 |

For 1,024 converted rows and 68,388 source bytes, the repeat measured
85.8% fewer checkpoint bytes, 79.5% fewer encoded Raft bytes and 34.9%
fewer process writes by byte count. Compaction bytes increased. Combined
throughput fell from 4.86 to 3.82 rows/s. Neighbour p99 in the repeat
was 884.75 ms at baseline and peaked at 979.25 ms during conversion.
All four controls retained recall@1 of 1.0. The different baseline
latencies preclude attributing throughput or latency changes to Raft.
The byte measurements use the existing storage-owned counters. The run
preceded the fix that forwards the additional trigger counters across
split archives, so it cannot establish the distribution of fold reasons.
A subsequent live smoke run with the corrected CLI measured 12 size
triggers, six snapshot triggers, 5,341 folded records and 75 applied
watermark writes. The live test checks the trigger totals whenever
the replica emits checkpoint bytes.

### Alternating Raft migration comparison

Use two distinct executables built with the same compiler and optimization
mode. Start with an unused output directory. The driver checks the binary
digests, runs serial trials in alternating order and rejects changes in
the amount of work. Each report retains per-phase statistics and process
counters. Use `--legacy-baseline` only for a predecessor that lacks the
entire family of fold counters. A missing individual counter or a counter
reset still fails the comparison.

```sh
uv run --project zig/e2e/antfly python zig/e2e/antfly/compare_tenant_raft.py \
  /path/to/previous zig/zig-out/bin/antfly zig/zig-out/tenant-raft-comparison \
  --legacy-baseline
```

The six runs below compare the 64-record build at `7b55d2209d` with
the adaptive build based on `bc4c8f9ab3`, including the catalog read
change and preceding the separate v0.3.12 RPC fixes. Both were native
Debug builds on the same host. Each run started six processes, enrolled
1,000 tenants, moved 512 rows in each of two relations and exercised
placement under concurrent reads. The minimum phase length was 10 s.
The p99 columns show the neighbour before migration and its highest
phase p99 during work. Foreground QPS uses all non-baseline reads and
their elapsed time.

| Trial | Policy | Rows/s | Baseline p99 ms | Peak p99 ms | Foreground QPS | Checkpoint bytes | Raft bytes | Process writes in bytes |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 64 records | 4.16 | 284 | 315.50 | 7.60 | 678,642,814 | 720,174,861 | 1,453,056,000 |
| 2 | adaptive | 4.56 | 171.25 | 291.50 | 8.03 | 80,723,940 | 121,646,785 | 774,782,976 |
| 3 | adaptive | 3.98 | 258 | 323.25 | 6.38 | 90,241,488 | 136,532,895 | 869,498,880 |
| 4 | 64 records | 4.18 | 292 | 326.50 | 6.01 | 726,111,895 | 769,344,283 | 1,523,093,504 |
| 5 | 64 records | 4.40 | 278 | 313.00 | 6.26 | 676,441,942 | 717,629,116 | 1,434,415,104 |
| 6 | adaptive | 4.49 | 280.50 | 297.25 | 8.15 | 80,315,628 | 120,197,060 | 751,337,472 |

All six runs retained recall@1 of 1.0. Median throughput went from 4.18
to 4.49 rows/s and median peak neighbour p99 from 315.50 to 297.25 ms.
Median checkpoint bytes fell 88.1%, Raft bytes 83.1% and process writes
46.7%. The original 21% slowdown did not recur consistently. In the
reverse-order pair the adaptive run was 4.8% slower. Keep the replay
limits and repeat before tuning them for a deployment.

No image builds or other qualification suites ran alongside this test.
Independent compiler processes appeared in 148 of 257 five-second samples
during the first four trials. A separate pair (`--pairs 1`, trials 5
and 6) started with nearly equal baseline latencies and saw compiler
activity in 33 of 124 samples. These are shared-host observations. Use an
idle host and more pairs to estimate small latency differences.

### Local capacity observations

The six-process loopback fixture registered a grant and one document per
tenant. Six clients checked signed SQL reads across three endpoints. The
second pass reversed the order and added one read for tenant zero per read
of the sample. Each response was checked against the expected row. No reads
needed a retry. These are single developer-machine runs with other builds
active. They do not establish a service-level objective.

| Registered | Sample | Uniform reads/s | Uniform p99 ms | Skewed reads/s | Skewed p99 ms |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 1,000 | 117.32 | 76.69 | 115.80 | 95.11 |
| 10,000 | 10,000 | 114.32 | 103.75 | 108.65 | 133.23 |
| 100,000 | 3,000 | 104.19 | 125.45 | 106.63 | 139.06 |

The first two runs used the preceding catalog build. The last used the
build with whole-relation placement. To reproduce the latter run, set
`ANTFLY_TENANT_CLUSTER_SCALE=100000` and
`ANTFLY_TENANT_CLUSTER_SAMPLE=3000` for `test_tenant_cluster_capacity`.
Omitting the sample size exercises every registered tenant. Sampling
includes both ends of the ID range and leaves registration unchanged.

### Local migration measurements

These runs used the six-process Raft fixture and a local debug build.
Each run registered the indicated number of tenants, then moved two
128-row relations for the hot tenant. The number of reads reflects the
duration of each phase. Half the reads target the hot tenant. The other
half rotate through the remaining identities. Large registrations exercise
a sample during migration.

Every returned top result matched the expected tenant. Each phase
achieved 100% recall at one. Each dedicated phase included indexed hot reads.
The rows per second figure covers both migrations and the placement round trip.
The denominator for the write ratio was 16,932 logical source bytes in
each run. The process counters include replicated control traffic and
index work across all six processes. The large ratios for these small
payloads warrant a separate steady-state write test before sizing storage.

| Registered | Reads | Retries | Rows/s | Mapping bytes | Peak RSS bytes | Process writes in bytes | Write ratio |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 3,630 | 2 | 1.29 | 42,368 | 3,190,276,096 | 996,655,104 | 58,862× |
| 10,000 | 3,938 | 2 | 1.35 | 42,752 | 3,195,256,832 | 939,921,408 | 55,512× |
| 100,000 | 4,044 | 1 | 1.34 | 42,752 | 4,343,988,224 | 1,331,798,016 | 78,656× |

| Registered | Phase | Reads | Reads/s | Hot p99 ms | Other p99 ms |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1,000 | Baseline | 32 | 26.82 | 91.75 | 83 |
| 1,000 | Conversion | 1,594 | 17.11 | 628.25 | 669 |
| 1,000 | Promotion | 1,858 | 24.89 | 159.5 | 131 |
| 1,000 | Indexed | 26 | 3.97 | 568 | 74.25 |
| 1,000 | Demotion | 110 | 4.93 | 772 | 125.75 |
| 1,000 | Validation | 10 | 18.73 | 109.75 | 76 |
| 10,000 | Baseline | 32 | 25.17 | 99.75 | 101.75 |
| 10,000 | Conversion | 2,112 | 24.73 | 128.5 | 133.5 |
| 10,000 | Promotion | 1,648 | 22.53 | 201.5 | 173 |
| 10,000 | Indexed | 26 | 3.88 | 594.25 | 82 |
| 10,000 | Demotion | 110 | 4.96 | 759.75 | 205.25 |
| 10,000 | Validation | 10 | 16.61 | 147 | 92.75 |
| 100,000 | Baseline | 32 | 25.41 | 124 | 107.75 |
| 100,000 | Conversion | 2,140 | 24.92 | 163 | 143.75 |
| 100,000 | Promotion | 1,722 | 23.54 | 195.75 | 180.75 |
| 100,000 | Indexed | 26 | 4.08 | 517.5 | 102.5 |
| 100,000 | Demotion | 114 | 4.88 | 795.5 | 392 |
| 100,000 | Validation | 10 | 17.67 | 141.25 | 105.5 |

These are single local observations. Other builds and tests ran on the
same machine. Baseline and indexed windows were short. The runs do not
establish a throughput target or a trend with tenant count.
