# Native tenant isolation

Status is experimental. This document tracks [#2189](https://github.com/antflydb/antfly/issues/2189)
and [PR #2191](https://github.com/antflydb/antfly/pull/2191). See the
[operator reference](../reference/auth.md#tenant-policies) for configuration
and [source knowledge](source-knowledge.md#contribution-access-on-shared-entities)
for the requirements on shared evidence.

See the [gateway contract](tenant-gateway.md) for issuer and rollout responsibilities.
The [placement controller](tenant-placement-controller.md) keeps the same
authorization checks across owner changes and secondary index reads.

## Security contract

An application selects one tenant through a verified credential. Antfly owns
the checks on each relation, primary image, candidate, edge and result.
No tenant needs an external authorization service for permissions stored in
Antfly. The profile starts closed. Enabling a new request type requires a path
from authenticated admission to the storage owner and back through validation
before delivery. Keep unqualified routes private.

A tenant key prefix improves routing. It cannot authorize a row. Require a
restrictive `PUBLIC` predicate for every operation and both image checks.
The configured string column must equal `auth_attribute('tenant_id')`.
Other restrictive policies and credential filters still apply. A matching
permissive policy must also exist. Approve a shared reference table separately
and only when every authorized tenant may read every row.

Use [SET TENANT KEY](../reference/auth.md#declaring-a-tenant-key) to express
that invariant on a new or existing table. The SQL compiler constructs both
predicates from a single column identifier and a fixed authenticated claim.
Admin admission validates the bound policy and catalog revision. The same
metadata proposal stores the definition and begins a topology-fenced
publication. A lost receipt can be reconciled by repeating the declaration
on the same table ID. A serving matching key succeeds without incrementing
the generation. A different definition under that name is a conflict.
Keep the relation offline until owner acknowledgement and inventory
enrollment. A policy declaration never changes the encoding of old keys.

For a tenant-keyed SQL insert without an explicit storage ID, generate an
opaque row identity under the authenticated tenant prefix. Logical primary
keys and unique constraints continue to use native SQL enforcement.
Require the owner in every uniqueness domain before admitting writes.
Retain explicit storage IDs for existing integrations and validate their
prefix on each write. Both paths check the proposed tenant column.

Use separate authorization domains for ordinary application documents and
for collections with mixed contribution permissions. The document dispatcher
refuses audience-scoped membership tables. Keep raw evidence, resolver, grant
and policy tables private, including on other listeners and older nodes.

## Admission and release

1. Verify the local account, API key or gateway assertion. Resolve the active
   tenant from authenticated metadata. Acquire local and optional cluster
   capacity. Bind the grant to the tenant, credential principal and revision.
2. Resolve every logical name to a physical table ID through the catalog.
   Check table permissions, schema, tenant column, policy generation and
   catalog epoch. Reject unknown IDs, replaced tables and incomplete policies.
3. Record each observed policy generation in a request-local map. Multiple
   uses of one table must agree. Sign the owner proof and apply the policy at
   the owner before projection. On joins, filter each input before matching
   or adding outer-join nulls. A cached plan cannot supply current permission.
4. Derive search candidates from permitted rows. A graph hop requires a
   visible destination. Compute aggregations and totals over authorized matches
   before pagination. Buffer a complete page. Discard it on resource exhaustion,
   cancellation, loss of authorization or a changed policy.
5. Check the observed tables against the active publication stamps and re-read
   the credential grant. A grant revision, primary version or content digest
   change invalidates the request. Changes committed after the final check can
   race network delivery. A later revocation cannot recall delivered bytes.

When preparing a write or discovering an integrity read, reverse-resolve
physical table names at a single catalog revision. Some older tables in
`default.public` have no reverse entry. For each such table, resolve the
literal name at that revision and check the returned physical identity.
A write also requires the ID from its prepared catalog snapshot. Reject
unbound generated `table:` names. These checks confer no permissions and
leave the serving policy and tenant enrollment requirements in place.

### PostgreSQL wire protocol

Adding `tenant_isolation` enables authentication when the setting is
omitted. Explicitly disabling it fails configuration validation.

A listener requires `pgwire_reads` and an explicit grants table. Its backend
exposes authenticated Describe and Execute for one-shot SELECT statements in
`default.public`. Both acquire tenant capacity, read the grant, record policy
generations while binding and validate both before returning. The configuration
rejects replication publication and spool settings. The listener exposes no
replication, native streaming or COPY callbacks.

With `pgwire_writes` enabled, Describe and Execute bind autocommit DML to
the same restricted table resolver and transaction callbacks as HTTP SQL.
The grant is a commit predicate. Validate prepared table bindings before
publication and recheck grant and policy observations before releasing
`RETURNING`. Suspended portals retain the original grant, credential
revision and policy stamps. Each subsequent page checks them again without
executing the mutation. Revocation after commit can suppress the response.
Check the committed row before retrying a write whose result was lost.

For [gateway SQL writes](../reference/auth.md#gateway-sql-writes), the
request credential records approval for one physical target after checking
the profile, grant and signed ID. Issue separate proofs for the old-row
scan, normalization, relational integrity checks and SQL publication.
Only publication has write access.
Every phase checks the admitted physical ID and both table permissions.
Token expiry still bounds each proof's lifetime.

`pgwire_sessions` additionally permits read-only READ COMMITTED blocks
and buffered SELECT cursors. A bare BEGIN selects read-only mode. Other
isolation levels, deferrable transactions, advisory locks and sequences
remain disabled. The connection retains the native transaction
guard, grant version and digest and local authorization revision. Each command
checks the session ID, principal and grant incarnation. A bound rollback can
release resources after a withdrawal. Commit uses the ordinary completion
receipt path for renewable credentials. Each SELECT still takes its own
snapshot and rechecks policies at release.

### Explicit tenant write transactions

Enable `pgwire_transactions` on the restricted listener and `sql_transactions`
on each write target and the live grant. `BEGIN READ WRITE` creates a
connection-owned set of catalog observations. Each command must match
the same native transaction guard and grant incarnation. Describe and
Execute both use the restricted resolver. Only Execute records a write
target and charges the statement budget. An execution failure invalidates
the block. ROLLBACK and disconnect discard uncommitted state. When a
commit conflict or lost lease returns the wire session to idle, the socket
also drops its transaction guard, grant pin and overlay bookkeeping.
Only the durable coordinator can resolve an uncertain outcome.

The native SQL session stages rows and read predicates. A later statement
on the same connection overlays staged rows on its snapshot. The profile
requires scoped keys, immutable ownership and both read and write rights.
It excludes global-key conflict opt-ins, triggers, and writes through a
credential row filter. The configured `transaction_limits` cap DML
statements and distinct write targets. The SQL mutation row limit covers
the whole block, including repeated modifications.

At COMMIT rebind each target by name and physical ID. Recheck its privileges,
the pinned policy versions for every observed table and the grant. Include
a version and digest predicate for the grant in the same durable decision
as the SQL writes. When an insert is updated in the same transaction,
the owner checks the final image as an insert with SELECT visibility.
The original absence predicate prevents replacing a concurrently created
row. An update to an existing row keeps its version and digest predicates.
A managed target also contributes its original stream head predicate,
coalesced change events and posting updates. Each statement that stages
writes retains the original stream heads of its managed inputs and the
owner records of routed inputs. Repeated references must agree. COMMIT
includes one predicate per head and owner, including absence if no record
existed yet. A source also written in the block shares the target's head
predicate. A concurrent insert or handoff therefore aborts the entire copy
with a serialization failure. Only a duplicate user key produces a unique
constraint violation.
Intermediate images from the private overlay never appear on the stream.
The private participant inherits the transaction's producer identity.
The coordinator validates a single origin across all participants
before sealing this complete list for recovery. A lost acknowledgement
requires reconciliation using the returned transaction ID.

Prepared plans cache syntax. Executing a bound statement reauthenticates its
authority at execution time. A buffered portal retains its original grant
alongside the catalog, permission and routing observations. Delivery checks
the grant at protocol validation boundaries, including resumption. For routed
reads it also rechecks the owner and both logical and physical policies.
Grant replacement invalidates the result even if the audience is unchanged.
See the [listener example](../reference/auth.md#tenant-pgwire-reads).

### Remote document reads

A routed read carries the signed principal and database in internal headers.
A separate document mode distinguishes a projected scan, a full image scan
for ranking, and a point lookup. These headers never become query parameters.
The owner requires an authenticated internal service even on listeners which
permit some legacy anonymous requests. It passes the scope into the normal
storage evaluator. A service token alone cannot supply a tenant identity.

An owner accepting a protected request acknowledges the document policy in
the response headers. The caller checks the acknowledgement before consuming
a successful response. Missing acknowledgement, incomplete headers or a
peer without streaming support stop the read. Keep every node upgraded.
The public API buffers the complete result before release so partial scans
cannot appear successful.

### Online policy publication

Exact generation pins remain the default. For an opted-in table,
`follow_policy` treats the generation and catalog epoch as lower bounds.
Every successor must still enforce the configured tenant equality on the
same physical table. A missing, disabled, pending or regressed publication
blocks access. A changed publication during execution requires a new request.
This allows an operator to publish a compatible policy on the existing table
without distributing a new profile to every server. A column change, table
replacement, restored catalog or audience reclassification requires fresh
approval. Never reuse generations for different policy contents.

A follower can move from pending to serving while an old reader is
draining. It may never have issued a local acknowledgment for the pending
phase. If Raft replays that earlier entry during restart, compare its
canonical snapshot against a strictly later intent or receipt on the
same install or disable path. Only the phase may change. Verify the
table, generation, epoch, descriptor and recomputed bundle digest.
A match returns no earlier acknowledgment and leaves the current gate
unchanged. The storage test checks both the in-flight intent and the
durable serving receipt after reopening. A different descriptor fails.

### Native SQL writes on existing tables

`native_sql_writes` admits one-shot INSERT, UPDATE and DELETE on an
explicitly classified RLS table with its original keys. This mode is
exclusive with the document API. It works with existing document and
relational schemas. The compiler handles point and set writes through the
same restricted SQL backend. Require native read and write privileges,
the SQL credential's rights for SELECT and the requested mutation, and
a current private grant. Only local, unfiltered credentials qualify.

Resolve and verify the physical target and all input relations before
scanning. The target must have an active mandatory tenant predicate.
Reject views, external sources, temporary and unlogged relations, triggers,
sequence defaults and foreign keys in either direction. Preserve normalized
SQL values, null handling and version predicates. Check the new owner
column. Commit the row mutations, signed owner requirements, predicates on
any managed join streams and the grant condition in one transaction.
Before releasing RETURNING results, validate the active policy generation
and current grant again. Native tables have no document dispatcher stream.
Other applications writing directly cannot participate in stream fencing.

Require `tenant_keys` for isolated writes. Bound scans on both storage
modes and reject foreign point keys independently of occupancy. Validate
each unique constraint and index in the pinned relational schema before
a write. It needs a direct, uncollated owner component. INCLUDE columns,
periods and expressions cannot supply that component. Prepare uniqueness
claims through the normal relational integrity coordinator. Reject any
expansion beyond the intended target. Add the private grant and source
stream predicates to the prepared transaction without granting the SQL
binder access to the control table.

Operators retaining global keys must explicitly select
`tenant_keys: false` and `allow_global_conflicts: true`. An occupied key
can be observable through a conflict in that mode. Migrate keys and
constraints before enabling strict isolation. A configuration with neither
choice fails startup.

### Document mutations and invalidations

The bounded document API accepts tenant-prefixed keys. It requires local
read and write authority, an enabled private grant, and write opt-in for
batches. Credential filters which cannot be enforced on both images prevent
writing. The owner evaluates existing and proposed documents with the signed
mutation proof. With `sql_writes` the SQL compiler admits a single VALUES
row with an explicit `_id` or an UPDATE or DELETE whose complete predicate
is equality on `_id`. Inspect the parsed statement before lowering. Reject
expressions, joined sources, RETURNING, conflicts and missing predicates on this point path.
INSERT requires an absent primary. UPDATE and DELETE first read the complete
visible image and fence the transaction with its version and digest. A missing
visible image affects zero rows. The same transaction handles HTTP batches,
point SQL mutations and their corresponding index and change records.

With `sql_set_writes` the native binder and executor can also plan
multi-row INSERT, INSERT SELECT, UPDATE FROM and DELETE USING, expressions,
predicates and RETURNING. The dispatcher supplies a restricted catalog
backend. A statement publishes once to one managed document table and
can change up to 4,096 rows. Each of up to eight additional document
inputs needs its own permissions, policy proof and tenant range. Bind source stream heads before
opening cursors and predicate the commit on those heads too. This detects
inserts and deletes in the scanned tenant range that per-key version checks
could miss. The transaction can conflict with an unrelated write in that
same tenant. Out-of-band operator writes do not participate in this protocol.

Prepare the proposed images with the target's pinned schema validator.
Reject sequences, advisory operations, triggers, incoming foreign keys
and conflict clauses. Supply the signed SQL operation and the SELECT
requirement to storage for every mutation. Validate the tenant column and
the prefix on every write. Check the grant and every bound policy again
before releasing RETURNING rows. Set mutations are one-shot HTTP operations.

A transaction includes the primary writes, a predicate on the credential
grant version and digest, and a compare-and-swap on a private stream head
for the table and tenant. An event holds up to 128 keys. A SQL statement
may advance the head by up to 32 events. It publishes the entire sequence
range, document mutations and posting updates atomically. A reader can
checkpoint between events. A replica applies them separately and must
catch up before handoff. The default ring retains 256 events. Keys start
with `c1/<table-id>/t/<tenant>/`.
The head serializes concurrent writers in that tenant and table. A collision
requires rereading state. An uncertain commit requires reconciliation.
Authorization changes can prevent delivery even after a successful commit.

A consumer reads the head, scans the visible documents, then polls from that
head. Reapply invalidations idempotently. Polling checks the current grant
and reauthorizes each referenced document. Deletes and newly unreadable
keys request a rescan without publishing the old ID or payload. A cursor
ahead of the head, a missing slot or overflow returns a conflict. Restart
from a fresh head and scan. Stream positions expose batch activity within
a tenant. Use this interface only where that is acceptable. A numeric cursor
is a position within the caller's current scope and cannot confer authority.

With `durable_changes` the first durable transaction pins the next sequence
as `durable_from`. Later entries use `log/<sequence>` under the same prefix.
Old ring positions are checked relative to the end of the ring period.
An older reader must never interpret the durable segment as a new ring.
Durable records consume storage until operator retirement of the stream.
They retain keys privately, including the deleted IDs needed for replay.
Delivery can hydrate current images under the
same proof as lookup. Historical images and invisible delete keys cannot
be recovered from this interface.

A background consumer owns one of 16 slots per tenant, table, principal and
grant incarnation. The worker calls back only on a validated page. The
server accepts a separate acknowledgment with the observed scope, starting
position and ending position. An atomic predicate on the cursor and grant
serializes acknowledgments. The scope identifies a checkpoint and grants
no access. A replacement grant starts a fresh consumer at the beginning
of the durable segment. Work is at least once. Use idempotent effects and
rebuild state on invalidations. A worker that acknowledges a page is trusted
to have processed it. This consumer runs in the application.

This feed covers writes and index backfill through this dispatcher.
SQL changes by operators, background maintenance, permission changes and general CDC require separate
refresh or invalidation. Never treat a cached result as durable permission.
The unrestricted changefeed service remains operator-only.

### Atomic point writes across tables

`COMMIT TENANT TRANSACTION` defaults to 128 point mutations and eight
managed document tables. The operator can configure
`tenant_isolation.transaction_limits` on each server. Valid settings
allow 1–4,096 statements and 1–64 tables. The statement budget counts every input
across the entire transaction. Each distinct logical target consumes one
table slot. The private control table is outside this count. Enforce the
statement budget before allocating plans and the table budget before
catalog lookup. Reuse compiler scratch space between statements and
retain the bound table name, key and serialized patch in the request.
The 2 MiB envelope, per-statement SQL limit, deadline and storage admission
checks still apply.

Enable `sql_transactions` on each table and in the private grant. Each
target needs durable changes, point SQL writes, a tenant-leading key,
read and write access and an active policy.
Replica targets, delegated callers and extra credential filters are
ineligible. Use the first statement's table as the anchor. Resolve every
target against the same catalog revision and reject duplicate physical
tables or repeated keys within a table.

Compile and bind each statement before applying mutations. INSERT requires
an absent key. UPDATE and DELETE require an exact, visible primary and
carry its observed version and content digest. An unavailable row aborts
the whole request. A transaction cannot read intermediate images. Each
target carries a signed SQL write proof with its specific mutation and
SELECT obligations. The coordinator publishes all data participants and
one private control participant together. The latter guards the grant,
stream heads and new receipt key and includes change events, optional
after-images, posting changes and the receipt. Each table keeps its own
stream. Larger participants use the existing 128-key event format,
with at most 32 positions per table. The coordinator guards one head
per table and advances it to the last position in the same commit.
A fragment is never submitted as a separate write transaction. Consumers
polling separate logs can observe a commit at different times.

The receipt key is `tr1/<SHA-256 of grant key>/<request ID>`. Its digest
covers the parsed request and ordered authorization scopes with explicit
lengths. Each scope includes the table identity, grant version and content,
credential, schema and policy cut. On retry, authorize the targets again.
A matching receipt confirms the decision, including after coordinator
loss. A changed request or grant cannot claim that decision. A racing
submitter may see a conflict before the receipt becomes visible. Reuse
the identical request to resolve an uncertain outcome. Keep receipts
for the full retry lifetime. Removing a receipt permits ID reuse.

### Snapshot exports and tenant replication logs

`export_rows` and `raw_changes` are independent capabilities on managed
tables and private grants. Each page goes through admission, quota,
physical table resolution, owner policy checks, grant capture and final
validation. The scope binds the grant version and digest, local account
incarnation, tenant, identity metadata, roles, effective filter, physical
table and serving policy generation. A cursor never supplies authority.
A gateway reader can resume through another ingress with the same identity
and grant. A local reader needs the original account incarnation. Creating
the same username on another ingress cannot transfer a cursor.

The snapshot path records the stream head, pages keys inside the tenant
range and reloads each visible primary under the current proof and filter.
It rejects a changed head before resuming and compares the head version and
digest again after each page. Only an empty page completes a scan. Define
the snapshot over managed writers and exclude out-of-band updates, TTL,
restores and DDL throughout the scan. Stage output privately and discard an
incomplete export on failure. A hot table may need a quiet interval.

An operator can separately enable a logical log of raw tenant mutations.
The first capture pins `raw_from` at the next durable sequence. Subsequent
managed commits write after-images and private delete keys under
`c1/<table-id>/t/<tenant>/raw/<sequence>` in the same transaction as the
head, postings and primaries. Each fragment records its transaction's first
and last position. Index-only maintenance advances an empty position.
Missing entries, changed publication cuts or disabling capture once active
fail closed. Earlier changes cannot be reconstructed. Budget for retained
payloads and keep the control table and backups private.

This log intentionally reveals historical values and tombstones. It requires
a local credential with native read and replica permission, an explicit
raw history grant, no credential filter and proof of whole-tenant SELECT
visibility. Recheck replication permission before releasing each page.
An ordinary change consumer cannot read raw payloads. On replication
bootstrap, finish the snapshot under that same unrestricted principal,
then apply complete commits after its head. Save progress atomically with
the output. On scope change or a missing fragment bootstrap afresh.
The log excludes other tenants, internal records, operator changes and
physical WAL. Physical replication remains a trusted cluster operation.

### Tenant backup and recovery

The Go SDK builds a versioned in-memory archive only from a whole-tenant
snapshot. It stores the tenant, owner column, source table, physical keys,
document images and logical cursor. The checksum covers the serialized
snapshot, including the cursor. Validate the archive and the owner on
every image before use. Store archives under independent access and
integrity controls. A checksum alone cannot authenticate an archive.

Incremental backup uses the first log response's head as a fixed upper
bound. Consume every fragment in order, requiring a consistent commit
range, policy generation, catalog epoch and schema within a transaction.
Return the new archive only after applying complete commits, including
tombstones. A gap or scope change requires a fresh snapshot.

The SDK can seal the in-memory snapshot with AES-256-GCM. A log segment
starts with an encrypted final position bound to that exact snapshot's
checksum. Every subsequent frame authenticates its position and the
randomized header. Replay checks sequence continuity, fragment boundaries,
tenant keys, owner fields and end of file. No partial result is returned.
Maintain an independent record of the latest accepted cursor to detect
replacement with an older, valid snapshot.

For larger snapshots use the separate encrypted page format. A random
authenticated header binds the source. Each page authenticates its ordinal
and header, including the mandatory empty terminal page. The reader first
verifies the entire file, checking scope, owner, head, key order and page
bounds, and computes the archive ID over the encrypted bytes. It rewinds
the same immutable file, verifies the header and authenticates each page
again before submission. Earlier committed pages must end on the saved
checkpoint. Memory use scales with page size.

The export RPC limits the number of rows. The Go SDK also limits the
encoded row data in each snapshot frame to 1 MiB. When a response
exceeds that size, the SDK validates all owners and physical keys before
splitting rows in key order across frames. It advances the source cursor
once per response. A single oversized row fails the export. Discard all
partial output on failure.

### Bounded-memory incremental recovery

The Go SDK can produce an encrypted increment from a verified page
snapshot. It binds the segment to a digest of the ordered key and document
pairs, source, tenant, owner column, format version, grant scope and head.
This digest has a separate domain from the in-memory format. Random
encryption headers and page boundaries are excluded from the logical
identity. A recovery worker can regenerate an intermediate file and
continue a previously recorded chain. The destination restore checkpoint
still requires the identical encrypted file when resuming partial uploads.

Offline replay authenticates the entire base and validates the complete
segment through its declared head. Every fragment must belong to the
expected commit range and pass the same key and owner checks as in-memory
replay. Log changes arrive in commit order. Stage the latest value or
tombstone per key and flush a sorted run after 4,096 keys or 4 MiB of
changes, checking the threshold after each complete frame. Two runs at
the same level merge into the next level, with the newer value winning
on ties. Keep tombstones through the final merge so a deleted base row
cannot reappear. Temporary files have independent random keys held only
in memory. Authenticate each record against its ordinal and retain the
expected record count in the reader.

Rewind the immutable base and merge the ordered changes with its verified
rows. Check the original encrypted archive ID again. Pack output pages
up to 128 rows and 1 MiB of encoded row data, then write the authenticated
empty terminal page. Incomplete files fail restore preflight. Working
memory depends on frame and page sizes, the pending changes and a fixed
number of run descriptors. Temporary disk usage depends on changed keys
and values. Keep the previous generation until the new one is durable.

`RESTORE TENANT DOCUMENTS` requires `restore_rows` on the managed target
and private grant, a local unfiltered writer, whole-tenant visibility and
a durable stream. The initial probe requires an empty tenant and no
stream head. The first successful page pins the archive ID, row count
and destination scope in `c1/<table-id>/t/<tenant>/restore`. Each page
checks the previous checkpoint, last sorted key, stream head, target
absence and current grant. At most 128 inserts fit in a single event.
Commit the rows, index changes, stream and checkpoint together. After a
lost response the SDK reads progress and continues from the first missing
key. A new grant, policy, archive or intervening write stops the operation.
A checkpoint probe reads the stream head before the restore record. If
a page commits between those two reads, the record can name a newer
head. A read-only probe checks the archive, scope, total and progress
bounds before reading the head once more. The second head must equal
the checkpoint sequence. A head already ahead of the record indicates
a conflict. Page writes always validate against their original head.

The Go SDK validates the same checkpoint bounds for in-memory and
streamed restores. Each acknowledged event accounts for one to 128 rows.
The reported last key must match the committed prefix of the archive.
A malformed response cannot advance the count returned to the caller.

If a restore page receives the tenant endpoint's unavailable response
(HTTP 503), the Go SDK makes one read-only checkpoint request. It can
continue the current pass only when the archive, scope, total, stream
head, row count and last key match the exact expected acknowledgement.
An unchanged checkpoint returns the original unavailable error. A denied
or conflicting checkpoint request stops the restore. The SDK never
resubmits an uncertain page in that call.

When `errors.Is(err, sdk.ErrTenantOperationUnavailable)` remains true,
use the same immutable file, source, destination and key to restart with
a bounded retry policy. The SDK verifies the input again and reads the
durable checkpoint before submitting more pages. Do not blindly repeat
the last SQL request. A denial or checkpoint conflict requires reconciliation.

Pages become visible individually. Keep the destination inaccessible
to consumers until verified. This protocol provides no atomic table
swap. Provision schema and access controls separately. Physical files,
cluster state and recovery of the private control table remain under
operator control.

### Restoring shared data and control state

Keep tenant admission closed during [operator recovery](../reference/auth.md#recovering-the-cluster-with-private-grants).
A backup can precede a withdrawal. A restored credential revision and
grant can agree with each other while both are stale. Even a fresh
ReadIndex can then return a superseded grant. Require a current,
independent permissions source before serving restored data. Reconcile
revocations and credential revisions and verify the destination's table
IDs and active policy publications. Fail closed for permissions whose
current state cannot be established.

A coordinated table or cluster backup accepts the default portable format
and explicit native format. The coordinator checks the policy generation
and epoch for every selected table before creating a repository marker. The
metadata transaction that grants the cohort lock rechecks those versions
and requires an active publication. Schema-only UNLOGGED images cannot
meet this requirement. The replicated backup fence accepts only the
existing isolated begin, release and cancel commands. A native seal
takes a read lease at the active policy epoch. Policy publication drains
that lease. The seal and v7 native manifest commit to the schema and
compiled policy program at the same cut as the primary store. Older
readers reject v7. The portable exporter checks the bundle at the same
sealed cut, writes it once after the private cohort proof and requires
AFB2 reader 9. A detached restore cannot consume that bundle. Neither
format transfers a policy acknowledgement to the new owner. Mixed
backups use the same admission checks as single-table backups.

The read-only source decoder verifies the installed bundle against
its source catalog and schema. Import pages, including pages for an empty
table, bind the requirement into replicated progress and completion
receipts. Every range of a table must agree. Publication durably sets the
new owner to `preparing` with a restore marker in the same transaction
as its published receipt. Readers that predate this marker reject the
catalog. The owner closes raw admission before releasing the hidden
restore barrier. A successful restore job means data is installed.
The protected tables still need policy publication.

An administrator recreates the definitions on the destination. The
comparison ignores table and policy IDs, policy revisions, publication
epochs and definition order. It covers the schema version and digest,
policy names, commands, roles, permissive flags, read and write programs,
document mappings and settings. The coordinator checks before proposing
ENABLE and metadata checks again when freezing the install snapshot.
Owners independently verify both the pending and serving installs. Only
a matching serving install clears the owner marker. Fresh owner receipts
and target policy pins are required before serving tenants.

On coordinated restore each nonempty document owner records the imported
version watermark in the validation receipt. Metadata takes the maximum
across the table's ranges, publishes it with the target ID and returns it
when resolving the private grants table. Both request admission and final
authorization require a strictly newer grant version. This protects
against stale records even when the issuer keeps the same revision.
A whole-directory rollback also rolls back metadata. For that procedure
the operator supplies a fresh positive `grant_epoch` from outside the
image. Every grant must match the configured epoch. Zero preserves the
existing deployment default. Use a fresh epoch for signed reissue in
either recovery mode and keep all other grant writers paused.

The [grant recovery tool](../reference/auth.md#reissuing-current-grants)
separates version collection from issuance. The destination supplies
identities and version preconditions. The issuer independently selects
the target and allowed identities, exports their complete current grants
and signs the intersection with the destination versions. Missing
versions for approved identities abort issuance. Proposal-only identities
stay denied. The issuer needs no recovery credentials or cluster access.

The destination checks the signed list, pinned key, target and expiry.
It conditionally writes up to 100 grants per transaction and verifies
the result. It stops if the local issuer files change during reissue.
An unchanged list can confirm newer identical records without rewriting
them. If approvals change, keep readers offline and start with another
fresh epoch to invalidate any already committed batches. The issuer must
deliver withdrawals and confirm currency before reopening. A CLI test
supplied 202 candidates, authorized 201, stopped the second transaction
and resumed without rewriting the first 100 grants.

The [live recovery issuer](../reference/auth.md#keeping-recovery-permissions-current)
stores one entry per encoded tenant and principal in a separate SQLite
database. The operator can replace all decisions, remove a principal or
withdraw an individual evidence ID. A read-only export supplies the
current identities for version collection without exporting grant
contents. Export and issuance check the operator's expected revision.
An indexed update and invalidation of the outstanding manifest commit
together under a revision check.
Issuance takes a consistent snapshot, requires versions for every
approved identity and persists the highest issued epoch with the
manifest digest. Retrying an identical list is safe. Editing the
decisions clears the digest while preserving that epoch.

The signed `antfly-grant-recovery-live-v1` envelope requires an online
check. For each check the destination generates 32 random bytes and
sends the 32-byte SHA-256 digest of the exact signed manifest followed
by that nonce. The issuer signs the request with ML-DSA-87 and ASCII
context `antfly-grant-current-v1` only while the digest is current and
unexpired. The signed manifest uses context `antfly-grant-recovery-v1`. The destination checks the pinned key and a five-second
deadline. It checks at startup, before each transaction and after final
readback, including a retry with no writes. The recovery host never
sends administrator credentials to the issuer.

A withdrawal can race a transaction. The next check stops recovery
and a fresh epoch fences partial results. Operators serialize opening
the target with permission changes and keep the independent issuer
current after reopening. This is a recovery protocol. Request admission
continues to use the replicated grant and its normal release checks.

The issuer CLI test populated 10,000 grants, withdrew one evidence
ID and removed another principal. It verified the signed list of
9,999 current grants. Separate tests withdrew a principal after the
first 100 writes in lists of 100 and 201 grants. Both stopped despite
unchanged files on the destination.

The local test matrix covers the portable and native formats with a
three-shard document table and a single-shard relational table in
separate runs. Each case used 140 tenants and a private grants table.
After shutting down the source, the test restored into a fresh cluster.
It checked denial before and after restarting all three data processes,
rejected an empty policy set, then published the matching program. All three ingresses still denied the archived
grants. After conditional reissue, two tenants each read only their own
row. The revoked tenant's original enabled record remained untouched
and access stayed denied.

The cold recovery test stopped all six processes before copying the
files. It restarted the source, withdrew a grant and verified denial on
all three ingresses. After stopping again, it moved the newer files aside
and restored the original generation with a rotated gateway secret.
An administrator verified that the restored grant was still enabled.
The old assertion and fresh assertions with archived grants failed on
every ingress. The version proposal included the withdrawn identity.
The independent decision list excluded it. Only the approved grant
reissued in the new epoch permitted a read.
The live variant removed the revoked identity from the independent
issuer after the backup. After restore it withdrew the remaining
permission on the issuer and verified that an unchanged signed file
could no longer be applied. The offline variant rejected replay after
the destination grant changed. Both use the original Raft identities
and paths. Coordinated recovery in either format and logical tenant
snapshots support a fresh cluster.

### Server-managed SQL, index and replica jobs

With `server_jobs` and `durable_changes` a local unfiltered writer can
queue SQL, index maintenance, a WebAssembly transform, replica sync,
continuous replication or cutover. Each operation uses the corresponding
tenant dispatcher and needs the same table capabilities and permissions
as a synchronous request.
The private `j1/` record binds a job ID to a table ID, tenant, credential,
user incarnation and exact grant version and digest. The record retains
the submitted input including SQL and parameters. Keep storage and backups
private. Operators own retention. A reused ID in this scope conflicts
even after cancellation or completion.

A SQL job must declare joined tables in `read_tables`. Submission checks
read permission, resolves each managed table and records its physical ID.
The worker can open a joined cursor only after matching both name and ID
and verifying the current permissions and publication. Recreating a table
or granting access to a previously undeclared input cannot expand a job.
Replica jobs also capture the configured source ID.

Submission atomically writes the job and a `jq/` marker holding its key, which
includes the tenant. Recovery reads only keys, independent of document
projection, and rotates priority within each page on successive sweeps.
Submission and status requests schedule attempts directly. On a
threaded server permitted to run background mutations, session maintenance
also scans the private markers in bounded pages using ReadIndex. It
wraps at the end and starts at the beginning on restart. A pass keeps only
owned identifiers, reads the pending record again, rebuilds delegated local
credentials, binds the current tenant, acquires admission and quota and
checks the original job scope. A retryable failure or unavailable local
credential can leave a job pending. Older records without a marker still
require a status request to resume.

The transaction compares the pending record version, publishes the
document and index changes, and writes progress or completion together.
Zero-row SQL jobs still check every observed stream head. A replica job
persists one bounded step and a cumulative count at a time. Continuous
replication waits for more changes until cutover or cancellation. Racing
workers can only publish once per observed version. Cancellation competes
for this same version and preserves any earlier steps. Terminal transitions
remove the marker in the same transaction. A policy or statement rejection
can mark the original attempt failed. Status never returns a stored result
set. Jobs under a replaced grant become inaccessible.

### Executable tenant jobs

The `wasm` task uses the existing pure Wasmtime runtime with a new core
module and store per attempt. Both the target profile and the current grant
must enable `wasm_jobs`. The scheduler accepts inline core bytecode only.
It has no artifact path, import definitions, WASI, network, database calls
or shared instance state. The guest receives up to 16 current documents
after per-key authorization. It returns one patch per input in the same
order. The server chooses the target and keys. It rejects reserved fields,
tenant-column changes, malformed results and guest traps. Recheck the grant,
policy and all input versions and digests when publishing the mutations,
postings, stream records and job completion.

The bytecode cap, fuel, guest memory limit, JSON limits and admission
quotas bound different resources. The Wasmtime compiler uses native
transient allocations. Guest memory limits do not bound process RSS.
Use trusted, maintained runtime libraries and leave this capability off
where the deployment requires a separate process for each tenant's code.

### Native worker transforms

With `native_jobs` enabled on the table and grant, an unfiltered local
writer can request up to 16 authorized inputs. `TRANSFORM TENANT DOCUMENTS`
returns the images and an observation derived from the grant and policy
scope, stream position and ordered primary versions and digests. On
submission reload the inputs and recompute the observation. A mismatch
rejects the work. Apply the same scalar patch validation as Wasm, then
commit under row, grant and stream predicates. The observation conveys
no permissions. External effects are outside this transaction.

A nonempty `transforms` list in the private grant restricts both phases
to those names. Bind the requested name into the observation. The worker
registry binds a trusted client, table and partition to an immutable copy
of the operator's function map. A name selects a callback. It provides no
attestation of the remote worker's execution. Continue to validate all
patches and restrict the worker credential.

The Go worker can invoke an operator-installed executable with bounded
output, a timeout and an empty environment. Only images cross stdin and
patches return on stdout. The worker must provide process isolation.
The server accepts no tenant-supplied executable or file path.

### Retrieval and indexes

See [tenant placement](tenant-placement.md) for the coverage contract,
work budgets, independent index preferences and optional primary range
transitions. Tenant keys do not require a consensus group per customer.
The published policy pins all physical owner descriptors. To introduce
new group boundaries, prepare the layout on an unserved destination
before publication. Moving replicas within a group preserves its identity.

#### Shared relational storage

SQL can use a shared relational index such as `(account, status, created_at)`
when `account` is the configured tenant column. On a protected relation
the adapter supplies the authenticated equality first. It keeps contradictory
caller predicates, the primary span and the signed owner proof. Each input
of a join goes through its own binding. A shared reference has no synthetic
tenant predicate. The additional condition never displaces a caller condition
at the wire limit.

For a complete tenant span the storage reader considers READY indexes whose
first key matches the binary tenant equality and whose next key narrows the
search. It probes costs in the pinned snapshot. It retains the intersection
of the requested primary span and shard ownership separately from the
secondary bounds. Every secondary hit must fall in that intersection and
pass the primary row policy before projection. An ordered primary request,
point lookup or continuation keeps its primary path. SQL still owns final
ordering across shards. No per-customer catalog entries are needed.

#### Document and knowledge retrieval

| Path | Visibility and freshness |
| --- | --- |
| Document query | Bounded ReadIndex scan of the selected prefix with an owner proof and credential filter. Score text and vectors and compute metrics from the admitted primary images. |
| Indexed document query | Look up private text and angular postings, deduplicate keys, read authorized primaries and compare the original stream head again before delivery. |
| Document graph search | Build the adjacency map and angular index in the request arena. Keys identify nodes. Missing targets cannot bridge components. Use exact mode for exhaustive ranking. |
| Uniform evidence | Use the protected audience projection. The caller cannot choose the audience. |
| Published contributions | Bind an ordinal bitmap to a specific immutable publication, credential, revision and expiry. Skip denied directories and intersect postings with that bitmap before fetching vectors. |
| Live contributions | Check current source and record permissions, deduplicate observations and validate the grant, records and catalog entries together with version and digest predicates in a distributed read-only prepare. |
| [Reader-specific resolution](source-knowledge.md#reader-specific-resolution) | Versions 6 and 7 build semantic candidates only after the last ACL intersection. Version 7 also binds a bounded scoring expression to the publication. Both named contributions must survive for a curation decision to apply. |
| External authority | Optional extension for versions 5 through 7 for unsynchronized upstream changes. Repeat upstream checks before the final local transaction so that local edits during that round trip participate in validation. No distributed transaction extends into an external service. |

The original document posting directory lives in the private control table under
`c1/<table-id>/t/<tenant>/i1/`. Each document has a reverse directory
and each normalized term or angular bucket has a posting list. Changes
to both directions commit with the primary write and stream head. A
concurrent writer invalidates that head. A backfill transaction reads
each authorized primary and pins its version and digest without rewriting
its data. Before routing indexed requests, backfill every preexisting key
and keep all writers on this path. An operator writing directly must
coordinate another backfill. Changing tokenization or the four eight-bit
angular projections requires rebuilding the directory.

Term candidates use the scoring tokenizer and ASCII case folding. Angular
buckets include vector dimensionality. Hybrid search unions the two sets.
The candidate list may include keys inaccessible within the tenant.
Only visible images can contribute to scores, counts, projections and
aggregates. Broad queries can exhaust the private candidate budget or
reveal timing differences. Use exhaustive search for exact vector results.
The published knowledge path continues to use its own visibility bitmap.
A bounded exact baseline is important for comparing candidate recall. A
general persistent HBC or full-text index needs a matching generation of
owner-visible postings at every shard, including after a split or rebuild.
A stale index may omit an eligible row even when final hydration is correct.
The typed document route can use an operator-selected native text filter
or cosine HBC index when the owner can prove coverage at that cut. Every
owner acknowledges the predicate. Keep general raw index routes closed.

#### Checkpointed tenant postings

With `adaptive_search`, the dispatcher writes the private `i2/` directory.
The first participating stream sequence identifies the generation. Its
schema version, coverage checkpoint and counters live in the same stream
head as the change sequence. A schema change starts a fresh generation on
the next write. Earlier records cannot supply current candidates. Readers
that understand the extended head refuse to downgrade it to the old layout.
Upgrade serving nodes before activating this option.

Only a writer with whole-tenant visibility and no credential filter can
advance coverage. A bounded, authorized key scan consumes a contiguous
prefix of primary keys with reverse records in this generation or changes
in this transaction. It stops at the first gap. Only an empty continuation
proves exhaustion, including across shard boundaries. Writes behind the
checkpoint maintain their own postings. A competing dispatcher commit
invalidates the head predicate. Control records, primary rows, grant and
stream head participate in the same transaction. Direct storage edits
outside the dispatcher invalidate these assumptions.

Small lists are inline. Larger lists split into 32 stable buckets by
document key. Splitting one list reads at most 128 inline keys plus the
pending edits. A subsequent edit reads and rewrites just its bucket and
directory. The directory commits to the count, serialized length and
SHA-256 digest of each nonempty bucket. Missing or inconsistent pages
fail the query. The reader compares the stream version, sequence and
digest again before delivery. A promotion is durable and lazy. Other lists
move as they receive changes, without a stop-the-world copy. Cold lists
can fold back into inline storage under a lower watermark. The physical
units are private records in the shared store. Primary range placement is
an independent opt-in for Raft and QuePaxa.
Removing the last entry deletes the page and any empty directory under
the same head predicate. Deleting a document also removes its reverse
record, including in a multi-table transaction.

The planner normally re-reads each candidate by key. For an unfiltered
whole-tenant reader, at least 64 candidates covering at least half of a
tenant with at most 512 documents can use one authorized range read.
The result is intersected with the candidate set. If a candidate is
missing, the reader retries with individual primary lookups. This avoids
treating a short range page as proof that a candidate was deleted.

The policy and grant checks apply equally to a scan and to indexed
hydration. Authorization never depends on heat estimates, index counters
or token matches. A bounded, node-local activity table evicts estimates on
collision and only affects promotion. Per-query diagnostics require current
whole-tenant visibility. Recall auditing runs the same scorer over an
exhaustive authorized scan and compares the top K IDs under the stream
fence. It is optional because this extra scan can exceed the normal limits.

### Tenant replication and write handoff

A configured replica is an ordinary document table whose `replica_source`
pins a different source table ID. Both use the same tenant column, managed
writes and durable logs. Reject cycles and cascading replicas. Require an
unfiltered local principal with read and write access to both tables and
a current tenant grant. By default that grant must include `replicate`.
When the target names a `replica_principal`, require an exact credential
match instead of the replication bit. The pin narrows the eligible caller
to that principal even if others have the bit. Both sides must have
the mandatory tenant boundary, an unconditional PUBLIC SELECT allowance
and no additional restrictive read predicate. Otherwise a missing image
could mean either deletion or restricted access.

1. Save the source head before the first page. Merge the two ordered
   tenant key ranges, copying current source images and removing stale
   target keys. Keep the target private until it has caught up. Each
   page commits its position, grant condition, target writes, postings
   and target stream advancement together.
2. Replay the durable suffix from that first head, including private
   deleted keys. Reread current images. A newer source write during
   replay has its own later entry. Public change delivery continues to
   omit deleted IDs. Missing or incompatible entries stop replay.
3. Bind progress to the credential principal, source ID, both schema
   versions and both serving policy generations and epochs. Check the
   target head on each step. A new worker can resume after a crash with
   the same authority. Rebuild into a fresh target on incompatible changes.
4. Only a cutover request at the observed head can publish the permanent
   handoff. Its final transaction compares that source head and the
   absent handoff with the last target changes. All dispatcher commits
   on the old table require absence of the handoff. Direct target writes
   require its presence and their exact target ID. A concurrent source
   commit either precedes the handoff and forces replay, or fails its
   condition. A repeat of a completed cutover reads the durable result.

This one-way protocol transfers one tenant's write access between physical tables.
It does not change names or route clients. Require uniform, upgraded
dispatchers, prevent administrative writes, schema changes and restores
during replication, and redirect application traffic after confirmation.
Source reads remain subject to the original policies.

For an opt-in reversible migration, configure a `partitioned` source and
enroll a single protected destination for the tenant before the first
transfer. The [online owner protocol](tenant-placement.md#online-owner-changes)
reuses the merge scan, suffix and grant checks. It adds an epoch, reader
validation, conditional writes against the observed owner version and a
deployment generation for the worker. Never reinterpret a legacy permanent
handoff as a reversible one. Keep both policies installed while either
table contains data.

### Migration and recovery

For an already isolated, correctly keyed table, publish policies through the
existing owner installation protocol. Start with a verified floor, exercise
two tenants with colliding local IDs, and test loss of a grant during a
request. Retain the last approved boundary during rollback. A missing owner
or a partially installed generation must deny access.

For an existing SQL table with a verified tenant column, use the
[online conversion](../reference/auth.md#converting-an-existing-sql-table-online).
Keep the table ID, constraints and maintained indexes. A page conditionally
deletes each old physical key and inserts the equivalent image under its
tenant prefix in the same transaction as the grant guard and checkpoint.
A separate validation pass activates prefix reads per tenant. The change
preserves logical keys and changes physical identifiers. Mixed scans remain
policy-filtered after interruption. The permanent table barrier requires
signed, scoped new identities even during cancellation and rolling
upgrades. Preflight reports logical primary key eligibility. Document
migrations require explicit mapping of old IDs, available only through
operator lookup and paginated export. A table- and generation-checked
acknowledgement starts a retention window before explicit, bounded
collection. See [worker recovery](tenant-placement-controller.md#durable-maintenance).

Rekeying needs an independent ownership map. Use the [offline backfill](../reference/auth.md#validating-and-rekeying-a-document-export)
for exports. For a fixed key space use the
[Go migration API](../reference/auth.md#copying-while-application-writes-continue).
Keep the target private until validation and policy activation.

The cooperative protocol stores a checkpoint at `m1/<source-table-id>` in
the private grants table. It binds a digest of the assignment, source and
target IDs, control table ID and tenant column to a sequence, a sorted
key position and a seal. Each step conditionally replaces this record in
the same transaction as its writes. This serializes a migration and bounds
its throughput. It avoids an asynchronous log and an unbounded replay lag.

- Initially the copied prefix is empty. A copy reads source images with
  ReadIndex and checks the versions, including absences, plus the absence
  of every corresponding destination key. Advance the prefix on commit.
- For a key outside the prefix, a participating writer changes the source.
  The next copy sees that change or conflicts. For a key inside the prefix
  it changes both copies in one transaction. This rule covers inserts,
  replacements and deletes. A copy and a writer using the same checkpoint
  cannot both advance it.
- After the last key, sealing the checkpoint rejects stale and future
  participating writes. A crash is recoverable by reopening the same plan
  and reading the checkpoint. Reconcile uncertain writes before retrying.

The manifest is the operator's completeness assertion. Verify it independently.
Prevent restores and DDL for the duration. If legacy applications continue
writing directly during copy, use `Reconcile` to refresh copied ranges.
For a private plain source, `FenceAndSeal` stages the sole PUBLIC SELECT
policy and enables RLS. With no permissive mutation policy the owners reject
direct writes. For a source already protected by active RLS, retain all
existing policies. Install a PUBLIC restrictive ALL policy with
`USING (true) WITH CHECK (false)` to block inserts and updates, then a
restrictive DELETE policy with `USING (false)`. Wait for each publication.
The first policy leaves reads unchanged and the second applies only to deletes.
After each DDL submission the SDK waits through `installing` and verifies
the expected successor state on the same table. Reconcile a lost reply by
inspecting that state. Return an unresolved catalog receipt or permission
failure to the caller. Never infer a missing image from a publication error.
A protected source can start with `Begin` followed by `FenceAndSeal`.
The fenced pass refuses to overwrite existing destination keys beyond the
copied prefix.

An operator-only inspection checks the physical table, all policy IDs
and generations, the schema, and the active owner publication. Reject
unrelated staged policies, disabled publications, profiled tables and grant
storage. A missing source can produce a tombstone only under a proven
unconditional PUBLIC SELECT with no restrictive read or credential filter.
Otherwise stop on every missing assignment and leave the checkpoint open.
Verify the fence before and after reading each page. The source stays out
of the write transaction because even predicate-only participation requires
write authorization. The destination versions, absences and checkpoint
remain guarded by the transaction. Once fully installed, the fence remains in place after
cutover or interruption. Exclude concurrent DDL, restores and background mutations
such as TTL expiry. Keep the target private.

For an externally fenced, fully readable source that accepts transaction
predicates, drain direct writers and run `ReconcileAndSeal`.
It rereads each assigned source and destination, guards versions and
absences, and repairs mismatched images and tombstones in bounded pages.
The last page seals the checkpoint. Restart an interrupted reconciliation
from the first page. The manual variant needs an external write fence for the
whole pass and cutover since the transaction protects one page at a time.
An administrator must switch traffic after checking the target. There is no automatic rename,
general CDC or reference rewrite.
The bounded change ring cannot supply that missing coordination. For a
known commit with recovery pending, the SDK verifies every affected image
and deletion between reads of the same checkpoint. A conflicting or
unconfirmed outcome requires reconciliation. Never replay a write just
because the response was lost.

### Encrypting live authorization checks

The optional encrypted ACL transport protects contribution identifiers,
record keys and permission decisions on the node-local connection. Pin
`external_acl.encrypted` on the node and use the encrypted handler on the
same host. The version 2 endpoint authenticates the transmitted bytes with
the existing request and response MACs. AES-256-GCM uses a separate key,
a fresh 12-byte nonce per message, a 16-byte tag and distinct request and
response associated data. Neither endpoint negotiates a downgrade. The
authority still needs a consistent policy revision across batches, and
the reader checks both local and upstream state before release. A local
process with access to the keys remains trusted.

## Qualification

The mounted SQL suite exercises cold activation, independent join filters,
lookup, scans, foreign cursors, document queries and writes, graph expansion,
point and set SQL mutations, buffered pgwire delivery, index maintenance and job
acknowledgments across grant and policy changes. The SDK probe also runs
migration reconciliation, publication reads and withdrawals. Run the [local six-process sweep](../reference/auth.md#replicated-tenant-capacity)
and the VOPR replays alongside these tests. The local capacity sweep measures
ordinary SQL reads on one host. It compares p99 for the same set of other
tenants with and without extra reads for one hot tenant. A longer run can
repeat paired rounds for a minimum duration. Measure write contention, graph cost and
replicated capacity independently before sizing a deployment.

### Tenant tools and agents

The [tenant tool endpoint](../reference/auth.md#tenant-mcp-tools) terminates
dispatch before the general MCP handler. Each JSON-RPC request authenticates
independently. The API acquires a local tenant slot before reading the grant
or parsing JSON. Authorized calls, including discovery, also reserve the
configured cluster quota. A nested document operation shares those leases
and their deadline. It checks the original grant at admission and includes
the grant predicate in a batch commit. It releases the cluster quota before
the final ownership, policy and grant checks. This keeps a revocation during
a slow quota write from delivering a buffered document. Discovery releases
its own reservation and checks the grant again. Discovery conveys no durable
authority. The server retains no agent state,
model context, prompts or resumable tool sessions.

The Worker adapter forwards the caller credential over a fixed service
binding to a data or standalone listener. Metadata-only listeners omit
the general protocol routes. The application fixes the table before exposing functions to a
model. Unrestricted SQL, cluster backups, physical WAL, general changefeeds,
native host programs, general MCP and memory agents remain operator-only.
The example uses the native Antfly service for authorization and storage.
The object-backed serverless engine remains outside this guarantee.

### Reproducing SQL write and resolver checks

Build the server and run these commands from the repository root. The
PostgreSQL cases use disposable ports and three local metadata processes
plus three data processes. The SDK probe runs inside the mounted SQL tests.

```sh
(cd go/pkg/sdk && GOEXPERIMENT=simd GOWORK=off go test -c -o ../../../zig/.zig-cache/tenant-sdk-test .)
(cd zig && ANTFLY_TENANT_SDK_PROBE="$PWD/.zig-cache/tenant-sdk-test" zig build antfly-api-sql-join-read-test db-index-race-vopr-test)
(cd zig && zig build antfly-api-sql-privileges-runtime-test production-cluster-authenticated-tenant-vopr-test)
(cd zig && ANTFLY_BIN="$PWD/zig-out/bin/antfly" uv run --project e2e/antfly pytest e2e/antfly/test_tenant_failover.py -k 'tenant_pgwire or tenant_gateway_sql_writes or tenant_native_sql_writes or tenant_tools')
```

The local Debug SDK run staged and granted a version 7 publication of
10,000 live mentions across 100 records in 47.95 seconds. An exact read
took 3.32 seconds. After removing one mention and changing the revision
on a different record, a read took 3.24 seconds and 9,899 mentions were
eligible. This case pairs edit-distance matching with `cosine prefix min`
at a threshold of 1000. The vectors are identical. The formula keeps
distinct elected names separate. A separate version 6
generation uses orthogonal vectors with fuzzy matching disabled. It verifies
that a visible redirect merges the names and that withdrawing the source
mention removes the alias and the relationship. The retrieval benchmark
on 10,000 documents recovered 98 of 100 exact results across ten queries.
It measures search recall, independently of entity matching.

The DB index race VOPR target also measures semantic matching on a
synthetic set of 5,000 distinct 32-dimensional sign vectors with two
different spellings per vector. At a cosine threshold of 1.0 the bounded
index joined 4,982 of 5,000 identical pairs (99.64%) with zero merges
between distinct vectors. The 18 missed pairs remained separate. Real
embeddings and label distributions need their own recall measurement.

### Replaying interrupted index operations

The managed readiness VOPR fixture finishes the in-flight step before
closing its database when a replay stops early. It uses a separate
event sink and a bounded scheduler loop so cleanup can release a writer
without adding transitions to the recorded history. A regression test
records and exactly replays prefixes of 2, 7 and 117 transitions.

Two of 160 earlier index race runs diverged on a one-nanosecond timer
transition. Optional compaction consults quiet periods after writes,
queries and derived replay. Host time can expire those periods between
two scheduler choices. The readiness fixture supplies the VOPR awake
clock for both creating and checking those deadlines, including after
reopen. Other owners keep the process monotonic clock. The fixture
retains one-write flushes and the usual compaction thresholds. The
18-test index suite passed 240 consecutive runs with this clock.

`resource-budget-test` advances a controlled clock across each deadline.
`lsm-vopr-test` exercises compaction and crash recovery on the real
backend. `derived-workflow-vopr-test` includes graph cleanup before
replicated merge from the server integration module. The vector
checkpoint regression fixes the available storage and ends its
foreground quiet period explicitly so consolidation reaches the
pending activation check before it retries publication. A separate
capacity test exercises refused reservations.

### Local measurements

The [tested revision](https://github.com/antflydb/antfly/commit/642c7c438e54b1b01b41d12579ccae47a9cab546)
ran on an Apple M4 Max with 36 GiB of RAM. Three metadata processes and
three data processes shared one host. Each scale used a fresh cluster,
one document per tenant with the same local key and vector, a separate
grant per tenant, and six clients. Every signed SQL query had to return
exactly the caller's one row. Each ingress also had to reject an ungranted
caller. The skewed pass visits every tenant in reverse order and adds
one extra read of the busiest tenant after each visit.

| Tenants | Traffic | Reads | Retries | Reads/s | p50 ms | p95 ms | p99 ms |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | Uniform | 10 | 0 | 71.3 | 59.5 | 73.2 | 73.2 |
| 10 | Skewed | 20 | 0 | 96.7 | 46.3 | 67.7 | 67.7 |
| 100 | Uniform | 100 | 0 | 116.2 | 46.1 | 58.7 | 67.8 |
| 100 | Skewed | 200 | 0 | 119.0 | 45.7 | 60.4 | 74.6 |
| 1,000 | Uniform | 1,000 | 0 | 122.2 | 45.7 | 61.5 | 86.9 |
| 1,000 | Skewed | 2,000 | 0 | 118.7 | 46.0 | 67.2 | 102.8 |
| 10,000 | Uniform | 10,000 | 0 | 114.9 | 47.4 | 71.1 | 102.6 |
| 10,000 | Skewed | 20,000 | 0 | 115.0 | 47.3 | 71.9 | 106.3 |

All checked responses matched their expected scope. The smaller runs
are functional checks with few samples. These are single runs, with
other tests active during some measurements. They do not establish
production capacity, per-tenant latency guarantees or performance under
a saturated writer. No physical host or zone failed during these runs.

A [follow-up](https://github.com/antflydb/antfly/commit/074512f7f88a27e31326e30be49f6a234d26be47)
added per-endpoint measurements. During development the same 10,000-tenant
SQL workload returned 30,000 correct results with zero retries. The uniform
pass averaged 112.9 reads/s with endpoint p99 latencies of 109.8, 113.9
and 117.1 ms. The skewed pass averaged 111.3 reads/s with endpoint p99
latencies of 111.3, 121.6 and 121.3 ms. Concurrent builds ran on the
same host. The sweep measures signed HTTP SELECTs. Separate functional
cases cover writes, indexed queries, change delivery and pgwire.

A separate mounted SDK probe used 10,000 contributions in one collection.
Ten approximate searches recovered 98 of the 100 exact top results while
scoring 49,526 candidates across 99,980 eligible inputs. Withdrawing 257
contributions took 3.20 seconds. The live source case checked 10,000
mentions across 100 primary records. Exact retrieval took 2.31 seconds.
A second search after an ACL withdrawal and a record revision took 2.38
seconds. These measurements cover the published collection path. The
bounded primary document query has a different size limit and cost.

At [b5b1f1b4ed](https://github.com/antflydb/antfly/commit/b5b1f1b4ed2f8da57b35e070c48e919978c57990)
the local cluster ran three metadata and three data processes with six
clients and 10,000 tenants. Every response matched the expected tenant.
Mounted integration tests shared the host during the sweep.

| Workload | Reads | Retries | Reads/s | Overall p99 | Endpoint p99 in ms |
| --- | ---: | ---: | ---: | ---: | --- |
| Uniform | 10,000 | 0 | 109.0 | 111.0 ms | 113.1, 116.1, 102.3 |
| Skewed | 20,000 | 0 | 114.5 | 106.1 ms | 108.3, 107.0, 101.8 |

These rates describe SELECT workloads. The separate correctness test ran
a job with one tenant slot, changed the source during a one-key page copy,
executed a joined UPDATE, replayed a delete and repeated cutover. It checked
both tables after the handoff and replaced the credential grant without
changing its application revision. The mounted SDK test also sealed a
legacy source, resumed the sealed plan and confirmed that a direct write
was denied. VOPR replayed all 24 modeled orderings of the two worker
attempts, cancellation and cutover followed by recovery.

At [372a79bf57](https://github.com/antflydb/antfly/commit/372a79bf574187fc109de6fd3d1307e9f9c808fc)
the same six-process configuration ran with six clients on one host.
Setting `ANTFLY_TENANT_CLUSTER_DURATION_SECONDS=240` produced one complete
pair of passes over 10,000 tenants in 269.5 seconds of measured time.
The mounted suite and a separate local cluster test shared the host for
part of the run. All 30,000 responses contained the expected tenant row.

| Workload | Reads | Retries | Reads/s | Overall p99 | p99 excluding `t0` |
| --- | ---: | ---: | ---: | ---: | ---: |
| Uniform | 10,000 | 0 | 110.0 | 123.2 ms | 123.2 ms |
| Skewed | 20,000 | 0 | 112.0 | 121.1 ms | 123.0 ms |

The skewed pass interleaved an extra `t0` request with each ordinary read.
The ratio of skewed to uniform p99 for the other 9,999 tenants was 0.998.
This single pair of passes provides a local comparison. It cannot predict
production throughput, behavior under saturation or host failure.

The write tests verified a 129-row insert across two change records,
redacted delete keys, authorized and undeclared join inputs, index refresh
and replica progress without status calls. One case restarted the submitting
metadata process, observed a later delete reach the replica, canceled the
continuous job and transferred writes. A second credential with an explicit
replication grant could read but could not advance the pinned replica.
VOPR replayed 120 orderings of the competing operations and recovery.

All five mounted cases passed. The SDK probe migrated a visible record
under existing RLS, refused to seal a filtered absence, rejected an
occupied destination and kept an existing migration checkpoint intact.
The knowledge tests withdrew 257 of 10,000 contributions in 2.93 seconds.
The live case searched 10,000 contributions from 100 primary records in
3.89 seconds before and after an ACL and revision change. The external
authority case exercised two batches, concurrent withdrawal, inconsistent
upstream revisions and service outage.

### Snapshot recovery and 25,000-tenant sweep

The [tenant delivery change](https://github.com/antflydb/antfly/commit/f12f570bb6d60af65621c546ff73a0cea11f6477)
uses separate authority for snapshot pages, historical log entries and
WebAssembly jobs. The local cluster tests exercised these boundaries.

- A gateway reader resumed on another API server while the original
  process was offline. A local user's cursor failed under that gateway
  identity. After the original API restarted, the local reader resumed
  its snapshot and the Go client recovered two commits from the Python
  client's checkpoint. Each commit used two fragments for 129 rows.
  Ordinary subscribers saw invalidations without deleted keys.
- The native SQL case used existing document and relational keys. It
  updated both visible rows, denied ownership changes and returned zero
  affected rows for another tenant's key.
- A Wasmtime transform updated an authorized document. A key from
  another tenant, an owner change, a host import, fuel exhaustion and an
  invalid guest result all left the row unchanged.
- The grant withdrawal case stopped both the elected metadata leader and
  the data leader serving the private grants shard. The surviving quorum
  served reads and committed the withdrawal. The revoked reader stayed
  denied after both processes rejoined.

All 11 local cases passed with Wasmtime, pgwire, the Go probe and the
capacity fixture set to 100 tenants. All five mounted SQL cases passed
with the loopback permission service. The SDK withdrew 257 of 10,000
contributions in 3.14 seconds. The live source test searched 10,000
contributions from 100 primary records in 4.27 seconds before a change
to ACLs and record revisions and 4.04 seconds afterward.

During development the same one-host configuration ran six clients across
three metadata and three data processes on an Apple M4 Max with 36 GiB.
The sweep used `ANTFLY_TENANT_CLUSTER_SCALE=25000`. Concurrent builds and
other tests shared the host. All 75,000 SQL responses matched the requested
tenant. The two measured passes took 674.6 seconds in total.

| Workload | Reads | Retries | Reads/s | p99 | p99 excluding `t0` |
| --- | ---: | ---: | ---: | ---: | ---: |
| Uniform | 25,000 | 0 | 111.2 | 108.7 ms | 108.7 ms |
| Skewed | 50,000 | 0 | 111.2 | 116.2 ms | 116.6 ms |

The skewed pass added one request for `t0` per ordinary request. The p99
for the other 24,999 tenants increased by 7.3% in this pair of passes.
The driver accepts up to 100,000 tenants. This run measured 25,000 with
one row per tenant. This read benchmark covers ordinary operation.
The separate loopback tests exercise Raft partitions. Physical host loss
and sustained production capacity need deployment-specific tests.

### Sustained local baseline and outage checks

At [`d870489404`](https://github.com/antflydb/antfly/commit/d870489404a77a6f740cee1f7e801a2d18234a5a),
six clients queried 10,000 tenants across three metadata and three data
processes on one Apple M4 Max with 36 GiB. Builds and tests shared the
machine. A minimum duration of 900 seconds completed four paired rounds
in 1,075.1 seconds of measured passes. All 120,000 results matched the
requested tenant with zero retries. Each pair contains 10,000 uniform and
20,000 skewed reads. The p99 columns exclude `t0` in both passes.

| Round | Uniform reads/s | Skewed reads/s | Uniform p99 | Skewed p99 | Ratio |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 115.6 | 112.0 | 104.0 ms | 128.8 ms | 1.24 |
| 2 | 111.4 | 113.5 | 112.3 ms | 113.5 ms | 1.01 |
| 3 | 107.3 | 110.0 | 129.9 ms | 119.0 ms | 0.92 |
| 4 | 111.8 | 111.2 | 112.8 ms | 113.0 ms | 1.00 |

The [outage observer](../reference/auth.md#replicated-tenant-capacity)
checks a healthy baseline, loss of one ingress, continued positive and
negative authorization decisions at each peer, and recovery. The loopback
fixture stops the metadata leader and document leader together.
A stopped store can appear healthy until its lease expires. When two
stores report local leadership of the same group, both single and batched
routing prefer the higher Raft term before considering document counts,
disk size or timestamps. Every read still requires owner admission. Losing
a peer during an HTTP tenant SELECT can return a retryable 503 while
Antfly still holds the full response for validation. Mutation outcomes
retain their original classification. The observer treats availability
errors as gaps, never as successful checks or proof of a physical outage.
The deployment operator controls the fault and verifies placement.

### Leader routing and resumable recovery

At [`ba532fb251`](https://github.com/antflydb/antfly/commit/ba532fb2519762c53e557a8f5a85b5c920d52fff),
four fresh loopback clusters each lost the metadata leader and document
leader together after all three ingress endpoints had passed both probes.
The largest observed interval between successful read and denial pairs
on a surviving endpoint was 6.19 seconds. All three endpoints passed both
probes again within 1.40 seconds of the restart signal on each run.
The fixture used a 45-second maximum peer gap and a 100-second overall
timeout. These observations include polling and scheduling delays.

The restore replay uses the production checkpoint validator across 120
orderings of a page submission, duplicate submission, replaced grant,
intervening write and conflicting archive. The live Go probe exports 130
documents, applies a worker transform, updates 129 documents in a split
commit, deletes one document and inserts another. It discards the local
offset after the first restore page. A different archive is rejected.
Resumption inserts the remaining 129 rows, verifies duplicate delivery
and compares every restored document against the incremental archive.

All 14 local end-to-end cases passed with Wasmtime, pgwire and the Go
SDK enabled. The capacity fixture in that suite used 100 tenants. The
five mounted SQL cases passed, including the filtered-source migration
denial and live upstream revocation during delivery. With 10,000
contributions the SDK withdrew 257 in 2.92 seconds. Exact search over
10,000 contributions from 100 live records took 4.24 seconds before
the ACL and record revision changes and 3.71 seconds after them.

### Multi-row capacity and failure recovery

The multi-row driver ran against the
[preceding binary](https://github.com/antflydb/antfly/commit/bef36b8fb6a95e95bf1d09bf63bbb6641450195a)
on the same single-host setup while other builds and tests were active.
Six clients used 10,000 tenants with eight documents each. Every read
requested nine rows and checked the exact ordered eight. Four paired
rounds completed 120,000 reads in 1,109.4 seconds of measured passes.
All 960,000 rows matched with zero retries. The p99 columns exclude
the repeated hot tenant.

| Round | Uniform reads/s | Skewed reads/s | Uniform p99 | Skewed p99 | Ratio |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 114.0 | 108.9 | 105.2 ms | 122.2 ms | 1.16 |
| 2 | 110.0 | 110.6 | 118.2 ms | 116.0 ms | 0.98 |
| 3 | 105.0 | 105.8 | 139.2 ms | 125.9 ms | 0.90 |
| 4 | 108.3 | 105.5 | 114.8 ms | 125.5 ms | 1.09 |

The [replicated capacity runner](../reference/auth.md#replicated-tenant-capacity)
can keep multiple clients active during a sequence of observed outages.
It counts completed positive and negative pairs strictly between samples
of transport loss. It checks the declared quorum after removing each host,
measures surviving throughput and matches optional external event IDs by
host and time overlap. Deployment operators supply the inventory, source
events and service objectives. Local process restarts alone cannot
establish independent host loss or production throughput.

The coverage test stopped one metadata process and one data process
together, rotating through all three pairs with a restart between faults.
Every surviving ingress checked all 24 tenants and paired each successful
read with an ungranted denial. The longest gap between successful checks
was 39.95 seconds. This fit the local fixture's 45-second budget and
would exceed the deployment driver's 30-second default. An operator
should select a budget from the application's service objectives.

A repeat with six clients and four documents per tenant checked all 24
tenants on each surviving ingress again. The three outages accounted
for 356 allowed reads paired with 356 denials and 1,424 verified rows.
The longest gap in this run was 4.49 seconds. The difference between
runs is a reason to retain the slower sample when evaluating a budget.

A larger local run stopped the elected grant store with 1,000 tenants,
four documents per tenant and six clients. All three SQL ingresses
independently served all 1,000 tenants during 68.18 seconds of observed
loss. Each completed 1,332 successful reads paired with ungranted denials.
The driver checked 15,984 returned rows. The longest gap between checks
was 4.83 seconds. This tests process failure on one host.

In an earlier data-only outage the local fixture stopped the elected
grant store and kept all three SQL processes running. Six clients used
24 tenants with four rows each. During 5.02 seconds of observed loss
each ingress completed 46 pairs of authorized reads and denied requests.
The runner counted 552 authorized rows. It credits only rounds bracketed
by separate loss samples. A responding listener resets the interval.

The optional [signed deployment check](../reference/auth.md#checking-signed-deployment-records)
uses a pinned operator key. A fresh challenge binds independent host
events to the deployment, inventory bytes and run. It requires a
surviving quorum for each proposed fault, coverage of every declared
host including data-only stores, complete recovery between observations,
and explicit load and outage objectives. The driver tracks distinct
authorized tenants per surviving ingress between confirmed loss samples.
Each ingress rotates independently through the population. A responding
listener resets coverage along with the interruption window.

For [offline verification](../reference/auth.md#verifying-a-completed-deployment-run),
the controller binds an immutable revision into both signed records.
A separate measurement key signs the report. The verifier checks the
three signatures against two pinned keys, verifies the inventory for
the measured interval and applies an independent release policy.
It reconstructs the outage plan and expected reads per ingress, checks
row counts, survivor gaps and tenant coverage, and recomputes throughput
and the p99 ratio for other tenants. The reviewer specifies the expected
deployment, revision, workload, maximum age and service objectives.
Local tests use synthetic signed records for five hosts. The controller
remains responsible for actual placement and fault telemetry, and the
measurement host for the accuracy of its samples.

A release reviewer can pin the exact expected `inventory` in the policy.
If the inventory declares `zones`, the driver and verifier check each
voting group against losing its most populated zone. This evaluates
placement. The measurements still describe one host outage at a time.
Loopback evidence is ineligible for a pinned deployment inventory.

The controller helper signs a validated inventory, then checks a
trusted lifecycle export against the challenge captured before the
faults. It requires exactly one nonoverlapping event per declared
host. It rejects future events. The driver independently matches
the signed times to the loss and recovery it observed.

The [local qualification test](../reference/auth.md#reproducing-signed-process-failures-locally)
uses separate signed record types for inventory, events and report.
The verifier requires an explicit local mode and exact loopback
endpoints. The controller records process exit and restart from the
fixture. The test checks that the deployment verifier rejects the run.

With 1,000 tenants, four documents per tenant and six clients, both
surviving ingresses served every tenant during each of the three
interruptions. The run checked 7,992 allowed reads, 31,968 rows and
7,992 ungranted denials inside the observed windows.

| Stopped process pair | Observed loss (s) | Verified pairs/s | Longest survivor gap (s) |
| --- | ---: | ---: | ---: |
| 0 | 57.79 | 46.10 | 4.84 |
| 1 | 74.69 | 35.67 | 19.81 |
| 2 | 55.14 | 48.31 | 1.16 |

After recovery the uniform and skewed passes checked another 12,000
rows at 117.50 and 117.82 reads/s respectively, with zero retries.
The slowest endpoint p99 was 87.18 ms under uniform load and 112.40 ms
under skew. The offline verifier accepted the saved records in local
mode. These are single-machine observations.

With a minimum of 60 measured seconds, six local clients completed
three uniform and skewed rounds across 1,000 tenants with eight documents
each. All 9,000 reads and 72,000 rows matched, with zero retries.
The six passes took 78.24 seconds of load time, excluding setup and
the separate denial checks between passes.

At [`3217929e8d`](https://github.com/antflydb/antfly/commit/3217929e8df00b2cc03aea3e5515007160d6f9c4)
the local rolling test started on the preceding binary, replaced the three
data processes and then the three metadata processes, and checked every
ingress after each restart. A cursor taken before the upgrade resumed on
the next change after the upgrade. Both binaries used only profile fields
they understood. This covers one development upgrade path.

The same candidate completed another pair of passes against 10,000 tenants
and eight rows per tenant. The uniform pass ran at 113.9 reads/s and the
skewed pass at 115.1 reads/s. Other tenants' p99 was 108.3 ms and 106.1 ms,
respectively. All 240,000 rows matched and no read needed a retry.
This shorter run confirms the candidate on the same workload. The
longer baseline above gives the variation across repeated rounds.

The transaction test forced the second table's prepare to fail after a
valid first update. Both tables and both stream heads stayed unchanged.
After a successful transfer, the test killed the grants-table leader,
retried on its successor and confirmed one receipt and one log entry per
table. It restarted the old leader, replaced the grant and confirmed the
old request could no longer claim the receipt. VOPR replayed 120 orderings
of two matching submissions, a conflicting payload, a grant replacement
and a competing write, each followed by recovery.

The local load test rotated through all three metadata and data process
pairs on fresh storage with 24 tenants and four documents each. Six
clients verified 178 complete read and denial pairs on surviving ingresses
during the three observed outages. The largest gap between successful
checks at a surviving ingress was 5.89 seconds. All ingresses passed both
checks within 1.16 seconds of each restart signal. A separate run stopped
the elected metadata and document leaders together, with a maximum peer
gap of 4.38 seconds. These measurements include polling and scheduling.

The encrypted live ACL probe exercised two request batches, an upstream
withdrawal, changed decisions during release, a local withdrawal during
the last reply, inconsistent revisions and upstream unavailability. All
five mounted SQL tests passed. With 10,000 contributions, the SDK withdrew
257 in 3.18 seconds. Exact search over 100 live records carrying 10,000
contributions took 6.41 seconds before the ACL and revision updates and
7.22 seconds afterward. Other tests ran concurrently.

The Go recovery probe compared offline encrypted log replay to the live
incremental backup byte for byte. Both covered a multi-fragment update
and a tombstone. The streaming fixture rejected a truncated file, lost
its reader after the first three inserts, then resumed and verified all
nine rows. Running restore again kept the same row count.

### Transaction admission and recovery measurements

The local transaction fixture admitted 4,096 inserts across nine managed
tables. It rejected a tenth target and a 4,097th statement. A key from a
different tenant at the last position left all nine stream heads at zero.
The valid request committed once and returned the recorded decision on retry.
The first table produced 31 fragments of 128 keys and one of 120. Each
of the other eight tables produced one entry. The default profile still
rejected a request for 129 distinct keys.

The [maximum configuration run](../reference/auth.md#reproducing-the-isolation-checks)
used three metadata and three data processes on one machine. It rejected
the 65th table and the 4,097th statement. A foreign final key left all
64 stream heads at zero. The valid 4,096 inserts committed once. Retrying
returned the recorded decision. The first table's 4,033 keys appeared
exactly once in 31 full fragments and a final fragment of 65. Each of
the other 63 tables returned one row and had one change entry. The
private grant table occupied a separate group outside the 64 targets.

A Go test merged 10,000 base rows with out-of-order keys, repeated changes
and tombstones across multiple encrypted runs. It verified 15,001 output
rows and applied another increment to a regenerated intermediate file.
Separate checks covered an empty base, a damaged run, a replaced base,
foreign data, a truncated segment and loss of the reader on pass two.

On the same Apple M4 Max, a single file-backed benchmark replayed a
133.5 MiB snapshot of 131,072 rows plus one insert and one deletion.
With `GOMEMLIMIT=32MiB`, peak process RSS including setup was 29.9 MiB.
Replay took 2.93 seconds with output sent to `io.Discard`. This exercises
base-size scaling. A large increment also needs scratch I/O and room for
its change frames. To repeat the measurement, run the following from
`go/pkg/sdk` and measure the test process separately from the compiler.

```sh
GOWORK=off GOEXPERIMENT=simd go test -c -o ../../../zig/.zig-cache/tenant-sdk-test .
GOMEMLIMIT=32MiB /usr/bin/time -l ../../../zig/.zig-cache/tenant-sdk-test \
  -test.run='^$' -test.bench='^BenchmarkApplyTenantSnapshotSegment$' -test.benchtime=1x
```

The six-client workload on the server with
[configurable admission](https://github.com/antflydb/antfly/commit/7741b27c0be5354d808640bcfdee9c14424c6d11)
covered 10,000 tenants with eight documents each on one host. Uniform
traffic completed 10,000 reads at 113.4 reads/s. Skewed traffic completed
20,000 reads at 114.6 reads/s. The p99 excluding the hot tenant was
109.2 ms and 104.4 ms respectively. All 240,000 returned rows matched,
with zero retries. An earlier attempt running fault injection concurrently
on the same host stopped on HTTP 500 during local socket exhaustion.
The reported pair ran separately from fault injection.

A separate recovery test encrypted nine base documents and a two-fragment
increment from a 129-statement SDK transaction. The source cluster shut
down before the restore worker started. A fresh cluster used its own
policies and a new destination credential with no source table or log
access. A truncated file failed before the first insert. After a simulated
reader failure at 128 committed rows, the worker resumed, repeated the
restore and verified all 138 labels and the exact count.

### Local Raft partitions

Two loopback fixtures used three metadata voters and three data voters
with separate storage roots. Test-only TCP proxies interrupted Raft
traffic. API listeners remained reachable and no process was stopped
during a partition. The metadata fixture isolated the elected leader
in both directions, waited for the majority to elect a successor, then
withdrew one tenant's grant. No ingress returned rows to that tenant.
The successor continued serving a second tenant. The data fixture
blocked incoming Raft messages at all three stores and required an
explicit unavailability or SQL deadline response without rows for the
permitted tenant. After each partition healed, all three ingresses had
to serve the permitted tenant and return HTTP 403 for the revoked one.

These cases exercise lost Raft connectivity on one machine. They do
not establish independent host failure, zone isolation or capacity for
a particular deployment.

## Design references

- [PostgreSQL row security](https://www.postgresql.org/docs/current/ddl-rowsecurity.html)
  describes per-relation filtering, write checks and races involving other
  policy tables.
- [OpenSearch document-level security](https://docs.opensearch.org/latest/security/access-control/document-level-security/)
  illustrates principal-specific query restrictions and their write limits.
- [Spanner multi-tenancy](https://docs.cloud.google.com/spanner/docs/implement-multi-tenancy)
  describes tenant-leading primary keys, shared placement and their isolation
  tradeoffs.
- [SpiceDB list authorization](https://authzed.com/docs/spicedb/modeling/protecting-a-list-endpoint)
  discusses bulk permission checks at a consistent revision.
