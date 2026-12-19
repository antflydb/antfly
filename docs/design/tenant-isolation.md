# Native tenant isolation

Status is experimental. This document tracks [#2189](https://github.com/antflydb/antfly/issues/2189)
and [PR #2191](https://github.com/antflydb/antfly/pull/2191). See the
[operator reference](../reference/auth.md#tenant-policies) for configuration
and [source knowledge](source-knowledge.md#contribution-access-on-shared-entities)
for the requirements on shared evidence.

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

### Document mutations and invalidations

The bounded document API accepts tenant-prefixed keys. It requires local
read and write authority, an enabled private grant, and write opt-in for
batches. Credential filters which cannot be enforced on both images prevent
writing. The owner evaluates existing and proposed documents with the signed
mutation proof. There is no implicit SQL mutation, artifact generation, seed
planning, client-supplied owner token or replay identity in this path.

A transaction includes the primary writes, a predicate on the credential
grant version and digest, and a compare-and-swap on a private stream head
for the table and tenant. Each successful batch increments the head and
writes one of 256 ring slots. Keys start with `c1/<table-id>/t/<tenant>/`.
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

This feed covers batches through this dispatcher. SQL changes by operators,
background maintenance, permission changes and general CDC require separate
refresh or invalidation. Never treat a cached result as durable permission.
The unrestricted changefeed service remains operator-only.

### Retrieval and indexes

| Path | Visibility and freshness |
| --- | --- |
| Document query | Bounded ReadIndex scan of the selected prefix with an owner proof and credential filter. Score text and vectors and compute metrics from the admitted primary images. |
| Document graph search | Build the adjacency map and angular index in the request arena. Keys identify nodes. Missing targets cannot bridge components. Use exact mode for exhaustive ranking. |
| Uniform evidence | Use the protected audience projection. The caller cannot choose the audience. |
| Published contributions | Bind an ordinal bitmap to a specific immutable publication, credential, revision and expiry. Skip denied directories and intersect postings with that bitmap before fetching vectors. |
| Live contributions | Check current source and record permissions, deduplicate observations and validate the grant, records and catalog entries together with version and digest predicates in a distributed read-only prepare. |
| External authority | Optional version 5 extension for unsynchronized upstream changes. Repeat upstream checks before the final local transaction so that local edits during that round trip participate in validation. No distributed transaction extends into an external service. |

The primary document path requires no publication workflow. It trades scan
cost for freshness. The published path amortizes indexing across readers.
A bounded exact baseline is important for comparing candidate recall. A
general persistent HBC or full-text index needs a matching generation of
owner-visible postings at every shard, including after a split or rebuild.
A stale index may omit an eligible row even when final hydration is correct.
Keep general index routes closed until they can prove coverage at that cut.

### Migration and recovery

For an already isolated, correctly keyed table, publish policies through the
existing owner installation protocol. Start with a verified floor, exercise
two tenants with colliding local IDs, and test loss of a grant during a
request. Retain the last approved boundary during rollback. A missing owner
or a partially installed generation must deny access.

Rekeying needs an independent ownership map. Use the [offline backfill](../reference/auth.md#validating-and-rekeying-a-document-export)
for arbitrary writers. For a fixed key space and a trusted application that
can route **all** writes through one protocol, use the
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
Prevent direct writes, restores and DDL for the duration. An administrator
must switch traffic after checking the target. There is no automatic rename,
general CDC, reference rewrite or enforcement on an out-of-band writer.
The bounded change ring cannot supply that missing coordination. For a
known commit with recovery pending, the SDK verifies every affected image
and deletion between reads of the same checkpoint. A conflicting or
unconfirmed outcome requires reconciliation. Never replay a write just
because the response was lost.

## Qualification

The mounted SQL suite exercises cold activation, independent join filters,
lookup, scans, foreign cursors, document queries and writes, graph expansion,
grant withdrawal and invalidation delivery. The SDK probe also runs real
publication reads and withdrawals. Run the [local six-process sweep](../reference/auth.md#replicated-tenant-capacity)
and the VOPR replays alongside these tests. The 10,000-tenant sweep measures
ordinary SQL reads on one host. Measure write contention, graph cost and
replicated capacity independently before sizing a deployment.

Prepared handles, tenant SQL writes, general durable changefeeds, exports,
background jobs, pgwire, agents and MCP still require scope propagation,
current grant checks on every resumption and owner-level qualification.
Keep administrative operations on private credentials and listeners.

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

A separate mounted SDK probe used 10,000 contributions in one collection.
Ten approximate searches recovered 98 of the 100 exact top results while
scoring 49,526 candidates across 99,980 eligible inputs. Withdrawing 257
contributions took 3.20 seconds. The live source case checked 10,000
mentions across 100 primary records. Exact retrieval took 2.31 seconds.
A second search after an ACL withdrawal and a record revision took 2.38
seconds. These measurements cover the published collection path. The
bounded primary document query has a different size limit and cost.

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
