# Operation dependencies and rebuilds

[Issue 2347](https://github.com/antflydb/antfly/issues/2347) asks whether two
deployments can share an operation without sharing their publication authority.
The paths below are relative to `zig/pkg`. A forwarding bridge and its export
count as one caller.

## Backup and restore

| Entry and operation | Decisions and durable state | Lifetime and failure handling |
|---|---|---|
| HTTP cluster backup in `antfly/src/api/http_server.zig`, `executePublicClusterBackup` | The API checks authority and cancellation, selects participants and records the immutable attempt marker before acquiring the mutation lease. The catalog and shard owners supply the consistency cut and snapshots. | The leadership term and writer lease fence publication. On a lost reply the marker lets durable maintenance reconcile the attempt. A request timeout cannot authorize deletion. |
| HTTP table or cluster restore and resumed work in the same file | `api/restore_staging_driver.zig` builds the plan. The restore job store records the worker attempt and cursor. `metadata/restore_staging.zig` owns plan and job state. The API drives bounded slices against owner receipts. | Reject fenced workers, resume a verified prefix on yield and obey the phase restrictions on cancellation. Storage owns private generations. Catalog activation and publication need the deployment's authority, including after a lost reply. |
| Standalone using HTTP | The same staging worker can run a local reconciliation round. Local admission and direct storage replace remote routing where supported. | A local DB handle and lifecycle are still required. Distributed owner fanout is conditional. A local file rename cannot substitute for catalog publication. |
| CLI restore from a file in `antfly/src/cmd/cli/backup.zig` | `prepareInputRestorePlanWithOptions` calls `standalone/restore_staging_bridge.zig`. Its compiled export dispatches to `antfly-embedded/src/storage/lite/restore_staging.zig`. The CLI submits the resulting location. | The staging handle owns temporary files and borrowed names until destruction. Validation, expansion limits and cancellation run before submission. Submission and later job recovery are separate. |
| Lite CLI in `antfly-embedded/src/cmd/lite.zig` | The CLI keeps the selected file and keyring generation across page-size retries, populates an unpublished DB and verifies it before rename. | It removes temporary state on failure. Once renamed, failure to confirm directory durability is distinct from pre-publication failure. |
| Embedded file import in `antfly-embedded/src/capi/database_backup.zig` and `capi/db.zig` | `LockedInput` uses a nonblocking shared lock while mounted import can hold the catalog lock. The stream reader checks the pinned source during import. The embedded owner controls the transaction or staged destination. | A lock on an inode does not bind its pathname. Reject changed source or keyring generations, including replacement while the old descriptor remains valid. In-memory inputs have no file generation. |

## First experiment

The two file importers both revalidate the descriptor, path and optional keyring
before publishing. A temporary provider archive took one versioned request
with a borrowed context and ordered checks. The adapter retained the Zig file,
I/O implementation and exact error. A failed check stopped the operation.
This operation does not own a lease, durable job or commit. It cannot model
distributed retry or recovery.

Darwin arm64, pinned Zig 0.17, stripped native probes, one job, no inference.
Each of 25 alternating pairs checked 10,000 inputs alternating plain and
keyring-bound paths using real file stats, then required rejection of a
changed descriptor size. These are screening measurements, not product
throughput or cross-platform qualification.

| Measurement | Debug direct → separate | ReleaseFast direct → separate |
|---|---:|---:|
| Caller compiler peak (decimal MB, rounded) | 136 → 136 | 111 → 111 |
| Combined archives (bytes) | 725,312 → 728,952 | 3,656 → 4,608 |
| Linked bytes | 1,469,784 → 1,469,832 | 207,368 → 207,416 |
| Median paired elapsed ratio | 1.007 | 1.002 |
| Private decision edit including executable rebuild (s) | 0.87 → 0.65 | 1.48 → 1.50 |

A private provider edit preserved the caller cache, but the check ordering
was only a few branches. Changes to the underlying file identity comparison
in `common/backup_generation.zig` still rebuilt the caller. Both API and
storage use that implementation independently. The prototype increased
compiler work, had no peak benefit and did not isolate the actual file
checks. Discarded before spending Linux or deployment qualification runs on
it. No production ABI, persisted state, cancellation or publication change.

## Other candidates

* **Query.** `antfly/src/storage/local_query_dispatch.zig` already passes one
  operation to `local_query_provider.zig`. The storage owner holds the read
  lease through local search and aggregation. The shared paging and
  aggregation plans have independent tests. Extracting the dispatcher again
  cannot remove the provider's DB dependencies. A new coordinator would need
  matching snapshot, tie-breaking, partial failure and paging contracts.
* **Mutation.** The concrete plans in `antfly-embedded/src/storage/db` coalesce
  writes and resolve transforms against a durable base. Mounted transactions
  and replicated apply have different commit authorities. Keep the plans
  independently testable and do not put calls inside the per-key loop.
* **SQL.** The five-unit metadata probe measures shared arity and volatility
  lookups. Binding to a catalog, statement reads and row evaluation are
  separate costs. Shared source names alone do not establish that a planning
  archive can remove them. Keep the existing metadata changes and local
  evaluation.
* **Serverless.** `antfly/src/serverless/query/runtime.zig` pins a published
  manifest version and enforces read lease expiry, artifact integrity and
  request budgets. These reads do not supply a mutable database lease or
  restore publication authority. Do not route unsupported writes or restore
  through an artifact reader.

## Measured source boundaries

A declaration report alone missed most of the dependencies. Storage used
one declaration from the public HTTP server and serverless used two. After
switching those uses to the defining modules, both still recompiled on
HTTP edits. Zig 0.17 tracks literal imports even inside inactive branches.
An isolated compile error in the HTTP file did not fire for either unit.
Their cache manifests still listed the file.

The API kernel now selects `source_owner_api.zig`. Shared server sources
look up the handler through their source owner. The physical restore
implementation likewise comes from a storage owner. The control path for
standalone startup can inspect an embedded table's catalog through
`storage/lite/portable_metadata.zig` without compiling the restore worker.
The storage owner still validates the definition before alias publication.
Catalog publication and recovery remain with standalone.

Run from `zig/` with the pinned compiler.

```sh
python3 tools/check_query_owner_cache.py --operations --report .zig-cache/operations.json
```

The probe freezes authored sources in a worktree-local overlay. It builds
the provider archives and embedded library, checks a warm build, then changes
one file at a time. It requires actual compiler cache results and records the
embedded link separately. The normal query-only probe remains available by
omitting `--operations`. The profile workflow's `operation-cache` selection
uses the Linux x86_64 baseline.

| Darwin arm64, stripped Debug, one job | Control (s) | Source selection (s) | Repeat with planner checks (s) | Rebuilt units after selection |
|---|---:|---:|---:|---|
| Initial | 323 | 335 | 329 | All |
| Warm | 26 | 24 | 24 | None |
| HTTP handler | 221 | 108 | 107 | API |
| Raft core | 186 | 188 | 188 | API and storage |
| Private Lite staging | 316 | 189 | 193 | Storage and embedded, including embedded relink |

Local inference was disabled. The control and first candidate used identical
build steps. The repeat also compiled paging, aggregation, transform and
mutation tests. All four stayed cached for every edit. The local query
dispatcher stayed cached throughout. Before source selection, HTTP edits
also invalidated storage and serverless. Staging edits also invalidated API
and serverless. A change to the shared file identity checks still affects
all four consumers. Host load varied and these are single observations per
phase, so use compiler hits as the regression check.

The five compared Darwin archives retained identical Mach-O machine code
sections on the repeat. Archive size differences were −80 bytes for API,
+72 for storage, −64 for serverless and zero for the embedded engine and
local query dispatcher. No full server link was needed.
