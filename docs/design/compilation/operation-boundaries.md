# Operation dependencies and rebuilds

[Issue 2347](https://github.com/antflydb/antfly/issues/2347) asks whether two
deployments can share an operation without sharing their publication authority.
The paths below are relative to `zig/pkg`. A forwarding bridge and its export
count as one caller.

## Backup and restore

| Entry and operation | Decisions and durable state | Lifetime and failure handling |
|---|---|---|
| HTTP cluster backup in `antfly/src/api/http_server.zig`, `executePublicClusterBackup` | The API checks authority and cancellation, selects participants and records the immutable attempt marker before acquiring the mutation lease. The catalog and shard owners supply the consistency cut and snapshots. | The leadership term and writer lease fence publication. On a lost reply the marker lets durable maintenance reconcile the attempt. A request timeout cannot authorize deletion. |
| HTTP table or cluster restore and resumed work in the same file | `api/restore_staging_driver.zig` builds the plan. The restore job store records the worker attempt and cursor. `metadata/restore_staging.zig` owns plan and job state. The compiled coordinator drives bounded slices against owner receipts through the API adapter. | Reject fenced workers, resume a verified prefix on yield and obey the phase restrictions on cancellation. Storage owns private generations. Catalog activation and publication need the deployment's authority, including after a lost reply. |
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

## Restore target validation

The stripped Debug API and storage archives each emitted 75,040 bytes for
`metadata.restore_staging.Plan.validateShape`. The method also validates
schema transitions, trigger handoffs, generations and source proofs. Passing
the private plan and allocator across archives would couple their layouts.
Moving validations ahead of other checks can change which error is returned.

To estimate potential savings, a private compile-only probe replaced the
entire method with an unresolved external call. The API archive lost 142,544
bytes, including 102,448 bytes of machine code (0.075% of its text). This
includes unreachable helpers and changes to inferred errors. It omits the
cost of a safe adapter. The probe was never linked or used to restore data.

A second experiment isolated just the table identity checks. Two synthetic
callers projected the source, destination, replaced ID and borrowed name
into bounded arrays for one call per cohort. No heap allocation or per-row
callback was needed. The screening harness used about 2 KiB per input
record to model a wide target. It checked valid inputs and rejected name,
ID, source, replacement and skipped-table conflicts for counts up to 128.

| Darwin arm64, stripped | 1 table | 8 tables | 32 tables | 128 tables | Combined archive bytes | Linked bytes |
|---|---:|---:|---:|---:|---:|---:|
| Debug | 1.51× | 0.38× | 0.31× | 0.25× | 1,438,280 → 2,155,096 | 1,978,824 → 2,471,448 |
| ReleaseFast | ~1.5× | 0.81× | 0.80× | 0.76× | 3,976 → 4,392 | 207,416 → 207,464 |

Ratios are median elapsed time with the provider divided by direct time
over 25 alternating pairs. Both callers ran in each pair. Single-table
Debug rose from 134 to 203 ns. ReleaseFast measured just 2 to 3 ns at
whole-nanosecond resolution. The small executables include their own
runtime support, so their size changes cannot predict server link size.

A 15-pair follow-up iterated the original inputs by pointer in each caller.
Debug elapsed ratios ranged from 0.11 to 0.29. ReleaseFast ratios ranged
from 0.95 to 1.04 with no consistent benefit. Neither prototype changes
production validation. Both stopped at screening, before full restore or
Linux throughput qualification.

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

| Earlier Darwin arm64 runs, stripped Debug, one job | Control (s) | Source selection (s) | Repeat with planner checks (s) | Rebuilt units after selection |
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

## Isolating Raft and HTTP restore planning

API and storage require proposal admission, read states and operator status.
The Raft contract root now exposes the same types as the consensus engine.
The distributed unit still compiles the full engine. A type identity test
checks both views in the same compilation. The matrix includes the Raft
library tests to prove a consensus edit reached the compiler.

Two other edges pulled the HTTP restore planner into storage and serverless.
SQL trigger preparation only consumes the borrowed source table. The
standalone tests use the existing HTTP test driver to reach the worker
fixture. Neither change moves a restore decision or adds an ABI. An edit to
the shared source table can still invalidate its consumers.

| Darwin arm64, stripped Debug, one job | Wall seconds | Child CPU seconds | Rebuilt units | Embedded link |
|---|---:|---:|---|---|
| Initial | 344 | 343 | All | Linked |
| Warm | 34 | 23 | None | Cached |
| HTTP handler | 112 | 101 | API | Cached |
| Raft core | 37 | 26 | Raft tests | Cached |
| HTTP restore planner | 104 | 104 | API | Cached |
| Private Lite staging | 205 | 180 | Storage and embedded | Relinked |

The previous Raft edit took 188 seconds. The repeat includes a new positive
control and the host was shared. Each of the six phases passed all 103
steps. The five production archives retained identical Mach-O text section
digests relative to the previous selection. The API archive grew by eight
bytes. The other four had unchanged sizes.

For a matched planner comparison, build just API, storage and serverless
from 216a886a59 and d69af70f12 in fresh overlays, repeat warm, then append
a comment to `api/restore_staging_driver.zig`. Both runs used the same
compiler and flags as the Darwin matrix. Each passed 46 steps per phase.
The initial API machine code also matched after the edit.

| Three-unit phase | Wall seconds | User + system seconds | Maximum process RSS, GiB |
|---|---:|---:|---:|
| Initial | 225 → 212 | 236 → 228 | 10.50 → 10.49 |
| Warm | 23 → 21 | 23 → 21 | 1.16 → 1.16 |
| Planner edit | 204 → 96 | 204 → 98 | 9.40 → 9.15 |

The edit rebuilt all three units before the change and only API afterward.
The peak is the maximum reported by Darwin time for the serial command.
The small cold and peak differences are single observations on a shared
machine. No scheduler budget changes are based on them.

## Staged restore coordinator

`antfly-embedded/src/restore/coordinator.zig` owns one bounded slice of
a durable staged restore. Standalone and distributed workers call the same
compiled implementation for initial execution and resume. They pass the
phase, revision and phase-specific cursor from the current job. A slice
ends after 64 work steps or 250 ms. Individual owner calls still honor the
request deadline. An unchanged catalog proposal parks the worker.

The adapter in `antfly/src/api/http_server.zig` holds the parsed job, lease,
allocator, checked request context, validation session and original errors
for the synchronous call. It selects local or routed owners, including
distributed import windows. Each receipt, checkpoint and catalog transition
still goes through the existing authority. Only a verified prefix can
advance the cursor. A new phase starts at owner zero. A lost publication
reply stops the slice. The worker reloads authoritative state before retry,
and a published decision survives cancellation. After target publication,
parent acknowledgements precede durable resolution. The API encodes the
response from the resulting plan.

The private v1 interface has no stored pointers beyond the call, Zig
error numbers or serialized request bodies. The owner is a separate
compilation with only its contract and the Zig standard library. Run
`restore-coordinator-test` for failure injection through the linked
interface. The operation cache probe also mutates the private coordinator
and requires all consumers and the embedded link to stay cached.
Lite file publication has no staged metadata job, owner receipts or
post-publication parent fence. Its rename and directory sync stay local.

From `zig/`, compare the parent of the extraction with the candidate using
`python3 tools/measure_restore_units.py --baseline f468048e69 --optimize debug --report .zig-cache/restore-debug.json`
and repeat with `--optimize fast` and a different report path. The
`restore-costs` workflow compares a commit with its first parent using the
pinned x86_64 Linux compiler. It records individual archive and code sizes,
wall and CPU time, process and build tree peaks, and compiler cache hits.

| Darwin arm64, stripped Debug, one job | Wall seconds | Child CPU seconds | Process / tree peak GiB |
|---|---:|---:|---:|
| Initial, before | 124.0 | 131.9 | 10.14 / 10.22 |
| Initial, after | 119.4 | 127.8 | 10.11 / 10.19 |
| Private edit, before | 96.0 | 96.0 | 9.15 / 9.23 |
| Private edit, after | 23.2 | 23.2 | 1.16 / 1.17 |

The edit moved from the HTTP worker to the new owner. The latter compiled
in 87 ms with the API cached. The command includes build graph setup. The
new archive occupied 8,280 bytes and API shrank by 20,968 bytes. Cold runs
are single observations on a shared machine.

## Measuring additional boundaries

Darwin arm64, Zig 0.17.0, stripped Debug, one job and local inference
disabled. The screen below removed a group of API entry point bodies at a
time and compiled the archive with unresolved calls. Compare the Mach-O
`__text` section to 135,943,672 bytes at `5e0d0ed96a`. These numbers include
helpers made unreachable by each cut. They overlap and exclude the cost of
implementing a provider and moving data across the boundary.

| API code omitted in the experiment | Reduction in caller code | What would have to cross |
|---|---:|---|
| SQL compiler entry points and binder inference | 0.80 MiB | Catalog, AST ownership, allocations, cancellation and diagnostics |
| Batch request encoding and parsing | 1.45 MiB | Nested transaction ownership and validation |
| Storage search methods used by lake queries | 2.95 MiB | A live DB and its pinned read |
| Entire pinned lake text query | 8.58 MiB | Includes the search methods above, plus planning, policy and result handling |

The SQL compiler appeared in API and storage. Serverless also binds and
evaluates expressions but had no corresponding compiler text. Leave those
operations local. Replacing two inline batch comparisons with a shared
whole-request comparison saved code but cost 16% in Debug. Passing borrowed
pointers instead cost 8% in ReleaseFast. Both measurements used 31 alternating
pairs of round-trip comparisons with occasional timestamp mismatches. Keep the original comparisons.

With `-Dshared-lake-execution=true`, API emitted 4,985,964 fewer code bytes,
serverless emitted 16,180,952 more and distributed had identical code.
The three units grew by 10.68 MiB in total. The runtime probe used 1,024
rows per file, automatic headroom, two hard quotas, linear I/O and eight
paired rounds per phase. The table shows median paired elapsed time ratios
(shared divided by source). Both paths produced the same results.

| Build / configuration | Cold | Checkpoint resume | Incremental append |
|---|---:|---:|---:|
| Debug | 1.085 | 1.112 | 1.041 |
| ReleaseFast | 1.205 | 1.284 | 1.114 |
| ReleaseFast, switch I/O dispatch | 1.198 | 1.271 | 1.099 |
| ReleaseFast, single quota diagnostic | 1.135 | 1.205 | 1.056 |
| ReleaseFast, original settings repeated | 1.253 | 1.283 | 1.093 |

The three diagnostics replayed the same ReleaseFast executable. The
shared path took longer in every pair. The median peak working set for
the ReleaseFast cold phase grew from 27.3 to 36.7 MB. Keep the default
execution path and both quota layers. To reproduce the primary measurements,
run this from `zig/` with `--optimize fast` and again with `--optimize debug`
and a separate report path.

```sh
python3 tools/check_lake_execution_runtime.py --no-local-inference \
  --optimize fast --rows 1024 --rounds 8 --headroom auto \
  --report .zig-cache/lake-fast.json
```

## Reusing captured mutation reads and SQL constant maps

Graph and trigger preparation use the existing mutation planner. The
snapshot's key index deduplicates reads and addresses a dense array of
before images. Each operation still owns its policy checks, provenance,
version predicates and callbacks. Debug SQL programs share map storage
code for borrowed immutable constants indexed by instruction number.
Optimized builds keep the original typed maps. A separate attempt to share
array list growth cost 3.6% in the Debug probe and was dropped.

| Stripped Debug unit, Darwin arm64 | Archive bytes saved | Machine code bytes saved |
|---|---:|---:|
| API | 86,912 | 49,268 |
| Storage | 38,960 | 17,460 |
| Serverless | 39,000 | 17,460 |

The API change alone saved 31,808 code bytes before changing the constant
maps. These are archive measurements. No full server link or compile time
improvement is assumed.

A focused probe fed synthetic reads (one in four missing) into the real
mutation planner. With 31 alternating pairs and matching checksums, the
median time reductions for 1, 8 and 128 writes were 28%, 36% and 37% in
Debug and 41%, 32% and 30% in ReleaseFast. The 128 writes had 101 unique
keys. Fixed buffer usage after freeing the plan fell from 62,616 to
41,008 bytes. A single transform took 10% less time in Debug and 11% less
in ReleaseFast.

Run `python3 tools/measure_json_wire.py HEAD --operation cache-wire --rounds 31`
from `zig/` to compare the index layouts and exercise the production
constant map independently of storage I/O. The captured row case models
the index, with duplicate and missing keys. The constant case includes
growth, hits and misses across three types.
