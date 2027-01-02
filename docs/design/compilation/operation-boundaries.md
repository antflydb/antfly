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
advance the cursor. A new phase starts at owner zero. A lost catalog publication
reply stops the slice for an authoritative reload. Once publication is
durable, a lost owner delivery reply preserves the earlier verified prefix.
Cancellation cannot reverse publication. After target publication,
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
and repeat with `--optimize fast` and a different report path.
The [Debug](https://github.com/antflydb/antfly/actions/runs/53116618792)
and [ReleaseFast](https://github.com/antflydb/antfly/actions/runs/53116616796)
Linux profiles used `restore_baseline=f468048e69`. The default comparison
uses the first parent. Both platforms used Zig 0.17.0, one worker, stripped
code and local inference disabled. The candidate was `3a5df98bd5`. The
cold measurements include all work to build the API unit in a fresh local
cache. Code and archive sizes sum the API and its new coordinator.

| Cold unit build | Wall s | Child CPU s | Process / tree peak GiB | Code bytes | Archive bytes |
|---|---:|---:|---:|---:|---:|
| Darwin Debug, before | 113.93 | 122.77 | 10.13 / 10.20 | 135,923,988 | 245,109,720 |
| Darwin Debug, after | 116.08 | 124.82 | 10.13 / 10.20 | 135,907,656 | 245,097,064 |
| Linux Debug, before | 426.21 | 441.77 | 9.12 / 9.19 | 153,733,114 | 223,594,686 |
| Linux Debug, after | 421.24 | 434.74 | 9.11 / 9.19 | 153,708,642 | 223,574,586 |
| Darwin ReleaseFast, before | 1104.88 | 1112.28 | 18.97 / 18.97 | 77,068,476 | 116,288,008 |
| Darwin ReleaseFast, after | 999.08 | 1006.52 | 22.45 / 22.53 | 77,056,272 | 116,277,152 |
| Linux ReleaseFast, before | 3495.07 | 3501.80 | 10.51 / 10.59 | 91,242,717 | 127,123,822 |
| Linux ReleaseFast, after | 3605.01 | 3608.87 | 10.50 / 10.57 | 91,234,916 | 127,117,842 |

Reversing the Darwin ReleaseFast run order gave 991.74 → 946.46 s wall
and 1,000.47 → 955.48 s child CPU. Process / tree peaks went from
23.49 / 23.56 to 22.99 / 23.06 GiB. The two orders disagree on peak
direction. Linux ReleaseFast took 3.1% longer in its single cold pair.
The scheduler reserves 20% above the largest observed compiler peaks
across both revisions. See [compiler reservations](../../../zig/COMPILATION.md).

The Debug probe touched the HTTP worker on the baseline and the private
coordinator on the candidate. Darwin wall time fell from 97.47 to 22.27 s
and child CPU from 97.80 to 22.10 s. Process / build tree peaks fell from
9.15 / 9.22 to 1.13 / 1.13 GiB. Linux wall time fell from 377.14 to 0.51 s
and CPU from 371.83 to 0.51 s. Linux sampled 8.29 / 8.36 GiB before the
split. Sampling missed the brief compiler peak after the split. Zig reported
124 MB for that compiler. Graph setup is included in command times.

The new owner took 74 ms on Darwin and 102 ms on Linux for the Debug edit.
ReleaseFast edits also left API cached at 22.08 s on Darwin and 0.51 s
on Linux. Only the candidate was timed for ReleaseFast edits.
Cold builds vary on shared hosts. Two earlier Linux Debug comparisons
took 437 → 483 s and 470 → 483 s. Use the change in private rebuilds
as the benefit. The [Linux cache probe](https://github.com/antflydb/antfly/actions/runs/53111074715)
and the matching Darwin run passed all seven phases at `6e32f320f1`.
Only API rebuilt after HTTP or restore-plan edits. Raft and coordinator
edits each rebuilt just their respective unit. After the initial build,
only private Lite staging recompiled storage and embedded and relinked
the embedded library.

### Restore workload checks

On Darwin, the stripped Debug restore fixture ran 21 alternating pairs
per path with 768 rows, three validations and six integrity transactions.
Native imports required 16 owner calls and portable imports required 22.
The distributed and standalone runs used the same staged worker with
different catalog adapters. Lite ran 25 alternating pairs restoring its
three-document portable backup with schema, indexes and enrichments.

| Path | Median ms before → after | Rows/s before → after | Paired ms change [95% interval] | Paired allocation calls change | Paired requested bytes change |
|---|---:|---:|---:|---:|---:|
| Distributed native | 778 → 767 | 987 → 1,001 | −9 [−35, 5] | −63 | +25,373 |
| Distributed portable | 877 → 884 | 876 → 869 | +10 [−23, 29] | +2 | −15,777 |
| Standalone native | 809 → 811 | 949 → 947 | −4 [−19, 21] | −32 | −8,603 |
| Standalone portable | 907 → 898 | 847 → 855 | −5 [−20, 13] | −4 | +2,554 |
| Lite portable | 102.78 → 101.59 | 29.2 → 29.5 | −0.82 [−2.13, 0.23] | +7 | +2,576 |

Temporary test instrumentation counted successful allocations and
requested bytes through the fixture allocator during restore, excluding
resize and remap. Throughput divides rows by median latency. Paired
changes are medians of per-pair differences. All 95% sign intervals for
time, calls and bytes included zero. The instrumented staged test
executable shrank from 661,078,360 to 661,061,496 bytes. Both Lite test
executables were 113,979,432 bytes. No production server link was needed.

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

## Backup and ranked reads

The API, storage adapter and distributed runtime use one query coordinator
archive per target and profile. The API also uses separate backup and
restore archives.
Each contract has concrete C-compatible data and hidden versioned
functions. Calls are synchronous. A callback may borrow the adapter,
its request and the owner’s allocator only for that operation. The
adapter keeps the original Zig error and owns any partial response.
Lite links independently of all three server coordinators.

The distributed runtime previously imported the HTTP implementation
through its bootstrap types and an import for table write tests. Both
paths brought the restore driver into its compiler inputs. The distributed
root now selects `api/server_contract.zig` for shared configuration and
callbacks. The API re-exports those types under the existing names.
Test roots that construct a server still select the concrete HTTP handler.
The cache check exercises the production distributed archive alongside
the API so a new dependency on either implementation will fail the check.

* Both table and cluster backup enter the same workflow after admission.
  The coordinator orders preparation slices, waits, snapshots and aggregate
  publication. It distinguishes a refused commit from a lost reply. A
  later table failure cannot authorize rollback of an uncertain write.
  The adapter owns cancellation, the attempt marker, cohort, lease renewal,
  storage calls, publication and cleanup. Table entries borrow their names
  and IDs until manifest construction copies them. An error updating the
  head after the immutable commit leaves a recoverable backup.
* Provisioned and hosted queries share the attempt limit, grant checks
  and final delivery decision. A graph gets one fresh routing retry.
  A pinned join cannot change snapshots. An empty page still requires
  permission. A synchronous delivery spends the grant once. The adapter
  owns each complete attempt and the existing local query dispatcher
  still controls access to storage. For ranked reads the coordinator
  accepts one result per pinned shard and returns the merge strategy and
  window. The adapter validates revisions, projection, exactness and
  owner identity before exposing a page. Sorting and numeric folding
  stay next to the rows.
* Artifact readers retain their own published snapshot and resource
  limits. The bounded ranking heap accepts borrowed IDs from pinned
  blocks. The owning variant handles repeated IDs before pruning and
  preserves the exact scan’s ID budget. Hybrid search merges each lane's
  prefix through the requested page, reuses the first owned ID per document
  and applies the offset once after fusion. Only visible IDs are copied
  into the result. A full response sorts the final allocation in place.

The `backup-coordinator-test`, `query-coordinator-test` and
`restore-coordinator-test` steps each link the actual archive, inject
failures and check the embedded module boundary. The separate
`antfly-serverless-ranking-test` covers exhaustive ordering, duplicate IDs,
overflowing offsets, full effort reranking and allocation failures.

### Mutation and SQL decision

The same stripped Darwin Debug cache run supplied four production archives.
Group named code ranges by the normalized symbol family from
`report_zig_archive_work.py`. For each family subtract the largest
owner from the sum. Repeat within each family and pre-link byte digest
to narrow the estimate. Sizes below are bytes. The storage engine is
included once. Relocation targets and actual linker savings can differ.

| Family | API | Storage adapter | Serverless | Storage engine | Excess by name | Also matching bytes |
|---|---:|---:|---:|---:|---:|---:|
| Mutation plan, transform read plan and coalescing | 36,208 | 37,168 | 0 | 37,168 | 23,328 | 6,296 |
| SQL compiler including parser | 556,060 | 546,584 | 0 | 544,160 | 1,077,404 | 69,796 |
| Scalar binder | 251,756 | 251,764 | 251,756 | 251,756 | 739,680 | 192,012 |
| Scalar evaluator | 358,092 | 360,712 | 358,092 | 360,708 | 1,074,600 | 291,588 |

The mutation plan already works on captured reads. Transaction admission,
recovery and version checks differ across owners. A new batch interface
would still have to preserve these lifetimes for very little duplicated
planner code. SQL has more overlap, but the compiler returns an allocator-
owned AST and the binder depends on catalog and parameter types.
Moving evaluation would put a call on the row path. The first extraction
kept both plans and the shared tables. The [follow-up](#native-sql-compilation-and-ranked-reduction)
below transfers an entire parse arena and leaves binding with the caller.

With 31 alternating pairs on Darwin, `tools/measure_runtime_tables.py --sql`
measured shared arity lookup at 1.99 vs 6.73 ms per Debug batch and
2.07 vs 5.25 ms in ReleaseFast. The five archives saved 29,884 and
4,196 code bytes respectively. The captured-row case in
`tools/measure_json_wire.py HEAD --operation cache-wire --rounds 31`
took 48.4 vs 106.6 µs in Debug and 0.94 vs 2.33 µs in ReleaseFast.
These probes isolate existing optimizations. They do not measure SQL
statement throughput or transaction latency.

### Artifact ranking measurements

The same deterministic maps went through the production hybrid page
selector on Darwin arm64 before and after the change. Ordered ID and
score checksums matched. The measurements include selection, copying,
checksum and cleanup. Input construction and artifact I/O are excluded.
Each cell shows median µs per call over alternating pairs after warmup.
Allocation counts and requested bytes exclude resize and remap.

| Entries / offset / limit | Debug, 31 pairs | ReleaseFast, 51 pairs | Allocations | Bytes |
|---|---:|---:|---:|---:|
| 8 / 0 / 10 | 1.85 → 1.73 | 0.200 → 0.165 | 10 → 9 | 552 → 296 |
| 4,096 / 10 / 10 | 838 → 70 | 221 → 15.5 | 4,098 → 12 | 163,050 → 1,035 |
| 4,096 / 0 / 4,096 | 1,125 → 1,086 | 264 → 238 | 4,098 → 4,097 | 293,802 → 162,730 |
| 16,384 / 100 / 100 | 4,134 → 619 | 1,264 → 106 | 16,386 → 102 | 663,834 → 10,419 |

The first version staged every full page in a second buffer. It cost
3–5% in Debug. Sorting the owned response directly removed the
regression. All eight final paired 95% sign intervals favored the new
implementation. For 10 of 4,096, median throughput rose from 1,193 to
14,273 pages/s in Debug and 4,531 to 64,581 in ReleaseFast.

A second probe used the real quantized segment reader with one cluster,
512 vectors of 16 components and full search effort. The reference sorts
all positive cosine matches after independently rounding the components
to the artifact’s f16 precision. A check against the original f32 input
disagreed even on the baseline for larger pages. Both versions matched
the stored-precision ordering and each other’s score checksums.

| Limit | Debug µs | ReleaseFast µs | Allocations | Requested bytes |
|---:|---:|---:|---:|---:|
| 1 | 354 → 326 | 42.6 → 38.7 | 1,316 → 1,071 | 177,416 → 175,456 |
| 10 | 369 → 324 | 44.6 → 32.7 | 1,317 → 1,081 | 178,120 → 176,232 |
| 100 | 584 → 364 | 101.5 → 31.2 | 1,320 → 1,174 | 185,416 → 184,248 |
| 512 | 814 → 402 | 156.3 → 35.2 | 1,322 → 1,322 | 203,848 → 203,848 |

These medians include reader setup, reranking, result verification and
cleanup over 31 alternating pairs. All eight time intervals favored the
new reader. Segment construction and remote artifact fetches are excluded.

### Backup and read adapter measurements

Darwin arm64, stripped Debug, 501 alternating pairs after warmup against
`7755b76494` with the compiler idle. The same temporary instrumentation counted
successful allocations and requested bytes through the fixture allocator, excluding
resize and remap. Each latency is a median in µs. Intervals are 95% sign
intervals for the paired change. Rates are operations/s at median latency.

| Adapter fixture | Latency | Paired change | Rate | Calls | Bytes |
|---|---:|---:|---:|---:|---:|
| Single-group provisioned query | 26.84 → 26.49 | −0.39 [−0.51, −0.29] | 37,253 → 37,753 | 12 → 11 | 2,182 → 1,966 |
| Authorized count, two pinned readers | 442 → 437 | −4 [−7, −3] | 2,262 → 2,288 | 47 → 46 | 171,874 → 171,842 |
| Zero-window count after replacement | 240 → 240 | +1 [−1, 2] | 4,167 → 4,167 | 42 → 41 | 242,907 → 242,875 |
| Single-table cluster backup | 9,467 → 9,420 | −78 [−144, −29] | 105.6 → 106.2 | 198 → 191 | 150,282 → 150,109 |

The single-group test runs 256 requests per sample against a controlled
local provider. The two-owner test uses real local DBs, a wire round
trip for the second request and a replacement after capture. Counts
remain 24 and 23 on the respective cuts. The backup test times the
successful HTTP request after a simulated metadata timeout and verifies
the committed manifest. These tests isolate adapters without network
latency. The linked instrumented Debug test fell from 245,171,336 to
245,023,784 bytes.

The original single-group trial cost 0.27 µs more per call over 101
pairs. Borrowing the untimed request did not help. The retained change
moves the owned routes into the span after the last budget check and
indexes each catalog key in one lookup. It preserves the original
owner on timeout or allocation failure.

After splitting the bootstrap types, the zero-window case cost 4 µs
more per call in 501 pairs. Putting all the small arrays on the stack
increased requested bytes by 5,896 in that case. The final implementation
writes identities directly into the result receipts and transfers them
only after authorization, merge and deadline checks. The backup fixture
was 152–192 µs slower while compiling in two earlier trials and 110 µs
faster with the compiler idle. The retained adapter borrows the table
selection for the duration of the operation and keeps the single-table
status, attempt and manifest input on the stack. Generalizing the arena
to hold every temporary ID increased requested bytes, so the journal IDs
keep their own allocation and cleanup.

### Stripped operation unit builds

Use the tree at `bdbd142d48` to reproduce the comparison before integrating
main. The profiler checks for changes to non-Zig inputs and rejects a mixed
control. These probes compare the first staged restore split at `7755b76494`
with the backup, query and ranking changes. The API, storage adapter
and distributed measurements include the final receipt change at
`bdbd142d48`. Serverless was measured separately at `01bf54153f` on
Darwin and `a942425584` on Linux. These measurements predate the hybrid
offset correction and transfer of lane IDs into the fusion map.

Run one consumer at a time from `zig/` and give each report a unique name.
The profiler prefixes phase logs and memory samples with that name. For example, run

```sh
python3 tools/measure_restore_units.py \
  --baseline 7755b764949178f6741ca6ee8fd10ccc9200955e \
  --unit runtime-unit-distributed --optimize debug \
  --report .zig-cache/profile/distributed/debug.json
```

Repeat for `runtime-unit-api_kernel`, `runtime-unit-storage-adapter` and
`runtime-unit-serverless`, using `--optimize fast` for ReleaseFast.
The Linux workflow uses `--linux-baseline` on x86_64 GNU Linux. Darwin
uses native arm64. Each cold command used the pinned Zig 0.17.0,
a fresh local cache, the shared toolchain cache, one job, `-Dstrip=true`,
and disabled local inference, Metal, CUDA and system BLAS. Time reports
were off. The `--candidate-only` option reuses a previously measured
control. All compared flag lists match.

Each row shows control → candidate. Times include graph setup. CPU is
summed child CPU in seconds. Process and tree show peak RSS in GiB for
the largest process and the build tree at one instant. The profiler also
records Zig's exact byte counts in `reservation_overruns` when a compiler
exceeds its declared memory reservation. A build can succeed with an overrun.
Use the larger of the sampled and compiler-reported peaks for that unit
when sizing its reservation. Code and archive
columns count bytes for the named consumer plus its operation archives.
The API includes staged restore on both sides. Its candidate adds backup
and query. The storage and distributed candidates also include query.

| Unit | Wall s | CPU s | Process | Tree | Code bytes | Archive bytes |
|---|---:|---:|---:|---:|---:|---:|
| Darwin Debug API | 119.15 → 119.49 | 127.70 → 128.76 | 10.10 → 7.90 | 10.18 → 7.98 | 135,907,656 → 135,765,584 | 245,097,064 → 244,923,472 |
| Darwin Debug Storage | 121.25 → 121.13 | 129.86 → 129.39 | 10.48 → 9.52 | 10.55 → 9.53 | 138,283,044 → 138,279,252 | 246,453,464 → 246,458,368 |
| Darwin Debug Distributed | 103.64 → 113.16 | 111.23 → 120.34 | 8.16 → 8.14 | 8.24 → 8.21 | 101,632,388 → 101,630,396 | 197,362,048 → 197,367,384 |
| Darwin Debug Serverless | 66.81 → 66.64 | 74.24 → 74.09 | 4.45 → 4.44 | 4.52 → 4.52 | 40,676,960 → 40,653,684 | 73,250,352 → 73,208,064 |
| Darwin ReleaseFast API | 992.12 → 1,039.55 | 999.61 → 1,048.85 | 19.65 → 23.45 | 19.72 → 23.53 | 77,056,272 → 77,017,856 | 116,277,152 → 116,238,592 |
| Darwin ReleaseFast Storage | 964.92 → 1,019.39 | 972.87 → 1,020.64 | 17.78 → 18.83 | 17.79 → 18.83 | 73,437,248 → 73,433,712 | 111,176,256 → 111,175,064 |
| Darwin ReleaseFast Distributed | 721.05 → 690.49 | 729.35 → 699.47 | 18.08 → 18.04 | 18.16 → 18.12 | 56,977,444 → 56,976,088 | 93,984,696 → 93,986,056 |
| Darwin ReleaseFast Serverless | 319.44 → 310.60 | 319.12 → 317.24 | 4.57 → 5.31 | 4.65 → 5.31 | 19,839,840 → 19,835,532 | 30,125,960 → 30,121,544 |
| Linux Debug API | 489.33 → 492.65 | 503.48 → 504.27 | 9.12 → 9.12 | 9.19 → 9.19 | 153,708,642 → 153,549,623 | 223,574,586 → 223,413,176 |
| Linux Debug Storage | 431.87 → 417.01 | 467.02 → 432.25 | 9.79 → 9.78 | 9.87 → 9.86 | 155,172,662 → 155,164,068 | 310,772,706 → 310,773,412 |
| Linux Debug Distributed | 386.30 → 347.24 | 409.33 → 364.48 | 7.29 → 7.25 | 7.36 → 7.33 | 112,262,147 → 112,256,583 | 179,071,802 → 179,073,004 |
| Linux Debug Serverless | 204.04 → 184.96 | 223.67 → 205.51 | 4.03 → 4.03 | 4.10 → 4.10 | 46,649,565 → 46,622,605 | 67,427,324 → 67,395,196 |
| Linux ReleaseFast API | 3,808.30 → 3,702.57 | 3,822.05 → 3,715.10 | 10.52 → 10.49 | 10.59 → 10.56 | 91,234,916 → 91,192,623 | 127,117,842 → 127,077,768 |
| Linux ReleaseFast Storage | 3,383.07 → 3,296.10 | 3,403.27 → 3,312.32 | 10.42 → 10.42 | 10.50 → 10.49 | 86,438,856 → 86,434,088 | 144,746,082 → 144,743,916 |
| Linux ReleaseFast Distributed | 2,631.10 → 2,751.51 | 2,647.64 → 2,648.82 | 8.29 → 8.23 | 8.36 → 8.30 | 65,361,520 → 65,357,944 | 99,681,090 → 99,680,172 |
| Linux ReleaseFast Serverless | 1,103.74 → 1,062.61 | 1,123.96 → 1,083.80 | 4.20 → 4.19 | 4.27 → 4.27 | 23,400,032 → 23,395,904 | 33,115,060 → 33,110,828 |

Counting the shared query archive once across all four consumers gives
the following reductions. The small increases in the individual Debug
storage and distributed archives include their copy of the new dependency
in the table above. These are pre-link totals. They do not predict an
equivalent change in executable size.

| Profile | Fewer code bytes | Fewer archive bytes |
|---|---:|---:|
| Darwin Debug | 175,244 | 217,480 |
| Linux Debug | 202,673 | 201,474 |
| Darwin ReleaseFast | 49,032 | 46,568 |
| Linux ReleaseFast | 55,933 | 51,058 |

The material benefit is the reduction in work after an edit. Cold
compilation and memory varied. Darwin ReleaseFast storage and API took
5.6% and 4.8% longer. The first Darwin API candidate took 1,426.51 s
wall versus 1,066.37 s CPU. The table uses a serial repeat in reverse
order for that unit and distributed. The first Darwin Debug control
sampled 7.01 GiB for API and 8.09 GiB for storage, below the later
controls shown here. The scheduler retains larger measured peaks across
trials and earlier revisions, with 20% headroom.

Cross-run comparisons on Linux gave misleading estimates of cold time.
Separate ReleaseFast runs took 3,039 → 4,158 s for API and
2,850 → 3,576 s for storage. The table uses same-job comparisons for
[API Debug](https://github.com/antflydb/antfly/actions/runs/53198360113),
[API ReleaseFast](https://github.com/antflydb/antfly/actions/runs/53205135882)
and [storage ReleaseFast](https://github.com/antflydb/antfly/actions/runs/53205138508).
Both ReleaseFast commands were about 3% faster on the paired runners.
The remaining Linux controls come from the
[Debug profiles](https://github.com/antflydb/antfly/actions/runs/53176036342),
[serverless ReleaseFast](https://github.com/antflydb/antfly/actions/runs/53176033054)
and distributed [Debug](https://github.com/antflydb/antfly/actions/runs/53186900767)
and [ReleaseFast](https://github.com/antflydb/antfly/actions/runs/53186895881)
runs. The final [storage Debug](https://github.com/antflydb/antfly/actions/runs/53196053334),
[distributed Debug](https://github.com/antflydb/antfly/actions/runs/53196055945)
and [distributed ReleaseFast](https://github.com/antflydb/antfly/actions/runs/53196048016)
profiles reused the recorded controls.

### Operation rebuild checks

In a separate stripped Debug run at `62245e3fce` the cache probe checked
the compiler status of 14 units and tracked the embedded link separately.
Both Darwin and [Linux](https://github.com/antflydb/antfly/actions/runs/53186905919)
passed all nine phases. A repeat on Darwin after merging main at
`4411ba98da` confirmed the same rebuild and link decisions. Each row
reports wall seconds for the entire command, including test runs. The warm run gives the cost when every
compiler hits its cache.

| Edit | Recompiled | Embedded link | Darwin | Linux |
|---|---|---|---:|---:|
| Initial | All 14 | Linked | 407.12 | 1,699.06 |
| Warm | None | Cached | 34.86 | 12.09 |
| HTTP | API | Cached | 101.61 | 378.24 |
| Raft | Distributed and Raft test | Cached | 83.27 | 296.61 |
| Private backup | Backup coordinator | Cached | 34.81 | 11.72 |
| Private query | Query coordinator | Cached | 33.63 | 11.39 |
| Private restore | Restore coordinator | Cached | 34.83 | 11.23 |
| Restore plan | API | Cached | 112.31 | 379.24 |
| Lite staging | Storage adapter and embedded engine | Linked | 180.64 | 682.90 |

The single-consumer probes also timed an edit in each original Debug
caller and an edit in the corresponding private implementation. The
API control touched the HTTP handler and the other controls touched
`table_reads.zig`. The test mutates a comment in a private copy of each
file and checks the actual Zig compiler summaries. The consumer stayed
cached on every private edit in both Debug and ReleaseFast.

| Debug caller and change | Darwin wall s | Linux wall s |
|---|---:|---:|
| API, backup | 102.94 → 22.46 | 417.81 → 0.51 |
| API, query | 102.94 → 22.63 | 417.81 → 0.51 |
| Storage adapter, query | 101.78 → 22.61 | 382.12 → 0.51 |
| Distributed, query | 81.25 → 23.65 | 357.43 → 0.51 |

These times cover rebuilding archives. The server executable was never
built or linked for these comparisons.

## Native SQL compilation and ranked reduction

The follow-up to #2343 separates compilation of a statement from its
execution. These boundaries are per compatible target and profile.

| Operation | Shared decision or implementation | What stays with the caller |
|---|---|---|
| Backup and restore | Preparation, progress, retry, ambiguous publication and reconciliation | Admission, durable jobs, manifests, fences, commit and physical cleanup |
| Ranked queries | Retry, shared candidate budget, merge strategy, aggregation domain and visible page | Authorization, revision and projection checks, pin lifetime, routing and row processing |
| SQL | Tokenization, parsing, syntax validation, lowering, parameter counts and statement effects | Catalog and setting views, parameter types, authorization, binding, snapshot-specific planning and row evaluation |
| Mutation | Captured reads and the existing shared planning code | Admission, version checks, proposals, recovery and commit |
| Serverless | Ranking and page selection within a pinned artifact generation | Artifact visibility, block lifetime, ID budget and publication |

A ranked query returns two windows. The first controls the merge of
shard results. A complete row aggregation consumes the entire domain
before applying the second window. A numeric reduction can keep the
requested merge window. A fused result already has a page and supplies
a separate captured domain. Count-only requests expose no rows. The
adapter still rejects incomplete or inconsistent results before delivery.
Temporal, primary-only and vector-only queries skip the array of
per-shard text statistics.

On Apple Silicon Debug and ReleaseFast and Linux x86-64 Debug, the API,
storage adapter and distributed archives share a hidden SQL entry point.
Linux x86-64 ReleaseFast retains the faster direct path. Other targets,
Lite and WASM also compile locally. Serverless uses SQL types without
calling the compiler. The grammar is a separate module. Linked clients
import a marker in its place, so a private grammar edit can reuse their
archives. The provider has no import for a storage implementation,
inference, HTTP or Raft. Shared result type edits can still affect callers.

The entry point is synchronous and private to a build. Both sides must
use the same source revision, Zig version, target and code generation
backend. The versioned symbol and layout fingerprint cover the public
types of the exchange and the two syntax tree tag sets. Changes to nested
payload meaning still require an interface review. Only named status
codes cross the boundary. The layout check rejects a backend mismatch
before touching the allocator vtable. The callback translates cancellation
to an explicit status. A successful statement or scalar result moves
its arena to the caller, which releases it once. Tenant commands use
the caller's request arena. No catalog, transaction or read lease travels
through this entry point.

The lexer borrows up to 40 token slots from the stack. Dense input spills
to a scratch arena with a controlled copy. Decoded strings and spill
buffers die with the parse. The native compiler builds common scalar
and SELECT nodes in an arena-owned block with a private cursor. Overflow
falls back to the same arena. The cursor avoids an atomic operation per
node. The returned tree owns its names and literal data. The linked client
runs the existing compiler regression corpus with the grammar absent.
Tests also overwrite the original input, check cancellation, inject
allocation failures across both spill paths and reject a layout mismatch
before reading the payload.

The restore-owner tests now include the fixed bytes of a v11 logical
snapshot. The table encoder and supporting codecs were unchanged from
`86292a7974`. The test restores a known key and value from these bytes,
a newly encoded table and a streaming snapshot. This checks the legacy
reader even when writer and reader evolve together.

### Runtime comparisons

Run from `zig/` with the pinned compiler. Repeat with `-Doptimize=fast`.

```sh
python3 tools/run_bounded_zig_build.py -- build \
  operation-tests antfly-api-restore-owner-test -Doptimize=debug \
  -Dstrip=true -Dlocal-inference=false -Dmetal=false -Dcuda=false \
  -Dsystem-blas=false -j1 --summary all
```

Each workload runs 31 alternating pairs. The timers include result
release. A separate pass counts allocations and checks that all memory
was released. Timed batches verify output digests. SQL compares direct
and linked compilation with the same lexer. Fusion compares copying new
IDs with the ownership transfer introduced in #2343. Both collect the
same absolute prefixes from three overlapping ranked lists with ties.
The deep page starts at 480 and returns 32 IDs. These in-process probes
exclude catalog access, execution, remote I/O and artifact decoding.

The Darwin SQL cells use medians across five runs of the same executable.
Fusion and Linux use one run per profile. The Linux rows use the initial
[Debug](https://github.com/antflydb/antfly/actions/runs/53254724128) and
[Fast](https://github.com/antflydb/antfly/actions/runs/53254721907)
runs. The SQL comparison exercises the linked compiler even where
production selects direct parsing.
Fast means ReleaseFast. Each rate corresponds to the median batch before
rounding the time per operation.

| Host and workload | Debug ns/op | Fast ns/op | Fast operations/s | Allocations | Requested bytes |
|---|---:|---:|---:|---:|---:|
| Darwin scalar | 2,608 → 2,508 | 267 → 233 | 3,738,317 → 4,278,074 | 3 → 1 | 1,638 → 1,440 |
| Darwin point SELECT | 4,945 → 4,916 | 500 → 486 | 2,000,000 → 2,054,794 | 3 → 1 | 1,474 → 1,224 |
| Darwin grouped SELECT | 11,395 → 11,525 | 1,080 → 1,095 | 925,925 → 913,242 | 4 → 1 | 3,676 → 3,144 |
| Darwin first page, reciprocal rank | 32,791 → 23,741 | 2,683 → 2,125 | 372,670 → 470,588 | 126 → 90 | 6,732 → 6,264 |
| Darwin deep page, weighted sum | 775,125 → 621,875 | 60,250 → 50,375 | 16,597 → 19,851 | 2,116 → 1,588 | 146,752 → 139,888 |
| Linux scalar | 7,631 → 7,279 | 550 → 581 | 1,815,335 → 1,719,062 | 3 → 1 | 1,638 → 1,440 |
| Linux point SELECT | 14,981 → 15,077 | 1,163 → 1,273 | 859,204 → 785,145 | 3 → 1 | 1,474 → 1,224 |
| Linux grouped SELECT | 33,005 → 32,438 | 2,709 → 2,785 | 369,105 → 358,976 | 4 → 1 | 3,676 → 3,144 |
| Linux first page, reciprocal rank | 70,983 → 53,730 | 5,030 → 4,151 | 198,780 → 240,900 | 126 → 90 | 6,732 → 6,264 |
| Linux deep page, weighted sum | 1,725,267 → 1,432,884 | 143,490 → 121,525 | 6,969 → 8,228 | 2,116 → 1,588 | 146,752 → 139,888 |

In the Darwin SQL runs the median of the five paired percentage changes
for grouped SELECT was +0.39% in Debug and +0.45% in Fast. Computing
a ratio of the two median times in the table gives a different estimate.
Treat changes around one percent as inconclusive.

The first Linux Fast run took 2.8–9.5% longer for linked SQL. The
[second](https://github.com/antflydb/antfly/actions/runs/53257747999)
and [third runs](https://github.com/antflydb/antfly/actions/runs/53258038182)
confirmed the cost on scalar and point queries. Across the three runs the
median paired increases were 9.0% and 10.0% respectively. Grouped SELECT
ranged from −0.5% to +2.8%. The production profile keeps direct parsing
despite the smaller archives and faster grammar edits in the experiment.
Including the [second](https://github.com/antflydb/antfly/actions/runs/53257745369)
and [third](https://github.com/antflydb/antfly/actions/runs/53258035575)
Linux Debug runs gave median changes of −3.7%, −0.6% and −1.7% for
scalar, point and grouped queries.

Both SQL paths use the same scratch lexer. A separate comparison runs
the previous arena-only tokenization call and the new scratch call in
the same process. The second query has 24 numeric literals and a quoted
string, forcing a spill beyond 40 tokens. The checksums include token
kinds, source spans and text. Each row uses 31 alternating pairs.

| Host and lexer input | Debug ns/op | Fast ns/op | Fast operations/s | Allocations | Requested bytes |
|---|---:|---:|---:|---:|---:|
| Darwin point | 2,761 → 2,625 | 247 → 230 | 4,040,404 → 4,347,826 | 1 → 0 | 1,092 → 0 |
| Darwin spill | 5,170 → 4,745 | 515 → 470 | 1,941,747 → 2,127,659 | 2 → 1 | 6,966 → 3,912 |
| Linux point | 5,630 → 5,190 | 816 → 759 | 1,224,196 → 1,315,940 | 1 → 0 | 1,092 → 0 |
| Linux spill | 11,013 → 10,072 | 1,810 → 1,615 | 552,211 → 618,984 | 2 → 1 | 6,966 → 3,912 |

### Deployment qualification

Run the deployment checks separately from the short coordinator tests.

```sh
python3 tools/run_bounded_zig_build.py -- build operation-qualification \
  -Doptimize=debug -Dstrip=true -Dlocal-inference=false -Dmetal=false \
  -Dcuda=false -Dsystem-blas=false -j1 --summary all
```

The three component steps can also run independently.

* `operation-restore-test` imports the unmodified [v0.2.5 portable archive](../../../zig/pkg/antfly-embedded/src/storage/testdata/v02-server/README.md).
  Lite reopens its file. Standalone and replicated staging check publication
  and both original document bodies. The server fixture reconstructs the
  repository descriptor from the original schema, archive checksum and
  identity namespace. It does not claim to replay an old cluster job.
  These AFB2 writers put documents before metadata. The staged repository
  reader assigns metadata the first checkpoint slots at base reader level,
  preserving order within each group without reading a blob twice.
  Newer levels, cohort seals and source copies retain strict ordering.
* `operation-parity-test` sends the same six equal-score document IDs to
  one and two pinned owners and an immutable serverless text segment. It
  checks offsets 0, 1, 3, 5 and 6 against a fixed ID order, cancellation,
  the full count and snapshot stability after changing the first hit.
  The second owner uses a wire-decoded request. The aggregation suite
  checks authorization and counts beyond the visible page. The serverless
  segment has no distributed aggregation or lease protocol.
* `operation-sql-bench` runs point and ranked reads after creating and
  populating a four-row table. It uses the Lite C API, the standalone
  HTTP handler in process, and a mounted distributed HTTP endpoint. The
  original path uses direct parsing with heap-backed lexer scratch. The
  candidate uses the target's production choice. Both execute in one
  test image with a test-only switch. A fixed-width projection alias
  changes the plan cache key. Every timed request must parse once and
  return the expected ordered rows. Setup and readiness retries are
  outside the timer. Encoding, execution, result checks and release are
  included.

On Apple Silicon Debug all 75 tests passed in 179 steps. The benchmark
names all three cases in their root executables. Each must match. Dropping
two empty test partitions reduced the benchmark from 103 to 85 steps.
The unused Lite test compilation alone took about two minutes and reported
13G peak RSS on this host. Ordinary test suites still discover both owners.

The first Darwin Debug run found no clear latency change. A repeat showed
a 30 µs increase [4, 90] for standalone point reads, so we ran 15 fresh
fixtures with 31 alternating pairs each for **every** workload. To repeat,
run the command above with `operation-sql-bench` 15 times. The table uses
only those 15 runs. Latency is the median of run medians. Rates are its
reciprocal for a single synchronous client. For the last column take the
median within each run of candidate minus original request times, then the
median and 4th and 12th ordered values across the 15 runs. This gives a
96.5% sign-test interval for independent runs. The per-run log reports
the 10th and 22nd ordered differences for its 31 pairs.

| Darwin Debug | Latency ms | Requests/s | Allocation calls | Bytes requested | Paired median µs [interval] |
|---|---:|---:|---:|---:|---:|
| Lite point | 0.393 → 0.395 | 2,544 → 2,531 | 4 → 4 | 2,806 → 1,730 | +1 [−1, 3] |
| Lite ranked | 0.414 → 0.412 | 2,415 → 2,427 | 4 → 3 | 3,166 → 1,474 | +1 [−1, 2] |
| Standalone point | 4.257 → 4.310 | 234 → 232 | 3 → 2 | 4,330 → 1,480 | +14 [−41, 49] |
| Standalone ranked | 4.843 → 4.859 | 206 → 205 | 2 → 1 | 4,228 → 3,144 | +11 [−28, 38] |
| Distributed point | 15.996 → 17.415 | 62 → 57 | 4 → 2 | 2,806 → 1,480 | +632 [−523, 1,254] |
| Distributed ranked | 34.446 → 34.439 | 29 → 29 | 4 → 1 | 3,166 → 3,144 | −912 [−2,104, 945] |

All six paired intervals include zero. The distributed point estimate
deserves particular caution. Although every response matched, the
interval still allows an increase of about 1.25 ms. These small fixtures
do not establish throughput under concurrent load or prove equivalence.

Allocation counts cover statement preparation only. A separate untimed
request wraps the actual plan allocator. Bytes include successful allocation
requests and growth through resize or remap. This excludes unrelated
background work and client allocations. The allocation wrapper stays live
until the corresponding server or Lite handle closes.

### Build and cache evidence

The control is `a5348e2cb3`. The refreshed candidates use `7928564405`
with a fixture namespace correction on Darwin. These measurements cover the
consumer and shared archives below. They precede the compatibility fix in
the separate storage engine and the later test refinements.
Each profile used pinned Nix Zig 0.17.0 with `-Dstrip=true`,
`-Dlocal-inference=false`, Metal, CUDA and system BLAS off and one build job.
No complete server build or link was used. Darwin ran API, storage adapter,
distributed and serverless in sequence in a fresh source snapshot per side.
Later units could reuse shared prerequisites. Linux used a fresh snapshot per
unit on baseline x86_64 GNU runners. Both sides used the same flags.
Wall and summed child CPU times include setup.
Process and tree memory are sampled peaks, including dependencies of the
requested step. Other work was running on the Darwin host.

The Linux [Debug control](https://github.com/antflydb/antfly/actions/runs/53239571151)
and [candidate](https://github.com/antflydb/antfly/actions/runs/53267106745)
used separate jobs. The storage control uses the
[matched repeat](https://github.com/antflydb/antfly/actions/runs/53245437587).
The [Fast control](https://github.com/antflydb/antfly/actions/runs/53239568617)
and [candidate](https://github.com/antflydb/antfly/actions/runs/53267108795)
also ran separately. Use the `before` records of the control runs. Their
`after` records are from the earlier prototype.

| Unit | Wall s | CPU s | Process GiB | Tree GiB | Consumer code bytes | Consumer archive bytes |
|---|---:|---:|---:|---:|---:|---:|
| Darwin Debug API | 123.7 → 122.3 | 129.5 → 131.3 | 10.16 → 9.64 | 10.24 → 9.72 | 135,944,152 → 135,259,296 | 245,264,416 → 244,155,592 |
| Darwin Debug Storage | 103.5 → 106.3 | 105.1 → 108.4 | 9.52 → 9.49 | 9.60 → 9.56 | 138,489,792 → 137,795,728 | 246,844,960 → 245,716,376 |
| Darwin Debug Distributed | 83.4 → 86.5 | 86.1 → 86.3 | 7.15 → 7.10 | 7.22 → 7.18 | 101,868,440 → 101,013,436 | 197,818,672 → 196,317,776 |
| Darwin Debug Serverless | 48.8 → 49.5 | 51.1 → 50.6 | 3.47 → 3.46 | 3.55 → 3.54 | 40,691,016 → 40,694,328 | 73,307,736 → 73,312,168 |
| Darwin Fast API | 1,032.1 → 1,093.8 | 1,037.2 → 1,091.6 | 17.57 → 17.87 | 17.57 → 17.87 | 77,111,912 → 76,715,900 | 116,392,368 → 115,805,280 |
| Darwin Fast Storage | 949.8 → 955.1 | 947.4 → 952.5 | 21.35 → 17.49 | 21.43 → 17.49 | 73,624,776 → 73,222,300 | 111,434,808 → 110,838,064 |
| Darwin Fast Distributed | 748.1 → 724.6 | 744.9 → 724.2 | 13.28 → 14.24 | 13.29 → 14.32 | 57,123,784 → 56,665,192 | 94,189,464 → 93,473,064 |
| Darwin Fast Serverless | 285.3 → 291.6 | 284.5 → 291.4 | 6.80 → 6.80 | 6.87 → 6.87 | 19,858,996 → 19,859,188 | 30,172,520 → 30,172,344 |
| Linux Debug API | 439.5 → 445.8 | 459.4 → 460.7 | 9.14 → 8.70 | 9.22 → 8.78 | 153,731,274 → 152,980,458 | 223,702,222 → 222,663,694 |
| Linux Debug Storage | 465.7 → 464.9 | 479.1 → 484.9 | 9.81 → 9.39 | 9.89 → 9.46 | 155,388,792 → 154,634,400 | 311,232,546 → 309,865,466 |
| Linux Debug Distributed | 342.2 → 383.7 | 358.1 → 400.8 | 7.28 → 6.84 | 7.35 → 6.91 | 112,511,539 → 111,575,971 | 179,469,330 → 178,082,994 |
| Linux Debug Serverless | 191.0 → 220.8 | 213.6 → 239.8 | 4.03 → 4.03 | 4.11 → 4.11 | 46,642,013 → 46,645,325 | 67,462,604 → 67,466,364 |
| Linux Fast API | 4,133.2 → 3,119.4 | 4,160.3 → 3,132.1 | 10.52 → 10.53 | 10.60 → 10.61 | 91,313,165 → 91,313,885 | 127,290,366 → 127,290,054 |
| Linux Fast Storage | 3,394.4 → 2,781.9 | 3,414.3 → 2,797.2 | 10.45 → 10.45 | 10.53 → 10.53 | 86,709,295 → 86,709,605 | 145,096,794 → 145,101,506 |
| Linux Fast Distributed | 2,528.7 → 2,050.5 | 2,540.6 → 2,066.4 | 8.25 → 8.24 | 8.32 → 8.31 | 65,516,080 → 65,516,080 | 100,044,138 → 100,043,154 |
| Linux Fast Serverless | 1,096.3 → 887.8 | 1,112.7 → 906.0 | 4.21 → 4.21 | 4.28 → 4.29 | 23,413,952 → 23,414,000 | 33,148,516 → 33,148,516 |

| Four consumers plus shared archives counted once | Code bytes | Archive bytes | Change in code |
|---|---:|---:|---:|
| Darwin Debug | 417,000,068 → 416,282,728 | 763,254,032 → 762,299,040 | −717,340 (0.17%) |
| Darwin Fast | 227,722,296 → 226,983,080 | 352,195,096 → 351,170,536 | −739,216 (0.32%) |
| Linux Debug | 468,278,127 → 467,437,915 | 781,881,928 → 780,647,778 | −840,212 (0.18%) |
| Linux Fast | 266,954,942 → 266,956,116 | 405,587,120 → 405,590,632 | +1,174 (<0.001%) |

Each consumer row excludes independent archives. Totals include each
shared archive once, for eight archives in the shared SQL profiles and
seven in the controls and Linux Fast. Text counts include padding.
The numbers do not predict final executable size.

The main benefit is the smaller rebuild after a private edit. Cold wall
times varied in both directions. For example, Darwin Fast distributed
saved 23.5 seconds while API took 61.7 seconds longer. Linux Fast retained
direct parsing and added 1,174 bytes across the seven archives. These
single runs show no consistent cold-build speedup.

An earlier attempt to separate LLVM code generation on Darwin Fast API
took 1,512.9 s wall and 1,517.2 s CPU with 20.00 GiB process and 20.81 GiB
tree peaks. It emitted 77,542,188 bytes of text in a 117,366,336-byte
archive. The single-pass build remains in place. The scheduler retains
the larger historical peaks where applicable. The retained Linux Fast API
peak of 11,310,477,312 bytes gives a 12.64 GiB reservation with 20%
headroom. Linux Debug reported 124M for each of the three coordinators.
All three now use a 125 MB base to cover rounding, plus 20% headroom.

The largest cold SQL compiler processes used 1,146,028,032 and
1,162,100,736 bytes in Darwin Debug and Fast. These were isolated serial measurements with a
deliberately low test reservation to obtain Zig's exact byte counts. The
[Linux Debug](https://github.com/antflydb/antfly/actions/runs/53248057016)
and [Fast](https://github.com/antflydb/antfly/actions/runs/53248054763)
isolated commands recorded 1,210,676 and 1,210,164 KiB respectively using
`/usr/bin/time -v`. Scheduling uses 20% headroom over cold peaks in
profiles that link the archive. Linux Fast has no production reservation
for the experimental compiler.

Both Darwin and [Linux](https://github.com/antflydb/antfly/actions/runs/53267110908)
passed 11 phases observing 15 compiler steps and the independent embedded
link. A warm run cached all 15 and the link. An HTTP-only edit rebuilt the
API, a Raft-only edit rebuilt Raft and distributed, and each private
coordinator edit rebuilt just that coordinator. A private compiler edit
rebuilt SQL alone in 36.9 s on Darwin and 16.1 s on Linux including setup.

In Linux Debug, isolated grammar edits took 4.3, 4.6 and 4.3 s in the API,
storage and distributed builds. Each consumer stayed cached. The combined
check also rebuilt and linked Lite, taking 117.7 s on Darwin and 382.1 s
on Linux. The [rejected Linux Fast experiment](https://github.com/antflydb/antfly/actions/runs/53241867932)
saved 885,863 bytes of code and took 20.9, 15.5 and 26.4 s for isolated
edits. The production Linux Fast profile recompiles the consumers after
a grammar edit to preserve parsing throughput.

In the earlier Darwin prototype, matching pre-link code in excess of one copy per
family was largest in storage (10.26 MiB Debug, 1.67 MiB Fast), API
(7.58, 1.01) and SQL (7.42, 0.71). Hash maps accounted for 4.37 and
0.32 MiB. Relocations can differ. None of these counts establishes that
a shared operation can safely replace the matching code.
