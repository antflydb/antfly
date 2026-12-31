# Antfly C API

`libantfly` is the stable embedded C ABI boundary for Antfly. Storage layouts
are selected by open options; they are not separate ABIs. Language bindings
should target this API once and expose storage-specific conveniences on top.

The public header, `include/antfly.h`, is Apache-2.0 so bindings can vendor
or transcribe it; the Lite bindings built on it are Apache-2.0 too. The
`libantfly` library and the rest of first-party Antfly are Apache-2.0.

## Naming

- `antfly_*`: library-level calls that take no database handle (ABI version,
  threading mode, errors, options, buffer and result frees, artifact ID
  decoding, restoring a backup to a new path).
- `antfly_db_*`: calls on an `antfly_db *` handle, for any storage kind.
- `antfly_lite_*`: operations on the `.aflite` single-file format itself
  (integrity checks, compaction, vacuum, stable snapshots), plus shortcuts
  that open one with default options.
- `antfly_inference_*`: calls on an `antfly_inference *` handle, which runs
  inference (embed, rerank, chunk, generate, and so on) without a database.

Each operation has one name. ABI version 2 removed the earlier `antfly_lite_*`
duplicates of storage-neutral calls and the separate Lite options struct.

## ABI Contract

- `antfly_abi_version()` returns the ABI version supported by the library.
- Every options struct starts with `abi_size`.
- Callers must initialize options with the matching `*_init` function before
  setting fields.
- Readers of options structs must only read fields fully covered by `abi_size`.
- Reserved fields must be zero when present.
- New fields may be appended to options structs without breaking older callers.
- Handles are opaque `antfly_db *` values and must be closed with
  `antfly_db_close`.
- Returned buffers are owned by the caller and must be released with
  `antfly_buffer_free`.

## Storage-Neutral Open Surface

The primary embedded open surface is storage-neutral:

- `antfly_db_open(path, out_handle)`
- `antfly_db_open_with_options(path, options, out_handle)`
- `antfly_db_create_with_options(path, options, out_handle)`

`antfly_open_options` selects:

- `storage_kind`: `ANTFLY_STORAGE_KIND_DIRECTORY` for a normal Antfly
  directory, or `ANTFLY_STORAGE_KIND_LITE` for a single-file `.aflite`.
- `open_mode`: writer, read-only query, or status-only.
- `profile`: native or hosted/manual maintenance.
- `flags`: `NO_SYNC`, `TTL_CLEANUP`, remote/local inference capability state,
  and generated-enrichment replay.
- storage sizing, TTL cleanup tuning, embedded-inference resource budgets,
  and `busy_timeout_ms`.

Set `inference_connections_json` to the JSON object normally placed under
`connections` in standalone configuration. Embedded indexes and extractors can
then refer to `connections/<id>/models/<model>`. Supply the connection map on
each open that uses those providers. The library copies the map for the open
handle and keeps its endpoint policy, headers, and credentials in memory.
Workload attribution uses `default` for the root table and the catalog name
for each named table.

Python callers can use `OpenOptions.inference_connections`. Go callers can
set `OpenOptions.InferenceConnectionsJSON`.

Directory storage is the default for the generic open APIs. The
`antfly_lite_open*` / `antfly_lite_create*` shortcuts open a `.aflite` file
with default options; pass `antfly_open_options` with
`ANTFLY_STORAGE_KIND_LITE` for anything else.
`antfly_db_create_with_options` currently provides exclusive create semantics
for `ANTFLY_STORAGE_KIND_LITE` only. Directory storage should use
`antfly_db_open_with_options`, which preserves the existing directory
open-or-create behavior until the directory backend exposes an exclusive create
primitive.

### Encrypted directory primaries

Call `antfly_db_open_with_keyring(path, owner, keyring, options, out_db)` to
enroll a fresh directory or reopen one. Pass a stable, unique, nonsecret
owner identifier and the path to a local or AWS KMS keyring. A NULL options
pointer selects a synchronous directory writer. Read-only and status opens
require an enrolled directory and the same owner. The handle copies both
strings and keeps its key provider available for lazy table opens.

Each named table gets a fresh primary data key bound to its numeric catalog ID
and the root owner. Coverage includes document and relational primary records,
the primary WAL, runs and manifests. Fresh keyring directories also derive
independent keys for each full-text index's catalog, WAL and immutable
segments, each sparse index's WAL, manifests and sorted runs, and every
LEANN index's graph file. The `graph` enrollment also derives separate keys
for forward and reverse adjacency stores and protects index rebuild cursors.
Fresh directory owners also protect the shared
exact-vector WAL, generation manifest, immutable blocks and build spills.
Fresh HBC indexes encrypt their immutable posting segments, with a 64 MiB
aggregate limit for one published base and its deltas. HBC compatibility LSMs,
posting WALs, their control files and the optional `source-vectors` payload
store need volume encryption.
A directory enrolled by a primary-only build keeps its original
format on reopen and rewrap. Its full-text segments can contain the original
indexed values. Older primary-only and full-text-only owners can expose row IDs
and weights in persistent sparse indexes. Import an encrypted logical backup into a fresh enrolled
directory to migrate. Keep encrypted volumes for other indexes, artifacts,
history and temporary files. [Directory coverage and migration](ENCRYPTION.md#managed-directory-primaries)

An operator rotating one named primary uses its path
`embedded/tables/<id>` beneath the database and its derived owner. Compute
that owner as lowercase hexadecimal SHA-256 over the UTF-8 bytes of
`antfly/embedded/directory-table-owner/v1`, a zero byte, the root owner's
UTF-8 bytes, and the catalog table ID as eight little-endian bytes.

To restore a logical AFB or encrypted AFE, open an empty target with its own
owner and keyring, then import through that handle. The staged database
encrypts the root and named table primaries before publication. A path-only
restore cannot replace an enrolled primary. [Keyrings and backup storage](ENCRYPTION.md)

For native SDK opens, select directory storage and pass the following options.
A writer opening a new directory enrolls the root and its named table primaries.

| SDK | Directory credentials |
| --- | --- |
| Go | `OpenOptions{Storage: StorageDirectory, DirectoryKeyring: &DirectoryKeyring{Owner: owner, Path: keyring}}` |
| Rust | `OpenOptions::new().directory_keyring(owner, keyring)` |
| Python | `af.open(path, storage=af.Storage.DIRECTORY, directory_owner=owner, directory_keyring=keyring)` |
| TypeScript | `openWithOptions(path, { storage: Storage.Directory, directoryOwner: owner, directoryKeyring: keyring })` |

### Encrypted Lite connections

Call `antfly_lite_create_with_keyring` to create an encrypted database or
`antfly_lite_open_with_keyring` to open one. Both take the database path,
keyring path, options and output handle in that order. Pass NULL options for
a default writer. Explicit options must select Lite and use synchronous storage.
Every open authenticates the file header, including read-only and status opens.
Compatible connections can then share the mounted data key. The process can
continue reading and writing after the keyring goes offline. Close all handles
to release the mounted key.

| Client | File keyring option |
| --- | --- |
| Go | `OpenOptions.FileKeyring` or the `file_keyring` query parameter in a `database/sql` file URL |
| Rust | `OpenOptions::file_keyring(path)` or `AntflyConnectOptions::file_keyring(path)` for SQLx |
| Python | `af.create(path, file_keyring=ring)`, `af.open(path, file_keyring=ring)` or `dbapi.connect(path, file_keyring=ring)` |
| Node | `createWithOptions(path, { fileKeyring })` or `openWithOptions(path, { fileKeyring })` |

A physical snapshot taken through a handle uses the source file key.
To transfer a database to a different file key, create an encrypted
destination and import an embedded database archive through its handle.
Use `antfly_db_backup_encrypted_file` with a separate archive keyring
to keep the portable copy encrypted in transit and storage.
The Lite CLI writes a single-table format that also uses the `.afb`
and `.afe` extensions. Restore those exports with `antfly lite restore`.
The embedded import functions expect archives from the embedded backup API.
[Keyring configuration and recovery commands](ENCRYPTION.md#volumes-and-backups-today)

## Backup and Restore

An in-memory `.afb` contains plaintext even when the database is encrypted.
Release successful `antfly_db_backup` and `antfly_db_backup_json` outputs with
`antfly_buffer_free_zero`. The Python, Go, Rust and Node bindings wipe the
native allocation after copying the result. The caller owns the returned
plaintext copy. Keep input bytes unchanged
until an import or restore returns, including until a Node promise settles.

`antfly_db_backup_file(db, path, options_json)` streams plaintext into a
private temporary file in the existing destination directory. The path
must end in `.afb`. Empty options select all tables. A selection such as
`{"tables":["orders"]}` includes the default table and the named tables.
Any selected managed table requires encrypted export. The writer enforces
the 16 GiB file restore limit. It syncs the complete file, atomically
replaces the destination and syncs the parent directory. Failures before
replacement leave the old file intact. Choose a destination separate from
the open database and its keyring. The native writer checks for aliases
before staging and again before replacement. If directory sync fails after
replacement, inspect the result before retrying (`ANTFLY_OUTCOME_UNKNOWN`).

Python and Node use the buffered file helper with older libraries lacking
this symbol. Go and Rust link against the updated native library. For a
copy protected independently of the volume, use
`antfly_db_backup_encrypted_file` and `antfly_db_import_encrypted_file`
with a separate archive keyring. Encrypted export requires a new path.

Portable `.afb` backups are storage-neutral:

- `antfly_db_backup` writes a backup of the entire embedded database.
- `antfly_db_import_backup` imports one into an empty database of either kind.
- `antfly_db_import_backup_file(db, path, source_sha256)` streams the
  archive into an empty, writable database using its mounted keys. Open
  the destination with its own keyring first to encrypt the restored
  generation. The `.afb` itself contains plaintext. Supply a trusted
  whole-file SHA-256 as 64 ASCII hex digits or pass an empty slice to
  check only the built-in checksum and archive structure. A mismatch
  prevents publication. Close table handles, cursors and sessions first.
  Inspect the destination before retrying an unknown publication outcome.
  For directory imports, keep the archive, archive keyring and mounted
  database keyring outside the destination directory. Publication retires
  its entire previous generation. This also applies to encrypted file
  imports and to the database keyring used for an in-memory import.
- `antfly_restore_backup_json` and `antfly_restore_backup_file_json` create a
  new database at a path, of the storage kind in the passed
  `antfly_open_options` (NULL means directory storage). The database is built
  and indexed beside the destination, then published atomically; `replace`
  swaps out an existing one. A failed or interrupted restore leaves the
  destination holding either the complete old or the complete new database,
  never a partial or missing one. Replacing a directory database that any
  process has open (through libantfly or otherwise), or a Lite file whose
  writer lease is held, fails with `ANTFLY_BUSY`; so does opening a directory
  database while a restore publishes it. `ANTFLY_OUTCOME_UNKNOWN` means the
  new database was published but its crash durability could not be confirmed.

File restore reads the locked AFB through a 256 KiB input buffer. It
checks the archive digest and exact end of input before activating the
staged tables. The digest detects corruption and does not establish who
created the file. Managed archives require the encrypted import path.
Keep the archive and its keyring mounted at the same paths until publication.
A conflicting exclusive lock or a change to either file during streaming
returns `ANTFLY_BUSY`. Retry with the intended archive and keyring.
Record size, staging batches, and index rebuilding still affect peak memory.

A backup of either kind restores or imports into either kind.
`antfly_db_status_json` and `antfly_db_capabilities_json` likewise report on
any handle; the status `storage.format` is `"aflite"` or `"directory"`.

## Inference

`antfly_inference_open` starts the embedded inference runtime on its own,
with no database, and returns an `antfly_inference *` handle; close it with
`antfly_inference_close`. `antfly_inference_options` sets the models
directory, the same resource budgets as the `inference_*_budget_mb` open
options, and an optional per-call timeout. NULL options use the defaults.

Each call takes the request JSON and returns the response JSON of the
matching `/ai/v1` route of the inference HTTP API
(`specs/openapi/inference/api.yaml`), dispatched in memory to the same
handlers:

| Call | Route |
|---|---|
| `antfly_inference_embed_json` | `POST /embed` |
| `antfly_inference_rerank_json` | `POST /rerank` |
| `antfly_inference_chunk_json` | `POST /chunk` |
| `antfly_inference_generate_json` | `POST /generate` |
| `antfly_inference_generate_batch_json` | `POST /generate/batch` |
| `antfly_inference_rewrite_json` | `POST /rewrite` |
| `antfly_inference_decide_json` | `POST /decisions` |
| `antfly_inference_extract_json` | `POST /extract` |
| `antfly_inference_read_json` | `POST /read` (OCR) |
| `antfly_inference_list_models_json` | `GET /models` |

For decision question types, answer semantics, and SQL providers, see the
[typed decision guide](../docs/reference/decisions.md).

- Images and audio go inline in the JSON, as base64 or `data:` URIs.
- The `_json` calls return complete responses. To stream,
  `antfly_inference_generate_stream_json` calls a callback with each
  `chat.completion.chunk` as tokens are produced; the callback returns false
  to stop generation, and the call then returns `ANTFLY_CANCELLED`.
- The output buffer holds the response body even when a call fails, so a
  failure carries the runtime's JSON error. Free it either way. HTTP 404
  (for example a model that is not installed) maps to `ANTFLY_NOT_FOUND`,
  other 4xx to `ANTFLY_INVALID_ARGUMENT`, 429/503/504 and an elapsed timeout
  to `ANTFLY_BUSY`, and 501 or 507 (the model does not fit the budgets) to
  `ANTFLY_UNSUPPORTED`.
- Models are not downloaded on demand. `antfly_inference_pull_json`
  downloads one into the handle's models directory, like
  `antfly inference pull`, with an optional progress callback. Returning
  false from the callback cancels the download (`ANTFLY_CANCELLED`);
  completed files stay staged, so pulling again resumes. Close waits for a
  pull in progress.
- Callbacks always run on the thread that made the call, and the work waits
  for each one to return. The runtime works on its own threads and hands
  each result to the caller's thread, so bindings whose runtimes require that
  (koffi for Node, for example) are safe, and returning false is always
  honored: no further chunks are generated, and a cancelled pull never
  installs the model. The callback can only cancel when it is called:
  between generated tokens, or at a pull report (each file's start, every
  16 MiB, and its end).
- Models run in the calling process on every backend; see Inference In
  Process below. If the runtime cannot start, open returns
  `ANTFLY_UNSUPPORTED`.

Inference handles have the same guarantees as database handles (see Thread
Safety): any thread may call concurrently, close waits for in-flight calls,
and a closed handle, or a database handle passed by mistake, is rejected with
`ANTFLY_INVALID_ARGUMENT`. They live in a separate registry with its own
reserved address range on 64-bit POSIX targets, so there the two kinds can
never alias. Each handle owns its own runtime and loaded models; share one
handle rather than opening several.

## Inference In Process

libantfly runs every inference backend, including Metal, CUDA, and ONNX, in
the calling process. This applies to `antfly_inference` handles and to Lite
handles opened with local inference. A dylib-only build needs neither a
separate worker executable nor an `ANTFLY_INFERENCE_WORKER` setting.

The `antfly` server can supervise inference in a worker to enforce hard
deadlines around uninterruptible driver and native runtime calls. It can stop
a stuck call by replacing that worker. Embedded handles keep the application
in control of its process lifetime:

- Once a call reaches the device or driver it runs to completion.
  `call_timeout_ms`, and closing a handle, take effect when it returns.
  Calls on CPU backends still stop cooperatively.
- A GPU driver fault terminates the process.
- A session wedged in the driver blocks close instead of being abandoned.

Compatible native database connections retain one local inference service across
foreground and maintenance snapshots. Refreshing a checkpoint does not reload
models or reset admission accounting; the service drains and closes after its
last retained database snapshot is released. Standalone `antfly_inference`
handles continue to own independent runtimes. Explicit database `models_dir`
values are copied during open and remain valid after the caller releases its
options buffer. Idle maintenance writer admission does not schedule new replay.
An idle turn can retain the serving runtime across its own fenced allocator and
lease cleanup when primary and immutable index roots remain unchanged. An
external writer's commit still requires normal runtime validation and refresh.

`antfly_db_status_json` includes `inference.memory_admission` for a local runtime.
It records the last denied admission's pressure category, requested/admitted
bytes, configured limits, denial count, and monotonic timestamp. These are
historical diagnostic values, not a claim that a current request is blocked.
The limits describe the first request in the denied group; requested bytes are
the group's totals. An unavailable memory sample is reported as zero.

Graph replacement rows in `antfly_db_pending_work_stats_json` expose
`blocked_reason`, `producer_artifacts` (including upstream producers),
`producer_replay_target`, `producer_applied_sequence`, and
upstream retry/error details. Waiting for producer enrichment preserves the
graph's own `last_error` and does not spend its failure retry budget.

## Read-Only Modes

Read-only open modes are part of the storage contract, not just a DB-layer write
guard:

- Lite native files open with read-only file access.
- LSM primary/index backends open physical storage in read-only mode.
- In-memory backends have no physical read-only state, but DB write APIs still
  reject mutations under read-only open modes.

`status_only` should be at least as restrictive as query read-only. It may
avoid starting optional background work where the storage implementation can
support that cleanly.

## Thread Safety

`libantfly` runs in one threading mode, equivalent to SQLite's default
"serialized" mode: any thread may call any function on any handle,
concurrently. `antfly_threading_mode()` reports it as
`ANTFLY_THREADING_SERIALIZED`, like `sqlite3_threadsafe()`, and the Lite
capabilities JSON carries `"threading": "serialized"`.

Embedded database and table handles share one serialized API fence so
local multi-table decisions and catalog changes cannot interleave with other
API calls. Cursor snapshots remain pinned between fetches while other
sessions execute. Managed owner handles retain four access classes:

| Class | Exports | Runs concurrently with |
|---|---|---|
| read | lookup, get_raw, scan, search (JSON, dense, text, wire, hits), graph queries, aggregates, stats, schema/index/enrichment listing, status, capabilities, check, pending-work stats, enrichment extract/compute | everything except exclusive calls |
| write | batch, transactions and intent resolution, compact, vacuum, snapshot | reads and maintenance; one write at a time per handle |
| maintain | run-until-idle, generated-enrichment replay, backup, stable snapshot copy | reads and writes; one maintenance call at a time per handle |
| exclusive | set schema, add/delete index or enrichment, import a backup into a handle, range and split changes, shadow index managers, readable lease hook | nothing; waits for in-flight calls |

Concurrent calls on an embedded database queue behind each other instead
of failing with `ANTFLY_BUSY`. Managed owner reads run against pinned
storage snapshots while a write commits. A search stamps the current document identity generation; if a write
commits before the search re-checks it, the search restamps and retries, and
its final attempt briefly holds off writers so it always completes. A read
with a caller-pinned `identity_read_generation` that has gone stale is
rejected with `ANTFLY_INVALID_ARGUMENT` rather than retried.

A handle value is an opaque id for a slot in a process-wide registry, not a
pointer to the database. Registry slots are never freed and each carries a
generation, so every handle value a caller passes is safe to use at any time:

- `antfly_db_close` claims the slot, rejects new calls, waits for every call
  that has already entered (including calls still waiting for a lock), then
  frees the database and advances the slot's generation.
- A call racing close, or made after it, returns `ANTFLY_INVALID_ARGUMENT`
  instead of touching freed memory. This holds even for a thread paused
  before its call reached the handle.
- Concurrent and repeated `antfly_db_close` calls are no-ops after the first.
- A slot reused by a later open gets a new generation, so an old handle value
  can never reach the new database. A slot that has used every generation a
  handle value can encode is retired for the life of the process instead of
  wrapping, so generations never repeat.

On 64-bit POSIX targets a handle value is also a genuine address inside an
inaccessible region the library reserves (no memory is committed), so it is
at least 4096, aligned, and never inside any allocator's heap. Bindings can
therefore keep it in pointer-typed fields that a garbage collector inspects,
such as Go's `unsafe.Pointer`.

This is stronger than `sqlite3_close`, where using a closed connection is
undefined. Bindings may still track their own handle state to report a
closed handle before crossing the ABI.

Lite embedded handles are independent connections. Any number of writable,
read-only, and status-only connections may remain open to the same file.
Compatible connections share one process storage owner, catalog/index caches,
and, when enabled, a maintenance worker per canonical path. SQL sessions, cursor
IDs, and child handle ownership remain connection-local; closing one connection preserves the
others. Busy timeouts remain per connection. Distinct storage settings use
separate owners under the same file gate.
Opening an existing file does not reserve its writer. Complete native operations
queue on a canonical file gate within a process, and a kernel path lease
coordinates operations between processes. A writable operation owns the lease
through its durable publication; SQL COMMIT retains it through the complete
coordinator/participant recovery boundary. A competing process returns
`ANTFLY_BUSY`, or waits up to `busy_timeout_ms`. Read-only calls use a shared
lease. Calls on writable connections currently use an exclusive lease even
for reads, a conservative policy that serializes those calls across processes.
Read-only snapshots without a lock sidecar also open from read-only directories
or media. Their calls use a shared inode fence when sidecar creation is denied;
every sidecar creator takes the exclusive inode fence before installing it.
Reopened native writers discover pending generated enrichment in the durable
journals of all tables and resume it through their shared maintenance owner.

The busy timeout is an admission retry budget, not a deadline for the whole
operation. Capacity-limited reads can need allocator verification too; they
receive the same pre-execution admission retry as mutations. An expired budget
prevents further contention waits and new attempts after backoff. A detached
allocator proof already in progress can still admit the request after the
budget expires when the tip is unchanged and the path lease is immediately
available. The finished proof remains attached to that verified tip. A changed
tip still requires a new proof; an exhausted budget returns `ANTFLY_BUSY` safely.
A cancelled backoff returns before another lease acquisition or proof starts.
Mutation bodies are never replayed by admission retries.

The budget covers waiting only, and once per exported call: the cross-process
writer queue and kernel lock, backoff between attempts, and waiting for another
thread's allocator proof. It excludes active work: SQL parsing and preparation
(before admission), this call's own allocator proof walk, and anything the call
does between suspending and resuming admission (for example inference in
resolve-query or memory). A resumed admission receives what is left of the
original budget, plus the time its earlier admissions spent on their own proof.

Ordinary admission retries release registry references between attempts, so a
concurrent close may invalidate the handle before it is reacquired. Prepared
SQL retains its original references until its plan and shared preparation-budget
bytes are freed. Close can therefore wait through SQL backoff or a slow proof,
as with another in-flight call. Those references keep the connection and budget
owner alive, not a foreground runtime generation; API/path locks are released
during backoff so runtime refresh and competing publications can proceed.

A public full-text search without an explicit consistency mode on a
native Lite writer may arrive before a compatible index publication.
`antfly_db_search_json` allows up to one second for publication. A
positive busy timeout limits this wait to the remaining admission budget.
Zero still disables retries for file lease contention. Between attempts,
the call retains the handle reference and releases the reader slot, path
gate and request allocations so the background writer can publish. Close
can wait for this call. Retries stop when storage selects a statement
snapshot. Evaluation and hydration always use that snapshot.

An unavailable publication returns `ANTFLY_BUSY` (`IndexRebuilding`).
An explicit `published` request skips this wait. Hosted writers advance
maintenance with `antfly_db_run_until_idle` before retrying. Explicit
`at_least` requests keep their own revision and deadline semantics.

`antfly_db_pending_work_stats_json` exposes process-owner lifetime totals under
`background_publications`: `allocator_proof_walks`, `allocator_proof_failures`,
`allocator_proof_ns`, and `allocator_proof_max_ns`. These count completed detached
graph walks from foreground and maintenance work, including failed/cancelled
walks. Wall-clock nanoseconds measure the graph walk itself, excluding queue/lease waits
and reader teardown. Totals survive foreground runtime refresh and are local to
the process, not persistent file-wide counters. Reading diagnostics performs
normal read admission and may itself require a proof on a capacity-limited tip.
The same object reports `mutation_admission_count`, `mutation_admission_ns`,
`mutation_admission_max_ns`, and `mutation_admission_log2_ns`. These measure
successful mutation admission with a positive busy timeout, before the mutation
body runs, including queueing, retries, and proof work. Resuming an operation
after it suspends admission (for example, during inference) records another
admission; these are not counts of unique exported calls. Zero-timeout calls keep
their existing fast path and are not sampled. Reads and diagnostic calls are
excluded. Histogram bucket `i` covers `[2^i, 2^(i+1)-1]` nanoseconds (bucket zero
also includes zero; bucket 63 ends at `UINT64_MAX`), so percentile estimates are
ranges rather than exact timings. A successfully admitted mutation can still
fail later in its body; these counters do not assert mutation success.

`foreground_lease` and `maintenance_lease` time the cross-process writer lease
for exported calls and for background publication, replay and reclamation:
`acquisitions` split into `uncontended`, `queued` (waited in the FIFO) and
`handoffs` (passed directly from another thread of this process); `busy` and
`busy_wait_ns` for refusals at the deadline; `wait_ns`, `wait_max_ns` and
`wait_log2_ns` from the start of acquisition to holding the lease; and `holds`,
`hold_ns`, `hold_max_ns` and `hold_log2_ns` from acquisition to release or
handoff. `gate_wait_ns` and `gate_wait_max_ns` measure time exported calls spent
queued behind other threads of the same process before that.

After an external commit or atomic file replacement, the shared owner reopens
its cached runtime before the next operation. An in-process handoff between
compatible connections reuses the live runtime. Streaming SQL cursors retain the
runtime and immutable pages they originally pinned; retiring that runtime
releases caches without flushing them over a newer generation. Read-only
connections observe new commits at operation boundaries. Background enrichment and index builds capture one table at a time under the
file gate, then compute outside it. Generated artifacts, private staging, and progress writes reacquire the
kernel writer lease and publish through the current namespace. Source digests,
document incarnations, catalog identity, and lease tenure fence acceptance.
Index file publications may adopt a newer primary checkpoint only while their
immutable index inputs and inode remain unchanged; changes to those inputs
cancel the prepared work. A bounded owner cache retains only
pure embedding results with matching model revision, credentials, task, input and
dimensions, allowing retries without publishing stale artifacts. Native capture
runtimes use inode-fenced immutable inputs and release them before reclamation.
TTL retains its short publication fence. Reclamation scans and copies outside
the gate and validates before adoption. Foreground refresh defers allocator
conversion, reclamation, and historical index backfill to that owner. Lease-scoped publication
fences new read pins until page reuse and checkpoint publication finish; temporary
lock contention reports `ANTFLY_BUSY` and SQLSTATE `55P03`.

After a native writer publishes to a revision-4 Lite file, its last clean close
lets an in-flight allocator proof finish and publishes a checked certificate
when the inode and checkpoints still match. It does not cancel and restart that
walk. If no proof started, close may bootstrap a file of at most 4 MiB; larger
files and legacy revision-3 files do not start a shutdown proof. A failed or
canceled walk is never restarted at close. Close can wait for an existing proof,
but never launches a second large scan. The walk and reader teardown run outside
both publication locks. Subsequent processes inherit a valid certificate before opening index
sources. Owners that make no publications require no new proof at close.
Queued replay and storage maintenance recheck shutdown after acquiring the
owner gate. A historical proof attempt does not keep queued maintenance alive.

Before admitting a mutation, native writers with a nonempty unverified free pool
complete or join the detached allocator proof. Admission releases the owner gate
and path lease while waiting, then refreshes and revalidates the current tip.
Before using a verified pool, admission also waits for an active proof to finish
closing its reader fence. An uncertain publication returns `OutcomeUnknown`
before starting a proof, or before adopting one if the outcome became uncertain
during the scan. Admission never rescans an unchanged uncertain checkpoint.
This applies without a storage limit: a large request must not append its whole
volume while a completed proof waits for the same gate. Empty unbounded pools
retain append-first admission, pure queries do not demand reuse proof, and
verified pools require no graph walk. Bounded owners also retain their capacity
admission and proof-reader fence.

Storage intent is separate from API locking. Materialized SQL compiles its
schema-independent statement once before admission, then reuses that plan for
execution. Handle registry references are pinned before preparation, so close
waits for accepted requests and their allocation refunds. Preparation charges
actual live allocator bytes to a shared 256 MiB cap on the canonical path gate
(or the root handle for directory storage). This includes plans waiting for the
writer gate and survives serving-runtime replacement. Small requests can still
prepare concurrently; a request that exceeds shared headroom reports SQLSTATE
`53200` and releases its partial allocations. Refunds admit subsequent requests;
errors inside a transaction retain the usual failed-transaction semantics.
Plan teardown runs outside the API/path gates while registry pins protect its
shared admission owner. SELECT and nonexecuting EXPLAIN retain exclusive session access
without demanding allocator verification. Streaming cursors accept SELECT only;
describe and session creation also use read-only storage intent. DML, DDL, and
COMMIT request mutation admission. EXPLAIN ANALYZE accepts read-only SELECT
only; mutating plans are rejected without allocator admission.

Pending append-only proof lineage survives reopening an identical unchecked
generation on the same inode. This does not enable reuse early: the original
fenced proof must complete before foreground writes can reuse pages. Foreign
publication and inode replacement still invalidate inheritance.

Directory marker sweep progress belongs to the connection owner and survives
foreground runtime replacement, including turns when allocator verification is
busy. Each turn still examines at most 64 directory entries and preserves locked
live markers. The focused regression set is:

```sh
cd zig
zig build capi-test -Dembedded-only=true \
  -Dtest-filter='capi native short lived writers' \
  -Dtest-filter='capi native unbounded writer admits reusable pool' \
  -Dtest-filter='capi native marker sweep' \
  -Dtest-filter='capi native allocator proof survives close' \
  -Dtest-filter='capi native close bounds proof work'
```

Entity curation commits policy to the destination namespace before returning.
`antfly_db_resolver_curation_json` and `antfly_db_render_resolver_key_json`
read that committed policy immediately, even while source projections and graph
artifacts are catching up. Key rendering reads only the relevant alias component
and normalized text suppression record. Its response includes
`namespace_curation_table_id` and `namespace_curation_generation`, which together
identify the observed policy incarnation and revision. `config_generation`
retains its existing resolver-generation meaning. A curation `wait` releases
writer admission while observing the captured sources and destination; `applied`
requires their policy projection and resolution/promotion replay to complete.

Entity mutation and proposal-decision responses report cascaded keys and their
`release` or `suppress` dispositions in `namespaces[].absorbed`, once per
namespace. Match a consumer summary in `results` to its outcome using
`key_template`. Consumer summaries contain replay progress; they do not repeat
absorbed keys. Direct edit retries report empty absorbed lists when there is no
new cascade; already-decided proposal retries return their receipt and progress.

For example, collect the unique keys affected across matching namespaces:

```python
response = db.curate_entity(
    "default", "concept/note", {"action": "suppress", "absorbed": "suppress"}
)
absorbed_keys = sorted({
    item["key"]
    for namespace in response.get("namespaces", [])
    for item in namespace["absorbed"]
})
```

This follows SQLite's separation of connection lifetime from writer ownership;
it does not claim SQLite WAL concurrency or change Antfly SQL's existing
READ COMMITTED transaction semantics. Low-level storage owners used by the
standalone CLI/server retain their exclusive owner contract; a connection waits
for an active owner at operation time, not at open time.

Every thread that calls into `libantfly` needs at least
`ANTFLY_MIN_THREAD_STACK_SIZE` (8 MiB) of native stack. The storage engine
keeps sizable buffers on the stack: release builds peak around 2 MiB and
debug builds use more, and a smaller stack crashes inside the engine rather
than returning an error. 8 MiB is the Linux and macOS main-thread default,
but secondary threads are often smaller: macOS pthreads default to 512 KiB
and Rust `std` threads to 2 MiB. How each binding meets the minimum:

| Binding | How it gets the minimum |
|---|---|
| Go | cgo calls run on OS threads that inherit the 8 MiB main-thread stack |
| Python | CPython threads use 8 MiB (Linux) or 16 MiB (macOS) |
| Rust | caller's responsibility; spawn threads with `antfly_embedded::MIN_THREAD_STACK_SIZE` |
| TypeScript | configures koffi's call stacks to 8 MiB before loading the library |
| C | size threads with `pthread_attr_setstacksize(&attr, ANTFLY_MIN_THREAD_STACK_SIZE)` |

The Rust binding's tests run at exactly the minimum, so stack growth in the
engine fails them.

Handles must not be carried across `fork()`: close them before forking or
open new ones in the child. The library may run background enrichment and
maintenance work on its own threads for non-hosted handles; hosted handles
leave that work to explicit run-until-idle calls.

## Lite File Operations

The `antfly_lite_*` functions are not a separate Lite ABI. Besides the open
shortcuts, they cover only operations on the `.aflite` format itself:

- Integrity checks (`antfly_lite_check_json`), including path-level checks for
  files that may not open (`antfly_lite_check_file_json`).
- Physical stable snapshots of the file (`antfly_lite_copy_stable_snapshot_json`,
  `antfly_lite_copy_stable_snapshot_file_json`).
- Compaction and vacuum of the file (`antfly_lite_compact_json`,
  `antfly_lite_vacuum_json`).

Everything else, including status, backup, import, restore, drains, and
generated-enrichment replay, is storage-neutral and named `antfly_db_*` or
`antfly_*`.

### Catalog ownership after standalone adoption

An embedded Lite file adopted by standalone retains its server-owned catalog
across physical snapshots and file moves. Embedded document reads, writes and
search remain available. Schema, index, enrichment, resolver, range and table
changes, backup import and SQL DDL return `ANTFLY_UNSUPPORTED` with an
ownership diagnostic (SQLSTATE `0A000` for SQL). Make definition changes through
`antfly standalone` and `/db/v1`; embedded clients do not synchronize a competing
catalog back into server metadata. The native Zig embedded facade enforces the
same rule.

## Testing Expectations

C ABI changes should have coverage for:

- Header/library size agreement for options structs.
- Prefix-compatible options parsing.
- Unknown flag and non-zero reserved-field rejection.
- Generic directory open, Lite open, create, read-only reopen, and write
  rejection.
- Physical read-only behavior for persistent backends.
- Binding smoke tests that compile against the installed public header.
- Every new export that takes a handle must enter through `enterHandle` with
  the right access class, and a binding test should run it concurrently with
  writes (see `go/pkg/embedded/concurrency_cgo_test.go`).

## Database SQL

ABI 3 makes SQL database-scoped: `antfly_db_sql_json(db, request, out)` resolves
tables from a durable catalog. `antfly_db_create_table_json`, `drop_table`,
`list_tables_json`, and SQL CREATE/DROP TABLE manage independent table
namespaces. Tables own their schemas, indexes, enrichment configuration, and
document identities. Dropped IDs are never reused. The root document API
addresses the catalog's `default` table; quote it as `"default"` in SQL.

`antfly_db_open_table` returns a handle accepted by the document, schema,
index, enrichment, graph, and search APIs. Table handles share the owning
database's API fence and never own the file runtime. Close them with
`antfly_db_close` before dropping their table. Closing the database drains
entered calls, invalidates its table handles, and releases all sessions and
cursors. Database SQL/catalog/session operations require the database handle.

Portable `.afb` archives cover ordinary tables, including the live table
catalog, schemas, documents, index and enrichment definitions, stored
artifacts, and UNIQUE/FK constraint state. Export and import require the
database handle. Import requires an empty database without open table handles,
SQL sessions, or cursors. Restore builds every table in an unpublished
file or directory generation before atomically publishing the whole database.
Table IDs and the next-ID counter survive restoration; dropped namespaces
are excluded. A SHA-256 digest covers the complete database archive.

To encrypt the logical database backup with a separate recovery key, call
`antfly_db_backup_encrypted_file` on the database handle. The exporter streams
the primary rows and catalog through the archive cipher while it holds the
same read fences as a plain export. The destination must be a new `.afe` file.
An optional `tables` array includes the default table and the named selections.

Import the result with `antfly_db_import_encrypted_file` on an empty mounted
database. For an inventory-selected generation use
`antfly_db_import_encrypted_file_pinned` with the same arguments and a
final `antfly_slice` containing 64 ASCII hex digits. The SHA-256 covers
the complete AFE ciphertext including the envelope. The reader computes
it while authenticating the stream. A malformed pin or digest mismatch
returns an invalid argument and leaves the destination unpublished.

The importer authenticates each AFE frame as it copies records into
an unpublished destination generation under the destination's own storage
policy. It validates the table catalog, record ordering, inner digest,
authenticated end frame and physical EOF before activating restored schemas,
rebuilding indexes or running enrichments. The complete generation is then
published atomically. The streaming
reader holds one 256 KiB frame and one write batch, plus the current record
and catalog. Pass NULL or an empty staging path for streaming-only restore.
Older native libraries use the supplied staging directory for
plaintext scratch. Supply a protected directory when supporting those versions.

For managed named tables, configure the directory handle with
`antfly_db_set_protected_table_authority` before encrypted export or import.
Their backup payload carries an encrypted native snapshot for each selected
managed child. It preserves that child's file identity, scoped field envelope,
schema, public indexes and access policy. Restore requires the matching signing
secret, the historical file and field wrapping keys, and current principal
and catalog revisions. A plaintext backup selecting a managed table fails.
[Managed named-table backup and recovery](ENCRYPTION.md#named-managed-tables-in-an-embedded-directory)

The authority can set `document_limits` for point reads on named managed
documents. Both limits are local to the open handle and default to
268,435,456 bytes, their maximum. `memory_bytes` must be positive. It covers
the primary result, document parsing, projection, decryption and the
returned JSON buffer. It excludes the host buffers, grant verification,
the storage cache and the key provider. `decryption_bytes` covers the
selected plaintext and the largest decoded envelope, including its salt
and authentication tag. Set it to zero to permit only public output.
An authorized read over either limit fails with
`ProtectedReadLimitExceeded`. A denied grant still fails before data access.

For a named relational table, `antfly_db_protected_select_json` reads
only public columns. Use `antfly_db_protected_select_decrypted_json`
to query private columns with a current signed read and decrypt proof.
Both functions take the directory handle, table name, proof, read-only SQL,
a JSON array of positional parameters and an output buffer. The proof's
column projection applies to expressions and filters as well as output.
The result uses the SQL JSON envelope, with `bytea` cells represented as
PostgreSQL hex text. Treat the entire result as plaintext and release it
with `antfly_buffer_free_zero`. On error the output buffer stays empty.
Request a new proof after advancing the authorization revision or catalog
epoch, including on the restored handle.

Both entry points accept `EXPLAIN` and `EXPLAIN ANALYZE` for an
eligible SELECT. Use `EXPLAIN (ANALYZE, FORMAT JSON, COSTS OFF)`
to inspect the [physical work counters](ENCRYPTION.md#how-managed-queries-select-and-decrypt-values).
The first cell of the response contains the JSON plan as text. Execution
drains the SELECT under the same read, spill and memory limits. Only
the single plan row counts toward the output limit. A read grant still
cannot bind an ungranted protected column, even for a plan without
`ANALYZE`. Locks, sequence operations and writes are unavailable.

The trusted authority can supply an optional `sql_limits` object. The
following example permits up to 1,024 output rows per embedded SELECT.
The host creates the private scratch directory on an encrypted volume.

```json
{
  "sql_limits": {
    "memory_bytes": 33554432,
    "result_rows": 1024,
    "owner_pages": 4096,
    "records": 1000000,
    "encrypted_spill": {
      "directory": "/srv/antfly/query-scratch",
      "max_bytes": 134217728
    }
  }
}
```

Omit `encrypted_spill` to keep execution in memory. If enabled, the
directory must be absolute and already exist when spill starts. Each
statement owns a private directory, authenticated scratch files and a
byte quota. A missing directory or exhausted quota cannot select a
plaintext fallback. The authority is process-local. Set these limits
again when opening a restored copy.

| Limit | Default | Maximum |
| --- | ---: | ---: |
| `memory_bytes` | 268,435,456 | 268,435,456 |
| `result_rows` | 128 | 4,096 |
| `owner_pages` | 65,536 | 65,536 |
| `records` | 20,000,000 | 20,000,000 |
| `encrypted_spill.max_bytes` | Required with directory | 2⁶³ − 1 |

All counts must be positive. Physical page and record limits cover all
aliases, including misses, public scoring and hydration. A sparse or
ranked lookup charges every primary key dispatched to storage, including
an undelivered suffix or a retried batch. Wide private values can therefore
cost more than one probe per result. After a short page the reader reduces
its next batch to limit repeated work. The C entry
points charge parameter decoding, compilation, execution and result
encoding to the same memory allowance. Keep space for the reply even
when an intermediate join can spill. The budget excludes the caller's
input buffers, the storage cache and memory owned by the host language.
Grant changes can stop a query before or after serialization.

To check which keys a recovered managed table still needs, call
`antfly_db_protected_key_dependencies` or the Python method
`table.key_dependencies(operator_secret=secret)`. The owner reopens the
active file and field key envelopes with the mounted providers and returns
`file_wrapping_key_id`, `field_wrapping_key_id`, `file_id`, `policy_id` and
five cipher requirements for the authenticated generation. The page cipher
is `file_cipher`.

The native JSON response includes a `key_dependencies` object. In Python
pass `include_descriptors=True` to require it. The default Python result
keeps the original nine fields. The object identifies the table kind
(`document` or `relational`) and `primary_binding`. Its `file` and `field`
descriptors identify the scoped file key and field key for that file ID.
The same locked read computes `file_envelope_sha256` and
`field_envelope_sha256` over the authenticated encoded envelopes.
Both are lowercase hexadecimal SHA-256 digests inside `key_dependencies`.
Compare them across maintenance steps to detect a rewrap even if the
wrapping key IDs return to their original values.
A native library without this information cannot satisfy the opt-in call.

The Lite key envelope uses `file_envelope_cipher`. Its nested record
binds the key to the managed table and uses `file_scope_cipher`.
The field key record uses `field_envelope_cipher`. Rewrapping can
change the key records independently of the page cipher. The managed
field format requires AES-256-GCM for values (`field_value_cipher`).
This is a format dependency, so it applies to
empty tables too. The call does not scan individual values.
Keep this evidence with the digest and version of the archive used in the
recovery drill. A separately retained copy or predecessor file has its own
key dependencies.

`antfly_db_protected_inventory_files` authenticates the recorded predecessor
history and compares the writer's catalog with local directory entries for
one protected table. Use the writable directory root and supply its
operator secret. The JSON response contains
`table_id` and `file_generations`. Each entry has a `version` (null for
the original filename, or the 32-character lowercase hexadecimal suffix),
a `role` (`active`, `retired`, `pending`, `cancelled` or `untracked`), and a
`presence` (`file`, `missing` or `unexpected_type`). Release the buffer
with `antfly_buffer_free`. Python exposes the same report as
`table.file_inventory(operator_secret=secret)`.

Use `antfly_db_protected_verify_retired_file` with the writer root and
operator secret to authenticate a recorded predecessor. Pass the inventory
suffix or an empty slice for the original filename. The owner checks the
file ID, cipher and both wrapping keys, and compares the authenticated file
envelope with its cutover digest when present. Verification also walks
the committed Lite image. Python exposes this as
`table.verify_retired_file(version, operator_secret=secret)`, where
`version=None` selects the original file.

`antfly_db_protected_retired_key_dependencies` takes the same arguments
and a final `antfly_buffer *out_json`. Inventory authenticates the file
and its key identities without walking every page. It returns
the same descriptor schema as `antfly_db_protected_key_dependencies` for
that exact retained file. Free the result with `antfly_buffer_free`. Use
`table.retired_key_dependencies(version, operator_secret=secret)` in Python.
Both historical wrapping keys are required. A missing or reclaimed
generation cannot supply a descriptor. An envelope rewrap can preserve
the file ID, so keep the inventory suffix with the report.

`antfly_db_protected_reclaim_retired_file` removes one idle, recorded
predecessor. Supply the same suffix, operator secret and the raw 32-byte
file envelope digest recorded at cutover. Only a cancelled file rewrap
accepts an empty digest. That case authenticates the recorded wrappers
and the reservation fence in the staged file. It returns a JSON boolean.
`true` means the file was removed. `false` means the recorded path was
already absent and its directory has been synced. Release the response
with `antfly_buffer_free`. Python exposes
`table.reclaim_retired_file(version, envelope_sha256=digest, operator_secret=secret)`.

Use `antfly_db_protected_retired_file` for timed predecessor operations.
Pass the same table and secret, a JSON request up to 1,024 bytes and
`antfly_buffer *out_json`. Required fields are `action`, `version` and
`timeout_ms` (a positive unsigned 32-bit integer). Set `version` to null
for the original file, otherwise supply its nonzero 32-character lowercase
hex suffix. Each action shares the checks of its individual API.

| Action | Extra request fields | JSON result |
| --- | --- | --- |
| `verify` | None | `true` after the integrity check |
| `dependencies` | None | Key dependency descriptors |
| `reclaim` | `envelope_sha256` as 64 lowercase hex digits, omitted for a cancelled rewrap | Whether removal occurred |

Free the response with `antfly_buffer_free`. Once removal begins, the
owner completes unlink and directory sync together. After a lost reply,
check the generation inventory and retry the same authorized request.

`antfly_db_protected_rewrap_key` takes a JSON request with `scope` set to
`file` or `field` and a staged `key_id`. Retry a pending file rewrap with
the same key ID after reopening the directory. Use optional `cancel: true`
for file scope before catalog cutover. If a staged successor exists, the
catalog records it as cancelled for authenticated reclamation. The response
is a JSON boolean. `true` means the request completed a rotation or
cancellation. `false` means the wrapping key is already active or there is
no reservation to cancel. Release the response with `antfly_buffer_free`.
An optional positive `timeout_ms` has the same range as the timed
predecessor API. It covers a single call. A provider, system call or
catalog commit already in progress can finish after the deadline.

For staged file rewrap, also supply a fresh nonzero `operation_id`
(32 lowercase hex digits). Keep it and `key_id` unchanged. The optional
positive unsigned 64-bit `max_file_bytes` caps the successor image during
staging, verification and publication. It excludes the source file.

1. Send `stage_only: true` to reserve and verify a private image. Read
   `file_rewrap` in the protected table policy. Check its `operation_id`
   and encode the byte arrays `successor.version` and
   `verified_envelope_sha256` as lowercase hex.
2. Send the same request with a `verified_successor` object containing
   these two strings under `version` and `file_envelope_sha256`. The
   owner must reopen the exact image and authenticate it again.
3. To publish, set `stage_only` to false and retain the verified object.
   A lost success reply can be retried. A completed retry returns `false`
   only for the matching authenticated publication.
4. To cancel before publication, use `cancel: true` with the operation
   ID and omit the stage, receipt and file-size options. A retained
   candidate is recorded for separate reclamation.

A new stage, a repeated stage and successful cold verification each return
`true`. Missing sealed files, stale receipts and attempts to adopt a staged
operation through a one-shot call fail. Field rewrap commits atomically.

`antfly_db_protected_migrate_plaintext` imports a closed, single-table
plaintext Lite image or portable `.afb` export into a new protected table
on a writable directory root. Supply the operator secret, the protected
create schema, source path and trusted hexadecimal SHA-256 digest of
the file (64 characters).
The response contains `rows`, `resumed_rows`, `source_sha256` and `file_id`.
The resumed count gives the number of rows in the encrypted checkpoint
used by the successful copy attempt. A fresh copy returns zero. Free it with
`antfly_buffer_free`. The operation holds the exclusive root guard.
If the result is uncertain, reopen the root and check the table policy
and key dependencies before retrying. The original file remains intact.

`antfly_db_protected_stage_plaintext` takes the same arguments and returns
the same receipt, leaving the candidate hidden. Repeat the stage call
to recheck the pending copy. Call `antfly_db_protected_migrate_plaintext`
with the original schema and digest to publish. Once staging has committed,
recovery needs the digest and both wrapping keys. The source path argument
must be nonempty but the source file may be offline.

For resumable work use `antfly_db_protected_stage_plaintext_page` with
the same inputs plus a JSON window. Choose a fresh nonzero 32-character
lowercase hexadecimal `operation_id` for the job. Keep `max_rows` between
1 and 256 and start with `after_rows` set to zero. Save the last acknowledged
`rows` as the next offset. Retry the same window on a lost reply. A true
`verified` in the response means the candidate passed the complete source
comparison. A page does not publish the table.

An optional `copy_limits` object can set `timeout_ms` (1 through 4,294,967,295)
and `max_batch_bytes` (1 through 2,097,152). The latter covers pending keys
and encoded records. One record must fit. These per-call limits can change
on retry. They do not change the identity of a batch. Field rotation
accepts the same object for copy and verification work. Cancellation
accepts only `timeout_ms`. If the signed cancellation is durable and file
verification runs out of time, `cleanup` is `deferred`. Retry cancellation
with the same operation ID, source and wrapping keys to finish cleanup.

`antfly_db_protected_pending_migrations` takes the operator secret and
an output buffer. It returns a JSON array of authenticated catalog
reservations ordered by table ID. Each item contains `state`, `table`, `table_id`,
`rows`, `source_sha256`, `file_sha256`, `file_id` and `stage_id`. The last two
fields each contain 32 lowercase hexadecimal characters. The candidate file
has a `file_id`. The recovery worker uses `stage_id` to track its private
staging directory across retries and confirm cleanup after cancellation.
A bounded conversion includes its `operation_id`. A one-shot import uses
a null operation ID.

To resume a verified reservation without a source path, call
`antfly_db_protected_finish_plaintext` with the table name, operator secret,
original schema and a request containing the approved `table_id`, `rows`,
`file_id`, `stage_id`, `operation_id`, `source_sha256` and `file_sha256`.
Set `publish` to false for a cold check or true to verify again and publish.
An optional positive `timeout_ms` limits this call. The operation can only
finish the specified reservation. After an uncertain publication, check
the active file identity and the pending inventory before retrying.

While `state` is `copying`, `rows` is zero and `file_sha256` is null.
Repeat `antfly_db_protected_stage_plaintext` with the original source
available to resume the copy. Only `verified` candidates support publication
with the source offline. Discovery authenticates the catalog without
opening the candidates. For each name use
`antfly_db_protected_inventory_files` and
`antfly_db_protected_key_dependencies` to check the pending copy and
its providers. Treat a failed check as an unresolved key dependency.
Release each response with `antfly_buffer_free`.

To abandon a partial conversion, call `antfly_db_protected_cancel_plaintext_copy`
on the writable directory root. Pass the reserved table name, operator
secret and exact 32-character hexadecimal `file_id` from discovery. Only
`copying` and `cancelling` jobs are eligible. The first call verifies the
staged enrollment and persists `cancelling` before removing the partial
file. After interruption, reopen the root and repeat with the same ID
if the job remains. A successful call releases the name. The call never
opens the source and cannot cancel a verified or published table.
[Offline field conversion](ENCRYPTION.md#converting-a-plaintext-lite-table)

`antfly_db_protected_rekey_field` advances a managed field data-key replacement
for one named table on a writable directory root. Supply the operator secret
and a JSON object with `operation_id` and `expected_file_id` (32 hexadecimal
characters each), `file_key_id` and `field_key_id`. Optional `max_rows` is
1–256 and defaults to 128. The response contains `rows_copied`, `complete`,
`cancelled` and the currently published `file_id`. Release its buffer with
`antfly_buffer_free`. Retry the same operation after reopening and configuring
the authority. Set `cancel` to true to release the source before publication.
If the request cancels a recorded reservation, the response includes
`cleanup` with `removed`, `absent` or `deferred`. A deferred cleanup
leaves the reservation in the authenticated file inventory. Repeat the
original cancellation request when the keys and file leases are available.
[Managed field data-key replacement](ENCRYPTION.md#replacing-the-managed-field-data-key)

The embedded database archive and the single-table Lite CLI archive use
different payload formats. Use the embedded import for a database archive.
The `antfly backup verify` command authenticates either envelope. An AWS
KMS keyring requires access to its KMS endpoint for verification.
[AWS KMS keyring](ENCRYPTION.md#using-an-aws-kms-wrapping-key)

```python
with af.open("source.aflite", file_keyring="writer.json") as source:
    source.backup_to_file("all-tables.afe", keyring="archive.json")
with af.create("recovered.aflite", file_keyring="destination.json") as target:
    target.import_encrypted_file("all-tables.afe", keyring="archive.json")
```

| Binding | Export | Import into an empty database |
| --- | --- | --- |
| Go | `db.BackupEncryptedFile(path, keyring, optionsJSON)` | `db.ImportEncryptedFile(path, keyring, "")` |
| Rust | `db.backup_encrypted_file(path, keyring, options_json)` | `db.import_encrypted_file(path, keyring, "")` |
| Node | `db.backupEncryptedFile(path, keyring, { tables })` | `db.importEncryptedFile(path, keyring)` |

Embedded SQL catalog DDL uses the shared schema translator and native schema
publication. `CREATE [UNIQUE] INDEX [IF NOT EXISTS] name ON table (...)`
supports expression keys, direction/null ordering, INCLUDE columns and partial
WHERE predicates. `DROP INDEX [IF EXISTS] name [ON table]` removes the index
and its paired SQL uniqueness constraint. Without ON, the name must identify
one table; ambiguity returns SQLSTATE 42725. DDL runs outside explicit
transactions. Declaration changes increment the schema version through a
compare-and-swap and return a receipt with the native build/validation state.
`ALTER TABLE ... VALIDATE CONSTRAINT ...` retries failed coverage through the
native guarded retry protocol without changing the schema version. Constraint
activation uses the same bounded, guarded worker as the server. UNIQUE removal
fences and drains the native claims with durable retirement checkpoints;
interrupted retirement resumes before the next embedded operation. Foreign keys
that own a retiring UNIQUE generation prevent admission; another equivalent
UNIQUE can be dropped if it is not the selected foreign-key target. A pending
receipt means the operation was durably admitted; inspect the schema and native
status rather than replaying it.

CHECK expressions also accept typed `IN` and `NOT IN` membership lists,
including NULL items and other supported scalar expressions. Membership uses
SQL three-valued logic and stops at the first match. SQL queries support
`strpos(text, substring)`, returning the first one-based Unicode character
position, zero for no match, and NULL when either argument is NULL.
`LIKE` and `ILIKE`, including their negations, accept `ESCAPE` with a single
Unicode character or an empty string to disable escaping. The default escape
is backslash. Escape expressions can be parameters; NULL produces UNKNOWN.

Partial-index predicates accept boolean columns, `NOT`, `IS [NOT] TRUE/FALSE`,
and conjunctions of typed column/literal comparisons and NULL tests. Boolean
shorthand shares the native equality predicates used by explicit comparisons.
Negated truth tests retain NULL rows through native null-safe distinctness;
`NOT flag` excludes NULL rows, while `flag IS NOT TRUE` includes them. Predicates
that require a disjunction remain unsupported by the native conjunction format.

Index creation advances bounded native build pages before reporting readiness.
Large builds can return pending and resume through Lite maintenance or an
explicit `run_until_idle`, which drains relational indexes as well as search
indexes. MATCH PARTIAL FK publication requires ready parent support indexes;
a readiness deadline expires before any FK publication decision is admitted.
Admission builds only the selected witness indexes; unrelated builds and
reclamation do not consume its deadline. Lite background maintenance advances
one table per turn, including one relational index page, and releases the writer lease between
turns, retaining pending work for subsequent turns.

Detached maintenance primary transactions and index publications join the fair
writer queue. They adopt the latest primary checkpoint when the namespace
and catalog remain unchanged, so unrelated foreground commits do not force a
retry. Immutable index publication additionally checks its physical inputs;
changed index inputs cancel that work while primary transactions can still
persist completed replay progress against the latest checkpoint. Inference
and segment construction run outside the writer gate; file replacement
cancels stale publication. Reclamation continues to yield on contention.

Replay-producing maintenance delivers its prepared effects to the current
coordinator under that writer lease. It validates captured documents and
artifact keys, reserves the replay sequence on the live runtime, and advances
the detached replay watermark after a successful commit. Resolver primary
effects and their replay record commit together; derived projection work runs
outside the owner gate. Resolver publication also validates the inputs read
during computation, including absent keys and scanned candidate ranges, and
rejects changes to resolver configurations. Mixed full and graph-only resolver
phases share one publication admission and input validation, preserving their
separate replay hints without invalidating themselves between commits.
Unrelated keys remain publishable.

`antfly_db_pending_work_stats_json` includes `index_replay_debt` per namespace:
each index reports its `applied_sequence`, `target_sequence`, and
`catch_up_required`. Their sequence difference measures replay lag, rather
than elapsed time or a count of documents. Lite connections also expose
`background_publications` with owner-lifetime `attempts`, `refused` admission
counts (including publication errors and source/fence rejection), and successful
checkpoint `rebased` counts. `generated_attempts` / `generated_refused` cover
generated-result commits and store acquisition, including source validation
(one refusal per acquired store lease). `replay_attempts` / `replay_refused`
cover detached replay-producing publication. All these paths contribute to
the total `attempts` / `refused` counts. These totals survive foreground runtime refreshes and reset on closing
the last compatible connection. Root results include per-table debt in `tables`.

Failed UNIQUE coverage admits constraint-checked UPDATE/DELETE repairs under
the exact native activation checkpoint, including SQL transactions with cascades and multiple repair targets.
Repair admission follows the complete mutation closure, including failed tables
first reached by CASCADE or SET NULL. Read-only FK parents retain their coverage
requirements, and every cascaded postimage still obeys its declared constraints.
Every repair target retains its failed native checkpoint guard; other participants
still require completed UNIQUE coverage. After repairing the rows, VALIDATE
CONSTRAINT resumes historical coverage. FK activation waits for parent UNIQUE
coverage without blocking reads or parent repairs.
FK-bearing CREATE TABLE and ALTER TABLE ADD/DROP CONSTRAINT publish accepted
child generations at each parent before installing the child schema. DROP TABLE
retires its outgoing FK generations before removing the namespace. These native
owner transitions share a durable root publication plan; reopen or the next API
call completes an interrupted plan before admitting more work. Recreating a
table registers its fresh identity and FK generations rather than reusing old
references or parent admission state.

`antfly_search('table', request [, candidate_limit])` is a SQL relation. The
table name is a literal so preparation can derive its columns; request is text
or a text parameter containing the same public query JSON used by search_json.
Plain query text uses the full-text query-string parser. JSON supports named
indexes, filters, highlights, explicit dense/sparse embeddings, configured
semantic embedders and hybrid fusion. The optional candidate limit overrides
the JSON limit (1–10000), and may be written as `limit => 50`. SQL LIMIT applies
after joins and filters; it does not expand the search candidate window.

The relation exposes the declared table columns plus `_id`, nullable `score`
and nullable JSON `_highlights`. `score` and `_highlights` are reserved in a
search relation; conflicting declarations are rejected. All participating
native tables are fenced together while search hits are ranked/hydrated and
other scans capture snapshots. Cursors retain this statement view across
fetches. Embedding resolution happens before capture. SQL search rejects
uncommitted writes to the searched table because native indexes cannot rank
staged rows; commit those writes first. Other session postimages remain
available to ordinary table scans.
Relational hits are hydrated from the retained native typed-row snapshot,
preserving SQL NULL separately from JSON null. Document hydration preserves
JSON number tokens, including decimals and integers beyond float precision.

```sql
SELECT t.id, s._id, s.score
FROM antfly_search('history_items', $1, 50) s
JOIN threads t ON t.id = s.thread_id
WHERE t.project_id = $2 AND NOT t.archived
ORDER BY s.score DESC, s._id
LIMIT 20;
```

SQL requests contain `statement`, positional `parameters`, a materialized
result `limit` (default 128, maximum 4096), and optional `session_id`.
Sessions are independent connection contexts created by `sql_session_open`.
BEGIN defaults to READ COMMITTED. COMMIT, ROLLBACK, SAVEPOINT, ROLLBACK TO,
and RELEASE are supported; stronger isolation and transactional DDL are
rejected. Statements read a pinned native snapshot plus their session's staged
postimages. Session writes remain private until COMMIT, which prepares native
version predicates and relational integrity commands across all affected
tables. Cross-table joins and foreign keys use the same native catalog.
Closing a session abandons staged writes. Failed transactions reject further
data statements until ROLLBACK or ROLLBACK TO an existing savepoint.

The root namespace persists the native transaction's durable decision.
Interrupted preparation is aborted on recovery; decided commits finish
participant intent resolution without replaying SQL. A committed-pending
outcome remains committed. An unknown decision returns SQLSTATE 40003 and a
transaction receipt; do not replay it. Close and reopen the database to
recover/reconcile that receipt.

An INSERT, UPDATE, DELETE, COMMIT or `antfly_db_batch*` call ends in exactly
one of three ways. Each is assigned at the commit boundary that knows it, from
storage state rather than from an error's name:

- **Applied.** Success, possibly with `mutation_outcome` `committed_pending` or
  `committed_repair_required`. Once a batch's primary write is durable, or a
  COMMIT's coordinator decision reads back as committed, any later failure is
  reported this way. Batch exports return `ANTFLY_STALLED` with a "committed; do
  not retry" detail. A batch response that fails to encode after commit is
  reported the same way.
- **Not applied.** The failure happened before the decision: before the primary
  write (autocommit and batches), before `commitTransaction`, or with the
  decision still pending and no checkpoint publication in flight (it is then
  aborted, so recovery can never commit it). Specific diagnostics keep their
  codes (40001 conflicts, 55P03 locks, 57014 cancellation, constraint codes).
  Contention and backpressure become 55P03 (`ANTFLY_BUSY`), storage exhaustion
  53100, and any other cause 58000 ("not applied; safe to retry"). None
  carries a transaction receipt.
- **Unknown.** The checkpoint publication that would make the decision durable
  failed or was cancelled part-way (40003, `ANTFLY_OUTCOME_UNKNOWN`). On
  directory (LSM) handles, any failure after the WAL append was attempted or
  the memtable was published is also unknown: the record may be durable, and a
  later flush, rotation or manifest step can fail after the write is visible.
  COMMIT and
  coordinated autocommit include the `transaction_id` receipt; reconcile it and
  do not replay. Plain autocommit and batch calls return an outcome receipt
  instead (below).

### Outcome receipts

When an autocommit SQL write or `antfly_db_batch*` returns
`ANTFLY_OUTCOME_UNKNOWN`, call `antfly_last_error_outcome_receipt` on the same
thread before any other Antfly call. SQL error bodies also carry it as
`"outcome_receipt"`. Later, `antfly_db_outcome_receipt_status` on any handle for
the same database answers `ANTFLY_OUTCOME_RECEIPT_APPLIED` or
`ANTFLY_OUTCOME_RECEIPT_NOT_APPLIED`, or returns `ANTFLY_STALLED` while the
uncertain commit is not reconciled:

- Lite connections reconcile on their next call; the status query itself enters
  the connection, so retrying it settles.
- Directory (LSM) databases settle only after the handle that issued the receipt
  is closed and the database reopened (a durable WAL record may still be
  unpublished). A clean close checkpoints and resets the WAL, so such a record
  then resolves as not applied; after a crash, replay may apply it.

How it works: each database handle owns a writer (a random id and a call
sequence). Every tracked write commits the internal marker
`writer -> sequence` atomically with its primary write. After an unknown
outcome the handle retires that writer, so its marker never moves again;
equal means applied, lower or absent means not applied. A SQL write to a named
table commits the marker in that table's own database, and its receipt names
the table and its durable table id, so status and forget read the database the
write committed to. If that table has since been dropped, or dropped and
recreated under the same name, status and forget fail with `ANTFLY_NOT_FOUND`:
the write's outcome can no longer be read. The
cost is one small internal key overwrite per exported write. A clean close removes the handle's
current marker; `antfly_db_outcome_receipt_forget` removes a resolved
receipt's marker, after which it can no longer be resolved.

While an unknown outcome is unresolved, new statements and calls are refused
before running, with SQLSTATE 55000 (`ANTFLY_STALLED`): they were not applied,
and are not themselves of unknown outcome. Lite connections reconcile by
reopening on their next call; other handles must be reopened.

XX000 is reserved for internal defects and never reports a commit outcome. Commit responses reserve a fallback buffer
before mutation, so response allocation cannot erase a committed outcome.

`sql_open_cursor_json` pins a read statement without a total row limit.
`sql_fetch_cursor_json` returns `{result, exhausted}` in pages of 1–4096
rows. Close cursors explicitly, including after early termination. Unsupported
streaming plans return 0A000 and may use the bounded materialized API;
materialized result overflow returns an error. Session close releases its
cursors. `sql_describe_json` binds column and parameter types without executing.
SQL buffers include structured diagnostics on failure and must always be
freed. Integer cells are decimal strings, preserving exact signed 64-bit
values; `sql_nulls` distinguishes SQL NULL from a JSON null value.

The bindings provide Go `database/sql` (`antfly`, `file:/path/app.aflite`),
Python `antfly_embedded.dbapi`, Rust's optional `sqlx` feature, and TypeScript
`Connection` / `@antfly/embedded/kysely`. Their shared SQL conformance inputs
are in `pkg/antfly-embedded/capi-conformance/sql/cases.json`.

SQL JSON requests admit at most 64 MiB (67,108,864 bytes), including source
text and parameter data. Larger requests return a structured SQLSTATE `54000`
diagnostic naming that limit, including when a SQL session is active.
Preparation and execution each default to 256 MiB (268,435,456 bytes) of
working memory; decoding, staged rows and storage representations can coexist.
Requests below the wire limit can still exhaust working memory. Token, node
and nesting limits independently bound syntax. Embedded SQL sessions admit
4,096 staged mutations and 256 MiB of staging memory; native transaction
intent admission additionally counts retained payload and metadata, with its
configured transaction-byte limit (128 MiB by default). Nested OFFSET queries and derived-table
window functions grow retained storage with observed rows and may spill to disk.

## Native SDK validation

The Zig validation workflow installs `libantfly` alongside the E2E binary and
shares its complete `lib/` and `include/` installation with the Go, Rust, Python,
and TypeScript native SDK jobs. SDK source changes also admit this build. The
E2E aggregate gates require those jobs to pass; the fast SDK checks remain
available independently. Native jobs require the installed library and cannot
pass by skipping tests when it is missing.

Run the same checks locally with:

```sh
scripts/ci/test-embedded-sdk-native.sh /path/to/libantfly-install all
```

The optional final argument selects `go`, `rust`, `python`, or `typescript`.
The runner includes Rust's embedded SQLx integration. Model-dependent inference
suites are excluded by default; set `ANTFLY_SDK_NATIVE_INFERENCE=1` to include
them after installing their required models. This is separate from the remote
PostgreSQL driver matrix in `scripts/test_pgwire_drivers.py`.


### Replacement retry and publication boundaries

Replacement `retry_count` counts consecutive transient failures since the last
acknowledged source/replay checkpoint. A durable forward step resets the count
and backoff; volatile progress does not. `total_retry_count` never resets and
bounds each accepted job to 64 lifetime retries; status exposes that count and
`max_total_retries`. Persisted deadlines more than 3.2 seconds ahead of the
scheduler's wall clock are clamped and saved once, including after reopen. Explicit resource exhaustion, full-disk
and temporary remote failures retry up to four times. Unclassified
`Unexpected`, `InputOutput`, `ReadFailed` and `WriteFailed` errors fail immediately
rather than assuming storage corruption is transient. A failure after a newer
checkpoint uses that checkpoint for both retry accounting and recovery.
A detached snapshot invalidated by concurrent publication yields and retries
from its durable checkpoint. This does not fail the job or consume its
transient-failure budget.

Replacement ownership uses an IO mutex. Blocking cancellation and deletion park
on it; backoff sleeps occur after releasing it. Regular activation catch-up has
a 100 ms cooperative budget. After eight attempts its budget rises to at most
one second, still limited by an explicit wait deadline. The durable journal
sequence and intra-entry cursor survive each yield. These are cooperative work
budgets: a storage operation already underway, including fsync, may overrun one.
There is no unlimited escalated drain. Sustained producers can require further
bounded rounds; the old graph remains available until activation commits.

A successful replacement wait observes the catalog under the publication read
lease. The write lease spans the atomic catalog transaction and old-index
retirement, so an entry appended provisionally during installation cannot make
wait return success before commit. If a missing job races publication, wait
checks the committed catalog again before returning cancellation.
`ANTFLY_CANCELLED` describes the operation: it covers replacement cancellation,
progress/stream callbacks returning false, and IO/mutex interruption. Interrupting
an owner preserves accepted work and its durable checkpoint rather than marking
the job failed. Completion may have raced interruption; inspect current state.


Pending replacements temporarily require reader version 2, because an older
writer's journal cleanup does not honor shadow retention. Registration publishes
this fence and a versioned resolver envelope with the build marker. Libraries
that predate the epoch key reject that envelope through their strict parser;
already-open Lite writers encounter it when refreshing their connection. Failed
jobs release replay retention but keep their reservation fence until cancellation.
Swap and cancellation remove the temporary fence in their catalog transaction
once no reservations remain. Cancellation rejects a foreign serving generation
with `ANTFLY_REPLACEMENT_CONFIGURATION_MISMATCH`, leaving the catalog and job intact.
A separate baseline preserves any permanent reader requirement from resolver
features; a plain completed replacement returns to version 1. Named tables
aggregate permanent requirements into the root baseline; temporary child fences
never become permanent root requirements. This also excludes
older read-only handles during the build, since older libraries do not distinguish
reader and writer compatibility epochs.

In-process writers block on the apply lock during replacement activation: the
ordinary work budget is 100 ms, escalating to about 1 s after eight attempts.
The current batch and durability checkpoint may overrun that cooperative budget.
Clock-backoff correction leaves queued jobs unchanged on replicas, write-gated
handles and databases requiring ordered maintenance; it never chooses a local
write merely to shorten a retry deadline.

Optional replacement waits capture the admitted generation before releasing
registration admission and retain it across all wait quanta. Cancelling that
reservation returns `ANTFLY_CANCELLED`, even if another index or replacement
subsequently reuses the same name and configuration. Identical requests joining
an existing reservation wait for that reservation's generation.
