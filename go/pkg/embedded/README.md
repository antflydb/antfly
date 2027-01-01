# Antfly Embedded Go Binding

`go/pkg/embedded` is the first language binding above the stable Zig APIs and
the `libantfly` C ABI. It exposes local databases and database-free inference from the same ABI.
Applications can embed `.aflite` or directory storage without talking to the
network SDK.

The Go module includes the matching `antfly.h` header. Install `pkg-config`
and extract the Apache **`antfly-embedded`** release archive for your platform.
Keep its `lib/` and `include/` directories together; `lib/pkgconfig/libantfly.pc`
is relocatable and supplies the library, header, and runtime search paths.
No database server or CLI package is required.

```sh
export PKG_CONFIG_PATH="/path/to/antfly-embedded/lib/pkgconfig${PKG_CONFIG_PATH:+:$PKG_CONFIG_PATH}"
go build ./...
```

The binding uses `#cgo pkg-config: libantfly`, so this works after `go get`
without paths into the monorepo. If you install into a standard system prefix,
your system pkg-config and loader configuration may already find it.
The native library must remain installed when running the compiled application.

From a source checkout:

```sh
cd zig
zig build capi -Dstrip=true
export PKG_CONFIG_PATH="$PWD/zig-out/lib/pkgconfig${PKG_CONFIG_PATH:+:$PKG_CONFIG_PATH}"
cd ../go/pkg/embedded
go test -tags libantfly ./...
```

Native release libraries are available for Linux and macOS targets in the
release archive matrix. Python/npm prebuilt packages currently support
Linux x86-64 and ARM64 (glibc 2.28+), and macOS ARM64. Go links native
archives directly; it does not install a Python/npm platform package.


The archive relocates before compilation: pkg-config resolves its current
installation directory when you build. The resulting runtime search path is
absolute, so moving the archive afterward requires rebuilding the application
or configuring the system loader. For distribution packages, install the
library into the final system prefix and remove the `-Wl,-rpath,${libdir}`
flag from `libantfly.pc`; use the distribution's loader policy instead.

`go vet`, `gopls`, and `golangci-lint` also run cgo and therefore need
`pkg-config` and the same `PKG_CONFIG_PATH` configuration as `go build`.
Set that environment in your editor's launch environment as well as your shell.
Native builds and tests that link the binding require the actual library.
Repository CI's declaration-only vet check generates temporary pkg-config
metadata without a library; that setup cannot run or link an application.

### Embedded inference

The default `libantfly` build links the inference runtime and executes it in-process (see `zig/COMPILATION.md`'s "C API
composition" section and `zig/LITE.md`'s "Local Embedded Inference"
section). Setting `LocalRuntimeConfigured` (below) yields `local_embedded`
behavior -- an embedded model runtime that runs chunker, embedder, and
extractor producers configured with `"provider": "antfly"` and no `api_url`
locally instead of failing or requiring a remote URL -- with the standard
library and no extra link flags. For remote inference or
caller-supplied vectors, build `libantfly` with `-Dlocal-inference=false`.
The same bindings work with either build.

Normal `go test ./...` does not run the C ABI smoke test. The `libantfly`
build tag means "a built `libantfly` is available to link"; it is not
Lite-specific, because the C ABI itself is storage-neutral. Without it, test
binaries would fail at link time, but cgo still requires pkg-config metadata during compilation. Tests that
exercise native calls require the actual library.

The open helpers call `ValidateABI` before filling C option structures or
creating handles. Applications can call `ValidateABI` at startup to fail fast
when the loaded `libantfly` ABI version or `antfly_open_options` size
does not match the header used to build the Go binding.

The binding exposes raw JSON methods such as `StatusJSON` and `CapabilitiesJSON`
for parity with the C ABI. It also exposes typed `Status` and `Capabilities`
helpers for stable Lite control fields, including storage identity, inference
mode, caller-supplied artifact support, and distributed-only capability flags.
Use constants such as `InferenceModeCallerSuppliedArtifacts`,
`InferenceModeManualMaintenance`, and `InferenceModeDisabledDeferred` when
branching on inference status or capabilities.
Typed `PendingWorkStats`, `RunUntilIdleStatus`, `Check`, `Compact`, `Vacuum`,
`CopyStableSnapshot`, and `CopyStableSnapshotFile` helpers cover the stable
Lite maintenance reports while keeping the raw JSON methods available.
`ReplayGeneratedEnrichments` recreates generated enrichment work from stored
documents after a manual-maintenance or restore pause.
Use `CheckFile` or `CheckFileJSON` to inspect an invalid, truncated, or
corrupted `.aflite` file without opening a database handle.

Use `Create` for a new native `.aflite` writer database and `Open` for an
existing native `.aflite` writer database. `Open` does not create missing files
or upgrade pre-release Lite layouts; unknown or invalid files fail explicitly.
Every `Create*` variant provisions the default `full_text_index_v0` full-text
index, matching the server's table-create behavior, so `AddIndexJSON` is only
needed for indexes beyond that default.
Use `OpenReadonly` for read-only query handles and `OpenStatusOnly` for
inspection. Use `CreateHosted` for a new hosted/manual-maintenance database and
`OpenHosted` for an existing hosted/manual-maintenance database when the
application will call `RunUntilIdle` itself. Use `RunUntilIdleStatus` when the
application also wants the typed post-drain pending-work readiness document.
Use `CreateWithOptions` and `OpenWithOptions` for advanced settings such as map
size, native-profile TTL cleanup, and explicit inference status reporting. Set
`RemoteProviderConfigured` when the embedding producer is backed by a configured
remote provider so `Status().Inference` reports `remote_provider` instead of the
default caller-supplied/deferred mode. Set `LocalRuntimeConfigured` when the
application requests a local inference runtime; Lite reports `local_embedded`
whenever the loaded build advertises `LocalInferenceRuntime`, which is true
by default for the standard `libantfly` (see "Embedded inference" above).

**In-process execution.** `libantfly` runs inference in-process on every
backend, including Metal, CUDA, and ONNX -- there is no separate worker
process, and `ANTFLY_INFERENCE_WORKER` is not used by `libantfly`. A call
that has already reached a GPU driver cannot be interrupted: a `call_timeout_ms`
deadline or a `Close` only takes effect once the call returns on its own, and
a driver fault terminates the process (unlike the `antfly` server, which runs
models in a separate, restartable worker process it can kill). Size
`InferenceOptions`/`OpenOptions` resource budgets and keep concurrent calls
bounded accordingly. See `zig/LITE.md`'s "Local Embedded Inference" section
for the full rationale.

### Embedded inference without a database

Database failures retain an owned native diagnostic in `NativeError`. Use
`errors.Is(err, lite.InvalidArgument)` (or another stable `ErrorCode`) to
classify failures. The copied detail remains valid after later native calls;
Go keeps each native call and diagnostic read on the same OS thread.

When `Batch`, `BatchJSON`, or an autocommit SQL write fails with
`OutcomeUnknown`, the error may carry an outcome receipt
(`NativeError.OutcomeReceipt` or `SQLError.OutcomeReceipt`; read either with
`lite.OutcomeReceiptOf(err)`). Resolve it later on any handle for the same
database with `db.OutcomeReceiptStatus(receipt)`, which returns
`OutcomeReceiptApplied` or `OutcomeReceiptNotApplied`, or `Stalled` while the
uncertain commit is not reconciled yet (Lite: retry; directory database: close
the issuing handle and reopen first). Call `db.ForgetOutcomeReceipt(receipt)`
once resolved; afterwards the receipt can no longer be resolved.

`OpenInference` opens a standalone `*Inference` handle that runs models with
no `DB` attached -- models load on first use and stay cached until `Close`.
Each method sends and receives the JSON of the matching `/ai/v1` route of the
Antfly inference HTTP API (see `specs/openapi/inference/api.yaml`):
`Embed`, `Rerank`, `Chunk`, `Generate`, `GenerateBatch`, `Rewrite`, `Extract`,
`Read` (documents, images, or audio), and `ListModels`. `Generate` always returns a
complete response; a request with `"stream": true` fails with
`InvalidArgument`. Use `GenerateStream` to stream chunks instead.

```go
inf, err := lite.OpenInference(&lite.InferenceOptions{ModelsDir: "/path/to/models"})
if err != nil {
    // Unsupported means this build does not link the inference runtime, or
    // it failed to start.
}
defer inf.Close()

body, err := inf.Chunk([]byte(`{"input":"Ants live in colonies."}`))
```

Like `DB`, an `*Inference` is safe for concurrent use by multiple goroutines,
and `Close` waits for in-flight calls before releasing the handle; calls made
after `Close` return `InvalidArgument`.

On failure, every JSON method still returns the runtime's JSON error body
(`{"error": ..., "message": ...}`) wrapped in an `*InferenceError`, alongside
the mapped stable `ErrorCode` (an HTTP 404, such as a model that is not
installed, maps to `NotFound`; 4xx to `InvalidArgument`; 429/503/504 or an
elapsed call timeout to `Busy`; 501/507, meaning the model does not fit the
configured memory budgets, to `Unsupported`; a `Pull` or `GenerateStream`
callback returning `false`, or its `ctx` becoming done, to `Cancelled`). Use `errors.As` for the API
error code (e.g. `"MODEL_NOT_FOUND"`) and message, or `errors.Is(err, lite.NotFound)`
for the stable code:

```go
_, err := inf.Embed(request)
var infErr *lite.InferenceError
if errors.As(err, &infErr) {
    log.Printf("inference call failed: %s: %s", infErr.API.Code, infErr.API.Message)
}
```

Models are not downloaded automatically. Use `Pull` to fetch a model from the
Hugging Face Hub into the handle's models directory, like
`antfly inference pull`. The optional progress callback runs synchronously on
the calling goroutine as each file starts, every 16 MiB, and as each file
completes:

```go
_, err := inf.Pull(ctx, []byte(`{"model":"owner/name"}`), func(p lite.PullProgress) bool {
    log.Printf("%s: %s %d/%d bytes (cached=%v)", p.Model, p.File, p.BytesDownloaded, p.TotalBytes, p.Cached)
    return true // false stops the pull
})
```

`Pull` and `GenerateStream` both take a `context.Context` (nil is treated as
`context.Background()`) alongside their own callback-return-value mechanism
for stopping early -- the callback returning `false`, or `ctx` being done at
the point a callback fires, both stop the call, and either way the call
returns `lite.Cancelled` (the `ANTFLY_CANCELLED` C ABI code). Each progress
report is a rendezvous: the call waits for the callback to return before
continuing, so cancellation takes effect exactly at the report where the
callback returns `false` (or `ctx` is observed done) -- for `Pull`, that can
be each file start, every 16 MiB, or each file end (`ctx` itself is only
checked when a report fires, not continuously); for `GenerateStream`, each
streamed chunk. For `Pull`, files already fully downloaded before
cancellation stay staged, so pulling the same model again resumes rather than
restarts.

```go
err := inf.GenerateStream(ctx, request, func(chunk []byte) bool {
    // chunk is a "chat.completion.chunk" JSON document; it is only valid
    // during this call, so copy it before returning if you need to keep it.
    return true // false stops generation
})
```

### Concurrency

A `*DB` is safe for concurrent use by multiple goroutines, like `*sql.DB`;
share one handle rather than opening one per goroutine. `libantfly` runs in
serialized threading mode (`ThreadingMode() == ThreadingSerialized`). Lite
calls queue on a connection and coordinate with other connections to the file.
Streaming SQL cursors retain their original snapshots while other connections
publish new commits. Schema or index changes wait for in-flight calls. `Close` waits for in-flight calls; calls after it return
`InvalidArgument`. See `zig/CAPI.md` "Thread Safety" for the full contract.

Multiple writable Lite connections may remain open, including across processes.
Native operations queue within a process and take a kernel writer lease across
processes. `OpenOptions.BusyTimeout` retries admission while another process
holds the writer lease or advances the allocator checkpoint. This admission
retry never replays a mutation body. Connection lifetimes are independent.

Use `BeginTransaction`, `WriteTransaction`, `ResolveTransaction`,
`TransactionStatus`, and `CommitVersion` when an embedded application needs the
local transaction/OCC path exposed by the Antfly C ABI.

`OpenOptions.Storage` selects a `.aflite` file (`StorageLite`, the default)
or a normal Antfly directory (`StorageDirectory`). Protected named tables
require a directory. `CreateWithOptions` only creates `.aflite` files; open a missing
directory path to create one.

A portable `.afb` contains plaintext even from encrypted storage. Keep the
input slice unchanged until `ImportBackup` or `Restore` returns. For a
streaming encrypted copy, use `BackupEncryptedFile` with an independent
archive keyring and `ImportEncryptedFile` on an empty keyed destination.
To recover a specific generation, call
`ImportEncryptedFilePinned(path, keyring, "", sourceSHA256)`. Supply the 64
hex digits from the trusted `antfly backup verify` receipt. The digest covers
the full encrypted archive and changes after rewrap or rekey. This binding
requires a native library exporting `antfly_db_import_encrypted_file_pinned`.

For a recovery drill, give the destination its own `OpenOptions.FileKeyring`.
Close the restored file and reopen it read-only in a fresh process with only
the destination keyring available. Check a known record with `LookupJSON`
and require `CheckJSON` to report `valid: true`. Keep the archive key for as
long as you retain that backup, even after this check succeeds.

From the repository root, run
`python3 scripts/recovery/embedded_go.py zig/zig-out` against an installed
native build. The script installs a local candidate through an isolated Go
module proxy, runs the recovery and access-control tests, and reports the
module ZIP and native library SHA-256 digests.

`Backup` returns the whole archive in memory. `BackupToFile` streams it
to a private file and atomically replaces the destination. Use
``BackupToFileJSON(path, []byte(`{"tables":["orders"]}`))`` to select the default
table and `orders`. These file methods require a library exporting
`antfly_db_backup_file`. Use `Restore` or `RestoreFile` to create a new database from one
without publishing a partial target on failure; `RestoreOptions.Storage`
selects a `.aflite` file (the default) or a directory, and a backup of either
kind restores into either kind. `ImportBackup` imports into an empty open
database. To stream a plaintext `.afb` into that handle, call
`db.ImportBackupFilePinned(path, digest)` with a trusted 64-digit hexadecimal
SHA-256 of the entire file. `db.ImportBackupFile(path)` omits the external
digest. Both use the destination's mounted storage keys. Keep the archive
and keyrings outside the destination directory because import replaces
that directory. Older libraries without the streaming entry point return
`Unsupported`.

Use `CopyStableSnapshot` or `CopyStableSnapshotFile` when you want a physical
`.aflite` database snapshot rather than a portable `.afb` backup archive.

From the repository’s `zig` directory, `zig build libantfly` builds the Lite CLI
and `libantfly`. Run `zig build lite-test` for the Lite checks, including the
Go binding tests against the built library.

## Protected documents and relational columns

Open a directory with `OpenWithOptions` and install its trusted authority
once per root handle. Use the matching C library and header. The authority
JSON identifies the database, issuer, file and field keyring paths, current
authorization revision and catalog epoch. Supply the signing secret separately
from trusted process configuration. Keep it outside request data and logs.
The authority controls named tables. Configure `DirectoryKeyring` separately
for root and ordinary table encryption.

```go
if err := db.ConfigureProtectedTables(authorityJSON, signingSecret); err != nil {
    return err
}
reports := db.ProtectedTable("reports")
result, err := reports.SelectDecryptedJSON(readProof,
    "SELECT notes FROM reports WHERE visits >= $1", []byte("[4]"))
if err != nil { return err }
defer clear(result)
```

The trusted authority can set [`sql_limits`](../../../zig/CAPI.md#database-sql)
for named relational queries. The default is 128 result rows with disk
spill disabled. Only the host can supply an encrypted spill directory
and byte quota. Scans in one query share their page and record limits.

The first cell returned by `EXPLAIN (ANALYZE, FORMAT JSON, COSTS OFF)`
contains a JSON plan. Compare `records_examined` with `decrypted_cells`
under `managed_work` to check how much data a public filter skips.
The statement runs with the caller's signed grant and the same limits.

For [document point reads](../../../zig/CAPI.md#database-sql), set
`document_limits.memory_bytes` to bound allocation and
`document_limits.decryption_bytes` to bound the selected plaintext and the
largest decoded envelope. A zero decryption budget permits public output.

The trusted issuer uses the enrollment from `PolicyJSON` to bind a short-lived
proof to a principal, table, roles, revision and optional projection. See the
[issuer fixture](protected_document_cgo_test.go) and
[SQL grant tests](protected_sql_cgo_test.go). Publish revocations with
`SetProtectedTableRevisions` on each serving handle before accepting another
statement. Persist current revisions outside the handle and supply them on
reopen. Table references retain the root DB and name only.

- `Get` and `GetVersioned` redact protected document fields unless explicitly
  asked to decrypt. Pass the returned version to `Patch` for conditional
  updates. `Batch` applies up to 1,024 distinct document mutations atomically.
- `PutColumns` takes public JSON and a map containing every enrolled private
  bytea column. `GetColumns` returns only the authorized private values.
  An empty bytea remains present in the map. Clear each sensitive slice after use.
- `SelectJSON` only selects public columns. `SelectDecryptedJSON` checks grants
  on private projections and predicates. Bytea results use PostgreSQL hex text.
  Pass parameters as a JSON array. Keep decrypted results out of ordinary logs.

Operators can import and publish a detached plaintext copy with
`MigratePlaintextJSON`. To separate copying from publication, use
`StagePlaintextJSON` or `StagePlaintextPageJSON`.
For bounded staging, pass `StagePlaintextPageJSON` a final JSON argument like
`{"operation_id":"1234567890abcdef1234567890abcdef","after_rows":0,"max_rows":128}`.
Generate a fresh nonzero 16-byte ID per import and encode it as lowercase hex.
Keep the ID fixed, limit each call to 1–256 rows, and advance `after_rows` to
the last acknowledged `rows`. Retry the exact window after a lost reply.
Keep the source mounted until `verified` is true. For a copying or cancelling
job, pass its `file_id` to `CancelPlaintextCopy`.

Use `PendingProtectedMigrationsJSON` to locate the verified reservation.
Check it against your recorded table, operation, source digest and copy
receipt. Retain the approved values across restarts. Pass the original schema
and a JSON object to `FinishPlaintextJSON` with exactly those `table_id`,
`stage_id`, `file_id`, `operation_id`, `source_sha256`, `file_sha256` and `rows`
values. Preserve both unsigned 64-bit numbers with `uint64` or `json.RawMessage`.
Include `"operation_id": null` for an unpaged import. Set `publish` to false to
recheck the stage or true to publish it. Either call accepts an optional
positive `timeout_ms` and returns the ordinary migration receipt. Finish takes
no source path and cannot start a new copy. After an uncertain publication,
check the pending reservation and active file identity before proceeding.

The page and field rekey requests accept an optional `copy_limits` object
such as `{"timeout_ms":60000,"max_batch_bytes":1048576}`. Both members are
optional. A timeout is a positive 32-bit unsigned count of milliseconds.
The owner checks it between work units, up to the start of atomic publication.
The batch allowance is 1–2,097,152 bytes and must fit one encoded row.
If the first row exceeds the allowance, retry the same cursor with a larger
budget. When cancelling a rekey, `copy_limits` accepts only `timeout_ms`.
If cleanup returns `deferred`, retry cancellation with the same operation ID,
source and wrapping keys.

Use `KeyDependenciesJSON` for the active generation. For each retained
file listed by `FileInventoryJSON`, call `RetiredKeyDependenciesJSON` with
its version suffix (`""` for the original file). This authenticates both
historical envelopes and reports the keys needed to recover that generation.
`RewrapKeyJSON` changes a wrapping key. For data-key replacement, repeat
`RekeyFieldJSON` with stable operation and source file IDs until complete.
For retryable staging, set `stage_only` to true and start with `after_rows`
at zero. Advance `after_rows` to the last acknowledged `rows_copied`.
After a lost reply, resend the same `after_rows` and `max_rows`, even after
reopening the database. Once `staged_file_id` appears, omit `after_rows`.
Pass that ID as `verified_successor.file_id`
and the same receipt's `rows_copied` as `verified_successor.rows_copied`.
Keep `stage_only` true to recheck the candidate or omit it to publish.
Verify retained files before cleanup. Reclaim an idle predecessor only after
recovery and retention checks, using its raw 32-byte envelope digest. Local
reclamation cannot establish whether external backups still depend on a key.

For a per-call timeout, supply `timeout_ms` in the `RewrapKeyJSON` request
or use `VerifyRetiredFileWithTimeout`, `RetiredKeyDependenciesJSONWithTimeout`
and `ReclaimRetiredFileJSONWithTimeout`. The final argument is a positive
`uint32` count of milliseconds. Older libraries return `Unsupported` for
these bounded operations. Omitting the timeout preserves existing behavior.

```go
if err := table.VerifyRetiredFileWithTimeout(secret, suffix, 60_000); err != nil {
    return err
}
report, err := table.RetiredKeyDependenciesJSONWithTimeout(secret, suffix, 60_000)
```

After a timeout, inspect the file inventory before retrying with the same
key ID or predecessor suffix and envelope digest. A timeout alone does
not establish whether an update was published.

### Staging a file wrapping key change

For a one-shot `RewrapKeyJSON` request, supply `scope` and `key_id`. For
staged file rotation, persist a fresh nonzero operation ID of 32 lowercase
hex digits before calling `RewrapKeyJSON`. The following request prepares
the file and fences writes to the source until publication or cancellation.

```json
{
  "scope": "file",
  "key_id": "next",
  "operation_id": "3ea24ca0ecc54d8bb382e67fdce3ff05",
  "stage_only": true,
  "timeout_ms": 60000,
  "max_file_bytes": 1073741824
}
```

Read `file_rewrap` from `PolicyJSON` and match `operation_id` and
`successor.wrapping_key_id` against your request. Persist `successor.version`
and `verified_envelope_sha256` as `verified_successor.version` and
`verified_successor.file_envelope_sha256`. Encode their raw bytes as 32 and
64 lowercase hex digits respectively. Policy JSON represents binary values
as byte arrays or UTF-8 strings.

Send that object under `verified_successor` with the original request to
recheck the exact file. Omit `stage_only` to publish it. Keep the same IDs and
claim on retry. To cancel before publication, send the IDs, file scope and
`cancel: true` without `verified_successor`, `stage_only` or `max_file_bytes`.
Staging and verification return JSON true. Completed publication and
cancellation retries return JSON false. The optional `max_file_bytes` is a
positive `uint64` bounding successor copy and verification. Older native
libraries return `Unsupported` for staged calls, even without a timeout.

## SQL and multiple tables

Importing this package registers the `antfly` driver with `database/sql`:

```go
db, err := sql.Open("antfly", "file:/path/app.aflite")
if err != nil { return err }
defer db.Close()
_, err = db.Exec("CREATE TABLE people (id BIGINT PRIMARY KEY, name TEXT)")
_, err = db.Exec("INSERT INTO people (id,name) VALUES ($1,$2)", int64(1), "Ada")
rows, err := db.Query("SELECT id,name FROM people")
```

Pooled connections have independent SQL sessions. Compatible connections to the
same canonical file path share a process storage owner, caches, and maintenance
worker. Native operations coordinate writer ownership; `busy_timeout_ms` in the
DSN defaults to 5000. `BeginTx` uses READ COMMITTED; stronger isolation returns
an error.
Rows use native streaming cursors, so queries continue beyond 128 rows. Signed
64-bit integers remain `int64`; SQL NULL becomes nil. JSON parameters can use
`json.RawMessage`, JSON results use `[]byte`, and byte parameters represent
UTF-8 text. Errors expose `SQLState()` and an optional transaction receipt.

The document API uses the same catalog: `CreateTableJSON`, `ListTablesJSON`,
`OpenTable`, and `DropTable`. A table handle supports the existing document,
schema, search, index, and enrichment methods. Close table handles before
dropping them. Closing the database invalidates its table handles.

Portable `.afb` archives back up the entire database: its table catalog,
schemas, documents, indexes, enrichments, durable resolver merges, and constraint records. Call backup
on the database handle. Restore publishes all tables together into either
Lite or directory storage; import requires an empty database with no open
table handles, SQL sessions, or cursors. Table handles cannot export or import
backups.

See [the native SQL contract](../../../zig/CAPI.md#database-sql) for
transaction, savepoint, result-size, and commit-outcome behavior.

## Cypher and SQL graph composition

`GraphCatalogJSON`, `CypherJSON`, and `GraphWriteStatusJSON` expose durable named graphs, Cypher queries and mutations, and
transaction receipts through libantfly. Catalog requests use `action` (`put`,
`get`, `list`, `drop`), a graph `name`, and a `definition` for puts. Replacement
and drop require the current decimal-string `expected_revision`.

Queries use the same request contract as the server: `query`, `parameters` or
lossless `typed_parameters`, optional limits, and `write_request_id`. Results
contain tagged graph values; integer values are decimal strings. Native writes
return a commit receipt. Retain the request ID and resolve an unknown outcome
through the status method instead of replaying the query. `*GraphError` preserves
the diagnostic code, span, outcome, and transaction ID when available.

Local SQL supports `GRAPH_TABLE` over these catalogs, including ordinary-table
joins and staged SQL rows in an explicit transaction. Graph definitions pin
local table and graph-index identities across reopen. Raw embedded calls reject
protected tables; authenticated principal queries use the server API.

See [the Cypher contract](../../../zig/CYPHER.md) for grammar, mapping, value,
mutation, and deployment semantics.


The real local synonym/ANN regression is opt-in with
`ANTFLY_LITE_EMBEDDING_MODELS_DIR=/path/to/inference/models`. It uses that explicit
model root (containing `Qwen/Qwen3-Embedding-0.6B-GGUF`), rather than searching the
user's home directory. The Zig CI gate separately downloads the pinned GLiNER base
bundle and runs real extraction, promotion, and a public `direction: "both"`
PageRank query. It also downloads the pinned Qwen bundle for a required public
Python embedding/promotion/drain/ANN test; Unicode resolver tests run in the ordinary `lib-test` gate.
