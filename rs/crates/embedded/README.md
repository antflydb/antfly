# antfly-embedded

Safe Rust binding for Antfly Lite, the embedded `libantfly` C ABI. It wraps
that ABI's `antfly_db` handle, so applications embed a live database
directly instead of talking to the network SDK (`antfly-sdk`) -- either a
single-file `.aflite` database (the default, [`Storage::Lite`]) or a normal
Antfly directory ([`Storage::Directory`]), selected on [`OpenOptions`].

This crate mirrors the reference Go binding (`go/pkg/embedded`) idiomatically:
[`Database`] is a `Send + Sync` handle safe for concurrent use from any
thread, most operations are exposed as `*_json` methods that take request
bytes and return response bytes (the same wire-level JSON contract shared
with the Antfly server API and the other language bindings), and a
default-on `serde` feature layers typed convenience wrappers (`Status`,
`Capabilities`, `CheckReport`, ...) on top.

## Protected directory tables

After each directory open, install the trusted authority with
`db.configure_protected_tables(options_json, signing_secret)`. Keep the
issuer secret separate from requests. Call `set_protected_table_revisions`
when the principal revision or SQL catalog epoch advances.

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

```rust,no_run
use antfly_embedded::{Database, Result};

fn read_report(db: &Database, signed_grant: &[u8]) -> Result<usize> {
    let table = db.protected_table("reports");
    table.with_decrypted_selection(
        signed_grant,
        "SELECT notes FROM reports WHERE _id = $1",
        br#"["item"]"#,
        |json| json.len(),
    )
}
```

The table reference borrows its database and name. Pass a fresh signed
grant for each operation. Use `select_json` for public SQL. Private
projections and predicates require explicit decrypted selection and a
grant covering the referenced fields. With the default `serde` feature,
`put_columns` takes every enrolled bytea column and `get_columns` returns
only the permitted subset. Prefer `with_row` and `with_decrypted_selection`
for temporary access. They erase native buffers when the callback exits.
Erase any plaintext copies you retain.

The trusted host can stage and publish verified plaintext copies, rewrap
keys, resume field rekeying and reclaim verified retired files.

### Plaintext migration

For bounded copies, use `stage_plaintext_page_json` with a final JSON argument
such as `{"operation_id":"1234567890abcdef1234567890abcdef","after_rows":0,"max_rows":128}`.
Generate a fresh nonzero 16-byte ID per import and encode it as lowercase hex.
Use the same ID for every page, with `max_rows` from 1 to 256. Advance
`after_rows` to the last acknowledged `rows`. Retry the same window after a
lost reply. Keep the source mounted until `verified` is true. To abandon an
incomplete copy, pass its `file_id` to `cancel_plaintext_copy`.

For an existing verified reservation, use `finish_plaintext_json` with the
original schema. Check the matching `pending_protected_migrations_json` entry
against the approved operation. Pass its exact `table_id`, `stage_id`, `file_id`,
`operation_id`, `source_sha256`, `file_sha256` and `rows`. Include an explicit
JSON `null` operation ID for an unpaged import. Add `"publish":false` to
verify the sealed copy, then `"publish":true` to publish the same reservation.
Neither step opens a plaintext source or starts a new copy. An optional
positive `u32` `timeout_ms` bounds checks before atomic publication.
`migrate_plaintext_json` remains available for a direct import with the
original schema, path and trusted source digest.

### Key replacement and per-call budgets

For retryable `rekey_field_json` staging, keep the operation and source file
IDs stable. Set `stage_only` to true and start with `after_rows` at zero.
Advance `after_rows` to the last acknowledged `rows_copied`. After a lost
reply, resend the same `after_rows` and `max_rows`, even after reopening
the database. Once `staged_file_id` appears, omit `after_rows`.
Pass that ID as `verified_successor.file_id` and the same receipt's
`rows_copied` as `verified_successor.rows_copied`. Keep `stage_only` true
to recheck the candidate or omit it to publish.

Both `stage_plaintext_page_json` and `rekey_field_json` accept an optional
`copy_limits` object such as `{"timeout_ms":60000,"max_batch_bytes":1048576}`.
Supply either or both fields. A timeout is 1–4,294,967,295 milliseconds,
checked at safe boundaries. The byte limit is 1–2,097,152 pending key and
ciphertext bytes per batch. If the next row does not fit, repeat the same
window with a larger budget. When cancelling a rekey, `copy_limits` accepts
only `timeout_ms`. If cleanup returns `deferred`, retry cancellation with
the same operation ID, source and wrapping keys.

Use `rewrap_key_json` to replace a file or field wrapping key. For a staged
file rewrap, generate a fresh operation ID and retain it through all steps.
An example preparation request follows.

```json
{
  "scope": "file",
  "key_id": "next",
  "operation_id": "5d365d9d64984059a793027bda20df67",
  "stage_only": true,
  "max_file_bytes": 67108864,
  "timeout_ms": 60000
}
```

Decode the response from `policy_json` and match `file_rewrap.operation_id`
to the requested ID. Encode `file_rewrap.successor.version` and
`file_rewrap.verified_envelope_sha256` as lowercase hex in
`verified_successor.version` and
`verified_successor.file_envelope_sha256`. Add that object to the same
request to verify the staged file. Keep the object and omit `stage_only`
to publish. A completed publication retry returns JSON `false`. The
optional positive `u64` `max_file_bytes` bounds the whole file during
staging, verification and publication. To cancel before publication, pass
`"cancel":true` with the same scope and IDs, omitting `stage_only`,
`verified_successor` and `max_file_bytes`.

### Retained generations

Use `key_dependencies_json` for the active generation. For each retained file
listed by `file_inventory_json`, pass its version to
`retired_key_dependencies_json` with the operator secret. Use an empty
string for the original file's null version. The report authenticates
the historical file and field keys before returning their descriptors.

For a bounded operation use `retired_file_json`, for example with
`{"action":"dependencies","version":null,"timeout_ms":60000}`. Use
the inventory version (32 lowercase hex digits) for a suffixed file.
`verify` returns JSON `true` on successful authentication. Only `reclaim`
accepts the approved 64-digit lowercase hex `envelope_sha256`. Omit it
only for a cancelled rewrap. Reclaim returns whether the file was removed.
Confirm recovery and retention requirements separately before retiring keys.
See [the integration tests](tests/protected.rs) for complete examples.

## Example

```rust,no_run
use antfly_embedded::{Database, OpenOptions, WriteIntent};

fn main() -> Result<(), antfly_embedded::Error> {
    let db = Database::create("my.aflite", &OpenOptions::new())?;
    db.batch(&[WriteIntent::put("doc:1", r#"{"title":"hello","body":"world"}"#)], 1)?;
    db.run_until_idle()?;
    let doc = db.lookup_json("doc:1")?;
    let hits = db.search_json(
        r#"{"full_text_search":{"match":{"field":"body","text":"world"}},"limit":5}"#,
    )?;
    println!("{}\n{}", String::from_utf8_lossy(&doc), String::from_utf8_lossy(&hits));
    Ok(())
}
```

Every thread that calls into a `Database` needs at least
`antfly_embedded::MIN_THREAD_STACK_SIZE` (8 MiB) of stack. The main thread has
that on Linux and macOS, but Rust's spawned threads default to 2 MiB, so
size them explicitly:

```rust,no_run
# use std::sync::Arc;
# fn run(db: Arc<antfly_embedded::Database>) {
std::thread::Builder::new()
    .stack_size(antfly_embedded::MIN_THREAD_STACK_SIZE)
    .spawn(move || db.stats_json())
    .unwrap();
# }
```

Async runtimes need the same for the threads that make these blocking
calls, for example Tokio's `thread_stack_size` on the runtime builder.

## Building against `libantfly`

Install `pkg-config`, extract the Apache `antfly-embedded` release archive,
and add its `lib/pkgconfig` directory to `PKG_CONFIG_PATH`. Enable the
`libantfly` Cargo feature to link the combined database and inference library:

```sh
export PKG_CONFIG_PATH="/path/to/antfly-embedded/lib/pkgconfig${PKG_CONFIG_PATH:+:$PKG_CONFIG_PATH}"
cargo build --features antfly-embedded/libantfly
```

The sys crate tries an explicit `ANTFLY_LIB_DIR` first, then pkg-config,
then `zig/zig-out/lib` in a source checkout. The library must remain installed
when the app runs. Crate tests/examples receive runtime search paths;
downstream application binaries should install the library in the system
loader path or set `LD_LIBRARY_PATH` (Linux) / `DYLD_LIBRARY_PATH` (macOS)
to the archive's `lib` directory, or configure their own rpath.
No database server package is required. See the sys crate README for discovery
and cross-compilation details. Native archive targets are independent of the
Python/npm package matrix, which currently covers Linux x86-64 and ARM64
(glibc 2.28+) and macOS ARM64.

Source checkout tests:

```sh
cd zig && zig build capi   # or: zig build, for the full antfly CLI
cd ../rs
cargo test -p antfly-embedded --features libantfly
```

Outside the source tree, set `ANTFLY_LIB_DIR` to point at an installed
`libantfly`'s `lib` directory.


Pkg-config resolves the archive's current installation directory when you
build. These crates' test/example binaries receive an absolute runtime search
path; downstream applications follow their own loader configuration. If a
binary uses the archive directory as its rpath, moving the archive afterward
requires rebuilding that binary or configuring the system loader. Distribution
packages should install the library into the final system prefix, remove the
`-Wl,-rpath,${libdir}` flag from `libantfly.pc` for C/Go consumers, and configure
application binaries according to the distribution's loader policy.

### Embedded inference

The default `libantfly` build includes the local inference runtime.
Build with `-Dlocal-inference=false` to use only remote providers or
caller-supplied vectors. In the default build, setting `local_runtime_configured` on
[`OpenOptions`] yields `local_embedded` behavior: an embedded model runtime
that runs chunker, embedder, and extractor producers configured with
`"provider": "antfly"` and no `api_url` locally instead of failing or
requiring a remote URL.

**In-process, every backend.** `libantfly` runs every inference backend,
including Metal, CUDA, and ONNX, in the calling process -- there is no
separate worker process, and `ANTFLY_INFERENCE_WORKER` is not used. The
`antfly` server instead runs those backends in a worker process it can kill
and restart, because a GPU driver call or an ONNX model load has no
per-call abort; a library cannot do that to its host program, so
`libantfly` accepts the trade SQLite makes: once a call reaches the device
or driver it runs to completion (`call_timeout_ms`/[`InferenceOptions::call_timeout`],
and closing a handle, take effect only when it returns; calls on CPU
backends still stop cooperatively), and a GPU driver fault terminates the
process. See `zig/CAPI.md`'s "Inference In Process" section for the full
detail.

### Embedded inference without a database

For typed decision requests and answer semantics, see the
[decision guide](../../../docs/reference/decisions.md).

Database failures copy the native diagnostic into the returned `Error`, so it
survives subsequent calls. `Error` is `Clone` rather than `Copy`; use
`error.kind()` when matching stable variants and `error.detail()` for the
message. Equality and hashing compare the stable code, independent of detail.

When `batch`, `batch_json`, or an autocommit `sql_json` write fails with
`OutcomeUnknown`, the error may carry an outcome receipt
(`Error::OutcomeUnknownWithReceipt`, which compares equal to
`Error::OutcomeUnknown`; read it with `error.outcome_receipt()` or
`SqlError::outcome_receipt()`). Resolve it on any handle for the same
database with `db.outcome_receipt_status(receipt)`, which returns
`OutcomeReceiptStatus::Applied` or `NotApplied`, or `Error::Stalled` while
the uncertain commit is not reconciled yet (Lite: retry; directory database:
close the issuing handle and reopen first). Call
`db.forget_outcome_receipt(receipt)` once resolved; afterwards the receipt can
no longer be resolved.

[`Inference`] opens the same embedded inference runtime on its own, with no
database -- `Inference::open`/`open_default` (options: [`InferenceOptions`],
covering models directory, resource budgets, and a per-call timeout) and
`close`. It mirrors `Database`'s handle-safety story (`Send + Sync`, close
waits for in-flight calls, idempotent, safe from any thread).

Each method mirrors one `/ai/v1` route of the inference HTTP API and takes/
returns raw JSON bytes: `embed`, `rerank`, `chunk`, `generate`,
`generate_batch`, `rewrite`, `decide`, `extract`, `read` (documents, images, audio), and
`list_models`. Unlike `Database`'s `*_json` methods, these return
[`InferenceResult<Vec<u8>>`] on failure: [`InferenceError`] carries both the
mapped [`Error`] and the runtime's JSON error body
(`{"error":...,"message":...}`), since `antfly_inference_*_json` calls are
documented to always leave one behind.

```rust,no_run
use antfly_embedded::{Inference, InferenceOptions};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let inference = Inference::open(&InferenceOptions::new())?;
    let chunks = inference.chunk(r#"{"input":"Ants live in colonies. Workers gather food."}"#)?;
    println!("{}", String::from_utf8_lossy(&chunks));
    Ok(())
}
```

**Streaming generation.** `generate` always returns a complete response --
a request with `"stream": true` fails with `Error::InvalidArgument`. Use
`Inference::generate_stream` to stream instead: it sets `"stream": true`
for you and calls `on_chunk` on the calling thread for each
`chat.completion.chunk` JSON chunk as the model produces tokens.

```rust,no_run
# use antfly_embedded::{Inference, InferenceOptions};
# fn run(inference: &Inference) -> Result<(), Box<dyn std::error::Error>> {
let mut on_chunk = |chunk: &[u8]| {
    println!("{}", String::from_utf8_lossy(chunk));
    true // keep going; return false to stop generating early
};
inference.generate_stream(
    r#"{"model":"owner/name","messages":[{"role":"user","content":"hi"}]}"#,
    &mut on_chunk,
)?;
# Ok(())
# }
```

`on_chunk` is a rendezvous -- generation waits for each call to return
before producing the next chunk -- so returning `false` always stops
generation at that chunk, and the call fails with `Error::Cancelled`
(wrapped in `InferenceError`). A pre-stream failure (for example a missing
model) fails like `generate`, with the JSON error attached; a mid-stream
failure fails with `Error::Internal` and a JSON body naming
`"STREAM_FAILED"`.

**Pulling models.** `Inference::pull` downloads a model into the handle's
models directory (like `antfly inference pull`), with an optional progress
callback called synchronously on the calling thread as each file starts,
every 16 MiB, and as it completes:

```rust,no_run
# use antfly_embedded::{Inference, InferenceOptions, PullProgress};
# fn run(inference: &Inference) -> antfly_embedded::InferenceResult<()> {
let mut on_progress = |p: &PullProgress| {
    println!("{}: {}/{} bytes", p.file, p.bytes_downloaded, p.total_bytes);
    true // keep going; return false to cancel the pull
};
inference.pull(r#"{"model":"owner/name"}"#, Some(&mut on_progress))?;
# Ok(())
# }
```

Returning `false` cancels the pull -- the call fails with `Error::Cancelled`
and the model is not installed. The progress callback is a rendezvous (the
download waits for each call to return before continuing), so cancellation
is always honored at the report where `on_progress` returns `false`, even
at the very last report of the last file. Completed files stay staged, so
pulling the same model again resumes rather than restarts. `Inference::close`
waits for a pull (or a stream) in progress; neither is cancelled by `close`
itself.

A panic inside `on_chunk`/`on_progress` is caught and does not unwind
across the C ABI boundary (unwinding through `extern "C"` is undefined
behavior): it cancels the call and is resumed once the underlying FFI call
returns.

## Thread safety

`Database` is `Send + Sync` and safe for concurrent use from any thread,
like `*sql.DB` in Go: share one handle rather than opening one per thread.
`libantfly` runs in serialized threading mode
(`threading_mode() == THREADING_SERIALIZED`). Lite calls queue on a connection
and coordinate with other connections to the file. Streaming SQL cursors retain
their original snapshots while other connections publish new commits. Schema
or index changes wait for in-flight calls.

`close` takes `&self`, not `self` by value, specifically so it can be called
on a `Database` shared across threads (e.g. `Arc<Database>`) without every
other clone having to be dropped first -- calls made after (or racing) close
return `Error::InvalidArgument` rather than touching a freed handle.
`Drop` also closes, for callers who never need to close early. Both are
idempotent and safe to call concurrently or more than once.

Internally, `Database` gates calls through a small hand-rolled
reader/writer lock rather than `std::sync::RwLock`: `std`'s `RwLock` makes
no fairness guarantees, and on platforms like macOS a steady stream of
readers can starve a pending writer indefinitely, which would make `close`
hang under sustained concurrent read load. The internal gate instead blocks
*new* reads once a close is requested (like Go's `sync.RWMutex`), guaranteeing
close completes in bounded time.

Multiple writable Lite connections may remain open, including across processes.
Connections queue within a process; a kernel writer lease serializes complete
native operations across processes. `OpenOptions::busy_timeout` retries admission
while another process holds the writer lease or advances the allocator checkpoint,
like `sqlite3_busy_timeout`. This admission retry never replays a mutation body.
Closing a connection does not close another connection to the same file.

## API surface

- `Database::open`/`create` (with [`OpenOptions`]), plus `open_default`,
  `create_default`, `open_readonly`, `open_status_only`, `open_hosted`, and
  `create_hosted` convenience constructors.
- Raw `*_json` methods take `impl AsRef<[u8]>` and return `Vec<u8>`, matching
  the C ABI's JSON contract 1:1: `batch_json`, `lookup_json`, `get_raw`,
  `scan_json`, `search_json`, the packed wire search variants, schema/index/
  enrichment administration, graph queries, transactions, and maintenance
  (backup/export/import, check, compact, vacuum, stable snapshots).
- With the default `serde` feature, typed convenience methods
  (`status`, `capabilities`, `check`, `vacuum`, `compact`,
  `copy_stable_snapshot`, `pending_work_stats`, ...) parse those JSON
  payloads into typed structs, returning `TypedResult<T>` (an FFI error or a
  JSON decode error).
- Portable `.afb` bytes are plaintext even from encrypted storage. For a
  streaming encrypted copy, use `Database::backup_encrypted_file` with an
  independent archive keyring and `Database::import_encrypted_file` on an
  empty keyed destination. Use `Database::import_encrypted_file_pinned`
  to require an exact archive generation. Pass the trusted SHA-256 of
  the entire `.afe` file as 64 hexadecimal characters after the staging
  directory argument. Record a fresh digest after each rewrap or rekey.
- `restore`/`restore_file` stage a portable `.afb` backup into a new
  database, of the storage kind `RestoreOptions::storage` selects (a
  backup of either kind restores into either kind); `Database::backup`/
  `backup_to_file` produce one, and `Database::import_backup` imports one
  directly into an empty, already-open handle. `backup_to_file` streams all
  tables. `backup_to_file_json` accepts the table scope used by `backup_json`.
  Both file methods atomically replace the destination and require a library
  exporting `antfly_db_backup_file`.
- `db.import_backup_file(path, Some(digest))` streams a plaintext `.afb` into
  an empty database using its mounted storage keys. Pass the trusted SHA-256
  of the entire file in hex or `None` to omit the external pin. This method
  requires `antfly_db_import_backup_file`. Keep the archive and keyrings
  outside the destination directory because import replaces that directory.
- `Inference::open`/`open_default` (with [`InferenceOptions`]) open an
  embedded inference runtime with no database; `embed`, `rerank`, `chunk`,
  `generate`, `generate_batch`, `rewrite`, `decide`, `extract`, `read`,
  `list_models`, and `pull` mirror the `/ai/v1` inference HTTP API 1:1.
  `generate_stream` streams a generate request chunk by chunk, and both it
  and `pull` accept a callback that can cancel the call by returning
  `false`, surfaced as `Error::Cancelled`. See "Embedded inference without a
  database" above.

See the crate's rustdoc for the full method list.

## Testing

- `cargo test -p antfly-embedded` (no feature) runs only pure, non-linking
  tests (`tests/pure.rs`) -- value types, error name/description tables,
  and a compile-time `Database: Send + Sync` assertion. It needs no dylib.
- `cargo test -p antfly-embedded --features libantfly` additionally runs:
  - `tests/errors.rs`: cross-checks `Error`'s names/descriptions against the
    live `antfly_error_code_name`/`antfly_error_code_description`, plus ABI
    validation and struct-size checks.
  - `tests/concurrency.rs`: a handle shared by threads doing batch/search/
    scan/lookup/stats/run-until-idle concurrently, close racing in-flight
    calls, and `busy_timeout` behavior.
  - `tests/conformance.rs`: runs every case under
    `zig/pkg/antfly-embedded/capi-conformance/cases/*.json` (see that directory's
    README), the same declarative suite every language binding runs, plus a
    standalone test that restores a backup into directory storage and
    reopens it.
  - `tests/inference.rs`: `Inference::open`/`open_default`, chunk/embed/
    generate/generate_stream/pull error mapping (including the JSON error
    body carried on `InferenceError` and `Error::Cancelled` from a
    cancelled `generate_stream`/`pull`), use-after-close and double-close,
    plus preconditioned tests that skip rather than fail when unmet:
    embedding with a locally installed `Qwen/Qwen3-Embedding-0.6B-GGUF*`
    model, streaming/cancelling generation with a locally installed
    `ggml-org/gemma-4-e2b-it-gguf*` model, and pulling a real model from
    the network (including cancelling on the first progress report, which
    reliably fails with `Error::Cancelled` and leaves the model uninstalled)
    when `ANTFLY_INFERENCE_PULL_TEST_MODEL` is set.

Some conformance/concurrency cases (full-text search under concurrent write
pressure) need substantially more native stack than a typical fixed-size OS
thread gets by default; these tests run their bodies on an explicitly
large-stack thread rather than relying on the test harness's default.

## SQLx and multiple tables

Enable `sqlx` and `libantfly` for the SQLx 0.9 driver (Rust 1.94 or newer):

```rust
use antfly_embedded::sqlx::{Antfly, AntflyConnectOptions};
use sqlx::ConnectOptions;

let mut connection = AntflyConnectOptions::new("app.aflite").connect().await?;
sqlx::query::<Antfly>("CREATE TABLE people (id BIGINT PRIMARY KEY, name TEXT)")
    .execute(&mut connection).await?;
sqlx::query::<Antfly>("INSERT INTO people (id,name) VALUES ($1,$2)")
    .bind(1_i64).bind("Ada").execute(&mut connection).await?;
let rows = sqlx::query::<Antfly>("SELECT id,name FROM people")
    .fetch_all(&mut connection).await?;
```

SQLx can open independent connections alongside a `Database` used for
documents, search, or inference. Each path-opened SQLx connection owns a SQL
session and borrows the process storage owner for its canonical file path and
compatible open settings; its default busy timeout is five seconds. To use an
existing handle and its settings, pass
`AntflyConnectOptions::new(path).with_database(Arc::clone(&database))`.
Connections never explicitly close a shared handle.

Compatible independent connections share their catalog and index caches in
process. An external commit or file replacement refreshes the shared generation
under the kernel lease. Reclamation runs through the shared maintenance owner,
so a foreground refresh does not publish an extra reclamation checkpoint.
Connections with different storage settings retain separate owners and refresh
after a different owner commits.
To compare both modes with one and four connections, run the manual benchmark:

```sh
cargo test -p antfly-embedded --release --features libantfly,sqlx \
  --test sql_scaling -- --ignored --nocapture
```

`AntflyPool`, transactions, nested savepoints, `query`, `query_as`, streaming,
prepare/describe, and SQLSTATE database errors use native SQL sessions.
Native work runs on a dedicated worker with the required native stack,
keeping FFI calls off Tokio executor threads. File owners are shared across
pooled connections. Idle pool health checks inspect the worker lifetime without
entering the native database fence. Pending rollback cleanup still completes
before reuse, so the default `test_before_acquire(true)` remains safe.
Integer bindings and decoding preserve signed 64-bit
values. Byte parameters represent UTF-8 text; JSON uses `serde_json::Value`.
The upstream `query!` macro does not register custom database drivers; use
runtime queries and the driver's describe support.

With `serde`, `Database` provides `create_table_json`, `list_tables_json`,
`drop_table`, and database-level `sql_json`. `open_table` returns a table
handle borrowing its database; existing document, schema, index, enrichment,
and search methods operate on that table. Close handles before dropping
their tables.

Portable `.afb` archives back up the entire database: its table catalog,
schemas, documents, indexes, enrichments, and constraint records. Call backup
on the database handle. Restore publishes all tables together into either
Lite or directory storage; import requires an empty database with no open
table handles, SQL sessions, or cursors. Table handles cannot export or import
backups.

See [the native SQL contract](../../../zig/CAPI.md#database-sql) for
READ COMMITTED, transactional DDL restrictions, and commit outcomes.

## Cypher and SQL graph composition

`graph_catalog_json`, `cypher_json`, and `graph_write_status_json` (with the `serde` feature) expose durable named graphs, Cypher queries and mutations, and
transaction receipts through libantfly. Catalog requests use `action` (`put`,
`get`, `list`, `drop`), a graph `name`, and a `definition` for puts. Replacement
and drop require the current decimal-string `expected_revision`.

Queries use the same request contract as the server: `query`, `parameters` or
lossless `typed_parameters`, optional limits, and `write_request_id`. Results
contain tagged graph values; integer values are decimal strings. Native writes
return a commit receipt. Retain the request ID and resolve an unknown outcome
through the status method instead of replaying the query. `cypher::GraphError` preserves
the diagnostic code, span, outcome, and transaction ID when available.

Local SQL supports `GRAPH_TABLE` over these catalogs, including ordinary-table
joins and staged SQL rows in an explicit transaction. Graph definitions pin
local table and graph-index identities across reopen. Raw embedded calls reject
protected tables; authenticated principal queries use the server API.

See [the Cypher contract](../../../zig/CYPHER.md) for grammar, mapping, value,
mutation, and deployment semantics.
