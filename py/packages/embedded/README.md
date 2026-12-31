# antfly-embedded

Python binding for embedded Antfly databases and inference, built on the stable
`libantfly` C ABI. The Python code uses plain `ctypes`, without a compiled
extension or `cffi` dependency. Release wheels bundle platform-specific
`libantfly` binaries. `ctypes.CDLL` releases the GIL
for the duration of each foreign call, allowing parallel calls from Python
threads against one handle.

```python
import antfly_embedded

with antfly_embedded.create("my.aflite") as db:
    db.batch([antfly_embedded.WriteIntent(key="doc:1", value=b'{"title":"hi"}')], timestamp=1)
    db.run_until_idle()
    print(db.lookup("doc:1"))
```

`import antfly` refers to the separate `antfly-sdk` package (the network
client). This package's import name is `antfly_embedded`.

## Installing libantfly

Release platform wheels bundle the Apache-2.0 `libantfly` library.
Prebuilt embedded packages support Linux x86-64 and ARM64 with glibc 2.28
or newer, and macOS ARM64. Windows, Intel macOS, and Alpine/musl do not
have prebuilt language packages. The native release archive matrix is
separate; a source build or native archive does not imply wheel/npm support.
 Installing this binding does not add
public CLI commands. Source checkouts and the
pure-Python development wheel need a built copy of the shared library. At
import time, `antfly_embedded`
locates it using this order (first match wins):

1. **`ANTFLY_LIBRARY`** environment variable: an explicit path to the shared
   library file. If set but the file does not exist, discovery fails
   without falling back to any other mechanism -- an explicit override that
   points nowhere is treated as a configuration error, not a hint to keep
   guessing.
2. **`ANTFLY_LIB_DIR`** environment variable: a directory containing the
   platform-appropriate library file.
3. The wheel's bundled `antfly_embedded/_lib/` directory.
4. **`zig/zig-out/lib`**, found by walking up from this package's own
   location -- for development checkouts of the `antfly` monorepo.
5. The system dynamic linker's search path, via
   `ctypes.util.find_library("antfly")`.

Published wheel library names are `libantfly.dylib` (macOS ARM64) and
`libantfly.so` (Linux). Windows DLL discovery exists for custom builds;
there is no supported Windows wheel.

Call `antfly_embedded.validate_abi()` at startup to fail fast when the loaded
library's ABI version or `antfly_open_options` struct size does not match
the version this binding was written against. `create()`, `open()`,
`open_hosted()`, `create_hosted()`, `check_file()`, and
`copy_stable_snapshot_file()` all validate the ABI automatically before
touching the library.

## Storage kinds

`create()`/`open()`/`create_with_options()`/`open_with_options()` accept a
`storage=` argument (an `antfly_embedded.Storage`):

- `Storage.LITE` (the default): a single-file `.aflite` database.
- `Storage.DIRECTORY`: a normal single-node Antfly directory. Opening a
  missing directory path creates it; `create_with_options()` only has
  exclusive-create semantics for `Storage.LITE`, so creating directory
  storage surfaces the library's own error rather than being special-cased
  by this binding.

A portable backup (`backup()`/`db.backup_to_file()`) works across storage
kinds: `import_backup()` and the module-level `restore()`/`restore_file()`
accept a backup of either kind and can write it into either kind (`restore`
and `restore_file` take the destination's `storage=` too). `Storage.LITE`
destinations still require a `.aflite` path client-side; `Storage.DIRECTORY`
has no suffix requirement.

`backup()` returns **plaintext** bytes even from a keyed database. The SDK
borrows immutable archive bytes during `restore()` and `import_backup()`.
`backup_to_file("copy.afb")` streams plaintext and atomically replaces the
destination. Older libraries without `antfly_db_backup_file` buffer the
full export and require a new path. They raise `UnsupportedError` if
the target already exists, leaving the original file intact.
To import the plaintext file into an empty database with its own storage
keys, use `db.import_backup_file("copy.afb", source_sha256=digest)`. The
optional digest is the trusted SHA-256 of the entire file in hex. This
streaming import requires a library with `antfly_db_import_backup_file`.
Keep the archive and keyrings outside the destination directory because
import replaces that directory.

For encrypted backups,
stream an `.afe` file with a separate keyring
and import into a new keyed destination.

```python
db.backup_to_file("copy.afe", keyring=archive_keys, tables=["orders"])
with antfly_embedded.create("restored.aflite", file_keyring=destination_keys) as restored:
    restored.import_encrypted_file("copy.afe", keyring=archive_keys, source_sha256=inventory_sha256)
```

Supply `inventory_sha256` from a trusted record of the exported AFE file.
The optional `source_sha256` parameter covers the complete ciphertext,
including the wrapping envelope. Refresh it after rewrapping or rekeying.
An older native library without pinned import raises `UnsupportedError`
when a pin is requested. The default table is always included alongside
the selected named tables.

## Embedded inference (no database)

`antfly_embedded.Inference` runs the same embedded inference runtime as a
`local_runtime=True` Lite handle, but standalone -- no database, no
`.aflite` file:

```python
import antfly_embedded

with antfly_embedded.Inference.open() as inf:
    print(inf.chunk({"input": "Ants live in colonies. Workers gather food."}))
    print(inf.embed({"model": "Qwen/Qwen3-Embedding-0.6B-GGUF", "input": ["hello"]}))
```

`Inference.open()` takes keyword-only options: `models_dir` (defaults to
`$ANTFLY_INFERENCE_MODELS_DIR`, else `~/.antfly/inference/models`),
the same `host_budget_mb`/`backend_budget_mb`/`process_memory_budget_mb`/
`combined_budget_mb`/`kv_budget_mb`/`scratch_budget_mb` resource-budget
overrides as `OpenOptions` (0 means automatic), and `call_timeout_ms` (a
per-call deadline; 0 means none -- see "Inference runs in-process" below for
what it can and cannot interrupt). It raises `UnsupportedError` if this
build does not link the inference runtime or the runtime cannot start.

For decision question types and examples, see the
[typed decision guide](../../../docs/reference/decisions.md).

Each call takes the request JSON and returns the response JSON of the
matching `/ai/v1` route of the Antfly inference HTTP API: `embed()`,
`rerank()`, `chunk()`, `generate()`, `generate_batch()` (up to 128
non-streaming requests per call; per-item failures are reported in the
response, not raised), `rewrite()`, `decide()`, `extract()`, `read()` (documents, images, audio),
and `list_models()`. Requests accept the same `dict` / `str`
/ `bytes` JSON forms as `Database` methods, and responses honor the same
`raw=True` convention. `generate()` and `generate_batch()` requests always
return complete responses; `"stream": true` raises `InvalidArgumentError`
-- use `generate_stream()` to stream.

On failure, the C API still returns a JSON error body (`{"error": ...,
"message": ...}`); this binding folds it into the raised exception's
message rather than discarding it, using the same `AntflyError` subclasses
as `Database` (a missing model raises `NotFoundError`, for example).

### Streaming generation

`generate_stream(request, on_chunk)` streams a generate call; it sets
`"stream": true` for you (do not set it in `request`). `on_chunk` is called
synchronously on the calling thread for each chunk -- the parsed JSON of a
`chat.completion.chunk` -- as the model produces tokens:

```python
def on_chunk(chunk):
    print(chunk["choices"][0]["delta"].get("content", ""), end="")


with antfly_embedded.Inference.open() as inf:
    inf.generate_stream(
        {"model": "ggml-org/gemma-4-e2b-it-gguf:gguf:Q4_0", "messages": [{"role": "user", "content": "hi"}]},
        on_chunk,
    )
```

A request rejected before generation starts (such as a missing model) fails
like `generate()`, with the runtime's JSON error folded into the exception.
A failure partway through the stream raises `InternalError` with a
`STREAM_FAILED` body. On success `generate_stream()` returns `None` -- there
is no final response body, only the chunks already delivered to `on_chunk`.

### Pulling models

Models are not downloaded automatically. `pull(request, progress=None)`
downloads one from the Hugging Face Hub into the handle's models directory,
like `antfly inference pull` (`request = {"model": "owner/name[:variant]",
...}`); `close()` waits for it. Pass `progress=callable` to receive an
`antfly_embedded.PullProgress` (`model`, `file`, `bytes_downloaded`,
`total_bytes`, `files_done`, `files_total`, `cached`) synchronously on the
calling thread as each file starts, every 16 MiB, and as it completes.
Completed files stay staged across a cancelled or interrupted pull, so
pulling the same model again resumes rather than restarts.

### Cancellation

`pull()`'s `progress` callback and `generate_stream()`'s `on_chunk` callback
can stop the call in progress by returning `False` (returning `None` or
`True`, including implicitly by falling off the end of the function, keeps
going -- existing callbacks that don't return anything keep working
unchanged). A cancelled call raises `antfly_embedded.CancelledError`.
Cancellation only takes effect at the next report -- for `pull()`, each
file's start, every 16 MiB, and its end; for `generate_stream()`, each
chunk -- it does not interrupt work in progress between reports.

If the callback itself raises, this binding captures the exception, cancels
the call the same way, and re-raises the original exception once the
underlying C call returns; it never unwinds across the C ABI boundary, and
it takes priority over whatever error the call itself would otherwise
report.

`Inference` handles have the same threading contract as `Database` (see
"Threading" below): safe for concurrent use by multiple threads, and
`close()` (idempotent, safe to call repeatedly and concurrently) waits for
in-flight calls before releasing the handle. Calls made after `close()`
raise `InvalidArgumentError`. `progress`/`on_chunk` callbacks always run on
the calling thread, never a library-owned thread.

### Inference runs in-process

`libantfly` runs every inference backend -- including Metal, CUDA, and ONNX
-- in the calling process, on every backend, for both `local_runtime=True`
Lite handles and standalone `Inference` handles. There is no separate
worker process; `ANTFLY_INFERENCE_WORKER` is not used.

This is the trade SQLite makes for driver-backed extensions: once a call
reaches the device or driver it cannot be interrupted. `call_timeout_ms`
(and closing a handle) only take effect once the call returns; a call stuck
in the driver blocks close instead of being abandoned; and a GPU driver
fault terminates the process. Calls on CPU backends still stop
cooperatively. See `zig/CAPI.md`'s "Inference In Process" section for the
full rationale.

## JSON conventions

Request parameters accept a `dict`/`list` (serialized with
`json.dumps(..., separators=(",", ":"))`), a `str` (sent as UTF-8 bytes
as-is, for callers that already have a JSON string), or `bytes`/`bytearray`
(sent as-is). Plain identifiers such as keys, index names, and base64
artifact IDs are always `str`/`bytes`, never JSON-encoded.

Every JSON-returning method returns parsed JSON (a `dict`, `list`, or
scalar) by default. Pass `raw=True` to get the raw response bytes instead
(useful to avoid a decode/round-trip, or to inspect a response that failed
to parse). This is the one consistent scheme used everywhere in this
binding -- there is no separate family of `*_json`-suffixed methods, except
where the C ABI itself exposes two genuinely different entry points (for
example `batch()`, which takes typed `WriteIntent`s, versus `batch_json()`,
which takes the public Antfly batch request shape).

The four `*_wire` search methods (`dense_search_wire`, `text_match_wire`,
`text_term_wire`, `text_match_phrase_wire`) exchange a packed binary wire
format, not JSON, and always return raw `bytes`.

## Threading

A `Database` is safe for concurrent use by multiple threads; share one
handle rather than opening one per thread. `libantfly` runs in serialized
threading mode (`antfly_embedded.threading_mode() ==
antfly_embedded.THREADING_SERIALIZED`). Lite calls queue on a connection and
coordinate with other connections to the file. Streaming SQL cursors retain
their original snapshots while other connections publish new commits. Schema
or index changes wait for in-flight calls. `close()` waits for
in-flight calls on other threads to finish; calls made after `close()`
raise `InvalidArgumentError`. See `zig/CAPI.md`'s "Thread Safety" section
for the full C ABI contract.

Multiple writable Lite connections may remain open, including across processes.
Native operations queue within a process and take a kernel writer lease across
processes. Pass `busy_timeout=<seconds or datetime.timedelta>` to `create()`/`open()`
to retry admission while another process holds the writer lease or advances the
allocator checkpoint. This admission retry never replays a mutation body.
Closing one connection leaves others usable.

## Graph edges and index readiness

`batch_json()` accepts `graph_writes` and `graph_deletes` for individual edges.
Each operation names an existing graph index, source document, target document,
and edge type. A write may also contain `weight`, `created_at`, `updated_at`,
and `metadata_json` (a JSON string). These operations preserve the other edges
on the source document. For example:

```python
db.batch_json({"graph_writes": [{
    "index_name": "graph", "source": "node:a", "target": "node:b",
    "edge_type": "KNOWS", "metadata_json": '{"uuid":"1"}',
}]})
db.batch_json({"graph_deletes": [{
    "index_name": "graph", "source": "node:a", "target": "node:b",
    "edge_type": "KNOWS",
}]})
```

For document writes, omitting `_edges` preserves existing edges. Supplying
`_edges.<index>` replaces that document's edge set for the index; an empty
object or empty edge list clears it. `lookup()` returns stored document fields
without `_edges`, so a lookup result cannot be used to replace the full edge
set. Deleting a target document also removes its incident edges.

`status()["stats"]["indexes"]` and `stats()["indexes"]` include
`replay_applied_sequence` and `replay_target_sequence` for each index, along
with `replay_catch_up_required`, `catch_up_active`, and `catch_up_phase`.
These fields can be polled on an open handle to observe index progress.
Check `indexes_available` in the same `stats` object before using the index
list. If it is `false`, the apply lock was busy and that poll omitted the index
inventory; retry until it is `true` or your own deadline expires.

## API overview

- **Opening**: `create()`, `open()`, `open_readonly()`, `open_status_only()`,
  `open_hosted()`, `create_hosted()`, `open_with_options()`/
  `create_with_options()` (with an `OpenOptions` dataclass for advanced
  settings: storage kind, map size, TTL cleanup, inference resource
  budgets, busy timeout).
- **Data**: `batch()`, `batch_json()`, `lookup()`, `get_raw()`, `scan()`,
  `search()`, `stats()`, `aggregate_hits()`, `lookup_artifact()`,
  `get_schema()`/`set_schema()`, `extract_enrichments()`,
  `compute_enrichments()`.
- **Indexes/enrichments**: `list_indexes()`, `add_index()`,
  `delete_index()`, `list_enrichments()`, `add_enrichment()`,
  `delete_enrichment()`.
- **Graph**: `edges()`, `neighbors()`, `traverse_edges()`,
  `execute_graph_queries()`, `find_shortest_path()`,
  `find_k_shortest_paths()`, `match_pattern()`.
- **Transactions**: `begin_transaction()`, `write_transaction()`,
  `resolve_transaction()`, `transaction_status()`, `commit_version()`.
- **Status/maintenance**: `status()`, `capabilities()`,
  `pending_work_stats()`, `run_until_idle()`, `run_until_idle_status()`,
  `check()`, `vacuum()`, `compact()`, `copy_stable_snapshot()`,
  `replay_generated_enrichments()`.
- **Backup/restore**: `backup()`, `import_backup()`, `backup_to_file()`;
  module-level `restore()`, `restore_file()` (both accept `storage=` to
  select the destination kind).
- **Embedded inference (no database)**: `Inference.open()`, `embed()`,
  `rerank()`, `chunk()`, `generate()`, `generate_stream()`,
  `generate_batch()`, `rewrite()`, `decide()`, `extract()`, `read()` (documents, images, audio),
  `list_models()`, `pull()` (with a `PullProgress` dataclass for progress
  callbacks; both `pull()` and `generate_stream()` accept a callback that
  can cancel the call by returning `False`). See "Embedded inference (no
  database)" above.
- **Module-level, no handle needed**: `check_file()`,
  `copy_stable_snapshot_file()`, `decode_artifact_id()`, `abi_version()`,
  `threading_mode()`, `THREADING_SERIALIZED`, `validate_abi()`.
- **Errors**: `AntflyError` (with `.code` and `.name`, e.g.
  `"ANTFLY_BUSY"`) and one subclass per C ABI error code:
  `InvalidArgumentError`, `NotFoundError`, `VersionConflictError`,
  `IntentConflictError`, `TxnNotFoundError`, `BusyError`,
  `OutcomeUnknownError`, `UnsupportedError`, `StalledError`,
  `CancelledError`, `InternalError`. Unrecognized codes raise `AntflyError`
  directly.
- **Outcome receipts**: when `batch()`, `batch_json()`, or an autocommit
  `sql()` write fails with ANTFLY_OUTCOME_UNKNOWN, the `OutcomeUnknownError`
  (or `SQLStateError`, and the DB-API error mapped from either) carries
  `.outcome_receipt` (`None` when the call issued none). Resolve it on any
  handle for the same database with `db.outcome_receipt_status(receipt)`,
  which returns `OutcomeReceiptStatus.APPLIED` or `.NOT_APPLIED`, or raises
  `StalledError` while the uncertain commit is not reconciled yet (Lite:
  retry; directory database: close the issuing handle and reopen first).
  Call `db.forget_outcome_receipt(receipt)` once resolved; afterwards it can
  no longer be resolved.

`create()` provisions the default `full_text_index_v0` full-text index,
matching the server's table-create behavior, so `add_index()` is only
needed for indexes beyond that default. `open()` does not create missing
files or upgrade pre-release Lite layouts; unknown or invalid files fail
explicitly.

## Development

```sh
cd py/packages/embedded
uv sync
uv run ruff format --check .
uv run ruff check .
uv run pyright
ANTFLY_LITE_REQUIRE_LIBRARY=1 uv run pytest -q
```

Tests that need `libantfly` skip cleanly when it cannot be found, unless
`ANTFLY_LITE_REQUIRE_LIBRARY=1` is set, in which case they fail instead.
`tests/test_conformance.py` runs every case in
`zig/pkg/antfly-embedded/capi-conformance/cases/*.json` through this public API, the
same declarative cases the Go and Rust bindings run.

Use `uv run pytest --durations=25` to separate fixture setup from test calls.
The SQL FK/subquery regression keeps synchronous commits and checks reopen
persistence; `ANTFLY_EMBEDDED_SQL_STRESS=1` runs the original 400-transaction
stress workload. The ordinary case crosses the deletion boundary with nine
children and checks the surviving keys. A native C ABI regression separately
forces a runtime-generation refresh between the subquery and commit.

Resolver restore tests share only immutable backup bytes and a backup file.
Each restore API/storage combination gets its own database and verifies source
isolation after migration. Background-progress tests must observe the real
worker without calling `run_until_idle()`: the native Lite diagnostic
`pending_work_stats()["background_publications"]["maintenance_rounds"]` counts
namespace rounds reaching replay/idle completion, while `maintenance_errors`
reports failures. Stability checks require further rounds with unchanged
derived targets instead of assuming a fixed sleep was sufficient.

## SQL and multiple tables

The PEP 249 interface provides independent connections, native streaming
cursors, positional `:1`, `:2`, … parameters (also accepting native `$1` syntax), and SQLSTATE-bearing exceptions:

```python
from antfly_embedded import dbapi

connection = dbapi.connect("app.aflite")
cursor = connection.cursor()
cursor.execute("CREATE TABLE people (id BIGINT PRIMARY KEY, name TEXT)")
cursor.execute("INSERT INTO people (id,name) VALUES (:1,:2)", (1, "Ada"))
connection.commit()
for row in cursor.execute("SELECT id,name FROM people"):
    print(row)
connection.close()
```

Connections own independent SQL sessions and use READ COMMITTED transactions.
Compatible connections to the same canonical file path share a process storage
owner, catalog/index caches, and maintenance worker.
By default, the first data statement starts a transaction; `commit()` and
`rollback()` finish it. `autocommit=True` executes statements independently.
DDL outside an active transaction commits immediately. Closing a connection
discards its staged writes. `fetchmany`, `fetchall`, and iteration read every
cursor page, including queries longer than 128 rows. Integers preserve all
signed 64 bits. SQL NULL maps to `None`; JSON maps to Python values.

`Database.create_table`, `list_tables`, `open_table`, and `drop_table` expose
the same catalog for document workloads. Table handles reuse all existing
document, schema, index, enrichment, and search methods. Close them before
dropping a table; database close invalidates them.

Portable `.afb` archives back up the entire database: its table catalog,
schemas, documents, indexes, enrichments, and constraint records. Call backup
on the database handle. Restore publishes all tables together into either
Lite or directory storage; import requires an empty database with no open
table handles, SQL sessions, or cursors. Table handles cannot export or import
backups.

See [the native SQL contract](../../../zig/CAPI.md#database-sql) for
savepoints, supported isolation, and unknown commit outcomes.

### Reading encrypted relational columns

For an enrolled relational table in a configured directory database,
`db.protected_table("reports").select(...)` exposes only public columns by
default. To include protected columns, pass `decrypt=True` and a signed
read proof granting decryption of every private column used in the query.
The proof's projection also applies to predicates and expressions.

```python
reports = db.protected_table("reports")
result = reports.select(
    signed_read_proof,
    "SELECT notes, octet_length(notes) FROM reports WHERE visits = $1",
    [4],
    decrypt=True,
)
```

Direct `bytea` results use PostgreSQL hex text such as `\x00ff`.
With `raw=True`, the result is the JSON response as bytes. Treat either
result as plaintext. A native library without decrypted SQL support
raises `UnsupportedError` if you request it.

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

### Inspecting retained encryption keys

After a rotation, use the version from the table's file inventory to inspect a
retained generation. The original unsuffixed file has version `None`.

```python
table = db.protected_table("reports")
inventory = table.file_inventory(operator_secret=secret)
for generation in inventory["file_generations"]:
    if generation["role"] == "retired" and generation["presence"] == "file":
        report = table.retired_key_dependencies(generation["version"], operator_secret=secret, timeout_ms=60_000)
        descriptors = report["key_dependencies"]
```

The report includes authenticated file and field descriptors, just like
`table.key_dependencies(operator_secret=secret, include_descriptors=True)`
for the active generation. Keep both historical wrapping keys available for
verification. A missing or unverifiable predecessor cannot establish that a
key is safe to retire.

`rewrap_key`, `verify_retired_file`, `retired_key_dependencies` and
`reclaim_retired_file` accept a keyword-only `timeout_ms` from 1 to
4,294,967,295. The budget applies to one native call. A library without
deadline support raises `UnsupportedError` when a timeout is requested.
Omit the keyword to use the existing unbounded API. After a timeout,
inspect the file inventory and retry with the same key ID or generation
and envelope digest. A timeout alone does not establish whether a change
was published.

### Staging a file wrapping key change

For a single call use `table.rewrap_key("file", "next", operator_secret=secret)`.
To control publication, persist a fresh nonzero operation ID such as
`secrets.token_hex(16)` before the first attempt. Keep it and the target
key ID fixed on retries. Staging fences writes to the source until publication
or cancellation. The staged options apply only to file keys.

```python
def policy_hex(value):
    return (value.encode("utf-8") if isinstance(value, str) else bytes(value)).hex()


options = dict(operator_secret=secret, operation_id=operation_id, timeout_ms=60_000, max_file_bytes=1 << 30)
table.rewrap_key("file", "next", stage_only=True, **options)
stage = table.policy()["file_rewrap"]
if policy_hex(stage["operation_id"]) != operation_id or stage["successor"]["wrapping_key_id"] != "next":
    raise RuntimeError("unexpected file rewrap")
claim = {
    "version": policy_hex(stage["successor"]["version"]),
    "file_envelope_sha256": policy_hex(stage["verified_envelope_sha256"]),
}
# Save the claim with the operation before verification and publication.
table.rewrap_key("file", "next", stage_only=True, verified_successor=claim, **options)
table.rewrap_key("file", "next", verified_successor=claim, **options)
```

With the saved claim, verification and publication require the exact file.
Retry publication with that claim after a lost reply. Staging and verification
return `True`. A completed publication or cancellation retry returns `False`.
To cancel before publication, pass the same key ID, `operator_secret`,
`operation_id` and `cancel=True`. Omit the claim, `stage_only` and
`max_file_bytes`. The optional file limit is a positive 64-bit unsigned
byte count for copying and verifying the successor. Older native libraries
raise `UnsupportedError` for staged calls, even without a timeout.

### Recovering a plaintext migration

`db.pending_plaintext_migrations(operator_secret=secret)` and the
`pending-migrations` command in `scripts/managed_lifecycle.py` report each
candidate's `file_id` and its private staging directory's `stage_id`.
To abandon an unverified copy, pass its `file_id` to `db.cancel_plaintext_copy`
or use `--cancel --copy-file-id` with the single-store or fleet runner.
The runner records `stage_id` to confirm cleanup after an interruption.
For a bounded conversion call `db.migrate_plaintext_table` with
`stage_only=True`, a fresh 32-character lowercase hexadecimal `operation_id`,
`max_rows` between 1 and 256 and the last acknowledged `after_rows`
(initially zero). Repeat the same window if the response is lost.
Optional `timeout_ms` and `max_batch_bytes` limit one call. Each pending
key and encoded record must fit the requested batch, up to 2 MiB.

Once the final page reports `verified=True`, save the matching entry from
`pending_plaintext_migrations`. Check the table, operation, approved source
digest and file identity before accepting the entry. A verified reservation
can be checked and published after unmounting the plaintext source.

```python
receipt = db.finish_plaintext_migration(
    "reports", schema, reservation=approved_entry,
    operator_secret=secret, publish=False, timeout_ms=60_000,
)
assert receipt["file_id"] == approved_entry["file_id"]

db.finish_plaintext_migration(
    "reports", schema, reservation=approved_entry,
    operator_secret=secret, publish=True, timeout_ms=60_000,
)
```

These calls cannot create another copy. If the publication response is
lost, reconcile the active file and pending inventory before retrying.

Migration supports released plaintext stores. Partial encrypted state from
intermediate PR builds is unsupported. In particular, cancellation checkpoints
without `stage_id` cannot resume. Keep the source and keys available while
reconciling those copies before starting a new operation.

### Verifying an offline fleet

From an Antfly source checkout with the embedded package installed, keep
writers stopped and use the original rollout plan and private state directory.
For example, to check a completed rotation against an approved dry-run report,
run the following command from the repository root.

```sh
python scripts/managed_fleet.py --plan fleet.json --state-dir rotation-state \
  --operator-secret-file fleet.secret --verify-phase complete \
  --expect-progress approved-progress.json
```

Use `--dry-run` separately to obtain the progress report without opening
stores. Verification requires the requested phase to be durable before it
opens any store. It reopens each member with a receipt and leaves all
checkpoints unchanged. The JSON result includes `verified_members` and each
target's progress. For a cancelled rotation, untouched members have null
progress and do not count toward verification.

Use `--verify-phase verified` to check a retirement before reclaim and
`--verify-phase cancelled` to check a cancelled rotation. Verification
never reclaims files or resumes work. Check retained copies and backups
separately before retiring a wrapping key.

## Cypher and SQL graph composition

`graph_catalog_json`, `cypher_json`, and `graph_write_status` expose durable named graphs, Cypher queries and mutations, and
transaction receipts through libantfly. Catalog requests use `action` (`put`,
`get`, `list`, `drop`), a graph `name`, and a `definition` for puts. Replacement
and drop require the current decimal-string `expected_revision`.

Queries use the same request contract as the server: `query`, `parameters` or
lossless `typed_parameters`, optional limits, and `write_request_id`. Results
contain tagged graph values; integer values are decimal strings. Native writes
return a commit receipt. Retain the request ID and resolve an unknown outcome
through the status method instead of replaying the query. `GraphError` preserves
the diagnostic code, span, outcome, and transaction ID when available.

SQL datetime properties use integer epoch nanoseconds in Cypher; pass integers
for CREATE, MERGE, and SET. Timestamp strings remain available through SQL.
Cypher node writes reject native ingestion controls `_edges` and `_embeddings`;
use relationship patterns and the native batch API respectively. Relationship
IDs are opaque and remain stable across property updates and reopening.

Local SQL supports `GRAPH_TABLE` over these catalogs, including ordinary-table
joins and staged SQL rows in an explicit transaction. Graph definitions pin
local table and graph-index identities across reopen. Raw embedded calls reject
protected tables; authenticated principal queries use the server API.

See [the Cypher contract](../../../zig/CYPHER.md) for grammar, mapping, value,
mutation, and deployment semantics.
