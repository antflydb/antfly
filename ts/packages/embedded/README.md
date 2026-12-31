# @antfly/embedded

Node.js binding for embedded Antfly databases and inference -- the stable `libantfly` C ABI --
using [koffi](https://koffi.dev) for FFI (prebuilt binaries, no node-gyp).
Applications embed a live `.aflite` database directly in the Node process
instead of talking to the network SDK.

**Node-only.** This package uses koffi to load a native shared library and
does not work in browsers. Antfly Lite also ships a separate WebAssembly
build for browser use; this package is unrelated to that build.

## Installation

```bash
pnpm add @antfly/embedded
```

Published platform packages include the Apache-2.0 `libantfly` library,
without installing CLI commands or an unused worker executable.
Prebuilt embedded packages support Linux x86-64 and ARM64 with glibc 2.28
or newer, and macOS ARM64. Windows, Intel macOS, and Alpine/musl do not
have prebuilt language packages. The native release archive matrix is
separate; a source build or native archive does not imply wheel/npm support.
 Source checkouts
can build the shared library with "Library discovery" below. From the
`antfly` monorepo source tree, build it
with `cd zig && zig build libantfly` (produces `zig/zig-out/lib/libantfly.*`);
this package does not build it for you.

## Quick start

```typescript
import { create, THREADING_SERIALIZED, threadingMode } from "@antfly/embedded";

// `await using` calls Symbol.asyncDispose, which closes the handle.
await using db = await create("my.aflite");

await db.batch(
  [{ key: "doc:1", value: { title: "hello", body: "world" } }],
  BigInt(Date.now()) * 1_000_000n // nanoseconds
);

const doc = await db.lookup("doc:1"); // parsed JSON
const raw = await db.lookupRaw("doc:1"); // raw JSON bytes (Buffer)

const hits = await db.search({
  full_text_search: { match: { field: "body", text: "world" } },
  limit: 5,
});

console.log(threadingMode() === THREADING_SERIALIZED); // true
```

Without top-level `await using` support, call `close()` explicitly (ideally
in a `finally` block), or rely on the best-effort `FinalizationRegistry`
cleanup as a last resort.

## Async-first, thread-safe by design

Every operation that touches an open handle is **async** and runs on koffi's
native worker thread pool via `fn.async(...)`, so database work never blocks
the Node event loop and concurrent calls actually run in parallel. Only cheap
metadata calls that never touch a handle -- `abiVersion()`, `threadingMode()`,
`validateAbi()`, `errorCodeName()` / `errorCodeDescription()` -- are
synchronous.

`libantfly` runs in **serialized threading mode** (`antfly_threading_mode()`
== `THREADING_SERIALIZED`, like `sqlite3_threadsafe()`): any thread may call
any function on any handle concurrently. Reads (`lookup`, `search`, `scan`,
`stats`, ...) run in parallel with each other and with writes; writes on one
handle queue behind each other instead of failing with `BusyError`; and
schema/index/enrichment changes wait for in-flight calls. See
`zig/CAPI.md`'s "Thread Safety" section for the full contract. A `Database`
is safe to share across any number of concurrent async operations -- open one
handle per file, not one per call.

### koffi's worker thread pool size

koffi dispatches async calls through Node's native async-work queue, which
runs on **libuv's shared threadpool** (the same pool used by `fs`, `dns`,
`zlib`, and `crypto.pbkdf2`). Its default size is 4 threads
(`UV_THREADPOOL_SIZE`, max 1024). If your application needs more than 4
truly concurrent native calls in flight (across `@antfly/embedded` and any other
libuv-threadpool consumer), set `UV_THREADPOOL_SIZE` **before the Node
process starts** (it cannot be changed at runtime):

```bash
UV_THREADPOOL_SIZE=16 node app.js
```

`koffi.config()` additionally controls per-call memory pool sizing
(`async_stack_size`, `async_heap_size`, `resident_async_pools`,
`max_async_calls`) but does not change the number of worker threads; the
defaults are sufficient for this binding since `antfly_buffer` outputs are a
small fixed-size struct (the pointed-to bytes are heap-allocated by
`libantfly`, not stack/heap-marshaled by koffi).

### Close semantics

`db.close()` is idempotent and safe to call concurrently. It:

1. Immediately rejects (with `InvalidArgumentError`) any new call made after
   `close()` has started.
2. Waits for every call this binding has already dispatched (queued on
   koffi's worker pool, or actively executing) to settle.
3. Only then calls the native `antfly_db_close`, and marks the handle closed.

This extra bookkeeping exists because `antfly_db_close` only drains C calls
that have already **entered** the library; a koffi async call can be queued
on the libuv threadpool but not yet dequeued ("entered") when `close()`
starts. Freeing the handle while such a call is still queued would be a
use-after-free once that call finally runs. `@antfly/embedded` tracks its own
in-flight promises (comparable to the Go binding's `sync.RWMutex` held around
every call, exclusively in `Close`) so this can never happen.

`await using` (`Symbol.asyncDispose`) calls `close()` for you. A
`FinalizationRegistry` also closes the handle as a best-effort fallback if a
`Database` is garbage-collected without an explicit `close()` -- do not rely
on this for anything but leak mitigation; it is not deterministic.

## Library discovery

`@antfly/embedded` resolves the `libantfly` shared library in this order:

1. **`ANTFLY_LIBRARY`** environment variable -- an exact file path. Throws if
   the file does not exist (fails loudly rather than silently falling
   through).
2. **`ANTFLY_LIB_DIR`** environment variable -- a directory expected to
   contain the platform library file (see below). Throws if the file is
   missing from that directory.
3. The installed Apache **`@antfly/embedded-<platform>`** package's `lib/` directory,
   resolved via `require.resolve`.
4. **`zig/zig-out/lib/`** found by walking up from this package's own
   directory -- for running against a local `antfly` monorepo source
   checkout.
5. The bare **system loader name**, resolved by the OS's normal shared
   library search path (`LD_LIBRARY_PATH` / `DYLD_LIBRARY_PATH` / `PATH` /
   rpath), matching the Go binding's fallback.

Platform file names: `libantfly.dylib` (macOS), `libantfly.so` (Linux),
`antfly.dll` (Windows).

Call `resolveLibrary()` yourself to see which tier resolved and why, without
loading the library.

### Embedded inference

`libantfly` runs inference **in-process**, in the calling process, on every
backend -- Metal, CUDA, ONNX, and CPU alike -- for both `Database` (with
`localRuntimeConfigured: true`) and the standalone `Inference` handle below.
There is no separate worker process and no `ANTFLY_INFERENCE_WORKER`
variable to configure. This is the trade SQLite makes for extensions that
touch a GPU driver: a call that reaches the device or driver has no per-call
abort, so `callTimeoutMs` and `close()` only take effect once the call
returns, and a driver fault terminates the process. Calls on CPU backends
still stop cooperatively. (The `antfly` server instead runs these backends
in a worker process it can kill and restart; a library cannot do that to its
host program.) See `zig/CAPI.md`'s "Inference In Process" section for the
full rationale.

### `Inference`: embedded inference without a database

`Inference.open(options?)` starts the embedded inference runtime with no
database attached -- models load on first use and stay cached until
`close()`. Each call sends the request JSON and returns the response JSON of
the matching `/ai/v1` route of the Antfly inference HTTP API
(`specs/openapi/inference/api.yaml`):

```typescript
import { Inference } from "@antfly/embedded";

const inf = await Inference.open({ modelsDir: "/path/to/models" });
try {
  const { data } = (await inf.chunk({
    input: "Ants live in colonies. Workers gather food.",
  })) as { data: unknown[] };

  const embeddings = await inf.embed({ model: "owner/name", input: ["hello"] });
} finally {
  await inf.close();
}
```

For decision question types and examples, see the
[typed decision guide](../../../docs/reference/decisions.md).

- **Calls**: `embed`, `rerank`, `chunk`, `generate`, `generateBatch`,
  `rewrite`, `decide`, `extract`, `read` (documents, images, audio), `listModels` -- each with
  a bare form (parsed JSON) and a `...Raw` form (raw `Buffer`), following the
  same convention as `Database`. Binary inputs (images, audio) go inline in
  the request JSON, as base64 or `data:` URIs. Responses are always
  complete: a `generate` request with `"stream": true` rejects with
  `InvalidArgumentError` -- use `generateStream()` to stream.
- **Errors**: every failed inference call still gets a JSON error body from
  `libantfly` (`{"error": ..., "message": ...}`); this binding folds it into
  the thrown `AntflyError`'s message and exposes the parsed body as
  `.body`, in addition to the usual `.code`/`.codeName`. A model that is not
  installed rejects with `NotFoundError` (`.body.error === "MODEL_NOT_FOUND"`).
- **`generateStream(request, onChunk)`** streams a generate request (the
  same body as `generate()`, with `"stream"` set for you). `onChunk` is
  called **synchronously, on the calling thread**, once per streamed chunk
  (a parsed `chat.completion.chunk` JSON object). Returning `false` from
  `onChunk` stops generation early and the call rejects with
  `CancelledError`; a thrown error also stops generation and is rethrown.
  Like `pull()` below, `generateStream()` runs synchronously and blocks the
  Node event loop for its duration -- the same koffi callback-threading
  constraint applies, which is why this binding exposes a callback rather
  than an async iterator (an async iterator would need the call running off
  the JS thread, which a koffi callback cannot do safely). `generateStreamRaw`
  gives `onChunk` the raw per-chunk `Buffer` instead of parsed JSON.
- **`pull(request, onProgress?, signal?)`** downloads a model from the
  Hugging Face Hub into the handle's models directory, like
  `antfly inference pull`: `{ model: "owner/name[:variant]", variants?,
  token?, tasks?, capabilities?, projector?, maxArtifactBytes?,
  maxModelBytes? }` (as request JSON; field names follow the HTTP API, e.g.
  `"model"`). The optional `onProgress` callback is called synchronously, on
  the calling thread, as each file starts, every 16 MiB, and as it
  completes. Returning `false` from `onProgress` cancels the pull -- the
  call then rejects with `CancelledError`, and completed files stay staged,
  so a later `pull()` for the same model resumes rather than restarts; a
  thrown error also cancels the pull and is rethrown. The optional `signal`
  (`AbortSignal`) is a best-effort, honestly-limited convenience on top of
  that: because `pull()` blocks the JS thread for its whole duration, there
  is no way to interrupt it asynchronously the way `fetch(url, { signal })`
  can. An already-aborted signal rejects before the pull starts; otherwise
  it is only checked at the same report points as `onProgress` -- prefer
  returning `false` from `onProgress` when you need precise control.
  Unlike every other `Inference`/`Database` call, **`pull()` runs
  synchronously and blocks the Node event loop** for its duration -- this is
  intentional: JS execution is single-threaded, and a callback koffi
  delivers from a background thread (as happens for a call dispatched via
  `fn.async(...)`, which runs on koffi's worker thread pool) has to be
  queued back onto the JS main thread rather than invoked as a true
  blocking round-trip; per koffi's docs that queuing only runs "as soon as
  the event loop has a chance to run", which could reorder or delay a
  report arbitrarily relative to the (already-freed) native data it points
  to, or even deadlock. Calling synchronously keeps the whole call,
  including every callback invocation, on one OS thread throughout,
  matching the C API's "called on the calling thread" guarantee exactly.
  `close()` waits for a pull in progress.
- **Options**: `InferenceOptions` -- `modelsDir` (defaults to
  `$ANTFLY_INFERENCE_MODELS_DIR`, else `~/.antfly/inference/models`),
  the same `*BudgetMb` resource knobs as `Database`'s `OpenOptions`, and
  `callTimeoutMs` (a deadline per call; 0 means none).
- **Lifecycle**: `close()` is idempotent, safe to call concurrently, and
  waits for in-flight calls; `Inference` implements `AsyncDisposable`
  (`await using`), same as `Database`.

## ABI validation

`validateAbi()` checks that the loaded library's `antfly_abi_version()`
(expected: 2) and `antfly_open_options` struct size match what this binding
was compiled against, throwing `AbiMismatchError` otherwise. It runs
automatically before every open/create call and before `checkFile()`; call
it yourself at startup to fail fast.

## Storage kinds

Every open/create call accepts `storage` (`Storage.Lite`, the default, or
`Storage.Directory`) via `OpenOptions.storage`:

- `Storage.Lite` -- a single-file `.aflite` database (this package's usual
  use case).
- `Storage.Directory` -- a normal single-node Antfly directory. Directory
  storage is created by opening a missing path with `open`/`openWithOptions`;
  `create`/`createWithOptions` only create `.aflite` files.

To encrypt directory primary storage, pass the same owner and wrapping-key
file on each open. Each named table gets its own primary data key.

```ts
const db = await openWithOptions("./orders", {
  storage: Storage.Directory,
  directoryOwner: "billing/orders",
  directoryKeyring: "/run/secrets/antfly-directory-keys.json",
});
```

Restore encrypted data into an empty keyed handle with `db.importBackup()`
or `db.importEncryptedFile()`. Use encrypted volumes for secondary indexes,
artifacts, and scratch files. [Directory encryption](../../../zig/CAPI.md#encrypted-directory-primaries)

`db.backup({ tables: ["orders"] })` and
`db.backupToFile(path, { tables: ["orders"] })` include the default table and
the requested named tables. Both produce **plaintext** even from a keyed
database. The file method streams and atomically replaces the destination.
Older libraries without `antfly_db_backup_file` buffer the full archive and
require a new path. They raise `UnsupportedError` if the target already
exists, leaving the original file intact.
Use `db.backupEncryptedFile(path, archiveKeyring, { tables: ["orders"] })`
for streaming encrypted export. Keep import and restore buffers unchanged
until the promise settles.

To select an exact encrypted archive, pass the SHA-256 digest from trusted
recovery inventory as the third argument. The digest covers the complete
`.afe` file, including its key envelope. Record a new digest after rewrapping.
A library without pinned import support raises `UnsupportedError`.

```ts
await db.importEncryptedFile("orders.afe", archiveKeyring, {
  sourceSha256: inventory.sha256,
});
```

A portable `.afb` backup (`backup()`) round-trips across storage kinds: it
restores into either kind with the module-level `restore`/`restoreFile`, and
imports into an *empty* database of either kind with `importBackup()`.
Use `await db.importBackupFile(path, { sourceSha256: digest })` to stream
a plaintext `.afb` into the empty database under its own storage keys.
The optional digest is the trusted SHA-256 of the entire file in hex.
Keep the archive and keyrings outside the destination directory because
import replaces that directory. Libraries without streaming file import
raise `UnsupportedError`.

`restore(path, backup, { storage, replace })` and
`restoreFile(path, backupPath, { storage, replace })` select the destination
kind with `storage` (default `Storage.Lite`); the `.aflite` suffix is only
required client-side when the destination is `Storage.Lite`.

### Managed document and relational tables

Configure trusted authority on each directory handle before opening managed
tables, including before encrypted export or restore. Keep the signing secret
and operator methods in the trusted host. Request handlers should receive
only a signed proof for their principal, table, operation and projection.

```ts
await db.configureProtectedTables({
  database: "main", issuer: "hospital", auth_revision: 7n, catalog_epoch: 4n,
  file_keyring: "/run/secrets/files.json",
  field_keyring: "/run/secrets/fields.json",
}, signingSecret);

await db.createTable("reports", {
  storage_mode: "protected_document",
  managed_encryption: {
    field: "notes", read_role: "reader", write_role: "writer", decrypt_role: "doctor",
  },
});
const reports = db.protectedTable("reports");
const enrollment = await reports.policy();
// The trusted issuer uses enrollment to scope writeProof and readProof.
await reports.put(writeProof, "a", { visits: 3, notes: "follow up" });
const { value, version } = await reports.getVersioned(readProof, "a");
```

Read methods default to public data. Pass `true` as the third argument to
`get`, `getVersioned` or `getColumns` to request the private fields allowed by
the proof. Use the returned bigint version as the fourth argument to
`patch(proof, key, operations, expectedVersion)` for conditional document updates.
`batch(proof, writes)` atomically applies up to 1024 document writes and deletes.
Await `db.setProtectedTableRevisions(authRevision, catalogEpoch)` before
admitting new requests after revocation. Obtain fresh proofs for the new revisions.

For relational tables, `putColumns(proof, key, publicValues, columns)` takes
a map of all enrolled private column names to bytes. `getColumns` returns
`{ value, columns }`. Public reads return `columns: null`. `select(proof, sql, parameters)`
uses public columns. `selectDecrypted` applies the proof's private column
grants to projections, expressions and predicates. SQL bytea cells use
PostgreSQL hex text. The binding clears its temporary byte buffers and
releases native outputs with `antfly_buffer_free_zero`. Keep inputs unchanged
until the promise settles. Clear caller-owned secrets and returned byte
buffers after use. JavaScript strings and parsed JSON cannot be reliably erased.

For operator workflows, `keyDependencies(secret)` authenticates current keys
and `fileInventory(secret)` lists local generations. For a retained file,
`retiredKeyDependencies(secret, suffix)` authenticates both historical keys.
Both dependency reports include `file_envelope_sha256` and `field_envelope_sha256`
under `key_dependencies`. Use `rewrapKey(secret, request)`
to replace a wrapping key. Resume `rekeyField(secret, request)` with the same
operation and expected file IDs until complete. Verify each predecessor with
`verifyRetiredFile(secret, suffix)` before `reclaimRetiredFile(secret, suffix, digest)`.
The original file has an empty suffix. Supply the raw 32-byte envelope digest
from the cutover record for a retired generation. Reconcile retained backups
separately before retiring keys.

For a timed predecessor operation, pass `{ timeout_ms: 30000 }` as the
last argument to `retiredKeyDependencies`, `verifyRetiredFile` or
`reclaimRetiredFile`. Use `""` for the original suffix and supply the
digest before the timeout options when reclaiming. Use `undefined` in the
digest position only for a cancelled rewrap. A timed or staged `rewrapKey`
request puts `timeout_ms` directly in the request. If the library lacks
lifecycle support, the SDK raises `UnsupportedError` before sending the
timed operation or staged rewrap.

For staged rotation, set `stage_only: true`, `after_rows: 0n` and a fixed
`max_rows` on the rekey request. Advance `after_rows` to the last acknowledged
`rows_copied`. When `staged_file_id` appears the original file is still active.
Replace the cursor with `verified_successor: { file_id: staged_file_id, rows_copied }`
and keep `stage_only: true` to check the successor. Omit `stage_only` to
publish that same successor. Replay the identical request after a lost reply.

Both `rekeyField` requests and `stagePlaintextPage` windows accept optional
`copy_limits`. Set `timeout_ms` from 1 to 4,294,967,295 and
`max_batch_bytes` from 1 to 2,097,152. The byte budget covers pending keys
and encoded records. One record must fit. These limits apply to one call
and can change when retrying the same window.

To cancel field rotation, send `cancel: true` with the original operation ID,
expected file ID and wrapping key IDs. Omit the stage, cursor and verification
fields. Cancellation accepts only `timeout_ms` in `copy_limits`. If
`cleanup` is `"deferred"`, keep both wrapping keys available and retry the
same cancellation to finish verifying and removing the candidate.

To migrate a plaintext store, call `stagePlaintext(secret, schema, path, sha256)`
with a trusted hexadecimal source digest. Use `db.pendingProtectedMigrations(secret)`
to discover pending work, then `migratePlaintext` with the same arguments to
publish the verified copy. Each job reports a `stage_id` for its private
staging directory. For a copying or cancelling job, use
`cancelPlaintextCopy(secret, job.file_id)`. See [managed table recovery](../../../zig/ENCRYPTION.md#named-managed-tables-in-an-embedded-directory).

For bounded copies use `stagePlaintextPage(secret, schema, path, sha256, window)`.
Start with a fresh nonzero 16-byte `operation_id` in lowercase hex,
`after_rows: 0n` and `max_rows` from 1 to 256. Keep the operation ID and page
size fixed. Advance `after_rows` to the last acknowledged `rows` and retry
the same window after a lost reply. Keep large row counts as `bigint`.
Call `migratePlaintext` with the original arguments only after `verified`
is true. A library without the page API raises `UnsupportedError`.

To finish without the source, save the exact verified entry from
`db.pendingProtectedMigrations(secret)` and check it against the approved
import. Keep that reservation across retries. The SDK requires a matching
table and all recorded identities, including an explicit null `operation_id`
for an unbounded import.

```ts
const check = { publish: false, timeout_ms: 30000 };
await table.finishPlaintext(secret, schema, reservation, check);
// Recheck and publish that same candidate after approval.
await table.finishPlaintext(secret, schema, reservation, { ...check, publish: true });
```

If publication returns an uncertain result, check the active file ID and
pending reservations before retrying. A library without this operation
raises `UnsupportedError` and the SDK leaves the source untouched.

## JSON conventions

Every request parameter that accepts a JSON body (`request`, `config`,
`schema`, ...) accepts a plain object (JSON.stringify'd), a JSON string, or
raw UTF-8 bytes (`Buffer` / `Uint8Array`).

Every JSON-returning operation has two forms:

- The bare name (e.g. `lookup`, `search`, `status`) returns **parsed JSON**
  (typed as `unknown`, or a specific interface for `Status` /
  `Capabilities` / the maintenance reports).
- The `...Raw` suffix (e.g. `lookupRaw`, `searchRaw`, `statusRaw`) returns
  the **raw JSON bytes** as a `Buffer`, skipping the parse.

The packed **wire** searches (`denseSearchWire`, `textMatchWire`,
`textTermWire`, `textMatchPhraseWire`) are a different, non-JSON binary
format matching the server's wire protocol; they always take and return raw
bytes (`Buffer` / `Uint8Array`), never JSON.

`getRaw(key)` is the one exception to the naming scheme above: it mirrors
`antfly_db_get_raw` / the Go binding's `Raw(key)`, returning the document's
raw stored bytes (not JSON at all, since a document need not be JSON at the
storage layer).

Timestamps and versions that are `uint64_t` in the C ABI (`timestampNs`,
`expectedVersion`, `commitVersion`, `busyTimeoutMs`, ...) accept both
`number` and `bigint`; use `bigint` where precision matters; a nanosecond
Unix timestamp exceeds `Number.MAX_SAFE_INTEGER`, so `commitVersion()`
always returns `bigint`.

## Errors

Every failed call rejects with an `AntflyError` subclass carrying:

- `.code` -- the numeric `antfly_error_code`.
- `.codeName` -- the stable symbolic name, e.g. `"ANTFLY_BUSY"`, matching
  `antfly_error_code_name()`.
- `.message` -- built from `antfly_error_code_description()`.

Subclasses: `InvalidArgumentError` (1), `NotFoundError` (2),
`VersionConflictError` (3), `IntentConflictError` (4), `TxnNotFoundError` (5),
`BusyError` (6), `OutcomeUnknownError` (7, not safe to retry automatically --
the operation may have taken effect, but whether it applied or became durable
could not be confirmed),
`UnsupportedError` (8, not transient), `StalledError` (9, a bounded drain
like `runUntilIdle` made no progress and gave up), `CancelledError` (10, the
caller returned `false` from an `Inference.pull()` `onProgress` or
`Inference.generateStream()` `onChunk` callback -- a callback that throws
instead stops the operation the same way, but rejects with the thrown error
itself, not `CancelledError`), `InternalError` (255).

### Outcome receipts

When an autocommit SQL write (`sqlJson`, `Connection` outside a transaction)
ends with ANTFLY_OUTCOME_UNKNOWN, the rejection (`SqlError`, or
`OutcomeUnknownError` without a SQL diagnostic) carries `.outcomeReceipt`
(`undefined` when none was issued). Resolve it on any handle for the same
database with `db.outcomeReceiptStatus(receipt)`, which resolves to
`"applied"` or `"not_applied"`, or rejects with `StalledError` while the
uncertain commit is not reconciled yet (Lite: retry; directory database:
close the issuing handle and reopen first). Call
`db.forgetOutcomeReceipt(receipt)` once resolved; afterwards it can no
longer be resolved.

`batch`, `batchJson` and `batchJsonRaw` rejections carry `.outcomeReceipt`
too: they use `antfly_db_batch_with_receipt` and
`antfly_db_batch_json_with_receipt`, which return the receipt from the same
native call (the thread-local `antfly_last_error_outcome_receipt` cannot follow
an async call to a worker thread).

## API surface

Mirrors `go/pkg/embedded`'s surface idiomatically:

- **Open/create**: `create`, `open`, `openReadonly`, `openStatusOnly`,
  `openHosted`, `createHosted`, `openWithOptions`, `createWithOptions`, plus
  `OpenOptions` (including `storage`), `Storage`, `OpenMode`, `Profile`,
  `TxnStatus`, `GraphDirection`, `InferenceMode`, `THREADING_SERIALIZED`.
- **`Database`**: `close()`, `[Symbol.asyncDispose]`; `batch`/`batchJson`;
  `lookup`/`lookupRaw`/`getRaw`; `scan`/`search`/`stats`; `status`,
  `capabilities`, `check`, `pendingWorkStats`, `runUntilIdle` /
  `runUntilIdleStatus`, `replayGeneratedEnrichments`; `getSchema`/
  `setSchema`; `listIndexes`/`addIndex`/`deleteIndex` (returns `boolean`);
  `listEnrichments`/`addEnrichment`/`deleteEnrichment`; graph
  (`edges`/`neighbors`/`traverseEdges`/`executeGraphQueries`/
  `findShortestPath`/`findKShortestPaths`/`matchPattern`); wire searches
  (`denseSearchWire`/`textMatchWire`/`textTermWire`/`textMatchPhraseWire`);
  `aggregateHits`, `lookupArtifact`; `extractEnrichments`/
  `computeEnrichments`; transactions (`beginTransaction`/`writeTransaction`/
  `resolveTransaction`/`transactionStatus`/`commitVersion` -- 16-byte
  transaction ids accepted as a `Uint8Array(16)` or a 32-char hex string);
  `backup`/`importBackup`, `backupToFile`; `compact`/`vacuum`/
  `copyStableSnapshot`.
- **Module-level**: `checkFile`, `restore`/`restoreFile` (both take
  `RestoreOptions` -- `{ storage, replace }`), `copyStableSnapshotFile`,
  `decodeArtifactId`, `abiVersion`, `threadingMode`, `validateAbi`.
- **`Inference`**: `Inference.open(options?)`, `close()`,
  `[Symbol.asyncDispose]`; `embed`/`rerank`/`chunk`/`generate`/
  `generateBatch`/`rewrite`/`extract`/`read`/`listModels`
  (each with a `...Raw` form); `generateStream(request, onChunk)` /
  `generateStreamRaw`; `pull(request, onProgress?, signal?)`; plus
  `InferenceOptions`, `PullProgress`, `CancelledError`,
  `validateInferenceAbi`. See "Embedded inference" above.

See `src/index.ts` for the full export list and `src/types.ts` for typed
`Status` / `Capabilities` / report interfaces.

## Testing

```bash
pnpm run typecheck
pnpm run lint
pnpm run build
pnpm run test                                    # skips native-library tests cleanly if libantfly isn't found
ANTFLY_LITE_REQUIRE_LIBRARY=1 pnpm run test       # fails instead of skipping if libantfly isn't found
ANTFLY_LIBRARY=/nonexistent pnpm run test         # exercises the clean-skip path directly
```

`test/conformance.test.ts` runs every case under
`zig/pkg/antfly-embedded/capi-conformance/cases/*.json` through this public API,
mirroring `go/pkg/embedded/conformance_cgo_test.go`'s semantics, including the
`storage`-typed opens and the `import_backup`/`restore_open` cross-storage
cases. `test/storage.test.ts` adds coverage beyond conformance: restoring a
`.aflite` backup into directory storage and reopening it. `test/
concurrency.test.ts` covers mixed concurrent operations, `close()` racing
in-flight calls, `busyTimeoutMs` behavior, and that concurrent searches
overlap instead of serializing on the event loop. `test/errors.test.ts` and
`test/discovery.test.ts` include pure tests that need no native library at
all. `test/package.test.ts` builds and packs the package, then verifies CommonJS
and ESM discovery in isolated Node processes outside a checkout. It checks all
three platform packages and package-relative source discovery in installation
paths containing spaces, `#`, and `?`, without loading the fixture libraries. `test/inference.test.ts` covers the `Inference` handle: open/close,
calls that need no model (`chunk`, `listModels`), missing-model
`NotFoundError` for both `embed` and `generateStream`, `pull({})`/
streaming-`generate`/malformed-JSON-`generateStream` `InvalidArgumentError`
cases, an optional real-embedding test gated on a locally installed Qwen
model, an optional `generateStream` test gated on a locally installed Gemma
generate model (`~/.antfly/inference/models/ggml-org/gemma-4-e2b-it-gguf*`)
covering both a normal multi-chunk stream and cancelling after two chunks
(`CancelledError`, exactly two `onChunk` calls), and a network-gated
`pull()` test (`ANTFLY_INFERENCE_PULL_TEST_MODEL`, e.g.
`sparse-encoder-testing/splade-bert-tiny-nq-onnx`) that cancels on the first
progress report (`CancelledError`, model still absent from `listModels()`),
then pulls the same model to completion with progress callbacks.

## License

Apache-2.0

## SQL, Kysely, and multiple tables

`Connection` provides a promise-based SQL session over a `Database`:

```ts
import { create, Connection } from "@antfly/embedded";
const database = await create("app.aflite");
const connection = await Connection.open(database);
await connection.execute("CREATE TABLE people (id BIGINT PRIMARY KEY, name TEXT)");
await connection.transaction(async tx => {
  await tx.execute("INSERT INTO people (id,name) VALUES ($1,$2)", [1n, "Ada"]);
});
const result = await connection.query("SELECT id,name FROM people");
for await (const page of connection.stream("SELECT id,name FROM people", [], 128)) {
  console.log(page.rows);
}
await connection.close();
await database.close();
```

`query` reads all native cursor pages; `stream` yields bounded pages. Integer
columns use `bigint`, SQL NULL uses `null`, and JSON uses JavaScript values.
Use bigint parameters when values exceed JavaScript's safe integer range.
Errors carry `sqlstate` and an optional `transactionId`.

Install Kysely 0.29 and import the optional dialect subpath:

```ts
import { Kysely } from "kysely";
import { AntflyDialect } from "@antfly/embedded/kysely";
const sql = new Kysely<{ people: { id: bigint; name: string } }>({
  dialect: new AntflyDialect({ database }),
});
const people = await sql.selectFrom("people").selectAll().execute();
await sql.destroy(); // The caller still owns database.
```

For typed search relations, migration-table setup, and generated Kysely schema
interfaces, see the [Kysely reference](../sdk/docs/kysely.md) and
[`examples/kysely.mjs`](examples/kysely.mjs). The optional shared helpers live in
`@antfly/sdk/kysely`.

`createTable`, `listTables`, `openTable`, and `dropTable` expose the shared
document catalog. Table handles reuse existing schema, index, enrichment,
search, and document methods. Close them before dropping their tables;
database close invalidates them.

Portable `.afb` archives back up the entire database: its table catalog,
schemas, documents, indexes, enrichments, and constraint records. Call backup
on the database handle. Restore publishes all tables together into either
Lite or directory storage; import requires an empty database with no open
table handles, SQL sessions, or cursors. Table handles cannot export or import
backups.

See [the native SQL contract](../../../zig/CAPI.md#database-sql) for
READ COMMITTED, savepoints, transactional DDL restrictions, and commit outcomes.

## Cypher and SQL graph composition

`graphCatalogJson`, `cypherJson`, and `graphWriteStatus` expose durable named graphs, Cypher queries and mutations, and
transaction receipts through libantfly. Catalog requests use `action` (`put`,
`get`, `list`, `drop`), a graph `name`, and a `definition` for puts. Replacement
and drop require the current decimal-string `expected_revision`.

Queries use the same request contract as the server: `query`, `parameters` or
lossless `typed_parameters`, optional limits, and `write_request_id`. Results
contain tagged graph values; integer values are decimal strings. Native writes
return a commit receipt. Retain the request ID and resolve an unknown outcome
through the status method instead of replaying the query. `GraphError` preserves
the diagnostic code, span, outcome, and transaction ID when available.

Local SQL supports `GRAPH_TABLE` over these catalogs, including ordinary-table
joins and staged SQL rows in an explicit transaction. Graph definitions pin
local table and graph-index identities across reopen. Raw embedded calls reject
protected tables; authenticated principal queries use the server API.

See [the Cypher contract](../../../zig/CYPHER.md) for grammar, mapping, value,
mutation, and deployment semantics.
