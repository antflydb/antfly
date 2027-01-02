// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import { randomUUID } from "node:crypto";
import * as fsp from "node:fs/promises";
import { basename, dirname, join } from "node:path";
import { validateAbi } from "./abi.js";
import {
  checkCode,
  ErrorCode,
  errorFromCode,
  InternalError,
  InvalidArgumentError,
  OutcomeUnknownError,
  UnsupportedError,
} from "./errors.js";
import { GraphError } from "./graph-types.js";
import {
  callAsync,
  type DecodedBuffer,
  type JsonInput,
  jsonSlice,
  memoryJsonSlice,
  newBufferOut,
  parseJson,
  parseMemoryJson,
  type SliceArg,
  sliceOf,
  stringSlice,
  takeBuffer,
  toRawBytes,
  txnIdBytes,
  type Uint64Like,
  withArchive,
} from "./marshal.js";
import { loadNative, type NativeLibrary, storageKind } from "./native.js";
import {
  type PendingProtectedMigration,
  type ProtectedOperationRunner,
  ProtectedSession,
  ProtectedTable,
  protectedUint64,
} from "./protected.js";
import { SqlError } from "./sql-types.js";
import {
  type Capabilities,
  type CheckReport,
  type CompactReport,
  OpenMode,
  type OpenOptions,
  type OutcomeReceiptStatus,
  type PendingWorkStatus,
  Profile,
  type ReplayGeneratedEnrichmentsResult,
  type StableSnapshotReport,
  type Status,
  Storage,
  type TxnStatus,
  type VacuumReport,
  type WriteIntent,
} from "./types.js";

// antfly.h ANTFLY_OUTCOME_RECEIPT_APPLIED / ANTFLY_OUTCOME_RECEIPT_NOT_APPLIED.
const OUTCOME_RECEIPT_APPLIED = 1;
const OUTCOME_RECEIPT_NOT_APPLIED = 2;

const OPEN_FLAG_NO_SYNC = 1 << 0;
const OPEN_FLAG_TTL_CLEANUP = 1 << 1;
const OPEN_FLAG_REMOTE_PROVIDER_CONFIGURED = 1 << 2;
const OPEN_FLAG_LOCAL_RUNTIME_CONFIGURED = 1 << 3;
const OPEN_FLAG_GENERATED_ENRICHMENT_REPLAY = 1 << 4;

type NativeOptionsStruct = Record<string, unknown>;

function buildOpenOptionsStruct(native: NativeLibrary, opts: OpenOptions): NativeOptionsStruct {
  const options: NativeOptionsStruct = {};
  checkCode(native.openOptionsInit(options));

  options.storage_kind = storageKind(opts.storage);
  options.open_mode = opts.mode ?? OpenMode.Writer;
  options.profile = opts.profile ?? Profile.Native;

  let flags = 0;
  if (opts.noSync) flags |= OPEN_FLAG_NO_SYNC;
  if (opts.remoteProviderConfigured) flags |= OPEN_FLAG_REMOTE_PROVIDER_CONFIGURED;
  if (opts.localRuntimeConfigured) flags |= OPEN_FLAG_LOCAL_RUNTIME_CONFIGURED;
  if (opts.generatedEnrichmentReplay) flags |= OPEN_FLAG_GENERATED_ENRICHMENT_REPLAY;
  if (opts.ttlCleanup) flags |= OPEN_FLAG_TTL_CLEANUP;
  options.flags = flags;

  options.map_size = opts.mapSize ?? 0;
  options.inference_host_budget_mb = opts.inferenceHostBudgetMb ?? 0;
  options.inference_backend_budget_mb = opts.inferenceBackendBudgetMb ?? 0;
  options.inference_combined_budget_mb = opts.inferenceCombinedBudgetMb ?? 0;
  options.inference_kv_budget_mb = opts.inferenceKvBudgetMb ?? 0;
  options.inference_scratch_budget_mb = opts.inferenceScratchBudgetMb ?? 0;
  options.inference_process_memory_budget_mb = opts.inferenceProcessMemoryBudgetMb ?? 0;
  options.busy_timeout_ms = opts.busyTimeoutMs ?? 0;

  if (opts.ttlCleanup) {
    const ttl = opts.ttlCleanup;
    options.ttl_cleanup_enabled = ttl.enabled;
    options.ttl_cleanup_lease_owned = ttl.leaseOwned;
    options.ttl_cleanup_batch_size = ttl.batchSize ?? 0;
    options.ttl_cleanup_owner_id = stringSlice(ttl.ownerId ?? "");
    options.ttl_cleanup_lease_ttl_ms = ttl.leaseTtlMs ?? 0;
    options.ttl_cleanup_interval_ms = ttl.intervalMs ?? 0;
    options.ttl_cleanup_grace_period_ns = ttl.gracePeriodNs ?? 0;
  }

  return options;
}

/** Output counts of one enrichment by origin (`artifactOriginCounts`). */
export interface ArtifactOriginCount {
  name: string;
  kind: "asset" | "chunk" | "embedding";
  seeded: number;
  generated: number;
  external: number;
  pending: number;
}

/** One page of `artifactOriginCounts`. */
export interface ArtifactOriginCounts {
  documents: number;
  next: string | null;
  enrichments: ArtifactOriginCount[];
}

function keySlice(key: string | Uint8Array): SliceArg {
  return typeof key === "string" ? stringSlice(key) : sliceOf(toRawBytes(key));
}

function archivePin(digest: unknown): SliceArg {
  if (typeof digest !== "string" || !/^[0-9a-fA-F]{64}$/.test(digest))
    throw new InvalidArgumentError("Expected a 64-character hexadecimal sourceSha256");
  return stringSlice(digest);
}

function validateArchivePath(path: string, suffix: ".afb" | ".afe", keyring?: string): void {
  if (typeof path !== "string" || path.includes("\0") || !path.endsWith(suffix))
    throw new InvalidArgumentError("Invalid archive path");
  if (suffix === ".afe" && (typeof keyring !== "string" || !keyring || keyring.includes("\0")))
    throw new InvalidArgumentError("Invalid archive keyring path");
}

function backupTables(options: { tables?: string[] }): string[] | undefined {
  if (
    !options ||
    typeof options !== "object" ||
    Array.isArray(options) ||
    Object.keys(options).some((key) => key !== "tables")
  )
    throw new InvalidArgumentError("Expected backup options");
  const { tables } = options;
  if (tables !== undefined && (!Array.isArray(tables) || tables.some((t) => typeof t !== "string")))
    throw new InvalidArgumentError("Expected a table list");
  return tables;
}

function writeIntentValueBytes(w: WriteIntent): Buffer {
  if (w.delete || w.value == null) {
    return Buffer.alloc(0);
  }
  if (w.value instanceof Uint8Array) {
    return toRawBytes(w.value);
  }
  return Buffer.from(JSON.stringify(w.value), "utf8");
}

function toNativeWriteIntent(w: WriteIntent): NativeOptionsStruct {
  return {
    key: stringSlice(w.key),
    value: sliceOf(writeIntentValueBytes(w)),
    is_delete: Boolean(w.delete),
  };
}

/**
 * An embedded Antfly database handle.
 *
 * A Database is safe for concurrent use from any number of in-flight
 * promises: libantfly runs in serialized threading mode (see
 * threadingMode()) -- reads run in parallel, writes on one handle queue
 * behind each other, and schema/index changes wait for in-flight calls (see
 * zig/CAPI.md "Thread Safety"). All handle operations are async and run on
 * koffi's worker thread pool so they never block the event loop; see the
 * package README for a note on koffi's threadpool size.
 *
 * close() waits for every call this binding has dispatched (queued or
 * in-flight) to finish before freeing the native handle, and rejects new
 * calls immediately once close() has started. Node's own async FFI queueing
 * means a call can be queued but not yet "entered" the C library when
 * close() runs; libantfly's own close only drains calls that already entered
 * it, so this extra bookkeeping is required to avoid a use-after-free.
 */
export class Database implements AsyncDisposable {
  #native: NativeLibrary;
  #handle: unknown;
  #state: "open" | "closing" | "closed" = "open";
  #pending = new Set<Promise<unknown>>();
  #closeTask: Promise<void> | undefined;
  #finalizerToken: object = {};

  /** @internal use open()/create()/openHosted()/etc. instead of the constructor. */
  constructor(
    native: NativeLibrary,
    handle: unknown,
    readonly owner?: Database
  ) {
    this.#native = native;
    this.#handle = handle;
    finalizationRegistry.register(this, { native, handle }, this.#finalizerToken);
  }

  #run<T>(op: (handle: unknown) => Promise<T>): Promise<T> {
    if (this.#state !== "open") {
      return Promise.reject(new InvalidArgumentError("database handle is closed"));
    }
    const handle = this.#handle;
    const promise = op(handle);
    this.#pending.add(promise);
    const cleanup = () => this.#pending.delete(promise);
    promise.then(cleanup, cleanup);
    return promise;
  }

  // biome-ignore lint/suspicious/noExplicitAny: koffi function signatures vary per call site
  #invokeCode(fn: any, ...args: unknown[]): Promise<void> {
    return this.#run(async (handle) => {
      const code = await callAsync(fn, handle, ...args);
      checkCode(code);
    });
  }

  // biome-ignore lint/suspicious/noExplicitAny: koffi function signatures vary per call site
  #invokeBuffer(fn: any, ...args: unknown[]): Promise<Buffer> {
    return this.#run(async (handle) => {
      const out: DecodedBuffer = newBufferOut();
      const code = await callAsync(fn, handle, ...args, out);
      checkCode(code);
      return takeBuffer(this.#native, out);
    });
  }

  // SQL buffers must be released on failures as well as successful calls.
  // biome-ignore lint/suspicious/noExplicitAny: native signatures vary
  #invokeSql(fn: any, ...args: unknown[]): Promise<unknown> {
    return this.#run(async (handle) => {
      const out = newBufferOut();
      const code = await callAsync(fn, handle, ...args, out);
      const body = takeBuffer(this.#native, out);
      const value = body.length ? JSON.parse(body.toString("utf8")) : undefined;
      if (code && value?.error) {
        throw new SqlError(value.error, value.transaction_id, value.outcome_receipt);
      }
      if (code === ErrorCode.OutcomeUnknown && typeof value?.outcome_receipt === "string") {
        throw new OutcomeUnknownError(undefined, value.outcome_receipt);
      }
      checkCode(code);
      return value;
    });
  }
  sqlJson(request: JsonInput): Promise<unknown> {
    return this.#invokeSql(this.#native.dbSqlJson, jsonSlice(request));
  }
  // biome-ignore lint/suspicious/noExplicitAny: native signatures vary
  #invokeGraph(fn: any, ...args: unknown[]): Promise<unknown> {
    if (!fn)
      return Promise.reject(
        new UnsupportedError("This native library does not expose Cypher graphs")
      );
    return this.#run(async (handle) => {
      const out = newBufferOut();
      const code = await callAsync(fn, handle, ...args, out);
      const body = takeBuffer(this.#native, out);
      const value = body.length ? JSON.parse(body.toString("utf8")) : undefined;
      if (code && value?.code) throw new GraphError(value, code);
      checkCode(code);
      return value;
    });
  }
  graphCatalogJson(request: JsonInput): Promise<unknown> {
    return this.#invokeGraph(this.#native.dbGraphCatalogJson, jsonSlice(request));
  }
  cypherJson(graph: string, request: JsonInput): Promise<unknown> {
    return this.#invokeGraph(this.#native.dbCypherJson, stringSlice(graph), jsonSlice(request));
  }
  graphWriteStatus(transactionId: string): Promise<unknown> {
    return this.#invokeGraph(this.#native.dbGraphWriteStatusJson, stringSlice(transactionId));
  }
  #protected<T>(operation: ProtectedOperationRunner<T>): Promise<T> {
    return this.#run(async (handle) => {
      const session = new ProtectedSession(this.#native, handle);
      try {
        return await operation(session);
      } finally {
        session.clear();
      }
    });
  }
  configureProtectedTables(options: JsonInput, signingSecret: Uint8Array): Promise<void> {
    return this.#protected((s) =>
      s.invoke("set_protected_table_authority", [s.json(options), s.secret(signingSecret)])
    );
  }
  setProtectedTableRevisions(authRevision: Uint64Like, catalogEpoch: Uint64Like): Promise<void> {
    return this.#protected((s) =>
      s.invoke("set_protected_table_revisions", [
        protectedUint64(authRevision),
        protectedUint64(catalogEpoch),
      ])
    );
  }
  protectedTable(name: string): ProtectedTable {
    return new ProtectedTable(name, (op) => this.#protected(op));
  }
  pendingProtectedMigrations(secret: Uint8Array): Promise<PendingProtectedMigration[]> {
    return this.#protected((s) => s.read("protected_pending_migrations", [s.secret(secret)]));
  }
  createTable(name: string, schema: JsonInput): Promise<void> {
    return this.#invokeCode(this.#native.dbCreateTableJson, stringSlice(name), jsonSlice(schema));
  }
  dropTable(name: string): Promise<void> {
    return this.#invokeCode(this.#native.dbDropTable, stringSlice(name));
  }
  async listTables(): Promise<string[]> {
    return parseJson(await this.#invokeBuffer(this.#native.dbListTablesJson)) as string[];
  }
  async openSqlSession(): Promise<Uint64Like> {
    return this.#run(async (handle) => {
      const out: unknown[] = [0];
      checkCode(await callAsync(this.#native.dbSqlSessionOpen, handle, out));
      return out[0] as Uint64Like;
    });
  }
  closeSqlSession(id: Uint64Like): Promise<void> {
    return this.#invokeCode(this.#native.dbSqlSessionClose, id);
  }
  async openSqlCursor(request: JsonInput): Promise<Uint64Like> {
    const out: unknown[] = [0];
    await this.#invokeSql(this.#native.dbSqlOpenCursorJson, jsonSlice(request), out);
    return out[0] as Uint64Like;
  }
  fetchSqlCursor(id: Uint64Like, rows = 128): Promise<unknown> {
    return this.#invokeSql(this.#native.dbSqlFetchCursorJson, id, rows);
  }
  closeSqlCursor(id: Uint64Like): Promise<void> {
    return this.#invokeCode(this.#native.dbSqlCloseCursor, id);
  }

  // --- Lifecycle ---

  /** Idempotent; waits for in-flight calls before freeing the native handle. Calls made after close() rejects with InvalidArgumentError. */
  async close(): Promise<void> {
    if (this.#state === "closed") return;
    if (this.#state === "closing") {
      await this.#closeTask;
      return;
    }
    this.#state = "closing";
    finalizationRegistry.unregister(this.#finalizerToken);
    const handle = this.#handle;
    this.#closeTask = (async () => {
      while (this.#pending.size > 0) {
        await Promise.allSettled([...this.#pending]);
      }
      if (handle != null) {
        await callAsync(this.#native.dbClose, handle);
      }
      this.#handle = null;
      this.#state = "closed";
    })();
    await this.#closeTask;
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }

  /** Open a table-scoped document/schema/index/enrichment handle. */
  async openTable(name: string): Promise<Database> {
    const out: unknown[] = [null];
    await this.#invokeCode(this.#native.dbOpenTable, stringSlice(name), out);
    return new Database(this.#native, out[0], this);
  }

  // --- Status / capabilities / maintenance ---

  statusRaw(): Promise<Buffer> {
    return this.#invokeBuffer(this.#native.dbStatusJson);
  }
  async status(): Promise<Status> {
    return parseJson(await this.statusRaw()) as Status;
  }

  capabilitiesRaw(): Promise<Buffer> {
    return this.#invokeBuffer(this.#native.dbCapabilitiesJson);
  }
  async capabilities(): Promise<Capabilities> {
    return parseJson(await this.capabilitiesRaw()) as Capabilities;
  }

  checkRaw(): Promise<Buffer> {
    return this.#invokeBuffer(this.#native.liteCheckJson);
  }
  async check(): Promise<CheckReport> {
    return parseJson(await this.checkRaw()) as CheckReport;
  }

  vacuumRaw(): Promise<Buffer> {
    return this.#invokeBuffer(this.#native.liteVacuumJson);
  }
  async vacuum(): Promise<VacuumReport> {
    return parseJson(await this.vacuumRaw()) as VacuumReport;
  }

  compactRaw(): Promise<Buffer> {
    return this.#invokeBuffer(this.#native.liteCompactJson);
  }
  async compact(): Promise<CompactReport> {
    return parseJson(await this.compactRaw()) as CompactReport;
  }

  copyStableSnapshotRaw(destPath: string, replace: boolean): Promise<Buffer> {
    if (!destPath.endsWith(".aflite")) {
      return Promise.reject(new InvalidArgumentError("destPath must end with .aflite"));
    }
    return this.#invokeBuffer(this.#native.liteCopyStableSnapshotJson, destPath, replace);
  }
  async copyStableSnapshot(destPath: string, replace: boolean): Promise<StableSnapshotReport> {
    return parseJson(await this.copyStableSnapshotRaw(destPath, replace)) as StableSnapshotReport;
  }

  pendingWorkStatsRaw(): Promise<Buffer> {
    return this.#invokeBuffer(this.#native.dbPendingWorkStatsJson);
  }
  async pendingWorkStats(): Promise<PendingWorkStatus> {
    return parseJson(await this.pendingWorkStatsRaw()) as PendingWorkStatus;
  }
  /**
   * Per-enrichment output counts by origin (seeded, generated, external,
   * pending) over at most `limit` documents from `fromKey`. Page with the
   * response's `next` key until it is null and sum the counts.
   */
  async artifactOriginCounts(
    fromKey: string | Uint8Array = "",
    limit = 1000
  ): Promise<ArtifactOriginCounts> {
    const fn = this.#native.dbArtifactOriginCountsJson;
    if (!fn)
      throw new UnsupportedError("This native library does not expose artifact origin counts");
    if (!Number.isInteger(limit) || limit < 1 || limit > 100_000)
      throw new InvalidArgumentError("limit must be between 1 and 100000");
    return parseJson(
      await this.#invokeBuffer(fn, keySlice(fromKey), limit)
    ) as ArtifactOriginCounts;
  }

  /** Drains pending enrichment and index work; returns no result (see runUntilIdleStatus for the post-drain report). */
  runUntilIdle(): Promise<void> {
    return this.#invokeCode(this.#native.dbRunUntilIdle);
  }
  runUntilIdleStatusRaw(): Promise<Buffer> {
    return this.#run(async (handle) => {
      const out = newBufferOut();
      const code = await callAsync(this.#native.dbRunUntilIdleJson, handle, out);
      if (code === ErrorCode.OK) return takeBuffer(this.#native, out);

      // The native status is authoritative even if the optional diagnostic
      // contains only pending work stats or cannot be decoded.
      const error = errorFromCode(code);
      const diagnostic = takeBuffer(this.#native, out);
      if (diagnostic.length) {
        try {
          error.body = parseJson(diagnostic);
        } catch {
          // Keep the original typed failure.
        }
      }
      throw error;
    });
  }
  async runUntilIdleStatus(): Promise<PendingWorkStatus> {
    return parseJson(await this.runUntilIdleStatusRaw()) as PendingWorkStatus;
  }

  replayGeneratedEnrichmentsRaw(): Promise<Buffer> {
    return this.#invokeBuffer(this.#native.dbReplayGeneratedEnrichmentsJson);
  }
  async replayGeneratedEnrichments(): Promise<ReplayGeneratedEnrichmentsResult> {
    return parseJson(
      await this.replayGeneratedEnrichmentsRaw()
    ) as ReplayGeneratedEnrichmentsResult;
  }

  // --- Backup / import ---

  /** Returns a portable Antfly backup archive (.afb) of this database, which restores or imports into either storage kind. */
  backup(options: { tables?: string[] } = {}): Promise<Buffer> {
    return this.#withBackup(options, (bytes) => Buffer.from(bytes));
  }

  async #withBackup<T>(
    options: { tables?: string[] },
    consume: (bytes: Uint8Array) => T | Promise<T>
  ): Promise<T> {
    const tables = backupTables(options);
    const scope = tables === undefined ? undefined : jsonSlice({ tables });
    return this.#run(async (handle) => {
      const out = newBufferOut();
      if (scope) {
        const fn = this.#native.dbBackupJson;
        if (!fn) throw new UnsupportedError("Loaded libantfly lacks scoped database backups");
        checkCode(await callAsync(fn, handle, scope, out));
      } else {
        checkCode(await callAsync(this.#native.dbBackup, handle, out));
      }
      return withArchive(this.#native, out, consume);
    });
  }

  /** Imports a portable Antfly backup archive into this empty database. OutcomeUnknown means the live handle adopted the imported generation, but crash durability could not be confirmed; inspect the handle and do not retry automatically. */
  importBackup(backup: Uint8Array): Promise<void> {
    return this.#invokeCode(this.#native.dbImportBackup, sliceOf(toRawBytes(backup)));
  }

  /**
   * Stream a plaintext .afb into this empty, writable database under its storage policy.
   * Pin the whole file, including its checksum, with 64 hexadecimal digits.
   * Inspect the handle after OutcomeUnknownError before retrying.
   */
  async importBackupFile(path: string, options?: { sourceSha256: string }): Promise<void> {
    validateArchivePath(path, ".afb");
    const pin = options === undefined ? stringSlice("") : archivePin(options?.sourceSha256);
    const fn = this.#native.dbImportBackupFile;
    if (!fn) throw new UnsupportedError("Loaded libantfly lacks streaming .afb import");
    await this.#invokeCode(fn, path, pin);
  }

  /** Stream a database backup to a new .afe file using an independent keyring. */
  async backupEncryptedFile(
    path: string,
    keyring: string,
    options: { tables?: string[] } = {}
  ): Promise<void> {
    validateArchivePath(path, ".afe", keyring);
    const tables = backupTables(options);
    const fn = this.#native.dbBackupEncryptedFile;
    if (!fn) throw new UnsupportedError("Loaded libantfly lacks encrypted database archives");
    await this.#invokeCode(fn, path, keyring, jsonSlice({ tables }));
  }

  /** Stream a .afe archive into an unpublished generation. Pin the entire ciphertext with sourceSha256. */
  async importEncryptedFile(
    path: string,
    keyring: string,
    options: string | { sourceSha256: string; stagingDir?: string } = ""
  ): Promise<void> {
    // Older callers pass a staging directory as the third argument.
    validateArchivePath(path, ".afe", keyring);
    const stagingDir = typeof options === "string" ? options : (options?.stagingDir ?? "");
    if (typeof stagingDir !== "string" || stagingDir.includes("\0"))
      throw new InvalidArgumentError("Invalid archive staging path");
    if (typeof options !== "string") {
      const digest = archivePin(options?.sourceSha256);
      const pinned = this.#native.dbImportEncryptedFilePinned;
      if (!pinned) throw new UnsupportedError("Loaded libantfly lacks pinned archive import");
      return this.#invokeCode(pinned, path, keyring, stagingDir, digest);
    }
    const fn = this.#native.dbImportEncryptedFile;
    if (!fn) throw new UnsupportedError("Loaded libantfly lacks encrypted database archives");
    await this.#invokeCode(fn, path, keyring, stagingDir);
  }

  /**
   * Stream a plaintext .afb and atomically replace an earlier backup.
   * Older libraries without antfly_db_backup_file require a new destination.
   */
  async backupToFile(path: string, options: { tables?: string[] } = {}): Promise<void> {
    validateArchivePath(path, ".afb");
    const fn = this.#native.dbBackupFile;
    if (!fn) return this.#withBackup(options, (bytes) => writeNewArchive(path, bytes));
    const tables = backupTables(options);
    await this.#invokeCode(fn, path, jsonSlice({ tables }));
  }

  // --- Documents ---

  batch(writes: WriteIntent[], timestampNs: Uint64Like): Promise<void> {
    return this.#run(async (handle) => {
      const cWrites = writes.length ? writes.map(toNativeWriteIntent) : null;
      // The same-call variant: the receipt cannot follow an async call to
      // another worker thread through the thread-local accessor.
      const receiptOut: DecodedBuffer = newBufferOut();
      const code = await callAsync(
        this.#native.dbBatchWithReceipt,
        handle,
        cWrites,
        writes.length,
        null,
        0,
        timestampNs,
        0,
        receiptOut
      );
      const receipt = takeBuffer(this.#native, receiptOut);
      if (code === ErrorCode.OutcomeUnknown && receipt.length) {
        throw new OutcomeUnknownError(undefined, receipt.toString("utf8"));
      }
      checkCode(code);
    });
  }

  batchJsonRaw(request: JsonInput): Promise<Buffer> {
    return this.#run(async (handle) => {
      // The same-call variant: the receipt cannot follow an async call to
      // another worker thread through the thread-local accessor.
      const out: DecodedBuffer = newBufferOut();
      const receiptOut: DecodedBuffer = newBufferOut();
      const code = await callAsync(
        this.#native.dbBatchJsonWithReceipt,
        handle,
        jsonSlice(request),
        out,
        receiptOut
      );
      const receipt = takeBuffer(this.#native, receiptOut);
      if (code === ErrorCode.OutcomeUnknown && receipt.length) {
        takeBuffer(this.#native, out);
        throw new OutcomeUnknownError(undefined, receipt.toString("utf8"));
      }
      checkCode(code);
      return takeBuffer(this.#native, out);
    });
  }
  async batchJson(request: JsonInput): Promise<unknown> {
    return parseJson(await this.batchJsonRaw(request));
  }

  lookupRaw(key: string | Uint8Array): Promise<Buffer> {
    return this.#invokeBuffer(this.#native.dbLookupJson, keySlice(key));
  }
  async lookup(key: string | Uint8Array): Promise<unknown> {
    return parseJson(await this.lookupRaw(key));
  }

  /** Raw stored bytes for key (antfly_db_get_raw), not JSON. */
  getRaw(key: string | Uint8Array): Promise<Buffer> {
    return this.#invokeBuffer(this.#native.dbGetRaw, keySlice(key));
  }

  getSchemaRaw(): Promise<Buffer> {
    return this.#invokeBuffer(this.#native.dbGetSchemaJson);
  }
  async getSchema(): Promise<unknown> {
    return parseJson(await this.getSchemaRaw());
  }
  setSchema(schema: JsonInput): Promise<void> {
    return this.#invokeCode(this.#native.dbSetSchemaJson, jsonSlice(schema));
  }

  async renderResolverKey(resolver: string, request: JsonInput): Promise<unknown> {
    return parseJson(
      await this.#invokeBuffer(
        this.#native.dbRenderResolverKeyJson,
        stringSlice(resolver),
        jsonSlice(request)
      )
    );
  }
  /** Execute native memory policy using the shared action/body envelope. */
  async memory(space: string, request: JsonInput): Promise<unknown> {
    return parseMemoryJson(
      await this.#invokeBuffer(
        this.#native.dbMemoryJson,
        stringSlice(space),
        memoryJsonSlice(request)
      )
    );
  }

  async resolveQuery(resolver: string, request: JsonInput): Promise<unknown> {
    return parseJson(
      await this.#invokeBuffer(
        this.#native.dbResolveQueryJson,
        stringSlice(resolver),
        jsonSlice(request)
      )
    );
  }
  async mergeResolverKeys(resolver: string, request: JsonInput): Promise<void> {
    await this.#invokeCode(
      this.#native.dbMergeResolverKeysJson,
      stringSlice(resolver),
      jsonSlice(request)
    );
  }
  async unmergeResolverKey(resolver: string, request: JsonInput): Promise<unknown> {
    return parseJson(
      await this.#invokeBuffer(
        this.#native.dbUnmergeResolverKeyJson,
        stringSlice(resolver),
        jsonSlice(request)
      )
    );
  }
  async suppressResolverKeys(resolver: string, request: JsonInput): Promise<unknown> {
    return parseJson(
      await this.#invokeBuffer(
        this.#native.dbSuppressResolverKeysJson,
        stringSlice(resolver),
        jsonSlice(request)
      )
    );
  }
  async unsuppressResolverKey(resolver: string, request: JsonInput): Promise<unknown> {
    return parseJson(
      await this.#invokeBuffer(
        this.#native.dbUnsuppressResolverKeyJson,
        stringSlice(resolver),
        jsonSlice(request)
      )
    );
  }
  async resolverCuration(resolver = ""): Promise<unknown> {
    return parseJson(
      await this.#invokeBuffer(this.#native.dbResolverCurationJson, stringSlice(resolver))
    );
  }
  async resolverReviews(request: JsonInput): Promise<unknown> {
    return parseJson(
      await this.#invokeBuffer(this.#native.dbResolverReviewsJson, jsonSlice(request))
    );
  }
  async curateEntity(table: string, key: string, request: JsonInput): Promise<unknown> {
    return parseJson(
      await this.#invokeBuffer(
        this.#native.dbCurateEntityJson,
        stringSlice(table),
        stringSlice(key),
        jsonSlice(request)
      )
    );
  }
  async listResolverIdentities(): Promise<unknown> {
    return parseJson(await this.#invokeBuffer(this.#native.dbListResolverIdentitiesJson));
  }
  async setResolverNamespace(resolver: string, request: JsonInput): Promise<void> {
    await this.#invokeCode(
      this.#native.dbSetResolverNamespaceJson,
      stringSlice(resolver),
      jsonSlice(request)
    );
  }
  dropResolverIdentity(resolver: string): Promise<boolean> {
    return this.#run(async (handle) => {
      const out = [false];
      checkCode(
        await callAsync(this.#native.dbDropResolverIdentity, handle, stringSlice(resolver), out)
      );
      return Boolean(out[0]);
    });
  }
  listIndexesRaw(): Promise<Buffer> {
    return this.#invokeBuffer(this.#native.dbListIndexesJson);
  }
  async listIndexes(): Promise<unknown> {
    return parseJson(await this.listIndexesRaw());
  }
  addIndex(config: JsonInput): Promise<void> {
    return this.#invokeCode(this.#native.dbAddIndexJson, jsonSlice(config));
  }
  deleteIndex(name: string): Promise<boolean> {
    return this.#run(async (handle) => {
      const out = [false];
      const code = await callAsync(this.#native.dbDeleteIndex, handle, stringSlice(name), out);
      checkCode(code);
      return Boolean(out[0]);
    });
  }

  listEnrichmentsRaw(): Promise<Buffer> {
    return this.#invokeBuffer(this.#native.dbListEnrichmentsJson);
  }
  async listEnrichments(): Promise<unknown> {
    return parseJson(await this.listEnrichmentsRaw());
  }
  addEnrichment(config: JsonInput): Promise<void> {
    return this.#invokeCode(this.#native.dbAddEnrichmentJson, jsonSlice(config));
  }
  deleteEnrichment(kind: string, name: string): Promise<boolean> {
    return this.#run(async (handle) => {
      const out = [false];
      const code = await callAsync(
        this.#native.dbDeleteEnrichment,
        handle,
        stringSlice(kind),
        stringSlice(name),
        out
      );
      checkCode(code);
      return Boolean(out[0]);
    });
  }

  scanRaw(request: JsonInput): Promise<Buffer> {
    return this.#invokeBuffer(this.#native.dbScanJson, jsonSlice(request));
  }
  async scan(request: JsonInput): Promise<unknown> {
    return parseJson(await this.scanRaw(request));
  }

  statsRaw(): Promise<Buffer> {
    return this.#invokeBuffer(this.#native.dbStatsJson);
  }
  async stats(): Promise<unknown> {
    return parseJson(await this.statsRaw());
  }

  searchRaw(request: JsonInput): Promise<Buffer> {
    return this.#invokeBuffer(this.#native.dbSearchJson, jsonSlice(request));
  }
  async search(request: JsonInput): Promise<unknown> {
    return parseJson(await this.searchRaw(request));
  }

  // --- Packed wire searches (binary wire format, never JSON: request/response are raw bytes) ---

  denseSearchWire(request: Uint8Array): Promise<Buffer> {
    return this.#invokeBuffer(this.#native.dbSearchDenseWire, sliceOf(toRawBytes(request)));
  }
  textMatchWire(request: Uint8Array): Promise<Buffer> {
    return this.#invokeBuffer(this.#native.dbSearchTextMatchWire, sliceOf(toRawBytes(request)));
  }
  textTermWire(request: Uint8Array): Promise<Buffer> {
    return this.#invokeBuffer(this.#native.dbSearchTextTermWire, sliceOf(toRawBytes(request)));
  }
  textMatchPhraseWire(request: Uint8Array): Promise<Buffer> {
    return this.#invokeBuffer(
      this.#native.dbSearchTextMatchPhraseWire,
      sliceOf(toRawBytes(request))
    );
  }

  aggregateHitsRaw(request: JsonInput): Promise<Buffer> {
    return this.#invokeBuffer(this.#native.dbAggregateHitsJson, jsonSlice(request));
  }
  async aggregateHits(request: JsonInput): Promise<unknown> {
    return parseJson(await this.aggregateHitsRaw(request));
  }

  lookupArtifactRaw(artifactIdBase64: string): Promise<Buffer> {
    return this.#invokeBuffer(this.#native.dbLookupArtifactJson, stringSlice(artifactIdBase64));
  }
  async lookupArtifact(artifactIdBase64: string): Promise<unknown> {
    return parseJson(await this.lookupArtifactRaw(artifactIdBase64));
  }

  extractEnrichmentsRaw(request: JsonInput): Promise<Buffer> {
    return this.#invokeBuffer(this.#native.dbExtractEnrichmentsJson, jsonSlice(request));
  }
  async extractEnrichments(request: JsonInput): Promise<unknown> {
    return parseJson(await this.extractEnrichmentsRaw(request));
  }

  computeEnrichmentsRaw(request: JsonInput): Promise<Buffer> {
    return this.#invokeBuffer(this.#native.dbComputeEnrichmentsJson, jsonSlice(request));
  }
  async computeEnrichments(request: JsonInput): Promise<unknown> {
    return parseJson(await this.computeEnrichmentsRaw(request));
  }

  // --- Graph ---

  edgesRaw(indexName: string, key: string, edgeType: string, direction: number): Promise<Buffer> {
    return this.#invokeBuffer(
      this.#native.dbGetEdgesJson,
      stringSlice(indexName),
      stringSlice(key),
      stringSlice(edgeType),
      direction
    );
  }
  async edges(
    indexName: string,
    key: string,
    edgeType: string,
    direction: number
  ): Promise<unknown> {
    return parseJson(await this.edgesRaw(indexName, key, edgeType, direction));
  }

  neighborsRaw(
    indexName: string,
    key: string,
    edgeType: string,
    direction: number
  ): Promise<Buffer> {
    return this.#invokeBuffer(
      this.#native.dbGetNeighborsJson,
      stringSlice(indexName),
      stringSlice(key),
      stringSlice(edgeType),
      direction
    );
  }
  async neighbors(
    indexName: string,
    key: string,
    edgeType: string,
    direction: number
  ): Promise<unknown> {
    return parseJson(await this.neighborsRaw(indexName, key, edgeType, direction));
  }

  traverseEdgesRaw(request: JsonInput): Promise<Buffer> {
    return this.#invokeBuffer(this.#native.dbTraverseEdgesJson, jsonSlice(request));
  }
  async traverseEdges(request: JsonInput): Promise<unknown> {
    return parseJson(await this.traverseEdgesRaw(request));
  }

  executeGraphQueriesRaw(request: JsonInput): Promise<Buffer> {
    return this.#invokeBuffer(this.#native.dbExecuteGraphQueriesJson, jsonSlice(request));
  }
  async executeGraphQueries(request: JsonInput): Promise<unknown> {
    return parseJson(await this.executeGraphQueriesRaw(request));
  }

  findShortestPathRaw(request: JsonInput): Promise<Buffer> {
    return this.#invokeBuffer(this.#native.dbFindShortestPathJson, jsonSlice(request));
  }
  async findShortestPath(request: JsonInput): Promise<unknown> {
    return parseJson(await this.findShortestPathRaw(request));
  }

  findKShortestPathsRaw(request: JsonInput): Promise<Buffer> {
    return this.#invokeBuffer(this.#native.dbFindKShortestPathsJson, jsonSlice(request));
  }
  async findKShortestPaths(request: JsonInput): Promise<unknown> {
    return parseJson(await this.findKShortestPathsRaw(request));
  }

  matchPatternRaw(request: JsonInput): Promise<Buffer> {
    return this.#invokeBuffer(this.#native.dbMatchPatternJson, jsonSlice(request));
  }
  async matchPattern(request: JsonInput): Promise<unknown> {
    return parseJson(await this.matchPatternRaw(request));
  }

  // --- Transactions ---

  beginTransaction(
    txnId: Uint8Array | string,
    timestampNs: Uint64Like,
    participants: string[] = []
  ): Promise<void> {
    return this.#run(async (handle) => {
      const id = txnIdBytes(txnId);
      const cParticipants = participants.length ? participants.map(stringSlice) : null;
      const code = await callAsync(
        this.#native.dbBeginTransactionWithId,
        handle,
        id,
        timestampNs,
        cParticipants,
        participants.length
      );
      checkCode(code);
    });
  }

  writeTransaction(txnId: Uint8Array | string, writes: WriteIntent[]): Promise<void> {
    return this.#run(async (handle) => {
      const id = txnIdBytes(txnId);
      const cWrites = writes.length ? writes.map(toNativeWriteIntent) : null;
      const code = await callAsync(
        this.#native.dbWriteTransaction,
        handle,
        id,
        cWrites,
        writes.length,
        null,
        0
      );
      checkCode(code);
    });
  }

  resolveTransaction(
    txnId: Uint8Array | string,
    status: TxnStatus,
    commitVersion: Uint64Like = 0
  ): Promise<void> {
    return this.#invokeCode(
      this.#native.dbResolveIntents,
      txnIdBytes(txnId),
      status,
      commitVersion
    );
  }

  transactionStatus(txnId: Uint8Array | string): Promise<TxnStatus> {
    return this.#run(async (handle) => {
      const id = txnIdBytes(txnId);
      const out = [0];
      const code = await callAsync(this.#native.dbGetTransactionStatus, handle, id, out);
      checkCode(code);
      return out[0] as TxnStatus;
    });
  }

  /**
   * Resolves an outcome receipt (`SqlError.outcomeReceipt` or
   * `OutcomeUnknownError.outcomeReceipt`) on any handle for the same
   * database. Rejects with `StalledError` while the uncertain commit is not
   * reconciled yet: retry on a Lite database; for a directory database,
   * close the issuing handle and reopen first.
   */
  outcomeReceiptStatus(receipt: string): Promise<OutcomeReceiptStatus> {
    return this.#run(async (handle) => {
      const out = [0];
      const code = await callAsync(
        this.#native.dbOutcomeReceiptStatus,
        handle,
        stringSlice(receipt),
        out
      );
      checkCode(code);
      if (out[0] === OUTCOME_RECEIPT_APPLIED) return "applied";
      if (out[0] === OUTCOME_RECEIPT_NOT_APPLIED) return "not_applied";
      throw new InternalError(`unexpected outcome receipt status ${out[0]}`);
    });
  }

  /** Removes a resolved receipt's durable marker; afterwards it cannot be resolved. */
  forgetOutcomeReceipt(receipt: string): Promise<void> {
    return this.#invokeCode(this.#native.dbOutcomeReceiptForget, stringSlice(receipt));
  }

  commitVersion(txnId: Uint8Array | string): Promise<bigint> {
    return this.#run(async (handle) => {
      const id = txnIdBytes(txnId);
      const out: Array<number | bigint> = [0];
      const code = await callAsync(this.#native.dbGetCommitVersion, handle, id, out);
      checkCode(code);
      return BigInt(out[0] ?? 0);
    });
  }
}

const finalizationRegistry = new FinalizationRegistry<{ native: NativeLibrary; handle: unknown }>(
  ({ native, handle }) => {
    if (handle != null) {
      try {
        native.dbClose(handle);
      } catch {
        // Best-effort only: the process may be tearing down.
      }
    }
  }
);

async function writeNewArchive(path: string, data: Uint8Array): Promise<void> {
  const tmpPath = join(dirname(path), `.${basename(path)}.${randomUUID()}.tmp`);
  const handle = await fsp.open(tmpPath, "wx", 0o600);
  try {
    try {
      await handle.writeFile(data);
      await handle.sync();
    } finally {
      await handle.close();
    }
    // Only the native file writer can rule out mounted databases and peer keyrings.
    try {
      await fsp.link(tmpPath, path);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "EEXIST")
        throw new UnsupportedError("Replacing an existing .afb requires antfly_db_backup_file");
      throw error;
    }
  } finally {
    await fsp.rm(tmpPath, { force: true });
  }
}

async function openOrCreate(path: string, opts: OpenOptions, create: boolean): Promise<Database> {
  validateAbi();
  const native = loadNative();
  const options = buildOpenOptionsStruct(native, opts);
  const outHandle: unknown[] = [null];
  let code: number;
  if (opts.directoryKeyring !== undefined || opts.directoryOwner !== undefined) {
    if (create || opts.storage !== Storage.Directory || opts.fileKeyring !== undefined) {
      throw new InvalidArgumentError("Directory keys require a directory open");
    }
    const { directoryKeyring, directoryOwner } = opts;
    if (
      !directoryOwner ||
      !directoryKeyring ||
      !path ||
      [path, directoryOwner, directoryKeyring].some((value) => value.includes("\0"))
    ) {
      throw new InvalidArgumentError(
        "A valid database path, directoryOwner and directoryKeyring are required"
      );
    }
    if (!native.dbOpenWithKeyring)
      throw new UnsupportedError("Loaded libantfly lacks managed directory key support");
    code = await callAsync(
      native.dbOpenWithKeyring,
      path,
      directoryOwner,
      directoryKeyring,
      options,
      outHandle
    );
  } else if (opts.fileKeyring === undefined) {
    const fn = create ? native.dbCreateWithOptions : native.dbOpenWithOptions;
    code = await callAsync(fn, path, options, outHandle);
  } else {
    const fn = create ? native.liteCreateWithKeyring : native.liteOpenWithKeyring;
    if (!fn) throw new UnsupportedError("Loaded libantfly lacks encrypted Lite support");
    if (!opts.fileKeyring || opts.fileKeyring.includes("\0") || path.includes("\0")) {
      throw new Error("Invalid encrypted Lite database or keyring path");
    }
    code = await callAsync(fn, path, opts.fileKeyring, options, outHandle);
  }
  checkCode(code);
  return new Database(native, outHandle[0]);
}

/** Opens an existing native Antfly Lite database file for writing. */
export function open(path: string): Promise<Database> {
  return openWithOptions(path, { mode: OpenMode.Writer, profile: Profile.Native });
}

/** Creates a new native Antfly Lite database file for writing. */
export function create(path: string): Promise<Database> {
  return createWithOptions(path, { mode: OpenMode.Writer, profile: Profile.Native });
}

/** Opens an existing Antfly Lite database file read-only. */
export function openReadonly(path: string): Promise<Database> {
  return openWithOptions(path, { mode: OpenMode.Readonly, profile: Profile.Native });
}

/** Opens enough of an Antfly Lite database to read status. */
export function openStatusOnly(path: string): Promise<Database> {
  return openWithOptions(path, { mode: OpenMode.StatusOnly, profile: Profile.Native });
}

/** Opens an Antfly Lite database using explicit C ABI options. */
export function openWithOptions(path: string, options: OpenOptions = {}): Promise<Database> {
  return openOrCreate(path, options, false);
}

/** Creates an Antfly Lite database using explicit C ABI options. */
export function createWithOptions(path: string, options: OpenOptions = {}): Promise<Database> {
  return openOrCreate(path, options, true);
}

/**
 * Opens an existing Antfly Lite database in hosted/manual maintenance mode.
 * In this profile callers drive pending work explicitly with runUntilIdle.
 */
export async function openHosted(path: string): Promise<Database> {
  validateAbi();
  const native = loadNative();
  const outHandle: unknown[] = [null];
  const code = await callAsync(native.liteOpenHosted, path, outHandle);
  checkCode(code);
  return new Database(native, outHandle[0]);
}

/**
 * Creates a new Antfly Lite database in hosted/manual maintenance mode. In
 * this profile callers drive pending work explicitly with runUntilIdle.
 */
export async function createHosted(path: string): Promise<Database> {
  validateAbi();
  const native = loadNative();
  const outHandle: unknown[] = [null];
  const code = await callAsync(native.liteCreateHosted, path, outHandle);
  checkCode(code);
  return new Database(native, outHandle[0]);
}
