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

/**
 * koffi struct/function declarations for the libantfly C ABI (antfly.h), and
 * a lazily-loaded singleton library handle. Everything above this module
 * works with plain JS values (Buffer, string, number/bigint, plain objects);
 * koffi specifics stay contained here.
 */
import koffi, { type KoffiFunc, type LibraryHandle } from "koffi";
import { type ResolvedLibrary, resolveLibrary } from "./discovery.js";
import { InvalidArgumentError, UnsupportedError } from "./errors.js";
import { Storage } from "./types.js";

// antfly_storage_kind_* values from antfly.h. These do NOT match this
// binding's public Storage enum numbering (Storage.Lite is 0 for ergonomic
// defaulting); storageKind() below translates between them, mirroring the Go
// binding's Storage.cKind().
const ANTFLY_STORAGE_KIND_DIRECTORY = 0;
const ANTFLY_STORAGE_KIND_LITE = 1;

/** Translates the public Storage enum to the antfly_storage_kind_* wire value. */
export function storageKind(storage: Storage | undefined): number {
  switch (storage ?? Storage.Lite) {
    case Storage.Lite:
      return ANTFLY_STORAGE_KIND_LITE;
    case Storage.Directory:
      return ANTFLY_STORAGE_KIND_DIRECTORY;
    default:
      throw new InvalidArgumentError(`invalid Storage value: ${storage}`);
  }
}

// --- Struct types (must match zig/pkg/antfly-embedded/include/antfly.h exactly) ----

export const AntflySlice = koffi.struct("antfly_slice", {
  ptr: "const uint8_t *",
  len: "size_t",
});

export const AntflyBuffer = koffi.struct("antfly_buffer", {
  ptr: "uint8_t *",
  len: "size_t",
});

export const AntflyWriteIntent = koffi.struct("antfly_write_intent", {
  key: AntflySlice,
  value: AntflySlice,
  is_delete: "bool",
});

// antfly_version_predicate is part of the ABI surface but never populated by
// this binding (see antfly_db_batch/write_transaction below): predicates are
// always passed as (null, 0), matching the Go binding's public surface.
export const AntflyVersionPredicate = koffi.struct("antfly_version_predicate", {
  key: AntflySlice,
  expected_version: "uint64_t",
});

// antfly_db is an opaque handle (see "Naming" in antfly.h): a typed pointer,
// not void *. Field order and types below must match antfly_open_options in
// antfly.h exactly; ABI size agreement is checked at runtime against
// antfly_open_options_size() (see validateAbi in abi.ts).
const AntflyDbOpaque = koffi.opaque("antfly_db");
export const PAntflyDb = koffi.pointer(AntflyDbOpaque);
const PAntflyDbOut = koffi.out(koffi.pointer(AntflyDbOpaque, 2));

export const AntflyOpenOptions = koffi.struct("antfly_open_options", {
  abi_size: "uint32_t",
  storage_kind: "uint32_t",
  open_mode: "uint32_t",
  profile: "uint32_t",
  flags: "uint32_t",
  reserved0: "uint32_t",
  map_size: "uint64_t",
  ttl_cleanup_enabled: "bool",
  ttl_cleanup_lease_owned: "bool",
  ttl_cleanup_batch_size: "uint32_t",
  ttl_cleanup_owner_id: AntflySlice,
  ttl_cleanup_lease_ttl_ms: "uint64_t",
  ttl_cleanup_interval_ms: "uint64_t",
  ttl_cleanup_grace_period_ns: "uint64_t",
  inference_host_budget_mb: "uint32_t",
  inference_backend_budget_mb: "uint32_t",
  inference_process_memory_budget_mb: "uint32_t",
  inference_combined_budget_mb: "uint32_t",
  inference_kv_budget_mb: "uint32_t",
  inference_scratch_budget_mb: "uint32_t",
  busy_timeout_ms: "uint64_t",
  reserved: koffi.array("uint64_t", 8),
});

const PAntflyOpenOptions = koffi.pointer(AntflyOpenOptions);
const PAntflyOpenOptionsOut = koffi.out(PAntflyOpenOptions);
const PAntflyBufferOut = koffi.out(koffi.pointer(AntflyBuffer));
const PAntflyWriteIntentArray = koffi.pointer(AntflyWriteIntent);
const PAntflyVersionPredicateArray = koffi.pointer(AntflyVersionPredicate);
const PAntflySliceArray = koffi.pointer(AntflySlice);
const PUint8Out = koffi.out(koffi.pointer("uint8_t"));
const PUint64Out = koffi.out(koffi.pointer("uint64_t"));
const PBoolOut = koffi.out(koffi.pointer("bool"));

// --- Embedded inference (antfly_inference_*, see "Embedded inference
// without a database" in antfly.h) -------------------------------------

// antfly_inference is an opaque handle, like antfly_db (see "Naming" in
// antfly.h): typed pointer, own registry, same close/generation safety.
const AntflyInferenceOpaque = koffi.opaque("antfly_inference");
export const PAntflyInference = koffi.pointer(AntflyInferenceOpaque);
const PAntflyInferenceOut = koffi.out(koffi.pointer(AntflyInferenceOpaque, 2));

// Field order and types below must match antfly_inference_options in
// antfly.h exactly; ABI size agreement is checked at runtime against
// antfly_inference_options_size() (see validateInferenceAbi in abi.ts).
export const AntflyInferenceOptions = koffi.struct("antfly_inference_options", {
  abi_size: "uint32_t",
  flags: "uint32_t",
  models_dir: AntflySlice,
  host_budget_mb: "uint32_t",
  backend_budget_mb: "uint32_t",
  process_memory_budget_mb: "uint32_t",
  combined_budget_mb: "uint32_t",
  kv_budget_mb: "uint32_t",
  scratch_budget_mb: "uint32_t",
  call_timeout_ms: "uint64_t",
  reserved: koffi.array("uint64_t", 8),
});

const PAntflyInferenceOptions = koffi.pointer(AntflyInferenceOptions);
const PAntflyInferenceOptionsOut = koffi.out(PAntflyInferenceOptions);

// One report to an antfly_inference_pull_json progress callback. The
// antfly_slice fields (model, file) are valid only during the callback.
export const AntflyInferencePullProgress = koffi.struct("antfly_inference_pull_progress", {
  abi_size: "uint32_t",
  reserved0: "uint32_t",
  model: AntflySlice,
  file: AntflySlice,
  bytes_downloaded: "uint64_t",
  total_bytes: "uint64_t",
  files_done: "uint64_t",
  files_total: "uint64_t",
  cached: "bool",
});

// antfly_inference_pull_progress_fn: bool(void *context, const
// antfly_inference_pull_progress *progress). Returning true continues the
// pull, false cancels it (the call then returns ANTFLY_CANCELLED; completed
// files stay staged so a re-pull resumes). koffi cannot auto-decode a
// callback's pointer-to-struct argument (see inference.ts's decoding of the
// raw pointer via koffi.decode); this only declares the ABI shape.
const AntflyInferencePullProgressFnProto = koffi.proto(
  "antfly_inference_pull_progress_fn",
  "bool",
  ["void *", koffi.pointer(AntflyInferencePullProgress)]
);
export const PAntflyInferencePullProgressFn = koffi.pointer(AntflyInferencePullProgressFnProto);

// antfly_inference_stream_fn: bool(void *context, antfly_slice chunk_json).
// chunk_json is passed by value (not by pointer), so koffi decodes it
// directly into a {ptr, len} JS object for the callback -- see
// inference.ts's decodeSliceUtf8. Returning true continues generation,
// false stops it (the call then returns ANTFLY_CANCELLED).
const AntflyInferenceStreamFnProto = koffi.proto("antfly_inference_stream_fn", "bool", [
  "void *",
  AntflySlice,
]);
export const PAntflyInferenceStreamFn = koffi.pointer(AntflyInferenceStreamFnProto);

export interface NativeLibrary {
  handle: LibraryHandle;
  resolved: ResolvedLibrary;

  abiVersion: KoffiFunc<() => number>;
  threadingMode: KoffiFunc<() => number>;
  openOptionsSize: KoffiFunc<() => number>;
  errorCodeName: KoffiFunc<(code: number) => string>;
  errorCodeDescription: KoffiFunc<(code: number) => string>;
  openOptionsInit: KoffiFunc<(options: object) => number>;

  liteCreateWithKeyring?: KoffiFunc<
    (path: string, fileKeyring: string, options: object, outHandle: unknown[]) => number
  >;
  liteOpenWithKeyring?: KoffiFunc<
    (path: string, fileKeyring: string, options: object, outHandle: unknown[]) => number
  >;
  dbOpenWithKeyring?: KoffiFunc<
    (path: string, owner: string, keyring: string, options: object, outHandle: unknown[]) => number
  >;
  dbOpenWithOptions: KoffiFunc<(path: string, options: object, outHandle: unknown[]) => number>;
  dbCreateWithOptions: KoffiFunc<(path: string, options: object, outHandle: unknown[]) => number>;
  liteOpenHosted: KoffiFunc<(path: string, outHandle: unknown[]) => number>;
  liteCreateHosted: KoffiFunc<(path: string, outHandle: unknown[]) => number>;

  dbClose: KoffiFunc<(handle: unknown) => void>;
  bufferFree: KoffiFunc<(buffer: object) => void>;
  bufferFreeZero?: KoffiFunc<(buffer: object) => void>;

  dbSqlJson: KoffiFunc<(handle: unknown, request: object, out: object) => number>;
  dbGraphCatalogJson?: KoffiFunc<(handle: unknown, request: object, out: object) => number>;
  dbCypherJson?: KoffiFunc<
    (handle: unknown, graph: object, request: object, out: object) => number
  >;
  dbGraphWriteStatusJson?: KoffiFunc<
    (handle: unknown, transactionId: object, out: object) => number
  >;
  dbOpenTable: KoffiFunc<(handle: unknown, name: object, out: unknown[]) => number>;
  dbCreateTableJson: KoffiFunc<(handle: unknown, name: object, schema: object) => number>;
  dbDropTable: KoffiFunc<(handle: unknown, name: object) => number>;
  dbListTablesJson: KoffiFunc<(handle: unknown, out: object) => number>;
  dbSqlSessionOpen: KoffiFunc<(handle: unknown, out: unknown[]) => number>;
  dbSqlSessionClose: KoffiFunc<(handle: unknown, session: number | bigint) => number>;
  dbSqlOpenCursorJson: KoffiFunc<
    (handle: unknown, request: object, cursor: unknown[], out: object) => number
  >;
  dbSqlFetchCursorJson: KoffiFunc<
    (handle: unknown, cursor: number | bigint, rows: number, out: object) => number
  >;
  dbSqlCloseCursor: KoffiFunc<(handle: unknown, cursor: number | bigint) => number>;

  dbStatusJson: KoffiFunc<(handle: unknown, out: object) => number>;
  dbCapabilitiesJson: KoffiFunc<(handle: unknown, out: object) => number>;
  dbBackup: KoffiFunc<(handle: unknown, out: object) => number>;
  dbBackupJson?: KoffiFunc<(handle: unknown, options: object, out: object) => number>;
  dbBackupFile?: KoffiFunc<(handle: unknown, path: string, options: object) => number>;
  dbImportBackupFile?: KoffiFunc<(handle: unknown, path: string, sourceSha256: object) => number>;
  dbBackupEncryptedFile?: KoffiFunc<
    (handle: unknown, path: string, keyring: string, options: object) => number
  >;
  dbImportEncryptedFile?: KoffiFunc<
    (handle: unknown, path: string, keyring: string, stagingDir: string) => number
  >;
  dbImportEncryptedFilePinned?: KoffiFunc<
    (
      handle: unknown,
      path: string,
      keyring: string,
      stagingDir: string,
      sourceSha256: object
    ) => number
  >;
  dbImportBackup: KoffiFunc<(handle: unknown, backup: object) => number>;
  restoreBackupJson: KoffiFunc<
    (
      destPath: string,
      options: object | null,
      backup: object,
      replace: boolean,
      out: object
    ) => number
  >;
  restoreBackupFileJson: KoffiFunc<
    (
      destPath: string,
      options: object | null,
      backupPath: string,
      replace: boolean,
      out: object
    ) => number
  >;
  liteCheckJson: KoffiFunc<(handle: unknown, out: object) => number>;
  liteCheckFileJson: KoffiFunc<(path: string, out: object) => number>;
  liteCopyStableSnapshotJson: KoffiFunc<
    (handle: unknown, destPath: string, replace: boolean, out: object) => number
  >;
  liteCopyStableSnapshotFileJson: KoffiFunc<
    (srcPath: string, destPath: string, replace: boolean, out: object) => number
  >;
  liteCompactJson: KoffiFunc<(handle: unknown, out: object) => number>;
  liteVacuumJson: KoffiFunc<(handle: unknown, out: object) => number>;
  dbRunUntilIdle: KoffiFunc<(handle: unknown) => number>;
  dbRunUntilIdleJson: KoffiFunc<(handle: unknown, out: object) => number>;
  dbReplayGeneratedEnrichmentsJson: KoffiFunc<(handle: unknown, out: object) => number>;
  dbArtifactOriginCountsJson?: KoffiFunc<
    (handle: unknown, fromKey: object, limit: number, out: object) => number
  >;
  dbPendingWorkStatsJson: KoffiFunc<(handle: unknown, out: object) => number>;

  dbBatch: KoffiFunc<
    (
      handle: unknown,
      writes: object[] | null,
      writeCount: number,
      predicates: object[] | null,
      predicateCount: number,
      timestampNs: number | bigint,
      syncLevel: number
    ) => number
  >;
  /** Struct batch that returns the outcome receipt in the same call. */
  dbBatchWithReceipt: KoffiFunc<
    (
      handle: unknown,
      writes: object[] | null,
      writeCount: number,
      predicates: object[] | null,
      predicateCount: number,
      timestampNs: number | bigint,
      syncLevel: number,
      receiptOut: object
    ) => number
  >;
  dbBatchJson: KoffiFunc<(handle: unknown, request: object, out: object) => number>;
  /** Batch JSON that returns the outcome receipt in the same call. */
  dbBatchJsonWithReceipt: KoffiFunc<
    (handle: unknown, request: object, out: object, receiptOut: object) => number
  >;
  /**
   * Thread-local: valid only on the OS thread that ran the failed call, so
   * it cannot follow an async (worker-thread) call. SQL error bodies carry
   * the same receipt as "outcome_receipt".
   */
  lastErrorOutcomeReceipt: KoffiFunc<(out: object) => number>;
  dbOutcomeReceiptStatus: KoffiFunc<
    (handle: unknown, receipt: object, outStatus: number[]) => number
  >;
  dbOutcomeReceiptForget: KoffiFunc<(handle: unknown, receipt: object) => number>;
  dbBeginTransactionWithId: KoffiFunc<
    (
      handle: unknown,
      txnId: Uint8Array,
      timestampNs: number | bigint,
      participants: object[] | null,
      participantCount: number
    ) => number
  >;
  dbWriteTransaction: KoffiFunc<
    (
      handle: unknown,
      txnId: Uint8Array,
      writes: object[] | null,
      writeCount: number,
      predicates: object[] | null,
      predicateCount: number
    ) => number
  >;
  dbResolveIntents: KoffiFunc<
    (handle: unknown, txnId: Uint8Array, status: number, commitVersion: number | bigint) => number
  >;
  dbGetTransactionStatus: KoffiFunc<
    (handle: unknown, txnId: Uint8Array, outStatus: number[]) => number
  >;
  dbGetCommitVersion: KoffiFunc<
    (handle: unknown, txnId: Uint8Array, outVersion: (number | bigint)[]) => number
  >;

  dbLookupJson: KoffiFunc<(handle: unknown, key: object, out: object) => number>;
  dbGetRaw: KoffiFunc<(handle: unknown, key: object, out: object) => number>;
  dbGetSchemaJson: KoffiFunc<(handle: unknown, out: object) => number>;
  dbSetSchemaJson: KoffiFunc<(handle: unknown, schema: object) => number>;
  dbRenderResolverKeyJson: KoffiFunc<
    (handle: unknown, arg0: object, arg1: object, out: object) => number
  >;
  dbMemoryJson: KoffiFunc<(handle: unknown, space: object, request: object, out: object) => number>;
  dbResolveQueryJson: KoffiFunc<
    (handle: unknown, arg0: object, arg1: object, out: object) => number
  >;
  dbMergeResolverKeysJson: KoffiFunc<(handle: unknown, arg0: object, arg1: object) => number>;
  dbUnmergeResolverKeyJson: KoffiFunc<
    (handle: unknown, arg0: object, arg1: object, out: object) => number
  >;
  dbSuppressResolverKeysJson: KoffiFunc<
    (handle: unknown, arg0: object, arg1: object, out: object) => number
  >;
  dbUnsuppressResolverKeyJson: KoffiFunc<
    (handle: unknown, arg0: object, arg1: object, out: object) => number
  >;
  dbResolverCurationJson: KoffiFunc<(handle: unknown, arg0: object, out: object) => number>;
  dbResolverReviewsJson: KoffiFunc<(handle: unknown, arg0: object, out: object) => number>;
  dbCurateEntityJson: KoffiFunc<
    (handle: unknown, arg0: object, arg1: object, arg2: object, out: object) => number
  >;
  dbListResolverIdentitiesJson: KoffiFunc<(handle: unknown, out: object) => number>;
  dbSetResolverNamespaceJson: KoffiFunc<(handle: unknown, arg0: object, arg1: object) => number>;
  dbDropResolverIdentity: KoffiFunc<(handle: unknown, name: object, out: object) => number>;
  dbListIndexesJson: KoffiFunc<(handle: unknown, out: object) => number>;
  dbAddIndexJson: KoffiFunc<(handle: unknown, config: object) => number>;
  dbDeleteIndex: KoffiFunc<(handle: unknown, name: object, outDeleted: boolean[]) => number>;
  dbListEnrichmentsJson: KoffiFunc<(handle: unknown, out: object) => number>;
  dbAddEnrichmentJson: KoffiFunc<(handle: unknown, config: object) => number>;
  dbDeleteEnrichment: KoffiFunc<
    (handle: unknown, kind: object, name: object, outDeleted: boolean[]) => number
  >;
  dbScanJson: KoffiFunc<(handle: unknown, request: object, out: object) => number>;
  dbStatsJson: KoffiFunc<(handle: unknown, out: object) => number>;
  dbSearchJson: KoffiFunc<(handle: unknown, request: object, out: object) => number>;
  dbSearchDenseWire: KoffiFunc<(handle: unknown, request: object, out: object) => number>;
  dbSearchTextMatchWire: KoffiFunc<(handle: unknown, request: object, out: object) => number>;
  dbSearchTextTermWire: KoffiFunc<(handle: unknown, request: object, out: object) => number>;
  dbSearchTextMatchPhraseWire: KoffiFunc<(handle: unknown, request: object, out: object) => number>;
  dbAggregateHitsJson: KoffiFunc<(handle: unknown, request: object, out: object) => number>;
  dbLookupArtifactJson: KoffiFunc<
    (handle: unknown, artifactIdBase64: object, out: object) => number
  >;
  decodeArtifactIdJson: KoffiFunc<(artifactIdBase64: object, out: object) => number>;
  dbExtractEnrichmentsJson: KoffiFunc<(handle: unknown, request: object, out: object) => number>;
  dbComputeEnrichmentsJson: KoffiFunc<(handle: unknown, request: object, out: object) => number>;

  dbGetEdgesJson: KoffiFunc<
    (
      handle: unknown,
      indexName: object,
      key: object,
      edgeType: object,
      direction: number,
      out: object
    ) => number
  >;
  dbTraverseEdgesJson: KoffiFunc<(handle: unknown, request: object, out: object) => number>;
  dbExecuteGraphQueriesJson: KoffiFunc<(handle: unknown, request: object, out: object) => number>;
  dbGetNeighborsJson: KoffiFunc<
    (
      handle: unknown,
      indexName: object,
      key: object,
      edgeType: object,
      direction: number,
      out: object
    ) => number
  >;
  dbFindShortestPathJson: KoffiFunc<(handle: unknown, request: object, out: object) => number>;
  dbFindKShortestPathsJson: KoffiFunc<(handle: unknown, request: object, out: object) => number>;
  dbMatchPatternJson: KoffiFunc<(handle: unknown, request: object, out: object) => number>;

  // --- Embedded inference (antfly_inference_*) ---
  inferenceOptionsSize: KoffiFunc<() => number>;
  inferenceOptionsInit: KoffiFunc<(options: object) => number>;
  inferenceOpen: KoffiFunc<(options: object | null, outHandle: unknown[]) => number>;
  inferenceClose: KoffiFunc<(handle: unknown) => void>;
  inferenceEmbedJson: KoffiFunc<(handle: unknown, request: object, out: object) => number>;
  inferenceRerankJson: KoffiFunc<(handle: unknown, request: object, out: object) => number>;
  inferenceChunkJson: KoffiFunc<(handle: unknown, request: object, out: object) => number>;
  inferenceGenerateJson: KoffiFunc<(handle: unknown, request: object, out: object) => number>;
  inferenceGenerateStreamJson: KoffiFunc<
    (
      handle: unknown,
      request: object,
      onChunk: unknown,
      chunkContext: unknown,
      out: object
    ) => number
  >;
  inferenceGenerateBatchJson: KoffiFunc<(handle: unknown, request: object, out: object) => number>;
  inferenceRewriteJson: KoffiFunc<(handle: unknown, request: object, out: object) => number>;
  inferenceDecideJson: KoffiFunc<(handle: unknown, request: object, out: object) => number>;
  inferenceExtractJson: KoffiFunc<(handle: unknown, request: object, out: object) => number>;
  inferenceReadJson: KoffiFunc<(handle: unknown, request: object, out: object) => number>;
  inferenceListModelsJson: KoffiFunc<(handle: unknown, out: object) => number>;
  inferencePullJson: KoffiFunc<
    (
      handle: unknown,
      request: object,
      progress: unknown,
      progressContext: unknown,
      out: object
    ) => number
  >;
}

let cached: NativeLibrary | undefined;
let cachedError: unknown;

/** Loads (once) and returns the libantfly bindings, throwing if unavailable. */
export function loadNative(): NativeLibrary {
  if (cached) {
    return cached;
  }
  if (cachedError) {
    throw cachedError;
  }
  try {
    cached = buildNative();
    return cached;
  } catch (err) {
    cachedError = err;
    throw err;
  }
}

/** Resets the cached library handle; for tests only. */
export function resetNativeForTests(): void {
  cached = undefined;
  cachedError = undefined;
}

/**
 * Native stack for every libantfly call. koffi runs foreign calls on its own
 * stacks (128 KiB for async calls by default), but libantfly needs the
 * minimum documented in zig/CAPI.md "Thread Safety" (ANTFLY_MIN_THREAD_STACK_SIZE
 * in antfly.h): 8 MiB. Smaller stacks crash inside the storage engine.
 */
export const NATIVE_STACK_SIZE = 8 * 1024 * 1024;

function configureKoffiStacks(): void {
  const current = koffi.config();
  if (
    (current.sync_stack_size ?? 0) >= NATIVE_STACK_SIZE &&
    (current.async_stack_size ?? 0) >= NATIVE_STACK_SIZE
  ) {
    return;
  }
  koffi.config({
    ...current,
    sync_stack_size: Math.max(current.sync_stack_size ?? 0, NATIVE_STACK_SIZE),
    async_stack_size: Math.max(current.async_stack_size ?? 0, NATIVE_STACK_SIZE),
  });
}

function buildNative(): NativeLibrary {
  const resolved = resolveLibrary();
  configureKoffiStacks();
  const handle = koffi.load(resolved.path);

  const f = handle.func.bind(handle);
  let dbOpenWithKeyring: NativeLibrary["dbOpenWithKeyring"];
  try {
    dbOpenWithKeyring = f("antfly_db_open_with_keyring", "uint32_t", [
      "str",
      "str",
      "str",
      PAntflyOpenOptions,
      PAntflyDbOut,
    ]);
  } catch {
    dbOpenWithKeyring = undefined;
  }
  let liteOpenWithKeyring: NativeLibrary["liteOpenWithKeyring"];
  let liteCreateWithKeyring: NativeLibrary["liteCreateWithKeyring"];
  try {
    const args = ["str", "str", PAntflyOpenOptions, PAntflyDbOut];
    liteOpenWithKeyring = f("antfly_lite_open_with_keyring", "uint32_t", args);
    liteCreateWithKeyring = f("antfly_lite_create_with_keyring", "uint32_t", args);
  } catch {
    liteOpenWithKeyring = undefined;
    liteCreateWithKeyring = undefined;
  }
  let bufferFreeZero: NativeLibrary["bufferFreeZero"];
  try {
    bufferFreeZero = f("antfly_buffer_free_zero", "void", [koffi.pointer(AntflyBuffer)]);
  } catch {
    bufferFreeZero = undefined;
  }
  let dbBackupJson: NativeLibrary["dbBackupJson"];
  try {
    dbBackupJson = f("antfly_db_backup_json", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      PAntflyBufferOut,
    ]);
  } catch {
    dbBackupJson = undefined;
  }
  let dbBackupFile: NativeLibrary["dbBackupFile"];
  try {
    dbBackupFile = f("antfly_db_backup_file", "uint32_t", [PAntflyDb, "str", AntflySlice]);
  } catch {
    dbBackupFile = undefined;
  }
  let dbImportBackupFile: NativeLibrary["dbImportBackupFile"];
  try {
    dbImportBackupFile = f("antfly_db_import_backup_file", "uint32_t", [
      PAntflyDb,
      "str",
      AntflySlice,
    ]);
  } catch {
    dbImportBackupFile = undefined;
  }
  let dbBackupEncryptedFile: NativeLibrary["dbBackupEncryptedFile"];
  let dbImportEncryptedFile: NativeLibrary["dbImportEncryptedFile"];
  try {
    dbBackupEncryptedFile = f("antfly_db_backup_encrypted_file", "uint32_t", [
      PAntflyDb,
      "str",
      "str",
      AntflySlice,
    ]);
    dbImportEncryptedFile = f("antfly_db_import_encrypted_file", "uint32_t", [
      PAntflyDb,
      "str",
      "str",
      "str",
    ]);
  } catch {
    dbBackupEncryptedFile = undefined;
    dbImportEncryptedFile = undefined;
  }
  let dbImportEncryptedFilePinned: NativeLibrary["dbImportEncryptedFilePinned"];
  try {
    dbImportEncryptedFilePinned = f("antfly_db_import_encrypted_file_pinned", "uint32_t", [
      PAntflyDb,
      "str",
      "str",
      "str",
      AntflySlice,
    ]);
  } catch {
    dbImportEncryptedFilePinned = undefined;
  }
  let dbArtifactOriginCountsJson: NativeLibrary["dbArtifactOriginCountsJson"];
  try {
    dbArtifactOriginCountsJson = f("antfly_db_artifact_origin_counts_json", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      "uint32_t",
      PAntflyBufferOut,
    ]);
  } catch {
    dbArtifactOriginCountsJson = undefined;
  }
  let dbGraphCatalogJson: NativeLibrary["dbGraphCatalogJson"];
  let dbCypherJson: NativeLibrary["dbCypherJson"];
  let dbGraphWriteStatusJson: NativeLibrary["dbGraphWriteStatusJson"];
  try {
    dbGraphCatalogJson = f("antfly_db_graph_catalog_json", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      PAntflyBufferOut,
    ]);
    dbCypherJson = f("antfly_db_cypher_json", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      AntflySlice,
      PAntflyBufferOut,
    ]);
    dbGraphWriteStatusJson = f("antfly_db_graph_write_status_json", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      PAntflyBufferOut,
    ]);
  } catch {
    dbGraphCatalogJson = undefined;
    dbCypherJson = undefined;
    dbGraphWriteStatusJson = undefined;
  }

  return {
    handle,
    resolved,

    abiVersion: f("antfly_abi_version", "uint32_t", []),
    threadingMode: f("antfly_threading_mode", "uint32_t", []),
    openOptionsSize: f("antfly_open_options_size", "uint32_t", []),
    errorCodeName: f("antfly_error_code_name", "str", ["uint32_t"]),
    errorCodeDescription: f("antfly_error_code_description", "str", ["uint32_t"]),
    openOptionsInit: f("antfly_open_options_init", "uint32_t", [PAntflyOpenOptionsOut]),

    dbOpenWithKeyring,
    dbOpenWithOptions: f("antfly_db_open_with_options", "uint32_t", [
      "str",
      PAntflyOpenOptions,
      PAntflyDbOut,
    ]),
    dbCreateWithOptions: f("antfly_db_create_with_options", "uint32_t", [
      "str",
      PAntflyOpenOptions,
      PAntflyDbOut,
    ]),
    liteOpenWithKeyring,
    liteCreateWithKeyring,
    liteOpenHosted: f("antfly_lite_open_hosted", "uint32_t", ["str", PAntflyDbOut]),
    liteCreateHosted: f("antfly_lite_create_hosted", "uint32_t", ["str", PAntflyDbOut]),

    dbClose: f("antfly_db_close", "void", [PAntflyDb]),
    bufferFree: f("antfly_buffer_free", "void", [koffi.pointer(AntflyBuffer)]),

    dbSqlJson: f("antfly_db_sql_json", "uint32_t", [PAntflyDb, AntflySlice, PAntflyBufferOut]),
    dbGraphCatalogJson,
    dbCypherJson,
    dbGraphWriteStatusJson,
    dbOpenTable: f("antfly_db_open_table", "uint32_t", [PAntflyDb, AntflySlice, PAntflyDbOut]),
    dbCreateTableJson: f("antfly_db_create_table_json", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      AntflySlice,
    ]),
    dbDropTable: f("antfly_db_drop_table", "uint32_t", [PAntflyDb, AntflySlice]),
    dbListTablesJson: f("antfly_db_list_tables_json", "uint32_t", [PAntflyDb, PAntflyBufferOut]),
    dbSqlSessionOpen: f("antfly_db_sql_session_open", "uint32_t", [
      PAntflyDb,
      koffi.out(koffi.pointer("uint64_t")),
    ]),
    dbSqlSessionClose: f("antfly_db_sql_session_close", "uint32_t", [PAntflyDb, "uint64_t"]),
    dbSqlOpenCursorJson: f("antfly_db_sql_open_cursor_json", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      koffi.out(koffi.pointer("uint64_t")),
      PAntflyBufferOut,
    ]),
    dbSqlFetchCursorJson: f("antfly_db_sql_fetch_cursor_json", "uint32_t", [
      PAntflyDb,
      "uint64_t",
      "uint32_t",
      PAntflyBufferOut,
    ]),
    dbSqlCloseCursor: f("antfly_db_sql_close_cursor", "uint32_t", [PAntflyDb, "uint64_t"]),

    dbStatusJson: f("antfly_db_status_json", "uint32_t", [PAntflyDb, PAntflyBufferOut]),
    dbCapabilitiesJson: f("antfly_db_capabilities_json", "uint32_t", [PAntflyDb, PAntflyBufferOut]),
    bufferFreeZero,
    dbBackupJson,
    dbBackupFile,
    dbImportBackupFile,
    dbBackupEncryptedFile,
    dbImportEncryptedFile,
    dbImportEncryptedFilePinned,
    dbBackup: f("antfly_db_backup", "uint32_t", [PAntflyDb, PAntflyBufferOut]),
    dbImportBackup: f("antfly_db_import_backup", "uint32_t", [PAntflyDb, AntflySlice]),
    restoreBackupJson: f("antfly_restore_backup_json", "uint32_t", [
      "str",
      PAntflyOpenOptions,
      AntflySlice,
      "bool",
      PAntflyBufferOut,
    ]),
    restoreBackupFileJson: f("antfly_restore_backup_file_json", "uint32_t", [
      "str",
      PAntflyOpenOptions,
      "str",
      "bool",
      PAntflyBufferOut,
    ]),
    liteCheckJson: f("antfly_lite_check_json", "uint32_t", [PAntflyDb, PAntflyBufferOut]),
    liteCheckFileJson: f("antfly_lite_check_file_json", "uint32_t", ["str", PAntflyBufferOut]),
    liteCopyStableSnapshotJson: f("antfly_lite_copy_stable_snapshot_json", "uint32_t", [
      PAntflyDb,
      "str",
      "bool",
      PAntflyBufferOut,
    ]),
    liteCopyStableSnapshotFileJson: f("antfly_lite_copy_stable_snapshot_file_json", "uint32_t", [
      "str",
      "str",
      "bool",
      PAntflyBufferOut,
    ]),
    liteCompactJson: f("antfly_lite_compact_json", "uint32_t", [PAntflyDb, PAntflyBufferOut]),
    liteVacuumJson: f("antfly_lite_vacuum_json", "uint32_t", [PAntflyDb, PAntflyBufferOut]),
    dbRunUntilIdle: f("antfly_db_run_until_idle", "uint32_t", [PAntflyDb]),
    dbRunUntilIdleJson: f("antfly_db_run_until_idle_json", "uint32_t", [
      PAntflyDb,
      PAntflyBufferOut,
    ]),
    dbReplayGeneratedEnrichmentsJson: f("antfly_db_replay_generated_enrichments_json", "uint32_t", [
      PAntflyDb,
      PAntflyBufferOut,
    ]),
    dbPendingWorkStatsJson: f("antfly_db_pending_work_stats_json", "uint32_t", [
      PAntflyDb,
      PAntflyBufferOut,
    ]),
    dbArtifactOriginCountsJson,

    dbBatch: f("antfly_db_batch", "uint32_t", [
      PAntflyDb,
      PAntflyWriteIntentArray,
      "size_t",
      PAntflyVersionPredicateArray,
      "size_t",
      "uint64_t",
      "uint8_t",
    ]),
    dbBatchWithReceipt: f("antfly_db_batch_with_receipt", "uint32_t", [
      PAntflyDb,
      PAntflyWriteIntentArray,
      "size_t",
      PAntflyVersionPredicateArray,
      "size_t",
      "uint64_t",
      "uint8_t",
      PAntflyBufferOut,
    ]),
    dbBatchJson: f("antfly_db_batch_json", "uint32_t", [PAntflyDb, AntflySlice, PAntflyBufferOut]),
    dbBatchJsonWithReceipt: f("antfly_db_batch_json_with_receipt", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      PAntflyBufferOut,
      PAntflyBufferOut,
    ]),
    lastErrorOutcomeReceipt: f("antfly_last_error_outcome_receipt", "uint32_t", [PAntflyBufferOut]),
    dbOutcomeReceiptStatus: f("antfly_db_outcome_receipt_status", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      PUint8Out,
    ]),
    dbOutcomeReceiptForget: f("antfly_db_outcome_receipt_forget", "uint32_t", [
      PAntflyDb,
      AntflySlice,
    ]),
    dbBeginTransactionWithId: f("antfly_db_begin_transaction_with_id", "uint32_t", [
      PAntflyDb,
      "const uint8_t *",
      "uint64_t",
      PAntflySliceArray,
      "size_t",
    ]),
    dbWriteTransaction: f("antfly_db_write_transaction", "uint32_t", [
      PAntflyDb,
      "const uint8_t *",
      PAntflyWriteIntentArray,
      "size_t",
      PAntflyVersionPredicateArray,
      "size_t",
    ]),
    dbResolveIntents: f("antfly_db_resolve_intents", "uint32_t", [
      PAntflyDb,
      "const uint8_t *",
      "uint8_t",
      "uint64_t",
    ]),
    dbGetTransactionStatus: f("antfly_db_get_transaction_status", "uint32_t", [
      PAntflyDb,
      "const uint8_t *",
      PUint8Out,
    ]),
    dbGetCommitVersion: f("antfly_db_get_commit_version", "uint32_t", [
      PAntflyDb,
      "const uint8_t *",
      PUint64Out,
    ]),

    dbLookupJson: f("antfly_db_lookup_json", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      PAntflyBufferOut,
    ]),
    dbGetRaw: f("antfly_db_get_raw", "uint32_t", [PAntflyDb, AntflySlice, PAntflyBufferOut]),
    dbGetSchemaJson: f("antfly_db_get_schema_json", "uint32_t", [PAntflyDb, PAntflyBufferOut]),
    dbSetSchemaJson: f("antfly_db_set_schema_json", "uint32_t", [PAntflyDb, AntflySlice]),
    dbRenderResolverKeyJson: f("antfly_db_render_resolver_key_json", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      AntflySlice,
      PAntflyBufferOut,
    ]),
    dbMemoryJson: f("antfly_db_memory_json", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      AntflySlice,
      PAntflyBufferOut,
    ]),
    dbResolveQueryJson: f("antfly_db_resolve_query_json", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      AntflySlice,
      PAntflyBufferOut,
    ]),
    dbMergeResolverKeysJson: f("antfly_db_merge_resolver_keys_json", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      AntflySlice,
    ]),
    dbUnmergeResolverKeyJson: f("antfly_db_unmerge_resolver_key_json", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      AntflySlice,
      PAntflyBufferOut,
    ]),
    dbSuppressResolverKeysJson: f("antfly_db_suppress_resolver_keys_json", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      AntflySlice,
      PAntflyBufferOut,
    ]),
    dbUnsuppressResolverKeyJson: f("antfly_db_unsuppress_resolver_key_json", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      AntflySlice,
      PAntflyBufferOut,
    ]),
    dbResolverCurationJson: f("antfly_db_resolver_curation_json", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      PAntflyBufferOut,
    ]),
    dbResolverReviewsJson: f("antfly_db_resolver_reviews_json", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      PAntflyBufferOut,
    ]),
    dbCurateEntityJson: f("antfly_db_curate_entity_json", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      AntflySlice,
      AntflySlice,
      PAntflyBufferOut,
    ]),
    dbListResolverIdentitiesJson: f("antfly_db_list_resolver_identities_json", "uint32_t", [
      PAntflyDb,
      PAntflyBufferOut,
    ]),
    dbSetResolverNamespaceJson: f("antfly_db_set_resolver_namespace_json", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      AntflySlice,
    ]),
    dbDropResolverIdentity: f("antfly_db_drop_resolver_identity", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      PBoolOut,
    ]),
    dbListIndexesJson: f("antfly_db_list_indexes_json", "uint32_t", [PAntflyDb, PAntflyBufferOut]),
    dbAddIndexJson: f("antfly_db_add_index_json", "uint32_t", [PAntflyDb, AntflySlice]),
    dbDeleteIndex: f("antfly_db_delete_index", "uint32_t", [PAntflyDb, AntflySlice, PBoolOut]),
    dbListEnrichmentsJson: f("antfly_db_list_enrichments_json", "uint32_t", [
      PAntflyDb,
      PAntflyBufferOut,
    ]),
    dbAddEnrichmentJson: f("antfly_db_add_enrichment_json", "uint32_t", [PAntflyDb, AntflySlice]),
    dbDeleteEnrichment: f("antfly_db_delete_enrichment", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      AntflySlice,
      PBoolOut,
    ]),
    dbScanJson: f("antfly_db_scan_json", "uint32_t", [PAntflyDb, AntflySlice, PAntflyBufferOut]),
    dbStatsJson: f("antfly_db_stats_json", "uint32_t", [PAntflyDb, PAntflyBufferOut]),
    dbSearchJson: f("antfly_db_search_json", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      PAntflyBufferOut,
    ]),
    dbSearchDenseWire: f("antfly_db_search_dense_wire", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      PAntflyBufferOut,
    ]),
    dbSearchTextMatchWire: f("antfly_db_search_text_match_wire", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      PAntflyBufferOut,
    ]),
    dbSearchTextTermWire: f("antfly_db_search_text_term_wire", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      PAntflyBufferOut,
    ]),
    dbSearchTextMatchPhraseWire: f("antfly_db_search_text_match_phrase_wire", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      PAntflyBufferOut,
    ]),
    dbAggregateHitsJson: f("antfly_db_aggregate_hits_json", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      PAntflyBufferOut,
    ]),
    dbLookupArtifactJson: f("antfly_db_lookup_artifact_json", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      PAntflyBufferOut,
    ]),
    decodeArtifactIdJson: f("antfly_decode_artifact_id_json", "uint32_t", [
      AntflySlice,
      PAntflyBufferOut,
    ]),
    dbExtractEnrichmentsJson: f("antfly_db_extract_enrichments_json", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      PAntflyBufferOut,
    ]),
    dbComputeEnrichmentsJson: f("antfly_db_compute_enrichments_json", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      PAntflyBufferOut,
    ]),

    dbGetEdgesJson: f("antfly_db_get_edges_json", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      AntflySlice,
      AntflySlice,
      "uint8_t",
      PAntflyBufferOut,
    ]),
    dbTraverseEdgesJson: f("antfly_db_traverse_edges_json", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      PAntflyBufferOut,
    ]),
    dbExecuteGraphQueriesJson: f("antfly_db_execute_graph_queries_json", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      PAntflyBufferOut,
    ]),
    dbGetNeighborsJson: f("antfly_db_get_neighbors_json", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      AntflySlice,
      AntflySlice,
      "uint8_t",
      PAntflyBufferOut,
    ]),
    dbFindShortestPathJson: f("antfly_db_find_shortest_path_json", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      PAntflyBufferOut,
    ]),
    dbFindKShortestPathsJson: f("antfly_db_find_k_shortest_paths_json", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      PAntflyBufferOut,
    ]),
    dbMatchPatternJson: f("antfly_db_match_pattern_json", "uint32_t", [
      PAntflyDb,
      AntflySlice,
      PAntflyBufferOut,
    ]),

    // --- Embedded inference (antfly_inference_*) ---
    inferenceOptionsSize: f("antfly_inference_options_size", "uint32_t", []),
    inferenceOptionsInit: f("antfly_inference_options_init", "uint32_t", [
      PAntflyInferenceOptionsOut,
    ]),
    inferenceOpen: f("antfly_inference_open", "uint32_t", [
      PAntflyInferenceOptions,
      PAntflyInferenceOut,
    ]),
    inferenceClose: f("antfly_inference_close", "void", [PAntflyInference]),
    inferenceEmbedJson: f("antfly_inference_embed_json", "uint32_t", [
      PAntflyInference,
      AntflySlice,
      PAntflyBufferOut,
    ]),
    inferenceRerankJson: f("antfly_inference_rerank_json", "uint32_t", [
      PAntflyInference,
      AntflySlice,
      PAntflyBufferOut,
    ]),
    inferenceChunkJson: f("antfly_inference_chunk_json", "uint32_t", [
      PAntflyInference,
      AntflySlice,
      PAntflyBufferOut,
    ]),
    inferenceGenerateJson: f("antfly_inference_generate_json", "uint32_t", [
      PAntflyInference,
      AntflySlice,
      PAntflyBufferOut,
    ]),
    inferenceGenerateStreamJson: f("antfly_inference_generate_stream_json", "uint32_t", [
      PAntflyInference,
      AntflySlice,
      PAntflyInferenceStreamFn,
      "void *",
      PAntflyBufferOut,
    ]),
    inferenceGenerateBatchJson: f("antfly_inference_generate_batch_json", "uint32_t", [
      PAntflyInference,
      AntflySlice,
      PAntflyBufferOut,
    ]),
    inferenceRewriteJson: f("antfly_inference_rewrite_json", "uint32_t", [
      PAntflyInference,
      AntflySlice,
      PAntflyBufferOut,
    ]),
    inferenceDecideJson: f("antfly_inference_decide_json", "uint32_t", [
      PAntflyInference,
      AntflySlice,
      PAntflyBufferOut,
    ]),
    inferenceExtractJson: f("antfly_inference_extract_json", "uint32_t", [
      PAntflyInference,
      AntflySlice,
      PAntflyBufferOut,
    ]),
    inferenceReadJson: f("antfly_inference_read_json", "uint32_t", [
      PAntflyInference,
      AntflySlice,
      PAntflyBufferOut,
    ]),
    inferenceListModelsJson: f("antfly_inference_list_models_json", "uint32_t", [
      PAntflyInference,
      PAntflyBufferOut,
    ]),
    inferencePullJson: f("antfly_inference_pull_json", "uint32_t", [
      PAntflyInference,
      AntflySlice,
      PAntflyInferencePullProgressFn,
      "void *",
      PAntflyBufferOut,
    ]),
  };
}

// Resolve protected-table extensions on demand. A library missing an extension
// can still open regular databases, but protected operations must fail closed.
type NativeArguments = (string | typeof AntflySlice | ReturnType<typeof import("koffi").out>)[];
function signatures<K extends string>(table: Record<K, NativeArguments>) {
  return table;
}
const protectedSignatures = signatures({
  set_protected_table_authority: [AntflySlice, AntflySlice],
  set_protected_table_revisions: ["uint64_t", "uint64_t"],
  protected_table_policy: [AntflySlice, PAntflyBufferOut],
  protected_put: [AntflySlice, AntflySlice, AntflySlice, AntflySlice, AntflySlice],
  protected_document_batch: [AntflySlice, AntflySlice, PAntflyWriteIntentArray, "size_t"],
  protected_document_patch: [
    AntflySlice,
    AntflySlice,
    AntflySlice,
    AntflySlice,
    koffi.pointer("uint64_t"),
  ],
  protected_document_get_versioned: [
    AntflySlice,
    AntflySlice,
    AntflySlice,
    "bool",
    PUint64Out,
    PAntflyBufferOut,
  ],
  protected_get: [
    AntflySlice,
    AntflySlice,
    AntflySlice,
    "bool",
    PAntflyBufferOut,
    PAntflyBufferOut,
  ],
  protected_delete: [AntflySlice, AntflySlice, AntflySlice],
  protected_select_json: [AntflySlice, AntflySlice, AntflySlice, AntflySlice, PAntflyBufferOut],
  protected_select_decrypted_json: [
    AntflySlice,
    AntflySlice,
    AntflySlice,
    AntflySlice,
    PAntflyBufferOut,
  ],
  protected_key_dependencies: [AntflySlice, AntflySlice, PAntflyBufferOut],
  protected_inventory_files: [AntflySlice, AntflySlice, PAntflyBufferOut],
  protected_verify_retired_file: [AntflySlice, AntflySlice, AntflySlice],
  protected_retired_key_dependencies: [AntflySlice, AntflySlice, AntflySlice, PAntflyBufferOut],
  protected_reclaim_retired_file: [
    AntflySlice,
    AntflySlice,
    AntflySlice,
    AntflySlice,
    PAntflyBufferOut,
  ],
  protected_retired_file: [AntflySlice, AntflySlice, AntflySlice, PAntflyBufferOut],
  protected_rewrap_key: [AntflySlice, AntflySlice, AntflySlice, PAntflyBufferOut],
  protected_rekey_field: [AntflySlice, AntflySlice, AntflySlice, PAntflyBufferOut],
  protected_migrate_plaintext: [
    AntflySlice,
    AntflySlice,
    AntflySlice,
    AntflySlice,
    AntflySlice,
    PAntflyBufferOut,
  ],
  protected_stage_plaintext: [
    AntflySlice,
    AntflySlice,
    AntflySlice,
    AntflySlice,
    AntflySlice,
    PAntflyBufferOut,
  ],
  protected_stage_plaintext_page: [
    AntflySlice,
    AntflySlice,
    AntflySlice,
    AntflySlice,
    AntflySlice,
    AntflySlice,
    PAntflyBufferOut,
  ],
  protected_finish_plaintext: [
    AntflySlice,
    AntflySlice,
    AntflySlice,
    AntflySlice,
    PAntflyBufferOut,
  ],
  protected_pending_migrations: [AntflySlice, PAntflyBufferOut],
  protected_cancel_plaintext_copy: [AntflySlice, AntflySlice, AntflySlice],
});
export type ProtectedOperation = keyof typeof protectedSignatures;
const protectedFunctions = new WeakMap<
  NativeLibrary,
  Map<ProtectedOperation, KoffiFunc<(...args: unknown[]) => number>>
>();
export function protectedFunction(native: NativeLibrary, name: ProtectedOperation) {
  let functions = protectedFunctions.get(native);
  if (!functions) {
    functions = new Map();
    protectedFunctions.set(native, functions);
  }
  const cached = functions.get(name);
  if (cached) return cached;
  const symbol = `antfly_db_${name}`;
  try {
    const fn = native.handle.func(symbol, "uint32_t", [PAntflyDb, ...protectedSignatures[name]]);
    functions.set(name, fn);
    return fn;
  } catch {
    throw new UnsupportedError(`libantfly does not provide ${symbol}`);
  }
}
