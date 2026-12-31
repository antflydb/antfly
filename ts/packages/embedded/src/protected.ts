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

import koffi from "koffi";
import { checkCode, InternalError, InvalidArgumentError, UnsupportedError } from "./errors.js";
import {
  callAsync,
  type DecodedBuffer,
  type JsonInput,
  memoryJsonSlice,
  newBufferOut,
  parseMemoryJson,
  type SliceArg,
  sliceOf,
  stringSlice,
  toRawBytes,
  type Uint64Like,
} from "./marshal.js";
import { type NativeLibrary, type ProtectedOperation, protectedFunction } from "./native.js";
import type { WriteIntent } from "./types.js";

export type ProtectedProof = string | Uint8Array;
type JsonObject = Record<string, unknown>;
export interface ProtectedEnrollment extends JsonObject {
  policy: JsonObject & {
    id: string | number[];
    table_id: Uint64Like;
    database: string;
    table: string;
    generation: Uint64Like;
    catalog_epoch: Uint64Like;
    proof_binding: { namespace: string; physical_name: string };
    fields?: string[];
    field?: string;
  };
  relational_schema?: unknown;
  retired_generations?: { files: Array<{ keys: { file_envelope_sha256: string | number[] } }> };
}
export interface PendingProtectedMigration {
  table: string;
  table_id: Uint64Like;
  rows: Uint64Like;
  source_sha256: string;
  file_sha256: string | null;
  state: "copying" | "cancelling" | "verified";
  file_id: string;
  stage_id: string;
  /** Present for bounded copies. Older libraries can omit this field. */
  operation_id?: string | null;
}
/** Per-call budgets. Retrying the same window can use different limits. */
export type ProtectedCopyLimits = {
  /** Positive integer up to 4,294,967,295 milliseconds. */
  timeout_ms?: number;
  /** Pending keys and ciphertext, from 1 to 2,097,152 bytes. One record must fit. */
  max_batch_bytes?: number;
};
export type ProtectedTimeoutOptions = {
  /** Positive integer up to 4,294,967,295 milliseconds. */
  timeout_ms: number;
};
export type ProtectedMigrationFinishOptions = {
  /** Set false to verify without publishing, true to verify and publish. */
  publish: boolean;
  timeout_ms?: number;
};
export type ProtectedMigrationWindow = {
  /** A fresh nonzero 32-character lowercase hex ID per import. */
  operation_id: string;
  /** Last acknowledged rows count, initially zero. */
  after_rows: Uint64Like;
  /** Number of rows to copy in one call, from 1 to 256. */
  max_rows: number;
  copy_limits?: ProtectedCopyLimits;
};
export interface ProtectedMigrationReceipt {
  rows: Uint64Like;
  resumed_rows: Uint64Like;
  source_sha256: string;
  file_id: string;
}
export interface ProtectedMigrationPageReceipt extends ProtectedMigrationReceipt {
  verified: boolean;
}
export interface ProtectedKeyDependencies {
  file_id: string;
  policy_id: string;
  file_cipher: string;
  file_envelope_cipher: string;
  file_scope_cipher: string;
  field_value_cipher: string;
  field_envelope_cipher: string;
  file_wrapping_key_id: string;
  field_wrapping_key_id: string;
  key_dependencies: {
    kind: "relational" | "document";
    primary_binding: string;
    file_envelope_sha256: string;
    field_envelope_sha256: string;
    file: JsonObject;
    field: JsonObject;
  };
}
export interface ProtectedFileInventory {
  table_id: Uint64Like;
  file_generations: Array<{
    version: string | null;
    role: "active" | "retired" | "pending" | "cancelled" | "untracked";
    presence: "missing" | "file" | "unexpected_type";
  }>;
}
export type ProtectedRekeyRequest = {
  operation_id: string;
  expected_file_id: string;
  file_key_id: string;
  field_key_id: string;
  max_rows?: number;
} & (
  | {
      cancel: true;
      stage_only?: false;
      after_rows?: never;
      verified_successor?: never;
      /** Cleanup verifies the cancelled file without copying any rows. */
      copy_limits?: { timeout_ms: number; max_batch_bytes?: never };
    }
  | {
      cancel?: false;
      stage_only: true;
      after_rows: Uint64Like;
      verified_successor?: never;
      copy_limits?: ProtectedCopyLimits;
    }
  | {
      cancel?: false;
      stage_only?: boolean;
      after_rows?: never;
      verified_successor?: { file_id: string; rows_copied: Uint64Like };
      copy_limits?: ProtectedCopyLimits;
    }
);
export interface ProtectedRekeyProgress {
  rows_copied: Uint64Like;
  complete: boolean;
  cancelled: boolean;
  file_id: string;
  staged_file_id?: string;
  cleanup?: "removed" | "absent" | "deferred";
}
export interface ProtectedSelectResult {
  columns: Array<JsonObject & { name: string }>;
  rows: (string | null)[][];
}
export type ProtectedOperationRunner<T> = (session: ProtectedSession) => Promise<T>;

function isUint64(value: unknown): value is Uint64Like {
  return typeof value === "bigint"
    ? value >= 0n && value <= 0xffffffffffffffffn
    : typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
}

export function protectedUint64(value: Uint64Like) {
  if (!isUint64(value)) {
    throw new InvalidArgumentError("Expected a uint64 bigint or a safe unsigned integer");
  }
  return BigInt(value);
}

function timeoutMs(value: unknown): number {
  if (typeof value !== "number" || !Number.isInteger(value) || value < 1 || value > 0xffffffff)
    throw new InvalidArgumentError("Expected timeout_ms to be a positive uint32");
  return value;
}

function lifecycleId(value: unknown): value is string {
  return typeof value === "string" && /^[0-9a-f]{32}$/.test(value) && value !== "0".repeat(32);
}

function digestHex(value: unknown): value is string {
  return typeof value === "string" && /^[0-9a-f]{64}$/.test(value);
}

function isObject(value: unknown): value is JsonObject {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function migrationFinishRequest(
  name: SliceArg,
  reservation: PendingProtectedMigration,
  options: ProtectedMigrationFinishOptions
) {
  if (reservation?.state !== "verified" || reservation.table !== name.ptr?.toString())
    throw new InvalidArgumentError("Expected a verified migration for this table");
  const { table_id, rows, file_id, stage_id, operation_id, source_sha256, file_sha256 } =
    reservation;
  const publish = options?.publish;
  const timeout = options?.timeout_ms;
  if (
    typeof publish !== "boolean" ||
    !isUint64(table_id) ||
    table_id < 1 ||
    !isUint64(rows) ||
    !lifecycleId(file_id) ||
    !lifecycleId(stage_id) ||
    (operation_id !== null && !lifecycleId(operation_id)) ||
    !digestHex(source_sha256) ||
    !digestHex(file_sha256)
  )
    throw new InvalidArgumentError(
      "Expected an exact migration reservation and publication choice"
    );
  return {
    table_id,
    rows,
    file_id,
    stage_id,
    operation_id,
    source_sha256,
    file_sha256,
    publish,
    ...(timeout === undefined ? {} : { timeout_ms: timeoutMs(timeout) }),
  };
}

function rewrapRequiresLifecycle(slice: SliceArg): boolean {
  if (!slice.ptr || slice.len > 4096) throw new InvalidArgumentError("Invalid rewrap request size");
  let request: unknown;
  try {
    request = parseMemoryJson(slice.ptr);
  } catch {
    throw new InvalidArgumentError("Invalid rewrap JSON");
  }
  if (!isObject(request)) throw new InvalidArgumentError("Expected a rewrap request object");
  if ("timeout_ms" in request) timeoutMs(request.timeout_ms);
  return (
    "timeout_ms" in request ||
    "operation_id" in request ||
    ("stage_only" in request && request.stage_only !== false) ||
    "verified_successor" in request ||
    "max_file_bytes" in request
  );
}

function nativeView(out: DecodedBuffer): Buffer {
  if (!out.len) return Buffer.alloc(0);
  if (!out.ptr) throw new InternalError("Missing protected output buffer");
  return Buffer.from(koffi.view(out.ptr, Number(out.len)));
}

// A caller retaining a returned Buffer's backing ArrayBuffer must not see
// unrelated proofs, operator secrets or another column in Node's slab pool.
function privateCopy(bytes: Buffer) {
  const copy = Buffer.alloc(bytes.length);
  bytes.copy(copy);
  return copy;
}

function decode<T>(out: DecodedBuffer): T {
  try {
    return parseMemoryJson(nativeView(out)) as T;
  } catch {
    throw new InternalError("Invalid protected JSON response");
  }
}

// One session per public operation, including the policy lookup for column
// frames. Database keeps the handle alive until all of its calls have settled.
export class ProtectedSession {
  readonly #buffers: Buffer[] = [];
  constructor(
    private readonly native: NativeLibrary,
    private readonly handle: unknown
  ) {
    if (!native.bufferFreeZero)
      throw new UnsupportedError("Protected tables require antfly_buffer_free_zero");
  }
  clear() {
    for (const buffer of this.#buffers) buffer.fill(0);
    this.#buffers.length = 0;
  }
  own(buffer: Buffer): SliceArg {
    this.#buffers.push(buffer);
    return sliceOf(buffer);
  }
  secret(bytes: Uint8Array) {
    return this.own(privateCopy(toRawBytes(bytes)));
  }
  text(input: ProtectedProof) {
    return typeof input === "string" ? this.own(Buffer.from(input)) : this.secret(input);
  }
  json(input: JsonInput) {
    if (input instanceof Uint8Array) return this.secret(input);
    const slice = memoryJsonSlice(input);
    if (slice.ptr) this.#buffers.push(slice.ptr);
    return slice;
  }
  rewrapRequest(input: JsonInput) {
    // Inspect the exact bytes passed to native, including raw JSON. Older
    // libraries can otherwise ignore stage_only and publish immediately.
    const request = this.json(input);
    if (rewrapRequiresLifecycle(request)) protectedFunction(this.native, "protected_retired_file");
    return request;
  }
  async invoke(name: ProtectedOperation, args: unknown[]) {
    checkCode(await callAsync(protectedFunction(this.native, name), this.handle, ...args));
  }
  async read<T>(name: ProtectedOperation, args: unknown[]): Promise<T> {
    const out = newBufferOut();
    try {
      await this.invoke(name, [...args, out]);
      return decode<T>(out);
    } finally {
      this.native.bufferFreeZero?.(out);
    }
  }
  async row<T>(args: unknown[], decrypt: boolean, extract: (bytes: Buffer) => T) {
    const row = newBufferOut(),
      cells = newBufferOut();
    try {
      await this.invoke("protected_get", [...args, checkDecrypt(decrypt), row, cells]);
      return { value: decode<JsonObject>(row), privateBytes: extract(nativeView(cells)) };
    } finally {
      this.native.bufferFreeZero?.(row);
      this.native.bufferFreeZero?.(cells);
    }
  }
}

function checkDecrypt(decrypt: boolean) {
  if (typeof decrypt !== "boolean") throw new InvalidArgumentError("decrypt must be a boolean");
  return decrypt;
}

const magic = Buffer.from("AFPC1");
const columnLimit = 65536;

function columnPolicy(enrollment: ProtectedEnrollment) {
  const { field, fields } = enrollment.policy;
  if (!enrollment.relational_schema || (!field && !fields?.length))
    throw new InvalidArgumentError("Expected a protected relational table");
  return fields?.length ? fields : String(field);
}

function encodeColumns(
  s: ProtectedSession,
  policy: string | string[],
  columns: Record<string, Uint8Array>
) {
  const names = typeof policy === "string" ? [policy] : policy;
  if (
    names.length !== Object.keys(columns).length ||
    names.some((name) => !Object.hasOwn(columns, name))
  ) {
    throw new InvalidArgumentError("Provide exactly the enrolled private columns");
  }
  function column(name: string) {
    const value = columns[name];
    if (!value) throw new InvalidArgumentError("Missing private column bytes");
    return toRawBytes(value);
  }
  if (typeof policy === "string") return s.secret(column(policy));
  let size = magic.length;
  const entries = names.map((name) => {
    const value = column(name);
    const key = Buffer.from(name);
    size += 3 + key.length + value.length;
    if (!key.length || key.length > 255 || size > columnLimit)
      throw new InvalidArgumentError("Invalid protected column frame size");
    return { key, value };
  });
  const frame = Buffer.alloc(size);
  const slice = s.own(frame);
  let offset = magic.copy(frame);
  for (const { key, value } of entries) {
    offset = frame.writeUInt8(key.length, offset);
    offset = frame.writeUInt16BE(value.length, offset);
    offset += key.copy(frame, offset);
    offset += value.copy(frame, offset);
  }
  return slice;
}

function decodeColumns(policy: string | string[], frame: Buffer): Record<string, Buffer> {
  if (typeof policy === "string") return { [policy]: privateCopy(frame) };
  const invalid = () => new InternalError("Invalid protected column frame");
  if (frame.length > columnLimit || !frame.subarray(0, magic.length).equals(magic)) throw invalid();
  const entries: [string, Buffer][] = [];
  let next = 0;
  for (let offset = magic.length; offset < frame.length; ) {
    if (offset + 3 > frame.length) throw invalid();
    const length = frame.readUInt8(offset);
    const size = frame.readUInt16BE(offset + 1);
    offset += 3;
    if (!length || offset + length + size > frame.length) throw invalid();
    const key = frame.toString("utf8", offset, offset + length);
    const index = policy.indexOf(key, next);
    if (index < 0) throw invalid();
    next = index + 1;
    offset += length;
    entries.push([key, frame.subarray(offset, offset + size)]);
    offset += size;
  }
  if (!entries.length) throw invalid();
  // Validate the entire projection before copying any plaintext out of native memory.
  return Object.fromEntries(entries.map(([key, value]) => [key, privateCopy(value)]));
}

/** A named table on the owning database. Proofs and policy are never cached. */
export class ProtectedTable {
  readonly #run: <T>(op: ProtectedOperationRunner<T>) => Promise<T>;
  readonly #name: SliceArg;
  constructor(name: string, run: <T>(op: ProtectedOperationRunner<T>) => Promise<T>) {
    this.#name = stringSlice(name);
    this.#run = run;
  }
  #policy(s: ProtectedSession): Promise<ProtectedEnrollment> {
    return s.read("protected_table_policy", [this.#name]);
  }
  policy() {
    return this.#run((s) => this.#policy(s));
  }
  put(
    proof: ProtectedProof,
    key: ProtectedProof,
    value: JsonInput,
    privateBytes: Uint8Array = new Uint8Array()
  ) {
    return this.#run((s) =>
      s.invoke("protected_put", [
        this.#name,
        s.text(proof),
        s.text(key),
        s.json(value),
        s.secret(privateBytes),
      ])
    );
  }
  get(proof: ProtectedProof, key: ProtectedProof, decrypt = false) {
    return this.#run((s) =>
      s.row([this.#name, s.text(proof), s.text(key)], decrypt, (bytes) =>
        decrypt && bytes.length ? privateCopy(bytes) : null
      )
    );
  }
  putColumns(
    proof: ProtectedProof,
    key: ProtectedProof,
    value: JsonInput,
    columns: Record<string, Uint8Array>
  ) {
    return this.#run(async (s) => {
      const policy = columnPolicy(await this.#policy(s));
      await s.invoke("protected_put", [
        this.#name,
        s.text(proof),
        s.text(key),
        s.json(value),
        encodeColumns(s, policy, columns),
      ]);
    });
  }
  getColumns(proof: ProtectedProof, key: ProtectedProof, decrypt = false) {
    return this.#run(async (s) => {
      const policy = columnPolicy(await this.#policy(s));
      const { value, privateBytes } = await s.row(
        [this.#name, s.text(proof), s.text(key)],
        decrypt,
        (bytes) => (decrypt ? decodeColumns(policy, bytes) : null)
      );
      return { value, columns: privateBytes };
    });
  }
  delete(proof: ProtectedProof, key: ProtectedProof) {
    return this.#run((s) => s.invoke("protected_delete", [this.#name, s.text(proof), s.text(key)]));
  }
  getVersioned(proof: ProtectedProof, key: ProtectedProof, decrypt = false) {
    return this.#run(async (s) => {
      const version: [Uint64Like] = [0];
      const value = await s.read<JsonObject>("protected_document_get_versioned", [
        this.#name,
        s.text(proof),
        s.text(key),
        checkDecrypt(decrypt),
        version,
      ]);
      return { value, version: BigInt(version[0]) };
    });
  }
  patch(
    proof: ProtectedProof,
    key: ProtectedProof,
    operations: JsonInput,
    expectedVersion?: Uint64Like
  ) {
    return this.#run((s) =>
      s.invoke("protected_document_patch", [
        this.#name,
        s.text(proof),
        s.text(key),
        s.json(operations),
        expectedVersion === undefined ? null : [protectedUint64(expectedVersion)],
      ])
    );
  }
  batch(proof: ProtectedProof, writes: readonly WriteIntent[]) {
    return this.#run((s) => {
      if (!writes.length || writes.length > 1024)
        throw new InvalidArgumentError("Expected 1 to 1024 protected document writes");
      let remaining = 16 << 20;
      const intents = writes.map((write) => {
        if (
          (write.delete !== undefined && typeof write.delete !== "boolean") ||
          Buffer.byteLength(write.key) > remaining ||
          (write.value instanceof Uint8Array &&
            write.value.byteLength > Math.min(remaining, 256 << 10))
        )
          throw new InvalidArgumentError("Invalid protected document batch");
        const key = s.text(write.key);
        const value = write.value === undefined ? sliceOf(Buffer.alloc(0)) : s.json(write.value);
        remaining -= key.len + value.len;
        if (remaining < 0 || value.len > 256 << 10 || (write.delete === true) !== (value.len === 0))
          throw new InvalidArgumentError("Invalid protected document batch");
        return { key, value, is_delete: write.delete === true };
      });
      return s.invoke("protected_document_batch", [
        this.#name,
        s.text(proof),
        intents,
        intents.length,
      ]);
    });
  }
  select(proof: ProtectedProof, sql: string, parameters: unknown[] = []) {
    return this.#run((s) =>
      s.read<ProtectedSelectResult>("protected_select_json", [
        this.#name,
        s.text(proof),
        s.text(sql),
        s.json(parameters),
      ])
    );
  }
  selectDecrypted(proof: ProtectedProof, sql: string, parameters: unknown[] = []) {
    return this.#run((s) =>
      s.read<ProtectedSelectResult>("protected_select_decrypted_json", [
        this.#name,
        s.text(proof),
        s.text(sql),
        s.json(parameters),
      ])
    );
  }
  keyDependencies(secret: Uint8Array) {
    return this.#run((s) =>
      s.read<ProtectedKeyDependencies>("protected_key_dependencies", [this.#name, s.secret(secret)])
    );
  }
  fileInventory(secret: Uint8Array) {
    return this.#run((s) =>
      s.read<ProtectedFileInventory>("protected_inventory_files", [this.#name, s.secret(secret)])
    );
  }
  rewrapKey(secret: Uint8Array, request: JsonInput) {
    return this.#run(async (s) => {
      const changed = await s.read<boolean>("protected_rewrap_key", [
        this.#name,
        s.secret(secret),
        s.rewrapRequest(request),
      ]);
      if (typeof changed !== "boolean") throw new InternalError("Missing key rewrap status");
      return changed;
    });
  }
  /**
   * Use stage_only and after_rows (zero initially, then rows_copied) to retry
   * the same page safely. Once staged_file_id appears, omit after_rows and
   * supply that ID and rows_copied in verified_successor to verify or publish.
   * Cancellation accepts only timeout_ms in copy_limits. Retry deferred
   * cleanup with the same operation, source file and wrapping keys.
   */
  rekeyField(secret: Uint8Array, request: ProtectedRekeyRequest | JsonInput) {
    return this.#run((s) =>
      s.read<ProtectedRekeyProgress>("protected_rekey_field", [
        this.#name,
        s.secret(secret),
        s.json(request),
      ])
    );
  }
  #timedRetiredFile<T>(
    s: ProtectedSession,
    secret: Uint8Array,
    suffix: string,
    options: ProtectedTimeoutOptions,
    action: "dependencies" | "verify" | "reclaim",
    digest?: Uint8Array
  ) {
    if (suffix !== "" && !lifecycleId(suffix))
      throw new InvalidArgumentError("Expected a generation suffix or an empty string");
    const request: JsonObject = {
      action,
      version: suffix === "" ? null : suffix,
      timeout_ms: timeoutMs(options?.timeout_ms),
    };
    if (digest !== undefined) {
      const bytes = toRawBytes(digest);
      if (bytes.length !== 0 && bytes.length !== 32)
        throw new InvalidArgumentError("Expected a 32-byte envelope digest");
      if (bytes.length) request.envelope_sha256 = bytes.toString("hex");
    }
    return s.read<T>("protected_retired_file", [this.#name, s.secret(secret), s.json(request)]);
  }
  retiredKeyDependencies(secret: Uint8Array, suffix = "", options?: ProtectedTimeoutOptions) {
    return this.#run(async (s) => {
      if (options === undefined)
        return s.read<ProtectedKeyDependencies>("protected_retired_key_dependencies", [
          this.#name,
          s.secret(secret),
          s.text(suffix),
        ]);
      const result = await this.#timedRetiredFile<ProtectedKeyDependencies>(
        s,
        secret,
        suffix,
        options,
        "dependencies"
      );
      const keys = result?.key_dependencies;
      if (
        !isObject(keys?.file) ||
        !isObject(keys?.field) ||
        !digestHex(keys.file_envelope_sha256) ||
        !digestHex(keys.field_envelope_sha256)
      )
        throw new InternalError("Incomplete retained key dependency report");
      return result;
    });
  }
  verifyRetiredFile(secret: Uint8Array, suffix = "", options?: ProtectedTimeoutOptions) {
    return this.#run(async (s) => {
      if (options === undefined)
        return s.invoke("protected_verify_retired_file", [
          this.#name,
          s.secret(secret),
          s.text(suffix),
        ]);
      const verified = await this.#timedRetiredFile<boolean>(s, secret, suffix, options, "verify");
      if (verified !== true) throw new InternalError("Missing retained file verification");
    });
  }
  reclaimRetiredFile(
    secret: Uint8Array,
    suffix: string,
    envelopeSHA256: Uint8Array = new Uint8Array(),
    options?: ProtectedTimeoutOptions
  ) {
    return this.#run(async (s) => {
      const removed =
        options === undefined
          ? await s.read<boolean>("protected_reclaim_retired_file", [
              this.#name,
              s.secret(secret),
              s.text(suffix),
              s.secret(envelopeSHA256),
            ])
          : await this.#timedRetiredFile<boolean>(
              s,
              secret,
              suffix,
              options,
              "reclaim",
              envelopeSHA256
            );
      if (typeof removed !== "boolean")
        throw new InternalError("Missing retained file removal status");
      return removed;
    });
  }
  stagePlaintext(secret: Uint8Array, schema: JsonInput, path: string, sha256: string) {
    return this.#run((s) =>
      s.read<ProtectedMigrationReceipt>("protected_stage_plaintext", [
        this.#name,
        s.secret(secret),
        s.json(schema),
        s.text(path),
        s.text(sha256),
      ])
    );
  }
  /**
   * Stage one bounded page. After a lost reply, repeat the same window.
   * Publish separately with migratePlaintext only after verified is true.
   */
  stagePlaintextPage(
    secret: Uint8Array,
    schema: JsonInput,
    path: string,
    sha256: string,
    window: ProtectedMigrationWindow | string | Uint8Array
  ) {
    return this.#run(async (s) => {
      const receipt = await s.read<ProtectedMigrationPageReceipt>(
        "protected_stage_plaintext_page",
        [this.#name, s.secret(secret), s.json(schema), s.text(path), s.text(sha256), s.json(window)]
      );
      if (typeof receipt?.verified !== "boolean")
        throw new InternalError("Missing bounded migration verification status");
      return receipt;
    });
  }
  migratePlaintext(secret: Uint8Array, schema: JsonInput, path: string, sha256: string) {
    return this.#run((s) =>
      s.read<ProtectedMigrationReceipt>("protected_migrate_plaintext", [
        this.#name,
        s.secret(secret),
        s.json(schema),
        s.text(path),
        s.text(sha256),
      ])
    );
  }
  /**
   * Recheck an approved verified reservation without opening the source.
   * Publish only on explicit request. After an uncertain publication, check
   * the active file and pending reservations before retrying.
   */
  finishPlaintext(
    secret: Uint8Array,
    schema: JsonInput,
    reservation: PendingProtectedMigration,
    options: ProtectedMigrationFinishOptions
  ) {
    return this.#run(async (s) => {
      const request = migrationFinishRequest(this.#name, reservation, options);
      const result = await s.read<ProtectedMigrationReceipt>("protected_finish_plaintext", [
        this.#name,
        s.secret(secret),
        s.json(schema),
        s.json(request),
      ]);
      if (
        result?.file_id !== request.file_id ||
        result.source_sha256 !== request.source_sha256 ||
        !isUint64(result.rows) ||
        BigInt(result.rows) !== BigInt(request.rows) ||
        !isUint64(result.resumed_rows) ||
        result.resumed_rows > result.rows
      )
        throw new InternalError("Migration receipt does not match the verified reservation");
      return result;
    });
  }
  cancelPlaintextCopy(secret: Uint8Array, fileId: string) {
    return this.#run((s) =>
      s.invoke("protected_cancel_plaintext_copy", [this.#name, s.secret(secret), s.text(fileId)])
    );
  }
}
