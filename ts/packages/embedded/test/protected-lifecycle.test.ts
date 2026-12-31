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
import { expect, expectTypeOf, it, onTestFinished, vi } from "vitest";
import { Database } from "../src/database.js";
import { ErrorCode, InternalError, InvalidArgumentError, UnsupportedError } from "../src/errors.js";
import type {
  PendingProtectedMigration,
  ProtectedRekeyRequest,
  ProtectedTimeoutOptions,
} from "../src/index.js";
import { parseMemoryJson, type SliceArg } from "../src/marshal.js";
import type { NativeLibrary } from "../src/native.js";

const secret = Buffer.alloc(32, 42);
const timeout = { timeout_ms: 1234 } satisfies ProtectedTimeoutOptions;
const reservation = {
  table: "reports",
  state: "verified",
  table_id: 0xffffffffffffffffn,
  rows: 9007199254740993n,
  file_id: "a".repeat(32),
  stage_id: "b".repeat(32),
  operation_id: "c".repeat(32),
  file_sha256: "d".repeat(64),
  source_sha256: "e".repeat(64),
} satisfies PendingProtectedMigration;

// Keep the output bytes alive through the asynchronous read. Capture only
// the final JSON argument, never the operator secret or schema.
function mockTable(replies: Record<string, string[]> = {}) {
  const requests: unknown[] = [];
  const inputs: Buffer[] = [];
  const outputs: Buffer[] = [];
  const func = vi.fn((symbol: string, _result: string, signature: unknown[]) => {
    const queue = replies[symbol];
    if (!queue) throw new Error("Missing export");
    return {
      async(...args: unknown[]) {
        expect(args.length).toBe(signature.length + 1);
        const request = (args.at(-3) as SliceArg).ptr;
        const reply = queue.shift();
        if (!request || reply === undefined) throw new Error("Unexpected native call");
        inputs.push(request);
        requests.push(parseMemoryJson(request));
        const output = Buffer.from(reply);
        outputs.push(output);
        Object.assign(args.at(-2) as object, { ptr: koffi.address(output), len: output.length });
        const done = args.at(-1) as (error: null, result: number) => void;
        done(null, ErrorCode.OK);
      },
    };
  });
  const bufferFreeZero = vi.fn();
  const db = new Database({ handle: { func }, bufferFreeZero } as unknown as NativeLibrary, null);
  onTestFinished(async () => {
    await db.close();
    for (const input of inputs) expect(input).toEqual(Buffer.alloc(input.length));
    expect(bufferFreeZero.mock.calls.length).toBeGreaterThanOrEqual(outputs.length);
  });
  return { table: db.protectedTable("reports"), func, requests };
}

it("sends just the remaining timeout when retrying deferred field rekey cleanup", async () => {
  const request = {
    operation_id: reservation.operation_id,
    expected_file_id: reservation.file_id,
    file_key_id: "next",
    field_key_id: "next",
    cancel: true,
  } satisfies ProtectedRekeyRequest;
  const attempts = [
    { ...request, copy_limits: { timeout_ms: 1 } },
    { ...request, copy_limits: { timeout_ms: 2000 } },
  ] satisfies ProtectedRekeyRequest[];
  const batch = { timeout_ms: 1, max_batch_bytes: 1 };
  expectTypeOf({ ...request, copy_limits: batch }).not.toExtend<ProtectedRekeyRequest>();
  expectTypeOf({ ...request, copy_limits: {} }).not.toExtend<ProtectedRekeyRequest>();
  const { table, requests } = mockTable({
    antfly_db_protected_rekey_field: ["deferred", "removed"].map((cleanup) =>
      JSON.stringify({ cancelled: true, file_id: request.expected_file_id, cleanup })
    ),
  });
  const cleanups = [];
  for (const attempt of attempts) cleanups.push((await table.rekeyField(secret, attempt)).cleanup);
  expect(cleanups).toEqual(["deferred", "removed"]);
  expect(requests).toEqual(attempts);
});

it("requires lifecycle support before dispatching timed or staged writes, including raw JSON", async () => {
  const { table, requests } = mockTable({ antfly_db_protected_rewrap_key: ["true"] });
  const basic = { scope: "file", key_id: "new" };
  const stage = { ...basic, stage_only: true, operation_id: reservation.operation_id };
  for (const input of [
    stage,
    JSON.stringify(stage),
    Buffer.from(JSON.stringify(stage)),
    { ...basic, ...timeout },
  ]) {
    await expect(table.rewrapKey(secret, input)).rejects.toThrow(UnsupportedError);
  }
  await expect(table.verifyRetiredFile(secret, "", timeout)).rejects.toThrow(UnsupportedError);
  await expect(table.retiredKeyDependencies(secret, "", timeout)).rejects.toThrow(UnsupportedError);
  await expect(table.reclaimRetiredFile(secret, "", Buffer.alloc(32), timeout)).rejects.toThrow(
    UnsupportedError
  );
  await expect(table.finishPlaintext(secret, {}, reservation, { publish: true })).rejects.toThrow(
    UnsupportedError
  );
  await expect(table.rewrapKey(secret, basic)).resolves.toBe(true);
  expect(requests).toEqual([basic]);
});

it("preserves the approved uint64 file budget after the rewrap capability check", async () => {
  const { table, requests, func } = mockTable({
    antfly_db_protected_retired_file: [],
    antfly_db_protected_rewrap_key: ["true", "false"],
  });
  const stage = {
    scope: "file",
    key_id: "new",
    stage_only: true,
    operation_id: reservation.operation_id,
    max_file_bytes: 0xffffffffffffffffn,
  };
  await expect(table.rewrapKey(secret, stage)).resolves.toBe(true);
  const direct = { scope: "field", key_id: "new", ...timeout };
  await expect(table.rewrapKey(secret, direct)).resolves.toBe(false);
  expect(requests).toEqual([stage, direct]);
  expect(func.mock.calls.map(([symbol]) => symbol)).toEqual([
    "antfly_db_protected_retired_file",
    "antfly_db_protected_rewrap_key",
  ]);
});

it("uses the exact version and envelope digest for timed predecessor checks and removal", async () => {
  const keys = {
    file: {},
    field: {},
    file_envelope_sha256: "33".repeat(32),
    field_envelope_sha256: "44".repeat(32),
  };
  const report = { key_dependencies: keys };
  const { table, requests } = mockTable({
    antfly_db_protected_retired_file: ["true", JSON.stringify(report), "true", "false"],
  });
  const version = reservation.file_id;
  const digest = Buffer.alloc(32, 0x33);
  await table.verifyRetiredFile(secret, "", timeout);
  await expect(table.retiredKeyDependencies(secret, version, timeout)).resolves.toEqual(report);
  await expect(table.reclaimRetiredFile(secret, version, digest, timeout)).resolves.toBe(true);
  await expect(table.reclaimRetiredFile(secret, version, undefined, timeout)).resolves.toBe(false);
  expect(requests).toEqual([
    { action: "verify", version: null, ...timeout },
    { action: "dependencies", version, ...timeout },
    { action: "reclaim", version, envelope_sha256: keys.file_envelope_sha256, ...timeout },
    { action: "reclaim", version, ...timeout },
  ]);
  expect(digest).toEqual(Buffer.alloc(32, 0x33));
});

it("rejects invalid lifetimes and generation identities before resolving native calls", async () => {
  const { table, func } = mockTable();
  for (const timeout_ms of [0, 1.5, -1, 2 ** 32]) {
    await expect(table.verifyRetiredFile(secret, "", { timeout_ms })).rejects.toThrow(
      InvalidArgumentError
    );
    await expect(
      table.finishPlaintext(secret, {}, reservation, { publish: true, timeout_ms })
    ).rejects.toThrow(InvalidArgumentError);
    await expect(
      table.rewrapKey(secret, { scope: "file", key_id: "new", timeout_ms })
    ).rejects.toThrow(InvalidArgumentError);
  }
  for (const suffix of ["0".repeat(32), "A".repeat(32), "a"]) {
    await expect(table.retiredKeyDependencies(secret, suffix, timeout)).rejects.toThrow(
      InvalidArgumentError
    );
  }
  await expect(table.reclaimRetiredFile(secret, "", Buffer.alloc(31), timeout)).rejects.toThrow(
    InvalidArgumentError
  );
  expect(func).not.toHaveBeenCalled();
});

it("checks a verified migration by exact receipt with no source path and lossless IDs", async () => {
  const { file_id, source_sha256, rows } = reservation;
  const receipt = `{"file_id":"${file_id}","source_sha256":"${source_sha256}","rows":${rows},"resumed_rows":3}`;
  const { table, requests } = mockTable({
    antfly_db_protected_finish_plaintext: [receipt, receipt],
  });
  const pin = {
    table_id: reservation.table_id,
    file_id,
    source_sha256,
    rows,
    file_sha256: reservation.file_sha256,
    stage_id: reservation.stage_id,
    operation_id: reservation.operation_id,
  };
  const verified = { file_id, source_sha256, rows, resumed_rows: 3 };
  await expect(table.finishPlaintext(secret, {}, reservation, { publish: false })).resolves.toEqual(
    verified
  );
  await expect(
    table.finishPlaintext(
      secret,
      {},
      { ...reservation, operation_id: null },
      { publish: true, ...timeout }
    )
  ).resolves.toEqual(verified);
  expect(requests).toEqual([
    { ...pin, publish: false },
    { ...pin, operation_id: null, publish: true, ...timeout },
  ]);
});

it("rejects incomplete and mismatched migration reservations before publication", async () => {
  const { table, func } = mockTable();
  for (const change of [
    { state: "copying" as const },
    { table: "other" },
    { table_id: 0 },
    { rows: 2n ** 64n },
    { rows: Number.MAX_SAFE_INTEGER + 1 },
    { file_id: "" },
    { stage_id: "00" },
    { operation_id: undefined },
    { file_sha256: null },
    { source_sha256: "A".repeat(64) },
  ]) {
    await expect(
      table.finishPlaintext(secret, {}, { ...reservation, ...change }, { publish: true })
    ).rejects.toThrow(InvalidArgumentError);
  }
  expect(func).not.toHaveBeenCalled();
});

it("requires explicit completion evidence for each timed operation", async () => {
  const { table } = mockTable({
    antfly_db_protected_retired_file: [
      "false",
      '{"key_dependencies":{"file":{},"field":{}}}',
      "null",
    ],
    antfly_db_protected_rewrap_key: ["null"],
    antfly_db_protected_finish_plaintext: [
      JSON.stringify({
        file_id: reservation.file_id,
        source_sha256: reservation.source_sha256,
        rows: 1,
        resumed_rows: 0,
      }),
    ],
  });
  await expect(table.verifyRetiredFile(secret, "", timeout)).rejects.toThrow(InternalError);
  await expect(table.retiredKeyDependencies(secret, "", timeout)).rejects.toThrow(InternalError);
  await expect(table.reclaimRetiredFile(secret, "", Buffer.alloc(32), timeout)).rejects.toThrow(
    InternalError
  );
  await expect(
    table.rewrapKey(secret, { scope: "field", key_id: "new", ...timeout })
  ).rejects.toThrow(InternalError);
  await expect(table.finishPlaintext(secret, {}, reservation, { publish: false })).rejects.toThrow(
    InternalError
  );
});
