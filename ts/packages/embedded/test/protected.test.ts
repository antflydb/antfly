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

import { createHash, randomBytes } from "node:crypto";
import {
  copyFileSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import koffi from "koffi";
import { expect, it, onTestFinished, vi } from "vitest";
import { create, Database, openWithOptions } from "../src/database.js";
import {
  ErrorCode,
  InternalError,
  InvalidArgumentError,
  NotFoundError,
  UnsupportedError,
  VersionConflictError,
} from "../src/errors.js";
import type {
  ProtectedCopyLimits,
  ProtectedMigrationWindow,
  ProtectedRekeyRequest,
} from "../src/index.js";
import type { SliceArg } from "../src/marshal.js";
import type { NativeLibrary } from "../src/native.js";
import { Profile, Storage } from "../src/types.js";
import { describeWithLibrary } from "./helpers.js";
import { bytes, issuer } from "./protected-issuer.js";

const schema = {
  storage_mode: "protected_document",
  managed_encryption: {
    field: "notes",
    read_role: "reader",
    write_role: "writer",
    decrypt_role: "doctor",
  },
};

function fixture() {
  const dir = mkdtempSync(join(tmpdir(), "antfly-protected-"));
  const secret = randomBytes(32);
  const handles: Database[] = [];
  onTestFinished(async () => {
    for (const handle of handles) await handle.close();
    rmSync(dir, { recursive: true, force: true });
  });
  function ring(name: string) {
    const path = join(dir, name);
    const keys = ["key", "next"].map((id) => ({ id, key: randomBytes(32).toString("hex") }));
    writeFileSync(path, JSON.stringify({ active: "key", keys }), { mode: 0o600 });
    return path;
  }
  const authority = {
    database: "main",
    issuer: "hospital",
    auth_revision: 7,
    catalog_epoch: 4,
    file_keyring: ring("files"),
    field_keyring: ring("fields"),
  };
  async function open(name = "db", profile = Profile.Native) {
    const db = await openWithOptions(join(dir, name), { storage: Storage.Directory, profile });
    handles.push(db);
    await db.configureProtectedTables(authority, secret);
    return db;
  }
  return { dir, secret, open, ring };
}

it("never falls back to an unbounded import when the page symbol is absent", async () => {
  const func = vi.fn(() => {
    throw new Error("missing symbol");
  });
  const db = new Database(
    { handle: { func }, bufferFreeZero: vi.fn() } as unknown as NativeLibrary,
    null
  );
  try {
    const table = db.protectedTable("reports");
    expect(func).not.toHaveBeenCalled();
    await expect(
      table.stagePlaintextPage(randomBytes(32), schema, "source.aflite", "a".repeat(64), {
        operation_id: "1".repeat(32),
        after_rows: 0,
        max_rows: 1,
      })
    ).rejects.toThrow(UnsupportedError);
    expect(func.mock.calls).toEqual([
      ["antfly_db_protected_stage_plaintext_page", "uint32_t", expect.any(Array)],
    ]);
  } finally {
    await db.close();
  }
});

it("preserves uint64 migration cursors and rejects a missing verification result", async () => {
  const pin = "a".repeat(64);
  const operation_id = "1".repeat(32);
  const copy_limits = {
    timeout_ms: 0xffffffff,
    max_batch_bytes: 2 ** 21,
  } satisfies ProtectedCopyLimits;
  const window = {
    operation_id,
    after_rows: 9007199254740993n,
    max_rows: 1,
    copy_limits,
  } satisfies ProtectedMigrationWindow;
  const secret = Buffer.alloc(32, 42);
  const inputs: Buffer[] = [];
  const reply = Buffer.from(
    `{"file_id":"${operation_id}","source_sha256":"${pin}","rows":9007199254740994,"resumed_rows":9007199254740993,"verified":false}`
  );
  const incomplete = Buffer.from("{}");
  let output = reply;
  const invoke = vi.fn((...args: unknown[]) => {
    const owned = (args.slice(2, 7) as SliceArg[]).map((slice) => slice.ptr as Buffer);
    expect(owned[4]?.toString()).toContain('"after_rows":9007199254740993');
    expect(JSON.parse(owned[4]?.toString() ?? "")).toHaveProperty("copy_limits", copy_limits);
    inputs.push(...owned);
    Object.assign(args[7] as object, { ptr: koffi.address(output), len: output.length });
    const done = args.at(-1) as (error: null, result: number) => void;
    done(null, ErrorCode.OK);
  });
  const func = vi.fn(() => ({ async: invoke }));
  const bufferFreeZero = vi.fn();
  const db = new Database({ handle: { func }, bufferFreeZero } as unknown as NativeLibrary, null);
  try {
    const table = db.protectedTable("reports");
    const stage = () => table.stagePlaintextPage(secret, schema, "source.aflite", pin, window);
    expect(await stage()).toMatchObject({
      rows: 9007199254740994n,
      resumed_rows: window.after_rows,
      verified: false,
    });
    output = incomplete;
    await expect(stage()).rejects.toThrow(InternalError);
    expect(func).toHaveBeenCalledTimes(1);
    expect(invoke).toHaveBeenCalledTimes(2);
    expect(bufferFreeZero).toHaveBeenCalledTimes(2);
    for (const input of inputs) expect(input).toEqual(Buffer.alloc(input.length));
    expect(secret).toEqual(Buffer.alloc(32, 42));
  } finally {
    await db.close();
  }
});

describeWithLibrary("protected tables", () => {
  it("enforces document grants and preserves atomic batch and version checks", async () => {
    const { open, secret } = fixture();
    const db = await open();
    await db.createTable("reports", schema);
    const table = db.protectedTable("reports");
    const sign = await issuer(table, secret);
    const write = sign("write", ["writer"]);
    const read = sign("read", ["reader"]);
    const decrypt = sign("read", ["reader", "doctor"]);
    const doc = { visits: 3, notes: "clinical-marker" };
    await table.put(write, "one", doc);
    await expect(db.openTable("reports")).rejects.toThrow();
    await db.createTable("other", schema);
    const other = db.protectedTable("other");
    await expect(other.put(write, "one", doc)).rejects.toBeInstanceOf(InvalidArgumentError);
    await table.batch(write, [
      { key: "two", value: doc },
      { key: "three", value: doc },
    ]);
    await expect(
      table.batch(write, [
        { key: "two", delete: true },
        { key: "invalid", value: { visits: 2 } },
      ])
    ).rejects.toBeInstanceOf(InvalidArgumentError);
    expect((await table.get(decrypt, "two", true)).value).toEqual(doc);
    await table.delete(write, "three");
    await expect(table.get(read, "three")).rejects.toBeInstanceOf(NotFoundError);
    await expect(table.get(read, "one", true)).rejects.toBeInstanceOf(InvalidArgumentError);
    const tampered = Buffer.from(decrypt.slice(0, -1) + (decrypt.endsWith("0") ? "1" : "0"));
    await expect(table.get(tampered, "one", true)).rejects.toBeInstanceOf(InvalidArgumentError);
    const { value, version } = await table.getVersioned(read, "one");
    expect(value).toEqual({ visits: 3 });
    expect(version).toBeGreaterThan(0n);
    const patch = [
      { op: "$inc", path: "visits", value: 2 },
      { op: "$set", path: "notes", value: "new" },
    ];
    await expect(table.patch(read, "one", patch)).rejects.toThrow();
    await table.patch(write, "one", patch, version);
    await expect(table.patch(write, "one", patch, version)).rejects.toBeInstanceOf(
      VersionConflictError
    );
    expect((await table.getVersioned(Buffer.from(decrypt), "one", true)).value).toEqual({
      visits: 5,
      notes: "new",
    });
    await db.setProtectedTableRevisions(8, 4);
    await expect(table.get(decrypt, "one", true)).rejects.toThrow();
    await expect(table.delete(write, "one")).rejects.toThrow();
    expect((await table.get(sign("read", ["reader"], {}, 8), "one")).value).toEqual({ visits: 5 });
  });

  it("intersects document projections with nested field grants", async () => {
    const { open, secret } = fixture();
    const db = await open();
    await db.createTable("reports", {
      storage_mode: "protected_document",
      managed_encryption: {
        fields: ["patient.notes", "patient.diagnosis"],
        decrypt_roles: ["notes", "diagnosis"],
        read_role: "reader",
        write_role: "writer",
      },
    });
    const table = db.protectedTable("reports");
    const sign = await issuer(table, secret);
    const doc = { patient: { visits: 2, notes: "treatment", diagnosis: "restricted" } };
    await table.put(sign("write", ["writer"]), "row", doc);
    const both = ["reader", "notes", "diagnosis"];
    expect((await table.getVersioned(sign("read", both), "row", true)).value).toEqual(doc);
    for (const grant of [
      sign("read", ["reader", "notes"]),
      sign("read", both, { document_projection: ["patient.*", "-patient.diagnosis"] }),
    ]) {
      expect((await table.getVersioned(grant, "row", true)).value).toEqual({
        patient: { visits: 2, notes: "treatment" },
      });
    }
  });

  it("applies SQL column grants, projections and revocation to binary values and predicates", async () => {
    const { open, secret } = fixture();
    const db = await open();
    const reader = "1".repeat(32),
      writer = "2".repeat(32),
      attachment = "3".repeat(32),
      notes = "4".repeat(32);
    const policy = JSON.stringify({
      fields: ["attachment", "notes"],
      read_role: reader,
      write_role: writer,
      decrypt_roles: [attachment, notes],
    });
    await db.sqlJson({
      statement: `CREATE TABLE reports(visits BIGINT NOT NULL, notes BYTEA NOT NULL, attachment BYTEA NOT NULL)
        WITH (antfly.storage_mode='protected_relational', antfly.managed_encryption='${policy}')`,
    });
    const table = db.protectedTable("reports");
    const sign = await issuer(table, secret, true);
    const write = sign("write", [writer]);
    const read = sign("read", [reader]);
    const notesOnly = sign("read", [reader, notes]);
    const first = sign("read", [reader, attachment, notes], { sql_projection: 1 });
    const data = Buffer.from([0, 255, 32]);
    const row = { visits: 4 };
    await expect(table.putColumns(write, "item", row, { notes: data })).rejects.toBeInstanceOf(
      InvalidArgumentError
    );
    await expect(
      table.putColumns(write, "item", row, { notes: Buffer.alloc(65536), attachment: data })
    ).rejects.toBeInstanceOf(InvalidArgumentError);
    await table.putColumns(write, "item", row, { notes: data, attachment: Buffer.alloc(0) });
    expect(await table.getColumns(read, "item")).toEqual({ value: row, columns: null });
    expect((await table.getColumns(notesOnly, "item", true)).columns).toEqual({ notes: data });
    expect((await table.getColumns(first, "item", true)).columns).toEqual({
      attachment: Buffer.alloc(0),
    });
    expect(await table.select(notesOnly, "SELECT * FROM reports")).toMatchObject({ rows: [["4"]] });
    const query = "SELECT notes, octet_length(notes) FROM reports WHERE visits=$1";
    await expect(table.select(notesOnly, query, [4])).rejects.toThrow();
    for (const grant of [read, first]) {
      await expect(
        table.selectDecrypted(grant, "SELECT visits FROM reports WHERE octet_length(notes)>0")
      ).rejects.toThrow();
    }
    expect(await table.selectDecrypted(notesOnly, query, [4])).toMatchObject({
      rows: [["\\x00ff20", "3"]],
    });
    await db.setProtectedTableRevisions(8, 4);
    await expect(table.selectDecrypted(notesOnly, query, [4])).rejects.toThrow();
    await expect(table.getColumns(notesOnly, "item", true)).rejects.toThrow();
  });

  it("resumes direct field rotation after restart without a staged successor", async () => {
    const { open, secret } = fixture();
    let db = await open();
    await db.createTable("reports", schema);
    let table = db.protectedTable("reports");
    const write = (await issuer(table, secret))("write", ["writer"]);
    for (const key of ["a", "b", "c"]) await table.put(write, key, { visits: 1, notes: key });
    const request = {
      operation_id: randomBytes(16).toString("hex"),
      expected_file_id: (await table.keyDependencies(secret)).file_id,
      file_key_id: "next",
      field_key_id: "next",
      max_rows: 1,
    } satisfies ProtectedRekeyRequest;
    expect(await table.rekeyField(secret, request)).toMatchObject({
      rows_copied: 1,
      complete: false,
    });
    await db.close();
    db = await open();
    table = db.protectedTable("reports");
    let progress = await table.rekeyField(secret, request);
    for (let step = 2; !progress.complete && step < 5; step++) {
      progress = await table.rekeyField(secret, request);
    }
    expect(progress).toMatchObject({ complete: true, rows_copied: 3 });
    expect(progress.file_id).toBeTruthy();
    expect(progress.file_id).not.toBe(request.expected_file_id);
  });

  it("resumes bounded field rotation after restart and pins predecessor reclamation", async () => {
    const { open, secret } = fixture();
    let db = await open();
    await db.createTable("reports", schema);
    let table = db.protectedTable("reports");
    const write = (await issuer(table, secret))("write", ["writer"]);
    const doc = { visits: 1, notes: "protected" };
    for (const key of ["a", "b", "c"]) await table.put(write, key, doc);
    await expect(table.keyDependencies(randomBytes(32))).rejects.toThrow();
    const before = await table.keyDependencies(secret);
    expect(before.file_id).toBeTruthy();
    const wrap = { scope: "field", key_id: "next" };
    expect(await table.rewrapKey(secret, wrap)).toBe(true);
    expect(await table.rewrapKey(secret, wrap)).toBe(false);
    const wrapped = await table.keyDependencies(secret);
    const pair = wrapped.key_dependencies;
    expect(pair.file_envelope_sha256).toBe(before.key_dependencies.file_envelope_sha256);
    expect(pair.field_envelope_sha256).toMatch(/^[a-f0-9]{64}$/);
    expect(pair.field_envelope_sha256).not.toBe(before.key_dependencies.field_envelope_sha256);
    const request = {
      operation_id: randomBytes(16).toString("hex"),
      expected_file_id: before.file_id,
      file_key_id: "next",
      field_key_id: "next",
      max_rows: 1,
      copy_limits: { timeout_ms: 60_000, max_batch_bytes: 64 * 1024 },
    } satisfies ProtectedRekeyRequest;
    const first = { ...request, stage_only: true, after_rows: 0n } satisfies ProtectedRekeyRequest;
    // Lose the first reply and resume with only the original window.
    await table.rekeyField(secret, first);
    expect(await table.fileInventory(secret)).toMatchObject({
      file_generations: expect.arrayContaining([
        expect.objectContaining({ role: "pending", presence: "file" }),
      ]),
    });
    await db.close();
    db = await open();
    table = db.protectedTable("reports");
    await expect(table.rekeyField(secret, { ...first, max_rows: 2 })).rejects.toThrow();
    const replay = await table.rekeyField(secret, first);
    expect(replay).toMatchObject({ rows_copied: 1, complete: false, file_id: before.file_id });
    expect(replay.staged_file_id).toBeUndefined();
    const next = await table.rekeyField(secret, { ...first, after_rows: replay.rows_copied });
    expect(next).toMatchObject({ rows_copied: 2, complete: false, file_id: before.file_id });
    const last = { ...first, after_rows: next.rows_copied };
    const staged = await table.rekeyField(secret, last);
    expect(staged).toMatchObject({ rows_copied: 3, complete: false, file_id: before.file_id });
    if (!staged.staged_file_id) throw new Error("Missing verified successor");
    expect(staged.staged_file_id).not.toBe(before.file_id);
    await db.close();
    db = await open();
    table = db.protectedTable("reports");
    expect(await table.rekeyField(secret, last)).toEqual(staged);
    expect(await table.keyDependencies(secret)).toEqual(wrapped);
    const verified_successor = {
      file_id: staged.staged_file_id,
      rows_copied: staged.rows_copied,
    };
    const publish = { ...request, verified_successor } satisfies ProtectedRekeyRequest;
    await expect(table.rekeyField(secret, { ...last, verified_successor })).rejects.toThrow();
    await expect(
      table.rekeyField(secret, {
        ...request,
        verified_successor: { ...verified_successor, rows_copied: 4 },
      })
    ).rejects.toThrow();
    expect(await table.rekeyField(secret, { ...publish, stage_only: true })).toEqual(staged);
    const progress = await table.rekeyField(secret, publish);
    expect(progress).toMatchObject({ complete: true, ...verified_successor });
    expect(await table.rekeyField(secret, publish)).toEqual(progress);
    await table.verifyRetiredFile(secret, "");
    const timed = { timeout_ms: 60_000 };
    await expect(table.reclaimRetiredFile(secret, "", Buffer.alloc(32), timed)).rejects.toThrow();
    await table.verifyRetiredFile(secret, "", timed);
    const retired = (await table.policy()).retired_generations;
    expect(retired?.files).toHaveLength(1);
    const previous = retired?.files[0];
    if (!previous) throw new Error("Missing predecessor after rekey");
    const digest = bytes(previous.keys.file_envelope_sha256);
    expect(digest).toHaveLength(32);
    expect(pair.file_envelope_sha256).toBe(Buffer.from(digest).toString("hex"));
    await expect(table.retiredKeyDependencies(randomBytes(32))).rejects.toThrow();
    await expect(table.retiredKeyDependencies(secret)).resolves.toEqual(wrapped);
    await expect(table.retiredKeyDependencies(secret, "", timed)).resolves.toEqual(wrapped);
    expect(await table.reclaimRetiredFile(secret, "", digest)).toBe(true);
    await expect(table.retiredKeyDependencies(secret)).rejects.toThrow();
    expect(await table.reclaimRetiredFile(secret, "", digest, timed)).toBe(false);
    await db.close();
    table = (await open()).protectedTable("reports");
    const read = (await issuer(table, secret))("read", ["reader", "doctor"]);
    expect((await table.get(read, "c", true)).value).toEqual(doc);
  });

  it.each([
    "source",
    "reservation",
  ])("publishes verified bounded plaintext after reopen using %s", async (mode) => {
    const { dir, open, secret } = fixture();
    const source = join(dir, "input.aflite");
    const input = await create(source);
    const keys = ["a", "b", "c"];
    try {
      await input.batch(
        keys.map((key) => ({ key, value: { notes: key, visits: 1 } })),
        1
      );
    } finally {
      await input.close();
    }
    const pin = createHash("sha256").update(readFileSync(source)).digest("hex");
    let db = await open();
    let table = db.protectedTable("reports");
    const stage = (window: ProtectedMigrationWindow) =>
      table.stagePlaintextPage(secret, schema, source, pin, window);
    const window = {
      operation_id: randomBytes(16).toString("hex"),
      after_rows: 0n,
      max_rows: 1,
      copy_limits: { max_batch_bytes: 64 * 1024 },
    } satisfies ProtectedMigrationWindow;
    await expect(stage({ ...window, max_rows: 257 })).rejects.toThrow();
    await expect(stage({ ...window, after_rows: 1n })).rejects.toThrow();
    const first = await stage(window);
    expect(first).toMatchObject({ rows: 1, resumed_rows: 0, source_sha256: pin, verified: false });
    await db.close();
    db = await open();
    table = db.protectedTable("reports");
    expect(await db.pendingProtectedMigrations(secret)).toMatchObject([
      { operation_id: window.operation_id, state: "copying", file_id: first.file_id },
    ]);
    await expect(table.migratePlaintext(secret, schema, source, pin)).rejects.toThrow();
    await expect(stage({ ...window, operation_id: "f".repeat(32) })).rejects.toThrow();
    const replay = await stage(window);
    expect(replay).toEqual({ ...first, resumed_rows: 1 });
    const second = await stage({ ...window, after_rows: replay.rows });
    expect(second).toEqual({ ...first, rows: 2, resumed_rows: 1 });
    const finalWindow = { ...window, after_rows: second.rows };
    const verified = await stage(finalWindow);
    expect(verified).toEqual({ ...first, rows: 3, resumed_rows: 2, verified: true });
    rmSync(source);
    expect(await stage(finalWindow)).toEqual(verified);
    const [reservation] = await db.pendingProtectedMigrations(secret);
    if (!reservation) throw new Error("Missing verified candidate");
    expect(reservation).toMatchObject({
      state: "verified",
      operation_id: window.operation_id,
      file_id: first.file_id,
      rows: 3,
    });
    const check = { publish: false, timeout_ms: 60_000 };
    await expect(
      table.finishPlaintext(secret, schema, { ...reservation, rows: 2 }, check)
    ).rejects.toThrow();
    const verifiedFile = await table.finishPlaintext(secret, schema, reservation, check);
    expect(verifiedFile).toMatchObject({ file_id: first.file_id, rows: 3, source_sha256: pin });
    expect(await db.pendingProtectedMigrations(secret)).toEqual([reservation]);
    const published =
      mode === "source"
        ? await table.migratePlaintext(secret, schema, source, pin)
        : await table.finishPlaintext(secret, schema, reservation, { ...check, publish: true });
    expect(published).toEqual(verifiedFile);
    expect(await db.pendingProtectedMigrations(secret)).toEqual([]);
    const read = (await issuer(table, secret))("read", ["reader", "doctor"]);
    for (const key of keys) expect((await table.get(read, key, true)).value.notes).toBe(key);
  });

  it("recovers a staged v0.3.10 plaintext migration and restores a pinned hosted backup", async () => {
    const { dir, open, secret, ring } = fixture();
    const source = join(dir, "source.afb");
    copyFileSync(
      new URL("../../../../go/pkg/embedded/testdata/field-v0.3.10.afb", import.meta.url),
      source
    );
    const pin = "1df0e4ef8af9a161d11ee757ee0cebd08b8ddf36068c1bf22fbba5384cf58954";
    const wrong = "0".repeat(64);
    const digest = (file: string) => createHash("sha256").update(readFileSync(file)).digest("hex");
    expect(digest(source)).toBe(pin);
    let db = await open("original", Profile.Hosted);
    let table = db.protectedTable("reports");
    await expect(table.stagePlaintext(secret, schema, source, wrong)).rejects.toThrow();
    const staged = await table.stagePlaintext(secret, schema, source, pin);
    expect(staged.file_id).toBeTruthy();
    const reserved = await db.pendingProtectedMigrations(secret);
    expect(reserved).toMatchObject([{ stage_id: expect.stringMatching(/^[0-9a-f]{32}$/) }]);
    await db.close();
    rmSync(source);

    db = await open("original", Profile.Hosted);
    table = db.protectedTable("reports");
    expect(await db.pendingProtectedMigrations(secret)).toEqual(reserved);
    expect(reserved).toMatchObject([
      { state: "verified", table: "reports", file_id: staged.file_id, source_sha256: pin },
    ]);
    await expect(table.cancelPlaintextCopy(secret, staged.file_id)).rejects.toThrow();
    await expect(table.migratePlaintext(secret, schema, source, wrong)).rejects.toThrow();
    expect(await table.migratePlaintext(secret, schema, source, pin)).toEqual(staged);
    expect(await db.pendingProtectedMigrations(secret)).toEqual([]);
    const archive = join(dir, "transfer.afe");
    const transfer = ring("transfer-ring");
    await db.backupEncryptedFile(archive, transfer);
    await db.close();
    expect(readFileSync(archive).includes("released-test-value")).toBe(false);
    for (const entry of readdirSync(join(dir, "original"), {
      recursive: true,
      withFileTypes: true,
    })) {
      if (entry.isFile()) {
        const path = join(entry.parentPath, entry.name);
        expect(readFileSync(path).includes("released-test-value"), path).toBe(false);
      }
    }
    rmSync(join(dir, "original"), { recursive: true });

    const unconfigured = await openWithOptions(join(dir, "recovered"), {
      storage: Storage.Directory,
      profile: Profile.Hosted,
    });
    try {
      await expect(
        unconfigured.importEncryptedFile(archive, transfer, { sourceSha256: digest(archive) })
      ).rejects.toThrow();
    } finally {
      await unconfigured.close();
    }
    const target = await open("recovered", Profile.Hosted);
    await expect(
      target.importEncryptedFile(archive, transfer, { sourceSha256: wrong })
    ).rejects.toThrow();
    await target.importEncryptedFile(archive, transfer, { sourceSha256: digest(archive) });
    await target.close();
    rmSync(archive);
    rmSync(transfer);

    table = (await open("recovered", Profile.Hosted)).protectedTable("reports");
    const sign = await issuer(table, secret);
    expect((await table.get(sign("read", ["reader"]), "a")).value).toEqual({ count: 1 });
    expect((await table.get(sign("read", ["reader", "doctor"]), "a", true)).value).toEqual({
      count: 1,
      notes: "released-test-value",
    });
  });
});
