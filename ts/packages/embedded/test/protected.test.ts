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

import { createHash, createHmac, randomBytes } from "node:crypto";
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
import { stringify } from "lossless-json";
import { expect, it, onTestFinished } from "vitest";
import { type Database, openWithOptions } from "../src/database.js";
import { InvalidArgumentError, NotFoundError, VersionConflictError } from "../src/errors.js";
import { Profile, Storage } from "../src/types.js";
import { describeWithLibrary } from "./helpers.js";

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

type Table = ReturnType<Database["protectedTable"]>;
function bytes(data: string | number[]) {
  return typeof data === "string" ? Buffer.from(data, "utf8") : Buffer.from(data);
}

// Model an external issuer. Preserve the full uint64 table ID and bind
// every grant to the physical enrollment returned by the native library.
async function issuer(table: Table, secret: Buffer, sql = false) {
  const { policy: p } = await table.policy();
  const derived = createHmac("sha256", secret)
    .update("antfly/row-policy-principal/key/v1")
    .digest();
  expect(bytes(p.id)).toHaveLength(16);
  return (
    access: "write" | "read",
    grants: string[],
    projection: { sql_projection?: number; document_projection?: string[] } = {},
    revision = 7
  ) => {
    const claims = stringify({
      principal: "test-user",
      roles: sql ? grants.map((id) => `$antfly.sql.role:${id}`) : grants,
      sql_roles: sql ? grants : [],
      auth_revision: revision,
      table_id: p.table_id,
      table: p.table,
      database: p.database,
      policy_generation: p.generation,
      catalog_epoch: p.catalog_epoch,
      access,
      expires: Math.floor(Date.now() / 1000) + 25,
      ...projection,
    });
    if (!claims) throw new Error("empty grant");
    const body = Buffer.from(claims).toString("base64url");
    const tag = createHmac("sha256", derived)
      .update("antfly/managed-policy-principal/v1\0")
      .update(bytes(p.id))
      .update(
        [p.proof_binding.namespace, p.proof_binding.physical_name, "hospital", body].join("\0")
      )
      .digest("hex");
    return `m1:${body}:${tag}`;
  };
}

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
    const request = {
      operation_id: randomBytes(16).toString("hex"),
      expected_file_id: before.file_id,
      file_key_id: "next",
      field_key_id: "next",
      max_rows: 1,
    };
    expect(await table.rekeyField(secret, request)).toMatchObject({
      rows_copied: 1,
      complete: false,
    });
    expect(await table.fileInventory(secret)).toMatchObject({
      file_generations: expect.arrayContaining([
        expect.objectContaining({ role: "pending", presence: "file" }),
      ]),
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
    expect(progress.file_id).not.toBe(before.file_id);
    await table.verifyRetiredFile(secret, "");
    await expect(table.reclaimRetiredFile(secret, "", Buffer.alloc(32))).rejects.toThrow();
    await table.verifyRetiredFile(secret, "");
    const retired = (await table.policy()).retired_generations;
    expect(retired?.files).toHaveLength(1);
    const previous = retired?.files[0];
    if (!previous) throw new Error("Missing predecessor after rekey");
    const digest = bytes(previous.keys.file_envelope_sha256);
    expect(digest).toHaveLength(32);
    expect(await table.reclaimRetiredFile(secret, "", digest)).toBe(true);
    expect(await table.reclaimRetiredFile(secret, "", digest)).toBe(false);
    await db.close();
    table = (await open()).protectedTable("reports");
    const read = (await issuer(table, secret))("read", ["reader", "doctor"]);
    expect((await table.get(read, "c", true)).value).toEqual(doc);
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
    await db.close();
    rmSync(source);

    db = await open("original", Profile.Hosted);
    table = db.protectedTable("reports");
    expect(await db.pendingProtectedMigrations(secret)).toMatchObject([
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
