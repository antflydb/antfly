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

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import {
  closeSync,
  copyFileSync,
  createReadStream,
  fstatSync,
  mkdtempSync,
  openSync,
  readdirSync,
  readFileSync,
  readSync,
  realpathSync,
  rmSync,
  writeFileSync,
  writeSync,
} from "node:fs";
import { createRequire } from "node:module";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

async function digest(path) {
  const hash = createHash("sha256");
  for await (const chunk of createReadStream(path)) hash.update(chunk);
  return hash.digest("hex");
}

// Keep only the overlap needed to recognize a marker split across reads.
export async function checkCiphertext(path, ...markers) {
  const needles = markers.map((value) => Buffer.from(value));
  const overlap = Math.max(...needles.map((value) => value.length)) - 1;
  assert(overlap >= 0 && needles.every((value) => value.length > 0));
  let tail = Buffer.alloc(0);
  for await (const chunk of createReadStream(path)) {
    const window = tail.length ? Buffer.concat([tail, chunk]) : chunk;
    for (const needle of needles) assert(!window.includes(needle), `plaintext marker in ${path}`);
    tail = window.subarray(Math.max(0, window.length - overlap));
  }
}

function damageTerminator(archive) {
  copyFileSync(archive, "damaged.afe");
  const fd = openSync("damaged.afe", "r+");
  try {
    const last = fstatSync(fd).size - 1;
    assert(last >= 0);
    const byte = Buffer.alloc(1);
    assert.equal(readSync(fd, byte, 0, 1, last), 1);
    byte[0] ^= 1;
    assert.equal(writeSync(fd, byte, 0, 1, last), 1);
  } finally {
    closeSync(fd);
  }
}

const platform = `embedded-${process.platform}-${process.arch}`;
const entry = fileURLToPath(import.meta.url);

async function qualify(directory, version) {
  assert.match(version, /^\d+\.\d+\.\d+(?:-[\w.-]+)?$/);
  const binding = resolve(directory, `antfly-embedded-${version}.tgz`);
  const native = resolve(directory, `antfly-${platform}-${version}.tgz`);
  const bindingDigest = await digest(binding);
  const nativeDigest = await digest(native);
  const deps = resolve(dirname(entry), "../../ts/packages/embedded/node_modules");
  const cwd = mkdtempSync(resolve(directory, "npm-test-"));
  try {
    writeFileSync(join(cwd, "package.json"), '{"private":true}');
    // Only third-party dependencies come from the frozen pnpm installation.
    // Install both candidate tarballs without fetching packages or running scripts.
    execFileSync(
      "npm",
      [
        "install",
        "--offline",
        "--ignore-scripts",
        "--no-audit",
        "--no-fund",
        "--package-lock=false",
        "--no-install-links",
        binding,
        native,
        join(deps, "koffi"),
        join(deps, "lossless-json"),
      ],
      { cwd, stdio: "inherit" },
    );
    copyFileSync(entry, join(cwd, "verify.mjs"));
    copyFileSync(resolve(deps, "../test/protected-issuer.ts"), join(cwd, "issuer.mts"));
    copyFileSync(
      resolve(dirname(entry), "../../go/pkg/embedded/testdata/field-v0.3.10.afb"),
      join(cwd, "released.afb"),
    );
    const env = { ...process.env };
    for (const name of ["ANTFLY_LIBRARY", "ANTFLY_LIB_DIR", "NODE_PATH", "NODE_OPTIONS"])
      delete env[name];
    for (const phase of ["stage", "write", "restore", "rotate", "read"]) {
      execFileSync(process.execPath, ["verify.mjs", phase, version], {
        cwd,
        env,
        stdio: "inherit",
        timeout: 120000,
      });
    }
    const libraryDigest = readFileSync(join(cwd, "library.sha256"), "utf8");
    const installed = join(cwd, "node_modules/@antfly", platform, "lib");
    const filename = process.platform === "darwin" ? "libantfly.dylib" : "libantfly.so";
    assert.equal(await digest(join(installed, filename)), libraryDigest);
    assert.equal(await digest(binding), bindingDigest);
    assert.equal(await digest(native), nativeDigest);
    console.log(
      JSON.stringify({
        version,
        platform,
        binding_sha256: bindingDigest,
        native_sha256: nativeDigest,
        library_sha256: libraryDigest,
      }),
    );
  } finally {
    rmSync(cwd, { recursive: true, force: true });
  }
}

function ring(path) {
  const id = randomBytes(12).toString("hex");
  writeFileSync(
    path,
    JSON.stringify({ active: id, keys: [{ id, key: randomBytes(32).toString("hex") }] }),
    { mode: 0o600, flag: "wx" },
  );
}

// Each phase runs in a new process. The only TypeScript fixture copied
// into the installation is the test issuer. It imports SDK types only.
async function managedRecovery(af, phase) {
  const { issuer } = await import("./issuer.mts");
  const source = resolve("released.afb");
  const pin = "1df0e4ef8af9a161d11ee757ee0cebd08b8ddf36068c1bf22fbba5384cf58954";
  const archive = "managed.afe";
  const transfer = "managed-transfer.json";
  const schema = {
    storage_mode: "protected_document",
    managed_encryption: {
      field: "notes",
      read_role: "reader",
      write_role: "writer",
      decrypt_role: "doctor",
    },
  };
  const roles = ["1", "2", "3", "4"].map((digit) => digit.repeat(32));
  const [reader, writer, notes, attachment] = roles;
  const authority = {
    database: "main",
    issuer: "hospital",
    auth_revision: 7,
    catalog_epoch: 4,
    file_keyring: resolve("managed-files.json"),
    field_keyring: resolve("managed-fields.json"),
  };
  if (phase === "stage") {
    assert.equal(await digest(source), pin);
    ring(authority.file_keyring);
    ring(authority.field_keyring);
    ring(transfer);
    writeFileSync("issuer.key", randomBytes(32), { mode: 0o600, flag: "wx" });
    writeFileSync("private.bin", Buffer.concat([Buffer.from([0, 255]), randomBytes(48)]), {
      mode: 0o600,
      flag: "wx",
    });
  }
  const secret = readFileSync("issuer.key");
  const data = readFileSync("private.bin");
  const path = phase === "stage" || phase === "write" ? "managed-writer" : "managed-reader";
  const options = { storage: af.Storage.Directory, profile: af.Profile.Hosted };
  const checkFiles = async () => {
    for (const file of readdirSync(path, { recursive: true, withFileTypes: true })) {
      if (!file.isFile()) continue;
      await checkCiphertext(join(file.parentPath, file.name), "released-test-value", data);
    }
  };
  if (phase === "read") await checkFiles();
  if (phase === "restore") {
    const invalid = await af.openWithOptions(path, options);
    try {
      const before = await invalid.listTables();
      const request = { sourceSha256: await digest(archive) };
      await assert.rejects(invalid.importEncryptedFile(archive, transfer, request));
      assert.deepEqual(await invalid.listTables(), before);
      await invalid.configureProtectedTables(authority, randomBytes(32));
      await assert.rejects(invalid.importEncryptedFile(archive, transfer, request));
      assert.deepEqual(await invalid.listTables(), before);
    } finally {
      await invalid.close();
    }
  }
  const db = await af.openWithOptions(path, {
    ...options,
    ...(phase === "read" && { mode: af.OpenMode.Readonly }),
  });
  try {
    await db.configureProtectedTables(authority, secret);
    const docs = db.protectedTable("visits");
    if (phase === "stage") {
      await docs.stagePlaintext(secret, schema, source, pin);
    } else if (phase === "write") {
      const pending = await db.pendingProtectedMigrations(secret);
      assert.equal(pending.length, 1);
      assert.equal(pending[0].state, "verified");
      assert.match(pending[0].stage_id, /^[0-9a-f]{32}$/);
      assert.equal(pending[0].source_sha256, pin);
      const receipt = await docs.migratePlaintext(secret, schema, source, pin);
      assert.equal(receipt.file_id, pending[0].file_id);
      const policy = JSON.stringify({
        fields: ["notes", "attachment"],
        read_role: reader,
        write_role: writer,
        decrypt_roles: [notes, attachment],
      });
      await db.sqlJson({
        statement: `CREATE TABLE reports(visits BIGINT NOT NULL, attachment BYTEA NOT NULL, notes BYTEA NOT NULL)
          WITH (antfly.storage_mode='protected_relational', antfly.managed_encryption='${policy}')`,
      });
      const table = db.protectedTable("reports");
      const sign = await issuer(table, secret, true);
      await table.putColumns(
        sign("write", [writer]),
        "item",
        { visits: 4 },
        {
          attachment: Buffer.alloc(0),
          notes: data,
        },
      );
      await db.backupEncryptedFile(archive, transfer);
      writeFileSync("managed.sha256", await digest(archive));
    } else if (phase === "restore") {
      await db.importEncryptedFile(archive, transfer, {
        sourceSha256: readFileSync("managed.sha256", "utf8"),
      });
    } else if (phase === "rotate") {
      const tables = [docs, db.protectedTable("reports")];
      const { bytes } = await import("./issuer.mts");
      // Rotate fields first. The predecessor retained by the file rewrap
      // then depends on the replacement field key and the old file key.
      for (const scope of ["field", "file"]) {
        const path = authority[scope + "_keyring"];
        const ring = JSON.parse(readFileSync(path, "utf8"));
        const next = { id: scope + "-next", key: randomBytes(32).toString("hex") };
        ring.keys.push(next);
        writeFileSync(path, JSON.stringify(ring));
        for (const table of tables) {
          const request = { scope, key_id: next.id };
          const key = scope + "_wrapping_key_id";
          assert.equal((await table.keyDependencies(secret))[key], ring.active);
          assert.equal(await table.rewrapKey(secret, request), true);
          assert.equal(await table.rewrapKey(secret, request), false);
          assert.equal((await table.keyDependencies(secret))[key], next.id);
          if (scope !== "file") continue;
          const retired = (await table.policy()).retired_generations.files;
          assert.equal(retired.length, 1);
          assert.equal(retired[0].keys.file_wrapping_key_id, ring.active);
          assert.equal(retired[0].keys.field_wrapping_key_id, "field-next");
          const pin = bytes(retired[0].keys.file_envelope_sha256);
          await table.verifyRetiredFile(secret, "");
          await assert.rejects(table.reclaimRetiredFile(secret, "", Buffer.alloc(32)));
          assert.equal(await table.reclaimRetiredFile(secret, "", pin), true);
          assert.equal(await table.reclaimRetiredFile(secret, "", pin), false);
          // Physical inventory requires the exclusive writer lease.
          const inventory = await table.fileInventory(secret);
          assert.deepEqual(
            inventory.file_generations.map(({ role, presence }) => [role, presence]),
            [
              ["active", "file"],
              ["retired", "missing"],
            ],
          );
        }
        writeFileSync(path, JSON.stringify({ active: next.id, keys: [next] }));
      }
    } else {
      for (const table of [docs, db.protectedTable("reports")]) {
        const deps = await table.keyDependencies(secret);
        assert.equal(deps.file_wrapping_key_id, "file-next");
        assert.equal(deps.field_wrapping_key_id, "field-next");
      }
      const sign = await issuer(docs, secret);
      const publicRead = sign("read", ["reader"]);
      const privateRead = sign("read", ["reader", "doctor"]);
      assert.deepEqual((await docs.get(publicRead, "a")).value, { count: 1 });
      await assert.rejects(docs.get(publicRead, "a", true));
      assert.deepEqual((await docs.get(privateRead, "a", true)).value, {
        count: 1,
        notes: "released-test-value",
      });
      const table = db.protectedTable("reports");
      const grant = await issuer(table, secret, true);
      const selected = grant("read", [reader, notes]);
      assert.deepEqual((await table.getColumns(selected, "item", true)).columns, { notes: data });
      const sql = "SELECT visits FROM reports WHERE octet_length(notes) = $1";
      await assert.rejects(
        table.selectDecrypted(grant("read", [reader, attachment]), sql, [data.length]),
      );
      assert.deepEqual((await table.selectDecrypted(selected, sql, [data.length])).rows, [["4"]]);
      await db.setProtectedTableRevisions(8, 4);
      await assert.rejects(docs.get(privateRead, "a", true));
      await assert.rejects(table.selectDecrypted(selected, sql, [data.length]));
      assert.deepEqual(
        (await table.getColumns(grant("read", [reader, notes], {}, 8), "item", true)).columns,
        { notes: data },
      );
    }
  } finally {
    secret.fill(0);
    await db.close();
  }
  if (phase === "stage") rmSync(source);
  if (phase === "write") {
    await checkFiles();
    await checkCiphertext(archive, "released-test-value", data);
    rmSync(path, { recursive: true });
  }
  if (phase === "restore") {
    rmSync(archive);
    rmSync(transfer);
  }
}

async function exercise(phase, version) {
  assert.equal(entry, join(process.cwd(), "verify.mjs"));
  const require = createRequire(import.meta.url);
  const af = phase === "restore" ? require("@antfly/embedded") : await import("@antfly/embedded");
  const root = join(process.cwd(), "node_modules/@antfly");
  assert.equal(realpathSync(root), root);
  const modulePath =
    phase === "restore"
      ? require.resolve("@antfly/embedded")
      : fileURLToPath(import.meta.resolve("@antfly/embedded"));
  assert.equal(
    realpathSync(modulePath),
    join(root, "embedded", "dist", phase === "restore" ? "index.cjs" : "index.js"),
  );
  for (const name of ["embedded", platform]) {
    const pkg = join(root, name);
    assert.equal(realpathSync(pkg), pkg);
    const metadata = JSON.parse(readFileSync(join(pkg, "package.json"), "utf8"));
    assert.equal(metadata.name, `@antfly/${name}`);
    assert.equal(metadata.version, version);
  }
  const library = join(root, platform, "lib", af.platformLibraryFileName(process.platform));
  assert.deepEqual(af.resolveLibrary(), { source: "embedded-package", path: library });
  assert.equal(realpathSync(library), library);
  const libraryDigest = await digest(library);
  if (phase === "stage") writeFileSync("library.sha256", libraryDigest, { flag: "wx" });
  else assert.equal(readFileSync("library.sha256", "utf8"), libraryDigest);
  af.validateAbi();
  assert(
    process.report.getReport().sharedObjects.includes(library),
    "bundled libantfly was not loaded",
  );
  await managedRecovery(af, phase);
  if (phase === "stage" || phase === "rotate") return;
  const archive = "records.afe";
  const target = "restored.aflite";
  if (phase === "write") {
    ring("writer.json");
    ring("transfer.json");
    const marker = randomBytes(32).toString("hex");
    const db = await af.createWithOptions("source.aflite", {
      fileKeyring: "writer.json",
      profile: af.Profile.Hosted,
    });
    try {
      await db.batch([{ key: "doc", value: { marker } }], 1);
      const sql = await af.Connection.open(db);
      try {
        await sql.execute("CREATE TABLE orders (note TEXT NOT NULL)");
        await sql.execute("INSERT INTO orders (_id,note) VALUES ('item', $1)", [marker]);
      } finally {
        await sql.close();
      }
      await db.runUntilIdle();
      await db.backupEncryptedFile(archive, "transfer.json");
    } finally {
      await db.close();
    }
    for (const path of [archive, "source.aflite"]) await checkCiphertext(path, marker);
    writeFileSync("expected.json", JSON.stringify({ marker, sourceSha256: await digest(archive) }));
    rmSync("source.aflite");
    rmSync("writer.json");
    return;
  }
  const { marker, sourceSha256 } = JSON.parse(readFileSync("expected.json", "utf8"));
  const directory = {
    storage: af.Storage.Directory,
    directoryKeyring: "directory.json",
    directoryOwner: "tenant/restore",
  };
  if (phase === "restore") {
    ring("recovery.json");
    ring(directory.directoryKeyring);
    damageTerminator(archive);
    for (const kind of ["lite", "directory"]) {
      const db =
        kind === "lite"
          ? await af.createWithOptions(target, { fileKeyring: "recovery.json" })
          : await af.openWithOptions("restored", directory);
      try {
        await assert.rejects(
          db.importEncryptedFile(archive, "transfer.json", { sourceSha256: "0".repeat(64) }),
        );
        await assert.rejects(db.importEncryptedFile(archive, "recovery.json", { sourceSha256 }));
        // Pin the damaged bytes themselves to exercise archive authentication.
        await assert.rejects(
          db.importEncryptedFile("damaged.afe", "transfer.json", {
            sourceSha256: await digest("damaged.afe"),
          }),
        );
        assert(!(await db.listTables()).includes("orders"));
        await assert.rejects(db.lookup("doc"), af.NotFoundError);
        await db.importEncryptedFile(archive, "transfer.json", { sourceSha256 });
      } finally {
        await db.close();
      }
    }
    rmSync("damaged.afe");
    rmSync(archive);
    rmSync("transfer.json");
    return;
  }
  assert.equal(phase, "read");
  await checkCiphertext(target, marker);
  for (const file of readdirSync("restored", { recursive: true, withFileTypes: true })) {
    if (file.isFile()) {
      const path = join(file.parentPath, file.name);
      await checkCiphertext(path, marker);
    }
  }
  await assert.rejects(af.openWithOptions(target, { mode: af.OpenMode.Readonly }));
  await assert.rejects(
    af.openWithOptions("restored", {
      ...directory,
      directoryOwner: "tenant/other",
      mode: af.OpenMode.Readonly,
    }),
  );
  for (const [path, options] of [
    [target, { fileKeyring: "recovery.json" }],
    ["restored", directory],
  ]) {
    const reader = await af.openWithOptions(path, { ...options, mode: af.OpenMode.Readonly });
    try {
      assert.deepEqual(await reader.lookup("doc"), { marker });
      if (path === target) assert.equal((await reader.check()).valid, true);
      const sql = await af.Connection.open(reader);
      try {
        const result = await sql.query("SELECT note FROM orders WHERE _id = 'item'");
        assert.equal(result.rows.length, 1);
        assert.equal(result.rows[0].note, marker);
      } finally {
        await sql.close();
      }
    } finally {
      await reader.close();
    }
  }
}

if (process.argv[2] === "--packages") {
  await qualify(process.argv[3], process.argv[4].replace(/^v/, ""));
} else if (process.argv[1] && realpathSync(process.argv[1]) === entry) {
  await exercise(process.argv[2], process.argv[3]);
}
