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
  copyFileSync,
  createReadStream,
  mkdtempSync,
  readdirSync,
  readFileSync,
  realpathSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { createRequire } from "node:module";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

async function digest(path) {
  const hash = createHash("sha256");
  for await (const chunk of createReadStream(path)) hash.update(chunk);
  return hash.digest("hex");
}

const platform = `embedded-${process.platform}-${process.arch}`;
const entry = fileURLToPath(import.meta.url);

async function qualify(directory, version) {
  assert.match(version, /^\d+\.\d+\.\d+(?:-[\w.-]+)?$/);
  const binding = resolve(directory, `antfly-embedded-${version}.tgz`);
  const native = resolve(directory, `antfly-${platform}-${version}.tgz`);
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
    const env = { ...process.env };
    for (const name of ["ANTFLY_LIBRARY", "ANTFLY_LIB_DIR", "NODE_PATH", "NODE_OPTIONS"])
      delete env[name];
    for (const phase of ["write", "restore", "read"]) {
      execFileSync(process.execPath, ["verify.mjs", phase, version], {
        cwd,
        env,
        stdio: "inherit",
        timeout: 120000,
      });
    }
    console.log(
      JSON.stringify({
        version,
        platform,
        binding_sha256: await digest(binding),
        native_sha256: await digest(native),
        library_sha256: readFileSync(join(cwd, "library.sha256"), "utf8"),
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
  af.validateAbi();
  assert(
    process.report.getReport().sharedObjects.includes(library),
    "bundled libantfly was not loaded",
  );
  const archive = "records.afe";
  const target = "restored.aflite";
  if (phase === "write") {
    writeFileSync("library.sha256", await digest(library));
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
    for (const path of [archive, "source.aflite"]) assert(!readFileSync(path).includes(marker));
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
    const damaged = readFileSync(archive);
    damaged[damaged.length - 1] ^= 1;
    writeFileSync("damaged.afe", damaged);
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
  assert(!readFileSync(target).includes(marker));
  for (const file of readdirSync("restored", { recursive: true, withFileTypes: true })) {
    if (file.isFile()) {
      const path = join(file.parentPath, file.name);
      assert(!readFileSync(path).includes(marker), `plaintext marker in ${path}`);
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
} else {
  await exercise(process.argv[2], process.argv[3]);
}
