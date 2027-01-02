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
 * Coverage beyond the shared conformance cases for the storage_kind /
 * cross-storage-restore surface added in the capi/naming-cleanup ABI
 * cleanup: restoring a .aflite backup into directory storage, and reopening
 * that directory afterwards (see zig/pkg/antfly-embedded/capi-conformance/cases/
 * directory_storage.json and backup_across_storage.json for the shared
 * cases this complements).
 */
import { createHash, randomBytes } from "node:crypto";
import { mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import koffi from "koffi";
import { expect, it, vi } from "vitest";
import { createWithOptions, Database, openWithOptions } from "../src/database.js";
import {
  ErrorCode,
  InvalidArgumentError,
  NotFoundError,
  OutcomeUnknownError,
  StalledError,
  UnsupportedError,
} from "../src/errors.js";
import { restore, restoreFile } from "../src/files.js";
import { withArchive } from "../src/marshal.js";
import { loadNative, type NativeLibrary } from "../src/native.js";
import { OpenMode, Storage } from "../src/types.js";
import { describeWithLibrary } from "./helpers.js";

it("releases failed maintenance diagnostics once and preserves the native error", async () => {
  const bufferFree = vi.fn();
  const diagnostic = { index_name: "notes", indexed: 1, expected: 2 };
  let bytes = Buffer.from(JSON.stringify(diagnostic));
  const drain = (_handle: unknown, out: object, done: (error: null, code: number) => void) => {
    Object.assign(out, { ptr: koffi.address(bytes), len: bytes.length });
    done(null, ErrorCode.Stalled);
  };
  const db = new Database(
    { dbRunUntilIdleJson: { async: drain }, bufferFree } as unknown as NativeLibrary,
    null
  );
  try {
    await expect(db.runUntilIdleStatus()).rejects.toMatchObject({
      code: ErrorCode.Stalled,
      body: diagnostic,
    });
    expect(bufferFree).toHaveBeenCalledWith({ ptr: koffi.address(bytes), len: bytes.length });
    bytes = Buffer.from("{");
    await expect(db.runUntilIdleStatusRaw()).rejects.toThrow(StalledError);
    expect(bufferFree).toHaveBeenCalledTimes(2);
  } finally {
    await db.close();
  }
});

it("publishes legacy buffered backups only to new paths and wipes failed writes", async () => {
  const dir = mkdtempSync(join(tmpdir(), "antfly-legacy-afb-"));
  const file = join(dir, "new.afb");
  const keys = join(dir, "keys.afb");
  const buffers: Buffer[] = [];
  const backup = (...args: unknown[]) => {
    const bytes = Buffer.from("archive");
    buffers.push(bytes);
    Object.assign(args[1] as object, { ptr: koffi.address(bytes), len: bytes.length });
    const done = args.at(-1) as (error: null, result: number) => void;
    done(null, ErrorCode.OK);
  };
  const bufferFree = vi.fn();
  const db = new Database(
    { dbBackup: { async: backup }, bufferFree } as unknown as NativeLibrary,
    null
  );
  try {
    writeFileSync(keys, "mounted keys");
    await db.backupToFile(file);
    expect(readFileSync(file, "utf8")).toBe("archive");
    writeFileSync(file, "earlier backup");
    for (const target of [file, keys]) {
      await expect(db.backupToFile(target)).rejects.toThrow(UnsupportedError);
    }
    expect(readFileSync(file, "utf8")).toBe("earlier backup");
    expect(readFileSync(keys, "utf8")).toBe("mounted keys");
    expect(readdirSync(dir).sort()).toEqual(["keys.afb", "new.afb"]);
    expect(bufferFree).toHaveBeenCalledTimes(3);
    for (const bytes of buffers) expect(bytes).toEqual(Buffer.alloc(bytes.length));
  } finally {
    await db.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

it("rejects invalid encrypted paths and malformed backup scopes before dispatch", async () => {
  const call = vi.fn();
  const db = new Database(
    {
      dbBackupEncryptedFile: { async: call },
      dbImportEncryptedFile: { async: call },
      dbBackupFile: { async: call },
    } as unknown as NativeLibrary,
    null
  );
  try {
    for (const [path, keys] of [
      ["plain.afb", "ring"],
      ["bad\0.afe", "ring"],
      ["copy.afe", ""],
      ["copy.afe", "bad\0ring"],
    ] as const) {
      await expect(db.backupEncryptedFile(path, keys)).rejects.toThrow(InvalidArgumentError);
      await expect(db.importEncryptedFile(path, keys)).rejects.toThrow(InvalidArgumentError);
    }
    for (const options of [{ tables: null }, { tables: [null] }, { table: ["orders"] }]) {
      const scope = options as unknown as { tables: string[] };
      await expect(db.backupToFile("copy.afb", scope)).rejects.toThrow(InvalidArgumentError);
      await expect(db.backupEncryptedFile("copy.afe", "ring", scope)).rejects.toThrow(
        InvalidArgumentError
      );
    }
    expect(call).not.toHaveBeenCalled();
  } finally {
    await db.close();
  }
});

it("requires native streaming support for plaintext file imports", async () => {
  const fallback = vi.fn();
  const db = new Database(
    {
      dbImportBackup: { async: fallback },
      dbImportEncryptedFile: { async: fallback },
    } as unknown as NativeLibrary,
    null
  );
  try {
    for (const path of ["input.afe", "input.afb\0suffix.afb"]) {
      await expect(db.importBackupFile(path)).rejects.toThrow(InvalidArgumentError);
    }
    for (const sourceSha256 of ["", "a".repeat(63), "a".repeat(65), "g".repeat(64)]) {
      await expect(db.importBackupFile("input.afb", { sourceSha256 })).rejects.toThrow(
        InvalidArgumentError
      );
    }
    await expect(db.importBackupFile("input.afb")).rejects.toThrow(UnsupportedError);
    await expect(
      db.importBackupFile("input.afb", { sourceSha256: "a".repeat(64) })
    ).rejects.toThrow(UnsupportedError);
    expect(fallback).not.toHaveBeenCalled();
  } finally {
    await db.close();
  }
});

it("passes the optional AFB file pin and never retries an uncertain publication", async () => {
  let status = ErrorCode.OK;
  const stream = vi.fn((...args: unknown[]) => {
    const done = args.at(-1) as (error: null, result: number) => void;
    done(null, status);
  });
  const db = new Database(
    { dbImportBackupFile: { async: stream } } as unknown as NativeLibrary,
    null
  );
  try {
    await db.importBackupFile("input.afb");
    const sourceSha256 = "AB12".repeat(16);
    status = ErrorCode.OutcomeUnknown;
    await expect(db.importBackupFile("input.afb", { sourceSha256 })).rejects.toThrow(
      OutcomeUnknownError
    );
    expect(stream.mock.calls).toEqual([
      [null, "input.afb", { ptr: null, len: 0 }, expect.any(Function)],
      [null, "input.afb", { ptr: Buffer.from(sourceSha256), len: 64 }, expect.any(Function)],
    ]);
  } finally {
    await db.close();
  }
});

it("never falls back to unpinned import for an invalid or unsupported digest", async () => {
  const fallback = vi.fn();
  const db = new Database(
    { dbImportEncryptedFile: { async: fallback } } as unknown as NativeLibrary,
    null
  );
  try {
    for (const sourceSha256 of ["", "a".repeat(63), "a".repeat(65), "g".repeat(64)]) {
      await expect(db.importEncryptedFile("a.afe", "ring", { sourceSha256 })).rejects.toThrow(
        InvalidArgumentError
      );
    }
    await expect(
      db.importEncryptedFile("a.afe", "ring", { sourceSha256: "a".repeat(64) })
    ).rejects.toThrow(UnsupportedError);
    expect(fallback).not.toHaveBeenCalled();
  } finally {
    await db.close();
  }
});

it("passes the ciphertext digest as a hexadecimal slice to pinned import", async () => {
  const pinned = vi.fn((...args: unknown[]) => {
    const done = args.at(-1) as (error: null, result: number) => void;
    done(null, 0);
  });
  const db = new Database(
    { dbImportEncryptedFilePinned: { async: pinned } } as unknown as NativeLibrary,
    null
  );
  try {
    const sourceSha256 = "AB12".repeat(16);
    await db.importEncryptedFile("a.afe", "ring", { sourceSha256, stagingDir: "scratch" });
    expect(pinned).toHaveBeenCalledWith(
      null,
      "a.afe",
      "ring",
      "scratch",
      { ptr: Buffer.from(sourceSha256), len: 64 },
      expect.any(Function)
    );
  } finally {
    await db.close();
  }
});

describeWithLibrary("restore into directory storage", () => {
  it("restores a .aflite backup into a directory and reopens it", async () => {
    const dir = mkdtempSync(join(tmpdir(), "antfly-lite-storage-"));
    const liteDb = await createWithOptions(join(dir, "source.aflite"), { noSync: true });
    try {
      await liteDb.batch(
        [
          { key: "doc:a", value: { title: "restored into a directory" } },
          { key: "doc:b", value: { title: "second document" } },
        ],
        1
      );
      await liteDb.runUntilIdle();
      const first = await liteDb.artifactOriginCounts("", 1);
      expect(first.documents).toBe(1);
      expect(first.next).toBe("doc:b");
      expect(await liteDb.artifactOriginCounts("doc:b", 1)).toEqual({
        documents: 1,
        next: null,
        enrichments: [],
      });
      const backup = await liteDb.backup();

      const dirPath = join(dir, "restored-dir");
      await restore(dirPath, backup, { storage: Storage.Directory });

      // Reopen the restored directory as a fresh handle and confirm the data
      // round-tripped and status reports the directory storage format.
      const dirDb = await openWithOptions(dirPath, { storage: Storage.Directory, noSync: true });
      try {
        const status = await dirDb.status();
        expect(status.storage.format).toBe("directory");

        const a = (await dirDb.lookup("doc:a")) as { title: string };
        expect(a.title).toBe("restored into a directory");
        const b = (await dirDb.lookup("doc:b")) as { title: string };
        expect(b.title).toBe("second document");
      } finally {
        await dirDb.close();
      }
    } finally {
      await liteDb.close();
    }
  });
});

describeWithLibrary("encrypted directory storage", () => {
  it("recovers a named table with the directory owner and keyring", async () => {
    const directory = mkdtempSync(join(tmpdir(), "antfly-managed-directory-"));
    try {
      const path = join(directory, "db");
      const directoryKeyring = join(directory, "ring.json");
      writeFileSync(
        directoryKeyring,
        JSON.stringify({ active: "k", keys: [{ id: "k", key: randomBytes(32).toString("hex") }] }),
        { mode: 0o600 }
      );
      const options = {
        storage: Storage.Directory,
        directoryKeyring,
        directoryOwner: "tenant/123",
      };
      // JavaScript callers can pass open options to a path-only restore. Refuse
      // that request before a plaintext destination can be published.
      // @ts-expect-error RestoreOptions also rejects these credentials statically.
      await expect(restore(path, Uint8Array.of(1), options)).rejects.toThrow(
        "empty encrypted database"
      );
      const writer = await openWithOptions(path, options);
      try {
        await writer.createTable("orders", {});
        const table = await writer.openTable("orders");
        try {
          await table.batch([{ key: "invoice", value: { total: 1729 } }], 1);
        } finally {
          await table.close();
        }
      } finally {
        await writer.close();
      }
      const readonly = { ...options, mode: OpenMode.Readonly };
      await expect(
        openWithOptions(path, { storage: Storage.Directory, mode: OpenMode.Readonly })
      ).rejects.toThrow();
      await expect(
        openWithOptions(path, { ...readonly, directoryOwner: "tenant/456" })
      ).rejects.toThrow();
      await expect(
        openWithOptions(path, { ...readonly, directoryOwner: undefined })
      ).rejects.toThrow();
      const reader = await openWithOptions(path, readonly);
      try {
        const table = await reader.openTable("orders");
        try {
          expect(await table.lookup("invoice")).toMatchObject({ total: 1729 });
        } finally {
          await table.close();
        }
      } finally {
        await reader.close();
      }
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });
});

describeWithLibrary("encrypted Lite storage", () => {
  it("wipes a legacy archive after an asynchronous write fails", async () => {
    const bytes = Buffer.from("private\0data");
    const native = { ...loadNative(), bufferFreeZero: undefined };
    const free = vi.spyOn(native, "bufferFree").mockImplementation(() => {
      expect(bytes).toEqual(Buffer.alloc(bytes.length));
    });
    const out = { ptr: koffi.address(bytes), len: bytes.length };
    await expect(
      withArchive(native, out, async (data) => {
        await Promise.resolve();
        expect(Buffer.from(data).toString()).toEqual("private\0data");
        throw new Error("failed write");
      })
    ).rejects.toThrow("failed write");
    expect(free).toHaveBeenCalledOnce();
  });

  it("limits both in-memory and file exports to selected tables on an encrypted source", async () => {
    const dir = mkdtempSync(join(tmpdir(), "antfly-archive-scope-"));
    try {
      const fileKeyring = join(dir, "ring.json");
      writeFileSync(
        fileKeyring,
        JSON.stringify({ active: "k", keys: [{ id: "k", key: randomBytes(32).toString("hex") }] }),
        { mode: 0o600 }
      );
      const source = await createWithOptions(join(dir, "db.aflite"), { fileKeyring });
      const selected = { tables: ["orders"] };
      try {
        await source.createTable("orders", {});
        await source.createTable("private", {});
        await source.batch([{ key: "default-key", value: { n: 1 } }], 1);
        const file = join(dir, "selected.afb");
        await source.backupToFile(file);
        await source.backupToFile(file, selected);
        await expect(source.backupToFile(file, { tables: ["missing"] })).rejects.toThrow();
        await expect(source.backupToFile(`${file}\0suffix.afb`)).rejects.toThrow();
        const restored = join(dir, "recovered.aflite");
        await expect(restoreFile(restored, `${file}\0suffix.afb`)).rejects.toThrow();
        await expect(restoreFile(`${restored}\0suffix.aflite`, file)).rejects.toThrow();
        await expect(restore(`${restored}\0suffix.aflite`, readFileSync(file))).rejects.toThrow();
        await restoreFile(restored, file);
        const reader = await openWithOptions(restored, { mode: OpenMode.Readonly });
        try {
          expect(await reader.lookup("default-key")).toEqual({ n: 1 });
          expect(await reader.listTables()).not.toContain("private");
        } finally {
          await reader.close();
        }
        const blocked = join(dir, "blocked.afb");
        mkdirSync(blocked);
        await expect(source.backupToFile(blocked, selected)).rejects.toThrow();
        expect(readdirSync(dir).filter((name) => name.startsWith(".blocked.afb."))).toEqual([]);
        for (const [i, bytes] of [await source.backup(selected), readFileSync(file)].entries()) {
          const dest = await createWithOptions(join(dir, `copy-${i}.aflite`), { fileKeyring });
          try {
            await dest.importBackup(bytes);
            expect(await dest.lookup("default-key")).toEqual({ n: 1 });
            const tables = await dest.listTables();
            expect(tables).toContain("orders");
            expect(tables).not.toContain("private");
          } finally {
            await dest.close();
          }
        }
        await expect(source.backup({ tables: ["missing"] })).rejects.toThrow();
      } finally {
        await source.close();
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("streams an AFB file into encrypted Lite and checks the pin before publication", async () => {
    const dir = mkdtempSync(join(tmpdir(), "antfly-import-afb-"));
    const file = join(dir, "portable.afb");
    const path = join(dir, "mounted.aflite");
    const fileKeyring = join(dir, "destination-keys.afb");
    try {
      writeFileSync(
        fileKeyring,
        JSON.stringify({ active: "k", keys: [{ id: "k", key: randomBytes(32).toString("hex") }] }),
        { mode: 0o600 }
      );
      const source = await createWithOptions(join(dir, "source.aflite"), {});
      try {
        await source.batch([{ key: "row", value: { n: 1 } }], 1);
        await source.backupToFile(file);
      } finally {
        await source.close();
      }
      const target = await createWithOptions(path, { fileKeyring });
      try {
        const keys = readFileSync(fileKeyring);
        await expect(target.backupToFile(fileKeyring)).rejects.toThrow(InvalidArgumentError);
        expect(readFileSync(fileKeyring)).toEqual(keys);
        await expect(
          target.importBackupFile(file, { sourceSha256: "0".repeat(64) })
        ).rejects.toThrow(InvalidArgumentError);
        await expect(target.lookup("row")).rejects.toThrow(NotFoundError);
        const sourceSha256 = createHash("sha256").update(readFileSync(file)).digest("hex");
        await target.importBackupFile(file, { sourceSha256 });
      } finally {
        await target.close();
      }
      await expect(openWithOptions(path, {})).rejects.toThrow();
      const reopened = await openWithOptions(path, { fileKeyring });
      try {
        expect(await reopened.lookup("row")).toEqual({ n: 1 });
      } finally {
        await reopened.close();
      }
      const unpinned = await createWithOptions(join(dir, "unpinned.aflite"), { fileKeyring });
      try {
        await unpinned.importBackupFile(file);
        expect(await unpinned.lookup("row")).toEqual({ n: 1 });
      } finally {
        await unpinned.close();
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("requires a keyring for every connection to a mounted file", async () => {
    const dir = mkdtempSync(join(tmpdir(), "antfly-encrypted-"));
    const path = join(dir, "db.aflite");
    const fileKeyring = join(dir, "ring.json");
    try {
      writeFileSync(
        fileKeyring,
        JSON.stringify({ active: "k", keys: [{ id: "k", key: randomBytes(32).toString("hex") }] }),
        { mode: 0o600 }
      );
      const db = await createWithOptions(path, { fileKeyring });
      try {
        await expect(openWithOptions(path, {})).rejects.toThrow();
        const reader = await openWithOptions(path, { fileKeyring });
        try {
          await db.batch([{ key: "doc", value: { title: "encrypted" } }], 1);
          expect(await reader.lookup("doc")).toEqual({ title: "encrypted" });
        } finally {
          await reader.close();
        }
        const archive = join(dir, "logical.afe");
        await db.backupEncryptedFile(archive, fileKeyring);
        const pinned = await createWithOptions(join(dir, "pinned.aflite"), { fileKeyring });
        try {
          const sourceSha256 = createHash("sha256").update(readFileSync(archive)).digest("hex");
          await expect(
            pinned.importEncryptedFile(archive, fileKeyring, { sourceSha256: "0".repeat(64) })
          ).rejects.toThrow();
          await pinned.importEncryptedFile(archive, fileKeyring, { sourceSha256 });
          expect(await pinned.lookup("doc")).toEqual({ title: "encrypted" });
        } finally {
          await pinned.close();
        }
        const recovered = await createWithOptions(join(dir, "restored.aflite"), { fileKeyring });
        try {
          await recovered.importEncryptedFile(archive, fileKeyring);
          expect(await recovered.lookup("doc")).toEqual({ title: "encrypted" });
        } finally {
          await recovered.close();
        }
      } finally {
        await db.close();
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
