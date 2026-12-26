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
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { checkCiphertext } from "./check_embedded_npm.mjs";

test("npm recovery catches split binary and text markers", async (t) => {
  const dir = mkdtempSync(join(tmpdir(), "embedded-marker-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const path = join(dir, "payload");
  const markers = ["released-test-value", Buffer.from([0, 255, 0, 255])];
  for (const marker of markers) {
    const bytes = Buffer.alloc(128 * 1024, 42);
    writeFileSync(path, bytes);
    await checkCiphertext(path, ...markers);
    Buffer.from(marker).copy(bytes, 64 * 1024 - 2);
    writeFileSync(path, bytes);
    await assert.rejects(checkCiphertext(path, ...markers), /plaintext marker/);
  }
});
