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

import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { AntflyClient } from "@antfly/sdk";
import { normalTestSuite, testAdapter } from "@better-auth/test-utils/adapter";
import { getSchema } from "better-auth/db";
import { organization } from "better-auth/plugins";
import { afterAll, beforeAll, beforeEach } from "vitest";
import { antflyAdapter } from "../src/adapter.js";
import { getDatabase } from "../src/embedded.js";
import { remoteDatabase } from "../src/remote.js";
import { prepareAuthSchema } from "../src/schema.js";
import type { AuthDatabase } from "../src/transport.js";
import { createRemoteServer } from "./remote-server.js";

const directory = await mkdtemp(join(tmpdir(), "antfly-upstream-"));
const binary = process.env.ANTFLY_AUTH_TEST_BINARY;
let native = binary ? undefined : await getDatabase(join(directory, "initial.aflite"));
let db: AuthDatabase;
if (native) db = native;
let generation = 0;
let activeServer: Awaited<ReturnType<typeof createRemoteServer>> | undefined;
let activeBaseline: string | undefined;
const baselines = new Map<string, string>();

async function schemaBaseline(binary: string, options: Parameters<typeof prepareAuthSchema>[1]) {
  const signature = JSON.stringify(getSchema(options));
  const existing = baselines.get(signature);
  if (existing) return existing;
  const baseline = join(directory, `schema-${baselines.size}`);
  const builder = await createRemoteServer(binary);
  try {
    await prepareAuthSchema(remoteDatabase(new AntflyClient({ baseUrl: builder.url })), options);
    await builder.saveBaseline(baseline);
  } finally {
    await builder.close();
  }
  baselines.set(signature, baseline);
  return baseline;
}

async function restoreSchema(binary: string, baseline: string) {
  await activeServer?.close();
  activeServer = await createRemoteServer(binary, baseline);
  db = remoteDatabase(new AntflyClient({ baseUrl: activeServer.url }));
  activeBaseline = baseline;
}

beforeAll(async () => {
  if (binary)
    await schemaBaseline(binary, { plugins: [organization({ teams: { enabled: true } })] });
}, 60000);
beforeEach(async () => {
  // Upstream groups many cases under one migration. Give each case its own
  // writable copy so its timing and cleanup are independent of earlier writes.
  if (binary && activeBaseline) await restoreSchema(binary, activeBaseline);
}, 60000);
afterAll(async () => {
  await activeServer?.close();
  await native?.close();
  await rm(directory, { recursive: true, force: true });
}, 60000);
(
  await testAdapter({
    adapter: () =>
      antflyAdapter(
        new Proxy({} as typeof db, {
          get: (_target, key) => {
            const value = db[key as keyof typeof db];
            return typeof value === "function" ? value.bind(db) : value;
          },
        })
      ),
    runMigrations: async (options) => {
      if (binary) {
        await restoreSchema(binary, await schemaBaseline(binary, options));
        return;
      } else {
        await native?.close();
        native = await getDatabase(join(directory, `${++generation}.aflite`));
        db = native;
      }
      await prepareAuthSchema(db, options);
    },
    tests: [normalTestSuite()],
  })
).execute();
