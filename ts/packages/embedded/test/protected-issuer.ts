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
import { createHmac } from "node:crypto";
import { stringify } from "lossless-json";
import type { Database } from "../src/database.js";

type Table = ReturnType<Database["protectedTable"]>;
export function bytes(data: string | number[]) {
  return typeof data === "string" ? Buffer.from(data, "utf8") : Buffer.from(data);
}

// Model an external issuer. Preserve the full uint64 table ID and bind
// every grant to the physical enrollment returned by the native library.
export async function issuer(table: Table, secret: Buffer, sql = false) {
  const { policy: p } = await table.policy();
  const derived = createHmac("sha256", secret)
    .update("antfly/row-policy-principal/key/v1")
    .digest();
  assert.equal(bytes(p.id).length, 16);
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
