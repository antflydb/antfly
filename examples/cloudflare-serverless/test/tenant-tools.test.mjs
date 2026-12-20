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

import test from "node:test";
import assert from "node:assert/strict";
import worker, {tenantAgentTools} from "../tenant-tools.mjs";

function request(authorization, extra = {}, path = "/mcp/v1/tenant", body = "{}") {
  return new Request("https://example.org" + path, {
    method: "POST", body, headers: {authorization, ...extra},
  });
}

test("tenant worker forwards only caller authorization to a fixed binding", async () => {
  let calls = 0;
  const env = {API_TOKEN: "operator", ANTFLY: {async fetch(req) {
    calls++;
    assert.equal(req.url, "https://antfly.internal/mcp/v1/tenant");
    assert.equal(req.redirect, "manual");
    assert.equal(req.headers.get("authorization"), "caller");
    assert.equal(req.headers.get("x-antfly-trusted-principal"), null);
    assert.equal(req.headers.get("cookie"), null);
    assert.equal(await req.text(), "{}");
    return new Response(null, {status: 307, headers: {location: "https://example.net"}});
  }}};
  const response = await worker.fetch(request("caller", {"x-antfly-trusted-principal": "ignored", cookie:"other"}), env);
  assert.equal(response.status, 502);
  assert.equal(response.headers.get("location"), null);
  assert.equal(response.headers.get("cache-control"), "no-store");
  assert.equal((await worker.fetch(request("caller", {}, "/mcp/v1"), env)).status, 404);
  assert.equal((await worker.fetch(request("caller", {origin: "https://other"}), env)).status, 400);
  assert.equal((await worker.fetch(request("caller", {}, undefined, "x".repeat((2<<20)+1)), env)).status, 413);
  assert.equal(calls, 1);
});

test("each agent call carries its own principal and table and honors revocation", async () => {
  let revoked = false;
  const env = {ANTFLY: {async fetch(req) {
    if (revoked) return new Response(null, {status:403});
    const {id, params} = await req.json();
    const text = JSON.stringify([params.name, params.arguments.table, req.headers.get("authorization")]);
    return Response.json({jsonrpc: "2.0", id, result: {isError:false, content:[{type:"text", text}]}});
  }}};
  const a = tenantAgentTools(request("one"), env, "docs");
  const b = tenantAgentTools(request("two"), env, "sales", {allowWrites:true});
  assert.equal(a.batch, undefined);
  assert.deepEqual(await Promise.all([a.query({}), b.batch({})]),
    [["tenant_query", "docs", "one"], ["tenant_batch", "sales", "two"]]);
  revoked = true;
  await assert.rejects(a.lookup("id"));
});
