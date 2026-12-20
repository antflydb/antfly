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

// Bind ANTFLY to the private Antfly ingress. The URL, headers and method
// are fixed here. No operator token or tenant selection lives in the worker.
const endpoint = "/mcp/v1/tenant";
const limit = 2 << 20;

function deny(status) {
  return new Response(null, {status, headers: {"cache-control": "no-store"}});
}

async function dispatch(binding, authorization, body, signal) {
  if (!authorization) return deny(401);
  if (!binding?.fetch) return deny(503);
  const response = await binding.fetch(new Request("https://antfly.internal" + endpoint, {
    method: "POST", body, signal, redirect: "manual",
    headers: {authorization, "content-type": "application/json",
      accept: "application/json, text/event-stream", "mcp-protocol-version": "2025-06-18"},
  }));
  if (![200, 202].includes(response.status)) {
    await response.body?.cancel();
    return deny([400,401,403,413,429,503].includes(response.status) ? response.status : 502);
  }
  return new Response(response.body, {status: response.status, headers: {
    "content-type": "application/json", "cache-control": "no-store",
  }});
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname !== endpoint || url.search) return deny(404);
    if (request.method !== "POST") return deny(405);
    const headers = request.headers;
    if (headers.has("origin") || headers.has("mcp-session-id") || headers.has("idempotency-key") ||
        (headers.has("mcp-protocol-version") && headers.get("mcp-protocol-version") !== "2025-06-18")) return deny(400);
    if (!headers.has("authorization")) return deny(401);
    if (!request.body) return deny(400);
    const reader = request.body.getReader();
    const chunks = [];
    let size = 0;
    for (;;) {
      const {value, done} = await reader.read();
      if (done) break;
      size += value.byteLength;
      if (size > limit) {
        await reader.cancel();
        return deny(413);
      }
      chunks.push(value);
    }
    return dispatch(env.ANTFLY, headers.get("authorization"), new Blob(chunks), request.signal);
  },
};

// Construct once per application request. Only expose the returned functions
// to the agent. The application fixes the table and opts into writes.
export function tenantAgentTools(request, env, table, {allowWrites = false} = {}) {
  const auth = request.headers.get("authorization");
  if (!auth || typeof table !== "string" || !/^[a-z_][a-z_0-9]{0,62}$/.test(table)) throw new Error("Tenant tools unavailable");
  const binding = env.ANTFLY;
  const signal = request.signal;
  let next = 0;
  async function call(name, fields) {
    const id = ++next;
    const body = JSON.stringify({jsonrpc: "2.0", id, method: "tools/call",
      params: {name, arguments: {table, ...fields}}});
    if (new TextEncoder().encode(body).length > limit) throw new Error("Tenant request too large");
    const response = await dispatch(binding, auth, body, signal);
    if (response.status !== 200) throw new Error("Tenant tools unavailable");
    const reply = await response.json();
    if (reply.jsonrpc !== "2.0" || reply.id !== id || reply.error || reply.result?.isError !== false ||
        reply.result.content?.[0]?.type !== "text") throw new Error("Tenant operation unavailable");
    return JSON.parse(reply.result.content[0].text);
  }
  const tools = {
    lookup: key => call("tenant_lookup", {key}),
    query: data => call("tenant_query", {data}),
  };
  if (allowWrites) tools.batch = data => call("tenant_batch", {data});
  return Object.freeze(tools);
}
