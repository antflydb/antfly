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

import type { AuthContext } from "@better-auth/core";
import { getCurrentDBAdapterAsyncLocalStorage } from "@better-auth/core/context";
import type { BetterAuthPlugin, DBTransactionAdapter } from "better-auth";

type Find = Parameters<DBTransactionAdapter["findMany"]>[0];
type OAuthRow = {
  id: string;
  sessionId: string;
  clientId: string;
  revoked?: Date | null;
  scopes?: string[];
};
const clientBatch = 100;
type Plan = { prepare?: () => Promise<void> };
const plans = new WeakMap<object, Plan>();

// Better Auth 1.7 plans notifications in the OAuth provider's before hook.
// Defer only that hook for our synthetic selections. Application hooks run
// against the live transaction, including reads of their own OAuth changes.
// The plugin array belongs to this auth instance. Never mutate shared plugins.
export function installProviderPlanning(ctx: AuthContext) {
  const plugins = ctx.options.plugins as BetterAuthPlugin[] | undefined;
  if (!plugins) return;
  const index = plugins.findIndex((plugin) => plugin.id === "oauth-provider");
  if (index < 0) return;
  // Better Auth has already closed over earlier plugins' hooks. Allowing
  // those to run would apply a second, stale revocation plan after commit.
  if (index < plugins.findIndex((plugin) => plugin.id === "antfly-enterprise")) {
    throw new Error("Register bridge.plugin before oauthProvider() for transactional logout");
  }
  const provider = plugins[index];
  const init = provider?.init;
  if (!provider || !init) throw new Error("Unsupported Better Auth OAuth provider");
  plugins[index] = {
    ...provider,
    async init(context) {
      const result = await init.call(provider, context);
      const hooks = result?.options?.databaseHooks?.session?.delete;
      const before = hooks?.before;
      if (!hooks || !before) throw new Error("Unsupported Better Auth OAuth logout hooks");
      hooks.before = async (session, endpoint) => {
        const plan = plans.get(session);
        if (!plan || !endpoint) return before(session, endpoint);
        plan.prepare = async () => {
          await before(session, endpoint);
        };
      };
      return result ?? {};
    },
  };
}

export function deferProviderPlanning(session: object) {
  plans.set(session, {});
}

const grantPageSize = 256;

// The adapter can sort by only one field. Walk (sessionId, id) in two
// stages. A multi-session page is ordered by session, so the last session
// may be incomplete. Read that session by ID only if it fills a page on its
// own. Never apply a global ID cursor to disjoint session index ranges.
async function* grantPages(tx: DBTransactionAdapter, model: string, ids: string[]) {
  const select = ["id", "sessionId", "clientId", "revoked"];
  if (model === "oauthRefreshToken") select.push("scopes");
  const remaining = new Set(ids);
  while (remaining.size) {
    let sessionId = remaining.values().next().value;
    if (!sessionId) throw new Error("Invalid OAuth session ID");
    if (remaining.size > 1) {
      // One page of lookahead distinguishes a dense session from a small
      // tail. Each full probe consumes at least one page or identifies a
      // whole session to stream, regardless of the grant distribution.
      const limit = 2 * grantPageSize;
      const page = await tx.findMany<OAuthRow>({
        model,
        select,
        where: [{ field: "sessionId", operator: "in", value: [...remaining] }],
        sortBy: { field: "sessionId", direction: "asc" },
        limit,
      });
      if (page.length < limit) {
        yield page;
        return;
      }
      const tail = page[page.length - 1];
      if (!tail || !remaining.has(tail.sessionId)) throw new Error("Invalid OAuth grant page");
      sessionId = tail.sessionId;
      const complete = page.filter((row) => row.sessionId !== sessionId);
      if (complete.length) {
        for (const row of complete) remaining.delete(row.sessionId);
        yield complete;
        if (complete.length > grantPageSize) continue;
      }
    }
    remaining.delete(sessionId);
    let cursor: string | undefined;
    for (;;) {
      const page: OAuthRow[] = await tx.findMany<OAuthRow>({
        model,
        select,
        where: [
          { field: "sessionId", value: sessionId },
          ...(cursor ? [{ field: "id", operator: "gt" as const, value: cursor }] : []),
        ],
        sortBy: { field: "id", direction: "asc" },
        limit: grantPageSize,
      });
      yield page;
      if (page.length < grantPageSize) break;
      cursor = page[page.length - 1]?.id;
    }
  }
}

// Revoke before the session FK can be cleared, in the transaction that
// consumes the approved rows. Match Better Auth's offline_access exemption.
// Retain just one reference per client for the provider's notification plan.
export async function revokeGrants(
  tx: DBTransactionAdapter,
  sessions: { id: string }[],
  now: Date
) {
  type Recipients = { access: Map<string, OAuthRow>; refresh: Map<string, OAuthRow> };
  const recipients = new Map<string, Recipients>();
  const clients = new Set<string>();
  const ids = sessions.map((s) => s.id);
  const notify = sessions.some((s) => plans.get(s)?.prepare);
  for (const model of ["oauthAccessToken", "oauthRefreshToken"]) {
    const refresh = model === "oauthRefreshToken";
    const revoke: string[] = [];
    async function flush() {
      await tx.updateMany({
        model,
        where: [
          { field: "id", operator: "in", value: revoke.splice(0) },
          { field: "revoked", value: null },
        ],
        update: { revoked: now },
      });
    }
    for await (const page of grantPages(tx, model, ids)) {
      for (const row of page) {
        if (!row.revoked && !(refresh && row.scopes?.includes("offline_access"))) {
          revoke.push(row.id);
          if (revoke.length === grantPageSize) await flush();
          row.revoked = now;
        }
        if (!notify) continue;
        const targets = recipients.get(row.sessionId) ?? { access: new Map(), refresh: new Map() };
        const grants = refresh ? targets.refresh : targets.access;
        grants.set(row.clientId, row);
        recipients.set(row.sessionId, targets);
        clients.add(row.clientId);
      }
    }
    if (revoke.length) await flush();
  }
  if (!clients.size) return;
  const byClient = new Map<string, { clientId: string }>();
  const keys = [...clients];
  for (let i = 0; i < keys.length; i += clientBatch) {
    const rows = await tx.findMany<{ clientId: string }>({
      model: "oauthClient",
      where: [{ field: "clientId", operator: "in", value: keys.slice(i, i + clientBatch) }],
      limit: clientBatch,
    });
    for (const row of rows) byClient.set(row.clientId, row);
  }
  const storage = await getCurrentDBAdapterAsyncLocalStorage();
  const scope = storage.getStore();
  if (!scope?.isTransactionActive) throw new Error("OAuth planning requires a transaction");
  for (const session of sessions) {
    const prepare = plans.get(session)?.prepare;
    const targets = recipients.get(session.id);
    if (!prepare || !targets) continue;
    // The provider unions clients from both models. Each representative
    // grant is already revoked or exempt, leaving just the notifications.
    const adapter: DBTransactionAdapter = {
      ...tx,
      async findMany<T>(query: Find) {
        const filter = query.where?.[0];
        if (
          query.where?.length === 1 &&
          filter?.field === "sessionId" &&
          filter.value === session.id
        ) {
          if (query.model === "oauthAccessToken") return [...targets.access.values()] as T[];
          if (query.model === "oauthRefreshToken") return [...targets.refresh.values()] as T[];
        }
        if (
          query.model === "oauthClient" &&
          filter?.field === "clientId" &&
          filter.operator === "in" &&
          Array.isArray(filter.value)
        ) {
          return filter.value.flatMap((id) => {
            const client = byClient.get(String(id));
            return client ? [client as T] : [];
          });
        }
        return tx.findMany<T>(query);
      },
    };
    await storage.run({ ...scope, adapter }, prepare);
  }
}
