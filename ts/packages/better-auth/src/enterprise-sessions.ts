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
import {
  getCurrentAdapter,
  getCurrentDBAdapterAsyncLocalStorage,
  queueAfterTransactionHook,
  runWithTransaction,
} from "@better-auth/core/context";
import type { DBTransactionAdapter } from "better-auth";

type Selection = { id: string; token: string; userId: string; expiresAt: Date };
type Cache = NonNullable<AuthContext["secondaryStorage"]>;
type Reference = { token: string; expiresAt: number };
const sessionBatch = 100;
const cacheConcurrency = 64;

async function references(cache: Cache, userId: string): Promise<Reference[]> {
  const raw = await cache.get(`active-sessions-${userId}`);
  if (!raw) return [];
  const refs = typeof raw === "string" ? JSON.parse(raw) : raw;
  if (!Array.isArray(refs)) throw new Error("Invalid Better Auth session index");
  return refs;
}

// Better Auth 1.7 stores a JSON list of token references alongside the session
// keys. Read the current list *after* the deletes so newer logins are retained.
export async function clearSessionReferences(cache: Cache, userId: string, removed: Set<string>) {
  if (!removed.size) return;
  const keys = [...removed];
  const failed = new Set<string>();
  for (let i = 0; i < keys.length; i += cacheConcurrency) {
    await Promise.all(
      keys.slice(i, i + cacheConcurrency).map(async (token) => {
        try {
          await cache.delete(token);
        } catch {
          // Continue evicting independent sessions and keep the failed keys
          // discoverable for the next logout.
          failed.add(token);
        }
      })
    );
  }
  await compactReferences(cache, userId, removed, failed);
  if (failed.size) throw new Error("Failed to evict committed Better Auth sessions");
}

async function compactReferences(
  cache: Cache,
  userId: string,
  removed: Set<string>,
  failed: Set<string>
) {
  const index = `active-sessions-${userId}`;
  const refs = await references(cache, userId);
  const now = Date.now();
  let latest = 0;
  const kept = refs.filter((ref) => {
    if ((removed.has(ref.token) && !failed.has(ref.token)) || ref.expiresAt <= now) return false;
    latest = Math.max(latest, ref.expiresAt);
    return true;
  });
  if (kept.length === refs.length) return;
  if (!kept.length) await cache.delete(index);
  else await cache.set(index, JSON.stringify(kept), Math.ceil((latest - now) / 1000));
}

// Better Auth 1.7 keeps plugin and application hook chains private. Its bulk
// operation vetoes the entire selection on the first false. Give each chain
// one prefetched row in a transaction-local adapter and record its decision.
// An empty physical token list prevents pre-commit secondary storage deletes.
// Only our own selection is intercepted. Database calls from hooks use tx.
async function sessionDecision(ctx: AuthContext, row: Selection) {
  const storage = await getCurrentDBAdapterAsyncLocalStorage();
  const scope = storage.getStore();
  if (!scope?.isTransactionActive) throw new Error("Session hooks require a transaction");
  const tx = scope.adapter;
  const selection: string[] = [];
  const ours = ({
    model,
    where,
  }: Pick<Parameters<DBTransactionAdapter["findMany"]>[0], "model" | "where">) =>
    model === "session" && where?.some((f) => f.field === "token" && f.value === selection);
  let inspected = false;
  let approved = false;
  const approve = async () => {
    approved = true;
    return 1;
  };
  const hooks: DBTransactionAdapter = {
    ...tx,
    async findMany<T>(query: Parameters<DBTransactionAdapter["findMany"]>[0]) {
      if (!ours(query)) return tx.findMany<T>(query);
      inspected = true;
      return [row as T];
    },
    deleteMany: (input) => (ours(input) ? approve() : tx.deleteMany(input)),
    updateMany: (input) => (ours(input) ? approve() : tx.updateMany(input)),
  };
  await storage.run({ ...scope, adapter: hooks }, () =>
    ctx.internalAdapter.deleteSessions(selection)
  );
  if (!inspected) throw new Error("Unsupported Better Auth session hook protocol");
  return approved;
}

async function deleteSelected(ctx: AuthContext, userId: string, tokens: string[]) {
  const { adapter, secondaryStorage: cache, options } = ctx;
  const preserve = cache && options.session?.preserveSessionInDatabase;
  await runWithTransaction(adapter, async () => {
    const tx = await getCurrentAdapter(adapter);
    const now = new Date();
    const removed = new Set<string>();
    // Register eviction before the per-session after hooks. On rollback
    // Better Auth discards this attempt's list and all of its callbacks.
    if (cache)
      await queueAfterTransactionHook(() => clearSessionReferences(cache, userId, removed), {
        onError: () => ctx.logger.error("Failed to evict committed Better Auth sessions"),
      });
    const live = [
      { field: "userId", value: userId },
      { field: "expiresAt", operator: "gt" as const, value: now },
    ];
    for (let i = 0; i < tokens.length; i += sessionBatch) {
      const batch = tokens.slice(i, i + sessionBatch);
      const rows = await tx.findMany<Selection>({
        model: "session",
        where: [...live, { field: "token", operator: "in", value: batch }],
        limit: batch.length,
      });
      const selected = new Map(rows.map((row) => [row.token, row]));
      const ids: string[] = [];
      const approved: string[] = [];
      for (const token of batch) {
        const row = selected.get(token);
        if (!row) {
          // A concurrent delete or an earlier expiry may have left a cache entry.
          removed.add(token);
        } else if (await sessionDecision(ctx, row)) {
          ids.push(row.id);
          approved.push(token);
          removed.add(token);
        }
      }
      if (!ids.length) continue;
      const where = [
        ...live,
        { field: "id", operator: "in" as const, value: ids },
        { field: "token", operator: "in" as const, value: approved },
      ];
      const count = preserve
        ? await tx.updateMany({ model: "session", where, update: { expiresAt: now } })
        : await tx.deleteMany({ model: "session", where });
      if (count !== ids.length) throw new Error("Session selection changed during logout");
    }
  });
}

export function otherSessionLogout(context: AuthContext) {
  const { adapter, secondaryStorage, options } = context;
  let owner: string | undefined;
  // The database-backed listSessions can stop at the adapter's
  // first 100 rows. In preserved mode use the active index as candidates.
  // The transactional lookup checks owner and liveness in batches without
  // a serial secondary-storage round trip per token.
  async function listSessions(userId: string) {
    owner = userId;
    // Include cached orphans from an interrupted cleanup, even if the
    // database rows were physically removed. Cache misses still fall back
    // to the database unless Better Auth preserves expired rows.
    const refs = secondaryStorage ? await references(secondaryStorage, userId) : [];
    const sessions: { token: string; expiresAt: Date }[] = refs.map(({ token, expiresAt }) => ({
      token,
      expiresAt: new Date(expiresAt),
    }));
    if (secondaryStorage && options.session?.preserveSessionInDatabase) return sessions;
    const current = await getCurrentAdapter(adapter);
    const now = new Date();
    type Session = { id: string; token: string; expiresAt: Date };
    let after: string | undefined;
    for (;;) {
      const page: Session[] = await current.findMany<Session>({
        model: "session",
        where: [
          { field: "userId", value: userId },
          { field: "expiresAt", operator: "gt", value: now },
          ...(after ? [{ field: "id", operator: "gt" as const, value: after }] : []),
        ],
        select: ["id", "token", "expiresAt"],
        limit: 256,
        sortBy: { field: "id", direction: "asc" },
      });
      sessions.push(...page);
      if (page.length < 256) return sessions;
      after = page[page.length - 1]?.id;
    }
  }

  // Better Auth dispatches the selected tokens via Promise.all. Coalesce
  // only concurrent deletes from this request. Keep the endpoint's session
  // exclusion and deduplicate the database and cache candidates.
  let wave: { tokens: Set<string>; done: Promise<void> } | undefined;
  function deleteSession(token: string) {
    if (!wave) {
      const tokens = new Set<string>();
      const done = Promise.resolve().then(async () => {
        wave = undefined;
        if (!owner) throw new Error("Missing session owner");
        await deleteSelected(context, owner, [...tokens]);
      });
      wave = { tokens, done };
    }
    wave.tokens.add(token);
    return wave.done;
  }
  return { listSessions, deleteSession };
}
