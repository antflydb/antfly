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
import {
  addEviction,
  cacheConcurrency,
  finishEvictions,
  references,
  stageEvictions,
} from "./enterprise-evictions.js";
import {
  deferProviderPlanning,
  installProviderPlanning,
  revokeGrants,
} from "./enterprise-oauth.js";

type Selection = { id: string; token: string; userId: string; expiresAt: Date };
const sessionBatch = 100;

type Internal = AuthContext["internalAdapter"];

// Better Auth 1.7 keeps plugin and application hook chains private. Its bulk
// operation vetoes the entire selection on the first false. Give each chain
// one prefetched row in a transaction-local adapter and record its decision.
// An empty physical token list prevents pre-commit secondary storage deletes.
// All hook queries outside the selection use tx.
async function sessionDecision(
  original: Internal,
  row: Selection,
  pendingHooks: Array<() => Promise<void>>
) {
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
  await storage.run({ ...scope, adapter: hooks, pendingHooks }, () =>
    original.deleteSessions(selection)
  );
  if (!inspected) throw new Error("Unsupported Better Auth session hook protocol");
  return approved;
}

type Logout =
  | { userId: string; tokens?: undefined; deletingUser?: boolean }
  | { userId?: string; tokens: string[]; deletingUser?: false };

async function logoutEvictions(ctx: AuthContext, target: Logout) {
  const cache = ctx.secondaryStorage;
  if (!cache) return;
  const { userId, tokens } = target;
  const removed = new Map<string, Set<string>>();
  const missing = userId === undefined ? new Set(tokens) : undefined;
  let accountIndex: string[] | undefined;
  if (userId !== undefined) {
    // Snapshot before selecting live rows. An earlier failed eviction can
    // leave an index entry after its row has already been removed.
    const candidates = tokens ?? (await references(cache, userId)).map((ref) => ref.token);
    if (target.deletingUser) accountIndex = candidates;
    removed.set(userId, new Set(candidates));
  }
  const failed = () => ctx.logger.error("Failed to evict committed Better Auth sessions");
  const stage = async (tx: DBTransactionAdapter, directory: string) => {
    const jobs = await stageEvictions(ctx, tx, directory, removed);
    await queueAfterTransactionHook(
      async () => {
        // Better Auth deletes the account's indexed keys before compacting
        // the index. Only repeat work for keys it missed or failed to clear.
        if (accountIndex && userId !== undefined) {
          const remaining = new Set((await references(cache, userId)).map((ref) => ref.token));
          const keys = removed.get(userId);
          for (const token of accountIndex) if (!remaining.has(token)) keys?.delete(token);
        }
        // A token-only retry has no owner in the database. Read just the
        // missing keys after commit to recover their active-session indexes.
        const orphaned = missing ? [...missing] : [];
        for (let i = 0; i < orphaned.length; i += cacheConcurrency) {
          await Promise.all(
            orphaned.slice(i, i + cacheConcurrency).map(async (token) => {
              try {
                const value = await cache.get(token);
                const entry = typeof value === "string" ? JSON.parse(value) : value;
                if (entry?.session?.token === token && typeof entry.session.userId === "string")
                  addEviction(removed, entry.session.userId, token);
              } catch {
                failed();
              }
            })
          );
        }
        await finishEvictions(ctx, removed, jobs);
      },
      { onError: failed }
    );
  };
  function record(row: Selection, approved: boolean) {
    missing?.delete(row.token);
    if (approved) addEviction(removed, row.userId, row.token);
    else removed.get(row.userId)?.delete(row.token);
  }
  return { record, stage };
}

async function logout(ctx: AuthContext, original: Internal, directory: string, target: Logout) {
  const { adapter, secondaryStorage: cache, options } = ctx;
  const { userId, tokens, deletingUser } = target;
  if (!tokens && !userId) throw new Error("Missing session owner");
  const preserve = !deletingUser && cache && options.session?.preserveSessionInDatabase;
  const oauth = ctx.hasPlugin("oauth-provider");
  await runWithTransaction(adapter, async () => {
    const tx = await getCurrentAdapter(adapter);
    const now = new Date();
    const evictions = await logoutEvictions(ctx, target);
    const pendingHooks: Array<() => Promise<void>> = [];
    const live = { field: "expiresAt", operator: "gt" as const, value: now };
    let cursor: string | undefined;
    for (let offset = 0; !tokens || offset < tokens.length; offset += sessionBatch) {
      const batch = tokens?.slice(offset, offset + sessionBatch);
      const rows: Selection[] = await tx.findMany<Selection>({
        model: "session",
        where: [
          ...(preserve || deletingUser ? [live] : []),
          ...(userId !== undefined ? [{ field: "userId", value: userId }] : []),
          ...(batch ? [{ field: "token", operator: "in" as const, value: batch }] : []),
          ...(cursor ? [{ field: "id", operator: "gt" as const, value: cursor }] : []),
        ],
        ...(!batch ? { sortBy: { field: "id", direction: "asc" as const } } : {}),
        limit: sessionBatch,
      });
      const expired: string[] = [];
      const approved = new Map<string, Selection[]>();
      for (const row of rows) {
        if (row.expiresAt <= now) {
          expired.push(row.id);
          evictions?.record(row, true);
          continue;
        }
        if (oauth) deferProviderPlanning(row);
        const allowed = await sessionDecision(original, row, pendingHooks);
        evictions?.record(row, allowed);
        if (!allowed) {
          if (deletingUser) throw new Error("Account deletion blocked by session policy");
          continue;
        }
        const selected = approved.get(row.userId) ?? [];
        selected.push(row);
        approved.set(row.userId, selected);
      }
      if (expired.length) {
        await tx.deleteMany({
          model: "session",
          where: [
            { field: "id", operator: "in", value: expired },
            { field: "expiresAt", operator: "lte", value: now },
          ],
        });
      }
      if (oauth && approved.size) await revokeGrants(tx, [...approved.values()].flat(), now);
      for (const [owner, selected] of approved) {
        const where = [
          live,
          { field: "userId", value: owner },
          { field: "id", operator: "in" as const, value: selected.map((s) => s.id) },
          { field: "token", operator: "in" as const, value: selected.map((s) => s.token) },
        ];
        const count = preserve
          ? await tx.updateMany({ model: "session", where, update: { expiresAt: now } })
          : await tx.deleteMany({ model: "session", where });
        if (count !== selected.length) throw new Error("Session selection changed during logout");
      }
      if (!batch) {
        if (rows.length < sessionBatch) break;
        cursor = rows[rows.length - 1]?.id;
      }
    }
    if (deletingUser) {
      // Preserved audit rows already ran their logout hooks. Remove them
      // before Better Auth performs its account and user hook chains.
      await tx.deleteMany({
        model: "session",
        where: [
          { field: "userId", value: userId },
          { field: "expiresAt", operator: "lte", value: now },
        ],
      });
      const storage = await getCurrentDBAdapterAsyncLocalStorage();
      const scope = storage.getStore();
      if (!scope?.isTransactionActive) throw new Error("User deletion requires a transaction");
      await storage.run({ ...scope, pendingHooks }, () => original.deleteUser(userId));
    }
    // Isolate each callback even when logout joins an ambient transaction.
    // A failing application callback must not skip another session's hooks,
    // Better Auth's account cleanup, or committed native delivery.
    const drain = async () => {
      for (const callback of pendingHooks) {
        try {
          await callback();
        } catch {
          ctx.logger.error("Better Auth logout after-commit hook failed");
        }
      }
    };
    if (deletingUser) await queueAfterTransactionHook(drain);
    await evictions?.stage(tx, directory);
    if (!deletingUser) await queueAfterTransactionHook(drain);
  });
}

// Better Auth 1.7 replaces the provisional internal adapter after all plugin
// initializers have supplied their hooks. Decorate that final instance once,
// including direct admin calls that never run endpoint middleware.
export function installSessionLogout(ctx: AuthContext, directory: string) {
  installProviderPlanning(ctx);
  const initial = ctx.internalAdapter;
  Object.defineProperty(ctx, "internalAdapter", {
    configurable: true,
    enumerable: true,
    get: () => initial,
    set(original: Internal) {
      const internal: Internal = {
        ...original,
        deleteUser: (userId) => logout(ctx, original, directory, { userId, deletingUser: true }),
        deleteUserSessions: (userId) => logout(ctx, original, directory, { userId }),
        deleteSessions: (tokens, userId?: string) =>
          logout(ctx, original, directory, { userId, tokens: [...new Set(tokens)] }),
        deleteSession: (token) => logout(ctx, original, directory, { tokens: [token] }),
      };
      Object.defineProperty(ctx, "internalAdapter", {
        configurable: true,
        enumerable: true,
        writable: true,
        value: internal,
      });
    },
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
        const remove: (tokens: string[], userId: string) => Promise<void> =
          context.internalAdapter.deleteSessions;
        await remove([...tokens], owner);
      });
      wave = { tokens, done };
    }
    wave.tokens.add(token);
    return wave.done;
  }
  return { listSessions, deleteSession };
}
