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

import { AsyncLocalStorage } from "node:async_hooks";
import type { AuthContext } from "@better-auth/core";
import {
  getCurrentAdapter,
  getCurrentDBAdapterAsyncLocalStorage,
  queueAfterTransactionHook,
  runWithTransaction,
} from "@better-auth/core/context";
import type { DBTransactionAdapter } from "better-auth";
import { addEviction, references } from "./enterprise-evictions.js";
import {
  deferProviderPlanning,
  installProviderPlanning,
  revokeGrants,
} from "./enterprise-oauth.js";

type Selection = { id: string; token: string; userId: string; expiresAt: Date };
const sessionBatch = 100;

type Internal = AuthContext["internalAdapter"];

// Better Auth 1.7 snapshots the active index before any account hooks, then
// schedules one serial cache delete per entry. We have already enumerated
// the keys and stage them in the same transaction. Suppress just that first
// read, leaving application hooks and concurrent requests on the real cache.
type Cache = NonNullable<AuthContext["secondaryStorage"]>;
const accountRead = new AsyncLocalStorage<{ cache?: Cache; index: string }>();
// After our eviction, Better Auth re-reads the index and unconditionally
// deletes it on a miss. Avoid a duplicate delete (and losing a new login
// between the miss and the delete) only within that account's callbacks.
const accountCleanup = new AsyncLocalStorage<{ cache: Cache; index: string; absent: boolean }>();
const installed = new WeakSet<Cache>();

function installAccountCleanup(ctx: AuthContext) {
  const cache = ctx.secondaryStorage;
  if (!cache || installed.has(cache)) return;
  const get = cache.get.bind(cache);
  const remove = cache.delete.bind(cache);
  const scopedGet: Cache["get"] = (key) => {
    if (!key.startsWith("active-sessions-")) return get(key);
    const current = accountRead.getStore();
    if (current?.cache === cache && current.index === key) {
      current.cache = undefined;
      return null;
    }
    const cleanup = accountCleanup.getStore();
    if (cleanup?.cache === cache && cleanup.index === key) {
      cleanup.absent = false;
      return Promise.resolve(get(key)).then((value) => {
        cleanup.absent = value == null;
        return value;
      });
    }
    return get(key);
  };
  const scopedDelete: Cache["delete"] = (key) => {
    const cleanup = accountCleanup.getStore();
    if (cleanup?.cache === cache && cleanup.index === key && cleanup.absent) {
      cleanup.absent = false;
      return;
    }
    return remove(key);
  };
  const plugins = ctx.options.plugins ?? [];
  const index = plugins.findIndex((p) => p.id === "antfly-enterprise");
  if (!plugins.slice(0, index).some((p) => p.init)) {
    // Better Auth creates instance-local options before initializing plugins.
    // Keep the supplied storage (including frozen class instances) untouched.
    ctx.options.secondaryStorage = {
      get: scopedGet,
      set: (...args) => cache.set(...args),
      delete: scopedDelete,
      increment: (key, ttl) => cache.increment(key, ttl),
      getAndDelete: (key) => cache.getAndDelete(key),
    };
    return;
  }
  // Earlier initializers may have copied the options with the original
  // storage reference already captured. Decorate it once across instances.
  if (!Reflect.set(cache, "get", scopedGet)) {
    throw new Error("Register bridge.plugin first when using read-only secondary storage");
  }
  // A read-only delete method still works, but may repeat an index delete.
  Reflect.set(cache, "delete", scopedDelete);
  installed.add(cache);
}

// Only the exact predicate constructed for an already enumerated logout
// owns its eviction. Sharing a transaction or endpoint does not transfer it.
type Predicate = Parameters<DBTransactionAdapter["deleteMany"]>[0]["where"];
const selections = new WeakMap<Predicate, { liveOwners?: readonly string[] }>();
export function selectedLogout(where: Predicate) {
  return selections.get(where);
}
function selectedWhere(where: Predicate, liveOwners?: readonly string[]) {
  selections.set(where, { liveOwners });
  return where;
}

// The adapter belongs to a single transaction attempt. Copies made for
// plugin hooks inherit this symbol without sharing state across retries.
export const collectLogout = Symbol("antfly.collectLogout");
export const sessionRemoved = Symbol("antfly.sessionRemoved");
export type CollectLogout = (removed: Map<string, Set<string>>, missing?: Set<string>) => void;

export async function cacheCandidates(ctx: AuthContext, userId: string) {
  if (!ctx.secondaryStorage) return [];
  // The account logout already took its own snapshot before running user hooks.
  if (accountRead.getStore()?.index === `active-sessions-${userId}`) return [];
  try {
    return await references(ctx.secondaryStorage, userId);
  } catch {
    // The index only supplements the authoritative live database rows.
    ctx.logger.warn("Better Auth session index unavailable, using database sessions");
    return [];
  }
}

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
  if (userId !== undefined) {
    // Snapshot before selecting live rows. An earlier failed eviction can
    // leave an index entry after its row has already been removed.
    const candidates = tokens ?? (await cacheCandidates(ctx, userId)).map((ref) => ref.token);
    removed.set(userId, new Set(candidates));
  }
  function collect(tx: DBTransactionAdapter & { [collectLogout]?: CollectLogout }) {
    const merge = tx[collectLogout];
    if (!merge)
      throw new Error("Antfly session cleanup requires the enterprise transaction adapter");
    merge(removed, missing);
  }
  function record(row: Selection, approved: boolean) {
    missing?.delete(row.token);
    if (approved) addEviction(removed, row.userId, row.token);
    else removed.get(row.userId)?.delete(row.token);
  }
  return { record, collect };
}

async function logout(ctx: AuthContext, original: Internal, target: Logout) {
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
      const expired: Selection[] = [];
      const approved: Selection[] = [];
      for (const row of rows) {
        if (row.expiresAt <= now) {
          expired.push(row);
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
        approved.push(row);
      }
      // One guarded mutation per lifetime class, even when every token
      // belongs to a different owner. Check the result for expired rows
      // too: renewal during a hook must roll back the entire selection.
      async function end(selected: Selection[], active: boolean) {
        if (!selected.length) return;
        const owners = [...new Set(selected.map((s) => s.userId))];
        const where = selectedWhere(
          [
            active ? live : { field: "expiresAt", operator: "lte", value: now },
            { field: "userId", operator: "in", value: owners },
            { field: "id", operator: "in", value: selected.map((s) => s.id) },
            { field: "token", operator: "in", value: selected.map((s) => s.token) },
          ],
          active ? owners : undefined
        );
        const count =
          active && preserve
            ? await tx.updateMany({ model: "session", where, update: { expiresAt: now } })
            : await tx.deleteMany({ model: "session", where });
        if (count !== selected.length) throw new Error("Session selection changed during logout");
      }
      await end(expired, false);
      if (oauth && approved.length) await revokeGrants(tx, approved, now);
      await end(approved, true);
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
        where: selectedWhere([
          { field: "userId", value: userId },
          { field: "expiresAt", operator: "lte", value: now },
        ]),
      });
      const storage = await getCurrentDBAdapterAsyncLocalStorage();
      const scope = storage.getStore();
      if (!scope?.isTransactionActive) throw new Error("User deletion requires a transaction");
      const accountHooks: Array<() => Promise<void>> = [];
      const index = `active-sessions-${userId}`;
      await storage.run({ ...scope, pendingHooks: accountHooks }, () =>
        accountRead.run({ cache, index }, () => original.deleteUser(userId))
      );
      // Never carry a cache miss across callbacks or into a session hook.
      for (const hook of accountHooks) {
        pendingHooks.push(
          cache ? () => accountCleanup.run({ cache, index, absent: false }, hook) : hook
        );
      }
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
    evictions?.collect(tx);
    await queueAfterTransactionHook(drain);
  });
}

// Better Auth 1.7 queues its deferred mirror immediately after inserting
// the session and before create.after. Capture that boundary per invocation
// so a before hook can queue work (including another creation) independently.
// Keep the mirror in its original slot, but never publish an ended session
// after the same transaction has committed and drained its eviction job.
function guardedCreate(ctx: AuthContext, original: Internal): Internal["createSession"] {
  if (!ctx.secondaryStorage || ctx.options.session?.preserveSessionInDatabase)
    return original.createSession;
  return async (...args) => {
    if (!args[4]?.deferSecondaryStorageWrites) return original.createSession(...args);
    const storage = await getCurrentDBAdapterAsyncLocalStorage();
    const scope = storage.getStore();
    if (!scope?.isTransactionActive) return original.createSession(...args);
    const tx: DBTransactionAdapter & {
      [sessionRemoved]?: (owner: string, token: string) => boolean;
    } = scope.adapter;
    const removed = tx[sessionRemoved];
    if (!removed) return original.createSession(...args);
    const pendingHooks: typeof scope.pendingHooks = [];
    let position = -1;
    const adapter: DBTransactionAdapter = {
      ...tx,
      async create<T extends Record<string, unknown>, R = T>(
        input: Parameters<typeof tx.create<T, R>>[0]
      ) {
        const result = await tx.create<T, R>(input);
        if (input.model === "session") position = pendingHooks.length;
        return result;
      },
    };
    const session = await storage.run({ ...scope, adapter, pendingHooks }, () =>
      original.createSession(...args)
    );
    if (session) {
      const mirror = pendingHooks[position];
      if (!mirror) throw new Error("Unsupported Better Auth deferred session protocol");
      const { userId, token } = session;
      pendingHooks[position] = async () => {
        if (!removed(userId, token)) await mirror();
      };
    }
    for (const hook of pendingHooks) scope.pendingHooks.push(hook);
    return session;
  };
}

// Better Auth 1.7 replaces the provisional internal adapter after all plugin
// initializers have supplied their hooks. Decorate that final instance once,
// including direct admin calls that never run endpoint middleware.
export function installSessionLogout(ctx: AuthContext) {
  installProviderPlanning(ctx);
  installAccountCleanup(ctx);
  const initial = ctx.internalAdapter;
  Object.defineProperty(ctx, "internalAdapter", {
    configurable: true,
    enumerable: true,
    get: () => initial,
    set(original: Internal) {
      const internal: Internal = {
        ...original,
        createSession: guardedCreate(ctx, original),
        deleteUser: (userId) => logout(ctx, original, { userId, deletingUser: true }),
        deleteUserSessions: (userId) => logout(ctx, original, { userId }),
        deleteSessions: (tokens, userId?: string) =>
          logout(ctx, original, { userId, tokens: [...new Set(tokens)] }),
        deleteSession: (token) => logout(ctx, original, { tokens: [token] }),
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
  const { adapter } = context;
  let owner: string | undefined;
  // The database-backed listSessions can stop at the adapter's
  // first 100 rows. Page live rows even when audit history is preserved.
  // The transactional lookup checks owner and liveness in batches without
  // a serial secondary-storage round trip per token.
  async function listSessions(userId: string) {
    owner = userId;
    // Include cached orphans from an interrupted cleanup, even if the
    // database rows were physically removed.
    const refs = await cacheCandidates(context, userId);
    const sessions = new Map<string, { token: string; expiresAt: Date }>();
    for (const { token, expiresAt } of refs)
      sessions.set(token, { token, expiresAt: new Date(expiresAt) });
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
      // Let live database records override stale cached expiry values.
      for (const row of page) sessions.set(row.token, row);
      if (page.length < 256) return [...sessions.values()];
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
