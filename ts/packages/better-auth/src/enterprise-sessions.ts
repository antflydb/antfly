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
import { addEviction, pooled, references } from "./enterprise-evictions.js";
import {
  deferProviderPlanning,
  installProviderPlanning,
  revokeGrants,
} from "./enterprise-oauth.js";

type Selection = {
  antflySessionVersion?: string | null;
  id: string;
  token: string;
  userId: string;
  expiresAt: Date;
};
const sessionBatch = 100;

type Internal = AuthContext["internalAdapter"];

// Better Auth 1.7 snapshots the active index before any account hooks, then
// schedules one serial cache delete per entry. We have already enumerated
// the keys and stage them in the same transaction. Suppress just that first
// read, leaving application hooks and concurrent requests on the real cache.
type Cache = NonNullable<AuthContext["secondaryStorage"]>;
const sessionWrite = new AsyncLocalStorage<{ cache: Cache; index?: string; token?: string }>();
const accountRead = new AsyncLocalStorage<{ cache?: Cache; index: string }>();
// After our eviction, Better Auth re-reads the index and unconditionally
// deletes it on a miss. Avoid a duplicate delete (and losing a new login
// between the miss and the delete) only within that account's callbacks.
const accountCleanup = new AsyncLocalStorage<{ cache: Cache; index: string; absent: boolean }>();
const installed = new WeakSet<Cache>();

function installSessionStorage(ctx: AuthContext) {
  const cache = ctx.secondaryStorage;
  if (!cache || installed.has(cache)) return;
  const get = cache.get.bind(cache);
  const set = cache.set.bind(cache);
  const scopedSet: Cache["set"] = (key, value, ttl) => {
    const pending = sessionWrite.getStore();
    if (pending?.cache === cache) {
      if (key === pending.index) {
        // The scoped read below supplied an empty list. The upstream
        // index therefore contains exactly the newly generated key.
        const refs = JSON.parse(value);
        if (refs.length !== 1 || typeof refs[0]?.token !== "string")
          throw new Error("Unsupported Better Auth session index");
        pending.token = refs[0].token;
        return;
      }
      if (key === pending.token) return;
    }
    return set(key, value, ttl);
  };
  const remove = cache.delete.bind(cache);
  const scopedGet: Cache["get"] = (key) => {
    const pending = sessionWrite.getStore();
    if (pending?.cache === cache && (key === pending.index || key === pending.token)) return null;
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
      set: scopedSet,
      delete: scopedDelete,
      increment: (key, ttl) => cache.increment(key, ttl),
      getAndDelete: (key) => cache.getAndDelete(key),
    };
    return;
  }
  // Earlier initializers may have copied the options with the original
  // storage reference already captured. Decorate it once across instances.
  if (!Reflect.set(cache, "set", scopedSet) || !Reflect.set(cache, "get", scopedGet)) {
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
export const stageMirror = Symbol("antfly.stageMirror");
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

// The adapter has no compound cursor. Seek by expiration for the common
// case, and use an ID cursor only within a timestamp that straddles a
// boundary. This avoids walking preserved history or skipping tied rows.
async function* livePages<T extends { id: string; expiresAt: Date }>(
  tx: DBTransactionAdapter,
  userId: string,
  now: Date,
  size: number,
  select?: string[]
): AsyncGenerator<T[]> {
  const owner = { field: "userId", value: userId };
  let after = now;
  for (;;) {
    const rows = await tx.findMany<T>({
      model: "session",
      where: [owner, { field: "expiresAt", operator: "gt", value: after }],
      sortBy: { field: "expiresAt", direction: "asc" },
      limit: size + 1,
      select,
    });
    rows.sort(
      (a, b) =>
        a.expiresAt.getTime() - b.expiresAt.getTime() || (a.id < b.id ? -1 : a.id > b.id ? 1 : 0)
    );
    if (rows.length <= size) {
      if (rows.length) yield rows;
      return;
    }
    const last = rows[size - 1];
    const extra = rows[size];
    if (!last || !extra) throw new Error("Invalid session page");
    after = last.expiresAt;
    if (extra.expiresAt.getTime() !== after.getTime()) {
      yield rows.slice(0, size);
      continue;
    }
    const before = rows.filter((r) => r.expiresAt < after);
    if (before.length) yield before;
    let cursor: string | undefined;
    for (;;) {
      const tied: T[] = await tx.findMany<T>({
        model: "session",
        where: [
          owner,
          { field: "expiresAt", value: after },
          ...(cursor ? [{ field: "id", operator: "gt" as const, value: cursor }] : []),
        ],
        sortBy: { field: "id", direction: "asc" },
        limit: size,
        select,
      });
      if (tied.length) yield tied;
      if (tied.length < size) break;
      cursor = tied[tied.length - 1]?.id;
    }
  }
}

async function* sessionPages(
  tx: DBTransactionAdapter,
  target: Logout,
  now: Date,
  activeOnly: boolean
): AsyncGenerator<Selection[]> {
  const { userId, tokens } = target;
  if (activeOnly && !tokens && userId) {
    yield* livePages<Selection>(tx, userId, now, sessionBatch);
    return;
  }
  let cursor: string | undefined;
  for (let offset = 0; !tokens || offset < tokens.length; offset += sessionBatch) {
    const batch = tokens?.slice(offset, offset + sessionBatch);
    const rows: Selection[] = await tx.findMany<Selection>({
      model: "session",
      where: [
        ...(activeOnly ? [{ field: "expiresAt", operator: "gt" as const, value: now }] : []),
        ...(userId !== undefined ? [{ field: "userId", value: userId }] : []),
        ...(batch ? [{ field: "token", operator: "in" as const, value: batch }] : []),
        ...(cursor ? [{ field: "id", operator: "gt" as const, value: cursor }] : []),
      ],
      ...(!batch ? { sortBy: { field: "id", direction: "asc" as const } } : {}),
      limit: sessionBatch,
    });
    if (rows.length) yield rows;
    if (!batch) {
      if (rows.length < sessionBatch) return;
      cursor = rows[rows.length - 1]?.id;
    }
  }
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
    for await (const rows of sessionPages(tx, target, now, !!(preserve || deletingUser))) {
      const expired: Selection[] = [];
      const approved: Selection[] = [];
      for (const row of rows) {
        if (row.expiresAt <= now) {
          expired.push(row);
          evictions?.record(row, true);
          continue;
        }
        // Hooks may keep references across decisions. Keep the selected
        // association and page cursor independent from the hook object.
        const inspected = { ...row, expiresAt: new Date(row.expiresAt) };
        if (oauth) deferProviderPlanning(row, inspected);
        const allowed = await sessionDecision(original, inspected, pendingHooks);
        if (
          inspected.id !== row.id ||
          inspected.token !== row.token ||
          inspected.userId !== row.userId ||
          inspected.antflySessionVersion !== row.antflySessionVersion
        )
          throw new Error("Session selection changed during logout");
        evictions?.record(row, allowed);
        if (!allowed) {
          if (deletingUser) throw new Error("Account deletion blocked by session policy");
          continue;
        }
        approved.push(row);
      }
      // Check the exact association after hooks, even when a hook used
      // the underlying database directly. Independent IN predicates alone
      // would allow a row to move between two selected owners.
      const decided = [...approved, ...expired];
      if (decided.length > 1) {
        const expected = new Map(decided.map((row) => [row.id, row]));
        const current = await tx.findMany<Selection>({
          model: "session",
          where: [{ field: "id", operator: "in", value: [...expected.keys()] }],
          select: ["id", "token", "userId"],
          limit: decided.length,
        });
        if (
          current.length !== decided.length ||
          current.some((row) => {
            const before = expected.get(row.id);
            return before?.token !== row.token || before.userId !== row.userId;
          })
        )
          throw new Error("Session selection changed during logout");
      }
      // A concurrent reassignment through the adapter rotates the version
      // between the comparison and the guarded write. Legacy rows share an
      // IS NULL guard until their first reassignment.
      async function end(selected: Selection[], active: boolean) {
        if (!selected.length) return;
        const versions = selected.flatMap((row) =>
          row.antflySessionVersion ? [row.antflySessionVersion] : []
        );
        if (versions.length && versions.length !== selected.length) {
          await end(
            selected.filter((row) => !!row.antflySessionVersion),
            active
          );
          await end(
            selected.filter((row) => !row.antflySessionVersion),
            active
          );
          return;
        }
        const owners = [...new Set(selected.map((s) => s.userId))];
        const where = selectedWhere(
          [
            active ? live : { field: "expiresAt", operator: "lte", value: now },
            versions.length
              ? { field: "antflySessionVersion", operator: "in", value: versions }
              : { field: "antflySessionVersion", value: null },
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

// Better Auth 1.7 can publish on insert, defer just the insert, or update
// the cache before the database. Stage the token in the current attempt
// instead. No assumptions about the position or number of application hooks.
function guardedWrites(
  ctx: AuthContext,
  original: Internal
): Pick<Internal, "createSession" | "updateSession"> {
  const cache = ctx.secondaryStorage;
  if (!cache)
    return { createSession: original.createSession, updateSession: original.updateSession };
  const write = async <T extends { token: string } | null>(
    target: { index?: string; token?: string },
    work: () => Promise<T>
  ) => {
    const storage = await getCurrentDBAdapterAsyncLocalStorage();
    const scope = storage.getStore();
    if (!scope?.isTransactionActive) return work();
    const tx: DBTransactionAdapter & { [stageMirror]?: (token: string) => void } = scope.adapter;
    const stage = tx[stageMirror];
    if (!stage) throw new Error("Session writes require the enterprise transaction adapter");
    const session = await sessionWrite.run({ cache, ...target }, work);
    if (session) stage(session.token);
    return session;
  };
  return {
    createSession: (...args) =>
      write({ index: `active-sessions-${args[0]}` }, () => {
        if (!sessionWrite.getStore()) return original.createSession(...args);
        // Run the upstream mirror in our isolated scope, including when
        // preserveSessionInDatabase disables Better Auth's own deferral.
        return original.createSession(args[0], args[1], args[2], args[3], {
          ...args[4],
          deferSecondaryStorageWrites: false,
        });
      }),
    // Upstream updates the cache before the SQL write even without an
    // ambient transaction. A failed standalone UPDATE must leave it intact.
    updateSession: async (token, data) =>
      runWithTransaction(ctx.adapter, () =>
        write({ token }, () => original.updateSession(token, data))
      ),
  };
}

// The final row is authoritative for both creates and updates. Read each
// token once, including after raw adapter mutations or database cascades.
// Missing/expired sessions never enter the cache. All writes for an owner
// in a batch share one index read and one index update.
export async function publishSessions(ctx: AuthContext, tokens: Set<string>) {
  const cache = ctx.secondaryStorage;
  if (!cache) return;
  const keys = [...tokens];
  for (let i = 0; i < keys.length; i += sessionBatch) {
    const batch = keys.slice(i, i + sessionBatch);
    try {
      const rows = await ctx.adapter.findMany<Selection>({
        model: "session",
        where: [
          { field: "token", operator: "in", value: batch },
          { field: "expiresAt", operator: "gt", value: new Date() },
        ],
        limit: batch.length,
      });
      if (!rows.length) continue;
      const grouped = new Map<string, Selection[]>();
      for (const row of rows) {
        const group = grouped.get(row.userId) ?? [];
        group.push(row);
        grouped.set(row.userId, group);
      }
      const users = await ctx.adapter.findMany<{ id: string }>({
        model: "user",
        where: [{ field: "id", operator: "in", value: [...grouped.keys()] }],
        limit: grouped.size,
      });
      const owners = new Map<string, { id: string }>();
      await pooled(users, users.length, async (user) => {
        try {
          const group = grouped.get(user.id);
          if (!group) return;
          const refs = await references(cache, user.id);
          const now = Date.now();
          const updated = new Map(refs.filter((r) => r.expiresAt > now).map((r) => [r.token, r]));
          for (const { token, expiresAt } of group)
            if (expiresAt.getTime() > now)
              updated.set(token, { token, expiresAt: expiresAt.getTime() });
          const sorted = [...updated.values()].sort((a, b) => a.expiresAt - b.expiresAt);
          const ttl = Math.floor(((sorted.at(-1)?.expiresAt ?? now) - now) / 1000);
          if (ttl > 0) await cache.set(`active-sessions-${user.id}`, JSON.stringify(sorted), ttl);
          owners.set(user.id, user);
        } catch {
          ctx.logger.error("Failed to publish committed session index");
        }
      });
      await pooled(rows, rows.length, async ({ antflySessionVersion: _, ...session }) => {
        const user = owners.get(session.userId);
        const ttl = Math.floor((session.expiresAt.getTime() - Date.now()) / 1000);
        if (user && ttl > 0) {
          try {
            await cache.set(session.token, JSON.stringify({ session, user }), ttl);
          } catch {
            ctx.logger.error("Failed to publish committed session");
          }
        }
      });
    } catch {
      ctx.logger.error("Failed to read committed sessions for secondary storage");
    }
  }
}

// Better Auth 1.7 replaces the provisional internal adapter after all plugin
// initializers have supplied their hooks. Decorate that final instance once,
// including direct admin calls that never run endpoint middleware.
export function installSessionLogout(ctx: AuthContext) {
  installProviderPlanning(ctx);
  installSessionStorage(ctx);
  const initial = ctx.internalAdapter;
  Object.defineProperty(ctx, "internalAdapter", {
    configurable: true,
    enumerable: true,
    get: () => initial,
    set(original: Internal) {
      const internal: Internal = {
        ...original,
        ...guardedWrites(ctx, original),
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
    for await (const page of livePages<Session>(current, userId, now, 256, [
      "id",
      "token",
      "expiresAt",
    ])) {
      // Prefer the actual expiration over stale cached timestamps.
      for (const row of page) sessions.set(row.token, row);
    }
    return [...sessions.values()];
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
