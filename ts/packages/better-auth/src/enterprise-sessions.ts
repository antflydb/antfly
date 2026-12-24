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
  tryGetCurrentAuthEndpointContext,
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

type Internal = AuthContext["internalAdapter"];
type Find = Parameters<DBTransactionAdapter["findMany"]>[0];
type OAuthRow = { id: string; sessionId: string; clientId: string };

// The OAuth provider prepares one back-channel logout plan per session. Feed
// its exact unprojected lookups from this page's snapshot. Keep the provider
// responsible for eligibility, offline grants and post-commit notifications.
async function logoutLookups(tx: DBTransactionAdapter, sessions: Selection[]) {
  const clients = new Set<string>();
  async function index(model: string, field: "sessionId" | "clientId", keys: string[]) {
    const result = new Map<string, OAuthRow[]>();
    for (let i = 0; i < keys.length; i += sessionBatch) {
      const batch = keys.slice(i, i + sessionBatch);
      let cursor: string | undefined;
      for (;;) {
        const page: OAuthRow[] = await tx.findMany<OAuthRow>({
          model,
          where: [
            { field, operator: "in", value: batch },
            ...(cursor ? [{ field: "id", operator: "gt" as const, value: cursor }] : []),
          ],
          sortBy: { field: "id", direction: "asc" },
          limit: 256,
        });
        for (const row of page) {
          const entries = result.get(row[field]) ?? [];
          entries.push(row);
          result.set(row[field], entries);
          if (field === "sessionId") clients.add(row.clientId);
        }
        if (page.length < 256) break;
        cursor = page[page.length - 1]?.id;
      }
    }
    return result;
  }
  const ids = sessions.map((row) => row.id);
  const access = await index("oauthAccessToken", "sessionId", ids);
  const refresh = await index("oauthRefreshToken", "sessionId", ids);
  const client = await index("oauthClient", "clientId", [...clients]);

  return (query: Find, sessionId: string) => {
    const filter = query.where?.[0];
    if (
      !filter ||
      query.where?.length !== 1 ||
      Object.keys(query).some((k) => k !== "model" && k !== "where") ||
      filter.mode ||
      filter.connector
    )
      return;
    if (filter.field === "sessionId" && !filter.operator && filter.value === sessionId) {
      if (query.model === "oauthAccessToken") return access.get(sessionId) ?? [];
      if (query.model === "oauthRefreshToken") return refresh.get(sessionId) ?? [];
    }
    const values = filter.value;
    if (
      query.model === "oauthClient" &&
      filter.field === "clientId" &&
      filter.operator === "in" &&
      Array.isArray(values) &&
      values.every((id) => typeof id === "string" && clients.has(id))
    ) {
      return (values as string[]).flatMap((id) => client.get(id) ?? []);
    }
  };
}

// Better Auth 1.7 keeps plugin and application hook chains private. Its bulk
// operation vetoes the entire selection on the first false. Give each chain
// one prefetched row in a transaction-local adapter and record its decision.
// An empty physical token list prevents pre-commit secondary storage deletes.
// All hook queries outside the selection and provider lookups use tx.
async function sessionDecision(
  original: Internal,
  row: Selection,
  lookups?: Awaited<ReturnType<typeof logoutLookups>>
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
      if (!ours(query))
        return (lookups?.(query, row.id) as T[] | undefined) ?? tx.findMany<T>(query);
      inspected = true;
      return [row as T];
    },
    deleteMany: (input) => (ours(input) ? approve() : tx.deleteMany(input)),
    updateMany: (input) => (ours(input) ? approve() : tx.updateMany(input)),
  };
  await storage.run({ ...scope, adapter: hooks }, () => original.deleteSessions(selection));
  if (!inspected) throw new Error("Unsupported Better Auth session hook protocol");
  return approved;
}

type Logout =
  | { userId: string; tokens?: undefined; deletingUser?: boolean }
  | { userId?: string; tokens: string[]; deletingUser?: false };

// Register eviction before the per-session after hooks. Each retry of the
// enclosing transaction gets its own selection and after-commit callback.
async function logoutEvictions(ctx: AuthContext, target: Logout) {
  const cache = ctx.secondaryStorage;
  // Better Auth's deleteUser already queues its own account cleanup.
  if (!cache || target.deletingUser) return;
  const { userId, tokens } = target;
  const removed = new Map<string, Set<string>>();
  const missing = userId === undefined ? new Set(tokens) : undefined;
  if (userId !== undefined) {
    // Snapshot before selecting live rows. An earlier failed eviction can
    // leave an index entry after its row has already been removed.
    const candidates = tokens ?? (await references(cache, userId)).map((ref) => ref.token);
    removed.set(userId, new Set(candidates));
  }
  function add(owner: string, token: string) {
    const keys = removed.get(owner) ?? new Set<string>();
    keys.add(token);
    removed.set(owner, keys);
  }
  const failed = () => ctx.logger.error("Failed to evict committed Better Auth sessions");
  await queueAfterTransactionHook(async () => {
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
              add(entry.session.userId, token);
          } catch {
            failed();
          }
        })
      );
    }
    for (const [owner, keys] of removed) {
      try {
        await clearSessionReferences(cache, owner, keys);
      } catch {
        failed();
      }
    }
  });
  return (row: Selection, approved: boolean) => {
    missing?.delete(row.token);
    if (approved) add(row.userId, row.token);
    else removed.get(row.userId)?.delete(row.token);
  };
}

async function logout(ctx: AuthContext, original: Internal, target: Logout) {
  const { adapter, secondaryStorage: cache, options } = ctx;
  const { userId, tokens, deletingUser } = target;
  if (!tokens && !userId) throw new Error("Missing session owner");
  const preserve = !deletingUser && cache && options.session?.preserveSessionInDatabase;
  const oauth = ctx.hasPlugin("oauth-provider") && tryGetCurrentAuthEndpointContext();
  await runWithTransaction(adapter, async () => {
    const tx = await getCurrentAdapter(adapter);
    const now = new Date();
    const record = await logoutEvictions(ctx, target);
    const live = { field: "expiresAt", operator: "gt" as const, value: now };
    let cursor: string | undefined;
    for (let offset = 0; !tokens || offset < tokens.length; offset += sessionBatch) {
      const batch = tokens?.slice(offset, offset + sessionBatch);
      const rows: Selection[] = await tx.findMany<Selection>({
        model: "session",
        where: [
          live,
          ...(userId !== undefined ? [{ field: "userId", value: userId }] : []),
          ...(batch ? [{ field: "token", operator: "in" as const, value: batch }] : []),
          ...(cursor ? [{ field: "id", operator: "gt" as const, value: cursor }] : []),
        ],
        ...(!batch ? { sortBy: { field: "id", direction: "asc" as const } } : {}),
        limit: sessionBatch,
      });
      const lookups = oauth && rows.length ? await logoutLookups(tx, rows) : undefined;
      const approved = new Map<string, Selection[]>();
      for (const row of rows) {
        const allowed = await sessionDecision(original, row, lookups);
        record?.(row, allowed);
        if (!allowed) {
          if (deletingUser) throw new Error("Account deletion blocked by session policy");
          continue;
        }
        const selected = approved.get(row.userId) ?? [];
        selected.push(row);
        approved.set(row.userId, selected);
      }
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
      await original.deleteUser(userId);
    }
  });
}

// Better Auth 1.7 replaces the provisional internal adapter after all plugin
// initializers have supplied their hooks. Decorate that final instance once,
// including direct admin calls that never run endpoint middleware.
export function installSessionLogout(ctx: AuthContext) {
  const initial = ctx.internalAdapter;
  Object.defineProperty(ctx, "internalAdapter", {
    configurable: true,
    enumerable: true,
    get: () => initial,
    set(original: Internal) {
      const internal: Internal = {
        ...original,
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
