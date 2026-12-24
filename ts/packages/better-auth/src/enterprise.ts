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

import { randomUUID } from "node:crypto";
import type { AuthContext } from "@better-auth/core";
import {
  defineRequestState,
  getCurrentDBAdapterAsyncLocalStorage,
  hasRequestState,
  queueAfterTransactionHook,
  tryGetCurrentAuthEndpointContext,
} from "@better-auth/core/context";
import type { BetterAuthPlugin, DBAdapter, DBTransactionAdapter } from "better-auth";
import { createAuthMiddleware } from "better-auth/api";

import {
  addEviction,
  cleanupModel,
  finishEvictions,
  retryEvictions,
  stageEvictions,
} from "./enterprise-evictions.js";
import {
  cacheCandidates,
  installSessionLogout,
  otherSessionLogout,
  ownsEviction,
} from "./enterprise-sessions.js";

type Source = "scim" | "sso" | "revoke";
type Roles = Readonly<Record<string, readonly string[]>>;
type Database = Pick<
  DBTransactionAdapter,
  "findOne" | "findMany" | "create" | "updateMany" | "deleteMany"
>;
type Transaction = { database: Database };
type Mapping = { token: string; groups: Roles };
export interface EnterpriseOptions {
  origin: string;
  directory: string;
  issuer: string;
  audience: string;
  organizationId: string;
  scope: string;
  /** Must check current membership for every grant, including refresh. */
  isMember: (userId: string, organizationId: string) => Promise<boolean>;
  scim?: Mapping & { connectionId: string };
  sso?: Mapping & {
    providerId: string;
    issuer: string;
    groupClaim: string;
    lifetimeSeconds: number;
    /** Resolve an explicit binding using the verified immutable account key. */
    lookup: (key: { issuer: string; subject: string }, tx: Transaction) => Promise<string | null>;
  };
  /** Separate credential scoped to read, resolve and revoke. */
  sessionToken: string;
  fetch?: typeof fetch;
}

type User = { id: string; identity: { issuer: string; subject: string }; active: boolean };
type Page = { revision: string; items: User[] };
type Resolution = {
  user: User;
  credential_generation: string;
  authorization_revision: string;
  directory_revision: string;
};
type Projection = {
  key: string;
  directory: string;
  userId: string;
  source: Source;
  version: string;
  pending: boolean;
  mustDisable: boolean;
  expectedGeneration: string;
  attempts: number;
  nextAttempt: string;
  active: boolean;
  roleIds: string;
  expiresAt: string;
};
type VerifiedSSO = {
  providerId: string;
  accountKey: { issuer: string; accountId: string };
} & (
  | { protocol: "oidc"; verifiedIdTokenClaims: Record<string, unknown> }
  | { protocol: "saml"; providerAttributes: Record<string, unknown> }
);
const model = "antflyIdentityProjection";
const ready = new Date(0).toISOString();
const order = { revoke: 0, scim: 1, sso: 2 } satisfies Record<Source, number>;
const sources = Object.keys(order) as Source[];
const id = /^[0-9a-f]{32}$/;
const revision = /^[1-9][0-9]{0,19}$/;
const nonce = () => randomUUID().replaceAll("-", "");
const denied = () => new Error("Antfly enterprise identity denied");
const conflict = new Error("Antfly directory changed");
const field = (field: string, value: string | boolean) => ({ field, value });

// Snapshot the forward and reverse indexes together. A caller mutating
// its original options cannot change the mapping between staging and delivery.
function indexMapping<T extends Mapping>(mapping: T | undefined) {
  if (!mapping) return;
  const approved = new Set<string>();
  const groups = new Map<string, readonly string[]>();
  for (const [group, roles] of Object.entries(mapping.groups)) {
    for (const role of roles) {
      if (!id.test(role)) throw denied();
      approved.add(role);
    }
    groups.set(group, Object.freeze([...roles]));
  }
  return {
    ...mapping,
    mapped: (group: string) => groups.get(group) ?? [],
    approves: (role: string) => approved.has(role),
  };
}

/** Server-only plugin. Better Auth owns its application data and transactions.
 * A durable projection row carries the latest desired state of each writer.
 * Native API calls happen only after the application transaction commits. */
export function antflyEnterprise(options: EnterpriseOptions) {
  const o = { ...options, scim: indexMapping(options.scim), sso: indexMapping(options.sso) };
  const url = new URL(o.origin);
  if (
    url.origin !== o.origin ||
    url.protocol !== "https:" ||
    !id.test(o.directory) ||
    !o.organizationId ||
    !o.scope ||
    !o.audience ||
    new URL(o.issuer).protocol !== "https:" ||
    (!o.scim && !o.sso) ||
    (o.scim && !o.scim.connectionId) ||
    (o.sso &&
      (!o.sso.providerId ||
        !o.sso.issuer ||
        !o.sso.groupClaim ||
        !Number.isSafeInteger(o.sso.lifetimeSeconds) ||
        o.sso.lifetimeSeconds < 1))
  ) {
    throw new Error("Invalid enterprise identity configuration");
  }
  const tokens = [o.sessionToken];
  for (const mapping of [o.sso, o.scim]) {
    if (!mapping) continue;
    tokens.push(mapping.token);
  }
  if (
    tokens.some((token) => token.length < 32 || /\s/.test(token)) ||
    new Set(tokens).size !== tokens.length
  )
    throw denied();

  const base = `${o.origin}/identity/v1/directories/${o.directory}/`;
  async function call<T>(token: string, path: string, body?: unknown): Promise<T> {
    const response = await (o.fetch ?? fetch)(base + path, {
      method: body === undefined ? "GET" : "POST",
      headers: { "Content-Type": "application/json", Authorization: `Bearer ${token}` },
      body: body === undefined ? undefined : JSON.stringify(body),
      redirect: "error",
      cache: "no-store",
      signal: AbortSignal.timeout(8000),
    });
    if (response.status === 409) throw conflict;
    if (response.status !== 200) throw denied();
    return (await response.json()) as T;
  }
  function identity(subject: string) {
    if (!subject) throw denied();
    return { issuer: o.issuer, subject };
  }
  async function read(userId: string) {
    const params = new URLSearchParams({ field: "externalid", value: userId, limit: "2" });
    const page = await call<Page>(o.sessionToken, `resources/users?${params}`);
    const user = page.items[0];
    if (
      page.items.length > 1 ||
      (user &&
        (!id.test(user.id) ||
          user.identity.issuer !== o.issuer ||
          user.identity.subject !== userId))
    )
      throw denied();
    return { user, revision: page.revision };
  }
  async function commit(token: string, expected: string, change: Record<string, unknown>) {
    const result = await call<{ revision: string; id: string }>(token, "provision", {
      change,
      operation_id: nonce(),
      resource_revision: change.id ? expected : "0",
    });
    if (
      !id.test(result.id) ||
      (change.id && change.id !== result.id) ||
      !revision.test(result.revision) ||
      BigInt(result.revision) <= BigInt(expected)
    )
      throw denied();
    return result;
  }

  let db: DBAdapter | undefined;
  let credentialModels: string[] = [];
  function database(): DBAdapter {
    if (!db) throw new Error("Install the Antfly enterprise plugin first");
    return db;
  }
  // Track at most one changed account. Bulk writes stay in the durable
  // queue and never turn a single SCIM response into an unbounded drain.
  const affected = defineRequestState(() => ({
    user: undefined as string | undefined,
    bulk: false,
  }));
  const keyOf = (userId: string, source: Source) => JSON.stringify([o.directory, userId, source]);
  async function stage(
    tx: Database,
    userId: string,
    source: Source,
    active: boolean,
    roles: readonly string[],
    expiresAt = ""
  ) {
    const key = keyOf(userId, source);
    const where = [field("key", key)];
    const prior = await tx.findOne<Projection>({ model, where });
    // A repeated logout while delivery is pending must keep its observed
    // generation. A new grant always drains pending work before issuance.
    if (source === "revoke" && prior?.pending) return;
    const roleIds = JSON.stringify([...new Set(active ? roles : [])].sort());
    if (
      source !== "revoke" &&
      prior &&
      prior.active === active &&
      prior.roleIds === roleIds &&
      prior.expiresAt === expiresAt
    )
      return;
    const data: Projection = {
      key,
      userId,
      source,
      directory: o.directory,
      version: nonce(),
      pending: true,
      expectedGeneration: "",
      attempts: 0,
      nextAttempt: new Date().toISOString(),
      // Coalescing a later activation during an outage must never lose the
      // intervening credential invalidation.
      mustDisable: !active || !!(prior?.pending && prior.mustDisable),
      active,
      roleIds,
      expiresAt,
    };
    if (prior) {
      const result = await tx.updateMany({
        model,
        where: [...where, field("version", prior.version)],
        update: data,
      });
      if (!result) throw conflict;
    } else await tx.create({ model, data });
    if (source === "scim" && (await hasRequestState())) {
      const change = await affected.get();
      if (change.user !== undefined && change.user !== userId) change.bulk = true;
      change.user = userId;
    }
  }
  function pendingVersion(row: Projection) {
    return [field("key", row.key), field("version", row.version), field("pending", true)];
  }

  async function acknowledge(row: Projection) {
    // Keep delivered rows outside the indexed due-time range.
    await database().updateMany({
      model,
      where: pendingVersion(row),
      update: { pending: false, attempts: 0, nextAttempt: "9999-12-31T23:59:59.999Z" },
    });
  }

  // Store the observed generation before sending anything. A committed
  // exchange with a lost response is complete when that generation changes,
  // even after native operation receipts have rotated out of the catalog.
  async function deliverRevocation(row: Projection) {
    const where = pendingVersion(row);
    const { user } = await read(row.userId);
    if (user?.active) {
      const current = await call<Resolution>(o.sessionToken, "resolve", identity(row.userId));
      if (
        current.user.id !== user.id ||
        !revision.test(current.credential_generation) ||
        !revision.test(current.directory_revision)
      )
        throw denied();
      if (!row.expectedGeneration) {
        const saved = await database().updateMany({
          model,
          where: [...where, field("expectedGeneration", "")],
          update: { expectedGeneration: current.credential_generation },
        });
        if (!saved) throw conflict;
      } else if (!(await database().findOne({ model, where }))) return;
      if (!row.expectedGeneration || row.expectedGeneration === current.credential_generation) {
        await commit(o.sessionToken, current.directory_revision, {
          op: "revoke_credentials",
          id: user.id,
        });
      }
    }
    await acknowledge(row);
  }

  async function reconcile(row: Projection) {
    if (row.directory !== o.directory || row.key !== keyOf(row.userId, row.source)) throw denied();
    if (row.source === "revoke") return deliverRevocation(row);
    const source = o[row.source];
    if (!source) throw denied();
    // Observe the native revision first. An older worker can never overwrite
    // a newer completed projection, even after an application-side retry.
    const snapshot = await read(row.userId);
    const where = pendingVersion(row);
    if (!(await database().findOne({ model, where }))) return;
    let rev = snapshot.revision;
    let user = snapshot.user;
    const ownsLifecycle = row.source === "scim" || !o.scim;
    if (!user && row.active && ownsLifecycle) {
      const created = await commit(source.token, rev, {
        op: "put_user",
        identity: identity(row.userId),
        user_name: row.userId,
        active: false,
      });
      // A newer disable can observe an absent user and finish without
      // advancing the native revision. Recheck the outbox once creation
      // has made the disabled account visible. Further writes are fenced
      // by that account's resource revision.
      if (!(await database().findOne({ model, where }))) return;
      rev = created.revision;
      user = { id: created.id, identity: identity(row.userId), active: false };
    }
    if (!user && row.active) throw denied();
    if (user) {
      if (row.mustDisable && user.active && ownsLifecycle) {
        rev = (await commit(source.token, rev, { op: "deactivate_user", id: user.id })).revision;
        user.active = false;
      }
      const live = row.active && (!row.expiresAt || Date.parse(row.expiresAt) > Date.now());
      const roles: string[] = live ? JSON.parse(row.roleIds) : [];
      if (!roles.every(source.approves)) throw denied();
      rev = (
        await commit(source.token, rev, {
          op: "replace_roles",
          subject_kind: "user",
          id: user.id,
          source: row.source,
          roles,
          ...(live && row.expiresAt ? { expires_at: row.expiresAt } : {}),
        })
      ).revision;
      if (row.active && !user.active && ownsLifecycle) {
        await commit(source.token, rev, { op: "activate_user", id: user.id });
      }
    }
    await acknowledge(row);
  }

  async function deliver(row: Projection) {
    let current: Projection | null = row;
    for (let retry = 0; current; retry++) {
      try {
        await reconcile(current);
        return;
      } catch (error) {
        if (error !== conflict || retry >= 3) throw error;
        // Reload the generation fence as well as the native revision.
        current = await database().findOne<Projection>({ model, where: pendingVersion(row) });
      }
    }
  }

  // A batch boundary must never strand one principal's SCIM operation
  // behind their SSO projection. Fetch all sources for the selected users.
  let draining: Promise<number> | undefined;
  function flush(userId?: string) {
    // Overlapping scheduler ticks share the same bounded worker pool.
    // Targeted login and revocation requests still bypass the backlog.
    if (userId !== undefined) {
      if (!userId) return Promise.reject(denied());
      return flushPending(userId);
    }
    draining ??= flushPending().finally(() => {
      draining = undefined;
    });
    return draining;
  }
  // Each projection has a unique directory/user/source key. Looking up the
  // fixed set of keys keeps the planner off the low-selectivity pending index,
  // even before the application database has collected statistics.
  async function pendingFor(users: string[]) {
    const keys = users.flatMap((user) => sources.map((source) => keyOf(user, source)));
    const rows = await database().findMany<Projection>({
      model,
      where: [{ field: "key", operator: "in", value: keys }],
      limit: keys.length,
    });
    return rows.filter((row) => row.pending);
  }
  async function flushAccounts(users: string[]) {
    const count = await flushRows(await pendingFor(users), new Date().toISOString(), true);
    if ((await pendingFor(users)).length) throw denied();
    return count;
  }
  async function flushPending(userId?: string) {
    if (userId) return flushAccounts([userId]);
    const now = new Date().toISOString();
    const where = [field("directory", o.directory), field("pending", true)];
    // Reserve capacity for the oldest due work even during mass
    // offboarding. Revocations and coalesced disables carry mustDisable.
    const due = (urgent: boolean) =>
      database().findMany<Projection>({
        model,
        where: [
          ...where,
          ...(urgent ? [field("mustDisable", true)] : []),
          { field: "nextAttempt", operator: "lte", value: now },
        ],
        sortBy: { field: "nextAttempt", direction: "asc" },
        limit: urgent ? 80 : 100,
      });
    const [urgent, oldest] = await Promise.all([due(true), due(false)]);
    const users = [...new Set([...urgent, ...oldest].map((row) => row.userId))].slice(0, 100);
    if (!users.length) return 0;
    return flushRows(await pendingFor(users), now, false);
  }
  async function flushRows(rows: Projection[], now: string, immediate: boolean) {
    const byUser = new Map<string, Projection[]>();
    for (const row of rows) {
      const list = byUser.get(row.userId) ?? [];
      list.push(row);
      byUser.set(row.userId, list);
    }
    const failures: unknown[] = [];
    async function deliverUser(list: Projection[]) {
      list.sort((a, b) => order[a.source] - order[b.source]);
      for (const [index, row] of list.entries()) {
        let nextAttempt = row.nextAttempt;
        if (immediate || nextAttempt <= now) {
          try {
            await deliver(row);
            continue;
          } catch (error) {
            failures.push(error);
            const attempts = Math.min(row.attempts + 1, 10);
            const delay = Math.min(300000, 1000 * 2 ** (attempts - 1));
            nextAttempt = new Date(
              Date.now() + delay + Math.floor((Math.random() * delay) / 4)
            ).toISOString();
            await database().updateMany({
              model,
              where: pendingVersion(row),
              update: { attempts, nextAttempt },
            });
          }
        }
        // Skip only dependent work. A later event resets its own schedule.
        for (const waiting of list.slice(index + 1)) {
          if (waiting.nextAttempt < nextAttempt)
            await database().updateMany({
              model,
              where: pendingVersion(waiting),
              update: { nextAttempt },
            });
        }
        break;
      }
    }
    // Never split one user's dependencies across workers. A slow or
    // failed delivery leaves the other workers free to take the next user.
    const priority = (list: Projection[]) =>
      list.some((row) => row.mustDisable && row.nextAttempt <= now);
    const queue = [...byUser.values()]
      .sort((a, b) => Number(priority(b)) - Number(priority(a)))
      .values();
    async function worker() {
      for (const list of queue) {
        try {
          await deliverUser(list);
        } catch (error) {
          failures.push(error);
        }
      }
    }
    await Promise.all(Array.from({ length: Math.min(8, byUser.size) }, worker));
    if (failures.length) throw new AggregateError(failures, "Antfly identity delivery pending");
    return rows.length;
  }

  let retryCleanup: (() => Promise<void>) | undefined;
  async function maintain() {
    const source = o.scim ?? o.sso;
    if (!source) throw denied();
    const cleanup = async () => {
      for (let n = 0; n < 8; n++) {
        const { more } = await call<{ more: boolean }>(source.token, "maintenance", {});
        if (!more) return;
      }
    };
    // All queues progress even when a projection needs operator attention.
    const results = await Promise.allSettled([flush(), cleanup(), retryCleanup?.()]);
    const failures = results.filter((r) => r.status === "rejected").map((r) => r.reason);
    if (failures.length) throw new AggregateError(failures, "Antfly identity maintenance pending");
  }
  async function clearSessions(tx: Database, userId: string) {
    for (const table of credentialModels) {
      const where = [field("userId", userId)];
      // The caller has staged its own revocation or deactivation. Capture
      // the deleted sessions without also advancing the native generation.
      if (table === "session") credentialDeletes.add(where);
      await tx.deleteMany({ model: table, where });
    }
  }
  async function revoke(userId: string) {
    await database().transaction(async (tx) => {
      await stage(tx, userId, "revoke", false, []);
      await clearSessions(tx, userId);
    });
    await flush(userId);
  }

  // A session logout can be a delete or an expiry update. Capture the
  // affected owners in the same transaction as the mutation. Better Auth's
  // delete.after runs once per selected row, including preserved sessions.
  const credentialDeletes = new WeakSet<Parameters<DBAdapter["deleteMany"]>[0]["where"]>();
  // Better Auth copies the endpoint context between middleware and handlers.
  // A shared Set survives those copies and is isolated from nested API calls.
  function deliveries(context?: object) {
    return (context as { antflySessionDeliveries?: Set<string> } | undefined)
      ?.antflySessionDeliveries;
  }

  async function deliverCommitted(users: Set<string>, reportPending: () => void) {
    if (!users.size) return;
    // A failed automatic delivery must never cancel Better Auth's remaining
    // after-commit hooks. Explicit revoke(), flush() and grant issuance still
    // propagate failures. Independent batches can make progress in an outage.
    await queueAfterTransactionHook(async () => {
      const accounts = [...users];
      for (let i = 0; i < accounts.length; i += 100) {
        try {
          await flushAccounts(accounts.slice(i, i + 100));
        } catch {
          reportPending();
        }
      }
    });
  }

  function withSessionLifecycle(ctx: AuthContext): DBAdapter {
    const { adapter, secondaryStorage: cache } = ctx;
    const preserve = !!ctx.options.session?.preserveSessionInDatabase;
    const reportPending = () =>
      ctx.logger.error("Antfly session delivery pending, retry via maintain()");
    type Bulk = Parameters<DBAdapter["deleteMany"]>[0];
    type Attempt = {
      users: Set<string>;
      hooks?: Array<() => Promise<void>>;
      evictions?: Map<string, Set<string>>;
    };
    type Run = <T>(work: (tx: DBTransactionAdapter, attempt: Attempt) => Promise<T>) => Promise<T>;

    function evict(attempt: Attempt, user: string, token: string) {
      attempt.evictions ??= new Map();
      addEviction(attempt.evictions, user, token);
    }

    // Better Auth drains its callbacks *after* adapter.transaction returns.
    // Capture the active queue during a write, then append our callback only
    // once the successful attempt has finished registering application hooks.
    async function transaction<T>(
      work: (tx: DBTransactionAdapter, attempt: Attempt) => Promise<T>
    ) {
      const { result, attempt, jobs } = await adapter.transaction(async (tx) => {
        const attempt: Attempt = { users: new Set() };
        const result = await work(tx, attempt);
        const jobs = attempt.evictions
          ? await stageEvictions(ctx, tx, o.directory, attempt.evictions)
          : [];
        return { result, attempt, jobs };
      });
      const { users, hooks, evictions } = attempt;
      if (evictions) await finishEvictions(ctx, jobs);
      if (users.size) {
        const owners = deliveries(tryGetCurrentAuthEndpointContext()?.context);
        if (owners) {
          for (const user of users) owners.add(user);
        } else if (hooks) hooks.push(() => deliverCommitted(users, reportPending));
        else await deliverCommitted(users, reportPending);
      }
      return result;
    }

    function wrap(base: DBTransactionAdapter, run: Run): DBTransactionAdapter {
      async function changed(
        tx: DBTransactionAdapter,
        users: Set<string>,
        owner: string,
        deletingUser: boolean
      ) {
        if (deletingUser) await stageDeactivation(tx, owner);
        else if (!users.has(owner)) await stage(tx, owner, "revoke", false, []);
        users.add(owner);
      }

      function mutateMany(input: Bulk, expiresAt?: Date) {
        return run(async (tx, attempt) => {
          const clearing = input.model === "session" && credentialDeletes.has(input.where);
          if (clearing && !cache) return tx.deleteMany(input);
          // Removing already-expired physical rows is housekeeping only.
          const expiredOnly =
            !expiresAt &&
            input.model === "session" &&
            input.where.every((f) => f.connector !== "OR") &&
            input.where.some(
              (f) =>
                f.field === "expiresAt" &&
                f.operator === "lte" &&
                f.value instanceof Date &&
                f.value.getTime() <= Date.now()
            );
          const capture = cache && input.model === "session" && !ownsEviction(input.where);
          if (expiredOnly && !capture) return tx.deleteMany(input);
          const { users } = attempt;
          const apply = (where: Bulk["where"]) =>
            expiresAt
              ? tx.updateMany({ model: "session", where, update: { expiresAt } })
              : tx.deleteMany({ model: input.model, where });
          // Account-wide logout has a known owner even with a live-session filter.
          const owner = input.where.find(
            (f) =>
              f.field === "userId" &&
              (f.operator ?? "eq") === "eq" &&
              typeof f.value === "string" &&
              f.mode !== "insensitive"
          );
          if (clearing && typeof owner?.value === "string") {
            // Include cached orphans. Never rely on this index for the
            // complete set of database rows removed below.
            for (const ref of await cacheCandidates(ctx, owner.value))
              evict(attempt, owner.value, ref.token);
          }
          if (
            input.model === "session" &&
            !capture &&
            typeof owner?.value === "string" &&
            input.where.every((f) => f.connector !== "OR")
          ) {
            const count = await apply(input.where);
            if (count) await changed(tx, users, owner.value, false);
            return count;
          }

          // Better Auth's token-based deleteSessions does not maintain the
          // per-user index. Collect the tokens alongside the owner IDs in
          // the same query, including for multi-user transactions.
          // Guard the selected IDs against concurrent changes. Use keyset
          // pagination for preserved rows: the new expiry may still satisfy
          // Better Auth's earlier live-session cutoff.
          let count = 0;
          let after: string | undefined;
          for (;;) {
            const rows = await tx.findMany<{ id: string; userId: string; token: string }>({
              model: input.model,
              where: after
                ? [...input.where, { field: "id", operator: "gt", value: after }]
                : input.where,
              select: capture
                ? ["id", "userId", "token"]
                : input.model === "session"
                  ? ["id", "userId"]
                  : ["id"],
              limit: 256,
              sortBy: { field: "id", direction: "asc" },
            });
            if (!rows.length) return count;
            const affected = await apply([
              ...input.where,
              { field: "id", operator: "in", value: rows.map((r) => r.id) },
            ]);
            if (affected !== rows.length) throw conflict;
            if (capture) for (const row of rows) evict(attempt, row.userId, row.token);
            count += affected;
            if (input.model === "user") {
              for (const row of rows) await changed(tx, users, row.id, true);
            } else if (!expiredOnly && !clearing) {
              for (const user of new Set(rows.map((r) => r.userId)))
                await changed(tx, users, user, false);
            }
            if (rows.length < 256) return count;
            if (expiresAt) after = rows[rows.length - 1]?.id;
          }
        });
      }

      const wrapped: DBTransactionAdapter = {
        ...base,
        async delete(input) {
          if (input.model !== "user" && input.model !== "session") return base.delete(input);
          await run(async (tx, attempt) => {
            const deleted = await tx.consumeOne<{ id: string; userId: string; token: string }>(
              input
            );
            if (!deleted) return;
            const user = input.model === "user";
            if (!user && cache) evict(attempt, deleted.userId, deleted.token);
            await changed(tx, attempt.users, user ? deleted.id : deleted.userId, user);
          });
        },
        deleteMany(input) {
          if (input.model !== "session" && input.model !== "user") return base.deleteMany(input);
          return mutateMany(input);
        },
        updateMany(input) {
          const expiry = input.update.expiresAt;
          if (
            preserve &&
            input.model === "session" &&
            expiry instanceof Date &&
            expiry.getTime() <= Date.now() &&
            Object.keys(input.update).length === 1 &&
            input.where.some((f) => f.field === "expiresAt" && f.operator === "gt")
          ) {
            return mutateMany(input, expiry);
          }
          return base.updateMany(input);
        },
      };
      return wrapped;
    }
    const wrapped: DBAdapter = {
      ...wrap(adapter, transaction),
      transaction: (fn) =>
        transaction((tx, attempt) => {
          const scoped = wrap(tx, async (work) => {
            if (!attempt.hooks) {
              const scope = (await getCurrentDBAdapterAsyncLocalStorage()).getStore();
              if (scope?.isTransactionActive && scope.adapter === scoped)
                attempt.hooks = scope.pendingHooks;
            }
            return work(tx, attempt);
          });
          return fn(scoped);
        }),
    };
    return wrapped;
  }

  const plugin = {
    id: "antfly-enterprise",
    schema: {
      [cleanupModel]: {
        fields: {
          directory: { type: "string", required: true, index: true },
          payload: { type: "string", required: true },
          attempts: { type: "number", required: true, defaultValue: 0 },
          nextAttempt: { type: "string", required: true, index: true },
        },
      },
      [model]: {
        fields: {
          key: { type: "string", required: true, unique: true },
          directory: { type: "string", required: true, index: true },
          userId: { type: "string", required: true, index: true },
          source: { type: "string", required: true },
          roleIds: { type: "string", required: true },
          active: { type: "boolean", required: true },
          expiresAt: { type: "string", required: true },
          version: { type: "string", required: true },
          pending: { type: "boolean", required: true, index: true },
          mustDisable: { type: "boolean", required: true },
          expectedGeneration: { type: "string", required: true, defaultValue: "" },
          attempts: { type: "number", required: true, defaultValue: 0 },
          nextAttempt: { type: "string", required: true, index: true, defaultValue: ready },
        },
      },
    },
    init(ctx) {
      if (ctx.options.secondaryStorage && !ctx.options.session?.storeSessionInDatabase) {
        throw new Error(
          "Antfly enterprise requires session.storeSessionInDatabase with secondary storage"
        );
      }
      // Only OAuth is optional. Schema or storage errors on a configured
      // model must abort the entire cleanup and projection transaction.
      credentialModels = [
        "session",
        ...["oauthAccessToken", "oauthRefreshToken"].filter((model) =>
          Object.hasOwn(ctx.tables, model)
        ),
      ];
      retryCleanup = () => retryEvictions(ctx, o.directory);
      installSessionLogout(ctx, o.directory);
      db = withSessionLifecycle(ctx);
      return { context: { adapter: db } };
    },
    hooks: {
      before: [
        {
          matcher: () => true,
          handler: createAuthMiddleware(async (ctx) => ({
            context: {
              context: {
                antflySessionDeliveries: new Set<string>(),
                ...(ctx.path === "/revoke-other-sessions"
                  ? { internalAdapter: otherSessionLogout(ctx.context) }
                  : {}),
              },
            },
          })),
        },
      ],
      after: [
        {
          matcher: (ctx) => !!deliveries(ctx.context)?.size,
          handler: createAuthMiddleware(async (ctx) => {
            const owners = deliveries(ctx.context);
            if (owners)
              await deliverCommitted(owners, () =>
                ctx.context.logger.error("Antfly session delivery pending, retry via maintain()")
              );
          }),
        },
        {
          matcher: (ctx) =>
            ctx.path?.startsWith("/scim/") === true &&
            ["POST", "PUT", "PATCH", "DELETE"].includes(ctx.method ?? ctx.request?.method ?? ""),
          handler: createAuthMiddleware(async (ctx) => {
            // Only this request's committed work belongs on the response path.
            // A failure is retried by maintain(), never by an unrelated request.
            const { user, bulk } = await affected.get();
            if (!user || bulk) return;
            try {
              await flush(user);
            } catch {
              ctx.context.logger.error("Antfly projection pending, retry via maintain()");
            }
          }),
        },
      ],
    },
  } satisfies BetterAuthPlugin;

  async function stageDeactivation(tx: Database, userId: string) {
    const source = o.scim ? "scim" : "sso";
    await stage(tx, userId, source, false, []);
    if (o.sso && o.scim) await stage(tx, userId, "sso", false, []);
    await clearSessions(tx, userId);
  }

  async function deactivate(userId: string) {
    await database().transaction((tx) => stageDeactivation(tx, userId));
    await flush(userId);
  }

  const scim = {
    identity: { resolveUser: async () => ({ action: "create" as const }) },
    projection: {
      roles: {
        map(input: {
          connectionId: string;
          provisioningDomainId: string;
          source: { externalId?: string };
        }) {
          if (
            !o.scim ||
            input.connectionId !== o.scim.connectionId ||
            input.provisioningDomainId !== o.organizationId
          )
            throw denied();
          return input.source.externalId ? o.scim.mapped(input.source.externalId) : [];
        },
        exists(input: { connectionId: string; provisioningDomainId: string; role: string }) {
          return (
            !!o.scim &&
            input.connectionId === o.scim.connectionId &&
            input.provisioningDomainId === o.organizationId &&
            o.scim.approves(input.role)
          );
        },
      },
      async reconcileUser(
        input: {
          provisioningDomainId: string;
          userId: string;
          active: boolean;
          sources: readonly { connectionId: string }[];
          grants: readonly { role: string }[];
        },
        tx: Transaction
      ) {
        if (
          !o.scim ||
          input.provisioningDomainId !== o.organizationId ||
          input.sources.some((s) => s.connectionId !== o.scim?.connectionId)
        )
          throw denied();
        await stage(
          tx.database,
          input.userId,
          "scim",
          input.active,
          input.grants.map((g) => g.role)
        );
        if (!input.active) {
          if (o.sso) await stage(tx.database, input.userId, "sso", false, []);
          await clearSessions(tx.database, input.userId);
        }
      },
    },
  };
  const sso = {
    async resolveUser(input: VerifiedSSO, tx: Transaction) {
      const mapping = o.sso;
      if (
        !mapping ||
        input.providerId !== mapping.providerId ||
        input.accountKey.issuer !== mapping.issuer ||
        !input.accountKey.accountId
      )
        throw denied();
      const userId = await mapping.lookup(
        { issuer: mapping.issuer, subject: input.accountKey.accountId },
        tx
      );
      if (!userId || !(await o.isMember(userId, o.organizationId))) throw denied();
      if (o.scim) {
        const record = await tx.database.findOne<Projection>({
          model,
          where: [field("key", keyOf(userId, "scim"))],
        });
        if (!record?.active) throw denied();
      }
      const claims =
        input.protocol === "oidc" ? input.verifiedIdTokenClaims : input.providerAttributes;
      const groups = claims[mapping.groupClaim] ?? [];
      const ids = typeof groups === "string" ? [groups] : groups;
      if (!Array.isArray(ids) || !ids.every((g) => typeof g === "string")) throw denied();
      await stage(
        tx.database,
        userId,
        "sso",
        true,
        ids.flatMap(mapping.mapped),
        new Date(Date.now() + mapping.lifetimeSeconds * 1000).toISOString()
      );
      return { action: "link" as const, userId, profile: "preserve" as const };
    },
    provisionUserOnEveryLogin: true,
    async provisionUser(data: {
      user: { id: string };
      provider: { providerId: string; organizationId?: string };
    }) {
      if (
        !o.sso ||
        data.provider.providerId !== o.sso.providerId ||
        data.provider.organizationId !== o.organizationId
      )
        throw denied();
      await flush(data.user.id);
    },
  };
  async function customAccessTokenClaims(input: {
    user?: { id: string } | null;
    referenceId?: string;
    resources?: string[];
    scopes: readonly string[];
  }) {
    if (!input.resources?.includes(o.audience)) return {};
    const userId = input.user?.id;
    if (
      !userId ||
      input.resources.length !== 1 ||
      !input.scopes.includes(o.scope) ||
      (input.referenceId !== undefined && input.referenceId !== o.organizationId) ||
      !(await o.isMember(userId, o.organizationId))
    )
      throw denied();
    await flush(userId);
    const subject = identity(userId);
    const res = await call<Resolution>(o.sessionToken, "resolve", subject);
    if (
      !res.user.active ||
      res.user.identity.subject !== userId ||
      res.user.identity.issuer !== o.issuer ||
      !revision.test(res.credential_generation) ||
      !revision.test(res.authorization_revision)
    )
      throw denied();
    return {
      antfly_directory: o.directory,
      antfly_generation: res.credential_generation,
      antfly_revision: res.authorization_revision,
      groups: [] as string[],
    };
  }
  return { plugin, scim, sso, customAccessTokenClaims, flush, maintain, revoke, deactivate };
}
