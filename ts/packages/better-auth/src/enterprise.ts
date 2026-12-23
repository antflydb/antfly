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
import type { BetterAuthPlugin, DBTransactionAdapter } from "better-auth";
import { createAuthMiddleware } from "better-auth/api";

type Source = "scim" | "sso";
type Roles = Readonly<Record<string, readonly string[]>>;
type Database = Pick<
  DBTransactionAdapter,
  "findOne" | "findMany" | "create" | "update" | "deleteMany"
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
  group_external_ids: string[];
};
type Projection = {
  key: string;
  directory: string;
  userId: string;
  source: Source;
  version: string;
  pending: boolean;
  mustDisable: boolean;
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
const id = /^[0-9a-f]{32}$/;
const revision = /^[1-9][0-9]{0,19}$/;
const nonce = () => randomUUID().replaceAll("-", "");
const denied = () => new Error("Antfly enterprise identity denied");
const conflict = new Error("Antfly directory changed");
const field = (field: string, value: string | boolean) => ({ field, value });

function mapped(groups: Roles, key: string) {
  return Object.hasOwn(groups, key) ? (groups[key] ?? []) : [];
}

/** Server-only plugin. Better Auth owns its application data and transactions.
 * A durable projection row carries the latest desired state of each writer.
 * Native API calls happen only after the application transaction commits. */
export function antflyEnterprise(options: EnterpriseOptions) {
  const o = options;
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
    if (
      !Object.values(mapping.groups)
        .flat()
        .every((role) => id.test(role))
    )
      throw denied();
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
      expected_revision: expected,
    });
    if (!id.test(result.id) || BigInt(result.revision) !== BigInt(expected) + 1n) throw denied();
    return result;
  }

  let db: Database | undefined;
  function database(): Database {
    if (!db) throw new Error("Install the Antfly enterprise plugin first");
    return db;
  }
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
    const roleIds = JSON.stringify([...new Set(active ? roles : [])].sort());
    if (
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
      // Coalescing a later activation during an outage must never lose the
      // intervening credential invalidation.
      mustDisable: !active || !!(prior?.pending && prior.mustDisable),
      active,
      roleIds,
      expiresAt,
    };
    if (prior) {
      const result = await tx.update<Projection>({
        model,
        where: [...where, field("version", prior.version)],
        update: data,
      });
      if (!result) throw conflict;
    } else await tx.create({ model, data });
  }
  async function reconcile(row: Projection) {
    const source = o[row.source];
    if (!source || row.directory !== o.directory || row.key !== keyOf(row.userId, row.source))
      throw denied();
    // Observe the native revision first. An older worker can never overwrite
    // a newer completed projection, even after an application-side retry.
    const snapshot = await read(row.userId);
    const where = [field("key", row.key), field("version", row.version), field("pending", true)];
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
      const approved = new Set(Object.values(source.groups).flat());
      if (!roles.every((role) => approved.has(role))) throw denied();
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
    await database().update({ model, where, update: { pending: false } });
  }

  async function flush(userId?: string) {
    const where = [field("directory", o.directory), field("pending", true)];
    if (userId) where.push(field("userId", userId));
    const pending = await database().findMany<Projection>({ model, where, limit: 100 });
    for (const row of pending.sort((a, b) => a.source.localeCompare(b.source))) {
      for (let retry = 0; ; retry++) {
        try {
          await reconcile(row);
          break;
        } catch (error) {
          if (error !== conflict || retry >= 3) throw error;
        }
      }
    }
    if (userId && (await database().findOne({ model, where }))) throw denied();
    return pending.length;
  }
  async function clearSessions(tx: Database, userId: string) {
    for (const table of ["session", "oauthAccessToken", "oauthRefreshToken"]) {
      await tx.deleteMany({ model: table, where: [field("userId", userId)] });
    }
  }
  async function revoke(userId: string) {
    await clearSessions(database(), userId);
    await revokeNative(userId);
  }
  async function revokeNative(userId: string) {
    const { user, revision } = await read(userId);
    if (user?.active)
      await commit(o.sessionToken, revision, { op: "revoke_credentials", id: user.id });
  }

  const plugin = {
    id: "antfly-enterprise",
    schema: {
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
        },
      },
    },
    init(ctx) {
      db = ctx.adapter;
      return {
        options: {
          databaseHooks: {
            session: {
              delete: {
                before: async (session) => {
                  await revokeNative(session.userId);
                },
              },
            },
            user: {
              delete: {
                before: async (user) => {
                  await deactivate(user.id);
                },
              },
            },
          },
        },
      };
    },
    hooks: {
      after: [
        {
          matcher: (ctx) => ctx.path?.startsWith("/scim/") === true,
          handler: createAuthMiddleware(async () => {
            await flush();
          }),
        },
      ],
    },
  } satisfies BetterAuthPlugin;

  async function deactivate(userId: string) {
    await clearSessions(database(), userId);
    const source = o.scim ? "scim" : "sso";
    await stage(database(), userId, source, false, []);
    if (o.sso && o.scim) await stage(database(), userId, "sso", false, []);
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
          return input.source.externalId ? mapped(o.scim.groups, input.source.externalId) : [];
        },
        exists(input: { connectionId: string; provisioningDomainId: string; role: string }) {
          return (
            !!o.scim &&
            input.connectionId === o.scim.connectionId &&
            input.provisioningDomainId === o.organizationId &&
            Object.values(o.scim.groups).flat().includes(input.role)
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
        ids.flatMap((g) => mapped(mapping.groups, g)),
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
      groups: res.group_external_ids,
    };
  }
  return { plugin, scim, sso, customAccessTokenClaims, flush, revoke, deactivate };
}
