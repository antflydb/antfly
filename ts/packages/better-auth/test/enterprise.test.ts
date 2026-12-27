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

import { createHash, randomBytes } from "node:crypto";
import { readFile, writeFile } from "node:fs/promises";
import { DatabaseSync } from "node:sqlite";
import {
  getCurrentAdapter,
  queueAfterTransactionHook,
  runWithTransaction,
} from "@better-auth/core/context";
import { oauthProvider } from "@better-auth/oauth-provider";
import { scim } from "@better-auth/scim";
import { sso } from "@better-auth/sso";
import { betterAuth } from "better-auth";
import { getMigrations } from "better-auth/db/migration";
import { testUtils } from "better-auth/plugins";
import { jwt } from "better-auth/plugins/jwt";
import { expect, it, onTestFinished, vi } from "vitest";
import { antflyEnterprise } from "../src/enterprise.js";

const role = "b".repeat(32);
const issuer = "https://login.example/api/auth";
const audience = "https://database.example";
const directory = "a".repeat(32);
const secret = () => randomBytes(32).toString("hex");
const native = process.env.ANTFLY_TEST_BETTER_AUTH_NATIVE;

it("indexes each provider's configured roles once and keeps its own mapping snapshot", () => {
  const configured = [role];
  let scans = 0;
  const groups = new Proxy(
    { engineering: configured },
    {
      ownKeys(target) {
        scans++;
        return Reflect.ownKeys(target);
      },
    }
  );
  const other = "d".repeat(32);
  const bridge = antflyEnterprise({
    origin: "https://native.example",
    directory,
    issuer,
    audience,
    organizationId: "org",
    scope: "database",
    isMember: async () => true,
    sessionToken: secret(),
    scim: { token: secret(), connectionId: "directory", groups },
    sso: {
      token: secret(),
      issuer: "https://idp.example",
      providerId: "provider",
      groupClaim: "groups",
      lifetimeSeconds: 300,
      groups: { engineering: [other] },
      lookup: async () => null,
    },
  });
  configured[0] = other;
  const roles = bridge.scim.projection.roles;
  const input = { connectionId: "directory", provisioningDomainId: "org" };
  expect(roles.map({ ...input, source: { externalId: "engineering" } })).toEqual([role]);
  expect(roles.exists({ ...input, role: other })).toBe(false);
  expect(roles.exists({ ...input, role })).toBe(true);
  expect(roles.exists({ ...input, role, connectionId: "different" })).toBe(false);
  expect(scans).toBe(1);
});

it("projects committed SCIM and verified SSO grants and fences revoked sessions", async () => {
  const database = new DatabaseSync(":memory:");
  const scimToken = secret();
  const service = process.env.ANTFLY_TEST_PROVISION ?? secret();
  const ssoService = process.env.ANTFLY_TEST_ASSIGN ?? secret();
  const session = process.env.ANTFLY_TEST_SESSION ?? secret();
  let revision = 0;
  let generation = 1;
  let member = true;
  let unavailable = false;
  let subject = "";
  let active = false;
  const changes: string[] = [];
  let conflicts = 0;
  const rejected: Response[] = [];
  let lostResponse = false;
  let blockedReads = 0;
  const transport: typeof fetch = async (input, init) => {
    const req = new Request(input, init);
    if (new URL(req.url).searchParams.get("value") === "blocked") {
      blockedReads++;
      return Response.json({}, { status: 503 });
    }
    const revoking =
      req.method === "POST" &&
      ((await req.clone().json()) as { change?: { op?: string } }).change?.op ===
        "revoke_credentials";
    if (revoking && conflicts > 0) {
      conflicts--;
      const response = Response.json({}, { status: 409 });
      rejected.push(response);
      return response;
    }
    const response = await dispatch(input, init);
    if (revoking && response.ok && lostResponse) {
      lostResponse = false;
      throw Error("connection lost after commit");
    }
    return response;
  };
  const dispatch: typeof fetch = async (input, init) => {
    const req = new Request(input, init);
    const path = new URL(req.url).pathname;
    expect(path).toContain(`/identity/v1/directories/${directory}`);
    expect(req.redirect).toBe("error");
    const user = { id: "c".repeat(32), active, identity: { issuer, subject } };
    const body =
      req.method === "POST"
        ? ((await req.clone().json()) as {
            resource_revision: string;
            change: { op: string; source?: string; roles: string[]; identity: { subject: string } };
          })
        : null;
    if (body?.change) {
      const change = body.change;
      changes.push(change.op);
      if (change.source) {
        expect(req.headers.get("authorization")).toBe(
          `Bearer ${change.source === "scim" ? service : ssoService}`
        );
        if (change.roles.length) expect(change.roles).toEqual([role]);
      }
    }
    if (unavailable) return Response.json({}, { status: 503 });
    if (native) {
      if (!/^http:\/\/127\.0\.0\.1:\d+$/.test(native)) throw Error("invalid loopback fixture");
      return fetch(req.url.replace("https://native.example", native), init);
    }
    if (req.method === "GET")
      return Response.json({ revision: String(revision), items: subject ? [user] : [] });
    if (path.endsWith("/maintenance")) return Response.json({ processed: 0, more: false });
    if (path.endsWith("/resolve")) {
      if (!active) return Response.json({}, { status: 404 });
      return Response.json({
        user,
        credential_generation: String(generation),
        directory_revision: String(revision),
        authorization_revision: String(revision),
        group_external_ids: [],
      });
    }
    if (!body) throw Error("missing command");
    expect(body.resource_revision).toBe(body.change.op === "put_user" ? "0" : String(revision));
    if (body.change.op === "put_user") subject = body.change.identity.subject;
    if (body.change.op === "activate_user") active = true;
    if (body.change.op === "deactivate_user") active = false;
    if (body.change.op === "revoke_credentials") generation++;
    return Response.json({ revision: String(++revision), id: user.id });
  };
  let account = "";
  const makeBridge = () =>
    antflyEnterprise({
      origin: "https://native.example",
      directory,
      issuer,
      audience,
      organizationId: "org",
      scope: "database",
      isMember: async () => member,
      sessionToken: session,
      fetch: transport,
      scim: { token: service, connectionId: "directory", groups: { engineering: [role] } },
      sso: {
        token: ssoService,
        issuer: "https://idp.example",
        providerId: "provider",
        groupClaim: "groups",
        lifetimeSeconds: 300,
        groups: { developers: [role] },
        lookup: async (key) => (key.subject === "verified" ? account : null),
      },
    });
  const enterprise = makeBridge();
  const keys = jwt({
    jwks: { keyPairConfig: { alg: "RS256" } },
    jwt: { issuer, audience, expirationTime: "5m" },
  });
  const grant = () =>
    enterprise.customAccessTokenClaims({
      user: { id: account },
      scopes: ["database"],
      resources: [audience],
    });
  const options = {
    database,
    baseURL: "https://login.example",
    secret: secret(),
    plugins: [
      enterprise.plugin,
      keys,
      scim({
        ...enterprise.scim,
        connections: [
          {
            id: "directory",
            provisioningDomainId: "org",
            credentials: [{ type: "bearer", id: "sync", token: scimToken }],
          },
        ],
      }),
      sso(enterprise.sso),
      oauthProvider({
        loginPage: "/login",
        consentPage: "/consent",
        resources: [audience],
        scopes: ["database"],
        accessTokenExpiresIn: 300,
        customAccessTokenClaims: enterprise.customAccessTokenClaims,
      }),
      testUtils(),
    ],
  };
  try {
    await (await getMigrations(options)).runMigrations();
    const auth = betterAuth(options);
    const ctx = await auth.$context;
    const provision = async (path: string, payload: object, method = "POST") => {
      const response = await auth.handler(
        new Request(`${issuer}/scim/v2/${path}`, {
          method,
          headers: {
            Authorization: `Bearer ${scimToken}`,
            "Content-Type": "application/scim+json",
          },
          body: JSON.stringify(payload),
        })
      );
      const data = (await response.json()) as { id: string };
      expect(response.status, JSON.stringify(data)).toBe(method === "POST" ? 201 : 200);
      return data;
    };
    const user = await provision("Users", {
      schemas: ["urn:ietf:params:scim:schemas:core:2.0:User"],
      userName: "person@example.org",
      externalId: "external",
      active: true,
    });
    account =
      (
        await ctx.adapter.findOne<{ userId: string }>({
          model: "scimUser",
          where: [{ field: "id", value: user.id }],
        })
      )?.userId ?? "";
    expect(account).toBeTruthy();
    expect(changes).toContain("activate_user");
    await provision("Groups", {
      schemas: ["urn:ietf:params:scim:schemas:core:2.0:Group"],
      externalId: "engineering",
      displayName: "Team",
      members: [{ value: user.id }],
    });
    expect(await enterprise.flush()).toBe(0);
    const verified = {
      protocol: "oidc" as const,
      providerId: "provider",
      accountKey: { issuer: "https://idp.example", accountId: "verified" },
      verifiedIdTokenClaims: { groups: ["developers"] },
    };
    await expect(
      enterprise.sso.resolveUser(
        { ...verified, accountKey: { ...verified.accountKey, accountId: "person@example.org" } },
        { database: ctx.adapter }
      )
    ).rejects.toThrow();
    await ctx.adapter.transaction(async (db) => {
      expect(await enterprise.sso.resolveUser(verified, { database: db })).toMatchObject({
        action: "link",
        userId: account,
      });
    });
    await enterprise.sso.provisionUser({
      user: { id: account },
      provider: { providerId: "provider", organizationId: "org" },
    });
    // A rejected user deletion and a later rollback in an outer transaction
    // must leave the database projection and native account untouched.
    const beforeDelete = changes.length;
    database.exec(`CREATE TRIGGER reject_delete BEFORE DELETE ON user
      BEGIN SELECT RAISE(ABORT,'delete rejected'); END`);
    try {
      await expect(ctx.internalAdapter.deleteUser(account)).rejects.toThrow();
    } finally {
      database.exec("DROP TRIGGER reject_delete");
    }
    await expect(
      runWithTransaction(ctx.adapter, async () => {
        await ctx.internalAdapter.deleteUser(account);
        throw Error("cancel deletion");
      })
    ).rejects.toThrow("cancel deletion");
    expect(await ctx.internalAdapter.findUserById(account)).toBeTruthy();
    expect(await enterprise.flush()).toBe(0);
    expect(changes).toHaveLength(beforeDelete);
    // A rolled back SSO login must publish nothing.
    const n = changes.length;
    await expect(
      ctx.adapter.transaction(async (db) => {
        await enterprise.sso.resolveUser(
          { ...verified, verifiedIdTokenClaims: { groups: [] } },
          { database: db }
        );
        throw Error("rollback");
      })
    ).rejects.toThrow("rollback");
    await enterprise.flush();
    expect(changes).toHaveLength(n);
    const sessionRecord = await ctx.internalAdapter.createSession(account);
    const claims = await grant();
    expect(claims.antfly_directory).toBe(directory);
    expect(claims.groups).toEqual([]);
    const redirect = "https://app.example/callback";
    const login = await ctx.test.login({ userId: account });
    const client = await auth.api.adminCreateOAuthClient({
      headers: login.headers,
      body: {
        client_name: "Native integration test",
        scope: "database",
        grant_types: ["authorization_code"],
        redirect_uris: [redirect],
        resources: [audience],
        token_endpoint_auth_method: "none",
        skip_consent: true,
        require_pkce: true,
      },
    });

    const verifier = secret();
    const params = new URLSearchParams({
      client_id: client.client_id,
      redirect_uri: redirect,
      response_type: "code",
      scope: "database",
      resource: audience,
      state: secret(),
      code_challenge_method: "S256",
      code_challenge: createHash("sha256").update(verifier).digest("base64url"),
    });
    const authorize = await auth.handler(
      new Request(`${issuer}/oauth2/authorize?${params}`, { headers: login.headers })
    );
    const location = authorize.headers.get("location");
    if (!location) throw Error(`Authorization failed: ${authorize.status}`);
    const callback = new URL(location);
    expect(callback.origin + callback.pathname).toBe(redirect);
    expect(callback.searchParams.get("state")).toBe(params.get("state"));
    const code = callback.searchParams.get("code");
    if (!code) throw Error(`Authorization denied: ${callback.searchParams.get("error")}`);
    const exchange = await auth.handler(
      new Request(`${issuer}/oauth2/token`, {
        method: "POST",
        body: new URLSearchParams({
          grant_type: "authorization_code",
          client_id: client.client_id,
          redirect_uri: redirect,
          resource: audience,
          code,
          code_verifier: verifier,
        }),
      })
    );
    const result = (await exchange.json()) as { error?: string; access_token: string };
    expect(exchange.status, result.error).toBe(200);
    const token = result.access_token;
    const jwks = await auth.api.getJwks();
    expect(jwks.keys[0]?.alg).toBe("RS256");
    if (native) {
      await writeFile(process.env.ANTFLY_TEST_JWKS ?? "", JSON.stringify(jwks));
      const check = () =>
        fetch(`${native}/auth/v1/me`, { headers: { Authorization: `Bearer ${token}` } });
      expect((await check()).status).toBe(200);
      // Another SCIM account advances the provisioning precondition alone.
      const before = await grant();
      const api = `${native}/identity/v1/directories/${directory}`;
      const headers = { Authorization: `Bearer ${session}` };
      const page = await fetch(`${api}/resources/users?limit=0`, { headers });
      expect(page.status).toBe(200);
      const current = (await page.json()) as { revision: string };
      const created = await fetch(`${api}/provision`, {
        method: "POST",
        headers: { Authorization: `Bearer ${service}`, "Content-Type": "application/json" },
        body: JSON.stringify({
          operation_id: secret().slice(0, 32),
          expected_revision: current.revision,
          change: {
            op: "put_user",
            identity: { issuer, subject: "another-member" },
            user_name: "another-member",
            active: true,
          },
        }),
      });
      expect(created.status).toBe(200);
      expect((await grant()).antfly_revision).toBe(before.antfly_revision);
      expect((await check()).status).toBe(200);
      await enterprise.revoke(account);
      expect((await check()).status).toBe(401);
    } else await enterprise.revoke(account);
    expect(await ctx.internalAdapter.findSession(sessionRecord.token)).toBeNull();
    const nextSession = await ctx.internalAdapter.createSession(account);
    const generationAfterRevoke = (await grant()).antfly_generation;
    await ctx.internalAdapter.deleteSession(nextSession.token);
    expect((await grant()).antfly_generation).not.toEqual(generationAfterRevoke);
    expect((await grant()).antfly_generation).not.toEqual(claims.antfly_generation);
    const revokedSession = await ctx.internalAdapter.createSession(account);
    const initial = BigInt((await grant()).antfly_generation ?? "invalid");
    conflicts = 1;
    lostResponse = true;
    await expect(enterprise.revoke(account)).rejects.toThrow("delivery pending");
    expect(conflicts).toBe(0);
    expect(rejected.map((response) => response.bodyUsed)).toEqual([true]);
    expect(lostResponse).toBe(false);
    expect(await ctx.internalAdapter.findSession(revokedSession.token)).toBeNull();
    const committed = changes.filter((op) => op === "revoke_credentials").length;
    // A fresh worker has only the committed projection and native state.
    const replica = makeBridge();
    const second = betterAuth({
      ...options,
      plugins: [replica.plugin, ...options.plugins.slice(1)],
    });
    await second.$context;
    await replica.revoke(account);
    expect(changes.filter((op) => op === "revoke_credentials")).toHaveLength(committed);
    expect(BigInt((await grant()).antfly_generation ?? "invalid")).toBe(initial + 1n);

    const replay = (active: boolean, userId = account) =>
      ctx.adapter.transaction((db) =>
        enterprise.scim.projection.reconcileUser(
          {
            provisioningDomainId: "org",
            userId,
            active,
            sources: [{ connectionId: "directory" }],
            grants: [{ role }],
          },
          { database: db }
        )
      );
    unavailable = true;
    await replay(false);
    await expect(enterprise.flush()).rejects.toThrow();
    await replay(true);
    unavailable = false;
    const before = changes.length;
    await enterprise.flush();
    expect(changes.slice(before)).toContain("deactivate_user");
    expect(changes.slice(before)).toContain("activate_user");
    // A failed revocation remains durable across a service outage. New
    // grants must drain it, even during the scheduled retry delay.
    unavailable = true;
    await expect(enterprise.revoke(account)).rejects.toThrow();
    await expect(grant()).rejects.toThrow();
    unavailable = false;
    const operations = changes.length;
    await grant();
    expect(changes.slice(operations)).toContain("revoke_credentials");
    // A failed session delete must roll back its logout intent.
    const logout = await ctx.internalAdapter.createSession(account);
    database.exec(`CREATE TRIGGER reject_logout BEFORE DELETE ON session
      BEGIN SELECT RAISE(ABORT,'logout rejected'); END`);
    try {
      await expect(ctx.internalAdapter.deleteSession(logout.token)).rejects.toThrow();
    } finally {
      database.exec("DROP TRIGGER reject_logout");
    }
    expect(await ctx.internalAdapter.findSession(logout.token)).toBeTruthy();
    expect(await replica.flush(account)).toBe(0);
    unavailable = true;
    await ctx.internalAdapter.deleteSession(logout.token);
    expect(await ctx.internalAdapter.findSession(logout.token)).toBeNull();
    unavailable = false;
    const afterLogout = changes.length;
    await replica.flush(account);
    expect(changes.slice(afterLogout)).toEqual(["revoke_credentials"]);
    await replay(false, "blocked");
    await replay(false);
    const offset = changes.length;
    await expect(enterprise.flush()).rejects.toThrow("delivery pending");
    expect(changes.slice(offset)).toContain("deactivate_user");
    expect(blockedReads).toBe(1);
    const pending = database
      .prepare(
        "SELECT source, attempts, nextAttempt FROM antflyIdentityProjection WHERE userId = ? AND pending = 1 ORDER BY source"
      )
      .all("blocked");
    expect(pending).toMatchObject([
      { source: "scim", attempts: 1 },
      { source: "sso", attempts: 0 },
    ]);
    expect(pending[1]?.nextAttempt).toBe(pending[0]?.nextAttempt);
    await replica.maintain();
    expect(blockedReads).toBe(1);
    database
      .prepare("UPDATE antflyIdentityProjection SET nextAttempt = ? WHERE userId = ?")
      .run(new Date(0).toISOString(), "blocked");
    // Leave a failing, due account in the queue across both a read and
    // another user's write. Only the maintenance worker may retry it.
    const listing = await auth.handler(
      new Request(`${issuer}/scim/v2/Users`, {
        headers: { Authorization: `Bearer ${scimToken}` },
      })
    );
    expect(listing.status).toBe(200);
    expect(blockedReads).toBe(1);
    await provision(
      `Users/${user.id}`,
      {
        schemas: ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
        Operations: [{ op: "replace", path: "active", value: true }],
      },
      "PATCH"
    );
    expect(blockedReads).toBe(1);
    await expect(replica.maintain()).rejects.toThrow("maintenance pending");
    expect(blockedReads).toBe(2);
    await replay(true);
    await enterprise.flush(account);
    member = false;
    await expect(grant()).rejects.toThrow();
    member = true;
    await provision(
      `Users/${user.id}`,
      {
        schemas: ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
        Operations: [{ op: "replace", path: "active", value: false }],
      },
      "PATCH"
    );
    expect(changes).toContain("deactivate_user");
    await expect(grant()).rejects.toThrow();

    // Once deletion commits, a new worker can deliver the disable even if
    // the original request lost access to Antfly after committing.
    await replay(true);
    await enterprise.flush(account);
    await ctx.internalAdapter.createSession(account);
    unavailable = true;
    await ctx.internalAdapter.deleteUser(account);
    expect(await ctx.internalAdapter.findUserById(account)).toBeNull();
    unavailable = false;
    const afterDelete = changes.length;
    await replica.flush(account);
    expect(changes.slice(afterDelete).filter((op) => op === "deactivate_user")).toHaveLength(1);
    expect(changes.slice(afterDelete)).not.toContain("revoke_credentials");
  } finally {
    database.close();
  }
}, 30000);

const storageModes = [
  { secondary: false, preserve: false },
  { secondary: true, preserve: false },
  { secondary: true, preserve: true },
];

async function sessionFixture(
  { secondary, preserve }: (typeof storageModes)[number],
  oauth = false,
  order: "policy-first" | "provider-first" | "bridge-first" = "policy-first"
) {
  const database = new DatabaseSync(":memory:");
  const cache = new Map<string, string>();
  onTestFinished(() => database.close());
  const state = {
    unavailable: false,
    nativeReads: 0,
    rejectRevoke: false,
    revokeRequests: 0,
    blockAccount: false,
    onRead: undefined as ((key: string) => Promise<void>) | undefined,
    pauseResponse: undefined as (() => Promise<void>) | undefined,
    pluginVeto: "",
    userVeto: "",
    before: [] as string[],
    ended: [] as string[],
    cacheGets: 0,
    indexUnavailable: false,
    lookupUnavailable: false,
    onBefore: undefined as (() => Promise<void>) | undefined,
    beforeCreate: undefined as (() => Promise<void>) | undefined,
    onCreate: undefined as ((token: string) => void) | undefined,
    onAfter: undefined as ((token: string) => void | Promise<void>) | undefined,
    onDelete: undefined as ((key: string) => void) | undefined,
    onSet: undefined as ((key: string) => Promise<void>) | undefined,
  };
  let generation = 1;
  const revoked: string[] = [];
  const disabled: string[] = [];
  const owners = new Map<string, string>();
  const makeBridge = () =>
    antflyEnterprise({
      origin: "https://native.example",
      directory,
      issuer,
      audience,
      organizationId: "org",
      scope: "database",
      isMember: async () => true,
      sessionToken: secret(),
      scim: { token: secret(), connectionId: "directory", groups: { engineering: [role] } },
      fetch: async (input, init) => {
        if (state.unavailable) return Response.json({}, { status: 503 });
        const req = new Request(input, init);
        const url = new URL(req.url);
        const body =
          req.method === "POST"
            ? ((await req.json()) as { subject: string; change: { op: string; id: string } })
            : undefined;
        if (body?.change) {
          if (body.change.op === "deactivate_user") disabled.push(body.change.id);
          else if (body.change.op === "revoke_credentials") {
            state.revokeRequests++;
            if (state.rejectRevoke) return Response.json({}, { status: 503 });
            revoked.push(body.change.id);
          } else expect(body.change.op).toBe("replace_roles");
          const revision = String(++generation);
          await state.pauseResponse?.();
          return Response.json({ revision, id: body.change.id });
        }
        state.nativeReads++;
        const subject = url.searchParams.get("value") ?? body?.subject ?? "";
        const user = { id: owners.get(subject), identity: { issuer, subject }, active: true };
        return Response.json(
          body
            ? {
                user,
                credential_generation: String(generation),
                directory_revision: String(generation),
              }
            : { revision: String(generation), items: [user] }
        );
      },
    });
  const bridge = makeBridge();
  const options = {
    database,
    secret: secret(),
    baseURL: issuer,
    plugins: [
      ...(order === "bridge-first" ? [bridge.plugin] : []),
      {
        id: "session-policy",
        init: () => ({
          options: {
            databaseHooks: {
              session: {
                delete: {
                  before: async ({ token }: { token: string }) => {
                    state.before.push(token);
                    if (token === state.pluginVeto) return false as const;
                  },
                },
              },
            },
          },
        }),
      },
      ...(order === "policy-first" ? [bridge.plugin] : []),
      ...(oauth
        ? [
            jwt({
              jwks: { keyPairConfig: { alg: "RS256" } },
              jwt: { issuer, audience, expirationTime: "5m" },
            }),
            oauthProvider({
              loginPage: "/login",
              consentPage: "/consent",
              resources: [audience],
              scopes: ["database"],
              accessTokenExpiresIn: 300,
              customAccessTokenClaims: bridge.customAccessTokenClaims,
            }),
          ]
        : []),
      ...(order === "provider-first" ? [bridge.plugin] : []),
      testUtils(),
    ],
    databaseHooks: {
      user: { delete: { before: async () => (state.blockAccount ? (false as const) : undefined) } },
      session: {
        create: {
          before: async () => state.beforeCreate?.(),
          after: async ({ token }: { token: string }) => state.onCreate?.(token),
        },
        delete: {
          before: async ({ token }: { token: string }) => {
            await state.onBefore?.();
            if (token === state.userVeto) return false as const;
          },
          after: async ({ token }: { token: string }) => {
            state.ended.push(token);
            await state.onAfter?.(token);
          },
        },
      },
    },
    ...(secondary
      ? {
          secondaryStorage: {
            get: async (key: string) => {
              state.cacheGets++;
              await state.onRead?.(key);
              if (state.lookupUnavailable) throw new Error("cache lookup unavailable");
              if (state.indexUnavailable && key.startsWith("active-sessions-"))
                throw new Error("secondary storage down");
              return cache.get(key) ?? null;
            },
            getAndDelete: (key: string) => {
              const value = cache.get(key);
              cache.delete(key);
              return value ?? null;
            },
            increment: (key: string) => {
              const value = Number(cache.get(key) ?? 0) + 1;
              cache.set(key, String(value));
              return value;
            },
            set: async (key: string, value: string) => {
              await state.onSet?.(key);
              if (state.indexUnavailable && key.startsWith("active-sessions-"))
                throw new Error("secondary storage down");
              cache.set(key, value);
            },
            delete: async (key: string) => {
              if (state.indexUnavailable && key.startsWith("active-sessions-"))
                throw new Error("secondary storage down");
              await state.onDelete?.(key);
              cache.delete(key);
            },
          },
          session: { storeSessionInDatabase: true, preserveSessionInDatabase: preserve },
        }
      : {}),
  };
  await (await getMigrations(options)).runMigrations();
  if (order === "bridge-first" && options.secondaryStorage) Object.freeze(options.secondaryStorage);
  const auth = betterAuth(options);
  const ctx = await auth.$context;
  const api = ctx.internalAdapter;
  async function provision(name: string) {
    const user = await api.createUser(
      {
        name,
        email: `${name}@example.test`,
        emailVerified: true,
      },
      { method: "admin" }
    );
    owners.set(user.id, randomBytes(16).toString("hex"));
    return user.id;
  }
  const first = await provision("first");

  return {
    database,
    cache,
    state,
    owners,
    revoked,
    disabled,
    makeBridge,
    bridge,
    auth,
    ctx,
    api,
    first,
    provision,
    options,
  };
}

it.each(
  storageModes
)("runs account-wide hooks through the last page with secondary=$secondary preserve=$preserve", async (mode) => {
  const { auth, ctx, api, state, first, cache, database, revoked } = await sessionFixture(mode);
  const headers = await ctx.test.getAuthHeaders({ userId: first });
  const password = secret();
  await auth.api.setPassword({ headers, body: { newPassword: password } });
  for (let i = 0; i < 130; i++) await api.createSession(first);
  const rows = database
    .prepare(
      mode.preserve
        ? "SELECT token FROM session ORDER BY expiresAt,id"
        : "SELECT token FROM session ORDER BY id"
    )
    .all()
    .map((row) => String(row.token));
  expect(rows).toHaveLength(131);
  state.pluginVeto = rows[118] ?? "";
  state.userVeto = rows[127] ?? "";
  const vetoes = [state.pluginVeto, state.userVeto];
  const selected = rows.filter((token) => !vetoes.includes(token));
  const deletes: string[] = [];
  state.onDelete = (key) => deletes.push(key);
  await expect(
    runWithTransaction(ctx.adapter, async () => {
      await api.deleteUserSessions(first);
      expect(state.ended).toEqual([]);
      expect(deletes).toEqual([]);
      throw new Error("cancel");
    })
  ).rejects.toThrow("cancel");
  expect(revoked).toHaveLength(0);
  state.before.length = 0;
  await auth.api.changePassword({
    headers,
    body: { currentPassword: password, newPassword: secret(), revokeOtherSessions: true },
  });
  expect(state.before).toEqual(rows);
  expect(state.ended).toEqual(selected);
  expect(revoked).toHaveLength(1);
  if (mode.secondary) {
    expect(deletes.sort()).toEqual([...selected].sort());
    expect(vetoes.every((token) => cache.has(token))).toBe(true);
  }
  state.before.length = state.ended.length = 0;
  state.pluginVeto = state.userVeto = "";
  const current = await ctx.test.getAuthHeaders({ userId: first });
  for (let i = 0; i < 110; i++) await api.createSession(first);
  await auth.api.revokeSessions({ headers: current });
  expect(state.before).toHaveLength(114);
  expect(state.ended).toEqual(state.before);
  expect(revoked).toHaveLength(2);
}, 30000);

it.each([
  false,
  true,
])("evicts each committed key once for direct, transactional and multi-user logout with preserve=%s", async (preserve) => {
  const { api, first, provision, cache, ctx, state, revoked } = await sessionFixture({
    secondary: true,
    preserve,
  });
  const second = await provision("second");
  const deletes: string[] = [];
  state.onDelete = (key) => deletes.push(key);
  for (const operation of ["direct", "transaction", "tokens"]) {
    const tokens = [];
    for (let i = 0; i < 131; i++) tokens.push((await api.createSession(first)).token);
    const expected = [...tokens, `active-sessions-${first}`];
    deletes.length = state.ended.length = state.before.length = 0;
    if (operation === "tokens") {
      const other = await api.createSession(second);
      expected.push(other.token, `active-sessions-${second}`);
      tokens.push(other.token);
      await api.deleteSessions([...tokens, other.token]);
    } else if (operation === "direct") await api.deleteUserSessions(first);
    else
      await runWithTransaction(ctx.adapter, async () => {
        await api.deleteUserSessions(first);
        expect(deletes).toEqual([]);
      });
    expect(state.before.sort()).toEqual(tokens.sort());
    expect(state.ended.sort()).toEqual(tokens);
    expect(deletes.sort()).toEqual(expected.sort());
    expect(expected.some((key) => cache.has(key))).toBe(false);
  }
  expect(revoked).toHaveLength(4);
}, 30000);

it.each([
  false,
  true,
])("evicts committed sessions before logout callbacks with preserve=%s", async (preserve) => {
  const { api, ctx, first, state, cache } = await sessionFixture({ secondary: true, preserve });
  const observations: boolean[] = [];
  const pending: string[] = [];
  state.onAfter = async (token) => {
    observations.push(cache.has(token) || !!(await api.findSession(token)));
  };
  for (let i = 0; i < 2; i++) pending.push((await api.createSession(first)).token);
  await runWithTransaction(ctx.adapter, async () => {
    for (const token of pending) await api.deleteSession(token);
    expect(observations).toEqual([]);
    expect(pending.every((token) => cache.has(token))).toBe(true);
  });
  expect(observations).toEqual([false, false]);
  const final = await api.createSession(first);
  await api.deleteUser(first);
  expect(state.ended).toContain(final.token);
  expect(observations).toEqual([false, false, false]);
});

it.each(
  storageModes
)("combines logout and account removal with secondary=$secondary preserve=$preserve", async (mode) => {
  const { ctx, api, first, provision, owners, revoked, disabled, state, database, bridge } =
    await sessionFixture(mode);
  const other = await provision("ambient");
  await api.createSession(first);
  const session = await api.createSession(other);
  state.rejectRevoke = true;
  await api.deleteUser(first);
  await runWithTransaction(ctx.adapter, async () => {
    await api.deleteSession(session.token);
    await api.deleteUser(other);
  });
  expect(state.revokeRequests).toBe(0);
  expect(revoked).toEqual([]);
  expect(disabled).toEqual([owners.get(first), owners.get(other)]);
  expect(
    database
      .prepare("SELECT id FROM antflyIdentityProjection WHERE pending OR source='revoke'")
      .all()
  ).toEqual([]);
  expect(await bridge.flush()).toBe(0);
});

it("uses the committed SCIM disable for a logout within the provisioning transaction", async () => {
  const { ctx, first, api, bridge, disabled, owners, state } = await sessionFixture({
    secondary: true,
    preserve: true,
  });
  const { token } = await api.createSession(first);
  state.rejectRevoke = true;
  await runWithTransaction(ctx.adapter, async () => {
    const tx = await getCurrentAdapter(ctx.adapter);
    await api.deleteSession(token);
    await bridge.scim.projection.reconcileUser(
      {
        provisioningDomainId: "org",
        userId: first,
        active: false,
        sources: [{ connectionId: "directory" }],
        grants: [],
      },
      { database: tx }
    );
  });
  expect(state.revokeRequests).toBe(0);
  expect(disabled).toEqual([owners.get(first)]);
  expect(await bridge.flush(first)).toBe(0);
});

it("retains logout when a user hook vetoes account deletion and preserves independent pending work", async () => {
  const { api, first, owners, revoked, disabled, state, database, bridge } = await sessionFixture({
    secondary: true,
    preserve: true,
  });
  const { token } = await api.createSession(first);
  state.blockAccount = true;
  state.rejectRevoke = true;
  await api.deleteUser(first);
  expect(await api.findUserById(first)).toBeTruthy();
  expect(await api.findSession(token)).toBeNull();
  expect(state.revokeRequests).toBe(1);
  expect(disabled).toEqual([]);
  const pending = () =>
    database
      .prepare(
        "SELECT version,expectedGeneration FROM antflyIdentityProjection WHERE source='revoke' AND pending"
      )
      .get();
  const earlier = pending();
  expect(earlier?.expectedGeneration).toBe("1");
  state.blockAccount = false;
  await api.deleteUser(first);
  expect(pending()).toEqual(earlier);
  state.rejectRevoke = false;
  expect(await bridge.flush(first)).toBe(2);
  expect(revoked).toEqual([owners.get(first)]);
  expect(disabled).toEqual([owners.get(first)]);
});

it("supports explicit credential cleanup and account deletion without OAuth tables", async () => {
  const { api, first, provision, bridge, revoked, disabled, state, owners } = await sessionFixture({
    secondary: false,
    preserve: false,
  });
  const session = await api.createSession(first);
  await bridge.revoke(first);
  expect(await api.findSession(session.token)).toBeNull();
  expect(revoked).toEqual([owners.get(first)]);
  const second = await provision("offboarding");
  const next = await api.createSession(second);
  await bridge.deactivate(second);
  expect(await api.findSession(next.token)).toBeNull();
  expect(disabled).toEqual([owners.get(second)]);
  for (let i = 0; i < 106; i++) await api.createSession(first);
  state.userVeto = (await api.createSession(first)).token;
  await expect(api.deleteUser(first)).rejects.toThrow("session policy");
  expect(state.ended).toEqual([]);
  expect(await api.findUserById(first)).toBeTruthy();
  state.userVeto = "";
  await api.deleteUser(first);
  expect(await api.findUserById(first)).toBeNull();
  expect(state.ended).toHaveLength(107);
  expect(disabled).toEqual([owners.get(second), owners.get(first)]);
});

it.each([
  "revoke",
  "deactivate",
  "scim",
] as const)("evicts persisted and cache-only sessions on %s", async (operation) => {
  const { api, bridge, ctx, first, cache, database, state, revoked, disabled } =
    await sessionFixture({
      secondary: true,
      preserve: true,
    });
  const index = `active-sessions-${first}`;
  const orphan = await api.createSession(first);
  database.prepare("DELETE FROM session WHERE id=?").run(orphan.id);
  const tokens = [orphan.token];
  for (let i = 0; i < 257; i++) tokens.push((await api.createSession(first)).token);
  // Keep only the orphan in the index. The rest must come from both DB pages.
  const partial = JSON.parse(cache.get(index) ?? "[]").slice(0, 1);
  // Malformed neighbors cannot hide a valid orphan on logout.
  if (operation === "deactivate") partial.unshift(null);
  cache.set(index, JSON.stringify(partial));
  const jobs = () => database.prepare("SELECT id FROM antflySessionCleanup").all();
  const clear = async () => {
    if (operation !== "scim") return bridge[operation](first);
    await ctx.adapter.transaction(async (tx) => {
      await bridge.scim.projection.reconcileUser(
        {
          provisioningDomainId: "org",
          userId: first,
          active: false,
          sources: [{ connectionId: "directory" }],
          grants: [],
        },
        { database: tx }
      );
      expect(cache.size).toBe(tokens.length + 1);
    });
    await bridge.flush(first);
  };
  database.exec(
    "CREATE TRIGGER cancel_cleanup BEFORE INSERT ON antflySessionCleanup BEGIN SELECT RAISE(ABORT,'cancelled'); END"
  );
  await expect(clear()).rejects.toThrow();
  expect(database.prepare("SELECT id FROM session").all()).toHaveLength(257);
  expect(jobs()).toHaveLength(0);
  expect(cache.size).toBe(tokens.length + 1);
  expect([...revoked, ...disabled]).toHaveLength(0);
  database.exec("DROP TRIGGER cancel_cleanup");
  const deletes: string[] = [];
  state.onDelete = (key) => deletes.push(key);
  await clear();
  expect(deletes.sort()).toEqual([...tokens, index].sort());
  expect(database.prepare("SELECT id FROM session").all()).toHaveLength(0);
  expect(cache.size).toBe(0);
  expect(jobs()).toHaveLength(0);
  expect(revoked).toHaveLength(operation === "revoke" ? 1 : 0);
  expect(disabled).toHaveLength(operation === "revoke" ? 0 : 1);
}, 30000);

it("keeps unresolved token cleanup durable through lookup, delete and index failures", async () => {
  const { api, ctx, first, bridge, cache, database, state, revoked } = await sessionFixture({
    secondary: true,
    preserve: false,
  });
  const { token } = await api.createSession(first);
  const index = `active-sessions-${first}`;
  database.exec("DELETE FROM session");
  const jobs = () => database.prepare("SELECT payload FROM antflySessionCleanup").all();
  const due = () =>
    database.exec("UPDATE antflySessionCleanup SET nextAttempt='1970-01-01T00:00:00.000Z'");
  state.lookupUnavailable = true;
  await expect(
    runWithTransaction(ctx.adapter, async () => {
      await api.deleteSession(token);
      // The transaction collects keys and persists batches just before commit.
      expect(jobs()).toHaveLength(0);
      expect(cache.has(token)).toBe(true);
      throw new Error("rollback");
    })
  ).rejects.toThrow("rollback");
  expect(jobs()).toHaveLength(0);
  await api.deleteSession(token);
  expect(jobs()).toHaveLength(1);
  expect(String(jobs()[0]?.payload)).not.toContain(token);
  state.lookupUnavailable = false;
  let calls = 0;
  state.onDelete = (key) => {
    if (key === token && ++calls === 1) throw new Error("token delete failed");
  };
  await expect(bridge.maintain()).rejects.toThrow("maintenance pending");
  expect(cache.has(token)).toBe(true);
  expect(jobs()).toHaveLength(1);
  due();
  state.indexUnavailable = true;
  await expect(bridge.maintain()).rejects.toThrow("maintenance pending");
  expect(cache.has(token)).toBe(false);
  expect(cache.has(index)).toBe(true);
  expect(jobs()).toHaveLength(1);
  due();
  state.indexUnavailable = false;
  await bridge.maintain();
  expect(calls).toBe(2);
  expect(cache.size).toBe(0);
  expect(jobs()).toHaveLength(0);
  expect(revoked).toHaveLength(0);
});

it.each([false, true])("skips only cancelled deferred mirrors with raw delete=%s", async (raw) => {
  const { ctx, api, first, cache, state, database, revoked } = await sessionFixture({
    secondary: true,
    preserve: false,
  });
  const index = `active-sessions-${first}`;
  const create = () =>
    api.createSession(first, undefined, undefined, undefined, {
      deferSecondaryStorageWrites: true,
    });
  const writes: string[] = [];
  const set = cache.set.bind(cache);
  cache.set = (key, value) => {
    writes.push(key);
    return set(key, value);
  };
  const callbacks: string[] = [];
  state.beforeCreate = () =>
    queueAfterTransactionHook(async () => {
      callbacks.push("before");
    });
  state.onCreate = (token) => {
    callbacks.push(token);
  };
  state.onAfter = (token) => {
    callbacks.push(cache.has(token) ? "stale" : "ended");
  };
  const jobs = () => database.prepare("SELECT id FROM antflySessionCleanup").all();
  await expect(
    runWithTransaction(ctx.adapter, async () => {
      const session = await create();
      await api.deleteSession(session.token);
      throw new Error("abort");
    })
  ).rejects.toThrow("abort");
  expect(callbacks).toEqual([]);
  expect(writes).toEqual([]);
  expect(jobs()).toEqual([]);
  expect(revoked).toEqual([]);

  const [removed, kept] = await runWithTransaction(ctx.adapter, async () => {
    const ended = await create();
    const survivor = await create();
    if (raw) {
      const tx = await getCurrentAdapter(ctx.adapter);
      await tx.delete({ model: "session", where: [{ field: "id", value: ended.id }] });
    } else {
      state.pluginVeto = survivor.token;
      await api.deleteSessions([ended.token, survivor.token]);
    }
    expect(cache.size).toBe(0);
    return [ended.token, survivor.token] as const;
  });
  expect(writes).toEqual([index, kept]);
  expect(cache.has(removed)).toBe(false);
  expect(JSON.parse(cache.get(index) ?? "[]")).toEqual([expect.objectContaining({ token: kept })]);
  expect(callbacks).toEqual(["before", removed, "before", kept, ...(raw ? [] : ["ended"])]);
  expect(database.prepare("SELECT token FROM session").all()).toEqual([{ token: kept }]);
  expect(jobs()).toEqual([]);
  expect(revoked).toHaveLength(1);
});

it("does not republish a deferred session while its eviction awaits retry", async () => {
  const { ctx, api, first, cache, state, database, bridge } = await sessionFixture({
    secondary: true,
    preserve: false,
  });
  state.onDelete = () => {
    throw new Error("cache unavailable");
  };
  await runWithTransaction(ctx.adapter, async () => {
    const session = await api.createSession(first, undefined, undefined, undefined, {
      deferSecondaryStorageWrites: true,
    });
    await api.deleteSession(session.token);
  });
  const jobs = () => database.prepare("SELECT id FROM antflySessionCleanup").all();
  expect(cache.size).toBe(0);
  expect(jobs()).toHaveLength(1);
  state.onDelete = undefined;
  await bridge.maintain();
  expect(jobs()).toHaveLength(0);
  expect(cache.size).toBe(0);
});

it.each([true, false])("batches logout writes across owners with preserve=%s", async (preserve) => {
  const { database, api, provision, state, revoked, cache, owners } = await sessionFixture({
    secondary: true,
    preserve,
  });
  const tokens: string[] = [];
  const expected: string[] = [];
  for (let i = 0; i < 101; i++) {
    const owner = await provision(`batch${i}`);
    const { token } = await api.createSession(owner);
    tokens.push(token);
    if (!i) state.pluginVeto = token;
    else expected.push(owners.get(owner) ?? "");
  }
  const prepare = database.prepare.bind(database);
  let writes = 0;
  database.prepare = (sql) => {
    if (/^(update|delete from) "session"/i.test(sql)) writes++;
    return prepare(sql);
  };
  await api.deleteSessions(tokens);
  expect(writes).toBe(2);
  expect(state.ended.sort()).toEqual(tokens.slice(1).sort());
  expect(revoked.sort()).toEqual(expected.sort());
  expect(cache.size).toBe(2);
  expect(cache.has(state.pluginVeto)).toBe(true);
}, 30000);

it("rolls a mixed logout back if an expired row is renewed during selection", async () => {
  const { api, first, provision, ctx, state, database, cache, revoked } = await sessionFixture({
    secondary: true,
    preserve: false,
  });
  const old = await api.createSession(first);
  const live = await api.createSession(await provision("renewal"));
  database
    .prepare("UPDATE session SET expiresAt=? WHERE id=?")
    .run(new Date(Date.now() - 60000).toISOString(), old.id);
  state.onBefore = async () => {
    const tx = await getCurrentAdapter(ctx.adapter);
    await tx.update({
      model: "session",
      where: [{ field: "id", value: old.id }],
      update: { expiresAt: new Date(Date.now() + 600000) },
    });
  };
  await expect(api.deleteSessions([old.token, live.token])).rejects.toThrow("selection changed");
  expect(database.prepare("SELECT token FROM session").all()).toHaveLength(2);
  expect(database.prepare("SELECT id FROM antflySessionCleanup").all()).toHaveLength(0);
  expect(cache.has(old.token)).toBe(true);
  expect(cache.has(live.token)).toBe(true);
  expect(state.ended).toEqual([]);
  expect(revoked).toEqual([]);
});

it("shares the cache concurrency budget across owners on logout and retry", async () => {
  const { api, provision, cache, database, state, bridge } = await sessionFixture({
    secondary: true,
    preserve: false,
  });
  const tokens: string[] = [];
  for (let i = 0; i < 72; i++) {
    const owner = await provision(`fanout${i}`);
    for (let j = 0; j < 2; j++) tokens.push((await api.createSession(owner)).token);
  }
  let active = 0,
    peak = 0,
    offline = true;
  state.onDelete = async (key) => {
    if (key.startsWith("active-sessions-")) return;
    peak = Math.max(peak, ++active);
    await Promise.resolve();
    active--;
    if (offline) throw new Error("unavailable");
  };
  await api.deleteSessions(tokens);
  expect(peak).toBe(64);
  expect(database.prepare("SELECT id FROM antflySessionCleanup").all()).toHaveLength(1);
  peak = state.cacheGets = 0;
  offline = false;
  await bridge.maintain();
  expect(peak).toBe(64);
  expect(state.cacheGets).toBe(0); // Rebuild from authoritative live rows.
  expect(cache.size).toBe(0);
}, 30000);

it("retires successful pages immediately and retries just one failed key", async () => {
  const { api, first, cache, database, state, bridge } = await sessionFixture({
    secondary: true,
    preserve: false,
  });
  const tokens: string[] = [];
  for (let i = 0; i < 513; i++) tokens.push((await api.createSession(first)).token);
  const attempts: string[] = [];
  const failed = tokens[310];
  const jobs = () => database.prepare("SELECT payload FROM antflySessionCleanup").all();
  state.onDelete = (key) => {
    attempts.push(key);
    if (key === failed) throw new Error("one key unavailable");
  };
  await api.deleteUserSessions(first);
  expect(jobs()).toHaveLength(1);
  expect(attempts).toHaveLength(513);
  expect(cache.size).toBe(2);
  attempts.length = 0;
  await expect(bridge.maintain()).rejects.toThrow("maintenance pending");
  expect(attempts).toEqual([failed]);
  state.onDelete = undefined;
  database.exec("UPDATE antflySessionCleanup SET nextAttempt='1970-01-01T00:00:00.000Z'");
  await bridge.maintain();
  expect(jobs()).toHaveLength(0);
  expect(cache.size).toBe(0);
}, 30000);

it("rejects an OAuth provider that already installed its own grant writes", async () => {
  await expect(
    sessionFixture({ secondary: false, preserve: false }, true, "provider-first")
  ).rejects.toThrow("Register bridge.plugin before oauthProvider()");
});

it.each([
  "missing",
  "incomplete",
  "unavailable",
])("finds preserved sessions with a %s cache index", async (mode) => {
  const { auth, ctx, api, state, first, cache, database, revoked, bridge } = await sessionFixture(
    {
      secondary: true,
      preserve: true,
    },
    true
  );
  const headers = await ctx.test.getAuthHeaders({ userId: first });
  const index = `active-sessions-${first}`;
  const others: string[] = [];
  for (let i = 0; i < 6; i++) others.push((await api.createSession(first)).token);
  const references = JSON.parse(cache.get(index) ?? "[]");
  expect(references).toHaveLength(7);
  if (mode === "missing") cache.delete(index);
  if (mode === "incomplete") cache.set(index, JSON.stringify(references.slice(0, 3)));
  state.indexUnavailable = mode === "unavailable";
  expect((await auth.api.revokeOtherSessions({ headers })).status).toBe(true);
  expect(state.before.sort()).toEqual(others.sort());
  expect(state.ended.sort()).toEqual(others);
  expect(revoked).toHaveLength(1);
  expect(others.some((token) => cache.has(token))).toBe(false);
  const rows = await ctx.adapter.findMany<{ expiresAt: Date }>({ model: "session" });
  expect(rows).toHaveLength(7);
  expect(rows.filter((row) => row.expiresAt > new Date())).toHaveLength(1);
  if (state.indexUnavailable) {
    const jobs = () => database.prepare("SELECT id FROM antflySessionCleanup").all();
    expect(jobs()).toHaveLength(1);
    state.indexUnavailable = false;
    await bridge.maintain();
    expect(jobs()).toHaveLength(0);
    expect(JSON.parse(cache.get(index) ?? "[]")).toHaveLength(1);
  }
  expect(await auth.api.getSession({ headers })).toBeTruthy();
});

it.each([
  "single",
  "owner",
  "expire",
])("captures raw %s adapter eviction inside runWithTransaction", async (operation) => {
  const { api, ctx, first, state, cache, database, bridge, revoked } = await sessionFixture({
    secondary: true,
    preserve: true,
  });
  const tokens: string[] = [];
  for (let i = 0; i < (operation === "single" ? 1 : 7); i++)
    tokens.push((await api.createSession(first)).token);
  const jobs = () => database.prepare("SELECT id FROM antflySessionCleanup").all();
  const remove = async (cancel: boolean) =>
    runWithTransaction(ctx.adapter, async () => {
      const tx = await getCurrentAdapter(ctx.adapter);
      const target = { model: "session", where: [{ field: "userId", value: first }] };
      if (operation === "single") await tx.delete(target);
      else if (operation === "owner") await tx.deleteMany(target);
      else
        await tx.updateMany({
          model: "session",
          where: [...target.where, { field: "expiresAt", operator: "gt", value: new Date() }],
          update: { expiresAt: new Date() },
        });
      expect(tokens.every((token) => cache.has(token))).toBe(true);
      if (cancel) throw new Error("cancel");
    });
  await expect(remove(true)).rejects.toThrow("cancel");
  expect(jobs()).toHaveLength(0);
  expect(revoked).toHaveLength(0);
  state.onDelete = (key) => {
    if (key === tokens[0]) throw new Error("cache unavailable");
  };
  await remove(false);
  expect(jobs()).toHaveLength(1);
  expect(tokens.filter((token) => cache.has(token))).toEqual([tokens[0]]);
  state.onDelete = undefined;
  await bridge.maintain();
  expect(jobs()).toHaveLength(0);
  expect(tokens.some((token) => cache.has(token))).toBe(false);
  expect(cache.has(`active-sessions-${first}`)).toBe(false);
  expect(revoked).toHaveLength(1);
});

it.each([
  { action: "deleteUser", order: "policy-first" },
  { action: "deleteUser", order: "bridge-first" },
  { action: "deleteUserSessions", order: "policy-first" },
] as const)("uses bounded cache eviction for $action with $order and index failures", async ({
  action,
  order,
}) => {
  const { api, ctx, first, state, cache, bridge, database } = await sessionFixture(
    {
      secondary: true,
      preserve: false,
    },
    false,
    order
  );
  let concurrent = 0,
    peak = 0;
  const keys: string[] = [];
  const tokens: string[] = [];
  for (let i = 0; i < 132; i++) tokens.push((await api.createSession(first)).token);
  state.onDelete = async (key) => {
    keys.push(key);
    peak = Math.max(peak, ++concurrent);
    await Promise.resolve();
    concurrent--;
  };
  // First verify the healthy path with a populated index, including
  // account deletion's own hooks. A second account exercises the outage.
  await api[action](first);
  expect(keys.sort()).toEqual([...tokens, `active-sessions-${first}`].sort());
  expect(peak).toBe(64);
  expect(state.ended).toHaveLength(tokens.length);
  const other = await api.createUser(
    { name: "other", email: "next@example.test", emailVerified: true },
    { method: "admin" }
  );
  const session = await api.createSession(other.id);
  state.indexUnavailable = true;
  await api[action](other.id);
  expect(cache.has(session.token)).toBe(false);
  expect(database.prepare("SELECT id FROM antflySessionCleanup").all()).toHaveLength(1);
  state.indexUnavailable = false;
  await bridge.maintain();
  expect(database.prepare("SELECT id FROM antflySessionCleanup").all()).toHaveLength(0);
  expect(cache.has(`active-sessions-${other.id}`)).toBe(false);
  expect(await ctx.adapter.findMany({ model: "session" })).toHaveLength(0);
}, 30000);

it("continues committed hooks and account cleanup when an application callback fails", async () => {
  const { ctx, api, state, cache, first, disabled, owners } = await sessionFixture({
    secondary: true,
    preserve: true,
  });
  const tokens = [];
  for (let i = 0; i < 10; i++) tokens.push((await api.createSession(first)).token);
  state.onAfter = () => {
    state.onAfter = undefined;
    throw new Error("application callback failed");
  };
  const deleted: string[] = [];
  state.onDelete = (key) => deleted.push(key);
  await runWithTransaction(ctx.adapter, async () => {
    await api.deleteUser(first);
    expect(state.ended).toEqual([]);
    expect(deleted).toEqual([]);
  });
  expect(state.ended.sort()).toEqual(tokens.sort());
  expect(tokens.some((token) => cache.has(token))).toBe(false);
  expect(deleted.sort()).toEqual([...tokens, `active-sessions-${first}`].sort());
  expect(disabled).toEqual([owners.get(first)]);
});

it.each([
  false,
  true,
])("replays committed cache cleanup from encrypted jobs with preserve=%s", async (preserve) => {
  const { ctx, api, state, cache, first, bridge, database, revoked } = await sessionFixture({
    secondary: true,
    preserve,
  });
  const { token } = await api.createSession(first);
  const select = database.prepare("SELECT payload FROM antflySessionCleanup");
  await expect(
    runWithTransaction(ctx.adapter, async () => {
      await api.deleteSession(token);
      expect(select.all()).toHaveLength(0);
      expect(cache.has(token)).toBe(true);
      throw new Error("rollback");
    })
  ).rejects.toThrow("rollback");
  expect(select.all()).toHaveLength(0);
  expect(cache.has(token)).toBe(true);
  state.onDelete = (key) => {
    if (key === token) throw new Error("unavailable");
  };
  await api.deleteSession(token);
  expect(select.all()).toHaveLength(1);
  expect(String(select.get()?.payload)).not.toContain(token);
  expect(cache.has(token)).toBe(true);
  const fresh = await api.createSession(first);
  await expect(bridge.maintain()).rejects.toThrow("maintenance pending");
  expect(database.prepare("SELECT attempts FROM antflySessionCleanup").get()?.attempts).toBe(1);
  database.exec("UPDATE antflySessionCleanup SET nextAttempt = '1970-01-01T00:00:00.000Z'");
  state.onDelete = undefined;
  await bridge.maintain();
  expect(select.all()).toHaveLength(0);
  expect(cache.has(token)).toBe(false);
  expect(cache.has(fresh.token)).toBe(true);
  expect(JSON.parse(cache.get(`active-sessions-${first}`) ?? "[]")).toEqual([
    expect.objectContaining({ token: fresh.token }),
  ]);
  expect(revoked).toHaveLength(1);
  expect(state.ended).toEqual([token]);
});

it("compacts the cache index once across retries and isolates a failed owner's jobs", async () => {
  const { api, first, provision, database, state, bridge, cache } = await sessionFixture({
    secondary: true,
    preserve: false,
  });
  const other = await provision("other");
  const tokens: string[] = [];
  for (let i = 0; i < 257; i++) tokens.push((await api.createSession(first)).token);
  const session = await api.createSession(other);
  state.onDelete = () => {
    throw new Error("cache unavailable");
  };
  await api.deleteUserSessions(first);
  await api.deleteSession(session.token);
  const jobs = () => database.prepare("SELECT count(*) AS n FROM antflySessionCleanup").get()?.n;
  expect(jobs()).toBe(3);
  state.onDelete = (token) => {
    if (token === session.token) throw new Error("cache shard unavailable");
  };
  state.cacheGets = 0;
  await expect(bridge.maintain()).rejects.toThrow("maintenance pending");
  // Neither a deferred deletion nor a complete rebuild needs an index read.
  expect(state.cacheGets).toBe(0);
  expect(jobs()).toBe(1);
  expect(tokens.some((token) => cache.has(token))).toBe(false);
  expect(cache.has(session.token)).toBe(true);
}, 30000);

it("removes expired database sessions on normal getSession without revoking live credentials", async () => {
  const { auth, ctx, first, database, revoked, state } = await sessionFixture({
    secondary: false,
    preserve: false,
  });
  const headers = await ctx.test.getAuthHeaders({ userId: first });
  // Simulate time passing independently of an explicit application logout.
  database
    .prepare("UPDATE session SET expiresAt = ? WHERE userId = ?")
    .run(Date.now() - 60000, first);
  expect(await auth.api.getSession({ headers })).toBeNull();
  expect(database.prepare("SELECT id FROM session").all()).toEqual([]);
  expect(state.before).toEqual([]);
  expect(state.ended).toEqual([]);
  expect(revoked).toEqual([]);
});

it.each(
  storageModes
)("cleans up expired rows once with secondary=$secondary preserve=$preserve", async (mode) => {
  const { api, first, database, revoked, state, cache } = await sessionFixture(mode);
  const { token } = await api.createSession(first);
  for (let i = 0; i < 103; i++) await api.createSession(first);
  // Simulate time passing independently of an explicit application logout.
  database
    .prepare("UPDATE session SET expiresAt = ? WHERE userId = ?")
    .run(Date.now() - 60000, first);
  const count = () => database.prepare("SELECT count(*) AS n FROM session").get()?.n;
  await api.deleteSession(token);
  expect(count()).toBe(mode.preserve ? 104 : 103);
  expect(cache.has(token)).toBe(false);
  await api.deleteUserSessions(first);
  expect(count()).toBe(mode.preserve ? 104 : 0);
  expect(state.before).toEqual([]);
  expect(state.ended).toEqual([]);
  expect(revoked).toEqual([]);
});

it.each([
  "delete",
  "deleteMany",
  "consumeOne",
] as const)("captures sessions before raw user %s and rolls back if staging fails", async (operation) => {
  const { ctx, api, first, provision, state, database, bridge, disabled, revoked, cache } =
    await sessionFixture({ secondary: true, preserve: false });
  const ids = operation === "deleteMany" ? [first, await provision("second")] : [first];
  const tokens: string[] = [];
  for (const id of ids) {
    for (let i = 0; i < 2; i++) tokens.push((await api.createSession(id)).token);
  }
  // One owner has no index. The other keys still have to come from the database.
  cache.delete(`active-sessions-${first}`);
  const remove = () =>
    ctx.adapter.transaction(async (tx) => {
      const target = { model: "user", where: [{ field: "id", value: first }] };
      if (operation === "deleteMany") {
        expect(
          await tx.deleteMany({
            model: "user",
            where: [{ field: "id", operator: "in", value: ids }],
          })
        ).toBe(ids.length);
      } else if (operation === "consumeOne") {
        expect((await tx.consumeOne<{ id: string }>(target))?.id).toBe(first);
      } else await tx.delete(target);
      expect(tokens.every((token) => cache.has(token))).toBe(true);
    });
  database.exec(
    "CREATE TRIGGER reject_batch BEFORE INSERT ON antflySessionCleanup BEGIN SELECT RAISE(ABORT,'cancelled'); END"
  );
  await expect(remove()).rejects.toThrow();
  database.exec("DROP TRIGGER reject_batch");
  expect(database.prepare("SELECT id FROM user").all()).toHaveLength(ids.length);
  expect(database.prepare("SELECT id FROM session").all()).toHaveLength(tokens.length);
  expect(disabled).toEqual([]);
  expect(tokens.every((token) => cache.has(token))).toBe(true);
  state.onDelete = (key) => {
    if (key === tokens[0]) throw new Error("cache unavailable");
  };
  await remove();
  expect(database.prepare("SELECT id FROM user").all()).toHaveLength(0);
  expect(database.prepare("SELECT id FROM session").all()).toHaveLength(0);
  expect(database.prepare("SELECT id FROM antflySessionCleanup").all()).toHaveLength(1);
  expect(disabled).toHaveLength(ids.length);
  expect(revoked).toEqual([]);
  state.onDelete = undefined;
  await bridge.maintain();
  expect(cache.size).toBe(0);
  expect(database.prepare("SELECT id FROM antflySessionCleanup").all()).toHaveLength(0);
});

it.each([
  "update",
  "updateMany",
  "incrementOne",
  "updateSession",
] as const)("captures live expiry through %s without relying on a filter", async (operation) => {
  const { ctx, api, first, cache, database, revoked } = await sessionFixture(
    { secondary: true, preserve: true },
    true
  );
  const session = await api.createSession(first);
  const kept = await api.createSession(first);
  database.exec(`INSERT INTO oauthClient (id,clientId,redirectUris) VALUES ('test','app','[]')`);
  database
    .prepare(`INSERT INTO oauthAccessToken (id,token,clientId,userId,sessionId,createdAt,expiresAt,scopes)
    VALUES ('grant',?,'app',?,?,datetime('now'),datetime('now','+1 hour'),'[]')`)
    .run(secret(), first, session.id);
  const end = async (cancel: boolean) =>
    runWithTransaction(ctx.adapter, async () => {
      const tx = await getCurrentAdapter(ctx.adapter);
      const update = { expiresAt: new Date(Date.now() - 60000), userAgent: "ended" };
      const input = { model: "session", where: [{ field: "id", value: session.id }], update };
      if (operation === "updateSession") await api.updateSession(session.token, update);
      else if (operation === "updateMany") expect(await tx.updateMany(input)).toBe(1);
      else if (operation === "incrementOne") {
        const changed = await tx.incrementOne<{ id: string }>({
          model: input.model,
          where: input.where,
          increment: {},
          set: update,
        });
        expect(changed?.id).toBe(session.id);
      } else expect((await tx.update<{ id: string }>(input))?.id).toBe(session.id);
      if (cancel) throw new Error("rollback");
    });
  const grant = () => database.prepare("SELECT revoked FROM oauthAccessToken").get()?.revoked;
  await expect(end(true)).rejects.toThrow("rollback");
  expect(grant()).toBeNull();
  expect(revoked).toEqual([]);
  expect(cache.has(session.token)).toBe(true);
  await end(false);
  expect(grant()).toBeTruthy();
  expect(
    database.prepare("SELECT userAgent FROM session WHERE id=?").get(session.id)?.userAgent
  ).toBe("ended");
  expect(cache.has(session.token)).toBe(false);
  expect(cache.has(kept.token)).toBe(true);
  expect(revoked).toHaveLength(1);
  await end(false);
  expect(revoked).toHaveLength(1);
});

it.each([
  "lt",
  "lte",
  "delete",
  "deleteMany",
] as const)("prunes expired sessions via %s without revoking a subsequent login", async (operation) => {
  const { ctx, api, first, cache, revoked } = await sessionFixture({
    secondary: true,
    preserve: true,
  });
  const prior = await api.createSession(first);
  await api.deleteSession(prior.token);
  const fresh = await api.createSession(first);
  const target = { model: "session", where: [{ field: "id", value: prior.id }] };
  if (operation === "delete") await ctx.adapter.delete(target);
  else if (operation === "deleteMany") expect(await ctx.adapter.deleteMany(target)).toBe(1);
  else {
    const expired = await ctx.adapter.findOne<{ expiresAt: Date }>(target);
    const cutoff = new Date((expired?.expiresAt.getTime() ?? 0) + Number(operation === "lt"));
    expect(
      await ctx.adapter.deleteMany({
        model: "session",
        where: [{ field: "expiresAt", operator: operation, value: cutoff }],
      })
    ).toBe(1);
  }
  expect(await ctx.adapter.findOne(target)).toBeNull();
  expect(cache.has(fresh.token)).toBe(true);
  expect(revoked).toHaveLength(1);
});

it("classifies live and expired owners across raw update pages", async () => {
  const { ctx, api, first, provision, owners, revoked, cache, database } = await sessionFixture({
    secondary: true,
    preserve: true,
  });
  const live = await api.createSession(first);
  const other = await provision("expired");
  const expired = await api.createSession(other);
  await api.deleteSession(expired.token);
  database
    .prepare(`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<512)
 INSERT INTO session(id,token,userId,expiresAt,createdAt,updatedAt)
 SELECT printf('%08d',i),printf('key%08d',i),userId,expiresAt,createdAt,updatedAt FROM n,session
 WHERE id=CASE WHEN i%2=0 THEN ? ELSE ? END`)
    .run(live.id, expired.id);
  expect(
    await ctx.adapter.updateMany({
      model: "session",
      where: [],
      update: { expiresAt: new Date(Date.now() - 10000), userAgent: "swept" },
    })
  ).toBe(514);
  expect(database.prepare("SELECT COUNT(*) n FROM session WHERE userAgent='swept'").get()?.n).toBe(
    514
  );
  expect(revoked).toEqual([owners.get(other), owners.get(first)]);
  expect(cache.size).toBe(0);
});

it("coalesces serial logout and raw deletes into one post-commit eviction batch", async () => {
  const { api, ctx, state, first, cache, database, revoked } = await sessionFixture({
    secondary: true,
    preserve: false,
  });
  const tokens: string[] = [];
  for (let i = 0; i < 64; i++) tokens.push((await api.createSession(first)).token);
  const prepare = database.prepare.bind(database);
  let jobs = 0,
    peak = 0,
    active = 0;
  database.prepare = (sql) => {
    if (/^insert into "antflySessionCleanup"/i.test(sql)) jobs++;
    return prepare(sql);
  };
  const deletes: string[] = [];
  state.cacheGets = 0;
  state.onDelete = async (key) => {
    if (key.startsWith("active-sessions-")) return;
    deletes.push(key);
    peak = Math.max(peak, ++active);
    await Promise.resolve();
    active--;
  };
  await runWithTransaction(ctx.adapter, async () => {
    const tx = await getCurrentAdapter(ctx.adapter);
    await tx.delete({ model: "session", where: [{ field: "token", value: tokens[0] ?? "" }] });
    // A duplicate token now has no physical row. Its owner was already captured.
    for (const token of tokens) await api.deleteSession(token);
    expect(deletes).toEqual([]);
  });
  expect(jobs).toBe(1);
  expect(peak).toBe(64);
  expect(state.cacheGets).toBe(1);
  expect(deletes.sort()).toEqual(tokens.sort());
  expect(cache.size).toBe(0);
  expect(revoked).toHaveLength(1);
  expect(state.ended).toHaveLength(tokens.length - 1);
});

it.each([
  64, 257,
])("batches cache snapshots, session selection and projection reads when deleting %i users", async (count) => {
  const { cache, api, ctx, first, provision, state, disabled, revoked, database } =
    await sessionFixture({ secondary: true, preserve: false });
  const ids = [first];
  for (let i = 1; i < count; i++) ids.push(await provision(`batch${i}`));
  for (const id of ids) await api.createSession(id);
  const other = await provision("excluded");
  const kept = await api.createSession(other);
  const prepare = database.prepare.bind(database);
  let staging = true,
    queries = 0,
    reads = 0,
    active = 0,
    peak = 0;
  database.prepare = (sql) => {
    if (/^insert into "antflySessionCleanup"/i.test(sql)) staging = false;
    if (staging) queries++;
    return prepare(sql);
  };
  state.onRead = async (key) => {
    if (!staging || !key.startsWith("active-sessions-")) return;
    reads++;
    peak = Math.max(peak, ++active);
    await Promise.resolve();
    active--;
  };
  expect(
    await ctx.adapter.deleteMany({
      model: "user",
      where: [{ field: "id", operator: "in", value: ids }],
    })
  ).toBe(ids.length);
  expect(reads).toBe(ids.length);
  expect(peak).toBe(64);
  // One portable outbox insert per owner, plus page-wide selection and writes.
  expect(queries).toBeLessThanOrEqual(ids.length + 7 * Math.ceil(ids.length / 256));
  expect(disabled).toHaveLength(ids.length);
  expect(revoked).toHaveLength(0);
  expect([...cache.keys()].sort()).toEqual([kept.token, `active-sessions-${other}`].sort());
  expect(await api.findSession(kept.token)).toBeTruthy();
}, 30000);

it("rolls back dense and sparse account pages together and seeks the session index on retry", async () => {
  const { api, ctx, first, provision, disabled, database, cache } = await sessionFixture(
    { secondary: true, preserve: true },
    true
  );
  database.exec(
    await readFile(new URL("../migrations/enterprise-session-indexes.sql", import.meta.url), "utf8")
  );
  const sparse = await provision("sparse");
  const empty = await provision("empty");
  const orphan = await api.createSession(sparse);
  database.prepare("DELETE FROM session WHERE id=?").run(orphan.id);
  await api.createSession(sparse);
  const dense = await api.createSession(first);
  database
    .prepare(`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<1024)
    INSERT INTO session(id,token,userId,expiresAt,createdAt,updatedAt)
    SELECT printf('%08d',i),printf('key%08d',i),userId,expiresAt,createdAt,updatedAt FROM n,session WHERE id=?`)
    .run(dense.id);
  cache.set("key00001024", "database-only");
  const remove = () =>
    ctx.adapter.deleteMany({
      model: "user",
      where: [{ field: "id", operator: "in", value: [first, sparse, empty] }],
    });
  database.exec(
    "CREATE TRIGGER cancel_delete BEFORE DELETE ON user BEGIN SELECT RAISE(ABORT,'cancelled'); END"
  );
  await expect(remove()).rejects.toThrow();
  expect(database.prepare("SELECT count(*) n FROM session").get()?.n).toBe(1026);
  expect(database.prepare("SELECT id FROM antflyIdentityProjection").all()).toEqual([]);
  expect(cache.has(orphan.token)).toBe(true);
  expect(disabled).toHaveLength(0);
  database.exec("DROP TRIGGER cancel_delete");
  const prepare = database.prepare.bind(database);
  const plans: string[] = [];
  database.prepare = (sql) => {
    if (/select .*from "session" .*order by/i.test(sql)) {
      const rows = prepare(`EXPLAIN QUERY PLAN ${sql}`).all(
        ...Array(sql.match(/\?/g)?.length ?? 0).fill(1)
      );
      plans.push(rows.map((r) => String(r.detail)).join(" "));
    }
    return prepare(sql);
  };
  expect(await remove()).toBe(3);
  expect(plans.length).toBeLessThanOrEqual(7);
  expect(plans.filter((plan) => plan.includes("id>?"))).toHaveLength(4);
  for (const plan of plans) {
    // A multi-owner probe only orders by userId and can use either
    // owner index. Dense ranges must seek directly to the ID cursor.
    expect(plan).toMatch(/SEARCH session USING INDEX .* \(userId=\?/);
    if (plan.includes("id>?")) expect(plan).toContain("antfly_session_owner_page");
    expect(plan).not.toContain("TEMP B-TREE");
  }
  expect(disabled).toHaveLength(3);
  expect(cache.size).toBe(0);
  expect(prepare("SELECT id FROM session").all()).toHaveLength(0);
}, 30000);

it("seeks the owner and ID index across account cleanup pages", async () => {
  const { api, first, database, bridge } = await sessionFixture({
    secondary: true,
    preserve: true,
  });
  database.exec(
    await readFile(new URL("../migrations/enterprise-session-indexes.sql", import.meta.url), "utf8")
  );
  const session = await api.createSession(first);
  database
    .prepare(`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<1024)
 INSERT INTO session(id,token,userId,expiresAt,createdAt,updatedAt)
 SELECT printf('%08d',i),printf('key%08d',i),userId,expiresAt,createdAt,updatedAt FROM n,session WHERE id=?`)
    .run(session.id);
  const prepare = database.prepare.bind(database);
  const plans: string[] = [];
  database.prepare = (sql) => {
    if (/select .*from "session" .*order by/i.test(sql)) {
      const rows = prepare(`EXPLAIN QUERY PLAN ${sql}`).all(
        ...Array(sql.match(/\?/g)?.length ?? 0).fill(1)
      );
      plans.push(rows.map((r) => String(r.detail)).join(" "));
    }
    return prepare(sql);
  };
  await bridge.revoke(first);
  expect(plans).toHaveLength(5);
  for (const [i, plan] of plans.entries()) {
    expect(plan).toContain("antfly_session_owner_page");
    expect(plan).not.toContain("TEMP B-TREE");
    if (i) expect(plan).toContain("id>?");
  }
  expect(prepare("SELECT count(*) n FROM session").get()?.n).toBe(0);
});

it("application hooks see their own grant updates even on the provider's exact lookup", async () => {
  const { auth, api, ctx, first, state, database } = await sessionFixture(
    {
      secondary: false,
      preserve: false,
    },
    true
  );
  const headers = await ctx.test.getAuthHeaders({ userId: first });
  const session = await api.createSession(first);
  database.exec(`INSERT INTO oauthClient (id, clientId, redirectUris) VALUES ('test','app','[]')`);
  database
    .prepare(`INSERT INTO oauthAccessToken (id,token,clientId,userId,sessionId,createdAt,expiresAt,scopes)
    VALUES ('grant',?,'app',?,?,datetime('now'),datetime('now','+1 hour'),'[]')`)
    .run(secret(), first, session.id);
  const when = new Date("2025-01-01T00:00:00Z");
  const seen: boolean[] = [];
  state.onBefore = async () => {
    const tx = await getCurrentAdapter(ctx.adapter);
    const query = { model: "oauthAccessToken", where: [{ field: "sessionId", value: session.id }] };
    await tx.updateMany({ ...query, update: { revoked: when } });
    const [updated] = await tx.findMany<{ revoked: Date }>(query);
    seen.push(updated?.revoked?.getTime() === when.getTime());
  };
  await auth.api.revokeOtherSessions({ headers });
  expect(seen).toEqual([true]);
  const [grant] = await ctx.adapter.findMany<{ revoked: Date }>({ model: "oauthAccessToken" });
  expect(grant?.revoked).toEqual(when);
});

it("keeps the provider's post-commit notification for a refresh-only client", async () => {
  const { auth, ctx, api, first, state, database } = await sessionFixture(
    {
      secondary: false,
      preserve: false,
    },
    true
  );
  const headers = await ctx.test.getAuthHeaders({ userId: first });
  const selected = await api.createSession(first);
  const kept = await api.createSession(first);
  state.userVeto = kept.token;
  const uri = "https://client.example/backchannel";
  database
    .prepare(`INSERT INTO oauthClient (id,clientId,redirectUris,backchannelLogoutUri)
    VALUES ('test','app','[]',?)`)
    .run(uri);
  for (const session of [selected, kept]) {
    for (const suffix of ["a", "b"]) {
      database
        .prepare(`INSERT INTO oauthRefreshToken (id,token,clientId,userId,sessionId,createdAt,expiresAt,scopes)
        VALUES (?,?,'app',?,?,datetime('now'),datetime('now','+1 hour'),'["offline_access"]')`)
        .run(session.id + suffix, secret(), first, session.id);
    }
  }
  const messages: string[] = [];
  const send = vi.spyOn(globalThis, "fetch").mockImplementation(async (input) => {
    messages.push(String(input));
    return new Response(null, { status: 204 });
  });
  onTestFinished(() => {
    send.mockRestore();
  });
  await runWithTransaction(ctx.adapter, async () => {
    await auth.api.revokeOtherSessions({ headers });
    expect(messages).toEqual([]);
  });
  expect(messages).toEqual([uri]);
  expect(send.mock.calls[0]?.[1]?.body).toBeInstanceOf(URLSearchParams);
  expect(
    database.prepare("SELECT id FROM oauthRefreshToken WHERE revoked IS NULL").all()
  ).toHaveLength(4);
});

it("walks composite OAuth indexes across partial pages and dense sessions", async () => {
  const { database, api, first, revoked } = await sessionFixture(
    { secondary: false, preserve: false },
    true
  );
  const ddl = await readFile(
    new URL("../migrations/enterprise-oauth-indexes.sql", import.meta.url),
    "utf8"
  );
  database.exec(ddl);
  database.exec(ddl);
  database.exec("INSERT INTO oauthClient (id, clientId, redirectUris) VALUES ('test','app','[]')");
  const sessions = [];
  for (let i = 0; i < 6; i++) sessions.push(await api.createSession(first));
  sessions.sort((a, b) => (a.id < b.id ? -1 : 1));
  // Different grant distributions force full, partial and empty ranges.
  const models = ["oauthAccessToken", "oauthRefreshToken"];
  const sizes = [3, 1120, 257, 285, 0, 733];
  for (const model of models) {
    const insert =
      database.prepare(`INSERT INTO "${model}" (id,token,clientId,userId,sessionId,createdAt,expiresAt,scopes)
      VALUES (?,?,'app',?,?,datetime('now'),datetime('now','+1 hour'),?)`);
    for (const [i, row] of sessions.entries()) {
      for (let n = 0; n < (sizes[i] ?? 0); n++) {
        const id = `${String(n).padStart(5, "0")}-${i}`;
        const offline = model === "oauthRefreshToken" && n % 2 === 1;
        insert.run(id, secret(), first, row.id, offline ? '["offline_access"]' : '["database"]');
      }
    }
  }
  const prepare = database.prepare.bind(database);
  const plans: string[] = [];
  let writes = 0;
  database.prepare = (sql) => {
    if (/^select .*from "oauth(Access|Refresh)Token"/i.test(sql)) {
      const rows = prepare(`EXPLAIN QUERY PLAN ${sql}`).all(
        ...Array(sql.match(/\?/g)?.length ?? 0).fill(1)
      );
      plans.push(...rows.map((row) => String(row.detail)));
    }
    if (/^update "oauth(Access|Refresh)Token"/i.test(sql)) writes++;
    return prepare(sql);
  };
  await api.deleteSessions(sessions.map((s) => s.token));
  database.prepare = prepare;
  expect(revoked).toHaveLength(1);
  for (const model of models) {
    const bad = prepare(
      `SELECT count(*) n FROM "${model}" WHERE (revoked IS NULL) <> (scopes LIKE '%offline_access%')`
    ).get();
    expect(bad?.n).toBe(0);
  }
  const batches = (counts: number[]) => Math.ceil(counts.reduce((a, b) => a + b, 0) / 256);
  expect(writes).toBe(batches(sizes) + batches(sizes.map((n) => Math.ceil(n / 2))));
  expect(plans.length).toBeGreaterThan(2);
  expect(plans.some((plan) => /TEMP B-TREE|SCAN oauth/i.test(plan))).toBe(false);
  for (const index of ["antfly_access_session_page", "antfly_refresh_session_page"])
    expect(
      plans.some((plan) => plan.includes(index) && plan.includes("sessionId=? AND id>?"))
    ).toBe(true);
}, 30000);

it("rolls back the entire logout on a grant write failure", async () => {
  const { ctx, api, first, database, cache, state, revoked, bridge } = await sessionFixture(
    {
      secondary: true,
      preserve: false,
    },
    true
  );
  const session = await api.createSession(first);
  database.exec(`INSERT INTO oauthClient (id, clientId, redirectUris) VALUES ('test','app','[]')`);
  for (const model of ["oauthAccessToken", "oauthRefreshToken"]) {
    database
      .prepare(`INSERT INTO "${model}" (id,token,clientId,userId,sessionId,createdAt,expiresAt,scopes)
      VALUES ('grant',?,'app',?,?,datetime('now'),datetime('now','+1 hour'),'[]')`)
      .run(secret(), first, session.id);
  }
  database.exec(`CREATE TRIGGER stop_logout BEFORE UPDATE ON oauthRefreshToken
    BEGIN SELECT RAISE(ABORT, 'stop logout'); END`);
  await expect(api.deleteSession(session.token)).rejects.toThrow();
  expect(database.prepare("SELECT revoked FROM oauthAccessToken").get()?.revoked).toBeNull();
  expect(await ctx.adapter.findMany({ model: "session" })).toHaveLength(1);
  expect(cache.has(session.token)).toBe(true);
  expect(state.ended).toEqual([]);
  expect(await bridge.flush(first)).toBe(0);
  expect(revoked).toEqual([]);
});

it("rolls back explicit revocation when a configured OAuth store fails", async () => {
  const { api, first, database, bridge, revoked } = await sessionFixture(
    { secondary: false, preserve: false },
    true
  );
  const session = await api.createSession(first);
  database.exec("DROP TABLE oauthAccessToken");
  await expect(bridge.revoke(first)).rejects.toThrow();
  expect(await api.findSession(session.token)).toBeTruthy();
  expect(await bridge.flush(first)).toBe(0);
  expect(revoked).toHaveLength(0);
});

it.each([
  false,
  true,
])("batches real OAuth provider planning without changing grant decisions with preserve=%s", async (preserve) => {
  const { auth, ctx, api, first, database, state, revoked } = await sessionFixture(
    { secondary: true, preserve },
    true
  );
  const headers = await ctx.test.getAuthHeaders({ userId: first });
  const selected = await api.createSession(first);
  const kept = await api.createSession(first);
  state.userVeto = kept.token;
  database.exec(`INSERT INTO oauthClient (id, clientId, redirectUris) VALUES ('test','app','[]')`);
  function grant(
    model: "oauthAccessToken" | "oauthRefreshToken",
    id: string,
    session: string,
    offline = false
  ) {
    database
      .prepare(`INSERT INTO "${model}" (id,token,clientId,userId,sessionId,createdAt,expiresAt,scopes)
       VALUES (?,?,'app',?,?,datetime('now'),datetime('now','+1 hour'),?)`)
      .run(
        id,
        secret(),
        first,
        session,
        JSON.stringify(offline ? ["offline_access"] : ["database"])
      );
  }
  for (let i = 0; i < 255; i++) {
    const session = await api.createSession(first);
    grant("oauthAccessToken", `other-${i}`, session.id);
    grant("oauthRefreshToken", `other-${i}`, session.id);
  }
  // One session alone spans two pages of grants.
  for (let i = 0; i < 260; i++) grant("oauthAccessToken", String(i), selected.id);
  grant("oauthAccessToken", "veto", kept.id);
  grant("oauthRefreshToken", "ordinary", selected.id);
  grant("oauthRefreshToken", "offline", selected.id, true);
  grant("oauthRefreshToken", "veto", kept.id);
  const prepare = database.prepare.bind(database);
  let reads = 0,
    tokens = 0,
    clients = 0,
    grantWrites = 0;
  state.onAfter = () => {
    state.onAfter = undefined;
    throw new Error("first application callback failed");
  };
  database.prepare = (sql) => {
    if (/^update "oauth(Access|Refresh)Token"/i.test(sql)) grantWrites++;
    if (/select/i.test(sql)) {
      reads++;
      if (/oauth(Access|Refresh)Token/i.test(sql)) tokens++;
      if (/oauthClient/i.test(sql)) clients++;
    }
    return prepare(sql);
  };
  await auth.api.revokeOtherSessions({ headers });
  expect(reads).toBeLessThanOrEqual(23);
  // Two models per 100-session batch. The dense client's extra grants
  // fit in the multi-session lookahead without another query.
  expect(tokens).toBe(6);
  expect(clients).toBe(3);
  expect(grantWrites).toBe(7);
  expect(revoked).toHaveLength(1);
  expect(state.ended).toHaveLength(256);
  expect(prepare("SELECT id FROM oauthAccessToken WHERE revoked IS NULL").all()).toEqual([
    { id: "veto" },
  ]);
  expect(
    prepare("SELECT id FROM oauthRefreshToken WHERE revoked IS NULL ORDER BY id").all()
  ).toEqual([{ id: "offline" }, { id: "veto" }]);
}, 30000);

it.each(
  storageModes
)("delivers one revocation per account with secondary=$secondary preserve=$preserve", async ({
  secondary,
  preserve,
}) => {
  const {
    database,
    cache,
    state,
    owners,
    revoked,
    bridge,
    auth,
    ctx,
    api,
    first,
    provision,
    options,
  } = await sessionFixture({ secondary, preserve });
  const second = await provision("second");
  const session = await api.createSession(first);
  // Sliding expiration is a renewal, and must leave credentials intact.
  await ctx.adapter.updateMany({
    model: "session",
    where: [
      { field: "token", value: session.token },
      { field: "expiresAt", operator: "gt", value: new Date() },
    ],
    update: { expiresAt: new Date(Date.now() + 3_600_000) },
  });
  expect(revoked).toEqual([]);
  const prepare = database.prepare.bind(database);
  let reads = 0;
  database.prepare = (sql) => {
    if (/select/i.test(sql) && /antflyIdentityProjection/i.test(sql)) reads++;
    return prepare(sql);
  };
  await expect(
    runWithTransaction(ctx.adapter, async () => {
      await api.deleteSession(session.token);
      expect(revoked).toEqual([]);
      throw Error("rollback");
    })
  ).rejects.toThrow("rollback");
  expect(await bridge.flush(first)).toBe(0);
  expect(prepare("SELECT COUNT(*) n FROM session WHERE token = ?").get(session.token)?.n).toBe(1);
  reads = 0;
  await api.deleteSession(session.token);
  const singleReads = reads;
  expect(singleReads).toBeLessThanOrEqual(3);
  expect(revoked).toEqual([owners.get(first)]);
  expect(prepare("SELECT COUNT(*) n FROM session WHERE token = ?").get(session.token)?.n).toBe(
    preserve ? 1 : 0
  );
  await api.deleteSession(session.token);
  expect(revoked).toHaveLength(1);

  for (let i = 0; i < 50; i++) await api.createSession(first);
  reads = 0;
  await api.deleteUserSessions(first);
  expect(reads).toBe(singleReads);
  expect(revoked).toHaveLength(2);
  const tokens: string[] = [];
  for (let i = 0; i < 257; i++) tokens.push((await api.createSession(first)).token);
  tokens.push((await api.createSession(second)).token);
  reads = 0;
  await runWithTransaction(ctx.adapter, async () => {
    await api.deleteSessions(tokens);
    expect(revoked).toHaveLength(2);
  });
  expect(reads).toBeLessThanOrEqual(4);
  expect(revoked.slice(2).sort()).toEqual([...owners.values()].sort());
  if (secondary) {
    expect(cache.has(`active-sessions-${first}`)).toBe(false);
    expect(cache.has(`active-sessions-${second}`)).toBe(false);
  }
  await api.deleteSessions(tokens);
  expect(revoked).toHaveLength(4);
  const retry = await api.createSession(first);
  state.unavailable = true;
  await api.deleteSession(retry.token);
  state.unavailable = false;
  expect(await bridge.flush(first)).toBe(1);
  expect(revoked.slice(4)).toEqual([owners.get(first)]);
  const last = await api.createSession(first);
  await ctx.adapter.transaction(async (tx) => {
    await tx.delete({ model: "session", where: [{ field: "token", value: last.token }] });
    expect(revoked).toHaveLength(5);
  });
  expect(revoked.slice(5)).toEqual([owners.get(first)]);
  // The public endpoint fans out deleteSession calls. Even a multi-page
  // selection should stage and resolve the account just once.
  const headers = await ctx.test.getAuthHeaders({ userId: first });
  const otherSessions = secondary ? 257 : 50;
  for (let i = 0; i < otherSessions; i++) await api.createSession(first);
  reads = 0;
  state.nativeReads = 0;
  expect((await auth.api.revokeOtherSessions({ headers })).status).toBe(true);
  expect(reads).toBe(singleReads);
  expect(state.nativeReads).toBe(2);
  expect(revoked.slice(6)).toEqual([owners.get(first)]);
  expect((await api.listSessions(first)).filter((s) => s.expiresAt > new Date())).toHaveLength(1);

  // An unavailable native catalog cannot interrupt Better Auth's cache
  // eviction. Retrying the committed intent must leave newer logins alone.
  const previous = await api.createSession(first);
  state.unavailable = true;
  expect((await auth.api.revokeSessions({ headers })).status).toBe(true);
  expect(await api.findSession(previous.token)).toBeNull();
  expect(cache.has(previous.token)).toBe(false);
  const fresh = await api.createSession(first);
  state.unavailable = false;
  expect(await bridge.flush(first)).toBe(1);
  expect(await api.findSession(fresh.token)).toBeTruthy();
  expect(revoked.slice(7)).toEqual([owners.get(first)]);
  state.unavailable = true;
  await runWithTransaction(ctx.adapter, async () => {
    await api.deleteUserSessions(first);
  });
  expect(await api.findSession(fresh.token)).toBeNull();
  state.unavailable = false;
  expect(await bridge.flush(first)).toBe(1);
  expect(revoked.slice(8)).toEqual([owners.get(first)]);

  // The first request has committed and Antfly has advanced its generation.
  // A worker observes that advance before the original response arrives.
  // A subsequent logout must still deliver its own revocation.
  const current = await ctx.test.getAuthHeaders({ userId: first });
  await api.createSession(first);
  let release!: () => void;
  const delayed = new Promise<void>((resolve) => {
    release = resolve;
  });
  const committed = new Promise<void>((resolve) => {
    state.pauseResponse = () => {
      state.pauseResponse = undefined;
      resolve();
      return delayed;
    };
  });
  const earlier = auth.api.revokeOtherSessions({ headers: current });
  try {
    await committed;
    expect(await bridge.flush(first)).toBe(1);
    const newer = await api.createSession(first);
    expect((await auth.api.revokeOtherSessions({ headers: current })).status).toBe(true);
    expect(await api.findSession(newer.token)).toBeNull();
    expect(revoked.slice(9)).toEqual([owners.get(first), owners.get(first)]);
  } finally {
    release();
    await earlier;
  }
  expect(await bridge.flush(first)).toBe(0);
  if (preserve) {
    await expect(
      betterAuth({ ...options, session: { storeSessionInDatabase: false } }).$context
    ).rejects.toThrow("session.storeSessionInDatabase");
  }
}, 30000);

it.each(
  storageModes
)("honors individual logout hooks and compacts committed sessions with secondary=$secondary preserve=$preserve", async (mode) => {
  const { auth, ctx, api, state, first, cache, database, revoked, bridge } =
    await sessionFixture(mode);
  const headers = await ctx.test.getAuthHeaders({ userId: first });
  const [current] = await api.listSessions(first);
  const index = `active-sessions-${first}`;
  function references() {
    return JSON.parse(cache.get(index) ?? "[]") as { token: string; expiresAt: number }[];
  }
  state.pluginVeto = (await api.createSession(first)).token;
  const selected = [];
  for (let i = 0; i < 105; i++) selected.push((await api.createSession(first)).token);
  state.userVeto = (await api.createSession(first)).token;
  const kept = [current?.token, state.pluginVeto, state.userVeto];
  const before = cache.get(index);
  const mutation = mode.preserve ? "UPDATE OF expiresAt" : "DELETE";
  // Fail after the first hundred writes so even the earlier batch must roll back.
  database.exec(`CREATE TABLE deleted_session (token TEXT);
    CREATE TRIGGER reject_logout BEFORE ${mutation} ON session BEGIN
      INSERT INTO deleted_session VALUES (OLD.token);
      SELECT RAISE(ABORT, 'cancelled') WHERE (SELECT COUNT(*) FROM deleted_session) > 100;
    END`);
  await expect(auth.api.revokeOtherSessions({ headers })).rejects.toThrow();
  database.exec("DROP TRIGGER reject_logout");
  expect(state.ended).toEqual([]);
  expect(cache.get(index)).toBe(before);
  expect(selected.every((token) => cache.has(token) === mode.secondary)).toBe(true);
  expect(revoked).toEqual([]);
  expect(await bridge.flush(first)).toBe(0);
  state.before.length = 0;
  // Simulate another login registering a session during post-commit cleanup.
  state.onDelete = () => {
    state.onDelete = undefined;
    cache.set(
      index,
      JSON.stringify([...references(), { token: "new-login", expiresAt: Date.now() + 60000 }])
    );
  };
  const prepare = database.prepare.bind(database);
  let writes = 0;
  let reads = 0;
  let checks = 0;
  database.prepare = (sql) => {
    if (/\bfrom "session"/i.test(sql) && /select/i.test(sql)) {
      if (/"id" in \(/i.test(sql)) checks++;
      else reads++;
    }
    if (/^(delete from|update) "session"/i.test(sql)) writes++;
    return prepare(sql);
  };
  state.cacheGets = 0;
  expect((await auth.api.revokeOtherSessions({ headers })).status).toBe(true);
  expect(state.cacheGets).toBeLessThanOrEqual(5);
  expect(writes).toBe(2);
  expect(checks).toBe(2);
  expect(reads).toBeLessThanOrEqual(5);
  expect(state.before.sort()).toEqual([...selected, state.pluginVeto, state.userVeto].sort());
  expect(state.ended.sort()).toEqual(selected.sort());
  expect(revoked).toHaveLength(1);
  if (mode.secondary) {
    expect(
      references()
        .map((ref) => ref.token)
        .sort()
    ).toEqual([...kept, "new-login"].sort());
    expect(selected.some((token) => cache.has(token))).toBe(false);
    cache.set(index, JSON.stringify(references().filter((ref) => ref.token !== "new-login")));
  }
  expect(
    (await api.listSessions(first))
      .filter((s) => s.expiresAt > new Date())
      .map((s) => s.token)
      .sort()
  ).toEqual(kept.sort());
  // No approved rows means no further native delivery or cache mutations.
  expect((await auth.api.revokeOtherSessions({ headers })).status).toBe(true);
  expect(revoked).toHaveLength(1);
  expect(state.ended).toHaveLength(selected.length);
  state.userVeto = state.pluginVeto = "";
  for (let i = 0; i < 4; i++) {
    await api.createSession(first);
    await auth.api.revokeOtherSessions({ headers });
  }
  state.cacheGets = 0;
  expect((await api.listSessions(first)).filter((s) => s.expiresAt > new Date())).toHaveLength(1);
  expect(state.cacheGets).toBe(mode.preserve ? 2 : 0);
  expect(references()).toHaveLength(mode.secondary ? 1 : 0);
}, 30000);

it.each([
  false,
  true,
])("recovers direct token cleanup after a cache failure with preserve=%s", async (preserve) => {
  const { api, first, cache, state, revoked } = await sessionFixture({ secondary: true, preserve });
  const { token } = await api.createSession(first);
  const index = `active-sessions-${first}`;
  state.onDelete = (key) => {
    if (key !== token) return;
    state.onDelete = undefined;
    throw new Error("interrupted");
  };
  await api.deleteSession(token);
  expect(cache.has(token)).toBe(true);
  expect(cache.has(index)).toBe(true);
  await api.deleteSessions([token]);
  expect(cache.has(token)).toBe(false);
  expect(cache.has(index)).toBe(false);
  expect(revoked).toHaveLength(1);
  expect(state.ended).toEqual([token]);
});

it.each([
  false,
  true,
])("retries an interrupted cache eviction without repeating revocation with preserve=%s", async (preserve) => {
  const { auth, ctx, api, state, first, cache, revoked } = await sessionFixture({
    secondary: true,
    preserve,
  });
  const headers = await ctx.test.getAuthHeaders({ userId: first });
  const { token } = await api.createSession(first);
  const other = await api.createSession(first);
  state.onDelete = (key) => {
    if (key !== token) return;
    state.onDelete = undefined;
    throw new Error("unavailable");
  };
  await auth.api.revokeOtherSessions({ headers });
  expect(cache.has(other.token)).toBe(false);
  expect(cache.has(token)).toBe(true);
  expect(revoked).toHaveLength(1);
  await auth.api.revokeOtherSessions({ headers });
  expect(cache.has(token)).toBe(false);
  expect(revoked).toHaveLength(1);
  expect(state.ended.sort()).toEqual([token, other.token].sort());
});

it.each(
  storageModes
)("finishes session cleanup before native delivery with secondary=$secondary preserve=$preserve", async (mode) => {
  const { auth, ctx, api, state, first, cache, revoked } = await sessionFixture(mode);
  const observed: boolean[] = [];
  async function watch() {
    const { token } = await api.createSession(first);
    state.pauseResponse = async () => {
      observed.push(
        state.ended.includes(token) && !cache.has(token) && !(await api.findSession(token))
      );
    };
  }
  await watch();
  await runWithTransaction(ctx.adapter, async () => {
    await api.deleteUserSessions(first);
    expect(revoked).toHaveLength(0);
  });
  expect(observed).toEqual([true]);
  const headers = await ctx.test.getAuthHeaders({ userId: first });
  await watch();
  const currentPassword = secret();
  await auth.api.setPassword({ headers, body: { newPassword: currentPassword } });
  await auth.api.changePassword({
    headers,
    body: { currentPassword, newPassword: secret(), revokeOtherSessions: true },
  });
  expect(observed).toEqual([true, true]);
  expect((await api.listSessions(first)).filter((s) => s.expiresAt > new Date())).toHaveLength(1);
  // A direct admin call has no ambient transaction or endpoint hooks.
  const standalone = await api.createSession(first);
  state.pauseResponse = async () => {
    observed.push(!cache.has(standalone.token) && !(await api.findSession(standalone.token)));
  };
  await api.deleteUserSessions(first);
  expect(observed).toEqual([true, true, true]);
}, 30000);

it("backfills pending projections when upgrading an existing database", async () => {
  const database = new DatabaseSync(":memory:");
  try {
    database.exec(`
      CREATE TABLE antflySessionCleanup (
        id text PRIMARY KEY, directory text NOT NULL, payload text NOT NULL,
        attempts integer NOT NULL, nextAttempt text NOT NULL
      );
      INSERT INTO antflySessionCleanup VALUES
        ('existing-job', 'directory', 'encrypted', 3, '2026-04-10T00:00:00.000Z');
      CREATE TABLE antflyIdentityProjection (
        id text PRIMARY KEY, key text UNIQUE NOT NULL, directory text NOT NULL, userId text NOT NULL,
        source text NOT NULL, roleIds text NOT NULL, active integer NOT NULL, expiresAt text NOT NULL,
        version text NOT NULL, pending integer NOT NULL, mustDisable integer NOT NULL
      );
      INSERT INTO antflyIdentityProjection VALUES
        ('row', 'existing-key', 'directory', 'member', 'scim', '[]', 0, '', 'version', 1, 1);
    `);
    const bridge = antflyEnterprise({
      origin: "https://native.example",
      directory,
      issuer,
      audience,
      organizationId: "org",
      scope: "database",
      isMember: async () => false,
      sessionToken: secret(),
      scim: { token: secret(), connectionId: "directory", groups: { engineering: [role] } },
    });
    const migration = await getMigrations({
      database,
      secret: secret(),
      baseURL: issuer,
      plugins: [bridge.plugin],
    });
    await migration.runMigrations();
    expect(database.prepare("SELECT * FROM antflySessionCleanup").get()).toMatchObject({
      id: "existing-job",
      payload: "encrypted",
      attempts: 3,
      nextAttempt: "2026-04-10T00:00:00.000Z",
      leaseId: null,
    });
    expect(database.prepare("SELECT * FROM antflyIdentityProjection").get()).toMatchObject({
      key: "existing-key",
      pending: 1,
      mustDisable: 1,
      expectedGeneration: "",
      attempts: 0,
      nextAttempt: new Date(0).toISOString(),
    });
  } finally {
    database.close();
  }
});

it("prioritizes deactivation past the batch boundary with bounded independent deliveries", async () => {
  const database = new DatabaseSync(":memory:");
  const starts: string[] = [];
  let active = 0;
  let peak = 0;
  const bridge = antflyEnterprise({
    origin: "https://native.example",
    directory,
    issuer,
    audience,
    organizationId: "org",
    scope: "database",
    isMember: async () => false,
    sessionToken: secret(),
    scim: { token: secret(), connectionId: "directory", groups: {} },
    fetch: async (input) => {
      starts.push(new URL(String(input)).searchParams.get("value") ?? "");
      peak = Math.max(peak, ++active);
      await new Promise((resolve) => setTimeout(resolve, 2));
      active--;
      return Response.json({}, { status: 503 });
    },
  });
  try {
    const options = { database, secret: secret(), baseURL: issuer, plugins: [bridge.plugin] };
    await (await getMigrations(options)).runMigrations();
    await betterAuth(options).$context;
    const insert = database.prepare(`INSERT INTO antflyIdentityProjection
        (id,key,directory,userId,source,version,pending,mustDisable,expectedGeneration,attempts,nextAttempt,active,roleIds,expiresAt)
        VALUES (?,?,?,?,'scim','v',1,?,'',0,?,?,'[]','')`);
    for (let i = 0; i <= 100; i++) {
      const user = String(i);
      insert.run(
        user,
        JSON.stringify([directory, user, "scim"]),
        directory,
        user,
        Number(i === 100),
        new Date(i).toISOString(),
        Number(i !== 100)
      );
    }
    // Both the initial delivery read and the completion check must use
    // unique key probes even with no ANALYZE statistics.
    const prepare = database.prepare.bind(database);
    const plans: string[] = [];
    database.prepare = (sql) => {
      if (/select .*antflyIdentityProjection/i.test(sql)) {
        const rows = prepare(`EXPLAIN QUERY PLAN ${sql}`).all(
          ...Array(sql.match(/\?/g)?.length ?? 0).fill(1)
        );
        plans.push(...rows.map((row) => String(row.detail)));
      }
      return prepare(sql);
    };
    expect(await bridge.flush("clean")).toBe(0);
    expect(plans).toHaveLength(2);
    for (const plan of plans) expect(plan).toMatch(/SEARCH .*\(key=\?\)/);
    plans.length = 0;
    const indexes = await readFile(
      new URL("../migrations/enterprise-delivery-indexes.sql", import.meta.url),
      "utf8"
    );
    database.exec(indexes);
    const run = bridge.flush();
    expect(bridge.flush()).toBe(run);
    await expect(run).rejects.toThrow("delivery pending");
    database.prepare = prepare;
    expect(plans.some((plan) => plan.includes("antfly_projection_due"))).toBe(true);
    expect(plans.some((plan) => plan.includes("antfly_projection_urgent"))).toBe(true);
    expect(plans.some((plan) => plan.includes("TEMP B-TREE"))).toBe(false);
    expect(starts[0]).toBe("100");
    expect(new Set(starts).size).toBe(100);
    expect(peak).toBeGreaterThan(1);
    expect(peak).toBeLessThanOrEqual(8);
    expect(active).toBe(0);
  } finally {
    database.close();
  }
});

it("leaves a delayed first creation inactive after a newer SCIM disable completes", async () => {
  const database = new DatabaseSync(":memory:");
  let start!: () => void;
  let release!: () => void;
  const started = new Promise<void>((resolve) => {
    start = resolve;
  });
  const released = new Promise<void>((resolve) => {
    release = resolve;
  });
  let created = false;
  const operations: string[] = [];
  const transport: typeof fetch = async (input, init) => {
    const req = new Request(input, init);
    const user = { id: "c".repeat(32), identity: { issuer, subject: "newuser" }, active: false };
    if (req.method === "GET")
      return Response.json({ revision: String(operations.length), items: created ? [user] : [] });
    const { change } = (await req.json()) as { change: { op: string; active?: boolean } };
    if (change.op === "put_user") {
      expect(change.active).toBe(false);
      start();
      await released;
      created = true;
    }
    operations.push(change.op);
    return Response.json({ id: user.id, revision: String(operations.length) });
  };
  const config = {
    origin: "https://native.example",
    directory,
    issuer,
    audience,
    organizationId: "org",
    scope: "database",
    isMember: async () => true,
    sessionToken: secret(),
    scim: { token: secret(), connectionId: "directory", groups: {} },
    fetch: transport,
  };
  const first = antflyEnterprise(config);
  const second = antflyEnterprise(config);
  try {
    const plugins = [
      jwt({ jwks: { keyPairConfig: { alg: "RS256" } } }),
      oauthProvider({
        loginPage: "/login",
        consentPage: "/consent",
        resources: [audience],
        scopes: ["database"],
      }),
    ];
    const options = {
      database,
      secret: secret(),
      baseURL: issuer,
      plugins: [first.plugin, ...plugins],
    };
    await (await getMigrations(options)).runMigrations();
    const ctx = await betterAuth(options).$context;
    await betterAuth({ ...options, plugins: [second.plugin, ...plugins] }).$context;
    const stage = (active: boolean) =>
      ctx.adapter.transaction((db) =>
        first.scim.projection.reconcileUser(
          {
            provisioningDomainId: "org",
            userId: "newuser",
            active,
            sources: [{ connectionId: "directory" }],
            grants: [],
          },
          { database: db }
        )
      );
    await stage(true);
    const pending = first.flush();
    await started;
    await stage(false);
    await second.flush("newuser");
    release();
    await pending;
    expect(operations).toEqual(["put_user"]);
    expect(
      database.prepare("SELECT pending,active FROM antflyIdentityProjection").get()
    ).toMatchObject({ pending: 0, active: 0 });
  } finally {
    release();
    database.close();
  }
});

it.each([
  { preserve: false, defer: false },
  { preserve: false, defer: true },
  { preserve: true, defer: false },
  { preserve: true, defer: true },
])("publishes only final committed sessions with preserve=$preserve defer=$defer", async ({
  preserve,
  defer,
}) => {
  const { ctx, api, first, cache, database, state } = await sessionFixture({
    secondary: true,
    preserve,
  });
  const create = () =>
    api.createSession(first, undefined, undefined, undefined, {
      deferSecondaryStorageWrites: defer,
    });
  const index = `active-sessions-${first}`;
  await expect(
    runWithTransaction(ctx.adapter, async () => {
      const row = await create();
      await api.deleteSession(row.token);
      expect(cache.size).toBe(0);
      throw Error("intentional rollback");
    })
  ).rejects.toThrow("intentional rollback");
  expect(cache.size).toBe(0);
  expect(database.prepare("SELECT id FROM session").all()).toEqual([]);
  expect(database.prepare("SELECT id FROM antflySessionCleanup").all()).toEqual([]);
  expect(state.ended).toEqual([]);
  const session = await runWithTransaction(ctx.adapter, async () => {
    const ended = await create();
    const row = await create();
    await api.updateSession(row.token, { userAgent: "profile-v2" });
    await api.deleteSession(ended.token);
    expect(cache.size).toBe(0);
    return row;
  });
  expect(cache.size).toBe(2);
  expect(JSON.parse(cache.get(index) ?? "[]")).toEqual([
    expect.objectContaining({ token: session.token }),
  ]);
  expect(JSON.parse(cache.get(session.token) ?? "{}").session.userAgent).toBe("profile-v2");
  expect(
    database.prepare("SELECT userAgent FROM session WHERE token=?").get(session.token)?.userAgent
  ).toBe("profile-v2");
  const prior = new Map(cache);
  await expect(
    runWithTransaction(ctx.adapter, async () => {
      await api.updateSession(session.token, { userAgent: "profile-v3" });
      expect(cache).toEqual(prior);
      throw Error("abort");
    })
  ).rejects.toThrow("abort");
  expect(cache).toEqual(prior);
});

it.each([
  "move",
  "restore",
  "legacy",
])("rolls back logout if hooks change a selected association (%s)", async (mode) => {
  const { ctx, api, first, provision, state, revoked, database } = await sessionFixture({
    secondary: false,
    preserve: false,
  });
  const second = await provision("second");
  const one = await api.createSession(first);
  const two = await api.createSession(second);
  if (mode === "legacy") database.exec("UPDATE session SET antflySessionVersion=NULL");
  state.onBefore = async () => {
    state.onBefore = undefined;
    if (mode === "legacy") {
      database.prepare("UPDATE session SET userId=? WHERE id=?").run(second, one.id);
      return;
    }
    const tx = await getCurrentAdapter(ctx.adapter);
    const move = (userId: string) =>
      tx.update({ model: "session", where: [{ field: "id", value: one.id }], update: { userId } });
    await move(second);
    if (mode === "restore") await move(first);
  };
  await expect(api.deleteSessions([one.token, two.token])).rejects.toThrow(
    "Session selection changed"
  );
  expect(database.prepare("SELECT userId FROM session WHERE id=?").get(one.id)?.userId).toBe(first);
  expect(database.prepare("SELECT userId FROM session WHERE id=?").get(two.id)?.userId).toBe(
    second
  );
  expect(state.ended).toEqual([]);
  expect(revoked).toEqual([]);
});

it("seeks past preserved history and visits tied expiry pages exactly once", async () => {
  const { first, api, database, state } = await sessionFixture({ secondary: true, preserve: true });
  database.exec(await readFile("migrations/enterprise-session-indexes.sql", "utf8"));
  const original = database.prepare.bind(database);
  original(
    "WITH RECURSIVE x(n) AS (select 1 UNION ALL SELECT n+1 from x WHERE n<100000) insert into session(id,token,expiresAt,createdAt,updatedAt,userId) select 'test'||n,'test'||n,'2025-01-01T00:00:00.000Z','2025-01-01T00:00:00.000Z','2025-01-01T00:00:00.000Z',? from x"
  ).run(first);
  let select = "";
  database.prepare = (sql) => {
    if (/^select .*from "session"/i.test(sql)) select = sql;
    return original(sql);
  };
  await api.deleteUserSessions(first);
  const plan = original(`EXPLAIN QUERY PLAN ${select}`)
    .all(...Array(select.split("?").length - 1).fill("value"))
    .map((r) => String(r.detail));
  expect(plan.join(" ")).toMatch(
    /SEARCH session USING .*antfly_session_live_page .*userId=\? AND expiresAt>\?/
  );
  expect(plan.join(" ")).not.toMatch(/TEMP B-TREE/);
  expect(state.before).toEqual([]);
  for (let i = 0; i < 205; i++) await api.createSession(first);
  const expiry = new Date(Date.now() + 3600000).toISOString();
  original("UPDATE session SET expiresAt=? WHERE expiresAt>?").run(
    expiry,
    new Date().toISOString()
  );
  const tokens = original("SELECT token FROM session WHERE expiresAt=? ORDER BY id")
    .all(expiry)
    .map((r) => String(r.token));
  expect(tokens).toHaveLength(205);
  state.userVeto = tokens[99] ?? "";
  await api.deleteUserSessions(first);
  expect(state.before).toEqual(tokens);
  expect(state.ended).toEqual(tokens.filter((t) => t !== state.userVeto));
  expect(original("SELECT COUNT(*) n FROM session").get()?.n).toBe(100205);
}, 30000);

it("leaves secondary storage unchanged if a standalone database update fails", async () => {
  const { api, first, database, cache } = await sessionFixture({ secondary: true, preserve: true });
  const row = await api.createSession(first);
  const before = new Map(cache);
  database.exec(`CREATE TRIGGER reject_update BEFORE UPDATE ON session BEGIN
   SELECT RAISE(ABORT, 'reject update');
 END`);
  await expect(api.updateSession(row.token, { userAgent: "rejected" })).rejects.toThrow();
  expect(cache).toEqual(before);
  database.exec("DROP TRIGGER reject_update");
  await api.updateSession(row.token, { userAgent: "accepted" });
  expect(JSON.parse(cache.get(row.token) ?? "{}").session.userAgent).toBe("accepted");
});

it("handles a mixed batch of legacy and versioned sessions", async () => {
  const { api, first, database, cache, state, revoked } = await sessionFixture({
    secondary: true,
    preserve: true,
  });
  const a = await api.createSession(first);
  const b = await api.createSession(first);
  const c = await api.createSession(first);
  database.prepare("UPDATE session SET antflySessionVersion=NULL WHERE id=?").run(a.id);
  expect(
    database.prepare("SELECT antflySessionVersion FROM session WHERE id=?").get(b.id)
      ?.antflySessionVersion
  ).toBeTruthy();
  state.pluginVeto = c.token;
  await api.deleteUserSessions(first);
  expect(state.ended.sort()).toEqual([a.token, b.token].sort());
  expect(revoked).toHaveLength(1);
  expect(cache.size).toBe(2);
  expect(cache.has(c.token)).toBe(true);
});

it.each([
  "bridge-first",
  "policy-first",
] as const)("keeps the live session index visible in create.before with %s", async (order) => {
  const { ctx, api, first, state } = await sessionFixture(
    { secondary: true, preserve: true },
    false,
    order
  );
  const prior = await api.createSession(first);
  const seen: string[][] = [];
  state.beforeCreate = async () => {
    seen.push((await api.listSessions(first)).map((s) => s.token));
  };
  await runWithTransaction(ctx.adapter, () => api.createSession(first));
  expect(seen).toEqual([[prior.token]]);
  expect(await api.listSessions(first)).toHaveLength(2);
});
it("verifies committed batches of owners and sessions in bulk", async () => {
  const { ctx, api, first, database, cache } = await sessionFixture({
    secondary: true,
    preserve: false,
  });
  let rows = 0,
    owners = 0,
    indexes = 0;
  const prepare = database.prepare.bind(database);
  database.prepare = (sql) => {
    if (/^select .*from "user"/i.test(sql)) owners++;
    if (/^select .*from "session"/i.test(sql)) rows++;
    return prepare(sql);
  };
  const set = cache.set.bind(cache);
  cache.set = (key, val) => {
    if (key.startsWith("active-sessions-")) indexes++;
    return set(key, val);
  };
  await runWithTransaction(ctx.adapter, async () => {
    for (let i = 0; i < 100; i++) await api.createSession(first);
  });
  expect({ owners, rows, indexes, keys: cache.size }).toEqual({
    owners: 2,
    rows: 3, // Two publication checks and one cold-index seek.
    indexes: 1,
    keys: 101,
  });
});

it.each([
  true,
  false,
])("repairs delayed publication across replicas with preserve=%s", async (preserve) => {
  const { api, first, database, cache, state, options, makeBridge } = await sessionFixture(
    { secondary: true, preserve },
    false,
    "bridge-first"
  );
  const replica = betterAuth({ ...options, plugins: [makeBridge().plugin] });
  const other = (await replica.$context).internalAdapter;
  const session = await api.createSession(first);
  const cached = () => JSON.parse(cache.get(session.token) ?? "{}").session.userAgent;
  let signal!: () => void;
  let resume!: () => void;
  const entered = new Promise<void>((resolve) => {
    signal = resolve;
  });
  const paused = new Promise<void>((resolve) => {
    resume = resolve;
  });
  state.onRead = async (key) => {
    if (key !== `active-sessions-${first}`) return;
    state.onRead = undefined;
    signal();
    await paused;
  };
  const firstOp = api.updateSession(session.token, { userAgent: "browser-one" });
  await entered;
  try {
    await other.updateSession(session.token, { userAgent: "browser-two" });
    expect(cached()).toBe("browser-two");
  } finally {
    resume();
    await firstOp;
  }
  expect(
    database.prepare("SELECT userAgent FROM session WHERE id=?").get(session.id)?.userAgent
  ).toBe("browser-two");
  expect(cached()).toBe("browser-two");
  expect(database.prepare("SELECT id FROM antflySessionCleanup").all()).toEqual([]);
});

it.each([
  "index",
  "token",
])("retries a failed %s publication on a new worker using only current rows", async (failure) => {
  const { api, first, database, cache, state, options, makeBridge } = await sessionFixture(
    { secondary: true, preserve: true },
    false,
    "bridge-first"
  );
  const live = await api.createSession(first);
  const ended = await api.createSession(first);
  const index = `active-sessions-${first}`;
  const set = cache.set.bind(cache);
  state.indexUnavailable = failure === "index";
  cache.set = (key, value) => {
    if (failure === "token" && key !== index) throw new Error("offline");
    return set(key, value);
  };
  const expiresAt = new Date(Date.now() + 900000);
  await api.updateSession(live.token, { userAgent: "changed", expiresAt });
  await api.updateSession(ended.token, { userAgent: "ending" });
  const jobs = () => database.prepare("SELECT payload FROM antflySessionCleanup").all();
  expect(jobs()).toHaveLength(2);
  expect(JSON.stringify(jobs())).not.toContain(live.token);
  if (failure === "index")
    expect(JSON.parse(cache.get(live.token) ?? "{}").session.userAgent).toBe("changed");
  const worker = makeBridge();
  await betterAuth({ ...options, plugins: [worker.plugin] }).$context;
  await expect(worker.maintain()).rejects.toThrow("maintenance pending");
  state.indexUnavailable = false;
  cache.set = set;
  await api.deleteSession(ended.token);
  database.exec("UPDATE antflySessionCleanup SET nextAttempt='1970-01-01T00:00:00.000Z'");
  await worker.maintain();
  expect(jobs()).toEqual([]);
  expect(cache.has(ended.token)).toBe(false);
  expect(JSON.parse(cache.get(live.token) ?? "{}").session.userAgent).toBe("changed");
  expect(JSON.parse(cache.get(index) ?? "[]")).toEqual([
    { token: live.token, expiresAt: expiresAt.getTime() },
  ]);
});

it("leaves a current active index untouched for a profile-only update", async () => {
  const { api, first, cache } = await sessionFixture({ secondary: true, preserve: true });
  const row = await api.createSession(first);
  const set = cache.set.bind(cache);
  const keys: string[] = [];
  cache.set = (key, value) => {
    keys.push(key);
    return set(key, value);
  };
  await api.updateSession(row.token, { userAgent: "profile-only" });
  expect(keys).toEqual([row.token]);
});
it.each([
  { preserve: true, logout: false },
  { preserve: false, logout: false },
  { preserve: true, logout: true },
  { preserve: false, logout: true },
])("reconciles competing index edits with preserve=$preserve logout=$logout", async ({
  preserve,
  logout,
}) => {
  const { api, first, database, cache, options, makeBridge } = await sessionFixture(
    { secondary: true, preserve },
    false,
    "bridge-first"
  );
  const index = `active-sessions-${first}`;
  let signal!: () => void, resume!: () => void;
  const entered = new Promise<void>((r) => {
    signal = r;
  });
  const release = new Promise<void>((r) => {
    resume = r;
  });
  let pause = true;
  const storage = options.secondaryStorage;
  if (!storage) throw new Error("missing cache");
  const other = (
    await betterAuth({
      ...options,
      secondaryStorage: {
        ...storage,
        get: async (key: string) => {
          const val = await storage.get(key);
          if (key === index && pause) {
            pause = false;
            signal();
            await release;
          }
          return val;
        },
      },
      plugins: [makeBridge().plugin],
    }).$context
  ).internalAdapter;
  // Race both lazy index creation and compaction of an established index.
  const existing = logout ? await api.createSession(first) : undefined;
  const slow = existing ? other.deleteSession(existing.token) : other.createSession(first);
  await entered;
  try {
    await api.createSession(first);
  } finally {
    resume();
    await slow;
  }
  const live = database
    .prepare("SELECT token FROM session WHERE expiresAt>? ORDER BY token")
    .all(new Date().toISOString())
    .map((row) => row.token);
  expect(live).toHaveLength(logout ? 1 : 2);
  expect(
    JSON.parse(cache.get(index) ?? "[]")
      .map((ref: { token: string }) => ref.token)
      .sort()
  ).toEqual(live);
  expect(
    (await api.listSessions(first))
      .filter((row) => row.expiresAt > new Date())
      .map((row) => row.token)
      .sort()
  ).toEqual(live);
  expect(database.prepare("SELECT id FROM antflySessionCleanup").all()).toEqual([]);
});

it("recovers an interrupted index update from live rows on a fresh worker", async () => {
  const { api, first, database, cache, options, makeBridge } = await sessionFixture(
    { secondary: true, preserve: true },
    false,
    "bridge-first"
  );
  const kept = await api.createSession(first);
  const removed = await api.createSession(first);
  await api.deleteSession(removed.token);
  database.exec(
    "CREATE TRIGGER stop_revision BEFORE UPDATE ON antflySessionIndex BEGIN SELECT RAISE(ABORT, 'temporarily unavailable'); END"
  );
  const recent = await api.createSession(first);
  expect(database.prepare("SELECT id FROM antflySessionCleanup").all()).toHaveLength(1);
  database.exec("DROP TRIGGER stop_revision");
  const index = `active-sessions-${first}`;
  cache.set(index, JSON.stringify([{ token: removed.token, expiresAt: Date.now() + 60000 }]));
  const bridge = makeBridge();
  await betterAuth({ ...options, plugins: [bridge.plugin] }).$context;
  await bridge.maintain();
  expect(
    JSON.parse(cache.get(index) ?? "[]")
      .map((ref: { token: string }) => ref.token)
      .sort()
  ).toEqual([kept.token, recent.token].sort());
  expect(database.prepare("SELECT id FROM antflySessionCleanup").all()).toEqual([]);
});

it("reconciles a delayed session publication with a committed user profile", async () => {
  const { api, first, database, cache, state, options, makeBridge } = await sessionFixture(
    { secondary: true, preserve: true },
    false,
    "bridge-first"
  );
  const other = (await betterAuth({ ...options, plugins: [makeBridge().plugin] }).$context)
    .internalAdapter;
  const row = await api.createSession(first);
  let signal!: () => void, resume!: () => void;
  const entered = new Promise<void>((r) => {
    signal = r;
  });
  const release = new Promise<void>((r) => {
    resume = r;
  });
  state.onRead = async (key) => {
    if (key !== `active-sessions-${first}`) return;
    state.onRead = undefined;
    signal();
    await release;
  };
  const slow = other.updateSession(row.token, { userAgent: "new" });
  await entered;
  let updated: string;
  try {
    await api.updateUser(first, { name: "updated" });
    updated = JSON.parse(cache.get(row.token) ?? "{}")?.user?.name;
  } finally {
    resume();
    await slow;
  }
  expect({
    updated,
    db: database.prepare("SELECT name FROM user").get()?.name,
    cached: JSON.parse(cache.get(row.token) ?? "{}")?.user?.name,
    pending: database.prepare("SELECT count(*) n FROM antflySessionCleanup").get()?.n,
  }).toEqual({ updated: "updated", db: "updated", cached: "updated", pending: 0 });
});

it.each([
  "updateUser",
  "updateUserByEmail",
] as const)("reconciles delayed %s profile refreshes across workers", async (method) => {
  const { api, first, database, cache, state, options, makeBridge } = await sessionFixture(
    { secondary: true, preserve: true },
    false,
    "bridge-first"
  );
  const other = (await betterAuth({ ...options, plugins: [makeBridge().plugin] }).$context)
    .internalAdapter;
  const row = await api.createSession(first);
  let signal!: () => void, resume!: () => void;
  const entered = new Promise<void>((r) => {
    signal = r;
  });
  const release = new Promise<void>((r) => {
    resume = r;
  });
  state.onRead = async (key) => {
    if (key !== `active-sessions-${first}`) return;
    state.onRead = undefined;
    signal();
    await release;
  };
  const email = database.prepare("SELECT email FROM user WHERE id=?").get(first)?.email as string;
  const slow = other[method](method === "updateUser" ? first : email, { name: "early" });
  await entered;
  try {
    await api.updateUser(first, { name: "latest" });
  } finally {
    resume();
    await slow;
  }
  expect({
    cached: JSON.parse(cache.get(row.token) ?? "{}")?.user?.name,
    db: database.prepare("select name from user").get()?.name,
    pending: database.prepare("select count(*) n from antflySessionCleanup").get()?.n,
  }).toEqual({ db: "latest", cached: "latest", pending: 0 });
});

it.each([
  undefined,
  "{}",
  "[null]",
  '[{"token":"broken","expiresAt":"bad"}]',
  '[{"token":"a","expiresAt":1},{"token":"a","expiresAt":1}]',
  "invalid",
  "[]",
])("restores both live sessions when the owner index contains %s", async (bad) => {
  const { api, first, cache, database } = await sessionFixture(
    { secondary: true, preserve: true },
    false,
    "bridge-first"
  );
  const one = await api.createSession(first);
  const idx = `active-sessions-${first}`;
  if (bad === undefined) cache.delete(idx);
  else cache.set(idx, bad);
  await api.createSession(first);
  expect({
    olderStillCached: cache.has(one.token),
    db: database.prepare("select count(*) n from session").get()?.n,
    index: JSON.parse(cache.get(idx) ?? "[]").length,
    api: (await api.listSessions(first)).length,
  }).toEqual({ olderStillCached: true, db: 2, index: 2, api: 2 });
});
it("fences a delayed index rebuild when logout finds its token already absent", async () => {
  const { api, first, database, cache, state, bridge, options, makeBridge } = await sessionFixture(
    { secondary: true, preserve: true },
    false,
    "bridge-first"
  );
  const replica = await betterAuth({ ...options, plugins: [makeBridge().plugin] }).$context;
  const keep = await api.createSession(first);
  const index = `active-sessions-${first}`;
  const refs = () => JSON.parse(cache.get(index) ?? "[]").map((r: { token: string }) => r.token);
  state.indexUnavailable = true;
  const ending = await api.createSession(first);
  state.indexUnavailable = false;
  expect(refs()).toEqual([keep.token]);
  let ended = false;
  state.onSet = async (key) => {
    if (key !== index) return;
    state.onSet = undefined;
    await replica.internalAdapter.deleteSession(ending.token);
    ended = true;
  };
  await bridge.maintain();
  expect(ended).toBe(true);
  expect(cache.has(ending.token)).toBe(false);
  expect(refs()).toEqual([keep.token]);
  expect(database.prepare("SELECT id FROM antflySessionCleanup").all()).toEqual([]);
});

it("keeps a restored expiration when an older index rebuild finishes late", async () => {
  const { api, first, database, cache, state, bridge, options, makeBridge } = await sessionFixture(
    { secondary: true, preserve: true },
    false,
    "bridge-first"
  );
  const replica = await betterAuth({ ...options, plugins: [makeBridge().plugin] }).$context;
  const original = await api.createSession(first);
  const index = `active-sessions-${first}`;
  const before = cache.get(index);
  state.indexUnavailable = true;
  await api.updateSession(original.token, { expiresAt: new Date(Date.now() + 60000) });
  state.indexUnavailable = false;
  expect(cache.get(index)).toBe(before);
  let restored = false;
  state.onSet = async (key) => {
    if (key !== index) return;
    state.onSet = undefined;
    await replica.internalAdapter.updateSession(original.token, { expiresAt: original.expiresAt });
    restored = true;
  };
  await bridge.maintain();
  expect(restored).toBe(true);
  expect(cache.get(index)).toBe(before);
  expect(database.prepare("SELECT id FROM antflySessionCleanup").all()).toEqual([]);
});

it("rebuilds a live owner index once across all pending publication jobs", async () => {
  const { api, ctx, first, cache, database, bridge, state } = await sessionFixture(
    { secondary: true, preserve: true },
    false,
    "bridge-first"
  );
  state.indexUnavailable = true;
  await runWithTransaction(ctx.adapter, async () => {
    for (let i = 0; i < 512; i++) await api.createSession(first);
  });
  expect(state.cacheGets).toBe(1);
  state.indexUnavailable = false;
  const set = cache.set.bind(cache);
  let writes = 0,
    refs = 0;
  cache.set(`active-sessions-${first}`, "bad-index");
  state.cacheGets = 0;
  cache.set = (key, val) => {
    if (key === `active-sessions-${first}`) {
      writes++;
      refs += JSON.parse(val).length;
    }
    return set(key, val);
  };
  await bridge.maintain();
  expect(state.cacheGets).toBe(0);
  expect({
    writes,
    refs,
    pending: database.prepare("select count(*) n from antflySessionCleanup").get()?.n,
  }).toEqual({ writes: 1, refs: 512, pending: 0 });
  await api.updateUser(first, { name: "new profile" });
  expect({ reads: state.cacheGets, writes }).toEqual({ reads: 1, writes: 1 });
  const keys = JSON.parse(cache.get(`active-sessions-${first}`) ?? "[]");
  for (const { token } of keys)
    expect(JSON.parse(cache.get(token) ?? "{}").user.name).toBe("new profile");
}, 15000);

it("rolls back profile work, preserves application hooks and retries only committed data", async () => {
  const { api, first, database, cache, bridge, options, makeBridge } = await sessionFixture(
    { secondary: true, preserve: true },
    false,
    "bridge-first"
  );
  const row = await api.createSession(first);
  const observed: [string, number][] = [];
  const writer = await betterAuth({
    ...options,
    plugins: [makeBridge().plugin],
    databaseHooks: {
      ...options.databaseHooks,
      user: {
        update: {
          after: async (user) => {
            observed.push([user.name, (await writer.internalAdapter.listSessions(first)).length]);
          },
        },
      },
    },
  }).$context;
  const cached = () => JSON.parse(cache.get(row.token) ?? "{}").user.name;
  const pending = () => database.prepare("SELECT count(*) n FROM antflySessionCleanup").get()?.n;
  await expect(
    runWithTransaction(writer.adapter, async () => {
      await writer.internalAdapter.updateUser(first, { name: "rollback" });
      throw new Error("rollback");
    })
  ).rejects.toThrow("rollback");
  expect({ cached: cached(), pending: pending(), observed }).toEqual({
    cached: "first",
    pending: 0,
    observed: [],
  });
  const set = cache.set.bind(cache);
  cache.set = (key, value) => {
    if (key === row.token) throw new Error("offline");
    return set(key, value);
  };
  await runWithTransaction(writer.adapter, async () => {
    await writer.internalAdapter.updateUser(first, { name: "committed" });
    await writer.internalAdapter.updateUser(first, { name: "latest" });
  });
  expect(observed).toEqual([
    ["committed", 1],
    ["latest", 1],
  ]);
  expect({ cached: cached(), pending: pending() }).toEqual({ cached: "first", pending: 1 });
  cache.set = set;
  await bridge.maintain();
  expect({ cached: cached(), pending: pending() }).toEqual({ cached: "latest", pending: 0 });
  expect(observed).toHaveLength(2);
});

it.each([
  "update",
  "updateMany",
] as const)("publishes direct %s changes and retries only committed rows", async (method) => {
  const { api, ctx, database, cache, first, bridge } = await sessionFixture(
    { secondary: true, preserve: true },
    false,
    "bridge-first"
  );
  const row = await api.createSession(first);
  const expiry = new Date(row.expiresAt.getTime() + 60000);
  const jobs = () => database.prepare("select count(*) n from antflySessionCleanup").get()?.n;
  const profile = (name: string) => ({
    model: "user",
    where: [{ field: "name", value: "first" }],
    update: { name },
  });
  const renew = {
    model: "session",
    where: [{ field: "expiresAt", value: row.expiresAt }],
    update: { expiresAt: expiry },
  };
  await expect(
    ctx.adapter.transaction(async (tx) => {
      await tx[method](profile("rolled back"));
      await tx[method](renew);
      throw new Error("rollback");
    })
  ).rejects.toThrow("rollback");
  expect(jobs()).toBe(0);
  expect((await api.findSession(row.token))?.user.name).toBe("first");
  await ctx.adapter[method](renew);
  expect((await api.findSession(row.token))?.session.expiresAt).toEqual(expiry);
  const set = cache.set.bind(cache);
  cache.set = (key, value) => {
    if (key === row.token) throw new Error("unavailable");
    return set(key, value);
  };
  await ctx.adapter.transaction(async (tx) => {
    await tx[method](profile("committed"));
    // The filter no longer matches. Do not enqueue a second delivery.
    await tx[method](profile("no match"));
    expect(jobs()).toBe(0);
  });
  expect(jobs()).toBe(1);
  cache.set = set;
  await bridge.maintain();
  expect((await api.findSession(row.token))?.user.name).toBe("committed");
  expect(jobs()).toBe(0);
  await ctx.adapter[method]({
    model: "user",
    where: [{ field: "id", value: first }],
    update: { name: "final" },
  });
  expect((await api.findSession(row.token))?.user.name).toBe("final");
  expect(JSON.parse(cache.get(`active-sessions-${first}`) ?? "[]")).toEqual([
    { token: row.token, expiresAt: expiry.getTime() },
  ]);
});

it("batches cold indexes, replays and profile changes across 100 owners", async () => {
  const { api, ctx, database, cache, first, bridge, state, provision } = await sessionFixture(
    { secondary: true, preserve: true },
    false,
    "bridge-first"
  );
  const users = [first];
  for (let i = 1; i < 100; i++) users.push(await provision(`owner${i}`));
  database.exec(await readFile("migrations/enterprise-session-indexes.sql", "utf8"));
  let queries = 0;
  const prepare = database.prepare.bind(database);
  database.prepare = (sql) => {
    if (/^select .*from "session"/i.test(sql)) queries++;
    return prepare(sql);
  };
  const create = () =>
    runWithTransaction(ctx.adapter, async () => {
      for (const id of users) await api.createSession(id);
    });
  await create();
  expect(queries).toBe(3); // One live range probe between the two version checks.
  state.indexUnavailable = true;
  await create();
  state.indexUnavailable = false;
  queries = 0;
  await bridge.maintain();
  expect(queries).toBe(3);
  expect(prepare("select count(*) n from antflySessionCleanup").get()?.n).toBe(0);
  queries = 0;
  expect(
    await ctx.adapter.updateMany({
      model: "user",
      where: [{ field: "id", operator: "in", value: users }],
      update: { name: "shared" },
    })
  ).toBe(100);
  expect(queries).toBe(5); // One key lookup and two pages of verified publications.
  for (const owner of users) {
    const refs = JSON.parse(cache.get(`active-sessions-${owner}`) ?? "[]");
    expect(refs).toHaveLength(2);
    for (const { token } of refs)
      expect(JSON.parse(cache.get(token) ?? "{}").user.name).toBe("shared");
  }
}, 20000);

it("seeks exact bulk write keys and handles dense tied expirations alongside sparse owners", async () => {
  const { api, ctx, first, provision, database, cache } = await sessionFixture({
    secondary: true,
    preserve: true,
  });
  const second = await provision("second");
  const third = await provision("third");
  const other = await api.createSession(second);
  database.exec(await readFile("migrations/enterprise-session-indexes.sql", "utf8"));
  const expiry = new Date(Date.now() + 3600000);
  database
    .prepare(
      "WITH RECURSIVE x(n) AS (select 1 UNION ALL SELECT n+1 from x WHERE n<550) insert into session(id,token,expiresAt,createdAt,updatedAt,userId) select 'test'||n,'test'||n,?,'2025-01-01T00:00:00.000Z','2025-01-01T00:00:00.000Z',? from x"
    )
    .run(expiry.toISOString(), first);
  const queries: string[] = [];
  const prepare = database.prepare.bind(database);
  database.prepare = (sql) => {
    if (/^select .*where .*"antfly(Session|Profile)Version" =/i.test(sql)) queries.push(sql);
    return prepare(sql);
  };
  expect(
    await ctx.adapter.updateMany({
      model: "session",
      where: [{ field: "userId", value: first }],
      update: { userAgent: "batch" },
    })
  ).toBe(550);
  expect(
    await ctx.adapter.updateMany({
      model: "user",
      where: [{ field: "id", operator: "in", value: [first, second, third] }],
      update: { name: "after" },
    })
  ).toBe(3);
  expect(queries).toHaveLength(4);
  for (const query of queries) {
    const plan = prepare(`EXPLAIN QUERY PLAN ${query}`)
      .all(...(query.match(/\?/g) ?? []).map(() => 1))
      .map((r) => r.detail)
      .join(" ");
    expect(plan).toMatch(/SEARCH .*antfly_(session|profile)_publication/);
    expect(plan).not.toMatch(/TEMP B-TREE/);
  }
  const refs = JSON.parse(cache.get(`active-sessions-${first}`) ?? "[]");
  expect(new Set(refs.map((r: { token: string }) => r.token)).size).toBe(550);
  for (const { token } of refs) {
    const value = JSON.parse(cache.get(token) ?? "{}");
    expect(value.session.userAgent).toBe("batch");
    expect(value.user.name).toBe("after");
  }
  expect((await api.findSession(other.token))?.user.name).toBe("after");
  expect(cache.has(`active-sessions-${third}`)).toBe(false);
}, 15000);

it("reconciles original and committed keys for direct adapter session writes", async () => {
  const { api, ctx, cache, first, provision, revoked } = await sessionFixture({
    secondary: true,
    preserve: true,
  });
  const other = await provision("other");
  const token = secret();
  const now = new Date();
  const expiresAt = new Date(now.getTime() + 60000);
  await ctx.adapter.create({
    model: "session",
    data: { token, userId: first, expiresAt, createdAt: now, updatedAt: now },
    select: ["id"],
  });
  expect(cache.has(token)).toBe(true);
  const replacement = secret();
  await ctx.adapter.update({
    model: "session",
    where: [{ field: "token", value: token }],
    update: { token: replacement },
  });
  expect(cache.has(token)).toBe(false);
  expect(JSON.parse(cache.get(`active-sessions-${first}`) ?? "[]")).toEqual([
    { token: replacement, expiresAt: expiresAt.getTime() },
  ]);
  await ctx.adapter.updateMany({
    model: "session",
    where: [{ field: "userId", value: first }],
    update: { userId: other },
  });
  expect(cache.has(`active-sessions-${first}`)).toBe(false);
  expect(JSON.parse(cache.get(`active-sessions-${other}`) ?? "[]")).toEqual([
    { token: replacement, expiresAt: expiresAt.getTime() },
  ]);
  expect((await api.findSession(replacement))?.user.id).toBe(other);
  expect(revoked).toEqual([]);
});

it.each([
  "response",
  "retry",
  "expired",
])("keeps an in-flight %s eviction recoverable across workers", async (stage) => {
  const { api, first, database, cache, state, options, makeBridge, ctx, bridge } =
    await sessionFixture({ secondary: true, preserve: true }, false, "bridge-first");
  const worker = makeBridge();
  const replica = await betterAuth({ ...options, plugins: [worker.plugin] }).$context;
  const { token } = await api.createSession(first);
  const where = [{ field: "token", value: token }];
  const expire = () =>
    ctx.adapter.update({ model: "session", where, update: { expiresAt: new Date(0) } });
  const pending = () => database.prepare("select count(*) n from antflySessionCleanup").get()?.n;
  if (stage === "retry") {
    state.onDelete = () => {
      throw new Error("outage");
    };
    await expire();
    expect(pending()).toBe(1);
  }
  let overlapped = false;
  state.onDelete = async (key) => {
    if (key !== token) return;
    state.onDelete = undefined;
    // Maintenance must not retire a job while another worker can still
    // overwrite the cache. A live replacement may need a later repair.
    if (stage === "expired")
      database.exec("UPDATE antflySessionCleanup SET nextAttempt='1970-01-01T00:00:00.000Z'");
    await worker.maintain();
    expect(pending()).toBe(stage === "expired" ? 0 : 1);
    await replica.adapter.update({
      model: "session",
      where,
      update: { expiresAt: new Date(Date.now() + 60000), userAgent: "restored" },
    });
    overlapped = true;
    state.onSet = async (key) => {
      if (key === token) throw new Error("publication failed");
    };
  };
  if (stage === "retry") await expect(bridge.maintain()).rejects.toThrow("maintenance pending");
  else await expire();
  expect(overlapped).toBe(true);
  expect(cache.has(token)).toBe(false);
  expect(pending()).toBe(1);
  state.onSet = undefined;
  database.exec("UPDATE antflySessionCleanup SET nextAttempt='1970-01-01T00:00:00.000Z'");
  await worker.maintain();
  expect(JSON.parse(cache.get(token) ?? "{}").session?.userAgent).toBe("restored");
  expect(pending()).toBe(0);
});

it.each([
  false,
  true,
])("repairs a delayed publication after a cache failure (expired=%s)", async (expired) => {
  const { api, first, database, cache, state, options, makeBridge } = await sessionFixture(
    { secondary: true, preserve: true },
    false,
    "bridge-first"
  );
  const worker = makeBridge();
  const replica = await betterAuth({ ...options, plugins: [worker.plugin] }).$context;
  const { token } = await api.createSession(first);
  const pending = () => database.prepare("select count(*) n from antflySessionCleanup").get()?.n;
  let overlapped = false;
  state.onSet = async (key) => {
    if (key !== token) return;
    state.onSet = undefined;
    if (expired)
      database.exec("UPDATE antflySessionCleanup SET nextAttempt='1970-01-01T00:00:00.000Z'");
    await worker.maintain();
    expect(pending()).toBe(expired ? 0 : 1);
    await replica.internalAdapter.updateSession(token, { userAgent: "later" });
    overlapped = true;
    state.onSet = async (k) => {
      if (k === token) throw new Error("repair unavailable");
    };
  };
  await api.updateSession(token, { userAgent: "early" });
  expect(overlapped).toBe(true);
  expect(JSON.parse(cache.get(token) ?? "{}").session?.userAgent).toBe("early");
  expect(pending()).toBe(1);
  state.onSet = undefined;
  await worker.maintain();
  expect(JSON.parse(cache.get(token) ?? "{}").session?.userAgent).toBe("later");
  expect(pending()).toBe(0);
});

it("reconciles delayed evictions with a newer committed session across replicas", async () => {
  const { api, first, database, cache, state, options, makeBridge, provision, ctx } =
    await sessionFixture({ secondary: true, preserve: true }, false, "bridge-first");
  const other = await provision("other");
  const replica = await betterAuth({ ...options, plugins: [makeBridge().plugin] }).$context;
  const { token } = await api.createSession(first);
  const where = [{ field: "token", value: token }];
  const expiresAt = new Date(Date.now() + 60000);
  // The deletion has committed but its cache request returns after the
  // replacement is already visible to a different replica.
  state.onDelete = async (key) => {
    if (key !== token) return;
    state.onDelete = undefined;
    await replica.adapter.update({
      model: "session",
      where,
      update: { expiresAt, userId: other, userAgent: "active" },
    });
    expect(cache.has(token)).toBe(true);
  };
  await ctx.adapter.update({ model: "session", where, update: { expiresAt: new Date(0) } });
  expect(JSON.parse(cache.get(token) ?? "{}").session?.userAgent).toBe("active");
  expect(cache.has(`active-sessions-${first}`)).toBe(false);
  expect(JSON.parse(cache.get(`active-sessions-${other}`) ?? "[]")).toEqual([
    { token, expiresAt: expiresAt.getTime() },
  ]);
  expect(database.prepare("SELECT id FROM antflySessionCleanup").all()).toEqual([]);
});

it("reconciles a preserved session restored after expiration in the same transaction", async () => {
  const { ctx, api, cache, first, bridge, database } = await sessionFixture({
    secondary: true,
    preserve: true,
  });
  const { token } = await api.createSession(first);
  const where = [{ field: "token", value: token }];
  const expiresAt = new Date(Date.now() + 60000);
  await ctx.adapter.transaction(async (tx) => {
    await tx.update({ model: "session", where, update: { expiresAt: new Date(0) } });
    await tx.update({ model: "session", where, update: { expiresAt, userAgent: "current" } });
  });
  expect(JSON.parse(cache.get(token) ?? "{}").session?.userAgent).toBe("current");
  expect(JSON.parse(cache.get(`active-sessions-${first}`) ?? "[]")).toEqual([
    { token, expiresAt: expiresAt.getTime() },
  ]);
  await bridge.maintain();
  expect(database.prepare("SELECT id FROM antflySessionCleanup").all()).toEqual([]);
});

it("mirrors and revokes incrementOne with an empty predicate while update stays a no-op", async () => {
  const { ctx, api, first, cache, revoked, owners } = await sessionFixture({
    secondary: true,
    preserve: true,
  });
  const { id, token } = await api.createSession(first);
  const target = { model: "session", where: [] };
  const expired = { expiresAt: new Date(0) };
  expect(await ctx.adapter.update({ ...target, update: expired })).toBeNull();
  expect(revoked).toEqual([]);
  expect(cache.has(token)).toBe(true);
  await ctx.adapter.incrementOne({
    model: "user",
    where: [],
    increment: {},
    set: { name: "published" },
  });
  const name = JSON.parse(cache.get(token) ?? "{}").user?.name;
  const row = await ctx.adapter.incrementOne<{ id: string }>({
    ...target,
    increment: {},
    set: expired,
  });
  expect(row?.id).toBe(id);
  expect(revoked).toEqual([owners.get(first)]);
  expect(cache.has(token)).toBe(false);
  expect(cache.has(`active-sessions-${first}`)).toBe(false);
  expect(name).toBe("published");
});

it("keeps a single session update scoped to the published row for non-unique filters", async () => {
  const { ctx, api, first, cache, database } = await sessionFixture({
    secondary: true,
    preserve: true,
  });
  const sessions = [await api.createSession(first), await api.createSession(first)];
  const row = await ctx.adapter.update<{ id: string }>({
    model: "session",
    where: [{ field: "userId", value: first }],
    update: { userAgent: "single" },
  });
  expect(database.prepare("SELECT id FROM session WHERE userAgent='single'").all()).toEqual([
    { id: row?.id },
  ]);
  for (const { id, token } of sessions) {
    const session = JSON.parse(cache.get(token) ?? "{}").session;
    expect(session.userAgent === "single").toBe(id === row?.id);
  }
});

it("publishes guarded incrementOne profile and token changes without revoking a renewal", async () => {
  const { ctx, api, cache, first, revoked } = await sessionFixture({
    secondary: true,
    preserve: true,
  });
  const { id, token } = await api.createSession(first);
  const replacement = secret();
  await ctx.adapter.transaction(async (tx) => {
    await tx.incrementOne({
      model: "user",
      where: [{ field: "id", value: first }],
      increment: {},
      set: { name: "changed" },
    });
    await tx.incrementOne({
      model: "session",
      where: [{ field: "id", value: id }],
      increment: {},
      set: { token: replacement },
    });
  });
  expect(cache.has(token)).toBe(false);
  expect(JSON.parse(cache.get(replacement) ?? "{}").user?.name).toBe("changed");
  expect(revoked).toEqual([]);
});

it.each([
  "deleteMany",
  "updateMany",
] as const)("rejects a concurrent session reassignment during direct %s", async (method) => {
  const { api, ctx, first, provision, database, revoked } = await sessionFixture({
    secondary: true,
    preserve: true,
  });
  const other = await provision("other");
  const { id } = await api.createSession(first);
  const prepare = database.prepare.bind(database);
  let changed = false;
  database.prepare = (sql) => {
    if (!changed && /^(update|delete from) "session"/i.test(sql)) {
      changed = true;
      prepare("UPDATE session SET userId=?,antflySessionVersion=? WHERE id=?").run(
        other,
        secret(),
        id
      );
    }
    return prepare(sql);
  };
  const target = { model: "session", where: [{ field: "id", value: id }] };
  await expect(
    method === "deleteMany"
      ? ctx.adapter.deleteMany(target)
      : ctx.adapter.updateMany({ ...target, update: { expiresAt: new Date(0) } })
  ).rejects.toThrow("Antfly directory changed");
  expect(changed).toBe(true);
  expect(prepare("SELECT userId FROM session WHERE id=?").get(id)?.userId).toBe(first);
  expect(revoked).toEqual([]);
});
