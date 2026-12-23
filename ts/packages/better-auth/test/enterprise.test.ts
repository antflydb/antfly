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
import { writeFile } from "node:fs/promises";
import { DatabaseSync } from "node:sqlite";
import { oauthProvider } from "@better-auth/oauth-provider";
import { scim } from "@better-auth/scim";
import { sso } from "@better-auth/sso";
import { betterAuth } from "better-auth";
import { getMigrations } from "better-auth/db/migration";
import { testUtils } from "better-auth/plugins";
import { jwt } from "better-auth/plugins/jwt";
import { expect, it } from "vitest";
import { antflyEnterprise } from "../src/enterprise.js";

const role = "b".repeat(32);
const issuer = "https://login.example/api/auth";
const audience = "https://database.example";
const directory = "a".repeat(32);
const secret = () => randomBytes(32).toString("hex");
const native = process.env.ANTFLY_TEST_BETTER_AUTH_NATIVE;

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
  const transport: typeof fetch = async (input, init) => {
    const req = new Request(input, init);
    const path = new URL(req.url).pathname;
    expect(path).toContain(`/identity/v1/directories/${directory}`);
    expect(req.redirect).toBe("error");
    const user = { id: "c".repeat(32), active, identity: { issuer, subject } };
    const body =
      req.method === "POST"
        ? ((await req.clone().json()) as {
            expected_revision: string;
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
    if (path.endsWith("/resolve")) {
      if (!active) return Response.json({}, { status: 404 });
      return Response.json({
        user,
        credential_generation: String(generation),
        authorization_revision: String(revision),
        group_external_ids: [],
      });
    }
    if (!body) throw Error("missing command");
    expect(body.expected_revision).toBe(String(revision));
    if (body.change.op === "put_user") subject = body.change.identity.subject;
    if (body.change.op === "activate_user") active = true;
    if (body.change.op === "deactivate_user") active = false;
    if (body.change.op === "revoke_credentials") generation++;
    return Response.json({ revision: String(++revision), id: user.id });
  };
  let account = "";
  const enterprise = antflyEnterprise({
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
    const replay = (active: boolean) =>
      ctx.adapter.transaction((db) =>
        enterprise.scim.projection.reconcileUser(
          {
            provisioningDomainId: "org",
            userId: account,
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
  } finally {
    database.close();
  }
}, 30000);
