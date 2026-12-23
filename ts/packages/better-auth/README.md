# @antfly/better-auth

Better Auth persistence and owner-scoped document search for Antfly. Embedded and remote entry points share the custom adapter, schema checks, and restricted content API.

Initial release candidate (Node 24+):

```sh
npm install @antfly/better-auth@0.1.0-rc.1 @antfly/embedded@0.3.0-rc.6 better-auth@~1.7.14
```

For remote apps, omit the embedded package and install `@antfly/sdk@^0.2.2`. Use Antfly server 0.3.0-rc.6 or a later compatible release. Explicit embedded versions avoid the npm `latest` setup placeholder.

```ts
import { betterAuth } from "better-auth";
import { getDatabase, antflyAdapter, prepareAuthSchema, authDefaults } from "@antfly/better-auth/embedded";
const db = await getDatabase("./data/app.aflite");
const options = { ...authDefaults, secret: process.env.BETTER_AUTH_SECRET, baseURL: "http://localhost:3000", database: antflyAdapter(db) };
await prepareAuthSchema(db, options);
const auth = betterAuth(options);
```

[Complete guide](https://github.com/antflydb/antfly/blob/main/docs/guides/app-login.mdx) · [Express example](https://github.com/antflydb/antfly/tree/main/ts/examples/express-auth) · [Next.js remote example](https://github.com/antflydb/antfly/tree/main/ts/examples/nextjs-auth)

Requires Better Auth 1.7.14+ within the 1.7 minor. Embedded requires Node 24+ and a persistent macOS arm64 or glibc Linux arm64/x64 host. Use remote Antfly for Node serverless applications. Keep native files on one persistent process, and use a stable API owner for remote SQL connections.

`pnpm test` runs transport/fault tests. `pnpm test:integration` requires a current `ANTFLY_LIBRARY` and runs native auth flows plus the upstream adapter suite. Build dependencies (`@antfly/sdk`, `@antfly/embedded`) first. Run `ANTFLY_AUTH_TEST_BINARY=/absolute/path/to/antfly pnpm test:remote` to exercise the remote transport and the same upstream suite; the fixture starts isolated disposable standalone servers. `AUTH_APP_URL=http://localhost:3000 node test/http-smoke.mjs` checks either running example over HTTP. No test run publishes packages.

Before the first npm release, configure the package trusted publisher for `.github/workflows/ts-npm-publish.yml`. Zig E2E runs the supported-version native, remote, installed-package, and container checks using its shared base/full server and library artifacts. The `ts/antfly/better-auth/v*` tag requires a successful main Zig E2E qualification for that exact commit before publishing; it does not rebuild native artifacts. Publish SDK 0.2.2 and embedded/server 0.3.0-rc.6 before this integration. Auth prerelease tags publish to npm `next`; stable versions publish to `latest`.

## Enterprise federation

Use the server-only `@antfly/better-auth/enterprise` export with Better Auth 1.7.14 and matching [SSO](https://better-auth.com/docs/plugins/sso), [SCIM](https://better-auth.com/docs/plugins/scim), [JWT](https://better-auth.com/docs/plugins/jwt) and [OAuth provider](https://better-auth.com/docs/plugins/oauth-provider) packages. This path runs independently of the Go federation service. Better Auth stores application users, sessions, signing keys and pending projections in its own database. Use an adapter with real transactions and apply the plugin schema migration before serving requests.

One bridge binds one organization, SCIM connection, verified SSO provider and native directory. Give each application instance its own bridge. The example assumes the application supplies the secrets, transaction-aware immutable account lookup and live membership check.

```ts
import { antflyEnterprise } from "@antfly/better-auth/enterprise";
import { scim } from "@better-auth/scim";
import { sso } from "@better-auth/sso";
import { oauthProvider } from "@better-auth/oauth-provider";
import { jwt } from "better-auth/plugins/jwt";

const issuer = "https://login.example/api/auth";
const audience = "https://database.example";
const engineering = "30000000000000000000000000000001";
const bridge = antflyEnterprise({
  origin: "https://metadata-leader.example.com",
  directory: "10000000000000000000000000000001",
  issuer, audience, scope: "database", organizationId: "org",
  sessionToken: secrets.nativeSession,
  isMember: checkCurrentMembership,
  scim: {
    token: secrets.nativeScim, connectionId: "workforce",
    groups: { "group-42": [engineering] },
  },
  sso: {
    token: secrets.nativeSso, providerId: "corp",
    issuer: "https://idp.example", groupClaim: "groups",
    groups: { "group-42": [engineering] }, lifetimeSeconds: 300,
    lookup: ({ issuer, subject }, tx) =>
      findExplicitAccountBinding(tx.database, issuer, subject),
  },
});

const plugins = [
  bridge.plugin,
  scim({
    ...bridge.scim,
    connections: [{
      id: "workforce", provisioningDomainId: "org",
      credentials: [{ type: "bearer", id: "sync", token: secrets.inboundScim }],
    }],
  }),
  sso(bridge.sso),
  jwt({ jwks: { keyPairConfig: { alg: "RS256" } }, jwt: { issuer, audience } }),
  oauthProvider({
    loginPage: "/login", consentPage: "/consent",
    resources: [audience], scopes: ["database"], accessTokenExpiresIn: 300,
    customAccessTokenClaims: bridge.customAccessTokenClaims,
  }),
];
```

Pass `plugins` to `betterAuth`. Restrict provider registration and administrative access to trusted operators. Use the provider ID and upstream issuer together. The SSO resolver takes the verified account key, checks the explicit binding and organization membership, and maps only signed assertion attributes or verified ID token claims. A missing binding denies login. Never use email, display name, or group display name as an account key. The SCIM callback creates new Better Auth users. Link an existing account only with an explicit verified mapping.

Follow the [native configuration guide](../../../docs/design/enterprise-identity.md). The native directory issuer and JWT issuer are both `issuer` in this example. Use `managed_subject` set to `external`, `managed_directory` set to the directory ID, `jwks_uri` set to `https://login.example/api/auth/jwks` and the configured audience. Map `role-id:30000000000000000000000000000001` to an authorized local role. Supply a different bearer and authority ID for each row below. Keep secrets on the server.

| Credential | Native source | Required actions | Allowed role IDs |
|---|---|---|---|
| nativeSession | manual | identity.read, identity.resolve, identity.revoke | None |
| nativeScim | scim | identity.provision, identity.assign | Approved SCIM roles |
| nativeSso | sso | identity.assign | Approved SSO roles |

When SCIM is omitted, the SSO writer also needs `identity.provision`. The SSO resolver still requires an explicit account binding. Use the public Better Auth user ID as the OAuth subject. Request one resource and the database scope on an authorization-code grant with PKCE. Only the resulting RS256 access token is suitable for database login. Session cookies and ID tokens stay with the application.

Scope each bridge to its configured directory and issuer. Give separate directories distinct native service credentials and matching managed verifiers. The bridge uses a resource page's directory revision for provisioning and the resolved user's effective authorization revision for access tokens. A change to another user leaves existing tokens valid unless it changes a shared policy.

SCIM and SSO stage changes in `antflyIdentityProjection` inside the Better Auth transaction. The plugin flushes after commit and before token issuance. Schedule `await bridge.flush()` on a worker to retry outages and deliver batches of up to 100 pending changes. Monitor pending rows and errors. A failed delivery leaves the previous native revision in force. A deactivation followed by reactivation during an outage still invalidates earlier credentials when delivery resumes. Ordinary session deletion advances the native user generation. Use `bridge.revoke(userId)` for account-wide logout and `bridge.deactivate(userId)` on organization offboarding. Both clear database-backed application sessions and OAuth credentials for that user. Invalidate any external application session cache as part of the same offboarding workflow.

## Cloudflare Workers

The `@antfly/better-auth/workers` entry supplies `workersAdapter`,
`createWorkersAuth`, and explicit `prepareWorkersAuth` provisioning over a
server-only `AuthKeyValueStore`. Its transactions must be fenced, serializable,
atomic and durable; callbacks execute once and unknown commits are not replayed.
Cloudflare KV does not satisfy that contract. The hosted mail example implements
it with Antfly's native metadata engine and R2, with no SQLite auth database or
remote SQL server. Request-time schema checks reject configuration changes until
explicit migration. Session/identity equality queries use hashed value indexes;
unsupported compound declarations and scans beyond 4,096 candidates fail closed.

See [Antfly Mail](../../../examples/cloudflare-serverless/MAIL.md) for the two
Workers, configuration, local capture tests and live-domain requirements.
`pnpm test:workers` runs real Better Auth flows and the upstream adapter suite;
the example's `npm run test:mail-workerd` covers native persistence and ownership
in actual workerd. Workers use `nodejs_compat` for Better Auth. Node/remote SQL
entry points retain their existing APIs. Additional auth plugins still need
workflow qualification even when their schema declarations are accepted.
