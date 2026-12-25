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

### Delivery and revocation

Apply the generated Better Auth migration before starting the new workers. For an existing `antflyIdentityProjection` table, backfill the required columns below and index `nextAttempt`. Stop old workers first so they cannot process a revocation as a role assignment.

| Column | Initial value |
|---|---|
| `expectedGeneration` | Empty string |
| `attempts` | 0 |
| `nextAttempt` | UTC string `1970-01-01T00:00:00.000Z` |

For existing session tables the generated migration adds a nullable string field named `antflySessionVersion`. On PostgreSQL and SQLite the equivalent change for the default table is `ALTER TABLE "session" ADD COLUMN "antflySessionVersion" TEXT`. Apply this once, before starting the new bridge. Existing rows can keep NULL. Use the bridge's adapter for session writes. Every update advances the version, including profile edits and renewals. Independent writers must also assign a fresh version in the same write.

The generated migration adds a nullable string `user.antflyProfileVersion` and a table called `antflySessionIndex` with a unique user foreign key and a version string. Apply it before starting any new workers. Drain older cache writers before enabling secondary storage. The bridge creates one index row lazily per owner, and account deletion removes it by cascade.

The plugin migration also creates `antflySessionCleanup`. For an existing table, stop earlier cache writers and maintenance workers before upgrading. Apply the generated migration to add a nullable lease ID. On PostgreSQL and SQLite the equivalent change for the default table is `ALTER TABLE "antflySessionCleanup" ADD COLUMN "leaseId" TEXT`. Existing jobs keep their encrypted payloads and due times.

With secondary storage, the bridge records encrypted cache keys in that table in the same transaction as each session change. Publication and eviction use separate queue partitions so older eviction workers leave publication jobs alone. All workers must share the Better Auth secret configuration. Keep previous secret versions available until their pending jobs have drained. When upgrading, update maintenance workers before enabling the new writers. They can read existing jobs as well as pending owner lookups and index repairs.

At startup the bridge copies each provider’s group mappings and indexes its approved role IDs. Recreate the bridge after changing those mappings so validation and delivery use the same configuration.

Login, token issuance and targeted retries use the unique projection key for each of the three sources. On PostgreSQL and SQLite, apply [the delivery indexes](migrations/enterprise-delivery-indexes.sql) and [the session paging indexes](migrations/enterprise-session-indexes.sql) after the plugin and session migrations. The `(userId, id)` index lets account cleanup seek directly to each page. Reapply the session index script on upgrades. The `(userId, expiresAt, id)` index lets live-session queries skip preserved history and page through ties by ID. The session script also installs two partial indexes on `(antflySessionVersion, id)` and `(antflyProfileVersion, id)`. Apply these after both version columns exist and before enabling bulk writers with secondary storage. If you use the OAuth provider, also apply [the OAuth session indexes](migrations/enterprise-oauth-indexes.sql) after creating the provider tables. Adjust identifiers for custom table or column names. On large live PostgreSQL installations build each index with `CREATE INDEX CONCURRENTLY` outside a transaction.

SCIM and SSO stage changes in the application transaction. After commit, a SCIM write that changes one account attempts delivery for that account only. Reads never drain the queue. Changes to multiple accounts and retries depend on the durable worker. For background delivery, schedule `await bridge.maintain()` every few seconds, allowing the previous run to finish first. The worker selects up to 100 users, prioritizing up to 80 due revocations or disables before filling the remaining slots in due-time order. It runs up to eight users concurrently and processes each user's revocation, SCIM and SSO in that order. It also runs up to eight bounded native roster cleanup requests. Use `bridge.flush()` for projection delivery alone. Both report failures after making progress on independent users. Monitor pending rows, attempt counts and errors. Retries use exponential backoff with jitter. A fresh login or token request checks that user's pending work immediately and fails if delivery cannot finish.

The plugin stages a native credential generation change in the transaction that ends a live database session. Direct adapter deletes and expiry updates use the previous expiration time to distinguish logout from pruning expired history. An explicit expiration update can include other fields. Supply a JavaScript `Date` for `expiresAt`. With secondary storage, set `session.storeSessionInDatabase: true`. The plugin rejects cache-only session storage during initialization. With `session.preserveSessionInDatabase: true`, Better Auth ends live sessions by updating their expiration. That update stages the same revocation. Renewals and repeated logouts of expired sessions leave the generation unchanged.

Better Auth’s account-wide logout, password changes that revoke sessions, “revoke other sessions” and direct session deletion all run the application and plugin hooks for each live session. “Revoke other sessions” keeps the current session. A veto preserves the affected session. Deleting an application user stages deactivation and clears credentials in the same transaction. Deactivation covers every logout for that account in the same transaction. A session veto blocks the entire account deletion. If a user hook vetoes deletion after sessions have ended, their revocation still commits. Earlier pending revocations retain their generation checks. Rollbacks publish nothing.

The bridge processes up to 100 sessions per batch in one transaction. Live sessions in preserved history are visited in expiration order. Physical account-wide logout uses ID order. For a multi-row selection the bridge verifies each ID, token and owner together after hooks run. Guarded writes check the association version and expiration boundary and roll back on a conflict. Each batch writes approved live sessions separately from expired rows, splitting legacy NULL versions from versioned rows where needed. It removes already-expired rows during physical deletion without rerunning logout hooks or advancing the native generation. Preserved sessions retain their audit rows.

Register `bridge.plugin` first as shown above. Better Auth initializes plugins in order. The bridge rejects an already initialized OAuth provider to prevent a second set of grant writes after commit. When secondary storage is read-only, registering the bridge first also lets it wrap the cache for this instance without modifying the supplied object. Application hooks always read the live transaction. The bridge reads grants in session order using the `(sessionId, id)` indexes. It looks ahead by one page for small sessions and pages through large sessions by grant ID. It revokes access and refresh grants in batches of up to 256 before deleting or expiring the approved sessions. It leaves previously revoked grants and refresh grants with `offline_access` alone. A grant write failure rolls back the transaction. The provider sends back-channel notifications after commit. Applications using only provisioning and session management can omit the OAuth provider.

In both storage modes the bridge pages through live database rows for bulk logout. The secondary index supplements those rows with cached references. A missing, incomplete or unavailable index cannot hide a live database session. Direct user deletion captures session keys before the database can cascade the delete. Bulk deletes look up projections and credentials in pages of up to 256 users, with up to 64 concurrent cache index reads. The adapter writes each changed projection individually with a version check on updates. A transaction collects session keys across adapter calls and individual logouts, deduplicates them, and persists encrypted batches before commit. Rollback discards the whole attempt.

Session creation, renewal and profile changes queue cache publication in their database transaction. This covers Better Auth's internal methods and direct `create` on sessions and `update`, `updateMany` or `incrementOne` on users and sessions through the bridge's adapter. A bulk update marks its rows with a fresh version and retrieves the affected keys in pages of 256, even if the update changes the original filter. Token and owner changes also reconcile the previous keys. Repeated profile edits in one transaction share a single scan of live session keys. Writes through a separate database client bypass this queue. Rollback discards the work. After commit the bridge processes evictions, then fetches live sessions and their owners in batches of 100 before running callbacks. Application hooks can still read the session index. The bridge replaces Better Auth 1.7's final profile cache refresh with this durable publication.

A missing, empty or malformed session index triggers a rebuild from live database rows. A multi-page owner shares one index reconciliation across publication jobs in a pass. Cold starts, profile changes and retries look up live sessions for up to 100 owners at a time. Large accounts use a separate expiration cursor, with an ID cursor for ties. Maintenance can rebuild the index without reading the cache. An index failure keeps the affected keys pending and still allows the session values to refresh.

After publication the bridge checks both the session and user profile versions. Cache index changes also advance the owner's database version conditionally. If two workers read the same version, the losing worker rebuilds the index from live database rows in expiry order. Recovery after an interrupted cache write uses the same rebuild. A delayed publisher that observes a newer version reloads the changed rows and reconciles the cache, including across replicas. It makes up to three attempts per batch and retains unresolved keys for maintenance. A retry always reads current state and removes entries for deleted or expired sessions. After eviction, the bridge checks the affected keys in batches and republishes any session restored or reassigned while deletion was in flight. This provides eventual convergence. During a cache failure or overlapping writes, readers can temporarily see old state. In preserve mode a cache miss can require a new login. Run the enterprise tests when upgrading Better Auth because the integration uses the 1.7 storage and hook protocols.

The committing request claims its cache jobs for two minutes. Maintenance claims only due jobs and checks its lease ID when it records progress or completes work. A failed first attempt releases the affected keys for immediate retry. If a worker stops, its claim expires automatically. Set the cache client's request timeout well below the lease duration. A late worker whose cache write needs repair after another worker finished queues a separate repair for the affected keys.

Each cleanup batch shares a limit of 64 concurrent cache operations across accounts. The bridge rereads each account’s index once before compacting it. When a token has no database row, the bridge records the pending lookup and saves the resolved owner before deleting the cached session. A cache error or process interruption leaves durable work for `bridge.maintain()`, which retries up to 32 eviction jobs and 32 publication jobs per run with exponential backoff. A job covers at most 256 keys. The worker removes completed keys from pending jobs and retries index repairs separately. Cached sessions may remain usable until eviction succeeds or they expire. Monitor the age and attempts of pending jobs. Better Auth’s secondary storage interface has no atomic compare-and-set for concurrent index updates.

The bridge logs failed logout callbacks and continues running the remaining callbacks. It retries cache eviction and native delivery independently. Application callbacks and the provider’s back-channel notifications are best effort and are never replayed by the worker.

Better Auth endpoints and `runWithTransaction` finish their session cleanup hooks before automatic native delivery. A bulk logout attempts delivery once per affected account. If Antfly is unavailable, the plugin logs the pending delivery for the worker to retry. Native credentials remain valid until delivery or token expiry. The plugin decorates Better Auth 1.7’s internal adapter at initialization and depends on its transaction context, deletion hooks, OAuth provider queries and session index format. Run the enterprise tests before upgrading Better Auth.

Run the durable worker even when using automatic delivery. It persists the observed native generation before submitting the change. If a response is lost, a later worker can confirm the generation advanced and acknowledge the intent without revoking a new login. A deactivation followed by reactivation during an outage still invalidates earlier credentials when delivery resumes.

Use `bridge.revoke(userId)` for account-wide logout and `bridge.deactivate(userId)` on organization offboarding. Both operations and SCIM deactivation persist the intent, clear database-backed sessions and OAuth credentials, and record cleanup for Better Auth’s configured secondary storage in one transaction. Applications remain responsible for any independent caches outside Better Auth.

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
