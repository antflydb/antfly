# Antfly identity service

This optional Go binary handles one identity provider and one SCIM directory per deployment. Applications connect directly to Antfly. An OAuth provider that issues compatible access tokens can skip this service and use the [server configuration](../../../docs/reference/auth.md#direct-oauth-access-tokens).

## Run a single instance

Build with `go install ./cmd/antfly-identity`. Terminate HTTPS at a local reverse proxy, preserve the public host and Origin, and forward requests to the loopback listener. Limit device starts and polls at the edge. Keep login query strings, request bodies, tokens and cookies out of logs. Protect the directory and signing key with permissions limited to the service account.

Use an RSA PKCS#8 PEM private key (2048, 3072 or 4096 bits). Configure file references in `identity.json`.

```json
{
  "Issuer": "https://login.example.com",
  "Audience": "antfly-production",
  "DirectoryFile": "/var/lib/antfly-identity/directory.json",
  "SigningKeyFile": "/run/secrets/identity-signing.pem",
  "SAMLMetadataFile": "/etc/antfly-identity/idp.xml"
}
```

Supply a random directory-specific bearer credential of at least 32 bytes through `ANTFLY_SCIM_TOKEN`. Then run `antfly-identity serve --config identity.json`.

* For SAML, install trusted IdP metadata, import `https://login.example.com/metadata` into the IdP, use HTTP Redirect for sign-in and HTTP POST to `/acs`. Require signed assertions with persistent NameID. Login starts at the service. Unsolicited responses have no pending request.
* For OIDC, replace `SAMLMetadataFile` with `OIDCIssuer` and `ClientID`, set `ANTFLY_OIDC_CLIENT_SECRET` and register `https://login.example.com/callback`. The service uses authorization code with PKCE and verifies nonce and issuer.
* Treat a provider change as a new directory. An existing file records its upstream identity namespace. Preserve that file and the signing key across restarts. Only one writer can open the file. Pending device authorizations expire in ten minutes and are lost at restart.
* Configure [verification key discovery](../../../docs/reference/auth.md#verification-keys) or distribute `/jwks` over authenticated HTTPS to each database. Use `AdditionalJWKSFile` to publish overlapping public keys during rotation.

## Provision users and groups

Configure SCIM at `https://login.example.com/scim/v2` with the dedicated bearer credential. The service supports Users, Groups, ServiceProviderConfig, Schemas and ResourceTypes, equality filters and 1-based pagination up to 200 entries. Mutations use POST, PUT, PATCH and DELETE. User deletion deactivates the record. Group membership uses the returned SCIM user ID.

PATCH accepts `add` and `replace` with an explicit path or an object containing distinct attribute names. Attribute names are case-insensitive. Every `remove` requires an explicit path, including removals that supply a member array. A malformed operation fails the complete request.

1. POST a user with `{"userName":"alice","externalId":"immutable-idp-subject","active":true,"region":"west"}`. Map the exact persistent SAML NameID or OIDC subject to externalId. Email changes do not relink identities.
2. POST a group with `{"displayName":"Readers","externalId":"engineering","members":[{"value":"returned-user-id"}]}`. Use the immutable group externalId in Antfly role mappings.
3. Run `antfly-identity token --issuer https://login.example.com` for a bearer token, or `antfly-identity psql --issuer https://login.example.com --host db.example.com` for a TLS-protected PostgreSQL endpoint. The CLI uses database `default`. Enter the code in the browser and sign in. Use `login` first to opt in to a renewable login.
4. PATCH the user with `{"Operations":[{"op":"replace","path":"active","value":false}]}`. Deactivation clears memberships. Reactivation needs an explicit active update and a new roster assignment. Login cannot create, adopt or reactivate a directory entry.

## Assignment sources

SCIM controls account activation. By default all groups come from SCIM. To grant independent access, add an optional mapping to the service configuration and restart it.

```json
{
  "Assignments": {
    "Manual": {"returned-user-id": ["support"]},
    "GroupClaim": "groups",
    "SSO": {"immutable-idp-group-id": "oncall"}
  }
}
```

Map `manual:support` and `sso:oncall` to database roles separately. The service reserves these prefixes. Manual entries use local immutable IDs. SSO entries match exact group values in a verified OIDC ID token or the named SAML attribute. Both require an active, explicitly provisioned account. Group removal leaves other assignment sources intact. Deactivation discards SCIM memberships and invalidates approved device codes. Explicit reactivation allows independent assignments again on a new login. Review manual configuration and upstream groups before reactivation. The service never links by email or imports an existing local database account.

## Embedding, storage and expiry

With `NewWithAdapters`, set `Adapters.OpenStorage` to open a scoped [Storage](storage.go) handle. Leave `DirectoryFile`, `GrantFile`, `OpenDirectory` and `Sessions` unset for this mode. The service handles SCIM authentication, filtering and patch syntax. The backend provides conditional directory writes, membership checks, device approval, replay protection, atomic redemption, refresh rotation and family revocation. The opener receives the public issuer, audience, upstream realm and client ID. Use a separate handle for each service instance. Failure to open the configured store stops startup.

Both built-in stores resolve the account and prepare a signed response before consuming an approved device code or rotating a refresh token. A temporary lookup or signing failure leaves the grant available for retry until its deadline. A confirmed invalid account retires the grant. Custom adapters can implement `CheckedDirectoryLookup`, `CheckedDeviceStore` and `CheckedRefreshStore` to preserve this behavior. Upgrade metadata nodes before issuers so the native store can check the account revision and generation at commit.

The default `OpenFileStorage` implementation supports one process. It keeps pending devices in memory and writes directory and grant snapshots under exclusive file locks. Earlier partial adapters still require a grant file. A custom issuer owns key overlap and publication and must issue the configured audience.

In file mode each exchange checks the directory again and emits a five-minute RS256 access token. Previously issued tokens remain usable until expiry at the database. This file store targets small single-process deployments. It rewrites an atomic snapshot on each mutation. Run `go test -race ./...` for local signed SAML, OIDC, device login, SCIM and credential tests.

## Replicated native storage

Configure the [protected native catalog](../../../docs/design/enterprise-identity.md) with the exact upstream realm and set the database OAuth verifier's `managed_directory` to the same directory ID. Use `managed_subject` set to `principal`. Replace both file settings in the service configuration with the following entry.

```json
{
  "Native": {
    "Origin": "https://metadata-leader.example.com",
    "Directory": "10000000000000000000000000000001"
  }
}
```

Supply `ANTFLY_IDENTITY_SERVICE_TOKEN` and `ANTFLY_IDENTITY_ENCRYPTION_KEY` from the secret store. The encryption key is 32 random bytes encoded as 64 hex digits. Use distinct values for the inbound SCIM credential, native bearer, encryption key and signing key. Mount the signing key read-only. All issuer replicas need the same issuer, audience, IdP, OAuth client, native directory, encryption key and overlapping signing keys. Configure HTTPS termination, forwarded public origin and aggregate rate limiting on the load balancer. Sticky sessions are unnecessary.

Directory updates are conditional. Reload a conflicting SCIM resource before reapplying a patch. For multiple directories, configure a separate service deployment or handle for each directory, with its own service bearer and encryption key. The server accepts arrays for both `antfly.identity.config` and `antfly.oauth.config`.

The service encrypts each device, browser proof, assertion, refresh reference and family head separately with AES-GCM. The directory, scope, record key, version and expiration are authenticated. Related changes commit atomically. Only a definite version conflict permits a retry. A lost response fails closed. Expired records are unusable immediately and reclaimed in bounded batches. Call `Close` to stop the handle's collection worker. Protect the persistent scope binding and back up the encryption key separately. A mismatched key stops startup. For file or previous snapshot deployments, provision a fresh native directory and require new logins at cutover.

Managed access tokens carry the directory ID, effective authorization revision and credential generation. Antfly resolves native groups, native roles and region from the catalog. Only issuer-owned `manual:` and `sso:` contributions travel in `groups`, which is empty for catalog-only users. The file backend continues to issue self-contained grants.

Deactivation immediately invalidates memberships. The service wakes its cleanup worker after offboarding and checks for pending work every minute when idle. Each maintenance request handles up to eight deactivated user links and up to 64 members from a retired roster. During a backlog the worker waits 100 ms between successful batches. If an issuer stops, another replica can continue from the catalog.

Native deactivation and credential revocation invalidate old authority at the next database checkpoint, including commit. Unrelated provisioning leaves sessions valid. Revoking a refresh family stops future refreshes. For database-wide invalidation of one user's credentials, submit `revoke_credentials` through a separate authorized administrator.

The native adapter sends incremental group additions and removals as one conditional `patch_members` change. A successful incremental PATCH returns 204 unless `attributes` requests a response body. A removal with a filtered member path or an explicit array removes only the selected members. An empty removal array leaves the roster unchanged. To clear a roster, remove the members attribute without a value or replace it with an explicit empty array. Null removal values (including on filtered paths) and missing or null replacement values return 400. If a filtered removal also supplies a member array, every entry must match the filter exactly. An empty array removes nothing. POST, PUT and PATCH require exactly one JSON document. The 2 MiB request limit includes trailing whitespace. Both adapters validate and fold all operations in order before writing, including additions after a replacement.

Incremental PATCH requests use the group revision. If the client requests members, the native adapter requests the committed roster with `return_group`. The runtime includes concurrent deactivations visible at commit. Unrelated profile writes do not invalidate the patch. A stale group returns 409. The adapter never retries an ambiguous write. Upgrade all metadata nodes before enabling this adapter. Custom stores can implement `ProjectedMembershipStore` to return the committed group in one operation. Group replacements and membership patches share a 25-second deadline across preparation and any retries after a confirmed conflict. An earlier caller deadline always applies. HTTP 413 means the request or atomic change exceeds capacity. Split large changes into smaller add/remove requests. For large groups, prefer metadata reads and incremental changes over requesting the entire roster.

SCIM group lists support `excludedAttributes=members` for clients that only need group metadata. Native pages may stop before the requested count to keep the encoded response within 4 MiB. Advance `startIndex` by `itemsPerPage` until you have consumed `totalResults`. The Go adapter retries an oversized list from older servers with a smaller count at the same offset.

## Saved logins and clients

```sh
antfly-identity login --issuer https://login.example.com
antfly-identity psql --issuer https://login.example.com --host db.example.com
antfly-identity logout --issuer https://login.example.com
```

`login` requests `offline_access`. It stores one login per issuer in the OS user configuration directory under `antfly-identity`. Pass `--session-file` consistently for separate accounts. Use a private directory on local disk. The file contains plaintext credentials with owner-only permissions on Unix. Use a restrictive directory ACL on Windows. Commands serialize refreshes across processes. Concurrent SDK callers share one fill per issuer and file. Fresh reads check file identity, mode, size and modification time without taking the writer lock. Use atomic file replacement when changing the login outside the CLI. The in-memory cache retains only access tokens, never refresh tokens. `token` prints only the access token. Without a saved session, `token` and `psql` use a single interactive authorization and leave no credentials on disk.

The access token lasts five minutes. A saved login can rotate refresh tokens for up to eight hours from redemption. Each exchange uses the current SCIM and manual assignments. An SSO-only role requires another interactive login after its access token expires. An exchange that cannot fit a full access token before the deadline requires a new login. Reusing a spent refresh token revokes the entire chain. If a response is lost, log in again. `logout` deletes the file and requests revocation. If the server is unavailable it reports an error and the remote grant may remain valid. Close affected pools and discard other copies of the token.

Use `sdk.WithTokenSource(session.Token)` for request-only authentication. For automatic recovery, install `session.DatabaseTransport("https://db.example.com", nil)` as the transport of the SDK’s HTTP client and omit the token editor. It authenticates only that HTTPS origin, preserves explicit credentials and retries only a bodyless GET or HEAD once after the server reports a stale revision. A write returns its original response. Custom clients can call `session.Refresh(ctx, rejectedAccessToken)` after that same signal. A newer saved login is never rotated by an old rejection.

For pgx v5 import `github.com/antflydb/antfly/go/pkg/identity/pgxauth` and configure each user and destination separately.

```go
session := identity.Session{Issuer: "https://login.example.com"}
cfg, err := pgxpool.ParseConfig("postgres://db.example.com/default?sslmode=verify-full")
if err != nil {
    return err
}
if err := pgxauth.Configure(cfg, session.DatabaseCredential); err != nil {
    return err
}
pool, err := pgxpool.NewWithConfig(ctx, cfg)
if err != nil {
    return err
}
defer pool.Close()
conn, err := pgxauth.Acquire(ctx, pool)
if err != nil {
    return err
}
defer conn.Release()
```

The hook obtains a credential on each physical connection, requires one verified TLS endpoint and discards connections within five seconds of expiry on checkout or return. Work already in progress can fail at the server deadline. During login, SQLSTATE `28A01` marks only the rejected credential for rotation on the next physical connection. `pgxauth.Acquire` retries that failed login once. Direct pool methods can return the first login error. The driver hook never retries a statement or transaction. Close the pool before changing accounts. Use ordinary transactions within the role’s table grants. If the token expires or the server’s local authorization revision changes, reconnect with a current token. Check the outcome of an interrupted commit before retrying a write. Two-phase commit requires a local catalog identity.

## State and operations

* Keep the directory, the grant file (default `DirectoryFile` plus `.grants`) and their locks on persistent local storage with a single writer. The legacy `OpenDirectory` adapter without a directory path must specify `GrantFile`. The grant file binds the issuer, audience, IdP and client. It stores digests of assertion IDs, verified OIDC tokens and refresh credentials, plus account references, versions and deadlines. Its limit is 65,536 unexpired records including spent rotations. Both snapshots have a 64 MiB size ceiling. A SCIM change that would exceed the directory limit returns 413. The previous snapshot stays available for reads and smaller writes. After an uncertain write failure, check storage and restart. Preserve the latest files. Restoring an older snapshot can restore revoked authorization.
* On upgrade, stop the existing writer and protect the directory with mode 0600. Keep the same issuer and subject mapping. Start the new binary and check discovery, authorization and deactivation on a test user. Rolling back to a version without refresh requires stopping the new writer, retaining the latest directory, retiring its refresh grants and asking users to sign in again. Avoid reusing a stale grant file. If replay history is lost, keep sign-in offline until previously accepted assertions and ID tokens expire. This service rejects replay deadlines more than 24 hours ahead.
* `RequestsPerMinute` defaults to 1,800 per route category per process. The service returns 429 and `Retry-After` above that limit. Keep per-source controls on the HTTPS proxy. The device endpoint advertises a five-second polling interval and increases it after early retries.
* Add `--metrics-listen 127.0.0.1:9098` to expose `/metrics` on a separate loopback listener. Inspect `antfly_identity_requests_total` by route and outcome. The declined series includes pending device polls. Audit logs record provisioning, approval, issuance, replay, revocation and denials. Keep both listeners' request logs free of credentials and query strings.
* `testdata/okta.json` and `testdata/entra.json` contain synthetic provisioning sequences. Map immutable external IDs explicitly in each provider. Validate the real tenant's attribute mappings, SAML NameID or OIDC subject, provisioning and offboarding before production use.
