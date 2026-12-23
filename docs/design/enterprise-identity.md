# Enterprise identity and provisioning

Antfly owns database principals, grants and enforcement. A federation provider authenticates people. A deployment chooses one authority for each directory. A directory administrator explicitly configures the issuer, audience, client, permitted assignment sources and group-to-role mappings.

The [OpenAPI contract](enterprise-identity.openapi.yaml) and [Zig catalog types](../../zig/pkg/antfly/src/usermgr/identity_catalog.zig) define the native storage implementation boundary. These routes are reserved for a future replicated backend. They are absent from the running server and the public data API. The [portable Go service](../../go/pkg/identity/README.md) works today with local files or an injected [storage implementation](../../go/pkg/identity/storage.go).

## Authority by deployment

| Mode | Identity and assignment authority | Database authorization and revocation |
|---|---|---|
| Local users and API keys | Native user manager | Existing password, key, incarnation and permission checks remain in force. |
| Direct external JWT | Configured OAuth issuer, optionally the Go service | Antfly verifies signatures, issuer, audience, expiry and configured mappings. Local policy changes invalidate the authorization snapshot. Upstream changes take effect on new issuance and after outstanding access tokens expire. |
| Hosted trusted principal | The hosted control plane | The gateway projects effective grants. A changed grant or disabled identity ends the SQL session on execution or heartbeat. Native checks still apply to the projected credential. |
| Managed external identity, planned | Protected native metadata, provisioned by an authorized service | Require a fresh active account, matching binding, credential generation and authorization revision before admitting work. Fail closed if authoritative state is unavailable. |

Existing Basic, API-key and trusted-principal credentials retain their original namespaces. A matching email, display name, username or group label never links accounts. The server compares an external issuer and its immutable subject exactly, including case. A SAML provider must use a persistent NameID. For OIDC use the verified subject. Neither an upstream issuer nor a client can select an existing local account by choosing a subject string.

## Protected catalog contract

Use a private, versioned metadata namespace with transactional replication and recovery. Only the identity service inside the native server may access the namespace. Exclude it from table listings, SQL relations, document routes, indexes, imports, ordinary exports, changefeeds and MCP tools. Protect snapshots and backups as credential material. Restoring an older snapshot requires fencing old credentials before admitting clients.

| Record | Identity and invariants |
|---|---|
| Directory | Immutable directory ID, allowed external issuer, writer scopes, policy revision and credential binding. |
| External mapping | Unique directory, exact issuer and immutable subject pointing to one server-generated principal ID. Retain a tombstone across deactivation. Reject reassignment and collisions. |
| Account | Stable ID, active flag, credential generation and effective authorization revision. Store mutable profile fields separately from the mapping. |
| Group | Stable ID, directory and immutable external ID. Names are presentation fields. |
| Membership and role assignment | Subject, target, source kind and authenticated authority ID. Record each independent contribution. Time-limited SSO grants carry an expiry. |
| Credential state | Scope-bound digests of one-time assertions, device and refresh keys, plus deadlines, family IDs, spent markers and generations. Protect browser challenge material. Keep signing keys and provisioning secrets in the secret store. |

Use an independent service credential with the minimum actions for one directory. Bootstrap it through an authenticated operator action. Keep it separate from the inbound SCIM bearer, signing keys, database passwords and hosted trusted-principal secret. Reject ordinary user tokens, broad data API keys, cross-directory requests and unauthorized assignment sources. A provisioning writer cannot grant itself role administration. Restrict role assignments to operator-approved target IDs. Require verified TLS and audit the writer, target, operation ID, outcome and revision. Omit secrets, assertions, credentials and full request bodies from logs.

## Mutation and lookup

1. Resolve the directory from the authenticated service scope. An external login supplies a verified issuer and subject. A missing or inactive match denies login. Provisioning is explicit.
2. Read a consistent revision and submit a single conditional mutation. Compare the revision inside the metadata transaction. Persist its operation ID, canonical request digest and result. An identical retry returns the stored result. Conflicting reuse fails. On a stale revision reload and reapply the intended change.
3. Validate membership targets and actor authority in that transaction. Replace only the authenticated writer's contributions. Effective roles are the union of live direct and group contributions. A SCIM removal preserves manual assignments and SSO contributions from other authorities. Repeated login replaces only the relevant verified SSO contributions. A profile-only edit cannot reactivate an account.
4. A policy change advances the affected effective authorization revisions, including inherited grants. A directory-wide revision is a conservative implementation. Deactivation also advances the credential generation, cancels pending approvals and invalidates existing refresh families. Membership removal and the generation change commit together. Reject stale approvals and rotations after reactivation. Never wrap counters.
5. Commit the audit event and result with the mutation. If commit is ambiguous, retry only the identical operation ID and payload. Publish no credential on uncertainty.

For example, an authorized SCIM writer that already read revision 17 can replace its group roster with the following request body. It cannot erase contributions of a different source.

```json
{
  "operation_id": "11111111111111111111111111111111",
  "expected_revision": "17",
  "change": {
    "op": "put_group",
    "id": "22222222222222222222222222222222",
    "external_id": "engineering-42",
    "display_name": "Engineering",
    "members": ["33333333333333333333333333333333"]
  }
}
```

## Federation storage boundary

The Go adapter opens one scope containing the public issuer, audience, upstream realm and OAuth client. Use one shared transactional authority per scope. The provider handles SAML, OIDC, SCIM syntax, browser cookies, OAuth device flow, token signing and key publication. A native backend translates normalized directory operations to the protected contract. Map SCIM external IDs to immutable subjects within the configured realm. Return group external IDs to the portable issuer when resolving native group IDs. Protocol schema URNs stay in the SCIM adapter.

Device, assertion and refresh operations belong to a separate private credential capability. A provisioning-only client has no access. The [Go interfaces](../../go/pkg/identity/storage.go) define these transitions.

- Create an expiring device and unique user code. Bind the browser challenge once. Consume the callback binding before provider exchange. Approve only the original nonce, active principal and matching generation. Enforce polling backoff in storage.
- Insert an assertion digest once through its acceptance deadline. Replays fail across all replicas. Authenticate the assertion before storage.
- Atomically consume an approved device and create its first refresh family only for offline access. Rotate once under an absolute family deadline. Reuse of a spent token revokes the family in the same committed operation that reports replay. Revoke explicitly by family.
- Use server time, enforce capacity, use current account state on redemption and refresh, and sign only after success. Never cache effective roles in a refresh credential. Protect verifier material at rest. All replicas share their scope, key material, configuration and state. No request requires a particular process.

The file implementation uses exclusive locks, durable snapshots and in-memory pending devices. A restart discards pending approvals. It is a single-process implementation. Tests that share a handle between services check the interface and request flow. Replication, leader changes, failover, clock skew and crash recovery require separate qualification.

## Database sessions

Bind each session to a principal and credential identity, plus the applicable revision, generation and expiry. Recheck the binding at HTTP and MCP request admission, SQL execution, prepared statement execution, cursor or portal continuation and commit. A prepared plan, MCP session ID or pooled connection cannot authorize a later request. Use a new login for changed permissions. A stale session must never inherit newly granted access.

Ordinary federated SQL transactions have a credential-bound command and lock owner. This ID is local to the execution ledger. Catalog ACLs, durable object ownership and two-phase transaction administration still require a catalog actor. Native settlement owns work already dispatched. Disconnect is insufficient evidence of rollback. Preserve unsettled references until the native owner confirms completion. Clients must reconcile uncertain writes before retrying.

The portable service issues five-minute access tokens. Deactivation stops new logins and refreshes. A previously issued token can continue until its expiry at a database checkpoint. A pending device approval can carry login-time SSO groups until redemption within its ten-minute window. Refresh omits those groups. JWKS rotation alone does not terminate existing sessions. See [database authentication](../reference/auth.md) for key rotation and containment.

## Additional providers and rollout

A future [Better Auth adapter](../../ts/packages/better-auth/README.md) may use its SSO and SCIM plugins, OAuth access tokens and JWKS independently of the Go service. Configure an explicit organization-to-directory mapping, immutable provider subject and group allowlist. Send authenticated, conditional provisioning requests. Keep application sessions and adapter tables independent. On disable, revoke application sessions and propagate native deactivation. On a session-only revocation, invalidate the applicable native credential generation. Require successful synchronization before admitting managed access.

A hosted control plane keeps its own directory, routing, quotas and audit. Project effective permissions through its existing trusted-principal channel. Never create a competing native copy of hosted memberships. Self-hosted Antfly does not require PostgreSQL, Redis or a JavaScript runtime.

Before general availability, exercise Okta and Entra provisioning and login against real providers. Qualify multiple independent processes with rolling upgrades, failover, concurrent revocations, long-running work, signing-key rotation, unknown commit outcomes and recovery. Measure the access window from provider change through the last accepted operation.
