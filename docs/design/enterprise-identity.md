# Enterprise identity and provisioning

Antfly owns database principals, grants and enforcement. A federation provider authenticates people. A deployment chooses one authority for each directory. A directory administrator explicitly configures the issuer, audience, client, permitted assignment sources and group-to-role mappings.

The authenticated standalone local engine and distributed metadata API implement the [protected contract](enterprise-identity.openapi.yaml) in [Zig](../../zig/pkg/antfly/src/api/identity_store.zig). The [portable Go service](../../go/pkg/identity/README.md) supports file and native backends. [Better Auth](../../ts/packages/better-auth/README.md) can provision and issue OAuth access tokens independently.

## Authority by deployment

| Mode | Identity and assignment authority | Database authorization and revocation |
|---|---|---|
| Local users and API keys | Native user manager | Existing password, key, incarnation and permission checks remain in force. |
| Direct external JWT | Configured OAuth issuer, optionally the Go service | Antfly verifies signatures, issuer, audience, expiry and configured mappings. Local policy changes invalidate the authorization snapshot. Upstream changes take effect on new issuance and after outstanding access tokens expire. |
| Hosted trusted principal | The hosted control plane | The gateway projects effective grants. A changed grant or disabled identity ends the SQL session on execution or heartbeat. Native checks still apply to the projected credential. |
| Managed external identity | Protected native metadata, provisioned by an authorized service | Require a fresh active account, matching binding, credential generation and authorization revision before admitting work. Fail closed if authoritative state is unavailable. |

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

## Enable one managed directory

Enable native authentication, bootstrap a recovery administrator and provision the same secret-store configuration on every metadata issuer. Keep the service endpoint on an isolated TLS listener or behind a trusted TLS proxy. Route both managed database traffic and protected API traffic to the metadata leader. A follower without a current authoritative view fails closed. Data-only listeners, tenant profiles and standalone lite storage do not host this directory. Never forward the service bearer to an untrusted destination. The API checks its own credential even when a database administrator is logged in.

Set `antfly.identity.config` to a JSON string like this example for the portable service. Replace the identifiers and the digest with deployment-specific values. Generate an independent random bearer with at least 32 random bytes and store the lowercase SHA-256 hex digest of the exact bearer bytes. The Go service receives the bearer itself from the secret store. The upstream realm is `saml:` followed by the exact entity ID or `oidc:` followed by the verified issuer URL.

```json
{
  "directory": "10000000000000000000000000000001",
  "issuer": "saml:https://idp.example/metadata",
  "services": [{
    "authority": "20000000000000000000000000000001",
    "source": "scim",
    "token_sha256": "<64 lowercase hexadecimal characters>",
    "actions": ["identity.read", "identity.resolve", "identity.provision", "identity.credentials"]
  }]
}
```

Use separate writer entries for administration. An `identity.assign` writer needs `allowed_roles` containing approved 32-character role IDs. An `identity.revoke` writer can advance a user's credential generation. An optional `expires_unix` is an exclusive deadline in Unix seconds. Rotate a credential by adding another digest with the same authority and source, deploying the new bearer, then removing the old digest. Restart issuers after secret changes. Preserve authority IDs across rotations.

Add `managed_directory` with the same directory ID and `managed_subject` to the [OAuth verifier configuration](../reference/auth.md). Use `principal` for the portable service and `external` for Better Auth. In external mode both issuer settings must equal the Better Auth access token issuer. The JWT subject is the stable Better Auth user ID. In principal mode it is the native user ID. The verifier requires string claims `antfly_directory`, `antfly_revision` and `antfly_generation`. A managed token is rejected by an unmanaged verifier. Enable only one mode for a given issuer.

Map a roster by its immutable external group ID. Map a native role with a group selector such as `role-id:30000000000000000000000000000001`. Role IDs never authorize a table without an operator-defined mapping to a database role and a local grant. The verifier reads current group membership, effective roles and the optional `attr_region` value from the catalog. It also accepts signed `manual:` and `sso:` group contributions from the configured portable issuer. Those issuer-side assignments have a bounded lifetime. Use native role contributions for live revocation. The earliest active grant deadline also bounds the session.

### Multiple directories

Both secret values accept the single object above or an array of objects. Give each directory a unique ID, a separate service bearer and its own credential scope. Configure one managed verifier per directory that admits JWTs. Each verifier has its own issuer, audience, mappings and key cache. A verifier array accepts up to 128 entries and requires distinct managed directories when there is more than one entry. Configure clients with their specific issuer. The SQL discovery hint uses the first issuer.

The server uses the token's directory claim only to select a configured verifier. Signature verification, issuer and audience checks, the signed directory and the live account binding must all succeed. The same upstream subject in two directories represents two database principals. A directory is an identity namespace. Data access still depends on database role and table grants.

## Storage and recovery limits

The [catalog](../../zig/pkg/antfly/src/usermgr/identity_state.zig) stores users, group policies, writer rosters, membership references, lookup indexes and operation receipts under separate keys in a private namespace per directory. A mutation updates all affected records and indexes in one transaction. Distributed servers use the metadata leader and Raft. Standalone uses the system LSM and serializes each directory’s conditional writes from snapshot acquisition through commit. Standalone catalog and credential writes use independent locks. A guarded refresh holds the credential lock and then the catalog lock through commit. Reads and writes fail closed when that store is unavailable.

Read the directory revision from a resource page or the `directory_revision` field of a resolution. Supply exactly one provisioning precondition. Use `expected_revision` for an exact directory comparison or a `create_users` batch. Use `resource_revision` for one user or group. Send `"0"` to create without an ID. For an existing resource, send the directory revision at which it was read. A later write to the same resource conflicts even when the effective role set stayed the same. The catalog also rejects roster changes that would restore a member after deactivation and reactivation. Unrelated writes can advance the returned revision by more than one.

A `catalog_contention` response means that the replicated transaction did not commit. The Go adapter retries that exact operation with bounded jitter. After an ambiguous outcome, reconcile the state before sending a new mutation. Upgrade every metadata node before switching clients to scoped commands. Deploy the native runtime before the matching Go or Better Auth adapter.

Only provisioning in that directory advances its revision. A `create_users` change accepts up to 256 profiles and returns IDs in request order. The entire batch rolls back on conflict. Page through users and groups in ID order. Equality filters use indexes. For a consistent traversal, keep the original filters and pass the last returned ID as `after` together with the original `revision`. Restart on HTTP 409. SCIM offsets use two levels of transactional prefix counts to seek to the relevant ID range. Existing directories build missing counts when that range is first edited. Native pages contain at most 200 records and 4 MiB of encoded JSON. A page also stops after reading 4 MiB of user or group records, including policy data omitted from the response. A short page can have a continuation. Advance the offset by the actual item count until it reaches the total. Set `members=false` on group lists to skip loading rosters. The empty arrays in this projection convey no membership information. The catalog can grow across transactions. Requests are limited to 512 KiB. Each Raft transaction must fit 4,096 observed keys and 32 MiB of encoded changes. Large rosters can span several preparation transactions. Their final partition and index changes must fit one transaction. Use `patch_members` for incremental changes to large groups. The last 1,024 mutations have replay receipts. Each deleted group retains a revision record to prevent a late create retry from restoring the retired ID. Export longer audit history to an external sink.

For example, this change adds one member and removes another without transferring the current roster.

```json
{
  "operation_id": "a0000000000000000000000000000001",
  "resource_revision": "843",
  "change": {
    "op": "patch_members",
    "id": "b0000000000000000000000000000002",
    "add": ["c0000000000000000000000000000003"],
    "remove": ["d0000000000000000000000000000004"]
  }
}
```

The native catalog partitions each writer’s roster by the first byte of the member ID. A delta updates the affected partitions, user links, and membership count atomically. The sets must be disjoint. Adding a current member or removing an absent member leaves that user’s authorization unchanged. An existing single-record roster migrates on its first edit. A 413 response indicates a capacity limit. Divide large changes into smaller operations and use the revision from each successful response. Each operation commits independently. Upgrade all metadata nodes before enabling new writes. Older binaries cannot interpret the new catalog records.

A replacement normally updates only the membership difference. When more than 1,536 reverse links are touched, a write reaches 2 MiB of user records with more links to process, or an ordinary write reaches the metadata transaction limit, the catalog prepares user edits in separate transactions. Each batch stops after 1,024 users or 2 MiB of observed or rewritten records. The previous links stay visible until one transaction commits the roster, publication bit, logical revision and receipt. A competing preparation, provisioning write or maintenance change fences an interrupted publisher. Each user holds at most one tentative edit. A later write folds a committed edit into the user or drops an abandoned one. The publication bits survive receipt eviction.

Clearing a partitioned roster or deleting its group retires the writer’s entire roster generation in one transaction. Resolutions immediately exclude links to retired generations and count the retirement revision when checking authorization. When a replacement shrinks the roster by more than 1,024 entries and the new roster is less than half the previous size, the catalog moves retained members to the new generation without changing their authorization revisions. New enrollments and other writers’ rosters survive cleanup.

The file backend budgets approximately 8 MiB of profile and member data per list page, always returning at least one complete resource when requested and available. Advance by the returned `itemsPerPage` until reaching `totalResults`.

SCIM clients can request `attributes=displayName` or `excludedAttributes=members` to avoid loading group rosters. For incremental changes, the native adapter reads only group metadata and uses `resource_revision`. If the client requests members, the adapter sends `return_group: true` inside `patch_members`. The catalog requires both `identity.provision` and `identity.read`, projects the writer’s visible roster in the committing transaction, and returns it as `group`. This includes the effects of deactivations since the metadata read. An unrelated profile write leaves the group precondition valid. A stale group revision returns 409. A projected response larger than 4 MiB returns 413 before publication.

Exact retries return the original group even after later changes. The receipt references immutable response fragments split on membership partition boundaries. Successive receipts share unchanged fragments. The catalog retires a fragment when its last referencing receipt leaves the replay window. Commands without a projection skip this work. A PATCH without a requested projection may return 204. Use either `attributes` or `excludedAttributes` per request.

The directory revision orders successful commands and replay receipts. The authorization revision tracks changes to a principal's policy. Resending a profile with the same activity and region, renaming a user, or resending a writer's role set with the same deadline preserves open sessions. Changes to activity, region, grants, membership and credential generation still invalidate affected sessions.

Every managed session check reads the current directory metadata. An unchanged revision allows reuse of the admitted authority. After a revision change, the server compares the user's effective revision, including inherited group policy changes. The server intersects older inline group links with the ordered policy index. Each policy index entry stores a revision and a flag indicating whether any grants remain. Removing the last grant keeps the revision and allows inline links to skip a group read. Repeated checks of the same user at that directory revision can reuse the comparison. The server also caches up to 16 resolved results of at most 128 KiB each across configured directories. Each entry is specific to a directory, identity and revision and expires at the first grant deadline. Larger results still resolve directly. Standalone and replicated servers use the same validation rules.

Deactivation removes the user's authoritative membership links and advances their credential generation in the same transaction. It queues references in chunks of 128 without reading or rewriting the affected rosters. Until cleanup finishes, group reads filter retired memberships by matching just the roster’s member IDs against an ordered index of pending deactivations. Older pending entries use the account’s activation revision until the earlier queue drains. Reactivation alone cannot restore an old link. Explicit re-enrollment records a fresh revision on that edge. Cleanup compares each edge separately so an unrelated roster edit cannot revive retired access or erase a new assignment.

The native Go service runs cleanup automatically. For other provisioners, periodically post `{}` to `/identity/v1/directories/{directory}/maintenance` with `identity.provision`. Each call processes up to eight links from deactivations and up to 64 members from one retired roster generation. It stops the roster batch after observing or rewriting 1 MiB of user records and returns `processed` and `more`. Continue while `more` is true, pace requests and back off on conflicts. Multiple replicas can drain the same queue. Cleanup survives leader failover and leaves authorization and provisioning revisions unchanged. Run compatible catalog code on all metadata nodes before issuing deactivations. Older preview binaries cannot filter retired links.

Use `authorization_revision` for managed JWTs. Its value is the highest of the user's stamp and the policy stamps of the user's current groups. All stamps come from the same monotonic directory sequence. A membership change stamps the users whose edges changed. Updating group grants stamps the group once. Removing a membership stamps the affected user even if the removed policy supplied the previous maximum. No token renewal is required for unrelated provisioning in the same directory. A change to native database policy can independently invalidate a session.

The [credential API](../../zig/pkg/antfly/src/usermgr/identity_credentials.zig) stores individual encrypted devices, code and browser references, assertion digests, refresh references and family heads. Reads enforce deadlines even if cleanup is delayed. A conditional transaction checks up to 16 keys and maintains an ordered expiry index. Each sealed value has a 65,536-character limit. The issuer sweeps up to 128 expired records per request, checks for more work when a batch fills and leaves a permanent encrypted scope binding. Credentials never advance the policy sequence.

The native issuer resolves the account and prepares the signed response before redeeming an approved device or rotating a refresh token. The credential write includes an `account` precondition containing `id`, `credential_generation` and `authorization_revision` from that resolution. It requires both `identity.resolve` and `identity.credentials`. Upgrade metadata nodes before upgrading issuers. The issuer retries a definite conflict with a fresh resolution and only publishes the response after commit. Directory or signer failures during preparation leave the device or current refresh grant usable until its deadline. A confirmed invalid account retires the approval or refresh family. A lost response after commit can still require a new login. Third-party storage adapters should implement `CheckedDirectoryLookup`, `CheckedDeviceStore` and `CheckedRefreshStore` for these error and rotation semantics.

The earlier preview used a different snapshot format. The server refuses to silently replace those records. Fence the preview writers, provision a fresh directory ID from the authoritative identity source, reapply grants and require new logins. Existing native database users and keys are unaffected.

Back up metadata and encryption keys separately, with access controls equivalent to those for credentials. A rollback can restore spent grants or earlier generations. Fence all issuers and old tokens before restoring. Reconcile from the authoritative directory and replace signing trust and any restored credential state before reopening access.

## Mutation and lookup

1. Resolve the directory from the authenticated service scope. An external login supplies a verified issuer and subject. A missing or inactive match denies login. Provisioning is explicit.
2. Read a consistent revision and submit a single conditional mutation. Compare the revision inside the metadata transaction. Persist its operation ID, SHA-256 digest of the exact request bytes and result. An identical retry returns the stored result within the last 1,024 committed directory mutations. A request outside this window fails its revision check. Conflicting reuse fails. On a stale revision reload and reapply the intended change.
3. Validate membership targets and actor authority in that transaction. Replace only the authenticated writer's contributions. Effective roles are the union of live direct and group contributions. A SCIM removal preserves manual assignments and SSO contributions from other authorities. Repeated login replaces only the relevant verified SSO contributions. A profile-only edit cannot reactivate an account.
4. A policy change advances the affected effective authorization revisions, including inherited grants. Deactivation also advances the credential generation, cancels pending approvals and invalidates existing refresh families. Membership removal and the generation change commit together. Reject stale approvals and rotations after reactivation. Never wrap counters.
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
- Use server time, enforce capacity, use current account state on redemption and refresh, and publish tokens only after success. Never cache effective roles in a refresh credential. Protect verifier material at rest. All replicas share their scope, key material, configuration and state. No request requires a particular process.

The file implementation uses exclusive locks, durable snapshots and in-memory pending devices. A restart discards pending approvals. It is a single-process implementation. Tests that share a handle between services check the interface and request flow. Replication, leader changes, failover, clock skew and crash recovery require separate qualification.

## Database sessions

Bind each session to a principal and credential identity, plus the applicable revision, generation and expiry. Recheck the binding at HTTP and MCP request admission, SQL execution, prepared statement execution, cursor or portal continuation and commit. A prepared plan, MCP session ID or pooled connection cannot authorize a later request. Use a new login for changed permissions. A stale session must never inherit newly granted access.

Ordinary federated SQL transactions have a credential-bound command and lock owner. This ID is local to the execution ledger. Catalog ACLs, durable object ownership and two-phase transaction administration still require a catalog actor. Native settlement owns work already dispatched. Disconnect is insufficient evidence of rollback. Preserve unsettled references until the native owner confirms completion. Clients must reconcile uncertain writes before retrying.

In file mode the portable service issues five-minute access tokens. Deactivation stops new logins and refreshes. A previously issued token can continue until its expiry at a database checkpoint. A pending device approval can carry login-time SSO groups until redemption within its ten-minute window. Refresh omits those groups. JWKS rotation alone does not terminate existing sessions. See [database authentication](../reference/auth.md) for key rotation and containment.

## Additional providers and rollout

The [Better Auth enterprise plugin](../../ts/packages/better-auth/README.md) stores a pending projection in the application's SCIM or SSO transaction. After commit the plugin attempts delivery for a single changed SCIM account. Run the scheduled worker to deliver bulk changes and pending retries. Reads never drain pending projections. An upstream change is effective at the database once the native mutation commits. During an outage previously issued tokens remain subject to their lifetime and the last committed catalog revision. A failed native read denies managed access.

A hosted control plane keeps its own directory, routing, quotas and audit. Project effective permissions through its existing trusted-principal channel. Never create a competing native copy of hosted memberships. Self-hosted Antfly does not require PostgreSQL, Redis or a JavaScript runtime.

Before general availability, exercise Okta and Entra provisioning and login against real providers. Qualify multiple independent processes with rolling upgrades, failover, concurrent revocations, long-running work, signing-key rotation, unknown commit outcomes and recovery. Measure the access window from provider change through the last accepted operation.

## Qualification

Use a fresh authenticated deployment for every run. Install the TypeScript workspace dependencies and build the Better Auth package to include the optional plugin test. With a full Antfly binary built in the current worktree, run the native suite from the repository root.

```sh
cd zig
ANTFLY_BIN="$PWD/zig-out/bin/antfly" uv run --project e2e/antfly --locked pytest -q e2e/antfly/test_native_identity.py
```

The suite creates 100,000 accounts, checks indexed reads and pagination across restart, and races provisioning and revocation in separate directories. It also checks a signed SAML login across independent issuer handles, restart, conditional provisioning, grant provenance, prepared execution, transaction commit and HTTP and MCP admission. The failover case uses three metadata and three data processes. It compares receipts and credential state across a metadata leader loss. With Go installed it also checks a managed JWT before and after the new leader deactivates the user. The optional Better Auth test uses the actual SCIM endpoints, verified-claim resolver callbacks, OAuth authorization code with PKCE and public JWKS. Run the Go race tests for contention and uncertain credential writes. Synthetic provider fixtures and local failover evidence do not certify a customer deployment.

### Live provider checklist

Use an isolated directory and test tenant for each provider. Record the binary revision, issuer configuration version, tenant type, protocol, test date, observed propagation delays and results. Redact authorization headers, assertions, access tokens and identifying user attributes.

1. Configure Okta and Entra separately. Set the SCIM external ID to the exact immutable value that login will verify. For Entra, verify the actual application-specific subject against the selected claim mapping before assigning access. A different immutable identifier requires an explicit binding. Never assume a UPN or email is stable.
2. Assign a fresh user and group. Check SCIM discovery, filtered lookup, group replacement, duplicate delivery and a profile rename. Verify the native ID stays fixed and a second user with the same contact address cannot use the first account.
3. Complete a device login, request offline access and exercise HTTP, SQL and MCP. Keep an open write transaction, prepared statement, cursor and idle pooled connection. Remove the group, then disable the user. Record the last successful operation, provider delivery time and native commit time. Confirm that the open transaction cannot commit, the cursor cannot return more data and the refresh grant cannot rotate.
4. Reactivate the account, restore only authorized grants and require a new login. Rotate provider certificates and issuer signing keys with overlap. Check the configured JWKS hard outage limit and the rejection of a token with the wrong audience.
5. Repeat under production-sized load with distinct issuer processes, a non-sticky TLS load balancer and synchronized clocks. Stop an issuer between activation and callback. Move metadata leadership during redemption and refresh. Verify exactly one redemption, family-wide replay revocation, successful reconciliation after an ambiguous write and denial during loss of quorum.
6. Repeat during a rolling upgrade and a fenced restore. Record catalog size, credential record counts, conditional-write conflicts, latency, error rate and revocation delay. Compare with the deployment's service objectives before sign-off.
