# Tenant gateway contract v1

A hosted service and a self-managed application use the same database
contract. The gateway authenticates the credential, selects one authorized
application tenant and intersects its current table rights with the issued
grant. Route selection and the billing account remain separate from this
tenant. The gateway strips inbound principal and service headers. Keep the
assertion signing authority private to the intended deployment.

## Placement

The service translates its tier and pool inventory into the native
[placement profile](tenant-placement.md). Use a stable ordering and exact
integer IDs. Keep placement changes out of membership fingerprints. Include
them in the rollout fence. The ingress and proxy must never accept a tier,
node list, policy override or physical index name from a client.

An operator can set `tenant_isolation.placement.revision` to a 64-character
lowercase hex deployment revision. Each API server echoes its loaded value
in `X-Antfly-Tenant-Placement` on operator status. The Go SDK exposes it as
`TenantGatewayCapabilities.PlacementRevision`. A controller expecting a
revision must reject missing, repeated or mismatched acknowledgements on
any serving pod. Unconfigured deployments omit the header. This confirms
intent only. Report physical convergence separately after inspecting the
range map, replica rosters and pending transitions.

Send [catalog requests](tenant-placement-controller.md) only over an
operator connection after the serving configuration is acknowledged.
Keep worker identities, placement keys and physical destinations out of
application claims. Continue addressing the logical root while copying,
replaying, promoting and retiring. An issuer can disable credentials
independently of a pending placement.

## Rollout

1. Bootstrap the local operator on a private listener. Create the private
   grants table and publish mandatory and permissive policies before serving.
   Pin physical IDs and publication generations in the
   [tenant profile](../reference/auth.md#tenant-policies). Configure each
   owner and ingress, including enforced service authentication for RPC.
2. A local operator calls GET /db/v1/status on **each** participating API
   server. The optional X-Antfly-Tenant-Gateway header contains JSON for the
   running profile. Use the Go SDK method TenantGatewayCapabilities or
   ParseTenantGatewayCapabilities. Version 1 reports grants_table_id (zero
   means no live grants), grant_epoch, gateway_sql_writes, pgwire_reads,
   pgwire_writes, pgwire_sessions, pgwire_transactions and tenant_tools.
   Match the intended configuration hash and physical IDs separately.
   This header describes deployment support. It grants no table privileges.
3. Keep routing closed during incomplete upgrades, stale acknowledgements,
   unknown versions or incompatible capabilities. Require live grants for
   managed tenants. Rotate the grant epoch on recovery and reconcile from
   the current issuer before opening traffic. Never retry a failed tenant
   request with broader credentials.

## Issuance and withdrawal

Use TenantGatewayIdentity with the configured issuer, a stable subject per
credential and one selected TenantID. Principal returns the grant identity.
The SDK restricts issuers to a single component without a colon. Use a
different signing secret per deployment. Do not send operator credentials
through the customer gateway.

The issuer serializes intent per identity. Use SetTenantGatewayGrant with
expected version zero to create, then GetTenantGatewayGrant for the document
version to supply on replacement or withdrawal. Versions protect concurrent
writes. Positive revision numbers bind assertions to decisions and must
increase, even across reactivation. Each new base grant starts without
publication privileges. Issue any evidence ACL separately using the staged
knowledge APIs. Keep raw source material private.

Use TenantGatewayAssertion.Validate with the intended lifetime before
queuing a grant. It checks the same scope and 4 KiB transport bound as
Sign without needing a signing key. A definite version conflict returns
ErrTenantGrantConflict. Re-read after an uncertain commit.

TenantGatewayAssertion.Sign accepts exact readable tables, a positive
revision and a lifetime of one second to five minutes. It signs a user
assertion for the antfly:tenant audience. The returned value goes in
X-Antfly-Trusted-Principal. A single optional SQL mutation target needs its
readable name and trusted physical ID, profile approval and grant permission.
For a [partitioned table](tenant-placement.md#online-owner-changes), issue
only the logical name and its original table ID. Keep the destination
name out of tenant memberships. Antfly checks the active owner record,
the destination name and ID, both policy publications and the schema
before projecting this grant. The gateway signs the logical root ID.
Antfly binds its storage proof to the current physical table. A token
naming the copy's ID cannot write through the logical name.
Keep partition bindings in membership fingerprints. Treat changes to
mode, generation, thresholds and resource isolation as placement rollouts.
The server applies each relation's policy and checks the grant before
releasing results. See [gateway SQL writes](../reference/auth.md#gateway-sql-writes)
for the supported statements. Reject any extra restrictions the gateway
cannot faithfully represent.

Stop issuing tokens when withdrawal is requested. RevokeTenantGatewayGrant
writes a disabled tombstone with a newer revision. Keep it to fence stale
workers. A timeout can mean the write committed. Re-read and compare before
acknowledging or retrying. Never overwrite a newer decision. A grant change
visible at the final authorization check blocks release. Bytes already
released cannot be recalled. The gateway must also revalidate long-lived
sessions and close them when the selected identity or its rights change.

The local six-process test test_tenant_gateway_sdk in
zig/e2e/antfly/test_tenant_failover.py exercises the Go issuer against the
native verifier, conditional updates, withdrawal and reactivation.

For small evidence exclusions, pass the complete Withdrawn list with every
base grant replacement. The private document still has a 2 KiB limit. Use
the staged contribution APIs for larger, expiring visibility sets.

An authenticated gateway with a live grant may qualify its SQL connection
by sending an empty POST to /db/v1/sql with X-Antfly-SQL-Probe set to 12 and
X-Antfly-SQL-Fence set to capability-probe-v12. Check the capability and
empty completion receipt on that socket before dispatch. Private settlement
and acknowledgement still require a separate operator credential.

### Distributed completion and voter recovery

Raft and QuePaxa use the same catalog operations for protocol readiness,
registration reads and registration changes. A gateway must qualify the
actual connection. A version string, a healthy catalog, or a successful
document lookup alone cannot establish that a SQL writer has durable
completion support. For a data-only ingress topology, probe every data
server and keep the catalog endpoints private. Never route a SQL request
to a catalog health endpoint.

The catalog checks the authenticated service and the operation-specific
read or administrative grant, then checks the required decoder version.
A read uses the backend's linearizable cut. A write validates the current
owner and command under the mutation lock before submission and verifies
the applied registration after commit. A QuePaxa prefix mismatch before
application permits a fresh preflight. A timeout after submission can
leave the outcome unknown. Keep the receipt for resolution and avoid
blindly replaying the SQL statement or acknowledging an unknown result.

An already terminal synchronous write can return a known empty receipt.
For outstanding work, preserve the issuer's registration journal and the
transaction owner's durable state across replacement. A catalog majority
alone cannot recover an erased transaction owner. Keep the same voter
identity, volume and group incarnation when restarting a process. The
six-process tests `test_tenant_gateway_sdk` and
`test_tenant_managed_completion` exercise both backends with
`ANTFLY_E2E_QUEPAXA=1`. The latter prepares an independent live
registration, stops one catalog voter, finishes the registration through
another voter and verifies recovery and idempotent acknowledgement.
