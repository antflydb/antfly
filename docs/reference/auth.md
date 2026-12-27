# Antfly Authorization

Antfly checks access to each table participating in a request. Credential
filters can narrow a grant. Enabled row-level security (RLS) also requires an
applicable table policy. See [tenant policies](#tenant-policies) for the
experimental shared-table subset and its limits.

## Secure Deployment

Local quickstarts disable authentication and bind to loopback. Docker examples
keep the application listening on `0.0.0.0` inside the container but publish
host ports on `127.0.0.1`. Do not remove that host binding until you have
configured authentication and TLS termination at a trusted reverse proxy.
Metrics and auxiliary development services should also remain private.

To enable built-in authentication, use `--auth true` or `"enable_auth": true`
in the config file. On first startup, supply a unique administrator password
through `ANTFLY_BOOTSTRAP_ADMIN_PASSWORD` (12 to 72 bytes). For example:

```sh
export ANTFLY_BOOTSTRAP_ADMIN_PASSWORD="$(openssl rand -base64 24)"
# Save the generated password securely before removing the environment variable.
antfly standalone --auth true
```

For Docker, forward the variable without putting its value in command arguments:

```sh
docker run -p 127.0.0.1:8080:8080 \
  --env ANTFLY_BOOTSTRAP_ADMIN_PASSWORD \
  -v antfly-data:/antflydb \
  ghcr.io/antflydb/antfly:latest \
  standalone --host 0.0.0.0 --data-dir /antflydb --auth true
```

Use an exclusive volume for the data directory. Include the local authentication
store in your [backup and recovery plan](../operations/standalone-storage.md#back-up-data-and-access).
Restoring tables alone does not restore local users or grants.

The administrator username is `admin`. The password is stored as a hash;
Antfly never logs it. The bootstrap variable can be removed after successful
initialization. Subsequent startups preserve an existing non-default password,
even if the variable changes; use the authenticated user-management API to
rotate credentials. Configure each node's local auth store as appropriate for
your distributed deployment; bootstrap is not a cluster-wide password update.

For a new distributed cluster where the same administrator runs SQL across
data and metadata servers, generate one random identifier with
`openssl rand -hex 16`. Set `ANTFLY_BOOTSTRAP_ADMIN_INSTANCE` to that same
32-digit hex value on every authenticated data and metadata node before
first startup. Generate it independently of the password and use a different
value for each cluster. This lets a metadata worker recheck the identity
that submitted a background job such as `CREATE TABLE AS SELECT`. Each node
still checks its own local credentials and grants.

Without this setting each fresh store generates its own identity. Existing
administrators keep their identity. Startup rejects a conflicting ID, an
all-zero ID, or an attempt to reuse the bootstrap setting after deleting
the provisioned administrator. Back up each local authentication store.
Keep the original identifier for provisioning fresh nodes.

**Upgrade from legacy defaults:** an auth-enabled instance with the old
`admin:admin` credential refuses to start without a valid bootstrap password.
Supplying the variable replaces that known default while preserving permissions.
HA primary and standby startup never rewrites credentials from a portable seed;
rotate legacy credentials before capturing a replacement HA seed.

Built-in authentication also applies to MCP tools on `/mcp/v1`, served on the
same public port. A separately configured trusted-principal gateway is another
supported authentication boundary. CORS is a browser access policy, not an
authentication mechanism: enabling CORS without `allowed_origins` grants no
cross-origin access. Configure exact trusted origins; `"*"` requires explicit
opt-in and cannot be combined with credentialed CORS.

### Replication grants

The `replicate` table permission grants export authority separately from `read`,
`write`, and `curator`. Those permissions do not imply replication, and a
replication-only credential does not acquire ordinary SELECT or mutation access.
Table administrators include replication authority. API keys remain bounded by
both their original grants and their owner's current permissions; revoking a
replication role removes its authority without rotating the key.

Row policies still apply to exported data, including both historical images of
an update. A replication grant does not bypass table/row/field policy, feed or
slot ownership, or publication selection. Native cursors and PostgreSQL LSNs are
positions rather than credentials. Trusted gateways can grant `replicate` in
`operations` or in a concrete table's `table_operations` list; an ordinary
read-only signed identity cannot export through that grant.

This permission is part of the change pipeline implementation. It does not by
itself activate a public changefeed or PostgreSQL replication endpoint; those
interfaces require their runtime capabilities and qualification.

### Native memory curation

Grant the shared table permission `curator` on a memory space's logical table
(for example `memory_team`). Curator includes read access and the native memory
proposal, verdict and entity curation operations. It does not include arbitrary
table writes, configuration, ontology changes, source-wide forgetting or
embedding publication. Admin includes curator; write alone does not.

Pinning a team-visible memory into the session brief also requires curator,
because it changes every principal's injected context; owners pin their private
memories with write.

HTTP, `/memory/v1/mcp` and `/memory/v1/mcp/agent` share this authorization. Operations retain their
required grant and recheck the live credential at publication and receipt replay.
Revocation applies to admitted work as well as new requests. Private records
remain in their owner's audience. Lite's database owner retains full rights.

### Local files in remote templates

`remoteText`, `remotePDF`, `remoteMedia`, and other file download callers deny
`file://` unless `remote_content.security.allowed_paths` explicitly allows
the target. Omitted and empty path lists deny local file access. To permit an
intentional ingestion directory:

```json
{
  "remote_content": {
    "security": {
      "allowed_paths": ["/srv/antfly/ingest"]
    }
  }
}
```

Use a dedicated directory containing only data that authorized callers may
read. Canonical path checks reject sibling-prefix and symlink escapes. An
allowlist grants access to readable files beneath it; authentication alone does
not make arbitrary local paths appropriate template inputs. Private-IP blocking
continues to protect HTTP downloads and does not authorize local files.

## Current Implementation

### Credentials

When `auth_enabled` is true, public routes authenticate through the built-in
user manager (`/auth/v1`) with one of:

- `Authorization: Basic <base64(username:password)>`
- `Authorization: ApiKey <base64(key_id:key_secret)>`
- `Authorization: Bearer <base64(key_id:key_secret)>`

Use scoped API keys for service traffic and benchmarks. Basic authentication
verifies the password with bcrypt on every request. API keys use a fast salted
hash of a generated high-entropy secret. Each use reapplies the owner's
current permissions and row filters together with any restrictions on the key.

On protected table queries and batch writes, send `X-Antfly-Server-Timing: 1`
to receive `Server-Timing: auth;dur=<milliseconds>` after successful credential
verification. This duration includes resolving the identity and its policies.
Query results report execution separately in `responses[].took` (whole
milliseconds). Record the credential type with client latency measurements.
See the [scoped key and timing example](/docs/guides/access-control).

### Trusted Principal Tokens

A gateway in front of Antfly can instead send an HS256-signed JWT in the
`X-Antfly-Trusted-Principal` header. Antfly verifies it with the keystore secret
`antfly.trusted_principal.secret` and, when `antfly.trusted_principal.issuer` is
set, requires a matching `iss`. The claims are:

```json
{
  "iss": "gateway",
  "sub": "user_123",
  "exp": 1790000000,
  "iat": 1789996400,
  "tables": ["orders", "customers"],
  "operations": ["read"],
  "row_filter": {
    "orders": { "term": { "tenant_id": { "$auth": "metadata.tenant_id" } } },
    "*": { "term": { "region": "na" } }
  },
  "metadata": { "tenant_id": "tenant_abc" }
}
```

- `sub` and `exp` are required; a token whose `iat` is more than 60 seconds in
  the future is rejected.
- `admin: true` grants admin on every table. Otherwise `operations` (`read`,
  `write`, `admin`, or `*`) is granted on each table in `tables`, or on every
  table when `tables` is absent or empty.
- `row_filter` maps a table name, or `*` for every table, to a row filter.
- `metadata` supplies the values that `$auth` references resolve against.

### Row Filters

Row filters are query JSON stored per table, with `*` applying to every
table. They are attached to users, roles, and groups through
`/auth/v1/users/{user}/row-filters/{table}` and
`/auth/v1/subjects/{subject}/row-filters/{table}`, or carried in a trusted
principal token. A filter references trusted values with `$auth` nodes:

```json
{ "term": { "tenant_id": { "$auth": "metadata.tenant_id" } } }
```

`$auth` accepts `username`, `roles` (the user's inherited role and group
subjects, for array-aware operators such as `terms`), and `metadata.<path>`.
Filters are validated before they are stored.

At read time, Antfly:

1. Combines every matching global (`*`), namespace, and table filter with `AND`.
   A `null` filter adds no restriction; it never removes broader filters.
2. Combines filters from every principal with `AND`: the user's own filter, the
   filters of every role and group the user inherits, and an API key's own
   filter.
3. Resolves `$auth` references against the authenticated identity.
4. Combines the result with the caller's query with `AND`.

Each stored policy is limited to 16,384 policy nodes and at most 64 levels
of nesting. Antfly validates matching policies independently, so its generated
conjunction does not consume a policy's nesting allowance. The effective
conjunction is limited to 32,768 JSON values, including the generated wrapper,
before and after identity expansion. Matching policies are parsed one at a time;
composition stops at the first denied or over-budget component without building
or parsing the remaining conjunction. Temporary composition memory scales with
the bounded accepted prefix and a reusable single-component workspace, rather
than all matching policies. This bound also keeps the resulting plan within the
storage compiler's existing execution budget. Exceeding the aggregate
limit denies authorization (`403`); it does not make the client's query invalid.
All matching policies share a separate 16,384-value identity-expansion budget.
Missing, incompatible, or over-budget identity values deny the entire predicate.

Queries, document scans, lookups, and retrieval-agent queries apply these
filters. In a join, the right table's filter is applied as well.

## Tenant policies

The [native shared-table design](../design/tenant-isolation.md) is experimental.
Keep traffic on separately permissioned tables or deployments until the
required paths in
[issue #2189](https://github.com/antflydb/antfly/issues/2189) have been qualified.
An enabled policy set denies access when no applicable permissive policy
grants it. Every applicable restrictive policy must pass. An applicable
credential filter is still mandatory on each input to a join. A left join
can therefore produce a row with a NULL right side even when a matching
record exists in another tenant.

### Installing a boundary

1. Require authentication at every public listener. Keep all tenant traffic
   off the target table during setup. Classify shared reference tables
   separately. Restrict policy administration and metadata changes to
   trusted operators.
2. Set one active tenant in the account's admin-controlled
   `metadata.tenant_id`. IDs are nonempty UTF-8 strings of at most 256 bytes
   without NULs. An optional `metadata.tenant_ids` array can list up to
   1,024 distinct memberships and must contain the active ID. For example,
   `{"tenant_id":"a","tenant_ids":["a","b"]}` selects only `a`. API keys
   inherit the owner's selection. A trusted gateway can select another
   membership by issuing a new signed token. Request headers, SQL settings
   and query parameters cannot switch tenants.
3. Use a declared, top-level string field on each document table. Validate
   ownership against a trusted source before backfilling existing rows.
   Quarantine conflicting, missing or malformed values. Choose tenant-local
   uniqueness and reference constraints to avoid disclosing foreign keys.
4. As an administrator with the table offline to clients, grant an
   application role access, restrict every grant to the signed tenant and
   enable enforcement.

```sql
CREATE POLICY app_access ON documents AS PERMISSIVE FOR ALL TO app_user
  USING (true) WITH CHECK (true);
CREATE POLICY tenant_boundary ON documents AS RESTRICTIVE FOR ALL TO PUBLIC
  USING (tenant_id = auth_attribute('tenant_id'))
  WITH CHECK (tenant_id = auth_attribute('tenant_id'));
ALTER TABLE documents ENABLE ROW LEVEL SECURITY;
```

5. Wait for the active generation on every owner. A pending DDL receipt
   is insufficient. Verify reads, joins and writes as two tenants with
   colliding local IDs and as a caller without a claim. Check the stored
   state independently before granting application traffic.
6. For rollback, withdraw traffic and grants first. Restore the last safe
   policy set, wait for publication and repeat the checks. Never disable
   RLS on a table that tenants can still access.

`auth_attribute` only accepts the literal `'tenant_id'`. The storage owner
checks a short-lived signed scope tied to the table, operation, policy
generation and catalog epoch. Local identity and authorization are
rechecked on issuance. Previously issued proofs have a bounded lifetime
of up to 30 seconds. Do not assume instantaneous revocation on a disconnected
owner. Use separate credentials for an audit account. A restrictive
`PUBLIC` policy applies to that account too.

For the last two statements, a Go administrator can call
`admin.EnableTenantIsolation(ctx, "documents", "tenant_id")`. It creates
`tenant_boundary` and enables RLS in two separate operations. Install
`app_access` and role grants separately. If activation fails, inspect the
catalog before resuming. Wait for owner publication in either case.
To use another string field, supply its lowercase SQL identifier here and
as `tenant_column` in the server profile. Both JSON predicates below must
use that same field. The authenticated attribute remains `tenant_id`.

The Go SDK's `TenantPolicyRequest("documents", policyJSON)` validates the
following restricted JSON form and returns a definition request for
`ExecuteSQL`. It uses the same SQL binder and publication steps as above.
It does not grant access or enable RLS.

```json
{
  "name": "tenant_boundary",
  "mode": "restrictive",
  "operations": ["select", "insert", "update", "delete"],
  "using": {"term": {"tenant_id": {"$auth": "metadata.tenant_id"}}},
  "with_check": {"term": {"tenant_id": {"$auth": "metadata.tenant_id"}}}
}
```

An administrator can also send the policy directly to `POST /db/v1/sql`
as a one-shot request. The parameterized command below accepts up to 16 KiB.
Both names must be simple lowercase identifiers. The server validates the
entire policy before compiling it as restrictive SQL. Use the ordinary
policy DDL above for the grant and activation.

```json
{
  "statement": "CREATE TENANT POLICY $1 ON $2",
  "parameters": [
    {
      "name": "tenant_boundary",
      "mode": "restrictive",
      "operations": ["select", "insert", "update", "delete"],
      "using": {"term": {"tenant_id": {"$auth": "metadata.tenant_id"}}},
      "with_check": {"term": {"tenant_id": {"$auth": "metadata.tenant_id"}}}
    },
    "documents"
  ]
}
```

### Restricted HTTP deployment

The optional `tenant_isolation` setting in the native server configuration
admits one-shot HTTP SQL reads and explicitly enabled document and pgwire operations.
Providing the profile enables authentication automatically. An explicit
`"enable_auth": false` fails startup. Deployments without the profile
retain their authentication settings. Configure every public node
before exposing it. Configure `antfly.trusted_principal.secret` with at
least 32 bytes and set `antfly.trusted_principal.issuer`. Distributed
deployments also need a separate `antfly.internal_service.secret` and
`antfly.internal_service.issuer` in enforce mode. Leave pgwire disabled unless using the restricted listener below. Keep
administrative listeners private and restrict signing material to trusted
processes. The server cannot enforce the profile
on an older node or a listener that lacks this configuration.

```json
{
  "enable_auth": true,
  "tenant_isolation": {
    "max_concurrent_requests": 8,
    "tables": [
      {"table_id": 17, "policy_generation": 2, "catalog_epoch": 9, "tenant_keys": true},
      {"table_id": 18, "shared_reference": true}
    ]
  }
}
```

Replace the example values with the table IDs and active publication
generation and epoch from the serving catalog. Tenant tables require the
canonical restrictive `PUBLIC` equality policy on the configured string
column for all four operations. The default column is `tenant_id`. A
reference table permits every tenant with the appropriate read grant to
read its contents. Only classify deliberately public data as a reference.
Unknown tables, stale approvals and mismatched policy state deny access.
An empty table list allows no table access.

Exact generation and epoch pins are the default. Drain traffic before a
replacement and update the pins on all nodes. With `follow_policy: true`,
both values become minimums. A successor must be active on the same table
and must still enforce the same boundary. The API records the generation
and epoch for each tenant table during execution and validates them again
before releasing a response. Retry a read after the new policy is active.
Review every successor before publishing it. Other policies can still
change who may read or write within the tenant.

The limit counts concurrent requests per active tenant on each API
server. A saturated tenant receives HTTP 429. Set `cluster_quota` to
also limit concurrent requests and admission rate across servers.
HTTP transaction handles, prepared resources, writes outside the enabled
table modes and unlisted public APIs stay closed to tenants. Health and readiness remain available.
Use a separate local account with global admin permission and no tenant for
operator routes. Operators remain subject to ordinary authorization and
installed row policies.

### Tenant pgwire reads

Set `"pgwire_reads": true` inside `tenant_isolation`, configure
`grants_table_id` and enable a loopback listener at the top level with
`"pgwire": {"enabled":true,"bind_host":"127.0.0.1","bind_port":15432}`.
Keep the transport protected. Omit replication publication and spool
options. Authenticate as a tenant user or via the trusted gateway. Use
the `default` database, `public` schema and autocommit SELECT statements.
A prepared SELECT checks the current grant again at execution and before
resuming a buffered result.

To permit read-only transactions and buffered SELECT cursors, also set
`"pgwire_sessions":true`. Use `BEGIN` or `BEGIN READ ONLY` with the
default READ COMMITTED isolation. Finish with COMMIT or ROLLBACK.

```sql
BEGIN READ ONLY;
DECLARE docs CURSOR FOR SELECT label FROM documents ORDER BY label;
FETCH 10 FROM docs;
COMMIT;
```

A changed grant invalidates the block even when the audience and public
revision stay the same. Roll back before starting another transaction.
Revocation also blocks delivery of buffered rows. Keep COPY, physical
replication, advisory locks and sequences off this listener.

### Tenant pgwire writes

Set `"pgwire_writes": true` alongside `"pgwire_reads": true` and the
pinned `grants_table_id`. Enable `sql_set_writes` on the target document
stream or `native_sql_writes` on the target permanent table. The client
needs read and write permissions and an active grant. Autocommit supports
prepared statements and `RETURNING`. Plain `BEGIN` remains read-only. The server rejects writes with credential row filters.
Provision local accounts on each listener that authenticates the client.
For example, a data listener and a separate metadata HTTP ingress can have
independent user stores. A single shared live grant still governs the same
tenant and credential principal across those ingresses.

```sql
UPDATE documents SET label = $1 WHERE _id = $2 RETURNING label;
```

### Tenant pgwire transactions

For a writable block, enable `pgwire_reads`, `pgwire_sessions`,
`pgwire_writes` and `pgwire_transactions` in `tenant_isolation`. Set
`sql_transactions` on the live grant and on each target. Each target
needs `tenant_keys` and either `native_sql_writes` or managed document
`sql_set_writes` with a durable change stream. Only READ COMMITTED is
supported. Open the block explicitly on an autocommit connection.

```sql
BEGIN READ WRITE;
UPDATE documents SET label = 'approved' WHERE _id = $1;
SELECT label FROM documents WHERE _id = $1;
COMMIT;
```

Send the statements separately and bind the scoped key in each command.
Staged writes are visible on that connection. A replaced grant, changed
policy or conflicting stream head blocks publication. Roll back an
interrupted block. On SQLSTATE `40003`, reconcile the transaction ID
before issuing any new write. See the [commit protocol](../design/tenant-isolation.md#explicit-tenant-write-transactions)
for limits and recovery.

### Tenant MCP tools

Enable `tenant_tools` in the profile and on the caller's live grant,
pin `grants_table_id` and enable the document API on the intended tables.
Use POST on `/mcp/v1/tenant` on a data or standalone listener with the
caller's credential, TLS and MCP protocol version `2025-06-18`. Each request is stateless.
Initialize, send `notifications/initialized` and discover capabilities
using `tools/list`. For example, a document query uses this call.

```json
{
  "jsonrpc": "2.0",
  "id": 7,
  "method": "tools/call",
  "params": {
    "name": "tenant_query",
    "arguments": {"table": "documents", "data": {"fields": ["label"]}}
  }
}
```

`tenant_lookup` takes `table` and the scoped `key`. `tenant_query` and
`tenant_batch` take `table` and the corresponding HTTP request object
under `data`. Batches need `tenant_tool_writes` on the grant, table write
permission and `document_writes` on the table. Use a local credential for
batch writes. The result's first text item contains JSON on success.
Check HTTP status, JSON-RPC errors and `result.isError` before consuming
it. Tool calls cannot select a tenant, execute SQL or open a session.
Do not automatically retry a write after losing its response.

For a serverless caller bind the [Worker](../../examples/cloudflare-serverless/tenant-tools.mjs)
to the native service as `ANTFLY`. The Worker forwards only the individual
caller's authorization and fixes the upstream path. A server-side agent
can use `tenantAgentTools(request, env, "documents")` for lookup and query.
Pass `{allowWrites: true}` as the fourth argument to expose batch as well.
Construct these functions for each request and discard them afterward.
Use a server-side client. Browser origins, redirects, session IDs and
operator credentials are excluded from this endpoint.

### Gateway SQL writes

Grant this capability separately on each side of the trust boundary.

1. Enable `"gateway_sql_writes": true` under `tenant_isolation`. Pin the
   grants table and opt in the destination as above. PostgreSQL clients
   also need both pgwire switches.
2. Set `gateway_sql_writes` on the live grant for the tenant and trusted
   principal. Rotate the grant when withdrawing access.
3. Have the issuer sign a user assertion with `read` and `write` on the
   logical table and a `tenant_sql_write_table_id` claim containing the
   physical ID as a decimal string. Issue a fresh assertion after a
   table replacement. Never take this ID from an untrusted request.

The gateway can execute single-statement INSERT, UPDATE and DELETE over
HTTP SQL and pgwire. The server checks the target ID and both permissions
for each phase of the mutation, including old-row reads, normalization and
relational integrity checks. Direct document mutations, delegated view proofs and
administrative jobs remain unavailable to that credential.

### Declaring a tenant key

Use a local administrator on an authenticated instance. For a new table
with tenant-wide application access, submit each statement separately.

```sql
CREATE TABLE documents (
    tenant_id TEXT NOT NULL,
    id TEXT NOT NULL,
    content TEXT,
    PRIMARY KEY (tenant_id, id)
);
CREATE POLICY app_access ON documents AS PERMISSIVE FOR ALL TO PUBLIC
    USING (true) WITH CHECK (true);
ALTER TABLE documents SET TENANT KEY (tenant_id);
```

The permissive policy is an explicit choice. Narrow it when the application
requires additional access restrictions. The final statement creates the
restrictive `antfly_tenant_key` policy for all commands and starts row-level
security publication in the same metadata commit. Both existing and new
images must match `auth_attribute('tenant_id')`. Use a string column with a
lowercase SQL identifier. Repeating the declaration for the same column
is safe. A conflicting column or policy definition is rejected.

Wait for the serving policy generation and catalog epoch before enrolling
the immutable table ID, verifying grants and enabling tenant access. For a
fresh relational table, use `tenant_keys` and `native_sql_writes` as below.
Verify the physical key layout before enabling prefix routing on an existing
table. The command cannot rewrite old data or grant table privileges.
For normal SQL inserts the database generates a tenant-prefixed storage ID
when `_id` is omitted. The application can use its logical key directly.

```sql
INSERT INTO documents (tenant_id, id, content) VALUES ('acme', 'one', 'First');
SELECT content FROM documents WHERE id = 'one';
```

### Converting an existing SQL table online

The tenant key declaration installs the row policy. Converting a populated
table is a separate, resumable operation. First verify the owner column
against an independent assignment. Every row must have a valid tenant.
Retain a backup and stable application keys. A conversion changes legacy
physical `_id` values. Legacy IDs must be nonempty UTF-8 strings of at
most 4,096 bytes. An already scoped key stays intact. An ordinary
conversion requires a declared, non-temporal primary key containing the
tenant column directly. SQL clients should use those primary key columns.
Choose `running_mapped` if consumers need to translate old physical IDs.
Documents and tables without a qualifying primary key require this explicit
choice. Account for one private mapping record per moved row.

Use a permanent table in `default.public` with the mandatory boundary
and full tenant visibility for the maintenance account. Every unique
constraint must include the tenant column as a direct key. The native
writer rejects triggers, foreign keys, sequence defaults, partial tenant
policies for this operation and global uniqueness exceptions. Do not
combine conversion with SQL transactions or the document change stream.
Upgrade all metadata voters, storage owners and gateways first. A gateway
with a loaded tenant profile reports `X-Antfly-Tenant-Writer: 1` on its
operator status endpoint. Install the persistent write barrier once per
table, after defining the permissive access policy.

```sql
ALTER TABLE documents SET TENANT KEY (tenant_id) FOR MIGRATION;
```

The SDK builder is `TenantMigrationKeyRequest`. Wait for the successor
publication to become active before pinning its generation and epoch.
With the profile installed, run `SHOW TENANT WRITER ON documents` or
`ShowTenantWriter` to verify the live table ID, writer version, logical
key eligibility and serving policy cut before enrolling a worker.
The change also works on an existing matching tenant key. Storage now
checks authenticated SQL intent and the tenant prefix on every insert,
including distributed writes. Old writers, ordinary batch imports and
raw administrative inserts cannot write this table. The barrier remains
in effect after cancellation and completion. You cannot drop or modify
this boundary or disable its row policies. Keep schema and policy
publications stable during a pass.

```json
{"table_id":18,"tenant_column":"tenant_id","policy_generation":2,"catalog_epoch":9,"native_sql_writes":true,"online_rekey":true}
```

Under this profile the normal tenant SQL writer scopes every new insert.
Updates and deletes still work on old rows. Use a separate local worker
with read, write and replicate permissions on this table, the same tenant
claim, no extra row filter and an enabled credential grant with `rekey`
set to true. An administrator can create a new credential with
`CreateTenantWorker` using a `TenantWorkerSpec` with `Rekey: true`,
the deployment's grant epoch and grants table ID and the exact table map.
Choose the serving ingress that will run the worker. Save the returned
grant version for `RevokeTenantWorker`. The account password is discarded.
A lost response requires inspection before issuing another command.

Submit standalone local operator statements to `POST /db/v1/sql`.

```sql
SHOW TENANT 'acme' MIGRATION ON documents;
ALTER TENANT 'acme' SET MIGRATION ON documents = 'running'
    USING 'basic:acme-move' AT 18 IF GENERATION 0;
```

Read the JSON value in the `migration` column. The initial state is
`idle` at generation zero. Expect `inspecting`, `copying`, `validating`
and finally `ready`. Inspect `blocked_at`, `blocked_reason` and
`rows_moved` if progress stops. A missing local account needs attention
on the worker ingress. Never infer completion from a row count.

Use the approved physical `table_id` in `AT` and the observed job generation
in `IF GENERATION`. A replacement table can restart at generation zero.
A stale ID or generation returns HTTP 409. Check status after an uncertain
response. In Go use `ShowTenantMigration` and `SetTenantMigrationAt`.
The earlier `SetTenantMigration` and SQL without `AT` address whichever
table currently holds the name. Never drop an ID check on retry.

For a read-only inspection of application rows, start with `preflight`
instead. This publishes checkpoints and stops at `checked`. Review
`logical_primary_key`, `writer_version`, `rows_scanned` and `legacy_rows`.
Counts describe one scan while writes continue. A subsequent run checks
again under its own grant and schema. For example, on a document table
with an idle ticket, submit the first statement and wait for `checked`
before submitting the second.

```sql
ALTER TENANT 'acme' SET MIGRATION ON events = 'preflight'
    USING 'basic:acme-move' AT 72 IF GENERATION 0;
ALTER TENANT 'acme' SET MIGRATION ON events = 'running_mapped'
    USING 'basic:acme-move' AT 72 IF GENERATION 1;
SHOW TENANT $1 MIGRATION ON events KEY $2;
```

Bind the tenant and original ID as strings in the lookup. The SDK exposes
`LookupTenantMigrationKey`. A null `new_id` means no move was recorded for
that tenant and table, including an already scoped ID. The lookup is
operator-only and remains available with `tenant_keys`. Translate external
references explicitly. Ordinary reads never resolve aliases.

To pause an unfinished conversion, use the observed generation. Resume
with the next observed generation after correcting the worker or policy.

```sql
ALTER TENANT 'acme' SET MIGRATION ON documents = 'canceled' AT 18 IF GENERATION 1;
ALTER TENANT 'acme' SET MIGRATION ON documents = 'running'
    USING 'basic:acme-move' AT 18 IF GENERATION 2;
```

Cancellation fences the next page and retains all committed rows. Resume
rescans the table and skips converted keys. A validated tenant can use
prefix reads while other tenants still use filtered scans. Keep
`online_rekey` enabled until every owner has been independently verified.
Only then replace it with `tenant_keys` across the deployment and enable
whole-table range placement for that layout. Never
remove the row policy or drop the private control records to roll back.

#### Exporting and retiring ID translations

A completed mapped conversion is immutable until a local operator
retires its translations. Read the status first. `mapping_count` and
`mappings_removed` count retained and deleted records. `mapping_bytes`
counts the retained index keys and canonical JSON values in bytes. It
excludes replication and storage engine overhead. A null count of bytes
means an earlier binary moved rows before accounting was available.
An export of those rows still reports each page's logical size.

For a physical table with ID 72 and a ready ticket at generation 4,
bind the tenant to `$1` and the empty string to `$2`.

```sql
SHOW TENANT $1 MIGRATION ON events MAPPINGS $2 AT 72 IF GENERATION 4;
```

Save the `mappings` array of `old` and `new` pairs and the returned
`next` token together. Pass that token as `$2` for the next page.
Only an empty token ends the export. Replaying the same cursor is
safe within a generation. Compare the exported count to `mapping_count`.
If another operator changes the generation, restart the export.
Each request reads at most 32 mappings and honors a smaller transfer
page limit. Use `ExportTenantMappings` in Go.

Update external references and verify the consumer cutover before
acknowledging. Choose a positive retention time in seconds that covers
the required rollback and backup window. This example uses 30 days.

```sql
ALTER TENANT $1 SET MIGRATION ON events = 'acknowledged' RETAIN 2592000 AT 72 IF GENERATION 4;
```

Acknowledgement fixes the earliest collection time. Inspect
`acknowledged_at_ms` and `retain_until_ms` as UTC Unix milliseconds.
Keep host clocks synchronized. After the deadline, collect one page.

```sql
ALTER TENANT $1 SET MIGRATION ON events = 'collect' AT 72 IF GENERATION 5;
```

The Go methods are `AcknowledgeTenantMappings` and
`CollectTenantMappings`. Every successful decision advances the
generation. Read status again after each request, including timeouts.
Continue with the current generation until `mapping_count` reaches zero.
An early, duplicate or stale request fails with a conflict. Export
closes when collection begins. Point lookup can still find retained
entries. The application rows, their scoped keys and the ready ticket
survive collection. Restoring an earlier backup can bring translations
and an older retention decision back. Reconcile consumer state before
resuming cleanup. No background timer deletes mappings.

### SQL writes on existing tables

For a permanent relational or document table, configure `grants_table_id`
and add a table entry like this to `tenant_isolation.tables`. Use the
actual table ID, owner column, policy generation and catalog epoch.

```json
{"table_id":18,"tenant_column":"account","policy_generation":2,"catalog_epoch":9,"tenant_keys":true,"native_sql_writes":true}
```

Use a local credential with an active private grant, no credential filter,
native read and write access, and SQL permission for SELECT and the
requested mutation. Submit one INSERT, UPDATE or DELETE per request to
`POST /db/v1/sql`. Each mutation checks the tenant policy and conditions
commit on the grant and affected row versions. The same statement and row
limits as [document set operations](#tenant-document-access) apply.
Additional source tables must support managed document writes.

Use [tenant-prefixed keys](#key-layout-and-source-knowledge) for every
row. Each relational unique constraint or unique index must include the
owner as a plain key column, for example `UNIQUE (account, label)`.
An included payload, expression or collated key alone cannot establish
this boundary. An unsafe constraint blocks writes for the entire table.

**Upgrade existing configurations before restarting.** For legacy tables
with global keys, migrate to owner-qualified constraints and [convert the
keys online](#converting-an-existing-sql-table-online) or explicitly configure `"tenant_keys":false,"allow_global_conflicts":true`.
In this compatibility mode a conflict can reveal occupancy to another
tenant. Use it only where this disclosure is acceptable.

Native SQL writes have no document stream, document jobs or replica tracking.
The online conversion uses a separate operator-controlled maintenance task.
Do not combine them with `document_api`, `shared_reference` or
`audience_scoped`. Triggers, foreign keys and sequence defaults are
ineligible.

### Tenant document access

Enable `document_api` only on an ordinary document table in
`default.public` with verified tenant keys. It cannot be combined with
`audience_scoped` or `shared_reference`. The example also enables writes,
which require the [private grant table](#revoking-a-tenant-grant). Provision
that table and the required credentials first. Apply these settings on
every public node.

```json
{
  "enable_auth": true,
  "tenant_isolation": {
    "grants_table_id": 23,
    "tables": [{
      "table_id": 17, "policy_generation": 2, "catalog_epoch": 9,
      "tenant_column": "tenant_id", "tenant_keys": true,
      "follow_policy": true, "document_api": true, "document_writes": true
    }]
  }
}
```

Use `sdk.NewTenantPartition` to encode keys. For tenant `alpha` and
local key `a` the resulting key is `t/YWxwaGE/YQ`. URL-encode the slashes
in a lookup path. Prefix bounds supplement the mandatory owner check.
All document routes use the prefix `/db/v1/tables/{table}`.

| Method and suffix | Supported operation |
| --- | --- |
| `GET /documents/t%2FYWxwaGE%2FYQ` | Look up the current authorized image. An invisible row within the prefix returns 404. |
| `POST /documents` | Scan up to 4,096 keys per request as NDJSON. Use the previous key for pagination. Caller bounds must stay within the tenant range. |
| `POST /query` | Filter, score and aggregate fewer than 4,096 admitted rows. A larger result set fails the request before ranking. |
| `POST /batch` | With `document_writes`, apply up to 128 unique inserts and deletes. Only `sync_level: "write"` is supported. |

For `/query`, use `query` or `filter_query` for a scan filter. The example
scores `label` by term coverage and `embedding` by cosine similarity.
Specify `fields` for projection. Without it, hits omit the source. Counts
and aggregates cover all matches before pagination. Numeric metrics include
`sum`, `avg`, `min` and `max`. Cardinality counts distinct strings.
Use a single key in `search_after` or `search_before` for unranked pages
without offsets. Every page uses current permissions and can observe changes.

```json
{
  "text": "green", "vector": [1, 0], "fields": ["label"], "limit": 20,
  "aggregations": {"items": {"type": "count"}, "cost": {"type": "sum", "field": "price"}}
}
```

To maintain persistent postings, also enable `search_index` on a table
with `document_writes`. Every dispatcher write then updates the index.
For existing data, use a local credential with read and write access
and send the following to `POST /db/v1/sql` for each page of up to 128
keys before enabling indexed queries.

```json
{"statement":"INDEX TENANT DOCUMENTS $1 ON $2","parameters":[{"keys":["t/YWxwaGE/YQ"]},"documents"]}
```

Check `rows_affected` or use `IndexTenantDocuments(ctx, "documents", keys)`
and check its mutation outcome. Reindexing issues a change event and leaves
the primary unchanged. Keep direct writers off this table. With only
`search_index` the server cannot infer completeness of a partial backfill.

Add `"indexed":true` to a query with `text`, `vector` or both. Omit
`query` and `filter_query`. The index uses at most 256 unique label terms
per document and four angular buckets for up to 1,024 dimensions. Limit
each batch to 512 distinct posting lists touched. Each list holds at most
16,384 keys and 2 MiB. A query admits up to 16,384 distinct private
candidates and fewer than 4,096 visible documents. Narrow the query or
split the batch if it exceeds a bound. Vector and hybrid retrieval are
approximate. Counts and aggregates describe the authorized candidates.
Omit `indexed` for exhaustive scoring within the scan limit.

#### Adaptive tenant search

An adaptive table may name `native_text_index` and `native_vector_index`.
For example, with a primary-document full-text index configured, send
`{"full_text":"label:apple","fields":["label"]}` to the table query
route. The native text filter is unranked and cannot be combined with
`text`, `vector`, `indexed`, `query` or `filter_query`. Complete the
backfill first. A missing or lagging text index cannot answer this query.

For approximate vector requests above the small-tenant threshold the
planner can use a direct cosine HBC index on `embedding`. It requires a
whole-tenant reader, an exact generation match and a verifiable key
mapping. Plans are `hbc` or `hbc_hybrid`. Unavailable native capabilities
can fall back to angular postings. Leave `indexed` off for exact scoring.

After upgrading all serving nodes, set both `"search_index":true` and
`"adaptive_search":true` on the document table. The first indexed write
activates the new format for that tenant. Keep both options enabled from
then on. Backfill existing rows in ascending physical key order with
`INDEX TENANT DOCUMENTS`, using a credential that can read the whole
tenant and write the table. Repeat the backfill after schema changes.
The dispatcher checks the keys against an authorized scan, including when
upgrading from the original posting format. A missing key keeps the
checkpoint open. Until coverage is complete, requests use the bounded
exhaustive path and can fail at the scan limit.

| Request | Plan with complete coverage |
| --- | --- |
| Text only, `indexed:true` | Use the tenant's normalized label postings. |
| Text only, default | Use postings for a promoted tenant when all documents have labels. Otherwise scan. |
| Vector or hybrid, `indexed:true` | Score exhaustively through 128 documents. Above that, rerank HBC or angular candidates and any text matches. |
| Vector or hybrid, default | Score exhaustively. |
| Additional query or filter | Use the authorized scan. Omit `indexed`. |

Over 128 documents, or after 120 searches within a node's one-minute
activity window, the next write enables partitioning. Inline lists split
on update at 32 keys for promoted tenants and above 128 keys otherwise.
Each of the 32 buckets can hold up to 16,384 keys and 2 MiB. Per table
operation the index allows 4,096 control-record reads and 4,096 writes,
up to 16 MiB in each direction. The same 512-list update and 16,384
candidate limits apply. Indexed hydration admits fewer than 4,096 visible
documents and at most 16 MiB of row data.

To measure the plan, send the following to `POST /db/v1/tables/documents/query`.

```json
{"indexed":true,"vector":[1,0],"limit":10,"index_stats":true,"audit_recall":true}
```

The top-level `index_stats` contains the plan, generation, coverage,
document and posting counts, logical posting bytes, partition counts,
cumulative maintenance writes, bytes and nanoseconds, per-query candidate
and visible counts, index reads, bytes read and elapsed nanoseconds.
`dense_read` is true when a single authorized range scan supplied all
the candidates. Counts and aggregates still use only matching rows.
`audit_recall` adds `recall_at_k` by comparing an indexed vector or hybrid
page with exhaustive top K under the same stream head. The extra scan
must fit the normal scan limit. Use zero offset and a positive limit.
Only callers with whole-tenant visibility and no credential filter can
request statistics. In Go, use `QueryTenantDocuments` with
`sdk.TenantDocumentQuery` and read `result.IndexStats`.

For tenant-keyed relational tables, define a shared relational index with
the tenant column first, followed by frequently constrained columns. For
example, a table whose tenant column is `account` can use
`{"name":"account_status","keys":[{"column":"account"},{"column":"status"}]}`
in `relational_indexes`. A SQL predicate on `status` can then use the
authenticated tenant equality automatically. This optimization works
independently of the document search flags.

#### Document graph traversal

For graph traversal call `SearchTenantDocuments` or send this body to
`POST /db/v1/sql`. Each document supplies a `label`, an `embedding` and
optional `neighbors` containing document keys. Only admitted nodes
participate in traversal. Graph keys may contain up to 256 bytes after
encoding. This builds a request-local index. It requires
no issuer or published collection. Use `exact: true` for exhaustive ranking.

```json
{"statement":"SEARCH TENANT DOCUMENTS $1 ON $2","parameters":[{"vector":[1,0],"anchor":"t/YWxwaGE/YQ","max_depth":2},"documents"]}
```

For `/batch` use a local credential with read and write access and no
credential row filter. The owner checks the old and new images. Each insert
must carry the selected tenant and use no top-level fields beginning with
`_`. The batch, grant condition and change record share one transaction.
A 201 confirms commit. A 202 indicates pending propagation, visibility or
repair. A lost response or a failed release check can follow a commit.
Reconcile the stored state before retrying. Replay keys are unsupported.

```json
{"inserts":{"t/YWxwaGE/YQ":{"tenant_id":"alpha","label":"green","embedding":[1,0],"price":7}},"sync_level":"write"}
```

Enable `sql_writes` in addition to `document_writes` to use single-row
document DML at `POST /db/v1/sql` with the same local credentials.
Use a single request for each statement and pass parameters as a JSON
array. Leave the database, namespace, session, limit and read requirements
unset. The following statements illustrate the accepted shapes.

```sql
INSERT INTO documents (_id, tenant_id, label, embedding) VALUES ($1,$2,$3,$4)
UPDATE documents SET label = $1 WHERE _id = $2
DELETE FROM documents WHERE _id = $1
```

INSERT requires an unused key. UPDATE preserves unspecified fields.
Missing or invisible rows affect zero rows on UPDATE and DELETE.
Concurrent changes can return HTTP 409. A commit includes `mutation_outcome`.
HTTP 202 with `committed_pending` or `committed_repair_required` confirms
commit. Go `ExecuteSQL` returns the SQL result for either of these 202
outcomes. Inspect `MutationOutcome` and reconcile visibility or repair
before continuing. Never replay a confirmed commit.

**Atomic writes to multiple tables.** Set `sql_transactions: true` on
every participating managed document table and in the private grant.
Also enable `sql_writes` and `durable_changes` on each table. Use a local
unfiltered read/write account. Send one SQL request, with the first
target table as the second parameter.

```json
{
  "statement": "COMMIT TENANT TRANSACTION $1 ON $2",
  "parameters": [
    {
      "id": "move-42",
      "statements": [
        {"statement": "UPDATE documents SET label=$1 WHERE _id=$2", "parameters": ["archived", "t/YWxwaGE/YQ"]},
        {"statement": "INSERT INTO archive (_id,tenant_id,label) VALUES ($1,$2,$3)", "parameters": ["t/YWxwaGE/YQ", "alpha", "copy"]}
      ]
    },
    "documents"
  ]
}
```

In Go call `CommitTenantTransaction(ctx, "documents", id, statements)`
with `[]sdk.TenantStatement`. Use a unique ID of 1–64 ASCII letters,
digits, underscores or hyphens. By default a request admits 1–128
statements across at most eight tables in the default namespace. Submit
one operation per table/key pair. The envelope limit is 2 MiB and each
SQL string can use 16 KiB.
Use single-row inserts or exact `_id` updates and deletes with literals
or parameters. Omit expressions, RETURNING and conflict clauses. Every
update or delete must match one visible row. A denial or conflict aborts
the complete request.

After upgrading every peer, set `transaction_limits` inside
`tenant_isolation` on every ingress to change these defaults. For example,
this fragment admits 512 statements across 12 tables.

```json
{"transaction_limits":{"statements":512,"tables":12}}
```

The permitted ranges are 1–4,096 statements in total and 1–64 distinct
managed tables. Either field can be omitted to keep its default. Changing
these limits grants no permissions. Keep the same configuration on retry
ingresses. Larger requests still have to fit the byte, deadline and
storage budgets. Each affected table can advance by several 128-key log
entries in one atomic commit. Use the raw log's `first` and `last` fields
to group that table's entries. Avoid splitting an atomic operation into
separate requests to get around admission limits.

The JSON result in the `transaction` column reports `id`, `rows_affected`
and `status`. Treat `committed`, `committed_pending` and
`committed_repair_required` as committed decisions. After a lost reply,
retry the same request with the same ID, credential and grant. A matching
receipt returns `recorded`. Confirm visibility separately. Changed input
or a replaced grant can return 409. Keep the private receipt records
through the retry window and use new IDs for new work.

Enable `sql_set_writes` alongside `sql_writes` for set operations. This
allows multi-row VALUES, INSERT SELECT, UPDATE FROM, DELETE USING,
expressions and RETURNING under the same tenant checks. A missing WHERE
can change every visible row. Each statement can change up to 4,096 rows,
return up to 4,096 rows and scan up to 65,536 rows within its memory budget.
The target and up to eight additional document inputs must be configured
for managed writes. Each input needs separate read permission. Concurrent
managed changes to an input in this tenant can cause HTTP 409. Use
single-statement HTTP requests. Conflict clauses, triggers, sequences and
multi-target mutations are unavailable.

```sql
UPDATE documents SET label = upper(label) WHERE label = $1 RETURNING _id, label
UPDATE documents AS d SET label = s.label FROM staging AS s WHERE d._id = s._id
```

Call `PollTenantChanges(ctx, "documents", nil, 16)` before the initial
scan to get the current head. Pass the last cursor on subsequent polls,
or send the equivalent SQL command with a limit from 1 to 32.

```json
{"statement":"POLL TENANT CHANGES $1 ON $2","parameters":[{"after":42,"limit":16},"documents"]}
```

Polls require read access and an active grant on a table configured for
document writes. Keep each cursor with its tenant, table and credential.
Events contain currently readable keys. Fetch their new images. On
`invalidate: true` or HTTP 409, restart from a fresh head and rescan.
By default the stream retains the last 256 events per tenant and table.
One SQL commit can produce several consecutive events of up to 128 keys
each. Apply all events through the new head before considering a mirror
current.
Add `durable_changes` to the table configuration alongside `document_writes`
to retain subsequent records by sequence. Upgrade every node first and
keep this enabled once activated. Budget for ongoing storage growth.
Call `PollTenantImages` or add `"images":true` to the polling options
to receive current permitted
documents keyed by ID with each event. The stream
reveals batch activity within the tenant. It excludes administrative
writes, maintenance outside this dispatcher and policy changes. Refresh separately when
permissions change. See [delivery and recovery](../design/tenant-isolation.md#document-mutations-and-invalidations).

For a background consumer use the Go SDK's
`RunTenantJob(ctx, "documents", 0, 16, time.Second, handle)` or call
`ProcessTenantJob` for one page. A handler takes `context.Context` and
`sdk.TenantChangePage` and returns an error. Each slot from 0 through 15
has its own durable checkpoint for this table, tenant and exact credential
grant. The first poll begins at the first durable sequence. Seed any
earlier state separately. Returning an error leaves the page unacknowledged.
Make processing idempotent, supervise the worker, and handle invalidations
by refreshing your local view. Grant replacement starts a new checkpoint.

### Tenant placement and limits

Set this optional `placement` object inside `tenant_isolation`. Deploy it
to metadata, data and ingress nodes. IDs are the tenant claim values
before key encoding. Omitted tenants retain the normal defaults.

```json
{
  "shared_slots": 32,
  "overrides": [
    {
      "tenant_id": "store-7",
      "indexes": "dedicated",
      "limits": {
        "concurrency": 6,
        "reserved_slots": 2,
        "maintenance_concurrency": 1,
        "timeout_ms": 8000,
        "scan_rows": 500000,
        "memory_bytes": 67108864,
        "spill_bytes": 0
      }
    },
    {
      "tenant_id": "archive",
      "consensus_groups": "dedicated",
      "node_ids": [11, 12, 13, 14]
    }
  ]
}
```

* `shared_slots` sets an optional per-ingress shared request budget.
  A tenant first uses its own `reserved_slots` and then borrows shared
  capacity up to its concurrency cap. In this example the node admits up
  to 32 shared requests plus two reserved for store-7. Unused reservations
  stay available for their owner. Leave both options unset to retain the
  existing per-tenant concurrency limits without an additional shared cap.
* `indexes` controls posting lists on adaptive tables. The default
  `adaptive` responds to size and search activity. `shared` keeps small
  lists inline. `dedicated` segments each touched list, even if small.
  Oversize lists always split. Changes are applied lazily on writes.
* `consensus_groups` defaults to `shared`. Choose `dedicated` to protect
  the two edges of this tenant's primary span on each table with
  `tenant_keys`. A large tenant may span several groups. Choose
  `coalesce` without node IDs to request size-safe merging at those edges.
  Enable allocation, and enable online merges for QuePaxa demotion.
  An active or pending row policy pins the owner set. If a requested
  boundary is missing, the planner defers the change on that table.
  Choose `partition` with at least three exclusive data nodes for a
  whole physical table enrolled below. This reserves nodes without
  creating tenant-prefix boundaries.
* `staging_table_ids` is an optional list beside `overrides`. Use it
  to prepare unserved tenant-keyed destinations before installing policy.
  Each physical ID must be unique and distinct from the grants table and
  every entry in `tables`. The combined table limit is 4,096. A staging ID
  grants no access. Verify the ranges, then publish policy and replace
  the staging ID with a serving pin. Keep existing policies active
  throughout a migration. See the [range transition design](../design/tenant-placement.md#range-transitions).
* `node_ids` reserves an exclusive set of eligible data nodes for a
  dedicated tenant. Each node can be reserved once. Keep sufficient
  eligible nodes in both the shared and reserved pools. Transitions are
  asynchronous. A configured target alone cannot guarantee exclusivity.
* `limits` overrides local request concurrency and can cap maintenance,
  request time, SQL scanned rows, working memory and spill. Zero disables
  spill. Other limits must be positive. `memory_bytes` tightens the SQL
  retained memory limit and the 128 MiB working limit for each document
  request, MCP tool request or background job attempt. Temporary pages
  share that allowance and release it when the page closes.
  `result_bytes` caps document read and retrieval payloads. `posting_bytes`
  caps logical posting growth per table and tenant. Deletes and non-growing
  updates remain possible.
* With `cluster_quota` configured, `cluster_concurrency` and
  `requests_per_minute` can tighten its replicated ledger limits for
  this tenant across all ingress nodes. Changes preserve active slots
  and the current minute's count.
* `candidates` caps unique posting candidates at up to 16,384.
  `index_read_bytes` and `index_write_bytes` each allow up to 16 MiB of
  adaptive index work per operation. `evidence_rows` caps knowledge
  retrieval at up to 65,536 rows. By default, the manifest, directories
  and vector blocks can total 24 MiB, and the reader’s visibility
  record can use another 32 KiB. Set `evidence_bytes` to limit their
  combined size to at most 24 MiB. The 32 KiB visibility limit still
  applies. Exceeding a budget fails the operation without truncation.

Up to 4,096 tenant overrides and 256 nodes per pool are supported.
The optional `revision` is a 64-character lowercase hexadecimal string
for rollout acknowledgement. See the
[placement design](../design/tenant-placement.md) for transition checks
and the limits of physical isolation.

### Whole relations and knowledge pages

For a protected table created exclusively for one customer, set
`exclusive_tenant` to the authenticated tenant ID at enrollment. Include
the usual tenant column and policy pins. Every range of that relation
follows its dedicated node pool. The binding also restricts joins and
writes. It cannot be combined with a shared reference or a copy pair.
Leave it unset on mixed tables. Moving replicas preserves the relation ID.

Upgrade all readers and grant writers before using the alternate index
layout. In Go set `TenantIndexJob.TenantPages` or call
`StagePartitionedTenantKnowledge` for a new publication. For an existing
grant call `MoveTenantIndex(ctx, tenant, principal, version, true)`. Read
the authoritative grant version first. On conflict, reread and recheck
the decision. Use `false` to move back. Missing or corrupt pages fail
closed. Old pages can still be referenced by other grants.

Set `tenant_isolation.placement.tenant_index_ranges` to true to include
the private grants table in dedicated prefix splits and coalescing.
Only tenant-prefixed pages move to those ranges. Grant records, access
bitmaps and the legacy page layout stay outside the prefix. Check the
grants table ID alongside the other spans before acknowledging placement.

### Catalog placement

Use the [protected pair prerequisites](#moving-a-tenant-between-protected-tables)
below. Set `partitioned: true` on the original relation. To reuse one
enrolled destination across tenants, enable `server_jobs` there, omit
`replica_principal` and add the following fields to its serving entry.

```json
{
  "replica_source": 42,
  "partition": {"mode":"catalog","name":"documents_hot","pooled":true,"tenant_id":""}
}
```

Set these fields under `tenant_isolation.placement`. Start with metering
disabled unless the controller will use read load. The example allows
two in-flight moves across a single pooled destination.

```json
{
  "automatic_slots": 1,
  "transfers": {
    "concurrent": 2,
    "lease_ms": 60000,
    "bytes_per_second": 104857600,
    "page_rows": 64,
    "target_page_ms": 2000,
    "foreground_slots": 2,
    "page_quantum": 4,
    "meter_reads": true
  },
  "document_units": 128,
  "overrides": [{"tenant_id":"store-7","limits":{"document_units":16}}]
}
```

The transfer object is required for catalog targets. With an empty
object the defaults are one active move, 60 seconds, 100 MiB per
second, 64 rows and no read meter. Supported bounds are 1–256 moves,
1–300 seconds, at least 2 MiB per second and 1–128 baseline rows.
Document work limits are optional and independent of the transfer budget.

All three scheduling settings default to zero. Enable them only after
upgrading all readers and workers. `foreground_slots` leaves at least that
many tenant request slots and, when configured, shared request slots for
foreground work. Set it below each effective concurrency limit and the
shared limit. `target_page_ms` accepts 1–30,000 for adaptive baseline and
rekey pages. `page_quantum` accepts 1–64 for a bounded turn before a worker
must compete again for a transfer lease. Leave time for existing leases
to expire before rolling back to readers without the turn counter.

An administrator can use `SHOW TENANT MAINTENANCE` or the Go SDK's
`ShowTenantMaintenance` to read process counters without selecting a tenant.
See the [sampling and load test procedure](../design/tenant-placement-controller.md#sampling-maintenance-work).

After verifying all serving pins, use a private operator client to publish
a plan. Replace the three physical IDs with the verified live IDs.

```go
plan := sdk.TenantPlacementPlan{
    TenantID: "store-7", GrantsTableID: 10, Generation: 1,
    Mode: "observe", Worker: "basic:store7-copy",
    Targets: []sdk.TenantPlacementTarget{{
        Source: "documents", Root: 42, Destination: "documents_hot", Target: 57,
    }},
    Promote: sdk.TenantWorkThresholds{Reads: 20000, WriteBytes: 64 << 20},
    Demote: sdk.TenantWorkThresholds{Reads: 2000, WriteBytes: 8 << 20},
    ColdWindows: 6,
}
if err := operator.ApplyTenantPlacement(ctx, plan); err != nil {
    return err
}
```

To align two to eight targets before grouping, set `PreserveGroups: true`
and choose `Mode: "shared"` or `Mode: "dedicated"`. Include every member
of every existing group. The SDK preserves current memberships and commits
all requests together. Check each source using `ShowTenantPlacementForRoot`
until the owners agree. Then clear `PreserveGroups` and increase the
generation to enroll the complete group.

The named worker needs a tenant-bound local account, table permissions
on both relations, and a current grant with `replicate: true` for the pool.
Submit the continuous job described below as that worker. Observe its
private `observation` record before increasing the generation and changing
the mode to `automatic`. Read counters are approximate. Use `indexes`
with `Text` or `Vector` to serve a secondary while retaining primary writes.
Enable `search_index` and `adaptive_search` on both tables and configure
the corresponding native indexes on the target. SQL rejects an index
plan if the primary cannot use the secondary. Workers also check this
before copying for an externally published plan. After returning to
`shared`, a higher generation with `retire` deletes the inactive copy.
For indexing or retirement, an external worker can also call
`SyncTenantReplica` one page at a time.
See the [controller design](../design/tenant-placement-controller.md)
for group publication, failure handling and retention.

### Running placement workers automatically

Set `placement.managed_workers` to true with positive `automatic_slots`
and `transfers` limits. Keep `server_jobs` enabled on the approved
destination. Upgrade every worker ingress and stop old continuous jobs
for the same pairs before switching. In this mode catalog pairs advance
only through their managed tickets. Manual sync, cutover and external
replica jobs are rejected for those pairs. When publishing externally, set
`TenantPlacementPlan.ManagedWorkers` to true. SQL publication uses the
loaded profile. Keep exactly one publisher for desired placement.

A dedicated local account needs a tenant claim, read, write and replicate
on each approved source and destination and an enabled grant with
`replicate` set to true. Use `CreateTenantWorker` with the exact table
map to create a fresh account. The method refuses existing accounts and
grants. If you already have an authorized worker, name it directly in
the plan. No customer or administrator password goes into a plan.

The intent and queue markers commit together. The runtime schedules
bounded pages, resumes interrupted work and removes the marker for
completed explicit moves and retirement. Observation, automatic moves
and secondary maintenance remain continuous. `SHOW TENANT ... PLACEMENT`
is available to the local operator in managed mode even when an external
publisher owns changes. Check `phase`, `blocked_at`, `blocked_reason`,
`rows_moved` and the serving owner. Counts track page work and can include
replayed or retired rows. They are independent of physical voter readiness.

### Managing placement with SQL

To give a local database operator control after enrollment, set
`tenant_isolation.placement.sql_management` to `true`. It defaults to
`false` and requires transfer limits and automatic slots. Choose a single
writer for desired state. Stop any external publisher before switching.
Upgrade all participating nodes first. With managed workers disabled, keep
a continuous `replicate` job running for each pair under its own credential.

Use one statement per request to `POST /db/v1/sql` with a local
administrator outside a tenant session. The tenant pgwire listener accepts
application queries only. Use a literal tenant or bind it as `$1`.

```sql
SHOW TENANT 'store-7' PLACEMENT;
ALTER TENANT 'store-7' SET PLACEMENT = 'dedicated' IF GENERATION 1;
ALTER TENANT 'store-7' SET PLACEMENT = 'automatic';
ALTER TENANT 'store-7' SET PLACEMENT = 'shared';
```

`SHOW` returns a JSON array in the `placement` column. Compare desired
`mode` and `generation` with serving `owner` and `epoch` for each root.
IDs and counters are decimal strings. `ALTER` acknowledges the catalog
commit. Wait for the serving owner before relying on a completed move.
After a lost response, read the current generation and state. A stale
condition returns HTTP 409. Reissuing an unchanged healthy plan preserves
its generation. A missing or blocked managed worker can be re-enrolled by
reissuing the mode with the observed generation.

An exact catalog pair with a configured principal can start at generation
zero. Pooled pairs and groups require an initial SDK plan. SQL addresses
the complete matching enrollment, either one pair or a declared group of
two to eight pairs. A pool with no plan for this tenant is outside the
enrollment. SQL checks that it stays unassigned during the command.
All members must agree on generation, worker, mode and membership.

For independent enrollments, use `SHOW TENANT $1 PLACEMENT AT 42` with
the logical source table ID, or `ShowTenantPlacementForRoot` in Go. This
checks and returns that source's entire group, including any other members.
It avoids scanning unrelated pools. The selector is read-only. An unscoped
command still requires a single consistent group.

Use `observe` to collect measurements without moving, or
`automatic` for pressure-driven ownership. On a single pair with a shared
owner use `text`, `vector` or `indexes` for the corresponding secondaries
or `retire` to remove an inactive copy. A dedicated owner in a pool can
share its table with other tenants. Choose exclusive resources separately.

Go clients can build the tenant key declaration with `sdk.TenantKeyRequest`
and submit it with `ExecuteSQL`. After initial enrollment, the operator
can use the generation from a status read to avoid overwriting a change.

```go
state, err := operator.ShowTenantPlacement(ctx, "store-7")
if err != nil {
    return err
}
return operator.SetTenantPlacement(ctx, "store-7", "automatic", &state[0].Generation)
```

### Moving a tenant between protected tables

Use two durable, tenant-keyed document tables in `default.public`.
Create and publish the destination first. Match the source schema and
tenant column and install the same restrictive boundary with unconditional
PUBLIC access for all commands. Both tables need their own serving pins,
`document_api`, `document_writes`, `tenant_keys` and `durable_changes`.
Leave `sql_transactions` and `restore_rows` off. Enable the same SQL write
options on both for applications using SQL. Enable `server_jobs` on the
destination for automatic moves.

Set `partitioned: true` on the original serving entry. Add these fields
to the destination entry, replacing the example source ID and names.

```json
{
  "replica_source": 42,
  "replica_principal": "basic:tenant-worker",
  "partition": {
    "tenant_id": "store-7",
    "name": "documents_store_7",
    "generation": 1,
    "mode": "automatic",
    "promote_writes": 1000,
    "demote_writes": 50,
    "window_ms": 60000,
    "windows": 3,
    "cooldown_ms": 900000
  }
}
```

Grant this local worker read and write access to both tables and an
active grant for that tenant. Deploy to every participant before starting
the worker. For `automatic`, set `placement.automatic_slots` to at least
the number of enrolled automatic pairs. It defaults to zero.
`placement.migration_interval_ms` defaults to 60000 and must be at least
1000. As the worker, execute `SUBMIT TENANT JOB $1 ON $2` with
`{"id":"move7","task":"replicate","source":"documents"}` and
`"documents_store_7"`. One continuous job handles both directions. Cancel
it by ID on the same destination. Manual `CUTOVER TENANT REPLICA` cannot
override an automatic decision.

For explicit placement set `mode` to `dedicated` or `shared`. Increment
`generation` on every change to the partition rule. Keep the same job,
or advance manually with `SYNC TENANT REPLICA` and repeat
`CUTOVER TENANT REPLICA` until the response says `cutover`. Use the
original source and destination arguments in either direction. If a
placement change returns HTTP 503 or its acknowledgement is lost, retry
the same cutover with bounded backoff under the same desired mode and
generation. Repeating a completed cutover leaves its owner in place. The
application continues using `documents`. The SQL gateway signs its
original ID. Local users require permissions on both relations when
routed. Only the named worker may address the copy directly.

For separate native engines, create the desired indexes on the destination
before publication. Configure its own `search_index`, `adaptive_search`,
`native_text_index` and `native_vector_index` as needed. Use a full
document text index and a direct array of cosine vectors. For example,
create these named indexes on the empty table.

```json
{
  "words": {"type": "full_text"},
  "dense": {
    "type": "embeddings",
    "field": "embedding",
    "dimension": 2,
    "distance_metric": "cosine",
    "coverage_policy": "strict"
  }
}
```

Supply the dense values in the document's `embedding` array. Strict
coverage with a field and declared dimension selects direct storage when
no generator, external vector source, template or chunker is specified.
This stores the array in the primary document as well as the HBC index.
Budget for both copies. SQL updates, reverse transfers and exact scoring
use the primary array even while the index is rebuilding.
For a text query, use a field-qualified expression such as
`{"full_text":"label:exclusive"}`. A projected field-only text index
cannot establish complete primary document coverage.

For dedicated data processes set `isolate: true` inside `partition` and supply a
`consensus_groups: partition` override with at least three exclusive
`node_ids`. See [placement and capacity](../design/tenant-placement.md#online-owner-changes)
for rollout, resource requirements and rollback.

### Exporting a tenant snapshot

Enable `export_rows` on a managed table with `document_writes` and set
`"export_rows":true` in the reader's private grant. Send this request to
`POST /db/v1/sql` with read permission.

```json
{"statement":"EXPORT TENANT DOCUMENTS $1 ON $2","parameters":[{"limit":64},"documents"]}
```

Decode the first cell as JSON. It contains `rows` keyed by physical key,
`tenant_id`, `tenant_column`, `whole_tenant`, `scope`, `head` and `next`.
Pass the same `scope` and `head` with
`"after":"<next>"` and a limit from 1 to 128. Stop on an empty page.
Each page rechecks access. A signed gateway reader can change ingress
servers when each recognizes the same identity and grant. A local Basic
account belongs to the server that provisioned it. Another account with
the same username has a different user instance and cannot take over a
cursor. In Go, use `ExportTenantPage` for one request
or `ExportTenantDocuments` for the complete scan. Stage output privately
until the scan succeeds. Discard partial output on an error. A changed
head, policy or grant can return HTTP 409. Restart from the beginning
during a quiet interval. Keep direct writers, TTL expiry, DDL and restores
off the table throughout the scan.

### Following a tenant's logical log

Upgrade all writers first. Enable `raw_changes` on a managed table with
`durable_changes`. Once a tenant has a captured commit, keep capture on.
Writes fail if capture is disabled or a 128-key fragment exceeds 4 MiB.
Plan storage for the exact after-images and deleted keys retained in the
private grants table. Earlier images cannot be reconstructed.

Reserve `"raw_changes":true` in the private grant for a local replication
account. It also needs native table `read` and `replicate` permissions,
no credential filter, and visibility of the entire tenant under the
mandatory boundary and a PUBLIC SELECT policy with `USING (true)`.
The private `replicate` flag used for server-side copies grants no log
access. Log access includes historical values of deleted documents.

```json
{"statement":"READ TENANT LOG $1 ON $2","parameters":[{},"documents"]}
```

An empty parameter object returns `scope`, `available_from`, `cursor` at
the current `head` and no entry. For an initial copy, grant `export_rows`
to this same account and export a complete snapshot. Resume from its
`scope` and numeric `head` using `{"scope":"<scope>","after":42}`.
Each call returns the next position or a null `entry` at the head.
Group entries with the same `first` and `last`, including empty maintenance
positions. Apply all their `inserts` and `deletes` and save the last
cursor in one destination transaction. After a gap or a scope change,
bootstrap again. Ordinary change polls continue to redact delete keys.

In Go, pass the cursor from `ExportTenantDocuments` to `ReadTenantLog`
or `FollowTenantLog`. The latter groups entries by commit for the callback.
Save the callback's checkpoint together with the changes before returning
success. Resume from the last saved checkpoint after an interruption.
Retain access to the original local credential and user instance across
restarts. If you replace the account, start with a new snapshot.

### Backing up and restoring one tenant

Use the Go SDK to back up a complete managed document table for the
current tenant. Use a full-visibility export account. For incremental
updates, use the same account with [log access](#following-a-tenants-logical-log).

```go
archive, err := client.BackupTenantDocuments(ctx, "documents", 64)
if err != nil { return err }
// Optional. Keep the previous archive until this call succeeds.
updated, err := client.AdvanceTenantBackup(ctx, archive)
if err != nil { return err }
_, err = client.RestoreTenantDocuments(ctx, "recovery", updated)
return err
```

Store each successful archive privately with authenticated provenance.
Its SHA-256 checksum detects corruption. An archive holds document data
and a logical position. Recreate schema, permissions, policies and grants
separately. The in-memory APIs `BackupTenantDocuments`,
`AdvanceTenantBackup` and `ApplyTenantLogSegment` need room for the
entire archive. For larger tenants use the page format below.

Use a dedicated random 32-byte key per tenant for encrypted files.
Keep keys separate from the data. Rotate before 2³² encrypted messages
per key, counting headers and frames. Keep a separate trusted record of
the latest successful position to detect rollback. Publish files only
after the SDK succeeds and the output is durably flushed and closed.

- `sdk.SealTenantBackup(archive, key)` encrypts the in-memory archive.
  `sdk.OpenTenantBackup(sealed, key, tenantID, source)` validates the
  expected tenant and table before returning decoded bytes.
- `client.WriteTenantLogSegment(ctx, writer, archive, key)` streams the
  complete next increment through the first observed head. Keep its
  exact base. `sdk.ApplyTenantLogSegment(ctx, reader, archive, key)`
  applies that file offline. Use the returned bytes as the next base.
- For bounded memory, call `client.WriteTenantSnapshot(ctx, writer,
  source, limit, key)` with 1–128 rows per page. Reduce the page size
  if the serialized images exceed 1 MiB. Save the returned log cursor.
  Provide the complete immutable seekable file to
  `client.RestoreTenantSnapshot(ctx, file, tenantID, source, target, key)`.
  Verification completes before the first database request. Retry with
  exactly the same file after an interruption. Use `FollowTenantLog`
  with the saved cursor for subsequent replication.

**Migrating an in-memory archive.** Use
`sdk.MigrateTenantBackup(ctx, writer, archive, tenantID, source, key, sourceSHA256)`
to convert a complete plaintext archive from `BackupTenantDocuments`
or `AdvanceTenantBackup` into the encrypted `WriteTenantSnapshot` format.
Supply the trusted lowercase SHA-256 of the exact input bytes recorded
at export. The embedded checksum alone cannot establish provenance.
The SDK validates the tenant, source and checksum before writing the
first frame. It sorts the keys in memory and preserves the log cursor.
Keep room for the input and decoded archive. No plaintext staging file
is required. Clear caller-owned plaintext and key buffers after use.

Discard partial output on any error. Record the ciphertext digest
separately, verify the durable file with `VerifyTenantBackupInventory`,
and perform a cold restore before retiring the original. Start a new
incremental chain from that encrypted file.

**Incremental recovery with bounded memory.** Start with a file from
`WriteTenantSnapshot`. With source replication permission and
`raw_changes` enabled on the table and grant, call
`client.WriteTenantSnapshotSegment(ctx, writer, base, tenantID, source, key)`.
Read the base from its beginning. Save the encrypted segment and the
returned cursor together. This operation checks the entire base, then
reads changes through the first observed head. Take a fresh snapshot if
the scope changes or the required history is unavailable.

To recover offline, open the immutable base as an `io.ReadSeeker` and
the segment as an `io.Reader`. Write to a separate private file.

```go
end, err := sdk.ApplyTenantSnapshotSegment(
    ctx, next, base, segment, tenantID, source, key, scratchDir,
)
if err == nil && end != expectedCursor {
    err = errors.New("unexpected recovery position")
}
if err == nil { err = next.Sync() }
return errors.Join(err, next.Close())
```

Use a private scratch directory with space for encrypted changes and
intermediate merges. An empty `scratchDir` selects the system temporary
directory. Files named `tenant-delta-*` left by a crash contain encrypted
records with process-local keys. Retire them after the worker stops.
Discard the output on any error and keep the previous base. A successful
file can be restored directly or used as the base for the next increment.
Keep an independently recorded cursor for every generation. Replaying
the chain generates fresh ciphertext. Resume a partially committed restore
with the exact file used to start it.

For restore, set `restore_rows` on the destination table and in its
writer's private grant. Enable `document_api`, `document_writes`,
`tenant_keys` and `durable_changes`. Use a fresh destination for this
tenant, with a compatible schema and the same owner column. Keep it
private and quiescent until verification. The writer must be local and
unfiltered with read and write permissions and whole-tenant visibility.
A replica target cannot accept restores.

The SDK checks progress with `RESTORE TENANT DOCUMENTS $1 ON $2`,
then inserts sorted pages of at most 128 documents and 1 MiB of image
and key data each. Pages commit individually. Run the same restore again
after losing a response. A different archive, changed grant or policy,
or intervening write prevents resumption. In that case start on another
clean destination. Verify the resulting data before redirecting readers.

### Recovering the cluster with private grants

Only a cluster operator should restore shared tables and private control
state. Restoring a previously enabled grant can undo a later withdrawal.

For online recovery to a fresh cluster, use an operator account with
the coordinated table or cluster backup endpoint. Use the default
portable format or set `"format": "native"`. Upgrade every coordinator,
owner and reader first. Protected portable archives require AFB2 reader 9
and protected native images require manifest version 7. The server checks
the full selection before creating an attempt marker. A protected table
needs an active policy matching the profile and a logged storage generation. A backup
of the private grant table alone is incomplete for tenant recovery.

1. Store the backup repository privately. It contains data for all
   tenants in each selected table. Keep the exact policy definitions,
   settings and current permission records separately.
2. Keep the destination closed to clients. Restore into fresh tables
   with `restore_mode` set to `fail_if_exists`. Wait for job success and
   look up the destination table IDs. Protected tables still deny reads
   and writes, including raw administrator reads.
3. Recreate the original policies and settings and enable row security
   on each protected table. A program mismatch blocks activation.
   Wait for the new policy publications to become active.
4. Rotate credentials and configure the new grants table ID and policy
   pins. A grant present at the coordinated restore boundary cannot
   authorize a request. Only a newer grant version can. Keep grant
   writers and publication jobs stopped. Set a fresh `grant_epoch` on
   every ingress, then [reissue current grants](#reissuing-current-grants).
   Verify both allowed and denied access before reopening ingress.

For a single tenant use the snapshot and incremental log procedure above.
For a whole stopped deployment, the local Raft test exercises
the following procedure with unchanged node identities and storage paths.

1. Close client access and pause all writers and background jobs.
   Stop the data processes and then the metadata processes. Verify all
   have exited before copying any files.
2. Capture one generation of **every** node's data directories, replica
   roots, catalogs, snapshots and configuration. Protect this image as
   cluster-wide data. Keep independently verified credentials, keys and
   the current authorization state outside the image.
3. Isolate the destination from clients and the previous deployment.
   Restore a complete matching generation to clean paths. Preserve node
   and store identities. Keep the old deployment fenced. Rotate gateway
   signing credentials and reconcile local credentials before reuse.
   Before startup, change `tenant_isolation.grant_epoch` on every node
   to a fresh positive unsigned 64-bit value kept outside the image.
   A cold image restores the old version history as well as its grants.
   Reusing the old configuration could therefore revive old permissions.
4. Start metadata first, then data processes. Check leadership and replica
   convergence. Compare restored permissions with an independent, current
   authority. Reissue only confirmed grants in the new epoch, including
   current credential revisions, withdrawals and contribution ACLs.
   Leave uncertain grants out of the reissue list.
5. Check table IDs and policy publications against profile pins. Through
   each ingress, verify an allowed tenant, a revoked tenant and an ungranted
   principal. Confirm the permitted result contains only its own rows.
   Reconcile stream checkpoints and worker receipts before resuming traffic.

This test uses the same executable and paths for both boots. It covers
neither changes in cluster membership nor copying a running database.

#### Reissuing current grants

Each grant must match `tenant_isolation.grant_epoch`. Both default to
zero for existing deployments. A new value invalidates every older grant,
including a grant whose credential and revision still match. Allocate a
never-reused epoch per recovery. Keep ingress private until every node
uses the new configuration. Supply the same value on future grants,
including grants created by new provisioning. The Go SDK exposes
`TenantGrant.GrantEpoch` and retains it when rotating publications.

Ask the current permission issuer to sign the exact UTF-8 bytes of a
JSON manifest like the one below using pure ML-DSA-87 with ASCII context
`antfly-grant-recovery-v1`. Live confirmations sign the 64-byte challenge
with context `antfly-grant-current-v1`. Pin the issuer’s public
key independently. Supply the recovered table ID and the
`X-Antfly-Version` of each existing grant to the issuer. The issuer
chooses the full current grant from its own records, including any
withdrawals. Never copy permissions from the archive. Use Unix seconds
for `expires`, a short validity window and exact integers for IDs,
versions and epochs. The tool adds `grant_epoch` to each grant.

```json
{
  "format": "antfly-grant-recovery-v1",
  "api_root": "https://recovery.example.com/db/v1",
  "table_id": 37,
  "grant_epoch": 91,
  "expires": 1800000000,
  "grants": [{
    "tenant": "t1",
    "principal": "basic:reader",
    "version": 98237192,
    "grant": {"enabled": true, "revision": 3, "audience_id": "red", "withdrawn": ["a"]}
  }]
}
```

On the private recovery host, supply the operator password through
`ANTFLY_RECOVERY_PASSWORD`. Use the envelope above for `candidates.json`
and include only `tenant` and `principal` in each entry. List existing
identities whose versions the issuer may need, including any whose
current permissions are unknown. The read-only command below collects
stored versions in a new private file. Run it from the repository root.

```sh
uv run zig/scripts/tenant_grant_recovery.py candidates.json \
  --api-root https://recovery.example.com/db/v1 --user admin \
  --table-id 37 --grant-epoch 91 --collect-versions proposal.json
```

Transfer `proposal.json` to the issuer. There, export `decisions.json`
from the current authority using the same envelope. Each entry must
contain `tenant`, `principal` and the full current `grant` without
`grant_epoch`. Omit revoked identities and include any contribution
withdrawals in continuing grants. Supply the target URL, ID and epoch
independently. Keep the ML-DSA-87 private key on the issuer.

```sh
uv run zig/scripts/tenant_grant_recovery.py proposal.json \
  --api-root https://recovery.example.com/db/v1 --table-id 37 --grant-epoch 91 \
  --issue current.json --decisions decisions.json --signing-key issuer-private.pem
```

Issuance runs offline with an unencrypted PEM key. It takes versions
only from the proposal, grants only from the decisions and the earlier
of the two expirations. An approved identity without a version stops
issuance. The command creates `current.json` and `current.json.sig`.
Transfer both to the recovery host. Apply with the independently pinned
issuer public key and the raw detached signature.

```sh
uv run zig/scripts/tenant_grant_recovery.py current.json \
  --api-root https://recovery.example.com/db/v1 --user admin \
  --table-id 37 --grant-epoch 91 \
  --issuer-key issuer.pem --signature current.json.sig
```

The command verifies the signature, target and expiry and conditionally
replaces up to 100 grants per transaction. It verifies the stored result
and checks for changed manifest, signature or public key files before
each write and after the last readback. It cannot observe changes that
the issuer has yet to deliver. Confirm that the decisions are still
current before reopening ingress.

A failed run can leave committed batches. Keep clients and other writers
stopped. Retry an unchanged, valid list to confirm identical newer records.
If approvals have changed, select another fresh epoch and repeat collection
and issuance. Omitting an identity leaves the stored row unchanged, so an
earlier batch in the same epoch could otherwise keep that grant active.
After reopening, revoke later withdrawals explicitly. Provision new
identities through the normal issuer path.

#### Keeping recovery permissions current

For recoveries that must observe changes during reissue, run
`zig/scripts/tenant_grant_authority.py` on a separate issuer. Keep its
SQLite database, its directory and its ML-DSA-87 private key private to
the permission administrator. Use one database and key per grant domain.
Maintain this database independently of cluster backups. Rolling it
back could revive old decisions and permit reuse of an epoch.

Live confirmation requires ML-DSA-87 for both loaded key objects and PEM
files. Preserve the 64-byte challenge (32-byte manifest digest and 32-byte
nonce) and the 4,627-byte signature through any TLS proxy. Send one
explicit Content-Length in each direction and disable chunked transfer
encoding for this endpoint.

Initialize once with the highest epoch ever assigned in this domain.
Supply a complete `approved.json` from your permission system. It has
exactly `expires` and `grants` from the decision envelope above. Include
only current enabled grants, without destination versions or grant
epochs. For example, the following input grants access to one reader
and keeps one evidence ID withdrawn. Replace the example expiry with
a short future deadline in Unix seconds.

```json
{
  "expires": 1800000000,
  "grants": [{
    "tenant": "t1", "principal": "basic:reader",
    "grant": {"enabled": true, "revision": 3, "audience_id": "red", "withdrawn": ["a"]}
  }]
}
```

Run these commands on the issuer from the repository root. The
`replace` command atomically replaces the entire set. It returns the
new decision revision. Use `status` to inspect that revision and the
last issued epoch. The decision revision applies to this database.
Each individual grant keeps its own credential revision.

```sh
tenant_recovery_authority() {
  uv run zig/scripts/tenant_grant_authority.py --database grants.sqlite "$@"
}
tenant_recovery_authority init --last-epoch 90
tenant_recovery_authority replace --expected-revision 0 approved.json
tenant_recovery_authority status
tenant_recovery_authority candidates --expected-revision 1 candidates.json \
  --api-root https://recovery.example.com/db/v1 --table-id 37 --grant-epoch 91
```

The export contains the target, expiry and only the tenant and
principal of each approved identity. Transfer it privately to the
destination and run `--collect-versions` as shown above. Transfer
`proposal.json` back to the issuer. Check the target and decision
revision again before signing.

```sh
tenant_recovery_authority issue --expected-revision 1 proposal.json current.json \
  --api-root https://recovery.example.com/db/v1 --table-id 37 --grant-epoch 91 \
  --signing-key issuer-private.pem
tenant_recovery_authority serve --signing-key issuer-private.pem --port 8108
```

The issuer persists the new epoch and manifest digest before publishing
the files. An identical retry can use new output paths. Any changed
list requires a higher epoch. The earlier expiry of the proposal and approvals wins.

The confirmation service listens on `127.0.0.1`. Use a private HTTPS
reverse proxy on the issuer to forward `POST /current` to it. Preserve
the 64-byte request, 4,627-byte response and their content lengths.
Transfer the signed list and detached signature to the recovery
host. There, set `ANTFLY_RECOVERY_PASSWORD` and use the pinned public key.

```sh
uv run zig/scripts/tenant_grant_recovery.py current.json \
  --api-root https://recovery.example.com/db/v1 --user admin \
  --table-id 37 --grant-epoch 91 \
  --issuer-key issuer.pem --signature current.json.sig \
  --authority-url https://issuer.example.com/current
```

Live manifests require the confirmation URL. The client sends a digest
and fresh random challenge over a separate connection without database
credentials. It verifies the signed answer at startup, immediately
before each commit and after the last readback. It checks the local
manifest, signature and issuer public key on both sides of each request.
An unreachable issuer, a changed decision, a stale answer or an expired
list stops recovery.
Keep the target private if any check fails.

On the issuer, use `revoke` to remove one principal or supply
`--evidence` to append one ID to that grant's `withdrawn` list.
For example, after the preceding issuance, these two changes revoke
one evidence ID and then remove the whole grant.

```sh
tenant_recovery_authority revoke --expected-revision 1 --tenant t1 --principal basic:reader --evidence b
tenant_recovery_authority revoke --expected-revision 2 --tenant t1 --principal basic:reader
```

Every change invalidates the last live list, even if a later change
restores the same permissions. If any batch could have committed,
start again with a higher epoch on every node. Coordinate the final
check and reopening with the issuer. Changes after the last check can
race reopening. The issuer stores recovery decisions only. Apply
withdrawals to the serving cluster through normal grant management as
well. Maintain the current publication receipts, access objects and
ACLs separately when using bitmap grants.

### Running a native transform in a worker

Set `native_jobs` on both a managed document table with `document_writes`
and the local writer's private grant. Use an unfiltered read/write account.
Call `TransformTenantDocuments(ctx, table, keys, run)` with 1 to 16 tenant
keys. The Go callback receives authorized documents in order and returns
one nonempty object of scalar replacements per document. The server
prevents owner and reserved-field changes. Read back the target after
a pending result or an ambiguous submission before repeating a transform.

To let tenants select a named function, add `"transforms":["normalize"]`
to the worker's private grant. Use up to 16 distinct names with the same
syntax as transaction IDs. Both prepare and publish require an allowed
name. An omitted or empty list permits only unnamed callbacks.

```go
registry, err := client.NewTenantTransformRegistry("alpha", "documents",
    map[string]sdk.TenantTransform{"normalize": normalize})
if err != nil { return err }
result, err := registry.Run(ctx, "normalize", []string{"a"})
```

Pass local document IDs to `Run`. The registry adds the tenant prefix.
Keep credentials on the worker. The server checks the name and patch
permissions and cannot verify which program the worker ran.

For a trusted operator-installed program, obtain the callback from
`sdk.TenantExecutable("/opt/worker/normalize", 5*time.Second)`. Choose
the absolute path independently of tenant input. The helper sets an
empty environment, passes `{"documents":[...]}` on stdin and accepts
`{"patches":[...]}` on stdout with a 1 MiB output cap. Isolate the
worker at the OS level. The program runs with the worker's file and
network access. Use [Wasm](#writing-a-webassembly-transform) for
tenant-supplied code.

### Running a tenant SQL job

Set `server_jobs`, `durable_changes`, `document_writes` and `document_api`
on the target. Use an unfiltered local writer with a private grant.
SQL jobs also require `sql_set_writes` and `sql_writes`. Submit one
mutation and keep its ID. The statement can use up to 32 KiB and the
whole HTTP request up to 64 KiB. Use 1–64 letters, digits, underscores or
hyphens for the ID. Declare up to eight additional managed inputs in
`read_tables`. Each needs read permission at submission and execution.
An omitted task defaults to `sql`.

```json
{"statement":"SUBMIT TENANT JOB $1 ON $2","parameters":[{"id":"labels_7","statement":"UPDATE documents AS d SET label=s.label FROM staging AS s WHERE d._id=s._id","read_tables":["staging"]},"documents"]}
```

Use the same command with these arguments for other tasks.

| Task | First parameter | Target and effect |
| --- | --- | --- |
| Index | `{"id":"backfill_7","task":"index","keys":["t/YWxwaGE/YQ"]}` | Reindex 1–128 current documents on a table configured with `search_index`. |
| WebAssembly | `{"id":"patch_7","task":"wasm","keys":["t/YWxwaGE/YQ"],"module":"<base64>"}` | Transform 1–16 authorized documents under `wasm_jobs`. |
| Sync | `{"id":"copy_7","task":"sync","source":"documents"}` | Copy and replay to the observed source head on the configured replica. |
| Replicate | `{"id":"follow_7","task":"replicate","source":"documents"}` | Keep following the source until cancellation or handoff. |
| Cutover | `{"id":"switch_7","task":"cutover","source":"documents"}` | Catch up and permanently transfer tenant writes to the replica. |

Use `TENANT JOB STATUS $1 ON $2` or `CANCEL TENANT JOB $1 ON $2` with
`[{"id":"labels_7"},"documents"]`. The first SQL cell contains JSON with
`id`, `task`, `status` and `rows_affected`. In Go use `SubmitTenantJob`
with `sdk.TenantJobRequest`, `TenantSQLJobStatus` and `CancelTenantSQLJob`.
`SubmitTenantSQLJob` is a shortcut for single-table statements.

Threaded servers rediscover pending work after restart. Status can also
request another attempt, including for jobs created before queue support.
Upgrade all ingresses before enabling new job types. SQL, WebAssembly and index jobs
commit changes and completion together. For replica tasks each step
persists its checkpoint and cumulative count. Canceling stops future work
and leaves earlier steps intact. Cancellation can lose to completion.
Reusing the ID under the same grant returns HTTP 409. A failed job needs
a new ID. Only the original credential and grant incarnation can check the
job. Jobs retain their input in the private grants table. Avoid embedding
secrets. Operators own cleanup after the retry window.

### Writing a WebAssembly transform

Set `ANTFLY_WASMTIME_LIB` to a trusted Wasmtime C library on every worker.
Enable `wasm_jobs` alongside `server_jobs` on the managed table and set
`"wasm_jobs":true` in the writer's private grant. Provide a core Wasm
module up to 32 KiB as standard base64, or set `TenantJobRequest.Module`
to the raw bytes in Go. The module must have no imports. Each attempt
uses a fresh store with 5,000,000 fuel and an 8 MiB guest memory limit.
These limits exclude compiler allocations. No WASI or host calls are
available.

Export linear `memory`, `antfly_extension_alloc(i32) -> i32`,
`antfly_extension_free_buffer(i32, i32)` and
`antfly_transform(i32, i32, i32, i32) -> i64`. The four arguments are
pointer and byte length pairs for `transform` and UTF-8 JSON. Return the
output pointer in the low 32 bits and its byte length in the high 32 bits.
The JSON limit is 1 MiB in each direction. Input `{"documents":[...]}`
contains current documents in request key order. Return one nonempty
patch per document in the same order, for example
`{"patches":[{"label":"green"}]}`. Use only top-level scalar fields.
The tenant column and names starting with `_` are reserved. A trap or
invalid patch fails the job without applying any patches.

### Replicating one tenant

These instructions describe a one-way replica. For reversible placement
under a stable application table name, follow
[Moving a tenant between protected tables](#moving-a-tenant-between-protected-tables).

Use two compatible managed document tables with `durable_changes`,
identical tenant columns and key encoding. Set `replica_source` on the
destination to the source's numeric table ID. Install the same configuration
on every ingress before allowing writes. Keep the target private during
copy. Both tables need the restrictive tenant boundary and a permissive
PUBLIC SELECT policy with `USING (true)`. Additional restrictive read
policies prevent replication. Use a dedicated, unfiltered local credential
with read and write access to both tables. Give only that credential
`"replicate":true` in its private grant. Alternatively, pin its exact
`replica_principal` on the destination, for example `"basic:copy-worker"`
or `"api-key:<key-id>"`. With this setting only that credential can advance
or cut over the replica. Its ordinary tenant grant must still be active.
Prevent DDL, restores and
out-of-band writes while the replica is active.

```json
{"statement":"SYNC TENANT REPLICA $1 ON $2","parameters":[{"source":"documents","limit":64},"documents_copy"]}
```

Each request copies one page of up to 128 keys or replays one durable
event. Read `status`, `sequence`, `head` and `rows_affected` from the
first SQL cell. Continue through `copying` and `replaying` until
`caught_up`. Repeat to follow subsequent changes. In Go use
`SyncTenantReplica(ctx, "documents", "documents_copy")` for one step
or `RunTenantReplica(ctx, "documents", "documents_copy", time.Second)`
for continuous replication. A restarted worker resumes the checkpoint.
A policy or schema change can require a fresh replica.

To transfer writes permanently, stop the sync worker and call
`CutoverTenantReplica(ctx, "documents", "documents_copy")` or repeat
`CUTOVER TENANT REPLICA $1 ON $2` with the same arguments until status
is `cutover`. Retry with the same source and destination after an uncertain
reply. Redirect application traffic only after confirmation. Before
cutover direct target writes are denied. Afterward source writes are
denied for this tenant and source reads still use the original policy.
The handoff only covers upgraded tenant dispatchers. Keep administrative
writers off both tables. See the [replication protocol](../design/tenant-isolation.md#tenant-replication-and-write-handoff).

### Revoking a tenant grant

For a shared revocation point, provision a private document table named
`default.public.tenant_grants`. Allow only trusted operators to change it.
Pin its numeric ID on every public node and leave it out of the tenant
table list. For example, the following profile allows ordinary SQL on
table 17 and only scoped retrieval on table 19.

```json
{
  "tenant_isolation": {
    "grants_table_id": 23,
    "tables": [
      {"table_id": 17, "policy_generation": 2, "catalog_epoch": 9, "tenant_keys": true},
      {"table_id": 19, "policy_generation": 3, "catalog_epoch": 10, "audience_scoped": true}
    ]
  }
}
```

Keep the authentication and internal RPC settings described above. This
option requires a grant on **every** tenant statement, including ordinary
SELECTs. Use `sdk.TenantGrantKey(tenantID, credentialPrincipal)` for the
primary key. The encoding is `v1/<tenant>/<principal>` with each variable
component encoded separately as unpadded base64url. The principal is
`basic:<username>`, `api-key:<key-id>` or `trusted:<issuer>:<subject>`.
Create a document with the following fields. The last field is optional.

```json
{"enabled":true,"revision":7,"audience_id":"legal","withdrawn":["memo-12"]}
```

Use a positive `revision` matching the gateway token's `auth_revision` or
the local account's `metadata.auth_revision`. The audience ID must be a
nonempty UTF-8 string up to 256 bytes without NULs. Keep the document
within 2,048 bytes. Use at most 128 withdrawn evidence IDs. These IDs
apply to all scoped tables for this grant, so use unique IDs across them.
Change the revision when changing audience or restoring access. Never
reuse revisions or recycle a principal while its old grant is active.

The API reads the primary grant with ReadIndex before execution and
again before releasing a successful result. If a preferred remote voter
is unavailable, a grant, quota or index page lookup can try another
active replica with the same ReadIndex and authorization checks. A
failed lookup cannot establish that a grant or reservation is absent.
The API rejects missing, disabled, malformed, stale or changed grants.
An unavailable read fails the statement.
To revoke access, delete the grant or set `enabled` to false and wait for
the write to commit. A revocation visible to the final read blocks the
entire result, even for an earlier data snapshot. A response that already
passed this check can still arrive. The check covers admitted SQL and
document requests. It cannot recall issued owner proofs or previously returned data.
A local authorization change during the request can also invalidate a
local user's result. Without `grants_table_id`, gateway assertions remain
valid until expiry and audience-scoped tables are unavailable.

### Searching mixed-audience evidence

Use a tenant-protected document table with `audience_scoped: true`. Give
the caller ordinary read permission and install the restrictive boundary.
Only the fixed search commands can read it through the tenant profile.
Direct SQL, including projections that appear to filter the audience,
is denied. The client cannot choose its audience.

Ingest one record per independent contribution with
`sdk.NewTenantPartition(tenantID)` and `EvidenceDocument(audience, evidence)`.
Derive both IDs from trusted source ownership. Declare seven string
columns named `tenant_id`, `audience_id`, `evidence_id`, `entity_id`,
`label`, `embedding` and `neighbors`. The last two contain JSON arrays of
numbers and entity IDs respectively. An evidence ID is unique within its
tenant and audience. Contributions may share an entity ID only if their
sources refer to the same entity in that audience. Stable document keys
allow replay of the same contribution. Rebuild from primary evidence
before activation. A label or embedding previously computed from sources
with different permissions can leak information even after row filtering.

Call `AntflyClient.SearchTenant` in Go or send this one-shot HTTP SQL body.

```json
{
  "statement": "SEARCH TENANT $1 ON $2",
  "parameters": [
    {"vector":[1,0],"text":"contract","k":5,"anchor":"account-7","max_depth":2},
    "evidence"
  ]
}
```

The server checks the tenant policy and binds the audience before
building the search index. Withdrawn records contribute no labels,
vectors or edges. Remove an ID from the grant's withdrawal list only
after the source is safe to expose again. To revoke a source globally,
update all affected grants and retire or rebuild the source. A single
grant's withdrawals affect only that credential.

An optional anchor limits results to reachable entities, excluding the
anchor. Hidden and absent nodes both stop traversal. The search constructs
four angular hash tables from eligible evidence for this request. It
combines vector candidates with every matching label when `text` is
present. Scores add cosine similarity and the fraction of distinct query
terms found in the label. Use `exact: true` to score every eligible
contribution. Search falls back to exact scoring if it finds too few
entities. One `retrieval` column contains JSON with `hits`, `eligible`,
`candidates` and `exact`. Each hit has an entity ID, score, depth, the
best matching label and all its visible evidence IDs.

The body limit is 64 KiB. Use at most 4,095 matching rows before
withdrawals, 1,024 vector dimensions, 32 distinct query terms, 100 hits,
eight hops, 128 neighbors per contribution and 32,768 edges in total.
SQL and memory budgets also apply. The search reads the authorized input
on each call. This bounds the feature to small audiences. Use the
published collection path below for larger, independently scoped inputs.

### Cluster-wide admission

Set `cluster_quota` in the same profile on every API server. Keep the
local `max_concurrent_requests` limit as an inexpensive first check.

```json
{
  "tenant_isolation": {
    "grants_table_id": 23,
    "max_concurrent_requests": 8,
    "cluster_quota": {"concurrent":4,"requests_per_minute":120,"lease_ms":60000},
    "tables": [
      {"table_id":19,"policy_generation":3,"catalog_epoch":10,"audience_scoped":true}
    ]
  }
}
```

The shared limits apply across credentials and audiences of a tenant.
`concurrent` accepts 1 through 256. The optional request rate uses fixed
UTC minute windows. Zero disables the rate limit. A reservation consumes
a request even if execution later fails. A full quota returns HTTP 429.
The server retries transient quota reads during leader changes within the
request deadline. An unavailable or ambiguous quota operation fails closed
with HTTP 503. The server does not replay a write with an unknown outcome.
If a single-key commit is confirmed but its visibility acknowledgement
was lost, the API uses ReadIndex to verify a newer ledger version and the
reservation's expected state before allowing the request to proceed.

When using both features, allow three document shapes in the private grants table. Grant keys
start with `v1/`, quota rows with `q1/` and immutable index objects with
`p1/`. Use an open document schema without required grant fields on the
other records. Keep all three prefixes outside tenant read and write
access. Never edit the quota ledger manually. Set the same quotas on
all ingress nodes, synchronize clocks and provision the control table
with enough replicas to survive the intended failures.

Every admitted request reserves a random identifier in a version-checked
transaction and releases only its own slot. The API bounds query time by
the lease and checks ownership on release. A crashed process can consume
a slot until the next admission after expiry. Choose `lease_ms` from
1,000 through 300,000. The default is 60,000. This is a request quota.
It does not meter CPU, disk, or the work of unrelated background jobs.

### Published collection indexes

Use `SEARCH TENANT INDEX $1 ON $2` to read a durable collection produced
from **independently authorized source records**. Versions 1 and 2 grant
the whole tenant and audience collection minus individual withdrawals.
Use [contribution access](#contribution-access) for different readers of
the same collection. Treat the pages and the issuer as privileged.

1. Provision a protected `audience_scoped` document table with string
   columns `tenant_id`, `audience_id` and `collection_id`. Install the
   tenant boundary as above. Insert one membership row per permitted
   collection. A request requires exactly one matching row visible under
   SQL permissions, row policies and credential filters.
2. From the trusted source owner, assemble a complete snapshot for a
   single tenant, audience and collection. Give each contribution a stable
   ID and increasing positive revision. Include deletions as tombstones.
   The latest revision wins. Conflicting copies of a revision and
   misrouted contributions reject the entire job. Redirects and suppression
   are scoped to the job. Rebuild with a new generation to change them.
3. Stage the snapshot with `AntflyClient.StageTenantIndex` or run the
   background worker below. Keep its input queue, receipts and credential
   under operator control. Acknowledge a job only after its receipt.
4. Verify the receipt against the trusted owner and current generation.
   Set the grant's `publication` to the returned publication object.
   Update the matching credential revision when changing access.
   By default the worker only stages data. Serialize promotions at the
   issuer, or use the issuer policy below for automatic publication.
5. For immediate removal, withdraw an evidence ID from all affected
   grants, or disable the grants before rebuilding. Retain tombstones
   when replaying older events. Retire unreferenced pages only after
   draining previous readers and checking retained grants and backups.

Run from `go/pkg/sdk` with `ANTFLY_INDEXER_TOKEN` set to a trusted
operator bearer credential. On a native server use the encoded API key
of a local operator with global admin permission and no selected tenant.
This credential can change grants. Restrict it to the trusted worker.
The command reads one JSON snapshot per line, up to 64 MiB per line.

```sh
GOEXPERIMENT=simd GOWORK=off go run ./cmd/tenant-indexer -url https://db.example.com < jobs.ndjson > receipts.ndjson
```

A minimal job looks like this, shown expanded for readability.

```json
{
  "scope":{"tenant_id":"alpha","audience_id":"red","collection":"handbook","generation":7,"table_id":19,"dimensions":2},
  "events":[{
    "tenant_id":"alpha","audience_id":"red","collection":"handbook","revision":1,
    "evidence":{"id":"memo-1","entity_id":"contract","label":"Contract","embedding":[1,0],"neighbors":[]}
  }]
}
```

#### Contribution access

Upgrade all readers first. Set `"contribution_acl":true` on the snapshot
job, or `TenantIndexJob.ContributionACL` in Go. Stage once per generation.
This selects version 3 even for a small input. The initial grant must
already exist and be enabled for the reviewed audience and credential
revision. Use a dedicated principal and a membership-only relation.
Keep credentials out of circulation until the restricted grant is active.

For each credential, read the version of its `tenant_grants` record with
`LookupKeyWithVersion`. Approve the exact publication receipt, expiration
(Unix seconds) and a map from evidence ID to allowed evidence revision.
The document version in `expected_version` is distinct from the
credential's `revision`. Substitute real receipt and grant values in
these examples.

```json
{
  "tenant_id":"alpha","audience_id":"red","principal":"basic:tenant-reader",
  "revision":1,"expected_version":73,"expires":1900000000,
  "publication":{"table_id":19,"collection":"handbook","generation":7,"digest":"<receipt digest>"},
  "allow":{"first-source":3,"second-source":1,"root":1}
}
```

Use `SetTenantContributionAccess` or run the issuer command below.
Missing IDs have no access. An empty map denies all contributions.
An unknown ID or stale revision rejects the change. Replacing a positive
list is an explicit grant decision. Never retry it against a newer
document version without rechecking permissions.

```sh
GOEXPERIMENT=simd GOWORK=off go run ./cmd/tenant-indexer -url https://db.example.com -access-policy access.json
```

To withdraw an owner's contribution, call `RevokeTenantContributions`
or supply the exact active receipt and IDs in `withdraw.json`.

```json
{
  "tenant_id":"alpha","principal":"basic:tenant-reader",
  "publication":{"table_id":19,"collection":"handbook","generation":7,"digest":"<receipt digest>"},
  "ids":["first-source"]
}
```

```sh
GOEXPERIMENT=simd GOWORK=off go run ./cmd/tenant-indexer -url https://db.example.com -revoke withdraw.json
```

Both commands operate on one credential and return its grant version.
Repeat for every affected credential. A conflict, timeout or uncertain
acknowledgement requires rereading the current grant and reconciling
before reporting success. Disable a grant if its authority is uncertain.
A withdrawal only clears bits. It preserves independent `withdrawn` IDs
and the existing expiry. A newer generation needs new approvals.

The issuer stores a content-addressed bitmap bound to the credential
key, revision, publication digest and deadline. Bit zero of byte zero
is the first evidence ID in sorted order. At the 65,536-row limit, the
bitmap uses 8 KiB before base64 encoding. The grant holds its digest and
expiry. A conditional transaction switches the grant after readback of
the immutable object. Keep all referenced access objects during cleanup.

After upgrading all readers and issuers, pass
`sdk.WithTenantBitmapCompression(ctx)` to grant and withdrawal calls.
The SDK writes version 2 access objects when byte runs save space.
Otherwise it retains the version 1 bitmap. The version applies only to
the access object. The reader checks the expanded length and padding,
skips fully denied pages and intersects the allowed ordinals with text
and vector postings before scoring.

The server checks the grant at admission and again before releasing
results. Hidden rows cannot supply a label, a score, support, a graph
hop or a candidate count. Removing one owner keeps surviving evidence.
Removing the last owner removes the entity.
A missing, expired or mismatched access object fails closed. The plain
`SEARCH TENANT` command is disabled for a contribution grant.

#### Live source authorization

Use the [standalone source projection](../design/source-knowledge.md#contribution-access-on-shared-entities)
and `StageTenantKnowledge` for versions 4 through 6. These add immutable table IDs,
source and record bindings, lease deadlines and local mention IDs to
the protected publication. Only a trusted operator can select the
projection. Clients use the same `SearchTenantIndex` call. After upgrading
all readers, stage a new generation and activate it for each credential.
Existing version 3 grants retain their issuer-managed semantics.

On top of the credential bitmap, the server checks each distinct source
and primary record with ReadIndex. Missing, expired or superseded evidence
cannot participate. Before release, a predicate-only transaction checks
the primary versions and content digests of the observed records, source
catalog entries and credential grant together. This requires a transaction
coordinator even on read requests. A conflict, unavailable participant or
unconfirmed visibility blocks the result. Each request has its own lookup
cache. Budget for one lookup per distinct record and source plus validation
across all participating shards.
Version 4 covers changes committed to Antfly. Version 5 adds a configurable
edit radius and optional direct upstream checks. Version 6 also supports
[reader-specific semantic resolution and curation](../design/source-knowledge.md#reader-specific-resolution).
Version 7 adds [custom matching scores](../design/source-knowledge.md#custom-matching-scores)
over visible names, vectors and support counts. Versions 5 through 7
support the upstream check described below.

Optional fuzzy matching and alias promotion run after these checks.
Only visible evidence can select a representative name, support a score
or provide the target of a relationship. The winning entity ID may change
when its spelling loses support. Use the contribution IDs for withdrawals.

#### Upstream authorization

Use this option when upstream permission withdrawals must take effect
before the next sync. The provider can only narrow existing access. An
upstream approval cannot overrule a cleared grant bit, an expired lease,
a missing primary record or a local denial. An upstream permission that
returns within a still-valid grant can restore the evidence. Clear its
grant bit for a permanent withdrawal.

1. Assign a positive 32-bit ID to the authority. Configure the same
   `external_acl` block inside `tenant_isolation` on every serving node.
   This example uses ID `17` and an existing private grants table.
   Retain the protected membership and table pins from your deployment.

   ```json
   {"external_acl":{"authority_id":17,"port":9187,"timeout_ms":2000,"encrypted":true}}
   ```

2. Provide a dedicated random secret of at least 32 bytes through
   `ANTFLY_TENANT_ACL_SECRET` to Antfly and the local adapter. Use a
   separate credential in `ANTFLY_TENANT_ACL_TOKEN` for the adapter to
   authenticate to the upstream service. For encrypted mode, set
   `ANTFLY_TENANT_ACL_ENCRYPTION_KEY` on both processes to an independent
   32-byte random key encoded as 64 hexadecimal characters. Keep all
   credentials out of request data and logs. Run this command from
   `go/pkg/sdk` on each serving host.

   ```sh
   GOEXPERIMENT=simd GOWORK=off go run ./cmd/tenant-authorizer \
     -authority-id 17 -port 9187 -timeout 1500ms \
     -url https://permissions.example.com/antfly/authorize
   ```

3. Set `KnowledgeDomain.AuthorityID` to `17` before deriving keys and
   pinning the source. Stage and grant the new version 5 publication.
   This setting is part of the immutable manifest. An absent service,
   unknown ID or older reader blocks these reads. An existing version 4
   grant continues to use its original policy until rotated.

The adapter listens on IPv4 loopback and verifies HMAC-SHA256 on each
request. A fresh nonce binds each signed reply to the request.
With the encryption key set, the adapter serves only `/v2/authorize`.
Enable `encrypted` on the node before issuing encrypted requests.
Both directions use AES-256-GCM. Provision a dedicated key per node,
rotating before 2³² messages per key. For an embedded provider, call
`sdk.NewEncryptedTenantACLHandler` with the decoded key. A missing key
in encrypted mode or a protocol mismatch fails closed. The default
`encrypted: false` uses the original signed plaintext loopback protocol.
Keep local credentials and the host private in both modes.
The adapter posts JSON to the configured HTTPS endpoint with bearer
authentication and refuses redirects. The request includes `scope` and
`items`. Each batch contains at most 256 entries and 1 MiB. The following
example abbreviates the digests and record key.

```json
{
  "scope": {
    "authority_id":17, "tenant_id":"alpha", "audience_id":"red",
    "principal":"basic:alice", "collection":"people", "digest":"<publication digest>"
  },
  "items":[{
    "evidence_id":"<evidence ID>", "source_id":"11111111-1111-4111-8111-111111111111",
    "record_key":"source://job/.../records/k1/...", "revision":"r1",
    "local_id":"a", "acquisition_id":"<acquisition digest>", "publication":"pub1"
  }]
}
```

Return HTTP 200 with `{"revision":42,"allow":["<evidence ID>"]}`.
Use an empty array to deny every entry. Resolve the complete scope and
owner binding against current upstream policy. A revision is a positive
integer shared by all batches for this scope. Change it on every relevant
mutation, including a restoration of earlier permissions. Never reuse a
revision. Unknown or duplicate IDs, incomplete responses, service errors
and timeouts block the result. The server repeats all batches before
release and requires the same revision and decisions. It caches nothing
between searches. This is a final validation point, without a distributed
transaction spanning the upstream store and Antfly.

For an embedded adapter, serve `sdk.NewTenantACLHandler` on loopback
with a `TenantACLCheck` callback that reads the upstream policy directly.
Use the same ID, revision and secret rules.

#### Automatic publication

For a single preapproved grant, store a separate issuer policy outside the
job queue. Substitute the actual table ID, grant revision and the numeric
`X-Antfly-Version` from the operator's lookup of the grant before its
first publication. Omit `initial_version` to allow rotations only.

```json
{
  "tenant_id":"alpha","audience_id":"red","collection":"handbook",
  "table_id":19,"principal":"basic:tenant-reader","revision":1,
  "first_generation":7,"initial_version":72
}
```

```sh
GOEXPERIMENT=simd GOWORK=off go run ./cmd/tenant-indexer -url https://db.example.com -promotion-policy issuer.json < jobs.ndjson > receipts.ndjson
```

This calls `AntflyClient.PublishTenantIndex` for versions 1 and 2 only.
It rejects restricted jobs and grants. The grant must already be
enabled. The worker checks the target before staging, preserves withdrawals
and commits the new publication only if the grant version is unchanged.
It confirms the result with a fresh read before issuing a receipt.
Replaying the same generation requires the same digest. Later jobs must
advance by one generation. A conflict or uncertain outcome requires
checking the current grant before retrying. Never take the policy or
principal from an input job.

#### Searching a publication

A search uses the same parameters as the bounded path. The table is
the membership relation, and the grant pins its ID. The caller has no
generation, audience or index key parameter.

```json
{"statement":"SEARCH TENANT INDEX $1 ON $2","parameters":[{"vector":[1,0],"text":"contract","k":5},"members"]}
```

The reader verifies the SHA-256 digest and scope of every object it reads.
Uniform snapshots with up to 256 contributions use the original inline
format. Larger uniform snapshots use version 2. Restricted snapshots
use versions 3 through 7. Older readers reject unsupported manifests.

Versions 3 through 7 skip directory pages with no allowed rows. Within a selected
page the reader retains only allowed rows and preserves their original
vector positions. Directory pages contain evidence, graph edges,
angular and term postings, and quantized vector directions. After filtering
withdrawals and graph reachability, the reader bounds the cosine score of
each candidate. It fetches full vectors only for blocks that can still
affect the result, including ties. Exact search and exhaustive fallback
read all eligible vectors. There is no cross-request cache.

Limits are 65,536 contributions, 262,144 edges, 512 directory pages of up
to 2,048 contributions, 1,024 vector blocks of up to 128 vectors, 512 KiB
per object, 24 MiB of publisher payload and 128 MiB of reader scratch.
Dense or high-dimensional collections can hit memory limits first. The
original `SEARCH TENANT` command retains its 4,095-row limit.

Use `sdk.NewTenantReader` with distinct trusted HTTPS origins in the
same cluster, one bearer credential and a per-host timeout. A nil transport
requires TLS 1.3 and hybrid ML-KEM key exchange on every attempt. If you
supply a transport, you control its TLS policy and connection lifetime.
The tenant indexer and the authorizer's upstream HTTPS connection use
the same hybrid requirement. Both reader search methods retry a failed connection or retryable service error
on the next endpoint. They do not replay writes, authorization denials
or quota errors. Redirects are disabled. Failover can observe newer data
or a newer grant. Each host independently authorizes the new attempt.
An interrupted request may already have consumed quota. Call
`reader.Close()` when done.

### Exact ranking over visible rows

For small authorized result sets, SQL can score text and vectors after
owner filtering. For example, a document can store its embedding as a
string containing a JSON array.

```sql
SELECT tenant_id, label FROM documents
ORDER BY cosine_similarity(embedding::jsonb, '[1,0]')
       + term_coverage(label, 'release notes') DESC
LIMIT 10;
```

Cosine similarity accepts equal-length, nonzero vectors of up to 16,384
finite components in the supported float32 range. Text coverage measures
the fraction of up to 32 distinct query terms present, with ASCII case
folding. Scores use only the row and query. This scans the authorized
input and can be expensive. Use SQL grouping for counts over visible rows.
Shared index statistics and timing isolation remain unqualified.

### Coverage and limits

| Path | Scope and current qualification |
| --- | --- |
| Native SQL over HTTP | Local Basic and API-key proofs use the owner evaluator. Each base relation needs its own grant. The join regression covers independent credential filters, outer join NULLs and restart. |
| Document owners | Primary lookup, bounded scan and SQL document sessions check the complete stored document before projecting fields. The document evaluator supports top-level string columns. Missing or non-string required values deny the row. Batch and transaction gates check existing and proposed images. Distributed mutation recovery still needs qualification. |
| Verified gateway | Ordinary read proofs require the configured issuer and secret, `aud=antfly:tenant`, `principal_kind=user`, positive integer `auth_revision`, `iat`, `exp`, a lifetime of at most 300 seconds and `metadata.tenant_id`. An optional `tenant` must agree. The proof expires with the token or earlier. The policy principal is `trusted:<issuer>:<subject>` with no local roles. A [gateway SQL write](#gateway-sql-writes) also requires a signed physical table ID and separate deployment and grant permissions. Strip untrusted principal and internal headers at ingress. |
| Search and graph | Document policy publication rejects unsupported indexes, graph artifacts and external sources. Use exact SQL scoring, scoped document postings, per-request retrieval or verified collection indexes with bounded traversal. The opt-in document query uses authorized primary images. General persistent search and graph routes stay closed. |
| Remote and forwarded requests | Participating owners need the signed proof and current generation. Forwarded document reads also require internal service authentication and a policy acknowledgement before consuming a successful response. The quota test transfers leadership and stops a data leader among three local voters. Local tests cover one rolling upgrade and fresh-cluster recovery. Qualify your upgrade path, remote fallbacks, recovery procedure and independent host failure on the intended deployment. Upgrade every participant before creating these policies. Older readers can reject the new proof, policy program or protected document catalog. |
| pgwire | Opt-in SELECT, buffered cursors, [autocommit DML](#tenant-pgwire-writes) and [explicit transactions](#tenant-pgwire-transactions) with grant and policy rechecks. Use a protected listener. |
| MCP, agents and serverless | Use the stateless [tenant document tools](#tenant-mcp-tools) and the request-scoped Worker adapter. General MCP, agent memory and the standalone object-backed engine are outside this scope. |
| Embedded and Lite | The host owns the files, configuration and signing material. Only trusted application code may access that boundary. |
| Cursor and change delivery | Document pages, change polls and the private logical log recheck permission per request. General CDC and unrestricted retained cursors remain closed. |
| Exports, backup and jobs | Opt in to tenant snapshots, incremental backups, staged restores, worker transforms and SQL, index, Wasm or replica jobs. Keep cluster backups, physical replication and executable selection operator-only. |

### Key layout and source knowledge

For document locality, use `sdk.NewTenantPartition(tenantID)`, then
`Key(localID)` on every mutation and `Scan(request)` to restrict a
`ScanKeys` request to the same range. Tenant and local IDs use separate
base64url components. The full key, including the prefix and separators,
must fit in 1,024 bytes. The SDK and offline backfill reject longer keys.
Existing pagination bounds must stay within the
range. Set `tenant_keys: true` only after every existing key follows that
layout. The server narrows SQL document scans to the authenticated prefix
and rejects foreign point keys and continuations. Rows with older keys may
become unreachable. The owner still evaluates RLS. Changing layouts
requires rekeying existing documents and dependent references.
For automatic splits of a table marked `tenant_keys`, metadata prefers
the beginning of the median tenant's key range. If that prefix falls
outside the open split interval, the planner uses the original median.
Large tenants can still span shards. Existing transitions retain their
recorded keys. This preference gives no guarantee of a dedicated node or
balanced storage. On relational tables, consider a composite primary key
starting with `tenant_id`.

Standalone source extraction and entity resolution support
[private tables per source](../design/source-knowledge.md#private-source-tables)
and [shared domain tables](../design/source-knowledge.md#shared-domain-tables).
For shared tables the operator pins each source to one tenant and audience.
The writer encodes that domain in each record key. Resolution, graph edges,
promotion and curation use the same domain. Uniform sources that share
canonical entities must have equivalent permissions across their complete
inputs. For mixed permissions use [live source authorization](#live-source-authorization)
with a separate contribution recipe and record-local vectors.
Keep raw tables and native APIs private to the operator. Expose approved
evidence through tenant search. Rebuild affected projections before changing
ownership or audience. The original `instance_one_audience` mode still
requires a separate audience boundary.

### Validating and rekeying a document export

Run the offline `tenant-backfill` command from `go/pkg/sdk`. Prepare a
trusted `owners.json` from the source of record, independently of document
contents. Each key identifies one original document. A tenant-local ID
may repeat under a different tenant. For evidence add `audience_id` to
the assignment and use the evidence ID as `local_id`.

```json
{"legacy-1":{"tenant_id":"alpha","local_id":"42"},"legacy-2":{"tenant_id":"beta","local_id":"42"}}
```

Supply one JSON object per line on standard input, for example
`{"key":"legacy-1","document":{"label":"invoice"}}`. Include every key
in the manifest exactly once. Keep each line below 16 MiB. The command
holds the ownership map and destination keys in memory.

```sh
go run ./cmd/tenant-backfill -owners owners.json < export.ndjson
go run ./cmd/tenant-backfill -owners owners.json -out batches.ndjson < export.ndjson
```

The first run validates the snapshot and reports per-tenant row counts
and encoded key and document bytes. Storage overhead, replicas and
indexes are excluded. The second writes a new file of batch request
bodies, one per line, only after checking the whole export. Existing
ownership conflicts, repeated source IDs and target collisions fail the
run. Treat exports, reports and plans as private operator data.

Apply the batches to a fresh offline table using trusted ingestion.
Rebuild dependent references and derived data separately, compare
counts and contents with the source, then publish and verify the policies
before switching traffic. Preserve the old isolated copy for rollback.
For a single tenant, use `-only alpha` with a complete current export.
For offboarding revoke all grants first. Adding `-deletes` to `-only`
writes a deletion plan for the **rekeyed** rows. Verify the destination
and current ownership before applying it. Follow retention rules for
derived data, backups and any older copies. The tool never contacts a
server or changes a live table.

### Copying while application writes continue

Use the Go SDK migration API for plain documents when the operator can
supply every key, including any reserved for future inserts. For the
cooperative example below, drain legacy writers first. Prohibit direct
writes and DDL throughout this example. Use a
fresh private target, a private `tenant_grants` table, and an operator
credential with full access to all three tables. Confirm physical IDs from
the serving catalog. The SDK verifies these IDs on each operation.

```go
plan := sdk.TenantMigrationPlan{
    Source: "old_docs", SourceID: 16, Target: "documents", TargetID: 17,
    GrantsTableID: 23, Column: "tenant_id",
    Owners: map[string]sdk.TenantMigrationOwner{
        "legacy-1": {TenantID: "alpha", LocalID: "42"},
        "legacy-2": {TenantID: "beta", LocalID: "42"},
    },
}
migration, err := admin.TenantMigration(plan)
if err != nil { return err }
progress, err := migration.Begin(ctx)
if err != nil { return err }
for progress.Next < len(plan.Owners) {
    progress, err = migration.Copy(ctx, 32)
    if err != nil { return err }
}
_, err = migration.Seal(ctx)
return err
```

After `Begin`, trusted writers may use `migration.Write(ctx, legacyKey, rawJSON)`
for complete replacement images and `migration.Delete(ctx, legacyKey)`.
Every operation updates the same checkpoint. Concurrent attempts can
conflict. Inspect `migration.Progress(ctx)` after an error or restart,
reconcile pending outcomes and resume the same plan from `Next`. For a
known commit with recovery or visibility pending, the SDK checks the
changed primary images and deletes between two matching checkpoint
reads for up to five seconds. If this fails, inspect the current state
before proceeding. Never remove the checkpoint to start over. Copy batches accept 1–128 assignments,
subject to transaction size limits. Keys and local IDs must be nonempty
UTF-8 strings of up to 256 bytes without NULs. Documents must fit in 2 MiB.
Audience projections, artifacts and reserved fields require separate handling.

`Seal` succeeds only after all assignments have been processed. It prevents
further writes through the migration API. Compare the new table with the
trusted manifest, rebuild references, install and verify the target policies,
then switch application traffic. No tenant should have access during
verification. Keep the isolated source for rollback. Reconcile later writes
before switching back.

If direct writers must remain online during copying, keep DDL frozen and
restrict source changes to assigned keys. Optionally run
`migration.Reconcile(ctx, start, limit)` on copied ranges of up to 128
assignments to catch up.

For a private document source, `migration.FenceAndSeal(ctx)` makes the
**entire source table** read-only, including unassigned keys.

- On a plain table the SDK stages `antfly_migration_read_only` for SELECT
  and enables row security.
- On a table with active RLS it adds restrictive PUBLIC policies named
  `antfly_migration_stop_changes` and `antfly_migration_stop_delete`. It
  preserves existing read restrictions. Use `Begin` then `FenceAndSeal`
  directly when the source already has RLS. If any assignment is missing
  and unrestricted reads cannot be proven, the pass stops without sealing.
  Check the manifest and the migration principal's visibility before retrying.

The SDK waits for owner publication before reconciliation. A local global
administrator without a tenant can inspect `migration.SourceFence(ctx)`
or run `SHOW TENANT MIGRATION FENCE $1 ON $2` with the decimal table ID
as a string and the table name. States include `unprotected`, `staged`,
`protected`, `changes_blocked`, `installing`, `fenced` and `filtered_fenced`.
Only the final two establish a complete write fence. Deletes can still
succeed at `changes_blocked`. The SDK checks the next publication state
after each policy change, including after a lost response. Resolve any
catalog recovery receipt before retrying an interrupted pass with the
same plan.
Published policies remain in force even when the final pass fails.
Keep restores, TTL expiry, background mutations and concurrent DDL off
this source. The SDK verifies the fence before and after each page. The
target and checkpoint keep their transaction guards.

If using an external write fence and the full source accepts transaction
predicates, drain writers and use `ReconcileAndSeal(ctx)`. Keep
the source fenced while it rechecks the entire manifest and through the
traffic switch. An interrupted pass can restart from the beginning.
Check `Progress` after any uncertain commit. Use offline backfill when
the ownership manifest or write fence cannot be guaranteed.

### Reproducing the isolation checks

From `zig/`, run `zig build antfly-api-sql-join-read-test` to exercise
HTTP SQL, owner enforcement and cold restart. Add
`ANTFLY_TENANT_HTTP_BENCHMARK=1` to seed 10,000 synthetic tenants alongside
the two control tenants. The optional run issues 100 signed queries per
sample, using uniform and skewed access patterns over four tenant ID
ranges. Each query must return exactly one row for its selected tenant.
The test fails on a different identity, missing row or extra result.

The benchmark runs one client and then four concurrent clients against
one metadata server and one data server on the same host. The concurrent
test sends requests to both nodes and reports HTTP 429 retries and the
fourth client's p95. During skewed samples the other three clients select
the same tenant. Latency includes verification and read retries.
These measurements do not establish multi-host recovery behavior or a
supported tenant count.

Run `zig test pkg/antfly-embedded/src/sql/tenant_retrieval_recall_test.zig`
from `zig/` to compare 100 approximate searches with exhaustive scoring
over 512 synthetic 16-dimensional vectors. This separate test measures
recall, candidate counts and search arena capacity.

To run the Go publisher and search client against the mounted servers,
start in the repository root. This optional check publishes 10,000
16-dimensional contributions, withdraws two and compares ten approximate
top-ten searches with exhaustive scoring over the remaining 9,998. It
also checks that a text posting finds a document missed by all vector
probes. Separate runs in the same fixture exercise 10,000 contributions
with version 3 withdrawals and 10,000 spellings in 100 live records with
version 4. The latter checks the effects of changing a mention ACL and
replacing a record revision without changing the credential grant.

```sh
(cd go/pkg/sdk && GOEXPERIMENT=simd GOWORK=off go test -c -o ../../../zig/.zig-cache/tenant-sdk-test .)
cd zig
ANTFLY_TENANT_SDK_PROBE="$PWD/.zig-cache/tenant-sdk-test" \
  ANTFLY_TENANT_ACL_SECRET="$(python3 -c 'import secrets; print(secrets.token_hex(32))')" \
  ANTFLY_TENANT_ACL_ENCRYPTION_KEY="$(openssl rand -hex 32)" \
  ANTFLY_TENANT_ACL_TEST_PORT=19187 \
  zig build antfly-api-sql-join-read-test -Dstrip=true -j2 -fno-incremental
```

Choose an unused loopback port for `ANTFLY_TENANT_ACL_TEST_PORT`.
Setting it enables the version 5 SDK probe with two batches, a live
upstream denial, a policy change during release, a local withdrawal while
the upstream reply is pending and a service outage. The SDK probe also
copies a manifest across two private tables, reopens the checkpoint,
repairs direct source updates and tombstones, and checks that a stale
writer cannot commit after sealing.

Run `zig test pkg/antfly-embedded/src/sql/tenant_resolution.zig` from
`zig/` for the spelling and permission tests. The `db-index-race-vopr-test`
target replays all six orderings of a read and a revoke/restore sequence
and all six orderings of a worker acknowledgment, retry and grant replacement.
The write handoff model replays all 120 orderings of two competing job
attempts, cancellation, replacement of a joined input and cutover,
followed by recovery. The restore model uses the server's checkpoint
rules across 120 orderings of an insert page, duplicate delivery, grant
replacement, a competing write and a different archive.

To test failover locally, build `antfly` and run the following from `zig/`.

```sh
zig build antfly
ANTFLY_BIN="$PWD/zig-out/bin/antfly" uv run --project e2e/antfly --with wasmtime --with "psycopg[binary]>=3.2" pytest -q e2e/antfly/test_tenant_failover.py
```

Set `ANTFLY_WASMTIME_LIB` before running to include the WebAssembly test.
It uses Python's `wasmtime` package to assemble test modules. Export
`ANTFLY_TENANT_SDK_PROBE="$PWD/.zig-cache/tenant-sdk-test"` after
building the Go probe above to check that the SDK can resume from a
Python client's checkpoint after an API restart and apply two complete
129-row transactions. The gateway case resumes on a live peer while the
original process is offline. The suite
also exercises existing SQL key layouts, snapshot restarts, logical log
delivery and private grant replacement. The Go restore probe checks a
native transform, incremental backup, multiple insert pages, lost client
progress, duplicate resumption and a complete readback. The streaming
test saves an encrypted base and a two-fragment increment, shuts down
the source and restores to a fresh cluster with a new local credential.
Run `-k "operator_cluster_restore or online_backup_admission or tenant_policy_transfer"` for
[operator recovery](#recovering-the-cluster-with-private-grants) and
the backup admission checks.

The transaction test defaults to nine managed tables. Set
`ANTFLY_TENANT_TRANSACTION_TABLES` to 2–64 to vary the participant count.
To exercise both configuration maxima, run from `zig/` with a native build.

```sh
ANTFLY_BIN="$PWD/zig-out/bin/antfly" ANTFLY_TENANT_TRANSACTION_TABLES=64 \
  uv run --project e2e/antfly pytest -q -s e2e/antfly/test_tenant_failover.py -k transaction_admission_and_fragments
```

The test rejects an extra table, an extra statement and a foreign final key.
It checks every stream before the valid commit, retries the same request
and verifies the change log for the largest participant plus the other
tables' row counts and stream heads across the 4,096 inserts.

Two loopback tests interrupt Raft connections while keeping API sockets
open. One isolates the metadata leader during grant withdrawal. The
other cuts all data voters off from each other. Each requires successful
authorized reads and explicit denials after recovery. Run capacity tests
separately from fault injection to avoid competing for loopback sockets.

The fixture starts three metadata and three data processes with separate
storage. It kills the grants shard leader, checks the surviving quorum,
restarts the process, then repeats with the metadata leader. At each
stage a signed request must succeed for the granted tenant, the other
tenant must receive HTTP 403 without rows, and the quota ledger must show
a new committed version with no outstanding lease. The test runs on
loopback and covers process loss on one host. A separate case checks a
document query and point lookup on a custom `account` column, rejects a
cursor from another tenant and a gateway mutation, then stops the metadata
and grants shard leaders together. It withdraws a grant while both leaders
are down and checks reads and change polls before and after they rejoin.
Another tenant retains its authorized results.

The outage case stops the metadata and document leaders simultaneously
and checks the surviving ingress endpoints with the deployment observer.
The rotating outage case requires all 24 tenants on every surviving
ingress for each pair of stopped processes. The data-only case stops
the grants leader, keeps all three SQL ingresses live and waits for
full coverage on each. From `zig/`, use the following command to
increase the number of tenants for that case.

```sh
ANTFLY_BIN="$PWD/zig-out/bin/antfly" ANTFLY_TENANT_OUTAGE_SCALE=1000 \
  uv run --project e2e/antfly pytest -q -s e2e/antfly/test_tenant_failover.py -k tenant_data_only_outage
```

The pgwire case checks read-only transactions, prepared SELECTs and
buffered cursor delivery across grant replacement and revocation. The
write case uses one API server for SQL mutations, another for job delivery
and a third for acknowledgment. It checks image freshness, delete redaction
and remote indexed queries over both new and backfilled documents.
It also exercises joined jobs with and without declared inputs, index
jobs, multi-event SQL commits and replica progress without client status
requests. The pinned credential case restarts the submitting metadata
process and checks continued replication before canceling it. Both
authorization modes check write access on each side of a repeated cutover.

For mixed-version testing set `ANTFLY_TENANT_PREVIOUS_BIN` to the earlier
executable and `ANTFLY_BIN` to the candidate. Run `test_tenant_rolling_upgrade`
in the same module. It replaces data processes first, then metadata, one
at a time. It verifies reads and denials through every ingress after each
restart and resumes a pre-upgrade log cursor. Keep new profile fields
and grant capabilities disabled until all participants support them.

#### Replicated tenant capacity

For a local sweep, run the following from `zig/` with the native binary
built. The fixture creates a disposable cluster with three metadata and
three data processes. It seeds the protected rows and grant keys, waits
for the published policy, then restarts each process with the approved
table IDs and policy generation.

```sh
ANTFLY_BIN="$PWD/zig-out/bin/antfly" ANTFLY_TENANT_CLUSTER_SCALE=10000 \
  uv run --project e2e/antfly pytest -q -s e2e/antfly/test_tenant_failover.py -k cluster_capacity
```

The local driver accepts up to 100,000 tenants. Set
`ANTFLY_TENANT_CLUSTER_ROWS` to 1–128 rows per tenant (default 1).
Set `ANTFLY_TENANT_CLUSTER_DURATION_SECONDS` for a longer local run.
The driver measures time spent in the paired load passes. Setup and
separate denial checks between passes do not count toward the minimum
duration. It always completes both passes in the final round.

For a multi-host test, prepare an isolated benchmark deployment using
the same schema and policy as `test_tenant_cluster_capacity`. Give
`tenant_docs` string columns `tenant_id`, `label` and `embedding`.
For tenant `t0` through `t9999` insert one row each, using the tenant ID
as both the owner and label, `"[1,0]"` as the embedding and `a` as the
local document key under the tenant prefix. For `--rows-per-tenant 8`
also seed keys `a1` through `a7` with labels `t0/001` through `t0/007`
for the first tenant, and similarly for each other tenant. Use the same
owner and embedding throughout a partition. Enable RLS and pin the active
tenant policy with `tenant_keys`. For each tenant provision revision 1
for `trusted:tenant-e2e:reader` with read-only access to `tenant_docs`
and an enabled grant for audience `red`. Leave `ungranted` without a grant.

Supply the benchmark issuer's separate signing secret as
`ANTFLY_TENANT_CAPACITY_SECRET` in the driver's environment. Use only
trusted nodes in the same benchmark deployment. The read-only driver
requires distinct HTTPS hostnames, verifies server certificates and
refuses redirects. Verify physical placement independently. Run from
`zig/`, substituting the deployed API roots.

```sh
uv run --project e2e/antfly python e2e/antfly/tenant_capacity.py \
  --endpoint https://node1.example.com/db/v1 \
  --endpoint https://node2.example.com/db/v1 \
  --endpoint https://node3.example.com/db/v1 \
  --issuer tenant-e2e --clients 6 --tenants 10000 --rounds 3
```

To check a deployment inventory before generating load, provide
`--placement inventory.json`. Use physical host IDs from your deployment
system, one per ingress and one per replica in every relevant data group.
The runner rejects missing endpoints, single-host groups and repeated
host IDs within a group. It reports the supplied placement separately.
It cannot verify that traffic reaches those machines. Without the file,
placement is marked `unverified`.

```json
{
  "ingress": {
    "https://node1.example.com/db/v1": "host-a",
    "https://node2.example.com/db/v1": "host-b",
    "https://node3.example.com/db/v1": "host-c"
  },
  "replicas": {
    "documents-1": ["host-d", "host-e", "host-f"],
    "grants-1": ["host-d", "host-e", "host-f"]
  },
  "zones": {
    "host-a": "west", "host-b": "central", "host-c": "east",
    "host-d": "west", "host-e": "central", "host-f": "east"
  },
  "data_probes": {
    "host-d": "https://store1.example.com/db/v1",
    "host-e": "https://store2.example.com/db/v1",
    "host-f": "https://store3.example.com/db/v1"
  }
}
```

The optional `zones` map needs one entry for each physical host, using
lowercase host IDs. Supplying it checks that losing any one zone leaves
a majority of ingress voters and of every data group. To require a
particular topology, include the entire expected placement object under
`inventory` in the independent release policy. The verifier rejects
a different mapping, a missing group and local process evidence. This
check evaluates placement and does not measure a zone-wide outage.

For a monitored outage, supply at least three endpoints, the placement
file and `--observe-outage https://node1.example.com/db/v1`. Set
`--min-offline-seconds` (default 5), `--max-peer-gap-seconds` (30)
and `--outage-timeout-seconds` (300) as needed. After `tenant_outage_ready`
an operator can take the selected benchmark host offline. Bring it back
after `tenant_outage_confirmed`. Use an independent recovery deadline
in case the driver exits early. The driver has no host controls. It
requires observed transport loss on that ingress, two successful pairs
of authorized reads and ungranted denials at each surviving ingress
during the outage, and complete recovery before measuring capacity.
All clients keep probing throughout the interruption, alternating hot
and rotating tenants. Only complete read and denial pairs between loss
observations count. Set `--min-outage-pairs-per-second` to gate aggregate
surviving throughput. Set `--min-outage-tenants-per-ingress` to require
a distinct tenant count at each surviving endpoint within the same
uninterrupted loss window. The `verified_tenants` array reports these
counts in endpoint order. Signed qualification requires this objective
to be between two and the configured tenant count. Repeat
`--observe-outage` to check several hosts in sequence. The runner checks the surviving majority for every planned
interruption before emitting the first ready signal. Verify that the
previous host has rejoined all its groups before inducing the next fault.

For a data-only host, add its direct HTTPS API root to `data_probes` and
use `--observe-data-outage host-d`. The driver sends a credential-free
`GET /status` under that root. HTTP 200 or 401 establishes listener
reachability. Every SQL ingress must continue to serve authorized reads
and reject the ungranted principal. HTTP 429 or 503 interrupts a loss
sample. A listener response cannot establish replica health. Verify
placement, quorum and recovery independently.

To correlate independent fault records, provide `--host-events events.json`.
Populate the file from the deployment controller before the load test
ends. Use synchronized Unix timestamps and lowercase placement host IDs.

```json
[{"host":"host-a","event_id":"maintenance-42","down_unix":1790000000,"up_unix":1790000090}]
```

Each observed interval must overlap a unique operator event for at least
`--min-offline-seconds`. This mode takes unsigned records on trust.
Supply `--report result.json` to create a new file with the requested
objectives, placement summary, outages and load passes only after all
checks pass.

Every endpoint first has to return the expected rows and reject an
ungranted tenant with HTTP 403. Each round queries every tenant in
order and then again in reverse order, interleaving one extra hot read
per tenant on the second pass. Every result must contain exactly its own
ordered rows. The JSON reports list endpoint counts, throughput, p50, p95, p99
and retry counts. Latency includes retries on HTTP 429, 503 and explicit
retryable HTTP 409 snapshot conflicts (SQLSTATE `40001`) without rows.
Only complete read-only statements are retried.
Use `--duration-seconds` to repeat complete rounds until both the minimum
duration and `--rounds` are satisfied. To assess contention, `other_p99_ms`
excludes every read of the hot tenant `t0` from both passes. The skewed
pass reports `other_p99_ratio` relative to its own round's uniform baseline.
Use `--max-other-p99-ratio` to bound the slowdown. A value of 1.25 allows
up to a 25% increase in p99 for the other tenants.
Supply `--min-qps` and `--max-retries` to set a minimum total throughput
and a retry budget for each pass. Set `--max-p99-ms` to check every
endpoint independently in each pass. A missed target fails the run
after all measurements print. No targets are assumed by default. A local
run measures process and routing behavior on one machine. Use the
target deployment's results for provisioning decisions.

##### Checking signed deployment records

Use `--qualify-deployment controller.pem` for a run that requires an
independent controller's signed inventory and fault records. Obtain the
controller's ML-DSA-87 public key over a trusted channel. The private key
stays with the controller. Sign the exact bytes of each JSON file and
use the exact ASCII `kind` value as the ML-DSA-87 context. Place the
raw 4,627-byte detached signature beside it, for example
`inventory.json.sig` and `events.json.sig`. Keep the signed files with
the report. For an independently verifiable report, also include
`revision` in the signed inventory envelope. Use the deployed commit or
immutable build digest. Supply `--report-signing-key` as shown below with
a separate ML-DSA-87 private key on the measurement host. Omit this option
for unsigned local output. From `zig/`, run
`uv run --project e2e/antfly pytest -q e2e/antfly/test_tenant_capacity.py`
to exercise the verifier with synthetic records without contacting a cluster.

Wrap the inventory shown above in a JSON object. Use
`"kind": "antfly-tenant-placement-v1"`, a unique `deployment` string,
numeric `valid_from_unix` and `valid_until_unix` timestamps in seconds
covering the entire run, and the original object under `inventory`.
Include every voting group and direct listener for each data-only host.
With this option the driver selects every ingress host followed by every
remaining replica host once. Omit the individual outage selectors.

From `zig/` on the controller, save the verified inventory under
`hosts.json`. Use the following command to validate the endpoint
mapping, check the surviving quorum for each host and sign the
placement. Set `REVISION` to the measured build and `VALID_UNTIL` to
a future Unix timestamp covering the run. Transfer `inventory.json`
and `inventory.json.sig` to the measurement host.

```sh
uv run --project e2e/antfly python e2e/antfly/tenant_controller.py \
  --signing-key controller-private.pem placement hosts.json inventory.json \
  --deployment staging --revision "$REVISION" --valid-until-unix "$VALID_UNTIL"
```

Supply at least one tenant per client. Choose objectives for the
intended deployment. The values below illustrate the syntax.

```sh
uv run --project e2e/antfly python e2e/antfly/tenant_capacity.py \
  --endpoint https://node1.example.com/db/v1 \
  --endpoint https://node2.example.com/db/v1 \
  --endpoint https://node3.example.com/db/v1 \
  --qualify-deployment controller.pem --placement inventory.json \
  --challenge-output challenge.json \
  --host-events events.json --report result.json \
  --report-signing-key measurement-private.pem \
  --tenants 10000 --rows-per-tenant 8 --clients 6 --duration-seconds 600 \
  --min-qps 75 --max-p99-ms 250 --max-retries 0 \
  --max-other-p99-ratio 1.25 --min-outage-pairs-per-second 5 \
  --min-outage-tenants-per-ingress 100
```

The driver prints `tenant_controller_challenge` with a fresh `run_id`,
the `deployment`, the lowercase hexadecimal `placement_sha256` of
the signed inventory file and its `revision` when supplied.
For each `tenant_outage_target`, wait for
`tenant_outage_ready` before the outage and `tenant_outage_confirmed`
before recovery. Have the independent controller publish a signed
object with `"kind": "antfly-tenant-outages-v1"`, all challenge
fields and the event array above under `events` before load testing
finishes. Each event needs a unique ID and host. The controller's
downtime must cover the full observed loss interval and fall between
the ready and recovered samples. Synchronize clocks before testing.
The driver records SHA-256 digests of both signed files and of the
raw public key. Signatures identify the controller's assertions. They
cannot establish that its inventory or host telemetry is accurate.

With `--challenge-output` the driver also writes the exact challenge
to a new file. Deliver it to the controller before inducing any outage.
Record the challenge fields alongside the event array in the
controller's own `export.json`. Use the signed object shape above
without `kind`. The controller checks those fields against the
original challenge and its pinned inventory, rejects duplicate,
missing, overlapping or future events, and signs the complete log.
Use only the controller's verified lifecycle records for the export.

```sh
uv run --project e2e/antfly python e2e/antfly/tenant_controller.py \
  --signing-key controller-private.pem events export.json events.json \
  --controller-key controller.pem --placement inventory.json \
  --challenge challenge.json
```

Send `events.json` and `events.json.sig` to the measurement host
before the load phase ends. The controller helper has no host lifecycle
privileges. A deployment operator schedules and observes the actual
outages.

##### Verifying a completed deployment run

The measurement host signs the completed report with its own unencrypted
PEM key and writes `result.json.sig`. Keep the three JSON files and their
detached signatures together. Pin the two public keys independently and
choose a release policy before testing. For example, save the following
as `release.json` after replacing the deployment, revision and objectives.

```json
{
  "deployment": "staging",
  "revision": "replace-with-the-deployed-build-digest",
  "max_age_seconds": 86400,
  "rounds": 1,
  "duration_seconds": 600,
  "tenants": 10000,
  "rows_per_tenant": 8,
  "clients": 6,
  "min_qps": 75,
  "max_p99_ms": 250,
  "max_retries": 0,
  "max_other_p99_ratio": 1.25,
  "min_offline_seconds": 5,
  "max_peer_gap_seconds": 30,
  "min_outage_pairs_per_second": 5,
  "min_outage_tenants_per_ingress": 100
}
```

From `zig/`, verify the run offline.

```sh
uv run --project e2e/antfly python e2e/antfly/tenant_qualification.py \
  --report result.json --measurement-key measurement.pem \
  --controller-key controller.pem --placement inventory.json \
  --host-events events.json --policy release.json
```

The verifier matches the exact deployment, revision, clients, tenants
and rows per tenant. Rounds and total load duration are minima. The
inventory must have been valid throughout the run. The report must be
within the policy's age limit at verification time. The verifier checks
every host, the surviving ingresses, paired uniform and skewed loads,
latency and retry limits using the trusted policy. Success prints the
run ID and report digest for the release record. A failed check exits
with a nonzero status. Keep the policy and pinned keys separate from
the evidence submitted for review.

##### Reproducing signed process failures locally

From `zig/` with a built binary, choose a new output directory. The
test runs three metadata and three data processes on loopback, stops
each pair in turn and checks every tenant at both surviving ingresses.
It then runs paired uniform and skewed reads. The default is 24 tenants.
Use 6 to 10,000 with the environment variable below.

```sh
out="$PWD/.zig-cache/tenant-process-run"
ANTFLY_BIN="$PWD/zig-out/bin/antfly" \
ANTFLY_TENANT_QUALIFICATION_TENANTS=1000 \
ANTFLY_TENANT_QUALIFICATION_OUTPUT="$out" \
  uv run --project e2e/antfly pytest -s \
  e2e/antfly/test_tenant_failover.py::test_tenant_rotating_outages_under_load

uv run --project e2e/antfly python e2e/antfly/tenant_qualification.py \
  --local-processes --report "$out/result.json" --policy "$out/policy.json" \
  --measurement-key "$out/measurement.pem" --controller-key "$out/controller.pem" \
  --placement "$out/inventory.json" --host-events "$out/events.json"
```

The fixture hashes the binary, generates two ephemeral signing keys
and saves the public keys and evidence. This exercises the verification
path on one machine. Local records carry distinct signed types and
require `--local-processes`. They cannot satisfy deployment qualification.
The local thresholds check completion and coverage. Measure your
deployment separately to establish capacity and host fault tolerance.

#### Checking deployed search endpoints

The probe requires hybrid TLS on both origins and verifies certificates
against system roots. To check two deployed HTTPS origins, set `ANTFLY_TENANT_PROBE_TOKEN`
to a test reader's bearer credential. Only supply trusted endpoints of
the same cluster. Save a reference from an isolated dataset as
`reference.json`. For the single-contribution example above, use

```json
{
  "table":"members",
  "search":{"vector":[1,0],"k":1,"exact":true},
  "expected":{"eligible":1,"candidates":1,"exact":true,"hits":[
    {"entity_id":"contract","label":"Contract","score":1,"depth":0,"evidence":["memo-1"]}
  ]}
}
```

Run from `go/pkg/sdk` using the absolute path to the reference file.

```sh
GOEXPERIMENT=simd GOWORK=off go test . -count=1 -run '^TestTenantDeployedFailover$' -args tenant-failover https://api-a.example.com https://api-b.example.com "$PWD/reference.json"
```

This makes three successful searches and consumes quota. It blocks one
origin at a time in the client, verifies both failover directions, and
compares each complete response with the reference. It leaves the
servers running. Test loss of a storage host separately in a disposable
cluster with independent failure domains.

## Goals

Antfly should enforce authorization at the data-plane boundary where queries are
parsed, planned, and executed. External systems can authenticate users and
resolve policies, but Antfly must make the final table, operation, and row-level
decision for every request it executes.

The authorization system should support:

- Tenant or instance isolation.
- Principal identity and principal type.
- Table-level read, write, and admin permissions.
- Optional per-table row filters.
- Principal attributes for explicit policy templates.
- Cross-table queries, joins, subqueries, vector search, full-text search, and
  retrieval workflows.
- Fail-closed behavior when policy context is missing or invalid.

## Join-aware enforcement design

The following proposals describe the broader target for joins, subqueries
and views. The coverage table above identifies the currently tested subset.

### Principal Context

Requests should carry a trusted principal context. The context may be created by
Antfly itself or by a trusted component in front of Antfly, but clients must not
be able to forge it.

Proposed shape (the shipped token claims are listed under Trusted Principal
Tokens above):

```json
{
  "principal_id": "user_123",
  "principal_type": "user",
  "tenant_id": "tenant_abc",
  "tables": {
    "orders": {
      "operations": ["read"],
      "row_filter": {
        "field": "tenant_id",
        "equals": "tenant_abc"
      }
    },
    "customers": {
      "operations": ["read"],
      "row_filter": {
        "field": "region",
        "in": ["na", "eu"]
      }
    }
  },
  "attributes": {
    "tenant_id": "tenant_abc",
    "region": "na"
  },
  "expires_at": "2026-05-19T23:00:00Z"
}
```

The trusted context should include enough information for Antfly to authorize
without making per-row callbacks to an external policy service.

### Operations

Antfly should distinguish at least:

- `read`: query, search, get, list, graph traversal, retrieval.
- `write`: insert, update, delete; implies `read` only when the policy says so.
- `admin`: schema, indexes, table settings, policy metadata; implies `write`
  only when the policy says so.

Authorization should be checked against the operation actually executed, not
only the HTTP method or top-level API route.

### Row Filters

Row filters are mandatory security predicates. They are not user preferences,
default filters, or ranking hints.

Row filters should be represented as structured expressions, not raw SQL or
unvalidated string snippets. A row filter can reference trusted principal
attributes through explicit templates:

```json
{
  "field": "tenant_id",
  "equals_principal_attribute": "tenant_id"
}
```

Before execution, Antfly should compile the template against:

- The target table schema.
- The trusted principal attributes.
- The supported filter operators for the target backend.

Unknown fields, missing attributes, unsupported operators, and type mismatches
must fail closed.

### Join-Aware Enforcement

A cross-table query is a request against every table it references. A principal
with access to one table must not be able to infer restricted rows from another
table by joining through an allowed table.

Antfly should enforce joins with these rules:

- Every referenced table, index, collection, view, or saved query must resolve
  to a table authorization node before execution.
- Each referenced table must pass the required operation check.
- Each table's row filter must be attached to that table's logical scan node.
- Filters must be bound through the table alias used in the query plan.
- User predicates and security predicates combine with `AND`.
- Multiple grant filters for the same table and operation combine with `AND`
  today (see Row Filters above), then the result is `AND`ed with the caller's
  predicate. Whether separate grants should instead widen access with `OR` is
  an open design question.
- If any referenced table lacks permission, deny the entire query.
- Outer joins must filter the restricted side before join evaluation while
  preserving normal join semantics for rows that pass authorization.
- Subqueries, CTEs, unions, graph traversals, vector search, full-text search,
  and retrieval-agent requests must normalize into table access nodes with the
  same authorization constraints.
- Views and saved queries must either expand to their underlying table access
  nodes or be denied unless Antfly can prove the saved object already carries an
  equivalent authorization policy.

### Planning Boundary

Authorization should run after parsing and before physical planning or
execution.

The planning pass should:

1. Extract all table references from the parsed query.
2. Determine the operation required for each reference.
3. Resolve table policies from the trusted principal context.
4. Compile row filter expressions against table schemas.
5. Bind filters to query aliases.
6. Attach filters to logical scan/search nodes.
7. Deny the request if any reference cannot be authorized.

This keeps enforcement inside Antfly, where the system has enough context to
handle joins safely. Rewriting request bodies at a proxy or route layer is not
sufficient for cross-table authorization because it cannot reliably see every
logical table access.

### Performance

The authorization path should be efficient enough for production query traffic.

Recommended approach:

- Compile policies once per request and attach them to the plan.
- Cache compiled policy fragments by tenant, principal or role version, table,
  schema version, and policy version.
- Push predicates into table scans, vector indexes, full-text indexes, and graph
  traversal sources.
- Avoid per-row calls to external authorization systems.
- Include policy IDs or versions in audit metadata for explainability.

### V1 Implementation Checklist

For a first join-aware version:

- Define a trusted auth envelope and validation rules.
- Add table-access extraction for parsed queries.
- Add a logical authorization pass before execution planning.
- Compile the row-filter DSL into Antfly predicate nodes.
- Apply filters at scan/search/index access nodes.
- Deny scoped principals from cross-table APIs until the auth pass is active.
- Add audit metadata for principal, tenant, operation, table policies, and
  denied references.

Minimum tests:

- Single-table read with a table-specific row filter.
- Wildcard table grant plus table-specific narrowing.
- Two-table join where both tables have filters.
- Join denied when one table lacks access.
- Aliased join where filters bind to the correct aliases.
- Nested subquery or CTE where inner table filters still apply.
- Outer join where restricted-side filters are applied before join output.
- Vector and full-text searches receive the same table row filters.
- Caller-supplied filters cannot override security predicates.
- Missing principal attributes fail closed.

## Direct OAuth access tokens

See the [enterprise identity design](../design/enterprise-identity.md) for the provider boundaries, revocation guarantees and protected provisioning API. Managed tokens require the current user and group authorization revision and credential generation at admission. The server checks the effective revision at execution and commit. Unrelated directory edits leave these sessions valid. To configure multiple directories, supply arrays of directory and managed verifier entries as described in the [configuration guide](../design/enterprise-identity.md#multiple-directories). The expiration-only behavior below describes external tokens without a managed directory.

The standalone local engine and metadata API can verify RS256 JWT access tokens locally with authenticated mode enabled. Keep a working local recovery login. Place the following JSON string under the key `antfly.oauth.config` in the secret store and restart the server. The example uses an absolute path to a public key set.

```json
{
  "issuer": "https://login.example.com",
  "audience": "antfly-production",
  "jwks_file": "/etc/antfly/issuer.jwks",
  "max_lifetime_seconds": 300,
  "groups_claim": "groups",
  "attributes": ["attr_region"],
  "mappings": [{"group":"engineering","role":"role:reader"}],
  "table_grants": [{"role":"role:reader","table":"docs","operation":"read"}]
}
```

Require a JWT header with `alg=RS256`, `typ=at+jwt` and a unique signing `kid`, one string audience, issuer, subject, integer iat and exp and a string array of group IDs. Optional nbf is honored. The default lifetime limit is 300 seconds, configurable up to 3600. An unmapped identity is denied. An identity provider issuing only ID tokens or opaque access tokens needs a broker such as [antfly-identity](../../go/pkg/identity/README.md).

The server derives a stable username from issuer and subject. Each mapped role contributes its configured table grants (read or write), stored subject permissions, inherited roles and row filters. Configure a stored filter on `role:reader` using `{"term":{"region":{"$auth":"metadata.attr_region"}}}` to restrict reads. Only allowlisted string attributes are copied. Use separate role and local login names. With the existing internal row-policy signing authority configured, ordinary row-policy reads can use the mapped role names. The proof expires with the token or earlier. Delegated views, SQL role impersonation and row-policy writes requiring local credential proofs remain unavailable.

For example, on a table with a declared text column named `region`, the administrator can restrict SQL reads to one region with a policy matching the local role. Keep traffic off the table until the policy has published. Configure the internal signing authority independently of the external OAuth issuer.

```sql
CREATE POLICY west_read ON docs FOR SELECT TO "role:reader"
  USING (region = 'west');
ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
```

The document filter uses the mapped metadata value. This SQL example uses a fixed predicate and the mapped role. Arbitrary OAuth attributes are never forwarded in a storage proof. A SQL role with the same display name has its own identity. Avoid using its name for a mapped role.

Use `Authorization: Bearer <access-token>` for HTTP and MCP. A period selects the JWT path and prevents fallback to base64 API keys. The Go SDK's `WithTokenSource` accepts a context-aware function that obtains a current token. Do not send a trusted-principal header alongside an OAuth token.

For pgwire use username `__antfly_oauth__` with the access token in the password field or `__antfly_oauth_sasl__` for the SASL OAUTHBEARER exchange. Require verified TLS at the deployment boundary. In OAuth-enabled libpq, configure the issuer and client ID. Reconnect on expiry or a change to a mapped role or group. Do not pool connections between users. Use the `default` database for unqualified tables in the default namespace. HTTP, MCP, both pgwire modes and the portable issuer accept raw access tokens up to 16 KiB. SASL framing is counted separately. Ordinary pgwire passwords retain their 4 KiB limit. For example, a client with OAuth-enabled libpq 18 and the portable issuer can request device login with these connection settings.

```sh
psql "host=db.example.com dbname=default user=__antfly_oauth_sasl__ sslmode=verify-full require_auth=oauth oauth_issuer=https://login.example.com oauth_client_id=antfly-cli"
```

The password mode works with older drivers. Supply a fresh token on each new connection. A valid managed token with a stale authorization revision gets SQLSTATE `28A01` during login or HTTP 401 with `X-Antfly-Auth-Error: stale_authorization`. Refresh that token once before reconnecting. A revoked generation requires a new login. Put the standalone listener behind a PostgreSQL-aware TLS endpoint before sending bearer credentials over a network.

### Verification keys

Choose exactly one source in `antfly.oauth.config`.

| Setting | Operation |
| --- | --- |
| `"jwks_file": "/etc/antfly/issuer.jwks"` | Install a trusted file and replace it atomically. Each login rereads the file and reuses parsed keys only when the file contents match. |
| `"discovery": true` | Fetch `/.well-known/openid-configuration` below the issuer over HTTPS. The returned issuer must match exactly and `jwks_uri` must have the same host and port. |
| `"jwks_uri": "https://keys.example.com/jwks"` | Fetch a fixed HTTPS endpoint, including when keys use a different host. |

Discovery and remote key downloads require hybrid TLS by default. The optional `jwks_tls_key_exchange` setting applies to both HTTPS requests. Use `require_hybrid` for the default, `require_mlkem1024` to require SecP384r1MLKEM1024, or `require_mlkem1024_mldsa87` to additionally require ML-DSA-87 server authentication. Omit this setting for local `jwks_file` verification. These policies protect the key download. The OAuth verifier still requires RS256 access tokens.

Remote URLs disallow credentials, queries, fragments and redirects. Configure an absolute `jwks_ca_file` for a private CA. The verifier refreshes on demand after `jwks_refresh_seconds` (60 by default) or for an unknown key ID. Attempts are separated by at least five seconds. A failed refresh can reuse the last successful set only until `jwks_max_age_seconds` (300 by default). Configure 5 ≤ refresh ≤ maximum age ≤ 3600. An empty valid set removes all keys immediately on refresh. Concurrent logins share a single refresh. A usable cached key remains available during refresh. Requests without a matching usable key wait up to seven seconds for the in-flight fetch. Temporary key unavailability returns HTTP 503 or SQLSTATE `57P03`. Invalid credentials still fail authentication. The limit is 128 KiB and 256 keys per set.

For a planned rotation, publish the new verification key alongside the current key. With the portable service put the next public RS256 signing JWK in a `{"keys":[...]}` document at `AdditionalJWKSFile` and restart. Allow every verifier to fetch both keys and verify a canary. Switch `SigningKeyFile` to the new key, put only the previous public key in the additional set and restart. After the last old token expires, remove the additional set. During an incident, remove the compromised key and restart or refresh every verifier, then close affected sessions. A cached old key can admit new connections until it ages out.

Track `antfly_oauth_admissions_total`, `antfly_oauth_denials_total`, `antfly_oauth_jwks_refresh_total` and `antfly_oauth_jwks_errors_total`. Before migration verify a recovery login and an unmapped test user. Enable one test role first, check denied writes and group removal, then enable other roles. Preserve the file configuration as a fallback if discovery is unavailable.

### Revocation and rollback

Existing pgwire sessions recheck token expiry and the local policies for their mapped roles and inherited groups at credential checkpoints. Unrelated credential and role edits leave these sessions valid. A local account created under a mapped principal or role name invalidates affected sessions. A table listing checks managed authority before and after building each page. Signed row-policy proofs include the complete role closure and must fit in 16 KiB after encoding. Key removal alone does not kill an open session. After the issuer stops issuing an old grant, the remaining stale window is at most the configured token lifetime at the next credential checkpoint. In-flight work can finish later. The optional identity service checks SCIM membership on redemption and each refresh. Deactivation invalidates refresh grants even after reactivation. Refreshes omit login-time SSO groups. SSO attributes are captured during login and can remain in a pending device approval for up to ten minutes before the five-minute access token starts. Provider propagation delays are additional. For immediate containment, withdraw the role locally and close affected sessions.

Federated SQL clients can use ordinary transactions, including the implicit transactions that drivers such as Psycopg start by default. Use `BEGIN READ ONLY` for a read-only block or `BEGIN` for a block that can write. Table grants and row filters still apply. The server checks authorization again at commit. After expiry or a change to the session’s mapped policies, reconnect with a current token. A disconnected client should check the outcome of an interrupted commit before retrying writes.

A federated login does not create a local catalog user. A prepared statement belongs to its connection. Two-phase commit with `PREPARE TRANSACTION` still requires a local catalog identity.

The standalone OAuth tests in `zig/e2e/antfly/test_auth.py` provision SCIM records, sign a SAML assertion with an ephemeral test IdP, redeem a device code and check HTTP and MCP access. Psycopg exercises commit, rollback, isolation across connections and rejection of stale writes. With stock psql and libpq 18 development headers installed the suite also exercises SQL reads, read-only transactions, prepared statements and held cursors. It uses loopback for the database and a test auth hook to supply the device token to libpq.

To roll back, remove the OAuth configuration and restart. Local Basic, API keys and trusted gateway configuration remain independent.
