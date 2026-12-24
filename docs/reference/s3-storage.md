# Object storage (S3, GCS, and Azure Blob)

Antfly's Zig serverless runtime uses object storage as the durable engine for
artifacts, manifests, WAL, progress, and catalog state. Object storage is an
independent storage engine. Native standalone and distributed processes also
support `storage.engine: local | object` on individual tables; `local` uses the
hosting process's local or Lite backend, and `object` uses shared durable objects.
Their catalog remains native and object tables allocate no data Raft replicas. See
[table-level object storage](../design/table-object-storage.md) for ownership and
initial capability boundaries.

Owned object document lookup requires `consistency=stale` and reads the published
generation. Default `read_index` and `leader_lease` lookups return HTTP 400.
Use `sync_level=full_index` on writes to wait for publication before lookup.
Single-table JSON, table NDJSON, and global multi-query routes select the storage
engine independently for each table.

```text
deployment mode: serverless
storage engine:  object
protocol:        S3-compatible, Google Cloud Storage, or Azure Blob Storage
```

The directory-backed `local` engine and single-file `lite` engine do not accept
S3 fields. Changing process engines is an explicit backup/restore migration. Changing a
table engine requires an explicit migration into a new table.

## Configuration

The runtime consumes JSON. A production S3 configuration uses a named
capability-scoped connection:

```json
{
  "deployment_mode": "serverless",
  "connections": {
    "production-storage": {
      "kind": "external_io",
      "capabilities": ["storage.primary"],
      "external_io": {
        "protocol": "s3",
        "region": "us-west-2",
        "buckets": ["antfly-data", "antfly-wal"],
        "prefix": "production",
        "bucket_provisioning": "require_existing"
      }
    }
  },
  "storage": {
    "engine": "object",
    "object": {
      "connection": "production-storage",
      "bucket": "antfly-data",
      "prefix": "production/cluster-1",
      "lanes": {
        "wal": {
          "bucket": "antfly-wal",
          "prefix": "production/cluster-1/wal"
        }
      }
    }
  }
}
```

The root location supplies defaults. Each lane can override `connection`,
`bucket`, or `prefix`:

- `artifacts`
- `manifests`
- `wal`
- `progress`
- `catalog`

Locations using the same connection share one object-store client and HTTP
connection pool. A different connection creates an isolated credential and
transport boundary. This supports multiple buckets, accounts, regions, and
durability classes without duplicating clients unnecessarily.

Connection bucket allowlists and prefix boundaries are validated at startup.
Missing named connections, incompatible capabilities, malformed explicit
environment overrides, and disallowed buckets fail closed.

## Credentials

On AWS, omit static keys to use the refreshable default credential chain:
environment credentials, web identity/IRSA, shared profiles, ECS task
credentials, and EC2 instance metadata. Temporary credentials refresh before
their safety window.

For an S3-compatible service that requires static credentials, reference a
protected secret-store file:

```json
{
  "external_io": {
      "protocol": "s3",
      "endpoint": "minio.internal:9000",
      "use_ssl": true,
      "credentials": {
        "source": "static",
        "access_key_id": "${secret:storage.access_key_id}",
        "secret_access_key": "${secret:storage.secret_access_key}"
      },
      "buckets": ["antfly-data"]
  }
}
```

For Google Cloud Storage, select `gcs` and use Application Default
Credentials, an explicit bearer token, or a service-account document. The
default chain checks `GOOGLE_APPLICATION_CREDENTIALS`, the local gcloud ADC
file, and then the GCE/GKE metadata server. Service-account, authorized-user,
and file- or URL-based external-account (workload identity) documents are
supported and access tokens are cached until refresh is needed:

```json
{
  "external_io": {
    "protocol": "gcs",
    "project_id": "antfly-production",
    "buckets": ["antfly-data"],
    "credentials": {
      "source": "service_account",
      "credentials_path": "/run/secrets/gcs-service-account.json"
    }
  }
}
```

With `"source": "default"` (or no `credentials` object), the serverless
runtime reads the standard GCS/Google credential environment variables. Named
GCS connections also support per-lane buckets, prefixes, credentials, custom
JSON API endpoints, and `bucket_provisioning`, just like S3 connections.

For Azure Blob Storage, select `azure_blob` and name the storage account.
`buckets` lists container names:

```json
{
  "external_io": {
    "protocol": "azure_blob",
    "account": "antflyproduction",
    "buckets": ["antfly-data"],
    "credentials": {"source": "workload_identity"}
  }
}
```

| `source` | Required fields | Optional fields |
|----------|-----------------|-----------------|
| `default` (or no `credentials`) | | |
| `shared_key` | `account_key` | |
| `sas` | `sas_token` | |
| `client_secret` | `tenant_id`, `client_id`, `client_secret` | `authority_host` |
| `workload_identity` | | `tenant_id`, `client_id`, `token_file`, `authority_host` |
| `managed_identity` | | `client_id` |

`default` first uses `AZURE_STORAGE_CONNECTION_STRING`, `AZURE_STORAGE_KEY`, or
`AZURE_STORAGE_SAS_TOKEN` when they belong to the selected account. It then uses
a client secret or workload identity token from the standard `AZURE_*`
variables, and finally the managed identity endpoint. If the variables hold a
key, SAS token, or custom endpoint that does not name its account, set
`AZURE_STORAGE_ACCOUNT`; Antfly refuses to guess. `workload_identity` reads
any omitted field from the variables that AKS injects. Reference `account_key`,
`sas_token`, and `client_secret` through `${secret:...}`.

Entra identities need the **Storage Blob Data Contributor** role on the
container, and `create_if_missing` needs it on the storage account. Set
`endpoint` for sovereign clouds, private endpoints, or the Azurite emulator.

Use a storage account without a hierarchical namespace for primary storage.
Accounts with one (Data Lake Storage Gen2) list names in a different order than
flat accounts. If the account keeps blob versions or soft-deleted blobs, add a
lifecycle rule to expire them, because Antfly deletes only the current version.

Azure locations are written `az://container/prefix`. The Hadoop form
`abfss://container@account.dfs.core.windows.net/prefix` is also accepted and
names the account and cloud explicitly. It is rejected when either differs from
the connection's.

Primary-storage credentials grant database write authority. Keep them separate
from source-reading credentials. S3 template reads use `remote_content.s3`.
Native `gs://` artifact reads use a named GCS external-I/O connection with an
explicit `content.fetch` capability and a source-only bucket/prefix scope.
See [private GCS source artifacts](../guides/artifact-indexes.mdx#private-gcs-source-artifacts)
for generation-pinned URLs and Workload Identity configuration. Azure `az://`
and `abfss://` reads work the same way through an `azure_blob` connection. No source
reader needs access to Antfly's durable state.

## Bucket provisioning

Use `require_existing` in production. Infrastructure code should create the
bucket, encryption policy, versioning/lifecycle policy, access logging, and
least-privilege IAM policy before Antfly starts. `create_if_missing` is intended
for local development and controlled test environments.

At minimum, a storage connection needs object read/write/list/delete access
within its configured bucket and prefix. Narrow separate lane credentials when
organizational or retention boundaries warrant it.

## Running

```console
antfly serverless combined --config /etc/antfly/config.json \
  --secret-store-path /run/secrets/antfly/secrets.json
```

Low-level `--artifacts-uri`, `--manifests-uri`, `--wal-uri`,
`--progress-uri`, and `--catalog-uri` flags remain explicit location overrides
for debugging and specialized orchestration. Prefer the tagged configuration
for normal deployments because it validates connection capabilities and
bucket boundaries as one contract.

See [`configs/config-s3-example.json`](../../configs/config-s3-example.json) and
the [MinIO Compose example](../../devops/docker-compose-s3/README.md).
