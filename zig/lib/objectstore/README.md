# objectstore

`lib/objectstore` provides the storage transport layer used by the serverless
path in `antfly-zig`.

Currently supported backends:

- local filesystem
- S3-compatible object storage
- GCS JSON API
- Azure Blob Storage REST API

## Test Commands

Run the default unit suite:

```bash
cd lib/objectstore
zig build test
```

The default suite stays local and deterministic. Real backend integration tests
are opt-in via environment variables.

## S3 / MinIO / R2 Integration

Enable the real S3-compatible round-trip test with:

```bash
export OBJECTSTORE_S3_INTEGRATION=1
export OBJECTSTORE_S3_TEST_BUCKET=my-test-bucket
export AWS_ENDPOINT_URL=http://127.0.0.1:9000
export AWS_ACCESS_KEY_ID=minioadmin
export AWS_SECRET_ACCESS_KEY=minioadmin
export AWS_REGION=us-east-1

cd lib/objectstore
zig build test
```

This path is suitable for:

- MinIO
- AWS S3
- Cloudflare R2 through the S3-compatible layer
- other S3-compatible endpoints

Optional variables:

- `AWS_SESSION_TOKEN`

## GCS Integration

Enable the real GCS JSON API round-trip test with:

```bash
export OBJECTSTORE_GCS_INTEGRATION=1
export OBJECTSTORE_GCS_TEST_BUCKET=my-test-bucket
export GOOGLE_APPLICATION_CREDENTIALS=/path/to/service-account.json

cd lib/objectstore
zig build test
```

GCS auth resolution order:

1. `GCS_BEARER_TOKEN`
2. `GOOGLE_OAUTH_ACCESS_TOKEN`
3. `GOOGLE_SERVICE_ACCOUNT_JSON`
4. `GOOGLE_APPLICATION_CREDENTIALS`

Optional GCS variables:

- `GOOGLE_CLOUD_PROJECT`
- `GCLOUD_PROJECT`
- `GCS_OAUTH_SCOPE`
- `GCS_JSON_API_ENDPOINT`
- `GCS_JSON_API_UPLOAD_ENDPOINT`

The service-account path is implemented in
`lib/objectstore/src/google_auth.zig`. It is intentionally narrow and specific
to GCS objectstore auth, not a generic repo-wide OAuth library.

## Azure Blob Integration

Enable the round-trip test against Azurite or a real storage account with:

```bash
export OBJECTSTORE_AZURE_INTEGRATION=1
export OBJECTSTORE_AZURE_TEST_BUCKET=my-test-container
export AZURE_STORAGE_CONNECTION_STRING=...

cd lib/objectstore
zig build test
```

`src/azure.zig` implements the store and Shared Key signing. `src/azure_auth.zig`
implements the Microsoft Entra token sources: client secret, workload identity,
and managed identity. Azure, S3 and GCS accept the same pinned upload source
for encrypted backups. Azure stages blocks within the transfer memory budget
and checks the source again before committing the block list. Azure object-version
inventory is unsupported, so a listing of current blobs cannot establish that
a retired key is unused by retained versions.

## Serverless Runtime

The serverless runtime consumes these backends through URI configuration:

- `file://...`
- `s3://bucket/prefix`
- `gs://bucket/prefix`
- `az://container/prefix` and `abfss://container@account.dfs.core.windows.net/prefix`

Cloudflare R2 uses the same `s3://bucket/prefix` runtime path and the same
AWS-compatible environment variables as other S3-compatible backends.

Relevant runtime variables:

- `ANTFLY_SERVERLESS_ARTIFACTS_URI`
- `ANTFLY_SERVERLESS_MANIFESTS_URI`
- `ANTFLY_SERVERLESS_WAL_URI`
- `ANTFLY_SERVERLESS_PROGRESS_URI`
- `ANTFLY_SERVERLESS_CATALOG_URI`

The runtime-level backend matrix is also documented in
`SERVERLESS.md`.
