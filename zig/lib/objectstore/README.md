# objectstore

`lib/objectstore` provides the storage transport layer used by the serverless
path in `antfly-zig`.

Currently supported backends:

- local filesystem
- S3-compatible object storage
- GCS JSON API
- Azure Blob Storage REST API

For native S3, GCS JSON and Azure Blob connections, see the
[per-provider TLS minimums and CA settings](../../../docs/reference/s3-storage.md#tls-key-exchange).
An environment minimum can strengthen a caller's key exchange policy.
An explicit client CA bundle takes precedence over the environment.

## Test Commands

Run the default unit suite:

```bash
cd lib/objectstore
zig build test
```

The default suite stays local and deterministic. Real backend integration tests
are opt-in via environment variables.

### Local cloud TLS qualification

From the `zig` directory, use the loopback proxy with disposable test
certificates. Google and Azure clients exchange synthetic credentials and
use the issued bearer tokens for create-only writes and reads. The proxy
checks the payload and preconditions, and the client checks the returned
generation or version ID. The native AWS client
exchanges a fixture web identity for temporary STS credentials. Both the issuer and the
storage connection require ML-KEM-1024 and ML-DSA-87. Each independently
rejects classical exchange, ML-KEM-768 and a classical server key.
The fixture requires no cloud credentials.

```bash
go build -o zig-out/s3-tls-proxy e2e/fixtures/s3_tls_proxy/main.go
ANTFLY_S3_TEST_TLS_PROXY="$PWD/zig-out/s3-tls-proxy" \
ANTFLY_AWS_AUTH_TLS_KEY_EXCHANGE=require_mlkem1024_mldsa87 \
ANTFLY_GOOGLE_AUTH_TLS_KEY_EXCHANGE=require_mlkem1024_mldsa87 \
ANTFLY_AZURE_AUTH_TLS_KEY_EXCHANGE=require_mlkem1024_mldsa87 \
ANTFLY_GCS_TLS_KEY_EXCHANGE=require_mlkem1024_mldsa87 \
ANTFLY_AZURE_BLOB_TLS_KEY_EXCHANGE=require_mlkem1024_mldsa87 \
zig build aws-credentials-test lib-objectstore-test -j1 -Dstrip=true -Dtest-filter='strict hybrid TLS proxy'
```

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

A successful conditional read must match the requested ETag. When the
media response and the JSON metadata expose different ETags, the client
checks metadata for the exact generation it read. A matching media tag
keeps the direct range path at one request. The integration test also
requires atomic conditional writes and deletes. Some emulators ignore
delete preconditions. Use the [local archive drill](../../ENCRYPTION.md#post-quantum-migration)
to test restore and TLS independently of the deletion contract.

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
