# Object-storage operations

This guide applies to the Zig serverless `object` engine described in
[Object storage](../reference/s3-storage.md).

## Production checklist

- Provision buckets before deployment and use `require_existing`.
- Enable provider-side encryption, versioning where required, access logging,
  and lifecycle rules through infrastructure code.
- Use workload identity and short-lived credentials. Scope permissions to the
  configured bucket and prefix.
- Give WAL/catalog lanes separate buckets or credentials when their durability
  or access policy differs from artifact retention.
- Keep database-writer credentials separate from remote-content readers.
- Set bounded query-cache bytes and request/thread limits for the compute role.
- Alert on startup validation failures, credential-refresh failures, object
  request latency/errors, unpublished WAL, stalled builds, and retention lag.

## Scaling

API/query roles are stateless with respect to durable state and may scale
horizontally. Builders, compactors, enrichment workers, and retention workers
coordinate through versioned manifests, WAL positions, and compare-and-swap
progress/catalog records. Do not run an unbounded number of maintenance roles;
scale them from observed backlog and object-store request limits.

Query caches are local and bounded. Reusing a connection shares its HTTP pool;
using separate credential profiles intentionally creates separate clients.
Choose lane partitioning for security and lifecycle boundaries, not as a
substitute for ordinary prefix organization.

## Backup and recovery

Portable backup and restore use the normal authenticated `/db/v1` API. Provider
bucket replication/versioning is disaster-recovery infrastructure, not a
replacement for the database's portable backup contract.

Recovery must preserve all durable lanes at mutually consistent published
versions. Restoring only artifacts or only WAL can produce an unusable
namespace. Exercise recovery into an isolated prefix and validate table reads,
searches, and catalog status before promotion.

### Verify a retained archive download

To require transport evidence for a portable backup, use a fleet plan of
version 3 or later. Add `recovery_transport` beside `archive_recoveries`
in the corresponding storage scope.

1. Audit the retained inventory first. For each [GCS generation](../reference/backup-preflight.md#reconcile-gcs-archive-recoveries-with-fleet-keys)
   or [S3 version](../reference/s3-storage.md#restoring-a-retained-portable-backup),
   add `--deployment "$DEPLOYMENT" --run-id "$RUN_ID"` to the restore drill.
   Pin a separate restore report for each full download.
2. List one probe per revision in the transport plan's `required_service_probes`.
   Match the approved principal and versioned object at both endpoints.
   For GCS, correlate `storage.objects.get` with the media response's
   `X-GUploader-UploadID`. For S3, match `s3:GetObject` to the recovery
   role session and full byte count in the bucket owner's CloudTrail event.
   If the service hop pins a record cipher, require a matching `cipherSuite`.
3. Set `deployment`, `run_id`, `plan`, `plan_sha256`, `evidence` and
   `evidence_sha256` in `recovery_transport`. For S3 add `cloudtrail`, a
   list of log pins with `path` and `sha256`. Resolve paths relative to the
   retirement plan. Authenticate the collectors before approving these pins.

Run the [fleet verifier](../reference/s3-storage.md#fleet-dependency-manifest)
with `--dependency-manifest`. For each required scope, check
`recovery_transport.matched_generations` against the inventory. Match
`inventory_sha256` and `audit_sha256` to the scope's inventory and audit.
Each `recoveries` row links the restore report and archive to the principal,
object revision, request and TLS route by digest. The route digest includes
the observed signature and downgrade controls when supplied. Across all
scopes, a pinned ML-DSA public key must have the same parameter set in
server, mutual TLS client and active issuer roles. Within one deployment
and run, each named instance must also have a consistent build digest.
The manifest scope's `recovery_transport_sha256` commits to the complete
receipt. Recollect missing, conflicting or expired evidence. Only
`verified_clear` allows retirement to proceed.

Offline fixtures exercise reconciliation. Hosted GCP qualification requires
an approved isolated restore with the deployed identity and route. A GET
receipt covers the observed download. Verify disk recovery and KMS calls
separately. Keep AWS checks offline and defer the Colony rollout.

## Credential rotation

Prefer the cloud credential chain, where Antfly refreshes expiring credentials.
For file-backed static credentials, atomically replace the protected JSON
secret-store file. Antfly retains its last-known-good snapshot if a reload is
invalid and reports the stale condition; investigate it immediately.

## Troubleshooting

Startup is intentionally fail closed. Check, in order:

1. `deployment_mode` is `serverless` and `storage.engine` is `object`.
2. every referenced connection exists, is `external_io` with protocol `s3`,
   `gcs`, or `azure_blob`, and has capability `storage.primary`;
3. lane buckets are present in the connection allowlist and prefixes stay
   within the configured connection prefix;
4. endpoint TLS and addressing style match the provider;
5. credentials can list and mutate a test object within the exact prefix;
6. required buckets already exist when provisioning is `require_existing`.

Explicit malformed environment values are errors, not defaults. Correct the
named variable shown in the startup log rather than relying on fallback
behavior.

## Development

Start local S3-compatible development with:

```console
docker compose -f devops/docker-compose-s3/docker-compose.yml up --build
```

Changes to the object engine should preserve these invariants:

- manifests and progress use compare-and-swap publication;
- immutable artifacts are content addressed;
- WAL positions are monotonic and retained until publication is safe;
- connection capabilities, bucket allowlists, and prefix boundaries validate
  before workers start;
- explicit malformed configuration and environment values fail closed;
- clients and HTTP pools are shared for lanes using the same connection, while
  separate credential profiles remain isolated;
- query caches and maintenance work have explicit memory/concurrency bounds;
- retry behavior is idempotent and does not turn authorization or validation
  failures into infinite retry loops.

Add focused unit tests for object codecs/stores and an integration test against
MinIO. Provider-specific tests should use short-lived credentials and isolated
prefixes. Measure request count, transferred bytes, cache hit rate, publish
latency, WAL lag, and compaction backlog rather than relying only on throughput.
