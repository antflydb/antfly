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

Set `external_io.sse_kms_key_id` on an HTTPS S3 connection to request a
specific KMS key for new objects. Use a full key ARN when writers and the
bucket belong to different accounts. Antfly signs the encryption headers
on single-object writes and when starting a multipart upload. Omitting the
setting uses the bucket's encryption default. Changing the setting applies
to future uploads. Keep recovery access to keys protecting retained versions.
[PutObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html) · [CreateMultipartUpload](https://docs.aws.amazon.com/AmazonS3/latest/API/API_CreateMultipartUpload.html)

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

## TLS key exchange

Set `ANTFLY_S3_TLS_KEY_EXCHANGE=require_hybrid` on each native process that
reads or writes S3 objects to require TLS 1.3 with X25519MLKEM768 or
SecP384r1MLKEM1024. Set `require_mlkem1024` when the endpoint supports
SecP384r1MLKEM1024 and the deployment requires that group. For endpoints
whose server certificate is issued directly by a locally trusted ML-DSA-87
CA, `require_mlkem1024_mldsa87` also requires ML-DSA-87 server
authentication. These minimums require HTTPS and certificate verification.
Set `ANTFLY_S3_TLS_CA_FILE` to the absolute path of a PEM CA bundle for a
private endpoint. The explicit bundle replaces the system roots for native
S3 clients that use it. The default for all S3 endpoints is
`hybrid_on_tls`. HTTPS requires hybrid TLS 1.3. Explicit HTTP remains available.
Use `require_hybrid` to forbid plaintext connections.
Restart existing processes after changing the policy. Qualify both
backup and restore with the configured endpoint and verify the negotiated
group in S3 data events. [AWS hybrid TLS](https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingEncryptionInTransit.PQ-TLS.html)

The native GCS JSON and Azure Blob clients use the same minimums and
private CA rules. Configure each provider independently.

| Data endpoint | Key exchange minimum | Private CA bundle |
|---|---|---|
| S3 and compatible services | `ANTFLY_S3_TLS_KEY_EXCHANGE` | `ANTFLY_S3_TLS_CA_FILE` |
| Google Cloud Storage JSON API | `ANTFLY_GCS_TLS_KEY_EXCHANGE` | `ANTFLY_GCS_TLS_CA_FILE` |
| Azure Blob Storage | `ANTFLY_AZURE_BLOB_TLS_KEY_EXCHANGE` | `ANTFLY_AZURE_BLOB_TLS_CA_FILE` |

#### Provider compatibility

Azure Blob Storage, Microsoft Entra ID and S3-compatible services use the
same hybrid default as Amazon S3 and GCS. An HTTPS connection fails if the
endpoint offers only classical groups. Verify service and proxy support
before rollout. Provider minimums cannot lower the configured policy.

For example, set `ANTFLY_GCS_TLS_KEY_EXCHANGE=require_hybrid` to require
HTTPS for both the storage API and the upload endpoint. For resumable uploads,
the session URL must use the upload endpoint’s scheme, host and effective
port. A proxy must return a session URL on that same origin. Antfly rejects
a different origin before sending any chunks or cancellation requests.
These settings apply to object data requests. Qualify credential issuance,
KMS, external proxies and operator tools separately.

### Token issuer TLS

Native AWS, Google and Azure token requests have their own connection pools
and trust roots. Set the issuer policy independently of the storage policy
so a private storage gateway cannot establish trust for a login service.

| Issuer | Key exchange minimum | Private CA bundle |
|---|---|---|
| AWS STS and metadata | `ANTFLY_AWS_AUTH_TLS_KEY_EXCHANGE` | `ANTFLY_AWS_AUTH_TLS_CA_FILE` |
| Google credentials | `ANTFLY_GOOGLE_AUTH_TLS_KEY_EXCHANGE` | `ANTFLY_GOOGLE_AUTH_TLS_CA_FILE` |
| Microsoft Entra ID | `ANTFLY_AZURE_AUTH_TLS_KEY_EXCHANGE` | `ANTFLY_AZURE_AUTH_TLS_CA_FILE` |

For example, set both `ANTFLY_GOOGLE_AUTH_TLS_KEY_EXCHANGE=require_hybrid`
and `ANTFLY_GCS_TLS_KEY_EXCHANGE=require_hybrid` to require hybrid HTTPS
for Google token exchange and GCS object requests. The Google setting
also applies to native Google credential users outside GCS, including
federation and service account impersonation. Tokens supplied directly by
the caller have no native issuance step.

The default `hybrid_on_tls` allows HTTP metadata services. A strict issuer
minimum or an absolute private CA path requires verified HTTPS and will
block HTTP metadata requests, including EC2 and ECS metadata, Azure
managed identity and Google metadata credentials. Check the workload's credential path before
enabling that policy. Restart clients after changing issuer policy or trust
roots. Shared token caches separate providers and exchange policies.
Google and Azure clients with a private issuer CA cache tokens only
within their own source. The AWS cache binds each lease to the issuer
policy and private CA path.

Set `ANTFLY_AWS_AUTH_TLS_KEY_EXCHANGE` for native discovery used by S3
and KMS. With both `AWS_ROLE_ARN` and `AWS_WEB_IDENTITY_TOKEN_FILE`
configured, an unsuccessful STS exchange stops discovery. If discovery
reaches a configured ECS task endpoint, a failed request or unreadable
authorization token file also stops discovery. Antfly will only try the
EC2 host role when the task endpoint is absent. External profile helpers
such as the AWS CLI manage their own transport settings.

## Credentials

On AWS, omit static keys to use the refreshable default credential chain:
environment credentials, web identity/IRSA, shared profiles, ECS task
credentials, and EC2 instance metadata. Native STS and metadata responses
must include a session token and a valid future UTC expiration. Antfly
refreshes those credentials when they enter the five-minute safety window.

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

### Verify an AWS deployment

Run the following checks from the repository root with AWS CLI v2. On a fresh
deployment and after node replacement, run the EBS check for each metadata
and data instance. It enumerates every attached EBS volume, checks the KMS key
and verifies the attachment to that instance. Save the JSON output with the
deployment evidence. It records each volume ID, its EC2 device name and its
observed KMS key ARN. Repeat `--key-arn` if the node
uses different approved keys for data, logs or scratch. Check the host mount
configuration separately for instance store, network filesystems and volumes
outside EBS. [EC2 volume metadata](https://docs.aws.amazon.com/AWSEC2/latest/APIReference/API_Volume.html)

```sh
python3 scripts/verify_aws_storage_encryption.py --region "$REGION" --profile audit \
  ebs --instance-id "$INSTANCE" --key-arn "$VOLUME_KEY_ARN"
```

After restoring an EBS snapshot, check that EC2 records the retained snapshot
as the source of the volume attached to the running recovery instance. The
check compares the device reported by both EC2 APIs and rechecks the instance
mapping before reporting success. Supply the
snapshot owner's AWS account ID and the expected primary KMS key ARN for each
resource. A replacement volume can have a different key. Run the command in
the region of the snapshot used to create the volume. For a cross-region copy,
use the copy's ID and owner. Save the JSON with the restore drill and open the
database on the replacement instance to verify application recovery.
[EC2 snapshot metadata](https://docs.aws.amazon.com/AWSEC2/latest/APIReference/API_Snapshot.html) · [EC2 volume metadata](https://docs.aws.amazon.com/AWSEC2/latest/APIReference/API_Volume.html)

```sh
python3 scripts/verify_aws_storage_encryption.py --region "$REGION" --profile audit \
  ebs-restore --snapshot-id "$SNAPSHOT" --snapshot-owner "$BACKUP_ACCOUNT" \
  --snapshot-key-arn "$BACKUP_KEY_ARN" --volume-id "$RESTORED_VOLUME" \
  --volume-key-arn "$VOLUME_KEY_ARN" --instance-id "$RECOVERY_INSTANCE"
```

### Reconciling EBS keys before retirement

Run the read-only `ebs-retirement` check for each AWS account and Region
in the rollout. Supply the independently maintained version 1 inventory
with top-level `version`, `account_id`, `region`, `volumes` and `snapshots`
fields. Each volume entry has a `volume_id` and `kms_key_arn`. Each
snapshot entry has a `snapshot_id`, `kms_key_arn`, and an optional
`associated_kms_key_arns` list. Use full key ARNs and JSON `null` for an
unencrypted resource. Include unattached volumes and owned snapshots in
both standard and archive storage tiers. [Describe EBS volumes](https://docs.aws.amazon.com/cli/latest/reference/ec2/describe-volumes.html) · [Associated snapshot keys](https://docs.aws.amazon.com/ebs/latest/userguide/associated-kms-keys.html)

```sh
python3 scripts/verify_aws_storage_encryption.py --region "$REGION" --profile audit \
  ebs-retirement --account-id "$ACCOUNT_ID" --inventory "$EBS_RETENTION_INVENTORY" \
  --retiring-key "$RETIRED_KEY_ARN"
```

The command matches the inventory to EC2 twice under the same audit
identity. It includes service-managed volumes, checks all primary and
associated snapshot keys, and checks the Region's default EBS key. It
returns 1 when one or more listed keys are still required, and 2 when the
evidence is incomplete or changes during the audit. Recycle Bin entries
also return 2 because the listings do not expose enough key evidence.
The default key ARN must match the audited Region. If confirmation fails
after the first inventory matches, the report can preserve first-pass
dependencies with `status: unverified`. An observed change of identity or
inventory invalidates the evidence. Never use a partial report for clearance.
The command leaves those resources untouched. [EBS default keys](https://docs.aws.amazon.com/ebs/latest/userguide/encryption-by-default.html) · [Snapshot Recycle Bin metadata](https://docs.aws.amazon.com/cli/latest/reference/ec2/list-snapshots-in-recycle-bin.html) · [Volume Recycle Bin metadata](https://docs.aws.amazon.com/cli/latest/reference/ec2/list-volumes-in-recycle-bin.html)

An exit status of 0 clears the selected keys for the verified EC2
inventory. Reconcile copies in other accounts and Regions, AWS Backup
vaults, S3 archives, and Antfly's internal key dependencies before
retiring a key. Keep resource lifecycle and key policy changes paused
while collecting the evidence and applying the decision. Separately run
the recovery drill to verify that the replacement instance can open the
restored database. [AWS Backup vaults](https://docs.aws.amazon.com/aws-backup/latest/devguide/backup-vaults.html)

### Reconciling AWS Backup vault keys before retirement

Run `backup-vault-retirement` against the account that owns the vaults,
in every Region that holds retained copies. Supply an independently
maintained version 1 inventory with `version`, `account_id`, `region`
and `vaults`. Each vault entry has a `vault_arn`, `kms_key_arn` and
a `recovery_points` list. Each point has a `recovery_point_arn` and
its own `kms_key_arn`. Use full key ARNs and JSON `null` for an
unencrypted recovery point or a point explicitly protected by an AWS-owned
key with no exposed ARN. Include the configured key on empty vaults.
[Vault metadata](https://docs.aws.amazon.com/cli/latest/reference/backup/describe-backup-vault.html) · [Recovery point metadata](https://docs.aws.amazon.com/cli/latest/reference/backup/list-recovery-points-by-backup-vault.html)

```sh
python3 scripts/verify_aws_storage_encryption.py --region "$REGION" --profile audit \
  backup-vault-retirement --account-id "$ACCOUNT_ID" --inventory "$VAULT_INVENTORY" \
  --retiring-key "$RETIRED_KEY_ARN"
```

The audit lists owned vaults and recovery points twice and separately
enumerates each composite parent's registered children. Standard and
logically air-gapped vaults are covered. A restore-access vault is a view
of the source vault. Record its `source_vault_arn`, a null key and an
empty `recovery_points` list, and verify the source vault from its own
account and Region. Vault types whose encryption evidence is unsupported
leave the audit unverified.
[Logically air-gapped vaults and restore views](https://docs.aws.amazon.com/aws-backup/latest/devguide/logicallyairgappedvault.html)

The audit identity needs `backup:ListBackupVaults`,
`backup:DescribeBackupVault`, and `backup:ListRecoveryPointsByBackupVault`.
Pause and drain backup, copy and lifecycle work before taking the inventory.
The command returns 0 when the verified owned-vault scope is clear of the
selected keys, 1 when a vault or point still requires a selected key, and 2
when evidence is incomplete or changes. Reconcile this report with the
EBS audit, including associated snapshot keys, and record a restore
drill under the production recovery identity before retiring a key.

### Inspecting retained S3 versions

Use the S3 check on a newly written object in each artifact, manifest, WAL,
progress and catalog destination, and on a retained backup version. Supply the
full KMS key ARNs recorded in the bucket configuration and object metadata.
These can differ after rotation. The audit profile reads the bucket default.
The recovery credentials read one byte of the pinned object version.
Supply the recovery role's unique IAM `RoleId` from the deployment inventory.
The verifier checks the assumed role before reading S3 and checks that the
same session identity is still in use afterward. The report records the
observed caller ARN, role ID, bucket owner, object key, version, ETag, and
KMS key ARNs. Repeat for each replica destination. A full Antfly restore
also tests archive integrity and application recovery keys.
[IAM unique role identifiers](https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_identifiers.html) · [S3 bucket encryption](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketEncryption.html) · [S3 object retrieval](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)

```sh
python3 scripts/verify_aws_storage_encryption.py --region "$REGION" --profile audit \
  s3 --bucket "$BUCKET" --bucket-owner "$ACCOUNT_ID" --object-key "$OBJECT" \
  --version-id "$VERSION" --bucket-key-arn "$CURRENT_KEY_ARN" \
  --object-key-arn "$RETAINED_KEY_ARN" --recovery-profile recovery \
  --recovery-role-id "$RECOVERY_ROLE_ID"
```

From the recovery workload, use `--ambient-recovery` in place of
`--recovery-profile` to exercise its credential chain. Keep the role ID
check enabled. For a retained version, correlate the report with the
CloudTrail GetObject data event using its exact recovery caller ARN and
version ID. Pass the report's version to `s3-tls --recovery-version-id` so
every matching read, including range requests and retries, must select
the retained version. Use a fresh object key and supply logs for all
attempts by the drill principals. The report lists additional attempts
separately. Parts from an earlier upload get a TLS check but cannot
satisfy the selected upload's part count. Repeat `--cloudtrail-log` for
each JSON or gzip file. The verifier accepts identical duplicate events
and rejects conflicting records that share a transfer event ID across
files, regardless of input order.

When you pin a recovery transport, include the bucket owner, caller role
session ID and TLS host header in all recovery GET and HEAD events. Each
attempt must use the approved endpoint, meet its minimum key exchange
policy and match its pinned record cipher when specified. The completed
GET must also match the exact request ID and negotiated group recorded by
the collectors.
[CloudTrail data events for S3](https://docs.aws.amazon.com/AmazonS3/latest/userguide/cloudtrail-logging-s3-info.html)

The offline verifier streams the `Records` array and checks the end of
each log, including the gzip checksum. A single JSON record, top-level
field name or metadata value may contain up to 16,777,216 decoded
characters, including JSON syntax and escapes. This limit applies to
each value independently of total log length. The verifier rejects
oversized values and incomplete logs. Supply complete original logs
for the transfer, including failed attempts.

The verifier retains event IDs, selected transfer fields and a SHA-256
digest of each selected event's sorted JSON. Differences outside the
reported TLS fields also invalidate a repeated event ID. Memory still
grows with the number of IDs and reported attempts.

### Checking a KMS wrap and unwrap offline

Supply exported CloudTrail management events for the writer's Encrypt
request and the recovery principal's Decrypt request. Obtain the two event
IDs, principal ARNs, Region and key ARN from the approved recovery record.
The logs may be JSON or gzip files with a CloudTrail `Records` array.

```sh
python3 scripts/verify_aws_storage_encryption.py --region "$REGION" kms-tls \
  --key-arn "$KMS_KEY_ARN" --tls-policy require_hybrid \
  --writer-event-id "$WRAP_EVENT_ID" --writer-principal "$WRITER_PRINCIPAL_ARN" \
  --recovery-event-id "$UNWRAP_EVENT_ID" --recovery-principal "$RECOVERY_PRINCIPAL_ARN" \
  --cloudtrail-log "$WRITER_LOG" --cloudtrail-log "$RECOVERY_LOG"
```

One or more `--cloudtrail-log` arguments select offline verification.
The command checks both TLS sessions, the key, callers and shared Antfly
envelope binding. It consumes the complete input and rejects missing events,
conflicting duplicates and truncated logs without falling back to AWS.
Omitting the log arguments selects live Event History lookup. Keep the
original exports in trusted storage. A successful replay covers the two
selected events and does not establish current access to a retained backup.

### Restoring a retained portable backup

Run `s3-restore` inside the isolated recovery workload with an encrypted
scratch volume and the production recovery role. Colony supplies the S3
version, ciphertext size and SHA-256 from the retained backup inventory.
The operator supplies an Antfly binary, the archive recovery keyring,
the destination Lite file keyring, and the expected digest for a known
document from the backup. Compute the document digest from the trusted
expected JSON object with Python's
`json.dumps(document, sort_keys=True, separators=(",", ":"), ensure_ascii=True)`
encoded as UTF-8.

```sh
python3 scripts/verify_aws_storage_encryption.py --region "$REGION" --profile audit \
  s3-restore --bucket "$BUCKET" --bucket-owner "$ACCOUNT_ID" --object-key "$OBJECT" \
  --version-id "$VERSION" --bucket-key-arn "$CURRENT_KEY_ARN" \
  --object-key-arn "$RETAINED_KEY_ARN" --recovery-role-id "$RECOVERY_ROLE_ID" \
  --archive-size "$ARCHIVE_BYTES" --archive-sha256 "$ARCHIVE_SHA256" \
  --antfly "$ANTFLY_BIN" --archive-keyring "$ARCHIVE_KEYRING" \
  --file-keyring "$LITE_FILE_KEYRING" --scratch-dir "$ENCRYPTED_SCRATCH" \
  --document-key "$CANARY_KEY" --document-sha256 "$CANARY_SHA256"
```

The command authenticates the exact S3 version, restores its single-table
AFE archive to an encrypted Lite file, and checks that the file requires
its keyring and contains the expected document. It then scans the full
closed file with the destination keyring and records the archive stream
and file protection evidence. Both restore modes recheck the bucket key,
pinned version metadata and original recovery IAM session. Mount distinct
archive and destination keyring files directly. Changes to the staged
archive or keyrings during the drill invalidate the result. Save the JSON report with
the recovery drill. The command removes its staged files on exit.
Use the separate cluster restore drill for native repositories and
clustered recovery. Correlate the pinned S3 read and any KMS unwrap with
the provider event checks when collecting post-quantum transport evidence.

For S3 and GCS archive restores, `--timeout-seconds` covers provider
checks, download and local recovery together. Size the budget for the
largest archive and its verification probes. For S3, EBS and AWS Backup retirement,
the default 900 seconds covers the entire inventory, including the final
provider and identity checks. If you previously budgeted for one S3
version, increase `--timeout-seconds` to cover all versions in the prefix.
Blocking calls can delay timeout
reporting, but the verifier rejects results returned after the deadline.

Keep approved inventories mounted throughout the audit. AWS retirement
requests and Google metadata and media reads check their pinned inputs
before and after provider calls, including failed calls. An inventory
change invalidates partial evidence. When a second EBS, S3 or AWS Backup
scan fails, an `unverified` report can preserve the first scan's key
dependencies and inventory digest. Use these findings to investigate
retained copies. Fleet reconciliation rejects reports with outstanding
`incomplete_reasons` even if their status claims clearance.
S3 retirement also checks the
selected recovery profile and scratch directory around each HEAD and
GET. If a mount changes, restart the audit with the approved inputs.

### Recovering managed rows from a retained S3 archive

Run `s3-managed-restore` from the deployed recovery workload for an
embedded AFE archive with managed document fields or relational columns.
Use the version, archive size and SHA-256 recorded at retention. The command
authenticates that exact version, restores it into a temporary encrypted
directory, and cold-opens it with the recovery directory keyring. It checks
the ordinary and managed table inventory before reading protected rows.
Use a compatible `antfly_embedded` SDK and native library. The operator
secret file contains the raw authority secret of 32 to 4096 bytes.

```sh
python3 scripts/verify_aws_storage_encryption.py --region "$REGION" --profile audit \
  s3-managed-restore --bucket "$BUCKET" --bucket-owner "$ACCOUNT_ID" \
  --object-key "$OBJECT" --version-id "$VERSION" \
  --bucket-key-arn "$CURRENT_BUCKET_KEY" --object-key-arn "$RETAINED_OBJECT_KEY" \
  --archive-size "$ARCHIVE_SIZE" --archive-sha256 "$ARCHIVE_SHA256" \
  --recovery-role-id "$RECOVERY_ROLE_ID" --antfly "$ANTFLY_BIN" \
  --archive-keyring "$ARCHIVE_KEYRING" --directory-keyring "$RECOVERY_DIRECTORY_KEYRING" \
  --directory-owner "$RECOVERY_DIRECTORY_OWNER" --scratch-dir "$ENCRYPTED_SCRATCH" \
  --managed-options "$HISTORICAL_AUTHORITY" --managed-operator-secret "$OPERATOR_SECRET_FILE" \
  --checks "$RECOVERY_CHECKS"
```

Keep a trusted version 2 checks file with `version`, `tables` (managed
table names), `ordinary_tables` (ordinary named tables, if present), and
`probes`. Include a probe for each managed table. Each probe has `table`,
`key`, `proof_file`, `public_proof_file`, `public_sha256`,
`decrypted_json_sha256`, and `private_columns_sha256`.

Mount two separate files containing short-lived raw proofs issued by the
enrolled authority. Paths can be relative to the checks file.

- By default, `proof_file` authorizes the public read and the expected
  decrypted values. If the issuer restricts this grant to a signed SQL
  or document projection, set `"projected_decrypt": true` on that probe.
  The worker then requires an ordinary read with this proof to return
  `Forbidden` before and after the authorized decrypt read. Omit the
  flag for unrestricted grants.
- `public_proof_file` authorizes the same public projection with no decrypt
  permission. The worker requires a successful public read, denial of an
  explicit decrypt request, and a second successful public read. An expired
  proof, missing row or service failure cannot establish access denial.
  Both grants use the same reader, `get` for documents and `get_columns`
  for relational rows. After the decrypt read, the worker checks both
  grants again on the same handle to detect changes in access or leaked
  private values. After the last probe, it authenticates each table's file
  and field envelopes again and rejects changed dependencies.

For each table using projected grants, include at least one probe that
reveals a private value. A document projection that hides every protected
field can serve as an additional redaction check. For a relational probe,
the public and decrypted JSON digests can match because the private
column digests are verified separately. Pin the SHA-256 of the updated
checks file in the recovery plan.

Version 1 checks remain readable and omit `public_proof_file`. They only
check redaction and authorized reads with the decrypt-capable grant. Pin
the SHA-256 of the version 2 checks file in the recovery plan to require the
separate public access test. Each distinct pair tested on a row contributes one probe.

Provide the expected digests
independently of the downloaded archive. Hash JSON encoded as UTF-8 with
sorted keys, ASCII escaping, and no whitespace between tokens. Set
`private_columns_sha256` to null for a document, or to an object mapping
each expected binary column name to the SHA-256 of its raw bytes. Include
only columns authorized by that probe's proof. Distinct proofs can check
different grants on the same row.

The receipt records the pinned version, recovery identity, archive and
checks digests, managed key dependencies, and the verified probe count.
It omits proof contents and recovered values. A wrong digest, a proof
that lacks decrypt permission, or changes to the recovery credentials
invalidate the drill. Temporary recovery files are removed after each run.

### Auditing portable backup versions before key retirement

Run `s3-retirement` for each versioned S3 prefix dedicated to AFE
archives, including replication destinations. Use a version 1 JSON
inventory that Colony maintains from trusted backup records. Set the
top-level fields `version`, `bucket`, `bucket_owner`, `prefix`, and
`copies`. Use the AWS account ID as a string and a prefix that ends in
`/`. Each entry in `copies` contains the exact `object_key`, immutable
`version_id`, ciphertext `size_bytes`, lowercase hexadecimal `sha256`,
and full SSE-KMS `kms_key_arn`. Include every readable data version,
including versions behind a delete marker. Use an empty `copies` array
only for a scope with no retained data versions. Keep writers, replication,
policy changes, and lifecycle actions that affect the prefix paused while
collecting evidence and until the retirement decision takes effect.
[Amazon S3 version listing](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectVersions.html)

Give the audit identity [`s3:ListBucketMultipartUploads`](https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpuoverview.html)
on the bucket. Incomplete uploads can retain parts outside the version
inventory. Before each version scan, the auditor checks the entire prefix
for [multipart uploads](https://docs.aws.amazon.com/cli/latest/reference/s3api/list-multipart-uploads.html).
A single upload, a truncated response or a denied request leaves retirement
unverified. The auditor never changes uploads. Have the writer resolve
outstanding uploads before freezing the prefix and refreshing the inventory.
Fleet reconciliation requires `pending_multipart_uploads` to be the integer
zero. Regenerate older reports that lack this field.

For application wrapping keys, the local and S3 auditors use the same
target matching as fleet reconciliation. A Cloud KMS reference ending
in `/cryptoKeyVersions/7` blocks retirement of version 7 and its parent
key. It does not block version 8 of that key. If the archive only names
the parent and you select a particular version, the result is
`unverified`. A possible project ID and project number alias also
prevents clearance. Resolve the reference and repeat the audit.
Azure Key Vault URLs also match the parent key and the exact version,
ignoring case and trailing slashes. An unversioned URL cannot clear a
version-specific target. Tenant snapshots record the parent URL in
`key_reference` and the 32 hexadecimal version digits in `key_version`.
Other application IDs and AWS KMS key ARNs match exactly. S3
`required_retiring_keys` lists the matching targets from your request.
Regenerate earlier reports if they omitted a parent key match.

The S3 audit records one entry in `latest_versions` for every listed key,
including keys whose current version is a delete marker. Each entry
contains `object_key`, `version_id` and the boolean `delete_marker`.
Refresh older S3 retirement reports that lack this evidence before
running fleet reconciliation. The inventory schema stays unchanged.

Overlapping prefix audits of a bucket must list the same current and
retained versions for each object in their shared prefix. S3 audits must
agree on the latest version or delete marker and every retained version
behind it. GCS audits must agree on live, noncurrent and soft-deleted
generations, including restore tokens. Distinct versions can use different
keys. If a version appears in only one listing, retirement stays unverified
for every scope covering that object. Refresh the affected inventories and
audits together after a lifecycle change.

An ordinary AFE version can select its own application keyring. For
example, set `"recovery_profile": "previous"` on a historical version
and pass `--keyring-profiles /mount/recovery/keyrings.json` with this
trusted file alongside the mounted keyrings.

```json
{
  "previous": {"keyring": "previous.json"},
  "current": {"keyring": "current.json"}
}
```

Paths resolve relative to the profile file. Each unprofiled ordinary
version uses `--archive-keyring`. A missing named profile stops the
audit before downloads. The auditor pins all selected keyrings before
listing versions. Fleet reconciliation compares the profile name for
each object key and version ID with the approved inventory. The
authenticated archive determines the wrapping key dependency. Profile
names do not identify keys.

Use an Antfly CLI that reports the authenticated `payload_format`. For
an embedded archive containing managed tables, add `"format": "managed_afe"`,
`tables` with all managed table names, `ordinary_tables` with any ordinary
named tables, and `recovery_profile` to that archive's inventory entry.
The profile comes from an independently trusted JSON file passed as
`--managed-recovery-profiles`. Each named profile supplies
`archive_keyring`, `options` and `operator_secret` file paths, absolute
or relative to the profile file. Run the managed audit with a compatible
`antfly_embedded` SDK and native library. Managed and ordinary
profiles use separate registries, even when they share a name.
[Managed archive recovery profiles](backup-preflight.md#check-a-retention-inventory-before-retiring-a-wrapping-key)

The audit profile needs permission to inspect bucket encryption and
versioning and list all versions under the prefix. Run the command in the
isolated recovery workload with encrypted scratch space. Its ambient
role needs permissions to read each exact S3 version and decrypt it with
the historical SSE-KMS and Antfly archive keys. Size encrypted scratch
for the largest downloaded archive and its temporary restored database.
[Amazon S3 versioned object reads](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)

```sh
python3 scripts/verify_aws_storage_encryption.py --region "$REGION" --profile audit \
  s3-retirement --bucket "$BUCKET" --bucket-owner "$ACCOUNT_ID" --prefix "$ARCHIVE_PREFIX" \
  --bucket-key-arn "$CURRENT_KEY_ARN" --inventory "$S3_RETENTION_INVENTORY" \
  --recovery-role-id "$RECOVERY_ROLE_ID" --antfly "$ANTFLY_BIN" \
  --archive-keyring "$ARCHIVE_KEYRING" --scratch-dir "$ENCRYPTED_SCRATCH" \
  --retiring-key "$RETIRED_KEY_ARN" --retiring-archive-cipher aes256-gcm
```

Select the keys, archive ciphers, or both that are under review. Use full
KMS key ARNs and exact Antfly key IDs. The audit and fleet inventory replay
require the bucket default and every retained object's storage key to use
[the bucket's AWS Region](https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingKMSEncryption.html).
For shared or multi-region keys, supply the ARN in that region.
The command compares the inventory
to both S3 version listings and fully authenticates each pinned archive
in between. For managed archives it cold-opens the restored database,
verifies the exact table inventory, and checks the table file and field
wrapping keys and file ciphers alongside the S3 and archive wrappers.
It checks the bucket default key separately and rejects evidence if the
inventory or recovery credentials change during the audit. Exit 0 means
the verified prefix is clear of the selected dependencies, exit 1 means
at least one dependency remains, and exit 2 means that the evidence is
incomplete. Keep the JSON report with the retirement record. Continue
to qualify restoration with `s3-restore` and reconcile the separate
evidence for native repositories, local replicas, EBS snapshots, and
other copies before retiring a key.

### Reconciling Azure Blob copies before key retirement

For a dedicated Azure backup container, use a version 3 or later fleet
plan and pin every audit with `report_sha256`. Enable `require_audit_pins`
except on standalone version 3 plans with `backup_recovery`, which already
require all report digests and omit this flag. Add an `azure_retention` list to the
`retained-backup-keys` scope that audits the downloaded archives. Each
container must appear once across the plan. Include both the application
keys and the Azure storage keys being retired in the fleet targets and
the corresponding local audit. The verifier accepts AFE, managed AFE and
encrypted Lite mirrors.

Each list entry has the following shape. Replace the digest placeholders
with lowercase SHA-256 values for the exact files, relative to the plan.

```json
{
  "account": "fixturestore",
  "container": "archives",
  "audit_principal": "listing-identity",
  "download_principal": "recovery-identity",
  "inventory": "azure.inventory.json",
  "inventory_sha256": "<inventory digest>",
  "report": "azure.report.json",
  "report_sha256": "<report digest>"
}
```

Prepare two independent JSON documents. Both contain integer `version` 1,
the same four identity fields and a `copies` array. Each row records
`name`, `kind` (`version` or `snapshot`), the immutable `revision` string,
boolean `current` and `deleted` flags, positive integer `size_bytes` and
lowercase ciphertext `sha256`. Include superseded and soft-deleted copies.

* In the inventory, add `ref` to each row to select the corresponding
  local archive. The verifier checks its audited size and digest and
  attributes the archive's application keys and ciphers to that revision.
* In the report, add `storage_key` to each row. At the top level include
  `inventory_sha256`, `account_key`, UTC `started_at` and `completed_at`,
  `coverage` equal to `["current", "versions", "snapshots", "deleted"]`,
  and the booleans `complete` and `downloads_verified`. Set these to true
  only after finishing the listing and verifying each pinned download
  under the declared principal. An unreadable retained copy blocks clearance.

Use `platform` for confirmed platform-managed encryption. For customer
keys supply the full lowercase public Azure Key Vault URI including the
32-digit hexadecimal version. A retirement target without a version
matches every observed version of that key. Unknown key versions and
other vault domains cannot establish clearance with this schema.

For a plan with `backup_recovery`, give every revision its own local
`ref`, including identical copies. Use version 2 recovery receipts with
the download principal as `recovery_identity`. Restore each mirror after
both the download report and local audit finish. The dependency manifest
records the same verified `backup_recovery` summary on the revision and
the local copy identified by `mirror_ref`. These entries describe one
restore of the downloaded bytes. A dependency-only audit omits the summary.

This is an offline check of trusted evidence. The operator must enumerate
all containers, authenticate the collector, and supply independent listings
and downloads. The verifier does not contact Azure or infer omitted scopes.

### Reconciling retirement evidence across storage scopes

For upgraded readers, pass `--require-key-descriptors`
to `scripts/verify_retained_backup_keys.py`. Pin `"key_dependency_version": 1`
on each applicable local, S3 or GCS archive scope in a version 3 or later
plan. The pin makes a missing descriptor fail reconciliation. The verifier
also checks any descriptor present without a pin. It compares the wrapping
key and cipher against the flat report, verifies the role and scope, and
checks the member against the independently expected directory owner
or archive stream ID. Ordinary Raft snapshot descriptors cover the
outer envelope. The verifier rejects transfer keys on unrelated artifacts.
QuePaxa snapshot keys belong to the directory that selects the snapshot.
A directory descriptor alone cannot cover a selected snapshot. Its
transfer must also supply the matching envelope for every encrypted
component. For retained Raft cohort snapshots, rotation
captures and selections, the verifier checks every wrapper against its
role and the corresponding member derived from the pinned artifact
identity. For local physical generations and ordinary Raft state, each
wrapper must match the pinned role and path, including repeated roles
from different snapshot cuts. Managed primary evidence includes both the
provider wrapping the file key and the provider wrapping the field key.
The file descriptor binds the inner `scope_cipher` and the page suite
revision. A partial set of descriptors fails even without a version pin.
Keep the payload cipher checks independent.

For embedded managed directories and managed AFE restores, each descriptor
pair includes `file_envelope_sha256` and `field_envelope_sha256`. Regenerate
earlier descriptor reports with the matching SDK and native library.
The verifier compares both digests for the same retained ciphertext across
providers. A directory inspection also checks a retained file envelope
against the signed cutover. A rewrap can change these digests without
changing the file ID.

The descriptor covers the authenticated envelope. A provider key version
can remain unknown for opaque IDs, and protected tables can have additional
field and file keys. Always reconcile the complete inventory, including
provider resources and any multi-key receipts, before retirement.

For fleet key retirement, prepare a trusted JSON plan with `version: 3`, a UTC `not_before` and
`valid_until`, and an explicit `scopes` array. Include every relevant EC2
account and Region, owned backup vault inventory, Compute Engine project,
S3 and GCS prefix, Azure backup container, and local retention inventory. Keep the planned inventory digests independent of
the reports. Collect each required report within the window using audit
commands that emit the audit type, inventory digest and timestamps. Keep
the files in a trusted evidence location. The verifier rechecks the plan,
reports, inventories and any resume checkpoint after computing the decision.
An expired window or a clock reading earlier than the preceding observation
blocks clearance and publication of restart progress.

Each scope has an `id`, `audit`, `scope`, `inventory`, `inventory_sha256`,
`report`, `retiring_keys` and `retiring_archive_ciphers`. Both `inventory`
and `report` are file paths and can be relative to the plan. Preserve the
exact inventory bytes supplied to the auditor, including any final newline.
Compute `inventory_sha256` from those bytes before collecting the report.
Use an empty list for a target category that does
not apply to that scope. Record the key identifiers used by that storage
scope, including exact KMS ARNs and historical Antfly key IDs as applicable.

Set the top-level `fleet_retiring_keys` array to the exact union of all
scopes’ `retiring_keys` and any GCS `retiring_archive_keys`. Include at
least one key unless you select a fleet cipher policy and every scope
checks only ciphers. In that case use `"fleet_retiring_keys": []`.
Use stable, unique IDs across the fleet and the same ID wherever a key is reused. The verifier
checks every listed key against every verified inventory. For example,
a local replica that still references a key selected only in an S3 scope
blocks retirement even if both individual audits were clear.

For fleet-wide cipher retirement, add a top-level array such as
`"fleet_retiring_archive_ciphers": ["aes256-gcm"]` to a version
3 through 9 plan. List each target once. Include every suite selected
by any scope. The only supported target is `aes256-gcm`.
Without this array each scope keeps its own
cipher targets. Leave each scope's selection consistent with its audit.

Inspect `fleet.archive_ciphers` for the status of each suite. The verifier
recomputes coverage from local artifacts, S3 versions and recovered GCS
generations, including scopes that originally checked only keys. Each
matching resource appears once per suite in `dependencies`. Multiple
copies of the same archive each require a disposition. `unresolved`
lists resources with insufficient evidence to exclude a target. A
directory envelope alone can establish a match but cannot clear any
other suite used by runs, WAL segments or indexes. A missing GCS restore
or a soft-deleted generation also prevents clearance. Incomplete evidence
blocks manifest publication and the next rolling restart decision.

A fleet cipher check covers the application resources listed in the
plan. Disk, EBS and AWS Backup key metadata alone cannot establish
application cipher usage. Include the recovered directory inventories
and independent snapshot recovery evidence for those copies.

Version 3 recomputes each inventory digest and checks the report against
the original list of retained resources. A report that omits a copy while
repeating the right digest fails verification. The verifier compares
EBS volume and snapshot keys, AWS Backup vault ownership and recovery
point keys, S3 version metadata and managed table lists, and GCS
generation identities including state and restore token. For local
copies it checks references, formats, digests, destruction dispositions
and recovery profile names. It also checks managed table names,
native primary groups and physical Raft generation descriptors when
applicable. Each retained Raft snapshot, selection, rotation capture and
managed primary must match its inventory identity. The verifier checks
directory artifact positions and envelope digests and reconciles each
index control record with its committed WAL extents and segments. A
missing member makes the scope unverified even if both the report and
the inventory omitted it.

Across local scopes, copies of the same directory envelope must agree
on the owner, authenticated store ID and wrapping key ID. Conflicting
reports make all scopes containing that envelope unverified. Different
envelope digests for one store are expected after rewrapping. For native
primary archives, the verifier compares each inner envelope digest, owner
and wrapping key with other retained copies. The same primary inside two
differently wrapped archives still requires the same historical key.
Inventory
each retained generation separately. Keep the inventories and reports
stable through reconciliation.
The verifier checks their file generations again before publishing the result.

Rewrapping a directory can leave the same encrypted files under different
envelopes. For identical WAL segments, manifest files, controls and index
artifacts, the verifier compares the authenticated store ID, position,
reported cipher evidence and index metadata across inventories. Matching
controls must describe the same committed extents and segments. Keep the
original and replacement envelope dependencies until each copy is retired.
Empty WALs have no authenticated frames to compare and can occur in
unrelated stores.

For identical Raft artifacts, the verifier compares the inventory
identity and the wrapping key assigned to each role and snapshot path.
Reordering the entries is safe. Swapping keys between roles blocks
retirement even when the set of key IDs stays the same. Copies of a
native repository manifest must also agree on each member's path,
content digest and stream ID. Across different manifests and independent
local and S3 copies, identical encrypted blobs must agree on the stream
ID, wrapping key and reported cipher. For managed archives this includes
each table's reported file cipher. The verifier compares the cipher for
each role in a standalone Raft artifact as well.

Version 3 through 9 plans require local and S3 archive reports to include
the authenticated stream ID in `object_id` as 32 lowercase hexadecimal
digits. Rerun audits that predate this field and use the updated reports.
Rewrapping can preserve the stream ID while changing the ciphertext.
Keep both generations in the inventory as long as both are retained.

For Compute Engine, add one `gcp-disk-retirement` scope per project to a
version 3 through 9 plan. Use the
[Compute Engine audit](backup-preflight.md#check-compute-engine-disks-and-snapshots-before-cloud-kms-retirement)
and pin the SHA-256 digest of the exact report bytes as well as the independent
inventory digest. The example shows the shape for a project with one region
in its region listing. Include `global` and **every listed region**, including
regions with zero snapshots. Obtain the expected region list independently
of the audit. Set both policy flags to match the required audit options.

```json
{
  "id": "tenant-a-compute",
  "audit": "gcp-disk-retirement",
  "scope": {
    "project": "tenant-a",
    "require_cmek": true,
    "require_key_versions": true,
    "completed_snapshot_scopes": ["global", "regions/us-west1"]
  },
  "inventory": "compute-inventory.json",
  "inventory_sha256": "<SHA-256 of the inventory bytes>",
  "report": "compute-retirement.json",
  "report_sha256": "<SHA-256 of the report bytes>",
  "retiring_keys": ["projects/123/locations/us/keyRings/r/cryptoKeys/data/cryptoKeyVersions/1"],
  "retiring_archive_ciphers": []
}
```

The verifier checks project-relative paths and immutable disk and snapshot
IDs. It compares each reported key with all Cloud KMS retirement targets,
including keys selected only in other projects or GCS scopes. A possible
project ID versus project number alias blocks clearance. An instant snapshot
or a missing snapshot scope also blocks clearance. This scope only verifies
metadata. In versions 4 through 9, [map each volume](#map-live-and-retained-volumes)
to its recovery evidence. Versions 6 through 9 also require a separate
restore receipt and mounted directory audit for every listed global and
regional snapshot.

For a version 3 through 9 local scope with destroyed copies, include
`destruction_records` relative to the plan and pin the registry digest
independently in `destruction_records_sha256`. The fleet verifier matches
each destroyed copy and its confirmation time against the registry, then
hashes the receipt relative to the registry directory. Before checking
the first scope, it records the identity of each receipt selected by the
pinned inventory and registry. Replacing a receipt during verification
blocks clearance even if its bytes are identical. Keep the registry and
receipts stable until verification finishes. The local auditor still checks that
the copy is physically absent.

Use **version 4** to gate retirement on cold recovery of live directory
stores as well. Keep the version 3 fields and add a top-level
`voter_recovery` object. Its `roster` comes from the authoritative
deployment inventory. Include every affected voter, even when a quorum
alone could serve reads. Use a unique rollout ID for each rotation.
The following fragment shows one voter in a cluster.

```json
{
  "voter_recovery": {
    "path": "operator-recovery.json",
    "sha256": "<SHA-256 of the exact operator report bytes>",
    "retained_directories": {"data-local": ["archived-wal-4", "offline-primary-7"]},
    "roster": [
      {
        "cluster": "tenant-a-incarnation-9",
        "voter": "4",
        "rollout": "rotation-42",
        "scope_id": "data-local",
        "stores": {"primary-4": "table-next", "changes-4": "table-next"}
      }
    ]
  }
}
```

The keys in `stores` are local inventory references. Each must identify
a live `directory_key` under a verified `directory_envelope_roots` path.
The values are expected replacement wrapping key IDs.

For a Raft data WAL, QuePaxa WAL or QuePaxa metadata store, the verifier
compares the node ID in the pinned directory owner with the planned
voter. Use the canonical decimal node ID as `voter`. If the rollout uses
a name such as `store-west`, add `"node_id": 4` to that member of the
trusted roster. Keep the name in the operator receipt. Only the plan can
supply this mapping, and a node ID may appear once per cluster.

The same check covers pending voters before the first restart. List
previous epochs and disk copies as retained. Two live stores cannot
claim the same group, voter and role. Each live group must use one
consensus backend across WAL, projection and table-only inventories.
QuePaxa members of one group must
agree on its incarnation, application and epoch. A voter's WAL and metadata
projection must use the same epoch. For a native QuePaxa catalog voter,
include both `wal` and `metadata/metadata-apply-store` under the same
replica root in the live recovery receipt. A rewrapped disk copy can
preserve the original owner and store IDs. Recover both stores from
one copy and list the other copy separately as retained. Distinct
agent groups may use their own incarnations. Opaque owner labels still
require the exact store ID, envelope digest and key from the audited inventory.

For data voters, pin `data_root_id` on each roster member to the 32 lowercase
hex characters from the approved root identity. The verifier can also
derive the identity from a Raft WAL, apply store or session owner. A
table-only inventory needs the explicit pin. Each root belongs to one
live voter in the cluster. The same rule applies to the native data
directory path across inventories. For example, two Raft or QuePaxa WALs
under one root cannot establish separate voters by reporting different
groups in different scopes. The roster must keep each physical replica's
apply stores, session directory, consensus WALs and group tables together.
When the inventories include a data WAL for a live group on that disk,
keep it in the voter’s scope and include it in the cold recovery receipt.
Listing that directory in a separate retained scope blocks clearance.
For QuePaxa, compare the numeric epochs under the physical group directory.
Older epochs can remain retained. A newer WAL or two candidate WALs at the
highest epoch block clearance until the operator reconciles the placement.
The path alone cannot establish which epoch entered service. Verify
[activation against the catalog](backup-preflight.md#verify-a-quepaxa-handoff)
before issuing the receipt. Separate copies on retired disks remain independent.

For each `group-N/table-db`, include the primary and its `change_journal` envelope.
The verifier derives both owners from the same root ID, group and backend
before authorizing the next restart. Frozen imports and restore staging
directories belong in the retained inventory.

For versions 4 through 9, account for every surviving `directory_key` in
every local inventory exactly once. Include live stores in the roster.
Classify every other envelope in the trusted plan's `retained_directories`
map, keyed by local scope ID. Each value is a nonempty list of inventory
references for historical copies such as archived journals, offline disks
and retained generations. Include scopes containing only retained copies.
Omit the map when every directory envelope is live. Include retained Raft
and QuePaxa WALs and QuePaxa metadata directories under audited roots.
For Raft, cover the voter directory containing both the WAL and its sibling
snapshots. A retained copy still
counts toward key dependencies and must stay listed after rewrap until
its destruction is independently confirmed. A QuePaxa history archive
must be in the retained list even if its wrapping key matches a live
voter's. Include its [sealed history replay evidence](backup-preflight.md#check-a-retention-inventory-before-retiring-a-wrapping-key)
in the local audit.

When a native restore leaves a decoder in `table-db.restore-source-<scope>`,
audit its `directory.key` separately using the archived primary owner
and historical recovery profile. Include the decoder in the retained
directories and its directory in the audit roots. The live table audit
pins the decoder scope and envelope. The fleet audit reconciles that pin
against the independently verified copy. For a sibling `.materializing`
directory, the verifier authenticates `source.spool.key` using the live
primary owner, restore scope and live recovery profile. Include every
required wrapping key in that profile. The resulting `restore_spools`
entries count independently toward retirement. Each entry requires a
version 1 `restore_spool` dependency descriptor. The verifier derives
its member from the pinned primary owner and the 32-byte restore scope.
It checks the envelope digest, wrapping key and AES-256-GCM suite, then
records `restore_spools_sha256` in directory coverage. Fleet replay
recomputes this commitment before publishing the dependency manifest.
Recollect audits that lack descriptors for active spools. A released
directory must have a matching scope tombstone and no remaining key.

Native restores can use several independently wrapped keys for one
restore scope. Each entry in `restore_spools` starts with the 64 lowercase
hex digits of the scope. The transfer key uses the scope alone. A suffix
identifies the other keys where present.

| Suffix | Material protected |
| --- | --- |
| `.legacy-manifest` | Locally verified identity of a legacy native manifest |
| `.store`, `.change-journal` | Logical input files and their download progress |
| `.vectors-working`, `.vectors-staged`, `.vectors` | Vector files in the working tree, staged decoder and published decoder |

Logical inputs can exist without a transfer key at the work root. A
published vector tree can share files with the working tree. Keep both
locations in the audit while they exist, even when the key digests match.
The verifier passes the original scope to Antfly for every key. Resume
the restore to authenticate the staged data before approving a restart.

The verifier rejects missing, duplicate, unknown or overlapping classifications.
It checks root coverage even in scopes without live voters. A successful
`fleet.voter_recovery` reports the number of recovered live stores in
`store_count` and the number of retained envelopes in
`retained_directory_count`. Check each key's dependency list separately.

After the local audit, the operator must cold-start each affected voter
with the replacement keys, check a direct local read, and verify quorum
health before advancing. Collect a trusted JSON report with
`version: 1` and a `voters` array. Each entry repeats the planned
`cluster`, `voter`, `rollout` and `scope_id` strings and supplies these fields.

| Field | Required evidence |
| --- | --- |
| `inventory_sha256` | Digest of the audited inventory for this scope |
| `recovered_at` | UTC time in `YYYY-MM-DDTHH:MM:SSZ` format, at or after audit completion and within the plan window |
| `cold_reopen`, `local_read`, `quorum_healthy` | All three must be JSON `true` |
| `stores` | Map from each planned reference to an object with `store_id`, `envelope_sha256` and `wrapping_key_id` from the recovered envelope |

Pin the operator report digest independently in the trusted plan. The
report path is relative to the plan. Inspect `fleet.voter_recovery` for
the recovery verdict. Missing voters, duplicate store identities or
mismatched keys make the result unverified. A retained dependency still
blocks retirement after every voter recovers. The verifier relies on
the operator for actual recovery and the plan owner for correct classification.
It cannot discover an entire storage location omitted from the trusted
scope plan and all inventories.

For a rolling rotation, include `rolling` under `voter_recovery` in the
trusted plan (version 4 or later). Pin the digest of the authoritative
membership export and the restart order for each cluster. List every
consensus group with the quorum required to serve traffic throughout
the restart. Each quorum must exceed half the group's voters and remain
achievable with one voter offline. Use one rollout ID per cluster.

```json
{
  "rolling": {
    "tenant-a-incarnation-9": {
      "membership_format": "catalog-placements-v1",
      "placement": {
        "backend": "quepaxa",
        "generations": {
          "9223372036854775809": {"4": 0, "5": 0, "6": 2},
          "7": {"4": 0, "5": 1, "6": 0}
        }
      },
      "membership_sha256": "64a99e10d5578a593e1e7abe7b383ee36adca22eaa999039986d2ad74d54ec8b",
      "order": ["4", "5", "6"],
      "initial_processes": {"4": "old-4", "5": "old-5", "6": "old-6"},
      "keyrings": {
        "4": ["table-next", "wal-4-next"],
        "5": ["table-next", "wal-5-next"],
        "6": ["table-next", "wal-6-next"]
      },
      "groups": {
        "9223372036854775809": {"voters": ["4", "5", "6"], "quorum": 2},
        "7": {"voters": ["4", "5", "6"], "quorum": 2}
      }
    }
  }
}
```

For a placement-aware Raft or QuePaxa rollout use `catalog-placements-v1`.
Pin each voter's relocation generation separately for every group, including
zero. The [placement digest](../../scripts/recovery/replica_roster.py) is
SHA-256 of the JSON array
`["catalog-placements-v1", cluster_incarnation, groups, placement]`.
The backend must agree with the independently audited directory owners.
An unplanned generation change requires a fresh plan even if the voter IDs
stayed the same. Start with a stable configuration. Pin every planned
transition before the first restart.

For a group-only export use `catalog-groups-v1` and
omit `placement`. This digest covers only `[cluster_incarnation, groups]`.
It cannot identify a replacement that reuses the same voter ID.

In both formats, pin the catalog's `status.metadata_incarnation` as the
cluster key in the rolling plan. Use this key as `cluster_incarnation`.
The live catalog adapter requires that exact identity from every metadata
replica in each sample, even when the voter IDs and generations agree.
A missing or different identity stops the check. Collect a fresh sample
after a missing voter report. Sort object keys, preserve
array order, escape non-ASCII characters and omit whitespace. The
[canonical encoder](../../scripts/recovery/evidence.py) implements both
formats. The verifier checks the initial group map and every planned
transition against its own digest before the first restart. Use decimal
group IDs as keys. For each group, the union of its voters across all
stages, including outgoing voters, must match the audited live directory
owners. A store shared across groups, such as a session store, cannot
establish a group assignment. Obtain the roster independently
from the cluster. For an
external membership export with an independently pinned digest, omit
`membership_format`. Unknown formats are rejected.

For stable Raft and QuePaxa groups where node, store and voter IDs coincide, collect a
fresh snapshot from every expected metadata endpoint before and after
each restart and again after the final local reads. Check the endpoint
roster independently. Pass the snapshots, backend, approved group map
and cluster identity to
[`stable_catalog_sample`](../../scripts/recovery/replica_roster.py).
It requires serving placements with the exact voting peers and no learners.
Each voter's report must match its placement generation and voter-set
fingerprint. All catalogs must agree on each generation. The check also
requires Raft apply progress or a QuePaxa public voter report without
Raft state. The result contains the observed placement and compact voter
reports, keyed by decimal group ID and voter ID. When metadata replicas
observe different applied positions for a voter, the adapter keeps the
report with the lowest applied index.

For `catalog-placements-v1`, compute `placement_digest` from the observed
placement and compare it with the trusted plan at each boundary. Keep the
reports from the same observation in the following fields.

| Boundary | Evidence |
|---|---|
| Before stopping a voter | Return `membership_sha256` and `placement_reports` with the process, readiness and keyring sample from the `observe` callback to `require_restart_ready`. Copy the approved reports to `restart.placement_before`. |
| While a voter is stopped | Save reports from exactly the voters in `required_placement_survivors` for each group in `restart.placement_during`. |
| After recovery | Collect a fresh sample and save its reports in `restart.placement_after`. |
| After final local reads | Save a fresh sample in `final[cluster].placement_reports`. |

Pass `prior_evidence` to `require_restart_ready`. Use `None` for the first
restart, the exact previous voter receipt for an unchanged configuration,
or the approved pending transition object or array at a handoff. The gate
checks the checkpoint digest and compares the live sample with the last
verified applied positions. Keep the previous receipt intact until the
next checkpoint is durable. Reports are required even if membership and
keyring digests have stayed constant. During a joint stage, use the direct
`committed_placements` report format below for all groups, including the
outgoing voters, at each restart boundary. See [Raft handoff
verification](backup-preflight.md#verify-a-raft-handoff) for collection
during joint consensus.

For stable Raft and QuePaxa groups, call `stable_catalog_sample` with
the numeric `offline` ID during the outage. This excludes that store’s
cached heartbeat while checking every placement intent and the full voter
fingerprint. If the stopped process has no voting assignments in this
stage, collect the full sample. Always collect the full sample before
stopping the voter and after it returns.

The gate recomputes the survivor roster from the approved plan before
admitting a restart. For each affected Raft group, record the highest
applied index before the stop. During the outage, a quorum of voters in
`ready_during` must each reach that index. Check both majorities separately
during joint consensus. The returning voter must then reach the highest
index observed on **any** survivor in each of its groups.

For QuePaxa data groups in `catalog-placements-v1`, collect settled
`quepaxa-applied.v1` checkpoints alongside placement reports. Call
`RestartFiles.data_checkpoints(cluster, key_index, members)` with the
approved stage’s `placement.generations` as `members`. During the outage
pass the decimal voter **string** as `offline`. The result maps voter IDs
to group IDs to lowercase hex of the complete checkpoint. The collector
uses the WAL generation selected by the audited inventory.

Keep the entire verified restart step in trusted operator storage.
For mounted QuePaxa recovery this includes `mounted_data_checkpoints`
and `mounted_data_prefixes`. The latter maps each affected group to
sorted pairs of log index and prefix hash. For example, if one voter
moves from 41 to 42 while another remains at 40, the verifier keeps the
prefix at 41 until a current checkpoint covers it or every voter has
passed it. A later sample at 41 must match even after multiple resumes.
When no intermediate prefixes are needed, keep the empty object.

The pre-stop gate reads the mounted checkpoints after the live roster
observation. If the callback includes `data_checkpoints`, the gate also
checks that the mounted positions have reached those observations and
agree at matching indexes. Save the gate's returned `data_checkpoints`
under `restart.data_checkpoints.before`. Collect `.during` and `.after`
with `RestartFiles.data_checkpoints` and collect
`final[cluster].data_checkpoints` after the final reads. At a handoff,
also pass the previous voter receipt as `prior_data_receipt` to
`require_restart_ready` alongside the approved transition in `prior_evidence`.

Every survivor must reach the highest pre-stop index and the returning
voter must reach the highest outage index. When membership changes, every
voter in the next configuration must reach the prior group cut. Idle groups
can retain the same index. The verifier compares checksums, application
identities and observed prefixes against the audited snapshot and WAL
cuts. Cold reopen still needs to authenticate the checkpoint against the
log. Retain independent readiness, local read and recovery evidence for
both engines.

If `VoterReportsPending` indicates a missing report, discard the sample
and collect fresh snapshots from all endpoints within the operation deadline. Never combine partial
samples. Other validation errors stop the rollout. The adapter rejects pending changes
and joint consensus. A joint handoff requires independent observations
of both committed configurations. A placement intent or a single joint
status flag cannot establish the outgoing membership.

When the pinned membership export records a group in joint consensus,
put its incoming voters at the top level of that group and include the
outgoing configuration in the same record. For example, a replacement
of voter 4 by voter 7 uses this group.

```json
{
  "7": {
    "voters": ["5", "6", "7"],
    "quorum": 2,
    "outgoing": {"voters": ["4", "5", "6"], "quorum": 2}
  }
}
```

Include all four voters in the roster, order and keyring inventory. Each
restart must maintain both majorities continuously. The next restart
checkpoint includes both configurations under `joint_groups`. By default,
any membership change requires a fresh plan and new evidence.

For a planned reassignment among **already audited voters**, pin
`initial_processes`, `keyrings` and `membership_transitions` in the
cluster plan. Finish auditing every voter before the first restart.
Keep all stores and voters in scope throughout. Each stage must cover
exactly the audited fleet. Changes to physical stores, keys, the group
list or the fleet roster require a new plan and audits.

For a single shard moving from voters 4, 5, 6 to 5, 6, 7, provision
and audit all four replicas before starting.
Add `"nonvoting": ["7"]` alongside the initial `groups`. Omit `nonvoting`
in the joint stage, then add `"nonvoting": ["4"]` alongside the final
`groups`. Each list must exactly cover replicas absent from every incoming
and outgoing voter set at that stage. Omit the field when the set is empty.
Every replica must vote at some stage. The verifier still requires readiness,
process continuity, local reads and key evidence for nonvoting replicas.
They contribute no votes. A missing disk cannot use this classification.

Start with stable groups. Each entry in `membership_transitions` contains
`after_restarts`, a distinct `membership_sha256` and the entire new
`groups` map. Pin the joint configuration above after the first restart
and the incoming configuration without `outgoing` after the second.
Use counts between 1 and the voter count minus one. Increase the count
for each change, with one exception. When joint consensus begins and
ends between two restarts, use the same count for the matching joint and
stable entries. Change only one group at a time. Finish its transition
before starting another. The verifier checks the full sequence before
the first restart.

For `catalog-placements-v1`, include the full `placement` map in
each stage and compute its digest with that stage's groups. During joint
consensus include everyone in either voter set, exactly once per group.
Continuing voters retain their generation. A departing voter whose
generation was zero may receive its first generation when draining.
A returning voter must have a higher generation than its last placement
in this group. All stages use the same backend. A restart cannot proceed
if a future placement fails validation.

At a `membership_transition` checkpoint, confirm the prior and target
exports against the plan and wait for the target configuration to commit.
Before restarting the next voter, collect fresh readiness and local reads
on **every** voter, including any voter leaving the group. Put the following
transition object in the rolling report under `pending_transitions[cluster]`.
Include the required `live_inputs` map described below. Keep the completed
voter prefix unchanged, pin the new report digest and run
`--rotation-progress --resume-from` with the last checkpoint. Save the
result using `--checkpoint-out`.

```json
{
  "pending_transitions": {
    "cluster-1": {
      "from_membership_sha256": "<previous export digest>",
      "membership_sha256": "<target export digest>",
      "verified_at": "2026-12-14T13:12:00Z",
      "ready": ["4", "5", "6", "7"],
      "local_reads": ["4", "5", "6", "7"],
      "processes": {"4": "new-4", "5": "old-5", "6": "old-6", "7": "old-7"},
      "live_inputs": {"<voter>": "<stores and available keys for each voter>"}
    }
  }
}
```

For placement-aware plans add `committed_placements` to each transition
object above. Collect each voter's committed view independently. Index
reports by group ID and voter ID. For the joint group above, a complete
field could look like this.

```json
{
  "committed_placements": {
    "7": {
      "4": {"backend":"raft","membership_index":51,"applied_index":51,"generation":9,"voters":["5","6","7"],"outgoing":["4","5","6"]},
      "5": {"backend":"raft","membership_index":51,"applied_index":52,"generation":0,"voters":["5","6","7"],"outgoing":["4","5","6"]},
      "6": {"backend":"raft","membership_index":51,"applied_index":53,"generation":2,"voters":["5","6","7"],"outgoing":["4","5","6"]},
      "7": {"backend":"raft","membership_index":51,"applied_index":54,"generation":10,"voters":["5","6","7"],"outgoing":["4","5","6"]}
    }
  }
}
```

For Raft, use the [direct placement verifier](backup-preflight.md#verify-a-raft-handoff).
Keep both log indexes and the ordered voter lists in the receipt. Each
group must agree on one configuration entry. A new configuration must
follow the highest applied position observed for that group, including
the outgoing-only voters. In this example the exit must be at index 55
or later. For an unchanged entry each voter's applied position can stay
the same or increase. Positions are independent across groups. QuePaxa
uses its own epoch evidence and omits the Raft log indexes.

For the following stable stage omit voter 4 from this group's reports
and use `"outgoing":[]` on voters 5, 6 and 7. Keep voter 4 in the live
store checks. Include unchanged groups at every stage. A reporter must
observe both configurations while the joint stage is committed. Never
populate these reports from the planned membership. If the operator
cannot observe both configurations, stop and collect a new stable audit.

If the checkpoint includes `joint_membership_sha256`, submit an ordered
array of two such objects for that cluster. The first must describe the
original to joint change. The second must link the same joint digest to
the stable incoming configuration. Each requires its own reads, readiness,
process map and live inventory. Handoff times may use one to six fractional
UTC digits, for example `2026-12-14T13:12:00.100001Z`, and must strictly
increase. If the joint stage was missed, a stable observation alone cannot
establish this handoff. Stop and audit the new roster under a fresh plan.

Proceed only when the new checkpoint returns `before_restart` for the
expected voter. Check the live roster again just before stopping it.
Move the exact approved object or array into that voter's `restart.transition`
receipt. Remove the cluster from `pending_transitions` and omit the map
when empty. Resume from the approved checkpoint. Resuming across a
handoff without its preflight or replacing the approved object fails.
Each cluster's `transition_sha256` map links the voter ID to the canonical
digest of its handoff. The same digest appears on that voter's live stores
in the final dependency manifest. A paired handoff uses one digest for the
ordered array. For separate handoffs, repeat for the return to stable membership.

The handoff time must fall strictly between the preceding recovery and
the next restart. The processes must match all verified successors and
the initial identities of pending voters. Use the target digest in the
restart itself and subsequent receipts until the next planned change.
The operator verifies consensus commits. The offline verifier checks
the supplied evidence and cannot initiate or observe a live change.

Use operator report version 2 with this plan. Keep the version 1 voter
fields and add a `restart` object to each voter. This excerpt shows the
rejoin confirmations and common restart fields for voter 4. Include the
placement and checkpoint evidence required by the selected backend.

```json
{
  "cold_reopen": true,
  "local_read": true,
  "quorum_healthy": true,
  "restart": {
    "membership_sha256": "<same membership digest>",
    "started_at": "2026-12-14T13:10:00Z",
    "before_process": "old-4",
    "after_process": "new-4",
    "processes_before_sha256": "a0060b1404a49c1b393e0f81d73cdb2d64de62fd521c821657b25dd1d8fc0dce",
    "processes_after_sha256": "4f43fdebf4abe80c08d8cf1d046e61d2bb668bcfa945ffc55bd4a948ef8b1529",
    "ready_before": ["4", "5", "6"],
    "ready_during": ["5", "6"],
    "ready_after": ["4", "5", "6"],
    "available_keys": ["table-next", "wal-4-next"]
  }
}
```

Each cluster requires a `keyrings` map beside `groups`. Use every voter ID
exactly once.
Before recommending the first restart, the verifier checks every pinned
ring for all required store keys and rejects retiring or unresolved keys.
The next step lists the exact `expected_available_keys`. Each restart
receipt must report that set, including any approved shared keys.

Each cluster must also pin `initial_processes` beside `groups`.
Map every voter ID to its unique running instance before the first
restart. For example, use a Kubernetes pod UID together with the
container ID. Use a fresh identity even when a container restarts in
the same pod. A host-local PID alone can repeat across machines.

Each restart receipt must include `before_process` and
`after_process` inside `restart`. Compare the running identity with the
checkpoint's `expected_before_process` before stopping that voter.
Check the entire live roster against `expected_processes` before each
stop and again before final reads. Stop the rollout if any peer changed.
The successor must differ from every initial process and every earlier
successor in the cluster.

For a `before_restart` decision, call
[`require_restart_ready`](../../scripts/recovery/rolling.py) with the verified
cluster step, its approved rolling plan and an `observe` callback. The
gate hashes the mounted restart files before invoking the callback.
Read the current roster on **both** calls and return a dictionary with
`membership_sha256`, `processes`, `ready` and `keyrings`. Include the complete
ready set and all available key IDs on each voter, including peers that
have already restarted. The gate rechecks file generations after the
observation and returns the checked sample for the restart receipt.
Stop the voter immediately after this check. A delayed restart needs a
fresh check.

Pass a `check_current` callback when the rollout has an approval deadline
or can be cancelled. Raise an exception when the approval expires, the plan
changes or the operator cancels. The gate calls it before hashing files,
before sampling the live cluster, after each quorum observation and after
checking file generations. It rechecks those generations after the last
callback. On interruption, leave the voter running and retry from the
verified checkpoint with a fresh observation. Serialize the stop with the
operator's approval and cancellation handling so a withdrawn decision
cannot be used after the gate returns.

Pass the entire `voter_key_index` from
the same verified checkpoint, including dependencies on other clusters.
The step's `restart_inputs_sha256` binds the cluster name, approved rolling
plan for that cluster and canonical digest of the index. The verifier
reconstructs this field on resume. A missing or changed binding requires
fresh verification before stopping a voter. The digest checks consistency.
Keep the checkpoint in trusted operator storage.

Before scanning mounted files or sampling the cluster, the gate rebuilds
the next voter's exact required key list from the index. This includes
retained directories, snapshot packages and restore spools. Each package
or spool must link to its parent envelope and cannot stand in for a live
store. Every voter in the cluster, including those already restarted, needs
a live store and an approved ring covering all its dependencies. The step's
scope and available keys must match the selected voter. The live sample
must then match every approved ring exactly.
A `membership_transition` decision requires its own handoff checks before
a restart.

Read the complete voter-to-process map just before stopping the voter
and again after it recovers. Hash each observed map with the
[canonical JSON encoder](../../scripts/recovery/evidence.py) and record
the two digests in `processes_before_sha256` and `processes_after_sha256`.
The example uses the three initial identities above and changes only
voter 4. Include pending voters and voters that have already restarted.
Stop if any other process changed, even if that peer is ready again.

During the final reads, collect a fresh
`processes` map in the cluster's `final` entry. It must match the
successors exactly. If any voter restarted again, collect new evidence.
The dependency manifest records the process pair for each live store.

Collect `live_inputs` with each transition and the final local reads. The
checkpoint lists every required voter under `required_live_inputs`.
For each voter, reopen the live envelopes and read the available key
identifiers again. Use the same store references and receipt fields as
the cold reopen. Include all pending and departing voters. For example,
a voter with one store contributes this entry to the map.

```json
{
  "4": {
    "available_keys": ["table-next", "wal-4-next"],
    "stores": {
      "primary-4": {
        "store_id": "<verified store ID>",
        "envelope_sha256": "<verified envelope digest>",
        "wrapping_key_id": "table-next"
      }
    }
  }
}
```

The verifier compares each observation with the independent directory
audit and approved keyring. Do not copy earlier receipts into this map.
If a store generation or keyring changes, stop and review the inventory
before starting a new plan. The offline verifier cannot independently
observe the time at which an operator opened a live file.

Record all available key identifiers, including Cloud KMS versions.
Every planned replacement key must be available and every retiring
key absent. Start after the corresponding audit completes. Record only
voters continuously ready throughout the outage in `ready_during`.
Stop if membership changes during a restart or any group loses quorum.
Verify all voters are ready before and after each restart. Complete
`required_rejoin_checks` only after the successor cold-starts, catches up,
serves a direct local read and passes the quorum check. If interrupted,
match the live process map to the last confirmed receipt or approved
handoff before stopping another voter. If a completed voter restarted
again, stop and re-audit under a fresh plan. The next restart must begin
strictly later than the preceding `recovered_at` in that cluster.

After the last recovery, test a direct read on each voter again. Add a
top-level `final` map to the report keyed by cluster. Each value must
include the matching `membership_sha256` and `rollout`, a later UTC
`verified_at`, the full voter ID lists `ready` and `local_reads`, and the
fresh `processes` and `live_inputs` maps described above.
Check `fleet.voter_recovery.rolling` for cluster and group counts. The
verifier checks operator evidence. The operator performs the restarts
and health checks. Verification never changes or destroys keys.

#### Resuming rolling recovery checks

After rewrapping and auditing **all** planned voter stores, use
`--rotation-progress` to verify the recovery sequence one restart at a time.
The verifier reads evidence offline. The operator owns live membership
and readiness checks, restart scheduling, durable checkpoints and cancellation.

Pass `--expect-plan-sha256 "$APPROVED_PLAN_SHA256"` to pin the exact plan
bytes approved for this invocation. Read the digest from the approval record,
keep it with the job and reuse it on retries. Computing it again from the
current mount would allow a replacement plan. When the voter report
advances, approve the updated plan digest before extending the checkpoint.

The verifier checks the plan between scopes and recovery jobs and during
checkpoint publication. An operator calling `reconcile` in Python can also
pass `check_current` to raise on cancellation or lease expiry. The verifier
rechecks the evidence after that callback at each publication barrier.
An interruption can leave a published file without an acknowledgement.
Keep the previous checkpoint and use the retry procedure below. The
operator must still serialize restarts and retirement with cancellation.

The first restart must follow the last voter audit across the whole plan,
including clusters whose rollout has yet to start. This applies to fixed
membership and membership changes. Even the initial checkpoint requires
a current audit for every planned voter.

Before reading the first audit, the verifier records the file identities
of the approved reports, inventories, restore receipts and resume checkpoint.
A missing input stays unavailable for that invocation. Replacing a file
with identical bytes during reconciliation also invalidates its evidence.
Finish mounting all inputs before starting the verifier.

The verifier derives the required recovery reports from the audited
inventory before approving a rolling checkpoint or final retirement.
An older plan that omits a required report returns exit 2. Update the
plan before starting the rollout. Changing it during a rollout requires
a fresh checkpoint sequence.

| Audited copies | Required report |
|---|---|
| Local backups, tenant snapshot chains, S3 versions or GCS generations including soft-deleted generations | `backup_recovery` in version 5 or later |
| Compute Engine snapshots, EBS snapshots or AWS Backup recovery points | `snapshot_recovery` in version 6 or later |
| Local artifact roots or Pgwire spools | `artifact_recovery` in version 4 or later, mandatory from version 7 |

For each tenant chain in `tenant_backups`, restore the base and its
optional increment together. In the version 2 report, use the local
inventory digest, the chain reference as `source.ref` and the pinned
SDK inventory digest as `sha256`.

Before the drill, pin `backup_recovery.tenant_probes[scope_id][ref]` in
the trusted plan. Include `voters` (all destination data and metadata
process names), `row_count` and `rows_sha256`. Compute the expected result
from the source at the terminal cursor, using a fixed projection and
unique sort order. Use `recovery.tenant_restore.row_summary(rows)` on
both sides. It hashes each compact, sorted-key, ASCII JSON row with
SHA-256, then hashes the concatenated binary digests in order. For an
empty table use the SHA-256 of zero bytes. An increment can delete rows,
so its final count must be measured independently. Use one result row
per document. The verifier rejects counts that differ from the base by
more than 128 documents per log entry, including any difference when
the segment ends at the base cursor.

Add `tenant_restore` to each tenant receipt. Its `members` maps `base`
and, when present, `segment` to their file SHA-256 digests. Set
`end_after` to the applied terminal cursor. Collect `before` and `after`
with `recovery.tenant_restore.observe_rows(processes, read)` on either
side of a full destination restart. Each observation includes the two
row summary fields and a `processes` map from voter name to unique process
incarnation ID. Use IDs that cannot repeat across hosts or restarts.
The operator must independently verify the destination identity and
collect these observations from live processes. The fleet manifest
publishes only counts from this evidence.

For a standalone encrypted snapshot, call the Go SDK's
`RestoreTenantSnapshotWithAdmission` with the approved ciphertext SHA-256.
It returns a confirmed row count, a `*TenantRestoreAdmission` and an error.
On success, pass the JSON encoding of the admission to the controller.
The SDK takes the digest and source cursor from its final authenticated
pass. A partial restore returns a nil admission. Retry with the identical
file and pin. A rekeyed or merged file has its own digest and qualifies
only that standalone copy. A retained base and increment still require
their own recovery evidence.

For an incremental drill, use `PrepareTenantSnapshotRestore` with the two
approved ciphertext pins, independent input keys and a separate output
key. Publish the encrypted output durably and record the merge handle's
`OutputSHA256()` in the trusted plan before contacting the destination.
Call the handle's `Restore` with the immutable merged file and its key.
A successful admission identifies both original members and the terminal
source cursor. After interruption, retry with the same ciphertext.

If the controller process restarts, use `ReopenTenantSnapshotRestore`
with all three keys and pins. It authenticates the saved output, replays
the original chain through encrypted scratch, and compares the ordered
rows and metadata before returning a new handle. Keep the inputs available
until this step and the drill are complete. Regenerating a merge produces
a different ciphertext digest and cannot resume the existing checkpoint.

The trusted recovery controller can issue the complete row with
`recovery.tenant_backups.drill`. Supply the original JSON pin, its plan
directory and trusted callbacks. The restore callback must apply the
pinned inputs and return the actual `members` and `end_after`. The read
callback must return all ordered rows. The restart callback must block
until the isolated destination has reopened with its recovery keys.
A failed check raises an exception and returns no receipt.

```python
from recovery import tenant_backups

receipt = tenant_backups.drill(
    scope_id=scope_id,
    inventory_sha256=local_inventory_digest,
    base=plan_path.parent,
    pin=tenant_pin,
    expected=plan["backup_recovery"]["tenant_probes"][scope_id][tenant_pin["ref"]],
    restore=restore_pinned_chain,
    processes=destination_process_ids,
    read=ordered_destination_rows,
    restart=restart_destination,
)
report["copies"].append(receipt)
```

For an offline archive drill, also pass `archive_offline`, a factory for
a trusted context manager that detaches the archive volume on entry and
remounts it on exit. The controller requires the base and any increment
to be inaccessible before and after restart and after readback. It then
rehashes the inventory and all members against the original pins before
issuing a receipt. The adapter must check the actual mount identity and
restore access on failure. Without this option the original files must
remain unchanged throughout the drill.

Include this report even when the local audit lists only directory keys. A verified empty tenant root,
confirmed local destructions and empty cloud prefixes require no backup
drill. Live volumes need a voter recovery check for each store. A detached
volume needs its own restore and cold read. The verifier
checks only the scopes in the trusted inventory. Reconcile that inventory
with the deployment before approving it.

Start the version 2 voter report with `{"version":2,"voters":[],"final":{}}`.
Pin its digest under `voter_recovery.sha256` in the trusted plan. All other
evidence required by that plan version must already be present. On each
update append completed voter receipts, then add each final cluster record
after verifying all of its local reads. Refresh only the voter report digest
in the plan through the trusted approval process.

```sh
python3 scripts/verify_key_retirement_evidence.py --rotation-progress --checkpoint-out first.json "$PLAN"
python3 scripts/verify_key_retirement_evidence.py --rotation-progress --resume-from first.json --checkpoint-out next.json "$PLAN"
```

**Exit 3** with status `rotation_progress` means the submitted evidence is
consistent so far. Store each successful JSON result in trusted operator
storage and pass the latest one to the next invocation. Use distinct files
for input and output. Exit 2 means stop and investigate. Keep the previous
checkpoint on failure. A progress report never authorizes key removal.

Use `--checkpoint-out` in a trusted operator directory that supports
directory sync and atomic exclusive rename. The verifier uses Linux
`renameat2(RENAME_NOREPLACE)` or macOS `renameatx_np(RENAME_EXCL)`.
If the runtime or filesystem lacks this operation, publication fails.
The verifier syncs a private staging file, renames it without replacing
any existing file and syncs the directory. Even if the worker exits
immediately after the rename, the checkpoint has only one name.
Before acknowledging publication it verifies
the private file contents and confirms that the requested path still names
the same file, even if the containing directory moved during sync.
The verifier rechecks the evidence window, plan, inventories, reports,
mounted files and any resume input before publishing a new checkpoint and
after directory sync, including on retry. If a check fails after rename,
the file may exist but exit 2 withholds the next restart decision.
The JSON on stdout remains available.
If the process is interrupted or the final sync fails, the new name may
already exist. Continue from the last acknowledged checkpoint. Choose
a fresh output name or repeat the same command with `--retry-checkpoint`.
A retry checks the plan and current evidence again. It accepts an existing
output only if it is a private, single-link file owned by the operator
and its bytes match the recomputed progress exactly. It syncs the file
and directory again and checks that the file did not change. A mismatch
leaves the existing file untouched. The output must always be distinct
from the resume input. Only accept a checkpoint after exit 3. Operators
using a separate durable store can omit the flag and persist stdout
after checking the exit status.

Version 3 progress checkpoints include `voter_key_index`. Look up a
successor wrapping key ID to see every live voter store that needs it.
Each entry identifies the cluster, voter, inventory scope, copy reference,
store ID and envelope digest. Resolve its zero-based `restart_index` in
`clusters[cluster]`. If the index is below the length of `completed`, the
matching `receipt_sha256` entry identifies the verified restart. Otherwise
that voter is pending. The verifier rechecks the entire index on resume.

**Regenerating an in-progress checkpoint from an earlier PR build.** Pause
restarts. Keep the last acknowledged checkpoint, its approved plan and
the exact pinned voter report. Reverify that same report into a new file
without passing the old checkpoint to `--resume-from`.

```sh
python3 scripts/verify_key_retirement_evidence.py --rotation-progress --checkpoint-out "$REBUILT_CHECKPOINT" "$PLAN"
```

Require exit 3. Compare the result with the trusted checkpoint. Only the
new `required_rejoin_checks` on `before_restart` and `required_local_reads`
on `final_local_reads` may differ. Preserve every receipt, handoff, process
identity and mounted QuePaxa checkpoint and prefix. If evidence is missing,
has changed or fails verification, stop for a fresh audit and approved
plan. Never fill in missing confirmations by editing a receipt. After a
match, use the rebuilt checkpoint for the next `--resume-from`.

Use `retirement_blockers.keys` to locate copies that still depend on
each retiring key across scopes and `retirement_blockers.archive_ciphers`
to locate uses of the fleet cipher targets, or each scope’s selection
when the plan omits fleet cipher targets. Each list names
the audit scope and retained resource, including the version or generation
for a cloud object. The verifier rechecks these lists on resume and at
final verification. Even empty lists give no retirement approval during
rotation. Use the full dependency manifest for all live and retained keys.

Each cluster advances independently in its pinned order.

| `next_check` | Operator action |
|---|---|
| `before_restart` | Reconcile any interrupted work on the indicated voter. Confirm current membership, readiness, successor keys and per-group quorum before starting or resuming the restart. |
| `membership_transition` | Submit the pending handoff and all voter reads. Wait for a verified `before_restart` checkpoint. |
| `final_local_reads` | Verify readiness and live inputs on every voter. Read directly from each voter in `required_local_reads`, then pin the final record. |
| `verify_retirement` | When every cluster reaches this stage, run full verification with the completed checkpoint. |

The verifier checks the entire voter roster, including pending stores.
It rejects gaps, lost quorums, overlapping restarts, changed receipts
and rollback of a final record. The `rotation_sha256` binds the stable
plan and scope audit digests. A changed plan or audit requires a new
review. The checkpoint hashes cannot authenticate an untrusted checkpoint
or establish which checkpoint is latest.

```sh
python3 scripts/verify_key_retirement_evidence.py --resume-from "$COMPLETED_CHECKPOINT" --dependency-manifest "$PLAN"
```

Without `--rotation-progress`, the verifier checks every required recovery
and demands an exact match to the supplied completed checkpoint.
A retained dependency can persist throughout the restart sequence.
Only the full check can return `verified_clear` (exit 0). A remaining
dependency returns exit 1, and unverified evidence returns exit 2.

For inventory and voter plans in version 3 and later, set
`require_audit_pins` to `true` at the top level to require `report_sha256`
on every scope across providers. This pins the exact audit bytes independently
of `inventory_sha256`. A changed report blocks verification even when
the inventory is unchanged. Compute Engine disk scopes and standalone
archive recovery require the audit pin. Omit the flag on standalone
archive plans, which already require all pins.

#### Verifying retained backup recovery

Use **version 5** when retiring keys for a fleet with live directory
stores and retained local, S3 or GCS archives. Keep all version 4
fields, including the voter recovery report.

For a separate decision about retained archives alone, use **version 3**
with `backup_recovery`. Pin the exact audit file digest as `report_sha256`
on each scope alongside its inventory digest. Include only local backup
formats, S3 versions or GCS generations. Supply `archive_recoveries`
for every S3 version and GCS generation. Use an empty `directory_envelope_roots` list on
local scopes. This plan checks the listed archives only. If a key also
protects live voters or snapshots, include those scopes and their recovery
reports in a version 5 or later plan before retiring the key.

For either choice, add this top-level field to the trusted plan.

```json
{
  "backup_recovery": {
    "path": "backup-recovery.json",
    "sha256": "<SHA-256 of the exact recovery report bytes>",
    "recovery_identity": "tenant-a-recovery"
  }
}
```

After the corresponding inventory audit, restore each retained backup
into an isolated target using the designated recovery identity. Restart
the target from its restored storage and read known data. Record success
only after checking the data against an independent expectation. Pin the
completed report separately from the voter report. Its path is relative
to the plan. Use `"report_version": 2` in `backup_recovery` for local
drills. Local Lite files, portable Lite backups, managed archives and
native primary archives require version 2 evidence even without an
explicit version pin. Rolling plans require version 2 for every local
backup. Regenerate older flag-only receipts. For a cloud-only drill,
use an empty local summary alongside the pinned provider reports.

List only local copies in the summary. S3 requires a pinned restore
report for each audited object version even outside a rolling rotation.
For local copies, supply the inventory reference and digest for every
retained `afe`, `managed_afe`,
`native_primary_afe`, `aflite` and `native_repository` entry. One repository
receipt covers a full restore from the named manifest and uses the
manifest digest. Include separate observations for byte-identical
copies. Exclude confirmed destructions. The verifier derives the required
set from the audited inventories and rejects an empty set, duplicates,
omissions, extra receipts and times outside the interval from audit
completion through verification within the plan window.

##### Native primary cold restore evidence

For each retained `native_primary_afe`, pin the destination wrapping key,
expected row count, original and post-write row digests and destination voter rosters under
`backup_recovery.native_primary_probes`, indexed by scope ID and inventory
reference. This format requires a version 2 recovery report. A version 1
report or a row containing only the three success flags cannot qualify it.

```json
{
  "report_version": 2,
  "native_primary_probes": {
    "tables": {
      "retained-native:1": {
        "destination_key": "quepaxa-drill",
        "row_count": 33,
        "rows_sha256": "<SHA-256 of the ordered group inventories>",
        "successor_rows_sha256": "<SHA-256 of the ordered inventories after insertion>",
        "voter_rosters": [["4", "5", "6"]]
      }
    }
  }
}
```

Use an isolated recovery controller. Restore the exact audited ciphertext
with the historical keys available. Scan every destination group on each
voter and compare the full set of application rows with the approved
source inventory. Stop all data voters, remove the archive and staging
repository from the recovery environment, and leave only the replacement
key in the destination keyring. Verify each stopped directory envelope
against its owner and record its SHA-256 and actual wrapping key ID.
Restart all voters and repeat each local scan.

On the isolated destination, insert one new, independently planned row
in each range, including every initially empty range. Keep the source
keys and repository offline. Scan every range on every assigned voter,
restart all data voters again, and repeat the scans and envelope checks.
Keep placement and range boundaries stable throughout the drill.

Use [group_inventory and rows_digest](../../scripts/recovery/native_primary.py)
to calculate both the independent pin and the observations. Supply
`group_inventory` with strictly increasing UTF-8 keys and the corresponding
application fields, excluding system metadata. It hashes a domain prefix,
then each length-prefixed key and length-prefixed compact sorted JSON row.
Supply `rows_digest` with one inventory per destination range, in range
order, including empty ranges. It commits to each count and binary digest.
The source and restored group IDs can differ. List one nonempty voter roster
per destination range in that same order. Rosters may overlap. Each
voter contributes once to the verified voter count even if it hosts
more than one range.

For example, a three-range plan can pin
`"voter_rosters": [["4","5","6"],["7","8","9"],["4","7","9"]]`.
If the middle range is empty, include its roster and the digest from
`group_inventory([])`. Each of voters 7, 8 and 9 must still scan that
range and verify its envelope. Obtain the assignments from the approved
destination placement inventory before collecting scan results. Deriving
them from the receipt would make an omitted replica invisible.

Compute `successor_rows_sha256` from the source rows plus the planned
insertions in that same range order before running the drill. In the
local drill plan, use the same five probe fields plus `report`
and `report_sha256` for the controller observation file. The file has
`version` 1, `recovery_identity`, `scope_id`, `inventory_sha256`, `ref`,
`sha256` of the retained ciphertext, `recovered_at` in UTC, and
`native_primary_restore`. The latter contains these fields.

- `job_id` is the positive decimal string from the completed restore.
- `source_groups` lists all audited source group IDs.
- `destination_key`, `row_count` and `rows_sha256` must match the independent plan.
- `destination_groups` contains one record per range with `group_id`,
  `row_count`, `rows_sha256`, `successor_sha256` and `voters`. The successor
  digest covers the complete range after insertion. Group IDs are positive integers.
- Each group's `voters` contains one record per pinned voter with `voter`,
  `before_process`, `after_process`, `envelope_sha256`,
  `reopened_envelope_sha256`, `wrapping_key_id`,
  `before_count`, `after_count`, `before_sha256` and `after_sha256` for
  the original restore and first restart. Record `written_count` and
  `written_sha256` after the insert. After the second restart, record
  `successor_process`, `successor_envelope_sha256`, `successor_count`
  and `successor_sha256`. Both post-write counts must equal the original
  count plus one and both scans must match the planned range digest.
  Process identities must distinguish hosts and restarts. Each voter
  must report the same three process identities for every group it hosts.

Authenticate the directory key with only the replacement keyring while
the voter is stopped. After the voter reopens and completes its range scan,
authenticate the serving primary again with the same owner and keyring.
Record all three envelope digests, including for initially empty ranges.
If the digests differ or any observation is missing, repeat the drill with a stable
generation before retiring any key.

The local verifier replays the pinned observations offline. The fleet
verifier compares the receipt with the audited source groups, keys and
complete archive row count. Regenerate audits without a complete count
and receipts that only checked one probe row. Voters in the same restored
group may share an envelope. The local verifier rejects reuse across
groups or copies before writing a receipt. Fleet replay also rejects
destination envelopes found in any audited native primary source.
Use a non-retiring replacement key that can be distinguished from the
archive and its primary keys. For a rotation within one Cloud KMS key
family, supply explicit, distinct versions. An unresolved project alias
or missing version cannot prove separation. The manifest keeps the job ID, source and destination groups,
original row count, verified voter count and verified write count. The controller remains responsible
for the cold restart and scans.

##### Signed native repository recovery

For every live signed `native_repository` in a plan with backup recovery, add
`backup_recovery.native_probes` keyed by scope ID and then inventory
reference. Use the same independently approved [native probe](backup-preflight.md#record-native-recovery-evidence)
as the local controller. Resolve its report path relative to the fleet
plan. The following example shows the additional field inside
`backup_recovery`.

```json
{
  "native_probes": {
    "data-local": {
      "signed:1": {
        "report": "observations/signed-1.json",
        "report_sha256": "<SHA-256 of the exact controller report bytes>",
        "generation_sha256": "<independent digest of the staged publication>",
        "table_name": "recovered",
        "idempotency_key": "restore-20261216-01",
        "destination_primary_key_policy_id": "<32 lowercase hex digits>",
        "manifest_policy_generation": 1,
        "voters": ["metadata-1", "metadata-2", "metadata-3", "data-1", "data-2", "data-3"],
        "document_key": "row",
        "document_sha256": "<SHA-256 of the expected document>",
        "successor_document_sha256": "<SHA-256 of the planned replacement document>"
      }
    }
  }
}
```

The local receipt includes `native_report_sha256` for each such reference.
The staged observation and independent local retention audit must agree
with the inventory's [manifest trust pin](backup-preflight.md#pin-a-signed-native-repository)
on repository identity, both verifier fingerprints, generation and
detached signature digest. Fleet manifests retain this pin in
`native_restore`. When linking a signed GCS publication, the attestation
object digest must also match that signature digest.
Both local and fleet probes require an independent `generation_sha256`
pin for every signed native restore, including version 1 summaries.
The digest covers the entire staged publication, including its seal and
attestation. A signed provider comparison for the same scope and reference
must agree with that pin. The controller must also verify a new write
after detaching the archive keys and check its digest and version after
another full voter restart. Repeat drills that lack these observations.
The fleet manifest records `generation_sha256` and
`successor_write_verified` under `native_restore`.
Fleet reconciliation replays the controller report, compares the signed
backup ID, policy generation and object count with the retention audit,
and checks the server job timestamps against the audit and cold read.
Synchronize the controller and server clocks. Re-run older audits that
omit the backup ID and regenerate any summary-only native receipts.
Omit `native_probes` when there are no live native repository copies.

Inspect `fleet.backup_recovery` alongside `fleet.voter_recovery`. A missing
or inconsistent recovery result makes all key decisions unverified.
A successful restore that used an old key still leaves the dependency
in force. Keep the key until every dependent copy has been replaced or
retired and the inventories and recovery evidence have been refreshed.

**Generating local recovery receipts**

Run [the local recovery drill](../../scripts/verify_local_backup_recovery.py)
under the designated recovery account after the inventory audit. Use an
isolated encrypted scratch volume. The operator verifies the account and
protects the plan, probes and report. The `recovery_identity` value records
the operator's label. The script cannot attest the host identity.

The plan below covers two retained backups. Use a probe for each live
backup reference in every listed inventory. Supply the digest of the
original inventory file from the audit. Resolve inventory and credential
paths relative to this plan, and retained paths relative to each inventory.

Before starting a local restore, the drill validates every scope, checks
native recovery reports and records the file generations of the retained
archives, snapshots and recovery credentials. A missing input in a later
scope stops the drill before it restores the first copy. The per-copy
timeout starts at dispatch. A changed input invalidates the entire receipt
set, so keep all scopes mounted until the drill exits.

```json
{
  "version": 1,
  "recovery_identity": "tenant-a-recovery",
  "scopes": {
    "data-local": {
      "inventory": "inventory.json",
      "inventory_sha256": "<approved inventory SHA-256>",
      "probes": {
        "nightly": {
          "archive_keyring": "keys/archive.json",
          "file_keyring": "keys/fresh-destination.json",
          "document_key": "record",
          "document_sha256": "<expected source SHA-256>"
        },
        "snapshot": {
          "file_keyring": "keys/snapshot.json",
          "document_key": "record",
          "document_sha256": "<expected source SHA-256>"
        }
      }
    }
  }
}
```

```sh
python3 scripts/verify_local_backup_recovery.py local-drill.json \
  --antfly "$ANTFLY_BIN" --scratch-dir "$RECOVERY_SCRATCH" \
  --timeout-seconds 900 >local-recovery.json
```

The `afe` probe restores to a new encrypted Lite database. The `aflite`
probe reads an isolated copy using the snapshot's file key. Both require
a cold document read and a complete inspection. Compute the document
digest with `recovery.drills.document_digest` on the independently known
source object. For `managed_afe`, use `archive_keyring`, `directory_keyring`,
`directory_owner`, `managed_options`, `managed_operator_secret` and `checks`
instead of the Lite probe. Use the same checks file as for
[managed S3 recovery](#recovering-managed-rows-from-a-retained-s3-archive).
The drill checks the table inventory and a protected read per managed
table after reopening.

The local drill reads a version 1 **plan** and emits a version 2 **report**.
Each local `afe` and `aflite` row includes `lite_probe_sha256` and
`lite_scan`. Keep both intact. In the fleet plan, pin the approved
canary for each copy under `backup_recovery.lite_probes`, indexed by
scope ID and inventory reference. For the drill above, the field has
this shape.

```json
{
  "lite_probes": {
    "data-local": {
      "nightly": "<approved canary SHA-256>",
      "snapshot": "<approved canary SHA-256>"
    }
  }
}
```

Compute each pin from the trusted probe before the drill. Hash the
compact, sorted, ASCII-escaped JSON object containing only
`document_key` and `document_sha256`. From the repository root, this
example prints the pins for the approved Lite probes in the sample plan.

```sh
PYTHONPATH=scripts python3 - <<'PYTHON'
import json
from pathlib import Path
from recovery.archives import lite_probe_digest

plan = json.loads(Path("local-drill.json").read_bytes())
pins = {}
for scope, entry in plan["scopes"].items():
    pins[scope] = {
        ref: lite_probe_digest(probe["document_key"], probe["document_sha256"])
        for ref, probe in entry["probes"].items()
    }
print(json.dumps({"lite_probes": pins}, indent=2))
PYTHON
```

Use a non-sensitive canary. A digest can reveal predictable inputs
through guessing. Missing, extra or mismatched pins block verification.

The `lite_scan` object contains
the destination file digest, file identity, page and envelope ciphers,
wrapping key ID, document count and the inspector's key descriptor.
New local, GCS and S3 recovery drills require native descriptors for
both the authenticated archive stream and the inspected Lite destination.
A physical Lite snapshot requires only the latter. For previously collected
receipts, pin `key_dependency_version: 1` to require descriptors on replay.
For a physical snapshot the scanned digest must match the retained file.
Restores of identical archives can use different destination
keys but must agree on the document count. The verifier also reconciles
identical destination bytes across scopes and provider receipts. A conflict
blocks retirement and suppresses the dependency manifest. The disposable
destination does not add a retained key dependency.

For each local `managed_afe` row, retain the version 2 report's
`managed_restore` object. It records the checks file digest, verified
probe count, ordinary table names and each managed table's file and
policy identities, cipher suites and key descriptors. Local, S3 and GCS
drills must also report both `directory_key_required` and
`wrong_directory_owner_rejected` as true. Each drill checks the exact
native errors on read-only opens without a keyring and with a different
owner, then reopens the same directory with the approved credentials.
The verifier reconciles these with the independent retention audit and with mirrors.
The same checks file must describe the same tables and number of probes
across local, S3 and GCS receipts. Regenerate older version 2 managed
receipts that lack this evidence. A version 1 summary cannot qualify a
managed archive.

In the fleet plan, set `backup_recovery.report_version` to 2 and add a
`backup_recovery.managed_probes` entry for every local managed copy.
Use the scope ID and inventory ref, including a separate ref for each
mirror. For example, the following object pins two probes for the
`daily` copy in scope `local`.

```json
{
  "local": {
    "daily": {
      "managed_checks_sha256": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
      "probe_count": 2
    }
  }
}
```

Replace the example digest with the SHA-256 of the exact approved
checks file bytes. Count the probes in that file independently of the
receipt. Missing or unused pins block verification, even when all
mirrors agree. These pins belong in the fleet plan. The local drill
plan still uses version 1 and supplies the checks file path.

The dependency manifest includes the number of documents scanned for
Lite and the checks digest, probe count and table counts for managed
restores. Probe values and temporary destination keys stay out of the
manifest.

Only exit 0 produces a complete local report. Exit 2 withholds all
receipts, including earlier successes. The timeout applies per copy.
For a signed `native_repository`, provide the [cold restore observations](backup-preflight.md#record-native-recovery-evidence)
from an isolated recovery controller. This command verifies that pinned
report offline and preserves its original recovery timestamp. For
`native_primary_afe` archives, supply [native primary observations](#native-primary-cold-restore-evidence).
Where additional scopes require receipts, combine the verified observations
under the same recovery identity and pin the digest of the complete report
before fleet verification.

The verifier reads operator evidence offline. Every plan with
`backup_recovery` requires a successful restore report for each audited
S3 version and each portable GCS generation. A generic success summary
cannot establish recovery of the exact version with the approved role
and probe. Follow the [GCS recovery procedure](backup-preflight.md#reconcile-gcs-archive-recoveries-with-fleet-keys)
for live and noncurrent generations. Soft-deleted generations block
recovery. Restore them separately and refresh the inventory.

For a non-rolling plan with native GCS records, the verifier can match
a complete set of live objects and ZIPs to independently audited signed
repositories. Each linked repository requires a local cold restore after
the last provider comparison. The local receipt counts once. A byte
comparison alone never counts as a restore. See the [native GCS and ZIP
checks](backup-preflight.md#verify-a-colony-native-backup-and-its-downloadable-zip).

For S3, run `s3-retirement` first. Then run `s3-restore` for each Lite
archive or `s3-managed-restore` for each managed archive using the same
recovery role. Keep each successful JSON report intact and pin its
digest in the corresponding `s3-retirement` scope.

Across all scopes, reports for a single pinned `RoleId` must agree on
the AWS partition, account and role name. Each job may start a new STS
session. If separate recovery roles verify the same archive, pin each
role independently. A conflict blocks retirement and publication of the
dependency manifest. The report still lists known key dependencies.

The example shows two retained versions.

```json
{
  "archive_recoveries": [
    {
      "object_key": "vault/lite.afe",
      "version_id": "version-one",
      "lite_probe_sha256": "<SHA-256 of the approved Lite probe>",
      "report": "lite-restore.json",
      "report_sha256": "<SHA-256 of lite-restore.json>"
    },
    {
      "object_key": "vault/managed.afe",
      "version_id": "version-two",
      "managed_checks_sha256": "<SHA-256 of the trusted checks file>",
      "probe_count": 2,
      "report": "managed-restore.json",
      "report_sha256": "<SHA-256 of managed-restore.json>"
    }
  ]
}
```

For Lite, compute `lite_probe_sha256` from the approved document key and
value digest with `recovery.archives.lite_probe_digest`, as in the local
drill above. The CLI still takes `--document-key` and `--document-sha256`.
The worker returns `lite_restore.lite_probe_sha256` only after reading
that exact row and verifying its contents. Regenerate old reports that
recorded only the value digest. For managed archives, pin the checks
file and probe count independently.

The S3 inventory supplies the size, ciphertext digest, KMS key and
table names. The audit and restore reports must include matching version 1
key descriptors. Regenerate older reports that omit these fields or the
restore timestamps. The verifier checks the recovery role, bucket owner,
region, bucket default key, object version, archive identity, ciphers and
managed table generations. It rejects missing or duplicate version reports.

Omit those S3 versions from the generic backup report. If all backup
copies have pinned cloud reports, keep the designated recovery identity
and use `"copies": []`. The verifier reports `s3_archive_count` and
`gcs_archive_count` separately from the generic `copy_count`.

EBS, AWS Backup, Raft generations and individual
directory artifacts remain in the dependency audit and require separate recovery drills. Version 5
does not require individual restore receipts for those resources.

#### Map live and retained volumes

If a version 4 through 9 plan audits Compute Engine disks or EBS volumes,
include `volume_uses` inside `voter_recovery`. List each audited volume
exactly once. The operator supplies the attachment map from the approved
inventory. A provider key ID alone cannot establish which voter, if any,
still serves a disk.

```json
{
  "volume_uses": [
    {
      "scope_id": "compute",
      "source": {
        "project": "example-project",
        "resource": "zones/us-central1-a/disks/voter-a",
        "id": "1234567890123456789"
      },
      "use": "live",
      "local_scope_id": "cluster-a",
      "stores": ["voter-a-data", "voter-a-journal"]
    },
    {
      "scope_id": "ebs",
      "source": {"volume_id": "vol-0123456789abcdef0"},
      "use": "retained",
      "local_scope_id": "cold-volume-1"
    }
  ]
}
```

- For `live`, copy store references from the voter roster. Bind each
  store to only one volume in that local scope. The recovery timestamp
  must be at or after the volume audit. Keep the map pinned across rolling
  retries.
- For `retained`, omit `stores` and use version 6 or later. Register a
  separate restore location under `voter_recovery.retained_directories`
  and supply a `snapshot_recovery` receipt for this exact source and scope.
  For EBS use the audited volume KMS ARN and an empty associated-key list.
  The receipt cannot also attest to a standby snapshot. A missing or
  duplicate volume entry blocks retirement.

#### Verify snapshot and volume restores

Use **version 6** for retained disks and volumes, Compute Engine
snapshots, EBS snapshots or AWS Backup recovery points containing
Antfly directory stores. A fleet may
use either provider or both. Keep the version 5 fields
and add a separate top-level pin for the snapshot report.

```json
{
  "snapshot_recovery": {
    "path": "snapshot-recovery.json",
    "sha256": "<SHA-256 of the exact snapshot recovery report bytes>",
    "recovery_identity": "tenant-a-snapshot-recovery"
  }
}
```

After the cloud inventory audit, restore each snapshot or recovery point
to its own isolated location. Record the restore time. Before opening or
rewrapping the restored stores, inventory the mounted copy and run the
local retirement audit. Add a dedicated local scope for that copy to
the plan, include all its directory roots and classify every surviving
`directory_key` reference in that scope under
`voter_recovery.retained_directories`. Each restore needs independent
coverage. Use disjoint root paths for the restored copies and the live
stores. Cold-open the restored data and verify a known read after the
local audit. Include each copy once, even if two copies share a digest.

```json
{
  "version": 1,
  "recovery_identity": "tenant-a-snapshot-recovery",
  "copies": [
    {
      "scope_id": "ebs-west",
      "inventory_sha256": "<SHA-256 of the EBS inventory>",
      "source": {"snapshot_id": "snap-0123456789abcdef0"},
      "kms_key_arn": "<snapshot KMS key ARN>",
      "associated_kms_key_arns": [],
      "restored_at": "2026-12-14T13:30:00Z",
      "local_scope_id": "mounted-snapshot-1",
      "local_inventory_sha256": "<SHA-256 of the restored directory inventory>",
      "recovered_at": "2026-12-14T13:40:00Z",
      "restored": true,
      "cold_reopen": true,
      "data_verified": true
    }
  ]
}
```

For Compute Engine, use the project audit's scope ID and inventory
digest. Replace the AWS `source`, `kms_key_arn` and
`associated_kms_key_arns` fields in each receipt with the following
fields. Keep the restore timestamps, local scope, inventory digest
and all three checks.

```json
{
  "source": {
    "project": "tenant-a",
    "resource": "regions/us-west1/snapshots/replica-1",
    "id": "1234567890123456789"
  },
  "kms_key_name": "projects/123/locations/us/keyRings/r/cryptoKeys/data/cryptoKeyVersions/2"
}
```

For a global snapshot use `global/snapshots/NAME`. Preserve the immutable
ID as a string and copy the exact audited Cloud KMS name, including any
version. Use JSON null only when the audited resource uses Google-managed
encryption and the plan permits it. Live disks remain in the provider
inventory. Instant snapshots still block verification.

For EBS copy the complete audited list of associated KMS key ARNs.
For AWS Backup use the owning vault scope and inventory digest, set
`source` to an object with `vault_arn` and `recovery_point_arn`, use the
point's KMS key ARN and leave the associated list empty. Restore-access
views require the source vault audit. Live EBS volumes remain in the
provider key dependency inventory.

Audit each restored directory before rewrapping keys. When the same
snapshot appears in multiple inventories, including both EBS and AWS
Backup, versions 6 through 9 compare every surviving inventory entry by format,
payload SHA-256 and separate envelope SHA-256 when present. Each combination
must appear the same number of times. Local references and inventory order
can differ. Matching directory keys alone cannot establish that a WAL segment,
index, checkpoint or artifact tree was restored. A mismatch blocks fleet
clearance and preserves known key dependencies.

Use disjoint paths for each restore, including repository roots, individually
listed payloads and their envelopes. Resolve relative paths against the
inventory directory and avoid parent traversal. A restored path cannot
equal, contain or sit beneath a path in another local scope. By default the
verifier compares paths offline. The operator must establish physical
independence separately when the verifier cannot see the mounts.

When all local inventories are accessible on one POSIX host, add
`"verify_mounted_files": true` to the first recovery object present in this
order — `snapshot_recovery`, `voter_recovery`, `backup_recovery`, then
`artifact_recovery`. The verifier runs a single physical scan for the
whole plan, including local-only plans without cloud snapshots. Setting
the flag in another object or supplying a value other than `true` rejects
the plan. Omit the flag for offline verification. Stop writers and keep
the audited trees mounted and unchanged through verification. Use canonical absolute paths for coverage roots.
Each local inventory's surviving files, envelopes and repository roots
must also be accessible. Run the same fleet verifier against that plan.

The verifier walks the local trees, including unlisted descendants, and
compares device and inode numbers across scopes. It rejects symbolic links,
special files, repeated directory identities, shared restore files and
unaccounted hard links. Raft may retain multiple names for the same file
inside one restore if the scan accounts for every link. The walk checks up
to 2,097,152 files and directories in total. It rehashes directory
envelopes across restored, live and retained local stores. Each enrollment
marker requires the audited keys at its own physical paths. A changed or
unlisted `directory.key` blocks the next restart and final clearance.
The `mounted_files` result counts restored envelopes in `verified_envelopes`
and reports any additional local envelopes in `verified_local_envelopes`.
The scan also rehashes individually pinned archives, Lite files, WAL
segments and index files. The counters `verified_payloads` and
`verified_local_payloads` distinguish restored and other local paths.
Every listed mirror is checked even when several files have identical
content. Replacing a file after a successful recovery drill invalidates
the next check if its digest changes.
For a native repository it checks the manifest and each referenced blob,
rejecting unexpected members. Each hashed file must retain its identity
through the read. After building the dependency index or verifying a
rolling checkpoint, the verifier checks the physical roots and every
observed file and directory generation again before issuing the decision.
A replacement, removal or new directory entry invalidates the result.
Keep the trees quiescent through the operation. This metadata check does
not lock the mounts or provide an atomic filesystem snapshot.

For `directory_primary_checkpoint` and `directory_index_checkpoint`, run the
local inventory audit with a CLI that reports `run_ids` in authenticated
manifest order. The order can differ from numeric and filesystem order.
Mounted verification streams the encrypted files and recomputes the
checkpoint digest using the envelope, manifest, run IDs and run digests.
An index checkpoint also binds the LSM scope and index name. Both the
inventory and the audit report must include the separate `manifest_sha256`
for each index checkpoint, including offline reconciliation. Regenerate
both documents if this field is missing. Reaudit reports missing `run_ids`
before requesting mounted verification, even for a checkpoint with no runs.

Before a rolling restart, the verifier rechecks frozen table index controls
against that audit, including sealed manifests, publication pointers, repair
generations, WAL controls, vector checkpoints and posting authorities. Live
indexes can advance between observations. The restart check reuses the full
audit for bulk runs and segments. Keep frozen copies immutable throughout
the rollout.

For `artifact_root` and `pgwire_spool`, the scan recomputes the native
inventory digest over relative paths and ciphertext digests, including
the envelope, empty lock and operational metadata. It checks the pinned
envelope digest, file count and total physical bytes. Include every root
under a restored tree in the local inventory. Unlisted artifact keys
block retirement. Keep the independent recovery read in every drill.

An ordinary Raft audit covers `raft-log`, `managed-apply` and `snapshots`.
Inventory the primary, rotation captures and physical generations separately.
Mounted verification replays the native generation digest in byte order
by relative path, including member sizes and file digests. It excludes
only the operational lock paths excluded by the native audit. Rotation
captures bind `rotation.json`, `cohort.manifest`, `projection.afe` and
`primary.afe` in that order. The scan also rehashes individual managed
primaries, cohort snapshots, selections and lake cache envelopes.
An unlisted `encrypted-v1/lake-range.key` blocks clearance.

Check `fleet.snapshot_recovery.mounted_files` for `checked_entries`,
`verified_envelopes` and `verified_payloads`. The report also includes
`verified_checkpoints`, `verified_artifact_roots`, `verified_raft_generations`
and `verified_rotation_captures` for the corresponding inventories.
A failed scan blocks retirement and withholds the dependency manifest. A successful scan establishes local filesystem
identity only. The operator must still verify the provider volume,
attachment and snapshot provenance, including any storage shared beneath
the filesystem.

Versions 6 through 9 require at least one snapshot, retained volume or
recovery point. If there are
no local backup payloads or S3 versions, pin an empty `copies` array in
the separate backup report. In that case `fleet.backup_recovery.status`
is `not_applicable`. Check `fleet.snapshot_recovery` for the verified
copy and directory envelope counts. A missing drill blocks all keys.
Successful drills still preserve dependencies on both provider keys
and database keys found inside the restored copies. The operator is
responsible for the actual cloud restore, the provenance of each mounted
copy, and the read result. The verifier checks the supplied evidence
offline and never disables keys.

#### Fleet dependency manifest

To inventory observed keys across a fleet, use a plan of version 3 or
later and request the version 1 dependency manifest. Each scope must pin
an independent inventory. Keep the JSON with the approved plan and reports
because it contains resource names and key identifiers.

```sh
python3 scripts/verify_key_retirement_evidence.py --dependency-manifest "$TRUSTED_RETIREMENT_PLAN"
```

Read the top-level `status` before using `dependency_manifest`. Both
`verified_clear` (exit 0) and `retirement_dependency` (exit 1) include the
manifest. An `unverified` result (exit 2) withholds it. A dependency
blocks retirement even when its inventory is complete.

- Match `plan_sha256` to the approved plan. Each element of `scopes`
  carries its ID, audit type, inventory digest, report digest and resources.
  Use the scope ID to look up the original account, bucket or repository.
- Each resource lists observed `components`, including keys outside the
  retirement list. Preserve repeated key references across roles and
  members. A single S3 object version can require the provider key, an
  archive key and separate file and field keys for each managed table.
  An empty component list indicates no named key was observed.
- To find all copies requiring a key, look up its `key_reference` and
  `key_version` in `dependency_manifest.key_index`. A null version means
  the evidence did not identify a version. Each entry in `resources`
  identifies a scope by `scope_id`, a zero-based `resource_index` within
  that scope and zero-based `component_indices` within the resource.
  Resolve these positions only against the same manifest. Copies with
  identical digests still have separate entries. Older v1 manifests may
  omit the index, in which case scan every scope's components.
- Use each component's `matched_retiring_keys` to identify which roles
  require action. For example, two table field keys in one archive can
  both match the same target. The fleet verdict counts the archive once
  for that target. A versioned Cloud KMS reference can match both its
  exact version and its parent key. An empty match list says only that
  this use did not match a target in the approved plan.
- Cloud KMS components separate the key family and version. Application
  key references retain their exact spelling. An object generation, Raft
  index or envelope revision never supplies a missing key version.
  `envelope` contains the authenticated descriptor when available. Pin
  `key_dependency_version` to 1 on eligible scopes to require descriptors.
- When the plan verifies voter recovery, every audited directory key
  carries `directory_use`. For `live_voter`, match the `voter_recovery`
  report digest, cluster, voter, rollout and store ID to the restart
  observation. For structured consensus owners, `node_id` records the
  numeric ID verified against the roster. Opaque owners omit this field.
  The envelope digest is the resource's `sha256`.
  `recovered_at` records that voter's cold reopen. Rolling plans also
  record the final `membership_sha256` and the cluster's final
  `verified_at` time after all voters passed their local reads. If the
  restart used a different export, `restart_membership_sha256` identifies it.
  A `retained` directory still contributes its key dependencies. The
  classification alone says nothing about whether it was restored.
- With artifact recovery enabled, each filesystem artifact root and
  PostgreSQL wire replication spool has an `artifact_recovery` link.
  Use its `report_sha256` and `recovered_at` with the scope ID, reference
  and content digest to locate the verified cold-open observation.
  Mirrors have separate observations even when they share a digest.
- `provider_only` marks scopes without an application audit. For GCS,
  include generation restore receipts to collect application keys. For
  volume snapshots, each verified restored directory scope includes
  `restored_from`. Match its `scope_id` and `resource` to the provider
  scope and resource. Check `snapshot_recovery_sha256` against the
  pinned report. The `restored_at` and `recovered_at` times bracket
  the local inventory audit. The local components identify database keys
  inside that snapshot.
- With `fleet_retiring_archive_ciphers`, `archive_cipher_index` maps each
  observed suite to the same resource and component positions as the key
  index. The `directory` flag records a match in aggregate directory
  counts. A directory-only match has an empty `component_indices` list.
  Use `fleet.archive_ciphers` for the verdict on each requested target.
- A null `cipher_scope_complete` means complete cipher coverage was not established.
  `directory_ciphers` lists aggregate suites without assigning them to
  individual keys. Component `recovery_checks` describe required backup
  checks. Consult the fleet recovery results for evidence they passed.
- A resource with a verified backup receipt carries a `backup_recovery`
  object. Match its `report_sha256` to the pinned report. For method
  `backup_recovery`, find the observation by scope ID and local reference
  or S3 object key and version. Its `recovered_at` is the observation time.
  Signed native receipts include a nested `native_restore` link with the
  controller report digest, restore job ID, verifier policy generation
  and destination primary key policy ID. The nested digest identifies
  the cold restart observations. The outer digest identifies the
  aggregate fleet recovery report.
  For `gcs-restore`, `s3-restore` and `s3-managed-restore`, match the
  generation or version in the scope's archive recovery pins. The time is
  the drill's completion time. On GCS the link is on the application
  resource, alongside the archive digest. For Lite drills,
  `lite_restore.documents` counts documents verified by a full scan.
  For managed drills, compare `managed_restore.checks_sha256` and
  `verified_probe_count` with the approved checks file and its probe count.
  The same object reports `managed_table_count` and `ordinary_table_count`.
  A probe verifies selected values. It does not establish that every row
  was read. Older manifests can omit these details. A temporary destination
  file from a restore drill does not add a retained key dependency.
  A missing link gives no evidence of recovery. Older inventory-only
  plans can still list the resource without one. Identical ciphertext at
  two locations requires a separate observation for each location.

The manifest covers the plan's observed resources. A missing scope or
unlisted copy cannot be ruled out from the manifest alone.

#### Recovering filesystem artifacts and replication spools

Use **version 7** when the fleet also retains encrypted filesystem
artifact roots or logical replication spools. Keep the version 6 fields
and add the following pin. Plans using versions 3 through 6 can add the
same pin independently, including deployments without volume snapshots.

```json
{
  "artifact_recovery": {
    "path": "artifact-recovery.json",
    "sha256": "<SHA-256 of the exact recovery report bytes>",
    "recovery_identity": "tenant-a-recovery"
  }
}
```

After the local inventory audit, restore each surviving `artifact_root`
and `pgwire_spool` copy into a separate, isolated directory. Leave writers
stopped. Create a trusted mount file with one entry per local scope that
contains these roots. Use the scope IDs and inventory digests from the
retirement plan and the copy references from each inventory. Paths are
absolute or relative to the mount file.

```json
{
  "version": 1,
  "scopes": {
    "data-local": {
      "inventory": "inventory.json",
      "inventory_sha256": "<SHA-256 of the exact inventory bytes>",
      "roots": {
        "previous-index": {
          "path": "/restored/index-old",
          "keyring": "/run/keys/index-old.json"
        },
        "current-index": {
          "path": "/restored/index-current",
          "keyring": "/run/keys/index-current.json"
        },
        "cdc": {
          "path": "/restored/spool",
          "keyring": "/run/keys/spool.json"
        }
      }
    }
  }
}
```

Under the recovery identity, run the following command. Write its output
outside the restored directories. Only pin the output after a successful
exit.

```sh
python3 scripts/verify_artifact_recovery.py mounts.json \
  --antfly /usr/local/bin/antfly --recovery-identity tenant-a-recovery \
  > artifact-recovery.json
```

The command runs the appropriate [root verification command](backup-preflight.md#filesystem-artifact-and-logical-replication-roots)
on every restored copy, with a default limit of 64 GiB and a 300-second
CLI timeout per root. Use `--max-input-bytes` and `--timeout` to adjust
these limits. It rejects reused directories and missing or extra root
references. If an original directory is visible to the recovery host,
the verifier also compares its device and inode against every restored
directory to detect bind mounts of the original.

Restore each file with its own inode. Every regular file in a restored
tree must have a link count of one, including the envelope and lock files.
The verifier checks this during the initial scan and again before emitting
the report. Avoid hard-link copies such as `cp -al`. Ordinary retention
audits still count shared files as key dependencies. Exit 2 means
verification failed. Discard the output and correct the recovery inputs
before retrying.

Include one row per scope and copy reference, even for identical mirrors.
Pin the completed report relative to the plan. The verifier checks its
identity and digest, audit times, inventory pins, tree and envelope hashes,
namespace, wrapping key, cipher counts and sizes. Empty, missing, stale or
inconsistent evidence marks all fleet keys unverified. A successful drill
keeps dependencies on older keys visible in `fleet.keys`. Check
`fleet.artifact_recovery.copy_count` against the expected copy count.

The operator establishes the identity and provenance of each restored
mount. This includes verifying isolation from inaccessible source roots
and accounting for shared storage underneath filesystem snapshots or
clones. The offline verifier relies on those attestations. A successful
file scan alone cannot establish query results or replication progress.

#### Checking retained standby verifiers

Use **version 8** for a fleet that requires the version 7 checks and
retains metadata checkpoints with store-root enrollments. Versions 3
through 7 can opt into the same check independently. Add this field to
the trusted retirement plan. List every retained seed reference once.
Obtain that roster independently from the retained seed catalog.

```json
{
  "standby_recovery": {
    "path": "retained/standbys.json",
    "sha256": "<SHA-256 of the inventory file>",
    "antfly_sha256": "<SHA-256 of the approved Antfly executable>",
    "refs": ["orders-2026-12-14"]
  }
}
```

Keep the pinned inventory relative to the plan. Resolve checkpoint and
archive paths relative to the inventory file. At trusted capture time,
record the original `standalone_metadata.sha256` from `TOPOLOGY.json`.
Use the [public verifier archive command](../../zig/ENCRYPTION.md#archiving-public-verifiers-for-a-metadata-standby-checkpoint)
to obtain the archive digest and counts. Use lowercase hexadecimal
SHA-256 values throughout. For example, a seed with one hybrid enrollment
would have the following inventory.

```json
{
  "version": 1,
  "copies": [
    {
      "ref": "orders-2026-12-14",
      "checkpoint": "orders/content/standalone-metadata.bin",
      "checkpoint_sha256": "<trusted original checkpoint SHA-256>",
      "archive": "verifiers/orders.afver",
      "archive_sha256": "<archive output_sha256>",
      "enrollments": 1,
      "pq_verifiers": 1
    }
  ]
}
```

Mount the copies read-only on an encrypted recovery host. Keep the
approved executable in a trusted, immutable location. Supply its path
explicitly on each reconciliation, including rotation progress and resume.

```sh
python3 scripts/verify_key_retirement_evidence.py "$TRUSTED_RETIREMENT_PLAN" \
  --antfly "$ANTFLY_BIN" --dependency-manifest
```

Inspect `fleet.standby_recovery`. Each reference requires distinct files.
Before checking the first scope, the verifier validates the standby
inventory against the plan and records the file identities of the CLI,
checkpoints and public archives. Keep these files stable through clearance.
Before starting the first CLI process, the verifier checks the approved
executable digest and every public archive digest. It records each file's
device, inode, size and timestamps. Immediately before each invocation it
rechecks the executable and that pair of files. The CLI streams the
checkpoint through `verify-checkpoint-verifiers`. The result must match
the original digest, current size and both enrollment counts. Even a
recoverable absence blocks clearance when `restored_rows` is nonzero.
Repair into a new file and validate the complete seed before submitting
fresh evidence. The check cannot discover seeds omitted from the plan,
prove independent storage failure domains, or replace a restore and
promotion drill. Continue to audit the volumes and backup objects holding
these files for their encryption key dependencies.

#### Binding standby files to snapshot keys

Use **version 9** when retaining both files on independently restored
snapshots. It requires all version 8 evidence. Versions 6 through 8
can opt into the same binding. Set `snapshot_recovery.verify_mounted_files`
to `true` and add `snapshot_scopes` to the existing `standby_recovery`
object. Map every seed reference to the two **local scope IDs** from
its snapshot restore receipts.

```json
{
  "snapshot_scopes": {
    "orders-2026-12-14": {
      "checkpoint": "restored-orders",
      "archive": "restored-verifiers"
    }
  }
}
```

Place the inventory above the mounted trees so its file paths can use
`restored-orders/content/standalone-metadata.bin` and
`restored-verifiers/orders.afver`. Use physical paths without symlinks
or parent traversal. Each file must be present in the mounted scan
under one of its scope's directory envelope roots and on the same
filesystem as that root. Both restores must pass the snapshot checks.
Two views of the same EBS snapshot through EC2 and AWS Backup do not
count as independent restores.

For each entry in `dependency_manifest.standby_copies`, follow
`restored_from.checkpoint` and `restored_from.archive`. Use
`local_scope_id` to check the recovered envelopes and match `scope_id`
and `resource` to the immutable provider snapshot. A dependency in
either scope blocks retirement. Missing or inconsistent evidence
suppresses the manifest even when the CLI verifies the public archive.
The plan and the recovery operator still establish which snapshot was
mounted. The verifier does not contact the cloud provider or establish
separate failure domains.

During a rolling rotation, supply the pinned CLI and both mounts at
each progress check. If either file changes, the verifier withholds
the next restart decision. Recheck after recovering the pinned file.
A completed restart checkpoint can still yield `retirement_dependency`
when a retained restore uses the old key.

#### Earlier plan versions

Version 2 plans omit the `inventory` path. They retain the fleet key check
and trust the auditor’s assertion of inventory coverage. Version 1 plans
check only each scope’s own targets and remain available for cipher-only
reviews. Neither version can clear a `native_repository` entry. Use
version 3 or later with a pinned inventory and [complete repository
coverage](backup-preflight.md#check-full-repository-coverage) for those
entries, including a root whose last manifest was destroyed. Plans with
`backup_recovery` also check signed restore observations. Cipher targets
are scope-specific unless a version 3 or later plan also specifies
`fleet_retiring_archive_ciphers`.

Inspect `fleet.keys` for dependencies and unresolved references by key
and `fleet.unverified_scopes` for gaps. A scope’s `audit_status` preserves
its original verdict when fleet reconciliation changes it. A missing
scope or unresolved cross-scope key alias marks every fleet key and
cipher verdict unverified. Verified matches remain visible even when
supplemental evidence such as a tenant backup receipt is incomplete.
Require an overall clear result before proceeding. The verifier cannot discover
omitted scopes or identify the same key under unrelated IDs.

| Audit | Required scope fields |
| --- | --- |
| `ebs-retirement` or `backup-vault-retirement` | `account_id`, `region`, and expected `audit_principal` ARN |
| `s3-retirement` | `bucket`, `bucket_owner`, `region`, `prefix`, and expected `recovery_role_id` |
| `gcs-retirement` | `project_number`, `bucket` and `prefix` from the [GCS generation audit](backup-preflight.md#audit-retained-gcs-generations-before-retiring-a-cloud-kms-key) |
| `gcp-disk-retirement` | `project`, `require_cmek`, `require_key_versions`, `completed_snapshot_scopes` and a separate `report_sha256` on the entry |
| `retained-backup-keys` | `repository_roots` and `directory_envelope_roots`, each with the expected absolute paths or an empty list |

```sh
python3 scripts/verify_key_retirement_evidence.py "$TRUSTED_RETIREMENT_PLAN"
```

The command verifies the scope, inventory digest, targets and audit
timestamps for each report. For local copies it recalculates dependencies
from reported wrapper IDs, cipher suites and component counts. It checks
Raft wrapper roles and paths, native repository object counts, and
destruction receipts against the report's completion time.
Incomplete native cipher coverage can establish a dependency but cannot
clear a copy. A contradiction between the components and the reported
status makes the scope unverified. This check requires trusted reports
and does not authenticate the stored bytes a second time.

For each managed S3 archive, it checks that
the file and field wrapping keys cover every managed table in the
inventory exactly once. A restore-access vault requires an owning-vault
report covering the same target keys. Exit 0 means all
planned scopes are clear, 1 means a verified dependency remains, and 2
means some evidence is missing, stale, inconsistent or changed during
reconciliation. The JSON includes the plan and report digests and
preserves each scope's result. Keep the inventories, reports, plan and
verifier output together. The scope plan and reports come from trusted sources. This
reconciliation complements production recovery drills and applies only
to the scopes listed in the plan.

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
