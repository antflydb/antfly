# Running Antfly standalone on persistent storage

## Choose a volume and image

Give each server its own persistent data directory. Use a local filesystem
on durable block storage, such as ext4 or XFS on a dedicated Azure Managed
Disk. The directory backend relies on exclusive writer locks, atomic rename,
consistent reads after publication, and durable file and directory sync.
Ensure the volume is mounted at the expected path before starting Antfly.
An empty mount point can look like a new installation.

Avoid shared network filesystems for the live directory. Persistence across
one restart only verifies that files survived that restart. For example,
[Azure App Service can share persistent /home across instances](https://learn.microsoft.com/en-us/azure/app-service/containers/configure-custom-container#use-persistent-shared-storage).
Microsoft also [warns against using storage mounts for local databases that rely on file locks](https://learn.microsoft.com/en-us/azure/app-service/configure-connect-to-azure-storage).
Keep the application in App Service and deploy the database separately on
a VM or a stateful workload with exclusive volume access. Fence the old
writer before replacement, including during rolling deployments and slot
swaps. For high availability, use replication with independent storage per node.

Pin a tested release such as `ghcr.io/antflydb/antfly:v0.3.11` or its
immutable `ghcr.io/antflydb/antfly@sha256:…` digest. Record the digest
actually pulled. The moving `latest` tag can change on restart and may lag
maintenance releases. Check feature availability with the selected binary's
`--help` before relying on a newer command.

## Back up data and access

- Schedule table or cluster backups outside the live volume. Test restoring
  them to an isolated instance and checking representative records.
- Protect the local authentication store separately. Table and cluster
  backups do not capture standalone users, grants and API keys under
  `metadata/auth`. Keep an encrypted, access-controlled snapshot of the
  complete stopped instance, including any configured external paths.
  Protect configuration, keystores and external secrets separately.
- Test sign-in and both allowed and denied requests after restoration.
  Reconcile revoked credentials and grants before reopening access. External
  identities and gateway configuration have their own recovery procedures.
- Before upgrading, record the image digest and take a verified backup and
  stopped-instance snapshot. Test the upgrade on a copy. To roll back, use
  the previous image with a matching pre-upgrade snapshot in a separate
  directory. Account for writes since the snapshot. Newer binaries may
  migrate files in place.

## Investigate startup and readiness failures

Use `/healthz` for liveness and `/readyz` for traffic admission. After
standalone warmup or recovery detects an invalid table manifest, readiness
returns 503 and `/db/v1/status` reports degraded health. Authentication
or metadata failures may stop startup before HTTP is available. Monitor
restart counts, free disk space, I/O errors and a representative authenticated
query too. Readiness does not scan every file on each request.

1. Stop writers and preserve the original directory. Save the first failure,
   the preceding logs, mount details, instance count and image digest. Look
   for `lsm manifest open failed` with a store root, file and failed check.
   An older server may log `InvalidManifest` followed by `StorageKernelFailure`.
2. Run the following command against a trusted offline copy with a compatible
   binary that includes the doctor command.

   ```sh
   antfly doctor --data-dir /path/to/offline-copy
   ```

   Doctor walks the directory, reads local LSM manifests and replays their
   referenced checkpoints and journals in memory. It never opens the database
   for writing. It exits nonzero on failure or when no manifests are found.
   An incomplete final append to an active journal can be ignored by replay
   and produces a warning. Review paths in the output before sharing.

3. A missing dependency, checksum mismatch or sequence error warrants
   inspecting the volume, concurrent writers and backup history. Preserve
   the evidence and restore a known-good consistent copy to a separate
   volume. Never delete a manifest or mix files from different snapshots.

A passing scan only covers discovered manifests. It cannot verify that all
stores are present, validate WAL or table contents, or certify a backup.
Use the normal restore and application checks before serving traffic.
