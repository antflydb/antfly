# Protect metadata voter storage

For a fresh Raft catalog, set `ANTFLY_RAFT_METADATA_KEYRING` to a private
wrapping-key file on each metadata node before the first start. Use the WAL
replica backend and synchronous writes. Keep the keyring outside the replica
directory and preserve its historical keys independently of the volume.

The setting protects the local Raft catalog journal, its local snapshot
payloads and the applied catalog database. The journal and applied database
have separate owners scoped to the metadata group and node. Keep the volume
encrypted as well. This setting does not cover transport staging, backup
packages, data voters or an agent's QuePaxa replica.

For a co-located QuePaxa agent voter, configure both
`ANTFLY_QUEPAXA_WAL_KEYRING` for its journal and
`ANTFLY_QUEPAXA_METADATA_KEYRING` for its projection. For a QuePaxa catalog,
use these two settings directly. See the
[QuePaxa storage and migration procedure](../../zig/ENCRYPTION.md#quepaxa-replica-storage).

## Encrypt paired backups

Set `ANTFLY_AGENT_BACKUP_KEYRING` to a separate backup wrapping-key file on the
exporter and recovery hosts. The `--write-agent-backup` command streams both
projections and the agent history into one AES-256-GCM portable envelope
(`ANTFLYE`). It also authenticates their shared cut using the existing
QuePaxa peer key. Preserve the original peer key and all backup key versions
until their last recovery dependency expires. A directory keyring alone
cannot open this artifact.

Record the group IDs and incarnations printed with the catalog cut alongside
the backup inventory. The encrypted file hides those values. Reserve memory
for one contiguous decrypted package up to the encrypted file size (the
protocol limit is 3 GiB plus 216 bytes), in addition to the storage engines
and frame buffers. The reader verifies the final authenticated frame and the
inner package before installation. It wipes the allocation on release and
does not write plaintext staging files.

## Recover a paired catalog and agent voter

1. Set `ANTFLY_AGENT_BACKUP_KEYRING` to the archive keyring and restore
   access to the paired backup HMAC key. Restore access to the voter’s
   keyrings before opening retained storage.
   Preserve the original group and node identity. Keep the retained directory
   envelopes with the encrypted files.
2. For fresh replacement disks, configure the destination keyrings during
   staging, admission and subsequent server starts. The stage command
   provisions independent encrypted journals and projections. Admission
   reopens the enrolled stores with creation disabled.
3. Follow the [paired backup procedure](../../zig/bench/consensus/README.md#recover-a-paired-backup-onto-fresh-metadata-disks)
   to fence old voters and sign the replacement challenges. The admission
   authority and backup credentials are separate from the wrapping keys.
4. Verify recovered membership and the applied catalog and job checkpoints
   before returning the voter to service. If an enrolled directory or key is
   missing, preserve the failed root and recover from a verified copy or stage
   a fresh replacement.

Setting the Raft variable does not migrate an existing plaintext catalog.
Test recovery on isolated copies before changing a deployment. Keep original
volumes and key versions until retained backups and replacement voters have
passed recovery checks.
