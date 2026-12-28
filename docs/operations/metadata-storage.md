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

## Include the account store

The metadata host can inherit the Raft or QuePaxa metadata keyring for
`metadata/auth`. Include this separate store in
[rotation, inventory and cold recovery](../reference/backup-preflight.md#verify-every-registered-replica-envelope)
for each voter that hosts accounts. Use `--auth-root PATH` to rotate
an inherited key or `--independent-auth-root PATH` to leave a dedicated
key unchanged. For custom replica paths, supply the actual account path
under the host's data directory. The examples below assume no account
store on these voters.

## Inventory stopped catalog voters

Collect from isolated, stopped copies. Keep the live roster from the committed
configuration separate from the list of retained disks. For example, a Raft
catalog with three current voters and a retained copy of voter 4 can use

```sh
python3 scripts/collect_raft_catalog_inventory.py \
  --members 1 2 3 --retired-members 4 \
  --voter 1 /mnt/one/replicas metadata-current \
  --voter 2 /mnt/two/replicas metadata-current \
  --voter 3 /mnt/three/replicas metadata-current \
  --retained 4 /mnt/old/replicas metadata-previous
```

Each profile names the recovery configuration for both the journal and
projection on that disk. Supply additional retained images with repeated
`--retained` arguments, including older copies of current voters. For QuePaxa,
use [the catalog collector](../../scripts/collect_quepaxa_catalog_inventory.py)
with the recorded incarnation and separate WAL and metadata profiles.

Both collectors pin the directory envelopes and WAL controls, then recheck
the disks for changes. A missing voter, unaccounted envelope or separate
snapshot file stops collection. The result is a candidate inventory. Verify
each owner and digest with the recovery keys and reconcile independently
retained backups and snapshots before retiring a key. Collection alone
cannot establish recovery or the completeness of the supplied disk list.

## Exclude writers during offline data rotation

On Linux and macOS the data server holds an exclusive lock on its replica
root directory from startup until shutdown. The primary and QuePaxa
consensus rotation commands take the same lock for planning, inspection
and execution. A busy root stops either operation. Pause automatic
restarts for the entire rotation, including the intervals between commands.
Use the actual mounted directory on a filesystem that supports advisory
locks. Keep independent fencing in place for older binaries and tools
that do not take this lock.

The QuePaxa consensus tool also locks each selected epoch directory,
including when a compacted WAL lives below a generation selector. Raft
snapshot rotation checks the native replica lock during each inventory
scan. The native writer acquires that lock again for each replacement.
Keep the voter stopped until all active and retained names have been
verified with the approved keyrings.

## Rotate a stopped Raft catalog voter

Stop the voter and exclude concurrent writers. Keep the plan, CLI and
keyrings outside the replica root. Use the same 32-character lowercase hex
`--incarnation` from the catalog's `metadata_incarnation` for every voter.
The fleet plan must use that value as the recovery member's `cluster`. The Raft envelopes themselves
authenticate the group, node and store role.

```sh
set -- python3 scripts/rewrap_stopped_metadata.py --backend raft \
  --antfly "$ANTFLY_BIN" --root /mnt/one/replicas --node 1 \
  --incarnation "$CATALOG_INCARNATION" \
  --metadata "$CURRENT_METADATA_RING" "$NEXT_METADATA_RING"
"$@" > voter-1.plan.json
```

Review the two store identities, keyring fingerprints, mount and payload
pins. Record the approved SHA-256 of the plan independently. The following
command verifies the pins each time and rewraps at most one pending envelope.

```sh
set -- "$@" --plan voter-1.plan.json --expect-plan-sha256 "$APPROVED_SHA256"
"$@" --advance
```

Repeat the last command until `pending` is empty. Run `"$@"` without
`--advance` to inspect progress or save the final completion receipt. If
interrupted, resume with the same approved plan. Leave the voter stopped
while its journal and projection require different keyrings. For a retained
disk in that state, pass `--retained NODE ROOT WAL_PROFILE APPLY_PROFILE`
to the Raft collector. Both profiles must match the actual envelopes.

Once both stores verify, reopen with the successor metadata keyring.
Check membership, quorum health and a cold read before advancing another
voter. Preserve the old key until recovery and retained-copy reconciliation
are complete. The local encrypted APFS drill verified a three-voter
offline rotation, an independently rewrapped retained disk and recovery of
a transaction receipt with the original issuer offline. Rolling rotation
under concurrent production traffic requires separate qualification.

### Evidence for rolling catalog restarts

Pin the stable catalog roster with `membership_format` set to
`catalog-groups-v1` and group `9223372036854775809`. Each rolling restart
receipt for a Raft catalog voter must include `restart.raft_catalog`.
Record these fields using the authenticated status of each metadata voter.

| Field | Required observation |
|---|---|
| `before` | Array of `/metadata/v1/status` responses ordered by ascending numeric node ID before stopping the voter. |
| `during` | Ordered status array from every surviving voter while the target is stopped. All survivors must have applied the highest pre-restart commit index. |
| `after` | Same ordered status array after rejoining. Each local `metadata_raft_applied_index` must reach the cut. |

The verifier derives the cut from the highest commit index in `during`.
A follower sampled after the leader can already have observed a later
commit. The surviving voters must agree on an available leader and
term, and retain the full enrolled voter set including the stopped node.
A scalar commit index alone is insufficient evidence for retirement.

The verifier recomputes the roster fingerprint and checks the cluster,
node IDs, leader, term, voter count and local applied positions. It rejects
learners, joint membership, an incomplete sample or a returning voter with
only commit progress. Wait for membership changes to settle before using
this stable-roster procedure. Preserve process identities, local reads and
readiness observations in the existing rolling recovery receipt as well.
A later sample must preserve or advance each node's commit and applied
indexes. A leader change requires a newer term.

The local `test_encrypted_raft_rolling_catalog_rotation` qualification on
encrypted APFS stopped the leader first, then each remaining voter once.
It committed one SQL update during each outage, checked catch-up on all
three nodes and verified six distinct stores with the successor ring.
The predecessor ring failed to unwrap every rotated envelope. A cold
majority returned all three updates. This covers a stable three-voter
catalog and a single writer. It does not qualify a concurrent membership
change or a hosted KMS rollout.

### QuePaxa catalog rotation and restart evidence

Use the same stopped-voter plan and approval procedure with
`--backend quepaxa`, the catalog incarnation and separate
`--wal CURRENT_WAL_RING NEXT_WAL_RING` and
`--metadata CURRENT_METADATA_RING NEXT_METADATA_RING` arguments.
Supply `--voter-generation` for a rebuilt disk. Keep both keyrings
available until the journal and projection have each been verified.

Planning and advancing take the metadata host's sibling
`ROOT.metadata-runtime.lock` and, for QuePaxa, the replica's
`ROOT/quepaxa-replica.lock`. Run on the host with the actual replica
root and its parent visible. Stop the voter before planning. A busy lock
means the operation must wait. Never remove or replace the lock files.

Pin the same stable catalog group as for Raft. Use the 32-character
catalog incarnation as the cluster ID. Record three ordered arrays in
`restart.quepaxa_catalog`. For each sample, send a service-authenticated
`POST /internal/v1/catalog/recovery-cut` to that voter with JSON fields
`node` (numeric ID), `incarnation` and `generation` (empty string for
genesis, approved generation for a rebuilt catalog).

1. For `before`, query every voter in ascending node order. Omit
   `index` on the first request and pass its returned index to the others.
2. For `during`, repeat with the surviving voters while the target is
   stopped. Obtain a fresh index from the first survivor.
3. For `after`, query every voter at the exact `during` index. Preserve
   each complete response, including its authenticated log prefix.

Python operator integrations can use
`recovery.replica_roster.collect_quepaxa_catalog_cut(fetch, voters, incarnation, generation, *, offline=None, index=None)`.
Supply ascending numeric voter IDs and a `fetch(node, body)` callback
that returns decoded JSON over the authenticated service connection.
Pass `offline` only during the outage and `index` when collecting the
post-restart sample. The callback owns endpoint selection and retries.

A local quorum read must cover the requested index. A 409 response can
indicate mismatched identity or a compacted prefix. Stop the rollout and
re-establish evidence before continuing. Substituting a newer position
cannot establish agreement at the requested index.

The local encrypted APFS drill for QuePaxa verified all six envelopes,
one committed update per outage and a cold majority read after rotation.
Both backend drills also confirmed that a live voter refuses planning.
These checks cover stable three-voter catalogs. Hosted IAM, managed
disks and concurrent membership changes require separate drills.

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
