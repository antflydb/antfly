# Offline backup inspection

`antfly backup inspect --input snapshot.afb2` emits one JSON report without
creating a table, connecting to a server, fetching media, rendering helpers, or
running producers. Input detection uses bytes, so the filename suffix is not
significant. Supported sources are closed/stable Lite databases, full portable
AFB1/AFB2 archives, and full AFB2 server table bundles containing native or
portable shards. For a portable shard bundle, inspection checks each file against the table
manifest and scans all ranges under one logical-byte budget. Deltas require a base and are not admitted by this interface.

```sh
antfly backup inspect --input snapshot.aflite \
  --destination-capabilities destination.json \
  --max-input-bytes 68719476736 \
  --max-expanded-bytes 137438953472
```

Inspection options cannot be combined with restore target, connection, location,
wait, URL, mode, backup ID, or idempotency options. Successful execution means a
report was emitted; callers must read its completeness and compatibility fields.
An incomplete, blocked, or unknown report is not admission to restore.

This is source inspection, rather than a dry run of a restore request. It does
not initialize a server client or read server credentials. Restore target,
connection and catalog-scope flags are not accepted. The draft
`restore --preflight` spelling has been replaced by `backup inspect`.

## Encrypted Lite files

Inspect a closed encrypted database with its database keyring. The inspector
reads the table inventory and historical schemas from a read-only mount.

```sh
antfly backup inspect --input snapshot.aflite --file-keyring /run/keys/db.json
```

Inspection reports `file_key_required` when the database keyring is omitted
and `file_key_unavailable` when the provider cannot load the referenced key.
In either case the inventory is incomplete. Portable encrypted backup archives
use the separate `--keyring` option below.

A complete, stable scan returns `source.file_protection.file_id` (32 lowercase
hex characters), `source.file_protection.wrapping_key_id`, the page cipher
in `source.file_protection.cipher` and the authenticated file-key envelope
cipher in `source.file_protection.envelope_cipher`. The wrapping key ID identifies
the key that opened this copy, even if the keyring now has a different active
key. Record these fields, `inventory.documents`, `source.sha256`, and the immutable
storage location or object version for each retained copy. A physical rewrap
preserves the file ID and changes the wrapping key and digest. A rekey also
generates a new file ID. Incomplete scans and plaintext inputs have a null
`source.file_protection`.

A retained Lite audit records the scanned document count, including zero
for an empty file. When a retained file and a recovery destination have
the same SHA-256 digest, their observed counts must agree. A count
conflict prevents retirement clearance. Different physical files may
contain the same documents without having matching digests.

## Encrypted backup exports

For a server table backup on a shared filesystem, add `--out snapshot.afe
--keyring /run/keys/backup.json` to the backup or `--export-existing` command.
The client streams the export into a new encrypted file. A portable export
includes its companion manifest inside that file. A native export encloses
the full bundle. The original server backup and its retention policy still
apply. Provision encrypted volumes or bucket encryption for the repository.

To protect a previously exported archive, keep its adjacent companion
alongside it. Set `SOURCE_SHA256` to the archive digest recorded in your
trusted recovery inventory at export time.

```sh
antfly backup encrypt --input snapshot.afb --out snapshot.afe --keyring /run/keys/backup.json \
  --source-sha256 "$SOURCE_SHA256"
antfly backup inspect --input snapshot.afe --keyring /run/keys/backup.json --staging-dir /secure/work
antfly restore --input snapshot.afe --source-sha256 "$CIPHERTEXT_SHA256" \
  --keyring /run/keys/backup.json --staging-dir /secure/work \
  --table recovered --connection backups --location file:///srv/backups
```

For restore, set `CIPHERTEXT_SHA256` from the trusted record of the
selected AFE file. Capture it when publishing that file using the
`sha256` field from `antfly backup verify`. A plaintext AFB digest cannot
identify the encrypted generation.

The optional `--source-sha256` flag on `encrypt`, `rewrap`, `rekey` and `restore --input`
takes 64 hexadecimal characters. It covers the entire input file. For
`encrypt`, separately protect the companion and its association with the
archive. For either rotation command, use the ciphertext digest of the
selected AFE generation from your inventory. After rotation, record a
new digest even when the encrypted payload frames are unchanged. A
mismatch stops publication and leaves the input in place.

Mount a recovery keyring readable only by the backup or recovery identity.
Its JSON object has an `active` key ID and a `keys` array. Each entry has an
`id` and a `key` containing 64 hexadecimal digits from 32 random bytes.
New exports use the active key. Retain older entries for archives that
reference them. To change the wrapping key on a retained archive, use
`antfly backup rewrap --input snapshot.afe --out rotated.afe --keyring OLD --new-keyring NEW`.
It verifies every frame while copying the encrypted payload and wraps the
same archive data key for the new recovery identity. Verify the rotated
archive under that identity before retiring either the original or its key.
To replace the archive data key itself, use
`antfly backup rekey --input snapshot.afe --out fresh.afe --keyring OLD --new-keyring NEW`.
It streams authenticated plaintext frames in memory into a fresh archive with a new
ID and data key. The original archive and any copies still use the old data key.
Back up the keyring separately from the encrypted archive.

Inspection and server input restore read portable AFBs directly from the
authenticated archive. For a multi-shard bundle they verify the complete
blob inventory and footer before reading the logical shards. Server restore
writes the portable shards and manifest to the configured backup repository.
Server input restore of a full native bundle inside AFE checks the shard trees
directly from the authenticated archive and writes the files to that repository.
Protect the repository with filesystem or object-store encryption.

Lite promotion and server restore of an ordinary single-file portable AFB
use encrypted temporary storage. Each attempt keeps its own key in memory.
Use `--staging-dir` to choose a private directory with enough free space
for the export plus a 16-byte tag per full 64 KiB page. The published AFB
and table manifest still require encryption at the destination.

For full native AFB2 bundles, with or without AFE, inspection validates shard trees and reads
ordinary and managed physical checkpoints and table definitions directly from
the authenticated archive. It also reads legacy logical shard images directly from AFE and
decodes one shard at a time into a temporary database. A fresh in-memory key
protects that database's journal, manifest, and runs. Choose a private
`--staging-dir` for those temporary databases.

Inspection and server input restore read full native AFB2 bundles without
extracting a temporary file tree. For plaintext input the verifier keeps
page digests in memory to detect changes when it rereads a range. Use a
trusted archive source. These digests cannot authenticate the sender.
Protect the source and destination with storage encryption.

The archive keyring authenticates the enclosing AFE stream. The inspector
reports the authenticated inner source and companion identities. A missing
keyring argument produces an incomplete report with `backup_key_required`.
Damaged authenticated data or a wrong key produces `encrypted_input_invalid`.

### Inspect managed native primaries

Native checkpoints with a managed directory key require the primary recovery
keyring and the expected directory owner for each protected shard. The archive
keyring opens the surrounding AFE stream independently.

```sh
antfly backup inspect --input snapshot.afe --keyring /run/keys/backup.json \
  --native-primary-keyring /run/keys/table-primary.json \
  --native-primary-owners /run/recovery/native-primary-owners.json
```

Supply the owner bindings from a trusted recovery catalog or the source
deployment's recorded owner assignments. Each `group_id` identifies the
original backup shard. Use the owner of the captured primary, which can vary
between voters of a group.

```json
{"version":1,"shards":[{"group_id":9,"owner":"recorded-owner-for-shard-9"}]}
```

An incomplete report carries `native_checkpoint_key_required` if a protected
shard needs its keyring or owner binding, `native_checkpoint_key_unavailable`
if the provider cannot load the referenced key, or
`native_checkpoint_key_invalid` if the expected owner or key cannot
authenticate the checkpoint. The inspector rejects owner bindings that refer
to absent or plaintext shards. It counts primary documents and relational
rows in the inventory. Retained secondary indexes and artifacts still need
restore verification before the recovered table serves traffic.

A complete scan with the native-primary arguments reports
`source.native_primary_protection`, which lists each authenticated shard's
`group_id`, `wrapping_key_id`, and `envelope_sha256`, along with its
envelope and manifest ciphers, the number of runs per cipher, and
`projection_ciphers` counts for classified artifacts. Coverage includes
enrolled text catalog and WAL checkpoints, text segments, sparse and
dense compatibility LSM checkpoints, LEANN graphs, posting segments,
and exact and source vector blocks. It also authenticates the captured
`CURRENT` controls for exact vectors, source vectors, and posting segments,
then checks each active or sealed WAL extent through its recorded commit
boundary. The report counts each extent once and totals the authenticated
records by cipher under `projection_ciphers.wal_ciphers`. Antfly verifies the
shard tree against the table bundle and authenticates file formats under
their mounted directory and index scopes. For AFE input it also
reports `source.archive_protection`, including the wrapping key, archive
cipher, stream ID, and SHA-256 and size of the exact ciphertext. The existing
`source.sha256` still identifies the inner source. Incomplete scans return
null for both key evidence fields.

### Verify a retained encrypted archive

Run this check under the recovery identity for each retained copy.

```sh
antfly backup verify --input snapshot.afe --keyring /run/keys/recovery.json
```

The command reads the ciphertext once, authenticates the key envelope,
companion manifest, every data frame, the terminal frame and physical EOF.
It writes no decrypted files. On success its JSON records the ciphertext
SHA-256 and size, authenticated stream ID and wrapping key ID, and the
manifest and payload byte counts. The `payload_format` field recognizes
embedded database payloads as `embedded`, `managed_embedded` or
`unknown_embedded`. It reports `other` for payloads outside that format.
Rewrapping changes the ciphertext digest
and preserves the stream ID. Rekeying generates a new stream ID. Record the
result with the storage object's version or immutable location when assessing
which retained copies still require an old key. Use a restore drill to
verify engine and destination compatibility.

The default input limit is 64 GiB and the default combined manifest and
payload limit is 128 GiB. Use `--max-input-bytes` and `--max-expanded-bytes`
to select limits for the archive being checked.

### Resume observation of an admitted restore

Use a stable `--idempotency-key` for retries of the same restore request.
For automation, submit without `--wait` and save the returned `job_id`
alongside the verified archive identity. Pass the ID as a string without
converting it to a number. Query the job or wait for its terminal state by
adding `--wait` or `--wait-timeout`.

```sh
antfly --no-agent --output json restore --job-id "$JOB_ID" --url "$CLUSTER_URL"
```

This command reads the existing job. It needs access to the cluster API.
A wait timeout after admission exits with an error and prints the job
record known at the start of the wait. Fetch the job again to get current
progress. For an isolated drill, check `phase`, the expected
`published_table_count` and `completed_table_count`, and that
`durability_pending_table_count` is zero before recording recovery as
verified. Staged restores report their final counts after the generation
is durably published and the job succeeds. Keep each job associated with
the immutable archive version or ciphertext digest verified separately.

### Check a retention inventory before retiring a wrapping key

Export the list of surviving versions from your retention catalog, including
off-site copies and replicas. Stage those versions read-only. Supply a version
1 JSON inventory with a nonempty `copies` array. Each entry contains a unique
`ref` identifying the immutable version, its local `path` (relative to the
inventory or absolute), `format` (`aflite`, `afe`, `managed_afe`, `directory_key`,
`artifact_root`, `pgwire_spool`, `lake_cache_key`,
`directory_primary_checkpoint`, `directory_wal_segment`, `directory_manifest_artifact`,
`directory_index_artifact`, `raft_cohort_snapshot`, `raft_cohort_selection`,
`raft_rotation_capture`, `raft_physical_generation`, `raft_ordinary_state`,
`raft_managed_primary`, `native_return_bundle`, `native_primary_afe` or
`native_repository`), and the lowercase
`sha256` recorded when the copy
entered retention. Keep the catalog
and its digests independently of the files being checked. For a retained
`directory.key`, also supply the directory's enrolled `owner` from the
catalog. Record each independently wrapped directory, including shard owners.

Keep recovery keyrings, signature sets and policies fixed until the audit
finishes, including those outside the staged roots. After the repository
and directory scans, the verifier rechecks each copy's inputs. A changed
input produces `source_changed` and blocks retirement. Repeat the audit
with a consistent set of inputs before acting on its results.

For AFE, AFLite, artifact roots, replication spools, lake caches or directory envelope copies that need different keyrings,
set `recovery_profile` on each inventory entry and supply a trusted
`--keyring-profiles` JSON file. Each named profile contains `keyring` with an
absolute path or a path relative to the profile file. An unknown profile
makes the copy unverified. Entries without a profile still use the keyring
specified for their format on the command line.

Keep confirmed destructions in the inventory with `disposition` set to
`destroyed`. Supply a separately trusted `--destruction-records` JSON
file keyed by inventory `ref`. Each record contains the copy's `format`
and `sha256`, a UTC `confirmed_at` timestamp such as `2026-12-10T08:00:00Z`,
the `receipt` file path relative to the records file or absolute, and the
`receipt_sha256` of that file. The operator provisions records after verifying
the provider's confirmation for the exact immutable copy. The audit checks
the pinned receipt bytes and that the staged copy is absent. For a native
repository entry it checks absence of the named manifest within the
repository. A missing copy with no valid record remains unverified even
after the retention deadline. The report records both the receipt digest and
the digest of the supplied records file.

#### Filesystem artifact and logical replication roots

Stop the writers or take a consistent immutable snapshot. Include the whole
directory, including hidden files and the empty `artifact.key.lock`. Supply
the namespace from provisioning and the keyring authorized for this copy.
The native commands take a shared lock against envelope rotation. They do
not stop publishers or fence collection.

```sh
antfly storage verify-artifacts /retained/indexes "$INDEX_NAMESPACE" /keys/indexes.json
antfly storage verify-pgwire-spool /retained/spool "$SPOOL_NAMESPACE" /keys/replication.json
```

At capture time, record `format`, `namespace`, `sha256` and
`envelope_sha256` from each JSON result alongside its `ref` and `path`.
Keep these pins in an independently trusted inventory. Use `artifact_root`
for the provisioned filesystem object directory and `pgwire_spool` for the
replication spool. Pinning an already incomplete directory cannot detect
a prior deletion. Confirm the required publications and slots against the
catalog before accepting a recovery copy.

```sh
python3 scripts/verify_retained_backup_keys.py /retained/inventory.json \
  --artifact-keyring /keys/indexes.json --spool-keyring /keys/replication.json \
  --retiring-key "$OLD_KEY_ID"
```

To retire a root data key, copy the entire `data_key_id` from the
verification report into `--retiring-key`. You can repeat the option with
the old `wrapping_key_id` to check both targets. Include both exact strings
in the scope's `retiring_keys` and the fleet's `fleet_retiring_keys` for
a combined plan. Inspect each key's dependencies in `fleet.keys`.

The data-key ID starts with `artifact-data:v1:` followed by the lowercase
hex HMAC-SHA-256 of the ASCII string `antfly/artifact-data-key-id/v1`
under the root key. This lets operators correlate copies without exporting
the key. Rewrapping preserves this ID. A fully rekeyed artifact root has a
different ID. A changed spool namespace alone cannot establish a key
change because the namespace also incorporates the inventory incarnation.
Rerun older root audits and recovery drills that lack `data_key_id` before
using them in retirement plans. The on-disk format and inventory pins
are unchanged.

The verifier authenticates the envelope, checks its namespace, reads every
object through authenticated pages and compares its logical SHA-256 to
the stored ETag or spool identity. It hashes all regular files, including
the envelope, locks and upload inventory. For each file the leaf is
SHA-256 over its relative path bytes followed by the 32-byte file digest.
The tree digest is SHA-256 over `antfly/artifact-inventory/v1`, a zero byte
and the sorted binary leaf hashes. No keys or decrypted payloads are
included in the report. Empty directories do not affect this digest.

For fleet retirement, [pin a recovery report](s3-storage.md#recovering-filesystem-artifacts-and-replication-spools)
from an independent restore of every retained root, including older
generations that still use the previous wrapping key.

The default input bound is 64 GiB of files per root. Use
`--max-input-bytes` for larger snapshots. The scan supports up to 2,097,152
files per root. It rejects symlinks, unknown payload paths and unfinished
object uploads. The audit reads ciphertext separately from payload
verification. The local verifier scans metadata before and after native
verification and again before issuing the final report. It retains one
fingerprint per root covering names, file and directory identities, sizes
and modification and change times. The scan sorts child hashes within
each directory, so wide directories require more temporary memory.
This local fingerprint is separate from the portable tree digest.
Keep evidence for each independent copy. A rewrap changes both digests.
A previously captured copy still depends on its own envelope.

`--retiring-archive-cipher` checks both the envelope cipher and the
authenticated per-object cipher counts. A matching key or cipher returns
exit 1 and incomplete verification returns exit 2. A clear result applies
only to the inventoried copies. Check recovery of the catalog, upload
fences, publication references and replication slots separately.

#### Disposable lake range caches

For each reader using an external cache keyring, stop the reader and run
`antfly storage verify-lake-cache-key "$root" "$ring"` at the original
configured cache root. The command needs exclusive access to the existing
`encrypted-v1/OWNER.lock`. Moving a cache changes its owner identity.

At enrollment, record a distinct `ref` per reader, `format` of
`lake_cache_key`, the configured root as `path`, and the returned `owner`
and `sha256` in a trusted inventory. The digest covers
`encrypted-v1/lake-range.key`. Pin the inventory in the fleet plan.
Readers on different hosts can share a path and owner digest while using
different envelopes.

```sh
python3 scripts/verify_retained_backup_keys.py /retained/readers.json \
  --lake-cache-keyring "$ring" --retiring-key "$OLD_KEY_ID"
```

A retained cache blocks retirement of its wrapping key. Rewrap it and
record the verified replacement digest through the trusted catalog update
process, or discard the disposable cache and record its destruction.
An outdated digest makes the audit unverified even with the correct new
keyring. The fleet check requires no backup replay for a disposable cache.

The audit authenticates the envelope. Readers authenticate individual
ranges on demand. Rewrapping preserves the AES-256-GCM ranges and restart
inventory, so `--retiring-archive-cipher aes256-gcm` continues to report a
dependency while that cache is retained.

#### Directory envelopes

A single directory envelope can be checked directly with
`antfly storage verify-directory-key <directory.key> <owner-id> <keyring>`.
The JSON report includes the authenticated store ID, wrapping key ID, index
format and digest of the exact envelope bytes.

For a named table in an embedded directory, use the root owner ID and
append `--table-id N` to derive the table owner from its stable numeric
catalog ID. Take the ID from the independent catalog. Check the physical
primary path separately. A rename preserves the ID. For example, to rotate
table 2 with its writer stopped, verify its envelope before and after the
change and compare `store_id` and `wrapping_key_id`.

```sh
primary=/secure/patients/embedded/tables/2
antfly storage verify-directory-key "$primary/directory.key" cluster-83 /keys/current.json --table-id 2
antfly storage rewrap-directory-primary "$primary" cluster-83 /keys/current.json /keys/next.json --table-id 2
antfly storage verify-directory-key "$primary/directory.key" cluster-83 /keys/next.json --table-id 2
```

Repeat for every named table. For the root primary omit `--table-id`.
A root rewrap leaves named table envelopes and retained copies unchanged.
During a partial rotation, use a keyring containing both recipients to
reopen the store. Retry interrupted commands with the same replacement
recipient. Cold-open the root and all named tables with only the new key
before retiring the old key, and reconcile retained copies separately.

### Verify a Raft handoff

Use the approved rolling stage and a separate capture from the Raft hosts.
The stage contains only `groups` and `placement`. For example, a swap of
voter 3 for voter 4 in group 3021 has this joint stage.

```json
{
  "groups": {
    "3021": {
      "voters": ["1", "2", "4"],
      "quorum": 2,
      "outgoing": {"voters": ["1", "2", "3"], "quorum": 2}
    }
  },
  "placement": {
    "backend": "raft",
    "generations": {"3021": {"1": 0, "2": 0, "3": 0, "4": 0}}
  }
}
```

For an ordinary encrypted Raft data group, send an authenticated
`POST /internal/v1/raft/committed-placement-v1` to each data node directly.
For example, send `{"group_id":3021,"node_id":3}` to the listener for
node 3. This read requires an internal service credential even during
legacy authentication rollout. Use the approved authenticated transport
for that host and disable redirects. A successful response is one JSON
observation. The host obtains the relocation generation from its admitted
placement and the voting sets and indexes from the local Raft owner.
Never use the public load balancer for these reads.

A busy owner or unavailable WAL returns 503. A wrong voter, a learner
outside the outgoing set, an unknown placement or a configuration entry
no longer available after compaction returns 409. Stop the handoff if
the intended joint configuration cannot be observed. A snapshot index
is not a substitute for the configuration entry.

The [collector](../../scripts/recovery/raft_placement.py) accepts a pinned
stage and an operator-supplied request function. Call
`collect(stage, request, timeout=30)`. The callback receives the numeric
node ID, method, path, JSON bytes and keyword arguments `timeout` and
`max_bytes`. It must authenticate the peer, require success, enforce the
read limits and return response bytes. For a verified placement endpoint
returning 503, raise `recovery.raft_placement.PlacementBusy`. The collector
discards the partial round and starts again at the first voter. It retries
at most ten times with delays from 50 ms up to one second, all within the
original deadline. Authentication failures, conflicting reports and 409
responses must stop collection. Prefer collecting the joint stage before
exit and retaining its pin independently.

When restarting a voter during joint consensus, save three raw captures
under the same approved joint stage. Run `collect` before stopping the
voter and after it rejoins. While voter 3 is offline, for example, call
`collect_during_restart(jointStage, request, offline=3, timeout=30)`.
Keep the original incoming and outgoing voter sets. Only the stopped
voter is omitted from the responses. For each affected group, wait for
a majority on each side to apply at least the highest pre-stop index.

Store the three arrays in a JSON object with keys `before`, `during` and
`after`. Verify the file against its independently retained digest.

```sh
python3 scripts/verify_raft_placement.py \
  --stage joint.json --stage-sha256 "$JOINT_SHA256" \
  --reports restart.json --reports-sha256 "$RESTART_SHA256" \
  --restarting-voter 3
```

Copy the resulting three placement fields into the restart receipt. Record
continuous readiness separately in `ready_during`. The
[rolling verifier](s3-storage.md#resuming-rolling-recovery-checks) counts
only continuously ready voters toward those majorities. The returning
voter must reach the highest applied index observed during its outage in
each affected group before the local read. Retain the captures before leaving
joint consensus. A later handoff observation cannot reconstruct them.

If the reconciler already exited, call
`collect_after_exit([jointStage, stableStage], request, timeout=30)`.
The collector checks the stable voters first. For the changed group it
then requests the retained joint observation on **every** member of the
union, including the demoted learner. For example, it sends
`{"group_id":3021,"node_id":3,"prior_to_exit":9}` when the stable voters
agree on exit entry 9. Unchanged groups use the same current observations
in both stages. A busy response restarts the entire pair. Save the returned
arrays in joint then stable order.

Each host retains at most one in-memory joint configuration per admitted
encrypted group. Collect before a restart, voter removal, reassignment,
another membership change or compaction of either configuration entry.
A current stable roster alone cannot establish the prior joint stage.
If any host lacks the observation, use independently pinned evidence
from a live capture or stop the handoff.

When rotating wrapping keys during a voter swap, save and verify both
captures before stopping the first host after exit. This includes a former
leader after a leadership transfer. A successful directory rewrap proves
neither that the prior membership can still be observed nor that all
retained copies have been rewrapped.

Collect a JSON array with one observation per group and voter, including
outgoing-only voters. Each observation contains numeric `group_id`, `node_id`,
`relocation_generation`, `membership_index`, `applied_index` and ordered
numeric arrays `voters` and `outgoing`. Use the index of the committed
configuration entry. Each voter must have applied that entry. For a stable
stage omit the group's `outgoing` object and report an empty outgoing array.
Remove outgoing-only voters from that group's generation map. Keep them
in the separate inventory of retained stores.

For a joint entry and stable exit between restarts, use the same command
with two JSON arrays. The stage file contains `[jointStage, stableStage]`.
The reports file contains `[jointReports, stableReports]`, where each item
is a full array of voter observations. Pin each complete file. The verifier
emits two ordered results only if exactly one group exits joint consensus,
the surviving placements agree, and the exit follows the joint observations.
Attach each result to its corresponding rolling transition.

If collection spans an operator restart, retain the joint array and
record its digest independently before exit. Pass the original file as
`--joint-reports joint.json --joint-reports-sha256 "$JOINT_SHA256"` and
supply only the stable array in `--reports` with its own digest. Keep the
same approved stage pair. The verifier checks both captures before
emitting either result.

```sh
python3 scripts/verify_raft_placement.py \
  --stage stage.json --stage-sha256 "$APPROVED_STAGE_SHA256" \
  --reports reports.json --reports-sha256 "$CAPTURE_SHA256"
```

Pass the resulting `committed_placements` to the rolling transition check
unchanged. The fleet verifier rechecks both log indexes before a restart
and again at retirement. It rejects a stable exit at or below any joint
voter's last reported applied position, even across separate restarts.
Keep the raw reports and both digests with the recovery record. The verifier
checks agreement and coverage. The collector must authenticate the hosts,
bind the capture to the intended cluster and establish freshness. Never
derive observations from the desired catalog placement.

### Account for retained experimental transfer artifacts

Raft and QuePaxa do not support transitions between them. If a development
run left an offline source bundle, donor disks or restored voters, inventory
each in a separate scope. The source copies still require their original
keys. The [return inventory procedure](../../zig/ENCRYPTION.md#inventory-of-retained-experimental-transfer-artifacts)
shows how to collect the bundle and verify its transfer keys.

For a retained donor scope, record the original catalog incarnation,
the approved source roster and the register of surviving directory
envelopes. Run [the data collector](../../scripts/collect_quepaxa_data_inventory.py)
with `--retained-only`, one `--approved-return FILE GROUP SHA256` per
group and `--replica-envelopes FILE SHA256`. List all donors under
`--retired-members`. Pass each physical donor separately with
`--retained NODE DIRECTORY ROOT_ID WAL_PROFILE DATA_PROFILE PRIMARY_PROFILE`.
For an unchanged roster use the original shard assignments.

If a full-history repair replaced one voter before return, include the
departing voter and its replacement. Supply `--disk-shard ROOT GROUP APPLICATION EPOCH`
for each placement. List both epochs on a survivor that still holds both
journals. Include each sealed history with `--history ROOT APPLICATION PROFILE PIN_FILE`.
Keep the original activation and cutover files and their independently
approved SHA-256 digests. A replacement cannot vouch for the predecessor's
retained disk.

For each such group, add the following arguments to
[`verify_retained_backup_keys.py`](../../scripts/verify_retained_backup_keys.py).

```sh
--retained-return-lineage "$APPROVED_RETURN_SHA256" \
  "$ACTIVATION_FILE" "$ACTIVATION_SHA256" "$CUTOVER_FILE" "$CUTOVER_SHA256"
```

Provide `ANTFLY_QUEPAXA_PEER_KEY` through the verification process's
protected environment. Keep it out of the report and command line.
The audit calls `antfly storage verify-native-return-lineage` to verify
the retained journals against the approved records and physical roots.
Resolve pending journal reclamation and incomplete archive publication
before retrying. Each donor's key dependency still blocks retirement.
A donor audit can also return `voter_recovery_required` when the candidate
key is absent.

The fleet plan needs `require_audit_pins` and the pinned register and
audit report for the donor scope. Map the donor scope ID to the approved
plan digests in `voter_recovery.retained_quepaxa_returns` and list its
directory references in `voter_recovery.retained_directories`.
For repaired groups also set `voter_recovery.retained_quepaxa_successors`.
Key this map by approved return digest. Each entry contains
`activation_sha256` and `cutover_sha256` from the approved files.
Verify the live Raft members under the original catalog incarnation.
Use an authenticated snapshot transfer check for each active WAL.
The `native_return` field in the snapshot report binds the cut,
approved plan digest and the count and digest of imported Raft receipt
records. Compare `receipt_set_sha256` with the approved source plan's
`receipts_sha256` on every voter. The count must agree across the roster
and cannot exceed 4,096. Later local receipts stay outside this digest.
A copy under
`snapshots/retained` keeps its key dependencies and supplies no evidence
that a voter can reopen an active checkpoint.

### Verify a QuePaxa handoff

Before replacing a voter, record both ordered physical assignments and
the root IDs from approved inventory. After activation, capture the
authenticated system catalog responses from every metadata voter. Query
`quepaxa_successor_plan` and `quepaxa_successor_ready_cut` for the same
`group` and `predecessor_epoch`. Repeat the second query with
`active: true`. Save one JSON object keyed by decimal metadata voter ID.
Each value contains the three response objects under `plan`, `ready` and
`active` respectively. Preserve integer precision, including 128-bit root
incarnations. Pin the file digest in trusted recovery records.

For example, verify the transition from epoch 7 for group 42 and
application 91. Supply the catalog incarnation and the 32-character
root IDs from inventory in disk byte order. Use the digest saved at
capture time.

```sh
python3 scripts/verify_quepaxa_activation.py observations.json \
  --sha256 "$observations_sha256" --incarnation "$incarnation" \
  --metadata-voters 1 2 3 --shard 42 91 7 \
  --predecessor 4 "$root4" --predecessor 5 "$root5" --predecessor 6 "$root6" \
  --successor 4 "$root4" --successor 5 "$root5" --successor 7 "$root7" \
  > ready-cut.json
```

Use the output only on exit code zero. The verifier recomputes the
ordered plan digest, compares both voter sets by physical root and
requires every ready and active cut to agree. The engine verifies
successor signatures during activation. The offline check trusts the
authenticated capture and its independent digest. It cannot establish
who collected the responses. Keep the original receipt with the
retention record and compare it again after cold recovery.

For a single reserved plan that has not reached readiness, add `--pending`.
Every metadata voter must return the plan and explicit JSON `null` values
for both `ready` and `active`. A missing response is insufficient. The
result contains `"status": "pending"` and a lowercase hex `plan_digest`.
Keep this digest with the approved roster. The result cannot authorize
replay or retirement.

After a restart, capture the responses again and independently pin that
file's SHA-256. Supply `--expected-plan-digest "$plan_digest"` with the
new capture and the original placement arguments. Keep `--pending` for a
still-pending plan. Omit it to require matching ready and active receipts.
If only the ready cut exists, wait for activation before accepting a replay
cut. A majority can certify readiness while one incoming voter is offline.
Check the applied membership of each voter separately.

For consecutive replacements, store the captures in a JSON array in
handoff order. Approve the digest of the entire array. Pass one `--via`
argument per intermediate roster, with alternating voter IDs and root
IDs. The epoch in `--shard` identifies the first predecessor. For example,
the following two handoffs remove voter 6 and then voter 4.

```sh
python3 scripts/verify_quepaxa_activation.py chain.json \
  --sha256 "$chain_sha256" --incarnation "$incarnation" \
  --metadata-voters 1 2 3 --shard 42 91 7 \
  --predecessor 4 "$root4" --predecessor 5 "$root5" --predecessor 6 "$root6" \
  --via 4 "$root4" 5 "$root5" 7 "$root7" \
  --successor 5 "$root5" --successor 7 "$root7" --successor 8 "$root8" \
  > ready-cuts.json
```

When the original reservation digests are available, repeat
`--expected-plan-digest` once per handoff in epoch order. A partial,
reordered or extra list fails verification. The verifier emits the ordered
array of cuts only after checking every step. The previous successor and next predecessor must agree on the
ordered node, store, root and public key assignments, application, table,
group and reservation scope. Epochs must be consecutive and seal indexes
must increase. When a root reappears after a gap, its public key, node
and store must still match. A replacement identity requires a new root
and key. Match each retained archive to the cut for its own group
and predecessor epoch. The single-handoff command keeps its object output.

For an active placement with a compacted WAL, use a stopped voter or an
immutable copy. Supply the approved catalog incarnation as 64 lowercase
hex digits, the application ID, group ID and placement epoch. Set
`ANTFLY_QUEPAXA_PEER_KEY`, `ANTFLY_QUEPAXA_DATA_SNAPSHOT_KEYRING` and
`ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE` in the recovery environment.

```sh
antfly storage verify-quepaxa-compaction "$voter_directory" "$incarnation_hex" "$application" "$group" "$epoch"
```

The voter directory contains `quepaxa-voter-wal.v1` after local compaction.
For a successor with an inherited snapshot and no local selector, use the
directory containing both `wal/` and `quepaxa-compaction-snapshot.v1`.
The command authenticates the transfer package and identifies its nested
keys. Verify the WAL separately and cold-start the voter before declaring
recovery successful.

Use `collect_quepaxa_data_inventory.py` with the Python `blake3` package
installed to capture `quepaxa_generation` and `quepaxa_package_sha256` on
the WAL inventory row. Pin the inventory independently before rotation.
The inventory checks the BLAKE3 checksums of settled application
checkpoints and result archive headers. Within one catalog, checkpoints,
archive headers and selected snapshot or WAL anchors at the same group,
application, epoch and index must agree on the prefix hash. The kind data
and volume drills also compare checkpoint prefixes across voter
observations and require Python `blake3`. Cold recovery still needs to verify
the prefix against the authenticated log and read the stored rows.

Fleet reconciliation compares selected WAL and snapshot positions with
sealed predecessor histories across independently audited volumes. A
successor retains the original log prefixes, so two observations at the
same index must agree even across membership epochs. Each later seal must
leave at least one log slot for each intervening epoch.

For `catalog-placements-v1`, the highest audited position for each catalog,
application and group appears as `quepaxa_recovery_floor` on the live WAL
entries in `voter_key_index`. A retained disk can raise this floor. Every
serving voter must reach it before the next restart, and a voter exactly
at that index must report the same prefix. A detached disk contributes
evidence without becoming a serving voter.

Set `voter_recovery.verify_restart_files` to `true` when the verifier
can read every voter mount. For QuePaxa `catalog-placements-v1` plans
the verifier reads the serving replicas' `quepaxa-applied.v1` files from
the selected WAL generations. It checks the last verified membership
until the handoff proof is accepted, then checks the incoming roster.
The final mounted sample must reach the positions in the final read
report. A changed cursor during checkpoint publication invalidates that
observation. Collect a fresh sample before retrying the decision.

Keep the entire rolling checkpoint in trusted operator storage. Each mounted
QuePaxa step records `mounted_data_checkpoints` for the serving roster.
On resume the verifier replays these positions after the corresponding
receipts and before accepting a later restart. A disk that was ahead of
the last receipt must preserve that progress. A fresh sample may advance
without changing the report. The final retirement check also has to reach
the saved positions. An older checkpoint without the mounted positions
cannot resume this mode.
See the [rolling restart procedure](s3-storage.md) for pre-stop checks.

For an installed snapshot (`QWG2`), the collector records the package’s
32-byte authentication tag as lowercase hex in `quepaxa_generation.install_tag`.
Keep this field through rotation and restore. Each settled checkpoint must
retain the original snapshot index and tag even after later writes.
The verifier recomputes the selector digest from the generation ID, cuts
and checkpoint mode. Shared and copied checkpoints (`QWG1` and `QWG3`)
omit `install_tag` because their cursor can refer to an earlier snapshot.

For an inherited snapshot, the local generation ID, selector digest and
local cut are null. All layouts require the snapshot coordinates, scope
and package digest. Extra downloads and unpublished snapshots block
clearance. Resolve them through voter recovery before repeating the audit.

On a disposable encrypted volume, the `installed` case of
`test_quepaxa_compacted_consensus_key_retirement` restores a stopped
receiver image after both donors compact. It checks the installed claim
after a new write, rewraps the WAL and data keys, and reopens each voter.
The drill also checks that a receipt naming a different tag blocks
retirement even when its checksum is valid.

Before stopping the first voter, check each successor keyring against the
selected snapshot as well as the live WAL. The rolling checkpoint lists
each nested key under `voter_key_index` with its `transfer_role`,
`package_sha256`, `backend`, `group`, `transfer_scope` and `snapshot_index`.
For QuePaxa, compare `generation_id` and `selector_sha256` with the selected
journal. Both fields are null for an inherited snapshot without a selector.
The next voter's `required_keys` includes these keys.
Rewrapping the WAL leaves the snapshot package and its dependencies intact.
A changed package requires a new audit and restart plan.

For a closed, immutable QuePaxa predecessor archive, verify the sealed
history before and after changing the WAL wrapping key. Supply the SHA-256
of the exact `archive.v1.json` bytes from a trusted retention record and the
independently saved catalog ready cut for the same transition. Computing
a fresh digest from an untrusted restore would lose the binding to the
original voter. For archives carrying a snapshot or handoff package,
supply the historical peer key in
`ANTFLY_QUEPAXA_PEER_KEY`, the transfer keyring path in
`ANTFLY_QUEPAXA_DATA_SNAPSHOT_KEYRING` and the approved scope in
`ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE`.

```sh
antfly storage verify-quepaxa-history "$archive" /keys/wal.json "$manifest_sha256" < ready-cut.json
```

The command opens the encrypted journal read-only, checks the group,
predecessor epoch, cut index and hash, and replays the successor decision
against the approved plan digest. It also verifies any retained snapshot or handoff
package. Compare the reported voter and envelope store ID against inventory.
After rewrap, repeat with a keyring containing only the replacement and
check the wrapping key ID. A successful report covers one three- or
five-voter group's archived voter. Recovery of the active cluster and
application data still needs a separate cold restore drill.

For every surviving `directory_key` with a `quepaxa-history-archive/`
owner, stage the entire archive and set `path` to its
`wal/directory.key`. Include a `quepaxa_history` object in the inventory.
Record `node` (predecessor voter ID), `voters` (3 or 5), `compacted`
(boolean), `manifest_sha256` (the retention pin) and `ready` (the
original ready-cut JSON object including the successor plan digest).
Keep `sha256` on the parent entry bound to the envelope. Rewrap changes
that digest while preserving the manifest pin and catalog cut.
The disk collector rejects contradictory applications, voter counts or
cuts for a single catalog, group and predecessor epoch. Voters may have
different manifests and compaction states.

Across retained epochs of a group in the same catalog incarnation,
the application stays fixed and every seal advances the log by at least
one slot. Gaps are allowed. For example, if epoch 7 ends at index 33,
epoch 10 must end at index 36 or later. The local and fleet verifiers
check this ordering even when the archives are on different disks.
After a cold restart, the recovered QuePaxa WAL must use the same
application and a later epoch than every sealed predecessor for that
group. A stopped disk captured during cutover may still contain the old
WAL. Keep it in the retained inventory until separately retired.
The QuePaxa data collector and the fleet voter recovery verifier compare
each retained data WAL with the serving placement for the same catalog
incarnation and group. An unsealed outage copy can share the live epoch
or come from an earlier epoch. A newer copy or a different application
blocks clearance. Groups present only on retained disks must still agree
on the application.

For a manifest with either `snapshot` or `handoff`, include `transfer_scope`
(32 lowercase hex digits) and `snapshot_index` in `quepaxa_history`. Pin
the index from that manifest entry. It may precede the final catalog cut.
Set `compacted` to true only for `snapshot`. A `handoff` accompanies a
complete journal and still requires transfer keys. Omit both transfer
fields for a journal with no package.

The audit reports the authenticated payload, primary, witness and any frozen
store under `quepaxa_transfer`. Rewrapping the WAL leaves these dependencies
in place. Keep the historical peer key separately for recovery.

The local audit independently opens the envelope for the inventoried
owner and runs the history verifier with the same WAL keyring. Both
reports must identify the same envelope. The audit watches the archive
tree through the end of the scan and rejects links, unexpected additional
envelopes and changing files. Keep each archive under a separate immutable
root. For either package type the audit process needs the historical peer
key in its environment. Never put that key in the inventory or report.
If different peer keys are required, use separate local audits with the
appropriate recovery environment for each. The fleet verifier compares
the replay evidence to the pinned inventory. A successful envelope check
alone cannot clear an archived voter.

Use the exact directory owner recorded by the voter. Fleet retirement
of sealed QuePaxa history requires an independently pinned inventory
(plan version 3 or later). The local verifier compares archives within
one audit. The fleet verifier also compares them across scopes.
For a given catalog
incarnation, group and predecessor epoch, all archived voters must agree
on the application ID, voter count, successor plan digest, cut index and
cut hash. Voters can have different manifests and compaction states.

Copies of one manifest must agree on the owner, including the node ID,
and on compaction and transfer evidence. An envelope must have the
same owner and wrapping key wherever it appears, including inside a
native primary export. Rewrapping a store preserves its ID and owner.

If these checks disagree locally, the audit exits with code 2 and
reports `unverified` with reason `conflicting_directory_evidence`.
The local audit also applies the fleet checks to retained archives,
snapshot transfers, artifact roots and index files. If identical bytes
produce inconsistent key assignments, identities or cipher evidence,
the audit exits with code 2 and reports `conflicting_retained_evidence`.
Individual copy results still show known dependencies. Resolve the
disagreement and repeat the audit before retiring any key. These checks
cannot detect a voter omitted from every inventory.

For an AFE export of managed native primaries, use `native_primary_afe`.
Pin the exact ciphertext digest in `sha256` and supply
`native_primary_owners` as an array of `{"group_id":9,"owner":"recorded-owner"}`
bindings from the catalog. Use `--archive-keyring` for the export wrapper
and `--directory-keyring` for the primary envelopes, or select independent
named keyrings with `recovery_profile` and `primary_recovery_profile`.
One authenticated inspection checks the archive and every recorded primary
through direct reads from AFE. A complete logical count also supplies
`row_count` for [native primary cold restore evidence](s3-storage.md#native-primary-cold-restore-evidence).
An incomplete count can support key inventory alone. Repeat the inspection
with complete counts before qualifying recovery. Legacy logical shards use an encrypted temporary
database in the configured `--staging-dir`. A match on either
layer returns exit 1. An incomplete scan or mismatched digest returns exit 2.
This entry covers wrapping keys for the archive and native primaries.
For `--retiring-archive-cipher`, the audit also checks the archive payload
and key envelope, primary envelopes, each primary manifest and run, and the classified
projection and vector artifacts, including committed WAL records named
by authenticated controls. Backup inspection reports the HBC posting
`AUTHORITY` marker under `projection_ciphers.cipher_free_controls` after
verifying its MAC with the captured directory key. A native shard with a
coordinator export receipt reports `export_receipt_verified` when that
receipt has the expected format and accounts for the extra bytes in the
verified shard tree. The receipt has no payload cipher. A listed cipher found
in any checked component blocks retirement even when other artifacts remain
unclassified. If the scan finds no listed cipher and some artifacts remain
unclassified, the copy is unverified. The report includes
`cipher_scope_complete` and `native_unclassified_artifacts`. Inventory
separate indexes, artifacts, and copies with their corresponding verifiers.
Use independent evidence for field and column policies and for the
cryptography inside external key providers.

For cipher retirement, rerun any native primary audit that omits a
checkpoint, projection or WAL counter. Retain explicit zeros, including
`cipher_free_controls`, `wal_extents` and both counts under `wal_ciphers`.
A positive WAL record count still identifies a dependency when the extent
count is missing or inconsistent. For identical archives, compare the
envelope cipher, per-shard checkpoint and projection summaries, and total
unclassified artifacts across mirrors. Correct any conflicting evidence
before retirement. A key-only audit cannot substitute for cipher coverage.

#### Pin a signed native repository

For a signed `native_repository` copy, set `path` to the local repository
directory and `sha256` to the retained manifest digest. Set `policy` and
`signature_set` to the paths of the independently trusted verifier policy
and retained signature set. Each live entry also requires a `manifest_trust`
object, including when a recovery profile selects the policy. Obtain the
repository ID and generation from the approved version 1 verifier policy
for that backup. Hash each decoded public key separately and hash the
exact retained signature-set file. For example, include this object in
the independently approved inventory entry.

```json
{
  "manifest_trust": {
    "repository_id": "<64 lowercase hex digits>",
    "generation": 3,
    "mldsa_key_sha256": "<SHA-256 of the 2592-byte ML-DSA-87 public key>",
    "slhdsa_key_sha256": "<SHA-256 of the 64-byte SLH-DSA-SHA2-256s public key>",
    "signature_set_sha256": "<SHA-256 of the complete detached signature set>"
  }
}
```

Use lowercase hex for all digests. Take the signer fingerprints from
independently approved enrollment records. Keep the inventory digest
outside the repository. Each repository ID and generation must select
the same two verifiers across fleet scopes. Different manifests may use
different signature sets under one verifier pair. Reformatting a policy
JSON file preserves the verifier identity. Regenerate inventories and
audit receipts that lack these pins before using them for retirement.
The encrypted backup files remain unchanged. Compare the approved record
with the `manifest_trust` object from `antfly backup verify-manifest`.
The repository uses lowercase hexadecimal generation directories, so
generation 42 stores its detached signatures under `attestations/v1/2a/`.

Supply `--manifest-openssl-library`,
`--native-catalog-keyring` and `--archive-keyring`. The audit opens the
manifest by digest and verifies both signatures. It authenticates the
catalog and every named shard object using the repository's immutable
blob paths. The per-copy `wrappers` array lists the key ID and stream ID
for each object. The report records the verifier policy generation and the
number of objects checked. Each retained manifest and signature set is
verified independently. When they reference the same unchanged blob, the
audit can reuse its verification under the same unchanged keyring. This
checks archive wrappers. Use an actual restore to qualify the table data
and any field keys inside the archive.

#### Stage a signed native restore

Use [stage_native_recovery.py](../../scripts/stage_native_recovery.py)
to prepare full native generations on a private encrypted scratch volume.
Start from a read-only repository snapshot and an independently
approved inventory digest. The destination must be a new directory under
a trusted parent. Run the command with the recovery identity.
Supply a trusted OpenSSL library file path for
`--manifest-openssl-library`. Both staging and retained-key audits
track the verifier executable, library, signature sets, policies and
recovery keyrings throughout each invocation. Keep these mounts stable
until the command finishes. File identity checks detect changes during
the operation. Independently approve the binaries and configuration
before running it.

```sh
python3 scripts/stage_native_recovery.py inventory.json \
  --inventory-sha256 "$APPROVED_INVENTORY_SHA256" --ref "$INVENTORY_REF" \
  --destination "$RECOVERY_SCRATCH/repository" --antfly "$ANTFLY_BIN" \
  --manifest-openssl-library "$LIBCRYPTO" \
  --native-catalog-keyring "$CATALOG_KEYRING" --archive-keyring "$SHARD_KEYRING"
```

Select the inventory entry by its `ref`. The signed manifest supplies the
repository backup ID. For entries with a named recovery profile, pass
`--native-recovery-profiles` with the same profiles file as the retention
audit. If the live ref has advanced, pass the original retained ref with
`--reference-file`. Keep that file and the matching completion seal when
archiving a generation. A manifest and its blobs alone cannot be restored.

For a read-only estimate, add `--dry-run` to the command for a new
destination. The `planned` report includes the ordered reference revisions
and generation digests, the number of unique blobs and their total bytes.
This pass reads control files and checks blob sizes. Authentication of
the payloads and verification of both signatures run during staging.

To require the approved plan, hash its exact stdout, including the trailing
newline. Supply `--expect-plan-sha256 "$APPROVED_PLAN_SHA256"` on the
initial copy and every resume or cancellation. Staging recomputes the plan
before copying. Changing a ref revision, destination, archive size limit
or expansion limit invalidates approval. The copy budget can change between
batches. Keep the verification tools, credentials and policy pinned
independently. A plan cannot serve as a published receipt.

Keep the staging report with the audit. Each staged generation includes
the approved `manifest_trust` after the CLI verifies both signatures.
Its `generation_sha256` covers the relative path, byte length and SHA-256
of the ref, completion seal, manifest, signature attestation and every
encrypted blob. Shared blobs contribute to each generation that uses them.

Repeat `--ref` to stage multiple backup IDs with the same repository ID and path,
for example `--ref daily:1 --ref weekly:1`. The command copies shared
blobs once. It authenticates each manifest separately and reuses an
object verification only under the same unchanged recovery keyring.
For historical generations that share a backup ID, use separate
destinations and one `--reference-file` per invocation.

The command checks each ref and seal against its pinned manifest,
streams the selected objects into the new directory and verifies both
signatures and every encrypted object there. Use `--max-input-bytes` and
`--max-expanded-bytes` to bound individual archive objects. It publishes
the entire refs directory in one rename after checking every generation.
The command rechecks the pinned inputs, staged files and directory
membership after syncing the rename and again after syncing removal of
the staging marker. These checks read file identities without copying
the archives again. A change at either point withholds the receipt even
when refs are visible. After resolving the change, use `--resume` if
the marker remains or `--verify-published` if the marker is gone.
Only exit 0 and a JSON status of `staged` qualify the copy for a restore
attempt. A multi-generation response includes a distinct `blob_count`
and a `generations` array in request order. Preserve the original JSON
output. Each staged generation includes a `reference_revision` with the
original integer `generation` and `updated_at_unix_ns` from its repository
ref. Preserve both integers exactly, including nanosecond precision.
Pass the entire output as `staged` to each call to `recovery.native.drill`.
The controller selects the row using the approved inventory entry's
`ref` and records that row with its cold observations. Run one drill
per inventory reference and keep each set of observations separately.
Before opening the repository, independently verify the selected publication
and record its `generation_sha256`. Use
[`generation_digest`](../../scripts/recovery/native.py) on the exact map
of relative POSIX paths to `size_bytes` and `sha256` computed from the
published files. Include the reference, manifest, seal, attestation and
all selected blobs once. For multiple generations, use each generation's
members separately. Compare with the staging output before approving
the pin. Runtime files created by an opener are outside that publication.
The command leaves keyrings and verifier policy outside the repository.

Staging reuses one 1 MiB buffer for comparing existing metadata and
copying blob bytes. It reads each inventory and manifest into memory
with a 64 MiB limit per encoded file. Allow additional memory for decoded
JSON, sorted object references, file identities and verification reports.
Memory use grows with the number of files, even for a small copy budget.

For bounded transfers, add `--max-copy-bytes N` with a positive byte
count. Each invocation copies at most N new blob bytes. Metadata and
verification reads are outside this budget. Exit 3 with `status: pending`
reports the current inventory ref and `copied_blob_bytes` for this call.
No refs are published while pending. Staging verifies signatures and
archive contents only once all selected blobs have been copied. A pending
result therefore supplies no evidence of successful authentication.
On resume, donor blobs may be offline for objects already copied in
full, even before the refs rename. A missing or partial copy still
requires its donor. The staged length determines which bytes to copy.
Staging rechecks donor metadata and any approved plan, then authenticates
the entire selection before publication. Allow time for that final pass.

Set `--timeout` to a positive number of seconds for each generation's
authentication. The default is 900 seconds. If authentication times out
before publication, staging exits 2 without a receipt and keeps the private
copy. Retry with `--resume` and a larger timeout, or stop the unpublished
selection with `--cancel`. A retry rechecks every signature and encrypted
object. It reuses complete staged blobs without reading their payloads
from the donor again.

If staging stops before completion, repeat the command with `--resume`
and the same approved inventory digest, ordered references, reference
file path and destination. Keep the original snapshot mounted read-only.
Use a private directory owned by the recovery identity on a filesystem
that supports directory locking, directory sync and atomic rename. Keep
other writers and repository openers out of the workspace.

The staging marker identifies the interrupted selection. It grants no
trust in the copied bytes. The command copies missing blob tails, checks
metadata against the source and reauthenticates every staged object and
signature. It rejects unexpected entries, links and mismatched metadata.
If publication was interrupted after the refs rename and the marker is
still present, retrying verifies the published files in place.
Keep the donor metadata, detached signatures and recovery configuration
available. Supply the same plan digest if one was approved. The retry
checks the installed blob lengths against that plan and authenticates
every installed object again.

To cancel an **unpublished** selection, stop the active copy or wait
until it returns `pending`. Supply the original ordered references,
destination and inventory digest. Repeat `--reference-file` with its
original path if you used one.

```sh
python3 scripts/stage_native_recovery.py inventory.json \
  --inventory-sha256 "$APPROVED_INVENTORY_SHA256" --ref "$INVENTORY_REF" \
  --destination "$RECOVERY_SCRATCH/repository" --cancel
```

Cancellation takes the exclusive workspace lock and records a terminal
marker. The donor and recovery keys may be offline. If you lose the reply,
repeat the cancellation command. A `cancelled` receipt leaves the partial
files in place. Include those files in retention inventory until the
workspace has been disposed of under your recovery policy. Start a new
restore in a fresh directory. Once refs are published, cancellation fails.

If the marker is gone and you lost the success report, repeat the
original command with `--verify-published` before opening the repository.
Keep the approved inventory, ordered references, source manifests,
ref files, seals, signature sets, verifier policies and recovery keys
available. The original blob files can be offline. Omit `--resume` and
`--max-copy-bytes` for this check.

The verifier takes the directory lock, opens published files read-only,
compares the exact file list and metadata, and verifies the signatures
and encrypted streams again. It returns a fresh staging receipt only
after the whole selection passes. Compare its generation digests to
independently recorded pins. An extra file, leftover marker or missing
generation blocks the receipt. If published bytes fail verification,
start in a new directory. Never use the presence of refs alone as a
recovery receipt.

If the donor repository and signature sets will be unavailable, record
the SHA-256 digest of the successful staging command's exact stdout,
including the final newline. Store that digest with the independently
approved recovery plan before detaching the donor. A pending progress
report cannot serve as the receipt.

Repeat the original command with `--verify-published` and
`--published-receipt-sha256 "$APPROVED_RECEIPT_SHA256"`. Omit
`--reference-file`, `--resume` and `--max-copy-bytes`. Keep the pinned
inventory, ordered references, verifier policy, recovery keys and
verification tools available. This mode reads the published manifests,
refs, seals and attestations from the locked destination. It authenticates
the complete selection and compares the regenerated receipt with the
approved digest. A changed reference revision or selection blocks
acceptance even when the individual manifests still verify. Never derive
the approved digest from the repository under examination.

For the drill, configure a fresh cluster with the historical verifier,
the archive recovery keys and a fresh destination primary policy. Restore
the reported backup ID through the staged filesystem connection. After
the job commits, detach the repository and archive keys, restart the
voters and check known source values. Verify that a new write survives
another cold restart. Record both restarts in the same controller report.
Staging alone provides no cold-recovery receipt or key retirement approval.

### Record native recovery evidence

After the inventory audit, run [the native drill](../../scripts/recovery/native.py)
in the trusted recovery controller. Supply the plan's recovery identity and
scope ID. Pass the staging JSON as `staged`, the independently approved
inventory row as `copy` and its inventory file digest as `inventory_sha256`.
Pass the planned probe as `expected`, omitting `report` and `report_sha256`
until the controller has recorded the observations. The controller checks
the staged generation before submission and checks the destination,
voters and document before the first cold restart. Supply six callbacks.

- `restore()` submits the restore with a unique idempotency key, waits for
  that job ID and returns its terminal JSON from `GET /restore/jobs/{job_id}`.
- `voters()` maps every expected voter name to a unique process incarnation
  such as a pod UID. Use host-qualified process start IDs on multiple hosts.
- `read(key)` returns the document and integer `X-Antfly-Version` from the
  restored table.
- `detach_and_restart()` takes the staged repository and archive keys
  offline and cold restarts every metadata and data voter.
- `write_successor(key)` writes a distinct, preapproved value to that same
  document on the isolated destination and waits for the commit. Reconcile
  an ambiguous result by reading the key before considering another write.
- `restart()` cold restarts every voter again with the staged repository
  and archive keys still offline.

Protect the resulting JSON and pin its exact file digest in the
[local recovery plan](s3-storage.md). Each native probe supplies
`report` (path relative to the plan), `report_sha256`, `generation_sha256`,
`table_name`,
`idempotency_key`, `destination_primary_key_policy_id`,
`manifest_policy_generation`, `voters` (the expected voter names),
`document_key`, `document_sha256` and `successor_document_sha256`. Pin the
original and replacement document digests independently before recovery.
Compute both with `recovery.drills.document_digest`. Pin the historical
verifier generation that signed the selected manifest.

The verifier matches the staged publication to the independent generation
pin. Before reading the recovered document or detaching storage, the
controller checks the completed job's manifest digest, backup ID, durable
publication and historical verifier identity against staging. Signed jobs
expose `manifest_repository_id`, `manifest_mldsa_key_sha256` and
`manifest_slhdsa_key_sha256` alongside `manifest_policy_generation`.
The verifier rechecks these values against the inventory and requires the same
document digest and version across the first restart. The `written`
observation must show the new digest and a different document version
on the same voters as the first cold read. The `reopened` observation
must confirm both the new digest and its version after a second restart
with no process identities reused from either earlier set. The
controller remains responsible for isolation, identity, key detachment
and authentic observation collection. A file digest only binds those
observations to the trusted plan. Add the same probe to the
[fleet plan](s3-storage.md#verifying-retained-backup-recovery). Fleet
reconciliation checks the original job ran after the audit and finished
by the final cold read, even when the summary is assembled later.

### Check full repository coverage

Fleet retirement requires a pinned inventory and complete coverage for
each local native repository. Audit an immutable copy of the entire
repository with `--require-complete-native-repositories`. Pin its absolute
path in `scope.repository_roots`. A separately retained export has its
own root and cannot establish coverage of the writer's repository.
Keep both in the plan while both exist. Include every
retained manifest under `manifests/` as a `native_repository` entry. Every
file under `blobs/sha256/` must be covered by an authenticated manifest or by
an independently verified `afe` entry. For an unreferenced encrypted blob,
use its exact repository path and trusted SHA-256 digest in that entry. Use
the same repository path spelling for the manifest and standalone blob
entries. The `repository_coverage` report records coverage separately
from matching keys and ciphers. Empty repository publication locks
are permitted. An omitted member, unexpected file type, or change to
the repository inventory during verification returns exit 2.

#### Directory-backed replica storage

For directory-backed replica storage, use a stopped replica or an
immutable volume snapshot. Pass its physical path with
`--directory-envelope-root`. Repeat the flag for each directory tree
in scope. Include exactly one `directory_key` entry with the trusted
owner and SHA-256 for every `directory.key` in the tree. Supply the
keyring that can authenticate each envelope, or use named recovery
profiles when the journal, projection, table, and retained copies use
different keyrings.

For native vector stores inside a coverage root, also inventory each
`CURRENT`, block, posting segment, maintenance control and nonempty WAL.
The local scan checks the same filenames and checkpoint membership as a
mounted restore. A verified whole-tree receipt covers only the subtrees
it authenticates. For example, an ordinary Raft state receipt does not
cover its sibling table database. An unlisted vector file yields
`incomplete_vector_inventory`. If the root changes during verification,
take a new immutable snapshot and repeat the audit.

The `directory_envelope_coverage` report records stable enrollment
coverage separately from retirement matches. A QuePaxa table enrollment
marker requires both the primary and change-journal envelopes. An empty
tree, a symlink, an omitted or duplicate envelope, or a change during
the audit makes coverage unverified. Exit 1 identifies a verified
historical key dependency when coverage is complete. Exit 2 identifies
incomplete or unverified coverage. Include backup copies and other
wrapped formats in the same inventory using their respective formats.

```sh
python3 scripts/verify_retained_backup_keys.py retention.json \
  --retiring-key old-table-key --keyring-profiles /run/keys/profiles.json \
  --directory-envelope-root /mnt/recovery/voter-4 \
  --directory-envelope-root /mnt/recovery/voter-5
```

For QuePaxa, prefer a single walk from the disk or `group-<id>`. If the
table and log are audited separately, repeat `--directory-envelope-root`
for every voter and retained epoch in that physical group, including
`node-<id>` and `node-<id>-quepaxa-epoch-<epoch>` when both exist.
Start at the voter directory so the walk includes the selector and
staged transfers. A learner package can appear beside these directories
before it has a WAL. An unlisted package or sibling WAL leaves the audit
unverified. After the transfer settles, take a new snapshot and audit it
again.

These narrower walks each report the same `quepaxa_siblings_sha256`
for their group. Pin the inventory and audit report in the retirement
plan. The verifier reconstructs this digest from the declared WAL
paths and their envelope, package and selector digests. A separate disk
needs its own inventory even when the voter identifiers match.

To audit copies across repository rotations, set `recovery_profile` on each
copy that needs its own credentials. Keep `signature_set` in the inventory and
put `policy`, `catalog_keyring` and `shard_keyring` in the named profile in
the independently trusted `--native-recovery-profiles` JSON file. Use absolute
paths or paths relative to that file. The policy must come from the selected
profile. An unknown profile makes the copy unverified. The shared
`--manifest-openssl-library` option still applies. Copies without a profile
continue to use their inventory policy and the command-line keyrings.

Use `managed_afe` for any embedded `.afe` export containing managed tables,
including a full database archive that also contains ordinary tables.
Set `tables` to the complete list of managed table names and
`ordinary_tables` to the complete list of ordinary named tables. Omit
`ordinary_tables` for a managed-only export. The implicit `default` table
does not need an inventory entry. A plain `afe` inventory entry covers
the archive wrapper alone. Use a CLI that reports the authenticated
`payload_format`. The plain AFE audit rejects managed payloads and fails
closed on missing or unknown format evidence. Native repository blob audits
also require authenticated non-managed payload evidence.

Run with a compatible `antfly_embedded` SDK and native library,
`--archive-keyring` for the outer archive, and `--managed-options` for the
trusted JSON options used by `configure_protected_tables`. File and field
keyring paths in those options are relative to the options file or
absolute. Supply the raw operator secret of 32 to 4096 bytes through
`--managed-operator-secret` as a file path. Set `--staging-dir` to private
scratch on an encrypted volume since ordinary rows may be materialized
there during verification.

The audit verifies the archive digest, restores and cold-opens a
temporary database, and checks the exact named table inventory. It opens
ordinary tables through the generic API, which rejects protected tables.
For each managed table the audit authenticates both the file and field
key envelopes and reports their key IDs, the file ID and the policy ID.
Missing keys, omitted tables and incorrect table classifications make
the copy unverified. The audit removes its temporary database on normal
completion or restore timeout.

For copies that need different keyrings or operator identities, set the
copy's `recovery_profile` to a name from `--managed-recovery-profiles`.
Keep this trusted JSON file separate from the retention catalog. Each
profile names an `archive_keyring`, `options` and `operator_secret` file.
Use absolute paths or paths relative to the profile file. An unknown profile
leaves the copy unverified. Entries without a profile use the command-line
credentials.

Preflight checks the managed options, operator secret and file and field
keyrings before scanning the first copy. Relative keyring paths start at
the configured options directory, even when the options file is a symlink.
If a profile fails to load, every copy using it stays unverified for that
run. Replacing a key file during a scan invalidates the result even when
the bytes match. Wait for the mount update to finish and repeat the audit.

```json
{"historical": {"archive_keyring": "archive.json", "options": "tables.json", "operator_secret": "operator.bin"}}
```

```sh
python3 scripts/verify_retained_backup_keys.py retention.json \
  --retiring-key old-key --file-keyring /run/keys/db.json \
  --archive-keyring /run/keys/archive.json --directory-keyring /run/keys/directory.json \
  --staging-dir /secure/work
```

Run the check under the recovery identity while historical keys are still
available. Set `--max-input-bytes`, `--max-expanded-bytes` or `--timeout` for
copies that exceed the default limits. The check binds its native evidence
to the inventory's SHA-256 digest. The managed restore shares the time budget
with its preceding archive verification. Exit 0 means every listed copy
either authenticated without a dependency on the retirement list or had
a verified record of destruction.
Exit 1 means at least one verified
copy still needs a listed retiring key. Exit 2 means the inventory is invalid
or at least one copy could not be verified. The check revalidates each
verified copy and its recovery files before reporting. A change to the
copy or its keyring during the audit makes the result unverified even if
the native scan succeeded. This applies to keyrings supplied on the
command line or through a recovery profile.

Before scanning the first copy, the audit records the file generations of
the selected keyrings, native policies, signature sets and managed recovery
inputs across the inventory. It checks each selection again before dispatch
and after reconciliation. Replacing a later copy’s keyring with identical
bytes during an earlier scan also invalidates that copy. Keep the inputs
stable for the entire audit and rerun it after a rotation.

The per-copy results preserve known dependencies even when another copy
fails. Repeat `--retiring-key` to check multiple key IDs or known aliases
in a single inventory scan. A single-ID report contains `retiring_key`.
A report for multiple distinct IDs contains `retiring_keys`. Each ID is
compared exactly. Use a distinct ID for each offline wrapping key and
include any aliases still referenced by older copies.

Use `--retiring-archive-cipher aes256-gcm` to check the authenticated
payload and key-envelope ciphers of each AFE object, including the catalog
and shards in a signed native repository backup. For a physical `aflite`
copy the audit checks the page and key-envelope ciphers. The local
retention report calls these fields `archive_cipher` and `envelope_cipher`.
The CLI reports them as `cipher` and `envelope_cipher` in `backup verify`
and in native inspection's `source.archive_protection`. A rewrap can
change the envelope while preserving all frames or pages. Either match
blocks retirement. Rescan older copies if the verifier omitted either suite.
For a `managed_afe` copy, the audit also checks each recovered table's
pages (`file_cipher`), Lite envelope (`file_envelope_cipher`), nested
table binding (`file_scope_cipher`), field key record
(`field_envelope_cipher`) and required field codec (`field_value_cipher`).
The field format requires AES-256-GCM. This
dependency applies even to an empty table and survives a key rewrap.
A missing suite leaves a cipher audit unverified. This option can run on its own or with
`--retiring-key`. When selected, exit 1 also covers a verified copy that
uses a listed cipher. The report includes the matching ciphers even when
a wrapping key also matches. Older Lite inspectors and managed SDKs that
omit the cipher return exit 2 in a cipher audit. A `directory_key` entry
blocks retirement when its authenticated `envelope_cipher` matches.
Otherwise the envelope alone leaves coverage incomplete and returns
exit 2. The envelope verifier reports `required_wal_cipher` when the
directory enrolled an exact writer suite. A directory can contain
WAL records written under different suites after a restart. Establish the
historical contents of a retained directory from its files.

For a sealed native primary checkpoint, use a
`directory_primary_checkpoint` inventory entry with its enrolled `owner`
and the checkpoint's digest. At retention time, capture that digest from
`antfly storage verify-directory-checkpoint <sealed-primary-directory> <owner-id> <keyring>`.
It covers the encrypted envelope, manifest and the exact contents of
every run in authenticated manifest order. Audits reopen the retained
cut with its historical keyring. They authenticate the manifest and all
pages in each run, and report the manifest cipher and a count of runs per
cipher. The primary checkpoint format covers one sealed LSM
primary. Account for WAL, independently stored indexes and other
artifacts separately.

Directory checkpoint, WAL, manifest, index and control receipts report
the authenticated `envelope_cipher` separately from the data ciphers.
A rewrap changes the wrapping key ID while preserving the data bytes.
Refresh receipts missing this field before
a cipher audit. Fleet verification compares the wrapping cipher across
copies with the same envelope digest.

The retention auditor also records SHA-256 digests for the primary
checkpoint's embedded `directory.key` and encrypted `manifest.bin`.
Before evaluating retirement, refresh checkpoint audit reports that
lack `manifest_sha256` or the ordered `run_ids` from the sealed manifest.
A primary inventory can pin `manifest_sha256` alongside the aggregate
checkpoint digest. The auditor checks both when present.

Rewrapping changes the aggregate checkpoint digest. For copies with
identical encrypted manifests, the fleet verifier still requires the same
store ID, index scope and name, and ordered run IDs. It also compares
matching envelopes across live stores, checkpoints and retained archives.
Conflicting owners, store IDs or wrapping keys block retirement. Keep each reported dependency until
the conflicting copies have been reconciled and audited again.

For a sealed index LSM checkpoint, run
`antfly storage verify-directory-index-checkpoint <sealed-index-directory> <parent-directory.key> <owner-id> <keyring> --lsm-scope S --index-name N`.
Use a `directory_index_checkpoint` inventory entry with `owner`,
`envelope`, `envelope_sha256`, `lsm_scope`, `index_name`, `manifest_sha256`
and the reported checkpoint `sha256`. Compute `manifest_sha256` over the
exact encrypted `manifest.bin` bytes from the same immutable checkpoint.
The inventory collector records this digest automatically. Regenerate
inventories and audit reports that lack it before requesting retirement.
Supported scopes are `text_catalog`, `text_wal`, `sparse`,
`hbc_compatibility`, `graph_forward`, `graph_reverse` and `change_journal`. The keyring must open the retained parent envelope.
The verifier binds the scope and name to the evidence and authenticates
the manifest and every run. Both use AES-256-GCM.

Capture a retained directory's WAL files from an immutable storage copy.
For each physical segment, run
`antfly storage verify-directory-wal-segment <segment-file> <directory.key> <owner-id> <keyring> <main|changefeed> <segment>`.
The verifier authenticates complete records at their exact lane, segment
and byte offset. It hashes the original ciphertext as it reads and reports
counts for AES-256-GCM. Include a
`directory_wal_segment` entry for each retained segment. Supply the
usual fields and its `owner`, `lane`, numeric `segment`, `envelope` path,
and `envelope_sha256`. Take both digests from the verified copy at
retention time. The audit rechecks both files and treats an incomplete or
damaged record as unverified. Include retained segments that are older
than the checkpoint as long as their ciphertext is still present on the
copy. Segment evidence covers the physical log files named in the
inventory.

For an encrypted exact-vector, source-vector or native HBC `CURRENT` file, run
`antfly storage verify-directory-index-control <control-file> <parent-directory.key> <owner-id> <keyring> <exact_vector|source_vector|hbc_posting>`.
Supply `--index-name N` for HBC. Record the control itself as a
`directory_index_control` inventory entry with `kind`, `owner`,
`envelope`, both reported digests and, for HBC, `index_name`. The
verifier reports the control cipher and the authenticated generation and
committed byte count for each sealed extent and the active extent. It
also reports every immutable segment generation and its descriptor
checksum. Vector descriptors include the shard and authenticated
plaintext length.

For a nonempty exact-vector, source-vector or native HBC posting WAL extent, run
`antfly storage verify-directory-index-wal <extent-file> <parent-directory.key> <owner-id> <keyring> <exact_vector|source_vector|hbc_posting> <generation> <committed-bytes>`.
Add `--index-name N` for an HBC posting extent. Use the physical WAL
generation and committed plaintext byte count reported by the retained
control verifier. Record a
`directory_index_wal` inventory entry with `kind`, `generation`,
`committed_bytes`, `owner`, `envelope`, both reported digests and, for
HBC, `index_name`. Set `control_ref` to the corresponding control's
inventory `ref`. Retirement requires exactly one verified WAL entry
for each nonempty committed extent in that control, with matching
length, generation, store, envelope and index identity. Verify any
remaining historical extents independently without a `control_ref`.
The verifier authenticates every frame at its
logical offset and requires the entire file to end at the supplied
commit length. A torn or extra tail fails verification.

For a stopped replica, the active file can contain complete appends after
the checkpoint. Replace `<committed-bytes>` with `--checkpoint-prefix N`
using the positive active length from the authenticated `CURRENT`. The
verifier checks that N ends on an authenticated frame boundary and
authenticates all subsequent frames through EOF. A torn tail fails.
The resulting `directory_index_wal_frames` receipt includes
`checkpoint_prefix` and `checkpoint_at_eof`. A false value means the
checkpoint covers only a prefix. Recover through the writer, fence the
replica again and repeat the inventory. Even when the flag is true, the
physical scan cannot satisfy retirement. The collector always requires
a successful exact-length check before exporting a WAL receipt.

For one stopped table primary, collect the vector checkpoints, secondary
indexes and inherited change journal together. The collector also works
when only the inherited journal is present. Use the physical absolute
path for `$PRIMARY` and write the output outside the scanned tree.

```sh
python3 scripts/collect_vector_inventory.py \
  --antfly "$ANTFLY_BIN" --primary "$PRIMARY" --owner "$OWNER" \
  --keyring "$DIRECTORY_KEYRING" --ref-prefix voter-4/ > vectors.json
```

For each historical checkpoint in a segmented index or inherited
journal, add `--retained-index-checkpoint FILE SHA256 SEQUENCE`.
Use the digest and sequence recorded when that checkpoint was published.
A missing, changed or unused pin stops collection. Verify the resulting
inventory against the stopped primary before detaching it.

For stopped consensus replicas, use `collect_quepaxa_data_inventory.py`
or add `--table NODE_ROOT PRIMARY_PROFILE` per voter to
`collect_raft_snapshot_inventory.py`. Supply `--antfly` and
`--keyring-profiles` to collect vector members directly under the correct
primary. Avoid adding a second copy of the primary from the standalone
command. Include each Raft table root alongside the node root when verifying
directory coverage.

For a Raft group that replaced voter 4 with voter 7, use the approved
membership record to identify live and removed voters. For example,
when 5, 6 and 7 are now live, collect stopped disks as follows.

```sh
python3 scripts/collect_raft_snapshot_inventory.py \
  --members 5 6 7 --retired-members 4 \
  --voter "$root5" "$owner5" "$scope" \
  --voter "$root6" "$owner6" "$scope" \
  --voter "$root7" "$owner7" "$scope" \
  --retained "$root4" "$owner4" "$old_scope" > raft-copies.json
```

Add a separate `--retained` entry for each additional disk image. Use
`--table` for every disk if collecting its table. The collector rejects
missing or duplicate live voters, missing retired members, and mixed
groups or live transfer scopes. Without `--members`, collection checks only the
supplied disks.

#### Verify every registered replica envelope

A voter roster can account for a retired voter even when one of its two
disk images is missing. To check every image, pass
`--replica-envelopes "$register" "$register_sha256"` to the Raft snapshot,
QuePaxa data or QuePaxa catalog collector. For Raft, also pass `--members`.
Use a register approved independently of the collection run. Record each
absolute `directory.key` path at its recovery mount, its exact owner and
the SHA-256 digest of the envelope bytes at enrollment, rewrap or archival.
For example, two copies of a WAL can have identical bytes and distinct uses.

```json
{
  "version": 1,
  "envelopes": {
    "/live/group-17/node-5/raft-log/state-wal/directory.key": {
      "owner": "antfly/data-raft/wal/v1/afafafafafafafafafafafafafafafaf/17/5",
      "sha256": "cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd",
      "use": "live"
    },
    "/archive/group-17/node-5/raft-log/state-wal/directory.key": {
      "owner": "antfly/data-raft/wal/v1/afafafafafafafafafafafafafafafaf/17/5",
      "sha256": "cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd",
      "use": "retained"
    }
  }
}
```

Include all enrolled stores in the scope. Use `retained` for historical
disk images, frozen table generations and sealed QuePaxa history even
when stored alongside an active replica. Register both the staged primary
under `table-db.restore-stage-*` and its `change_journal` as `retained`.
They may share owners with the live pair. Keep the register outside the
scanned directories. Pin the SHA-256 of its exact JSON bytes.

For independent fleet verification, set `replica_envelopes` to the
register path and `replica_envelopes_sha256` to the approved digest in
the corresponding local scope of a version 3 or later retirement plan.
The verifier checks every surviving directory envelope against the register
and checks its use against `voter_recovery.retained_directories`. A plan
without voter recovery can register only retained copies. Each registered
mount path must belong to a single local scope, even if another scope has
no register. A separate retained copy may have the same digest. Path checks
alone cannot establish that two mounts use independent disks. Keep destruction
receipts for removed copies separately. A mismatch prevents clearance and
manifest publication. When the register is omitted, the verifier cannot
prove coverage of images absent from both the inventory and its audit.
Continue to verify each directory root, keyring and provider inventory.

The collector includes the primary envelope, source maintenance controls,
vector blocks, HBC segments and committed WALs. It authenticates each
`CURRENT` and checks the exact length of each nonempty WAL. It refuses
to infer a commit boundary for a retained WAL without its original control.

If `CURRENT` names an active generation with later appends, keep its key.
For a live store, quiesce writes, let the owning writer recover the store,
then stop it again before collecting a fresh inventory. Writer recovery
validates commit records and syncs or repairs the tail before publishing
the recovered extent. A read-only open leaves the checkpoint unchanged.
For an immutable copy, perform recovery on an isolated writable clone.
The new inventory covers only that clone. Preserve the original copy
and its key dependency until independently reconciled or retired.

For a detached WAL from an older generation, add
`--retained-vector-wal WAL WAL_SHA256 CONTROL CONTROL_SHA256` to the
standalone, Raft or QuePaxa collector. Use the exact physical WAL path,
the original archived `CURRENT` and their independently approved SHA-256
digests. Keep the archived control outside the stopped primary. Preserve
the original approvals and control for future audits. A hash computed
from an unverified disk during collection cannot supply that approval.

The collector authenticates the prior control with the table key and
checks that it commits this generation. It verifies the WAL at that
exact length and leaves it separate from the current checkpoint.
Duplicate, unused or changed evidence stops collection. If the historical
control is missing, keep the key available.

The collector hashes blocks and segments. Run `verify_retained_backup_keys.py` to authenticate
their contents and compare the descriptors before relying on the inventory.

When combining inventories, choose distinct reference prefixes, keep one
entry per primary envelope and include separately wrapped journals and
other retained artifacts. Use `--recovery-profile` to assign the same
named profile to the collected entries. Inventory generation alone
cannot clear a retirement.

For mounted inventories under `source-vectors`, `vector-blocks` and
`posting-segments`, keep every referenced extent and segment beside its
control under the native filename. Each scope must independently list
the control, blocks, posting segments and nonempty WALs, including any
retained generations. An empty append target can be omitted only when
no committed extent depends on it. Include the source store's maintenance
controls when present. Unfinished vector publications and build spools
block the audit. Let the storage owner reconcile these files before
taking another recovery point.

For a stopped repair directory where the original control is unavailable,
replace `<committed-bytes>` with `--frames-only` to inspect a nonempty
extent. The verifier authenticates each frame with its generation,
logical offset and index identity, checks that the last frame ends at
EOF, and reports the ciphertext digest and AES-256-GCM record count.
It returns `directory_index_wal_frames` without `committed_bytes`.
A file ending at an earlier complete frame can still pass this check.
Keep the copy unverified for recovery and retirement until you can
verify the trusted commit length. A physical report cannot substitute
for a `directory_index_wal` entry.

For a retained source-vector maintenance control, run
`antfly storage verify-directory-source-control <file> <parent-directory.key> <owner-id> <keyring> <SOURCE_CHECKPOINT|SOURCE_DIRECTORY|GC_DEADLINE>`.
Use the original control name even if the backup stores the file under a
different path. Record a `directory_source_control` inventory entry with
`owner`, `envelope`, both reported digests and `control_name`. The
verifier authenticates the entire encrypted control under its original
name and reports the cipher without returning the payload.

For a complete retained encrypted online source file, run
`antfly storage verify-directory-source-artifact <file> <directory.key> <owner-id> <keyring> <source-pin>`.
Use the original source scope's 64-character lowercase hexadecimal pin.
A receiving replica has its own envelope and ciphertext digest, even
when the transfer uses the same logical certificate. Inventory each
copy as `directory_source_artifact` with its `owner`, `envelope`,
`source_pin`, `sha256` and `envelope_sha256`. The verifier authenticates
the local file and reports its cipher and logical byte count. Compare
the physical digest to the trusted inventory. A partial transfer cannot
clear retirement. Complete the transfer or account for its removal before
retrying the audit.

For each retained manifest or WAL control, run
`antfly storage verify-directory-manifest <file> <directory.key> <owner-id> <keyring> <kind> <id> <sequence-or-next-id>`.
For secondary stores, append `--lsm-scope S --index-name N` with the
enrolled role and index name. Regenerate secondary inventories and audit
pins from earlier PR builds using `secondary_index_version: 6`.

Use `0 0` for `sealed`, `wal_protection`, `unlogged_protection`, `wal_current`,
`wal_checkpoint` and `wal_replay`. A sealed manifest authenticates one
frame. The marker and WAL controls authenticate without data frames, so
`aes256_gcm_frames` is zero for those controls. For `descriptor`, supply the checkpoint ID
and sequence. For `next`, supply the source and successor segment IDs.

Before detaching the volume, retain the full audit with each segment's
size and cipher counts and each WAL position control's `wal_control_hex`.
Pin the report digest. Fleet reconciliation uses the control bytes to
repeat the segment coverage checks without opening the volume. Re-run
the mounted audit if an earlier report lacks these fields.

Use `journal` or `checkpoint` for the corresponding manifest data.
A journal's sequence is the first edit sequence from its retained segment
header. A checkpoint's sequence comes from the descriptor recorded when
the checkpoint was published. The verifier authenticates the journal
header and all edit pages, or every checkpoint page bound to its ID and
sequence. It hashes the original ciphertext and reports frame counts by
cipher. Use a `directory_manifest_artifact` entry with both verified
digests and its enrolled `owner`, `envelope` path, `kind`, numeric
`manifest_id` and numeric `sequence`. Include historical files that
remain on the retained copy after a rollover.

For a retained `index_repair.checkpoint`, run
`antfly storage verify-directory-index-artifact <file> <directory.key> <owner> <keyring> index_repair 0`.
Use the table's own envelope for a live checkpoint or the sibling
`primary-lsm/directory.key` in a sealed snapshot. Record the file and
envelope digests with kind `index_repair` and artifact ID zero. Omit
the index name, shard and LSM scope. A single checkpoint can contain
work for several indexes. An unfinished checkpoint requires reconciliation
by the storage owner before retirement.

For a retained full-text segment, LEANN graph, exact-vector block,
source-vector block or HBC posting segment, run
`antfly storage verify-directory-index-artifact` with
the artifact path, `directory.key`, owner, keyring, kind, artifact ID and
index name or shard. Use the kind `text_segment`, `leann_graph`,
`exact_vector_block`, `source_vector_block` or `hbc_posting_segment`,
respectively. Use the segment ID for full-text, the generation ID for vector blocks and HBC
postings, and zero for a standalone LEANN graph or one for a replicated
LEANN graph. The verifier uses the writer's key derivation and
authenticates every page. Store its two digests in a
`directory_index_artifact` entry with `owner`, `envelope`, `kind`,
`artifact_id` and `index_name` or `shard`. Retain the logical name from
the catalog for named indexes and the numeric shard for vector blocks.
Set `control_ref` to the `CURRENT` entry's `ref` for each immutable
segment it lists. The audit requires one verified file for every listed
generation and shard, and checks the descriptor checksum and vector
block plaintext byte count against `CURRENT`. Historical HBC descriptors
can carry a whole-segment checksum in place of the index and footer
checksum. Historical segments outside the checkpoint
remain separate inventory entries. Audit index catalogs and other artifact formats
according to their own storage paths.

For a retained graph, inventory both `forward` and `reverse` under the
same logical index name. Select `graph_forward` for the outgoing
checkpoint and `graph_reverse` for the incoming checkpoint. The two
directions have independent keys even when their file names match.

For WAL segments and live manifests belonging to an index LSM, add
`--lsm-scope <text_catalog|text_wal|sparse|hbc_compatibility|graph_forward|graph_reverse>` and
`--index-name <logical-index-name>` to the relevant verifier command.
Include `lsm_scope` and `index_name` in the retention entry. To audit a
retained run from one of those stores, use `verify-directory-index-artifact`
with kind `lsm_run`, its run ID and logical index name, and the same
`--lsm-scope`. The key derivation binds the selected store and name to
the retained artifact. The HBC compatibility LSM scope covers that
store's ordinary LSM files. The native HBC posting transaction log and
exact-vector transaction log have separate formats.

For an embedded primary with an inherited journal, pin the SHA-256 of
`change_journal/wal.protection` in the primary `directory_key` entry as
`inherited_journal_marker_sha256`. The vector collector sets it when it
finds this layout. Include the complete `change_journal` inventory, even
if no vector indexes exist. Recollect any older marker-only inventory.
Supply `--directory-envelope-root "$PRIMARY"` during verification. The
verifier compares the actual 64-byte marker
with the inventory and the expected digest derived from the authenticated
primary key. Mounted recovery rechecks the same bytes. Independent journal
envelopes and table enrollment markers preclude this substitution.

For a change journal that inherits its primary's protection, supply the
primary envelope and owner. Use `--lsm-scope change_journal --index-name
change_journal` for a WAL segment, manifest or sealed child checkpoint.
For a run, pass `lsm_run <run-id> change_journal --lsm-scope change_journal`.
In all four inventory formats, set both `lsm_scope` and `index_name` to
`change_journal`. The name is fixed by the key derivation. If a replica
wraps its journal independently, verify its WAL and manifests using the
journal's own envelope and owner and omit both selectors. Include its
own recovery profile and envelope digest on every member. For logged
tables, version 6 requires the independent envelope, protection marker, live manifest and
current WAL control, plus every retained generation and segment. For
`wal.protection` and `wal/index`, use `verify-directory-manifest` with
`wal_protection 0 0` and `wal_current 0 0` respectively. For each sorted run
use `antfly storage verify-directory-index-artifact <file> <journal/directory.key> <owner> <keyring> directory_run <run-id>`.
For SQL `UNLOGGED` replicas, authenticate both the table and change journal
`wal.protection` files with `unlogged_protection 0 0`, each with its own
envelope and owner. Neither store can have a row WAL. The collector checks
both markers before export. A missing WAL index alone never establishes
the storage mode. The journal still requires its manifest and retained runs.

For standalone collection with `collect_vector_inventory.py`, pass
`--journal-owner` for an independent journal. Add
`--journal-recovery-profile` if it differs from the primary profile.
Omit both options for inherited journals and sealed native snapshots.
Regenerate the inventory, its verification report and trusted report pins together.

For a stopped voter, export the rotated inventory with
`rewrap_stopped_voter.py --inventory-profile`. This includes the primary
and session storage controls alongside the independent journal controls.
Pin each approved plan and completion receipt in the fleet scope's
`voter_rotations` list. See the [rotation procedure](../../zig/ENCRYPTION.md#resuming-a-stopped-data-voters-primary-key-rotation)
for the required roots and evidence. Use separate scopes for retained or
unavailable copies. To retire a predecessor, include `voter_recovery` in a
version 4 or later fleet plan. Bind each rotated root to a live member's
`data_root_id` and verify every successor envelope after cold restart.

For an authenticated data voter the account store is separate, even
when the voter uses the default layout. Its location is
`BASE/metadata/auth` alongside `BASE/data/replicas`. Stop both stores
and keep plans and keyrings outside them. A populated default account
store must be enrolled. A custom replica path does not identify the host
base, so declare the account path explicitly.

- When accounts use the voter primary ring, pass `--auth-root AUTH_ROOT`
  on the plan and every retry. Its envelope counts toward `--max-envelopes`.
- For other account keys pass `--independent-auth-root AUTH_ROOT`
  with `--auth-keyring ACCOUNT_READ_RING --auth-profile ACCOUNT_PROFILE`.
  Use a distinct, single-key read ring and profile. The verifier must open
  the users and policies under this key. It preserves the account envelope.
- If the runtime variables are present, the selected file must agree with
  the declaration. Data hosts choose `ANTFLY_AUTH_DIRECTORY_KEYRING`,
  `ANTFLY_STANDALONE_WORKFLOW_KEYRING`, then Raft and QuePaxa metadata rings,
  then Raft and QuePaxa primary rings, in that order. Only an exported
  primary selection can supply an implicit binding at the default path.

For `collect_raft_snapshot_inventory.py --table` and
`collect_quepaxa_data_inventory.py`, pass
`--auth-root REPLICA_ROOT AUTH_ROOT AUTH_PROFILE` for each such disk.
Use the replica root above the group directories. Include the separate
account root in `directory_envelope_roots` and its exact envelope in that
voter's cold recovery roster. Require the successor key or the verified
unchanged independent key, plus the logged account controls.

For QuePaxa, use separate live scopes for
[catalog or agent rotation](../../zig/ENCRYPTION.md#resume-a-stopped-quepaxa-metadata-rotation)
and [data WAL and apply rotation](../../zig/ENCRYPTION.md#resume-a-stopped-quepaxa-data-wal-and-apply-rotation).
Include the unchanged primary, journal, session and co-mounted account
envelopes in the data audit and cold recovery roster. Only stores covered by the specific
rewrap carry its plan digest. Reconcile all scopes sharing a WAL key
together, including retained voter disks.

When a Raft or QuePaxa catalog voter also hosts accounts, include its
separate `metadata/auth` directory. Pass `--auth-root AUTH_ROOT` to
[`rewrap_stopped_metadata.py`](../../scripts/rewrap_stopped_metadata.py)
for planning and every retry. Add `--auth CURRENT SUCCESSOR` for
independent account keyrings. Otherwise the account store uses the
`--metadata` pair. Both roots must be stopped. Keep the plan and
keyrings outside both roots. Resume with the original `--plan` and
`--expect-plan-sha256`, using `--advance` for one step at a time.
The rotation checks the account directory identity and opens its users
and policies before reporting completion.

To leave an independently keyed account store unchanged, pass
`--independent-auth-root AUTH_ROOT` instead. The rotator checks that
neither metadata generation can open that envelope and pins its identity
and digest. The default `BASE/metadata/replicas` layout also checks
`BASE/metadata/auth` when no path is supplied. If either metadata key
opens it, include `--auth-root` when planning. A custom replica root
does not identify the data directory, so always declare its account
store explicitly. Keep the same flags throughout a partial rotation.

An independent auth store still needs a positive audit under its own
profile and a matching cold recovery observation before retirement.
Neither metadata rejection establishes that the accounts can reopen.

For each live or retained catalog with an account store, give
[`collect_raft_catalog_inventory.py`](../../scripts/collect_raft_catalog_inventory.py)
or [`collect_quepaxa_catalog_inventory.py`](../../scripts/collect_quepaxa_catalog_inventory.py)
one `--auth-root REPLICA_ROOT AUTH_ROOT AUTH_PROFILE` tuple.
`REPLICA_ROOT` must match a catalog root already declared to the
collector. Include both physical roots in `directory_envelope_roots` and
the live voter's `…/node-N/auth` reference in its `stores` map. The
operator supplies these paths explicitly. A catalog-only inventory
cannot establish that a separate account store is safe to retire.

For an ordinary `raft_snapshot`, supply the trusted `transfer_scope`
and `--snapshot-transfer-keyring` in addition to the WAL recovery key.
The local receipt separates the WAL's `envelope_cipher` from its frame
`cipher`. Without the transfer scope, those two suites can block retirement
but the scan cannot establish clearance. With a scope, `transfer_ciphers`
also records the payload envelope and frame ciphers, the witness cipher,
and the primary and frozen store envelope, manifest and run suites. A
missing store or witness has a null entry. The audit authenticates the
transfer and each run footer in one pass. It does not replay the inner
tables or independently decrypt every sorted-run page. Regenerate old
receipts before running a cipher audit.

A stopped, separately retained checkpoint can have a checksummed
`AFRSPAY` v2 outer file and a protected directory transfer. Use the
[transfer collector](../../scripts/collect_raft_transfer_inventory.py) for
these copies. Get the group, index, term, transfer scope, logical digest
and file SHA-256 from trusted records for the retention event. The file
hash covers the entire stored object. The logical digest identifies its
payload. Repeat `--checkpoint` for each copy.

```sh
python3 scripts/collect_raft_transfer_inventory.py \
  --checkpoint "$REF" "$SNAPSHOT" "$GROUP" "$INDEX" "$TERM" \
  "$TRANSFER_SCOPE" "$LOGICAL_DIGEST" "$FILE_SHA256" > retained-transfers.json
python3 scripts/verify_retained_backup_keys.py retained-transfers.json \
  --antfly "$ANTFLY" --snapshot-transfer-keyring "$TRANSFER_RING" \
  --require-key-descriptors --retiring-key "$RETIRING_KEY" > transfer-audit.json
```

The collector checks the framing and file identity. The audit runs
`storage verify-raft-snapshot --inner-only` and checks keys for the
payload, witness, primary and any frozen history. A `raft_snapshot_transfer`
report has no outer WAL key. In the fleet plan, independently pin the
inventory and report digests and list the expected
`raft_snapshot_transfer_scopes`. Keep these copies separate from the live
voter inventories.

A path directly in `snapshots/` or `snapshots/retained/` requires a
complete inventory of both directories. List each active and retained
file, including every hard link, with a separate reference. The auditor
records `raft_transfer_coverage` for each such tree. Repeat collection and
audit after any change or if an older report lacks this evidence. Files
retained elsewhere are checked individually. Reconcile other locations
against an independent list before retiring keys.

When any live Raft WAL has snapshots, pin the deployment's
`raft_snapshot_transfer_scopes` in its local scope before planning rolling
recovery. Include all snapshots in that WAL's own inventory. A separate
audit cannot add a snapshot to a physical voter tree that omitted it.
An outer-only audit cannot authorize a rolling restart.

Rolling recovery binds each ordinary snapshot under the live WAL's sibling
`snapshots/` tree to that voter, including names below `retained/`. The
`voter_key_index` records the WAL reference plus the snapshot's
`snapshot_ref`, `package_sha256` and `transfer_role`. Match the `backend`,
`group`, `transfer_scope`, `snapshot_index` and `snapshot_term` against
the approved snapshot inventory. The envelope role identifies the outer key.
Each inner role remains visible even when several roles share a key.
Before stopping any voter, the verifier checks every voter's approved keyring
against its own inventory. Detached copies still count toward retirement
but add no local restart requirement. The final rolling dependency
manifest includes the same `voter_key_index` as the
completed checkpoint. Use the scope ID and reference to look up each
resource. A snapshot entry records a key requirement. Installation of
a specific snapshot requires separate evidence.

When resuming a rotation, use the original checkpoint without editing its
key index. The verifier rebuilds the index from the current audits before
it checks progress. A checkpoint from an earlier PR build that omitted
snapshot coordinates cannot authorize continuation for those snapshots.
Collect fresh evidence and verify the completed restart history before
continuing.

For a retained managed Raft snapshot file, run
`antfly storage verify-raft-cohort-snapshot SNAPSHOT OWNER WAL_KEYRING TRANSFER_KEYRING GROUP TERM INDEX DONOR COHORT SCOPE`.
Take the storage owner, committed group, term and index, donor node ID,
cohort digest and transfer scope from the trusted capture record. Supply
`COHORT` as 64 lowercase hexadecimal digits and `SCOPE` as 32. Use
`--max-input-bytes N` to bound the ciphertext read. A successful scan
authenticates the local snapshot, its transfer manifest and both nested
archives through their final frames. It returns the SHA-256 digest of the
exact encrypted file and the observed wrapping key and cipher for each
of the four components. The scan streams the file without writing scratch
data. A separate cold-restore drill qualifies data and schema recovery.

Use a `raft_cohort_snapshot` inventory entry with `owner`, numeric
`group`, `term`, `index` and `donor`, plus `cohort`, `scope` and the
retained `sha256`. The audit uses `--directory-keyring` for the local
snapshot and `--snapshot-transfer-keyring` for the nested components.
For independently keyed copies, use `recovery_profile` and
`transfer_recovery_profile` to select the two keyrings from the trusted
`--keyring-profiles` file. The audit checks every reported wrapper
against the retirement list. For snapshot, projection and primary
streams it checks both `envelope_cipher` and `cipher`. Both require AES-256-GCM.
The same rule applies to the projection and
primary in a rotation capture and to snapshots inside retained generations.

For each retained `cohort-selection.afse`, run
`antfly storage verify-raft-cohort-selection RECORD KEYRING GROUP ENROLLMENT COHORT FILE_ID`.
Take the group, enrolled store-root identity digest, cohort digest and
original enrolled file ID from trusted metadata. Supply both digests as
64 lowercase hexadecimal digits and the original file ID as 32. Use a
`raft_cohort_selection` entry with `group`, `enrollment`, `cohort`,
`file_id` and the returned `sha256`. The audit uses
`--directory-keyring` or the entry's `recovery_profile`. A fenced record
can still need a predecessor wrapper. The verifier authenticates the
record and checks the fence before reporting its actual wrapping key
and whether the record is fenced. Metadata approval of a pending
cutover comes from the independently verified rotation ticket.

For each retained local rotation capture directory, run
`antfly storage verify-raft-rotation-capture DIR TRANSFER_KEYRING GROUP TERM INDEX DONOR COHORT SCOPE SEQUENCE`.
Use the trusted cohort cut and rotation sequence from the capture
inventory. Use a `raft_rotation_capture` entry with the same cut fields
as a managed Raft snapshot except `owner`, plus numeric `sequence` and
the returned `sha256`. Supply `--snapshot-transfer-keyring` or use
`recovery_profile` on the entry. The digest is SHA-256 over the
`antfly/raft/retained-rotation-capture/v1` prefix, one zero byte, then
the four raw 32-byte SHA-256 digests of `rotation.json`,
`cohort.manifest`, `projection.afe` and `primary.afe` in that order.
The verifier checks the intent against the expected
cut and sealed manifest, then authenticates both archive streams. It
reports the three actual transfer wrappers. The successor IDs named in
the intent describe the storage that cutover will select.

For a stopped physical cohort generation, pass its trusted descriptor on
standard input. Use the descriptor and the returned `sha256` in a
`raft_physical_generation` inventory entry. Pin the digest from a trusted
copy at retention time.

```sh
antfly storage verify-raft-physical-generation GENERATION DIRECTORY_KEYRING \
  FIELD_KEYRING TRANSFER_KEYRING < descriptor.json
```

The descriptor contains the numeric `group`, the consensus directory's
`wal_owner`, the 32-digit hex `apply_scope`, the 64-digit hex
`primary_binding`, the 32-digit hex `file_id`, and the primary table
`kind` (`document` or `relational`). Also supply the 64-digit hex
`cohort`, the 32-digit hex transfer `scope`, and a `base_cut` containing
numeric `term`, `index`, and `donor`. List every snapshot as a
`snapshots` entry containing its relative `path` and own `cut` with those
three numeric fields. Use the identities recorded by the enrollment and
checkpoint workflow. Snapshot paths use `snapshots/state-INDEX-TERM.snap`
or `snapshots/retained/HASH.snap`.

Use `--directory-keyring`, `--field-keyring`, and
`--snapshot-transfer-keyring` in the inventory audit. The corresponding
entry overrides are `recovery_profile`, `field_recovery_profile`, and
`transfer_recovery_profile` in `--keyring-profiles`. The audit reports all
three directory wrappers, both primary wrappers, the base manifest
wrapper, and all four wrappers for each snapshot.

The generation digest covers recognized regular files in lexical
relative-path order. SHA-256 starts with the domain
`antfly/raft/retained-physical-generation/v1` and one zero byte. Each
member contributes a four-byte big-endian path length, an eight-byte
big-endian file size, the relative path bytes and the raw 32-byte
SHA-256 of that file. Coordination lock files are excluded. Unexpected
files, symlinks, and incomplete snapshot lists fail the audit.

This evidence checks wrapping-key dependencies and pins the retained
ciphertext bytes. Use a cold recovery drill to verify WAL replay and
protected reads. Pass `--audit-wal-ciphers` to either Raft generation
verifier to authenticate each retained WAL record in the consensus, apply
sentinel, and apply-group directories. The `wal_ciphers` report counts
segments and records encrypted with AES-256-GCM.
A damaged or incomplete WAL frame fails that scan. When you select
`--retiring-archive-cipher`, the inventory tool requests all three scans
together and combines their results with each authenticated wrapper's
cipher. The physical generation also includes all five managed primary
requirements. The aggregate file counters span all three owners.

Pass `--audit-manifest-ciphers` to authenticate the live manifest pointer,
its current checkpoint and first journal, and every retained journal and
rollover link under those owners. When the owner still has the
standalone manifest from a sealed transfer, the audit authenticates its
envelope and counts it under `sealed_manifests`. The `manifest_ciphers`
report counts AES-256-GCM journal frames, checkpoints and sealed manifests.
Each verified checkpoint counts once.

For either Raft descriptor, supply historical checkpoint sequences from
your retention inventory when the current pointer no longer names them.
For example, merge this object into the descriptor.

```json
{
  "historical_checkpoints": [
    {"path": "raft-log/state-wal/manifest-7.checkpoint", "sequence": 5}
  ]
}
```

Paths are relative to the retained directory and must match a historical
checkpoint in one of its three storage owners. The scan authenticates the
file with the supplied sequence. Duplicate paths, unused entries and wrong
sequences fail verification. Omit the member if no sequences are available.
An unlisted historical checkpoint stays in the digest and increments
`unverified_checkpoints`. The audit reports `cipher_scope_complete: false`
and cannot clear an unmatched cipher. A verified match still blocks retirement.

Pass `--audit-run-ciphers` to authenticate the footer and every protected
page of each retained sorted run in the three owners' `runs/` directories.
The verifier binds each immutable file to its owning directory key and
the run ID in its filename. The `run_ciphers` report counts files by their
authenticated AES-256-GCM cipher. The generation
digest and wrapping-key list are the same with or without this option.

For an ordinary managed replica, account for both locations beneath the
store's replica root. Consensus, apply data and local snapshots are under
`group-GROUP/node-NODE/`. The original protected primary is under
`managed-tables/group-GROUP/primary.aflite`. Rotation installs the
successor under the Raft directory's `cohort-rotation/` tree. The
original primary can retain its predecessor wrapper after selection.

For a stopped copy of this primary, verify both the file and field
wrappers without mounting the Raft group.

```sh
antfly storage verify-raft-managed-primary PRIMARY DIRECTORY_KEYRING \
  FIELD_KEYRING KIND PRIMARY_BINDING FILE_ID
```

Use the returned ciphertext SHA-256 and the independently trusted
`kind`, `primary_binding` and `file_id` for a
`raft_managed_primary` inventory entry. Supply the same directory and
field keyring flags or per-copy profiles as for a physical generation.
The `primary_file` entry reports the page and redo cipher (`cipher`),
Lite envelope (`envelope_cipher`) and scoped key record (`scope_cipher`).
The `primary_field` entry reports the field-key envelope (`cipher`) and
required field codec (`value_cipher`). A standalone primary audit with
`--retiring-archive-cipher` checks all five. Older reports with only the
two original ciphers can support key-only checks. Regenerate them before
cipher retirement. Include the ordinary Raft and apply data separately in
the retirement inventory. A standalone check cannot clear either tree.
Audit the ordinary node's consensus WAL, apply state, and local snapshots
under a stopped node copy.

```sh
antfly storage verify-raft-ordinary-state NODE DIRECTORY_KEYRING \
  TRANSFER_KEYRING < descriptor.json
```

Use a `raft_ordinary_state` inventory entry with the returned `sha256`.
The descriptor contains `group`, `wal_owner`, `apply_scope`, and the
complete `snapshots` list of relative paths and cuts. For retained cohort
snapshots, supply the trusted transfer `scope` and `cohort` identity.
Use `-` in place of the transfer keyring if the snapshot list is empty.
The digest uses the generation file framing above and the domain
`antfly/raft/retained-ordinary-state/v1`. It covers `raft-log/`,
`managed-apply/`, and `snapshots/`. Include each retained snapshot path
even when its contents match another snapshot. The wrapping-key audit
reports the snapshot, manifest, projection and primary wrappers for
each path. Exit status 1 means a verified copy still uses a retiring
wrapping key. Exit status 2 means the inventory is incomplete or a copy
could not be verified. Ordinary Raft directories support the same combined
cipher scan as physical generations. With a cipher selected, exit status 1
also identifies a matching suite. Check `matched_archive_ciphers` for the
exact matches. A key-only audit omits the file counters.

The original primary, selection records, captured transfers, and
installed cohort generations each require their own inventory entries.

An AFE entry checks the archive wrapper, an AFLite entry checks the file
wrapper, and a directory entry checks the store key envelope. Before
retirement, account for additional field keys, unlisted versions, running
databases, volume snapshots and object-store encryption. A recovery drill
should exercise access to protected data inside the restored database.
[Embedded recovery API](../../zig/CAPI.md#encrypted-lite-connections)

### Audit retained GCS generations before retiring a Cloud KMS key

Use the audit workload's Google Application Default Credentials. It needs
`storage.buckets.get` and `storage.objects.list` for the target scope and
`storage.buckets.list` on the owning project to check for soft-deleted
buckets. Hold backup writes, rewrites, and deletions in the scope during
inventory reconciliation.

Supply a trusted inventory with exact object names and generations from
the backup catalog and retention records. Run the audit for every retained
repository and download prefix, or use an empty prefix for the whole
bucket. Record the state of each generation as `live`, `noncurrent`, or
`soft_deleted`. Include the provider's `restoreToken` as `restore_token`
when present.

```json
{
  "version": 1,
  "project_number": "123456789",
  "bucket": "tenant-backups",
  "prefix": "tenant-a/",
  "copies": [
    {"name": "tenant-a/backup.afe", "generation": "1746201600000000", "state": "live"},
    {"name": "tenant-a/backup.afe", "generation": "1746115200000000", "state": "soft_deleted"}
  ]
}
```

```sh
python3 scripts/verify_gcs_retirement.py "$TRUSTED_GCS_INVENTORY" \
  --retiring-key "$CLOUD_KMS_KEY_OR_VERSION_RESOURCE" > gcs-evidence.json
```

The GCS and Compute Engine retirement commands accept `--timeout-seconds`
(default 300). The budget includes loading the inventory, obtaining Application
Default Credentials, reading every listing page and checking individual resources.
An expired budget or replaced inventory returns exit 2. The report can still
identify known dependencies. Repeat the full audit before approving retirement.

The read-only audit verifies the bucket project number and reconciles
separate paginated listings of ordinary and soft-deleted generations.
Before clearing the inventory, it repeats both listings within the
original time budget. Added, removed or duplicate generations, changed
state, restore token, size, metageneration or Cloud KMS key invalidate the
audit. The two reads cannot establish an atomic snapshot. Keep the write
hold in place until reconciliation finishes.
A retiring key on any retained generation or as the bucket default
blocks whole-key retirement. An object that reports only a key resource
leaves a selected version of that key unverified. A failed soft-delete
listing or a retained soft-deleted incarnation of the bucket also leaves
the scope unverified. The report preserves dependencies already observed.
Exit 0 means coverage in this inventory is clear, 1 means a verified
dependency remains, and 2 means the audit lacks sufficient evidence.

Use the report as a `gcs-retirement` scope in the shared retirement plan.
This scope checks provider key metadata. Run the Antfly archive audit for
wrapping keys inside the files and the [pinned restore drill](#recover-a-retained-gcs-generation-to-encrypted-lite)
with the deployed recovery identity.
[Retirement evidence reconciliation](s3-storage.md#reconciling-retirement-evidence-across-storage-scopes)
· [GCS object listing](https://docs.cloud.google.com/storage/docs/json_api/v1/objects/list)
· [GCS soft-deleted buckets](https://docs.cloud.google.com/storage/docs/use-soft-deleted-buckets)

### Recover a retained GCS generation to encrypted Lite

Run this drill from the recovery workload with its Google Application
Default Credentials. It needs `storage.buckets.get` for the owning bucket
and `storage.objects.get` for the selected generation. Use a single-table
portable AFE backup that can be restored by `antfly lite restore`. Provide
an encrypted scratch volume with space for the archive and restored database.
Use separate keyring files for the archive and Lite destination.

Pin the bucket's project number, object generation, expected Cloud KMS
resource, archive size and ciphertext digest from the recovery catalog.
Pin a known document by hashing its source JSON with keys sorted, separators
`(",", ":")` and ASCII escapes for non-ASCII characters.

```sh
python3 scripts/verify_gcs_backup_recovery.py \
  --antfly "$ANTFLY_BIN" --project-number "$PROJECT_NUMBER" \
  --bucket "$BUCKET" --object "$OBJECT" --generation "$GENERATION" \
  --kms-key "$CLOUD_KMS_KEY_OR_VERSION_RESOURCE" \
  --archive-size "$ARCHIVE_SIZE" --archive-sha256 "$ARCHIVE_SHA256" \
  --archive-keyring "$ARCHIVE_KEYS" --file-keyring "$LITE_KEYS" \
  --document-key "$CANARY_KEY" --document-sha256 "$CANARY_SHA256" \
  --scratch-dir "$ENCRYPTED_SCRATCH" > gcs-restore.json
```

The drill streams the pinned generation to private scratch, verifies the
archive before restore, and checks the document after reopening the Lite file.
It verifies that the restored file rejects an unkeyed open, then scans the
entire closed file with the destination keyring. The report records the
file ID, digest, page cipher, envelope cipher, wrapping key ID and document
count under `lite_restore.file_protection`. Rerun drills whose reports
omit either cipher before using them for retirement. Reports for identical
Lite bytes must agree on both suites. The temporary destination's key and
ciphers do not become dependencies of the retained archive. The drill returns
exit 0 with the authenticated archive and document evidence or exit 2 with
an unverified result. Retain the recovery workload's identity evidence
alongside the report. The Cloud Storage media API reads live and noncurrent
generations. Recovering a soft-deleted generation requires a separate
provider restore and a new pinned generation. [Cloud Storage object reads](https://docs.cloud.google.com/storage/docs/json_api/v1/objects/get)

### Recover managed tables from a retained GCS generation

Use the same project, bucket, generation, Cloud KMS and ciphertext pins
as the Lite drill. For a managed embedded archive, supply a recovery
directory keyring distinct from the archive keyring, historical table
authority, and a trusted checks file. Install the matching
`antfly_embedded` Python SDK and native library in the recovery workload.
Use the [version 2 managed checks format](s3-storage.md#recovering-managed-rows-from-a-retained-s3-archive)
shared with S3 and local recovery. Include every managed and ordinary
table name and at least one probe per managed table. Mount the operator
secret, a public-only proof and a decrypt-capable proof in separate files.
For a grant restricted to a signed SQL or document projection, add
`"projected_decrypt": true` to its probe and include at least one
private-value check for that table. The public proof must still read
the redacted row and reject decryption.
Pin the updated checks digest in the fleet plan. A version 1 receipt
cannot satisfy that pin.

```sh
python3 scripts/verify_gcs_backup_recovery.py \
  --antfly "$ANTFLY_BIN" --project-number "$PROJECT_NUMBER" \
  --bucket "$BUCKET" --object "$OBJECT" --generation "$GENERATION" \
  --kms-key "$CLOUD_KMS_KEY_OR_VERSION_RESOURCE" \
  --archive-size "$ARCHIVE_SIZE" --archive-sha256 "$ARCHIVE_SHA256" \
  --archive-keyring "$ARCHIVE_KEYS" --scratch-dir "$ENCRYPTED_SCRATCH" \
  --directory-keyring "$RECOVERY_DIRECTORY_KEYRING" \
  --directory-owner "$RECOVERY_DIRECTORY_OWNER" \
  --managed-options "$HISTORICAL_AUTHORITY" \
  --managed-operator-secret "$OPERATOR_SECRET_FILE" \
  --checks "$RECOVERY_CHECKS" > gcs-managed-restore.json
```

The worker restores the authenticated stream to a temporary encrypted
directory, closes it and reopens it read-only. It compares the inventory,
checks public and decrypted reads and reports file and field key
dependencies for each managed table. The report omits proof contents,
row keys and recovered values. The drill deletes its temporary directory.
Keep the report with the recovery workload's identity evidence.

### Reconcile GCS archive recoveries with fleet keys

For a dedicated prefix of portable AFE backups, version 3 through 8
retirement plans can check the Antfly archive wrapping keys alongside
the Cloud KMS keys. Run the generation audit first, then the restore
drill above for each live and noncurrent generation. Keep the prefix
stable throughout. Use the expected archive size, ciphertext digest
and either a document digest or managed checks from independent retention records. Pin the
exact bytes of each successful JSON report in the trusted plan.

When only the Antfly wrapping key is being retired, collect bucket and
generation evidence without selecting a Cloud KMS target.

```sh
python3 scripts/verify_gcs_retirement.py "$TRUSTED_GCS_INVENTORY" \
  --inventory-only > gcs-evidence.json
```

A successful listing in this mode returns `inventory_verified`. The
fleet verifier decides whether the wrapping key is clear. In the plan
set the GCS scope's `retiring_keys` to an empty array for inventory-only
mode. For a simultaneous provider retirement, use `--retiring-key`
instead and list each selected Cloud KMS resource in `retiring_keys`.

Add these fields to the `gcs-retirement` scope, alongside `scope`,
`inventory`, `report` and the other required fields. Include the selected
wrapping IDs in the plan's `fleet_retiring_keys`. The report path is
relative to the plan. The example assumes one retained generation.

```json
{
  "retiring_archive_keys": ["archive-2025"],
  "archive_recoveries": [
    {
      "name": "tenant-a/backup.afe",
      "generation": "1746201600000000",
      "archive_size": 1048576,
      "archive_sha256": "<SHA-256 of the encrypted archive>",
      "lite_probe_sha256": "<SHA-256 of the approved Lite probe>",
      "report": "gcs-restore.json",
      "report_sha256": "<SHA-256 of the exact report bytes>"
    }
  ]
}
```

For Lite, compute `lite_probe_sha256` independently using
`recovery.archives.lite_probe_digest(document_key, document_sha256)`.
Use the same two inputs as the CLI. The pin covers both the expected
record key and the digest of its canonical JSON value. The verifier
requires this pin to match `lite_restore.lite_probe_sha256`. Regenerate
older receipts that contain only the document digest.

For a managed generation, replace `lite_probe_sha256` in the corresponding
`archive_recoveries` entry with the following four fields. Pin the digest
of the exact trusted checks file bytes. Set `probe_count` to the length
of its `probes` array. Use an empty array for `ordinary_tables` when
there are none.

```json
{
  "managed_checks_sha256": "<SHA-256 of the checks file>",
  "probe_count": 2,
  "tables": ["reports", "vitals"],
  "ordinary_tables": ["ordinary"]
}
```

Managed recovery requires version 1 descriptors for the archive and both
key records on every managed table. The verifier includes the scoped file
and field keys and their cipher requirements in retirement decisions.
A temporary directory key does not become a retained archive dependency.

For Lite recoveries, the verifier matches the bucket creation time, bucket and object
metagenerations, project, name, generation, Cloud KMS resource, size,
ciphertext digest and verified Lite probe digest. The report must show
that the recovery file required its own key. It checks the authenticated
archive wrapping key against every fleet target and compares stream IDs,
ciphers and wrapping keys across byte-identical archives. Inspect
`archive_recovery_count` and the status of the scope. A missing,
duplicate, stale or inconsistent report blocks clearance. A soft-deleted
generation leaves this check unverified even if a readable copy exists.
Retain its keys pending separate recovery and disposition.

To check archive ciphers in the same plan, set the GCS scope's
`retiring_archive_ciphers` to `["aes256-gcm"]`. Each generation needs a pinned
restore report because the provider listing cannot establish the AFE
payload and envelope ciphers. Inspect `archive_cipher_dependencies` on
that scope for one entry per distinct matching suite per generation. A match blocks retirement even when all selected keys are
clear. An incomplete recovery leaves the scope unverified and preserves
known cipher dependencies.

Use this check for archives that restore directly to encrypted Lite.
The CLI can report `other` for a portable Lite payload. The restore
and known-document read are still required. Managed embedded payloads,
native repository objects and downloadable ZIP files need their own
recovery workflows. Omitting `archive_recoveries` retains the provider-only
check for inventory audits. A provider listing alone cannot satisfy
`backup_recovery` in a fleet retirement plan. An Application Default
Credentials report does not independently
establish which workload ran the drill. Keep the deployment identity
evidence with the plan.

## Verify a Colony native backup and its downloadable ZIP

Run the read-only check under the isolated recovery workload using Google
Application Default Credentials. Supply an independently recorded inventory
from retention time. Install the Python `cryptography` package in the
recovery environment. Use private encrypted scratch with room for the ZIP
plus 16 bytes per 1 MiB block, including the last partial block.

The verifier streams native files. It encrypts the downloaded ZIP in a
temporary file with a fresh AES-256-GCM key held in process memory. The
reader verifies each block before passing it to the ZIP parser and keeps
one decrypted block for repeated seeks. Aligned 1 MiB chunks go directly
to the cipher. Only fragmented blocks need assembly. The parser still
holds the ZIP directory in memory. Since each uncompressed payload must
appear once, the verifier bounds individual reads by the larger of 1 MiB
and the pinned ZIP size minus the sum of pinned payload sizes. The check
never extracts members to disk. A successful
report identifies the temporary file's cipher in `scratch_cipher`. This
field says nothing about encryption of the downloadable ZIP itself.

```sh
python3 scripts/verify_gcs_native_copies.py --inventory "$NATIVE_INVENTORY" \
  --scratch-dir "$ENCRYPTED_SCRATCH"
```

Set `--timeout-seconds` for the entire native copy check (default 300).
Include time for credential acquisition, both listings, the native objects,
the ZIP download and verification of every member. The clock continues
across objects and listing pages. A timeout leaves the check unverified.

Use this version 1 JSON shape with real object pins. Use canonical lowercase
UUIDs, the native backup ID and the numeric Google Cloud project number as
a string. Include every native object relative to the backup prefix.

```json
{
  "version": 1,
  "bucket": "example-recovery",
  "project_number": "123456789012",
  "organization_id": "11111111-1111-4111-8111-111111111111",
  "instance_id": "22222222-2222-4222-8222-222222222222",
  "record_id": "33333333-3333-4333-8333-333333333333",
  "backup_id": "example-backup",
  "objects": {
    "manifest.json": {
      "generation": "1780000000000001",
      "metageneration": "1",
      "size_bytes": 1234,
      "sha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
      "kms_key_name": null
    }
  },
  "zip": {
    "generation": "1780000000000002",
    "metageneration": "1",
    "size_bytes": 1374,
    "sha256": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
    "kms_key_name": null
  }
}
```

Set `kms_key_name` to the precise Cloud KMS resource returned on each object,
or null when absent. The verifier requires uniform bucket-level access,
enforced public access prevention and at least seven days of soft deletion.
It compares the live object set and metadata before and after reading the
pinned generations. It verifies the ZIP record and source fingerprint,
the whole ZIP digest and each uncompressed member against the native pins.

Keep the report with the workload identity and trusted inventory. A pass
establishes byte agreement for those live copies. Inventory noncurrent and
soft-deleted generations separately. Restore the native repository into an
isolated cluster with the intended recovery keys and verify known records
before treating the backup as recoverable.

### Pin native GCS copies in a retirement plan

For a version 3–8 fleet plan, use a GCS provider scope whose prefix covers
both `backups/` and `downloads/` under the instance. Run the generation
audit first, then the byte comparison above. Add a `native_copy_checks`
list to that scope. Pin one inventory and successful report per selected
backup, using SHA-256 of the exact files and paths relative to the plan.

```json
{
  "native_copy_checks": [
    {
      "inventory": "native-pins.json",
      "inventory_sha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
      "report": "native-check.json",
      "report_sha256": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
    }
  ]
}
```

The [fleet verifier](../../scripts/verify_key_retirement_evidence.py) checks
bucket creation time and metageneration, project number, and each live
object's generation, metageneration, size and Cloud KMS key. It rejects
extra live files under a selected backup prefix. Other records in the
scope still participate in key retirement. Include them in the list to
check their bytes too. Refresh any comparison report that predates the
provider audit or lacks the bucket creation time or scratch cipher.

To require the exact publication from a signed repository, add a
`signed_repository` object inside the corresponding `native_copy_checks`
entry. For example, the following pin uses the plan's local audit scope
`retained` and the inventory ref `daily:1`.

```json
{
  "signed_repository": {
    "scope_id": "retained",
    "ref": "daily:1",
    "audit_sha256": "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
    "stage": "stage-daily.json",
    "stage_sha256": "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
  }
}
```

Pin the exact local audit report and the original staging output.
Resolve `stage` relative to the plan. A single-generation receipt and a
complete multi-generation receipt are both accepted. Multiple checks can
share the same `stage` and `stage_sha256`. Select each generation by
`ref`. For a batch, the verifier checks every row against the local
audit, including manifest identities, signing policies, key descriptors
and the count of distinct blobs across the selection. A pending receipt
or an ambiguous selection blocks clearance.

The verifier compares the selected generation's published paths and
bytes against the GCS objects and ZIP. It reconstructs the reference
from the audited backup ID, manifest digest and staged reference revision.
It also reconstructs the portable seal from the manifest digest and
verified blob count. Both files must match the provider inventory by
length and SHA-256, even when the overall generation digest agrees.
A missing revision or a mismatch blocks clearance. Each additional
generation needs its own provider comparison for that coverage.
Successful matches appear in `signed_repositories` on the scope and
under `native_copy.signed_repository` on matching resources.
Each attributed member row records the comparison receipt in
`native_report_sha256`. For each verified blob, the object and ZIP
member rows also carry
`signed_member` with the original catalog or shard path, role, stream ID,
local scope, ref, manifest digest and generation digest. Use those fields
to trace an application key back to the signed repository when several
retained copies share the same ciphertext.

The scope result counts selected backups, native objects and ZIPs.
With `--dependency-manifest`, each matching live resource has a
`native_copy` entry with its kind, SHA-256, size and report digest.
Noncurrent and soft-deleted generations keep their own dependencies.
If another audit in the plan authenticated the same ciphertext, the
verifier also attributes known application keys and ciphers to the
GCS object and its uncompressed ZIP member. The manifest records
`native_member`, `native_container` and the contributing
`authenticated_scopes`. The key index can therefore point to a managed
field key retained in a downloaded copy. Signed repositories match each
catalog or shard blob by content digest. Storage-provider keys remain
specific to their physical copies.

The scope remains `provider_only` because this comparison cannot prove
complete application-key coverage. A missing digest match gives no
assurance that a member is free of retired keys. A native copy check
cannot clear application ciphers, supply a restore receipt or satisfy
a rolling recovery gate. Use separate scopes for portable
`archive_recoveries`.

In a non-rolling fleet plan with `backup_recovery`, every live native
object and ZIP in the scope must belong to a verified signed repository.
Link each record to its local inventory and stage through
`signed_repository`. The verifier records the comparison completion time
as `compared_at` on the link. Start the local restore job after the local
audit and the latest comparison for that repository. Its cold drill must
match the same publication digest. An unsigned record, an extra live
object, a historical generation or a soft-deleted copy leaves recovery
unverified even if all other records match.

## Report version 1

- `report_version` and `inspector_version` identify the contract and analysis.
- `source` contains representation, format version, bytes, and SHA-256 of the
  original input. The digest is published only after a complete stable scan.
  For portable input, `source.catalog_source` identifies the archive or its
  verified companion manifest. `source.catalog_sha256` binds the exact
  companion bytes used in the assessment. A companion must agree with the
  archive size and digest or the report is incomplete.
- `completeness` distinguishes traversal, dependency analysis, and dependency
  counts. Unknown expressions make analysis and dependency counts incomplete.
  Source failures have a stable `failure_code`, not a raw exception or path.
- `inventory` counts documents, metadata records, visited artifacts and shards.
  `requirements` groups dependency occurrences by kind and SHA-256 identity.
  Requirement digests are domain-separated by inspector version and kind.
  Counts cover the complete scan, not the displayed examples. A definition and
  its selected document/artifact values are distinct occurrences; these counts
  are not counts of distinct documents. Graph-only artifacts are validated by
  the core reader and are not included in the visited-artifact counter.
- `destination.capabilities_sha256` binds the exact capability file bytes used.
  The file itself is not copied into the report.
- `compatibility.verdict` is `compatible`, `blocked`, or `unknown`.
  Each requirement has a stable reason code and remediation.
  `compatibility.restore_blocker` identifies a known format or restore-path
  limitation even when no destination capability file was supplied. A
  portable companion that carries an active schema migration reports
  `unsupported_schema_migration` for independent restore.
  A mounted table with unique or foreign-key constraints can have a complete
  inventory and still report `coordinated_portable_export_required`. An
  independent portable export cannot carry the coordinated constraint cut.

The default library limits are 64 GiB input, 128 GiB scratch/expansion admission,
4,096 selectors and requirement groups, 16 MiB per metadata key or value,
16 MiB of retained selector bytes, 64 MiB per materialized document, and 32 total
examples (at most four per group).
Metadata keys and values are admitted before catalog/schema decoding on every
validation and inspection pass. Batch traversal borrows source bytes, so a rejected
record is not cloned first; a batch of individually bounded records may exceed
the per-record limit.
The document limit bounds logical JSON before output allocation, including
streamed zstd decompression and measured relational-row reconstruction. It also
bounds retained asset/chunk values before validation or dependency callbacks.
Artifact traversal borrows source bytes; vector and resolution artifacts retain
their own format and block limits rather than the document limit.
The expansion budget includes per-document compression inside decoded portable
blocks and is checked before dependency callbacks. Block readers enforce the
remaining output budget while decompressing, rather than materializing an
over-budget block first. Exceeding a limit produces an incomplete report. Examples
identify affected fields and document IDs; unsafe/long identifiers become
`sha256:...` labels.
Source URLs, query strings, passwords, producer configuration and credentials
are never emitted. Credential inventory uses the shared credential-field
policy, including bearer and capability tokens, and requires separate destination
evidence in addition to endpoint and model evidence. Digests are identity
bindings, not encrypted secret storage. Canonical identity hashing traverses
nested JSON with heap-backed frames, preserving sorted keys and exact numeric
normalization without depending on the process call-stack depth.

The inspector uses the restore format readers and schema decoders. It validates
all portable records, primes metadata before visiting rows, and decodes
relational rows with their historical schema. Lite reads each primary and its
historical schemas in a single read transaction. It enumerates the embedded table directory or the
standalone metadata owner's authoritative tables and ranges. Standalone index
and replication definitions are inspected alongside each table's physical
catalog and records, including definitions not yet reconciled into that table.
Selectors and model names are scoped to one table; the expansion budget covers
the entire file, rather than restarting for each namespace. Catalog discovery
is bounded by the definition and metadata-byte limits.

Unknown ownership profiles, unsupported mixed-engine/migrating layouts,
missing standalone catalogs, and private FK publication owners cannot produce
a complete compatible report. They return an incomplete report; unsupported
Lite layouts use `unsupported_lite_layout`. An embedded-only library reader
also returns this code for a standalone-owned file, whose catalog requires the
server inspector.

The inspector opens native primaries read-only and scans them with the same
bounded visitor as Lite. For plain native inputs, scratch defaults to `TMPDIR`, then `TEMP`, then
`/tmp`. For encrypted native archives it defaults to the working directory.
Supply `--staging-dir` to select the volume.
Process death can leave native/export scratch; durable orphan cleanup is a
separate responsibility. Cancellation is checked while hashing, extracting,
copying, exporting and visiting blocks/records.

The source is locked where supported, hashed before and after inspection, and
checked for descriptor/path replacement and size/mtime/ctime changes. Use a
closed database or a stable snapshot. A report is evidence about those exact
bytes, not about later modifications at the same filename.

## Semantic source inventory

Only fields selected by executable index/enrichment definitions are source
inputs. Ordinary document paths and URLs are not dependencies. Reader,
transcriber, document-extraction and PDF-page embedding inputs are media
locators; text producers inspect media directives rather than treating every
URL in prose as a fetch. Reader templates select rendered media parts before
falling back to their rendered locator text, so surrounding prompt text does
not become a source. Reader locator fallback shares execution's parser for
plain URLs, JSON strings and JSON URL lists; non-string list elements are inert.
At definition time, unknown fragments inside JSON strings retain their positions,
so static list entries and known origins still contribute dependencies. Unknown
JSON structure or escape sequences remain uninspectable. Copy producers preserve
literal text, including media-looking markers. Their template helper fetches
are inventoried independently of the copied output. Configured artifact consumers inspect their stored
asset/chunk input stream. Core validation also covers artifact envelopes and
retained provenance; a historical source string is not by itself an active
fetch requirement.

Model-aware chunking uses the execution path's source-input parser. Immutable
source references contribute their URI's access requirements; inline media
remains embedded. Its model requirement binds the enclosing chunk definition,
including the source selector, chunk policy, embedding target and dimensions.
Source references use the range transport's shared offline validation for immutable
pins, version kinds, supported schemes and URI bounds. Invalid contracts remain
unresolved even when destination capabilities attest support. No transport or
credential lookup is needed for this validation. Unrecognized or incomplete
structured inputs remain unresolved.

Active resolver catalogs include frozen adjudication models and credentials.
Their model evidence binds the complete resolver policy. A resolver's
`name_embedding` reference into another table does not establish that table's
model revision or preprocessing contract and remains `model_contract_unknown`.
Retired resolver identities retain historical state without executing it and
do not contribute active dependencies.

Prior-context render templates inventory executed helper fetches. Their output
is appended as literal text, including media-looking markers. Their named
retained artifacts are inspected as single values,
arrays, or `items` envelopes using the execution path's collection selection.
Unsupported helpers remain uninspectable even when no prior artifact exists.

Grouped chunk and embedding consumers follow the execution planner's upstream
group resolution, including dependencies declared before their group. The
inspector selects synthesized unit text from retained group assets and private
unit documents. Grouped model evidence also binds the group source definition,
including its source field, filtering, ordering and window policy.

Simple field paths, simple substitutions and static `media`, `remoteMedia`,
`remoteText` and `remotePDF` URL arguments are analyzed without fetching resources.
The inspector uses the runtime's Handlebars parser and path lookup, and combines
supported literal/substitution output before scanning media directives, using
the same whitespace-control functions as execution. Numeric substitutions
preserve the runtime's exact JSON number tokens.
Document-dependent URL components stay unknown during definition inspection.
A fully known scheme and authority still contribute their origin requirements,
even on empty tables; known local paths, credentials and retrieval selections
also remain dependencies. Open hosts, ports, query keys and filename suffixes
are not completed with invented values. Concrete documents supply their values,
while independent static fetches are still inventoried. The pure `media` formatter
and media segmentation are shared with runtime; remote helpers are never called.
Unfinished media markers remain literal text, as they do in execution. Known
error directives use the runtime validator and block compatibility before any
producer can run, including copy producers. Remote helpers use
`credentials="name"` (or a supported field reference); quoting and argument order
follow the runtime parser. Helpers with a known empty or absent URL return empty
output without fetching or resolving credentials, matching runtime execution.

When output is interpreted as media or a locator, remote helper output is
opaque: it can contain or complete media directives even when the fetch URL is
known. Its dependencies remain incomplete and cannot be certified by destination
evidence. Copy output, fixed chunker input, model chunker text, and template-free
generator or text embedding inputs do not interpret media markers. Locator
consumers still inventory source URLs, and templates that produce media parts
remain subject to directive inspection. Executed template helper fetch URLs
and credentials still require destination evidence; structured model chunker media
and source references follow the shared runtime parser. Unsupported
helper syntax, opaque output in interpreted positions, and custom loaders are
reported as `dependency_uninspectable`. This deliberately does not claim to
interpret all Handlebars programs. The supported media schemes (`http`, `https`,
`file`, `data`, `s3`, `gs`, `az` and `abfss`) are shared with the runtime transport. Unsupported schemes, including
`gcs`, and structured locators are `source_unresolved`; destination attestations
cannot enable an unsupported transport. S3 authority and object-key structure
use the downloader's shared offline validator. Complete references need both;
known template authorities can still contribute access requirements while their
keys remain unknown. Invalid references stay unresolved despite destination
evidence. Endpoint-style bucket/key selection also rejects empty keys at runtime.
Local paths/gateways and credential-bearing or expiring URLs block compatibility. Archive-member and page/fragment selection generate
separate destination retrieval requirements. URL credentials use the shared
credential policy, including API keys, bearer tokens, and fragment parameters.
Query parameters are split before
percent-decoding their names; encoded delimiters inside values do not create
credential or retrieval parameters. No resolver or URL rewrite occurs.

## Destination capability input

```json
{
  "version": 1,
  "configuration_id": "destination-configuration-revision",
  "requirements": [
    {
      "requirement_sha256": "<64 lowercase hex characters from the inventory>",
      "supported": true,
      "query_embedding": true,
      "future_ingestion": true,
      "model_revision_verified": true,
      "preprocessing_verified": true,
      "vector_space_verified": true,
      "dimensions": 768
    }
  ]
}
```

This is an evidence/attestation interface for a trusted caller. An inspector
cannot establish destination access or model availability offline. Omitted
capability information remains unknown, including when an otherwise empty
source has no dependencies. An explicit unsupported capability blocks its
requirement. Unknown versions, malformed digests and duplicate entries are
rejected. A caller must independently establish each assertion; copying report
hashes into a file with `supported: true` is not a compatibility check.

External media requirements identify the normalized origin, including port.
The caller must verify durable access to the selected sources within that
origin under its connection and egress policy. Connection requirements bind
the source connection/credential reference or object-storage scheme/bucket.
Retrieval requirements separately bind archive/page semantics. Neither the CLI
nor the library performs arbitrary-URL requests.

PostgreSQL replication definitions produce `replication_source` requirements.
Each digest binds the declarative source, including its DSN or secret/environment
reference, source table, slot, publication, routes and transforms. Runtime status
and action hints are excluded. The inspector does not resolve credentials or
open a database connection, and literal transform values are not media sources.
Unknown providers or malformed contracts produce incomplete reports.

A replication capability requires both `supported: true` and
`future_ingestion: true`. The caller must verify destination-managed credentials,
source-table access, and the slot/publication and logical replication behavior
needed for future ingestion. Empty capability files and generic connection
evidence cannot satisfy a replication requirement. DSNs and credentials are
hashed into the identity and are never emitted in the report.

Embedding requirements bind the canonical complete source definition, including
model configuration, input/preprocessing/template, dimensions and vector-space
assertions. Credential changes may conservatively change that binding. A model
name or a stored vector is insufficient. The caller must verify the actual
source and destination model revisions, preprocessing and vector space, and
support both query embedding and future ingestion with matching dimensions.
A missing dimension contract remains `model_contract_unknown`; this includes
sparse/external sources whose available metadata does not establish that
contract and stored vectors with no matching producer catalog. Non-embedding model producers require verified revision and future
execution capability. The inspector never selects another model or regenerates
artifacts.

Recheck the source digest and destination configuration/capabilities when
admitting a restore. This report does not reserve a destination table name,
capacity, credentials, or a source lease. Ordinary single-table restore has
reconciliation semantics for an existing matching restore. Strict create-only
admission must be carried through the durable job and enforced atomically at
metadata publication; a preflight-time absence check is insufficient.


## Create-only admission audit

Source checked at `89df7aff46cf6ae9fc948459a00cbeff08d81869`:

- The ordinary [table RestoreRequest](https://github.com/antflydb/antfly/blob/89df7aff46cf6ae9fc948459a00cbeff08d81869/specs/openapi/antfly/metadata.yaml#L6907)
  admits backup ID, location and connection, with no create-only mode.
- [Owned table restore](https://github.com/antflydb/antfly/blob/89df7aff46cf6ae9fc948459a00cbeff08d81869/zig/pkg/antfly/src/api/http_server.zig#L12549)
  checks existence before preparation, enters the restore lifecycle, rechecks
  existence at publication, and creates metadata for an absent target. An
  existing matching restore follows `reconcile_only`; identity mismatch returns
  `TableAlreadyExists`. These checks do not express the strict policy that any
  pre-existing target must conflict.
- [Staged cluster/cohort restore](https://github.com/antflydb/antfly/blob/89df7aff46cf6ae9fc948459a00cbeff08d81869/zig/pkg/antfly/src/api/http_server.zig#L19832)
  has a linearizable snapshot, `fail_if_exists` plan and replicated `reserve`
  command. That is a separate dispatch path from ordinary table restore.

Before integrating a caller that promises a new table, carry an explicit
create-only policy through request validation, durable job persistence, retry
and execution. Enforce name reservation/publication in the authoritative
metadata operation, retaining idempotent retries only for the same admitted
job/source. Test concurrent create versus restore, two restore jobs targeting
the same name, and recovery after reservation/publication. This preflight slice
does not change restore admission semantics.

## Check Compute Engine disks and snapshots before Cloud KMS retirement

Run `scripts/verify_gcp_disk_retirement.py` separately for every Google Cloud
project holding disks or snapshots. Use an independently maintained deployment
and retention inventory. Include every resource in the project, including
detached disks, replacement voters, restored copies, and snapshots of deleted
disks. Freeze resource and key changes during the check. Record each
project-relative resource path and immutable provider ID as a string. The
following inventory describes one project with four resources.

```json
{
  "version": 1,
  "project": "tenant-a",
  "copies": [
    {"resource": "zones/us-west1-b/disks/data", "id": "123"},
    {"resource": "regions/us-west1/disks/replica", "id": "124"},
    {"resource": "global/snapshots/archive", "id": "125"},
    {"resource": "regions/us-west1/snapshots/backup", "id": "126"}
  ]
}
```

Use a read-only identity with project-wide list access to Compute Engine
regions, disks, snapshots and instant snapshots, and get access to the disks
and snapshots. The verifier obtains an application-default token through
`gcloud`. Select the full Cloud KMS CryptoKey path to check its entire family
or append `/cryptoKeyVersions/N` for one version. Repeat `--retiring-key` for
additional targets.

```sh
python3 scripts/verify_gcp_disk_retirement.py compute-inventory.json \
  --retiring-key projects/123/locations/us/keyRings/r/cryptoKeys/data/cryptoKeyVersions/1 \
  --require-cmek --require-key-versions > compute-retirement.json
```

The audit paginates [zonal and regional disks](https://cloud.google.com/compute/docs/reference/rest/v1/disks/aggregatedList),
[instant snapshots](https://cloud.google.com/compute/docs/reference/rest/v1/instantSnapshots/aggregatedList),
[global snapshots](https://cloud.google.com/compute/docs/reference/rest/v1/snapshots/list)
and [regional snapshots](https://cloud.google.com/compute/docs/reference/rest/v1/regionSnapshots/list)
in each listed region. Each pass must cover every region named by the
aggregate disk and instant snapshot listings, including empty regional
and zonal groups. Both `zones/us-west4-b` and `zones/us-west4-ai2b`
require a scan of `regions/us-west4` under the
[Compute Engine naming rules](https://docs.cloud.google.com/compute/docs/regions-zones).
The fleet verifier also checks
both regional and zonal disk paths against `completed_snapshot_scopes`.
Keep the independently approved region list even if some regions have
no retained disks.

The audit reads each disk and standard or archive snapshot individually
to resolve its current encryption key. Before issuing a verified result,
the audit repeats the paginated listings, region discovery and resource
reads under the original deadline. A changed ID, missing resource, new
snapshot, changed key or failed confirmation makes the result unverified.
The report preserves known dependencies from the first pass.
Keep writes and inventory changes on hold through reconciliation. Two
observations cannot establish an atomic snapshot.

`--require-cmek` rejects
resources without a customer-managed key. `--require-key-versions` requires
the exact version for every customer-managed key. Even without these flags,
an ambiguous project alias or missing version that could match a retirement
target prevents clearance.

Exit code 0 means `verified_clear` for this inventory and target set.
Code 1 means `retirement_dependency`. Code 2 means `unverified`, including
incomplete listings, changed IDs, inaccessible or unstable resources, and
instant snapshots that lack independent key evidence. Keep the keys if any
check fails. Pin the JSON and inventory digests in the
[fleet plan](s3-storage.md#reconciling-retirement-evidence-across-storage-scopes)
alongside GCS evidence. The check
covers Compute Engine storage metadata only. For a version 6 or 7 fleet plan,
restore every global and regional snapshot and supply an independent local
directory audit and cold-read receipt in the fleet snapshot report. Verify
machine images, backup vaults and other projects separately before retirement.
