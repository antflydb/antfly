# Encryption at rest in Antfly

**Design and implementation status.** Use encrypted volumes and backup destinations as the production baseline. The delivery order is portable encrypted backups, transparent encryption for document and relational tables, and opt-in protection for individual columns and document fields. A table owner should be able to select a table once and have the policy cover every durable copy Antfly creates.

The choice depends on who may read the data. Volume encryption protects an offline disk. Portable backup encryption protects an archive after someone copies it out of the backup account. Table encryption lets an authorized engine query the data normally. Field encryption can give a role permission to read the rest of a row while withholding a sensitive value. An administrator who controls a running process can observe plaintext that process decrypts. Applications that must exclude the database operator need to encrypt those values before sending them to Antfly.

## Format and release policy

New protected storage and portable backups use AES-256-GCM. An explicit
cipher setting can enforce that choice. A missing setting does not enable
an alternative format. Released plaintext stores retain their migration
path. Intermediate encrypted files created during development of this PR
have no supported reader or upgrade path. Keep the released source store
or a verified export until recovery of the new generation succeeds.

Use the CLI and retirement verifier from the same build. Directory, WAL,
Raft, native archive, artifact and pgwire spool inventories report only
AES-256-GCM counters. Regenerate retirement evidence after upgrading from
a development build. A missing counter or an unexpected suite, even one
reporting zero objects, cannot prove full cipher coverage. A partial scan
can still establish that a key or cipher is in use.
[Retained key verifier](../scripts/verify_retained_backup_keys.py)

The exception for [released secret records](pkg/antfly-embedded/src/common/secret_record.zig)
is read-only support for AFSE v1. New records use AFSE v2. Storage key
envelopes reject AFSE v1. Previously released signed artifacts may require
historical verifier keys and policy. Those keys do not authorize new proofs.

QuePaxa split cutovers, successor readiness and native Raft return
receipts require both Ed25519 and ML-DSA-87. Upgrade metadata voters to
decoder 357 and QuePaxa data voters to decoder 118. Enroll the physical
and post-quantum keys of participating store roots before starting these
transitions. A key included in a receipt
cannot establish its own authority. Catalog apply checks the enrolled key,
and snapshot recovery checks the historical enrollment for the recorded
root incarnation. A split checks that a majority on each side can load
its enrolled signing keys before finalizing the source. Regenerate
classical-only development receipts before attempting a cutover.

The target for new durable proofs is a mandatory ML-DSA-87 signature,
including the post-quantum component of every hybrid proof. Classical-only
issuance must be removed before claiming that guarantee across all proof
families. Where asymmetric key wrapping is needed, target ML-KEM-1024.
Local symmetric key wrapping and provider-managed KMS operations have
separate policies.

The [native client default](lib/httpx/src/tls/client_compat.zig),
`hybrid_on_tls`, requires TLS 1.3 and a hybrid group on TLS connections.
It accepts X25519MLKEM768 or SecP384r1MLKEM1024. Explicit HTTP endpoints
can still use plaintext. Use HTTPS and `require_hybrid` to require TLS,
or `require_mlkem1024_mldsa87` for the strict group and certificate profile.
Qualify each proxy leg, SDK and provider connection independently.

**Qualification scope.** Results below apply to the named builds and
fixtures. Earlier measurements predate consolidation of the encrypted
formats. They provide baselines only. Recheck the current package before
release, including cold recovery, invalid-format rejection, key rotation
and signed restore. Deployed transport and cloud recovery need separate
evidence.

## Adding a storage path

Start with the owner of the data. For example, a Lite index builder can
ask the pinned [native file](pkg/antfly-embedded/src/storage/lite/native.zig)
for `requiresArtifactProtection()`. Preserve that decision through staging,
publication and export. A missing key for a protected owner must stop the
operation. The engine integrations still have different APIs, so check
every durable copy when introducing a new backend.

| Decision | Implementation |
|---|---|
| Where can an operator write temporary bytes? | Use the [SQL spill manager](pkg/antfly-embedded/src/sql/spill.zig) for queries and [platform scratch](lib/platform/src/scratch.zig) for disposable streams and rewritable blocks. Include tags and page metadata in the budget. |
| When should a provider resolve a key? | For Lite and portable backup keys, construct [`KeyEnvelope`](pkg/antfly-embedded/src/common/secret_record.zig) from the trusted owner and revision. For directory keys, use `KeyEnvelopeSet` with the exact payload sizes supported by the directory format. Unlock once at open. Keep the encoded envelope alive while using its borrowed dependency descriptor. |
| Which keys and ciphers must survive rotation? | Report wrapper and payload dependencies separately. [Retained inventory](../scripts/verify_retained_backup_keys.py) collects them and [fleet verification](../scripts/verify_key_retirement_evidence.py) reconciles copies. An incomplete inventory cannot clear retirement. |
| Who can read the result? | Check row and field grants before releasing values or derived results. Storage keys confer no SQL privileges. Keep pgcrypto inputs, transport identities and signing keys separate from storage keys. |

Extend the [storage source checks](../scripts/ci/test_zig_scratch_policy.py)
and test the bytes on disk, including abandoned staging files. For durable
formats, reopen after restart, reject a wrong key and a modified file, and
verify recovery from a retained copy after rotation.

For a rolling recovery, use the [operator checkpoint procedure](../docs/reference/s3-storage.md#resuming-rolling-recovery-checks)
after every planned voter store has been rewrapped and audited. The
[shared rolling verifier](../scripts/recovery/rolling.py) checks restart
order, per-group quorum and successor key availability. The fleet verifier
requires recovery evidence for audited backups, snapshots, artifact roots
and Pgwire spools before it can report the next restart or clear retirement.
A voter-only rolling plan is insufficient when those copies exist.
On resume it derives
the earlier restart decision from the pinned roster and the corresponding
prefix of verified receipts. The saved checkpoint must match that decision,
including its next voter, scope, required keys and readiness set.
The checkpoint's `voter_key_index` maps successor keys to audited live
stores and restart positions, including voters still awaiting recovery. Progress output
always withholds retirement clearance. Use the completed checkpoint
with the full fleet verifier before retiring a key.

For local Lite snapshots and portable archives, the
[local restore drill](../docs/reference/s3-storage.md#verifying-retained-backup-recovery)
generates version 2 per-copy fleet receipts after a cold read. Set
`backup_recovery.report_version` to 2 to require this format in the
fleet plan. Rolling plans that check backup recovery require version 2
automatically when the inventory contains a retained local backup.
This applies to restart checkpoints and final verification. Version 2
preserves the full Lite scan for physical snapshots
and restored portable archives. Managed receipts preserve the checks
digest, probe count, table inventory and authenticated file and field
key descriptors. The fleet verifier compares them with independently
audited copies before publishing the dependency manifest. Local, S3 and GCS
archives use the same [recovery checks](../scripts/recovery/drills.py).
The verifier still requires a separate restore for each retained native
repository or native primary archive. For signed native repositories,
version 2 binds the cold read to the [complete publication digest](../docs/reference/backup-preflight.md#record-native-recovery-evidence).
A signed provider comparison for the same scope and reference must match
the digest approved for that cold restore.

For each `native_primary_afe`, the [fleet verifier](../docs/reference/s3-storage.md#native-primary-cold-restore-evidence)
requires a version 2 backup recovery receipt, independent per-range voter rosters,
row count and digest, and a replacement key distinct from the archived wrapping
keys and the fleet retirement targets. Run the cold restore on an isolated
cluster. The local receipt issuer checks the pinned controller report
offline. Reusing a restored envelope for a second retained copy, omitting a
voter or supplying only success flags prevents fleet clearance.

Stripped Debug CLI `eeb3eabe94c8` passed the QuePaxa document and relational
data-key rotation drills with the local receipt issuer and fleet manifest
in the local four-case suite. Both runs scanned all 33 retained rows on each
of three destination voters before and after removing the archive,
staging repository and historical key from the recovery cluster. The
retained source archive continued to block retirement of its original key.
The suite also exercised three-shard restore after metadata quorum loss
and a five-voter overwrite restore. It scanned every shard on every
data voter before and after cold restart, comparing the key and all
fixture fields. The four cases passed in 104.41 seconds. These clusters
used full replication.

Stripped Debug CLI `fa8d91d9b557` also passed an encrypted QuePaxa
overwrite restore with six data nodes and three replicas per shard.
At least one source shard excluded the backup coordinator. The coordinator
routes snapshot seal, release and cancellation to the selected capture
voter, which also exports the snapshot. The test checked each restored
shard on its assigned voters, verified protected stores while stopped,
then checked the same placements and complete rows after cold restart.
The separate [native archive drill](e2e/antfly/test_backup_restore.py)
used the same binary to export an AES-256-GCM archive and restore it into
a fresh six-voter QuePaxa cluster. It covered three populated ranges
with 33 rows and a second archive with 22 rows and an empty middle range.
The drill pinned the source row inventories and recorded destination
placements from the metadata quorum before scanning. All nine assigned
replicas had to match their range before and after restart without the
historical primary key, staging repository or local archive copy.

The local issuer produced a version 2 receipt for each archive. The
archive-only fleet plan rejected a rotation of the three roster lists
that preserved the same six voter IDs. With the correct assignments,
the dependency manifest recorded all three destination groups and six
distinct voters. The retained export still blocked retirement of the
historical primary key. This drill exercises local storage. A hosted
drill must independently establish the approved placements, cloud
object identities and recovery permissions.

To check the four native archive cases across separate encrypted source
and recovery filesystems, run the following from the repository root.
The [volume fixture](e2e/antfly/encrypted_volumes.py) uses disposable APFS
images on macOS and LUKS2 mappings on Linux.

```sh
PYTHONPATH=scripts zig/e2e/antfly/.venv/bin/python -m recovery.local_transport \
  --focus encrypted-native-archives --binary zig/zig-out/bin/antfly
```

The runner selects document and relational data-key rotation plus both
three-range archives. It checks each cluster root, data voter and keyring
against its mount. The recovery cluster creates independent journal,
metadata, projection and snapshot keys. After removing the historical
primary key and local restore inputs, the drill stops all destination
processes, detaches the destination filesystem, remounts it and reopens
metadata before the data voters. The source remains mounted for retention
auditing. Missing remount evidence, a skipped test or a mismatch in the
post-restart scans fails the run. The JSON report identifies the exact CLI
digest and cases. Its `volume_recovery` object records the profile
(`apfs` or `luks2-ext4`), kernel release, machine architecture and number
of verified remounts. The runner checks the profile on every test, so
results from different platforms cannot be combined into one run.
This report covers local recovery only.

Stripped Debug CLI `fa8d91d9b557` passed all four APFS cases in 140.31
seconds. After each remount, the CLI verified each primary envelope against
its owner and the replacement keyring before data startup. The reports
matched the pre-detach results, and the archive and staging repository
were still absent from the destination.

If a backup coordinator loses confirmation of a metadata write, the
[cohort driver](pkg/antfly/src/api/backup_cohort_driver.zig) reads the
committed job through the linearizable catalog. It advances only when
the complete canonical job matches the intended transition, including the
attempt, revision, plan, owner seals and manifest digest. If the catalog
still contains exactly the previous job, the driver can read up to six
more times within the request deadline. For initial admission it waits
only while the job is absent. A conflict, read failure or exhausted budget
leaves the write unconfirmed. The driver never resubmits that write.
Successful writes keep the compact progress record and do not incur this
extra read.

The multi-roster fixture checks that every assigned voter can serve its
empty range before loading data. It separates the 30-second setup write budget
from a 90-second observation window after an uncertain response. Every
expected document must match in one complete read pass. The fixture
never repeats the uncertain transaction.

On Linux ARM64, stripped Debug CLI `c070d910ca2f` passed all four
LUKS2/ext4 cases together in 259.23 seconds on LinuxKit 7.0.14. The report
confirmed four destination remounts across document and relational key
rotation, populated multi-roster recovery and an empty middle range.
Earlier runs included an unknown metadata publication outcome and an
unconfirmed setup transaction. Reliability under sustained load still
needs measurement. The harness retries a
backup request only after an explicit HTTP 503 `backup_decoder_unavailable`
rejection during preparation.

The [local dual-signer drill](e2e/antfly/test_hosted_backup_signers.py)
passed on stripped macOS arm64 CLI `24e714692540` for the data and
metadata coordinators in 247.40 seconds combined. It computed the
generation pins directly from the published files before opening the
repository, checked them in the fleet manifest after cold recovery,
and compared both generations with simulated GCS copies. The signers
and storage endpoints were local.

For a machine-readable inventory, pass `--dependency-manifest` to the
[fleet verifier](../scripts/verify_key_retirement_evidence.py) with a
version 3 or newer plan. The [manifest contract](../docs/reference/s3-storage.md#fleet-dependency-manifest)
preserves distinct component roles before matching retirement targets.
Use `dependency_manifest.key_index` to locate all copies and roles for
each observed key reference and version. An unknown version has its own
entry. Use the indices only with the manifest that supplied them.
The [retirement target index](../scripts/recovery/retirement_targets.py)
matches application references, Cloud Storage generations, Compute Engine
copies and rolling voter recovery keys. It groups potential project aliases
by resource path and version. Unresolved aliases prevent clearance.
Use `matched_retiring_keys` to locate each affected component. For verified
backups the resource's `backup_recovery` links the pinned report digest and
recovery time to the exact local reference, S3 version or GCS generation.
The [receipt index](../scripts/recovery/evidence.py) also links live
directory keys to voter and rollout evidence, distinguishes retained
directories and links artifact roots and replication spools to cold-open
checks. A partial rolling checkpoint cannot publish these links.
The packaged CLI test collects a Lite file and an encrypted backup sharing
a wrapping key and compares both envelope descriptors to the reconciled
manifest. Keep the retirement verdict and recovery receipts with the
inventory.

### Inheritance checks before merge

- **Storage.** New LSM adapters default to no host scratch directory.
  A provider can nominate a path or explicitly decline staging. Text
  posting builds and merges share the authenticated scratch selection
  on [PersistentIndex](pkg/antfly-embedded/src/storage/persistent.zig).
  Index options and direct text index opens inspect every direct child LSM
  configuration before selecting scratch. A child directory key or WAL
  protection requires protected staging even when the parent sets no flag.
  [Primary resolution](pkg/antfly-embedded/src/storage/db/config.zig)
  preserves child options and native sinks. Each new LSM child must name
  its storage provider in `storage_fields`. Only the opened primary supplies
  the borrowed directory owner. Rebinding options to a different mount
  preserves the requirement for encrypted scratch even when the new primary
  has no directory key. Lite catalog sinks and index staging both derive
  this requirement from the mounted file. Test encrypted staging and retained
  generations for each new backend.
- **Dependencies.** Use [KeyDependency](pkg/antfly-embedded/src/common/secret_record.zig)
  for both standalone and nested inspection reports. Register the format
  in the [recovery reader](../scripts/recovery/key_dependency.py). Test
  missing, conflicting and substituted descriptors with the packaged CLI.
- **Authorization.** Derive distributed reads through
  [query authorization](pkg/antfly/src/api/query_authorization.zig).
  MATCH predicates borrow the admitted source and keep their own decision
  caches. Resolver candidates bind the target table grant before point,
  bulk and ranked reads. For recorded context artifacts, keep the admitted
  source names through execution. Preserve foreign target grants and
  projection audiences across graph retries. Recheck those grants, audiences,
  physical-to-logical mappings and unrestricted producer grants before returning
  owned JSON, starting a stream, writing each nonempty chunk or handing off
  a typed or native graph result. Plain public searches with a live user
  manager also recheck the root table permission and, for instance-bound
  identities, the resolved row predicate. This applies even when no foreign
  traversal or recorded producer contributed. Object-backed document queries
  and stale lookups check live grants before execution and again before
  copying the runtime response. Object reads also repeat the durable row
  policy lookup at that boundary, including internal index observations
  with no caller identity. A serving native policy blocks object reads.
  Before returning owned JSON,
  the public distributed join and foreign query paths recheck the root and
  each nested right table. NDJSON batches retain the distinct logical root
  and join scopes across lines and recheck them before returning the batch.
  They also recheck each object table's policy publication once at that point.
  The batch retains graph targets, projection audiences and recorded
  producer bindings across lines. Final delivery resolves them again with
  fresh catalog lookups. A denied input discards the whole response.
  Memory for the grant set grows with distinct scopes and projections.
  Each line still accounts for its graph grants against its own work budget.
  Composed unions and overlays keep a separate set of grants for each
  source under the shared query memory budget. Refills reuse the source's
  catalog revision. After the workers finish, the coordinator rechecks each
  source and any saved query grant before returning counts, hits or cursors.
  Buffered batches, composed queries and owned join results share one
  credential snapshot across root, join, graph target, projected artifact
  producer and saved-source checks
  for a locally authenticated account instance. Streaming graph and artifact
  results take a fresh snapshot for each delivery check. The server checks the local
  authorization revision again under the user manager lock before release
  and rejects expired API keys. A concurrent policy write on that manager
  can reject the result even if it concerns another user. Catalog and
  storage reads remain separate from this local revision check.
  Each guarded query releases one owned result, one typed or native graph
  result, or one stream. A failed callback cannot resume after a regrant
  or switch to another delivery path. The coordinator checks the declared
  byte count against the completed writes before accepting stream completion.
  Revocation cannot retract bytes already delivered or interrupt an in-flight
  sink call. Rechecking between writes adds policy lookups and can repeat
  catalog reads for artifact and graph sources.
- **Proofs.** The [shared policy](pkg/antfly/src/metadata/hybrid_proof.zig)
  negotiates managed file, initial foreign key retirement, SQL binding,
  relational index and native foreign key generation proof versions. A durable hybrid requirement blocks
  rollback to an older reporter or protocol. Historical verification must
  use the accepted record's policy. Test each new family before and after
  activation and after a cold reopen.
  The [architecture checks](../scripts/ci/test_zig_scratch_policy.py)
  inventory direct root verification and Ed25519 signature references in
  server code, including simple namespace aliases. Review additions against
  the shared proof registry and test actual historical policy enforcement.
  A source reference alone cannot establish whether a verifier also requires
  a post-quantum signature.
  The `GroupFloor` registry binds each group-wide proof requirement to its
  catalog key, marker bytes and minimum decoder. CDC bootstrap, source
  receipts, initial child receipts and signed native restore manifests
  advance on accepted evidence.
  Root enrollment alone leaves these requirements unchanged. Live admission,
  standby replay and Raft snapshot validation use the same descriptors.
  Register the snapshot projection and every transition that can advance
  the floor in [`FloorCapture`](pkg/antfly/src/metadata/storage/apply_store.zig).
  The registry supplies full snapshot keys and incremental capture masks.
  The command journal and standby codec recognize the registry's canonical
  group keys. Each floor needs a matching named bit in the standby wire format.
  Replay and checkpoint restore reject a foreign group, an unexpected or
  missing marker, duplicate markers and mismatched marker bytes.

Managed rotation admission and replay use
[`RotationState.protocolVersion`](pkg/antfly/src/metadata/managed_table_file.zig).
Replay also accounts for the retained predecessor's storage requirements.
A countersigned cutover requires decoder 325 even before activation of the
separate managed installation policy at version 338.

Historical proof readers use
[`Identity.confirmedIdentity`](pkg/antfly/src/metadata/store_root_enrollment.zig)
to match the original physical claim to a catalog row in the same read view.
A classical claim can predate enrollment. If the receipt requires a
countersignature, [`lookupVerifier`](pkg/antfly/src/metadata/hybrid_proof.zig)
checks the complete ML-DSA-87 public key against that row's fingerprint.
Copy the verifier before reading a detached signature because the next
catalog read can reuse the buffer. Keep each format's original activation
record and commitment checks.

Native restore, native readiness, SQL bindings, managed files and cohorts,
and relational index receipts use this lookup. Native mount digests also
check the identity row for each voter before including the key fingerprint.
This adds one catalog read per voter when deriving a mount digest. The digest
format and the enrolled keys stay unchanged.

Use the [detached proof registry](pkg/antfly/src/metadata/detached_proof.zig)
through `hybrid_proof.detached` for metadata receipts that carry a separate
ML-DSA-87 signature. Its domains cover schema validation, logical replication, source apply,
managed files, cohorts, rotation,
initial child roots, foreign key retirement, SQL boot and binding, CDC
initialization, native restore, readiness and drain receipts. The seven
native readiness and drain domains retain their original spelling. Other
detached domains append `/mldsa87/v1`. The registry handles signing,
verification and canonical unpadded Base64. SQL also retains raw signatures
in the catalog. Index proofs keep their combined verifier, signature and
evidence framing.

For optional detached signatures, `Family.admit` pairs the verifier and
signature only when both are present. It rejects a missing signature for an
enrolled fresh proof and an unexpected signature without a verifier. The
installation reader can also accept a retained classical acknowledgment
that predates enrollment. A retained countersignature always requires its
verifier. Required hybrid receipts use `Family.require` or bind a mandatory
signature directly. The evidence borrows the key and signature until
verification. Run `zig build antfly-metadata-proof-policy-test -Dstrip=true`
from `zig/` to check the policy and historical receipt cases.

Each adapter still verifies the classical receipt and constructs the
transcript. It must select the family from the operation, resolve enrollment
from trusted metadata and enforce the applicable activation or historical
policy. Registering a domain alone does not enforce those decisions.

The [architecture checks](../scripts/ci/test_zig_scratch_policy.py) cover
these storage and query adapters, direct index signature operations and
metadata access to physical verifier rows. They also flag new direct
ML-DSA primitive calls and inline ML-DSA domains in metadata adapters.
Root enrollment verifies the initial key binding separately.
The [candidate CLI checks](../scripts/test_key_dependency.py) exercise
the reporting contract. These checks cover specific integrations.
Broader backend and operator coverage remains open.

### Document lookup authorization

HTTP and MCP document reads go through
[`lookupVisibleDocument`](pkg/antfly/src/api/http_server.zig).
The storage owner evaluates the credential filter against the visible
logical row before selecting fields. A routed owner must acknowledge
the filter. Private controls that do not load a document cannot make
that acknowledgement. The public result goes through the same derived
artifact checks for both callers before returning chunks, embeddings
or artifacts.

## Consensus backend coverage

The upstream QuePaxa backend is opt-in. Raft remains the production
default. Each backend has its own table encryption enrollment and
qualification below. The merge preserves the upstream QuePaxa command
and capability IDs and assigns new IDs to conflicting commands from
the encryption draft.
The upgrade path covers released plaintext stores. Intermediate encrypted
formats from PR builds are outside that path. The [QuePaxa storage settings](#quepaxa-replica-storage)
protect consensus records, metadata and data apply projections, and enrolled
group table primaries and change journals. Separate artifact stores, transfer
staging, peer transport, and cross-backend recovery require their own
encryption qualification.

The stripped Debug CLI with SHA-256 prefix `d81cc023004d` passed all
six local QuePaxa encrypted replica cold restarts covering document
and relational storage, restore failover and data key rotation. It also
passed graph cold restarts on QuePaxa and on Raft with a disposable
encrypted APFS volume. Transported primary decoders use a read-only
primary and an in-memory journal during initial staging and resume.
Live replicas still require their configured durable journal. These
checks cover local recovery only.

The macOS arm64 CLI at SHA-256 prefix `4b5700345e95` was built with
`-Dstrip=true` after merging `c9583c4bbe`. It passed the encrypted
Raft replica rotation and the opt-in QuePaxa cluster backup and restore
in one 44.25-second run. The first packaged run passed QuePaxa recovery
and returned an intermittent internal-service error during the Raft
recipient restart. The Raft scenario passed twice afterward on the same
package. All 25 QuePaxa protocol tests, the QuePaxa shard split drill,
and the stripped storage-owner build and tests passed. The QuePaxa
online merge drill admitted the merge and timed out before source
release.

The stripped follow-up package `38d7336c3aef` passed QuePaxa online
merge, shard split, backup restore, and the encrypted Raft rotation
in one 82.51-second run. QuePaxa now advertises the
decoder for inherited audience data in online merge effects. An
existing shard still checks every voter before committing a higher
decoder floor. The runtime classifies merge write results before
returning them to the HTTP listener, so an unsupported decoder
produces an explicit upgrade response.

The stripped macOS arm64 package `781bd7d51059` passed a six-node
QuePaxa cold-recovery drill. It authenticated the catalog voters' key
envelopes, rejected a metadata restart with a missing or wrong keyring,
and recovered a committed document after restarting all three data
replicas. The test checked the data journal segments for the original
document marker. The existing QuePaxa backup and restore and encrypted
Raft rotation cases passed on the same package in a 61.98-second run.
With `ANTFLY_QUEPAXA_WAL_KEYRING` enabled, the package passed QuePaxa
online merge, automatic shard split, and backup and restore in 44.10 seconds.
[QuePaxa recovery test](e2e/antfly/test_backup_restore.py)

After merging `490ca80237`, the stripped macOS arm64 CLI `15f696b1dd09`
passed QuePaxa cold recovery, online merge, shard split, and backup and
restore with both keyring settings enabled in 54.95 seconds. The cold
recovery removed one projection, verified that startup left it absent,
restored it, then rewrapped its key. The voter rejected the previous
wrapping key and rejoined with the replacement. QuePaxa backup and restore
with keyrings disabled and encrypted Raft rotation passed on the same CLI
in 51.84 seconds. The follow-up stripped CLI `fa6914b88926` passed the
catalog rewrap case again and gave co-located agent replay the catalog's
thread stack budget. The unencrypted control and encrypted agent deployment
both recovered an acknowledged job across quorum loss and worker handoff.
The encrypted drill authenticated all three agent projection envelopes.
[Catalog recovery](e2e/antfly/test_backup_restore.py) · [Agent recovery drill](bench/consensus/hosted_agent_recovery.py)

The stripped macOS arm64 CLI `b818aa04c55e` passed QuePaxa cold
recovery, online merge, shard split, and backup and restore with encrypted
data apply projections in 58.59 seconds. The cold drill authenticated the
node and group envelopes, checked the projection WALs for the document
marker, rejected missing and wrong projection keys, and recovered the
document after restarting all three data voters. A separate native test
recovered an encrypted snapshot spool into a store with a different local
wrapping key and rejected plaintext, damaged, truncated, and wrong-scope input.
Encrypted Raft replica rotation also passed on the same CLI.
[Cluster recovery cases](e2e/antfly/test_backup_restore.py) · [Native snapshot test](pkg/antfly/src/data/storage/raft_apply_store.zig)

Packaged recovery also covers plaintext QuePaxa migration into a fresh
encrypted QuePaxa cluster, as well as portable recovery between Raft and
QuePaxa in both directions. Those tests recover into new consensus
groups. In-place upgrades that retain existing replica history remain a
separate deployment case.
[Plaintext QuePaxa migration](#migrating-a-plaintext-quepaxa-table-to-encrypted-quepaxa) ·
[Raft recovery](#recovering-an-encrypted-quepaxa-table-into-raft)

The stripped macOS arm64 CLI `0d93e7fe6f5f` passed QuePaxa cold
recovery for documents and indexed relational rows, document online merge,
automatic split, and document backup and restore with table-owner encryption
enabled. The cold drills authenticated the table primary and change journal
envelopes on all three voters and checked the primary WALs for a plaintext
marker before restarting them. Encrypted Raft replica rotation passed on
the same CLI. Both portable and native mixed relational restore drills
stalled at the catalog topology decoder gate with
`TableTopologyProtocolUpgradeRequired` before staging restored ranges.
QuePaxa now activates the restore audience-binding decoder when every catalog
voter advertises it. The existing startup floor lets ordinary restores proceed
while catalog voters are still rolling forward. The data owner activates the
restore-specific batch decoder at a committed position after every data
voter confirms support. These gates cover the shared cohort audience
bindings for portable archives and ordinary native-format cluster backups.
Encrypted native-primary restore uses a separate proof gate.

The stripped macOS arm64 CLI `a0d702da8bfc` passed the expanded QuePaxa
cold-recovery drill for a ranked document search and an indexed relational
lookup. On each data voter, the document drill found a full-text segment in
the protected page format and scanned the persisted index directory for
the private search term. The term was absent from every file scanned.
Every data endpoint returned the search hit after all three data voters
restarted. This covers the default full-text index on a fresh enrollment.

The stripped macOS arm64 CLI `270cf83c0d66` passed automatic split and
online merge on Raft and with QuePaxa journal, projection,
snapshot-transfer, and table keyrings enabled. Raft resolves both shard
routes before probing whether they support the context-audience decoder.
The QuePaxa split drill found primary and change-journal
key envelopes for both ranges on all three voters, and scanned the
retained primary files for two sampled payloads. Neither payload appeared
in those files. Two cold-restarted voters recovered all 96 documents
across the split. The online merge released the source range and returned
the original documents from the remaining ranges.
Stripped package `510de5eb1b67` passed the Raft and encrypted QuePaxa
split and merge drills. After the QuePaxa merge released its source and all
three data voters were stopped, the drill authenticated separate primary
and change-journal envelopes for both surviving ranges on every voter.
Four sampled document markers were absent from their primary trees.
After restarting all three voters, group-local reads recovered all four
documents from their respective ranges on each voter.
On the same package, a typed relational table with an indexed column
split into two replicated ranges. The drill authenticated each range's
primary and change-journal envelopes on all three stopped voters and
checked their primary trees for sampled indexed values and row payloads.
After a cold restart, the secondary-index range query returned all 96
original rows and payloads through each data endpoint.
The encrypted relational merge drill also passed on that package. An
online merge released the source range, and the secondary index returned
all four rows and their payloads through every data endpoint before and
after a cold restart. With all voters stopped, the drill authenticated the
surviving ranges' primary and change-journal key envelopes and found none
of the sampled indexed values or payload markers in their primary trees.
On stripped package `8b5d0e26392b`, QuePaxa split and merge passed for both
document and indexed relational tables with independent keyrings for the
consensus journal, metadata and data apply stores, snapshot transfer, and
table primaries. The drills authenticated the root and per-range data apply
envelopes and the table primary and change journal envelopes. With the data
voters stopped, they scanned each replica root for sampled row and index
values, then verified recovery after restart. The six-case run included
Raft document split and merge controls and passed in 113.26 seconds.
On encrypted APFS, stripped Debug CLI `76acb4249e4e` passed indexed
relational split and merge drills with three Raft data voters. The first
cold majority updated both ranges with one voter offline. A second cold
majority containing the lagging voter recovered both updates, verified
through index lookups and voter-local reads. The drills checked all six
active table directories and the scratch path on the mounted volume.
This evidence covers host-volume protection only.

The split and merge drills on stripped Debug CLI `b511c8e54730`
authenticated the directory keys twice, with all three voters stopped
before and after the cold recovery query. Each owner retained its store
ID. Both scans checked the full replica roots for sampled raw and
Base64-encoded prefixes from indexed columns and payloads. This covers
files present at either stop. It cannot detect a temporary file already
removed before the scan.
On encrypted APFS, stripped Debug CLI `2b57ce57838f` passed four
QuePaxa split and merge cases. Three- and five-voter document merges
recovered full-text search after two cold restarts. The drills checked
the protected segment footers, authenticated seven envelopes per voter
for the two surviving ranges and root, and confirmed that rewritten
documents stopped matching their previous terms. After a five-voter
split, a second cold majority recovered updates and deletions with just
one voter in common with the committing majority. Direct local reads
checked the updated rows on both formerly lagging voters. These tests
use different majorities of the same membership.

Replicated splits can retain old full-text postings on the source.
Native text search now checks candidate ownership against the shard’s
half-open range before selecting the page and counting hits. An existing
key policy must also admit the candidate. On encrypted APFS, stripped
Debug CLI `bee133257881` passed five-voter Raft and QuePaxa split drills.
The tests check exact IDs and totals at the split boundary, update and
delete documents on both sides, then verify direct reads and routed
searches on a second cold majority. They authenticate the directory
keys and check protected segment footers while the voters are stopped.
The same build passed both five-voter document merge drills and the
Raft indexed relational split and merge drills with protected transfer.
Stripped Debug CLI `75c9944c34b5` passed both split and both merge
drills with range-scoped distributed scoring. The split tests checked
the exact BM25 score of unique terms on either side of the boundary
on all five voters. The earlier Raft build scored these terms 4.57
and 4.06 because retained postings counted twice. With 96 equal-length
titles, both ranges now score each unique term at `ln(97 / 1.5)`.

The storage owner caches one range per immutable text segment.
A mixed segment retains a membership bit per document and caches
field lengths on demand. A range change replaces the cache entry
while active readers retain their original view. An explicit document
filter still restricts the owned set. Ordinary tombstones follow the
existing scoring convention until compaction. The regression covers
the split corpus before subsequent edits.

On encrypted APFS, stripped Debug CLI `c50c411ebe38` passed the
three- and five-voter relational split and merge drills. In both
five-voter cases, the first cold majority replaced indexed values in
both ranges. A second cold majority with one voter in common returned
the complete expected index results. Direct local reads verified both
updated rows on the two returning voters. The stopped-store checks
authenticated nine envelopes per voter for two groups, including the
consensus journals, and compared store identities across restarts.
The journal check binds the key to the configured incarnation, group,
epoch and voter, and checks that the application in the applied cursor
agrees across replicas. The five-voter full-text merge, document split
and cluster restore also passed with this check enabled.
Stripped Debug CLI `1544ac0d5574` passed the five-voter relational
split and merge drills with a third cold majority. The second majority
deleted the rewritten rows and inserted successors in both ranges.
Only one voter carried those changes into the third majority. Tests
verified local rows and deletions, routed index contents and protected
store identities through a full restart. The roster stayed fixed.

Stripped Debug CLI `e9889d44f781` passed the three- and five-voter
full-text merge after extending the drill to write across the merged
and untouched ranges. With five voters, the test brought both lagging
voters back with one member of the committing majority. Each returning
voter recovered both rows and the new terms. The old terms stayed absent
after the full roster restarted, and the stopped-store audit found the
same encrypted store identities throughout.
[Topology drills](e2e/antfly/test_backup_restore.py)

Storage owners can use a caller-provided allocator for database work.
Backup pin, export, reclamation, and source-publication responses use
the C allocator that releases their buffers across the storage-owner
boundary. The stripped linked tests exercised native and portable
exports from a sealed backup with a caller-provided allocator, reclaimed
its pin after closing the owner, and reopened a retained QuePaxa merge
donor before releasing its cut. The stripped macOS arm64 CLI
`e7d6a85f7ffa` passed the native Raft and QuePaxa and portable QuePaxa
restore drills through coordinator loss and data-voter restart.
[Backup owner test](pkg/antfly/src/storage/kernel_owner_test.zig) · [Mounted QuePaxa tests](pkg/antfly/src/data_runtime_test_root.zig)

The stripped macOS arm64 CLI `5e5f0a1abf0f` passed the portable mixed
restore with encrypted QuePaxa journals, catalog and data projections,
snapshot transfer, and table primaries. The drill recovered both tables
through coordinator loss and a data voter restart and checked the
relational index results at every data endpoint. Ordinary document backup
and restore passed on the same CLI.

The stripped macOS arm64 CLI `0989ece3f46f` passed the native and portable
mixed restore drills with the same QuePaxa encryption settings. The native
reader verifies the pinned manifest and archived directory envelope before
opening the copied encrypted primary read-only. It uses the historical key
through the data worker's directory provider. Restored rows commit under
the destination primary's own key. The owner suite covered independent
archive and destination wrapping keys, resume after reopening, and rejection
of a modified manifest, a modified envelope, and an unavailable archive key.
The native restore depends on recovering the archived wrapping key with the
deployed recovery identity. During a bounded native checkpoint transfer
into a protected primary, the worker seals the transfer cursor, including
the checksum's partial block, under a wrapped key bound to the restore
scope. On upgrade from an unkeyed cursor, the worker discards that cursor
and downloads and checks its staged prefix again. Owner tests verified an
interrupted transfer across this upgrade, cold reopen, and ciphertext
damage. The stripped macOS arm64 CLI `3726f31fc1c8` passed native and
portable QuePaxa crash recovery, QuePaxa cluster backup and restore, and
Raft key rotation.

For a new restore of an older native backup with a whole-tree checksum,
the coordinator captures the checkpoint manifest during checksum verification.
The plan pins those manifest bytes when its inventory matches the verified
tree and it has the source namespace evidence required by the restore.
The owner can then transfer the primary and required metadata in bounded
slices and skip staging the old projections. The stripped macOS arm64 CLI
`f1c9efd80abd` recovered archives with legacy declarations after coordinator
and owner crashes on Raft and QuePaxa, including an encrypted QuePaxa
primary. For an unmanifested logical backup, a protected destination
verifies the full tree while writing the store and legacy change journal
to encrypted scratch. The decoder reads those records after checksum
verification. The logical format descriptor and any required cohort
receipt are buffered in memory. A cohort restore requires the receipt to
match the expected seal before import. Owner tests verified ciphertext
scratch on filesystem and mock object-storage inputs, corruption rejection
before publication, and cold reopen of the encrypted decoder. With a valid
tree checksum, the cohort tests recovered with a matching receipt and
rejected missing and mismatched receipts before publication. An injected
generation manifest fails the expected tree checksum before fallback can
run. The stripped macOS arm64 CLI `b903fe69e923` passed the older
whole-tree native crash-recovery cases on Raft and QuePaxa and the portable
QuePaxa case.

A pinned native logical manifest lets the owner verify the store and optional
legacy change journal independently. Protected destinations write both inputs
and their transfer cursors as ciphertext. The decoder checks the captured
origin and any repository schema proof before publication. Owner tests resumed
a bounded transfer after a cold reopen, rejected damage to the encrypted
spool before publication, and finished importing with the repository
unavailable once the decoder had been published. They also exercised a
destination without a keyring. The stripped macOS arm64 CLI `04bc98ee2882`
passed the two native crash-recovery cases and the portable QuePaxa
regression after this change.

A protected restore owner can also pin a compatible native manifest for a
previously created restore plan that omitted the manifest digest. It hashes
the original archive tree and checks the archived cohort receipt when the
plan has a seal. It then seals the manifest identity under a key bound to
the original restore scope. A restart can use that proof for bounded transfer
and decoder reopen. An enrolled physical source-vector checkpoint retains
its ciphertext and still requires its archived wrapping key. The stripped
owner suite resumed a preexisting plan across a restart, rejected damage to
the local proof, and recovered the exact vector from the staged ciphertext.
It also rejected recovery without the archive key. The stripped macOS arm64 CLI
`725394d15d47` passed the legacy native crash-recovery regressions on Raft
and QuePaxa and the portable QuePaxa regression.

Bounded physical restores into a protected primary now encrypt all staged
source-vector files, including those in older archives that stored vectors
in plaintext. The files share one wrapped tree key and derive separate file
keys from their authenticated paths. The decoder opens block directories and
reads payload ranges through the staged ciphertext. An interrupted transfer
discards raw source-vector files left by an older partial staging attempt.
The owner suite recovered vectors from both archive formats after restart
and rejected ciphertext damage before using the decoder. Already prepared
or published generations from earlier builds still follow their original
staging format. The stripped macOS arm64 CLI `529abcfcb090`
passed the native Raft and QuePaxa crash-recovery cases, the portable
QuePaxa regression, and the standalone source-vector restart case.

A protected destination also uses this transfer for native logical archives
with plaintext-format source vectors and a verifiable native manifest. It
authenticates the vector files independently, initializes the encrypted
logical primary, and uses the staged ciphertext to validate the decoder.
It hard-links the immutable ciphertext into the candidate before publication,
so a retry can reuse the authenticated download. Multiple small vector files
can share one transfer turn's byte budget. The stripped owner suite recovered
both a current logical export and a legacy-format fixture with external
vector references. It resumed with the repository unavailable and rejected
damaged vector ciphertext. The stripped macOS arm64 CLI `d9e9fcff2dba`
passed the Raft and QuePaxa recovery regressions and the standalone
source-vector restart case.

Unmanifested logical backups with plaintext-format source vectors stage
those files as ciphertext in the same pass that verifies the whole-tree
checksum. After the checksum matches, the owner seals a file inventory
under the restore scope. A published decoder can reopen the encrypted
vector files using that inventory without reaching the repository. The
stripped owner suite recovered an exact vector from a legacy cohort
fixture and rejected damage to the retained inventory on cold reopen.
An interrupted whole-tree verification can restart from the source.
The stripped macOS arm64 CLI `a0d702da8bfc` passed both native
crash-recovery regressions on Raft and QuePaxa, the QuePaxa portable
regression, and the standalone source-vector restart case.
[Cluster recovery cases](e2e/antfly/test_backup_restore.py) · [Mixed-version catalog test](bench/consensus/metadata_replication_test.zig)

When a restore targets a protected directory primary, portable import uses a
separate encrypted LSM decoder with an owner identity bound to the restore
scope and destination owner. Repository and peer imports use this policy
for the decoded rows and the durable import cursor. Owner tests verified
reopening after interrupted publication, rejection of a damaged envelope,
and rejection under a different restore scope. The stripped macOS arm64 CLI
`11305cbf541d` passed both mixed QuePaxa restore drills with protected
directory primaries, coordinator loss, and a data voter restart.

Bounded repository downloads and peer transfers into an encrypted directory
primary also protect the temporary input archive. The restore worker writes
authenticated 64 KiB frames with a separate wrapped file key and reads
those frames directly during verification and decoding. It seals repository
progress, including the checksum state and any unfinished frame, before
acknowledging the new offset. It also seals the peer verifier's cursor,
checksum state, and the index records for digests, sizes and offsets.
The verifier reads fixed-size records by ordinal and syncs footer locators
before advancing its cursor. An older protected cursor rebuilds its
plaintext index from the same encrypted archive when verification resumes.
Owner tests covered reopening a partial download, rebuilding an older
index, replaying an interrupted locator write, and rejecting damage to an
archive frame, a verifier cursor, or an encrypted index record. The
stripped macOS arm64 CLI `fa58ff869b5b` passed both mixed QuePaxa restore
drills, ordinary cluster backup and restore, and Raft key rotation.
Legacy portable restores without a cohort or repository schema proof also
use the authenticated spool and encrypted decoder when the destination
primary is protected. The download resumes by byte range and verifies the
full archive SHA-256 before import. The stripped restore owner suite
verified restart during this download, rejection of a damaged archive frame
before publication, and recovery of rows and vector queries after repair.
The compatibility decoder reads through the spool. When archive validation
spills historical schemas to host scratch, it encrypts each record with a
key that exists only for that validation run. Reads authenticate the
record's file and offset before using it. AFB2 staging reuses the schema
records already written to the destination store. The stripped macOS
arm64 CLI `30c02053c18d` recovered portable archives without scratch
and passed QuePaxa portable crash recovery
and cold restart for protected document and relational replicas. Legacy
native staging and older plaintext staging generations still need upgrade
and migration qualification.
[Restore owner tests](pkg/antfly/src/storage/restore_owner.zig) · [Cluster recovery cases](e2e/antfly/test_backup_restore.py) · [Schema scratch tests](pkg/antfly-embedded/src/storage/schema_spool.zig)

## Hosted deployment responsibilities

| Owner | Responsibility |
| --- | --- |
| Colony | Provision encrypted volumes, snapshots and backup storage. Configure KMS, workload identities, retention, and separate writer and recovery permissions. Verify replacement volumes and retained object versions against provider records. Run hosted recovery with the deployed recovery identity and record the TLS evidence for proxies, object storage and KMS. |
| Kubernetes operator | Apply the storage class, key references and transport policy. Schedule backups and recovery drills. Coordinate migrations, rekeys and version changes one voter at a time where supported. Require quorum health, supported formats and successful Antfly verification before advancing. |
| Antfly | Encrypt and authenticate durable bytes, enforce access grants on values and derivatives, and own peer security and format compatibility. Provide resumable migration and rotation, fail-closed recovery, and machine-readable evidence about live stores and retained artifacts. |

Before retiring a key, use Antfly's live-store and retained-artifact
audits to identify dependencies. The operator confirms that each voter can
reopen and catch up with the replacement configuration. Colony reconciles
the inventory with retained provider snapshots and object versions and
verifies recovery access to the copies that must survive. A dependency or
incomplete evidence blocks retirement. Apply the same evidence split to
post-quantum rollout. Antfly enforces its configured minimums, the operator
verifies the rolling change, and Colony qualifies the hosted connection
path with its deployed clients and identities.
[Retention audit](../docs/reference/backup-preflight.md#check-a-retention-inventory-before-retiring-a-wrapping-key) · [Provider verification](../docs/reference/s3-storage.md) · [Post-quantum migration](#post-quantum-migration)

## Implementation coverage

| Scope | Evidence on the implementation branch | Qualification still needed |
| --- | --- | --- |
| Host volumes | Seven macOS recovery cases passed after integrating `main` at `92f6283e9a`. The standalone server restored a document on a replacement encrypted APFS volume after removal of the source volume, repository and writer key. All four combinations of portable or native backup and wrapping-key or data-key rotation passed. Missing and wrong keys, damaged ciphertext and truncation leave the destination table unpublished. A six-process Raft deployment also restored all three shards from both portable and native AES-256-GCM archives to a fresh cluster after failover, rewrap and source-volume destruction. The wrong archive key left the replacement table unpublished. Each replacement data endpoint served the write committed while the original leader’s disk was offline. The native drill repeated the reads after removing the archive and recovery key and restarting all replacement data voters. [Recovery test](e2e/antfly/test_encrypted_volume_recovery.py) | Qualify other volume providers and restore retained cloud backups with production recovery roles. |
| S3 storage | Named connections can request SSE-KMS for single and multipart writes. The request tests check the signed headers and the serverless pool test exercises distinct keys for different storage lanes. A read-only operator check verifies attached EBS volume keys, the retained snapshot that supplied a replacement volume, bucket and object encryption, and a pinned S3 read under recovery credentials. [Configuration and verification](../docs/reference/s3-storage.md) | Run against the deployment's original and replacement nodes, buckets, replicas and IAM identities. |
| Copied backups | Server and Lite file exports support the authenticated `.afe` format. `backup rewrap` changes the wrapping key and preserves frames. `backup rekey` rewrites frames under a fresh data key from the retained archive. The format tests unwrap the keys to verify both operations. Offline verification authenticates the whole archive and reports its wrapping key ID and ciphertext digest without staging plaintext. The embedded SDK imports directly into an unpublished destination generation. The single-table Lite CLI reads AFB1 and AFB2 directly from authenticated AFE ciphertext. Server restore and offline inspection read single- and multi-shard portable backups directly from authenticated ciphertext. Server restore publishes recovered shards to the configured backup repository. Server input restore streams full native bundles inside AFE directly into the backup repository. Offline inspection reads ordinary and managed native checkpoints directly from full AFE bundles. Legacy logical AFE inspection streams one shard at a time into an encrypted temporary database. Full plaintext native bundles use the same index with in-memory page digests, avoiding temporary extraction during inspection and server input restore. On encrypted APFS, the stripped Debug CLI verified approximately 171 MiB AFE archives at 48–51 MiB/s using about 20 MiB peak RSS. Encrypted Lite restore measured 4.49–4.68 MiB/s on the same fixture with the text index disabled. A separate encrypted APFS fixture with 8,192 indexed documents restored in about 41 seconds in earlier archive benchmarks. A fresh SDK process verified 128 full-text queries twice after each restore. A stripped ReleaseFast build verified both indexed and primary-only restores from the same AES-256-GCM archives into plaintext and encrypted Lite destinations on encrypted APFS. [Backup format and benchmarks](BACKUPS.md#encrypted-afb-exports) A paired clustered Raft run on encrypted APFS measured export, restore and memory for the same three-shard snapshot in plaintext and AFE. [Clustered backup benchmark](BACKUPS.md#clustered-portable-archive-benchmark) Scratchless restore to MinIO verified uploaded shard digests and cold local reads across three Raft data voters, including an AES-256-GCM archive with a shard above the multipart threshold. | Measure larger clustered and indexed workloads on release builds and qualify deployed object stores with production recovery identities. |
| Writable Lite | The native Zig connection and the Lite CLI accept a wrapping provider at create and open. It wraps a fresh file key and authenticates pages at their physical locations. Synchronous commits encrypt redo groups in the writer's assembly buffer. Recovery authenticates the durable journal boundary and its records before serving or appending. Compaction encrypts the new generation during the copy. Inspection authenticates checkpoint candidates and can select a valid predecessor. Each page reserves 40 bytes for a salt and tag. The writer batches entropy and I/O in runs of up to 64 KiB. [Native storage](pkg/antfly-embedded/src/storage/lite/native.zig) · [Page codec](pkg/antfly-embedded/src/storage/lite/file_cipher.zig) | Qualify longer runs on production filesystems and rolling upgrades between released builds. |
| Embedded clients | C, Go, Rust, Python and Node clients can create and reopen an encrypted Lite file with a keyring. Each new handle authenticates the file, including a handle that shares a process with a mounted writer. A Python integration test hands writes between two live processes and reads document and SQL records from a physical snapshot in a fresh process. Clients can stream full or table-scoped database archives to an independent keyring and import them into an empty database. The Python recovery test checks named documents and SQL rows after removing the source file and writer key. The stripped macOS arm64 ReleaseFast library `cd21254a503c` passed encrypted Lite and managed directory tests through the source-tree Go, Rust, Python and Node bindings on macOS 27.0.1. [Client API](CAPI.md#encrypted-lite-connections) · [Recovery test](../py/packages/embedded/tests/test_file_encryption.py) | Qualify released language packages on each supported platform. |
| Lite snapshots, restores and indexes | Snapshot readers, integrity checks and index artifact readers authenticate their file with the mounted key. A portable import into a mounted encrypted database creates its temporary database under the destination key before writing restored data. Index builders encrypt spill files in 64 KiB blocks under a disposable key. Readers access encrypted index pages by range. A cold snapshot or restored database requires recovery credentials. [Restore](pkg/antfly-embedded/src/storage/lite/portable_restore.zig) · [Index storage](pkg/antfly-embedded/src/storage/lite/index_storage.zig) | Measure large index builds and queries, including memory for text build and merge paths that ordinarily use filesystem scratch. Qualify temporary storage across other engines and backup entry points. |
| Transparent tables | A Lite file key covers resident document and relational tables. Directory primaries protect the WAL, changefeed, runs and live manifests through flush, ingest, compaction and split. Fresh embedded directory keyring owners also encrypt their full-text WAL, catalog and immutable segments, their sparse WAL, manifests and sorted runs, both directions of each adjacency index, each LEANN graph store, the shared exact-vector blocks, WAL, generation manifest and build spills, and bounded HBC posting segments. Root and named owners can have independent keys. Explicitly enrolled Raft peers have recovered encrypted consensus logs, apply state and transferred checkpoints. Three HTTP voters recovered a committed row after one voter was offline. The native public document path covers policy-selected CREATE, point lookup, single-range batch and DELETE in the default namespace. A six-process packaged test exercised cold recovery, voter outage during deletion, and background reclamation alongside a same-name successor. [Managed directory primaries](#managed-directory-primaries) QuePaxa replacement recovered document and relational tables and their qualified indexes after coordinator takeover. Linux arm64 and macOS arm64 packages also recovered split successor groups and cross-range index updates. [Replacement drill](#replacing-an-encrypted-quepaxa-data-voter) | Repeat packaged cold recovery and reclamation across platforms and larger fleets. Extend qualification to the remaining membership, retained history, secondary index, artifact and temporary storage paths. |
| Values and derivatives | PostgreSQL 18.7 and Antfly exchange encrypted text and binary values. Pgwire tests recovered ciphertext from a relational `bytea` column after restart. The embedded owner supports up to 16 document string leaves or 16 binary relational columns under one policy. The Python SDK was verified against the native library with multiple nested paths and a public patch after reopening without the field key. Six-process tests verified multi-path document enrollment after a rolling metadata upgrade and leader failover. Signed grants authorize reads, writes and decryption. Embedded and six-process tests verified independent decryption roles for nested document fields and binary columns. They exercised archive restore, prepared SQL reads after grant revocation, and mixed-version enrollment. A six-process cluster test commits a binary value through the managed Raft owner, then reads the public projection and protected `bytea` through pgwire. Granting and revoking the decrypt role changes access in the same session. The cluster also supports multiple protected relational columns under one shared policy. Tests verified selective writes and receipt recovery across data-leader failover after upgrading an older metadata voter and data replica. The tests scan each enrolled data replica for the raw and base64-encoded private values. [Managed relational enrollment](e2e/antfly/test_managed_enrollment.py) Named tables support atomic document batches and read-only SQL over public relational columns and equality indexes. An embedded public equality index can require its own read role. Whole or selected encrypted directory archives recover both kinds of managed table. [Named enrollments and recovery](#named-managed-tables-in-an-embedded-directory) · [Pgcrypto interoperability](e2e/antfly/test_pgcrypto.py) Packaged cluster tests checked source grants and row images on artifact projections, dependency reports and reverse impact. [Context source authorization](e2e/antfly/test_context_sources_auth.py) | Qualify larger managed SQL range results and joins. Extend coordinated reads to additional storage backends and more complex protected query plans. Extend inherited row authorization qualification across remaining graph traversal, search and embedding paths. |
| Post-quantum migration | The strict TLS profile requires hybrid ML-KEM-1024 key establishment and ML-DSA-87 server authentication. Packaged-server tests cover HTTPS and PostgreSQL ingress, Raft traffic and checkpoint recovery for protected documents and relational rows, QuePaxa catalog, agent, and data peer traffic, and standby WAL replication across an ML-DSA-87 CA rollover. Signed backup recovery passed across a verifier rotation with independent ML-DSA-87 and SLH-DSA trust roots. S3 and KMS have explicit hybrid key-exchange policies and deployment evidence checks. [Post-quantum migration](#post-quantum-migration) | Qualify the deployed clients, proxies, storage and KMS connections. Finish migrating Ed25519 proof families. |
| Key lifecycle | Lite files and archives accept independent offline or AWS KMS wrapping keys. A stopped directory primary supports in-place rewrap. The Lite CLI can rewrap a copy or rewrite its pages under a fresh file ID and data key. Named protected tables can rewrap their field key in one metadata write or switch their file wrapping key by publishing a verified successor generation. Named embedded tables can replace both data keys in resumable pages and recover the resulting encrypted backup with the successor keys. Retained archives preserve the historical envelopes they need for recovery. A QuePaxa native restore with overwrite replaces the primary and change-journal data keys on all three voters while retaining the table name. [Named table rotation](#rotating-a-named-tables-wrapping-keys) · [QuePaxa table rotation](#rotating-quepaxa-table-data-keys) | Qualify live IAM recovery and fleet-wide rotation. Extend managed-field migration to larger datasets and clustered owners and reconcile retained copies before retiring a key. |

Packaged cold-recovery cases passed with the complete-image
validation reuse in `b08a904199` and with the borrowed batch payloads
in `fc4aff6211`. Lite recovered with independent credentials after
removal of the writer and archive keys. Server restore recovered
the table with scratch unavailable. Runs on `fc4aff6211` and
`9bf522a534` rejected a wrong key, a modified terminator and a truncated
terminator before creating the destination table or repository. The
`9bf522a534` package includes the AES-GCM epoch-key reuse change.
[Portable recovery cases](e2e/antfly/test_encrypted_volume_recovery.py)

On macOS arm64 the local CLI `5fbe0fb171ee` passed both standby profiles
with HAProxy 3.5.0 linked to OpenSSL 4.1.0 and the OpenSSL 3.5.9 control
client. Both rejected X25519 and X25519MLKEM768. The strict profile
also rejected an RSA leaf signed by the same ML-DSA-87 issuer as its
accepted leaf. After removing the retired issuer it repeated all three
controls with the replacement issuer, then replicated and promoted.
Each control first verified that a compatible client could reach the
test proxy. This drill uses loopback and disposable private issuers.

The stripped macOS arm64 package at SHA-256 prefix `a7123a4f1ca3`
passed scratchless portable recovery with AES-256-GCM. The test deleted the source table
and repository before restoring a document that spanned several archive
frames. A missing key, a wrong key, damaged ciphertext in the archive
body or terminator, and a truncated terminator all left the destination
unpublished. The test recovered the full document after deleting the
transport archive and key and cold-restarting the destination.

Stripped macOS arm64 package `05e123df21ab` recovered a three-shard full
native AFE bundle through a loopback MinIO repository with `--staging-dir`
set to a regular file. A truncated archive left the repository empty.
The test independently recomputed the SHA-256 tree digest of every
uploaded shard. It then removed the transport archive and its key and
verified local reads on all three data voters after a cold restart.
The S3 reader decoded the XML-escaped ETags returned by MinIO before
using them for conditional file reads. The same package passed the
plaintext native and encrypted portable controls.
[Native and portable bundle recovery](e2e/antfly/test_backup_restore.py)

Stripped macOS arm64 CLI `6c7f76fc0cad6` also inspected the three-shard
native AFE archive before the MinIO restore with `--staging-dir` set to a
regular file. It counted three documents across three primary checkpoints.
The same binary inspected a schema-only native AFE archive and reported zero
shards and documents. An independent two-shard fixture produced identical
JSON reports through direct AFE reads and ordinary native extraction.

Stripped macOS arm64 CLI `c9dcd53432b1` inspected all 12 documents in a
legacy logical AFE shard with an expansion budget of 2.5 times the logical
image size. The previous CLI returned `limit_exceeded` with the same
budget. The updated inspection streams the image into an encrypted
temporary database and removes it on completion. The native suite covered
logical captures with and without a native generation manifest.

Stripped macOS arm64 CLI `6a15e0c470db` inspected managed native AFE
exports from QuePaxa document and relational clusters with `--staging-dir`
set to the archive file. Both drills recovered through cold restarts and data
key rotation. Inspection rejected missing key material, a wrong owner and a
wrong wrapping key. The document drill matched the archived full-text segment
and catalog inventory. The preflight suite compared direct and extracted
managed audits with valid and invalid export receipts and verified that both
paths reported the same classified and unclassified artifacts.
[QuePaxa managed backup recovery](e2e/antfly/test_backup_restore.py)

On a dedicated encrypted APFS volume, stripped ReleaseFast CLI
`e80145ea31fc` restored a plaintext QuePaxa source into protected
directories from both portable formats. The fixture used three shards
and 3,072 documents with 16 KiB of random input each. Both restores
first reached a non-owner and succeeded after one admission retry.
After removing each archive and its recovery material and restarting
the voters, each trial verified 9,216 replica rows and 30 directory
stores. The test checked markers and store identities before and after
restart. One trial per format ran with other jobs active on the host.

| Format | Archive bytes | Export | Restore including handoff | Cold restart | Sampled server RSS peak |
| --- | ---: | ---: | ---: | ---: | ---: |
| AFE | 67,810,001 | 1.43 s | 346.11 s | 1.06 s | 3.81 GiB |
| AFB | 67,804,150 | 6.61 s | 223.27 s | 1.07 s | 1.76 GiB |

An earlier run sharing a volume with the Lite benchmark passed AFB
but failed to confirm one AFE replica row within 30 seconds after
restart. The original check did not distinguish a timeout from a value
mismatch. The rerun used AFE first and retained the same assertion
deadline. The cause of the earlier failure remains unresolved.
[Cluster benchmark](../scripts/bench/cluster_portable_backup.py)

Stripped macOS arm64 CLI `d931fb94bf77` inspected fresh and migrated
encrypted standalone Lite databases with the scratch path set to a regular
file. The inventory included documents and SQL rows. Tables with
coordinated constraints report the portable export blocker alongside their
complete counts. On one 108 MiB encrypted Lite database with 8,192
documents, the mounted scan produced the same JSON report as the prior
CLI. Median wall time was 3.16 seconds, down from 8.81 seconds, and median
peak RSS was 166 MiB, down from 238 MiB, over four alternating measured
pairs after warmup.
[Encrypted Lite inspection](e2e/antfly/test_lite_schema_handoff.py)

The pinned Linux ARM64 CLI `16e571bdf7dd` rejected a damaged Lite
archive. Its next restore to the same path failed when Linux reused
the discarded staging inode and the old coordination file supplied
stale redo state. The CLI now stages each portable restore in a
fresh private directory beside the destination and removes the
directory and its coordination files after use. The stripped macOS
arm64 CLI `d1c97683554c` passed all four focused archive recovery cases,
including retrying the same Lite destination after archive corruption.
The patched Linux build was stopped when the host ran low on disk
space. Linux verification of the retry remains pending.
[Archive recovery cases](e2e/antfly/test_encrypted_volume_recovery.py)

The SDK shares private staging for portable restores into Lite files.
The stripped macOS arm64 library `8c820598f777` passed all 17 Python
conformance cases. The restore retry case rejected a malformed
archive, verified that the destination and its staging coordination
files were absent, then restored and reopened the database at the
same path. Eleven additional cases covered reader-epoch page reuse,
durable graph aliases, and SQL constraints after restore. The Go C ABI
smoke test also replaced a Lite database between operations on an open
connection and verified that new writes survived a reopen.
[Embedded conformance cases](../py/packages/embedded/tests/test_conformance.py) · [Go C ABI smoke test](../go/pkg/embedded/lite_cgo_test.go)

For dedicated AFE prefixes, the S3 retirement audit reconciles a trusted
backup inventory against every data version, including versions behind
delete markers. It reads each pinned archive under the recovery role
and verifies the authenticated wrapping key and payload cipher. It also
checks the provider's per-version SSE-KMS key and bucket default. Run it
for each retained S3 replica and reconcile those results with the live
store, EBS, and native repository inventories.
[S3 retirement audit runbook](../docs/reference/s3-storage.md#auditing-portable-backup-versions-before-key-retirement)

A local macOS arm64 debug run used 512 documents with 32 KiB of seeded random
data per document, encoded as base64 in JSON. Four alternating trials per
format produced the following results. File sizes include companion files.
Concurrent compilation was active on the host, and peak RSS includes the
entire CLI process. [Benchmark and command](BACKUPS.md#encrypted-afb-exports)

| Lite export format | Archive bytes | Median export | Median restore | Highest export RSS | Highest restore RSS |
| --- | ---: | ---: | ---: | ---: | ---: |
| AFB | 22,464,739 | 1.82 s | 22.03 s | 362.4 MiB | 434.8 MiB |
| AFE | 22,466,887 | 1.39 s | 22.95 s | 342.4 MiB | 411.2 MiB |

A second run on revision `75c5917ff4` used 1,024 documents with 32 KiB of
seeded random bytes per document. Both the source and restored Lite files
used AES-256-GCM and independent keys. AFE used a separate archive key and
an unavailable scratch path. Two alternating macOS arm64 debug trials
checked every restored value and counted all records during inspection.
Compilation ran on the same host, and peak RSS includes the entire CLI.
[Benchmark command](BACKUPS.md#encrypted-afb-exports)

| Portable archive | Bytes | Median export | Median restore | Median inspect | Highest export RSS | Highest restore RSS | Highest inspect RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| AFB | 44,925,658 | 7.81 s | 61.70 s | 3.35 s | 601.9 MiB | 822.2 MiB | 105.2 MiB |
| AFE with AES-256-GCM | 44,929,633 | 7.54 s | 67.16 s | 7.15 s | 487.3 MiB | 508.7 MiB | 104.1 MiB |

A later macOS arm64 Debug package run used 16 KiB of seeded random bytes
per document, independent AES-256-GCM keys for the source and restored
Lite files, and an unavailable scratch path for AFE. At each size, three
alternating trials checked every restored value outside the timing. Each
timed inspection counted every document. Other builds ran on the same
host. At 1,024 documents, restore times ranged from 44.66 to 71.76 seconds
for AFB and from 34.94 to 92.41 seconds for AFE.
[Benchmark command](BACKUPS.md#encrypted-afb-exports)

| Documents | Portable archive | Bytes | Median export | Median restore | Median inspect | Highest restore RSS |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 256 | AFB | 5,642,205 | 1.06 s | 8.71 s | 0.58 s | 345.7 MiB |
| 256 | AFE with AES-256-GCM | 5,643,000 | 1.01 s | 8.96 s | 1.14 s | 348.3 MiB |
| 1,024 | AFB | 22,554,472 | 7.60 s | 58.61 s | 3.43 s | 552.5 MiB |
| 1,024 | AFE with AES-256-GCM | 22,556,627 | 3.93 s | 50.37 s | 5.95 s | 595.2 MiB |

Two paired macOS arm64 Debug trials restored the same 44,929,641-byte
AES-256-GCM archive to new encrypted Lite files. Both builds verified all
1,024 restored values and rejected opening the destination without its key.
Only restore is timed. Other builds ran on the host during the comparison.
This comparison covers the initial same-namespace map reuse in
`80160a7d4f`. [Paired benchmark command](BACKUPS.md#encrypted-afb-exports)

| CLI revision | Restore samples | Median restore | Highest restore RSS |
| --- | ---: | ---: | ---: |
| `75c5917ff4` | 94.83 s, 80.75 s | 87.79 s | 462.8 MiB |
| `80160a7d4f` | 70.38 s, 67.46 s | 68.92 s | 473.7 MiB |

Two later pairs restored the same archive and verified every value after
each restore. The candidate includes the complete-image validation reuse
in `b08a904199`. Other builds ran concurrently, and peak process RSS
varied across the trials.

| CLI build | Restore samples | Median restore | Peak RSS by sample |
| --- | ---: | ---: | ---: |
| `80160a7d4f` | 82.66 s, 64.85 s | 73.75 s | 550.9 MiB, 629.1 MiB |
| Complete-image validation reuse | 64.03 s, 66.53 s | 65.28 s | 955.3 MiB, 521.8 MiB |

A further two pairs measured streaming identity and visibility validation
and borrowed batch payloads together on the same retained archive. All
four restores verified 1,024 values. The host and timing method matched
the preceding comparisons, with other builds running concurrently.

| CLI build | Restore samples | Median restore | Peak RSS by sample |
| --- | ---: | ---: | ---: |
| Complete-image validation reuse | 75.82 s, 70.63 s | 73.23 s | 650.8 MiB, 487.0 MiB |
| `fc4aff6211` | 64.67 s, 66.91 s | 65.79 s | 670.3 MiB, 470.7 MiB |

A macOS arm64 run compared the stripped package `a7123a4f1ca3`
with predecessor `20d6d198278e`. Each size used one retained AES-256-GCM
archive, 16 KiB of seeded input per document, and three alternating restore
pairs. Each restore used an independent destination key with scratch
unavailable. The validation read every document, checked that the output
required its destination key, and verified that the retained archive
digest stayed the same. The timings cover the restore process. Other jobs
were active on the host. [Paired restore benchmark](../scripts/bench/lite_backup_encryption.py)

| Documents | Archive bytes | Predecessor median | Stripped package median | Predecessor peak RSS | Stripped package peak RSS |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 256 | 5,643,000 | 7.92 s | 6.74 s | 385.3 MiB | 313.8 MiB |
| 1,024 | 22,556,627 | 33.03 s | 28.43 s | 680.5 MiB | 606.1 MiB |

On encrypted APFS, the stripped ReleaseFast CLI `e80145ea31fc` and
reader library `2ad758313db8` ran three alternating pairs with 32,768
documents of 2 KiB each. Creating the deferred text index took 2.95 s.
Draining the build took 297.04 s and peaked at 1,425.8 MiB RSS.
The file grew from 218,402,816 to 867,229,696 bytes. All six restores
read the same 96,319,625-byte AES-256-GCM archive without scratch,
verified every value and checked the named index with 512 queries per
batch. The encrypted destinations used an independent file key.

| Destination | Restore times in seconds | Highest restore RSS | Median first 512 searches | Median repeat |
| --- | --- | ---: | ---: | ---: |
| Plaintext | 98.06, 64.25, 34.07 | 2,006.4 MiB | 90 ms | 63 ms |
| AES-256-GCM | 246.55, 113.19, 102.84 | 1,980.4 MiB | 226 ms | 63 ms |

Other builds and storage tests shared the host. The wide timing spread
limits comparisons of cipher overhead. Restore memory near 2 GiB and
the index build's footprint remain performance work.
[Lite benchmark](../scripts/bench/lite_backup_encryption.py)

A separate Python SDK run exported an encrypted Lite database with records in
both the root and a named table. Each record held 32 KiB of seeded random
bytes encoded as hex. Four trials per format alternated order on macOS arm64
using one debug library while other builds were active. Times include Python
startup and database open. Peak RSS covers the entire process. The AFB method
holds the completed image in memory. The AFE method writes directly through
the archive cipher. [Embedded database backup API](CAPI.md)

| Rows | SDK output | Archive bytes | Median export | Highest RSS |
| ---: | --- | ---: | ---: | ---: |
| 128 | AFB | 8,434,482 | 0.34 s | 90.0 MiB |
| 128 | AFE | 8,435,650 | 0.49 s | 75.2 MiB |
| 512 | AFB | 33,735,474 | 3.48 s | 342.6 MiB |
| 512 | AFE | 33,739,202 | 1.72 s | 108.0 MiB |

The [embedded bindings](CAPI.md#backup-and-restore) stream plaintext `.afb`
files through the same table writer as encrypted archives. Only the
encrypted sink can include managed tables. In-memory backup methods still
materialize an archive and wipe the native output after copying it.

On macOS arm64, four fresh Python processes opened the same encrypted Lite
file with 64 one-MiB text values and the default text index disabled.
All emitted identical 67,132,588-byte archives (SHA-256 prefix
`290f31ed47cc`). With stripped Debug library `ef80d28fb795`, peak process
RSS was 115.8 and 116.0 MiB for streaming, and 181.2 and 182.9 MiB for the
buffered fallback. These diagnostic runs include opening the source and
do not establish a general memory bound or production throughput.

To measure file export and recovery, run the following from the worktree
root with a stripped ReleaseFast C library and Python 3.11 or newer. Set
`ANTFLY_LIBRARY` to its absolute path. Use a protected local work directory
because the benchmark creates synthetic plaintext archives and databases.

```sh
PYTHONPATH=py/packages/embedded/src python3 scripts/bench/embedded_archive_export.py \
  --work-dir zig/zig-out --rows 128 --value-bytes 524288 --rounds 2
```

Each round uses the same encrypted, unindexed Lite source. The runner
reverses the order on alternate rounds, compares every AFB byte digest,
checks each AFE header, and removes the archive before reopening and
checking all rows. Export and recovery run in separate fresh processes.
The JSON includes the library digest, individual samples, and medians.
Recovery includes creating the destination. AFB restores to plaintext
Lite, while AFE imports into a new Lite file with an independent key.
The OS file cache can stay warm across trials.

The macOS arm64 stripped ReleaseFast library `17c440554f19` completed
two rounds at each size. Each row contained one MiB of hex text. The
table gives median archive throughput and median peak process RSS.
Both AFB export methods use the same streaming file restore. All AFB
digests matched within each fixture. The tables below retain the plaintext
controls and AES measurements from those trials.

| Payload MiB | Export method | Export MiB/s | Export RSS MiB | Restore MiB/s | Restore RSS MiB |
|---:|---|---:|---:|---:|---:|
| 128 | AFB streaming | 373.1 | 111.8 | 188.5 | 189.9 |
| 128 | AFB buffered | 355.3 | 240.6 | 187.4 | 189.1 |
| 128 | AFE AES-256-GCM | 311.1 | 111.9 | 86.2 | 212.6 |
| 512 | AFB streaming | 362.9 | 112.4 | 195.5 | 463.6 |
| 512 | AFB buffered | 350.4 | 625.4 | 188.1 | 461.9 |
| 512 | AFE AES-256-GCM | 316.7 | 113.0 | 75.8 | 464.6 |

Streaming export used similar memory at both sizes. Restore RSS grew
with the payload even with bounded input buffering. These runs cover
unindexed local files and do not set a process memory bound.

A second 512 MiB run set `ANTFLY_LITE_RESTORE_LOW_MEMORY=1` and
`ANTFLY_LITE_RESTORE_PROFILE=1`. The median peak RSS for AES was
440 MiB. Most of the memory was consumed during primary staging,
before index activation.

Lite now uses physical page writes for isolated, synchronous restore
batches of at least one MiB in an unpublished generation. This avoids
buffering the same pages in the redo overlay and immediately folding
them into the file. Page encryption, durability, and publication checks
still apply. Ordinary writes and smaller batches keep their usual path.

The same benchmark on stripped ReleaseFast library `1226cbf47ac7` added
a 1 GiB case. Recovery included row comparison and a separate
Lite integrity check after reopening without the archive. These medians
include two runs per method at each size. The table omits the buffered
export control because its restore uses the same AFB reader.

| Payload MiB | Method | Export RSS MiB | Restore MiB/s | Restore RSS MiB | Destination MiB |
|---:|---|---:|---:|---:|---:|
| 128 | AFB streaming | 111.8 | 261.9 | 133.7 | 139.2 |
| 128 | AFE AES-256-GCM | 111.7 | 112.2 | 136.0 | 141.0 |
| 512 | AFB streaming | 111.3 | 231.4 | 181.9 | 556.2 |
| 512 | AFE AES-256-GCM | 112.2 | 98.8 | 184.5 | 562.5 |
| 1024 | AFB streaming | 112.1 | 319.6 | 252.3 | 1126.9 |
| 1024 | AFE AES-256-GCM | 112.2 | 106.3 | 255.5 | 1135.7 |

At 512 MiB, median AES restore peak RSS fell from 465 to 185 MiB.
The encrypted destinations occupied about 563 MiB, compared with about
541 MiB at the close of staging in the earlier profiled run. Restore
RSS still grows with the file. The trials were local, with a warm OS
cache possible and no secondary indexes.

The Go and Python import and restore bindings borrow the input for the
synchronous call. In a local
CPython 3.12 check, creating a borrowed slice of an existing 64 MiB
`bytes` value used about 2 KiB of traced allocations. The previous ctypes
copy allocated another 64 MiB. This measures input preparation only.
[Buffer ownership tests](../py/packages/embedded/tests/test_archive_buffers.py)

Embedded clients can restore an encrypted multi-table archive without a scratch
directory. The importer writes authenticated records into the unpublished
destination and verifies both the AFB digest and AFE terminator before activating
schemas or rebuilding indexes. An older native library rejects a request with
no staging path. The macOS ARM64 Python tests covered a damaged final frame,
truncation, trailing data, unavailable or incorrect keys, named documents,
SQL records, and index and enrichment recovery in Lite and directory storage.
Go, Rust and Node each restored an encrypted archive through the public SDK.

The macOS arm64 Python SDK with native library SHA-256 prefix
`386ee4d3cfc7` passed the AES-256-GCM multi-table archive cases.
Full and selected-table
restores withheld table publication after missing or wrong keys, body or
terminator tampering, truncation, or trailing data. After deleting the
source database, all archive copies and the archive key, the restored
files cold-opened under the destination key and returned their document
and relational rows.
[Python SDK archive test](../py/packages/embedded/tests/test_file_encryption.py)

The earlier stripped macOS arm64 library at SHA-256 prefix `901a0c43ccc8`
passed 12 Python archive and index cases, two focused Go cases, two
focused Rust cases and three Node storage cases. For managed archives,
the tests included protected document and relational tables.
A missing or wrong archive, file, or field key
blocked publication. A selected table restored after its former file
and field wrapping keys were removed. Cold reads used the mounted table
keys and current grants with the transport archive and key absent.
[Managed archive tests](../py/packages/embedded/tests/test_protected_archives.py)

Same-namespace restores leave the validated canonical identity map in place.
Complete document and relational image imports reuse the canonical coverage
check from archive validation while the destination is unpublished. This
avoids a second identity scan when the archive already uses the destination's
namespace. A relational restore regression verifies current row values and
canonical mappings across both retained and reassigned namespaces.
Validation streams the identity mappings and checks visibility one chunk
at a time. The validator compares coverage with the count of verified
ordinal states and checks deletion projections against their parent chunks.
A regression validates 256 sparse visibility chunks within a 2 KiB budget
for the validator's allocations.
Identity, metadata and artifact writes borrow values from the decoded
archive block until the atomic store batch finishes. For a 128 KiB asset,
the batch importer passed an 8 KiB allocation budget outside the decoded
block and storage engine. An invalid final entry left the batch unapplied.
The reassignment path still repairs missing canonical mappings and upgrades
legacy namespace headers before publication.
[Identity reassignment tests](pkg/antfly-embedded/src/storage/db/doc_identity.zig)
[Embedded database restore](CAPI.md#encrypted-lite-connections) ·
[Restore benchmark](../scripts/bench/embedded_archive_restore.py)

Three macOS ARM64 Debug trials per importer restored each fixture under an
independent key. The benchmark times destination creation, restore and close,
then checks every value after a read-only reopen. Peak RSS includes the Python
process through close. Other builds ran concurrently. The streaming importer
eliminated plaintext archive scratch and took longer on both fixtures.

| Rows | Archive size | Median with plaintext scratch | Median streaming | Highest RSS with scratch | Highest streaming RSS |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 128 | 8.0 MiB | 6.19 s | 8.56 s | 255.3 MiB | 251.6 MiB |
| 512 | 32.2 MiB | 22.83 s | 32.37 s | 538.7 MiB | 364.4 MiB |

Native Lite now stages each table directly into its empty physical namespace.
It opens the active database only after the archive passes its final checks.
A second comparison alternated three trials per library on the same fixtures.
Both libraries exported the same 152 C functions. Each trial checked every
row in both tables after a read-only reopen. Other builds shared the host.

| Rows | Median with a dormant DB per table | Median with direct staging | Highest RSS with dormant DBs | Highest direct-staging RSS |
| ---: | ---: | ---: | ---: | ---: |
| 128 | 6.18 s | 6.15 s | 275.7 MiB | 277.8 MiB |
| 512 | 26.11 s | 25.17 s | 357.2 MiB | 379.9 MiB |

The timing ranges overlapped on both fixtures. Direct staging removed the
per-table database opens, while the highest observed RSS increased.

### Encrypted Lite export and restore measurements

On macOS arm64 with encrypted APFS, stripped ReleaseFast library
`f9304ebdfd11` exported two Lite tables to a 64.4 MiB AFE and restored
them under a new file key. Each trial used 1,024 documents with 32 KiB
of deterministic random input per document, encoded as hex. Export ran
in a new process after the writer closed. Restore ran in another process
after deletion of the source file and its key. Each restore verified all
values in both tables after a read-only reopen, outside the timed region.

| Three trials | Median time | Range | Median archive MiB/s | Highest process RSS |
| --- | ---: | ---: | ---: | ---: |
| Open, export and close | 1.49 s | 0.53–1.60 s | 43.2 | 192 MiB |
| Create, import and close | 38.92 s | 13.26–72.10 s | 1.65 | 1,733 MiB |

A separate size sweep sampled each restore process's peak RSS immediately
after import and again after close. The readings matched at both points.
The final column gives the logical file size after verification.

| Rows | AFE | Import time | Close time | Peak RSS | Restored Lite file |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 128 | 8.0 MiB | 0.66 s | 0.04 s | 267 MiB | 42.4 MiB |
| 256 | 16.1 MiB | 1.53 s | 0.09 s | 383 MiB | 84.6 MiB |
| 512 | 32.2 MiB | 45.27 s | 0.36 s | 1,079 MiB | 209.3 MiB |
| 1,024 | 64.4 MiB | 21.69 s | 0.94 s | 1,929 MiB | 428.5 MiB |

A paired run with the same 1,024 documents isolated the cost of the
default full-text indexes. Pass `--without-text` to `prepare` with a fresh
fixture path to drop both indexes before writing. After reopening, the
benchmark checks each table's text index document count or confirms the
index is absent. Both archives rounded to 64.4 MiB.

| Text indexes | Create, import and close | Peak RSS | Restored Lite file |
| --- | ---: | ---: | ---: |
| Absent | 6.70 s | 226 MiB | 80.4 MiB |
| Default on both tables | 30.50 s | 1,906 MiB | 424.5 MiB |

Staged Lite restore now builds the text indexes at activation. This avoids
reopening populated indexes immediately after building them. The restore
also reserves replay sequences before backfill so the first update or
delete supersedes the restored version. The [file tests](../py/packages/embedded/tests/test_file_encryption.py)
check this in both namespaces after indexing and after a cold reopen.

Six fresh processes restored the same indexed 64.4 MiB archive in the
order A, B, C, C, B, A with stripped ReleaseFast libraries on encrypted
APFS. Each run verified both index counts and all documents.

| Library | Peak RSS (MiB) | Create, import and close (s) |
| --- | ---: | ---: |
| A · original `f9304ebdfd11` | 1,869 / 1,597 | 14.38 / 26.66 |
| B · deferred backfill only `df8970dc0c06` | 1,253 / 1,122 | 23.93 / 45.12 |
| C · deferred backfill and replay reservation `f84b108cb214` | 1,204 / 1,270 | 14.23 / 45.98 |

Both C runs used less peak memory than either A run. File size remained
418–431 MiB across builds. These runs establish no throughput improvement.

A later comparison used stripped ReleaseFast SDK `1aafa257edba` on
encrypted APFS with AES-256-GCM for both the archive and destination.
Serial native index restore now targets 1 MiB of source data per page
and keeps the 256-document limit. Cooperative repair still targets
256 KiB. Each series restored one archive per workload with a fresh
process per run. The table reports medians and the observed time range.
Active segments are summed across tables after reopen.

| Workload | Source target | Runs | Restore seconds (range) | Peak RSS MiB | Lite file MiB | Active segments |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Two tables, 1,024 wide rows | 256 KiB | 4 | 21.66 (15.62–26.47) | 1,285 | 431 | 13 |
| Two tables, 1,024 wide rows | 512 KiB | 2 | 20.90 (15.19–26.62) | 1,169 | 423 | 8 |
| Two tables, 1,024 wide rows | 1 MiB | 4 | 19.57 (10.99–29.00) | 958 | 349 | 8 |
| One table, 32,768 searchable rows | 256 KiB | 2 | 63.35 (52.02–74.69) | 2,080 | 810 | 29 |
| One table, 32,768 searchable rows | 512 KiB | 1 | 60.99 | 1,358 | 940 | 10 |
| One table, 32,768 searchable rows | 1 MiB | 2 | 50.70 (40.89–60.52) | 1,738 | 735 | 17 |

All runs verified every document and index count after close. Each
searchable run also checked 512 named searches twice outside the restore
timer. Two wide-row runs at the lower targets logged a transient worker
retry. Median memory and file size declined at 1 MiB versus 256 KiB for
both workloads. The timing ranges overlap.

To repeat the searchable workload, use `--rows 32768 --value-bytes 2048
--index-searches 512` with `prepare` below. It uses deterministic base64
payloads and a unique term per row. Set `ANTFLY_BACKUP_WRITE_CIPHER` and
`ANTFLY_LITE_WRITE_CIPHER` to `aes256-gcm`. For the smaller targets set
`ANTFLY_TEXT_PROJECTION_SOURCE_BUILD_TARGET_BYTES` to `262144` or `524288`
only in the restore process. This also lowers the projection builder's
source budget. Leave it unset for the default.

The shared host showed substantial timing variability. Each sweep point
is a single observation. The high-water marks include Python and native
memory. Streaming archive input alone does not bound the cost of rebuilding
the database.

For an internal breakdown, add `--profile` to the restore command. It runs
one fresh process with `ANTFLY_LITE_RESTORE_PROFILE=1`. Each event reports
a fixed phase name, elapsed nanoseconds and process memory counters. File
sizes are sampled from the staged descriptor after writing the primary
and before publishing the generation. The generation population time
includes activation and index work. Peak RSS is cumulative. Adding those
measurements together would double count work.

With stripped ReleaseFast library `045b30f7667a` on a shared macOS arm64
host, three fresh processes per fixture restored the same AES-256-GCM
archive to independently encrypted files. Each run checked the restored
documents, index counts and unchanged archive digest. The table gives
medians. The indexed runs with 2 KiB values checked 128 and 512 distinct
searches respectively, twice after reopening.

| Rows × value size | Text index | Restore s | Archive MiB/s | Staged primary MiB | Before publication MiB | Peak RSS MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1,024 × 32 KiB | No | 0.813 | 79.1 | 80.4 | 80.4 | 234 |
| 1,024 × 32 KiB | Yes | 2.357 | 27.3 | 80.3 | 346.7 | 989 |
| 4,096 × 2 KiB | Yes | 0.979 | 12.4 | 25.9 | 64.7 | 471 |
| 32,768 × 2 KiB | Yes | 16.732 | 5.8 | 295.9 | 734.1 | 1,592 |

The large searchable fixture reached 252 MiB peak RSS at primary staging,
969 MiB after activation and 1,592 MiB after the index workers drained.
These are local measurements. Establish deployment limits with the target
filesystem, workload mix and memory budget.

To reproduce, set `PYTHONPATH=py/packages/embedded/src` and point
`ANTFLY_LIBRARY` to the library built with
`zig build capi -Doptimize=ReleaseFast -Dstrip=true -Dcpu=baseline -Dmetal=false -Dcuda=false`
from `zig/`. Run the following from the repository root with a new
fixture path on an encrypted test volume. The fixture retains test keys.

```sh
python3 scripts/bench/embedded_archive_restore.py prepare "$FIXTURE" \
  --encrypted-source --rows 1024 --value-bytes 32768
python3 scripts/bench/embedded_archive_restore.py restore "$FIXTURE"
```

To exercise full-text, dense and sparse projections together, add
`--index-searches 128 --vector-dimensions 128` to `prepare`. Each
document has an independent dense input, one shared sparse term and a
row-specific sparse term. The verifier opens the encrypted file again,
checks index counts and repair state, runs the same distinct probes
twice against each index and compares every document to the source
generator. Search timings and verification memory are separate from
the restore measurements. Authored embeddings retain their artifact
envelopes. This workload does not measure compact vector batch decoding.

Pass `--timeout-seconds 420` to `restore --profile` or `compare`
to bound each worker, including verification. The parent cleans up
automatic destinations on timeout. An explicit `--destination-dir`
retains the staging output even on failure. Only completed workers with
successful verification qualify for comparison.

Add `--cold-reopen` to either profiled command to copy just the
published Lite file into an empty directory on the destination volume.
A new process repeats the document and index checks with the destination
keyring. This requires space for one additional copy. Each child gets
its own timeout. The report records the second process's peak RSS under
`cold_reopen`, separately from the peak through restore and close.
The idle phase distinguishes published merges from stale attempts,
pressure deferrals and segments still awaiting compaction.

For paired measurements, save a copy of the stripped baseline library
before building the candidate with identical flags. Add `--index-searches 64`
to the preparation command for the wide indexed fixture. Run the comparison
with the same Python environment and an unchanged fixture.

```sh
python3 scripts/bench/embedded_archive_restore.py compare "$FIXTURE" \
  --baseline "$BASELINE" --candidate "$ANTFLY_LIBRARY" --trials 4
```

Each trial restores once per library in fresh processes, alternating the
order. The report includes the library and archive digests, raw phase events
and medians. The benchmark checks the archive, metadata and keyrings for
changes, then reports process high-water marks through import and close.
Reopen, row checks and repeated searches follow those measurements.

To compare ciphertext pinning on a single build, use a new fixture on
an encrypted volume. The parent computes the fixture SHA-256 before
timing and requires the candidate worker to report that digest. For
recovery, supply `restore --source-sha256` from trusted inventory.
Hashing the input at benchmark setup only establishes a comparison
control.

```sh
python3 scripts/bench/embedded_archive_restore.py prepare "$FIXTURE" \
  --encrypted-source --rows 32768 --value-bytes 4096 --term-only --index-searches 512
python3 scripts/bench/embedded_archive_restore.py compare "$FIXTURE" \
  --baseline "$ANTFLY_LIBRARY" --candidate "$ANTFLY_LIBRARY" \
  --pinned-candidate --trials 4 --cold-reopen --timeout-seconds 900 \
  --max-peak-rss-bytes 2147483648 --max-cold-reopen-rss-bytes 1073741824
```

On arm64 macOS 27.0.1 with encrypted APFS, the stripped baseline-CPU
ReleaseFast library `ca60734ee436` exported a 191,915,245-byte archive
(`05dca0e77675`) in 5.32 s and rejected a different digest. All eight
restores and independent reopens passed row, integrity and index checks.
The table gives medians with observed ranges in parentheses.

| Measurement | Unpinned | Pinned |
|---|---:|---:|
| Restore through close, s | 31.05 (26.38–43.01) | 38.24 (29.94–48.93) |
| CPU, s | 5.06 (4.95–5.23) | 5.15 (4.98–5.37) |
| Archive throughput, MiB/s | 5.90 | 4.83 |
| Peak RSS through close, MiB | 265.6 (252.3–303.4) | 275.9 (262.0–279.7) |
| Independent reopen peak RSS, MiB | 181.9 (153.6–186.9) | 186.7 (165.3–187.9) |
| First / repeat 512 searches after reopen, ms | 116 / 79 | 101 / 76 |

Primary staging alone took a median 25.13 s unpinned and 32.67 s pinned.
One pinned restore finished faster than its paired control. With four
pairs and variable staging times, the wall-time difference cannot be
attributed to digest computation alone. Reopen isolates process state
while the OS file cache may remain warm.

Use `--max-peak-rss-bytes` on `restore` or `compare` to check a workload
against a measured ceiling. The report includes `memory_check` even on a
limit failure. One excessive candidate trial fails the comparison,
regardless of the median. The limit covers the entire process through
close. `peak_through_verification_bytes` separately includes the subsequent
row and search checks. This is a benchmark assertion after execution.
Enforce deployment memory limits separately.

In `--profile` and `compare` modes, native error logs during restore or
verification also fail the run, even with matching rows. Inspect
`native_errors` for the most recent completed phase and whether an
outcome was uncertain. Each record represents a log line. One worker
failure can produce multiple lines. A passing `memory_check` only covers
RSS. Check the process exit status before accepting a run.

The staged Lite generation borrows the destination resource manager.
Primary staging, named tables and merge workers therefore contend with live
reservations before publication. The [budget regression](pkg/antfly-embedded/src/storage/lite/restore_staging.zig)
holds merge capacity on the live handle, checks that a competing reservation
on the unpublished generation fails, verifies that the target stays empty
and retries after releasing the capacity. Run it from `zig/` with
`zig build lite-native-test -Dtest-filter="lite portable restore" -Dstrip=true -j1`.

### Post-merge qualification on macOS arm64

Stripped ReleaseFast library `c29ead3bb207` and stripped Debug CLI
`5fbe0fb171ee` passed 45 embedded [released-store upgrade](../py/packages/embedded/tests/test_released_plaintext_upgrade.py)
and [file encryption](../py/packages/embedded/tests/test_file_encryption.py)
tests on disposable encrypted APFS. The following measurements used
only the ReleaseFast library on the same shared host. Other jobs were
active, so these figures are observations for these fixtures.

Three runs of the encrypted-source archive benchmark above added
`--index-searches 64`. Each exported 43.05 MiB and checked restored
rows and two passes of indexed queries. Median export was 0.50 s
(85.5 MiB/s), with a range of 0.37–3.36 s. Median restore was 8.37 s
(5.14 MiB/s), with a range of 7.46–24.14 s. Median process peak RSS
through import was 865 MiB. Large indexed restores still need memory
and throughput qualification.

The [directory benchmark](../scripts/bench/directory_primary_encryption.py)
alternated four trials per mode using `--isolate --rows 4096 --value-bytes
512 --lookups 256 --searches 64 --trials 4`. Both modes used encrypted
APFS. Medians include the following measurements.

| Operation | Volume only | Volume and managed directory |
|---|---:|---:|
| Write and close | 567 ms | 541 ms |
| Reopen | 12.1 ms | 18.5 ms |
| 256 lookups | 106 ms | 184 ms |
| First 64 searches | 16.3 ms | 9.7 ms |
| Repeat 64 searches | 6.6 ms | 5.0 ms |
| Read peak RSS | 52.8 MiB | 60.9 MiB |

The median reopened segment counts differed (6 and 9). The short
search timings cannot isolate the cost of encryption from the effects
of segment layout or concurrent host load.

### Paired encrypted restore measurements on macOS arm64

The native catalog shares immutable records when a tree path changes.
Pending writes pin values of at least 4 KiB until submission or abort,
including values that a later mutation replaces or deletes. Smaller
pending values use the transaction arena. This changes memory ownership
without changing the archive format or index batch budget.

Stripped ReleaseFast builds `c29ead3bb207` and `1a63d42074f0` restored
AES-256-GCM archives on disposable encrypted APFS. The table shows
medians across fresh processes per build. RSS covers the process through
import. Elapsed and process CPU seconds cover creation through close.
Each run reopened the encrypted file, checked every document and the
index count, and repeated 64 or 512 distinct searches twice.

| Rows × input size | Trials per build | Peak RSS MiB, before → after | Elapsed s, before → after | CPU s, before → after |
| --- | ---: | ---: | ---: | ---: |
| 1,024 × 32 KiB | 6 | 769 → 578 | 31.81 → 33.13 | 5.24 → 5.31 |
| 32,768 × 2 KiB | 4 | 1,187 → 844 | 76.97 → 82.68 | 15.03 → 14.73 |

The shared host was busy. The wide fixture always reopened with seven
segments. The large fixture had 17 segments except for one baseline
run with 122. An earlier round during compilation measured 920 → 585 MiB
and 11.04 → 28.19 s across four wide trials, and 831 → 897 MiB and
47.99 → 47.67 s across two large trials. Both large baseline runs and
one candidate run in that round had 122 segments. Segment layout and
host load affect measurements. The repeated trials show lower median
memory with longer elapsed times. Large restores still require capacity
for activation, index construction and compaction. These figures establish
neither a fixed memory ceiling nor a throughput improvement.

The candidate also passed 45 released-plaintext upgrade and encrypted
file tests. Run `zig build native-catalog-payload-test -Dstrip=true -j1`
from `zig/` for the focused transaction, allocation failure and snapshot
checks.

### Multi-gigabyte primary restore

On encrypted APFS, stripped ReleaseFast library `fcfedf4a2fd5` with
shared destination budgets exported a 2,223,192,733-byte AES-256-GCM
archive from two encrypted tables in 67.72 seconds. Restore took
202.13 seconds including close (29.66 process CPU seconds), peaked at
357 MiB RSS through close and reached 360 MiB through verification.
Every document matched after reopening. This workload excludes text
indexes. A separate run with the earlier library `1a63d42074f0` peaked
at 292 MiB and took 200.51 seconds. The builds used different CPU settings
on a shared machine. The 1 GiB check is a fixture threshold.

To reproduce the shared-budget run, use the ReleaseFast build command
above with `-Dcpu=baseline` and a fresh directory on an encrypted
volume with room for both the archive and the new generation. The
local run used a 16 GiB sparse image.

```sh
export ANTFLY_BACKUP_WRITE_CIPHER=aes256-gcm ANTFLY_LITE_WRITE_CIPHER=aes256-gcm
python3 scripts/bench/embedded_archive_restore.py prepare "$FIXTURE" \
  --encrypted-source --rows 34816 --value-bytes 31744 --without-text
python3 scripts/bench/embedded_archive_restore.py restore "$FIXTURE" \
  --profile --max-peak-rss-bytes 1073741824
```

### Indexed restore ownership

For inline text segments at least 4 KiB long, native read and write
transactions can pin a single immutable value. The catalog, pending
mutation and reader share it. A reader remains valid if a later merge
deletes its segment or if the transaction closes. The writer prepares
the snapshot against these pinned bytes before committing. A backend
that cannot pin a record retains the copy path. File-backed segment
sources keep their existing lease mechanism.

While testing 65,536 searchable documents, a background text merge
reported `OutcomeUnknown` between population and closure of the private
generation. Both passes of 1,024 searches still matched. During Lite
import the unpublished root and named tables now let the explicit idle
drain perform text merges. Other maintenance workers retain their own
policies. Normal background compaction applies on the published owner.
The native tests check payload identity across publication, merge and
reopen, including snapshots still held across replacement.

Three fresh processes restored the same 204,826,678-byte encrypted
archive on encrypted APFS with stripped ReleaseFast library `c5a11ffe9e1b`
and baseline CPU settings. Each restored 65,536 rows with 2,048-byte
values, retained six text segments and passed two batches of 1,024
searches. No native errors or worker retry warnings appeared.

| Trial | Restore seconds | Peak through activation (MiB) | Peak through idle drain (MiB) | 2 GiB RSS check |
|---|---:|---:|---:|---|
| 1 | 99.11 | 782 | 2,214 | Failed |
| 2 | 141.91 | 743 | 1,886 | Passed |
| 3 | 114.67 | 838 | 1,972 | Passed |

All three reached their process peak by the end of `runUntilIdle`.
The benchmark checks process RSS after execution. The first trial
exceeded the target by 166 MiB. A consistent 2 GiB limit for indexed
restore remains unverified.

### Private restore allocator and merge measurements

Reducing merge width alone did not reliably lower RSS. A 32 MiB input
target hit the five-minute idle timeout. With a 96 MiB target one of
three runs exceeded 2 GiB. Neither change is enabled. A macOS memory
sample during a baseline restore showed 610 MiB resident in empty large
malloc regions and 492 MiB in empty small regions.

For multithreaded native builds the private generation defaults to
Zig's SMP allocator when given the unwrapped C allocator. Large buffers
are mapped directly and released as merges finish. The file owner and
published runtime retain their original allocators. The private
generation still borrows the destination resource manager. Quota,
tracking and failure-injection wrappers pass through unchanged.

On encrypted APFS six fresh processes alternated the previous library
`c5a11ffe9e1b` and `623f1e0d07c1` in pairs, reversing the order in
the middle pair. Both were stripped ReleaseFast builds for the baseline
CPU. All six restored the same 204,826,678-byte archive, verified 65,536
rows and ran 1,024 searches twice against six text segments. No native
errors or worker retry warnings appeared.

| Library | Peak RSS per restore (MiB) | Median CPU seconds | Median elapsed seconds |
|---|---|---:|---:|
| Previous | 1,731 / 1,973 / 1,929 | 30.85 | 74.67 |
| Private SMP | 1,008 / 1,045 / 1,039 | 32.04 | 126.91 |

Median restore peak RSS fell 46%. All three new runs completed 30
merges without a failed merge. Each processed 852,264,626 input bytes
and emitted 849,429,636 bytes. The highest process peak through subsequent
verification was 1,139 MiB for the new library. Elapsed times varied
from 68 to 157 seconds across the six runs. The 2 GiB threshold checks
this workload after execution and imposes no general limit on larger
imports. The [restore benchmark](../scripts/bench/embedded_archive_restore.py)
records cumulative merge counters at each idle drain and fails a profiled
run if a merge failed, including when a later attempt succeeded.

One additional run with the same new library doubled the workload to
131,072 rows and a 409,863,420-byte archive. Restore took 217.37 seconds
(65.64 CPU seconds), with 1,477 MiB peak RSS and 60 completed merges.
After reopening, 17 text segments remained. Both 1,024-query passes and
the row checks succeeded. Peak RSS through verification was 1,649 MiB.
The trial establishes search correctness for that fixture, without
establishing that every deferred compaction finished.

### Native catalog memory during publication

After the private database closes, the live owner reopens the catalog.
In a separate 131,072-row diagnostic run with library `623f1e0d07c1`,
RSS rose from 298 MiB after closing the private generation to 1,482 MiB
after publication. macOS `heap` counted 879 MiB of live allocations
while the published database was open and 5 MiB after close. These
allocation samples exclude memory held outside the malloc zones.

The [Lite catalog sink](pkg/antfly-embedded/src/storage/lite/native_catalog_sink.zig)
now reads one record at a time from the same checkpoint, including its
redo overlay. It loads each value directly into a new immutable tree
payload. The tree becomes visible only after the complete scan succeeds.
A failed value read releases the partial tree. Filtered external values
still traverse the authenticated page chain. Existing snapshot and segment
leases retain the original payload until their final reader releases it.
The active catalog still holds inline text segments in memory.

With `ANTFLY_LITE_RESTORE_PROFILE=1`, `adopt_file` samples memory at
the file handoff, before the live catalog loads. The next
`publish_generation` measurement includes runtime activation. The
[benchmark](../scripts/bench/embedded_archive_restore.py) sums both
durations for comparison with the earlier single phase. It reports the
change in current RSS and any increase over the previous process peak
separately. A zero increase in the peak can still accompany substantial
growth in current RSS.

One paired macOS arm64 trial used fresh processes and the same encrypted
409,863,420-byte archive (SHA-256 prefix `62f33679a1f5`). Both stripped
ReleaseFast baseline-CPU builds verified 131,072 rows after reopen and ran
two batches of 1,024 searches against 17 text segments. Neither reported
native errors or worker retries.

| Library | RSS added at publication | Restore peak | Peak through verification | CPU seconds | Elapsed seconds |
|---|---:|---:|---:|---:|---:|
| Previous `623f1e0d07c1` | 1,182 MiB | 1,543 MiB | 1,725 MiB | 67.83 | 193.62 |
| Direct catalog load `b7e1270cb636` | 803 MiB | 1,445 MiB | 1,445 MiB | 65.17 | 345.05 |

The candidate used 429 MiB at file adoption and 1,233 MiB after runtime
activation. Its peak came earlier, during index work. Publication added
32% less RSS on this fixture. This single pair ran under variable load.
Repeat under controlled load to assess the longer elapsed time. The
2 GiB check applies only to this trial. The build predates the resolver
projection scratch change.

### Index merge memory during restore

[Persistent text indexes](pkg/antfly-embedded/src/storage/persistent.zig)
release each owned merge buffer as soon as the inline catalog or file
store owns the replacement. A single borrowed segment can be staged
directly. The prepared snapshot supplies the new segment readers for
version reconciliation. The resolver decodes each version column in place
in one output allocation, releases it before the next segment and drops
the output version set after identifying retired versions. Input
snapshots remain valid until readers release them. Failure before commit
leaves the old index visible. Merge construction and the live index
still require memory proportional to the work and retained segments.

Two alternating pairs used stripped ReleaseFast macOS arm64 libraries
with the baseline CPU target and the same 409,863,420-byte encrypted
archive (SHA-256 prefix `7852cc4e2291`). Each process restored 131,072
rows, completed 60 merges and reopened 17 segments. All row checks and
both 1,024-query passes succeeded without native errors or worker retries.
The rows below follow execution order.

| Library | Restore peak | Peak through verification | CPU seconds | Elapsed seconds |
|---|---:|---:|---:|---:|
| Previous `b7e1270cb636` | 1,472 MiB | 1,472 MiB | 63.94 | 128.26 |
| Earlier buffer release `dce67635359d` | 1,439 MiB | 1,439 MiB | 64.93 | 284.02 |
| Earlier buffer release `dce67635359d` | 1,303 MiB | 1,320 MiB | 67.57 | 294.22 |
| Previous `b7e1270cb636` | 1,445 MiB | 1,445 MiB | 64.12 | 238.73 |

Both new runs passed the 2 GiB restore check. Their median peak through
close was 6% lower. Both also took longer. Activation took 92–104 seconds
versus 32–58 seconds previously. Even primary staging varied from 43 to
83 seconds on the same archive. Repeat on an isolated host before
attributing the elapsed time difference to a particular implementation.

### Large payloads and full-text selection during encrypted restore

The [archive benchmark](../scripts/bench/embedded_archive_restore.py)
can isolate the cost of including an opaque payload in a text index.
Prepare two fixtures with `--encrypted-source --rows 16 --value-bytes 3145728
--index-searches 16 --vector-dimensions 768 --primary-dense`, adding
`--term-only` to the second. Both store the same deterministic documents
with 4 MiB base64 payloads, dense vectors and external sparse vectors.
The second configures the full-text index with `{"field":"term"}`.
Use this projection only when the payload should be excluded from text
search. It leaves the payload available to document readers. Field access
still requires the appropriate authorization policy.

The [SDK regression](../py/packages/embedded/tests/test_file_encryption.py)
checks both a searchable term and a nonmatching payload before backup,
after restore and on a cold reopen. The benchmark verifies the text
configuration, row contents and two passes of text, dense and sparse
searches in both the restoring process and a separate reader.

On macOS arm64, `compare --trials 3 --cold-reopen` with stripped
ReleaseFast baseline-CPU libraries passed all 12 restores without native
errors or worker retries. These are medians. The archive SHA-256 prefixes
were `42688d37e475` (default) and `e0f18e35f795` (term only).

| Text projection | SDK SHA-256 prefix | Peak RSS through primary | Peak RSS through close | Activation | Restore through close | Cold reader peak RSS |
|---|---|---:|---:|---:|---:|---:|
| Default | `0998d7700acd` | 164 MiB | 765 MiB | 6.972 s | 10.620 s | 372 MiB |
| Default | `cf84daa67032` | 165 MiB | 763 MiB | 6.994 s | 10.375 s | 373 MiB |
| Term only | `0998d7700acd` | 163 MiB | 233 MiB | 0.690 s | 1.857 s | 215 MiB |
| Term only | `cf84daa67032` | 162 MiB | 233 MiB | 0.697 s | 1.855 s | 213 MiB |

The [backfill cursor buffers](pkg/antfly-embedded/src/storage/db/catalog/text_backfill_keys.zig)
in `cf84daa67032` preserve the exclusive scan position separately from
the last mapped document. They reserve space before changing either
position so allocation failure can unwind safely. The difference between
builds is small. Text activation still dominates memory when the full
payload is indexed. A separate three-pair allocator comparison on the
default fixture with `0998d7700acd` measured median peaks of 734 MiB
normally and 762 MiB with `--low-memory-candidate`. The alternate allocator
gave no consistent improvement for this workload.

#### Releasing encoder scratch during full-document restore

During native catalog restore the [text encoder](pkg/antfly-embedded/src/storage/db/catalog/index_manager.zig)
uses the [restore allocator](pkg/antfly-embedded/src/storage/lite/restore_allocator.zig)
for scratch on threaded libc builds. It returns allocations above 32 KiB
directly to the OS. The existing memory budget still accounts for the
encoder. Live ingestion, the output sink and pinned catalog records keep
their existing allocators. This applies with either restore allocator mode.

The [benchmark](../scripts/bench/embedded_archive_restore.py) reports
`activation_new_peak_bytes`, the sum of increases in the process high-water
mark sampled at image activation, and `activation_rss_change_bytes`, the
sum of signed RSS changes since each preceding sample. A merge or vector
rebuild between two activations can raise the high-water mark independently.
Neither metric measures live allocations directly.

The stripped ReleaseFast baseline-CPU macOS arm64 comparison used the
same default full-document fixture above (`42688d37e475`, four alternating
pairs). The smaller-row fixture (`70e4d177c5c2`, three pairs) used
`--encrypted-source --rows 4096 --value-bytes 1024 --index-searches 16
--vector-dimensions 128 --primary-dense`. All 14 restores passed row,
full-text and vector checks with `--cold-reopen` and zero worker retries.

| Rows | Library SHA-256 prefix | Median peak increase at activation | Median peak through close | Median CPU | Median elapsed |
|---|---|---:|---:|---:|---:|
| 16 | `cf84daa67032` | 602 MiB | 767 MiB | 10.527 s | 10.467 s |
| 16 | `44a03ea9551f` | 314 MiB | 564 MiB | 10.771 s | 10.718 s |
| 4,096 | `cf84daa67032` | 42 MiB | 294 MiB | 1.608 s | 1.686 s |
| 4,096 | `44a03ea9551f` | 36 MiB | 294 MiB | 1.590 s | 1.662 s |

All four large-row trials peaked during the final drain with one text
merge. They reached 478–482 MiB through activation and 563–565 MiB through
close. The full-document fixture still indexes the opaque payload. The
smaller-row results show little change in overall memory. These measurements
describe a shared host and do not establish a fixed memory limit.

### Heap-backed text merge during restore

A full output window reuses the original deletion snapshot. When all
documents are live and encoded inputs total at least 1 MiB, the memory
sink reserves their combined encoded size through the task allocator.
The merge still checks the actual output length. Smaller retry windows
build their own deletion masks. File-backed streaming is unchanged.

For a reproducible merge comparison, pass `--max-merge-task-bytes` to
`compare` or `restore --profile`. Each run must complete a merge and
leave no pending segments. Paired runs must agree on completed merges
and encoded input and output bytes for each drain. The limit applies to
every candidate's peak task allocation, independently of process RSS.

Repeating the two stripped ReleaseFast fixtures above with cold reopen
gave these medians. The large fixture completed one merge per restore
and the small-row fixture completed three. All 14 restores passed with
zero worker retries. The respective task limits were 227,605,082 and
16,777,216 bytes.

| Rows | Library SHA-256 prefix | Peak task allocation | Peak RSS through close | Elapsed |
|---|---|---:|---:|---:|
| 16 | `44a03ea9551f` | 217.1 MiB | 563.9 MiB | 10.614 s |
| 16 | `d18af15902d4` | 141.0 MiB | 563.4 MiB | 10.413 s |
| 4,096 | `44a03ea9551f` | 12.1 MiB | 293.1 MiB | 1.644 s |
| 4,096 | `d18af15902d4` | 10.6 MiB | 287.4 MiB | 1.688 s |

The large-row task used 35% fewer peak allocation bytes. Its process
peak barely changed. The smaller workload took slightly longer in this
sample. Further process memory work needs separate measurements of
publication and the lifetime of the input and output generations.

### Publishing the merged segment without a catalog copy

During heap-backed text merge publication, the native catalog can take
ownership of the output allocation and pin it for the writer snapshot.
The immutable tree payload, transaction and reader leases share those
bytes. The last reference releases them, including after rollback.
The task tracks consumed slots even when later staging fails. Admission
still budgets for the copy path. Transfer requires the same supported
process-wide allocator on both sides (SMP or the private restore
allocator), a mirrored namespace and a value of at least 4 KiB. Other
backends and allocator wrappers retain their existing copy behavior.
The tree header now holds an additional slice per immutable record.
The on-disk format, encryption and commit protocol are unchanged.

The same two encrypted fixtures and alternating order as above produced
these medians with stripped ReleaseFast builds on macOS arm64. All 14
restores passed cold reopen, row and search checks without retries. Each
pair completed identical merge work. A separate run with
`ANTFLY_BENCH_MEMORY_ATTRIBUTION=1` confirmed transfer of all 82,305,803
output bytes from eight input segments.

| Rows | Library SHA-256 prefix | Peak through close | CPU | Elapsed |
|---|---|---:|---:|---:|
| 16 | `d18af15902d4` | 563.5 MiB | 10.821 s | 10.686 s |
| 16 | `3ddd6ab1632e` | 522.0 MiB | 10.966 s | 10.869 s |
| 4,096 | `d18af15902d4` | 292.6 MiB | 1.576 s | 1.637 s |
| 4,096 | `3ddd6ab1632e` | 290.1 MiB | 1.594 s | 1.657 s |

Large-row candidate peaks varied from 437 to 532 MiB on the shared host.
Both elapsed medians increased slightly. The large merge task itself
still peaked at 147,870,031 bytes. The savings occur when publishing
its output. Two earlier attempts stopped during index activation at
the disk admission floor. The complete comparison ran after freeing
space, with the same admission settings. The candidate also passed
87 SDK and plaintext upgrade cases and the fourteen-case local KMS suite.

### Mixed text and vector restore on encrypted APFS

A staged restore opens its private generation with background index replay
disabled. It rebuilds artifact-backed dense projections under writer
admission, compares the full scan count with the physical projection and
publishes the measured target, including zero. The first subsequent inline
write initializes missing produced, skipped and terminal-failure counters
in the same commit as its coverage marker. The [SDK regression](../py/packages/embedded/tests/test_file_encryption.py)
checks partial and empty external dense and sparse indexes across a new
write and reopen.

The synchronous text merge scheduler counts only published results.
A refusal can occur when the writer snapshot already includes a merge
whose catalog edits await a durability barrier. The drain syncs the store
before refreshing that index. When the change feed omits the owner's own
edits, an empty delta now triggers a full catalog read. Before the barrier
one trial reached 1,232 rejected merges and the five-minute idle deadline.
Two other trials succeeded after 389 and four rejections respectively.

On macOS arm64, three fresh processes using stripped ReleaseFast SDK
`3d3bc701d8db` restored the same 28,482,799-byte archive
(`c86a132b1e57` SHA-256 prefix) exported with SDK `5a2ff549763b`.
Both builds used the baseline CPU target with Metal and CUDA disabled.
The fixture used `--encrypted-source --rows 16384 --value-bytes 512
--index-searches 128 --vector-dimensions 128`. Each profiled restore
used `--cold-reopen --timeout-seconds 420`.

| Trial | Restore through close | CPU time | Peak RSS through primary | Peak RSS through close | Separate reopen peak RSS |
|---|---:|---:|---:|---:|---:|
| 1 | 27.40 s | 6.53 s | 216 MiB | 572 MiB | 210 MiB |
| 2 | 51.96 s | 9.14 s | 218 MiB | 528 MiB | 210 MiB |
| 3 | 58.20 s | 9.27 s | 196 MiB | 525 MiB | 211 MiB |

Each trial published 14 text merges, skipped one stale result and left
zero pending segments. The restored files occupied 610–614 MiB. Each
verification checked every document, index counts and repair status,
and completed two passes of 128 queries per index, 768 searches total.
The isolated copy repeated those checks. Concurrent jobs ran on the
host. These measurements cover this workload and do not establish a
memory ceiling for larger indexes.

A larger encrypted APFS trial used the stripped ReleaseFast SDK
`8bed4df69d52` with `--encrypted-source --rows 32768 --value-bytes 512
--index-searches 128 --vector-dimensions 128`. The AES-256-GCM archive
contained 57,042,331 bytes (SHA-256 prefix `62ea280b2800`). Restore
through close took 72.94 seconds and 15.20 CPU seconds. Peak RSS reached
247 MiB during primary staging, 370 MiB through activation, 755 MiB
through dense rebuild, 836 MiB through sparse rebuild and 974 MiB through
close. The 1,486,139,392-byte restored file reopened in a separate
process that peaked at 293 MiB. Both processes verified all rows and
ran the same 768 searches each. The trial recorded 28 completed merges,
zero failed merges and no worker retries. Other tests shared the host.

To bound the reader independently, run the [benchmark](../scripts/bench/embedded_archive_restore.py)
with the following fixture thresholds. The first covers restore through
close. The second covers the isolated reader through verification.
Neither threshold predicts resource use for larger workloads.
In `compare` mode both limits apply to every candidate trial.

```sh
python3 scripts/bench/embedded_archive_restore.py restore "$FIXTURE" \
  --profile --cold-reopen --timeout-seconds 900 \
  --max-peak-rss-bytes 2147483648 --max-cold-reopen-rss-bytes 1073741824
```

Two alternating pairs on a fresh archive (`52fd25d75505`) tested
metadata-only page caching for the private writer and its snapshot reader.
The default policy (`8bed4df69d52`) used 875 and 942 MiB through close.
The experimental build (`eba7c35a2859`) used 1,039 and 899 MiB. Median
CPU time increased from 14.39 to 15.90 seconds. All four restores passed
isolated verification. The private generation keeps the default policy
because the experiment did not establish a memory improvement.

### Comparing restore reservations and process memory

With `ANTFLY_LITE_RESTORE_PROFILE=1`, database phases include a snapshot
of the shared resource manager when one is available. The benchmark
places these counters under `restore_phases[].reservations`. The
`reserved` entry covers total managed memory. The named entries describe
individual budgets, including Lite page and link caches, dense and sparse
apply work, and text merge buffers. All values are bytes. Peaks are
cumulative over the manager lifetime and can include other owners. Do
not sum independent peaks or subtract reservations from process RSS
to estimate a leak.

Stripped ReleaseFast SDK `45b2316d4da7` repeated the 32,768-row mixed
workload on encrypted APFS (archive `f6bdc50cdb6c`). Restore through close
took 70.52 seconds. The isolated reader peaked at 293 MiB. All searches
and row checks passed without native errors or worker retries.

| Phase completed | Current RSS (MiB) | Peak RSS (MiB) | Current reservations (MiB) | Peak reservations (MiB) |
|---|---:|---:|---:|---:|
| Image activation | 348 | 348 | 62.2 | 69.6 |
| Dense rebuild | 714 | 717 | 68.0 | 76.4 |
| Sparse rebuild | 876 | 879 | 71.8 | 76.4 |
| Index drain | 893 | 1,013 | 67.7 | 296.8 |

The native page cache peaked at 64 MiB before dense rebuild and did
not exceed that peak. Dense apply reservations peaked at 3.4 MiB.
The reservation counters therefore explain little of the RSS growth
during vector rebuild. Further measurements need to distinguish live
allocations, allocator retention and resident file mappings before
setting production memory limits.

### Trading restore time for lower peak memory

Set `ANTFLY_LITE_RESTORE_LOW_MEMORY=1` before starting a native restore
worker to route allocations up to 32 KiB through libc and larger buffers
through the page allocator. This applies to disposable stream entries and
the private Lite generation on multithreaded native builds that supply the
unwrapped C allocator. Caller-supplied wrappers retain control. The option
sets no hard memory limit. Leave it unset to retain the existing SMP allocator.

With `ANTFLY_LITE_RESTORE_PROFILE=1`, the `open_generation` event reports
`low_memory=1` when the private generation actually uses the split allocator.
To compare modes, use the same stripped SDK for both library arguments
on an existing mixed-index fixture. Every generation must report the
expected allocator, including retries. Add `--candidate-first` to reverse
the starting order.

```sh
python scripts/bench/embedded_archive_restore.py compare "$fixture" \
  --baseline "$ANTFLY_LIBRARY" --candidate "$ANTFLY_LIBRARY" \
  --low-memory-candidate --trials 2 --cold-reopen --timeout-seconds 900
```

The initial stripped ReleaseFast comparison used default SDK
`45b2316d4da7` and split-allocator prototype `6d94d07f98ec` on encrypted
APFS on macOS arm64. Each row reports medians for two fresh processes
per build, reversing order in the second pair. The encrypted source used
512-byte values, text, dense and sparse indexes, 128 vector dimensions
and 128 index searches. All 12 restores passed row and index checks
and a separate cold reopen. Memory and elapsed time cover restore
through close, excluding the isolated reader.

| Rows | Archive SHA-256 prefix | First mode | Default MiB | Split MiB | Default seconds | Split seconds |
|---:|---|---|---:|---:|---:|---:|
| 32,768 | `8d9047345659` | Default | 930.9 | 648.7 | 68.89 | 93.80 |
| 65,536 | `b251abba062b` | Default | 1454.6 | 957.9 | 197.01 | 260.52 |
| 32,768 | `497dc3faf382` | Split | 922.1 | 676.1 | 78.25 | 113.29 |

The same-build comparison on stripped ReleaseFast SDK `36d1ed223d49`
used 32,768 rows (archive `b911ebd786de`). The observed allocator matched
the requested mode in all four processes. Median peak RSS through close
fell from 840.8 to 650.1 MiB (23%). Both low-memory runs passed the 2 GiB
restore and 1 GiB isolated reader gates. All four cold readers verified
the data and indexes. Median elapsed time fell from 88.37 to 57.22 seconds
in this run, reversing the earlier timing results. Default runs ranged
from 66.01 to 110.73 seconds. Measure elapsed time on the target storage
before enabling this option for scheduled recovery.

### Vector rebuild payload limits

Dense and sparse rebuilds flush pending writes before the next payload
would exceed the 16 MiB catch-up limit. The row limits still apply.
An individual larger payload can proceed alone. The dense primary scan
transfers the materialized document to the batch instead of copying it
again. This bounds the queued payload, excluding the next decoded row,
index structures, allocator overhead and merge workspaces.

On encrypted APFS, the [restore benchmark](../scripts/bench/embedded_archive_restore.py)
used `--encrypted-source --rows 2048 --value-bytes 49152 --primary-dense
--vector-dimensions 16 --without-text --index-searches 16`. The SDK
moves indexed fields to artifacts. The fixture checks the visible source
documents before backup, then checks every restored value and both index
counts and probes again after a separate cold reopen. Three alternating
pairs compared stripped ReleaseFast builds with the baseline CPU target.

| SDK | Peak RSS through close, MiB | Median CPU | Median elapsed |
|---|---|---:|---:|
| `3d3bc701d8db` | 242, 247, 241 | 4.13 s | 12.45 s |
| `613f983d5ad2` | 248, 241, 230 | 4.17 s | 12.10 s |

The measurements overlap. They do not demonstrate a reduction in overall
RSS or isolate the cost of retaining inline vectors. The separate
16,384-row mixed-index experiment with metadata-only staging caches
increased median peak through close from 590 to 615 MiB over three
paired trials. The staging cache policy remains unchanged.

### Values spanning encrypted archive frames

The [embedded reader](pkg/antfly-embedded/src/capi/database_backup.zig)
grows one contiguous value as authenticated frames arrive. Initial capacity
is bounded by the first fragment plus one frame. Growth rounds to frame
boundaries and stops at the exact record length. When growth cannot happen
in place, the reader wipes the populated part of the previous allocation
before releasing it. Allocation can temporarily include both buffers.
Custom quota and fault-injection allocators are preserved.

For restores using the C allocator, the reader wipes and retains at most
one final value buffer of at least 1 MiB after a staging batch. It can
reuse that buffer for the immediately following record in the same image
if the value length matches and the key is at most 4 KiB. Otherwise it
releases the buffer before reading the key. A different value length
still grows incrementally. The reader wipes a partial refill on error.
This limits repeated allocations for equal-sized rows. A single large
value must still fit in memory.

A fixed-buffer regression reads two 1,300,000-byte values in successive
batches with 4 KiB beyond one value for bookkeeping. Another case supplies
a 1 GiB length but ends the authenticated input early. It fails within a
2 MiB reader budget. These are reader limits, not process RSS limits.
The Python tests cover damaged and truncated archives with values larger
than the staging batch and check the unchanged
destination bytes before retrying with the intact archive.

The [benchmark](../scripts/bench/embedded_archive_restore.py) used
`prepare --encrypted-source --without-text` on encrypted APFS with two
tables. Hex encoding doubles the random input size. Each comparison used
four alternating pairs of stripped ReleaseFast macOS arm64 builds with
the baseline CPU target and `compare --trials 4 --cold-reopen`. Both
archives were about 128 MiB. All 16 restores verified the rows again in
a separate process without native errors or worker retries.

| Rows × input bytes | Archive SHA-256 prefix | SDK | Median peak RSS through close | Median CPU | Median elapsed |
|---|---|---|---:|---:|---:|
| 32 × 2,097,152 | `bbd132bb83da` | `613f983d5ad2` | 242 MiB | 1.60 s | 5.36 s |
| 32 × 2,097,152 | `bbd132bb83da` | `c55e3e382be0` | 242 MiB | 1.69 s | 13.52 s |
| 8 × 8,388,608 | `9893835daa9e` | `613f983d5ad2` | 436 MiB | 1.94 s | 13.97 s |
| 8 × 8,388,608 | `9893835daa9e` | `c55e3e382be0` | 331 MiB | 1.93 s | 10.94 s |

Median peak RSS fell by 24% with 16 MiB payloads. The 4 MiB payload
comparison showed no material memory reduction and higher elapsed time.
The baseline predates the directory index generation changes. The elapsed
regression needs further investigation on an isolated host. These numbers
do not establish an indexed restore memory ceiling.

A follow-up tested grouping consecutive large records up to 16 MiB per
staging transaction. With 4 MiB payloads, four alternating pairs on
archive `c2b2b913b9a4` took a median 8.36 s with `c55e3e382be0` and
10.35 s with the experimental reader `b9a7f4d5acda`. After the local
storage suite finished, eight pairs on `e3791d06b2c5` took 5.16 s and
12.35 s respectively. Both peaked near 248 MiB and used about 1.6 CPU
seconds. With 16 MiB payloads, four pairs on `e3f4bd9cb743` took 13.71 s
and 14.12 s. All 32 restores passed cold reopen without native errors or
worker retries. Elapsed times varied widely on this shared host. The
experiment showed no memory advantage, so the reader retains the 1 MiB
staging threshold and commits a large value before reading the next.

The buffer reuse comparison used the same encrypted APFS setup and
three alternating pairs per archive with `compare --trials 3 --cold-reopen`.
Both stripped ReleaseFast libraries targeted baseline macOS arm64. All
12 restores verified on cold reopen without native errors or worker
retries. Medians cover restore through close, excluding verification.

| Value size | Archive SHA-256 prefix | SDK | Peak RSS | CPU | Minor faults | Elapsed |
|---|---|---|---:|---:|---:|---:|
| 16 MiB | `c3e2d0b4bdb2` | Previous `36d1ed223d49` | 332.1 MiB | 1.82 s | 65,256 | 18.42 s |
| 16 MiB | `c3e2d0b4bdb2` | Reuse `2cd09c179df9` | 331.9 MiB | 1.81 s | 65,184 | 11.50 s |
| 4 MiB | `57fd66a2f7da` | Previous `36d1ed223d49` | 248.7 MiB | 1.57 s | 63,043 | 14.16 s |
| 4 MiB | `57fd66a2f7da` | Reuse `2cd09c179df9` | 249.1 MiB | 1.57 s | 63,069 | 15.04 s |

Median major faults were 15 throughout. The reader test confirms reuse,
but these workloads show no material reduction in process peak RSS, CPU
or page faults. Elapsed time moved in opposite directions on a shared
host with concurrent activity. An isolated run and a separate indexed
workload are needed before drawing throughput conclusions.

### Document cursor memory during primary restore

[Embedded restore](pkg/antfly-embedded/src/storage/db/db.zig) stages a
batch when it reaches 1 MiB or 1,024 records. If the final value is at
least 1 MiB, Lite can borrow that exact slice until synchronous commit or
abort. The archive reader releases the batch only after writer retries
finish. Document revisions, graph updates and relational invalidation
still run through the ordinary write transaction. Partial slices and
other derived values retain the usual copy semantics.

The Lite pending-write test stages a 1 MiB value with 64 KiB of extra
allocator capacity for both root and named tables. This limit covers
pending writes only. Restore still materializes a contiguous value for
validation and projection, and commit, cache and index work have
separate memory costs.

A stripped ReleaseFast macOS arm64 comparison used baseline CPU targeting,
two encrypted tables without text indexes and four rows per archive. The
[benchmark](../scripts/bench/embedded_archive_restore.py) used
`prepare --encrypted-source --without-text --rows 4` with `--value-bytes`
of 8388608 and 16777216 before hex encoding. All 16 restores in
`compare --trials 4 --cold-reopen` passed cold verification. Median peak
RSS fell by about one encoded row. Timing differences were small.

| Encoded row | Archive SHA-256 prefix | Library SHA-256 prefix | Peak RSS | Restore CPU | Restore elapsed |
|---|---|---|---:|---:|---:|
| 16 MiB | `ad824007106e` | Previous `8381fd5f9241` | 258.3 MiB | 0.689 s | 0.827 s |
| 16 MiB | `ad824007106e` | Borrowed input `0998d7700acd` | 242.4 MiB | 0.690 s | 0.820 s |
| 32 MiB | `db04e8663354` | Previous `8381fd5f9241` | 394.7 MiB | 1.712 s | 1.849 s |
| 32 MiB | `db04e8663354` | Borrowed input `0998d7700acd` | 362.6 MiB | 1.700 s | 1.835 s |

[Complete image validation](pkg/antfly-embedded/src/storage/db/doc_identity.zig)
checks primary keys against the live identity map. On a native Lite
cursor, this scan walks each external value chain or extent tree through
the normal page reader without assembling a contiguous document. A
malformed chain or failed page authentication aborts validation. This
scan may use previously admitted cache entries. Logical payload and row
heap adapters keep full reads, as do backends without a verifying cursor.
A regression test verifies a value of 2 MiB plus 57 bytes with a 128 KiB
record allocator, checks that a full read exhausts that allocator and
detects a damaged final page with the cache cleared. The allocator limit
excludes the file allocator, stack scratch and page cache.

The [Lite cursor](pkg/antfly-embedded/src/storage/lite/docstore.zig)
takes ownership of the redo overlay's resolved inline value or the
external page reader's output. It copies the borrowed key. Key-only and
length-only scans use the external descriptor without loading its body.
Such scans cannot establish payload integrity. A full read still opens
the referenced pages and propagates read errors. Focused tests cover an
encrypted multi-page value in both directions, inline buffer ownership,
and a missing external page.

A stripped ReleaseFast macOS arm64 comparison on encrypted APFS used
baseline CPU targeting and two tables without text indexes. Each encrypted
archive held about 128 MiB of hex data. Run the [benchmark](../scripts/bench/embedded_archive_restore.py)
with `prepare --encrypted-source --without-text`, the row count below and
`--value-bytes` set to the random input size before hex encoding. Use
`compare --trials 3 --cold-reopen`. All 12 restores passed cold row checks
without native errors or retries. These are medians over alternating pairs.

| Rows × input bytes | Archive SHA-256 prefix | Library | Peak RSS | Restore CPU | Restore elapsed |
|---|---|---|---:|---:|---:|
| 8 × 8388608 | `ef1d406f08ef` | Previous `2cd09c179df9` | 331 MiB | 1.84 s | 19.94 s |
| 8 × 8388608 | `ef1d406f08ef` | Verified cursor `8381fd5f9241` | 268 MiB | 1.87 s | 23.34 s |
| 32 × 2097152 | `6daee064f111` | Previous `2cd09c179df9` | 248 MiB | 1.53 s | 5.41 s |
| 32 × 2097152 | `6daee064f111` | Verified cursor `8381fd5f9241` | 186 MiB | 1.55 s | 13.92 s |

The comparison includes both redo ownership and identity verification
changes. Peak RSS fell in every pair. Staging still needs a complete
value. Elapsed time needs further investigation on a dedicated host.
For example, the 32-row candidate ranged from 4.97 to 14.11 seconds
on this shared machine. These fixtures do not establish a memory ceiling
for large indexes or concurrent restores.

To measure variation, pass the same library path as both arguments to
`compare` with `--same-build-control --trials 4 --cold-reopen`. The control
rejects differing paths and allocator comparisons. Library `8381fd5f9241`
on the 32-row fixture (archive `4f4ad49be556`) took 4.72–21.05 seconds,
with medians of 6.11 and 13.29 seconds for the two labels. All eight
cold checks passed. The two medians differed substantially even without
a code change. In a separate 21.74-second restore, primary staging took
21.30 seconds. Sampling the first eight seconds after startup found
648 of 678 main-thread samples in `fsync`.

An experimental stripped build `521f3fea6b0b` grouped private primary
flushes before activation. Native tests confirmed that the experiment
eliminated intermediate barriers in four staged writes. Four alternating
pairs per encrypted APFS fixture produced the following medians. The
indexed case used `--encrypted-source --rows 8192 --value-bytes 2048
--index-searches 64 --vector-dimensions 128` with text indexing enabled.

| Rows | Archive prefix | Previous elapsed | Experimental elapsed | Previous / experimental peak RSS |
|---:|---|---:|---:|---:|
| 8 | `79a839f29eda` | 15.39 s | 10.87 s | 268 / 267 MiB |
| 32 | `43c16ab039a8` | 8.08 s | 8.48 s | 186 / 185 MiB |
| 8192 | `0e72b324465f` | 17.90 s | 35.92 s | 465 / 468 MiB |

All 24 restores passed cold verification without native errors or retries.
The experimental build showed no consistent improvement, so staging keeps
the destination's durability policy. The benchmark reports separate
medians for image activation, dense and sparse rebuilds, draining and
generation population. Each trial sums repeated invocations of the same
phase. Nested phases overlap and their times cannot be added together.
Zero indicates no measured time for that phase. Inspect individual events
to distinguish absent phases from completed calls.

The [SDK interruption test](../py/packages/embedded/tests/test_file_encryption.py)
kills the writer after the private generation grows, checks that the live
destination remains empty, retries and verifies all 24 large documents
with only the destination key. This covers process loss during local
restore. Power loss and hosted filesystem behavior need separate evidence.

The following small-row measurements predate both changes.

Two local comparisons used stripped macOS arm64 ReleaseFast libraries
with the baseline CPU target. Each [comparison](../scripts/bench/embedded_archive_restore.py)
used a fresh encrypted APFS volume, 65,536 rows of 512 random input bytes
across two tables, and no text index. Use the `prepare` command above with
`--encrypted-source --without-text --rows 65536 --value-bytes 512`, then
run `compare`. The comparison reports primary staging time,
peak process RSS through that phase and staged file size separately from
publication and close.

Both encrypted archives were 90,917,589 bytes. The first comparison
used two alternating pairs on archive `3580ba42ce48`, the second four
on `3f35111ae057`. Each process restored to an encrypted file, reopened it
and checked every row. All 12 trials finished without native errors or
worker retries. Values are medians within each comparison.

| Pairs | Library | Peak through import | Peak through close | Primary staging | Restore CPU | Restore elapsed |
|---:|---|---:|---:|---:|---:|---:|
| 2 | Previous `dce67635359d` | 261 MiB | 300 MiB | 21.80 s | 6.27 s | 24.10 s |
| 2 | Cursor `5a2ff549763b` | 259 MiB | 297 MiB | 39.87 s | 6.43 s | 42.56 s |
| 4 | Previous `dce67635359d` | 243 MiB | 282 MiB | 31.72 s | 7.34 s | 34.51 s |
| 4 | Cursor `5a2ff549763b` | 242 MiB | 248 MiB | 28.08 s | 7.06 s | 30.75 s |

The [cursor](BACKUPS.md) eliminates the per-block row directory, but
median peak RSS through import fell by only 1–2 MiB. The largest observed
peak through close in the second comparison was about 287 MiB for both
libraries. The elapsed time difference changed direction between runs.
Other builds shared the host, and the baseline predates other changes.
These trials establish neither a consistent speedup nor a lower memory
limit for indexed restores.

### Index queries after an encrypted volume remount

The [two-volume trial](../scripts/bench/test_embedded_volume_recovery.py)
uses disposable encrypted APFS or LUKS2 storage. It writes a synthetic
encrypted Lite source and exports an authenticated archive. After closing
the source and removing its key, the test remounts the backup volume and
checks the archive digest. Each restore uses a fresh destination key on
the separate data volume. With backup storage offline, the test remounts
the data volume, rejects missing and incorrect keys and starts a new
process to verify every row, the text index and two passes of the same
searches. It checks for a known plaintext search term in both files.
The test uses temporary keys and deletes both volumes on success.

From the repository root, use a Python environment with pytest and the
embedded SDK dependencies. Build the stripped ReleaseFast library above
first. Set `ANTFLY_LIBRARY` to its absolute path.

```sh
PYTHONPATH=py/packages/embedded/src ANTFLY_QUALIFY_ENCRYPTED_VOLUMES=1 \
  ANTFLY_RESTORE_ROWS=32768 ANTFLY_RESTORE_TRIALS=3 \
  python3 -m pytest -s -q scripts/bench/test_embedded_volume_recovery.py
```

Set `ANTFLY_RECOVERY_MAX_PEAK_RSS_BYTES` to a positive integer to
enforce a per-trial peak across recovery and cold verification. The
reported `recovery_peak_rss_bytes` is the larger of two independent
process peaks, including every row and search check. It excludes export,
the test harness and the operating system's filesystem cache. A failed
limit check reports the trial measurements before failing the test.

Two encrypted APFS trials of library `dce67635359d` used the same
51,165,660-byte archive (`d12dca8769a8`) and independent destination
keys. Each passed the 1 GiB recovery check, verified 16,384 rows and
10 text segments and completed two 512-query passes after remount.
Restore peaks through verification were 410 and 408 MiB. The independent
cold readers peaked at 234 and 239 MiB with the backup volume offline.

The `restore` report measures create, import and close through publication.
The `remounted` report measures a separate reader. Its
`peak_through_search_bytes` includes opening the file and both query passes
before the full row comparison. Query throughput includes checking each
returned ID. Latency includes the SDK call and response decoding, with up
to 4,096 deterministic samples per pass and nearest-rank percentiles.
Every requested result is checked even when the timing sample is smaller.
The first pass runs after a fresh open. Filesystem caches may still be warm.

**macOS arm64 remount trial.** Stripped ReleaseFast library
`319943ac6408` with baseline CPU settings passed three restores on two
encrypted APFS volumes. The single export of 32,768 indexed documents
with 2 KiB of synthetic input each produced a 97.64 MiB archive in 2.15 s.
Each trial verified the same ciphertext digest, 17 active text segments,
every document and two passes of 512 searches on each side of the
remount. A missing key and an incorrect key with the expected ID both
failed after remount.

Restore times were 35.19, 54.90 and 65.29 s. Median archive throughput was
1.78 MiB/s. Peak restore RSS ranged from 1,405 to 1,640 MiB with a median
of 1,605 MiB. The median restored file size was 734.4 MiB. Primary staging
alone varied from 9.01 to 29.88 s on this shared host. Treat these as
local observations. The trials did not isolate the cost of encryption.

After remount with the backup offline, median open time was 1.49 s and
median reader peak RSS through both search passes was 548 MiB. The table
shows medians of the three independent per-pass measurements.

| Remounted reader | Queries/s | p50 ms | p95 ms | p99 ms |
| --- | ---: | ---: | ---: | ---: |
| First pass | 1,268 | 0.599 | 2.033 | 4.239 |
| Repeat pass | 6,649 | 0.127 | 0.285 | 0.489 |

For a retained test fixture, use `restore --destination-dir` to place the
database and staging files in a new private directory. The directory
remains available for inspection on failure. Pass `--file-keyring` to
override the generated destination key. The `reopen` command requires just
the restored database, `--file-keyring` and the original `--fixture`
metadata file.

### Native Lite writer recovery

A native Zig application using short writer leases passes its file-key provider
to `fairWriterLockWithProvider` or `tryFairWriterLockWithProvider`. It opens
the file with the same provider and `externally_locked = true`, and holds the
lease through commit. When a writer dies, its successor authenticates the
checkpoint and resumes the encrypted redo log. A warm writer also authenticates
new redo from a separate process when it takes the lease back.

Recovery treats the last acknowledged commit as a hard boundary. Damage
inside that boundary stops recovery. Beyond it, recovery can keep consecutive
authenticated records and cut an incomplete append at the first invalid
record. It syncs the retained bytes and their new authenticated frontier
before advancing the shared durability watermark. The native crash tests run
the writer in a child process, change a record while preserving its checksum,
and verify the recovered documents and the next write. Embedded connections authenticate their own opens before sharing a writer. [Native recovery and tests](pkg/antfly-embedded/src/storage/lite/native.zig)

### Sharing a durability barrier across encrypted writers

An embedded writer using pipelined commits releases its lease after publishing a pending group.
The next writer authenticates the sealed prefix and each pending record it
adopts. The sealer syncs the appended data, writes the authenticated frontier,
then syncs the frontier before acknowledging the covered groups. A checkpoint
fold must finish an outstanding seal before reusing the journal. A failed
barrier leaves later callers with an unknown outcome while preserving the
acknowledged prefix. This path requires synchronous redo, a usable shared
lock region and writer-lease admission. Encrypted writers use synchronous
commits by default. Once every process sharing the file supports encrypted
pending groups, set `ANTFLY_LITE_PIPELINED_SEAL=1` before opening the
database to share durability barriers. Keep the default through a rolling
upgrade.

On macOS arm64, a child process appended a 96 KiB document and exited. Its
successor adopted the pending write and acknowledged both processes' writes
with one seal. A fresh reader recovered both documents. The tests also
interrupt eight write and seal boundaries and three recovery boundaries,
including a pending record with a valid checksum and a damaged authentication
tag. Eight recovery tests passed ten consecutive runs. They cover an index
flush from an older writer and a writer regaining admission before or after
a peer seals a newer group. In each case the reader recovers the acknowledged
documents. The full native suite passed 1,209 tests with six skips on macOS
arm64.
[Native commit and recovery tests](pkg/antfly-embedded/src/storage/lite/native.zig)

### Indexed writer qualification

Encrypted Lite full-text builds may spill postings, typed column values and
source-offset records into a private temporary file in the database file's
directory. Each run generates a disposable key. It encrypts and authenticates
complete 8 KiB blocks and keeps the partial tail in memory. This leaves
space for four 16 KiB read-cache pages in the 96 KiB test budget. Atomic
artifacts use a separate 64 KiB specialization of the same block spool.
Random reads and compaction use the same authenticated block offsets. Root and named
Lite tables use this path. Native-catalog segment merges use the
resource-managed heap path. [Full-text scratch owner](pkg/antfly-embedded/src/postings_run.zig)

A temporary block can be rewritten during patching or reused after
compaction. The scratch owner authenticates the generation as well as
the offset and keeps the latest generation in memory across truncation
and regrowth. Append-only runs allocate no generation array. Rewrites
use a four-byte counter per block through the highest rewritten offset,
plus allocator capacity. Seven distinct stripped Debug checks covered
Lite, sparse and text scratch, including rejection of an older block at
the same offset during publication. The persistent format is unchanged.

Protected directory text indexes with a configured scratch directory can
spill sorted compaction runs under disposable keys. The same policy covers
sort keys, source coordinates, inverse mappings, spans and postings.
Without a scratch directory the protected merge stays in memory.
The stripped Debug tests merged 65,536 documents, checked encrypted
remaps after publication and queried both the pinned snapshot and the
reopened index. A separate test rejected a damaged scratch block.
[Sorted merge](pkg/antfly-embedded/src/segment.zig) ·
[Directory compaction](pkg/antfly-embedded/src/storage/persistent.zig)

Before the switch to 8 KiB pages, a macOS ARM64 fast-mode microbenchmark
appended and read 16 MiB in 64 KiB blocks on the same temporary volume. Five measured runs after one
warm-up gave median encrypted write/read times of 71.6/66.6 ms (223/240
MiB/s), compared with 5.3/3.4 ms for plaintext scratch. The measurements
cover the private run file and the OS page cache. Production-scale indexing
and merge throughput still need qualification.

Sparse score reduction and compaction also use authenticated temporary runs.
For encrypted Lite, root and named indexes use the directory containing the
mounted Lite file. An encrypted directory primary uses its local index root
for sorting, posting pages, term directories and per-document verification
records. Lite persists the resulting sparse index inside its encrypted file.
Embedded directory enrollments persist it under an independent index key.
The private run owner always encrypts scratch, including for an index
without a durable key. Query and compaction callers can select the
location and budget. A stripped Debug test inspected
a live document-map run before cleanup. The marker was readable through
the authenticated reader and absent from the file bytes. Changing one
byte caused authentication to fail. The same test checked that posting
pages, term directories and verification runs used distinct keys. Cold reopen
tests covered an encrypted directory and root and named Lite indexes.
[Sparse compaction](pkg/antfly-embedded/src/sparse/sparse.zig)

A reader can finish replaying an old journal after another process has folded
those pages into the database. Lite remembers the highest physical checkpoint
it has observed for the open file and discards page images from records at or
below that checkpoint. This prevents a late replay from restoring a retired
page to the writer's pending pages.

On macOS arm64, a regression with two independent writers, the default text
index and synchronous encrypted commits reopened the database read-only,
validated its allocator and read all 768 inserted documents. Three eight-second
encrypted benchmark runs with two writers and three 15-second plaintext runs
with four writers also passed cold verification. With encrypted pipelining
enabled, five ten-second trials at each of two and four writers passed the
read-only integrity check and recovered each worker's final write. These
trials used the default full-text index. [Client regression](../py/packages/embedded/tests/test_file_encryption.py) · [Contention benchmark](../scripts/bench/lite_contention.py)

The [CLI upgrade test](e2e/antfly/test_encrypted_volume_recovery.py)
uses `ANTFLY_BIN` and a released plaintext-only CLI in
`ANTFLY_PRE_ENCRYPTION_LITE_BIN`. The earlier CLI must be able to
write an ordinary database and refuse to read, modify or compact a
protected file without changing its digest.

Four additional pairs on a macOS arm64 debug library used four
writers with encryption and the default full-text index. Each ten-second
trial used a fresh file and the order of the two modes alternated. All eight
files passed cold verification. Other builds were active on the host.

| Durability mode | Completed writes over four trials | Median successful calls/s | Range across trials |
| --- | ---: | ---: | ---: |
| Synchronous | 4,019 | 85.5 | 79.2–112.8 |
| Pipelined | 4,044 | 91.5 | 77.2–102.6 |

On Linux arm64 (Docker Desktop, kernel `7.0.14-linuxkit`), six Python SDK
tests passed against the cross-built debug library. They included archive
recovery under independent keys and a full read of 768 indexed documents
after two processes closed. The data and keyrings lived on the container's
Linux filesystem. In each commit mode, three ten-second trials used two
writers and three used four. All twelve passed the cold integrity check and
recovered each worker's final write. Two further 120-second trials used four
writers each. Synchronous commits completed 2,447 writes and pipelined
commits completed 2,299. Both passed the same cold verification. These
measurements used the Docker VM's local filesystem.

### Temporary Lite query snapshots

A query can clone the pinned file descriptor when the filesystem supports
it and the entire file fits the query budget. Otherwise it copies the
selected checkpoint. Both paths preserve encryption. Rotation uses a
separate export path so a clone cannot carry an old envelope into the
rotated output. Cancellation removes the randomly named staging file.

After merging `be3229a482`, seven focused Lite tests passed, including
cancellation during staging, a writer advancing past the pinned cut,
plaintext conversion and encrypted rotation. The encrypted query snapshot
test checked both allocator modes, searched the staged result for private
markers, required a key to reopen it and compared the recovered document
and index contents. These checks exercise snapshot semantics on macOS.
They do not establish which filesystems will support a clone.
[Native Lite snapshots](pkg/antfly-embedded/src/storage/lite/native.zig)

### Cost of rotating a native Lite file

On macOS arm64, the debug CLI copied two encrypted databases. Each command ran
three times against the same source, rotating the order of the commands. The
times include process startup and publication. A separate process then opened
each copy with its expected keyring and checked three documents against the
original fixture. Other builds were active on the host.

| Fixture (rows × raw bytes) | Source bytes | Operation | Output bytes | Median time | Highest process RSS |
| --- | ---: | --- | ---: | ---: | ---: |
| 128 × 4 KiB | 4,182,016 | Snapshot | 4,182,016 | 0.13 s | 95.4 MiB |
| 128 × 4 KiB | 4,182,016 | Rewrap | 4,182,016 | 0.13 s | 95.5 MiB |
| 128 × 4 KiB | 4,182,016 | Rekey | 4,055,040 | 0.33 s | 99.7 MiB |
| 512 × 32 KiB | 82,006,016 | Snapshot | 81,330,176 | 5.43 s | 164.4 MiB |
| 512 × 32 KiB | 82,006,016 | Rewrap | 81,330,176 | 6.62 s | 164.4 MiB |
| 512 × 32 KiB | 82,006,016 | Rekey | 81,330,176 | 6.34 s | 164.4 MiB |

To reproduce the larger fixture, run the following from the repository root.
Use `--rows 128 --value-bytes 4096` for the smaller fixture. The work directory
holds private keyrings and plaintext fixture inputs during the run.

```sh
python3 scripts/bench/lite_backup_encryption.py --rotation \
  --binary zig/zig-out/bin/antfly --work-dir zig/.zig-cache \
  --rows 512 --value-bytes 32768 --repeats 3
```

## Volumes and backups today

- **Local and distributed storage.** Provision encrypted volumes on every metadata and data node. Include the primary data directory, secondary indexes and vector stores, write-ahead logs (WAL), Raft logs and snapshots, and any separate volumes used for spills, compaction or backup staging. Apply the same policy to replacement nodes and persistent volumes allocated during failover. The local JSON secret store also relies on filesystem permissions and deployment encryption. [Storage architecture](../docs/architecture.mdx) · [Secrets](../docs/reference/secrets.md)
- **SQL spill.** Set `ANTFLY_SQL_SPILL_DIR` to an absolute directory on an encrypted volume for standalone, metadata, and data processes that execute native SQL. The HTTP and PostgreSQL wire paths share this setting. The spill manager encrypts files regardless of directory selection. Provision the directory on the mounted volume before starting Antfly. Native operators that need spill fail if the directory cannot be opened. Without this setting they use `/tmp`. Protected SQL executions that disable spill keep that restriction. Serverless query workers also use this variable for their independently configured spill.
- **Lite.** An encrypted host volume protects a closed `.aflite` file on that volume. An ordinary file copy reads the unlocked contents. Treat the destination as another copy of the database. Lite already encrypts scoped secret records in its private catalog. For protection that travels with the file, supply a file keyring to standalone, the Lite CLI, or an embedded client. Native Zig hosts can implement a key provider. [Lite storage](LITE.md) · [Scoped secret storage](pkg/antfly-embedded/src/storage/lite/secret_store.zig)
- **Object storage.** Apply provider-side encryption and access policies to every configured bucket or prefix containing artifacts, manifests, WAL, progress or catalog state. Include replicas and backup destinations. Verify which key protects a newly written object and which identities can download it. An authorized download can produce a plaintext copy. [Object storage configuration](../docs/reference/s3-storage.md)
- **Backups.** Protect staging, transfer and destination independently. Give the backup writer and recovery operator the permissions each needs, and keep recovery keys available through the full retention period. Exercise a restore into an isolated deployment with its own identity. For a retained AFB that must stay confidential after download, use `antfly backup encrypt` while the plaintext archive is still on trusted storage. Track any surviving plaintext copies through their retention period.

The packaged standalone server ran an aggregate through HTTP and pgwire
using the configured spill directory. Both requests failed when the
directory was moved away and succeeded when it was restored. The same
check passed when the configured path was on a disposable encrypted APFS
volume that was detached and reattached while the server stayed online.
Both routes removed their spill files after use, and the detached
mountpoint stayed empty. Both cases passed on the integrated macOS arm64
package with SHA-256 prefix `7abef20537fa`.
[SQL spill regression](e2e/antfly/test_encrypted_volume_recovery.py)

### Exercise failover with an encrypted data volume offline

After merging main at `513b450f49`, the stripped Debug macOS arm64
binary with SHA-256 prefix `fe7d33b1ec79` passed all seven disposable
encrypted APFS cases. These covered SQL spill through HTTP and pgwire,
all four combinations of portable or native restore and rewrap or rekey,
and both distributed offline-leader recovery cases. The same build passed
all five backup inspection tests with OpenSSL 3.5.9, including offline
ML-DSA-87 and SLH-DSA-SHA2-256s repository manifest verification.
These are local correctness results. They do not measure production
throughput or qualify a cloud storage class.

Run the recovery drill from the repository root with the built CLI and Python
end-to-end test environment. macOS uses disposable AES-256 encrypted APFS
images. Linux uses LUKS2 on private sparse files under `/tmp`, with ext4 inside
each encrypted mapping. Use a disposable Linux host with `cryptsetup`,
`mkfs.ext4`, `mount`, `umount`, `CAP_SYS_ADMIN`, access to loop devices and
device mapper, and `/sys/dev/block` available. Each volume uses a fresh random
key. The Linux fixture requests AES-XTS with a 512-bit key and checks
the LUKS2 header before formatting ext4 and on every reopen. It requires
one encrypted segment using `aes-xts-plain64` and one LUKS2 keyslot with
a 64-byte key. The fixture verifies that a wrong key is refused and that
the mapped device is backed by its own file before it formats ext4. On a busy unmount
it retains the backing file for inspection. Both drills use loopback network
addresses.

```sh
ANTFLY_BIN="$PWD/zig/zig-out/bin/antfly" ANTFLY_QUALIFY_ENCRYPTED_VOLUMES=1 \
  zig/e2e/antfly/.venv/bin/python -m pytest -q \
  zig/e2e/antfly/test_encrypted_volume_recovery.py::test_distributed_recovery_with_offline_leader_volume
```

The drill places each of three data replicas on its own volume. It writes a
document in each shard, kills one shard leader, detaches its volume and writes
through the elected successor. After reattachment it waits for all three
voters per shard. It exports a portable backup and rewraps the archive for an
independent recovery key. The final check destroys the source volumes before
restoring to a fresh six-process cluster. It verifies all three documents
through each replacement data endpoint, including the value committed while
the disk was offline. The macOS arm64 run passed in 69 seconds with the
Raft bootstrap fix in `70d72bb3c5`. Fixture tests also exercised a live APFS
detach and reopen after writing a sentinel. Injected failures covered the
Linux setup and cleanup paths, wrong-key result handling, and rejection of
unrelated mappings. All 13 current fixture tests passed on ARM64 LinuxKit
7.0.14 with a read-only repository mount and device access limited to
loop and device-mapper nodes.
The live LUKS2 case verified wrong-key refusal, wrote an ext4 sentinel,
detached and reopened the mapping, read the sentinel, and removed the mount
and image. The test keeps the disposable volume key in the dm-crypt target
so containers can run it with kernel keyring syscalls restricted.

The isolated LinuxKit run built an ARM64 ReleaseFast CLI from
`5f4cc0a78c89467490b0ef7776f1a77fbdce505e` with SHA-256
`a966b8b978b169f41a11b073b9ded73fea680a66035285332d62f75b2079f228`.
All 18 cases passed in 66.50 seconds. Thirteen exercised volume setup and
cleanup, four crossed native and portable backups with wrapping-key and
data-key rotation on replacement volumes, and the six-process distributed
drill completed in 48.55 seconds. Each replacement endpoint returned the
write committed with the original leader's volume offline. This run
qualifies the pinned package.

A second pinned LinuxKit ARM64 ReleaseFast package from
`603fb52a3b6c276e101baf55f013a0e6ca7576d6` passed the same 18 cases in
54.96 seconds. Its SHA-256 was
`3a56de249ad072122d56cfcae276b12cf606399075daaf5a6550f802a454a653`.
The six-process recovery drill took 37.23 seconds. That run preceded the
managed Raft row and enrollment changes.

The LinuxKit ARM64 ReleaseFast CLI from `71a639af0cb5` was built with
`-Dstrip=true` and had no ELF debug sections. Its SHA-256 was
`16e571bdf7dd360eb849da55c6b5e46905f615933b42120fe78d2f8d73346aba`.
With the AES-256-GCM backup write policy, it passed all five LUKS2 recovery
cases in 77.15 seconds. The four replacement-volume cases crossed native
and portable backups with wrapping-key and data-key rotation. The
six-process drill restored all three shards after the original leader's
volume was taken offline and the source volumes were removed.
[Encrypted-volume recovery cases](e2e/antfly/test_encrypted_volume_recovery.py)

The LinuxKit ARM64 ReleaseFast package at `71a639af0cb5` with the
portable Lite private staging fix (`06e6e6d283`) was built with
`-Dstrip=true`. Its SHA-256 was
`a9097436c41b35896631b21e5ec9aba94102310f1fb2c8e75c0ed664f974a4ab`.
The package exercised retrying a damaged portable archive at the same
Lite destination and restoring a
portable table on the server without plaintext scratch.
[Portable recovery cases](e2e/antfly/test_encrypted_volume_recovery.py)

A later macOS arm64 package with SHA-256
`aaa566b5996dfb1ec7901d496cfb8e818b996a40335b05f7e6b59310b6725a05`
passed four recovery tests on replacement APFS volumes. Portable and
native rewrap took 26.90 and 24.91 seconds. Portable and native data-key
rotation took 36.19 and 32.01 seconds. Each test recovered from the
rotated archive after removing the source volume, with wrong-key,
damaged and truncated archives rejected before publication. The
six-process offline-leader drill passed in 76.07 seconds using the
same package.

The macOS arm64 package with SHA-256 prefix `8c66f9f8754f` passed the
four replacement-volume cases with an additional cold restart. Each case
removed the rotated archive and its recovery key after restoration,
restarted Antfly on the replacement volume, and read the exact restored
value. [Replacement-volume recovery test](e2e/antfly/test_encrypted_volume_recovery.py)

With `ANTFLY_BACKUP_WRITE_CIPHER=aes256-gcm`, all four native and portable
rewrap and data-key rotation cases passed on replacement encrypted APFS
volumes in 154.17 seconds. After removing the source volume, the verifier
authenticated the retained archive under the recovery wrapping key and
confirmed its AES-256-GCM suite and ciphertext digest. Rewrap preserved the
stream identity. Data-key rotation produced a new one. Each case rejected
bad credentials and damaged archives, then read the restored value after
removing the archive and recovery key and restarting the server. The macOS
arm64 package SHA-256 was
`20d6d198278e18c490ed527ac0306b5618945ebfc20ee0a737f85f61a790a98b`.
[Replacement-volume recovery test](e2e/antfly/test_encrypted_volume_recovery.py)

The same package passed the six-process offline-leader drill under the
AES-256-GCM writer policy in 93.71 seconds. After the original volumes
and writer key were gone, the replacement cluster verified the retained
archive's AES-256-GCM suite and restored the write committed while the
leader's disk was detached. All three replacement data nodes read it.
[Distributed recovery test](e2e/antfly/test_encrypted_volume_recovery.py)

The stripped macOS arm64 package with SHA-256 prefix `bc184f3f6b8d`
passed the same four rotation cases and the offline-leader case in
152.27 seconds with the AES-256-GCM writer policy. The distributed case
took 77.25 seconds.

### Using an AWS KMS wrapping key

The Lite file and portable archive keyring parameters accept a symmetric AWS
KMS key ARN. For example, mount the following JSON as the writer's file
keyring and give the archive writer a separate keyring for the recovery ARN.

```json
{
  "active": "arn:aws:kms:us-east-1:123456789012:key/10000000-aaaa-bbbb-cccc-000000000001",
  "keys": [
    {
      "id": "arn:aws:kms:us-east-1:123456789012:key/10000000-aaaa-bbbb-cccc-000000000001",
      "cipher": "aes256-gcm",
      "aws_kms": {}
    }
  ]
}
```

Antfly discovers credentials through its AWS credential chain and selects
the regional HTTPS endpoint from the ARN. The keyring must list each ARN
that the operator authorizes for recovery. Antfly sends a 32-byte envelope
key to KMS on wrap and the KMS ciphertext blob on unwrap. It binds both
requests to the same encryption context, a SHA-256 digest of the framed
record scope, identity, revision and wrapping-key ID. A mounted Lite handle
encrypts pages locally. A fresh handle authenticates its own open.

Set `"cipher": "aes256-gcm"` on the keyring entry to seal its new
AFSE records with AES-256-GCM on the Antfly host. KMS continues to wrap
the envelope key with `SYMMETRIC_DEFAULT`. AWS KMS uses AES-256-GCM
for that key spec and uses SM4 in China Regions. The Lite page and
portable archive frame ciphers have their own settings. Upgrade
recovery readers before publishing AFSE v2 records. Upgraded readers
recover either AFSE version using the recorded wrapping key.
[AWS KMS symmetric key specifications](https://docs.aws.amazon.com/kms/latest/developerguide/symm-asymm-choose-key-spec.html)

Grant `kms:Encrypt` for wrapping and `kms:Decrypt` for unwrapping on the
specific keys needed by each operation. To rotate, supply the new ARN in a
new keyring to `rewrap` or `rekey` and verify that the recovery identity can
open the resulting file. Retained originals still need the previous key.
Archive verification with a KMS key requires KMS connectivity. For
disconnected recovery, retain a separately verified copy wrapped to a local
hex-key entry. Upgrade readers and recovery tools before
adding an AWS KMS entry to their shared keyring.

For a private KMS endpoint, set `aws_kms.endpoint` to its trusted HTTPS
origin. Set `aws_kms.ca_file` to an absolute PEM trust-bundle path if the
endpoint uses a private CA. Protect the integrity of the mounted keyring
and trust bundle. The configured service receives plaintext envelope keys.

Each `aws_kms` entry defaults to `"tls_key_exchange": "require_hybrid"`.
Wrapping and unwrapping require hybrid TLS 1.3 by default. Use `require_mlkem1024` only where the endpoint negotiates
SecP384r1MLKEM1024. For a private endpoint whose server certificate is
issued directly by a trusted ML-DSA-87 CA, use
`require_mlkem1024_mldsa87`. Check real KMS calls in CloudTrail under
`tlsDetails.keyExchange` on both writer and recovery hosts. Credential
discovery and an endpoint's certificate chain require their own
qualification. [AWS KMS hybrid TLS](https://docs.aws.amazon.com/kms/latest/developerguide/pqtls.html)

After writing and verifying an archive with separate credentials, use the
CloudTrail event IDs for its direct Antfly KMS `Encrypt` and `Decrypt`
calls. The audit profile needs `cloudtrail:LookupEvents` in the KMS
Region. Event History covers the last 90 days. The verifier checks the
expected principals and key, the common
Antfly envelope binding, and the TLS version and negotiated group. Its
report includes the event IDs and negotiated groups. [CloudTrail event lookup](https://docs.aws.amazon.com/awscloudtrail/latest/APIReference/API_LookupEvents.html)

```sh
python3 scripts/verify_aws_storage_encryption.py --region "$REGION" --profile audit \
  kms-tls --key-arn "$KMS_KEY_ARN" --tls-policy require_hybrid \
  --writer-event-id "$WRAP_EVENT_ID" --writer-principal "$WRITER_PRINCIPAL_ARN" \
  --recovery-event-id "$UNWRAP_EVENT_ID" --recovery-principal "$RECOVERY_PRINCIPAL_ARN"
```

The Python SDK recovery fixture exercised both wrapping and unwrapping.
A TLS 1.2-only endpoint accepted compatibility mode and received no
requests from the strict client.

In the local HTTPS fixture, 24 writes and their reads issued no KMS calls
after open. A multi-frame database archive used one wrap for export and one
unwrap for restore. The SDK restored after the fixture denied the original
writer key. Inspecting a physical copy containing 128 documents used one
unwrap and reported the ARN that opened the file after the keyring's active
ARN changed. A denied unwrap produced an incomplete report. The packaged
CLI verified and rotated both native and portable copies with three separate
key ARNs.
[SDK and packaged directory tests](../py/packages/embedded/tests/test_kms_encryption.py)

The stripped macOS arm64 CLI `3441d63ba31b` verified and restored a
multi-frame AES-256-GCM archive against the loopback KMS fixture using
`require_mlkem1024_mldsa87` and a private CA. The fixture verified the
writer and recovery signatures and denied the recovery identity access to
the writer key. The P-384-only endpoint presented the same certificate and
received no key request. The strict proxy logged SecP384r1MLKEM1024 for
every KMS request. Verification and restore each issued one archive unwrap,
and the restored Lite file reopened using only its destination key after
removing the source and archive. The proxy terminated TLS before the local
emulator.

To run this packaged case, set `ANTFLY_BINARY` and
`ANTFLY_KMS_TEST_TLS_PROXY` to the built CLI and
[TLS proxy](e2e/antfly/README.md#strict-post-quantum-kms-recovery).
The fixture generates an ML-DSA-87 localhost certificate and CA for each
strict test unless all three test identity paths are supplied. Both proxy
variants share that identity and forward to the same signed KMS emulator.

To exercise a deployment, set `ANTFLY_QUALIFY_AWS_KMS=1` and supply three
dedicated ARNs in `ANTFLY_TEST_KMS_WRITER_ARN`, `ANTFLY_TEST_KMS_ARCHIVE_ARN`
and `ANTFLY_TEST_KMS_RECOVERY_ARN`. Set `ANTFLY_TEST_KMS_WRITER_PROFILE`
and `ANTFLY_TEST_KMS_RECOVERY_PROFILE` to distinct AWS credential profiles
and point `ANTFLY_BIN` at the built binary. The writer creates, verifies and
rotates copies using the three keys. The recovery identity must be able to
decrypt the archive and encrypt and decrypt under the destination key. The
drill also checks that this identity cannot open the original physical
snapshot with the writer key.

```sh
uv run --project zig/e2e/antfly pytest -q \
  zig/e2e/antfly/test_encrypted_volume_recovery.py::test_aws_kms_lite_cli_cold_recovery
```

[Encrypt](https://docs.aws.amazon.com/kms/latest/APIReference/API_Encrypt.html) · [Decrypt](https://docs.aws.amazon.com/kms/latest/APIReference/API_Decrypt.html)

### Post-quantum migration

Antfly's Lite pages, encrypted portable backups and local wrapping
records use 256-bit symmetric keys. Check the key establishment used
to move those keys or data, and the signatures used to authenticate
peers and durable proofs. The December 2026 industry statement
supports the U.S. government's call to accelerate adoption of NIST's
post-quantum standards. NIST IR 8547 prioritizes migrating key
establishment for data that needs long-term confidentiality and sets
a transition schedule for quantum-vulnerable public-key algorithms
under NIST standards. NSA separately calls for immediate acceleration
by National Security Systems owners, operators and vendors.
[Industry joint statement](https://www.anthropic.com/news/joint-statement-post-quantum-cryptography) · [U.S. government joint statement](https://www.nsa.gov/Press-Room/Press-Releases-Statements/Press-Release-View/article/4662453/joint-statement-from-oncd-nsa-and-cisa-on-recent-advances-in-cryptographic-and/) · [NSA transition advisory](https://www.nsa.gov/Press-Room/Press-Releases-Statements/Press-Release-View/Article/4662430/NSA-advises-immediate-transition-to-post-quantum-cryptography-to-protect-nation/) · [NIST transition guidance](https://csrc.nist.gov/pubs/ir/8547/final)

Qualify a deployment for post-quantum operation as a whole. Record the
configured minimum and observed result for each connection and durable
proof family. Track exceptions by endpoint or format and include recovery
clients in the inventory. Test these controls independently.

| Boundary | Acceptance evidence |
| --- | --- |
| Client, Raft, standby and recovery traffic | Every hop carrying plaintext or key material negotiates the configured ML-KEM group. Include both sides of TLS termination and separately check ML-DSA authentication where required. Classical-only handshakes, and classical server identities under the strict authentication policy, fail before the operation. |
| Portable backups, file keys and recovery copies | Inventory the archive and page ciphers, each key wrapper and version, and how offline keys reach recovery operators. Antfly uses symmetric wrappers for local keyrings and direct symmetric AWS KMS operations. Qualify any external public-key wrapper or delivery mechanism separately. Require approved KEMs for new public-key protection, and test restore with the destination provider and recovery identity. |
| Client identities and deployment credentials | Inventory the actual authenticators on each protected path, including mutual TLS client certificates, service-account or workload identity signatures, certificate issuers, recovery credentials and external identity providers. Verify their configured algorithms and issuer rotation separately from the server certificate. |
| Durable proofs and enrollment | Enroll ML-DSA verifiers before enforcing the new minimum for fresh proofs. Test that activation survives restart, voter replacement and restore. Retain historical verification keys for pre-migration backups and prevent restored historical metadata from authorizing fresh classical proofs. |
| Customer-encrypted SQL values | Inventory passphrase strength and any external key distribution independently of table encryption and TLS. The supported `pgp_sym_*` functions produce passphrase-based OpenPGP for PostgreSQL compatibility. They neither enroll a recipient KEM key nor select the database's encryption policy. |

#### Independent post-quantum algorithms

The deployed hybrid TLS profile uses ECDHE and ML-KEM. ML-KEM and
ML-DSA both use module lattices. A deployment that needs coverage
against a future weakness in that construction needs an additional
algorithm with different assumptions. Keep the existing IETF TLS
profiles for interoperability. Start qualification at the offline backup
and checkpoint boundary, where Antfly controls the writer and recovery
reader and can sign once per manifest.
[IETF hybrid TLS groups](https://www.rfc-editor.org/rfc/rfc10024.html) · [NIST ML-KEM](https://csrc.nist.gov/pubs/fips/203/final) · [NIST ML-DSA](https://csrc.nist.gov/pubs/fips/204/final) · [Soghoian's analysis](https://soghoian.net/blog/internet-needs-new-locks/)

The UK NCSC assessed the recent lattice research as theoretical work
that poses no practical threat to deployed ML-KEM and ML-DSA. Continue
the current migration and qualify algorithm diversity for long-lived
archives. During qualification, rehearse withdrawing a suite from new
writes and switching to its successor. Verify that an older binary,
restored configuration or unavailable successor key cannot resume
writes with the withdrawn suite. Exercise reads of retained archives
under an explicit historical recovery policy.
[NCSC research assessment](https://www.ncsc.gov.uk/news/ncsc-statement-on-recent-post-quantum-cryptography-research) · [NCSC cryptographic agility guidance](https://www.ncsc.gov.uk/blogs/cryptographic-agility-part-of-your-pqc-migration)

Prioritize repositories by how long their contents need to remain private
and which recovery paths rely on public-key cryptography. Keep symmetric
key wrapping for repositories whose recovery operators can securely share
a keyring or use the destination KMS. Start independent signature
qualification there with stateless SLH-DSA on the manifest. Evaluate
FrodoKEM first for deployments that need to hand an archive to a recipient
without a shared keyring or KMS. Record the policy and suite required by
each repository separately from its TLS policy.

| Boundary | Candidate and rollout |
| --- | --- |
| Offline backup or checkpoint manifest signatures | Native repository backup and cold restore have been tested with independent ML-DSA-87 and stateless SLH-DSA-SHA2-256s keys. Recovery requires both signatures over the same manifest, signed once per archive. Extend qualification to the remaining checkpoint paths and benchmark signature creation, verification and full recovery on each supported platform. On OpenSSL 3.5.9 the SHA2-256s and SHA2-256f signatures were 29,792 and 49,856 bytes, respectively. Both verified the original test manifest and rejected an altered one. [NIST SLH-DSA](https://csrc.nist.gov/pubs/fips/205/final) |
| Public-key delivery of archive keys | Local keyrings and direct symmetric KMS wrapping already cover many recovery deployments. If Antfly adds public-key recipients, evaluate standard FrodoKEM for long-lived recipients because it uses unstructured learning with errors. Track HQC as the code-based KEM NIST selected for standardization. Settle the external format, library and recovery tooling before enabling either in an archive. [ISO FrodoKEM amendment](https://www.iso.org/standard/86890.html) · [NIST HQC selection](https://csrc.nist.gov/news/2025/hqc-announced-as-a-4th-round-selection) |

Use published standards, independent cryptanalysis and measured recovery
behavior to select an Antfly default. Record the approval basis for each
suite and its intended confidentiality lifetime. Track jurisdiction- or
customer-specific approved lists as deployment policy. Prefer stateless
signatures for the signed artifacts Antfly may create after cloning or
restoring a signer. Adding an independent signature protects authenticity
only when the recovery policy requires both signatures. Confidentiality
depends separately on how recovery recipients unlock the archive key.
[Soghoian's analysis](https://soghoian.net/blog/internet-needs-new-locks/) · [NIST SLH-DSA](https://csrc.nist.gov/pubs/fips/205/final)

Before recommending a new archive suite, record its security assumptions,
standard and parameter set, independent public analyses, and the exact
provider builds that write and recover it. Qualify the emitted format with
an independent implementation. For manifests, demonstrate that recovery
rejects an invalid signature from either family. For a recipient profile
that requires both KEMs, demonstrate that recovery fails with either
recipient key missing and succeeds after a cold restore using both.
Record signature and envelope sizes, writer and recovery times, and the
time needed to withdraw a suite and produce a recoverable successor.
[Soghoian's analysis](https://soghoian.net/blog/internet-needs-new-locks/) · [NCSC cryptographic agility guidance](https://www.ncsc.gov.uk/blogs/cryptographic-agility-part-of-your-pqc-migration)

Antfly implements the ML-KEM and ML-DSA profiles described here and
supports offline SLH-DSA verification of recovery software. Native
repository backup and cold restore have been tested with both manifest
signatures required, including recovery across verifier rotation.
FrodoKEM and HQC recipient wraps remain candidates. For any new archive
format, authenticate the suite and key generation along with the canonical
manifest. Bound signature and encapsulation sizes before allocation,
and reject an unsupported or missing required component. An archive
with two independently usable recipient wraps exposes its data key if either
wrap is compromised. For a policy designed to retain confidentiality
when one component fails, use a reviewed standardized combiner and
require both encapsulated secrets. For a signature policy with that
goal, require both signatures over the same bound content. Exercise
decoder upgrades, minimum-algorithm persistence across restore, and
recovery with historical keys after signer or recipient rotation.

For the first independent-signature profile, use separately controlled
SLH-DSA and ML-DSA keys to sign the same versioned manifest. Bind the
deployment or repository identity, the policy generation, both signer
identities, and the authenticated artifact inventory. Configure recovery
with an independently trusted minimum policy so a retained, older
manifest cannot lower the requirement for newly produced backups. A
valid historical signature remains usable only for archives explicitly
covered by the historical policy. Use a stateless signer so restoring or
cloning the signer does not require recovering a monotonic signing counter.
Keep signer enrollment and the recovery minimum under independent
authorization. A signer credential must never authorize replacing both
trust roots or lowering the required signature policy.

Qualify that independence with the actual deployed identities. Verify
that each signer credential can invoke only its own endpoint and that
neither signer can replace the recovery host's trusted policy. Disable
each signer in turn and verify that a fresh backup cannot publish a ref
without its signature. Restore a previously completed backup with the
signers offline using its retained verifier policy and independently
provisioned data keys. This keeps recovery possible when a signing
service is unavailable.

The packaged signer test runs these outage checks through both the data
and metadata backup coordinators. It verifies that each failed backup
leaves no ref, the successful ref stays unchanged, and the restored row
matches the original after both signer processes have stopped.
With both signers offline, corrupting either signature independently left
the signature set structurally valid and caused restore admission to
reject the request before creating a job. Repairing the signature set
allowed a restore to the same destination with the same idempotency key.
Both coordinator cases passed in 97.28 seconds on the macOS arm64 package
with SHA-256 prefix `20d6d198278e`, using OpenSSL 3.5.9.
[Hosted signer test](e2e/antfly/test_hosted_backup_signers.py)

The stripped macOS arm64 Debug CLI `fe7d33b1ec79` passed the hosted
metadata drill with distinct row values before and after key rotation.
With both signers offline and the writer pinned to generation
2, the generation 2 verifier rejected the generation 1 archive before
job creation. The test explicitly configured the original generation 1
verifier for recovery and repeated the same request. It did not lower the
writer generation. After the repository was moved out of reach and all
metadata and data voters restarted, each of the three data API endpoints
returned the expected revision for each of three destinations. A new write
to the historical restore survived another cold data-voter restart while
the repository remained detached. The source and the first restore kept
their distinct values. These checks exercise routed API reads. They do not prove a local read on each
replica. The separate signed cold-worker case passed with a retained
verifier for an already admitted job under a newer active policy.

Run these checks from `zig/` with the packaged CLI, OpenSSL 3.5 or later
and its matching shared library. Set `ANTFLY_PQ_OPENSSL` to the executable
and `ANTFLY_PQ_OPENSSL_LIBRARY` to the absolute libcrypto path. Require
all five cases to pass without skips.

```sh
ANTFLY_BIN="$PWD/zig-out/bin/antfly" uv run --project e2e/antfly --extra lake \
  pytest -q -rs \
  e2e/antfly/test_backup_inspection.py::test_offline_repository_manifest_signatures \
  e2e/antfly/test_hosted_backup_signers.py::test_hosted_native_backup_round_trips_with_two_signatures \
  e2e/antfly/test_managed_enrollment.py::test_native_encrypted_document_lifecycle
```

The native lifecycle test exercises the Zig CLI on every run. To include the
other SDKs, build the TypeScript package and Rust replay example, then install
the Python SDK in its project environment. With the same OpenSSL settings and
Go and Node on PATH, run the signed case from `zig/`.

```sh
(cd ../ts && node scripts/run-pinned-toolchain.mjs pnpm --filter @antfly/sdk build)
(cd ../rs && cargo build --locked -j1 -p antfly-sdk --example restore_replay)
uv sync --project ../py/packages/sdk
ANTFLY_RESTORE_SDK_REPLAY=1 ANTFLY_BIN="$PWD/zig-out/bin/antfly" \
  uv run --project e2e/antfly --extra lake pytest -q -rs \
  'e2e/antfly/test_managed_enrollment.py::test_native_encrypted_document_lifecycle[signed-cold-worker]'
```

Require a pass without skips. With the mutable repository reference removed,
the Zig CLI and Go, Python, TypeScript and Rust clients must all recover
the same completed job and destination policy using the original idempotency
key. Reintroducing the original lease simulates a repository that missed the
worker's final release. The same key with a different policy must return HTTP
409 and leave that lease intact. The matching replay must release it.
The signed cold-worker case passed in 106.53 seconds with the stripped macOS
arm64 Debug CLI `b517a76adc92adde` and all four SDKs. This exercises local
builds. Released packages need separate qualification.

#### Local distribution package drill

From the repository root, use the matching OpenSSL paths above and an
already built CLI. Install the pinned TypeScript workspace dependencies
and warm the Go SDK module cache first. The Go build isolates module
resolution from `go.work` and keeps the proxy disabled.

```sh
PYTHONPATH=scripts uv run --project zig/e2e/antfly --extra lake \
  python -m recovery.sdk_packages \
  --binary zig/zig-out/bin/antfly \
  --openssl-library "$ANTFLY_PQ_OPENSSL_LIBRARY" \
  > zig/zig-out/sdk-packaged.json
```

The [runner](../scripts/recovery/sdk_packages.py) packages the Go module
as a local pre-release ZIP, installs the wheel in an isolated Python
environment, imports the installed npm tarball through both ESM and
CommonJS, and builds the replay example from Cargo's unpacked crate.
The CLI and all five SDK entry points each create a distinct portable
backup of the encrypted document table. The CLI authenticates each
catalog and shard with its respective keyring. The signed cold-worker
test restores the Go module's archive. Every client must observe the
original job, backup ID, idempotency key, manifest digest, verifier policy
generation and destination policy while the mutable backup ref is absent.
After the source table is dropped and its name reused for a different
row, each client submits a fresh restore of its own archive. Each job
must use a distinct destination and key policy, the rotated verifier
generation and the digest of its own manifest. The drill checks the
original row and version, waits for lease release, stops all three data
voters and scans each destination replica for plaintext markers. It then
restarts the voters and reads each restored row and version again.

The report includes the package and executable digests. A skipped test
or a missing, duplicate or unexpected client for any operation fails the run.
Temporary installs live under `zig/zig-out` and are removed after the run.
The local macOS run on 2026-12-20 passed backup, replay and fresh
admission for all six clients. All 18 destination replica directories
passed the marker scan and all six destinations returned the original
row and version after restart. Metadata logs included transient read
timeouts during recovery. The scenario took 214.54 seconds including
cluster setup and teardown, excluding packaging. This drill does not
publish packages or verify registry downloads.

The stripped macOS arm64 Debug CLI `1e69d79bbc33` passed both coordinator
cases with [single-generation staging](../docs/reference/backup-preflight.md#stage-a-signed-native-restore)
and fresh clusters of three metadata and three data voters. In the data
case the source elected a new data leader before publication. The
metadata case selected the AES-256-GCM generation with distinct catalog
and shard wrapping keys. Each drill stopped the source cluster and both
signers before the new cluster started. Recovery used the public verifier,
the selected repository generation, its archive keys and a new destination
primary key. Removing the completion seal returned HTTP 404 without
creating a job. Reinstating it allowed the same request to commit.

After detaching the repository and replacing the mounted recovery
keyring with an unrelated one, each destination recovered the expected
revision through cold metadata and data restarts. A subsequent write
survived another cold data restart. These local drills used test keyrings.
They do not attest cloud identities or the recoverability of other
generations. Staging reports only the verified copy. A fleet receipt
requires a restore, cold reopen and data verification.

[Native recovery evidence](../docs/reference/backup-preflight.md#record-native-recovery-evidence)
binds the original inventory and staged generation to the restore job's
admitted manifest digest, verifier generation and destination policy.
The local fleet verifier checks the document digest and version across
a complete voter restart and retains the controller's observation time.
Fleet reconciliation replays the pinned native observations against
each independent audit, including the backup ID, verifier generation,
object count and time bounds on the server job.
Both coordinator tests required complete manifest and blob coverage and
native key descriptors on an independent retention copy. The data
coordinator retained one generation. The metadata coordinator retained
two signed generations across a catalog and shard wrapping key rotation.
The original generation still required the retiring shard key.
Each generation recovered on a fresh cluster with only its audited
wrapping keys. The version 3 archive-only retirement CLI reconciled
both cold reads and emitted a dependency manifest linking each restore
to its controller report. It returned exit 1 and identified only the
original generation as a dependency of the old shard key.
This establishes coverage of the retained copy only. The writer's
repository needs its own inventory, audit and recovery evidence. Fleet
plans must pin every native root and reconcile every manifest and blob.
The controller must attest isolation and protect the plan and evidence.

Qualify routine rotation and signer compromise separately. Before
re-signing a retained archive after compromise, verify its exact
manifest and artifact digests against evidence independent of the
compromised signer, such as a surviving required signature or a pinned
pre-compromise inventory. Keep archives with no surviving evidence
outside the automatic recovery path. Test that a forged historical
manifest cannot become trusted by being signed under a successor key.

The repository implementation can enforce a locally supplied manifest
policy on ref publication, snapshot resolution and incremental-base
reuse. The detached v1 signature set contains one ML-DSA-87 signature
and one SLH-DSA-SHA2-256s signature. Both sign the same fixed statement
with the context `antfly-backup-manifest-v1`. The ML-DSA verifier shares
key and signature decoding with store-root proofs. It takes the key from
the repository policy. A source-apply proof over identical bytes cannot
replace the manifest signature, even with the same public key.
The statement binds the
repository ID, the exact enrolled policy generation, SHA-256
fingerprints of both raw public keys and the SHA-512 digest of the
canonical manifest bytes. The manifest commits to the complete
inventory, so signature verification runs once per manifest. The
SLH-DSA verifier can use OpenSSL 3.5 or later from an absolute library
path in the recovery host's trusted configuration. Local repository
garbage collection retains all signature generations while the exact
manifest is covered by a published ref or an active lease. Eligible
unreferenced signatures are swept under the repository epoch fence.
A signed repository pin records the manifest digest, repository ID,
policy generation and both verifier-key fingerprints. Reopening that
pin requires the same independently configured policy even if the ref
or the worker that admitted it is gone. Retain the enrolled policy
until jobs that depend on it have finished.
Remote non-collecting adapters retain their records.

Hosted native backup publishers can load independent signing endpoints
from the absolute path in `ANTFLY_NATIVE_BACKUP_MANIFEST_SIGNER_CONFIG`.
This host configuration is supplied independently of the repository.
It selects the verifier policy and a separate endpoint and bearer
credential file for each signer.

Set `ANTFLY_REQUIRE_NATIVE_BACKUP_MANIFEST_SIGNING=1` in the trusted
launch policy on every metadata and data backup coordinator. Keep this
setting separate from the signer configuration. If the signer configuration
is omitted at startup, the server can still serve other requests, but a
native backup returns `503` before collecting shard data or publishing
a ref. Use the same launch policy when replacing a coordinator.

To fence a restored signer configuration during rotation, set
`ANTFLY_NATIVE_BACKUP_MANIFEST_REQUIRED_POLICY` to the absolute path to
the [version 2 publication policy](#canonical-encrypted-formats) on each
coordinator. Provision this file
independently of the signer configuration. The setting requires signing
and binds fresh native backups to the exact repository ID, policy
generation and both verifier fingerprints. A coordinator with a stale
configuration serves ordinary reads and rejects a new backup before
contacting shard owners or either signer. During rotation, qualify the
successor signer configuration against the new required policy on every
backup coordinator. Withdraw repository write access from older
coordinators before activating the new policy. Recovery can continue
using an independently authorized historical policy for an existing
backup.

```json
{
  "version": 1,
  "policy_file": "/etc/antfly/backup-manifest-policy.json",
  "openssl_library": "/usr/lib/libcrypto.so.3",
  "mldsa": {
    "uri": "https://ml-signing.example/manifest/v1",
    "credential_file": "/run/secrets/mldsa-backup-token",
    "ca_file": "/etc/antfly/ml-signer-ca.pem"
  },
  "slhdsa": {
    "uri": "https://hash-signing.example/manifest/v1",
    "credential_file": "/run/secrets/slhdsa-backup-token",
    "ca_file": "/etc/antfly/hash-signer-ca.pem"
  }
}
```

Each endpoint receives a POST with the exact binary statement and the
`X-Antfly-Signature-Context` header. It authorizes the bearer credential
under its own policy, signs the statement with the enrolled key, and
returns its raw signature as `application/octet-stream`. Each connection
requires ML-KEM-1024 key establishment and ML-DSA-87 peer authentication.
An endpoint failure leaves the candidate unpublished. Signer keys stay
with their respective signing services. Repository publication reuses the
statement derived while writing the candidate manifest, so signing
requires no second manifest read from the repository.

A packaged six-process cluster test published a signed backup through
each of the data and metadata coordinators. Both OpenSSL signers
received the same statement over the required TLS profile, and the
packaged CLI verified each published signature set against the
independently provisioned policy.

For hosted recovery, set
`ANTFLY_NATIVE_RESTORE_MANIFEST_POLICY` and
`ANTFLY_NATIVE_RESTORE_MANIFEST_OPENSSL_LIBRARY` to absolute paths on
each process eligible to admit or resume native restore work. Enrollment
checks the verifier and keys at startup. Once metadata activates
decoder 319, signed restore jobs persist the exact recovery policy
generation and both key fingerprints with the manifest digest. The
worker pauses while the matching policy is unavailable and can resume
from its retained manifest after the mutable repository ref is removed.
Keep the matching policy available until its admitted jobs finish.
Starting with decoder 321, the first new signed restore admission
records a group-wide signature requirement in the same Raft transaction.
Fresh native restore jobs require manifest verification after that commit,
including after the verifier configuration is removed. Raft snapshots carry
the requirement, and voters that have recorded it reject snapshots that omit
it. Previously admitted restores continue under their original policy.
After upgrading a group that already used signed restores, admit a signed
restore on the new decoder before relying on the durable requirement. A
new recovery cluster seeded from metadata that predates that admission
cannot infer the later policy. Provision its trusted active verifier policy
independently before allowing restore traffic.

The macOS arm64 package with SHA-256 prefix `b68bd3438052` passed both
the hosted metadata restart and signed cold-worker drills. After the
active verifier was removed, an unsigned submission received the
signature-required response without a job ID or an additional lease.
The existing signed job resumed after its original verifier was
enrolled as a retained policy under a newer active generation.

When rotating the active recovery policy, set
`ANTFLY_NATIVE_RESTORE_RETAINED_MANIFEST_POLICIES` to an absolute path
for the trusted JSON file containing `version: 1` and `policy_files`, an
array of up to 32 absolute paths to prior policy files for that
repository. Each entry must use a distinct earlier generation. New
admissions use the active policy. A resumed job selects a retained
policy only by its exact stored repository, generation and key
fingerprints. Packaged tests restored signed backups published through
both the data and metadata coordinators. The cold-recovery drill on
the macOS arm64 package with SHA-256 prefix `a7c1b076ba6b` rejected
independently corrupted ML-DSA-87 and SLH-DSA signatures. It also
rejected a missing signature set. Each rejection left the restore
lease directory empty.
It kept an admitted destination unpublished after losing the mutable
ref and the exact admitted verifier. It restored the expected row
and version after that verifier was enrolled as a retained policy
under a newer active generation. The same packaged case held replay
after the encrypted destination mounted, cancelled with a data voter
offline, and verified that cleanup resumed after metadata and data
restarts. The cancelled destination stayed unpublished. Its replica
directories drained, and a fresh restore reused the name with a new
table identity. [Packaged recovery case](e2e/antfly/test_managed_enrollment.py)

For offline qualification, provision a policy JSON file through a
trusted channel independent of the repository. Set `version` to 1,
`repository_id` to the stable 32-byte ID in lowercase hexadecimal,
and `generation` to the approved positive integer. Set
`mldsa_public_key` and `slhdsa_public_key` to the lowercase hexadecimal
raw public keys, 2,592 bytes and 64 bytes respectively. Provision the
expected SHA-256 digest of the exact canonical manifest through the
same trusted channel. The signer and recovery hosts should read
manifest and signature files from the backup source while taking the
policy and digest from this independent record.

```sh
antfly backup manifest-statement --manifest manifest.json \
  --policy "$TRUSTED_POLICY" --manifest-sha256 "$TRUSTED_MANIFEST_SHA256" \
  --out manifest.statement
```

Each signer signs the statement with its enrolled key on its own
signing host. Run this command separately for each signer.

```sh
"$OPENSSL" pkeyutl -sign -rawin -inkey "$SIGNER_KEY" \
  -in manifest.statement -out "$DETACHED_SIGNATURE" \
  -pkeyopt context-string:antfly-backup-manifest-v1
```

Verify both signatures and optionally produce the detached signature
set. To verify a previously assembled set, pass `--signature-set
manifest.sigset` in place of the two signature arguments. To install
the signatures directly in a local repository, use
`--install-repository DIR` in place of `--out`. The repository must
already publish that exact manifest under its backup ID. Installation
checks the completion seal and verifies both signatures before
writing the immutable signature set. The restore reader must also
verify the actual archive objects against the signed inventory. The
macOS packaged CLI passed the offline signing, verification and local
installation workflow with OpenSSL 3.5. The test covers missing signatures,
signature tampering, a changed verifier generation and a missing
completion seal.

```sh
antfly backup verify-manifest --manifest manifest.json \
  --policy "$TRUSTED_POLICY" --manifest-sha256 "$TRUSTED_MANIFEST_SHA256" \
  --openssl-library "$TRUSTED_LIBCRYPTO" --mldsa-signature manifest.mldsa \
  --slhdsa-signature manifest.slhdsa --out manifest.sigset
```

The offline CLI test rotated both signers from policy generation 42 to
43 for one unchanged manifest. Each installed signature set verified
under its own policy after rotation. Mixing signatures across generations
failed before installation and left the historical set intact. Substituting
the repository ID, generation, or either trusted public key also failed.
This verifies historical manifest authentication only.

Run a recovery drill from a fresh destination using the packaged recovery
reader and independently provisioned trust roots. Restore a valid backup,
then repeat with each signature removed, each key substituted, and a
modified manifest or artifact. Confirm every invalid case fails before
the restored state is published. Repeat across signer rotation using a
retained archive and record manifest size, sign and verify cost, and
end-to-end restore time. The standalone OpenSSL check above qualifies
the primitive only. A release claim requires the full writer and
recovery drill.

For recipient encryption, treat FrodoKEM as a diversification candidate
within lattice cryptography and HQC as the candidate from a separate
family. Qualify the standard salted FrodoKEM variant for long-lived
recipient keys that wrap more than one archive. Include repeated
encapsulation to the same key, tampered envelopes, and cold recovery
before and after recipient rotation in the drill. Keep algorithm negotiation at
connection and key-envelope boundaries so these evaluations carry no
per-page or per-row public-key cost. [FrodoKEM security considerations draft](https://datatracker.ietf.org/doc/html/draft-irtf-cfrg-frodokem-security-considerations-00#section-4.1) · [NIST HQC selection](https://www.nist.gov/news-events/news/2025/03/nist-selects-hqc-fifth-algorithm-post-quantum-encryption)

Inventory retained archives by wrapping suite and key generation, and
record which copies of each archive can be replaced. For routine suite
migration, publish and cold-restore a successor envelope before
retiring the old recipient. If an old wrap may already expose its data
key, re-encrypt retained data with a fresh key. Copies already captured
with the old wrap remain exposed. Qualify both cases and include
immutable copies and their retention windows in the retirement record.

For backups distributed outside the original repository, include the
archive identifier, recipient key identifier, confidentiality deadline
and last confirmed copy status in the inventory. The retirement drill
must account for each copy as verified replacement, confirmed
destruction or possible exposure until its confidentiality deadline.
Keep confirmed destructions in the audit inventory and record independently
verified provider receipts. A retention deadline alone supplies no evidence
that an immutable copy was removed. [Retention evidence](../docs/reference/backup-preflight.md#check-a-retention-inventory-before-retiring-a-wrapping-key)
Require the recovery policy to reject a withdrawn envelope for current
recovery even if its original signatures still verify. Exercise this
with a valid older envelope for the same archive and a trusted policy
provisioned independently of the replacement archive.

Use stateless signers for the offline manifest profile. A replicated or
restored signer can reuse the signing state required by LMS or XMSS
unless that state is protected independently of the database lifecycle.
[Soghoian's analysis](https://soghoian.net/blog/internet-needs-new-locks/)

#### Recovery software trust

The recovery executable handles plaintext keys and can bypass archive
verification if it is compromised. The offline release verifier can
require a detached SLH-DSA-SHA2-256s signature over the exact release
ledger bytes. Use a dedicated release signing key and provision its DER
public key, the allowed release tag and commit, and the ledger digest
independently of the recovery media. The ledger binds the release
identity and artifact digests. [Antfly release workflow](../.github/workflows/antfly-release.yml) · [NIST SLH-DSA](https://csrc.nist.gov/pubs/fips/205/final) · [RFC 9909 public keys](https://www.rfc-editor.org/rfc/rfc9909.html)

After checking build provenance, sign the assembled ledger with OpenSSL
3.5 or later on the separate signing host. Export the public key as a DER
SubjectPublicKeyInfo with `openssl pkey -pubout -outform DER`.

```sh
"$OPENSSL" pkeyutl -sign -rawin -inkey "$RELEASE_SIGNING_KEY" \
  -in artifacts.json -out artifacts.json.slh-dsa \
  -pkeyopt context-string:antfly-release-ledger-v1
```

Before giving the recovery executable any credentials, verify the
selected release on the recovery host. Keep the detached signature
outside the payload directory so it is not counted as a release artifact.

```sh
python3 scripts/release/verify_release_ledger.py \
  --ledger artifacts.json --payload-dir "$VERIFIED_PAYLOAD_DIR" \
  --tag "$APPROVED_TAG" --commit "$APPROVED_COMMIT" \
  --ledger-sha256 "$APPROVED_LEDGER_SHA256" \
  --slh-dsa-public-key "$TRUSTED_RELEASE_VERIFIER_DER" \
  --slh-dsa-signature artifacts.json.slh-dsa --openssl "$OPENSSL"
```

The signature check also applies when verifying a complete named scope
such as `--scope runtime`. The offline verifier checks the pinned
release before recovery. Automated release signing, container image
enforcement, and operational signer rotation still require qualification.

#### Deployment qualification

On macOS arm64, the stripped Debug CLI `6901ef2d7462` passed 30 of
31 server cases in the expanded local runner. The data-only Raft write
that had returned `Unavailable` on the earlier build passed unchanged.
The cause of that transient failure is still unconfirmed. Rolling
QuePaxa passed after the store status worker began deferring an
interrupted TLS read without advancing its acknowledgment. The focused
runtime test checks the delay and propagation of TLS alert and record
authentication errors.

The cold QuePaxa case timed out on a public read after successive
listener changes. The drill now verifies local application on every
voter and exact public reads on every route after each recovery before
injecting the next outage. The focused cold rerun passed in 67.37 s.
The runner stopped before the embedded phase on the failed server run.
The separate KMS evidence below does not establish a combined pass on
this CLI. Recheck the complete matrix at the next release checkpoint.

The [combined local runner](e2e/antfly/README.md#packaged-transport-and-recovery-qualification)
passed all 40 cases on macOS arm64 with CLI `341c4bc308bb`, stripped
ReleaseFast embedded library `0998d7700acd`, released v0.3.10 writer
`158465942293`, TLS fixture `ee9e918cb241` and libcrypto `e33ec992b3bb`
(SHA-256 prefixes). The run used both `--embedded-library` and
`--openssl-library`. All 31 server cases and nine embedded cases passed
without skips. The embedded checks include independent recovery identities,
truncated directory restore, directory rewrap, four interrupted managed
file rotations and field grant revocation. Public reads and revoked grants
made zero field KMS requests after cold reopen. The successor-only file
keyring opened the live generation and could neither verify nor reclaim
the retained predecessor. The original key remains necessary for that copy.

A separate run of the expanded ten-case local KMS suite passed with
embedded library `44a03ea9551f`, the same CLI and TLS fixture. Both
document fields and relational binary columns survived rewrap and cold
reopen after revocation. The relational test rejected an old SQL grant,
read the public column with a renewed grant without a KMS request, and
recovered the private bytes with the replacement key alone. This run
covered the embedded matrix only. Deployed routes require separate evidence.

The expanded twelve-case embedded matrix passed separately with
`d18af15902d4`. Two cases migrated 4,096 plaintext Lite rows with
distinct grants for two nested fields. The fixture removed the plaintext
source before recovery and resumed on either side of the file rename.
Rejected field KMS connections and denial of either key left the pending
file digest and job unchanged. The recovery identity published the
verified copy using three or fewer decrypt requests. After cold reopen,
the test checked partial and full disclosure at the first, middle and
last keys. This synthetic source uses the current SDK.

The same library passed all fourteen embedded cases after adding two
digest-pinned v0.3.10 exports. The document case resumed from staging
and the relational case resumed after rename. The latter checked the
1,025-row receipt, retained index grant and SQL projection, redaction
and exact binary values at rows 0, 255, 256 and 1,024. Each portable
import used an extra file key for private staging. The checks bound
migration and job inspection to eleven KMS requests per portable export
and ten per direct Lite input. File inventory is measured separately.
Hosted KMS and rolling upgrades require independent evidence.

These are loopback results with a synthetic KMS. A hosted deployment needs
separate evidence for its service identities, intermediaries and retained
copies. The pinned released writer covers plaintext lake upgrades.

The extended local run passed all 32 cases on macOS arm64 with stripped
Debug CLI `24e714692540`, released v0.3.10 writer `158465942293`,
HAProxy 3.5.0 and OpenSSL 3.5.9. Supplying `--openssl-library` pinned
libcrypto `e33ec992b3bb` and added cold restores of dual-signed native
data and metadata backups. The runner verified 31 server cases and one
isolated embedded case. The HTTP and pgwire relay checks required fresh
handshake evidence on both sides of the proxy through process replacement.
These results cover local fixtures. Hosted endpoints, identities and
intermediate TLS termination points still need separate qualification.

The [managed checkpoint cases](e2e/antfly/README.md#packaged-transport-and-recovery-qualification)
passed together in 1,016 seconds on macOS arm64 with stripped Debug CLI
`df8b4530ac28`. Each case wrote 4,160 rows to cross the compaction threshold,
transferred a checkpoint to a lagging voter and cold restarted the data
voters. Both used AES-256-GCM managed files and strict hybrid TLS on the
internal routes through local HAProxy. The relational case checked reads
and receipt retries on fresh pgwire sessions. The document case observed
successful point reads and grant confirmations on the TLS proxy. Two
coordinators with different roles returned only the authorized leaves
for the same projection after restart. Revoking each grant denied the
next projected read. These checks cover internal loopback traffic.
The test clients used local HTTP and pgwire connections.

The [packaged qualification runner](e2e/antfly/README.md#packaged-transport-and-recovery-qualification)
checked all 30 required local cases in one run on macOS arm64. The
candidate was stripped Debug CLI `56f5d3de6c19`. The plaintext lake
writer was the released v0.3.10 executable `158465942293`. The runner
verified its full pinned digest, ran 29 server cases and one isolated
KMS archive restore, and checked executable generations before reporting.
The eight lake recovery cases included both plaintext writers and cold
restarts with Raft and QuePaxa. The report covers local fixtures only.

Stripped Debug CLI `56f5d3de6c19` passed the [15-case local transport
suite](e2e/antfly/README.md#combined-local-transport-qualification) in
343.49 seconds on macOS arm64 with HAProxy 3.5.0 and OpenSSL 3.5.9.
The run included local MinIO restore and both HTTPS and strict hybrid
lake KMS unwrap. Six additional cache rotation cases passed across
encrypted cache, Raft and QuePaxa in 144.91 seconds. The same CLI
passed the packaged KMS archive cold restore with a fresh test CA.
These runs used local identities and did not contact hosted endpoints.

Stripped Debug CLI `e442ffc4a7cb` passed all 14 local transport cases
on macOS arm64 in 360 seconds with HAProxy 3.5.0 and OpenSSL 3.5.9.
They cover HTTP and pgwire ingress and relay, metadata and data Raft,
cold and rolling QuePaxa peers, standby replication and the lake KMS
fixture. These checks use disposable loopback endpoints. Hosted proxies,
cloud KMS and deployed client connections still need independent evidence.

The metadata checkpoint drill previously observed a successful upload
followed by `CatalogProjectionRevisionRegressed` on the lagging voter.
An independent regression test reproduced divergent revisions when
replicas batched the same commands differently. The apply store now
records the log index of each catalog-changing command, so an unrelated
trailing command cannot advance the revision. The reader still rejects
regression within one incarnation. The checkpoint case also passed an
independent rerun in 31 seconds. This change does not rewrite existing
snapshots. The [released upgrade drills](#managed-directory-primaries)
exercise binary replacement separately from this strict TLS checkpoint.

The stripped macOS arm64 server with SHA-256 prefix `bc184f3f6b8d`
passed eight loopback TLS tests in 96.48 seconds with HAProxy 3.2.28,
OpenSSL 3.5.9 and PostgreSQL 18.7. The suite exercised HTTPS and pgwire
ingress with three certificate and key-exchange combinations, strict
TLS on metadata and data Raft, and standby WAL replication with a
private CA. The strict standby test verified ML-DSA-87 issuer rollover.
[Ingress and Raft tests](e2e/antfly/test_post_quantum_ingress.py) ·
[Standby TLS test](e2e/antfly/test_standby.py)

Use the native S3 and KMS policies to require ML-KEM on backup traffic.
The stripped macOS arm64 CLI `3441d63ba31b` staged an AES-256-GCM
portable archive through an S3 proxy using `require_mlkem1024_mldsa87`
with a private ML-DSA-87 CA. The proxy recorded SecP384r1MLKEM1024 for
the shard uploads and the recovery reads. The same certificate on a
P-384-only endpoint failed the handshake, and a plaintext endpoint was
rejected. Neither failure published a destination object or table. The
strict endpoint recovered all three shards and their rows survived a cold
restart of all data voters. The proxy terminated TLS on loopback and
forwarded to MinIO on encrypted APFS.
[S3 TLS qualification](e2e/antfly/README.md#objectstore-integration)

For Amazon S3, record CloudTrail data events for a backup and recovery
drill using a fresh object key and a small single-request upload. Verify
the `PutObject` and `GetObject` event IDs from the Antfly writer and
recovery principals with the deployment logs. This checks that both
requests used TLS 1.3 with an allowed hybrid group.
[Amazon S3 hybrid TLS](https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingEncryptionInTransit.PQ-TLS.html) · [CloudTrail data event logging](https://docs.aws.amazon.com/AmazonS3/latest/userguide/cloudtrail-logging.html)

```sh
python3 scripts/verify_aws_storage_encryption.py --region "$REGION" s3-tls \
  --cloudtrail-log "$WRITER_LOG" --cloudtrail-log "$RECOVERY_LOG" \
  --bucket "$BUCKET" --object-key "$BACKUP_KEY" --tls-policy require_hybrid \
  --writer-event-id "$PUT_EVENT_ID" --writer-principal "$WRITER_PRINCIPAL_ARN" \
  --recovery-event-id "$GET_EVENT_ID" --recovery-principal "$RECOVERY_PRINCIPAL_ARN"
```

For a multipart drill, use a fresh object key and the event ID of
`CompleteMultipartUpload` for `--writer-event-id`. Add
`--upload-id "$UPLOAD_ID" --part-count "$EXPECTED_PART_COUNT"` and pass
the data event logs covering the entire upload, including retries and
the recovery download. Use the upload ID from the completion request.
Derive the expected part count from the uploaded byte length and the
client's part layout. For native uploads from a source larger than
64 MiB and up to 156 GiB, divide the archive byte length by 16 MiB and
round up. The verifier requires a successful event for every expected
part and the selected TLS group on every matching recorded upload
attempt, the completion request and the recovery read. It relies on
complete CloudTrail coverage of the drill. Retain the verified events
alongside the restore evidence. When qualifying a retained version,
pass `--recovery-version-id "$VERSION"` to verify that the CloudTrail
GetObject events explicitly requested that version, including range reads
and retries. Use a fresh key for every drill. The verifier also checks
failed attempts, multipart starts and completions, and parts from abandoned
uploads by the same principal. Only the selected upload ID contributes to
the expected part count. Take the version and
caller ARN from the pinned S3 recovery check for the deployed IAM role.
[Native S3 uploader](lib/objectstore/src/s3.zig) · [CloudTrail S3 data events](https://docs.aws.amazon.com/AmazonS3/latest/userguide/cloudtrail-logging-s3-info.html)

Set the native CLI policy separately for administration and SQL.
For native Raft and QuePaxa peer requests, including Raft snapshots,
managed cohorts, and QuePaxa catalog, agent, and data replicas, set
`ANTFLY_RAFT_TLS_KEY_EXCHANGE=require_hybrid`. Use
`ANTFLY_STANDBY_TLS_KEY_EXCHANGE=require_hybrid` for the native standby's
upstream WAL fetches. Both settings also accept `require_mlkem1024` and
`require_mlkem1024_mldsa87`.
Configure HTTPS for the peer URLs, metadata orchestration URLs and replication
upstream. Terminate TLS at a trusted proxy with the required group. Data
servers register the Raft or QuePaxa peer proxy address with
`--raft-advertise-url`.
For managed table provisioning and point reads and writes, advertise the
data API's HTTPS proxy with `--api-advertise-url`.
Put metadata peer proxy addresses in `metadata.raft_urls` and metadata API
proxy addresses in `metadata.orchestration_urls`. Use those same API
addresses for any explicit data-server `--metadata-api` settings. On each
metadata node, use `--raft-host` and `--raft-port` to bind the private Raft
listener the proxy forwards to. For a private PKI, mount the PEM
trust bundle and set `ANTFLY_RAFT_TLS_CA_FILE` or
`ANTFLY_STANDBY_TLS_CA_FILE` to its absolute path in the corresponding
client process. Each setting replaces system trust roots for that
transport. The client still verifies the certificate against the
configured peer or upstream hostname. Test elections, snapshots and
standby catch-up through these addresses before enforcing the policy.
Keep each backend listener on its private network.

Run the six [peer TLS cases](e2e/antfly/test_post_quantum_ingress.py)
against a packaged server with the following command. Put HAProxy and
OpenSSL on PATH or set `ANTFLY_HAPROXY` and `ANTFLY_PQ_OPENSSL`.

```sh
PYTHONPATH=scripts zig/e2e/antfly/.venv/bin/python -m recovery.local_transport \
  --focus consensus-peer-tls --binary zig/zig-out/bin/antfly
```

The runner records the CLI, HAProxy and OpenSSL digests. Successful peer
requests used as evidence must report TLS 1.3, SecP384r1MLKEM1024 and
TLS_AES_256_GCM_SHA384. Raft checkpoint evidence must include an upload
to the lagging voter's own listener. For QuePaxa, observe initial topology
discovery on every control listener. After issuer rotation, verify catalog
version reads on the replacement listeners. Restarted nodes can reuse the
topology already on disk. The listener logs exclude query strings, headers
and bodies. The loopback backend uses HTTP, so qualify any deployed proxy
to server connection separately.

Stripped Debug CLI `fa8d91d9b557` passed all six cases in 328.03 seconds
on macOS arm64 with HAProxy 3.5.0 and the OpenSSL 3.5.9 CLI. The cold
QuePaxa case required the X25519MLKEM768 rejection check. The rolling
case observed successful requests on all nine replacement listeners
before removing the old issuer from the trust bundle.

The stripped macOS arm64 package `eece12805835` ran a six-process
QuePaxa cluster with an encrypted table primary and a private ML-DSA-87
CA. Catalog and data peer RPCs used HAProxy 3.2.28 with OpenSSL 3.5.9.
Switching either peer network to an X25519-only listener blocked the
operation before a peer RPC reached the backend. Restoring the
SecP384r1MLKEM1024 listener recovered catalog reads and data writes.
The drill read the subsequent committed write through all three data
voters. A separate run with the same stripped package co-located three
QuePaxa agent voters on the Raft metadata peer listeners. After the
assigned worker stopped, both surviving voters read the same durable
research job over the strict peer route. Offline verification authenticated
the three agent journal envelopes and the three projection envelopes.
All six stores had distinct identities and used the intended wrapping
key. Deployment qualification still includes every TLS termination hop.
[Peer TLS drills](e2e/antfly/test_post_quantum_ingress.py)

Stripped Debug CLI `d490dab58aff` passed cold and rolling QuePaxa
trust changes with HAProxy 3.2.13 and OpenSSL 3.5.9. The cold test
verified rejection of X25519MLKEM768 and, separately, an RSA-2048
leaf signed by the trusted ML-DSA-87 issuer under SecP384r1MLKEM1024.
The leaf passed standalone chain and hostname verification. The test
exercised all three metadata and three data routes and checked the
writes on every data voter after restart. This covers local proxies.

For a private CA rollover, distribute trust in both issuers before moving
the metadata, data and control listeners to new certificates. Confirm
traffic on all three routes before removing the old issuer. A data process
can exit with `TlsCertificateNotVerified` if it encounters a retired
control certificate. Restore a trusted listener before restarting it.

Stripped Debug CLI `8c8e279dbf18` exercised that sequence with six
QuePaxa processes and ML-DSA-87 certificates. After a full restart with
only the new issuer, restoring the previous certificates failed even
with the required hybrid key exchange. After listener recovery and data
process restart, all three data endpoints returned rows written before,
during and after the transition. The drill used a cold trust cutover.
Stripped Debug CLI `1f9fb185d8b9` repeated the nine-listener drill with
HAProxy 3.2.13 and OpenSSL 3.5.9.

That binary also passed a rolling trust change. Starting with only
the old issuer, the drill installed the two-issuer bundle one process
at a time on three metadata and three data voters. It then switched
each of nine independent listeners to the new issuer, required a
successful request on each replacement, and rolled all six voters
again with only the new issuer. Every voter restart required a committed
write while the voter was offline and local reads from all three data
stores after rejoin. After the retired-issuer rejection and recovery
checks, all three data voters served all 23 rows. This tests progress
with individual processes offline. It does not measure uninterrupted
service or qualify a hosted proxy configuration. Stripped Debug CLI
`25179adec5a0` repeated both cold and rolling drills.

The six-process qualification uses ML-KEM-1024 and ML-DSA-87 for metadata
and data Raft peers and data-to-metadata control calls. It checks that both
Raft networks reuse authenticated connections, rejects a classical-only data
listener, commits a write on the successor while the original data leader is
offline, and reads that value after the original voter rejoins. Managed Raft
batches pending ReadIndex probes for quorum confirmation and metadata read
retries back off when peers are slow. Each strict Raft sender owns its own
connection pool. The separate strict metadata test verifies concurrent routing
reads, leader election and a routing read after failover. It also pauses one
metadata voter across 1,650 mutations, waits for log compaction, and verifies
that a V1 snapshot upload over strict TLS lets the voter recover every
registration. A separate native managed data fixture exercises V2 live upload
and pinned bootstrap fetch over the same strict TLS profile. It verifies the
enrolled peer identities, reopens the recovered data under the recipient's own
keys, and publishes a prepared replica after the donor stops. Production data
Raft limits ordinary automatic log compaction to a stable single replica.
Raft checks the captured membership before starting a checkpoint and again
before publishing it. A learner joining during the build leaves the log
intact. Enrolled fixed cohorts use a separate paired-checkpoint path.
The six-process local compaction drill passed with the packaged executable
and a private ML-DSA-87 CA. It committed 4,160 protected documents, crossed
the 4,096-entry production threshold and received capability acknowledgments
from both remote voters over hybrid TLS. After a cold restart, the compacted
voter reached the checkpoint index in a new term and retained the encrypted
snapshot. Reads recovered both early and late writes, with private values
visible only after restoring the decryption role. A second six-process drill
restored one enrolled voter from a disk copy taken before compaction and
elected the compacted voter in a new term. The restored voter accepted the
signed checkpoint offer and fetched the paired snapshot over strict
post-quantum TLS. It durably applied 64 more log entries without changing
its selected checkpoint, then reopened that selection in a subsequent
term. A later cold restart exposed early reuse of Lite allocator pages
during a redo fold. Lite now preserves both recovery slots and the durable
redo boundary until the replacement checkpoint is published. The rebuilt
package passed the six-process document drill again. The receiving voter
advanced from index 4,162 to 4,226 and reopened at index 4,226 in a new Raft
term with the same checkpoint selection. Public and authorized decrypted
reads recovered the checkpoint and suffix records after restart.

The six-process relational drill also passed with strict TLS and
the packaged server. It crossed the 4,096-entry threshold with
protected binary values and tracked writes. Following checkpoint
transfer, the recipient durably applied 64 more entries and reopened
at index 4,274 in a new term with the same checkpoint selection.
Fresh pgwire sessions read protected values from before and after
the cut. The original SQL write receipts, including no-match
receipts, survived replay. Revoking the roles still blocked protected
reads and receipt access. The test checked the replica files for
cleartext copies of the protected value.

Both drills use the existing voter identity and keys. Admitting a replacement
with a new identity requires a cohort membership transition. The existing
enrollment binds the fixed roster to its table and proof authority. The
new-identity transition and its replay qualification remain open.
[Raft TLS tests](e2e/antfly/test_post_quantum_ingress.py) · [Managed snapshot tests](e2e/antfly/test_managed_raft_upgrade.py) · [Compaction and catch-up tests](e2e/antfly/test_managed_enrollment.py)

The stripped macOS arm64 native recovery driver at SHA-256 prefix
`46f0cf7f6b3c` passed its separate snapshot upload and bootstrap test in
1.86 seconds. The fixture required hybrid ML-KEM-1024 and an ML-DSA-87
server certificate. Both proxies recorded successful requests for the
snapshot upload and fetch routes.

For enrolled cohorts, a local trim must first publish a complete encrypted
checkpoint for the same applied term and index. The encrypted WAL checkpoint
then records the new boundary before removing the older log. Cold reopen
checks the artifact receipt, sealed application manifest, local donor
identity, fixed voter set, and Lite primary receipt. The selected owner
generation stays pinned by its original selection record across local trims.
The cohort compaction controller probes every remote voter before capture
and again immediately before publication. Each probe checks the current
enrolled root, voter set, leader term, paired checkpoint protocol and
possession of the shared transfer key. The leader checks its current and
durable term and fixed membership before committing the new WAL boundary.
When the completed apply position has advanced beyond the last batched WAL
watermark, the leader persists that position before capturing the matching
projection and Lite primary.

A separate six-process test provisions a managed document table with the
strict profile on both Raft and the internal metadata and data APIs. Each
data node accepts cohort attestation, file provisioning and authenticated
cohort traffic on its TLS proxies. The test exercises field access with
and without decryption grants, cold-starts all three data voters, and
verifies the same row version and revoked grant. After a new grant, it
recovers the original private value at that version. It checks all three
replica roots for the plaintext field value. Fixed cohorts use the signed
checkpoint offer and paired artifact flow for snapshot catch-up, with
ordinary Raft messages carrying the subsequent log entries.
[Managed enrollment tests](e2e/antfly/test_managed_enrollment.py)

On startup, a managed document or relational replica checks its Lite apply
receipt against the matching Raft WAL entry. If the apply projection has
reached that entry, recovery also verifies its redacted command digest at
the exact term and index, including the outcome of a conditional write.
A Lite receipt ahead of the projection is reconciled by Raft replay.
[Managed replica recovery](pkg/antfly/src/data/managed_replica.zig)

The Lite archive capture checks the expected receipt on the staged
encrypted image before publishing it. The relational test rejected a
stale receipt and reopened a valid archive after the source advanced.
The archive retained the private value, row version and tracked write
outcome at the captured position. It retains the source file enrollment.
[Protected Lite archive capture](pkg/antfly-embedded/src/storage/lite/protected_documents.zig)

The standby qualification exercises WAL fetch, replay and acknowledgment
over the ML-KEM-1024 hybrid group with both the hybrid-only and strict
ML-DSA-87 profiles. Both profiles reject classical key exchange and an
untrusted certificate. The strict profile also rejects a classical
server identity on a hybrid connection. For a standby CA rollover,
distribute a trust bundle containing the current and replacement
ML-DSA-87 issuers. Switch the upstream proxy to its new certificate and
reconnect the standby with the overlapping bundle. After the standby
applies WAL from the replacement endpoint, remove the old issuer from the
bundle and restart the standby. Verify that it rejects the old certificate,
accepts the replacement and can read data replicated before and after the
rollover. The native standby test exercises this sequence with the
packaged Antfly server, HAProxy and OpenSSL 3.5.9 on macOS. Run it with the
same proxy and OpenSSL binaries used for ingress qualification.
The integrated arm64 package with SHA-256 prefix `7abef20537fa` passed
the strict standby test, including CA rollover and rejection of the retired
issuer.

The stripped macOS arm64 package at SHA-256 prefix `a7123a4f1ca3`
also fenced the original primary after the strict issuer rollover and
promoted at the last acknowledged WAL cut. After the original primary
and the replacement proxy stopped, normal standby startup reopened the
same promotion and served every row from before and after the rollover.
A write rejected by the fenced primary was absent after recovery. The
two TLS profiles and the empty-seed promotion regression passed in
16.06 seconds.

```sh
uv run --project zig/e2e/antfly pytest -q \
  zig/e2e/antfly/test_standby.py::test_standby_requires_hybrid_tls_with_private_ca
```

For public HTTPS and PostgreSQL, the
[HAProxy configuration](../devops/haproxy/antfly-pq.cfg) is an example
for a proxy on the same host as Antfly. Use a build linked to OpenSSL
3.5 or later with the selected hybrid group enabled. Both listeners
require TLS 1.3 with AES-256-GCM and default to `X25519MLKEM768`. Set
`ANTFLY_PQ_TLS_GROUP=SecP384r1MLKEM1024` to require the hybrid group with
ML-KEM-1024. The configuration accepts only these two values. Keep the
Antfly HTTP listener and `pgwire.bind_host` on `127.0.0.1` and point
the proxy's backend ports at those listeners. Enable Antfly
authentication and provision a certificate whose names cover both
public endpoints. Protect the PEM containing the certificate chain
and private key.

```sh
export ANTFLY_PQ_API_BIND=0.0.0.0:8443
export ANTFLY_PQ_PGWIRE_BIND=0.0.0.0:6432
export ANTFLY_PQ_API_BACKEND_PORT=8080
export ANTFLY_PQ_PGWIRE_BACKEND_PORT=5432
export ANTFLY_PQ_CERT_PEM=/run/secrets/antfly-ingress.pem
haproxy -c -f devops/haproxy/antfly-pq.cfg
haproxy -db -f devops/haproxy/antfly-pq.cfg
```

For a remote TLS terminator, the [strict relay](../devops/haproxy/antfly-pq-relay.cfg)
adds a second authenticated TLS connection. Keep the public binds and
certificate above. Set `ANTFLY_PQ_API_UPSTREAM` and `ANTFLY_PQ_PGWIRE_UPSTREAM`
to TLS host and port pairs. Set `ANTFLY_PQ_UPSTREAM_CA` to the upstream CA
file and `ANTFLY_PQ_UPSTREAM_NAME` to the shared upstream certificate DNS
name for SNI and hostname verification. Use separate trust roots and
ML-DSA-87 chains. Check the relay with `haproxy -c -f devops/haproxy/antfly-pq-relay.cfg`.
Both connections require TLS 1.3, AES-256-GCM, SecP384r1MLKEM1024 and
ML-DSA-87 handshake signatures. Verify certificate chains independently.
The final sidecar still forwards to Antfly over loopback in this topology.

The [relay test](e2e/antfly/test_post_quantum_ingress.py) ran the packaged
CLI and PostgreSQL 18 client through two local HAProxy 3.2.28 processes
with OpenSSL 3.5.9. Both TLS legs logged the expected group. Invalid
upstream names, untrusted roots, a weaker group and a classical leaf
failed.

A local rerun with CLI `5c23e3fa7ef8`, PostgreSQL 18, HAProxy 3.5.0
and OpenSSL 4.1.0 on the relay covered ten configurations on both
HTTP and pgwire. The client-facing issuer stayed fixed. Both sidecar
issuers worked during trust overlap. With only the successor trusted,
queries succeeded through the new leaf and failed through the original
leaf. The relay also rejected the wrong hostname, unrelated CA,
P-384 alone, X25519MLKEM768 and a classical leaf. Successful connections
logged TLS 1.3, SecP384r1MLKEM1024 and TLS_AES_256_GCM_SHA384 on
both hops. Each configuration
started fresh proxies on loopback.

A second local drill changed the client-facing issuer on the same API
and pgwire ports with HAProxy graceful reload while the upstream stayed
fixed. The CLI and psql accepted both leaves with overlapping trust.
Successor-only trust rejected the old leaf before reload and accepted
the new leaf afterward. Old-only trust rejected the new leaf. An open
pgwire session could still query over the draining relay after new
connections had switched. Once the session closed, the original relay
exited and both clients queried through the replacement again. Removing a CA from a new connection's trust
bundle does not end established sessions. Track session drain separately
before retiring an issuer. The drill requires fresh API and pgwire log
records from each process for every successful client pair. It checks the
group and cipher on both legs of the same connection and offers classical
and ML-KEM-768 controls to both the original and replacement listeners.
Deployed routes still need independent evidence.

The [local S3 test](e2e/antfly/test_local_s3_transport.py) uses
MinIO and the AWS CLI on PATH with disposable credentials. Point
`ANTFLY_S3_TEST_TLS_PROXY` to the built [Go fixture](e2e/fixtures/s3_tls_proxy/main.go).
The control endpoint and the proxy-to-MinIO connection use local HTTP.
Only the Antfly-to-proxy leg exercises strict TLS.

Stripped macOS arm64 package `5fbe0fb171ee` passed both the local S3
restore and the signed KMS archive recovery tests with three negative
controls. The first two proxies kept the ML-DSA-87 certificate and
offered only P-384 or X25519MLKEM768. The third kept SecP384r1MLKEM1024
and used an ECDSA P-384 leaf signed by the same ML-DSA-87 test CA.
Each control received a ClientHello and no application request. The
strict endpoints served the archive and key requests. The KMS test
requires the generated test identity to run the ECDSA control.

For deployment evidence run
`python3 -m scripts.recovery.transport PLAN.json EVIDENCE.json` from the
repository root with Python 3.11 or later. The [two-hop example](../scripts/test_transport.py)
shows the version 1 fields. Pin an independent inventory per deployment and
run, including each client, proxy, peer, storage and KMS connection in scope.
List terminating proxies in `proxies`. Give each hop its own endpoint,
channel and policy. Supply trusted observations with distinct connection
IDs and the oldest UTC timestamp across the handshake and negative controls.
All policies require peer verification and classical exchange rejection.
Both ML-KEM-1024 policies also require rejection of ML-KEM-768. The strict
signature policy additionally requires ML-DSA-87 chain and handshake
evidence and rejection of classical signatures. Optional rejection and
chain flags must be booleans. A hop that negotiated X25519MLKEM768
cannot also claim to have rejected it.

For a rolling upgrade, pin `client_build_sha256` and
`server_build_sha256` on each hop where the binary identity is known.
Use lowercase SHA-256 hex of the executable in the approved release.
The collector must independently identify the running build for that
connection. For a TLS proxy, pin the proxy as the server on its ingress
and the client on its upstream connection. Give concurrent versions
separate hop IDs. Each proxy build must have a complete path on the
same channel. The previous build’s upstream connection cannot qualify a
replacement’s ingress, even when both use the same endpoint. A proxy
with unpinned builds on both legs can qualify only the unpinned path.
A missing, different or unplanned digest fails the check. A side omitted
from both inputs has no build attestation in the receipt. The offline
verifier compares observations and cannot identify a running executable
by itself.

For per-replica qualification, pin `client_instance_id` and
`server_instance_id` in both the plan and the independent observations.
Use a printable identifier for a specific process incarnation, such as a
pod UID paired with a process start ID. A deployment label shared by
several replicas cannot distinguish them. Include the proxy's same
instance ID on its incoming server leg and outgoing client leg. A second
replica running the same binary cannot supply either missing leg. Within
the run, a named instance cannot attest two different builds, even across
channels. The receipt includes only instance IDs pinned and observed on
that hop. Omitting these fields leaves the replica identity unverified.

For the strict relay, set `cipher_suite` to `TLS_AES_256_GCM_SHA384`
on each plan hop and supply the corresponding observation on that hop.
The final two relay log fields record the frontend and backend ciphers,
respectively. The checker rejects a missing, mismatched or unplanned
cipher. Omitting the field on both sides leaves the record cipher
unqualified and the receipt omits it.

For a rotation drill, pin an `issuer_rotation` object on each affected
plan hop. Set `cutover_at` to the UTC time the old issuer was removed
(`YYYY-MM-DDTHH:MM:SSZ`), `active_spki_sha256` to the current issuer
key fingerprint and `retired_spki_sha256` to the complete nonempty list
of retired key fingerprints. Use lowercase hex SHA-256 of DER-encoded
SubjectPublicKeyInfo. In the corresponding observation, provide
`issuer_rotation.active_spki_sha256` from the accepted peer chain and
`issuer_rotation.rejected_spki_sha256` from independent rejection tests
against each retired issuer. Use otherwise valid chains for those tests.
The oldest observation must be at or after cutover. The checker rejects
missing, extra or duplicate keys and refuses to count the active issuer
as retired. Omitting rotation from both inputs qualifies only the TLS
policy. [Example rotation](../scripts/test_transport.py)

The offline check reads two regular files and emits a receipt with both
input digests on success. Keep both files unchanged through verification.
The CLI rechecks file identities and evidence age before issuing the
receipt. Each channel must connect every listed proxy to both an
originating client and a terminal server. A valid API path cannot
satisfy the same proxy's missing Pgwire path.
The operator must authenticate the collector and establish inventory
completeness. Local fixtures and a receipt alone cannot qualify a hosted
deployment.

Use libpq 17 or later built against a TLS library that supports the
required group. The proxy expects a direct TLS handshake with the
`postgresql` ALPN protocol. A verified connection uses
`psql 'host=sql.example.com port=6432 dbname=default user=admin
sslnegotiation=direct sslmode=verify-full sslrootcert=/path/to/ca.pem
gssencmode=disable'`. Supply the user's credential separately. For
ML-KEM-1024, point libpq's `OPENSSL_CONF` at a client configuration that
offers the selected group. OpenSSL defaults can omit this group even
when the build supports it.

```ini
config_diagnostics = 1
openssl_conf = openssl_init
[openssl_init]
ssl_conf = ssl_configuration
[ssl_configuration]
system_default = antfly_tls
[antfly_tls]
Groups = SecP384r1MLKEM1024
```

The HTTP listener advertises HTTP/1.1. The proxy decrypts traffic before
forwarding it over loopback. Deployments with a network hop to the
backend need cryptographic protection for that hop as well.
[HAProxy TLS configuration](https://docs.haproxy.org/3.2/configuration.html#5.1-curves) · [libpq connection parameters](https://www.postgresql.org/docs/17/libpq-connect.html) · [libpq OpenSSL configuration](https://www.postgresql.org/docs/18/libpq-ssl.html) · [OpenSSL TLS groups](https://docs.openssl.org/3.5/man3/SSL_CONF_cmd/)

The ingress qualification test connects to Antfly's HTTP and SQL
listeners through the proxy, verifies the certificate, runs a SQL
query, and requires a handshake failure from a classical-only client
on both ports. The ML-KEM-1024 case also checks rejection of clients
that offer only `X25519MLKEM768`. All three cases passed with the
packaged Antfly server and CLI on macOS, HAProxy 3.2.28, OpenSSL 3.5.9,
and PostgreSQL 18.7. The same test file exercises a three-voter metadata
Raft cluster. It checks that the peers reject an X25519-only listener,
then elect a leader and replace it after a failure over
SecP384r1MLKEM1024 with an ML-DSA-87 identity. Set `ANTFLY_HAPROXY`,
`ANTFLY_PQ_OPENSSL` and `ANTFLY_PSQL` to the respective binaries as needed.

The integrated macOS arm64 package with SHA-256 prefix `7abef20537fa`
passed strict ML-KEM-1024 and ML-DSA-87 qualification on HTTP and PostgreSQL
ingress, metadata Raft and a full data-and-metadata Raft cluster. The tests
used HAProxy 3.2.13 linked with OpenSSL 3.5.9 and PostgreSQL 18.7 `psql`.

```sh
uv run --project zig/e2e/antfly pytest -q \
  zig/e2e/antfly/test_post_quantum_ingress.py
```

The Go SDK requires TLS 1.3 with X25519MLKEM768 or SecP384r1MLKEM1024
for SDK-owned HTTPS connections. The generated database, admin and query
clients share this default with inference, request admission and tenant
failover. Callers providing a transport own its TLS policy. Explicit HTTP
URLs still use plaintext. Use `sdk.NewHybridTLSHTTPClient` to require
HTTPS for the initial request as well as redirects. Use
`sdk.NewMLKEM1024TLSHTTPClient` to require the latter group. This includes
both database and inference endpoints when the consolidated SDK shares
the transport. Qualification of each deployment includes its other
SDK runtimes, internal API links, and certificate chains. Record the
actual group on each endpoint and require a classical-only handshake
to fail before enabling the policy in production.
[Go SDK](../go/pkg/sdk/README.md#require-hybrid-post-quantum-tls) · [S3 TLS policy](../docs/reference/s3-storage.md#tls-key-exchange) · [CLI TLS policy](../docs/reference/cli-packaging.md#connecting-to-the-antfly-api) · [TLS hybrid groups](https://www.rfc-editor.org/rfc/rfc10024.html) · [NIST ML-KEM](https://csrc.nist.gov/pubs/fips/203/final)

Local Go tests check the offered groups on the wire with and without
admission. The tenant test switches between two trusted loopback origins,
one per hybrid group, and checks exact tenant results in both directions.
A third origin with a trusted certificate and only classical X25519
receives no HTTP request. Run these checks from `go/pkg/sdk` with
`go test -count=1 -run 'DefaultClientHello|TenantReaderHybridOrigins|HybridTLS|MLKEM1024' .`.
The deployed probe still needs two trusted origins and an isolated fixture.
[Deployment procedure](../docs/reference/auth.md#checking-deployed-search-endpoints)

To include the generated Go status client in the local HTTP and PostgreSQL
proxy and two-hop relay drills, build the Go probe and supply its path.
The ML-DSA cases set `GODEBUG=tlsauth=pq` only for the probe process.
Run from the repository root with the proxy and PostgreSQL tools above.

```sh
(cd go/pkg/sdk && GOWORK=off GOTOOLCHAIN=go1.27.5 go test -c -o ../../../zig/zig-out/bin/tls-ingress.test .)
ANTFLY_GO_TLS_PROBE="$PWD/zig/zig-out/bin/tls-ingress.test" \
PYTHONPATH=scripts zig/e2e/antfly/.venv/bin/python -m recovery.local_transport \
  --focus go-sdk-ingress --binary zig/zig-out/bin/antfly
```

The three ingress profiles and two-hop relay passed locally with Go 1.27.5,
HAProxy 3.5.0 linked to OpenSSL 4.1.0, the OpenSSL 3.5.9 command, and
Antfly packages `5b123026b9b2` and `01650b121fd0`. The probe checks the negotiated group,
TLS version, cipher and verified chain. Strict clients also require
ML-DSA-87. The relay test checks fresh connections during issuer overlap
and after withdrawal while an existing PostgreSQL session stays open.

Hybrid key establishment protects session confidentiality. For
post-quantum server authentication, supply a PEM with an ML-DSA-87 leaf
key and a chain issued and trusted under your post-quantum PKI. Use a
single server identity on the listener when clients must authenticate
with ML-DSA-87. The ingress qualification verifies an ML-DSA-87 server
certificate issued by a separate ML-DSA-87 CA with OpenSSL and libpq.
It also confirms both listeners reject clients that accept only a
classical handshake signature. Qualify certificate issuance, rotation
and trust for every deployed client.
With Go 1.27 or later, use
`sdk.NewMLKEM1024MLDSA87TLSHTTPClient` with your post-quantum trust roots
to require both ML-KEM-1024 key exchange and an ML-DSA-87 certificate
chain for that SDK client. Pass the same HTTP client to
`admin.NewStandbyClient` for the standby administration API. Tests on Go
1.27.4 verified database table listings and standby replication slot
listings over ML-DSA-87. Classical, mixed and ML-DSA-65 chains failed before
either API received a request. The Go SDK rollover test also verifies fresh
connections before and after replacing an ML-DSA-87 issuer. Enroll both
issuers during the transition. After the server switches certificates,
deploy a client with the replacement trust bundle and recycle connections
using the previous bundle. A fresh connection then rejects the retired
issuer before sending an API request. For affected OpenSSL 3.5
deployments, Go 1.27.5 and later also provide the process-wide
`GODEBUG=tlsauth=pq` interoperability option.
[Go SDK deployment notes](../go/pkg/sdk/README.md#require-hybrid-post-quantum-tls) · [Go SDK TLS tests](../go/pkg/sdk/tls_mldsa_test.go) · [Go TLS authentication policy](https://go.dev/doc/godebug#go-128)

Set `require_mlkem1024_mldsa87` in the native HTTP client's TLS policy
to require SecP384r1MLKEM1024 and ML-DSA-87 authentication on the same
TLS 1.3 connection. Install the directly issuing ML-DSA-87 CA in the
client's trust bundle. The server leaf must carry a subject alternative
name matching the endpoint. If it has key usage or extended key usage
restrictions, they must permit digital signatures and TLS server
authentication. The client accepts issuing CAs from its local trust
bundle. A server-supplied intermediate requires separate enrollment in
that bundle. For native CLI requests, set `ANTFLY_TLS_CA_FILE` to the
absolute path to the PEM bundle for a private issuing CA. The ingress
test exercises a native CLI SQL request with this profile and rejects
a classical server identity and a missing issuer. Qualify the policy
against each deployed endpoint.
[RFC 9881 certificate identifiers](https://www.rfc-editor.org/rfc/rfc9881.html) · [IETF ML-DSA TLS specification](https://datatracker.ietf.org/doc/draft-ietf-tls-mldsa/)

Store roots and SELinux use the same [ML-DSA-87 codec](pkg/antfly-embedded/src/common/mldsa87.zig)
with independent keys and protocol contexts. SELinux CREATE and relabel
approvals share the same signing and verification code. Metadata decoder 358 gates enrollment, rotation, withdrawal
and signed relabel commands. The catalog supplies the trusted 2,592-byte
verifier and the approval carries a 4,627-byte signature over a commitment
specific to the operation. A withdrawal keeps its epoch in the snapshot.
Installation rejects a missing or older authority record and a different
key or policy at the same epoch. This extends the signing work in
[PR #2007](https://github.com/antflydb/antfly/pull/2007). The release tree
at `v0.3.12` contained no SELinux approval type. Recreate unreleased
fixtures with a dedicated [pgwire seed](pkg/antfly/src/pgwire/README.md#selinux-approval-signing).
[Approval verification](pkg/antfly-embedded/src/system_catalog/security_labels.zig)
· [NIST ML-DSA](https://csrc.nist.gov/pubs/fips/204/final)

The local stripped Debug mounted SQL test covered verifier rotation,
withdrawal, signature rejection and recovery with both active and withdrawn
authorities. The Linux policy test compiled for x86-64. A live check of
the Unix peer and kernel decision still requires the enforcing Linux
[SELinux gate](../docs/design/sql/parity-inventory.md).

The following proof families still include Ed25519 in the encryption branch.
Track post-quantum-only enforcement for each family independently.

| Proof | Signer and location to qualify |
| --- | --- |
| QuePaxa split, successor readiness and native Raft return | Decoder 357 requires paired signatures from enrolled roots. Verify quorum publication, destination identity and historical enrollment after snapshot recovery. Local stripped Debug tests recovered the encrypted relational index after both three-voter and five-voter splits. The local native return drill rejected altered receipts, recovered rows and replay receipts after cold majority restarts and committed a new write. |
| Initial foreign-key retirement discovery and acknowledgments | Decoder 339 and an enrolled ML-DSA-87 verifier are required before discovery. The worker loads the ML-DSA-87 key and checks any existing pin before requesting a page. The signer checks both keys against the same root incarnation and returns both signatures together. Each request binds the metadata group, root, reporter, cursor and page limit. The worker checks the returned key fingerprint before unlinking or replaying a journal, then countersigns the acknowledgment with the same key. Metadata checks enrollment again at apply. Classical receipts can only confirm work already acknowledged in both indexes. [Verifier](pkg/antfly/src/metadata/fk_initial_retirement_ack.zig) · [Worker](pkg/antfly/src/data/fk_retirement_worker.zig) |
| Schema validation and logical capture evidence | The enrolled storage owner signs evidence that metadata accepts. Restore a catalog that still references the old root generation. [Store-root attestation](pkg/antfly/src/metadata/store_root_attestation.zig) · [Schema validation](pkg/antfly/src/metadata/schema_validation/attestation.zig) · [Logical capture](pkg/antfly/src/api/logical_replication_publisher_attestation.zig) |
| Replication initialization and child-root receipts | Subscription bootstrap and routed snapshot-page proofs require ML-DSA-87 with metadata decoder 305. Hosted foreign-key child provisioning and release require hybrid root receipts and decoder 320 or later. Each proof family sets its own durable group minimum on acceptance of the first hybrid receipt. [Replication initialization](pkg/antfly/src/metadata/replication_initialization_attestation.zig) · [Child-root receipts](pkg/antfly/src/metadata/initial_child_root_attestation.zig) |
| SQL relation lifecycle and restore authorization | Storage owners sign relation bindings and boot requests. Once the metadata protocol gate and root enrollment are active, claims, drains and group reports require an ML-DSA-87 boot countersignature. Focused metadata tests reject stripped and spliced signatures and allow a correctly signed claim after a drain. Stripped Debug CLI `ab30f0c7315a` retained enrollment across clean and forced standalone restarts with both legacy and hybrid relation images. A different physical replica root failed to start under that pin. Stripped Debug CLI `27e2ffdaa758` passed three consecutive Raft clean restart cases with separate data and metadata processes. The data process answered an enrollment challenge before proposal, advanced its boot generation and adopted the signed image without changing its physical root or row. A six-process Raft test also verified the pin and signed image on a new metadata leader while the original leader stayed offline through owner restart. Stripped Debug CLI `324cb04d208f` passed all four [enrollment tests](e2e/antfly/test_sql_boot_enrollment.py), including six-process Raft and QuePaxa clusters. After enrollment, each QuePaxa voter advertised registration decoder 340 while ordinary table admission stayed at its previous version. With one metadata voter offline, another verified the pin and signed UNLOGGED image across a clean owner restart. The row and physical root survived. The [protected cluster drill](#encrypted-unlogged-relations) also exercises owner crash reset. Membership replacement and mixed-version rollout remain separate gates. For an unpublished SQL target, repeat cancellation staging and cold retirement lookup verify the detached ML-DSA-87 signature on hybrid images. Cancellation capture and cold lookup recompute the stored plan digest and check the plan ID. The image must come from the same metadata incarnation and cannot postdate cancellation. For the same boot, the instance must match and capture also checks the registered root and reporter. A later boot can still cancel an earlier image. The cold test rejects missing and damaged signatures and permits historical version 1 images after later enrollment. Before superseding an empty-target restore receipt, reservation and cold verification check its plan, origin, previous image, attempt and original enrollment. The same boot must have the same reporter, instance and initialized image digest. A later adoption cannot reuse the original instance, even after intervening boots. The metadata tests reject both inconsistencies with valid hybrid signatures. Invalid evidence leaves the previous attempt intact. [Target images](pkg/antfly/src/metadata/sql/relation_lifecycle/target_images.zig) [Cancellation proof](pkg/antfly/src/metadata/sql/relation_lifecycle/unpublished_retirement.zig) Recover a pending boot and a retained terminal restore proof across physical-root rotation. Check that a historical binding cannot authorize a fresh boot or publish a replacement root. [Relation bindings](pkg/antfly/src/metadata/sql/relation_lifecycle/attestation.zig) · [Boot requests](pkg/antfly/src/metadata/sql/relation_lifecycle/boot_wire.zig) · [Terminal restore proof](pkg/antfly/src/metadata/sql/relation_lifecycle/restore_terminal.zig) |
| Native empty-target restore acceptance | Metadata decoder 304 and owner capability 4 require a countersignature for a root with an enrolled ML-DSA-87 verifier. The first verified hybrid receipt makes the requirement durable for that store. Any replacement physical root for the same store must enroll its own verifier before it can acknowledge a restore. Previously admitted receipts retain their format, and hybrid receipts can be reverified against the historical root after rotation. [Restore acceptance](pkg/antfly/src/metadata/native_restore_acceptance.zig) |
| Managed relational index and foreign-key generation | Enrolled owners countersign index receipts at decoder 341 and native foreign-key generation evidence at decoder 343. Resume a retained build across verifier rotation and require the new proof algorithm for fresh publication and claim delivery. [Index proof](pkg/antfly/src/metadata/relational_index/root_attestation.zig) · [Foreign-key generation](pkg/antfly/src/api/relational_fk_generation_publication.zig) |
| Replication source-apply and acknowledgement | Decoder 342 supports ML-DSA-87 countersignatures over the signed stage and physical acknowledgement commitments. Replay an in-flight decision with a retained verifier and check that a newly submitted classical acknowledgement cannot advance it. [Source proofs](pkg/antfly/src/api/replication_source_apply_attestation.zig) · [Prepared transactions](pkg/antfly/src/system_catalog/prepared_transactions.zig) |
| Managed table-file offers, work requests and acknowledgments | Fresh managed reads, cohort attestations, reservation offers, installation receipts and rotation confirmations require topology protocol 338 or later and an enrolled ML-DSA-87 verifier. Replicas countersign the first request, including checkpoint authority reads. Missing or stale keys stop the operation. The coordinator checks the assigned verifier and metadata rechecks enrollment at commit. Observing an existing installation requires exact agreement with the durable evidence. Replay reservation and handoff across an owner replacement with keys from both generations. [Managed table files](pkg/antfly/src/metadata/managed_table_file.zig) |
| Managed Raft capability proofs | Each enrolled voter signs its contribution in the current term. Recover a cohort whose log or snapshots retain a proof issued before rotation. [Managed row log](pkg/antfly/src/data/managed_row_log.zig) |
| Managed Raft peer and snapshot authorization | The sender proves its enrolled physical root identity at the application layer. Managed cohort checkpoint offers, grants and receipts require an ML-DSA-87 countersignature. Qualify the activated checkpoint floor, cohort channel establishment, and live and pinned snapshot transfers independently of the TLS server certificate. [Cohort transport](pkg/antfly/src/raft/transport/managed_cohort.zig) · [Snapshot grants](pkg/antfly/src/raft/transport/managed_snapshot_peer.zig) |

Upgrade hot-standby readers before activating the ML-DSA-87 minimum
for initial foreign-key child receipts. Metadata effects that install
this requirement use `AFMT` through `AFMW`. Seed checkpoints carrying
the requirement use `AFMCHK05` through `AFMCHK08`. The specific tag
also records the native restore and replication bootstrap policies.
Readers check the declared policies against the stored markers and reject
an effect that deletes the child minimum. Earlier tags retain their
original meanings. Stripped Debug tests covered all eight combinations,
including replay with a downgraded tag and a recomputed digest, and
recovery from a seed checkpoint.
[Standby metadata format](pkg/antfly/src/storage/hot_standby/metadata_effects.zig)

Upgrade standby readers before starting a managed checkpoint proof
rollout. Effects that change its intent, approvals or committed minimum
use `AFC0` through `AFC7`. Seeds with any of those records use
`AFMCHK09` through `AFMCHK16`. The other three policy bits keep their
previous meanings. Standby replay requires a matching intent for each
pending approval and rejects removal or replacement of a committed
minimum. Seed import checks that the declared policies match the records.

The signed native manifest requirement adds a fifth policy bit.
Effects carrying this requirement use `AFR0` through `AFR9` and `AFRa`
through `AFRf`. Checkpoints use `AFMCHK17` through `AFMCHK32`. Upgrade
standby readers before activating it. Standby replay preserves progress
for previously admitted unsigned jobs and enforces the new requirement
on fresh jobs. Native restore records must match the admitted voter
enrollment and archive binding during snapshot recovery, seed import
and replay. Historical snapshots retain verifier and plan digests.
Recovery can cross-check those references but cannot verify discarded
signatures again.

Upgrade metadata voters, participant owners and standby readers to decoder
342 before accepting new source receipts. Stage and physical acknowledgment
observations require the enrolled countersignature from the first request.
The first accepted mutation persists the receipt requirement in the same
transaction, independently of the bootstrap minimum at decoder 305.
Retrying a decision preserves its terminal roster
digest because the detached signature authenticates the existing signed
commitment. Standby effects carrying this sixth policy bit use `AFT0`
through `AFT9` and `AFTa` through `AFTv`. Seed checkpoints use
`AFMCHK33` through `AFMCHK64`.

Standby seed export and import validate every store-root enrollment
against the same historical verifier rules as Raft snapshots, including
roots without a native restore marker. During ordered replay the standby
retains one root address at a time. A classical root can acquire its first
ML-DSA verifier. Replacing the enrolled verifier or removing the root
fails replay. Stripped Debug recovery tests covered a mixed classical
and hybrid catalog, missing and altered keys, and replacement of both
the fingerprint and public key.

Hot-standby seed export and import verify each managed table-file
installation, its retained rotation evidence and each replica cohort
against the historical enrollment records. These scans include groups
without a SQL relation writer marker. A valid classical receipt remains
readable after later enrollment. A hybrid receipt requires the enrolled
verifier for that root incarnation. Stripped Debug recovery tests rejected
a missing verifier, a valid Ed25519 receipt countersigned by a different
ML-DSA key, and an orphaned malformed cohort record. The snapshot
and hot-standby validators also check classical enrollments against
the metadata cluster incarnation. Missing and foreign incarnations
fail recovery before a new snapshot can become active.

Once a metadata group has activated protocol 338 or later, Raft
snapshot replacement and standby replay must retain at least that
version in the same cluster incarnation. This preserves the managed
file requirement at 338 and the foreign-key retirement requirement at
339 through membership changes. When seeding a fresh store, verify
the expected activation separately. An empty store has no earlier
activation to compare against.

At decoder 338, new managed cohorts record each enrolled voter's
verifier fingerprint. Each pinned voter countersigns its initial
attestation. Term activation binds the request and each approval to the
voter and challenge, and retains the contributions in voter order.
Recovery checks the recorded membership. Enrolling a verifier later
does not rewrite a classical cohort or its historical log.
The stripped Debug recovery tests verified a cold reopen and rejection
of mismatched stores, missing voter approvals and altered signatures.

Live managed and native Raft links require ML-DSA-87 pins for every
voter. Upgrade metadata and enroll all voters before opening a writer.
A native writer cut includes the verifier fingerprints in the order
of the admitted plan. Metadata reads those pins in the same transaction
as the admission, including when reopening a canceled restore for
cleanup. The channel commitment binds the plan digest and the entire
ordered roster. A preparation-only cut cannot authorize a link.

Both ends countersign the channel handshake. Each handshake message adds
7,220 bytes including the public key. The receiver checks its fingerprint
and retains the key for batch verification. Each batch adds 4,628 bytes.
Every row activation approval also carries the voter's ML-DSA contribution.
The negotiated TLS transport provides confidentiality. Focused tests
cover missing and swapped pins, stripped proofs, altered messages, replay,
and reopening a channel after the receiver loses its volatile state.
[Managed membership](pkg/antfly/src/metadata/managed_replica_cohort.zig) ·
[Term activation](pkg/antfly/src/raft/transport/managed_cohort.zig)

Hosted foreign-key child provisioning and release require enrolled ML-DSA-87
signers on the physical owners from the first receipt. Metadata requests
countersignatures in the same read that selects pending work and verifies
the current replica root at commit. A missing signer leaves publication
pending. The group minimum remains durable across restart. Cancellation
does not issue a provisioning or release receipt. Each physical replica
still requires a signed unlink acknowledgment.

The local stripped Debug run of
`cd zig && zig build antfly-api-hosted-initial-fk-recovery-test -j1 -Dstrip=true`
passed all nine checks, including restart, leadership transfer and
retirement with an offline replica after cancellation or publication.

On macOS arm64, a stripped Debug package (`575dbab51b3d`) passed the hosted
test with three metadata voters and three data owners on encrypted APFS.
The test held the enrolled signer checkpoints aside while requesting a
foreign-key child. Publication waited until the original signers returned.
After removing the rollout flag and cold-restarting all metadata voters,
publication of a new child still required the enrolled signers. The test
then confirmed that the new child's foreign key rejected an orphan row.
[Hosted test](e2e/antfly/test_managed_enrollment.py)

The native owner regression exercises empty-target restore with a real
replacement owner under both the legacy and enrolled restore policies.
With ML-DSA-87 enrolled, removing the countersignature from the owner's
receipt leaves activation pending. The original receipt advances
activation and lets the owner publish the recovered generation.
[Native owner regression](pkg/antfly/src/data/runtime.zig)

For logical replication, upgrade all metadata voters and the data owners that
can sign subscription bootstrap proofs and transaction receipts. Enroll
each eligible physical root’s Ed25519 key before enrolling its ML-DSA-87
verifier.
Every coordinator requires hybrid proofs for subscription bootstrap and
routed snapshot pages. Enroll replacement roots before routing work to
them. Keep the verifier enrollments referenced by retained metadata and
backups.

The metadata regression rejects classical proofs before activation, verifies
the enrolled key, and repeats the checks after Raft snapshot installation.
An older snapshot cannot remove the requirement.
[Metadata recovery test](pkg/antfly/src/metadata/storage/apply_store.zig)

The stripped Debug `antfly-api-sql-connected-subscription-test` with
PostgreSQL 18.7 verified both coordinator and direct HTTP proofs against
the data owner's ML-DSA-87 key without an opt-in flag. It copied the
initial data through the hybrid bootstrap
and page paths, and checked the bootstrap minimum of 305. After the
first streamed update, it checked the receipt minimum of 342 before and
after a cold restart. It resumed logical streaming and copied a second
subscription after recovery. [Connected subscription test](pkg/antfly/src/api/sql/testing/lifecycle/sql_replication_catalog_integration_test.zig)

For source transactions, the [prepared transaction catalog](pkg/antfly/src/system_catalog/prepared_transactions.zig)
recomputes the ordered participant ID digest on recovery before reusing an
acknowledgment grant. Delivery and recovery derive IDs from the same table
and group identities. The custody test checks that an exact retry produces
the original completion with no catalog write. Changing the retained roster
digest stops recovery. Source-apply and physical acknowledgment proofs
bind each Ed25519 signature to the enrolled ML-DSA-87 countersignature.

Include off-site backups and key-recovery copies in the same inventory.
For each retained backup, identify its data-encryption algorithm, wrapping
provider and key version, and the channel used to send the backup and its
recovery material. Qualify a restore from an isolated recovery environment
using the enforced TLS policy and retained verification keys. Tightening
TLS protects subsequent transfers. Assess earlier transfers separately
when deciding which backup and recovery material to rotate. If a key or
plaintext may already have been exposed, a new transport policy or a
rewrap of the same data key cannot protect the captured copies. Rekey
retained archives when the data key may be compromised and separately
retire old archive versions and recovery copies according to retention
policy.

For each format, track the signer, verification key generation and
oldest readable proof version. Upgrade verifiers and recovery readers
before writers emit a new format. After activation, require the new
algorithm for fresh proofs and retain the historical verification keys
that backups and snapshots still reference. Qualify deployment PKI,
audit attestations and externally issued signatures with their owners.

For a deployment that requires post-quantum Raft authentication, use
`require_mlkem1024_mldsa87` for the TLS server identity and require the
enrolled ML-DSA-87 root identity for managed cohort checkpoint authorization. Record the two results separately. A strict
TLS connection provides evidence about the TLS server certificate and key
exchange. It does not establish that a checkpoint is authorized by a
post-quantum cohort identity. Managed snapshot peers verify both enrolled ML-DSA-87
keys independently of TLS, including on ordinary table transfers.

The checkpoint proof format carries a fixed-size ML-DSA-87
countersignature alongside the original Ed25519 route proof. It binds
both enrolled verifier fingerprints, the exact Ed25519 signature, and a
SHA-384 digest of the canonical route fields. Offers, snapshot requests,
grants, receipts and capability probes each use a distinct signing
context. The verifier requires the enrolled public key and rejects a
missing countersignature. The internal catalog authenticates the requesting
voter with its bootstrap ticket and resolves both enrollments and the
policy revision in one metadata transaction.

Activate the group policy before transferring a managed cohort checkpoint.
A missing catalog operation, absent verifier or inactive policy stops a
live transfer. Activation approvals and rotation readiness votes require
both pinned keys even before activation. Readiness votes bind revision zero
until activation. Offers require a nonzero revision. A mounted group rejects
delayed or missing revisions after observing an activation. Replacement
snapshots cannot remove an activation, rewind its revision or change its
cohort at the same revision.

Snapshot grants and cutover use the same authority. The local stripped
Debug recovery run passed 32 checks. Its three-voter fixture used a fixed
policy revision and real enrolled keys to transfer a checkpoint, verify
the recovered private row and reopen the replacement receiver. Separate
tests exercised policy replay and rejected missing keys, unsigned offers,
and stale revisions. Qualify strict activation
with a deployed multi-process cohort across upgrade, leader replacement,
and cold restore before enabling it in production.
[Checkpoint proof format](pkg/antfly/src/raft/transport/managed_checkpoint_proof.zig) · [Checkpoint proof policy](pkg/antfly/src/metadata/managed_checkpoint_policy.zig)

For chunked transfers, verify ML-DSA-87 during grant negotiation. Give
the recipient a short-lived read capability scoped to that transfer,
its immutable checkpoint, the two enrolled roots and the current
policy revision. Use the capability for manifest and chunk requests.
The reader retains the donor's signed receipt and checks current
authority again before selecting the recovered checkpoint. This keeps
signature verification and multi-kilobyte proofs out of the chunk
loop. Keep the capability issuer's authentication key local to the
donor process so restart, expiry and authority changes force a fresh
grant. Under the strict policy the donor issues the 76-byte
capability during the hybrid exchange. Manifest and chunk requests
carry the capability. The recipient countersigns the donor’s exact
receipt with its enrolled ML-DSA-87 key. This adds 4,628 bytes to local
staging evidence. Cutover verifies both signatures against the current
enrolled roots. The focused tests reject a missing or altered recipient
proof, a changed verifier and a classical grant under strict policy.
Both cohort and ordinary managed transfers require hybrid grants.
The resolver reads both current store-root pins together. Ordinary transfers
bind the capability to the membership and directory route with no cohort
or policy revision. A cohort grant requires its active policy revision.
Neither route accepts the other route’s capability.
[Checkpoint read capability](pkg/antfly/src/raft/transport/managed_checkpoint_read_capability.zig)

For a focused loopback check of live snapshot uploads and bootstrap reads,
use HAProxy with the `ssl_fc_curve` log field and OpenSSL with
`SecP384r1MLKEM1024` and ML-DSA-87 support. Select them via PATH or
`ANTFLY_HAPROXY` and `ANTFLY_PQ_OPENSSL`. From the repository root run

```sh
(cd zig && zig build install-managed-raft-recovery-tests -j1 -Dstrip=true)
PYTHONPATH=scripts zig/e2e/antfly/.venv/bin/python -m recovery.local_transport \
  --focus managed-snapshot-tls
```

The report fingerprints the Raft test driver, HAProxy and OpenSSL. In this
scope `--binary` selects the driver. The test checks TLS 1.3 and the negotiated
hybrid group on both proxy frontends, with an ML-DSA-87 certificate. It
requires successful begin, chunk and commit operations for one upload ID,
a manifest and chunk for one fetch ID, and a denied request on each leg.
HAProxy terminates TLS and forwards over loopback HTTP to the Raft listeners.
This check does not qualify a deployed proxy or the packaged CLI.
[Managed snapshot TLS test](e2e/antfly/test_managed_raft_upgrade.py)

To exercise both managed document and relational checkpoint recovery on
disposable encrypted volumes, use the E2E Python environment and a stripped
CLI. From the repository root, put HAProxy and OpenSSL with
`SecP384r1MLKEM1024` and `mldsa87` support on PATH or set
`ANTFLY_HAPROXY` and `ANTFLY_PQ_OPENSSL`. Run

```sh
PYTHONPATH=scripts zig/e2e/antfly/.venv/bin/python -m recovery.local_transport \
  --focus managed-encrypted-checkpoints --binary zig/zig-out/bin/antfly
```

This scope mounts disposable encrypted APFS or LUKS2 images. Each case
checks that the cluster root, data voters and primary and snapshot keyrings
reside on the mounted device. Missing volume evidence or a skipped test
fails qualification. The report records the exact cases and executable
digests. The narrower `managed-checkpoints` scope runs without requesting
a mount and provides no volume evidence.

The stripped Debug CLI from `02afc94063` (SHA-256 prefix
`b34892a9344e`) passed both local cases on encrypted APFS. Each wrote
4,160 rows, transferred a compacted checkpoint to a lagging voter and
cold-restarted the data voters. Both checked AES-256-GCM headers on
the live and recovered primaries, scanned replicas for plaintext and
verified the retained checkpoint policy. Document reads exercised
field-specific grants. Relational reads checked protected columns and
retried tracked operations. HAProxy observed cohort setup, batches,
activation and capability requests over the strict hybrid TLS path.
The run preceded the coordinator voter hint in `2566acf838`.
Deployed proxy and provider connections require separate verification.
[Cluster checkpoint test](e2e/antfly/test_managed_enrollment.py)

Authorize strict mode with an approval from every voter in the
committed cohort. Each approval binds the current leader term,
catalog revision, activation nonce, physical root and reporter
incarnation. Commit approvals individually so cohort size does not
force all signatures into one Raft command. Publish the floor only
after checking all approvals against the current roster together.
The metadata transition stores the individual receipts and publishes
the floor in one Raft transaction. Metadata snapshots retain the
rollout records and cannot remove or rewind an activated floor.
Hosted checkpoint offers, capability probes and read grants honor
the floor. Voters accept a hybrid-signed approval request only for
a current metadata activation intent. Signing checks the installed
Raft owner, durable term and applied frontier on both sides of the
metadata read. If the committed entries are already durable and applied,
a voter persists its applied watermark before approving. An idle cohort
can finish activation without waiting for another write. After an
administrator commits an activation intent,
the mounted leader discovers it through a scoped metadata read. It
requests and commits one missing approval per round, skips approvals
already retained, and rechecks the local owner and term before each
submission. Metadata revalidates the complete set when publishing
the policy floor. Single-voter cohorts record the leader’s own approval.
[Checkpoint activation approvals](pkg/antfly/src/raft/transport/managed_checkpoint_activation.zig)

Prepare and enroll each voter's verifier before requesting activation.
Run the first command on the admitted physical data root. Run the two
metadata commands with a cluster-admin token for the same metadata
incarnation.

```sh
antfly internal store-root prepare-pq-enrollment \
  --replica-root-dir "$REPLICA_ROOT" --metadata-incarnation "$METADATA_INCARNATION" \
  --node-id "$NODE_ID" --store-id "$STORE_ID" > store-root-proof.json
antfly internal store-root enroll --file store-root-proof.json
antfly internal store-root status --file store-root-proof.json
```

The proof contains the verifier fingerprint, public key, and signatures
binding both keys to the exact metadata cluster, node, store and physical
root. Private signing checkpoints stay on the data owner and must be
recoverable alongside the metadata enrollment.

After upgrading the metadata voters and data owners, resubmit the same
enrollment to request the native restore receipt decoder on hosted Raft.
Metadata advances the decoder only when its protected membership supports
it. Confirm decoder 304 and native restore owner capability 4 before
qualifying an empty-target restore with that verifier.
Upgrade standalone standby receivers before the first hybrid restore
receipt. The metadata effect that pins the verifier and any later seed
containing that pin require a receiver that understands the new policy.
The metadata integration test replayed the pin through standby WAL,
imported it from a standby seed, and rejected a Raft snapshot that omitted
it. After physical-root replacement, the same store needed to enroll the
new verifier before metadata offered it for restore signing.
[Metadata recovery test](pkg/antfly/src/metadata/storage/raft_apply_store.zig)

Once all voters are enrolled, a cluster administrator can request
activation for a managed data group. Use the target metadata incarnation,
the decimal data group ID as a JSON string, and a 32-byte random nonce in
lowercase hexadecimal.

```sh
ROLLOUT_NONCE=$(openssl rand -hex 32)
jq -n --arg incarnation "$METADATA_INCARNATION" --arg group "$DATA_GROUP_ID" \
  --arg nonce "$ROLLOUT_NONCE" \
  '{metadata_incarnation:$incarnation,data_group:$group,nonce:$nonce}' | \
  curl --fail-with-body -sS "$ANTFLY_URL/db/v1/raft/checkpoint-policy/activate" \
    -H "Authorization: Bearer $ANTFLY_ADMIN_TOKEN" \
    -H 'Content-Type: application/json' --data-binary @-
```

A 202 response reports the leader and term while the voters collect
approvals. Repeat the request with the same nonce to observe the result
without clearing committed approvals. A 200 response reports the retained
policy revision. If the rollout's leader changes, wait for the new leader's
store report and submit a new nonce. Unavailable or conflicting leader
reports defer initiation until metadata observes a stable cohort. Reports
for protected groups come from the mounted Raft owner and include only its
durably applied position and membership facts. A reported leader still
needs live, scoped approvals from the voters before metadata can publish
the policy.

The six-process qualification passed with the packaged executable and a
private ML-DSA-87 CA. It rejected activation before verifier enrollment,
collected peer approvals over hybrid TLS, and retained the policy after
metadata leader failover. It took the data leader offline, committed another
protected write, then cold-started all three data voters and recovered both
writes and the policy revision. To run this qualification from the repository
root, use a fresh executable and a TLS proxy built with ML-KEM-1024 and
ML-DSA-87 support.
Set `ANTFLY_HAPROXY` and `ANTFLY_PQ_OPENSSL` to the matching executable paths
if they are outside `PATH`.

```sh
ANTFLY_BIN="$PWD/zig/zig-out/bin/antfly" \
  uv run --project zig/e2e/antfly --locked --extra lake pytest \
  zig/e2e/antfly/test_managed_enrollment.py -k document-strict-pq
```

Bind the verifier generation to the admitted physical root and cohort.
Rotate the sender and verifier under a committed policy that survives
restart and restore. After promotion, exercise rejection of a fresh
Ed25519-only offer on a strict TLS connection, a proof from a previous root
generation, and a replay to a different recipient. For old backups, verify
historical signatures against the verifier set retained with that recovery
point. Test that restoring an older catalog cannot lower the live cluster's
minimum algorithm for new admissions, then validate the restored data with
the configured key provider before publishing it.

#### Canonical encrypted formats

The [portable archive codec](pkg/antfly-embedded/src/storage/encrypted_backup.zig)
accepts one encrypted stream format. The AFE prefix contains the
little-endian suite identifier `2` for AES-256-GCM. Readers reject other
identifiers before unwrapping the stream key. The stream authenticates
its prefix, frame positions, manifest and terminator. HKDF-SHA-384
derives a new AES key from the wrapped stream key every 4,096 frames.
The `--cipher` flag and `ANTFLY_BACKUP_WRITE_CIPHER` accept `aes256-gcm`.
Neither is needed to select the default.

For hosted native backups, keep the deployment-owned file named by
`ANTFLY_NATIVE_BACKUP_MANIFEST_REQUIRED_POLICY` outside the data,
repository and restore paths. Copy the signer policy to that path,
set `version` to `2` and add `"write_cipher": "aes256-gcm"`. Keep
the repository ID, signer generation and verifier keys unchanged.
Publication requires version 2 when this policy is configured. The
separate signer and restore verifier files use version 1. The coordinator
checks the cipher prefix on every shard download and verifies the
ciphertext digest before publication.

The [hosted drill](e2e/antfly/test_hosted_backup_signers.py) rotates
the catalog and shard wrapping keys, times signed publication and
verified restore, and checks recovery with both signers offline. The
loopback KMS failure case requires the selected wrapper to fail closed
without a signature request or published backup ref. Rerun these checks
with the release package. Qualify live KMS and IAM separately.

To rotate a portable stream key without writing a plaintext archive, use
`backup rekey`. To replace only the wrapping key and preserve the encrypted
frames, use `backup rewrap`. Verify the output and recover it in isolation
before retiring an original key. Retained copies still need their own keys.

Supply the selected generation’s previously recorded `backup verify`
`sha256` as `SOURCE_SHA256`. Both rotation commands accept this optional
pin. Antfly checks the complete AFE input while processing frames and
discards the staged output on mismatch. Record the new digest after
verification. Rewrapping changes the digest because the envelope changes.

```sh
antfly backup rekey --input old.afe --out rotated.afe \
  --keyring old.json --new-keyring recovery.json --source-sha256 "$SOURCE_SHA256"
antfly backup verify --input rotated.afe --keyring recovery.json
```

The stripped macOS arm64 Debug CLI `84423b061739` verified the supplied
digest before server upload for Lite AFB and AFE exports, portable and
native server exports, and both rotation modes on encrypted APFS. A
wrong digest left the destination repository absent and the target
table unpublished. Successful restores survived a server restart after
removing the archive. The local GCS and S3 simulations passed the
inventory digest to Lite restore and rejected substitution between
verification and restore. These tests used simulated provider APIs.

The [local recovery drills](e2e/antfly/test_encrypted_volume_recovery.py)
passed with stripped macOS arm64 Debug CLI `0605d0959a23`. Portable
and native restores used pinned input for both rotation modes on
encrypted APFS. The multi-frame Lite drill sealed an AFB, rewrapped it,
rejected the original ciphertext digest during rekey, and retried with
the new digest. After removing the earlier keys and remounting the
volume, it restored into a separately encrypted file. All 48 documents
matched after removal of the final archive and recovery key.

Encrypted Lite pages, checkpoint metadata, redo records and redo frontiers
use AES-256-GCM. Each write uses a fresh 192-bit random salt and derives a
record key with HKDF-SHA-384. The authenticated file-key envelope identifies
the suite. `ANTFLY_LITE_WRITE_CIPHER` accepts `aes256-gcm`. A physical copy
preserves the page encryption. A rekey creates a new encrypted generation.
[Cold recovery tests](e2e/antfly/test_encrypted_volume_recovery.py)

```sh
antfly lite --file-keyring data-keys.json init data.aflite --cipher aes256-gcm
antfly lite --file-keyring old-keys.json rekey old.aflite \
  --out migrated.aflite --new-keyring data-keys.json --cipher aes256-gcm
antfly lite --file-keyring data-keys.json check migrated.aflite
```

Export directly from Lite with `lite backup --cipher aes256-gcm` and an
archive keyring. On portable restore or import, use `--cipher aes256-gcm`
to select the destination file cipher and mount its `--file-keyring`. The
archive's `--keyring` independently authenticates the backup. Replacing
an encrypted destination preserves its enrolled key and cipher.

```sh
antfly lite --file-keyring data-keys.json backup data.aflite \
  --out retained.afe --keyring recovery.json --cipher aes256-gcm
antfly lite --file-keyring data-keys.json restore retained.afe \
  --out recovered.aflite --keyring recovery.json --cipher aes256-gcm
```

Embedded Zig callers can set `Connection.Options.file_cipher` to
`.aes256_gcm` to select it on creation and require that suite when
opening an existing file. Stable snapshots preserve the file suite.
Rekey creates a new file key.

For new named protected document and relational tables in an embedded
directory, include `"file_cipher": "aes256-gcm"` in the options passed
to `configure_protected_tables` or `antfly_db_set_protected_table_authority`
before enrollment. The table catalog pins the suite, and each open verifies
it against the authenticated Lite file envelope. File wrapping-key rotation,
field data-key replacement, and portable backup and restore preserve that
suite.

For a new clustered protected document or relational table, add
`"file_cipher": "aes256-gcm"` to the JSON in
`antfly.managed_encryption` in the table's `CREATE TABLE` statement.
The committed enrollment includes the suite in its policy digest, which
binds the authorized file and replica checkpoint identities. Each data
owner creates and opens the Lite primary with the enrolled suite.
Checkpoint recovery writes the recipient's primary with the same suite
and fresh keys. Metadata requires decoder protocol 286 for the reservation.

The packaged document test rejected enrollment with a protocol-285 metadata
voter and succeeded after that voter upgraded. The relational test recovered
a lagging voter from an encrypted checkpoint over strict ML-KEM-1024 and
ML-DSA-87 TLS. It verified the AES-256-GCM envelope on the recovered primary,
then cold-started the cohort and checked the protected value and retained SQL
mutation receipts. The tests also checked all voter roots for the test
values in raw and base64 form.
[Clustered enrollment and recovery tests](e2e/antfly/test_managed_enrollment.py)

Managed directories use AES-256-GCM for encrypted state and changefeed
WAL records, protected vector and posting streams, sorted runs, live
manifest checkpoints and journal edits. WAL authentication binds the
record position and version. HKDF-SHA-384 and fresh random input derive
the record key. The header and body use distinct nonces.

The optional `ANTFLY_LSM_WAL_CIPHER` and
`ANTFLY_LSM_REQUIRED_WAL_CIPHER` settings accept `aes256-gcm`.
Inventory actual retained files independently of the current writer
configuration. Managed primary checkpoints use version 6. Protected
index LSM checkpoints use version 7 and authenticate their manifests
with a key derived from the parent directory.

The sealed primary checkpoint verifier authenticates the encrypted
manifest and each run page while hashing the ciphertext. The retention
audit compares the resulting digest to the trusted catalog entry and
reports the AES-GCM run count.
[Retained checkpoint audit](../docs/reference/backup-preflight.md#check-a-retention-inventory-before-retiring-a-wrapping-key)

Before retiring keys, audit every retained main and changefeed
WAL segment from an immutable copy. The verifier identifies the
authenticated cipher of each record and includes frames older than the
replay checkpoint. It checks the original ciphertext and rejects a
truncated tail. The retirement check binds the result to the operator's
independent inventory of segment and key-envelope digests.

Audit retained live manifest journal segments and checkpoints from the
same immutable copy. Journal evidence binds the segment ID and first
sequence to each authenticated edit and reports its actual cipher.
Checkpoint evidence binds the published ID and sequence to the
authenticated page cipher. Keep the ciphertext and key-envelope
digests in the retention catalog for each retained artifact.

The required AES-GCM writer profile also applies to new protected
full-text segments, LEANN graph files, exact-vector blocks and HBC posting
segments. Their independent retention evidence binds the artifact ID and
its logical index name or shard to the ciphertext and owner envelope.
A native test verified AES-GCM output and rejected a mismatched
index name or shard in all four formats.
[Retained index artifact audit](../docs/reference/backup-preflight.md#check-a-retention-inventory-before-retiring-a-wrapping-key)

Use the index LSM scope and logical name to audit runs, live manifests,
retained WAL segments and sealed checkpoints for the full-text catalog
and update store, sparse indexes, and the HBC compatibility LSM. The
sealed checkpoint audit binds the parent envelope, index identity,
manifest and all authenticated run ciphertext to the inventory digest.
The native HBC posting, exact-vector and source-vector WAL verifier authenticates every
frame in a retained extent at its logical offset. It reports cipher
counts and requires the physical extent to end at the recorded commit
length, including when formats coexist after a change of writer cipher.
The corresponding encrypted `CURRENT` files have their own retention
evidence, including the control cipher and the authenticated lengths and
generations used to verify each extent. Retirement checks reconcile this
inventory against the verified WAL and immutable segment files linked to
the control. Each committed extent and listed segment needs one match.
Each segment must match the checksum recorded in `CURRENT`. Vector
blocks must also match the authenticated shard and plaintext length.
The verifier computes HBC checksums while authenticating and hashing the
retained pages, including the whole-segment checksum used by older descriptors.
Source-vector `CURRENT` files, WAL extents and immutable shard blocks
use the source payload store's derived key. Retirement checks bind
their evidence to that store even when the parent envelope and shard
number also appear in an exact-vector inventory entry.
The source-vector checkpoint receipt, location directory and garbage
collection deadline also have per-file retention evidence. Their
original control names select the keys used to authenticate them.

Local hex-key entries in mounted keyrings default to AES-256-GCM.
The optional `"cipher": "aes256-gcm"` setting makes this explicit.
Local key wrapping derives a one-time AES key from a fresh 24-byte
salt and the configured wrapping key using HKDF-SHA-384. AFSE v2
uses a fresh record data key and authenticates the full header.
On AWS KMS entries, this setting governs the AFSE payload. KMS
applies its own wrapping algorithm to the envelope key.

Qualify the selected ciphers across all required storage and wrapping
paths for a CNSA 2.0 deployment, including volume and backup providers,
key establishment and signature policies.
[NSA CNSA 2.0 guidance](https://www.nsa.gov/Press-Room/Digital-Media-Center/Document-Gallery/igphoto/2003071836/)

### Migrate an existing plaintext Lite file

Use `lite encrypt` when the current CLI can open the plaintext file.
For the v7 layout shipped with v0.3.10, follow the
[portable export procedure](#migrate-a-released-lite-root-from-a-portable-export).

Quiesce the writer for cutover and keep the source on protected storage.
Create a sibling generation at an unused path with the destination keyring.

```sh
antfly lite encrypt /data/service.aflite --out /data/protected.aflite \
  --new-keyring /run/secrets/lite-file.json --cipher aes256-gcm
antfly lite --file-keyring /run/secrets/lite-file.json check /data/protected.aflite
```

The command reads a pinned checkpoint and writes the live documents,
relational rows, catalogs, and indexes directly into encrypted pages under
a fresh data key. It folds committed redo into the new checkpoint and
preserves the source's redo capability. Antfly publishes the destination
after the encrypted generation is durable. An existing output path
blocks publication. The migration keeps the original page size when the
records fit. When a live record needs room for its legacy key and the
authentication tag, Antfly retries the same pinned checkpoint using the
next supported page size. If the file is already at the largest supported
page size and the record still exceeds capacity, migration fails before
publication.

Open the verified file with the destination keyring, check indexed reads,
then switch the service configuration to the new path. Keep the original
file, its snapshots, and any older plaintext backups on protected storage
through their retention period.
The stripped macOS arm64 CLI `d97451129e97` converted a plaintext
standalone file to AES-256-GCM after a simulated crash.
The drill opened the replacement after removing the original and verified
ranked document search, relational queries, and file integrity. Missing
and incorrect keyrings failed on cold open. A repeat migration to the
same output path preserved the original ciphertext.
A separate run with that Debug package migrated 42.7 MiB of live payload
across 256 synthetic documents in 2.31 seconds (18.5 MiB/s, 72 MiB peak
RSS). The fixture disabled full-text indexing. The measurement covers
conversion and publication. File integrity and three sampled document
digests passed after reopening.
[Standalone migration drill](e2e/antfly/test_lite_schema_handoff.py)

The stripped macOS arm64 CLI `a147af34608c5` migrated a 4,030-byte
document ID by widening the file from 4 KiB to 8 KiB pages. The previous
package `d97451129e97` opened and updated the converted file. Both
packages recovered the update from a subsequent physical snapshot.
Native tests covered maximum-length catalog keys and external values
across the change in page size.

### Migrate a released Lite root from a portable export

For a single embedded root, stop writes and use the original binary on an
offline copy. Keep the plaintext file and export on an encrypted volume.
Record the SHA-256 digest of the completed export in trusted recovery
inventory before transferring it.

```sh
/path/to/v0.3.10/antfly lite export /protected/old.aflite --out /protected/root.afb
shasum -a 256 /protected/root.afb
```

Set `SOURCE_SHA256` from the trusted inventory. Use the current binary to
restore directly into a private encrypted generation at a new destination.

```sh
antfly lite --file-keyring /run/secrets/lite-file.json restore /protected/root.afb \
  --source-sha256 "$SOURCE_SHA256" --out /data/service.aflite
antfly lite --file-keyring /run/secrets/lite-file.json check /data/service.aflite
```

For an initialized empty file, use `import /data/service.aflite --from
/protected/root.afb --source-sha256 "$SOURCE_SHA256"` with the same file
keyring. Check lookup and ranked queries after a cold open before cutover.
Retain the originals according to the recovery policy. This procedure
covers a root database only. Use the corresponding database backup and
restore tooling for named tables or multiple owners.

The optional pin covers the exact portable archive bytes, including the
encrypted envelope for AFE. Supply the AFE archive keyring separately
with `--keyring`. A digest identifies the selected generation. It provides
no confidentiality and requires an independently trusted source. Antfly
checks any AFB migration companion in the same bounded hashing pass.
For AFE it verifies the ciphertext pin during frame authentication,
without a separate hashing pass. It rechecks the open file and source
path before page-size retries and publication. Physical `.aflite` imports
reject the portable digest option.

The stripped macOS arm64 Debug CLI `d9dc81afd829` rejected a different
valid v0.3.10 export without changing the initialized encrypted file.
It imported the selected export on encrypted APFS and verified the first
indexed update after remount. Both AFB and AFE also passed the wide-key
test below with digest checks. Portable restore reserves replay sequences
for rebuilt text indexes before the first live write. Each test checked
that the replaced term disappeared and the new term found the updated row
with `sync_level` set to `full_index`.

The stripped macOS arm64 CLI `09bfc57390b3` recovered the 4,030-byte
document ID from both AFB and AFE into encrypted 8 KiB Lite files. Offline
`lite restore` and `lite import` rebuild a fresh encrypted staging
generation at the next supported page size when a write exceeds capacity.
Each attempt rechecks the retained source. The CLI publishes after import
and index finalization succeed. The AFE drill verified that a wrong
archive key leaves an existing destination intact. A separate drill
exported an already-widened Lite file to AFE, removed the source file and
writer key, and imported into an existing empty encrypted Lite file under
an independent destination key. Point lookup and ranked search passed
after removing the archive and its key.
[Wide-key recovery drill](e2e/antfly/test_encrypted_volume_recovery.py)

For an embedded database AFE, pass the verified ciphertext SHA-256 from
your recovery inventory to the native SDK. Python accepts `source_sha256`
on `import_encrypted_file`. TypeScript accepts `{ sourceSha256 }` on
`importEncryptedFile`. Go and Rust expose `ImportEncryptedFilePinned`
and `import_encrypted_file_pinned`. All four use
`antfly_db_import_encrypted_file_pinned`. The reader checks the digest
during the same pass as frame authentication, before activating staged
indexes or publishing the destination. The managed recovery worker
requires this check for local retirement inventory and provider drills.

The stripped macOS arm64 Debug library `93ee9d5a3687` passed pinned
imports through all four local SDK bindings. The Python managed archive
drill rejected a wrong pin on full and scoped exports, verified that no
child files were published and retried with the correct inventory digest.
Use a matching library for Go and Rust builds. Python and TypeScript
reject pinned imports when the loaded library lacks the new entry point.

The SDK file restore path reads plaintext AFB in 256 KiB chunks and
shares the staged Lite activation logic with AFE. The AFB digest and
exact input length must pass before activation. AFB cannot carry managed
tables. In the stripped Debug SDK drill (`415e4eefc223`), a named table
with a 4,010-byte ID reopened with its full-text index on 8 KiB pages.
The 3,900-byte case retained 4 KiB pages. Both passed lookup and ranked
search with the archive removed. Truncated or altered archives left
existing Lite and directory databases intact.

The streaming SDK path checks each batch before writing it to the
unpublished Lite generation. When a key needs more room, it widens the
encrypted generation while keeping the archive reader at its current
position. The final authentication record must pass before Antfly activates
indexes. If index activation needs wider pages, Antfly rebuilds from the
authenticated records already staged on disk. A lease covers the resize
copy so a later import can remove it after process loss.

The Python SDK drill used the stripped macOS arm64 library
`bf83952e3d49`. It recovered a named table with a 4,010-byte document ID
that required wider primary pages and a second fixture with a 3,900-byte
ID that required wider index pages. It verified earlier batches, point
lookup, and ranked search after reopening with only the destination
keyring. Archives whose records fit retained 4 KiB pages. A truncated
authentication footer left the live destination byte-for-byte unchanged.
[SDK streaming recovery drill](../py/packages/embedded/tests/test_file_encryption.py)

### Use independent Lite database and backup keys

A standalone server can serve ordinary pgwire and HTTP tables from an encrypted Lite file. Configure `storage.engine` as `lite` and set `storage.lite.path` and `storage.lite.file_keyring`, or pass the same settings on the command line.

```sh
antfly standalone --storage-engine lite --storage-path /data/service.aflite \
  --file-keyring /run/secrets/lite-file.json
```

On first open, the storage owner creates an encrypted file. On cold restart it authenticates the existing file before serving requests. An encrypted file requires its wrapping key. Use `antfly lite encrypt` to migrate an existing plaintext file to a protected copy. The file key protects resident document rows, relational rows, indexes and database redo. Separate directories used for authentication state, server logs, session spools, external artifacts and exported archives need their respective protections. SQL table and column privileges still control access through a running server.

Place each keyring on a protected volume readable by its operator. The examples assume three provisioned keyrings. Inspection of a physical Lite database uses an encrypted scratch directory. The first two commands create an encrypted Lite database and export it as an encrypted portable archive. The recovery operator can restore the archive into a new database using the archive keyring and a fresh destination keyring.

```sh
antfly lite --file-keyring db-keys.json init patients.aflite
antfly lite --file-keyring db-keys.json backup patients.aflite --out patients.afe --keyring backup-keys.json
antfly lite --file-keyring recovery-db-keys.json restore patients.afe --out recovered.aflite --keyring backup-keys.json
```

To inspect the closed database, run `antfly backup inspect --input patients.aflite --file-keyring db-keys.json --staging-dir /encrypted/recovery`. A complete inspection records the authenticated file ID, wrapping key ID, page cipher (`cipher`) and file-key envelope cipher (`envelope_cipher`) under `source.file_protection`, alongside the digest of the exact physical copy. A physical Lite retirement audit checks both fields. Retain this report with the backup version. Without the file keyring, inspection reports `file_key_required` and leaves the inventory incomplete.

For portable AFE backups, `backup verify` reports the frame suite in
`cipher` and the authenticated key-envelope suite in `envelope_cipher`.
Both come from the same archive open. Rewrapping can preserve the stream
ID and all frames while changing the envelope. Reconcile reports for
identical ciphertext digests and retain both fields in retirement checks
for local copies, native repository members, S3 versions and GCS generations.

For a signed native repository, local and fleet retirement audits treat
the catalog and encrypted shards as one inventory. If any member supplies
a key descriptor, every member must supply one. Paths, stream identities
and ciphertext digests must be unique within the inventory, and each
descriptor must match its member's wrapping key and envelope cipher.
Older inventories without any descriptors are accepted only when the
audit does not require them.

Before removing a wrapping key, check each retained Lite file, portable
archive and directory key envelope against its immutable catalog digest.
For `directory.key`, supply the enrolled directory owner and its recovery
keyring. The inventory check returns a nonzero exit status when a listed
envelope needs the key or verification is incomplete. Account separately
for managed-field keys inside a restored backup and for volume or
object-store snapshot keys.
[Retention inventory and command](../docs/reference/backup-preflight.md#check-a-retention-inventory-before-retiring-a-wrapping-key)

The packaged CLI at `5bd86ccf7a` passed a cold restore with these three credentials on macOS. After removing the writer key and original database, a separate process recovered the document from the archive. After removing the archive and archive key, another process opened the new database with its recovery file keyring. [CLI recovery test](e2e/antfly/test_encrypted_volume_recovery.py)

A physical `lite snapshot` preserves the source file key. A portable restore to a new destination creates a fresh file key. When replacing an encrypted destination from a portable backup, supply the destination's keyring. The restore authenticates the destination and preserves its file key. Changing the keyring's active wrapping key affects new databases.

To rotate an encrypted native database into a new physical file, use the current database keyring to read the source and the new keyring to protect the output. The commands below produce separate outputs.

```sh
antfly lite --file-keyring db-keys.json rewrap patients.aflite --out rewrapped.aflite --new-keyring next-keys.json
antfly lite --file-keyring db-keys.json rekey patients.aflite --out rekeyed.aflite --new-keyring next-keys.json
```

Both commands publish a new file containing a consistent snapshot. Rewrap keeps the file ID and data key. It can copy existing encrypted pages directly and verifies the redo prefix before copying it. If the snapshot requires reconstruction from redo, it materializes the pinned state under the same key. Rekey copies live documents, catalog records and indexes into a compact generation encrypted from its first data write with a fresh key and file ID. Budget disk space for the source and the new output. Verify the output with `antfly lite --file-keyring next-keys.json check FILE` before switching consumers. Other physical copies still require their own rotation, and writes committed after the captured snapshot belong to the source.

A portable `.afb` export contains plaintext. For encrypted portable archives, server input restore and offline inspection read the AFB and its table manifest from authenticated frames. Plaintext multi-shard bundles also use direct reads from the open archive. Multi-shard restore validates all logical shards before copying them into the backup repository, which needs its own at-rest encryption. Server input restore of a full native bundle verifies shard trees before writing files to the destination repository. Offline inspection reads ordinary and managed checkpoints through the same [bundle index](pkg/antfly-embedded/src/storage/backup_bundle_io.zig). AFE authenticates frames. For plaintext AFB2, the reader pins page digests during validation and rechecks each page on reload. Neither path extracts a plaintext scratch tree. Legacy logical shard inspection still uses a private database with a task-local data key. The single-table Lite CLI authenticates the source once and reopens bounded groups of encrypted frames as the AFB reader seeks. Native tests recovered a Go-produced AFB1 fixture and a released server AFB2 fixture through this path.

The embedded and server filesystem backup APIs use a shared
[publication helper](pkg/antfly-embedded/src/common/backup_files.zig).
New files request POSIX mode `0600`. Immutable manifests and repository
records are synced before a no-replace commit in the open destination
directory. A competing publication wins if it creates the destination
first. Mutable control records still use replacement under a lock.
These permissions do not change existing files or encrypt repository
contents. Use encrypted storage for the repository.

Encrypted inspection, server preparation and Lite import share
[openIndexed](pkg/antfly-embedded/src/common/backup_files.zig). The
authenticated reader exposes the companion in memory and serves positional
reads without writing a decrypted archive or sidecar. It checks the open
descriptor and [selected file generations](pkg/antfly-embedded/src/common/backup_generation.zig)
after authentication and at the caller's final validation boundary. Path
checks cover the selected keyring and, for named inputs, the archive. Lite
also checks the original selection across page-size retries and before
renaming the destination. A projected keyring replacement requires a new
attempt even when the replacement has identical contents. Positional reads
use the opened keys without another keyring lookup.

Lite promotion and single-file portable AFB restore pin the prepared
image in [authenticated scratch](lib/platform/src/scratch.zig). A fresh
in-memory key protects each attempt. The exporter computes the digest
as it writes, then validates and publishes through the same positional
reader. Full 64 KiB pages carry authentication tags and the last partial
page stays in memory. The preparation cap covers logical bytes and sealed
scratch bytes. AFE input reuses its authenticated frames directly.
The shared destination still receives ordinary AFB bytes and requires
encrypted storage. [Backup formats and keys](BACKUPS.md#encrypted-afb-exports)

Stripped Debug CLI `293a6ac76057` passed all three
[server transfer cases](e2e/antfly/test_data_transfer_regressions.py).
The native cases supplied an existing regular file as `--staging-dir`
for plaintext physical inspection and restore. The restored table retained
full-text, dense and sparse search and the index alias. The focused
[bundle tests](pkg/antfly-embedded/src/storage/backup_bundle_io.zig)
also changed a byte after admission and verified that successive reads
of the modified page failed.

Stripped Debug CLI `c562e003ab96` passed the three
[Lite server round trips](e2e/antfly/test_data_transfer_regressions.py).
The encrypted promotion case verified full-text, dense and sparse queries,
the table schema and cleanup of the selected staging directory. The
[staging test](pkg/antfly-embedded/src/storage/lite/restore_staging.zig)
also modified a sealed page before publication. Authentication failed
before the destination repository was created.

## Shared storage protection

At database open, the [mounted primary](pkg/antfly-embedded/src/storage/db/core.zig)
supplies the [storage mount](pkg/antfly-embedded/src/storage/db/protection.zig).
It selects journal and checkpoint credentials and opens index managers
for initial mounts, split children and shadow rebuilds. A split binds to
the destination primary. The typed `openIndex` switch requires an
explicit binding for every `IndexKind`, including primary-only storage.
The [options resolver](pkg/antfly-embedded/src/storage/db/config.zig)
includes every native catalog sink when selecting scratch protection.
The database discards any directory key pointer copied from another
table's index options. Text, sparse, LEANN, vector WAL, posting segments
and source vector stores check the authenticated enrollment of this mount.
Index repair and shadow managers reuse the resolved options. The context
borrows the open primary's key for its lifetime. These checks require no
provider calls during index reads or writes.

Text and sparse runs always use disposable keys. The mounted primary,
standalone WAL and native catalog sinks still constrain scratch placement.
A protected sink prevents fallback to an untrusted directory across the
index manager. Scratch protection does not authorize durable index key
derivation or change the durable enrollment.

The directory mount tests exercise both authenticated roles with a
different owner's context in the supplied options. Primary-only stores
can use algebraic indexes in the primary. Admission and physical open
reject separate text, sparse, dense and graph stores without an indexed
owner. Separate tests cover native catalog sinks, encrypted scratch,
split keys, source vector replacement and native checkpoint recovery.
These scope checks do not establish byte
coverage for every artifact. The macOS arm64 CLI `bad287d1ee05` passed
six Lite checks covering independent keys, legacy wide keys, AFB and
AFE restore, and deferred index reopen.

A durable [change journal](pkg/antfly-embedded/src/storage/db/derived/change_journal.zig)
inherits the mounted LSM primary's protection unless the owner supplies
an independent journal envelope. The inherited journal derives separate
WAL and sorted-run keys under the `antfly/directory/change-journal/v1`
domain at open. It follows the primary's write cipher policy and clears
its keys after the final flush. Retain the primary envelope and wrapping
key to recover these journals. Rewrapping the primary leaves the derived
keys unchanged. Replica deployments with independent journal envelopes
must retain those envelopes and their wrapping keys too.

Native restore imports replay state into the primary. During staging it
initializes the local journal before read-only validation. An existing
protected journal must authenticate with its original key. A plaintext
journal cannot be reopened as protected in place. Migrate released
plaintext stores through a fresh protected destination. There is no
upgrade path for intermediate encrypted PR formats.

Stripped Debug checks inspected live journal WAL bytes and checkpoint
runs, verified cold reads and rejected missing or substituted keys.
The retention verifier authenticated WAL segments written by the database
under both ownership modes. The macOS arm64 CLI `1f6f76100415` produced
the same verification report as the native reader for an inherited WAL
segment. Six directory SDK tests passed with the rebuilt library and CLI.
The [retained-copy inventory](../docs/reference/backup-preflight.md)
uses the fixed `change_journal` scope and name for inherited journal WALs,
manifests, runs and sealed checkpoints. These checks cover the supplied
copies. Fleet-wide retirement also requires a complete inventory.
The embedded C API test checked the journal protection markers against
each root and named table's primary key before and after archive import.

The [SQL spill manager](pkg/antfly-embedded/src/sql/spill.zig) owns the
protection decision for all its files. Query operators, lake segment
builders, distributed workers and search callers supply budgets and
placement. They cannot request a plaintext spill. The manager seals
aligned batches before dispatch, so background writers only receive
ciphertext. It accounts for the resident page table separately from
on-disk bytes.

A [CI source check](../scripts/ci/test_zig_scratch_policy.py) flags new
file creation, direct positional and streaming writes, and caller-controlled
`protect_pages` settings in the covered SQL and lake operators. It also checks bulk vector builders
for direct file reads and writes and checks private index runs, spill sort
and source capture for raw I/O across section, sparse and search code.
It counts reviewed operations by file and function. It cannot follow
arbitrary helper calls or prove what reached disk. Physical spill tests
check the stored bytes.

[Authenticated scratch](lib/platform/src/scratch.zig) owns disposable
AES-256-GCM keys, nonces and authentication tags. Choose the API
by access pattern. None of these interfaces accepts a plaintext switch.

| Access pattern | Platform API | Resource accounting |
|---|---|---|
| Sequential vector partitions | `Files` | Caller buffers include the 16-byte tag. Only a finished file can be opened. |
| Rewritable index blocks | `BlockSpool` | Reserve `wireLength` bytes on disk. Rewriting a block allocates generation counters through that block. |
| Append-only schema history and resolver projections | `RecordFile` | Each record adds one 16-byte tag. Keep offsets and lengths in memory. |
| Private index runs, portable exports and data sync | `TemporaryFile` | Use `diskLength` for complete frames and `residentBytes` for buffers, counters and retained paths. |
| Buffered artifacts with externally managed files | `BufferedFile` | Budget a partial tail in addition to the block buffer. Truncation preserves generation counters. |
| SQL spills with fixed offsets | `ProtectedPages` | Keep counters and tags in memory. Charge `residentBytes` separately from file bytes. |

[Portable schema validation](pkg/antfly-embedded/src/storage/schema_spool.zig)
uses a fresh scratch key for each host file. Each record consumes its
offset before I/O so a failed write cannot reuse the same nonce on retry.
A read authenticates the expected offset and length and decrypts in place.
Portable restore also spools resolver projection keys and values until
the complete catalog is available. Validation checks each original row,
including earlier writes to the same key, and releases decoded data after
each row. Two offset and length pairs per projection remain resident, so
memory still grows with the row count. Freestanding builds keep both
schema history and resolver projections in memory.

[Single-pass portable export](pkg/antfly-embedded/src/storage/portable_backup.zig)
takes a directory and a byte limit. The storage owner seals complete
64 KiB pages and keeps the partial page in memory. Block types, lengths
and SHA-256 digests stay in the original inventory. Replay authenticates
the payloads and uses one reusable buffer sized to the largest block.
The shared storage descriptor advances to version 97 to carry placement
and the limit across native modules. Callers without scratch placement
retain the two-pass export from the pinned snapshot.

[Standalone data sync](pkg/antfly/src/standalone/data_sync.zig) uses
independent scratch files for the intermediate portable archive and the
document and vector spans. The portable reader performs authenticated
seeks, including across the last disk page and the in-memory tail.
The byte limit accounts for tags on full pages. Scratch keys are private
to the operation. Destination files and the final export retain their
own policy. Use AFE for an encrypted archive and protect the volume
holding any plaintext destination or unpublished generation.

The stripped Debug portable backup suite compared single-pass and
two-pass output byte for byte and rejected a modified inventory page.
The data-sync suite verified cross-page archive reads, detected changed
vector bytes and refused a spill whose final tag exceeded the budget.
Both shared storage linkage probes checked that the caller's one-byte
limit reaches the owner. Seven platform scratch tests also passed with
`-Dstrip=true` in Debug and with `-fstrip` in ReleaseFast. These are
correctness checks. They do not measure backup throughput.

The stripped WebAssembly build and Node smoke test passed after gating
host-only text staging and vector WAL file access, matching sparse index
option types and fixing 32-bit vector slot indexing. The smoke test
covers in-memory index operations. Browser persistence and encrypted
recovery need separate tests.

The [index adapter](pkg/antfly-embedded/src/storage/artifact_spool.zig)
chooses 8 KiB run pages and 64 KiB artifact pages. Postings builders
supply a directory. The temporary file owns its key, descriptor, cleanup
and logical length. A partial page stays in memory until filled.
Sequential files and index blocks share the same in-place frame reader
and writer. SQL can prepare batches before dispatching ciphertext writes.
No path calls a key provider during I/O. Losing the process discards the
keys, so these files cannot serve as checkpoints.

The [protected text segment builder](pkg/antfly-embedded/src/storage/protected_text_segment.zig)
and [HBC posting builder](pkg/antfly-embedded/src/storage/protected_posting_segment.zig)
share a temporary artifact file. Checksums consume authenticated page
slices directly. Publication discards the cached page and authenticates
each disk page again as it feeds the durable segment encoder. This removes
the separate 16 KiB checksum buffer and 64 KiB publication buffer. A
failed append, patch or checksum prevents publication even if the damaged
bytes are subsequently repaired. A reader holding a lease on the previous
generation can continue reading it.

The [buffered scratch file](lib/platform/src/scratch.zig) retains the first
mutation, checksum or page I/O failure. LSM scratch checks that state
before renaming a sealed file even when the last page is full.
[Postings runs](pkg/antfly-embedded/src/postings_run.zig) check it before
serving cached bytes or starting compaction. Discard the failed file and
rebuild from the source. An out-of-range read or an attempt to extend
the file by truncation leaves the original file usable. If only a replay
destination fails, abort that destination and retry with a fresh one.

[Lite artifact staging](pkg/antfly-embedded/src/storage/lite/artifact_staging.zig)
inherits protection when an atomic writer opens. Small writes stay in
memory. Protected spills reserve space for authentication tags and get a
disposable key on the first disk write. An absent key never selects
plaintext I/O. Publication rejects a change in protection and invalidates
the cached block before importing from disk.

Plaintext mounts support mapped artifacts. A protected mount disables
mapping and direct scratch directory access. The pinned native file also
rejects plaintext export of both inline and paged values, including when
a reader retains an older generation after vacuum. Protected readers
can still use authenticated range reads.

Lite, portable backups and Raft snapshots use a common
[fixed-size envelope](pkg/antfly-embedded/src/common/secret_record.zig).
The owner supplies the expected identity independently of the file.
Opening the envelope authenticates that identity and returns the concrete
wrapping key ID and cipher. The storage engine retains the data key for
I/O and controls its own record encoding. The envelope does not grant
field access, verify signatures or supply keys to pgcrypto.

The [stream writer](lib/platform/src/authenticated_stream.zig)
handles buffering, flush and finalization for portable backups, Raft
snapshot payloads and sequential scratch files. The framing mode is selected at compile time. Raft
holds partial blocks across flushes and verifies the expected total length.
Backups allow short frames on flush and seal an empty terminal frame.
An output error stops the stream even if it occurs during finalization.
The owner still selects the identity binding, nonce and cipher for each
record.

[Retirement checks](../scripts/verify_retained_backup_keys.py) preserve
the scope, role, member, key reference, observed ciphers and required
recovery checks for each component. A provider version is recorded only
when available. Object generations and storage revisions cannot establish
a provider version. Incomplete cipher evidence cannot clear a cipher for
retirement.

[Native lake candidates](pkg/antfly/src/api/lake_index_native_files.zig)
use [disposable LSM storage](pkg/antfly-embedded/src/storage/lsm_backend/scratch_storage.zig)
for sparse and dense builds. A fresh candidate and an overlay of an
immutable checkpoint use the same authenticated local file implementation.
The fused vector source builder passes its storage lease into clustering.
A restarted process must rebuild from the published checkpoint. No key
for the discarded staging directory is required during recovery.

[Portable cohort export](pkg/antfly-embedded/src/storage/db/snapshot_staging.zig)
uses the same encrypted scratch storage when decoding a sealed logical
snapshot. The decoder owns the temporary LSM, its process-local keys
and its private directory. It closes the LSM before dropping the keys
and deleting the directory. A crash requires restarting the export from
the sealed snapshot. The destination backup still needs its own
archive policy.

[Online source artifacts](pkg/antfly-embedded/src/storage/db/source_artifact_file.zig)
inherit the primary mount's directory policy. A protected donor seals
`source.afb2` in 64 KiB blocks. The receiver writes `source.receiving`
under its own directory key. Each file binds a random generation and the
source pin. Logical offsets and the source certificate stay stable across
different replica keys. Transfers still need authenticated
transport because the wire carries logical archive bytes.

Verification cursors and indexes use the artifact cipher. The reader
retains at most three plaintext pages per open artifact and clears them
on close. A WAL-only mount protects the log and leaves these durable
artifacts to volume encryption. The retained-transfer tests cover
cross-key recovery, interrupted transfers, duplicate chunks, wrong
keys, modified ciphertext and fresh nonces on a retried write.

The local writer seals 64 KiB blocks, including the final short block,
and authenticates rewritten offsets with new generations. A replacement
gets a new key. A rename retains the original key. An atomic writer holds
one plaintext tail and a block buffer. The namespace shares one read
buffer across files and retains lengths, keys and rewrite counters until
the last lease closes. The storage interface exposes logical offsets and
lengths for checkpoint publication. It disables direct scratch path fallback.

The [shared block spool](lib/platform/src/scratch.zig) allocates no
rewrite counters for append-only files. A rewrite allocates a 1 KiB group
of 256 counters on first use. Budget for the allocated groups and the
pointer array through the last rewritten group. This trades a larger first
allocation on small patched files for lower memory use on sparse rewrites
of large runs. Truncation retains counters for recycled offsets.

The namespace supplies the allocator for this metadata when opening the
writer. Before rename, `sealForPublication` seals the tail, moves the
key and counters into the namespace entry and closes the writer to further
operations. A failed sync or rename destroys the unpublished entry.
A bounded allocator test models three rewritten groups in an 8 GiB run
of 8 KiB pages within 64 KiB of counter storage.

Stripped Debug tests verified atomic aborts, cross-block patches, replacement
key isolation, missing or damaged ciphertext and LSM reopen under a live
lease. Lake integration tests checked the physical overlay file after
copy, append and rename. They also resumed a fused vector build after
interruptions at the source and clustering checkpoints.

[Bulk vector partitions and samples](lib/vectorindex/src/bulk_spool.zig)
and [identity census runs](lib/vectorindex/src/bulk_identity.zig) use
immutable sequential scratch files. Each file has a fresh key. Its owner
holds the expected length and block size in memory. The writer reserves
16 bytes per buffer for authentication and seals the final short block
on finish. Sequential reads, compact routing and checkpoint publication
authenticate the same blocks. File names and lengths remain visible.

The fused source stage keeps the same scratch owner until clustering
finishes. A remote resume authenticates the stored lake objects and
writes fresh local ciphertext. No scratch key enters the checkpoint.
Stripped Debug tests checked cross-attempt replay, truncated samples,
identity corruption, cleanup and a 65,536-row build with 768-dimensional
vectors under a 16 MiB tracked allocation limit.

A stripped baseline ReleaseFast run of `bench_build_quality` with
`spool_lloyd` built and published 32,768 synthetic 64-dimensional vectors
in 265 ms with 23.2 MiB peak tracked allocation. The benchmark transforms
raw input before spooling, as the lake producer does. At 512 probes it
scored every vector for each of eight held-out queries and matched all
800 exact L2 neighbors, including after a separate process reopened the
index. This single run checks exhaustive scoring and persistence. It
does not measure approximate recall or isolate encryption overhead.

### Protected filesystem artifact roots

Local scratch protection ends at publication. The
[filesystem artifact store](pkg/antfly/src/serverless/artifacts/fs_store.zig)
can independently protect a new root with `FsStore.createProtected`.
The caller supplies a trusted owner and a wrapping provider. Recovery
uses `openProtected` with the same owner and the retained `artifact.key`.
Keep the envelope, lock file, upload inventory and objects together.
Ordinary filesystem opens reject a root with either enrollment file.
Creation refuses an existing directory. There is no automatic conversion
of older plaintext roots.

The [artifact codec](pkg/antfly/src/serverless/artifacts/protected_file.zig)
and LSM runs share [authenticated pages](pkg/antfly-embedded/src/common/authenticated_pages.zig).
Ordinary and scoped uploads encrypt directly into the atomic staging file.
Object keys bind the complete logical ID, including the domain and attempt
for scoped uploads. A fresh publication salt separates writes. The footer
authenticates the length and first 20 bytes. Remaining pages hold up to
4 KiB each with 16-byte tags. Range reads authenticate the footer and
touched pages. The budget includes the footer and excess page traffic.
Full verification also compares the plaintext SHA-256 with the ID.
Content digests, equality, lengths, paths and fencing metadata remain visible.

`keyDependency` identifies the mounted envelope and wrapping key.
`rewrap` verifies the replacement before atomically switching envelopes
under a file lock. It rejects a stale envelope or a different owner.
Use an exclusive handle and reopen other handles before collecting live
dependencies. Retained copies may still need the prior wrapping key.

Stripped Debug tests reopened inline and paged lake checkpoints, recovered
with only a successor keyring, rejected changed pages and cross-attempt
substitution, and exercised range budgets with the keyring removed after
open.

#### Configuring a protected filesystem object store

Provision a new directory on the artifact volume. Its parent must exist.
Use a keyring outside that volume. Store the command's output as the
namespace on every owner of the same root.

```sh
antfly storage provision-artifacts /srv/objects/private --keyring /run/keys/objects.json
```

The connection root joined with the artifact prefix must name that exact
directory. The prefix defaults to `native-lake-indexes`. A distributed
deployment needs the same durable mount at the same path on every owner.
The configuration alone cannot establish filesystem sharing, locking or
durability across hosts.

```json
{
  "storage": {
    "engine": "local",
    "local": {},
    "artifacts": {
      "connection": "private",
      "bucket": "indexes",
      "prefix": "private"
    },
    "artifact_protection": {
      "namespace": "<64 hex digits returned by provisioning>",
      "keyring_path": "/run/keys/objects.json"
    }
  },
  "connections": {
    "private": {
      "kind": "external_io",
      "capabilities": ["storage.primary"],
      "external_io": {"protocol": "filesystem", "root": "/srv/objects"}
    }
  }
}
```

The [filesystem client](lib/objectstore/src/filesystem.zig) resolves the
root key at mount. Its [object codec](lib/objectstore/src/protected_objects.zig)
derives page keys from the bucket and full object name. Both in-memory
and streamed uploads seal the payload, content type, length and SHA-256
ETag before the staging file becomes visible at the destination. The
logical metadata follows the payload so uploads can hash and seal in
one pass. Conditional reads and verified index ranges authenticate the
metadata and requested pages on the same open file. The artifact read
allowance covers physical reads including partial pages and tags.

The API server's lake provider transport holds one unwrapped KMS data
key in memory for the filesystem root record. Readers share that key
only when the keyring path, complete keyring bytes, associated data
and wrapped key match. Each open still loads the keyring, authenticates
the marker and checks its namespace. Concurrent opens share a fresh key
only after all three checks succeed. A changed binding wipes the previous
entry before contacting KMS. A denied unwrap fails the request and the
next open can retry. A failed marker open or an unreadable or malformed
keyring also clears the entry, even if the failure precedes the unwrap.
Restoring identical files then requires fresh KMS access. Switching to
a local provider clears the entry as well. Other transport owners and
standalone tools perform their own unwraps.

**Revocation requires stopping all owners of the mounted key.** Changing
IAM permissions or credentials alone leaves keys already held in memory
usable. Shutdown clears the entry after borrowers finish. A cold restart
requires access to KMS again.

With the [lake recovery test](e2e/antfly/test_lake_sql.py), five warm
readiness checks paired with ranked searches issued 30 additional KMS
decrypt requests before reuse and zero afterward. Four concurrent
readers after a keyring rewrite issued one decrypt. The same test
rejected a second root's valid marker twice, with a fresh decrypt each
time. After a malformed keyring, damaged marker or successful switch
to a local key, restoring the original files while KMS denied access
yielded no search results and failed the query. Reauthorizing KMS
restored the original ranking. These are request counts and recovery
checks from stripped Debug builds on macOS arm64 using a local signed
KMS emulator. To repeat both HTTPS and strict post-quantum cases, set
`ANTFLY_BIN` to the CLI and use the same `ANTFLY_KMS_TEST_TLS_*` settings
as the packaged KMS test. Run `test_lake_kms_mount_reuses_authenticated_unwrap`
in the lake recovery suite.

The artifact adapter discovers the filesystem provider from the mounted
object client. Owned and borrowed clients use the same setup for local
inventory and authenticated reads. Custom transports keep their own I/O
path. Only a direct filesystem client without an object codec can grant
hard-link access to a query repository. Offline verification creates one
codec per protected object root and checks every object under its own
bucket and name.

The configuration covers objects routed to this connection, including
native lake indexes and retained query chunks. Protected query repositories
use chunk publication because linking a local inode would preserve its
source representation. Retained locators pin the connection, root, bucket,
prefix and namespace. They contain no keyring path or secret. External
source files, local database directories, downloads, disposable read
caches, path names, upload inventories and file sizes need separate
protection. Continue to encrypt the underlying volumes.

Raft and QuePaxa use the same catalog handlers for source ownership,
reader leases and retained generation cleanup. Lifecycle writes require
the internal administrative grant and an exact revision. QuePaxa retries
a proposal only when the catalog confirms it was never applied.

The [lake recovery test](e2e/antfly/test_lake_sql.py) passed on macOS
arm64 with stripped Debug CLI `419977bf2cbb` for both Raft and QuePaxa.
Each cluster used three metadata and three data processes sharing a local
filesystem. The test killed all six processes before each of three
restarts and queried through a different data node each time. Rewrapping
preserved object bytes and the published revision. Switching to a
rekeyed copy published a newer revision with the same five ranked IDs.
The last restart recovered that revision with the predecessor directory
and keyring offline. The external Parquet source stayed online. Multi-host
filesystem durability and locking still require separate qualification.

#### Encrypted lake range cache

The [serving cache](pkg/antfly-embedded/src/serverless/query/lake_serving_cache.zig)
shares object ranges across tables. To retain ranges across restarts,
configure an absolute path to a dedicated wrapping keyring on each node.

```json
{
  "lake_cache": {
    "root": "/var/lib/antfly/cache/lake-ranges",
    "keyring_path": "/run/antfly/keys/lake-cache.json"
  }
}
```

The cache creates a private `encrypted-v1` subdirectory. It acquires
the owner lock there and opens [one envelope](pkg/antfly-embedded/src/common/lake_cache_key.zig)
bound to the canonical path. The mounted key supplies separate keys for
filenames, payloads and the restart inventory. The worker seals each
queued range in place with AES-256-GCM before opening a temporary
file. Each range costs 56 bytes above its payload, including the eight-byte
marker, 32-byte salt and 16-byte tag. The authenticated
identity includes the full cache key. The filenames expose eviction
priority and equality within this owner. File sizes, counts and timing
remain visible. Keep the volume encrypted.

A cold hit authenticates one bounded range into memory and checks the
provider digest when available. Encrypted ranges never use direct file
mappings. A failed integrity check evicts the range. A failed key mount
leaves the disk tier unavailable and queries use memory and source reads.
Check `antfly_lake_cache_disk_hits_total` and
`antfly_lake_cache_disk_init_failures_total` after startup.

Without a cache keyring, a node configured for artifact protection,
primary, snapshot or Lite keys, managed fields or grants, or a keyed
replication spool reports `LakeCacheEncryptionRequired` and uses memory
and source reads only. Servers without node configuration behave the
same way. Unprotected nodes can still map plaintext entries directly.
Enrollment leaves earlier plaintext files untouched. Retire those files
separately after stopping their owners.

The cache is disposable. Exclude it from backups. Changing the active
wrapping key alone leaves an existing envelope dependent on its former
key. Revoking provider access alone does not invalidate a running cache.
Stop the owner to clear its mounted keys. To change the data key or move
the cache, discard just the encrypted cache directory while stopped and
let the node rebuild from source.

To rotate only the wrapping key, stop the reader and use the absolute
configured cache root. Keep the old and new keyrings available until
verification and restart succeed.

```sh
root=/var/lib/antfly/cache/lake-ranges
old=/run/antfly/keys/lake-cache.json
new=/run/antfly/keys/lake-cache-next.json
antfly storage verify-lake-cache-key "$root" "$old"
antfly storage rewrap-lake-cache-key "$root" "$old" "$new"
antfly storage verify-lake-cache-key "$root" "$new"
```

Both commands require the existing owner's exclusive lock. The JSON
report identifies the root by its authenticated owner digest, reports
the envelope scope, revision, wrapping key ID, cipher and SHA-256, and
classifies recovery as `disposable`. This verifies the key envelope.
Readers authenticate individual ranges on demand. Rewrap checks that
the new provider recovers the same cache master before replacing the
marker atomically. If interrupted, run verification with each ring
before retrying. Configure `lake_cache.keyring_path` to point at the
verified ring before restarting. Check that the disk tier becomes ready
on each reader. Successful source reads alone cannot prove recovery.

Include externally keyed readers in the
[local and fleet retirement inventory](../docs/reference/backup-preflight.md#disposable-lake-range-caches).
The packaged standalone, Raft and QuePaxa cold restart tests check that
the old wrapping key blocks retirement before rewrap, stale marker pins
fail verification, and the replacement clears the old key while retaining
the AES-256-GCM payload dependency.

[Cache startup and cold-read tests](pkg/antfly/src/api/lake_sql_integration_test.zig)

The [encrypted cache drills](e2e/antfly/test_lake_sql.py) cover standalone,
Raft and QuePaxa. They check recovery after wrapping-key rotation, rejection
of the old keyring, unchanged cached range digests and the returned rankings.

The six [KMS cache rotation cases](e2e/antfly/README.md#strict-post-quantum-kms-recovery)
cover standalone, Raft and QuePaxa over HTTPS and strict hybrid TLS.
An earlier run used a distinct KMS key for each reader. Denying
Decrypt while allowing Encrypt left the old
envelope intact. Denying Decrypt after rotation made the retirement
audit return `unverified`. With access restored, the audit cleared the old
local key and retained the payload cipher dependency.

After a cold restart, six ranked searches per reader produced disk hits
and exactly one KMS decrypt per reader across the restart and searches.
Strict runs used ML-DSA-87 certificates and SecP384r1MLKEM1024 for every
KMS request. The classical-only proxy received no key request. These
tests use synthetic identities and a loopback KMS emulator. Verify
production IAM and mount access separately.

#### Diagnosing a failed artifact mount

Before retrying recovery, compare the configured mount, namespace and
keyring with the verified inventory for the selected copy. Preserve the
original envelope. The following startup errors were observed in isolated
recovery tests with stripped Debug CLI `5f4f0273e7d9` on macOS arm64.

| Error | Condition tested | Recovery check |
|---|---|---|
| `FileNotFound` | Active root offline | Check the volume mount and path before provisioning anything. |
| `Unavailable` | Keyring lacks the envelope's wrapping key ID | Restore access to the required key version. |
| `CorruptInput` | Matching key ID with different key bytes | Verify the key material and envelope integrity against the recovery inventory. |
| `InvalidArtifactKey` | Authentic predecessor envelope and keyring paired with the active namespace | Restore the matching envelope for this root and verify its namespace. |

These conditions can share errors with other startup failures. The test
exercised each condition in standalone mode and on one metadata and one
data process per cluster backend. It verified that startup failed without
creating a missing root or changing any file hashes in the mounted root.
After restoring the correct inputs, the same publication and ranked IDs
were available. The standalone cases included upgrades from both the
current plaintext writer and v0.3.10.

#### Rotating the artifact wrapping key

To rotate the wrapping key, quiesce owners, retain the old keyring for
recovery, and run the following command once.

```sh
antfly storage rewrap-artifacts /srv/objects/private "$NAMESPACE" \
  /run/keys/objects.json /run/keys/successor.json
```

Install the successor keyring on every owner before restarting. Rewrap
keeps the namespace and existing object bytes stable. Keep the envelope
and lock with each retained copy. Older copies may require the previous
keyring. This policy rejects S3 and GCS placement. Existing plaintext
objects and data-key replacement use the offline copy procedure below.
Remote object encryption and fleet coverage require separate qualification.

#### Copying a filesystem artifact root

Use an immutable snapshot or stop all writers, collection and envelope
rotation for the whole operation. Drain retained hard-linked query
generations before migrating. Resolve pending uploads and check the
catalog against the source inventory. Keep both volumes encrypted, with
enough space for a complete second copy. Use absolute paths and a new
destination outside the source tree, with an existing parent directory.

```sh
antfly storage encrypt-artifacts /snapshots/plain /srv/objects/private /keys/first.json
antfly storage rekey-artifacts /srv/objects/private "$NAMESPACE" /keys/first.json /srv/objects/replacement /keys/next.json
```

The first command accepts released `AFOBJ001` filesystem objects. The
second authenticates a protected source using its namespace and keyring.
Set `NAMESPACE` from the first report when running the commands in sequence.
Each creates a fresh data key and namespace, streams committed objects,
checks logical SHA-256 ETags and preserves their content types. Operational
inventory, locks and upload floors retain their filesystem representation.
The commands reject symbolic links, unfinished uploads and files under
`native-query-links`. The optional `--max-input-bytes N` bounds source
file bytes, including metadata, and defaults to 64 GiB.

The copier reopens the staged root, runs the complete artifact audit,
checks source file generations again and publishes by atomic rename
without replacing an existing destination. Save the JSON result as
[retirement evidence](../docs/reference/backup-preflight.md#filesystem-artifact-and-logical-replication-roots).
After an interruption, inspect any published destination before retrying.
An unpublished `.antfly-object-copy-*` directory is incomplete and must
never be mounted. Retry from the unchanged source with a fresh destination.

This operation copies storage only. It leaves the source and catalog
untouched. Existing lake locators pin both location and namespace and
cannot follow the copy automatically. Retain the old root and its keys
until dependent generations expire or are rebuilt and republished for
the new location. Verify recovery and account for both copies before
retiring keys. Replication spools use a separate identity and are outside
these commands.

#### Migrating the local plaintext lake catalog

For standalone and embedded databases that used the default local lake
store, stop the database, drain linked queries and take a consistent
snapshot. Run `encrypt-artifacts` on the original `artifacts` directory
or its snapshot. Keep the original at its cataloged path on an encrypted
volume. Configure the new filesystem connection as above. Use the same
bucket name as the released store. For example, after copying
`/srv/antfly/artifacts` to `/srv/objects/private`, set these fields in
`storage` and supply the namespace from the verification report.

```json
{
  "artifacts": {
    "connection": "private",
    "bucket": "native-lake-indexes",
    "prefix": "private"
  },
  "artifact_protection": {
    "namespace": "<namespace returned by encrypt-artifacts>",
    "keyring_path": "/keys/first.json",
    "collect_plaintext_root": "/srv/antfly/artifacts"
  }
}
```

The optional `collect_plaintext_root` authorizes cleanup only. Use the
canonical absolute path after resolving directory aliases. The path must match both the original version 1 catalog locator and the local
data directory's `artifacts` child. The collector requires the original
bucket and store identity. It cannot provision a missing predecessor, link
new generations there or upload object payloads. New query cleanup
checkpoints use authenticated pages in the active bucket under
`retired-plaintext/<old-store-identity>/`. Locks and operational upload
inventory can still change on the old volume. A missing root or keyring
defers cleanup.

Restart and wait for a new ready index revision. Keep the external source
available during the rebuild. After the old catalog references and
retention windows drain, remove the cleanup setting. Independently
account for residual plaintext files, snapshots and backups before
decommissioning their volumes. The collector does not erase the original
directory. This option never enables plaintext query serving, publication
or distributed mounts.

The macOS arm64 standalone upgrade test passed with a plaintext
`AFOBJ001` index created and queried by the released v0.3.10 CLI
(SHA-256 prefix `158465942293`). The stripped Debug CLI `d18931fb6903`
migrated the store and published a newer full-text revision with the
same five IDs in rank order. The test checked encrypted cleanup
checkpoints and cold recovery with the plaintext directory offline.
It then removed collection authority, rewrapped the original data key,
switched to a separately rekeyed copy and recovered the same results
with both predecessor directories and the prior keyring offline.
The external Parquet source remained available throughout.

Set `ANTFLY_RELEASED_LAKE_BIN` to the released CLI and `ANTFLY_BIN` to
the candidate CLI to run the `released-upgrade` case of
[`test_protected_lake_index_survives_rewrap_and_cold_restart`](e2e/antfly/test_lake_sql.py).
Without a released CLI the suite still exercises migration using a
plaintext fixture created by the candidate.

#### Switching protected lake publication roots

After verifying the rekeyed copy, keep writers stopped while installing
the new configuration on every owner. Keep the previous connection and
keyring available. The following fields under `storage` switch publication
to the replacement and preserve access to the previous protected root.

```json
{
  "artifacts": {
    "connection": "private",
    "bucket": "indexes",
    "prefix": "replacement"
  },
  "artifact_protection": {
    "namespace": "<replacement namespace>",
    "keyring_path": "/keys/next.json",
    "retained": [
      {
        "connection": "private",
        "bucket": "indexes",
        "prefix": "private",
        "namespace": "<previous namespace>",
        "keyring_path": "/keys/first.json"
      }
    ]
  }
}
```

The retained list accepts up to 256 protected roots. Specify the original
prefix, including `native-lake-indexes` when it was implicit. Each entry
requires a distinct namespace and connection/prefix pair. Historical
reads match the namespace, bucket, connection, prefix and resolved root.
The collector also checks the catalog store identity and requires an
existing bucket. Builds cannot select a retained namespace.

Restart owners and wait for publication on the replacement before
directing indexed queries to it. A changed store identity requires the
index coordinator to rebuild and publish from the source. Keep the source
available and allow time and disk space for the rebuild. Check results
after a cold restart. Keep predecessor mappings until leases, pending work
and collection have drained. Removing a mapping early can strand cleanup.
Account for offline copies separately before retiring keys. This procedure
does not redirect plaintext locators or migrate active cursors.

The stripped Debug [packaged test](e2e/antfly/test_lake_sql.py)
publishes a full-text index over Parquet, checks the physical object
framing after a forced shutdown, rejects a mismatched namespace and
verifies rewrap leaves every payload unchanged. The same index revision
and ranked IDs survived cold restart with only the successor keyring.
After a data-key replacement and configuration change, the server
published a newer ready generation in a new upload domain. The same
ranked IDs and new revision survived another cold restart with the
predecessor directory and keyring offline. A separate native test
deleted an object from the predecessor while the same ID remained
readable on the replacement.
The native repository tests also retrieved a retained row and queried its
original text index after local manifest or vector metadata loss. These
checks cover a local filesystem. Shared-volume and multi-host recovery
still require qualification.

Use [retained root verification](../docs/reference/backup-preflight.md#filesystem-artifact-and-logical-replication-roots)
for both filesystem artifact stores and replication spools. The read-only
commands authenticate the configured namespace and report the concrete
wrapping key, root data-key ID, envelope cipher and observed page ciphers.
The local and fleet retirement tools reconcile those dependencies against
independently pinned inventories. Use the complete `artifact-data:v1:`
identifier from `data_key_id` to trace the underlying root key through
envelope rotation. The verifier rejects conflicting data-key IDs for
one namespace even when both the tree and envelope digests have changed.

Use the [artifact recovery check](../docs/reference/s3-storage.md#recovering-filesystem-artifacts-and-replication-spools)
to require a fresh authenticated scan of every restored root. Run
[`verify_artifact_recovery.py`](../scripts/verify_artifact_recovery.py)
with an independent inventory digest, a separate restored directory per
copy and its generation's keyring. Restored directories must have distinct
filesystem identities from each other and all visible source roots. Each
restored file must have a single hard link. The command checks the input
files and mounts again before returning one report across all supplied
scopes. Version 7 and 8 fleet plans require this report alongside the earlier
recovery checks.
Versions 3 through 6 accept it independently. The operator still needs
to account for every live owner, retained copy and cloud snapshot.

The [packaged recovery cases](e2e/antfly/retained_root.py) used stripped
Debug CLI `5abc0b4a8f5b` to reopen historical and rewrapped copies
of lake roots and a PostgreSQL 18.7 logical replication spool. For both
formats the drill rejected a hard-linked historical envelope, then
accepted an independent copy with identical bytes. The version 3 fleet
check found the old wrapping key on the historical copy alone. Both
copies still required the original data key. The lake drill also restored
a fully rekeyed third root, which required neither old key. These local
drills used separate keyring files under the same OS identity. Production
recovery permissions and remote restore provenance require independent
verification.

#### Replication spools

[Replication spool encryption](CDC.md#replication-spool-encryption) uses
the protected filesystem store for logical replication and retained CDC
payloads. Set `pgwire.replication_spool.keyring_path` on all participating
data and metadata nodes. The shared namespace incorporates both the
inventory incarnation and a MAC under the mounted data key. A valid
envelope from another spool cannot claim the configured namespace.
Wrapping-key rotation preserves that namespace. The keyring is consulted
during provisioning, mount and rotation. Individual reads and writes use
the mounted key.

For offline plaintext migration use `storage encrypt-pgwire-spool`. For
data-key replacement use `storage rekey-pgwire-spool`. Both require the
existing mount namespace, stopped owners and a new destination directory.
The [copy implementation](pkg/antfly/src/serverless/artifacts/root_copy.zig)
shares the lake staging, tree scan, input limits and publication checks.
The spool adapter reads protected pages or plaintext in bounded chunks
and seals the destination under the original content ID. The destination
audit verifies each payload digest before publication. The source remains
intact and must be tracked through cutover and disposal.

The successor inventory stores `ASI3`, the 32-byte logical namespace of
the source slot seals and a 32-byte HMAC-SHA-256 tag. The new root key
authenticates the domain `antfly/pgwire/spool-successor/v1`, a zero byte,
the magic and the logical namespace. Configure the returned tag as the
new physical namespace on every owner. Mounting verifies both the tag
and configured pin before exposing the logical namespace to replication.
This preserves previously acknowledged progress and upload fencing
across repeated copies. Never operate both generations concurrently.

[Packaged replication tests](e2e/antfly/test_pgwire_replication.py)
with stripped Debug CLI `6cd383649114` checked offline conversion of an
880,000-byte plaintext object and subsequent data-key replacement.
It rejected corrupt payloads, exceeded input limits and stale namespaces. PostgreSQL 18.7 resumed
after a crash during which the stopped spool was encrypted or rekeyed.
Both cases moved the original directory offline before restart and the
rekey case also removed the original keyring. Committing a prepared
transaction delivered its marker once without replaying acknowledged
rows. The plaintext writer was the current build. The v0.3.10 release
predates the spool provisioning command.

Stripped Debug tests checked physical ciphertext, payload stability across
rewrap, namespace substitution and stale writer rejection. PostgreSQL 18.7
clients resumed after a crash and rewrap, and across Raft node changes and
a range split and merge. A protected QuePaxa cluster rejected both a
stale keyring after rewrap and a stale mount pin after rekey. All three
data nodes reopened with the correct configuration in each case.
The [cross-node replication test](e2e/antfly/test_pgwire_replication.py)
also passed with PostgreSQL 18.7 and stripped Debug CLI `9755852193b5`
on a local QuePaxa cluster with three metadata voters, three data voters
and a shared encrypted spool. After the first data process was killed,
the second rejected an invalid credential and a different slot owner.
The original owner recovered the same confirmed LSN, read the first row
and received the next transaction once without replay of the first.
A scan of the stopped voter's replica directory found no raw or
base64-encoded copy of the first row's content. This drill retained the
original membership and filesystem.

A separate PostgreSQL 18.7 drill on stripped Debug CLI `c06e3e18cecd`
resumed the stream on a second QuePaxa node and triggered a size-based
split. The reader received all 48 seed rows and subsequent writes on
both sides exactly once. The test inspected both groups on all three
stopped data replicas, scanned for selected raw and base64 row markers
and counted 52 rows after cold restart.

A repeat with encrypted API sessions caught a split during dispatch of
a consumer acknowledgment. The old route could no longer finish the
request, and the pending acknowledgment prevented installation of the
successor. The handoff now validates the predecessor against the current
route and reads its grant. An undispatched update can be cancelled by
its exact sequence. An in-flight acknowledgment or lease renewal can
repeat the original conditional update only when the grant still shows
the expected prior value. Recovery requires an independent grant
observation before recording the outcome. An accepted receipt cannot
be resubmitted. The rerun exercised the interrupted acknowledgment and
completed delivery, the offline scan and the cold read.

This split used full replica identity without coordinated constraints.
Automatic QuePaxa splitting skips tables that require coordinated
integrity handoff because the source and destination cannot prepare it.
The online merge contract requires distinct physical namespaces, which
split siblings do not have. QuePaxa merge during streaming, voter
replacement and loss of the shared mount remain unverified.

## Proposed native protection

| Selection | What Antfly would persist | Query and recovery behavior |
| --- | --- | --- |
| Backup or portable Lite database | An authenticated, versioned encrypted archive or file with a wrapped data key | A copied file requires an authorized key to inspect its contents or restore it. A backup can use a recovery key independent of the live cluster. |
| Document or relational table | Encrypted documents or rows and all owned indexes, enrichment artifacts, history and temporary copies | An authorized engine decrypts internally. Existing filters, joins, constraints, full-text search and vector search retain their semantics. |
| Relational column or document field | A typed value protected with randomized authenticated encryption | Managed decryption requires a separate grant. The rest of the row or document remains usable. Apply the same rules to SQL, document APIs, changefeeds, exports and background jobs. |
| Index or enrichment artifact | Encryption inherited from its inputs, with an optional separate key for a different owner or retention period | The owner can select an index or artifact independently. Changing its storage key must preserve the access restrictions of every source. |

A table may share a WAL, Raft log, or storage file with other tables. A per-table guarantee therefore requires encrypting sensitive payloads before they enter a shared plaintext log or placing those records in storage protected by the appropriate key. Cover primary keys that contain user data, secondary keys, old versions and replay records. Document any identifiers, sizes or access patterns that remain visible. Inventory each engine separately before advertising coverage. [Local storage](STORAGE.md) · [Lite](LITE.md) · [Serverless storage](SERVERLESS.md)

### Protected fields and derived data

Suppose `patients.notes` requires a decrypt grant. A user who can search for “diabetes” and see matching patient IDs learns something about those notes. Encrypting the index files on disk still permits that disclosure through the search API. A snippet can reveal the original text directly.

Exclude protected fields from indexing, enrichment and external model calls by default. An owner who authorizes a use must specify which producer can read the plaintext and which principals may query or retrieve the output. Carry the policy through chunks, embeddings, graph edges, snippets, caches and indexes built from multiple artifact streams. Enforce it before returning matches, counts or highlights. A rebuild or alias swap must enforce the same policy as the original index. [Artifact-backed indexes](../docs/guides/artifact-indexes.mdx)

Background SQL and Cypher producers share a read-only request context.
For authenticated declarations the server captures the local authorization
revision before checking the signed statement. It then resolves the current
permissions and row filters under the user manager's mutation lock. An API
key must satisfy both its own filters and its owner's filters. After query
execution the server checks the deadline, revision, owner instance and
credential validity before releasing the result to the producer. A failed
check discards the result. This check covers statement execution only.
Publication and later reads of a generated artifact need their own checks.

On stripped Debug CLI `b0fd38e7d4e9`, the one- and three-shard tests ran
on ordinary directories and encrypted APFS volumes. They registered SQL and
Cypher producers with a key restricted to one organization.
The owner's tier filter changed between writes. After restart both producers
sent only rows matching the key and the updated tier to the generator.
The user-manager tests separately covered a revision change during admission
and key deletion before delivery.

On the same CLI the Cypher write tests checked transaction receipts before
checking dependent artifacts. A relationship creation populated both the live
traversal and the Cypher snapshot. A node update and a second relationship
creation each rebuilt the live traversal on one and three shards. These tests
cover graph transaction routing on an encrypted volume. They do not establish
application-level encryption of the graph index.

The [vector source tests](e2e/antfly/test_context_sources_auth.py)
passed on stripped Debug CLI `24e714692540` with one and three shards
on ordinary directories, encrypted Raft and encrypted APFS. Dense and
sparse chunk searches and a mixed public and protected vector query
produced parent ID buckets for an authorized reader. Output-only and
source-filtered readers received no buckets. A filter change and removal
during reranking blocked delivery, and a fresh request succeeded.

Background SQL and Cypher context reads run with managed-field decryption
disabled. Managed SQL rejects a protected projection during binding, and
managed point-read admission checks the same restriction before issuing a
decrypt grant. The native authorization tests verified this refusal for
a caller with an interactive decrypt grant and allowed the same caller's
public projection. Explicit
producer grants and inherited authorization for their protected outputs
remain a separate capability to implement. The stripped macOS arm64 CLI
`d1b430d28b55` passed managed document, managed relational, and ordinary
SQL enrichment regression cases. A managed document remained unavailable
to ordinary search and count requests, index creation, and producer
registration even while an authorized point read decrypted its field.

On package `e6280dd55b`, document, graph traversal and filter-query artifacts
were withheld after a source-row image changed. A fresh publication
restored eligible access, and a historical dependency report remained
withheld from the row-filtered reader. Package tests also verified that
filter-query and Cypher producers apply the declarer's row policy before
sending inputs to the generator.

Descendants can inherit exact row evidence from an unordered live filter
query when the producer captured every match and bound each source-row
image. The owner checks the recorded member count and digest before
extending the proof. Point projections and dependency reports also
require complete row evidence before serving query-derived artifacts
under a source row filter. Graph results, ranked results, and historical
query manifests with incomplete evidence require unrestricted source
access. Stripped Debug package `ae68585ac765` passed eight cases on
ordinary directories and encrypted APFS. Row-filtered readers retained
access to fully evidenced filter-query results. Point projections,
dependency reports, and reverse impact withheld graph results whose
visible members did not cover the traversal. Ranked artifacts remained
withheld from filtered readers after restart, both at the original output
and at a downstream publication. The same package passed the four
remaining source-authorization cases, including vector search and a
declarer's row-filtered context read. The context fixture activated row
evidence before creating the artifact used for its historical check.

A packaged-server test verified access after a cold
restart, withholding from a reader whose filter excluded one matched row,
and withholding after a source-row image changed. Transitive graph and
ranked query membership evidence remain open. The graph regression checks
that a row-filtered reader can see the descendant document's public fields
while its derived artifact and dependency report are withheld, including
after a cold restart. The ranked snapshot regression checks the same
withholding even when the row filter allows the returned hit. The
reader's access to that hit does not establish access to the corpus that
determined its ranking. Artifact index admission compares the query's
catalog to the same projection of the current owner record. The table
identity, alias targets, and producer definitions must match the versions
that admitted the query. The stripped macOS arm64 CLI `3a8d76f1fbb7`
passed the five projection, row-image and ranked cases in one run.
The remaining context-source case hit a Raft readiness timeout during
a write in that run and passed when rerun in isolation.

The [context authorization suite](e2e/antfly/test_context_sources_auth.py)
also runs against split servers with separate Raft primary, apply,
snapshot transfer and WAL keyrings. Select `-k encrypted-raft` with the
packaged CLI. After shutdown the fixture verifies the wrapping key,
owner and unique store ID for each primary, change journal, apply store
and WAL, including the root apply store. It scans the replica for raw
source titles. This check cannot establish protection for every encoded
representation, temporary file or transferred snapshot. Encrypted host
volumes remain required.

A producer can inherit table permissions from multiple ranked searches
and combine them with direct documents, live filter queries or traversals
over directly written edges.
Each search must name a physical full-text index on a simple primary
field. The host pins its incarnation for the read. For supported term
filters and Boolean combinations on primary fields, it also pins the
schema's published filter index. The
[context resolver](pkg/antfly-embedded/src/storage/db/enrichment/context_resolution.zig)
checks each returned corpus identity against the declared source.
Once inherited audiences activate, the resolver records the sorted,
distinct table identities in the publication fingerprint and manifest.
If any search lacks evidence, the producer cannot pass a partial set of
permissions to a descendant. Direct documents and live filters keep their
own table identities in the source frontier. A descendant inherits the
union of those tables and the ranked corpora.

When the projection reads a generated asset from a ranked hit or a
separate document, the resolver checks publication support once for
the whole operation. It combines the captured asset's source tables
with the ranked corpus. A change to either audience changes the
publication fingerprint even if the rendered bytes are identical.
An incomplete capture or missing corpus proof leaves an explicit
incomplete marker on the captured dependencies. A generated index used
to rank hits, traversals that opt into generated edges and additional
query stages still need independent evidence.

When a ranked source and a traversal share a publication, the resolver
includes the traversal table in the inherited audience even for an empty
result. Intermediate nodes can change which documents are reachable.
Access to the endpoint alone cannot establish access to the path.
The direct-edge reader excludes both field-derived and artifact-derived
edges. Focused tests cover an empty result, a two-hop path and refusal
to attest a traversal that opts into generated edges.

A top-k result never proves the entire corpus satisfies a reader's row
filter. The query records incomplete membership even when every returned
hit is visible. A descendant requires unfiltered access to every corpus.
Earlier manifests without that evidence cannot be upgraded by a read.

The stripped Debug CLI passed one directory and eleven encrypted Raft
ranked snapshot cases. The encrypted runs covered an unfiltered match,
term and Boolean filters, an unsupported predicate, two proven sources,
one proven plus one unproven source, and ranked search paired with a
direct document, a live filter or a two-hop traversal. The traversal
case confirmed that the reader could read the destination and could
not see the intermediate node. Two further cases projected a generated
note from a ranked hit or a separate document. In all five mixed
cases the reader queried the generated index before a filter restricted
the second table. The tests required denial through restart and restored
access after the restriction was removed. A reader missing the second
table grant could still read public descendant fields, but could neither
retrieve the digest nor query its generated index through an alias.

A broader directory and encrypted Raft run passed 36 of 37 cases.
The directory test of declarer policies hit a Raft apply timeout after
producer registration. A fresh run timed out before write admission.
The test now checks the new producer's output on an existing row before
writing another row. This verifies the declarer's filter during backfill.
Both storage modes passed that check on stripped Debug CLI
`54c904b21875`.

A separate encrypted Raft test paused the generator during backfill and
verified that a foreground write to the same group became readable before
the generator resumed. Both publications included the protected source for
the administrator and hid it from a reader with only the destination grant,
including after restart. The test also checked key dependencies and scanned
the stopped store for the source marker. It exercises a running producer.
It does not reproduce every admission or apply timing during registration.

Ranked search checks generated fields requested for highlights, grouped
matches and source and unit ancestors independently of the top-level
field list.
The same check covers document fields requested by a graph query or
graph retriever on the owning table. Even a manually maintained edge
can lead to a generated document field. When a named traversal requests
that field, admission checks the producer's sources and pins the graph
index generation. Public document fields remain accessible independently.
Stripped Debug CLI `3bbf520c45ce` passed this check before and after
restart with one and three shards in directories and on encrypted APFS.
These cases exercised same-table traversal with a producer reading a
second table.

For same-table generated content, document hydration carries the recorded
source audience into its own owner snapshot. This closes the interval
between reading an edge and reading a document if another publication
introduces new source dependencies. A scoped request cannot fall back to
an older wire format that omits the audience. Stripped Debug CLI
`f091afbe0b6f` passed the graph and ranked-index grant checks with one
and three shards on ordinary directories and encrypted APFS. The first
three-shard APFS run missed the initial artifact before traversal. An
unchanged rerun passed all four cases.

When a graph returns nodes from another table, each target needs
its own read permission and row checks. For explicit generated fields
in an authenticated catalog query, the coordinator checks the target's
declared producers and recorded sources before requesting documents.
The owner rechecks that audience while projecting the admitted rows.
A source table grant cannot substitute for a target producer grant.
A named MATCH can request generated fields for evaluation under the
restrictions below. Further cross-table edge expansion under this scope
remains unsupported. Public target fields and explicit
exclusions still work.

Stripped Debug CLI `40d0c303e439` passed eight [graph and ranked
search cases](e2e/antfly/test_context_sources_auth.py) on one and three
shards in ordinary directories and on encrypted APFS. A manual edge
selected the correct target even with the same document key in both
tables. Named and wildcard artifact projections returned the generated
content without the unrequested source field. Revoking the target
producer's input grant blocked both projections across restart while
public fields stayed readable. Regrant restored access. A matching
row filter on the input still blocked the generated projections.

Requests for chunks, artifacts or embeddings require access to all
declared producers. Named fields, member scans and scoped unit scans
also check the producer name when its declaration has been removed. A wildcard reads
the union of recorded source identities across the owner's publication
history, including retired producers. Shards repeat the check against
the membership at read time. They scan the membership keys without
reading individual documents. Upgrade workers first. Older workers reject
the all-producer operation and named requests retain their wire format.
A literal hint also pins the requested text index to the query catalog.

An ordered unit scan can select an extraction producer directly or
through a bound index alias. It checks the selected producer's source
permissions. A scan without either selector requires all producers.
The [hierarchy authorization test](e2e/antfly/test_context_sources_auth.py)
on stripped Debug CLI `0ec0dfc4db` covered ordinary storage and encrypted
APFS. The fixture combined two PDF pages with a summary derived from a
separate private table. Granting access to that table
enabled the broad scan. Revoking it blocked both the broad scan and
the named private producer immediately and after restart. The two
public pages stayed readable by name and by alias throughout.

Stripped Debug CLI `89e2df812d54` passed the five-voter QuePaxa
replacement matrix on encrypted APFS. Live drain and outage each covered
document full-text and relational secondary indexes. After replacement,
one batch changed an indexed label and deleted another row. Overlapping
cold majorities and the full roster recovered the new label without the
old or deleted labels, including after replay of the original receipt.
Local reads checked deletion on every successor. Each drill checked all
25 successor envelopes.

Stripped Debug CLI `6e8f7e9a0ef9` passed all four five-voter drills on
encrypted APFS with a second retirement audit. Each run rewrapped all
nine retained envelopes with writers stopped. The drill checked that
store IDs stayed fixed, retries left envelope bytes unchanged, and the
old keyrings failed. It replayed each sealed archive with
[`storage verify-quepaxa-history`](../docs/reference/backup-preflight.md)
before and after rewrap, checking the pinned manifest and the catalog
ready cut. It rejected altered manifest pins, successor plans, cuts and
damaged copies of journal records. The successors cold-started and
served the updated indexes. Reconciliation of 25 live stores and nine
retained copies found zero remaining dependencies in those six data
directories. Separate backup, snapshot and cloud inventories still apply.

The [local retirement audit](../scripts/verify_retained_backup_keys.py)
requires authenticated replay for each inventoried QuePaxa history WAL.
The retained copy must match the pinned manifest digest, approved cut,
plan digest, predecessor voter and group size. The fleet verifier checks
the same evidence against the independent inventory and refuses to use
an archived voter as a live recovery observation. Stripped Debug CLI
`94fc84213b2e` passed the four five-voter cases with those checks before
and after rewrap. Both three-voter compacted handoff cases reported a
dependency with the historical peer key and an unverified archive with
the wrong peer key, even though the envelope still opened.

Retiring keys for an archived voter with a snapshot requires the approved
snapshot index and transfer scope. The manifest records `snapshot` for a
compacted journal or `handoff` for an optional package preserved alongside
a complete journal. The latter still replays from the start of the WAL.
The offline verifier streams the embedded transfer
through the same key inventory reader as Raft. A WAL rewrap alone cannot
clear the transfer keys. Run `packaged_voter_recovery.py` with
`--scenario repeated-compacted` to check both dependencies independently
and exercise wrong peer and transfer keys.

Stripped Debug CLI `3f2e7538cf2c` passed document and relational runs
on encrypted APFS. In each three-voter run, the original donor retained
a complete journal and a handoff at index 4. Its replacement retained a
compacted snapshot at index 4 through cut 7. The fleet key index bound
the payload, primary and witness to the transfer key for both archives.
Removing the handoff file or its manifest entry failed verification.
The five-voter drains each reconciled 30 live and 10 retained directories
across six roots. Rewrapping cleared all 10 old directory-key dependencies.
The packaged cases had no frozen store. A separate native storage test
covered independent primary and frozen keys, missing historical keys
and rejection of the other backend's native identities for both Raft and
QuePaxa.

Stripped Debug CLI `446138dab685` passed six packaged graph and vector
search cases in directories and on encrypted APFS. Tests covered explicit
and wildcard graph fields, public MATCH documents in both directions,
and highlight fields omitted from the returned document. The graph cases
used one and three shards with revocation, restart and regrant. Focused
tests checked the full historical membership after a split and rejected a
worker read when its authorized source set was incomplete.

Stripped Debug CLI `99310c5178bd` passed nested projection tests in
ordinary directories and on encrypted APFS. A reader with restricted
source access could still retrieve the public ranked result with
ordinary fields. Requesting generated fields returned 403 before and
after restart. An ordered member scan using a text hint also required
unfiltered source access on the standalone server.

The stripped macOS arm64 CLI `689aea8fdf26` also exercised these
authorization paths with both server roots on encrypted APFS. The bound
row-image cases covered document, graph and filter-query inputs. The graph
and query descendants also reopened under their source policies after a
cold restart. The vector and ranked-search drills warm an index as an unrestricted reader, then
apply a source-row filter to the same reader. Ranked hits and highlights,
semantic and direct vector queries, and count-only requests stay restricted
across a cold server restart. The vector drill still permits a point
projection whose bound source row passes the filter. Removing the filter
restores query access. The protected-volume cases use filesystem encryption
for server state and apply the same authorization checks as the ordinary
directory cases. All 11 targeted cases passed. The separate context-source
case encountered a Raft write-readiness timeout in the combined run and
passed on an isolated rerun. Current stripped package `06fcf44cf28f`
passed all five encrypted-volume cases for bound document, graph and
query inputs, ranked snapshots and vector search. Its pgwire pgcrypto
interoperability test against PostgreSQL 18.7 also passed with the Antfly
fixture on encrypted APFS.

The stripped Debug CLI `bbe06f2fe546` also checked direct document
lookups of generated chunks, embedding metadata and exported seed
vectors. Without a bound row image, the reader needs unfiltered access
to each upstream table under the recorded and current producer policies.
A mixed projection retains independently public vectors when it withholds
a protected producer. The suite passed 11 cases together, including five
on encrypted APFS. The remaining context fixture passed on its second
isolated rerun after two Raft write preflight timeouts.
[Source authorization tests](e2e/antfly/test_context_sources_auth.py)

The [standby authorization tests](e2e/antfly/test_standby.py) also
exercise a reader who fetched a generated artifact before losing the
input-table grant. The grant is revoked before capturing the base backup.
After streaming more publications, restart and fenced promotion, the
reader retained public document bodies but lost generated projections,
chunks, embeddings, vector and ranked results, highlights, graph traversal,
MATCH, computed results and counts. Both tests passed with the stripped
Debug build from `67b453295b`. An attempted regrant on the promoted
server returned `ha_mutation_not_replicated` and the same reads stayed
restricted. This verifies revocation carried in the seed. Replication
of permission edits during active HA remains outside this coverage.

The standby promotion test on stripped Debug CLI `790008af0fd5` carried
users, policies and generated artifacts in a portable seed. The primary
then changed a source field outside the projection and moved a second
source row outside the reader's filter. After WAL replay, restart and
fenced promotion, the filtered reader saw only the unchanged artifact.
An unrestricted reader saw all three. A reader without source access
still saw the public document bodies.

With storage kernel ABI 152, standalone owners publish generated
context assets and their dependency records in the transaction that
records the pending replication effect. Native tests recovered the
outbox on reopen and replayed the same effect before and after standby
restart without duplicating it. The packaged test seeded one artifact
and replicated three later publications. With the generator offline,
it changed two source rows, restarted the standby and promoted it under
a fence. The admin recovered all four original outputs and exactly
one version each. The filtered reader saw the two unchanged outputs.
All 19 standby tests passed on encrypted APFS with stripped Debug CLI
`6879d617492c`, including the hybrid TLS cases. On stripped Debug CLI
`1de398663fad`, the admin also recovered ranked hits and highlights
for the two unchanged publications and traversed an edge from the
streamed document to the seeded one. Readers with a source row filter
or without source access received HTTP 403 for both queries before
and after promotion.

The same package also recovered a replacement publication made before
the generator stopped. The test checks both dependency versions for the
replaced artifact and one for each other artifact. A query for the new
term must find exactly the replaced artifact and highlight the term
before and after promotion.

Stripped Debug CLI `d490dab58aff` also passed the [standby graph
test](e2e/antfly/test_standby.py) on encrypted APFS. With the generator
offline, both the admin and a reader with both table grants recovered
the exact MATCH documents and computed artifact values before and after
fenced promotion. Evaluation using a generated field kept that field
out of the public document projection. Readers with a source filter or
only the output table grant received HTTP 403 without rows or computed
results.

Stripped Debug CLI `ae6c7afebada` passed the same standby drill on
ordinary storage and encrypted APFS with a public ranked result as the
starting point for reverse traversal. Authorized readers recovered three
incoming edges and a separate count-only query found one reachable row.
Both restricted readers could still run the public search. Adding the
reverse traversal or counting reachable rows returned HTTP 403 before
and after fenced promotion. This verifies denial of the entire derived
query. It does not qualify returning a filtered subset of the graph.

Context publication now journals the text document key in the same
commit as the accepted artifact, source evidence and standby delivery
record. The index reads the stored artifact on replay. This avoids
copying the generated text into the journal or requiring a second
provider call to recover its postings.

The generator outage test changes two source rows after stopping the
provider. On CLI `1de398663fad`, the primary returned four hits and
the promoted node returned two despite a caught-up replay counter.
Stripped Debug CLI `f839e9c04d80` recovered all four hits, highlights
and the three non-self graph edges on encrypted APFS. The test waits
for both indexes to report failed regeneration for both changed rows.
An unrestricted reader can still inspect the last accepted publications.
The row-filtered reader loses direct access to those two outputs. Both
restricted readers are denied ranked search and traversal.
[Standby authorization](e2e/antfly/test_standby.py)

For dense embeddings stored in the primary LSM, the primary commits
accepted vectors and their standby delivery record together. The receiver
updates coverage using its local catalog. Downstream chunkers validate
the source receipt against the stored context fingerprint and base input
without fetching the context again.

Stripped Debug CLI `6c10741cfbd7` passed the encrypted APFS promotion
test with the generator and embedder stopped. The test checks each
seeded and streamed chunk ID in search and compares the chunk text
and vectors with the primary once the local projection catches up.
Both restricted readers received only the public body and could neither
search nor count vector hits. This test covers local publication with
primary LSM storage. Ordered publication needs its own recovery test.
The separate vector store currently requires a fresh local single-shard
table without replication and cannot participate in this standby flow.

On stripped Debug CLI `3d808d196d4e`, both promotion tests also passed
with an ordinary reader granted access to both source and output tables.
That reader could retrieve ranked highlights, traverse graph edges,
read vectors and obtain exact counts. Both restricted readers received
HTTP 403 for a similarity predicate nested inside a Boolean filter,
even when the request omitted the top-level index list.

Stripped package `6c024f89c4bc` passed ranked alias cutover and vector
source-authorization cases on both directory storage and encrypted APFS.
A row-filtered reader first queried an alias backed by a public index.
After the alias switched to the artifact index, that reader received
neither highlights nor counts through the alias or the physical name.
Both selectors enforced the same rules after restart and returned the
artifact highlight to a reader with unrestricted source access.
[Artifact source authorization tests](e2e/antfly/test_context_sources_auth.py)

For an index built from a generated artifact, the coordinator rechecks
the caller’s current source-table access. Each named traversal carries
the authorized source IDs and its own index incarnation to the storage
owner. The coordinator validates all named traversals before the first
shard request. For incoming edges, including the reverse half of a
bidirectional traversal, it queries every pinned owner directly because
the incoming route cache lacks source authorization. Each owner checks
the source IDs and index incarnation under the same read lease as the edge.
An older worker cannot serve this request by dropping those checks.
Upgrade the private storage engine to descriptor 96 before using
these queries.

Stripped Debug package `d1af0986a8b9` passed one- and three-shard
tests on directories and encrypted APFS. The tests exercised outgoing
traversal, reachable membership, ranked text and graph fusion, highlights
and counts. Revocation and restart denied access. Restoring the grant
enabled these reads again. A source row filter that matches the recorded
row still cannot authorize a whole adjacency list or ranked corpus.
Vector membership through `similar` also requires source authorization.
All 16 source-authorization cases passed with a dedicated encrypted APFS
temporary directory. Two earlier suite runs stopped the missing-reference
case during a write with HTTP 409 and 503 respectively. That case passed
alone. The cause of the intermittent write failures remains unresolved.

Stripped Debug CLI `0bf7f1a16375` passed four packaged graph and ranked
authorization cases on one and three shards, using directories and
encrypted APFS. Multiple named, incoming and bidirectional traversals
were checked through grant revocation, restart and regrant.

Shortest and k-shortest paths over protected indexes require explicit
same-table start and target keys. Both prefetch and on-demand reads carry
the source audience and index incarnation. Incoming paths consult every
pinned owner because cached reverse routes lack that authorization.
Cross-table endpoints and result references are unsupported. Stripped
Debug CLI `59747ce4f1cf` passed incoming shortest-path and outgoing
k-shortest-path checks on one and three shards, in directories and on
encrypted APFS. The tests denied reads through revocation and restart
and recovered the paths after regrant.

Protected graph indexes support same-table edge patterns and MATCH with
snapshot-pinned identities. MATCH can return explicit public and generated
document fields. With an explicit positive field list, named MATCH
evaluation also checks generated fields used only for computation or
filtering. The owner loads the combined set of inputs under the same
grants. The response projects only the requested return fields.
A qualified terminal target can use a single outward hop with an
explicit anchor. Required and optional branches may bind qualified
targets. Later branches cannot expand an edge to or from an already
bound remote terminal. MATCH can compare bound identities
with `not_equal` and test for an absent edge with `not_exists`. A probe
involving the qualified target must follow a single outward hop from
the source. The target cannot start another expansion. The target's
table, row and producer grants still govern the returned document.
Protected MATCH admits document IDs and predicates on ordinary stored
fields. Before reading edges, graph traversal, shortest paths and fused
retrieval reject generated and reserved predicate paths. MATCH loads
predicate fields with the source row policy, snapshot and index incarnation
of the authorized read. The [same-table authorization helper](pkg/antfly/src/api/query_authorization.zig)
carries the row predicate, policy revision, audience, field authorization
callback and index fences into graph expansion, fused retrieval, hydration
and relation aggregation. Identity scans use the authorized row set.
Candidate retrieval retains the composite query predicate. A foreign
table still requires separate admission.

The distributed graph coordinator keeps the admitted logical and physical
target names, document admission requirement, row filter and projected
artifact audiences for the duration of one attempt. The graph retained
memory budget covers these copies. Before returning the named results,
it rechecks each admitted target and projection. A changed binding,
predicate or producer audience discards the assembled results. For local
database users and API keys with a bound user instance, target and
producer checks compare the request predicate to the current credential's
resolved row policy, including metadata references. A change requires a
fresh query. Each attempt checks its grants at the graph result boundary.

The public query coordinator retains the recorded artifact producers
through native and lake execution. At handoff it resolves their logical
names again and checks unrestricted read access against the admitted
identity and live policy. The guard runs before the stream starts or a
typed or native graph consumer receives a borrowed result. If execution
falls back to owned JSON, a failed check discards the response.

For graph queries the same handoff also rechecks foreign targets and
projection audiences. The coordinator records successful admissions
across attempts, including retries. It retains one copy per distinct
physical target and ordered field list. Repeated projections must match
the original audience. This request-wide record has a separate allocation
limit equal to the graph retained state limit. When a system catalog is
present, handoff resolves the targets at the admitted catalog revision
using fresh forward and reverse lookup caches. These checks precede
delivery and do not lock policy for the duration of a stream.

Stripped Debug CLI `909f0bbbd533` passed all ten graph cases in
[test_context_sources_auth.py](e2e/antfly/test_context_sources_auth.py)
on directories and encrypted APFS volumes. The focused HTTP tests also
changed the catalog revision or revoked a foreign grant between graph
completion and handoff. Both changes blocked delivery.

Stripped Debug CLI `3753f0812bbf` passed all 21 context source cases
on local servers, including directory and encrypted APFS variants.
The native tests separately exercise revocation after admission and all
four result handoffs.

Stripped Debug CLI `c0fe1b824af7` passed 18 [authorization cases](e2e/antfly/test_context_sources_auth.py)
on directories and encrypted APFS, including one- and three-shard graph
traversal, ranked retrieval, bound source images and vector search.
Native tests separately change grants, predicates, user metadata and
borrowed audiences between admission and the final check.

Anchor reads retain the authorized producer audience. A qualified
terminal evaluates the predicate on its own authorized row. Generated
and reserved paths remain unsupported as node predicates, including
inside Boolean expressions. Unbounded projections and generated
evaluation with whole bindings, wildcards or exclusions remain
unsupported. Legacy patterns exclude document predicates.

Stripped Debug CLI `75c9944c34b5` passed eight same-table and
cross-table cases on one and three shards, in ordinary directories
and on encrypted APFS. The tests cover matching and nonmatching
stored fields, generated-path rejection, revocation, restart and
regrant. Stripped Debug CLI `4ac15fb3913c`
verified incoming and outgoing MATCH bindings on one and three shards in
directories and on encrypted APFS. Revoking source access denied both
directions through restart. Regrant restored the bindings, and a source
row policy excluding an input denied the query.

Stripped Debug CLI `2f9261657806` verified optional remote bindings
on one and three shards in directories and on encrypted APFS. A missing
target returned null. A local match with the same key could not substitute
for the remote document. Revocation denied the query through restart
and regrant restored the remote artifact.

Stripped Debug CLI `814d1c428e66` passed four cross-table tests with
optional source branches on one and three shards in ordinary directories
and on encrypted APFS. Local and remote bindings with the same key
remained distinct, and a missing optional binding returned null.
The local row could not authorize the remote producer after revocation
or restart. Regrant restored both bindings and a source row restriction
denied the query.

Stripped Debug CLI `1f9fb185d8b9` passed the cross-table inequality
and absence checks on one and three shards in directories and on encrypted
APFS. A matching edge excluded the row. Revoking producer access denied
the projection through restart and regrant restored it. A restrictive
source row policy also denied the projection.

Stripped Debug CLI `0cffd8028834` passed four cross-table and four
same-table [MATCH cases](e2e/antfly/test_context_sources_auth.py)
on one and three shards in ordinary directories and on encrypted APFS.
The tests checked generated fields in returned documents, computed
results and filter-only inputs after revocation, restart and regrant.
A source row restriction denied all three uses. The first three-shard
APFS same-table test read before publication. After setup waited for
both independent publications, all four same-table cases passed.
Grant changes still take effect without a test wait.

A graph query can accompany named full-text, dense or sparse retrieval
or use the catalog's primary text index. Default text search, text
filters and exclusions require the physical generation of that primary
index. A predicate alone cannot supply ranked identities. Same-table
graph node admission applies the source filter and exclusion, so an
excluded destination disappears even when its anchor remains ranked.
The coordinator checks every participating index incarnation before
fanout. A traversal can start from the same table’s ranked
`$query_results` page after snapshot validation. Fused traversal
retrievers pass their authorized identities to expansion and retain
the audience and index checks. Graph metrics and unnamed dense and
sparse inputs remain unsupported for protected combined queries.

Stripped Debug CLI `25179adec5a0` passed the default text and generated
graph checks on one and three shards in directories and on encrypted
APFS. Revoking source access denied traversal through restart. Regrant
restored access, and a restrictive source row policy denied it again.
A public manual traversal remained available throughout.

A protected traversal may also reference an earlier operation in the
same request using `$graph_results.<name>`. The coordinator checks the
audience and index for each operation. It rejects dependency cycles,
invalid bindings and nodes belonging to another table before using
their keys in a traversal. Stripped Debug CLI `1f29c1e31074` passed
generated-to-manual and manual-to-generated traversals with revocation,
restart and regrant on one and three shards in ordinary directories and
on encrypted APFS.

A generated MATCH binding can feed two successive manual traversals.
The source grant and row filter apply through both steps. Tests covered
revocation, restart and regrant on one and three shards in ordinary
directories and on encrypted APFS.

When the ranked index is the only source of generated data, admission
pins both the ranked index and the manual graph generation regardless
of catalog order. Stripped Debug CLI `b69f23745ee2` passed the combined
search and highlight cases on one and three shards in directories and on
encrypted APFS. Revocation denied the combined request before and after
restart while the public manual traversal remained readable. Regrant
restored the combined response. A source row filter also denied it until
the filter was removed.

Stripped Debug CLI `1f140b0d533c` passed the combined full-text,
highlight and traversal checks in directories and on encrypted APFS
with one and three shards. The cases included revocation, restart,
regrant and denial by a source row policy.

Stripped Debug CLI `93e2745e12f8` passed combined dense ranking and
public text search on both storage
profiles. An authorized reader saw both semantic candidates and highlighted
text. A missing source grant or a restrictive source row policy denied
the combined ranking and count. The row policy remained effective after
restart. An audience covering protected artifacts now pins ordinary ranked
and membership indexes with generation metadata, even without traversal.
Focused tests check changed generations. The same CLI passed the
artifact source grant checks across standby promotion.

Stripped Debug CLI `1e69d79bbc33` passed sparse artifact authorization
with one and three shards in directories and on encrypted APFS. The fixture derives
sparse vectors from chunks of a generated statement backed by a private
source table. Authorized readers retrieved the chunk vector seeds,
sparse hits and counts, combined public dense and protected sparse
scores, and reranked results. Missing source access or a restrictive
source row policy hid the seeds and denied the ranked requests before
the test reranker received any input. The row policy survived restart
and removing it restored access. This test uses local inference fixtures.
[Graph and ranked access tests](e2e/antfly/test_context_sources_auth.py)

Forward artifact dependency reports require read access to the configured
source tables and the sources in retained manifests. They also check the
current row filters of the requesting identity against consumed rows,
missing references, and rows named by freshness changes. A request whose
row policy excludes an input receives a not-found response. The freshness
wait checks the same lineage before returning a result, including a
timeout report. This covers dependency metadata for context artifacts.
Embedded context-asset publications bind the exact stored bytes to their
lineage manifest with a SHA-256 digest in the same commit. The storage
owner can read the payload and its verified manifest from one snapshot.
Replicated context-asset publications write the same binding after their
data Raft group activates batch protocol 98. The activation checks every
applying member. The publication entry carries the selected semantics, so
older log entries replay with their original manifest format. The
standby mutation format also carries the selection. Upgrade standby
readers before the primary emits bound publications. Outputs produced
before activation need a fresh publication before they can serve through
the verified read. Authenticated document point lookups verify the
requested projection of a context asset against its bound publication
before applying source table read permissions and row filters. The owner
returns only evidence and lineage to the authenticated coordinator.
Point lookups omit context assets when the evidence is missing, the
projection differs, or a source is inaccessible. For assets that read
another producer’s output, a point lookup also checks that producer’s
recorded audience. Artifact dependency reports, including freshness
polls, apply the same producer audience check. These audience entries
identify source tables.
Serving a derived value to a row-filtered reader requires lineage that
identifies the consumed rows.

Embedded producers that read a document by key store a commitment to the
whole source row with the output in manifest format 3. The projection
revision still identifies the fields used by the producer. Changing the
captured row changes the publication fingerprint even if its projected
fields are identical. A point read that applies a source row filter
checks the commitment and filter against the same source lookup. Public
dependency reports omit the whole-row commitments. Authenticated forward
reports check the retained commitments before returning lineage, including
when a freshness wait times out. Reverse impact checks the exact retained
manifest for each reported edge and requires access to its other sources.
A shard without the private evidence read, or a result withheld by those
checks, marks the impact response incomplete. Upgrade coordinators and
storage owners together before depending on authenticated impact results.
Older manifests can carry table and row identities without a row-image
commitment.

The stripped macOS arm64 package with SHA-256 prefix `a7123a4f1ca3`
passed all six artifact authorization cases in 122.19 seconds. Its API
uses the provider's compact catalog routing for point and span reads.
The suite exercised source grants on projections and index search,
document, graph and query row-image checks, ranked descendants,
dependency reports and reverse impact. Five native artifact API tests
also passed, including the compact routing regression.
Stripped package `1b5d7fc63c29` verified highlighted search on direct
and transitive artifact indexes. Readers without the required source
access received neither highlights nor counts. A ranked snapshot
descendant returned a highlight to a reader with unfiltered source
access before and after restart. A reader with the same table grants and
a source row filter could read the selected source row, but queries for
the descendant hit or count were denied.
The same stripped package verified a generated asset consumed by a chunk
producer and then by a dense embedding index. Before and after restart,
the unrestricted source reader received hits from explicit vectors and
text-to-vector queries. A bounded count-only request returned the same
total as its corresponding ranked query without returning the hits.
Readers with an output-table grant could read the owner's public fields.
The three index requests were denied when those readers lacked source
access or had a source row filter that excluded the input.
[Context source authorization tests](e2e/antfly/test_context_sources_auth.py)

A service-only owner read can capture the rows consumed to produce the
exact upstream artifact payload from the same storage snapshot. It
returns row evidence for fully bound direct document sources and
exhaustive live filter queries. Row evidence is unavailable for incomplete
audiences, legacy manifests without row commitments, unqualified query
membership, or conflicting versions of a source row.
Manifest format 4 can retain a complete set of inherited rows and bind it
to the published output. Public reports omit those row keys and digests.
Format 4 intents require data Raft protocol 113. Standby formats 54 and 55
carry committed effects and intent batches, respectively. The replicated
producer uses the row evidence only after the owner activates protocol 113
and its attached standby readers support format 55. Older source owners
can still supply the table audience. Changes to inherited row images change
the downstream execution fingerprint even when the upstream artifact bytes
match. An owner can pass these commitments through another producer when
the bound declaration and input evidence still qualify. Point
reads and retained dependency reports can then check every inherited row
against the caller's current row filter. Histories with unqualified
entries and index-wide queries still require table-wide grants. Restored
manifests need qualified identities before they can authorize reads.
Five packaged-cluster authorization cases passed on implementation
revision `75c5917ff4`. They checked source grants and bound row images for
direct document, graph, and query inputs. Subsequent tests on the macOS
arm64 package with SHA-256 prefix `8c66f9f8754f` exercised downstream format
4 publications with direct document inputs and exhaustive filter queries.
Changing the original row withheld the stale artifact
and its dependency report, and reverse impact reported incomplete results.
The graph case checked direct inputs. [Context source authorization tests](e2e/antfly/test_context_sources_auth.py)

Cohort portable backups can carry output-bound artifact lineage as
passive records. This requires AFB reader 13. Before replaying primary
rows, managed restore checks the sources in those records against the
archive’s recorded memberships. This bounded pass uses the artifact
cursor and includes producers absent from both catalogs. It can restrict
access even when the plan has no destination mapping. Independent import
also checks each lineage batch before discarding the records. A membership
from an earlier archive cannot satisfy the current archive’s requirements.

After artifact, audience and primary row import, managed restore processes
eligible records in bounded pages to rebuild lineage. This requires data
Raft protocol 114 and standby journal reader 57.
The ordered journal retains the Raft receipt for both the audience and
lineage pages.
The verified cohort plan rebinds eligible stored source declarations by
table identity. Metadata protocol 287 permits a verified portable cohort
restore to bind a single selected table with eligible lineage.
Each restored manifest needs an injective common-cut mapping, matching
producer declarations, the exact archived output, and recorded destination
audiences. The new owner records stale lineage and requires
fresh execution to establish subscriptions and freshness. For an exhaustive
live filter query, the owner also checks the archived member count and
membership digest, then matches the archived predicate identity against
the restored dependent row and derives the destination predicate identity.
The query lineage page requires data Raft protocol 115 and standby journal
reader 59. Unmapped records and independent restores retain the existing
audience checks. The sealed-cohort owner test restored both members
of a bound query and replayed each ordered journal page twice on a
standby. The receiver retained the destination predicate identity,
member digest and terminal restore receipt.
A deployed recovery drill still needs to qualify the signed archive,
owner activation and standby replay together.

Graph traversal also records a whole-row commitment for each returned
member it fetched by key. This qualifies the reached document image.
Graph membership and generated-edge audiences use their own
authorization evidence.

Clustered query sources can bind the images of retained members read
through the primary exact-ID hydration path. The same capture can
record primary rows hydrated for SQL, Cypher and graph requests.
Ranked hits re-encoded from a search response carry no row-image
commitment. A member image binds the row used to render that member.
Query completeness, ranking and graph membership have separate
authorization requirements.

Replicated source-row capture requires durable data Raft protocol
112 on the publication owner and standby journal reader 53 on its
attached slots. A publication intent binds the row digest to the
rendered execution identity and the output digest. The accepted
publication consumes that intent in the same transaction as the
artifact. Standby format 52 carries the exact committed intent effects.
Format 53 identifies a row-evidence intent encoded as a batch. Promotion
and replay use the existing accepted-publication and upload-finalization
receipts, which require a matching intent. Readers below the active
journal version cannot fetch the new intent records. A native storage
regression replays a committed intent, reopens the standby, and verifies
that the bound artifact carries the recovered row digest. It also checks
that an execution for an older capture cannot consume the intent.
[Standby replay test](pkg/antfly-embedded/src/storage/db/relational/indexes/system_test.zig)

To qualify an upgrade, publish an artifact that reads one document by key
and selects only some of its fields. Check that a caller with a matching
source row filter can read the artifact. Then change a source field outside
the projection while keeping the filter and selected values unchanged.
The old artifact must be withheld. Republish and verify that access
resumes with the same projection revision. Repeat with an attached
standby, including replay from a seed taken before the intent and
promotion after the publication commits. Scope the result to direct
document inputs. Table-level audience entries and older manifests cannot
prove which historical row images or field grants a transitive producer
used.

The packaged macOS ARM64 server passed all three clustered authorization
cases. They exercised replicated source-row capture, suppression after an
unprojected field changed, restoration of point access after republication,
and privacy of row digests in public reports. The packaged standby test covers suppression
after a source change and promotion after successful republication. [Cluster authorization](e2e/antfly/test_context_sources_auth.py)

Authenticated native search checks the declared source audience before
executing a query that selects a context-backed index. It follows producer
inputs across tables, requires read permission on each source, and denies
index use when the caller has a source row filter. Corpus scores and
counts require an unrestricted source audience until search can authorize
the lineage of individual candidates before scoring. Selected physical
index incarnations are checked by the executor where they are recorded.

Embedded publications and replicated publications after data Raft
protocol 99 retain one historical audience entry per context artifact
and source table. The owner writes the entry with the accepted output
and its lineage. The entries include sources that returned no rows and
survive manifest pruning. A range split carries the source audience to
each child because an index can retain effects of earlier publications.
Older Raft entries replay without adding audience entries. Upgrade
standby readers before enabling protocol 99 on writers.

A certified online merge copy also carries the donor's recorded audience
at the pinned snapshot. This private AFB2 stream stays within the same
table and requires reader version 11 when it contains audience records.
The receiver adds those memberships through ordered merge pages after
its data Raft group activates protocol 100. Standby readers need mutation
format 30 to replay those pages. The receiving shard retains imported
memberships conservatively if the merge rolls back. New merge admissions
and pages carrying audience records from the retained tail require data
Raft protocol 101 and standby mutation format 31. The donor records new
memberships in the same transaction as publication. Repeated publications
with the same artifact and source table require no additional audience
record. Upgrades preserve the negotiated format of merges already in
progress.
Ordinary AFB2 backups that contain recorded audiences require reader
version 11. Restore preserves each recorded source under the archive
manifest's SHA-256 digest. Staged cluster restore copies those
memberships into the destination in bounded pages before importing
primary rows. A native snapshot with unscoped memberships uses the
verified source artifact digest. Re-export preserves an earlier archive
scope. Staged restore can bind an artifact's own-table source to the
destination owner after verifying the source namespace and, for a
portable decoder, the current manifest scope. An authenticated cluster
backup also binds sources included in the same verified cut to their
reserved destination tables. Older archive scopes and sources outside
the restored data set, including skipped tables, remain unresolved and
continue to block use of that artifact. Staged restore checks context
producers named by the archived and destination catalogs. It retains an
unresolved entry when historical access records are absent, including
when the destination omits a producer still named in the archive.
The initial artifact pass also checks document dependency state and
history keys when the staged image retains them. It probes the source
for each distinct name on the page and commits missing-access markers
with the page cursor before row replay. Recorded memberships still use
the normal archive and destination identity checks. The unresolved
entry survives later publications. Coordinate metadata
protocol 282, data Raft protocol 104 and standby mutation format 35
before starting these restores. Rebuilding and qualifying derived data
from older archives remains open when both catalogs, retained dependency
records and archived lineage omit a producer, or when evidence for an
earlier version was pruned before audience recording began.

Ordered publication promotes the durable dependency intent for a
top-level asset in the same transaction as the replicated mutation.
A follower may still be loading its local producer catalog. Skipping
promotion based on that catalog could leave the follower with the
generated bytes and no manifest to authorize their release. A focused
storage test exercises missing, stale and matching intents both before
and after catalog installation.

The [authenticated restore cases](e2e/antfly/test_context_sources_auth.py)
check a generated statement and its full-text count for portable and
native backups. Restoring both tables gives the source a new identity.
Skipping the source blocks both operations even for an administrator.
Revoking a reader’s source grant hides the statement and denies the
count while leaving the public document readable.

On macOS, stripped Debug CLI `3012b4ac2ee0` passed four standalone
cases with restart. A six-process Raft cluster used encrypted primary,
data, snapshot and WAL storage, with one shard per table and three
replicas. Each data gateway served the authorized value before backup.
The tests check restored access and revoke the local HTTP grant separately
on each gateway. They do not establish propagation from a remote issuer.
The cluster cases passed for both native restores and the complete
portable restore. The skipped-source portable job remained in
`RestoreValidationPending` for 120 seconds with index repair pending.
A focused rerun passed in 32 seconds.

On the same CLI, four three-shard Raft cases passed with both formats
and both source selections. Each backup manifest mapped the three test
keys to distinct shard groups. Each artifact used a source in a different
key range. Every gateway returned exactly the expected source marker for
each authorized document. When access was denied, public document reads
and the public full-text count still worked. The cluster tests wait for
full indexing before backup and reconcile uncertain batch outcomes by
reading the expected rows. Earlier setup runs with enrichment-only waits
reported unknown transaction outcomes or a pending publication on the
default index. With full indexing requested, the single-shard native
case also reached the 90-second setup deadline before backup. The
default index reported queryable with publication pending. Its focused
rerun passed in 36 seconds. These cases establish authorization after
successful publication. The intermittent publication and restore
validation delays and gaps in pruned history remain open.

Before a rolling upgrade, list queued and running jobs with
`GET /db/v1/restore/jobs`, following the pagination cursor. Use an
operator identity authorized to see the affected jobs. For a staged
restore begun on an older writer, request cancellation with
`DELETE /db/v1/restore/jobs/{job_id}` and poll that job until its phase
is `cancelled`. Running jobs may need to clean up hidden owners before
they reach that phase. A job that publishes before cancellation takes
effect reports `succeeded`. Inspect that destination before starting
another job.

After metadata, data and standby readers support the required versions,
submit a fresh restore against the same retained backup with a new
`Idempotency-Key`. Reusing the previous key returns the previous job
and its staging history. [Restore job API](../openapi.yaml)

Portable backups omit document dependency state and history. The exporter
checks these keys during inventory and carries an unresolved access record
for each producer with missing or incomplete membership, including deleted
producers.
AFB2 metadata precedes rows, so finding any such producer adds one inventory
pass over the same pinned snapshot before output begins. Encrypted scratch
is recreated for this pass. The export fails if the estimated missing-key
inventory exceeds 16 MiB. Online source copies keep their existing format.
This protects new exports where dependency keys survive. An older logical
archive may have discarded the only evidence of a former producer.

Direct portable restore and embedded database archive import also check
the stored producer catalog before replaying generated values. Repository
and encrypted portable manifests provide any additional producer names
omitted by older payloads. The unresolved entry is written into the
unpublished generation and retained under the destination file or volume
key. Historical native and embedded images can also identify
removed producers through document dependency state and history keys.
When those keys survive but audience records are missing, restore marks
the producer unresolved before repair. A later grant cannot clear that
marker.

For each retained publication version, portable export and historical
restore check the source frontier, document inputs, absent references,
queries and inherited table IDs against exact membership keys. The check
uses original identities at export, archive-qualified identities in a
sealed portable decoder and unbound server IDs after independent import.
A membership for another input or a newer version cannot satisfy a
missing source. This check cannot reconstruct sources absent from all
retained evidence.

Historical native restore scans verified user keys and fetches history
values separately. Each page targets 1 MiB of distinct producer names
and expected membership keys. A history record may cross the target by
up to 16 MiB before the operation fails. Embedded import collects this
evidence during replay, checks it only after the last batch and needs
the extra scan only on overflow.

Historical native and embedded database restores retain recorded
server table IDs as unresolved when there is no verified mapping to the
destination. Embedded import does this as it writes each batch. An
identity-preserving replica seed retains its existing access records.

The owner can return the union of recorded source identities for selected
artifact names in one storage snapshot. A missing entry provides no
evidence about outputs produced before audience recording began. Native
search and its statistics paths can check the recorded identities against
a supplied set of unrestricted source grants under the apply read lease.
The internal query, preflight, and query-form text statistics routes can
carry these grants. Their clients require the peer to acknowledge the
exact scope before accepting a response. Authenticated native search
collects recorded source identities from every shard for selected
artifacts and their current producer inputs, including upstream producers
on other tables. It checks those identities and the declared sources
before sending the grants to search owners. Each participating shard must
support the audience read. Search owners must acknowledge the authorized
scope before sending results.
Authorization follows full-text chunk selectors, prior group artifacts
and the producers that supply a neighbor graph. It checks every named
index source, including entries beyond the first 64. A missing neighbor
graph stops authorization. A stored commitment to the destination row
does not cover the other group members or sampled neighbors. Until their
row evidence is available, these producers require unrestricted source
row access, including when the source is the destination table itself.

Specialized distributed graph and statistics paths that cannot carry the
grant reject scoped requests. Qualifying pre-99 and portable restore
coverage remain open. Persisting the exact transitive source audience
and its field grants with each downstream publication remains open.
The storage owner records inherited source table identities in a
version 2 manifest bound to the output and writes the corresponding
audience entries in the same transaction. It verifies the entries before
serving that manifest and withholds it if restore left an unresolved
identity. Distributed writers negotiate this format through data Raft
protocol 105 and the standby reader check described below.
The storage owner exposes a private read for that capture. It returns
the generated values and source identities from one read transaction.
The response marks the capture incomplete when publication evidence
is absent, no longer matches the bytes, or lacks qualified source
identities after restore. The response carries no row-level or
field-level grants.
When capture is enabled, resolution collects the source identities of
its generated inputs and includes that audience in the publication
fingerprint. An audience change gets a new publication even when the
rendered input bytes are identical. At commit, the publication must
match both the rendered execution identity and the output digest of
the pending intent whenever it carries an inherited audience. If a
capture cannot prove its audience, the publication records an unresolved
identity. Older readers keep their existing fingerprint and manifest
format until the new capture is enabled.
Inherited-audience intents require data Raft protocol 105. Standby
mutation format 36 identifies the intent command. The primary journals
the selected effects of a Raft plan carrying an inherited audience as
standby format 37, in the transaction that commits the plan and its Raft
receipt. Standby applies those effects with the original namespace and
receipt, then advances its replay cursor in the same transaction.
Formats 38 and 39 identify a successful publication or upload
finalization that consumed an inherited intent. A standby receiving
one of these records requires the matching intent and publication
inputs before advancing its replay cursor. Data Raft protocol 106 and
standby format 40 support journaled uploads. The begin record binds
that choice into the manifest root, and recovery retains the choice
when it submits finalization or abandonment. A standby refuses a
journaled chunk unless its begin record is present. A quota refusal on
the primary creates no standby obligation. Format 41 records either a
successful finalization or the primary's exact rejection, together
with the original begin index. Replay preserves bytes for retryable
rejections and retires the upload for terminal ones. An acceptance
that fails validation on standby leaves the replay cursor in place.
Legacy uploads retain their original root and recovery behavior.
Authenticated native standby status reports advertise their supported
artifact journal format. A primary requires a fresh report for each
replication slot on its current timeline that can still stream, and a
fetch cannot return artifact journal records beyond the requesting
reader’s decoder format. Forced promotion stops when the receive log
contains an unapplied artifact journal record.

Set `ANTFLY_ARTIFACT_UPLOAD_JOURNAL=1` on data Raft members after
upgrading the group and its standby readers. The background producer
selects the journal for newly staged uploads from non-graph producers.
It checks the committed upload identity once per attempt before
sending a begin record. The producer keeps that format through chunk
sends and finalization. A retry of a legacy upload keeps its original
format, and a restart with the option disabled can still resume a
journaled upload on a group that has activated the required protocol.
Graph source-fence changes use standby journal format 42. The primary
requires readers that support this format before proposing a fence
operation. Acquire, scan, release, and activation-job changes commit with
the journal record at the primary, and with the applied LSN at the
standby. Both commits retain the original Raft term and index. Existing
non-graph upload and context journal traffic retains its format 41
reader requirement. Format 43 records the graph source seal for an
upload already marked for journaling. Its provisional participant image
lets standby replay recreate the empty prepare vote even when the seed
predates the transaction. Replay validates the upload identity, the
sealed authority input, and the physical fence digest before advancing
the applied LSN. Format 44 records the source participant's commit
activation for a sealed upload with remote authority votes. The standby
installs the durable read barrier and exact Raft receipt together with
the applied LSN. An activation for a different seal leaves the cursor
in place. Format 45 records the source participant’s terminal outcome.
Commit rechecks the accepted remote authority votes before publishing the
edge. Cycle rejection retains the rejection and terminal receipt. A
retryable abort removes the upload without retiring its candidate.
These writes retire custody and advance the standby cursor atomically.
Format 46 records an abort before the source seals its upload. It binds
the upload incarnation to the external decision owner and decision
version. The standby resolves the transaction, removes the unclaimed
upload, and advances the Raft receipt and replay cursor in one batch,
including when its seed predates BEGIN. Data Raft protocol 107 carries
this scoped abort command. Metadata protocol 283 binds the journal
choice into the prepared transaction manifest so coordinator recovery
uses the same policy. Format 47 records an authority prepare vote with
its routed namespace and exact transaction identity. A separately routed
standby can recreate the authority’s BEGIN from the journal. A co-located
authority checks the upload and binding from the source seal. The vote
and replay cursor commit together. Data Raft protocol 108 carries the
prepare command. Format 48 binds commit activation to a digest of the
prepared authority vote and, for a co-located source, to its seal. On
replay the standby checks these bindings before installing the read
barrier and advancing its cursor. Format 49 carries terminal decisions
for separately routed authorities. Commit retains the accepted vote
for source verification and releases the read barrier in the writer
that advances the standby cursor. An abort before the vote can recreate
the terminal fence on a standby seeded before BEGIN. Data Raft protocol
109 carries the scoped authority resolution command. Format 50 binds
receipt release to the retained authority vote or the exact source
upload. The standby can collect that transaction metadata after the
coordinator acknowledges it. Data Raft protocol 110 carries the release
command. Journal format 51 and Data Raft protocol 111 bind the graph
format into the upload manifest when it is created. Recovery can
identify a staged graph from the manifest before replaying its
coordinator. With `ANTFLY_ARTIFACT_UPLOAD_JOURNAL=1`, a fresh graph upload
checks the source and bound authority groups before it chooses this format.
The source requires Data Raft protocol 111 and standby reader 51. A separate
authority requires Data Raft protocol 110 and standby reader 50. A shared
group uses the source requirement. The metadata leader must report durable
protocol 283 or later for the metadata group and incarnation in the route.
The ordered writes enforce their protocol floors again. An older decoder
or an unavailable readiness endpoint selects the legacy format for a fresh
upload. A conflicting owner or metadata identity stops the attempt.
Retried uploads keep the format of the original manifest, including after
the environment setting changes. Four macOS package tests verified the
choice in the admitted transaction with a ready deployment, an older
metadata package, an unavailable readiness endpoint and journaling disabled.
A six-process test held one data voter on the older package while a current
voter led the source shard. The admitted transaction used the legacy format
and rejected a graph cycle. After the third voter reopened its existing data
directory on the current package, a fresh transaction used the standby
journal and repaired the graph. Standby failover remains to be qualified.

Run the generated publication rollout test with a current package and a
preserved package from before the readiness endpoint. It checks the journal
choice in metadata's admitted transaction, along with cycle rejection and
successful repair through the public API.

```sh
ANTFLY_BIN=/path/to/current/antfly \
ANTFLY_PRE_GRAPH_JOURNAL_BIN=/path/to/previous/antfly \
uv run --project zig/e2e/antfly pytest -q zig/e2e/antfly/test_graph.py \
  -k generated_dag_upload_journal
```

The graph WAL regression rejects a format-41 fetch of a fence record and
verifies that a format-42 reader applies its exact Raft receipt. The
storage regression exercises recovery after a failed delivery and
repeat delivery of the same record.
[Graph standby tests](pkg/antfly/src/storage/hot_standby/graph_endpoint_cleanup_test.zig)

Once data Raft protocol 105 is durable on the publication owner, the
resolver selects the qualified input reader once per resolution. It
uses that reader for every generated input in the resolution. An
unavailable capability check or qualified read fails the attempt. The
write path can negotiate protocol 105 from protocol 99 when every Data
Raft member and attached standby supports it. Inherited-audience
intents still check standby support at proposal time.
The packaged cluster test verifies that a second producer records the
original source and the intermediate table. A reader with access to
the downstream and intermediate tables can still read the downstream
public document while the derived artifact remains hidden. The reader
is also denied full-text matches and counts from the derived index.
The packaged Cypher and SQL case verifies row-policy filtering for
ordinary query snapshots. The cross-table source refresh case also
passed on the same build.
[Authenticated context source tests](e2e/antfly/test_context_sources_auth.py)

Randomized ciphertext does not support ordinary equality, range, sort or vector operations on the original value. An optional keyed equality index could support exact lookup of a normalized email address. Use a separate lookup key and explicitly disclose equality and frequency leakage. Range queries, uniqueness checks, foreign keys and joins over protected values each need an explicit supported policy. Reject unsupported definitions before accepting writes. For nested documents, define path and array semantics across whole-document writes, patches and bulk imports so a different write path cannot bypass protection.

#### Protected document point operations in embedded Zig

An embedded Zig host can create one dedicated Lite file for a document table with protected string fields. The table writes all encrypted leaves and public fields in the same document commit. Replacing or deleting a document applies to both. A caller with the table read role sees the public fields. Returning the protected fields also requires the decrypt role and the independent field key provider. [Protected document owner](pkg/antfly-embedded/src/storage/lite/protected_documents.zig)

The host configures an immutable policy ID, database, table name and ID, policy generation, catalog epoch, field name, and read, write and decrypt roles. It supplies the encrypted file provider, a separate field provider for writing or decrypting private values, and its principal-proof issuer, signing key and live authorization revision. Read and write roles apply across this table. The host can construct mounted providers with `protected_documents.Keyring`. The trusted signer pins the user’s authenticated effective roles and uses `protected_documents.principal_authority.sign` to bind a short-lived token to `policy.principalScope(.read)` or `policy.principalScope(.write)`. The table checks the token before use. Changing the enrolled field or roles requires migration to a new file.

```zig
const Table = antfly.lite.protected_documents.Table;
const patients = try Table.create(allocator, io, "patients.aflite", config);
defer patients.close();

try patients.put(write_proof, "patient-1", "{\"name\":\"Jane\",\"notes\":\"follow-up\"}");
var summary = (try patients.get(allocator, read_proof, "patient-1", false)).?;
defer summary.deinit(allocator); // {"name":"Jane"}
var full = (try patients.get(allocator, clinician_proof, "patient-1", true)).?;
defer full.deinit(allocator); // includes notes
```

This mode accepts whole-document point writes, reads, deletes, atomic write batches and scalar document transforms. A top-level field policy retains its original flat document shape. A dotted policy such as `patient.clinical.notes` selects a required leaf within nested objects. An ordinary reader sees the rest of the object, including siblings. Each key starts with an ASCII letter and contains only ASCII letters, digits or underscores. The owner accepts up to 16 path components, 256 object members in total and 256 KiB of input. Arrays and literal dots in keys are outside this shape. The protected field holds a string of up to 64 KiB. The owner creates no full-text index. Ordinary SQL, query, index, enrichment, patch, bulk import and logical backup entry points cannot open the file with a conventional Lite keyring, including the underlying file keyring used at enrollment.

For an embedded document policy, supply `fields` in place of `field` to
protect up to 16 required string leaves with the same key and decrypt grant.
For example, set `"fields":["patient.notes","patient.diagnosis"]` in the
named table's `managed_encryption` declaration. Each ciphertext
authenticates its row and path. The policy rejects duplicate paths and
paths that contain another protected leaf. Public reads omit all enrolled
leaves and keep their public siblings. Cluster enrollment requires the
[metadata and replica decoder checks](#distributed-managed-table-enrollment).

A local Python SDK smoke run on macOS used 120 rows per policy after a
20-row warmup. It kept the total protected payload at 4 KiB per row.
Median redacted reads took 175, 189 and 225 µs for 1, 4 and 16 leaves.
Median decrypting reads took 304, 332 and 431 µs. Median writes ranged
from 2.83 to 3.10 ms. This run measured sequential point operations on
one embedded owner.

A managed document writer can patch a row without a decrypt grant. Pass
native transform operations to `ProtectedTable.patch`. Public scalar fields
accept `$set`, `$unset` and the numeric operators `$inc`, `$min` and `$max`.
The private field accepts a string `$set`. The owner seals that value before
preparing the mutation. A public-only patch keeps the existing ciphertext
and works when the field provider is offline. Patch paths accept an optional `$.` prefix. With nested enrollment, a writer may update public sibling objects or replace the private leaf. Replacing or removing an ancestor or writing through the private leaf fails before the native mutation. Duplicate object keys and ambiguous path syntax are rejected. A patch leaves a missing key absent.
A nonzero expected version conflicts with a missing key.

Use `get_versioned` to read the document and its native version under the same
read proof. An optimistic write supplies that version. The native transaction
also checks the content digest before committing the complete postimage. A
stale version or rejected operation leaves the previous row intact.

```python
public, version = reports.get_versioned(read_proof, "visit-1")
reports.patch(write_proof, "visit-1", [
    {"op": "$inc", "path": "visits", "value": 1},
], expected_version=version)
```

A signed writer can use `Table.batch` to insert, replace, and delete documents
in one commit. In Python, for example, `table.batch(proof, [("p2", document),
WriteIntent("p1", delete=True)])` replaces or creates `p2` and removes `p1`.
The native owner validates every key, seals each protected value, then checks the
writer grant again before committing. A malformed document or a repeated key
rejects the batch. Each call accepts up to 1,024 distinct keys and 16 MiB of
combined key and input document bytes. Named C callers use
`antfly_db_protected_document_batch`.

For recovery, close the writer, take a physical copy of the complete Lite file, and keep the trusted policy, issuer configuration and both wrapping keys recoverable. Open the copy through `Table.open`. A host with only the authorized file provider can serve public fields. It needs the independent field provider to decrypt private values. The authorized owner caches the unwrapped field key for the lifetime of the handle and checks the principal revision on each operation. Earlier owners that support only flat fields reject a dotted policy when mounting its table. Existing flat field policies and key envelopes retain their format. Use the named directory API below for role-protected relational columns and managed archive recovery. Online policy changes and field data-key retirement remain open.

#### Protected relational point operations in embedded Zig

A host can create a dedicated encrypted Lite file with one protected `bytea` column. Its schema uses the native relational format. All columns are required. The private column has type `blob` and public columns can use `keyword`, `integer` or `boolean`. The host retains the exact schema bytes alongside its immutable policy to reopen the database. Both are bound to the file key. Each point operation addresses a native Antfly row key. Internal storage, group-source and split metadata keys are reserved. A write commits the public values and randomized encrypted binary value together in one packed relational row.

```zig
const Table = antfly.lite.protected_columns.Table;
const schema_json =
    \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{
    \\  "row":{"schema":{"type":"object","additionalProperties":false,
    \\    "properties":{"visits":{"type":"integer"},"notes":{"type":"blob"}},
    \\    "required":["visits","notes"]}}}}
;
const visits = try Table.create(a, io, "visits.aflite", config, schema_json);
defer visits.close();
try visits.put(write_proof, "visit-42", "{\"visits\":3}", binary_notes);
var visit = (try visits.get(a, read_and_decrypt_proof, "visit-42", true)).?;
defer visit.deinit(a);
```

Use `insert` to require a new row key. Use `getVersioned` to capture the row
version for `replacePublic` or `deleteVersioned`. A stale version leaves
the row and its indexes unchanged. `replacePublic` takes the complete
public projection and preserves the existing private ciphertext, so a
writer can use it with the file provider and a write grant. The native
owner serializes the final write admission with a field-rekey freeze.

Configure the read, write and decrypt roles with the catalog's immutable 32-character lowercase SQL role instance IDs. Supply a live native principal revision and SQL catalog epoch in the config. The SQL admission owner passes its captured ACL epoch to `config.sqlPrincipalScope(access, admitted_epoch)` when signing. Each operation verifies the issued scope, both revisions and the proof expiry. A membership or ACL change invalidates old proofs, including pages from a reader opened before the change. A native role with the same spelling grants no access. Passing `false` to `get` returns `public_json` and a null `private_value` and needs only the file provider and a read grant. Decrypting also needs the private column provider. An authorized read returns the original bytes, including empty values and embedded zero bytes.

The schema accepts up to 64 columns and a protected value up to 64 KiB. A `relational_indexes` entry may declare a single public scalar key. For example, `{"name":"by_visits","keys":[{"column":"visits"}]}` permits an exact lookup using `publicEqual(read_proof, "by_visits", .{ .integer = 3 })`. Each `cursor.next(allocator, read_proof, limit)` returns a page of row keys. The index shares the encrypted file and the table read grant. Writers update the index and row together. Protected keys, included columns, expressions and partial or unique indexes are rejected during enrollment. SQL primary keys, foreign keys, CHECK constraints, generated columns, triggers and enrichments are also outside this schema.

An embedded relational policy can restrict an equality index to a
separate SQL role. Set `index_read_roles` in the policy or named table's
`managed_encryption` object. For example,
`"index_read_roles": [{"index":"by_visits","role":"44444444444444444444444444444444"}]`
requires both the table read role and the named index role. The owner
checks these grants when it opens an index cursor and before returning
each page. Automatic SQL planning considers only authorized indexes.
Public columns remain queryable through the primary table. The role
attachment is part of the authenticated enrollment and travels with an
encrypted directory archive. Distributed protected table enrollment
rejects this option until it can serve the index through the same policy.

Embedded SQL can query public columns through `queryPublic(allocator, read_proof, sql, parameters)`. For example, `SELECT visits FROM vitals WHERE visits = $1` binds an integer parameter and reads one native statement snapshot. The SQL catalog exposes public columns and the virtual row identity. Private binary columns stay inaccessible to SQL projection and predicates. This entry point accepts read-only SELECT statements, disables disk spill and requires no private-column key provider. For this standalone file, use the native owner for SQL and a closed physical copy with the enrolled grants for recovery. Generic file opens and logical restore staging remain closed. [Native protected column schema](pkg/antfly-embedded/src/storage/lite/protected_column_schema.zig)

For multiple protected relational columns, declare `fields` with up to
16 distinct `bytea` column names. Include every protected column in the
schema as a required `blob`. The columns use the table's field key. Give
them a shared `decrypt_role` or assign a role to each column with
`decrypt_roles`. Each ciphertext authenticates the column name and row
key. A write supplies all enrolled values and commits them with the public
row. A public-only replacement preserves every private ciphertext.

Use `antfly.lite.protected_columns.values` for the binary frame passed to
the Zig owner's `put` and returned by a decrypting `get`. The frame includes
names and values in policy order. Its total size is limited to 64 KiB.
Single-column declarations using `field` continue to exchange raw bytes.

A local arm64 macOS benchmark used the same encrypted row in both debug
builds. The row held one 32-byte protected value and fifteen 4,000-byte
protected values. Python point reads with a grant for the short value
took 1.38–1.42 ms before ordinal projection and 88–89 µs with it. Reads
with grants for all 16 columns took 3.41–3.46 ms before and 3.40–3.41 ms
after. The ranges are medians from two runs per build, with five batches
of 320 warm reads per run.

### Named managed tables in an embedded directory

On an embedded directory root, call `antfly_db_set_protected_table_authority` with the trusted database name, proof issuer, live principal revision and SQL catalog epoch, the file and optional field keyring paths, and a signing secret supplied in a separate slice. Reinstall this process-local configuration after opening the database. The host calls `antfly_db_set_protected_table_revisions` when its principal or SQL grants change. A refreshed relational proof carries the current principal revision and the SQL catalog epoch that admitted its effective role instance IDs. Document proofs carry the refreshed principal revision and the policy’s enrolled catalog epoch.

For a relational policy declared with `fields`, the Python SDK accepts
a mapping of column names to bytes and returns the decrypted values by name.

```python
reports.put_columns(
    write_proof, "visit-42", {"visits": 3},
    private_columns={"notes": binary_notes, "attachment": attachment_bytes},
)
public_row, private_columns = reports.get_columns(
    read_and_decrypt_proof, "visit-42", decrypt=True,
)
```

The embedded SDK recovery test accepts `ANTFLY_FIELD_REKEY_ROWS` to
scale the migration. With native library `7f96ae34c2d9` on encrypted
APFS, all five configurations passed at 4,096 rows each. They cover
nested documents and one or two relational binary columns. Each case
cancelled and resumed work, rejected an older
source image, finished in pages of at most 128 rows, then restored the
successor with the new keys alone and checked every recovered value.
The predecessor archive still required its original keys.

Stripped ReleaseFast library `319943ac6408` passed the same five cases
with `ANTFLY_FIELD_REKEY_ROWS=8192` on encrypted APFS. A separate run
in the same suite set `ANTFLY_DOCUMENT_REKEY_ROWS=2049` with 4 KiB notes
and independent field grants. It checked recovery after the first 128 rows,
resumed with a one-row batch, completed the rotation and reclaimed the
retired file. Both predecessor and successor archives reopened with their
respective keys. These are [SDK correctness checks](../py/packages/embedded/tests/test_protected_tables.py).

On encrypted APFS, stripped ReleaseFast library `70ad1cb41f48` passed
the independent-grant case with 16,385 documents and 4 KiB notes.
It verified every value and version after recovering the two archives
with their respective keys. Each recovery also refused a wrong field
key without publishing the table. This fixture seeds batches of 128.
The separate 16,385-row runs using one write per transaction hit
`LiteRetirementBacklogExceeded` during setup in all five configurations
on this build, before any rekey attempt.

Stripped ReleaseFast library `3d3bc701d8db` reconciles the rotated redo
log under the writer lease before checking retirement pressure. All five
single-write configurations passed on encrypted APFS with
`ANTFLY_FIELD_REKEY_ROWS=16385` across two runs. The first run passed
the nested document and single-column relational cases. A test assertion
then failed on a retired version whose bytes serialized as a UTF-8
string. After comparing both JSON representations byte for byte, the
multi-column relational and both AES cases passed through successor
recovery. These checks cover local field rekeying and archive recovery.

The C ABI uses the same binary frame as the Zig owner.
A native storage test swapped ciphertext between columns and verified
that the owner rejected it. The packaged SDK recovered both values from
an encrypted archive after an interrupted rekey and retirement of the
original keys. A prior native library with the same credentials refused
the multi-column policy.
[Native C header](pkg/antfly-embedded/include/antfly.h) · [Embedded tests](../py/packages/embedded/tests/test_protected_tables.py)

Use `antfly_db_create_table_json` with the name and schema. A document table can enroll a private string using the following schema.

```json
{
  "storage_mode": "protected_document",
  "managed_encryption": {
    "field": "notes",
    "read_role": "reviewer",
    "write_role": "author",
    "decrypt_role": "doctor"
  }
}
```

For a relational table, declare the restricted row schema described above, change its `storage_mode` to `protected_relational`, and add `managed_encryption` with the binary column name and three SQL role instance IDs. The root catalog records the name, stable table ID, issuer, schema and immutable policy. An unencrypted root exposes this metadata. The encrypted child lives at `embedded/tables/<id>.aflite`. Legacy root catalog readers reject the enrolled format.

The ordinary table list includes enrolled names. Use `antfly_db_protected_table_policy` to retrieve the exact scope for the trusted issuer. `antfly_db_protected_put`, `get` and `delete` require the corresponding signed proof. The relational API carries private bytes separately from public JSON. An authorized document get can include the decrypted field in its JSON. Use `antfly_buffer_free_zero` for returned plaintext. `antfly_db_protected_select_json` admits read-only SQL over public relational columns. Generic table handles and ordinary drop operations reject enrolled names. [C API signatures](pkg/antfly-embedded/include/antfly.h)

The Python embedded SDK exposes the same operations on a directory root. For an enrolled relational table, pass the binary column independently and request decryption explicitly.

```python
with af.open(path, storage=af.Storage.DIRECTORY) as db:
    db.configure_protected_tables(options, signing_secret=issuer_secret)
    db.create_table("vitals", relational_schema)
    vitals = db.protected_table("vitals")
    # The trusted issuer signs permissions for the scope in vitals.policy().
    vitals.put(write_proof, "visit-1", {"visits": 2}, private_bytes=b"notes")
    public, private = vitals.get(read_proof, "visit-1")  # private is None
    result = vitals.select(read_proof, "SELECT visits FROM vitals")
```

A directory writer with its protected authority mounted can also enroll a fresh table through ordinary embedded SQL. Pass the same public policy JSON as the `antfly.managed_encryption` storage option.

```sql
CREATE TABLE vitals (visits BIGINT NOT NULL, notes BYTEA NOT NULL)
WITH (
  antfly.storage_mode = 'protected_relational',
  antfly.managed_encryption = '{"field":"notes","read_role":"11111111111111111111111111111111","write_role":"22222222222222222222222222222222","decrypt_role":"33333333333333333333333333333333"}'
);
```

Use the SQL catalog’s immutable role IDs for the three relational grants. The private column must be `BYTEA`. Public columns can be `TEXT`, `BIGINT`, or `BOOLEAN`, and all columns must be `NOT NULL`. For documents, use an empty column list, `protected_document`, and the document role names. Both forms publish the same protected catalog entry as `create_table`. Subsequent reads and writes use the proof-bearing table API. This DDL accepts fresh permanent tables without constraints, defaults, or generated columns. Standalone and clustered SQL owners reject the declaration.

Before provisioning a fresh embedded named table, the catalog durably reserves
its logical table ID, physical file ID and policy. The signing authority binds
these values to the issuer and schema. A reservation stays out of the visible
table list. If the process stops or a provider is unavailable during CREATE,
restore access to both providers and retry the same declaration. The storage
owner initializes the reserved file or reopens the matching installed child.
The file and field data keys are generated at the storage owner. A conflicting
declaration or an unrelated encrypted file cannot claim the reservation.
While it is pending, whole-database export and replacement refuse to proceed.
[Cold recovery test](../py/packages/embedded/tests/test_protected_tables.py)

New named tables record the SQL namespace and immutable physical storage name
in `policy.proof_binding`. Their statement grants authenticate both names and
the 128-bit policy ID together with the database, logical table, generation,
epoch and access. The trusted signer reads the stored
policy and passes `policy.principalScope(access)` to the role signer. A grant
for a separately initialized table cannot authorize a read or write here,
even if both databases use the same names, table IDs, issuer and roles.
Older enrollments and their recovered archives retain their original proof
format. To obtain this binding for historical data, copy the authorized rows
into a fresh managed table and issue grants for its policy. [Principal proof](pkg/antfly-embedded/src/usermgr/row_policy_authority.zig)

On a fresh named CREATE the storage owner reopens both key envelopes and
returns the authenticated 128-bit Lite file ID. The catalog records this ID
with the verified policy before acknowledging creation. The SQL CREATE result
also returns the 32-character lowercase hexadecimal ID in
`ddl_receipt.enrolled_file_id` alongside the database, namespace, table and
catalog table ID. If a backend acknowledges CREATE without the required
receipt, SQL returns `40003`. Reopen the catalog and inspect the table’s policy
before deciding whether creation must be retried. A later open checks the ID
before unwrapping the file key. A separately initialized file with the same
table, policy, issuer and wrapping keys has a different ID and is refused.
A stable copy or wrapping-key rotation retains the original ID.
For fresh named enrollments the owner authenticates the ID and the exact
policy, issuer and relational schema with the configured signing secret.
The catalog checks the tag before publication. On reopen, the tag must also
match the copy inside the encrypted file. The file’s wrapping domain identifies
this format, so dropping the catalog tag cannot select a legacy reader.
Keep the enrollment signing secret recoverable independently of the file
and field wrapping keys. Older catalogs and archives retain their original
signer behavior. Restoring an older managed archive records its verified file
ID in the new catalog.
[Protected storage owner](pkg/antfly-embedded/src/storage/lite/protected_documents.zig)

A configured directory root can export all tables or select named tables with
`db.backup_to_file(path, keyring=archive_keyring, tables=...)`. An archive that
includes a managed table records its stable identity, schema, issuer and policy
alongside an encrypted physical snapshot. Each child keeps its file and field
key envelopes, including historical wrapping-key IDs. Capture checks the
snapshot with both providers. An independent archive key authenticates the
outer AFE stream. The configured signing secret authenticates the inner
digest, principal revision and catalog epoch. The export stages one encrypted
child at a time beside the output.

To recover, open an empty directory database, call
`configure_protected_tables` with the matching database, issuer, signing secret
and historical file and field key providers, then call
`import_encrypted_file(path, keyring=archive_keyring)`. The current principal
revision and catalog epoch must be at least those captured in the archive.
Restore verifies both archive footers, the protected files, schema bindings
and field envelopes in an unpublished directory generation before installing
its catalog. Generic plaintext exports still reject managed tables. A
selection containing only ordinary tables retains the original database
archive format. Single-file Lite destinations reject managed archives.
A packaged macOS arm64 library restored a mixed archive after source deletion
and restored a selected managed table after its initial file and field keys
were retired. Missing or incorrect credentials, stale authorization revisions
and a damaged final frame left the destination empty across a cold reopen.
On macOS arm64, the library built from `904b26fd17` with SHA-256 prefix
`ebea826b3be3` refused a newer nested-field table and produced a flat-field
archive. The current library restored that archive after the source
directory was removed, authenticated the restored file identity and both
wrapping keys, and verified redacted and decrypting reads after reopening.
[Embedded recovery test](../py/packages/embedded/tests/test_protected_archives.py)

### Distributed managed table enrollment

The managed file owner binds its reservation, wrapped keys and installed
receipt to the enrolled store root and the table, shard and range. The
metadata coordinator has a per-replica journal for an encrypted primary in
planned or bootstrapping placement. Its reservation records a digest of the
expected acknowledgment. The store reopens both key envelopes and signs the
file receipt with its enrolled root. Metadata rechecks current registration,
placement, reporter and root generation before committing the receipt. A cold
retry uses the same reserved file and checks the committed outcome. Metadata
snapshot recovery validates the journal address and historical root signature
and requires topology protocol 266. Protocol 267 also supports an internal, administrator-authorized
reservation for the hidden relation name and its catalog identity. The same
Raft transaction stages the immutable request and advances the relation ID
counter. An exact retry keeps the original ID. The live namespace registry
records the managed name as pending, so ordinary DDL cannot claim it while
provisioning is in progress. Reconciliation derives that claim from the
durable request. Snapshot readers check the retained claim and cluster
incarnation. Protocol 268 also retains the effective tablespace role, shard
and replica counts, and the range generation. Raft rechecks this plan against
the catalog and rejects collisions with existing ranges, staged restores,
and initial foreign-key creates. Protocol 269 owns each derived data group
through a compact reverse record tied to the pending table and shard ordinal.
Ordinary topology changes, restores, and replica intents cannot take those
groups. Snapshot recovery checks for missing and orphaned range claims.
The storage owner can look up one pending range by data-group ID. It checks
the metadata incarnation, hidden name and range generation in one read,
then supplies the provisioner with that shard's bounds and encryption policy.
Protocol 270 admits an initial replica cohort through an administrative grant
bound to the request. Each selected store signs readiness after validating
its local primary keyring. Metadata checks the current reporter, root
enrollment, placement role and replica count before recording the cohort.
A configured data node can attest through the private managed cohort endpoint.
It signs a request for the authoritative range scope with its enrolled root.
Metadata checks the node and store role, liveness and reporter before returning
the scope. The data node verifies the coordinator requested that exact scope
and validates its local primary keyring before signing the replica attestation.
An administrative coordinator can assemble a reserved range's cohort by
reading eligible enrolled roots in bounded pages and requesting their
attestations. It admits the exact configured voter count in canonical node
order. A lost admission response can be recovered from the committed cohort
without asking data nodes to sign again.

Protocol 279 gates declarations with multiple protected document paths.
Metadata activates the decoder for the current membership before proposing
a reservation. Each initial data replica signs a scope that binds the
multi-path decoder and the digest of the complete policy before metadata
accepts its file reservation. A signature from the earlier scope cannot
authorize the new policy. Single-path declarations retain their existing
policy bytes, cohort signatures and ciphertext format. A six-process test
started with an older metadata follower and verified that the current
leader rejected the multi-path declaration before reserving the name.
After upgrading the follower, the same request reserved the table. A
successor leader published five ranges after key delivery. Read tests
verified that both protected leaves were omitted without a decrypt grant
and that the nested public sibling remained visible.

The metadata coordinator persists the highest protocol supported by every
required member when it activates topology capabilities. An all-current
cohort can therefore advance the catalog floor during another guarded
operation before creating a multi-path table. In testing, restarting one
such follower on the previous build failed with `InvalidCatalogRecord`.
Plan the rollback around the group's durable catalog floor.

Protocol 280 admits clustered relational column lists. The metadata
reservation and each replica's signed enrollment scope bind this
capability and the policy digest. A distinct Raft row kind keeps earlier
decoders from interpreting the multi-column binary frame as a scalar.
The table uses its existing encrypted conditional WAL and primary
receipts.

Use direct column projections in a managed SQL read to decrypt under
the table grant. A read-only exact-key projection with protected output
and a supported public filter uses an inclusive range bounded by that
key. Conditions outside the range protocol limits keep the point path. The
owner checks the projection grant even when the filter excludes the
row. It evaluates the public filter before decrypting projected cells.
Lite borrows the owner's resolved field key within a page read. The next
page checks the grant again before borrowing the key.

SQL inserts supply all required private values.
An exact-key UPDATE can replace a subset of the private columns without
decrypting the omitted values. The data owner checks the row version
and copies unchanged ciphertext from that same preimage. Public columns,
selected private columns and the outcome commit together. The total
private frame remains limited to 64 KiB after the replacement. If the
result exceeds that limit, the data owner records `value_too_large`
and preserves the old row. An operation ticket can recover that same
terminal decision after failover. A six-process test verified that an
older metadata voter blocked reservation and an older data replica
blocked file provisioning. After upgrading both, the test updated one
column, recovered an oversized-update receipt from a successor leader,
and replaced the other column with an empty binary value. The sibling
values survived the updates. Current-version runs with shared and
independent decryption roles restarted all three data voters. Both
recovered the protected column values and the same oversized update
outcome from the original operation ticket.

Protocol 281 adds independent decryption roles for document fields and
relational columns. A declaration can supply `decrypt_roles` in the same
order as `fields`, with one entry per field. For example, for
`"fields": ["patient.notes", "patient.diagnosis"]` use
`"decrypt_roles": ["notes_reader", "diagnosis_reader"]`. Repeat a role
if it should cover multiple fields. Existing declarations can keep a single
`decrypt_role` shared by all protected fields. Each policy chooses one form.
Relational policies use the catalog role's immutable UUID for each entry.
The metadata reservation and signed data-replica cohort both require the
new decoder before a table can enroll with this policy. In six-process
tests, an older metadata voter blocked both declarations. An older data
replica also blocked file provisioning for the relational table until it
was upgraded.

A document point read with `decrypt=true` returns public fields and the
protected leaves covered by the caller's current roles. The coordinator
checks the full role set against the admission digest before signing a
document grant. Public reads carry only the read role and writes carry only
the write role. Decrypted reads also carry the caller's matching table
decrypt roles, once each. When a decrypted HTTP lookup specifies
`fields`, the coordinator signs the decoded projection in the same grant.
The owner checks decrypt authority before intersecting the authorized
leaves with the requested paths. Only leaves in that intersection are
decrypted, even when a single role covers several fields. For example,
`?decrypt=true&fields=patient.*,-patient.notes` skips decryption of
`patient.notes` and all protected leaves outside `patient`. A caller
still needs a matching decrypt role even if the projection selects only
public fields.

The CLI accepts the same projection on both default and namespaced
lookups. Quote wildcard patterns to keep the shell from expanding them.

```sh
antfly lookup --table records --key row-1 --decrypt --fields 'patient.*,-patient.notes'
```

The [Go](../go/pkg/sdk/README.md#managed-document-lookups),
[Python](../py/packages/sdk/README.md) and [TypeScript](../ts/packages/sdk/README.md)
HTTP clients also support projected decryption. Omitting `fields` requests
every authorized leaf. A decrypted HTTP lookup rejects repeated or empty
`fields` parameters and empty path components before grant issuance.

A managed SQL statement signs the private column ordinals it needs for
output, filters and other expressions. The storage owner checks every
selected ordinal against the caller's live roles before opening a point
row or a range cursor. A role covering two columns cannot widen a
one-column projection. Each range page checks the signed selection
again, including after a grant refresh.

The local six-process [managed enrollment tests](e2e/antfly/test_managed_enrollment.py)
exercise these projections with shared and separate decrypt roles. The document
cases check HTTP and CLI selections and reject an in-flight projected read
when a role is revoked and regranted before release. The SQL cases inspect
the owner's reply for each signed column mask and repeat prepared point and
range reads after leader replacement and a cold restart. These five cases
passed with the stripped Debug binary built from `5524259cb9`.

Embedded proof issuers can use the same claims for a named table with
`policy.proof_binding`. Use one of these optional claims on a read grant
and pass `decrypt=True` to the protected table API.

| Claim | Example | Owner behavior |
|---|---|---|
| `document_projection` | `["patient.*", "-patient.notes"]` | Decrypt matching, authorized patient leaves except notes. Embedded reads retain public fields. |
| `sql_projection` | `2` for `fields = ["attachment", "notes"]` | Decrypt only notes. Bit zero refers to the first entry in the enrolled policy, independent of schema column order. |

The relational mask is a nonzero 16-bit integer. A bit outside the
enrollment or a missing role rejects the whole selection. The owner
rejects mixed claims, write grants with projections and projections for
the wrong table kind. Without either claim, the owner uses the original
role-based selection. [Embedded projection and restore tests](../py/packages/embedded/tests/test_protected_tables.py)

Stripped Debug library `082f844c4931` passed the embedded projection
tests with shared and separate role policies, including revocation and
encrypted archive restore. With `ANTFLY_DOCUMENT_REKEY_ROWS=4097` and
4 KiB notes, the independent-grant fixture resumed a field-key rotation
after a separate process copied 128 rows. It checked projected reads
from the predecessor and successor archives and verified every recovered
document and version with the full grant.

Projected grants share the 16 KiB signed token limit. Older strict
decoders reject the additional claims, so upgrade data owners before
enabling projected reads on coordinators. A rejected projection never
triggers a retry with a broader grant. Requests without a projection
keep the existing wire format.

An embedded relational point read projects public columns and the authorized private
columns directly from the authenticated ordinal row. It decrypts those
private columns and returns their entries in policy order. The Python SDK
omits unauthorized keys from the private dictionary and retains authorized
empty values. Both point reads require the table's read role and at least one
matching decrypt role when decryption is requested. In pgwire, an
exact-key query with explicit protected projections requires the
corresponding role for every protected column it selects. The ordinary
table write role still governs writes. A direct SQL read can combine
comparisons and null tests with `AND`, `OR` and `NOT`, including
comparisons between columns. Every protected filter input needs
its own decrypt grant, including inputs omitted from the result or used
only to compute `count(*)`. A match on a public branch of an `OR`
cannot bypass a grant on another branch. The coordinator checks grants before
requesting rows and evaluates binary conditions on the decrypted row.
It keeps protected operands out of native scan conditions and applies
the residual filter before pagination. An output alias cannot hide a
protected input in `WHERE`. Stripped Debug CLI `e9889d44f781` passed
four clustered pgwire cases, including prepared binary matches and misses
under shared and separate grants, hidden join and count filters, pagination,
leader replacement and revocation. Stripped Debug CLI `1f29c1e31074`
also passed the clustered encrypted APFS test with nested Boolean
filters on a left join, a mixed-storage join and a count query.

The native relational owner exposes a primary-key range cursor with an
explicit private-column projection. Its pages share one ordinal-row
snapshot. It applies key bounds and public predicates before opening
selected column envelopes, and checks the current read and decrypt grants
on each page. An authorization revision or catalog epoch change requires a
fresh cursor. The internal storage-kernel interface opens and pages the
same cursor in split server builds. The file owner intersects requested
bounds with the range in the authenticated mount ticket. Private values
are borrowed only while the page callback runs. A Raft range read waits
for a quorum read barrier and pins its mounted owner. It checks leadership
and mount state before and after each page. An internal catalog operation
plans the primary-key span in one metadata transaction. It reads live role
membership and the publication and cohort records for the selected
shards, and shares replica endpoints across shards. An authenticated
internal stream reads one shard through one of those voters. It sends the
leader and mount identity, the completed Raft apply position, and the last
ordered row receipt from the same authenticated primary transaction that
holds the rows. The owner checks that completed Raft apply covers that
receipt before exposing the cursor. Rows arrive in primary-key order with
binary private values. The voter rechecks the publication, cohort, and
leadership before writing the completion marker. The client validates the proof, key bounds, and
row order and requires that marker before it can accept the rows. It can
try another voter before a successful stream starts. The coordinator can
admit the plan through the live SQL principal and delegate the requested
decrypt roles in one scoped grant for its shards. That grant carries the
publication's revision and the data owner verifies it on each page. The
stripped two-shard, three-voter recovery fixture on encrypted APFS exercised
this client and the Raft-backed data operation through an in-process HTTP
transport adapter. The coordinator can confirm the captures with a
fresh Raft quorum read at each shard. The confirmation returns only the
proof and completion marker. It checks the same mount and row receipt
while allowing Raft progress that leaves the rows unchanged. When every
confirmation succeeds after all captures finish, the captures share the
data cut between capture and confirmation. The SQL executor uses this
check for managed range reads before it requests rows.

A join over managed relational tables uses one capture
and confirmation sequence across all participating scans. Each table
requires its own read authorization and its range plan must match the
catalog revision used to bind the query. The coordinator captures every
shard of every input before confirming the first shard. It converts an
exact primary key into a closed interval so even a point read participates
in the same snapshot. A failed confirmation or a catalog change stops
the statement before row delivery. Cleanup shares a deadline across the
open cursors.

Direct equijoins can compare qualified protected columns and return
qualified public or protected columns. An `ON` clause must include a
column equality outside any `OR` or `NOT`. Additional conditions joined
with `AND` can compare columns and literals, combine Boolean conditions
and check for nulls. Every branch requires grants for all its protected
inputs. An explicit `USING` list can match one or more same-named columns. The outermost
join can return a merged key by its unqualified name. Both inputs still
require authorization. Every
protected operand needs its own decrypt grant, even when the query
returns only public IDs.
For a direct `NATURAL JOIN` between two tables, the coordinator discovers
shared names before excluding protected columns. The lookup uses the
query's catalog revision and search path. The planner checks that the
resolved peer table ID matches the lookup. A protected column shared by
both sides requires permission even for `COUNT(*)` or when only public
columns appear in the output. An unused protected column unique to one
side does not require decryption. Nested natural joins and wildcard
projections outside the direct managed path fail closed.

For direct joins, `*` and `alias.*` expand only public columns.
A merged `USING` or `NATURAL` key is omitted if either input is
protected. Explicitly selecting it requires the corresponding decrypt
grants. A wildcard with no public columns fails instead of widening
the projection. Stripped Debug CLI `578d9e6c6b56` passed prepared
Pgwire tests before grant, with grant and after revocation across
native and protected inputs.

Stripped Debug package `1a06615d2220` passed the clustered range and
separate-role column tests with prepared natural joins. Cases included
a self-join, two managed inputs, mixed native and managed inputs, a
left join, a hidden protected key in a count, and role revocation.
[Clustered SQL tests](e2e/antfly/test_managed_enrollment.py)

Matching rows can reveal equality. The coordinator therefore retains
the grants for hidden join keys and rechecks them during delivery.
For example, the following query needs both tables’ read grants and
both `notes` decrypt grants.

```sql
SELECT r._id, l._id
FROM range_records r JOIN range_labels l ON r.notes = l.notes
```

A left join can restrict matches without discarding rows from the left
table. This query requires the decrypt grant on `l.notes` even though it
returns only public columns. A record with no matching label, or with a
label that fails the protected comparison, has a null `l.visits`.

```sql
SELECT r._id, l.visits
FROM range_records r LEFT JOIN range_labels l
  ON r._id = l._id AND l.notes = $1
```

Stripped Debug CLI `214bcdc38692` passed prepared left, inner and
mixed-storage joins on encrypted APFS. A disjunction with a public
first branch still required the grant on its protected second branch.
Revoking the other table's decrypt grant denied comparisons between
the two protected columns while queries needing only the remaining
grant continued to work.

The dense run added 256 distinct 60 KiB keys to each table. Each added
key matched across the tables but its visit counts were equal. With
`ON r.notes = l.notes AND r.visits <> l.visits`, the left join returned
all 259 left rows with exactly one non-null right ID before and after
leader replacement. The companion inner join spilled to disk and the
test checked cleanup. Each grant change used a fresh administrative
connection after earlier runs lost an idle session or received SQLSTATE
40001. The reader kept its prepared plan across grant changes.

On encrypted APFS, stripped Debug CLI `fd6b3ce06558` passed two Pgwire
cases covering a merged protected binary key, a mixed native and managed
join, and a prepared composite `USING` join across grant changes.

Stripped Debug CLI `59747ce4f1cf` passed three clustered SQL cases on
encrypted APFS. A prepared self-join compared two independently protected
columns and one public column while returning only IDs. Each decrypt
grant alone was insufficient. A mixed native and managed join compared
a public score and a protected binary key, then refused the same prepared
query after revocation. The focused HTTP test confirmed that a missing
grant stopped capture before the first shard read.

The local executor compares plaintext within the statement memory
budget. It disables distributed joins, prevents dynamic probe
filters from passing keys to native scans, and clears allocations on
release. A bare column name in a join requires grants for every matching
protected input before SQL resolves ambiguity. Qualify the column to
select a specific input. Protected joins exclude held cursors and
arbitrary expressions.
Direct reads and joins support ordering by output position, output alias
or a direct column. Sorting on a protected
column requires its decrypt grant even if the result omits it. An output
alias takes precedence over a same-named input column. An encrypted
column’s ciphertext is never an equality key.

Managed reads and equijoins can group by direct columns and use
`count(*)` or a built-in `count`, `sum`, `min`, `max` or `avg` on a
single supported scalar expression. A protected grouping key or
aggregate argument requires its own decrypt grant even when the result
contains only counts. Group keys resolve input names before output
aliases. Buffered results recheck those grants before delivery.
`HAVING` and aggregate `FILTER (WHERE ...)` can use direct columns,
literals, comparisons, Boolean combinations and null checks. `HAVING`
can also use the supported aggregates. Every protected input requires
its own decrypt grant even if the client sees only public IDs or a
count. Nested aggregates, user-defined functions and subqueries in
these predicates are outside this managed plaintext path.

Managed SQL accepts searched `CASE`, `IN` and `NOT IN` in projections,
filters, join conditions, grouping, ordering and supported aggregate
arguments. An equijoin still needs a direct equality. Authorization
checks all branches and list elements before opening a scan, including
branches that SQL evaluation would skip. A list containing NULL
produces unknown for an unmatched non-null value, even with `NOT IN`.

Managed row expressions support numeric `+`, `-`, `*`, `/`, `%` and unary
signs. The planner checks both operands for protected inputs before
opening a scan. For example, the following aggregate requires decrypt
grants on both `notes` columns even though its only output is a number.

```sql
SELECT sum((CASE WHEN r.notes <> l.notes THEN l.visits ELSE 0 END * 4 - 2) / 2)
FROM range_records r JOIN range_labels l ON r._id = l._id;
```

Arithmetic uses the existing SQL type and overflow rules. A join still
needs a direct equality, and projected aggregates remain top-level.
Stripped Debug CLI `eeb3eabe94c8` passed two consecutive default
six-process Pgwire range tests on encrypted APFS. The prepared query returned 54 before
and after leader replacement and failed without either decrypt grant.
A previous run stopped before this aggregate at the existing
`both_residual` join with an internal SQL error. Its cause remains
unknown. The fixture now retains server error classes on that path
without copying queries or row contents out of the disposable volume.

Managed reads also support `COALESCE`, `NULLIF`, `GREATEST` and `LEAST`
on row expressions. All arguments require their own grants, even when
the first argument to `COALESCE` is a non-null public parameter. The
[prepared Pgwire test](e2e/antfly/test_managed_enrollment.py) checked
binary values, missing outer-join rows, a mixed-storage join condition,
and revocation on either side. After leader replacement the records and
labels groups can become readable at different times. A first run hit
a retryable read error. The test retries those complete read-only joins
for up to 30 seconds when the server explicitly marks the error retryable.

Stripped Debug CLI `df539a299884` passed the normal and wide tests on
encrypted APFS. With 256 added 60 KiB values per input, the wide join
observed spill and cleanup. The expression `count(nullif(r.notes, l.notes))`
returned 255 for 256 pairs with one equal pair, including after leader
replacement. These are correctness checks.

Stripped Debug CLI `75c9944c34b5` passed the prepared cluster test
on encrypted APFS. It checked conditional bytea projections across
a left join, hidden inputs in conditional aggregates, mixed native
and protected scans, grant changes and leader replacement. The client
limits its cache to 56 prepared statements to leave room under the
server's 64-statement limit. A second run added 256 protected 60 KiB
values to each table. A conditional aggregate found the one matching
pair, and `NOT IN` with a NULL list element contributed zero rows.
The fixture observed spill during a wide join, verified cleanup and
repeated the aggregate after leader replacement. Revocation on either
side denied the statement.

Direct reads and joins can return comparisons, Boolean combinations
and null checks in the select list. Each protected operand requires a
decrypt grant, even when a public condition makes an `OR` expression
true. An ordinary equality comparison with a missing right-hand row
in a left join returns SQL NULL. Projected predicates use the same
32-level expression limit as filters and cannot contain aggregates.
Stripped Debug CLI `c00b0ab9c0b8` passed the clustered QuePaxa range
test on encrypted APFS with prepared direct and joined projections,
revocation on each side, regrant and leader replacement.

Managed `bool_and` and `bool_or` can aggregate row comparisons. Both
operands and any filter inputs require grants. Stripped Debug CLI
`728aa0bbd42d` passed the clustered prepared join test with revocation
on each side and a filtered aggregate that returns NULL on empty input.

Managed `count(predicate)` and `count(DISTINCT predicate)` check grants
for both operands before reading either side of a join. A comparison
that returns false contributes to the count. An unmatched row whose
comparison returns NULL does not. The focused HTTP test exercises both
outcomes on a protected left join and checks denial before row capture.
Stripped Debug CLI `3d808d196d4e` passed the six-process prepared Pgwire
range test with distinct and filtered counts, grant revocation on either
side and leader replacement at the default workload.

An aggregate in `ORDER BY` requires grants on its input and filter
columns even when the result contains only public IDs. Stripped Debug
CLI `f091afbe0b6f` passed direct and joined prepared queries on encrypted
APFS before and after grant changes and failover. The same run exercised
256 additional 60 KiB protected values on each side of the join and
observed spill and cleanup.

On encrypted APFS, stripped Debug CLI `19a81594fd7e` passed the clustered
range test with prepared filtered counts and sums, a hidden protected
argument in `HAVING`, and a join with a filtered count in `HAVING`.
Each statement failed before the grant and after revocation. The same
statements returned the expected rows with the grant, including after
data leader replacement and regrant.

Stripped Debug CLI `e9889d44f781` passed the encrypted APFS cluster
test with 256 distinct 60 KiB protected grouping keys. It returned
the expected counts and sums before and after leader replacement,
removed temporary files and denied the query after revocation.
Pgwire sizes grouped batches from available portal, connection and
listener memory. Parallel spill reduction accounts for uncompressed
row width even when the temporary files compress well. The focused
16 MiB portal test verified spill and the return of all memory credits.

Stripped Debug CLI `d25252ff5fc8` passed the clustered encrypted APFS
range test with 256 extra protected rows per table. Two independently
encrypted copies of a value on different shards formed one group.
The test checked grouped counts and sums, `count(DISTINCT notes)` and
a count over a protected equijoin before and after leader replacement.
Removing the decrypt grant blocked each prepared statement.
A concurrent default-size run timed out waiting for the native side
of a mixed-storage join after the election. The isolated rerun passed
with the same 30-second deadline. The timeout remains unexplained.

Managed reads and joins support `DISTINCT` on direct projections and
`DISTINCT ON` with direct columns, output aliases, output positions or
bounded row predicates.
Rows with the same plaintext compare equal across shards even when their
ciphertexts differ. A hidden protected key requires its own decrypt grant.
Buffered results retain that requirement and recheck it at delivery.
Qualify hidden join keys unless `USING` merges them. The built-in
`row_number() OVER (...)` used for `DISTINCT ON` requires no user-defined
routine grant.

Managed `GROUP BY`, `DISTINCT ON` and `ORDER BY` can use comparisons,
Boolean combinations, negation and null checks over row inputs. These
expressions require grants for all protected operands even if only a
public ID or count is returned. Inside an expression a column name
resolves to the input. A bare ordering key can resolve to a public
output alias. The focused HTTP test checks denial before reading rows
and rechecks retained authority after revocation.

To run the six-process range test with encrypted storage for cluster
files and spill, use the following from `zig/` with the test dependencies
and stripped CLI installed. The fixture checks both device IDs.

```sh
ANTFLY_BIN="$PWD/zig-out/bin/antfly" \
ANTFLY_QUALIFY_ENCRYPTED_VOLUMES=1 \
ANTFLY_MANAGED_WIDE_JOIN=1 ANTFLY_MANAGED_RANGE_LOAD_ROWS=256 \
python -m pytest -s -v \
  e2e/antfly/test_managed_enrollment.py::test_clustered_managed_relational_range_reads
```

With `ANTFLY_MANAGED_JOIN_DENSE=1` added to that command, stripped Debug
CLI `fe7d33b1ec79` passed the prepared self-join on encrypted APFS.
Joining `range_labels` to itself on the protected `notes` column returned
six public ID pairs, including all four combinations of a duplicate value
stored on different shards. Adding 256 unique 60 KiB values to each table
raised the self-join count to 262. The test checked the exact pairs after
leader replacement, denied the query without the label grant and allowed
it after revoking the unrelated records grant. It checked spill cleanup
and scanned the cluster directory for raw and Base64 plaintext markers.
This run used an existing binary and covers SQL behavior independently
of the later changes to HTTP delivery and index configuration.

With stripped Debug CLI `5c23e3fa7ef8`, 512 extra rows per side,
dense joins and an eight-second reader pause, two fresh clusters
reported SQLSTATE 40003 during setup. The test did not replay those
writes. A separate run using current grant revisions for the election
probes passed the post-election protected self-join and revocation
checks through the mixed predicate sort. A prepared Boolean filter
joining native scores to protected labels exhausted the 30-second
retry window for consistent reads on this build.
The fixture retries a fresh reader connection only for the explicitly
retryable consistency error before starting the query.
With 256 extra rows per side, the same binary, dense joins and the
same reader pause, the full encrypted APFS run passed. It streamed
15 MiB, observed spill and checked cleanup, grant changes and prepared
reads after the election.

The 512-row drill reproduced a native snapshot admission failure on
stripped Debug CLI `a464fd6a9e48`. All 24 attempts over 30 seconds
failed while opening the native side of the mixed join. The retained
read client now reports endpoint transport failures to the router.
Metadata and data servers share a two-second backoff keyed by endpoint
origin. Metadata ranks a failed origin after other readable candidates
while retaining the same eligibility and read-index checks. A retained
request that might have advanced a cursor is never replayed by the client.

Stripped Debug CLI `f7f68e5e98cb` passed two consecutive fresh six-process
runs on encrypted APFS with `ANTFLY_MANAGED_WIDE_JOIN=1`,
`ANTFLY_MANAGED_JOIN_DENSE=1`, `ANTFLY_MANAGED_RANGE_LOAD_ROWS=512`
and `ANTFLY_MANAGED_RANGE_PAUSE_SECONDS=8`. Both streamed 30 MiB,
observed spill and completed cleanup, revocation, leader replacement
and the post-election mixed reads within the unchanged retry limits.
These runs do not establish the original endpoint error or resolve the
two earlier write acknowledgement failures. One reported a committed
mutation with no acknowledgement and the other an unknown outcome.

Stripped Debug CLI `e1c781b1e8f9` repeated the 512-row drill. One run
returned a retryable snapshot error in `mixed_fallback` after the
election. The fixture now applies the same 30-second retry window to
each subsequent mixed-storage read in the projection and outer join
checks. It retries only complete reads with an explicit retryable
diagnostic. Writes and permission-denial assertions stay outside this
loop. A fresh run passed in 906 seconds, including the 30 MiB result,
spill cleanup and revocation checks. No read required a second attempt
on that run. It does not establish why the earlier snapshot failed.

Stripped Debug CLI `cc4c2f26818b` passed the prepared six-process test
on encrypted APFS, including 256 additional 60 KiB values on each side.
The test observed spill, checked cleanup, grouped by a comparison of
the protected columns and exercised grant changes and leader replacement.
The first run lost an idle writer connection. The test now opens a fresh
writer for the updates while retaining the prepared reader. A separate
run returned `StatementCompletionUnknown` on the second update. Its cause
is unresolved. The passing run used a fresh cluster without replaying
that statement.

The built-in encrypted fixture initially saw a retryable consistent-read
failure on a later mixed-storage query after the election. The test now
allows up to 30 seconds for each affected read-only statement to succeed
when the server explicitly marks the error retryable. It never retries
the write or permission checks. Stripped Debug CLI `8c8e279dbf18`
passed the complete six-process run with this fixture on encrypted APFS,
including both updates, 15 MiB per side, observed spill, cleanup, revocation
and the post-election reads.

Stripped Debug CLI `a5a2e6ef2e7e` passed the clustered range test with
the default workload and again on encrypted APFS with 256 extra rows
and 15 MiB of protected values per side. Both runs checked deduplication
across shards, denial after grant revocation, held cursor rejection and
prepared reads after leader replacement. The larger join spilled to
disk and left the spill directory empty after completion.

On encrypted APFS, stripped Debug CLI `4ac15fb3913c` sorted rows from
two shards by a hidden protected column and returned binary values with
`LIMIT` and `OFFSET`. A prepared join ordered by the second table’s
hidden protected column failed before its decrypt grant and after
revocation. A public output alias shadowing a protected column did not
require decryption.

On encrypted APFS, stripped Debug CLI `b67674db1643` matched two rows
with different IDs using protected binary keys. The prepared query
failed without either required grant and succeeded after data leader
replacement with both grants. The test also matched a native binary
column to a protected key and rejected a held cursor returning only IDs.

For ordinary relational tables joined to managed tables, the coordinator
captures the native statement snapshot after every managed capture and
before any managed confirmation. It keeps both sets of cursors alive
and validates native policies and managed grants independently. Mixed
graph, lake, partition-family and dynamic snapshot scans remain excluded.
On encrypted APFS, CLI `006902cef94f` joined ordinary scores to protected
binary values before and after replacing a data leader and denied the
same prepared query after revocation.

When only one side of a direct join projects protected values, the
executor builds the hash table from the public side. It streams the
protected input in batches sized to the SQL page budget. A 15 MiB input
previously exhausted the default 32 MiB Pgwire connection budget while
returning two matched rows. Stripped Debug CLI `3ed65bbe1aec` passed
the same mixed-storage query and managed join after leader replacement,
with 256 additional 60 KiB protected values on the two shards. The run
also checked an eight-second reader pause, interrupted delivery after
revocation, and absence of the private markers on all three replicas.
Stripped Debug CLI `6ef5479fa580` repeated the 15 MiB workload with
protected equality keys after leader replacement, matching the one pair
of IDs and denying access after revocation. Only one input was large.
A prepared `FULL OUTER JOIN` on stripped Debug CLI `a825065b8893`
used protected equality keys omitted from the output. An additional
condition rejected all 256 added pairs. The result contained 518 rows,
including both unmatched rows for each rejected pair. The encrypted
APFS runs also checked grant revocation and leader replacement. The
wide workload exercised spill and checked cleanup.

Protected joins and ordered protected reads can use authenticated
temporary files, including the result spool for paged delivery. The streaming and materialized executors both check the
bound scans, including protected keys omitted from the output. Each
logical run gets a fresh AES-256-GCM key from the operating
system. Only ciphertext reaches the unlinked file. The executor keeps
the key, length, and current tag and counter for each 4 KiB page in
memory, charged to the statement. A partial write authenticates the
previous page before changing it. A replacement run that reuses a disk
extent gets a different key. The owner clears the key on close.

The statement retains its disk and memory limits. A zero spill allowance
still prohibits disk use. Failure to obtain randomness, open the directory
or authenticate a page stops the operation. Spill file sizes and access
patterns remain visible. Continue to provision `ANTFLY_SQL_SPILL_DIR` on
an encrypted volume for all SQL workers. Ordinary SQL and search runs using the spill
manager also receive independent disposable keys.

Stripped Debug CLI `b69f23745ee2` passed the expanded clustered
Pgwire case on encrypted APFS with 256 additional protected rows per
side. A prepared mixed-storage LEFT JOIN used a protected key without
projecting it. Both absent native keys and matches rejected by the
parameterized ON predicate preserved the managed row with a NULL score.
The test rechecked results after leader replacement, exercised grant
revocation, observed the wide managed join spill and verified cleanup.
The cluster scan found none of the selected plaintext or base64 markers.

Stripped Debug CLI `2b57ce57838f` passed the clustered Pgwire test on
encrypted APFS with `ANTFLY_MANAGED_WIDE_JOIN=1` and
`ANTFLY_MANAGED_RANGE_LOAD_ROWS=256`. Each input held 15 MiB of added
protected values under a 16 MiB Pgwire limit. The executor spilled the
build side and streamed the probe side. The test observed the temporary
directory during execution, checked cleanup and revocation, and verified
both matching ID pairs again after leader replacement. Focused tests
checked ciphertext, page substitution, truncation, replay, and the zero
spill allowance. Inner joins now skip writing match flags. A focused
test observed 32 fewer file writes across a 32-row probe page. A full
outer join still tracks matches after evaluating the complete predicate.

On macOS arm64 with encrypted APFS, stripped ReleaseFast CLI
`a9a34a00d841` executed the same prepared join with
`ANTFLY_MANAGED_JOIN_SAMPLES=5`. Set `ANTFLY_MANAGED_JOIN_DENSE=1` to
match every added key. Each run used one warmup and five timed Pgwire
executions including result fetch. The rate divides 30 MiB of added
logical key bytes by median latency. It excludes setup and client-side
validation. Physical disk throughput and peak process memory were not
measured.

| Matches | ID pairs | Median | Sample range | Logical input rate |
|---|---:|---:|---:|---:|
| Sparse | 2 | 2.050 s | 1.881–2.173 s | 14.63 MiB/s |
| Dense | 257 | 2.354 s | 2.274–3.073 s | 12.75 MiB/s |

Both runs checked spill cleanup, revocation and recovery after leader
replacement. An earlier sparse run completed the timed reads but the
administrative session reported SQLSTATE 40001 at revocation. The test
now opens a fresh administrative connection after timing while retaining
the reader's prepared statement. Local disk space was low and sample
latencies varied across runs. Treat these measurements as local baselines.

A separate run on commit `ab724723a7` used stripped ReleaseFast CLI
`7710677aa929` with the baseline CPU target on encrypted APFS. It predates
the additional managed `ON` conditions. The 256 added 60 KiB values per
table produced two matches in the sparse join and 256 groups in
`SELECT count(*), sum(visits) FROM range_labels WHERE visits < 0 GROUP BY notes`.
The range scan delivered its first row in 0.296 s and fetched 15 MiB in
0.670 s. The five-sample timings below exclude an earlier run that
overlapped a Debug cluster. Both runs passed spill cleanup, grant changes
and the checks after leader replacement.

| Prepared query | Logical input | Median | Sample range | Logical input rate |
|---|---:|---:|---:|---:|
| Sparse equijoin | 30 MiB | 2.451 s | 1.741–6.335 s | 12.24 MiB/s |
| Group by protected value | 15 MiB | 2.940 s | 2.756–3.148 s | 5.10 MiB/s |

The focused Pgwire test joined two scans of one managed table with two
shards. It checked that all four captures preceded the confirmations and
all four confirmations preceded the first page. Changing the last shard's
receipt or changing the second plan's catalog revision caused the query
to fail and close the captured cursors.

On encrypted APFS, stripped Debug package `6cc86649afb0` passed a
six-process Pgwire test with two independently enrolled tables, each
with two shards and a separate reader role. The prepared join returned
both matching rows, rejected a missing or revoked role on the second
table, and recovered after the role was restored and a data leader
was replaced. An exact-key filter returned one match and an unmatched
key returned no rows. A join projecting a private column failed during
binding even with the decrypt role. The test also checked the replica
directories for both tables' private markers and their base64 encodings.
[Managed SQL scans](pkg/antfly/src/api/sql/execution/managed_relation.zig)

The coordinator retains one cursor per participating shard and fetches
bounded pages from the same replica. Each page checks the mount, pinned
receipt, sequence, current publication, and grant. The coordinator erases
private page data on release or failure. An exhausted cursor closes at
the shard. The coordinator also closes unused cursors, and a 30-second
lease releases cursors after a lost response or coordinator exit.
Public predicates and ordering use the SQL read path, and direct protected
projections require the corresponding decrypt roles. The coordinator intersects conjunctive
`_id` inequalities and sends the interval to metadata and storage.
Metadata omits shards outside that interval, and the primary cursors seek
within it. For a positive `_id IN (...)`, the planner keeps the smallest
and largest candidate keys. For nested predicates it intersects the
intervals under `AND` and takes the smallest interval covering both
branches under `OR`. This keeps the key restrictions in expressions like
`(_id = 'a' AND visits > 0) OR (_id = 'z' AND visits < 0)`. A branch
with no usable key restriction spans the entire keyspace. Contradictory
branches contribute no keys. Sparse lists can still scan intervening rows.
SQL evaluates the full predicate before applying the result limit.

Managed expressions support `length`, `octet_length` and `bit_length`.
For text, `length` counts characters. For `bytea` it counts raw bytes,
including zero bytes. The other two functions measure bytes and bits
respectively. Managed reads also accept `digest(data, algorithm)` and
`hmac(data, key, algorithm)` and return binary results. The key argument
is an SQL value supplied by the caller or read from a column. These
functions have no access to storage keys. SQL NULL stays NULL.
Each protected operand requires its decrypt grant, including operands in a conditional branch that the executor
might skip. A changed receipt
aborts the read before row delivery. The stripped pgwire fixture on encrypted APFS verified
a public filtered and ordered query, a binary private projection, and
rejection before the first result page when a shard's receipt changes.
The fixture exercises SQL through an in-process shard transport. A
six-process packaged run on encrypted APFS exercised the linked HTTP
streaming route across two separately enrolled data shards. It verified
public filtering and ordering, binary private values, and recovered reads
after data leader replacement. The same prepared connection lost access
after revocation. A scan of the replica directories found neither the
private markers nor their base64 encodings. Larger result sets, sustained
slow-client workloads, and derived search authorization remain open.
[Protected range reader](pkg/antfly-embedded/src/storage/lite/protected_documents.zig) · [Storage-kernel interface](pkg/antfly-embedded/src/storage/kernel_owner_abi.zig) · [Internal range stream](pkg/antfly/src/api/managed_range_operations.zig)

Set `ANTFLY_MANAGED_RANGE_LOAD_ROWS=2304` when running
`test_clustered_managed_relational_range_reads` to qualify a 135 MiB
binary projection across two shards. The fixture seeds each shard with
conditional inserts and measures time to the first Pgwire row and time
to consume and check the entire result with a 16 MiB Pgwire retained-memory
limit. It also delays a retained page by five seconds and checks that an
abandoned cursor rejects both page reads and close requests after its lease
expires. Set `ANTFLY_MANAGED_RANGE_PAUSE_SECONDS=8` together with a row
count to pause Pgwire consumption after the first binary row and verify
the result after resuming. The reported total includes the pause.

On the same fixture with 256 rows, stripped macOS arm64 package
`390675cb9b0f` reached the retained-memory limit before the first Pgwire
row. Managed SQL now stops collecting rows at a shard page boundary once
the Pgwire page reaches its byte target, and releases HTTP exchange
scratch between shard pages. Stripped Debug package `15afcf2bb314` delivered
the first row in 0.71 seconds and all 15 MiB in 4.31 seconds (3.48 MiB/s)
on AES-encrypted APFS. The run also passed the delayed-page, lease expiry,
leader replacement, and decryption revocation checks.

With 2,304 rows on the same fixed package, the 135 MiB scan delivered
its first row in 0.73 seconds. The connection then closed during
delivery at approximately 31 seconds from the end of seeding. The
Pgwire statement cap and the shard lease are both 30 seconds. The cause of the
connection closure remains unverified. Sampled resident memory
peaked at 223 MiB on one metadata process, including its other server
allocations. The populated encrypted test root was preserved for follow-up.

Pgwire leases managed binary results as typed cells and clears the owned
binary values when releasing each page. On the reopened six-process fixture,
stripped Debug package `b810981c6844` delivered 1,709 of 2,304 rows before
the connection closed at 30.04 seconds. It delivered the first row in
1.17 seconds. The execution watchdog counter stayed at zero. This package
also passed the clustered protected-range regression, including leader
replacement and decryption revocation.

The retained shard scan has a 20 ms work target, and Pgwire aims for a
1 MiB delivery page when its projection includes managed plaintext.
Shard row and byte caps, lease expiry, and authorization on either side of
each shard page still apply. Stripped Debug package `262fe9ae5195` reopened
all six processes on the populated encrypted APFS fixture. It delivered the
first row in 0.88 seconds and verified all 2,304 rows and all 135 MiB of
binary values against a point read in 20.58 seconds (6.56 MiB/s). Each
metadata node used the 16 MiB Pgwire retained-memory limit. The execution
watchdog counter stayed at zero. A second reopen verified all rows in
22.94 seconds (5.88 MiB/s), with the first row in 2.37 seconds.
On a fresh encrypted APFS fixture, the same package delivered all 256
rows and 15 MiB in 2.96 seconds (5.06 MiB/s), with the first row in
0.82 seconds. That regression also passed the delayed-page, lease expiry,
leader replacement, and decryption revocation checks.
With the eight-second client pause on a separate fresh fixture, the same
Debug package delivered all 256 binary rows in 10.25 seconds. The first row
arrived in 0.87 seconds, and the test passed lease expiry, leader replacement,
and decryption grant revocation. A fresh repeat delivered all rows in
10.33 seconds and confirmed that an expired cursor rejects a page read
before the test attempts to close it.

On a fresh encrypted APFS fixture, stripped Debug package `5b8a8c4df92a`
passed the eight-second pause with 256 rows and 15 MiB of protected values.
The client then canceled a second scan after receiving its first binary
row. Pgwire reported SQLSTATE `57014` before all rows were delivered.
After the administrator revoked the decrypt role, the same connection
retried the identical query and received `42501` before its first row.
The public projection still worked, and a new private read succeeded
after the grant was restored.

A separate scan on that package received its first protected row before
the administrator revoked the decrypt role. Without a client cancellation,
the active scan returned `42501` before delivering the full result.
Pgwire checks managed permissions before pulling a page and again before
publishing it. Rows already sent can still arrive after revocation.
Retrying the same query on the same connection failed before returning
any rows. The client could still read public columns.

A held SQL cursor can materialize public columns. The test fetched one
row, revoked the reader role and verified that the next fetch failed
with `42501`. Pgwire rejected a `DECLARE ... CURSOR WITH HOLD` that
projected the protected column even while the reader held the decrypt
role. This keeps decrypted cells out of the held cursor's spool.
[Pgwire page checks](pkg/antfly/src/api/sql/transport/pgwire.zig) ·
[Clustered range test](e2e/antfly/test_managed_enrollment.py)

The populated 2,304-row encrypted APFS fixture on macOS arm64 was reopened with
ReleaseFast package `514f09a803d6`, built with `-Dstrip=true`. Two
successive binary Pgwire scans each verified all 2,304 rows and 135 MiB
against a point read. The first rows arrived in 0.656 and 0.584 seconds.
The scans finished in 4.335 and 4.350 seconds, including client validation
(31.1 and 31.0 MiB/s). The Pgwire retained-memory limit was 16 MiB, and
the execution watchdog counter stayed at zero. Both scans used
`statement_timeout=0`.

The stripped macOS arm64 package at SHA-256 prefix `a7123a4f1ca3`
passed three clustered field-policy cases in 142.85 seconds. They
exercised independently authorized document fields and relational column
replacement with a shared role and with separate decrypt roles. The
tests verify role changes on existing connections and protect the
remaining private values across selective writes.
[Managed field-policy tests](e2e/antfly/test_managed_enrollment.py)

For independently assigned decryption roles, the SQL coordinator delegates
only the roles needed by the selected columns. It checks every required
role again against current membership when routing the read. If several
columns share a role, the replica can reveal those columns under that role,
and SQL returns the requested projection.

An administrative coordinator can reserve the missing files after cohort
admission. Each assigned data node confirms its exact voter slot with
metadata, derives a stable file identity for that slot, and signs an offer
with its enrolled root. The operator secret stays on the data node. Metadata
stores the expected proof digest for the file. A retry skips durable
reservations and resumes with the missing replicas.
Protocol 271 binds each file reservation to the committed cohort and its
assigned replica slot. Metadata can record a root-signed installation
receipt for a hidden range once the same store reports its runtime generation.
Protocol 272 lets the assigned store request a provisioning ticket signed by
its enrolled root. The store validates its local keyrings and opens the exact
reserved Lite file before signing a receipt. A fresh reporter on the same
root can resume the reservation. An acknowledged file that disappears
requires recovery. Protocol 273 gives each enrolled store a signed, paged
view of its own file reservations. The index retains acknowledged work so
a fresh reporter can find files it needs to reopen. Metadata rebuilds the
index from the file journal on snapshot recovery. A data server configured
with local keys and an exact runtime owner provider prepares one bounded
page per maintenance round. A separate root-signed bootstrap ticket carries
the original committed cohort. The data node verifies the cohort's exact
digest, range, member signatures, and local slot before giving the owner
the ticket, signed request, and ordered voter IDs. The file can be
prepared before the runtime is ready. It records an installation receipt
only when the owner supplies its generation and metadata confirms that
generation in the store report.
The controlled cohort host seeds the authenticated voter set in its encrypted
WAL before publishing the local directory. The optional managed Raft HTTP
routes use enrolled store-root signatures to open a peer channel and
authenticate each batch. The signatures bind the receiver, cohort, group,
channel and exact message bytes. A receiver tracks the sequence for each
active channel and issues a fresh channel after restart. The managed link
can send through the bounded Raft HTTP worker pool. It serializes each
peer's channel, coalesces context-free heartbeats, and lets other peers
make progress while one delivery is stalled. A node dispatcher can share an
HTTP listener across managed groups. It drains requests when retiring a
group and fences stale registrations during replacement. A managed mount
owns the host, route and delivery workers as one lifecycle. It copies the
peer addresses from the authoritative store directory so it can outlive
that catalog view. Each address must match the physical root named by the
signed cohort. Reopen checks the durable voter set against the ticket.
On each enrolled data node, set `storage.local.primary_keyring_dir`,
`storage.local.managed_field_keyring`, and
`storage.local.managed_operator_secret_file` to absolute paths. The last
file contains the exact operator-secret bytes used for enrollment. Antfly
reads 32 to 4096 bytes without trimming and clears its copy at shutdown.
Set `storage.local.managed_grant_secret_file` to a distinct absolute file
on each enrolled data node to verify row grants with a separate credential.
Give API servers that serve managed document lookups the same grant key.
A metadata-only API server can load it without the enrollment files.
The grant file contains 32 to 4096 exact bytes. The enrolled file and
its proofs keep their original operator-secret binding. Existing data
nodes without the grant file retain their original verifier. The field
keyring and operator secret stay on the data node. The reservation
worker mounts the hosts and the Raft progress loop advances
them while the catalog table stays hidden. The physical kernel can keep
either a document or relational Lite owner open with its enrolled file
and field key providers. The relational owner uses the schema epoch
from the verified metadata ticket during preparation. The data server
keeps that owner with the managed Raft mount and closes it before
releasing the storage kernel context. The node reports the retained
owner's current root selection through its normal store status. The
reservation sweep signs from that owner after its report is accepted.
Metadata checks that the generation still matches when it commits the
receipt. For replay, the protected Lite owner can commit an ordered
document or relational batch with its Raft position in the same native
transaction. Authenticated cohort Raft binds row commands to the exact
cohort and storage kind. Each replica applies the command through its
retained Lite owner before advancing its Raft projection. The projection
records a digest of the command. The owner seals private values before
writing rows and skips applied positions after reopen. Local managed Raft
ingress checks the write-scoped grant and row schema on the enrolled
writer before proposing. Each proposal can append only the exact bytes
admitted for that call. Followers replay the committed command without
a bearer grant. An internal point read uses the local leader's quorum
ReadIndex and waits for durable apply before reading the retained owner
with the requested grants. It returns the redacted document or public
columns by default. Access to the private value requires the decrypt
grant. Multi-range cohorts sign the shard count under metadata topology
protocol 274. The store checks the ticket's key bounds against the
deterministic layout and enforces those bounds at write admission, Raft
replay, and point reads. Previously enrolled single-range cohorts can
still serve internal row operations. Older multi-range enrollments
without a signed shard count stay fenced for row operations. An internal
administrative readiness read at the metadata leader checks every
reserved range and replica in one committed catalog snapshot. The
result includes a digest of the signed cohorts and verified file
receipts. A missing receipt or a changed active reporter or file
selection invalidates readiness. Under metadata topology protocol 275,
the administrative seal rechecks that evidence in the commit transaction
and writes one immutable decision for the table. The decision commits
the installed files and signed cohorts, so a retry can observe it after
a reporter disappears. Metadata recovery verifies it against the
durable receipts before accepting the snapshot. An administrative point
lookup resolves a qualified table name and binary row key only after the
seal commits. It locates the shard by comparing the key with the
deterministic boundaries and returns the scoped policy and the exact
enrolled voters. The receiving mount matches the cohort, policy
generation and replica identities before admitting a scoped proposal or
starting a quorum read. The data node accepts point reads over an internal
HTTP route that requires a service credential and a scoped row grant.
It resolves the qualified key again against the current catalog before
using the local Raft leader. The binary response preserves arbitrary
private column bytes when the grant authorizes decryption. A companion
internal point-write route uses a write grant for a put or delete. It
acknowledges the Raft term and index only after the applied cursor and
durable command digest confirm that exact write. A timeout after
local append reports an unknown outcome. The coordinator can request
the active data endpoints for the exact enrolled roots in the same
catalog lookup. It retries a write on another voter only when the
transport proves it was never sent or the peer confirms it was never
proposed. Metadata topology protocol 292 lets an administrator advance
the installed table's grant revision with a compare-and-swap. Managed
point operations re-resolve the current revision and update the mounted
verifier without reopening its encrypted file. Earlier grants fail
under the refreshed revision, and a racing lookup cannot lower a mount's
revision. The grant revision survives metadata snapshot and standby
replay. With the separate grant key configured, the data API's native
coordinator can authorize document point reads, decrypting reads, and
writes for a locally authenticated user. It reads the issuer, role
requirements and revision in the same metadata cut as the destination.
The user manager checks the live credential, account incarnation,
table permission and required role membership under its mutation lock.
The coordinator rejects identities with row filters until managed point
operations can enforce those filters. Metadata topology protocol 277
lets an administrator promote the exact sealed installation from a
reserved name to an active managed relation. The installation digest
and namespace claim commit together. Managed coordinator operations
require that active claim. Public HTTP document lookups use the qualified
managed route for published document tables. By default the response
redacts protected fields. A caller can opt in to plaintext with
`decrypt=true` on either document GET route or `antfly lookup --decrypt`.
Both views require local authentication, permission on the qualified table
and its live reader role. The plaintext view also requires the table's live
decrypt role.
The managed owner returns the requested view and the stored
`X-Antfly-Version` from the same quorum read. The owner restricts
decryption to the signed projection. The API applies the full projection
to the returned view, including public fields, and marks both views
`Cache-Control: private, no-store`. Ordinary documents reject
`decrypt=true`. Managed Raft writes use the committed timestamp for
the version across replicas. A row written by an earlier experimental
build keeps its stored version until the next write. Unpublished relations
stay absent. Public HTTP document batches accept inserts and deletes on one
managed shard. Deletes take precedence
over inserts for the same key. The endpoint waits for one durable Raft
apply, including when the caller uses the default propose setting. It
rejects cross-shard requests before proposal and returns HTTP 409 when a
submitted write's outcome is uncertain. Upgrade all voters serving managed
document batches before use. Multi-shard transactions, transforms, artifact
seeding remain open.

For tenant-scoped managed tables, the same signed principal carries the
tenant ID and the document projection, SQL column mask or managed writer
identity. A grant for tenant `north` that permits `profile.*` and excludes
`profile.private` must preserve both constraints when the owner verifies
it. Tenant SQL document lookups and guarded mutations pass the signed
principal and the caller through the document visibility check.
[Grant encoding and tests](pkg/antfly-embedded/src/usermgr/row_policy_authority.zig)
· [Tenant document operations](pkg/antfly/src/api/sql/execution/tenant_documents.zig)

The [tenant gateway contract](../docs/design/tenant-gateway.md) also applies
when storage is encrypted. A tenant SQL capability probe must have an empty
body, the expected fence and a live grant for the signed gateway identity.
It cannot request settlement. A successful probe describes the connection's
capabilities. Each subsequent operation still needs authorization. Revocation
can prevent an open transaction from committing, and restoring a grant at a
new revision requires a fresh assertion.

The encrypted gateway test runs the Go issuer and grant client against
six native processes on a disposable encrypted volume, with primary,
Raft WAL and transfer protection enabled. It checks probe rejection,
cross-tenant denial, conflicting revisions, revocation and regrant.
The local APFS run passed with macOS CLI SHA-256 prefix `ecfe85c883ab`.
Both this test and the encrypted document grant withdrawal test passed
again with stripped Debug CLI `f715d87104a1`.
[Gateway integration tests](e2e/antfly/test_tenant_failover.py)
· [Go issuer and grant lifecycle tests](../go/pkg/sdk/tenant_gateway_test.go)

Managed document and SQL point reads recheck the local authorization
revision, user instance and credential after the data response. SQL
range reads retain the admitting credential and repeat the check before
accepting each page. A local policy change during a read invalidates the
result.

Metadata protocol 353 requires live confirmation for managed document
point reads, writes and batches. Upgrade the coordinators and voters
before activating it. Earlier protocols allow a grant already sent to
another process to remain valid until expiry or an administrative
revision change.

The issuing data process registers the signed grant digest and caller
for the lifetime of one RPC, including its permitted retries. A voter
resolves the issuer's node and store through the cluster directory.
It challenges the issuer before admitting a write or read and again
before returning a row or absence. The issuer checks the credential,
user instance and authorization revision under its mutation lock.
Receipts bind a fresh nonce, the issuer, the registration and the
grant digest. Local issuers perform the same check directly. Expired
registrations, issuer restart, missing confirmation or an unavailable
issuer prevent admission. A regrant requires a new request. Each
coordinator still owns its own users and roles. A revocation on one
coordinator does not edit another coordinator's independent accounts.
Writes already admitted to Raft continue through deterministic replay.

For locally authenticated HTTP callers, the coordinator checks the
admitted credential and revision again after document projection and
before handing the response to HTTP. The same check covers single and
list manifest reads, dependency impact and freshness waits. Both a
current result and a timeout can name source documents. If authorization
changed, either result becomes HTTP 403 without the source names. This
check cannot retract a response already handed to the transport.

The [encrypted Raft lineage test](e2e/antfly/test_context_sources_auth.py)
pauses generation while two dependency requests wait for fresh data.
After revoking and restoring the observer's source grant, both the timeout
and the completed refresh return HTTP 403 without the source ID. A new
request with the restored grant returns the updated lineage.

Use [revoke_cluster_access.py](../scripts/revoke_cluster_access.py) with
Python and Requests to remove one direct assignment on every listed
coordinator. Supply the password through `ANTFLY_POLICY_ADMIN_PASSWORD`
and use direct HTTPS origins. Review the plan before applying it.

```sh
set -- --coordinator https://data1.example.org --coordinator https://data2.example.org \
  --admin operator --user reader --role decrypt
python3 scripts/revoke_cluster_access.py "$@" > revoke.json
python3 scripts/revoke_cluster_access.py "$@" --apply revoke.json
```

For a scoped table permission replace `--role decrypt` with
`--database default --namespace public --table orders`. Each conditional
delete checks the user identity, process incarnation and policy revision
under the local mutation lock. A partial run can be retried with the same
plan. Review a fresh plan if a pending assignment changed or its process
restarted. Planning, preflight and final verification each read all
assignments before rechecking any coordinator's stamp. This ordering
establishes a common point during each pass when all the reported
assignments held. A change on the first coordinator while the last is
returning its grants invalidates the pass, even if access was restored.
A failed verification leaves completed deletions in place. Within one
coordinator process a removed assignment must have a newer policy revision,
including on retry. An already absent assignment can retain its revision.
Use the original reviewed plan for retries. A verification result cannot
serve as a plan.

A verified result covers the named direct assignment on the listed
coordinators. It does not imply an atomic cluster-wide edit. Check inventory
completeness and access through other grants separately. Changes after a
coordinator's final stamp check can require a new plan.

Stripped Debug CLI `24e714692540` passed the local [three-coordinator
document drill](e2e/antfly/test_managed_enrollment.py). A regrant on the
last coordinator invalidated the reviewed role plan before the first
edit. The refreshed plan passed twice, and a partial table permission
removal resumed without regranting access. The [interleaving tests](../scripts/test_revoke_cluster_access.py)
cover a change during another coordinator's response in each pass.

The query coordinator also carries its release check through derived
search requests. Derived operators supply a restricted set of query
parameters. Each new search field requires an explicit choice of how to
populate it. Operators cannot override the caller's authorization predicate,
release callback, snapshot or deadline.

Interactive resolver reads retain the original local credential revision
across catalog binding, extraction and candidate lookup. The adapter
checks again after owner queries and scans, including missing results,
before handing each candidate to a consumer and before model dispatch.
The HTTP handler checks the serialized response before release. This
applies to reads, including administrative lists. A completed mutation
keeps its original status.

Stripped Debug CLI `24e714692540` passed four local [resolver HTTP
cases](e2e/antfly/test_auth.py). A loopback extractor held a request
while an administrator added and removed a destination row filter. The
original request returned 403 without the extracted text. A new request
returned 200 with the text. The other cases cover source scopes, exact
and prefix candidates, and redirects to another table. These checks
exercise standalone local authentication. They do not establish when
a remote issuer or another API process observes a policy change.

The same package passed eight [encrypted Raft cases](e2e/antfly/test_context_sources_auth.py)
covering graph targets and ranked index source grants on one and three
shards, revocation and regrant during generation, retry and fallback
checks, and a lineage wait that lost its original admission.

The coordinator checks source and graph permissions before rendering
custom reranker templates and again before handing candidates to the
model. A denial prevents fallback delivery on that admission.
For locally authenticated requests, agent generation checks the
credential and admission revision before each model attempt, including
retries and fallback providers. The generation runtime checks again after
provider quota waits and before returning the chain result. The public
query builder carries the same admission through tool turns and checks
it before releasing the serialized plan. Regranting access requires a
fresh request.
Retrieval and research repeat this check before returning buffered
answers or writing events to the client. A stream already in progress
ends with a fixed `Forbidden` error event on revocation. The checks cover future
handoffs. They cannot retract results already sent to a client or
provider.

Stripped Debug CLI `56f5d3de6c19` passed eight local cases across
encrypted Raft and an encrypted APFS volume. The [retrieval tests](e2e/antfly/test_context_sources_auth.py)
revoked and restored the table grant during a rate-limited call. Only the
initial provider received the prompt. With an unchanged grant the same
request reached the configured retry and fallback. The [query builder
test](e2e/antfly/test_query_builder_revocation.py) changed the grant during
each of two tool turns. Each stale request returned HTTP 403 without a
plan or another model call. Fresh requests completed both turns.

The six-process [managed enrollment test](e2e/antfly/test_managed_enrollment.py)
revokes read and write roles at the issuing node while another voter
requests confirmation. It checks that the rejected batch leaves the
original row intact and that regranting access cannot revive an old
request. On encrypted APFS, stripped Debug package `5fbe0fb171ee` passed
revocation during the second challenge for both a present and a missing
key. The test matched the registration and digest across challenges and
checked that their nonces differed. Both the voter and coordinator
returned HTTP 403. After regrant, the two reads returned 200 and 404
respectively.

The six-process drill also passed on `56f5d3de6c19` when the issuer
removed and restored access inside the same confirmation callback for
present and missing reads and batch writes. No voter accepted the stale
write. A fresh registration could update and then restore the row.

Package `5fbe0fb171ee` also rejected a stale
conditional delete with HTTP 412 after a regrant on the last coordinator.
The rejected plan left all three assignments intact. Applying a refreshed
plan twice denied document reads on all three. Resuming a scoped table
revocation after the first deletion denied batches on every coordinator.
The same package passed all twelve [released store migrations](e2e/antfly/test_backup_restore.py)
from the v0.3.10 plaintext Raft writer to encrypted Raft and QuePaxa on
encrypted APFS, using native and portable archives for document and
relational tables. It also passed both [standby promotion cases](e2e/antfly/test_standby.py)
for context vectors and artifact source permissions.

The [encrypted Raft retrieval test](e2e/antfly/test_context_sources_auth.py)
removes the reader's table permission while a local model fixture is
answering. The client receives HTTP 403 without the source or answer.

With CLI `5fbe0fb171ee`, both encrypted Raft and volume-backed retrieval
rejected the in-flight answer even when the administrator restored the
same permission before the model returned. The streamed response stopped
after an already authorized hit and a fixed error. A fresh request
returned the answer. The vector and graph tests also changed and removed
a source row filter while a local reranker held the candidates. The old
request returned HTTP 403 without hits or graph results. A new request
could obtain the reranked response, including traversal from public hits
to protected edges. These checks use local models and one coordinator.

From metadata protocol 352, relational routes add the current SQL
catalog revision to the table's persisted grant counter. Both point and
range coordinators and the data voter use the same rule. A role change
invalidates previously issued SQL grants, including retained pages.
A subsequent grant cannot revive a stale cursor. Unrelated catalog
changes can also force a fresh statement. Use the route's
`administrative_grant_revision` for the administrative compare-and-swap
when present. Earlier protocols use `publication.grant_revision` for
both purposes. The effective revision is computed during routing and
does not rewrite persisted tables. [Replica enrollment](pkg/antfly/src/metadata/managed_table_file.zig) · [Metadata transactions](pkg/antfly/src/metadata/storage/raft_apply_store.zig)

Named enrollment inside a single Lite file and migration of ordinary tables into
managed tables remain open. The relational point coordinator resolves a
published relation, its enrolled range and the login incarnation's inherited
SQL role IDs in one metadata read. It signs the read grant against that
publication's durable grant revision after rechecking the credential and its
restrictions. An authorized redacted grant carries the reader role. A native
decrypting grant also carries the decrypt role.

pgwire resolves the published relational schema for authenticated SQL
principals. An autocommit read such as
`SELECT visits FROM research.records WHERE _id = 'visit-42'` uses one exact
row key and one quorum read. The statement binding pins the table ID, physical
name and policy generation. Buffered row delivery rechecks the pinned policy
and the SQL roles used by the read.

A direct projection such as
`SELECT notes, visits FROM research.records WHERE _id = 'visit-42'` returns
the protected column as `BYTEA` when the caller holds the table's reader and
decrypt roles. Literal and parameterized prepared statements recheck those
roles on each execution. Single-table protected reads disable SQL spill, close their
pgwire stream at exhaustion, and exclude SQL cursors that can materialize
results to disk. A wildcard projection returns the public columns.

The six-process pgwire recovery test passed after a catalog peer TLS
failure became retryable within the original read deadline. It reads the
committed protected value while the original writer is offline, restarts
that voter, and verifies that a live decrypt-role revocation blocks both
literal and prepared private reads while public reads still succeed.
[Relational enrollment test](e2e/antfly/test_managed_enrollment.py)

Arbitrary expressions on protected inputs remain open. The current SQL write implementation handles autocommit
single-row `INSERT` with an explicit `_id`, and exact-`_id` `UPDATE` and
`DELETE`. A six-process cluster test passed for prepared writes, uniqueness
and version conflicts, a leadership change, cold reopen and live role
revocation. These commands require the
enrolled writer role and disable statement spill. Updates and deletes read
the public row with reader and writer authority before submitting its
version. A public-only update preserves the sealed value. The committed
command checks the absence or version against the ordered state and records
whether it changed the row. A conflicting command advances the applied
position without changing the row. The first failing predicate determines the
conflict even if a field key is unavailable during preparation. A write that
passes its predicates still needs its field key to seal a replacement value.
The protected primary commits the row change and its outcome together so
replay and follower promotion recover the same result. A write grant allows
private value replacement, and reading the previous value requires a
decrypt grant.
Public point reads project only the public columns from the packed row.
Pgwire can also project a permitted protected column when an exact `_id`
predicate is narrowed by conjunctive scalar filters. The filters and the
projection use the same returned row.
Public update preimages read that projection and the optimistic version in
one snapshot. They can do so while the field key provider is unavailable.
The conditional Raft encoding distinguishes insert-if-absent, a write or
delete at a specific version, and a public-only update. The existing
unconditional encoding remains readable. The Raft projection record can
carry the command digest and terminal outcome without row values. Before
enabling conditional writes, require every eligible voter to support this
encoding. The leader collects signatures from the enrolled roots over one
challenge for its election term and commits the proof to the encrypted
Raft projection. The [detached proof codec](pkg/antfly/src/metadata/detached_proof.zig)
uses different ML-DSA-87 contexts for the activation request and approval.
Each contribution binds the challenge, classical signature and enrolled
key ID. [Managed row replay](pkg/antfly/src/data/managed_row_log.zig)
checks the included public key against that voter’s enrolled fingerprint.
The encrypted WAL first records the activation using a
version that older readers reject. Later checkpoints retain that version
floor, including when an uncommitted activation is superseded by a new
leader. The activation record requires one classical signature and one
ML-DSA-87 contribution per enrolled voter in canonical order. Readers
reject truncated contributions, unknown protocols and signatures for a
different term or decoder. There is no intermediate activation upgrade.
A reader that cannot interpret the committed operation must reject
the delta and checkpoint, leave the WAL unchanged and allow a current
reader to reopen it.

A cold reopen checks the proof against the activation entry in the encrypted
WAL. It rejects an apply projection older than the
WAL's durable completed cursor because replay would skip the missing entries.
It also rejects an applied activation or conditional command in the WAL if
the projection lacks its activation proof.
Recovery reads the table's ordered receipt and conditional outcome in one
authenticated snapshot. It checks the command digest against the retained
Raft entry and compares the outcome with the apply projection when that
projection has reached the operation. It rejects an older table file if the
projection contains a row command beyond that receipt. A table file ahead of
the projection can replay from its receipt after a crash.
Keep each owner's outcome until the projection durably carries it and
recovery can use that projection through the replay boundary. An
owner can then reclaim outcomes in bounded batches during writes. The
reclamation cut comes from the persisted Raft applied watermark, since an
in-memory watermark can advance before the recovery boundary is durable.
Activated ranges identify each new row version by its Raft position and
retain the admitted source timestamp separately. Older rows keep their
original tokens until their first post-activation write. Compare versions
only within the row's pinned range and treat the token as opaque.
An authenticated write response distinguishes a committed uniqueness or
version conflict from a failed proposal or unknown outcome. Coordinators
report committed conflicts to the caller. A timeout explicitly returned
before proposal can try another voter within the original deadline.
A missing reply after possible submission returns an unknown outcome.
Reconciliation by an operation identifier that survives a lost reply
remains open. The client needs the identifier before the first submission
and must retain it across reconnects. Bind the identifier to the authenticated
principal, the enrolled table and range, and the logical operation. A retry
can then use the same identifier even when the preimage version has changed.
Reusing the identifier for different input must fail before another row
mutation.

Record the identifier and terminal result in the same protected primary
commit as the row mutation. Resolve the result through a quorum read after
checking the caller's current grant. A missing result cannot prove a proposal
was never submitted. If receipts expire, fence identifiers outside the
retained window before reclaiming them so a delayed retry cannot apply the
mutation again.

The protected relational primary can record an operation receipt alongside
its Raft-position receipt. The key uses the caller's observed Raft position,
principal instance and operation ID. The value records the logical intent
digest, original committed position and terminal outcome. The owner retains
the result for up to 65,536 ordered positions and reclaims expired records
in bounded batches. The managed data route binds the principal instance to
the signed write grant. It enables the new encrypted Raft command only
after receiving a capability proof from every voter and persisting the
new WAL format fence. Outcome lookup uses the same quorum barrier as a
managed point read, waits for the caller's observed position, and validates
the principal's current write grant. It returns the authenticated quorum
cut alongside the original term, index and outcome or a status for an
unknown, expired or conflicting identifier. A new operation can use that
cut as its starting position. A node rejects a claimed cut ahead of its
durable applied position before appending a row command or activating a new
WAL format. The coordinator can issue a signed ticket after checking the
current SQL write privilege and obtaining this cut. The ticket binds the
principal instance, enrolled range, exact row key, action and write intent.
Submissions and receipt lookups check current SQL privileges again.
Coordinators must use the same managed grant signing secret while tickets
are outstanding. The exact-key SQL adapter can derive an intent from the
original statement bytes and positional JSON scalar values. It looks for
a terminal receipt before evaluating a retry against a changed row.
An exact-key update or delete that finds no row records a zero-row outcome
with an atomic absence check. A retry returns zero even if another write
created the row after the first attempt. A row that appears before the
absence check commits causes a version conflict. Every voter must attest
to the zero-row decoder before this path can append a command. The signed
activation raises the encrypted WAL floor to checkpoint version 9 and
delta version 7. Earlier readers can still open a cohort that has only
activated tracked writes.

For a single exact-key autocommit mutation, submit the SQL statement and
positional scalar parameters to `POST /db/v1/sql` with
`"managed_write":{"action":"prepare"}`. Save the ticket from
`managed_write.ticket`. Resend the same statement, parameters, database
and namespace with `"managed_write":{"action":"execute","ticket":"…"}`.
For example, the statement can be
`DELETE FROM public.records WHERE _id = $1` with `["record-42"]` as
its parameters. Use `observe` in place of `execute` to look up the
original receipt without submitting a write. A committed observation
includes the original term and index as decimal strings and the outcome.
After a lost reply, observation or retry uses the same ticket with a
fresh authenticated request from the same user. An unknown observation
means the write may still commit. Recovery ends when the ticket leaves
the retained Raft window. A six-process test replayed committed writes
after data-leader failover, preserved a zero-row result after a later
insert, and verified that the revoked writer could no longer observe
the ticket.

This HTTP option uses a one-shot request with no connection handle,
transaction handle or custom read requirements. Pgwire clients can use
the same protocol through explicit autocommit commands.

```sql
MANAGED WRITE PREPARE DELETE FROM public.records WHERE _id = $1
MANAGED WRITE EXECUTE '<ticket>' DELETE FROM public.records WHERE _id = $1
MANAGED WRITE OBSERVE '<ticket>' DELETE FROM public.records WHERE _id = $1
```

Send each command separately. Bind the same positional parameters with
their original pgwire types on each request. Preparation and observation
return a single JSON text column named `managed_write`. Execution returns
the ordinary PostgreSQL completion tag with the original affected-row
count. A ticket can be used after reconnecting with the same authenticated
principal and relation binding. HTTP and pgwire tickets use separate
input encodings.

After an ambiguous completion, observe the original ticket before retrying.
If the outcome is still unknown, resubmit only with that same ticket.
After receiving the completion tag, poll for the receipt without executing
again. An expired ticket or conflicting intent requires reconciliation.
The stripped Debug CLI `8c8e279dbf18` passed two six-process encrypted
APFS tests. The standard range workload verified the applied updates on
both sides of a retained read's closure. The failover test verified the
receipt with one voter offline. Scripted tests cover lost replies and
terminal outcomes independently of election timing.

For an unattached durable HTTP prepared statement, create the resource
with `POST /db/v1/sql/prepared`. Then send the positional values and
`managed_write` to `POST /db/v1/sql/prepared/{prepared_id}/execute` for
ticket preparation, execution and observation. The ticket checks the
stored SQL, live binding and parameter descriptors. If the prepared
resource expires or its owner becomes unavailable, prepare the same
statement again with the same scope and descriptors. The new resource can
resolve the existing ticket while the Raft receipt is retained. Prepared
and one-shot HTTP tickets use separate input encodings. The six-process
relational test resolved the original receipt through a replacement
prepared resource. The same test exercised pgwire against a new data
leader and checked that a revoked writer could no longer observe a receipt.

Cluster pgwire supports autocommit managed
`CREATE TABLE` when durable SQL sessions and the managed grant key are
configured. Set `antfly.primary_key_policy` to the 32-digit hexadecimal
wrapping policy ID provisioned on the data nodes. Set `antfly.enrollment_id`
to a fresh nonzero 32-digit hexadecimal operation ID and retain it when
submitting the statement.

```sql
CREATE TABLE research.vitals (visits BIGINT NOT NULL, notes BYTEA NOT NULL)
WITH (
  antfly.storage_mode='protected_relational',
  antfly.managed_encryption='{"field":"notes","read_role":"11111111111111111111111111111111","write_role":"22222222222222222222222222222222","decrypt_role":"33333333333333333333333333333333"}',
  antfly.primary_key_policy='aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
  antfly.enrollment_id='bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb'
);
```

Replace the role identities and key policy with the cluster's assigned
values. If replicas still need to install files, pgwire returns SQLSTATE
`55000` with a pending receipt containing the durable table ID and the
enrollment ID. The same SQL principal can repeat the exact statement,
including the enrollment ID, to resume. For locally bootstrapped accounts,
the durable principal includes the account instance, which can differ
across nodes with the same login. Metadata-hosted pgwire needs local Raft
leadership to register the durable SQL connection, including after a
former leader rejoins as a follower. Operators can use the administrative
status lookup to observe publication during that interval. A ready
receipt includes `managed_installation_digest` for the published set of
encrypted replicas.

The metadata leader advances committed SQL enrollments after the
client disconnects. It uses the local reservation index to find work
and checks the committed reservation through Raft before advancing it.
The worker takes turns across pending tables before advancing to later
shard pages. A restarted leader can begin at the first page and reuse the
cohorts and files that are already committed. The local work index is
rebuilt from the catalog after snapshot installation. Explicit
administrative reservations retain their existing advancement path.

A live test with three metadata and three data processes withheld the
owner key until pgwire returned a pending receipt and the client
disconnected. The worker published the installation after key delivery,
including a run where the successor published five ranges and all fifteen
replica files while the accepting leader was offline. That run exercised
work beyond the first four-range page. The steady run replayed the
original SQL and recovered the matching installation digest. The
failover run rejected replay by the successor's independent local
account and recovered the unchanged installation through metadata
after the original node restarted. A separate steady run enrolled a
protected relational table using the durable identities of three SQL
roles and replayed its receipt after publication. After the admitting data
voter stopped, a prepared SQL query recovered the committed private
`bytea` from a surviving voter while the original process was offline.
The admitting process then restarted from its existing replica files.
The two document runs also exercised the public batch and lookup APIs.
They checked write authorization, rejected artifact seeds before creating a
row, and verified redacted and decrypting reads shared the same version.
Revoking the decrypt role blocked plaintext in the same client session.
The replica scan checked for both the raw private value and its base64 encoding.
[Managed enrollment test](e2e/antfly/test_managed_enrollment.py)

The private metadata enrollment lookup recovers the assigned catalog and
physical table IDs from the logical target and the original policy ID. It
reports whether the enrollment is reserved, sealed, or published. A published
result binds the active name to the exact installation digest across metadata
recovery, even when replica reports are temporarily unavailable.
A private administrative operation advances an existing reservation by
logical target and policy ID. It visits up to four shards per call and
returns the next shard when work remains in that pass. Once metadata
observes every required installation, the operation commits the seal and
publishes the exact installation. A retry can finish from an existing seal
and recover a published result without a new round of replica reports.
Protocol 278 adds reservation admission for a durable SQL command. Metadata
checks the command's catalog and database identity and verifies that the
command still owns the accepting lease before it stages a new reservation.
An exact retry by the same SQL principal observes the original reservation
after the accepting command closes.
[Server SQL catalog](pkg/antfly/src/api/sql/catalog/catalog.zig) · [Managed SQL point reads](pkg/antfly/src/api/sql/execution/managed_relation.zig)

#### Upgrading databases with a previously ignored declaration

Older ordinary table APIs could accept a `managed_encryption` schema annotation or a misplaced `protected_document` or `protected_relational` create option and return success. The ordinary storage owner never installed the field key or decrypt grants. Existing rows, indexes, logs, snapshots and backups have only the protection their actual storage and backup settings provided. A create option discarded before persistence may be visible only in the original request or deployment configuration.

Current ordinary create, schema replacement and merge-patch paths reject these declarations. A stored native schema containing the reserved declaration fails validation with `InvalidSchemaUpdateRequest`. The object-store owner rejects a managed declaration in either its read or write schema with `InvalidTableSchema` during capability validation. For an affected database, preserve a consistent copy with its historical keys. Use the previous release offline on that copy to read the original rows. Create a fresh protected table in an embedded directory, write the values through its authorized owner, and verify row counts, redacted reads and authorized decryption after a cold reopen. The protected table's catalog policy and key envelopes identify a successful enrollment. Account for historical copies and indexes separately when setting retention or retiring the source.

#### Converting a plaintext Lite table

Use a detached, closed Lite file with its own SHA-256 from a trusted
inventory. Configure the destination directory’s protected table authority
and choose a new table name. The operator secret authorizes enrollment.
Grant readers access to the new physical identity after checking its receipt.

```python
receipt = db.migrate_plaintext_table(
    "reports",
    {
        "storage_mode": "protected_document",
        "managed_encryption": {
            "field": "notes",
            "read_role": "reader",
            "write_role": "writer",
            "decrypt_role": "doctor",
        },
    },
    source="/recovery/closed.aflite",
    source_sha256=inventory_digest,
    operator_secret=issuer_secret,
)
assert receipt["rows"] == inventory_rows
table = db.protected_table("reports")
assert receipt["file_id"] == table.key_dependencies(operator_secret=issuer_secret)["file_id"]
```

For a v0.3.10 Lite database, use the original release’s `antfly lite export`
on the offline copy. Keep the plaintext export on an encrypted volume.
Pass its `.afb` path and digest to the same call. The suffix selects the
portable reader, which imports up to 16 GiB into an encrypted private
Lite file under the destination directory. Budget space for this file and
the new protected table. A current reader cannot open a v7 file directly.

The [native importer](pkg/antfly-embedded/src/storage/lite/protected_documents.zig)
accepts schemaless documents with required string fields and matching
relational schemas with protected blob columns. Public relational indexes
are rebuilt from the schema. The default full-text index is omitted to
avoid retaining protected terms. Other search indexes and roots with
named tables are rejected. The destination receives fresh file and field
keys. A private candidate receives bounded batches of sealed rows. A
cold read verifies every key, public value, decrypted field, write version
and TTL source timestamp before publication. For documents, migration
also carries forward the stored revision watermark for deleted keys.
The source digest is checked
again on the same open descriptor.

The [Python migration tests](../py/packages/embedded/tests/test_protected_tables.py)
passed with stripped Debug library `9f6b63a61ada`. They checked a single-table
portable export from the unmodified macOS arm64 v0.3.10 CLI, all 4,097
documents from a current Lite file, binary relational values and public
redaction after reopen. A wrong digest, a wrong operator secret, a missing
private field on the second page, a changed index definition and a source
with a named child table all failed before publication.

Keep the source offline during conversion. This is a full copy under the
exclusive directory guard. For a separate review step, supply
`stage_only=True` to `migrate_plaintext_table`. The same checkpoint
is used automatically before installation in a single-call migration.
The operator can discover pending names after restarting the process.

```python
for job in db.pending_plaintext_migrations(operator_secret=issuer_secret):
    if job["state"] == "cancelling":
        # Cleanup can already have removed the file. Keep retirement blocked.
        print("Incomplete cancellation", job["table"], job["file_id"])
        continue
    pending = db.protected_table(job["table"])
    inventory = pending.file_inventory(operator_secret=issuer_secret)
    dependencies = pending.key_dependencies(operator_secret=issuer_secret)
    assert dependencies["file_id"] == job["file_id"]
```

The checkpoint authenticates the policy, file identity, staging directory
identifier, row count, source digest and encrypted file digest. It does
not store the source path. Ordinary table creation cannot consume the
reservation. The table stays out of listings and generic backups are
blocked. Discovery authenticates the catalog even if a provider is offline.
Count both key versions as required until the file checks succeed and
the normal retirement inventory accounts for the published table.

Repeat the original migration call with the same name, schema and trusted
source digest. Check the policy and file ID first after an uncertain commit
because publication may already have succeeded.

* In `copying`, keep the unchanged original available. The catalog reports
  zero verified rows and a null file digest. The encrypted candidate saves
  its last row key, count, source digest and file identity every 256 rows
  and on the last page. Recovery compares any rows committed beyond that
  cursor before appending more. The receipt reports `resumed_rows` from the
  saved cursor. Verification reopens the candidate and checks all rows
  from the beginning. A portable export must be imported into encrypted
  scratch storage again on retry.
* In `verified`, the engine checks the entire encrypted file digest and
  opens both envelopes at the staged or installed location. The original
  media may be unmounted.

If a resumed copy cannot finish, for example because a later row lacks
a required field, preserve the source and select the exact `copying` job
from the pending list. To abandon it, run the following call with the
selected record.

```python
db.cancel_plaintext_copy(job["table"], file_id=job["file_id"], operator_secret=issuer_secret)
```

The operator must be able to open the partial candidate. The directory
records `cancelling` before unlinking the authenticated file. The name
stays reserved and both resume and publication are blocked until cleanup
commits. If interrupted, reopen the database, inspect pending jobs and
repeat cancellation with the same ID. Unexpected siblings in the staging
directory are preserved and prevent completion. Resolve them before
retrying. After cleanup the name can be used with a corrected source
and a new file ID. Verified and published files cannot be cancelled.

A crash can leave private staging directories outside the catalog if it
occurs before registration or during portable export import.
Preserve the plaintext source and its backups under the original access
and retention controls until cutover is verified. A clustered rolling
conversion requires separate orchestration.

Stripped Debug library `a3689bbab3d5` passed all 30 protected-table
and patch cases. The [recovery tests](../py/packages/embedded/tests/test_protected_tables.py)
closed the database, took the source offline and exercised both sides of
the installation rename by moving the verified file before reopen in one
case. They rejected a missing field key, a changed file, swapped candidates,
a different digest, changed field paths and changed decrypt or index grants.
Two independent reservations published in reverse order. A separate process was
killed during a 4,096-document copy. Recovery reused the same file ID
and a nonzero cursor, then verified redaction and decryption on both
sides of the cursor. A second interrupted copy encountered an invalid
final row. The test rejected a wrong operator secret, wrong file ID,
symlink substitution and cancellation of verified or published files.
It reopened a partially completed cancellation after an unexpected sibling
blocked directory removal, preserved that sibling and imported a corrected
source under the same name with a fresh file ID. Power loss during sync
remains unqualified.

With `ANTFLY_PLAINTEXT_COPY_ROWS=65537`, the same stripped Debug library
resumed a killed copy of 65,537 documents with 1 KiB private strings.
The test decrypted and compared every row, checked public redaction at
both ends of each 256-row page including the final singleton, and verified
the original file digest. The harness generates one batch at a time and
hashes the input as a stream. This run qualifies correctness only.

Stripped ReleaseFast library `70ad1cb41f48` passed the interrupted copy
at 131,073 rows on encrypted APFS. The run resumed from a nonzero
256-row boundary, verified every decrypted value and the original
source digest, and checked public redaction at each page boundary.
The companion cancellation test and the v0.3.10 plaintext export
migration passed separately. The large input was generated locally.

The 65,537-row interrupted copy also passed on encrypted APFS with
stripped ReleaseFast library `319943ac6408`. The same library passed 81
checks covering [released plaintext fixtures](../py/packages/embedded/tests/test_released_plaintext_upgrade.py),
protected tables, encrypted Lite files and managed archives. Cases that
also called the CLI used the existing stripped Debug executable
`fe7d33b1ec79`. The managed drill used real encrypted archives and local
restores with simulated S3 and GCS responses. Production IAM and cloud
storage recovery still require environment-specific qualification.

For portable plaintext sources, the encrypted import file now shares the
candidate's private staging directory. The importer creates it after
recording the copy reservation. On resume it rebuilds the import from the
digest-checked source and continues from the candidate's durable cursor.
Keep the original available until verification completes. Cancellation
removes the private import and lock files and refuses substituted symlinks.

Stripped Debug library `1ac32b994d66` passed 51 encrypted APFS tests,
including three interruptions with a v0.3.10 relational export. A second
run repeated all three. The two recovery cases interrupted import and
field copying separately, replaced damaged import scratch, and verified
all 1,025 binary rows in redacted and decrypted views after reopening
without the source. Cancellation preserved the source and removed the
staging directory after a substituted symlink was removed.
[Released migration cases](../py/packages/embedded/tests/test_protected_tables.py)

#### Rotating a named table’s wrapping keys

Stage the successor wrapping key in the mounted file or field keyring while retaining the predecessor. Call `antfly_db_protected_rewrap_key` on the writer root or use the corresponding Python method. The trusted host supplies its operator signing secret and the intended wrapping key ID. The operation selects that key independently of the keyring's active entry. A row grant cannot authorize this operation.

```python
vitals.rewrap_key("field", "clinical-field-2027", operator_secret=issuer_secret)
vitals.rewrap_key("file", "clinical-disk-2027", operator_secret=issuer_secret)
```

Field rotation authenticates the current key envelope, rewraps the same private data key, checks the successor can unwrap it, and commits one metadata record. The operation leaves existing row ciphertext and public index entries in place. File rotation first records an authenticated reservation for a new
`embedded/tables/<id>-<generation>.aflite` file and durably fences source
writes. Ordinary reads continue. The stable-snapshot copier writes a
consistent encrypted image under the successor wrapping key. A cold open
authenticates that file and its reservation fence before an atomic root
catalog update switches the named table to it. The operation then releases
the successor's fence. Rotation preserves the table identity, grants and
data keys.

After an interruption, reopen the directory and retry with the same key
ID. The operator can inspect the reserved suffix through `file_inventory`.
A completed staged copy is authenticated and reused. If the catalog already
selected the successor, a retry finishes releasing its fence. A completed
operation returns `true`. A subsequent request for the same active key
returns `false`. Use `cancel=True` with the reserved key ID before
catalog cutover to resume writes to the original generation. Retry an
interrupted cancellation with the same key ID. If the staged file exists, the signed inventory records it as cancelled even
when the successor wrapping key is unavailable. After recovering the
required wrapping keys, call `table.reclaim_retired_file` with the
cancelled suffix and omit the envelope digest. Reclamation checks the
file identity, wrappers and authenticated reservation fence, then
removes the file only when it has no open readers or writer.

The macOS arm64 embedded library with SHA-256 prefix `777a70702514`
passed cold-reopen tests with KMS failures before copying, after staging
and after catalog publication. The pre-copy case cancelled with the
successor key still unavailable. The staged case reused the same inode
without another KMS Encrypt request. Both cutover cases recovered the
original row and accepted writes after retry. Library SHA-256 prefix
`386ee4d3cfc7` also cancelled after staging while KMS denied the successor
key. Cold reopen recovered the cancellation record, and reclamation
rejected a replacement with matching key identifiers before accepting
the original staged file once KMS access was restored. This build refused
selected-table archive publication during a pending rewrap and exported
successfully after retry or cancellation.
[Independent writer checks](../py/packages/embedded/tests/test_kms_encryption.py)
cover the current descriptor at all four failure points. The test no
longer needs an intermediate encrypted writer from this PR.

An independent process using library `623f1e0d07c1` verified the write
fence at all four failure points. The writer reused a proof
issued before rewrap, opened the active file with one KMS Decrypt call
and received `FileBusy` at the pending write. A separate reopen verified
the attempted row was absent. Writes succeeded both before reservation
and after retry or cancellation. These runs used a local KMS fixture.

The [embedded archive tests](../py/packages/embedded/tests/test_protected_archives.py)
use a digest-pinned plaintext export from the released v0.3.10 Lite CLI.
The current SDK stages a protected field migration, closes the database,
removes the plaintext export and publishes the verified migration on
reopen. It writes a second row, seals both rows in an encrypted archive
and removes the source database. After restore, the test removes the
archive and transfer key, reopens the destination and checks redacted
and decrypted reads for both rows. A separate interpreter also verifies
nested field redaction. Stripped ReleaseFast SDK `8bed4df69d52` passed
this sequence. Intermediate protected formats from PR builds are outside
the release migration contract.

Retain both keys through an ambiguous publication and retry after reopening.
The same catalog commit records the predecessor's file suffix, file ID,
cipher and both wrapping key IDs in `retired_generations.files`. The
mounted owner authenticates the ordered history against the active file
suffix. A null predecessor suffix identifies the original `<id>.aflite`.
The inventory records dependencies at cutover and remains readable after
the old wrapping keys are withdrawn. An encrypted table archive contains
the active file and its recovery metadata. Use the source directory's
inventory for local predecessors. Older cutovers and scratch files left before the copier publishes its
reserved pathname still require filesystem reconciliation.
Call `table.file_inventory(operator_secret=secret)` on the writable directory
root to compare its catalog with local file entries. It
separately shows active files, recorded predecessors, pending successors,
cancelled successors and untracked generation filenames. It reports
missing entries and unexpected types, including symlinks. For a recorded predecessor,
`table.verify_retired_file(version, operator_secret=secret)` checks the
file ID, cipher and both historical wrapping keys against the cutover
record. New cutovers also pin the SHA-256 digest of the authenticated file
key envelope so a different generation with the same file and wrapping
key IDs fails verification. Use `version=None` for the original filename.
Check independently retained copies before retiring a wrapping key.
On macOS arm64, library SHA-256 prefix `e7ac60dd0572` rejected a substituted
file with matching IDs, a symlink and unavailable historical keys.
The macOS arm64 embedded library with SHA-256 prefix `b520d5807ac2`
passed the successive rewrap, cold reopen and data-key replacement archive
tests. File rewrap recorded the field wrapper while its key was unavailable.

Provision space for a complete successor copy and keep the credentials
needed by existing readers and backups. After reconciling retained copies,
an operator can call `table.reclaim_retired_file` with the predecessor
suffix and its exact cutover envelope digest. The owner authenticates both
wrappers, excludes concurrent owners with the writer lease and exclusive
inode lock, and checks the shared reader region before removing the data
file. A busy file stays available for its readers. The operation syncs the
directory and retains the signed history and lock sidecars. Retrying with
the same digest syncs an already absent path and returns `false`.
Older inventory entries without envelope digests and untracked files
require separate reconciliation. The macOS arm64 library with SHA-256
prefix `a4050a16f2a2` passed the SDK remove-and-retry tests, including a
retry after reopening. The embedded Zig owner also supports writing a new standalone
physical snapshot with `copyRewrappedFile`.
[Protected table rotation](pkg/antfly-embedded/src/storage/lite/protected_documents.zig)

Include retained embedded managed-table exports in the key-retirement
inventory as `managed_afe`. The audit checks the outer wrapper and
cold-restores each named table on encrypted scratch to authenticate its
file and field wrappers. An unavailable historical key leaves that copy
unverified. Reconcile remaining live databases, predecessor files and
clustered backups separately. [Backup preflight](../docs/reference/backup-preflight.md#check-a-retention-inventory-before-retiring-a-wrapping-key)

#### Replacing the managed field data key

Clustered enrollment can pin the initial file and field wrapping key
IDs with `"initial_wrapping_keys":{"file":"clinical-disk-2027","field":"clinical-field-2027"}`
inside `managed_encryption`. The metadata reservation binds both IDs in
the policy digest. Make both named keys available on every prospective
replica before enrolling. The replica selects them independently of the
keyring defaults. Each owner checks the wrappers before it
acknowledges installation, including when it resumes a file it already
created. The option requires metadata decoder 322 and upgraded data owners.
The macOS arm64 package with SHA-256 prefix `a13d48b78249` completed staged
AES-256-GCM document enrollment after the issuing pgwire client disconnected.

The clustered storage owner can stage a managed checkpoint under explicit
successor file and field wrapping keys. It keeps the enrolled file ID and
policy binding, generates fresh data keys, and imports the authenticated row
stream at the selected Raft receipt. Before making the candidate available
to the installer, it cold-opens it with both successor providers and checks
the receipt, including its conditional outcome. Ordinary checkpoint
recovery uses the receiving owner's configured providers. The explicit
successor keys are a storage operation. Metadata decoder 323 can reserve
a rotation for an installed replica of a published managed table. The
administrator binds the reservation to the digest of the signed installation proof,
checkpoint term and index, manifest digest, and digest of both successor
wrapping key IDs. An installed proof remains required when authorizing
or observing the reservation. Cancellation keeps the sequence in the
journal so an old request cannot reopen it. Existing provisioning tickets
carry the installed proof independently of this reservation. On macOS
arm64 the Raft recovery test runner with SHA-256 prefix `4105be679df3`
checked the decoder floor, an incorrect predecessor proof and conflicting
checkpoint, restored the reservation from a snapshot of a published
cohort, and rejected replay after cancellation.
The replica owner requests a read of the reservation by sequence using a
signature from its enrolled store root. Metadata rechecks the live reporter
and installation before returning the exact pending authorization. The
owner checks the reserved manifest digest and both named wrapping keys
before importing the authenticated checkpoint into a private candidate.
The split runtime passes the reservation and sealed manifest through a
dedicated internal storage-kernel call. The kernel checks them against
its mounted replica, opens the manifest and chooses the successor keys
from the locally enrolled keyrings. Ordinary provisioning, bootstrap and
checkpoint staging retain their original calling formats. The macOS arm64 Raft recovery test runner with SHA-256 prefix
`591ea31c569b` staged from the authorized checkpoint, cold-opened the
candidate with both successor wrappers and checked its committed receipt.
A changed key, manifest, signed sequence or cancelled reservation prevented
staging. The split-kernel call was qualified on macOS arm64 with the
Raft recovery runner at SHA-256 prefix `adbf9c4c6448`. It used a context
created by the exported kernel ABI, rejected a provisioning-only ticket
and altered manifest, then staged a candidate that reopened with the
exact successor wrappers and committed receipt. Rotation preparation can
publish the resealed primary, matching encrypted apply projection, and
encrypted Raft WAL as a single durable candidate at the authorized cut.
The candidate path includes the reservation sequence and sealed manifest
digest. The routine checkpoint selector uses a separate path. The rotation
verifier refreshes the signed reservation and checks the actual file and
field wrapping IDs from the authenticated primary before accepting its
receipt. It returns a selection that includes the reservation sequence and
digest of both wrapping IDs. The durable selection record accepts a
rotation at the same checkpoint only for the same cut and manifest.
Cold startup uses the recorded sequence to locate the generation and
checks its authenticated wrappers before admitting the primary. A later
selection must retain a valid rotation sequence and wrapping digest.
Metadata decoder 324 supports a cutover decision signed by the enrolled
replica owner using its existing Ed25519 store-root identity. The proof
binds the live reporter, installed replica,
reservation sequence, cut, sealed manifest, and successor wrapping digest.
The metadata transaction checks the live installation and accepts either
cancellation or cutover for that reservation. It accepts an exact retry
of the committed decision. Decoder 325 requires an ML-DSA-87
countersignature when the replica's root has an enrolled verifier. Reads
of hybrid decisions verify the signature against that enrollment, and
metadata recovery checks the decision against the verifier in the
snapshot. A recipient that has applied a hybrid cutover retains the exact
decision across later snapshot installs. Even on a cold restore with no
previous snapshot, an installation countersigned by ML-DSA-87 requires
hybrid proofs for every retained cutover, selection and cancellation
recovery receipt. This includes the previous selection. A replica retaining
a countersigned cancellation also checks later reservations and any
intervening selection for hybrid proofs when installing a snapshot.
On a classical installation this comparison needs the older receipt.
A cold restore cannot infer the previous cancellation after it is gone.
A countersigned selection also requires hybrid proofs for subsequent
rotations, including intervening rotations retained by a newer snapshot.
This applies even when the original cutover predates enrollment.
Historical decisions signed
before ML-DSA enrollment remain readable. The rotation fence records the
prepared successor and the retiring owner's exact committed Raft state in
the sealed selection file. The range fence stops local progress and peer
admission at that cut. On startup, the mount path can resolve the fence
after a committed metadata decision by opening the prepared generation
and checking the cut and wrapping digest. A signed recovery lookup can
also confirm cancellation and restore the exact predecessor selection. If
the predecessor used the original local owner, recovery clears the
selection record. Decoder 326 gives a rotation reservation a `resume_cutover`
option to authorize startup submission of a fenced cutover. The recovering owner reopens the candidate
at the recorded Raft cut before signing. It uses the current reporter on
the same enrolled physical root and the enrolled ML-DSA verifier when
present. Startup reads metadata again before selecting the candidate. If
the submit result is uncertain, the fence stays in place until that read
confirms a decision. Decoder 327 lets a resumable reservation require a
durable selection acknowledgment with `confirm_selection`. Before
mounting, the owner reopens the selected generation, verifies the
wrapping digest and syncs the selection directory. It then signs the
exact reservation in a separate proof domain and submits the acknowledgment.
Metadata requires the current reporter on the enrolled physical root and
its ML-DSA-87 countersignature when enrolled. Recovery can observe the
acknowledgment after a lost reply without submitting again. A metadata
snapshot can add this proof to the exact committed cutover. Once admitted,
the selection proof must survive future snapshot installs. The macOS arm64
recovery runner at SHA-256 prefix `134a3afa696e` simulated lost replies
after committing both proofs. It recovered the selected generation,
rejected a tampered ML-DSA-87 signature, accepted a forward snapshot with
the selection proof, and rejected a later snapshot install that omitted
the proof. Bootstrap tickets retain the committed wrapping policy after
acknowledgment. Startup requires a sealed selection at that rotation
sequence with the committed wrapping digest and a checkpoint at or after
the cutover. The original cut must match the committed manifest. A
missing selection or a valid older selection recovered from a disk
snapshot blocks the mount. The journal retains the committed decision
across metadata snapshot installs. Rollback protection requires both a
metadata server that includes the committed intent and a data server that
enforces it during mount. The macOS arm64
recovery runner at SHA-256 prefix `14fe78f9313b` rejected a missing local
selection and a replayed selection from the same root. It reopened the
committed generation and accepted a newer checkpoint with the same
wrapping policy. Decoder 328 permits another rotation after the previous
one has a signed selection acknowledgment. The successor reservation
binds the predecessor sequence and the digest of its exact selection
record. A pending or cancelled successor preserves the last committed
wrapping policy for startup. A committed successor advances that policy.
Metadata retains the current reservation and the preceding signed
selection. Recovery distinguishes a retained commitment from a cancelled
attempt. A lookup below the retained floor fails without changing the
local selection. Metadata snapshots can move the floor forward while
preserving verification against the enrolled ML-DSA key. The macOS arm64
recovery runner at SHA-256 prefix `968d940e9023` exercised consecutive
successful cutovers under different wrapping policies, with a cancelled
reservation between them. It rejected an incorrect predecessor digest
and snapshot rollback after advancing the committed policy.

Decoder 329 adds the `live` reservation option. The managed-file sweep
visits an opted-in reservation even when the running reporter already
acknowledged installation. The storage owner checks only the candidate
paths derived from the reserved cut and enrolled voters. It reopens an
already-published candidate and verifies its manifest, wrapping policy
and exact Raft state before taking a durable fence. The sweep then closes
that owner and uses the normal startup decision lookup to reopen the
successor or the predecessor. A lost decision reply leaves the fence in
place for retry. Metadata allows one unresolved live rotation per cohort.
An outstanding cancellation retains that slot until the voter confirms
that it reopened its predecessor. Historical cancellations can request
this confirmation through the same administrative action.
A single-voter leader has a planned interruption during cutover. A
multi-voter target must be a follower in a fixed cohort of at least
three voters. Before fencing, the target asks the current leader and
enough other enrolled voters to form a majority of the original
cohort without the target. Each peer checks that it durably applied
the requested cut in the claimed leader term. The request and response
bind the cut, rotation sequence, candidate manifest digest, and a fresh
nonce. They also require ML-DSA-87 when both endpoints have enrolled
verifiers or the cohort's retained policy requires it. The target checks
that its local Raft state and membership still match before it fences,
within one second of starting the probes. Two-voter, joint-consensus,
and insufficient-quorum configurations defer the cutover.
Decoder 330 lets a live reservation carry fingerprints of the successor
file and field wrapping key IDs. After authenticating a checkpoint
transfer, the receiver compares its cut and sealed manifest with the
reservation. It resolves both fingerprints in its configured keyrings
and checks the resulting IDs against the reservation digest. It can then
publish a rotation candidate from the received projection and primary,
and cold-verifies an existing candidate on redelivery. A restarted reporter can renew the staging ticket on the
same enrolled physical root. Ordinary checkpoint recovery still runs if rotation
preparation is deferred.

Decoder 331 adds the node-local admin route
`POST /admin/v1/raft/groups/{group_id}/replica-rotation`. Send it to the
target data store with the normal admin credentials and the expected
next sequence. The store ID fences requests routed to the wrong node.

```json
{
  "store_id": 42,
  "sequence": 1,
  "file_key_id": "disk-next",
  "field_key_id": "fields-next"
}
```

The target pins its durably applied committed cut, publishes the encrypted
projection and primary archive with a sealed manifest, then asks
metadata to authorize that exact capture. Retrying the same sequence
and keys reuses the capture or returns the active or successful phase
already recorded in metadata. The managed-file worker can stage the successor from the
published capture after a process restart. A fresh local capture requires
an applied index beyond the current selected checkpoint. Cutover still
requires the exact Raft state. If the replica advances beyond the reserved cut,
cancellation and a new sequence are needed.

Decoder 332 adds
`POST /admin/v1/raft/groups/{group_id}/replica-rotation/cancel`.
Send the same target `store_id` and exact `sequence`. The request returns
`202` with `rotation_cancelled` while recovery is pending. A retry returns
`200` with `rotation_cancel_recovered` once the mounted owner has observed
Raft leadership and signed the predecessor's recovery. Metadata verifies
the enrolled ML-DSA-87 signature when required and then releases the
cohort's rotation slot. Cancellation cannot reverse a committed cutover.
The macOS arm64 runner at SHA-256 prefix `2ca7ee2d806a` exercised a
fenced cancellation, a lost receipt reply and later admission of a
sibling rotation. It rejected a damaged ML-DSA-87 receipt and a snapshot
that would drop the recovery proof. The HTTP test checked admin
authorization and both cancellation responses.
The macOS arm64 runner at SHA-256 prefix `38ff28afa4a9` exercised
a three-voter readiness exchange with independently enrolled keys. It
required the leader and the other follower, rejected a replay and a damaged
ML-DSA-87 response, and rejected a request stripped of its ML-DSA-87 proof.
The same runner passed the existing metadata recovery and HTTP admin
tests. In two packaged macOS arm64 runs with server SHA-256 prefix
`3198cf5f9c7f`, the drill started three metadata voters and three data
voters with enrolled ML-DSA-87 keys and rotated the wrapping keys of a
protected document replica. While the current leader answered and the other
follower's readiness request was blocked, the rotation stayed authorized
and the target's durable selection did not change. After both peers
answered, the target selected the successor and reopened it after a cold
restart. The cluster committed and decrypted a new write with the other
follower offline, so that commit required the rotated voter.
Those first two runs retained both generations of wrapping credentials.
For a newly staged rotation with explicit key IDs, the successor uses
the requested file wrapper for its consensus WAL, apply projection, and
local snapshot envelope. The completed selection record uses that same
wrapper. When a previous selection exists, the pending fence preserves
its wrapper so a cancellation can restore it. A later checkpoint
inherits the mounted generation's file wrapper. The transfer manifest
and captured backup objects still use the separate snapshot provider.

The updated drill passed twice on macOS arm64 with server SHA-256 prefix
`9d2478b47874`. It removed the predecessor file and field wrappers from the rotated
voter's recovery configuration while retaining the separate snapshot
provider. The cold-opened successor accepted authenticated Raft batches,
then helped commit and decrypt a new value with the other follower
offline. The previous server build could not commit that write under
the successor-only recovery configuration.

Reconcile predecessor directories, previously staged generations, and
retained checkpoints and backups before retiring a provider key. Other
replicas can still need the predecessor key even after one target
successfully cold-opens with the successor credentials. For a retained
managed Raft snapshot, the retirement audit streams the authenticated
outer snapshot, transfer manifest, projection and primary archive. It
reports the wrapping dependency and cipher of each component and the
digest of the complete ciphertext. The macOS arm64 native verifier test
with runner SHA-256 prefix `49f2656265f3` checked four distinct wrappers
and rejected an invalid inner terminator under a newly authenticated
outer snapshot. The packaged server with SHA-256 prefix `efe7c213108f`
rejected malformed CLI evidence and passed the six-process successor-only
rotation drill. The same retirement inventory now authenticates
local selection records and reports their actual wrapper in both
selected and fenced phases. It also binds the plaintext rotation intent
to the sealed manifest of a retained local capture and authenticates
the projection and primary archive. The macOS arm64 runner with
SHA-256 prefix `043868f8877e` exercised both formats, including an
authenticated fence with an invalid committed cut and a capture with a
damaged primary archive. The packaged server with SHA-256 prefix
`604ba45725e8` ran both auditors on files from a six-process rotation.
The selection used the successor file key and the retained capture
still required the original transfer key.

When transfer verification is enabled, the fleet retirement audit groups
Raft copies by logical snapshot digest across voter-specific WAL wrappers.
A disagreement about the group, index, term or transfer dependencies blocks
clearance and keeps known key dependencies in the report. A WAL-only audit
cannot clear the keys that protect the inner transfer.

For a stopped physical generation with a sealed cohort manifest, the
retirement audit authenticates the consensus WAL, apply sentinel and
apply group directory envelopes, both primary wrappers, and the base
manifest and all listed snapshots. It pins the exact retained bytes
with a deterministic digest and refuses unrecognized files and
unlisted snapshots. The macOS arm64 packaged rotation drill with
server SHA-256 prefix `f979e72e1783` verified a retained document
generation copied without lock files. It matched an independently
computed digest and reported successor wrappers for the consensus WAL,
apply storage and protected primary. The retained transfer manifest
and archive streams still required the original transfer wrapper.
After the audit, the rotated voter cold-started with the successor
primary wrappers and committed another protected write. The same drill
observed the original Lite primary in a separate managed table directory
after cutover. Its file envelope still named the predecessor wrapper.
Inventory the ordinary primary and the ordinary Raft storage together
before declaring the predecessor key eligible for retirement. The
stripped macOS arm64 package with SHA-256 prefix `bc184f3f6b8d` passed the
six-process rotation drill. It authenticated both wrapping keys in the
original managed primary and matched an independent digest of the
original Raft log, managed apply and snapshot subtrees. The original
consensus WAL and both apply owners still required the predecessor key.
That fixture had no ordinary snapshots.

Standalone managed primary checks use the same five cipher dependencies
as the SDK. The verifier authenticates the scoped file key and field key
against the operator's trusted binding, file ID and table kind. The fleet
audit compares each component across copies with identical ciphertext
digests. A missing component prevents cipher clearance.

Retained ordinary and physical Raft directories combine the wrapper
inventory with authenticated WAL records, manifest frames and sorted
runs in one directory walk. Physical generations include both primary
wrappers and the managed field codec.
Supply the historical manifest checkpoint path and sequence from the
retention inventory to authenticate older generations. Missing sequences
leave the scan incomplete for clearance. A known dependency still blocks
retirement. This scan does not replay the WAL or verify row contents.

On macOS, stripped Debug CLI `322be4b20fb5` passed the strict
post-quantum relational AES drill. It wrote 4,160 rows for compaction,
recovered a lagging voter with an interrupted spool file, transferred
the checkpoint, audited the ordinary Raft directory and reopened the
cluster. The test also required a committed update receipt with one voter
offline. Two runs before the spool fix failed at distinct points. One
timed out waiting for that receipt and the other failed to elect a donor
while a replica reported `ManagedApplySnapshotProtectionRequired`.
The successful run does not establish the cause of the receipt timeout.
The same binary passed the six-process rotation drill with 257 additional
protected documents and cipher checks for ordinary and physical Raft
directories.

On macOS, stripped Debug CLI `5c740c97ad0a` passed the six-process
rotation drill with 4,097 additional protected documents. The drill
checked the original primary on each stopped voter for both retirement
suites, withdrew the old credentials, cold-restarted all data voters and
verified the 4,097 history rows plus 64 later writes. A request sent to
the wrong store returned HTTP 409 with `StoreRootEnrollmentChanged`.
The distributed runtime now resolves the response code and error name
before crossing into the separately compiled HTTP kernel. A voter still
awaiting registration returns HTTP 503 before it can request a ticket.
[Snapshot retirement evidence](../docs/reference/backup-preflight.md#check-a-retention-inventory-before-retiring-a-wrapping-key)
[Packaged rotation drill](e2e/antfly/test_managed_enrollment.py)

Stripped Debug package `0cffd8028834` passed the interrupted rotation
drill on encrypted APFS with 257 and 4,097 additional protected documents.
Set `ANTFLY_MANAGED_ROTATION_ROWS=4097` to run 33 batches. The drill
interrupted the target before selection, resumed it and reopened it again after selection,
committed a new write, then took the former leader offline. The rotated
voter became leader. Four readers checked every decrypted document and
sampled public projections at batch boundaries. During rotation the
[replica owner](pkg/antfly/src/data/managed_replica.zig) stages a new
generation under the same enrolled file ID. It generates fresh file and
field data keys and imports the protected rows under the successor keys.
The [native checkpoint test](pkg/antfly-embedded/src/storage/lite/protected_documents.zig)
directly compared the original and rotated keys and verified that both
changed. The packaged test observed withdrawal of the old keyrings and
successful reads. This workload starts with an existing field policy.
Converting a plaintext field requires separate qualification.

Stripped Debug package `27e2ffdaa758` passed both workloads on encrypted
APFS after extending the drill to all three Raft voters. After the
interrupted voter became leader, the test rotated each remaining voter
in turn, audited the stopped selected and retained copies, and withdrew
the previous file and field wrappers from its live configuration. All
three restarted together and elected a leader in a higher term. Each
reported its selected generation. The test crossed the durable reporting
interval with 64 additional proposals and required every voter to advance
past the pre-write watermark. It checked every history and suffix row
and sampled public redaction. The 257-row run took 143 seconds and the
4,097-row run took 535 seconds, including setup and teardown. Retained
copies still have their own key dependencies.

Stripped Debug package `decae1018581` passed live replica rotation with
quorum loss and the document checkpoint catch-up drill using HAProxy
3.2.28 and OpenSSL 3.5.9. In the strict relational AES drill the
`checkpoint-after-restore` insert returned an unknown transaction
outcome after a voter restarted. Package `5fbe0fb171ee` reached the subsequent
suffix writes before encountering the same ambiguity. Neither run
replayed an untracked insert. The drill now prepares one managed-write
ticket per pgwire insert and observes the same ticket after an ambiguous
response. A committed receipt must report an applied operation, a positive
term and a positive index. This does not resolve an untracked write
whose client has already lost the completion tag.

After cold restart, receipt checks acquire a fresh observation grant
under the current authorization revision. They check the table identity,
policy ID and write role before comparing the original operation's
term, index and outcome. A grant from before role edits was rejected
with HTTP 403 during the first ticket-based run. The next run verified
the receipt but encountered a SQL scope change preparing a new write
after failover. The drill now opens a fresh writer for that operation
and retains the existing sessions for prepared reads and revocation.
With these checks, the strict relational AES checkpoint drill passed
in 566.95 s on `5fbe0fb171ee` with HAProxy 3.2.28 and OpenSSL 3.5.9.
This qualifies the local proxy fixture only. Hosted transport, cloud
key access and recovery from retained provider copies require separate
evidence.

Stripped package `bc184f3f6b8d` passed the six-process strict post-quantum TLS
compaction drill in 447.33 seconds with HAProxy 3.2.28 and OpenSSL 3.5.9.
The audit copied the stopped ordinary replica's Raft log, managed apply
and snapshot subtrees, then matched an independent digest of those bytes.
It authenticated the populated checkpoint's snapshot, manifest,
projection and primary wrappers. Omitting the checkpoint from the
inventory or corrupting the copy's ciphertext produced no audit report.
The original replica reopened the retained checkpoint and served writes
from before and after compaction. Snapshots retained outside the
supported layout, larger fleets and rolling versions remain to be
qualified. [Packaged compaction drill](e2e/antfly/test_managed_enrollment.py)

The relational variant passed in 603.37 seconds on the same stripped
package with AES-256-GCM and strict post-quantum TLS. A restarted
recipient fetched the compacted checkpoint from its donor and served
rows written before and after compaction. The detached audit included an
additional donor checkpoint copy in `snapshots/retained/` to exercise
that layout after transport could release its pins. It matched an
independent digest, authenticated all four wrapping-key roles for each
checkpoint, and rejected an omitted or damaged retained copy.

The stripped macOS arm64 package with SHA-256 prefix `a7123a4f1ca3`
repeated the relational AES-256-GCM drill over strict post-quantum TLS
in 421.85 seconds. The operator retirement audit included the donor
checkpoint and its detached copy. It blocked retirement of the wrapping
key used by both copies, verified the same inventory for retirement of
an unrelated key, and marked the inventory unverified after corruption
of the detached copy. It also marked ordinary Raft cipher retirement
unverified. A pgwire write used the same managed write ticket throughout
the final failover and returned the committed result.
[Retirement runbook](../docs/reference/backup-preflight.md#check-a-retention-inventory-before-retiring-a-wrapping-key)

If a tracked SQL point write loses its reply, the coordinator can read
the original ticket once under current permissions and return a confirmed
decision. It never resends the mutation during recovery. If the grant has
been revoked, the deadline has expired or the outcome cannot be confirmed,
the write remains ambiguous. On SQLSTATE `40003`, observe the original
ticket before taking further action. Never replay an untracked mutation
on the assumption that it failed.

The stripped macOS arm64 CLI `68e01c452b85` passed the six-process
wrapping-key rotation drill with the optional WAL cipher audit on the
stopped ordinary replica and the installed generation. Both scans
matched their pinned digests and WAL segment inventories.

The macOS arm64 CLI `41d6cb7b58d3b` was built with `-Dstrip=true`
and passed the six-process rotation drill in 40.51 seconds with both
the WAL and manifest cipher audits enabled. The stopped ordinary
replica and installed generation matched the pinned digest and
wrapping-key inventory. The audit authenticated the live manifest
journals and current checkpoints on the ordinary replica and sealed
transfer manifests in the installed generation. It rejected a modified
retained manifest. Historical checkpoints without an authenticated
sequence remain pinned by the generation digest and appear in the
`unverified_checkpoints` count.
[Retained generation verification](../docs/reference/backup-preflight.md)

The stripped macOS arm64 CLI `027c7abfd818` passed the six-process
rotation drill in 48.05 seconds with the sorted-run cipher audit
enabled alongside the WAL and manifest audits. The stopped replica
and installed generation matched their independently pinned digests
and run inventories. Changing a ciphertext byte in an installed run
failed authentication.

The macOS arm64 runner at SHA-256 prefix `95a75f0e88a5` recovered a
successor from a durable local capture, verified capture retries and
conflicts, and checked the HTTP route's admin and target validation
and its accepted and completed responses.
The macOS arm64 recovery runner at SHA-256
prefix `80300abb8c88` exercised work delivery to an already acknowledged
reporter, discovery and verification of a published candidate, rejection
of a second voter reservation, and rejection of a metadata snapshot
that omitted the live reservation. The macOS arm64 runner at SHA-256
prefix `2e9dd0796314` published candidates from checkpoint inputs using
non-default wrapping keys, verified the existing candidate on redelivery
and rejected altered manifests, missing keys and mismatched wrapping
references. It also renewed the staging ticket after registration of a
new reporter on the same physical root.

Later checkpoint receivers carry forward the selected rotation sequence
and wrapping digest. The storage owner reads the wrapping IDs from the authenticated local
primary and uses them explicitly when staging the replacement. Both a
newly staged checkpoint and a retained candidate must pass the wrapping
digest check before selection.
The macOS arm64 Raft recovery runner at SHA-256 prefix `7ce08a633579`
reopened all three components and verified the exact successor wrapping
IDs and committed receipt. It rejected a cut behind the captured commit
index, a wrong wrapping key, and a duplicate publication. The durable
selection stayed the same throughout that test. The macOS arm64 native
test runner at SHA-256 prefix `11ab5b1a7f5d` reopened the staged
relational primary using only the successor wrappers. It verified fresh file and field data keys,
the original enrollment, row version and committed operation result.
A mismatched successor key ID left the destination absent.
[Native checkpoint qualification](pkg/antfly-embedded/src/storage/lite/protected_documents.zig)

The macOS arm64 Raft recovery runner at SHA-256 prefix `074e53bfac03`
rechecked the live reservation and accepted the authorized candidate. The
substitution test used a primary at the same cut that passed ordinary
checkpoint verification. The rotation verifier rejected its old wrappers. The
exported storage kernel verifier rejected each wrong key ID independently
and returned the exact receipt and conditional outcome for the authorized
primary. A cancelled reservation prevented a later verification of the
prepared candidate.

The macOS arm64 Raft recovery runner at SHA-256 prefix `3b6cb19a5093`
sealed the verified rotation selection over a routine selection at the
same cut and reopened it through the bootstrap recovery path. Recovery
returned the selected cut and receipt and rejected a substituted primary
under the old wrapping keys. The record rejected dropping the rotation
policy or changing its digest under the same sequence. The exported
storage kernel applied the same digest check to an already opened primary.

The macOS arm64 Raft recovery runner at SHA-256 prefix `d64acde67253`
checked the cutover decoder floor, a changed signature, altered wrapping
digest, and a stale reporter. It applied cutover and cancellation in both
orders and verified that the first decision survived the later command.
It also observed an exact retry and restored the committed decision and
signed lookup from a metadata snapshot.

The macOS arm64 Raft recovery runner at SHA-256 prefix `41d887a83247`
enrolled an ML-DSA-87 verifier for the same replica. It rejected a
classical-only decision, a missing or altered countersignature, and a
hybrid decision below decoder 309. It restored the valid hybrid decision
and rejected both a corrupted snapshot proof and replacement of the
retained hybrid decision with a classical one.

The macOS arm64 Raft recovery runner at SHA-256 prefix `4b273a1eceef`
synced the applied watermark at a cut with a deferred commit cursor. It
rejected a stale live fence and checked that routine startup and selection
could not pass a pending fence. After restoring the committed decision
from metadata, it rejected a primary under the old wrappers and recovered
the prepared primary, projection, and WAL at the exact cut.

The macOS arm64 Raft recovery runner at SHA-256 prefix `2ecc5d70d2ea`
rejected a staging signature reused for recovery. A cancelled first
rotation cleared the fence and returned to the original owner path. After
metadata accepted a newer reservation, recovery of the superseded fence
restored the recorded checkpoint selection. Ordinary staging continued
to reject the cancelled sequence.

The macOS arm64 Raft recovery runner at SHA-256 prefix `27a0c17cb289`
staged and reopened a later checkpoint through a rotated owner while
both keyring defaults still named the retiring keys. It rejected staging
from the old owner, rechecked a retained candidate on retry, and recovered
the later cut and primary receipt with the same rotation sequence and
wrapping digest. The exported kernel verifier checked that digest on a
checkpoint opened through the linked storage owner.

The macOS arm64 Raft recovery runner at SHA-256 prefix `dc0e869e1c7a`
reopened a pending fence from the same physical root under a new reporter
and submitted the enrolled ML-DSA-87 proof. The test dropped the response
after metadata committed, observed that the local fence was still in
place, and retried startup. The committed decision selected the exact
candidate without a second submission.

A named protected table in an embedded directory can replace its file and field
data keys together. The operator records a random operation ID and the current
file ID, stages the intended wrapping keys and advances the copy one page per
call. The operation uses the requested key IDs independently of the keyring
defaults. Retain the same request across process restarts.

```python
import uuid

request = dict(
    operation_id=uuid.uuid4().hex,
    expected_file_id=vitals.key_dependencies(operator_secret=issuer_secret)["file_id"],
    file_key_id="clinical-disk-2027",
    field_key_id="clinical-field-2027",
    max_rows=128,
)
while True:
    progress = vitals.rekey_field(**request, operator_secret=issuer_secret)
    if progress["complete"]:
        break
```

The source serves authorized reads throughout the copy. A signed catalog record
fences writes, rewraps and backups that select this table. An encrypted source
record binds the freeze to the reserved successor. The storage owner checks
that binding before each copy page and holds the freeze through the page.
If recording or releasing the freeze has an uncertain sync outcome, the
owner retries the sync before acknowledging the change. Each call processes
up to 256 rows. Only the encrypted successor contains the resume cursor. Each row
keeps its logical version, public values and original grants. The owner decrypts
the private value, seals it under the new field key, and rebuilds the supported
public relational indexes through the ordinary storage write path.

The copier batches up to 2 MiB of resealed values per storage commit and
restores each row’s original version and TTL source timestamp. It reads
the stored version from the same authenticated snapshot as the row and
omits the extra SHA-256 pass used by optimistic mutation proofs. A document
written later can sort earlier by primary key. The managed-table regression
checks that each original optimistic-write version survives this ordering,
a cold restart and an archive restore. A local Debug qualification copied
and verified 256 private values of 32 KiB each in two 128-row calls. Copy
time totaled 2.71 s for documents and 1.91 s for relational rows. These
measurements exclude fixture creation and the subsequent read verification.
[Managed table tests](../py/packages/embedded/tests/test_protected_tables.py)

On encrypted APFS, stripped Debug library `df157cd7811b` rekeyed
8,193 documents with 4 KiB private notes. After the first 128 rows,
separate cold reopens withheld the successor and predecessor field
keys in turn. Both retries failed with the same pending file inventory.
Restoring both keys and copying one row advanced the cursor to 129.
The drill also checked field grants, predecessor authentication before
reclamation, successor-only reopen and recovery from both archives.

A second macOS arm64 Debug trial rekeyed 1,024 documents with 32 KiB
private values in eight 128-row calls. After a cold reopen, each run
verified every private value, its original version and both successor
wrapping keys. Copy time was 15.89–16.58 s with library SHA-256 prefix
`3104e8881a58` and 15.68–16.05 s with version-only lookups in
`5bce4f129dbb`, with two runs per build. Whole-process peak RSS,
including fixture creation and read verification, was 332–385 MiB and
431–436 MiB, respectively. The copy-time ranges overlap. Isolate
copy-phase memory in further benchmarks before attributing the RSS
difference to the lookup change.

The stripped Debug SDK `ac40831fa9ef` passed a migration of 2,049
documents with 4 KiB notes and independent grants on two nested fields.
The test restarts after the first 128 documents and verifies recovery
from both the predecessor and successor archives. It also passed with
129 documents and 32 KiB notes. The default 129-document, 4 KiB case
exercises a mixed redo commit where a metadata flush used to count a
later document's external value page twice.

Five Python SDK cases using the macOS arm64 library with SHA-256 prefix
`ad62b54ed90b` restored a rekeyed document or relational table after removing
the predecessor wrappers. They removed the successor archive and its
archive key after import, then reopened the restored directory and checked
exact values using the successor file and field wrappers. The cases cover
one or multiple `bytea` columns and include AES-256-GCM file profiles.
With only the successor keys available, the corresponding predecessor
archives stayed unpublished. A cold restore with the retained historical
keys authenticated both predecessor wrapping key IDs. The successor
restores authenticated both replacement IDs after the archive and its key
were removed. Record these dependencies for each retained archive before
withdrawing either wrapping key.

A cold integrity check and both wrapping-key checks precede the catalog switch.
A completed retry returns the committed file ID and row count. Before publication,
passing `cancel=True` with the original request releases the source for writes.
That catalog commit preserves the cancelled operation and successor's
reservation ID. Cleanup verifies the file against that signed enrollment
and both requested wrappers, then uses the same file and reader locks as
predecessor reclamation. `cleanup="deferred"` means the source has been
released and cleanup can be retried. Restore the successor's wrapping keys
if needed and retry `cancel=True` with the original request. A retry can
finish after a later rekey publishes another generation.
The macOS arm64 library with SHA-256 prefix `ae7eede7ab59` removed
an idle successor during cancellation. Its SDK tests also removed a
candidate after reopening and restoring the missing successor keys.
Retain space for the successor through publication or cleanup.
Cluster-wide migration, cleanup of untracked staging files,
and historical ciphertext retirement require separate work.
[Catalog coordination](pkg/antfly-embedded/src/capi/field_rekey.zig)

For a retained `managed_afe` copy, the retirement audit cold-opens the
restored child files. It checks the archive frames and envelope plus each
child's pages, Lite envelope, scoped file key record, field key record
and field codec. The [SDK dependency report](CAPI.md) describes the
selected generation. Both documents and relational columns require
AES-256-GCM for the value format. This reports a format requirement
without scanning rows. Audit retained predecessors separately.

For local and S3 `managed_afe` inventories, a `key_dependency_version`
pin requires the archive stream descriptor and both descriptors for
every managed table. The verifier checks the file scope against the
table kind, the file revision against the page suite, and the field
member against the same owner binding and file ID. A partial set of
descriptors across the stream and tables fails even without a pin.
The same rule covers the GCS Lite archive and restored file, and the
outer Raft snapshot and its nested transfer members. Entirely legacy
reports remain readable unless the plan requires descriptors. Fleet reconciliation also
checks that reports for identical archive bytes agree on each described
table generation. When a report includes a file or policy ID, the
verifier validates its encoding and compares it with other observations
of the same table in byte-identical archives, even if an older report
omits the descriptors. An absent ID provides no evidence of agreement.
Run the recovery worker with the matching Python SDK
and native library before enabling the pin.

[Retained copy audit](../docs/reference/backup-preflight.md#check-a-retention-inventory-before-retiring-a-wrapping-key)

### PostgreSQL compatibility

PostgreSQL exposes value-level encryption through functions such as `pgp_sym_encrypt(text, password)`, which returns `bytea`, and `pgp_sym_decrypt(bytea, password)`, which returns text. The caller supplies the passphrase and chooses when to decrypt. Both the passphrase and plaintext reach the server. PostgreSQL also documents filesystem and block-device encryption for data partitions. [PostgreSQL pgcrypto](https://www.postgresql.org/docs/current/pgcrypto.html) · [PostgreSQL encryption options](https://www.postgresql.org/docs/current/encryption-options.html)

Antfly decrypts full AES-CFB blocks in groups using the platform AES
implementation. A macOS arm64 optimized codec benchmark decrypted and
checked 96 values of 256 KiB in 33.3 ms median, down from 46.3 ms. For
32 values of 1 MiB, the medians were 45.1 and 62.3 ms. Each comparison
used nine alternating pairs after warmup, AES-256, SHA-256 and an S2K count
of 1,024 to isolate message processing. These timings exclude SQL and disk
I/O. Native and software AES builds each decrypted the same 18 messages
from PostgreSQL 18.7, covering AES-128, AES-256 and partial packets. Through
pgwire, Antfly decrypts a fragmented PostgreSQL `unicode-mode=1` message as
both UTF-8 text and the original bytes. PostgreSQL also verifies the literal
packet type emitted by Antfly for Unicode text and for binary values.
The pgwire test also verifies PostgreSQL's optional CRLF conversion.
Stripped Debug CLI `2f9261657806` and PostgreSQL 18.7 both decrypted
text and binary values with one-byte fragments in the symmetric session
key and integrity-protected data packets. Both rejected damaged ciphertext
with SQLSTATE `39000`. Antfly charges the SQL work budget while measuring
the packet and checks for cancellation during reassembly.
After verifying OpenPGP integrity, Antfly accepts ZIP, ZLIB and
algorithm-zero containers. Algorithm zero carries an uncompressed
literal packet. PostgreSQL 18.7 also decoded both definite-length and
indeterminate-length fixtures. The codec suite covers fragmented input.
Stripped Debug CLI `cf9be55b654a` passed the Pgwire interoperability test
with these fixtures.
Compression and decompression use the SQL work budget,
and the expanded value is subject to the SQL output limit. The pgwire
test exchanged ZIP and ZLIB text and binary values with PostgreSQL 18.7
in both directions, including 32 KiB binary values.
For `compress-algo` and `compress-level`, Antfly reads a signed decimal
prefix from a single token, treating a missing numeric prefix as zero.
For example, `compress-algo=2_1` selects ZLIB and `compress-level=none`
disables compression. Direct codec tests and stripped Debug Pgwire
package `248ef94e5279` exchanged four such profiles with PostgreSQL
18.7 in both directions. The Pgwire option matrix used 10,000 characters.
The larger 55,000-character fixture hit the SQL statement limit in this
matrix. The separate large ZIP and ZLIB round trips still passed.
With `sess-key=1`, a random AES session key encrypts each value and
the passphrase-derived key encrypts that session key. The supported
`s2k-cipher-algo` options are `aes`, `aes128`, `aes192` and `aes256`. The pgwire
test exchanged text and binary values with PostgreSQL 18.7 in both
directions, using AES-128 for the session and AES-256 for wrapping,
and with the algorithms reversed.
Antfly can also read integrity-protected AES messages that PostgreSQL
created with simple or salted S2K (modes 0 and 1). The packaged pgwire
test read text and binary values from PostgreSQL 18.7 in both modes,
including messages with an independently wrapped session key. New
encryption uses iterated and salted S2K with message integrity protection.
For new encryption, the passphrase derivation options include SHA-1
(`sha1` or `sha-1`), SHA-256, SHA-384 and SHA-512. Antfly can decrypt
existing integrity-protected AES messages that use MD5 for passphrase
derivation so callers can migrate them to a supported SHA profile.
Clients can state these PostgreSQL defaults explicitly with
`s2k-mode=3,disable-mdc=0`. Encryption rejects `s2k-mode=0`, `s2k-mode=1`
and `disable-mdc=1`. Decryption accepts explicit `s2k-mode=0` and
`s2k-mode=1` options for historical values. The message packet determines
the actual derivation mode. Integrity protection remains mandatory.

The option parser accepts a decimal prefix in a single token for
`s2k-mode`, `s2k-count` and `disable-mdc`. A missing decimal prefix
means zero. For example, `s2k-mode=3x,disable-mdc=off` retains iterated
S2K and integrity protection. A second equals sign or a second token
in one value is invalid. A count cannot overflow into a lower work
factor. Explicit `debug=0` is accepted and diagnostics remain disabled.

Symmetric decryption accepts legacy OpenPGP session headers with one,
two or four length bytes and skips optional outer marker packets under
the SQL work budget. A terminal literal or compressed packet can extend
to the end of its enclosing authenticated data. The decoder verifies
the integrity check before interpreting these inner lengths or inflating
compressed bytes. The session packet still requires an explicit length.

Stripped Debug CLI `ac6659a51c14` and PostgreSQL 18.7 read the same
GnuPG 2.5.24 binary streams with no compression, ZIP and ZLIB over
prepared Pgwire statements. They exchanged text and binary messages
with all three legacy session length encodings and markers before,
between and after packets. Both rejected damaged encrypted bodies.
The focused codec suite also rejected truncated markers and an
indeterminate session length.

For applications exchanging values with a PostgreSQL recipient,
`pgp_pub_encrypt(text, bytea [, text])` and
`pgp_pub_encrypt_bytea(bytea, bytea [, text])` return binary OpenPGP
messages. Supply a trusted binary public certificate as the second
parameter. Use `dearmor` first for ASCII armor. Each call generates
a fresh AES session key. Only the session key is wrapped with RSA.
The encrypted message uses the same integrity protection, literal
encoding and compression options as the symmetric functions.

This compatibility profile requires one encryption-capable RSA subkey
under a version 4 RSA, DSA, Ed25519 or ECDSA signing primary. RSA keys
must have a 3,072-, 4,096-, 6,144- or 8,192-bit modulus and public
exponent 65,537. Above 4,096 bits, the work charged for wrapping the
session key grows with the square of the modulus width.
Antfly checks the packet structure of DSA-3072 primaries with a 256-bit
subgroup. For legacy OpenPGP Ed25519 and ECDSA signing primaries,
Antfly checks the curve identifier and point framing only. Supported
ECDSA curves are NIST P-256, P-384 and P-521, secp256k1, and Brainpool
P256r1, P384r1 and P512r1.
Only the RSA subkey is a recipient. The application must authenticate
the certificate and check its binding, usage, expiration and revocation
before passing it to SQL. Antfly parses the supplied key material without
validating certificate signatures. It rejects secret key packets and
multiple encryption subkeys. Keep private keys with the recipient.
Antfly does not implement `pgp_pub_decrypt` or its binary variant.

Both public encryption functions accept fragmented OpenPGP certificate
packets. Antfly bounds key packet assembly and charges each fragment
against the statement work budget. PostgreSQL 18.7 decrypted text and
binary results from stripped Debug CLI `578d9e6c6b56` with RSA-3072,
RSA-4096 and DSA-3072 signing primaries and RSA encryption subkeys.
Stripped Debug CLI `9b1320f7b498` passed all eight PostgreSQL 18.7 cases,
including contiguous and fragmented certificates for four elliptic-curve
signing primaries with RSA-3072 encryption subkeys. Stripped Debug CLI
`75c9944c34b5` passed 12 PostgreSQL 18.7 cases. All 11 public certificate
cases checked malformed-input redaction, scanned the stopped directory
for a plaintext marker, reopened the table, matched ciphertext and
recipient ID, and decrypted the recovered bytes in PostgreSQL.
Stripped Debug CLI `ce3db24451f2` passed all 14 Pgwire cases against
PostgreSQL 18.7. For the two larger widths the test uses disposable
OpenSSL-generated keys framed as version 4 OpenPGP packets. PostgreSQL
decrypted Antfly ciphertext for both widths after restart. These fixtures
exercise packet compatibility without establishing certificate trust.
[Pgwire interoperability tests](e2e/antfly/test_pgcrypto.py)

This classical OpenPGP profile provides no post-quantum protection.
It is independent of table, archive, proof and transport keys.
[PostgreSQL public encryption](https://www.postgresql.org/docs/18/pgcrypto.html) ·
[OpenPGP session packet](https://www.rfc-editor.org/rfc/rfc4880.html#section-5.1)

PostgreSQL 18.7 decrypted text and binary values from stripped Debug
CLI `0cffd8028834` under both GnuPG 2.5.24 key widths. The
[prepared Pgwire tests](e2e/antfly/test_pgcrypto.py) covered AES-128,
AES-192 with ZIP and AES-256 with ZLIB, distinct ciphertexts on repeat,
recipient IDs and damaged bodies. The first run of the existing symmetric
test returned SQLSTATE `40001` during a decrypt. An unchanged full rerun
and an isolated symmetric rerun passed. The initial connection-state
failure remains unexplained.

For text transport, `armor(bytea)` emits PostgreSQL-compatible OpenPGP
ASCII armor. The three-argument `armor(bytea, text[], text[])` overload
accepts paired one-dimensional ASCII header arrays. A colon followed by
a space separates the key from its value. That sequence is valid in a
value and raises SQLSTATE `22023` in a key. `dearmor(text)`
validates the CRC-24 checksum and returns the original `bytea`.
Use `pgp_sym_decrypt(dearmor(value), password)` to authenticate and
decrypt an armored encrypted message. The ASCII armor checksum detects
format corruption. The OpenPGP message carries the integrity protection.
The codec bounds output and charges the same SQL work budget as the
value encryption functions. The stripped macOS arm64 CLI `9d469b87c297`
matched PostgreSQL 18.7's emitted bytes and exchanged armored encrypted
values over prepared pgwire statements. Both servers rejected a missing
or damaged checksum and invalid header arrays.
[Pgcrypto interoperability test](e2e/antfly/test_pgcrypto.py) ·
[PostgreSQL armor functions](https://www.postgresql.org/docs/18/pgcrypto.html)

`digest` and `hmac` return `bytea` for text and binary inputs. Their
supported algorithms are MD5, MD5-SHA1, SM3, RIPEMD-160, SHA-1, SHA-224,
SHA-256, SHA-384, SHA-512,
SHA-512/224, SHA-512/256, SHA3-224/256/384/512, BLAKE2b512 and BLAKE2s256.
Except for MD5-SHA1, these algorithms also accept canonical numeric
ASN.1 object identifiers such as `2.16.840.1.101.3.4.2.1` for SHA-256.
The SQL lookup accepts 29 OpenSSL signature names as digest aliases,
including `RSA-SHA256` and `sha256WithRSAEncryption`. Both select
SHA-256. Numeric signature OIDs are rejected. These aliases perform
no signing or verification. A stripped component test matched all
58 digest and HMAC outputs against PostgreSQL 18.7 for binary inputs.
HMAC takes a key of the same SQL type as the input. The six SHA-2
variants also accept `SHA2-224`, `SHA2-256`, `SHA2-384`, `SHA2-512`,
`SHA2-512/224` and `SHA2-512/256`. Stripped Debug CLI `34be4b8a727a`
matched PostgreSQL 18.7 over Pgwire for those names, SM3 and composite
MD5-SHA1. These are SQL compatibility functions. They do not change
storage encryption, OpenPGP key derivation or proof algorithms.

RIPEMD-160 accepts
the names `ripemd160`, `ripemd-160`, `ripemd` and `rmd160`. OpenPGP
decryption also accepts existing integrity-protected messages using
RIPEMD-160 for passphrase derivation. New encrypted messages cannot
select that digest. Stripped Debug CLI `59747ce4f1cf` matched PostgreSQL
18.7 for all four aliases on text and binary inputs. It recovered both
payload types for three S2K modes with and without wrapped session keys,
and rejected new RIPEMD-160 S2K encryption.

The stripped Debug CLI `bbe06f2fe546` matched PostgreSQL 18.7 over pgwire
for the original 14 algorithms. The same test covers `pgp_key_id(bytea)` for old
and new packet headers and symmetric messages, and prepared and lateral
queries against `pgp_armor_headers(text)`. Header extraction preserves
duplicate names and their order. It reads metadata even if the payload
checksum is invalid. Use `dearmor` for checksum validation.
The stripped Debug CLI `76acb4249e4e` matched PostgreSQL 18.7 over pgwire
when decoding folded mail headers and whitespace around the checksum.
`pgp_armor_headers` still rejects folded headers. Antfly rejects duplicate
checksums and nonblank lines between the checksum and the footer.
Stripped Debug CLI `25179adec5a0` matched PostgreSQL 18.7 on prepared
Pgwire calls to `dearmor` with split Base64 padding and a checksum on
the same line as the final quartet. Whitespace must separate that
checksum from the payload. CRC validation and decoded size limits still
apply. The decoder scans the original input without allocating an
unwrapped copy.

`gen_random_bytes(integer)` returns 1 to 1,024 bytes per call from the
execution environment's secure random source. These functions return
SQL `NULL` when any argument is `NULL` and charge the SQL execution
budget. Use bound parameters for application-supplied keys.
The stripped macOS arm64 package `8acb14f61b12` matched PostgreSQL 18.7
over prepared pgwire statements for all six algorithms, including binary
values and HMAC keys longer than the algorithm's block size. It also
matched the random byte count boundaries and SQL errors. This package
passed both the fresh and migrated encrypted Lite pgwire cases on APFS.
[PostgreSQL pgcrypto functions](https://www.postgresql.org/docs/18/pgcrypto.html)

For SQL bcrypt compatibility, `gen_salt('bf')` generates a fresh
`$2a$` setting at cost 6. An explicit zero selects the default.
`crypt(text, text)` accepts that setting or a stored bcrypt result.
The SQL function follows PostgreSQL’s 72-byte input truncation. It
does not change the database user manager’s password policy. Both SQL
functions accept costs 4 through 12. Costs 13 through 31 return SQLSTATE
`54000` to bound synchronous work. Invalid costs return `22023`.
The SHA-crypt formats below have separate round limits.
Stripped Debug package `6ef5479fa580` exchanged settings and results
with PostgreSQL 18.7 over Pgwire in both directions. The test included
empty, UTF-8 and longer than 72-byte values, NULL propagation, work
limits and invalid argument types.

For PostgreSQL 18 compatibility, `gen_salt('sha256crypt')` and
`gen_salt('sha512crypt')` generate 16 random salt characters with
5,000 rounds by default. An explicit zero selects that default.
Supply 1,000 through 1,000,000 rounds to override it. `crypt(text, text)`
accepts either a setting or a stored result with the `$5$` or `$6$`
prefix. When reading an existing setting it uses at most 16 salt bytes
and raises an explicit round count below 1,000 to 1,000. Passwords are
measured in UTF-8 bytes and retain bytes beyond bcrypt's 72-byte limit.

The [SQL implementation](pkg/antfly-embedded/src/sql/pgcrypto_crypt.zig)
uses Zig's SHA-2 routines and fixed-size scratch space. Antfly caps
SHA-crypt input at 4,096 password bytes and 1,000,000 rounds per call.
The SQL work budget also covers the quadratic preparation step and all
rounds. Hitting any of these limits returns SQLSTATE `54000`. Invalid
generation counts outside PostgreSQL's range return `22023`.

For migration, `crypt` can recompute a complete PostgreSQL MD5-crypt
value beginning with `$1$`. Compare the result to the stored value.
Antfly rejects raw MD5 settings, malformed values and `gen_salt('md5')`
with `22023`. The input cap is 4,096 bytes. The statement work budget can
reject shorter inputs and returns `54000` when exhausted.
These compatibility functions
are independent of Antfly account authentication and database keys.

Stripped Debug CLI `341c4bc308bb` passed 14 PostgreSQL 18.7 interoperability
cases and the fresh and migrated encrypted Lite Pgwire cases in 89.60
seconds. Both servers used each other's salts and stored results with
empty, UTF-8 and long inputs. Both Lite cases checked the stored SHA-crypt
strings after restart, recomputed them using the original input and
checked the stopped file for plaintext. The migration case also verified
the stored strings were visible before encryption. All 47 focused Zig
tests passed, including work admission and cancellation within the rounds.

Stripped Debug CLI `1c96193302d6` passed the 14 PostgreSQL 18.7
interoperability cases. The extended [Lite Pgwire drill](e2e/antfly/test_lite_schema_handoff.py)
passed on encrypted APFS for a fresh file and a file migrated from
plaintext. Both cases stored a pgcrypto AES-256 ciphertext alongside the
SHA-crypt results, a relational index and a full-text document index.
Rewrapping preserved the file ID. Rekeying replaced it. Each successor
refused its predecessor's keyring, and the drill removed the predecessor
file and keyring before reopening. The pgcrypto ciphertext stayed
byte-identical and decrypted with its separate passphrase. After each
rotation the drill updated both indexes and killed the process. On restart
the new values matched and the previous values no longer matched.
The stopped encrypted files contained none of the tested plaintext
markers or the raw pgcrypto ciphertext. These local fixtures used
loopback Pgwire without transport encryption.

For compatibility with existing PostgreSQL values, `encrypt`, `decrypt`,
`encrypt_iv` and `decrypt_iv` accept binary inputs with AES-128, AES-192 or
AES-256 and CBC, ECB or CFB mode. These raw operations provide no
authentication. They have no role in managed storage encryption.
Keys of 17–24 bytes select AES-192, with shorter keys in this range
zero-padded to 24 bytes.
Stripped Debug CLI `006902cef94f` passed the PostgreSQL 18.7 comparison
for 44 combinations of mode, data, key and initialization vector.
Stripped Debug CLI `0bf7f1a16375` passed the expanded PostgreSQL 18.7
comparison with 56 raw AES cases. It exchanged AES-192 OpenPGP text and
binary values both ways with direct encryption, AES-192 session keys
and AES-192 wrapping keys.

For raw AES-192 and AES-256, Antfly decrypts independent CBC and ECB
blocks together when the AES implementation supports multiple lanes.
AES-128 retains the scalar loop. On macOS arm64, a stripped ReleaseFast
codec comparison against the scalar loop measured CBC medians of
2.34 ms and 2.78 ms, down from 2.60 ms and 3.13 ms. ECB medians were
2.11 ms and 2.48 ms, down from 2.46 ms and 2.95 ms. Each trial decrypted
and checked 64 values of 256 KiB. Nine alternating pairs followed warmup.
These measurements exclude Pgwire and storage. Run the current codec
with `zig build antfly-sql-raw-aes-bench -Doptimize=ReleaseFast -Dstrip=true`.
The benchmark prints median nanoseconds for each mode and key width.

Stripped Debug CLI `50092dc24119` passed the PostgreSQL 18.7 Pgwire
comparison with 76 raw AES combinations, including inputs larger than
8 KiB at every key width. Both servers accepted the tested numeric
prefixes and rejected malformed multi-token options with SQLSTATE
`39000`. The same CLI passed the fresh and migrated encrypted Lite
Pgwire tests.

The stripped macOS arm64 package at SHA-256 prefix `8b5d0e26392b`
exchanged SHA-384 and SHA-512 S2K messages with PostgreSQL 18.7 through
pgwire, including SHA-512 with a separately wrapped session key. It
recovered integrity-protected MD5 S2K messages using simple, salted
and iterated modes. The interoperability test and both fresh and
migrated encrypted Lite recovery tests passed in 18.86 seconds.
[Encrypted Lite pgwire test](e2e/antfly/test_lite_schema_handoff.py)

Keep two explicit interfaces. Offer PostgreSQL function names only for a documented subset with compatible argument types, return types, options and OpenPGP ciphertext. Test PostgreSQL-to-Antfly and Antfly-to-PostgreSQL decryption, including binary values, wrong passphrases and damaged input. Expose Antfly-managed keys and decrypt grants through a separate policy interface shared by SQL and document clients. Keep passphrases, keys and decrypted values out of query logs, traces and error messages.

## Keys, rotation and recovery

Use a reviewed authenticated-encryption implementation with a data-encryption key for each independently protected scope. Wrap data keys with a key-encryption key held by a key management service (KMS) or an explicit offline recovery provider. Persist the wrapped key, algorithm and format versions, and key reference with the ciphertext. Keep unwrapped keys out of database files and backups. Database signing keys authenticate statements and TLS keys protect connections. Provision independent keys for stored data.

Authenticate the identity and position of encrypted records or archive chunks so that moving ciphertext between scopes, reordering chunks or truncating an archive is detected. Design nonce allocation to survive crashes, replica promotion and restoration of older snapshots. An earlier valid snapshot can still authenticate under the same file key. Detecting rollback requires a trusted checkpoint retained independently of the file. Rotating a wrapping key can rewrap existing data keys. Replacing a compromised data key requires rewriting the affected ciphertext. Retain historical key versions needed by surviving backups and test their recovery before retiring a key.

For upgrades, gate new formats on reader support across replicas, backup tools and restore targets. Record migration progress durably, support interrupted rewrites, and report coverage until preexisting runs, indexes and snapshots have been accounted for. Track retained plaintext backups separately. A missing key or unreadable format must fail closed before publishing a restored table or falling back to plaintext writes. Offline inspection should distinguish an encrypted input needing a key from a corrupt archive and report only metadata safe to disclose. [Backup inspection contract](../docs/reference/backup-preflight.md)

### QuePaxa replica storage

Set `ANTFLY_QUEPAXA_WAL_KEYRING` to the path of a private wrapping keyring
on each metadata and data server before provisioning fresh QuePaxa replica
roots. The catalog, agent, and data replicas use the local keyring. Each
journal gets an independent data key. The authenticated envelope binds that
key to the application, group, incarnation, initial epoch, and local voter.
Keep the keyring and retained wrapping keys available when reopening the same
root. A published replica requires its original envelope. Setting this
variable on an existing plaintext replica is not an in-place migration.

The setting covers the consensus journal's WAL, sorted runs, and manifests.
Set `ANTFLY_QUEPAXA_METADATA_KEYRING` on metadata servers before provisioning
fresh catalog or agent replicas to encrypt their local projections. This
protects applied catalog state, checkpoints stored in the projection, WAL,
sorted runs, and manifests. The projection uses an independent data key and
envelope. It can use a different wrapping keyring from the consensus journal.
Both settings reject a published store that is missing its original envelope
while a keyring is configured. A store with an enrolled envelope also
requires its configured keyring when reopened.

For an existing QuePaxa catalog or agent voter, stop that process and use
`antfly storage migrate-quepaxa-metadata` on the voter directory containing
`quepaxa-serving.v1`. Pass the incarnation and roster from its deployment
profile. The command checks the genesis claim, recovers the existing WAL,
and verifies each encrypted replacement against the source records before
publishing it. It reuses the voter identity and catalog history.

```sh
antfly storage migrate-quepaxa-metadata "$VOTER_DIR" catalog \
  "$NODE_ID" "$GROUP_ID" "$INCARNATION" "$VOTER_IDS" \
  "$WAL_KEYRING" "$METADATA_KEYRING"
```

Use `agent` for a QuePaxa agent group. Pass the voter IDs as a comma-separated
list. Restart with `ANTFLY_QUEPAXA_WAL_KEYRING` and
`ANTFLY_QUEPAXA_METADATA_KEYRING` pointing to the same keyrings. Wait for the
voter to rejoin before taking another voter offline. If migration stops during
publication, retry the same command. The metadata host rejects startup while
the migration marker is present. A completed retry authenticates already
enrolled stores and reports which directories it changed.

The stripped macOS arm64 CLI `fd152e09da36` passed rolling migration on
encrypted APFS for three- and five-voter catalogs and a three-voter agent
group. In each drill, the migration stopped after publishing the encrypted
journal for one voter. Startup refused that voter until a retry protected
its projection. The drills rejected a wrong projection key, authenticated
each voter's independent envelopes, and preserved catalog table IDs or job
receipts across cold quorum recovery. The cold quorums also accepted new
writes. [Metadata migration drill](bench/consensus/hosted_metadata_encryption_migration.py)

To rotate one voter's wrapping key, stop that voter and run
`antfly storage rewrap-directory-primary` on its journal or projection
directory with the current and replacement keyrings. Restart the voter with
the matching keyring setting before proceeding to another voter. Derive the
owner ID from trusted replica configuration. It consists of the purpose
(`quepaxa-wal` or `quepaxa-metadata`), the lowercase hexadecimal encoding
of the 32-byte incarnation, and the decimal application ID, group ID, epoch,
and voter ID, joined with slashes.

For a fresh data node serving QuePaxa, set `ANTFLY_QUEPAXA_DATA_KEYRING`
to the local wrapping keyring. This protects the node's shared apply store
and every group projection under `data-apply-groups`, including co-located
Raft groups. Each group has a separate envelope bound to the durable
data-root identity and group ID. Supply
`ANTFLY_QUEPAXA_DATA_SNAPSHOT_KEYRING` and
`ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE` with it. The latter is a nonzero
128-bit scope encoded as 32 hexadecimal characters. Use the same transfer
scope and corresponding wrapping keys on members of the snapshot recovery
cohort. Local projection wrapping keyrings can differ by node.

During a rollout from plaintext QuePaxa data replicas with full retained
history, configure the snapshot keyring and shared scope on the existing
voters before adding an enrolled voter. These settings encrypt and
authenticate transfers independently of the local projection directory.
A plaintext voter can mount the transfer key while its local projection
remains plaintext.
Keep those stores on encrypted volumes while replacing the
voters. A receiver configured with a snapshot keyring requires the
authenticated transfer format.

Set `ANTFLY_QUEPAXA_PRIMARY_KEYRING` on a fresh QuePaxa data node to
enroll its filesystem-managed group table primaries. The storage owner
uses the node's durable root incarnation and the group ID to scope a
separate primary and change journal key. Each key has its own envelope.
Enrollment is recorded beside `table-db` so a missing primary is treated
as missing state after enrollment. Keep the enrollment marker, root
identity, key envelopes, and retained wrapping keys together with the
ciphertext. Existing plaintext stores require migration before enrollment.

On distributed data nodes the Raft or QuePaxa primary keyring also
protects the local `api-transaction-sessions` directory. Both the ordinary
SQL session registry and trusted pgwire completion store can persist row
values outside table data. The owner is `antfly/data-sessions/v1/<root>`,
where `<root>` is the lowercase hex encoding of the 16 incarnation bytes
in the root checkpoint. Each voter keeps its session store across table
replacement. Include it once per voter in rotation and recovery checks.
Drain or reconcile outstanding transactions before offline migration of
a plaintext node. Restoring table data alone does not recover sessions.

For an existing distributed session directory, stop the data process,
retain a recoverable copy of its volume and run
`antfly storage encrypt-session-store <data-replica-root> <primary-keyring>`.
Pass the parent containing `root_identity.checkpoint` and the session
directory. The command derives the owner from that checkpoint, pins the
plaintext generation, compares the default and trusted session namespaces
with an encrypted staged copy, publishes it and reports the verified key
dependency. Retrying against an encrypted store verifies the current
envelope without rotating it. Restart with that primary keyring after
migrating the other plaintext stores it covers. This command only handles
distributed sessions. It does not migrate standalone databases or erase
old plaintext volumes, snapshots or backups.

On disposable encrypted APFS, the packaged CLI migrated ordinary and
trusted session stores on three Raft voters each. The checks required
live-process refusal, wrong-key rejection, stable envelopes on retry
and a SQL write and read after restart. The same build migrated three
QuePaxa catalog voters and three agent voters with rolling writes,
retries and cold quorum recovery. These fixtures start with plaintext
from the current build. They do not establish released-version upgrade
compatibility or preservation of in-flight transactions.

The local three-voter QuePaxa document and relational rotation drills
rewrapped all nine primary-keyring stores, rejected the previous wrapping
key and checked each voter's session store ID after table replacement.
The replacement table and journal received fresh store IDs. Each drill
also restored a retained native archive into a separate cluster and
checked the remaining retirement dependencies.

Use encrypted volumes for checkpoint and transfer staging, artifacts, and
other local files outside the enrolled stores. Move tables between backends
by exporting a portable backup and restoring it into fresh replica groups.
Direct transfer of consensus history between Raft and QuePaxa still requires
encryption qualification.
[Journal open path](pkg/antfly/src/quepaxa/replica_wal.zig) · [Metadata projection open path](pkg/antfly/src/metadata/quepaxa_replica_host.zig) · [Table owner open path](pkg/antfly/src/capi/server_owner.zig)

#### Enrolling fresh Raft table directories

Keep Raft nodes on encrypted volumes, including consensus logs, metadata,
artifacts, backup repositories and temporary storage. The linked data
server accepts the following settings for ordinary Raft group directories.
Provision them before the first open. Existing plaintext directories
require an offline migration or replacement from a verified backup.

| Setting | Purpose |
|---|---|
| `ANTFLY_RAFT_PRIMARY_KEYRING` | Wrap local table, frozen history, change-journal and API session keys. Table owners also bind the group. |
| `ANTFLY_RAFT_DATA_KEYRING` | Protect the data apply projection, including the root and per-group stores. |
| `ANTFLY_RAFT_WAL_KEYRING` | Protect ordinary data-voter consensus logs and their local snapshot payloads. Requires primary, apply and transfer settings. |
| `ANTFLY_RAFT_DATA_SNAPSHOT_KEYRING` | Wrap native checkpoints during transfer between voters. |
| `ANTFLY_RAFT_DATA_SNAPSHOT_SCOPE` | Identify the transfer cohort with a shared nonzero 128-bit value in 32 hexadecimal characters. |

For ordinary data voters, configure the WAL keyring before creating
replicas. Its owner includes the physical root incarnation, group ID and
local node ID. Without this setting, ordinary consensus logs rely on
encrypted volumes even with apply and transfer protection. Existing
plaintext logs require offline migration or replacement. The setting
does not cover metadata logs or support Raft return bindings.

Use the primary, data, snapshot keyring and snapshot scope settings for
checkpoint transfer. Local wrapping keys may
differ between voters. All voters must share the transfer scope and have
access to the corresponding transfer keys. Protocol 120 requires all
applying peers to advertise support before activation. Retain historical
transfer keys while checkpoints depend on them. The primary keyring
alone protects local directories and does not enable checkpoint transfer.
Keep the root identity, enrollment markers and key envelopes together
with the store. Never configure a QuePaxa primary as a Raft primary.

The leader can compact the log for a stable multi-voter group once
its local projection has applied protocol 120 and each voter advertises
support for chunked transfer. Enroll each physical store root with
`internal store-root proof` first, then submit the ML-DSA-87 binding from
`internal store-root prepare-pq-enrollment` for the same root. Before
admitting compaction the leader resolves the current voter identities and
checks the pinned verifier pair for each transfer from that leader. Missing
pins defer compaction and keep log entries available for replay. Writes can
continue and trigger another admission check after the retry interval.
The leader checks its term and membership again at publication. Delivery
checks the enrolled pair again. A voter that missed activation can receive an
authenticated checkpoint from a current leader. The signed grant binds
both enrolled roots, membership, the table namespace and checkpoint.
Serving replicas may have document counts, byte counts and a target
index recorded for future relocation. A replacement voter also retains its
relocation generation and source after cutover. Directory compaction and
transfer accept that history when every placement is serving and each
placement lists exactly the current voter set. An incomplete source
identity, duplicate placement or mismatched roster blocks the grant.
Catalog-pinned bootstrap requires the managed WAL path.

During a planned drain, the directory transfer path supports one replaying
learner paired with one draining voter in the same replica slot. Both ends
must agree on the incumbent voters, the learner, the outgoing node and
store, the relocation generation and any active metadata reallocation
barrier. The donor must be a serving leader. The outgoing voter keeps its
vote until membership changes but cannot sign or receive a replacement
transfer. Joint consensus and multiple learners remain ineligible.

A checkpoint from before learner admission cannot install on the new
node. The leader can request a fresh checkpoint on the first transfer
attempt even without new client writes. This refresh may run before the
usual minimum interval, while retaining the configured log tail. The
recipient verifies that the authenticated checkpoint includes it as a
learner before Raft can install the snapshot.

With all four settings configured, `ANTFLY_RAFT_CHECKPOINT_ENTRIES`
sets both the retained entry count and minimum compaction interval to
the same positive number. A short interval increases checkpoint traffic.
Check `antfly_raft_snapshot_compaction_completions_total` on the leader
and `antfly_raft_directory_checkpoint_installs_total` on the recipient.
Leader publication alone gives no evidence of installation.

Stripped Debug CLI `7cd8bc54a137` restored plaintext native backups
into fresh keyed Raft document and relational tables on encrypted APFS.
Both cases passed cold reads after remounting the volume.

A leader can compact a multi-voter log after its local projection has
applied protocol 120 and all members of the stable voter set advertise
chunked transfer support. A term or configuration change invalidates
that approval. A lagging voter may have missed the activation entry.
The transfer binds the two enrolled roots, membership, table namespace
and checkpoint to a signed grant. The recipient checks the authenticated
checkpoint version before publishing it. Catalog-pinned bootstrap still
requires the managed WAL path.

With all four settings configured, `ANTFLY_RAFT_CHECKPOINT_ENTRIES`
sets both the retained entry count and minimum compaction interval to
the same positive number. Compare the leader's
`antfly_raft_snapshot_compaction_completions_total` with the recovering
voter's `antfly_raft_directory_checkpoint_installs_total`. A publication
on the leader alone gives no evidence that a voter installed the snapshot.

Portable restore uses the recipient's keys when building the new
generation. For native restore, use a locally staged physical primary
checkpoint on protected storage. The restore verifies the artifact
inventory and rewrites the primary with a fresh store ID and data key.
For an encrypted source, the recipient also needs the historical wrapping
key during restore. Separate frozen archives and external source vectors
are unsupported on this path. Direct remote bootstrap remains unsupported.

Stripped Debug CLI `0653c9b8bdf0` passed six encrypted APFS cases.
Indexed relational split and merge each recovered on two cold majorities
with the primary keyring alone and again with all four settings. The
drills verified 12 unique primary and change-journal store IDs across
six ranges on disk, plus nine apply stores with the full configuration.
They checked the same IDs after restart and scanned those directories
for sampled raw and Base64-encoded values. The other two cases restored
encrypted QuePaxa portable backups to fresh keyed Raft document and
relational tables, then verified cold indexed reads.

The linked storage test separately exercised protocol 120 checkpoint
transfer with independent donor, transfer and recipient keys. It rejected
a mismatched range and corrupted transfer before installation and
reopened the published row without the donor or transfer keys. A separate encrypted APFS drill with stripped Debug CLI
`f091afbe0b6f` stopped one of three voters, wrote 40 batches and observed
at least two compactions with a 12-entry retention window. The returning
voter recorded installation and served all 43 rows locally, including
the write after restart. After another unclean stop, it reopened all
43 rows with zero new checkpoint installations.

After a cold restart, a Raft coordinator checks the protocol version
already committed in each local apply store before probing all peers for
cross-range write admission. A pending proposal cannot establish that
version. An insufficient version still requires the normal membership
check. Previously an empty process cache could cause repeated HTTP 503
responses while a minority stayed offline.

Stripped Debug CLI `700c6af07cb0` passed the encrypted APFS indexed
split and merge drills with three and five voters using encrypted
checkpoint transfer. Three-voter split and merge also passed with volume
encryption alone and with directory keyrings. The five-voter drills
tracked 35 distinct store identities. One majority replaced indexed values in both ranges in a
single batch. A second majority deleted both rows and inserted their
successors together. A third majority and then the full roster verified
local rows, deletions and index results. The checkpoint drills also
passed with one of three and two of five voters offline during compaction.
Each returning voter installed a checkpoint, served the rows locally and
reopened after an unclean stop without another installation.
[Raft recovery tests](e2e/antfly/test_backup_restore.py)

All six three-voter split and merge configurations also passed with
a third cold majority and full restart. The second majority deleted the
updated rows and inserted replacements. Each subsequent roster checked
local deletions, replacement values and indexed reads.

#### Replacing an encrypted Raft data voter

Stripped Debug CLI `700c6af07cb0` passed two live drain runs on encrypted
APFS with three metadata voters, three active data voters and a spare.
All metadata voters agreed on the new roster. After stopping the outgoing
node, the test verified pre-drain and post-drain rows on each successor.
It then killed all three and restarted only the incoming voter and one
survivor. Both served a new write and the previous rows. The drill verified
12 distinct primary, journal and apply store IDs across the successor
roster and checked for sampled plaintext and Base64 values.

Stripped Debug CLIs `700c6af07cb0` and `cc4c2f26818b` passed both the
planned drain and outage variants. In the outage case the outgoing voter
was killed before an extra write and stayed offline through reconfiguration
and the cold majority write. The incoming voter served the missed write.
The three metadata voters agreed on the new roster while the outgoing
node still reported stale voter and runtime state. Shutdown remained
incomplete until that node returned to reconcile its state. The test
then finalized shutdown and rechecked the roster and local rows.

Stripped Debug CLI `8c8e279dbf18` passed both cases on encrypted APFS.
Before restarting the failed voter, the outage drill verified that
shutdown still reported draining and unsafe to terminate. It authenticated
four directory envelopes on that offline disk and twelve on the successor
roster, all with distinct store IDs. Each rejected the other role's
keyring even though both keyrings used the same key ID. Include retained
outgoing disks in key retirement inventories after membership changes.

The same binary passed the drain and outage drills with two RF3 groups
on four nodes. Both groups moved off a common outgoing voter. The cold
majority included the replacement for each group and served a fresh write
on each shard. The outage drill checked 28 distinct store IDs across four
disks, including seven on the offline voter. In-place shutdown finalization
after permanent node loss remains unqualified. If a voter cannot return
to reconcile its last report, keep the shutdown pending. See
[recovery after disk loss](#recovering-after-the-loss-of-a-data-volume)
for the fresh-cluster recovery path.

The two-group outage drill also passed a rolling rewrap on that binary.
With the outgoing disk offline, each successor stopped in turn while the
other two committed writes on both shards. Retrying each rewrap left the
new envelope unchanged. The 21 live stores retained their IDs and rejected
the old keys. After a full cold restart, every successor served the rows
locally and a quorum read confirmed a new write. The version 4 retirement
plan still blocked both old keys on seven retained envelopes. After the
offline disk was rewrapped, a second inventory and cold recovery cleared
those keys for the four audited replica directories. The returning voter
then reconciled shutdown using the replacement keys.

This drill rotates the directory wrapping keys for apply stores, table
primaries and change journals. It leaves data keys and checkpoint transfer
keys unchanged. Audit external copies separately before retiring any key.
Stripped Debug CLI `1f9fb185d8b9` repeated all four replacement cases,
including both retirement decisions in the two-group outage drill.
[Encrypted replacement test](e2e/antfly/test_backup_restore.py)

With the ordinary Raft WAL keyring enabled, stripped Debug CLI
`af254d246378` passed all four replacement cases on encrypted APFS.
Stripped Debug CLI `93e2745e12f8` repeated those cases with node WAL
encryption advertised to the descriptor factory before opening a group.
The two-shard outage case rewrapped 27 live directories on three
successors, including six WALs. Nine directories on the stopped outgoing
disk still depended on the three previous wrapping keys. Rewrapping those
nine and repeating the inventory and cold recovery cleared the directory
dependencies across all four disks. A retained `raft-log/state-wal`
with a protection marker but no envelope fails the local retirement audit.

The two-shard outage case passed on encrypted APFS with stripped Debug
CLI `ecfe85c883ab` and the shared directory manifest checks. The verifier
required native version-one dependency descriptors and matched every
physical copy to the exported reverse index before and after retained
rotation. Live directories had voter recovery receipts. Offline copies
remained classified as retained.

Stripped Debug CLI `425931173afa` passed all four replacement cases and
both three- and five-voter checkpoint catch-up cases on encrypted APFS.
The one-shard outage drill keeps the outgoing disk offline, starts a cold
majority including the replacement, then rejoins the remaining voter to
negotiate checkpoint transfer. The replacement sends or receives the next
transfer. The drill verifies the new snapshot with both the WAL and
transfer keys, reopens the recipient and checks its rows before allowing
the outgoing node to reconcile.

Stripped ReleaseFast CLI `825e11933b23` passed the expanded one-shard
outage drill on encrypted APFS. Serving placement intents can appear
while Raft still requires four voters. The drill now waits for every
surviving voter to report the three-member fingerprint, applied membership
index and completed transition before restarting a two-voter majority.

With the outgoing voter offline, the test pinned a checkpoint under
`snapshots/retained` and changed the active transfer key on the running
majority. The lagging voter received only the successor key. The new
snapshot authenticated with the successor and rejected the predecessor.
The retained link required the predecessor. Before finalizing removal,
the test stopped the other voters and reconciled all four WAL roots and
their snapshot paths in one fleet audit. Omitting the retained link
failed coverage. The three active voters then reopened with only the
successor transfer key and accepted a write. The historical key was
still needed for the retained copy and remained available for recovery
of the outgoing voter.

Local inventory and mounted snapshot verification share the enrollment
rules in [recovery evidence](../scripts/recovery/evidence.py). A
`wal.protection` marker in an independently wrapped session, projection,
table, journal or consensus WAL store requires a physical `directory.key`
in that store. A retained or staged generation needs its own envelope,
even when the current generation has already been rewrapped. Secondary
indexes that inherit a primary key need no separate envelope. For example,
`table-db/indexes/<name>/wal/wal.protection` requires the owning
`table-db/directory.key`. A staged index must resolve to its own staged
table key. Other stores named `wal` still require their local envelope. A scan
cannot prove a whole directory was never removed. Reconcile it with the
planned voter inventory before retirement.

Raft and QuePaxa use the same managed image classifier during apply.
Raft peer admission and retained payload verification also check the
portable format version. A truncated or unsupported portable header
cannot be accepted as a plaintext checkpoint. The classifier selects
the reader. Authentication still runs when opening the image.

Each local Raft snapshot payload carries a separate wrapped key. Keep
its historical WAL wrapping key until every dependent snapshot has been
retired or independently migrated and verified. Directory rewrap alone
does not update snapshot files. The rolling directory drill excludes
external snapshot payloads. Separate checkpoint drills forced three-
and five-voter groups to compact twice with lagging voters offline.
After installation, the stopped laggards had version 3 snapshot envelopes
and authenticated WAL directory keys. Reopening served the rows without
another checkpoint install. Document split and merge on five voters
and indexed relational split and merge on three and five voters also
passed with replica-wide plaintext marker scans.

#### Shared replica protection

Raft and QuePaxa use the same [journal binding](pkg/antfly/src/storage/replica_protection.zig)
for encrypted LSM logs. Binding requires synchronous writes and a single
keyring. Only provisioning can create a missing enrollment. Recovery
requires an existing enrollment and retained copies open read-only.
Raft snapshot rotation parses the canonical WAL owner. QuePaxa binds
the incarnation, application, group, epoch and node under separate WAL,
history and metadata prefixes. Checkpoint transfer requires a nonzero
16-byte deployment scope. Each protocol still controls replay and voting.

#### Rotating ordinary Raft snapshot wrapping keys

Stop one voter and keep its old and replacement keyrings available until
the entire voter recovers. Use a distinct active key ID in the new ring.
Start from a trusted inventory of the group, node, physical root, snapshot
index and term. The WAL owner is
`antfly/data-raft/wal/v1/<root-hex>/<group>/<node>`, where the root is
the 16 little-endian incarnation bytes encoded in lowercase hex. The
snapshot and its WAL use that same owner.

The retained-key verifier checks a structured data WAL owner against
the group in the physical generation or snapshot cohort, including in
reports without envelope descriptors. A snapshot donor can differ from
the local replica. The verifier checks the node number without requiring
it to equal the donor. Legacy opaque owner labels cannot prove group
membership. Transfer descriptors require the structured identity.

For each `snapshots/state-<index>-<term>.snap` and each
`snapshots/retained/<reference>.snap`, pass the original Raft index
before the term. A retained reference can refer to an older cut.

```sh
antfly storage verify-raft-snapshot "$snapshot" "$owner" "$old" "$index" "$term"
antfly storage rewrap-raft-snapshot "$snapshot" "$owner" "$old" "$new" "$index" "$term"
antfly storage verify-raft-snapshot "$snapshot" "$owner" "$new" "$index" "$term"
```

The rewrap command takes the voter lock. It authenticates the source,
streams ciphertext into a private staging file and reseals the receipt
under a fresh nonce. It verifies the staged file with the replacement
keyring before syncing and atomically replacing the selected name.
The logical `digest` and frame `ciphertext_digest` must remain unchanged.
Update the inventory with the new file `sha256` and `wrapping_key_id`.
A retry authenticates the complete replacement and reports
`changed=false`. Both commands accept a trailing `--max-input-bytes N`.

Rewrap `raft-log/state-wal` with `storage rewrap-directory-primary`
separately. Replacing one name leaves other hard links on their original
key. If interrupted, check every name and finish the rotation before
restarting with only the new key. Confirm a cold local read and quorum
health before proceeding to another voter.

In a version 1 local retirement inventory, list every snapshot as
`format: raft_snapshot` with a unique `ref`, `path`, `owner`, `index`,
`term` and `sha256`. Use `recovery_profile` per copy when keys differ.
Pass the voter directory or a covering ancestor to
`--directory-envelope-root`. Include the WAL's `directory.key` in the
same inventory. The audit checks each filename separately, including
retained links. The default check covers the outer envelope alone.

Use [collect_raft_snapshot_inventory.py](../scripts/collect_raft_snapshot_inventory.py)
with Python 3.11 or later on a stopped voter or immutable volume copy.
Supply the physical `group-<group>/node-<node>` directory, independently
recorded WAL owner and deployment transfer scope. Repeat `--voter` and
`--directory-envelope-root` for each disk, including a removed voter
before its group is reclaimed. Keep the inventory outside these roots.

```sh
python3.12 scripts/collect_raft_snapshot_inventory.py \
  --voter "$node_root" "$owner" "$scope" > "$inventory" &&
python3.12 scripts/verify_retained_backup_keys.py "$inventory" \
  --antfly "$ANTFLY_BINARY" --require-key-descriptors \
  --directory-envelope-root "$node_root" --directory-keyring "$wal_ring" \
  --snapshot-transfer-keyring "$transfer_ring" --retiring-key "$old_transfer_id"
```

The collector hashes a hard-linked generation once and lists every path.
It checks the snapshot header against the active filename, reads the cut
from the header for retained links and rechecks all roots after collection.
The resulting inventory is a candidate. Compare it with the intended roster
and retained cuts, then pin it independently for fleet reconciliation. Only
the verifier authenticates each envelope and nested transfer. This covers
the supplied WAL envelopes and snapshots. It cannot discover an omitted
volume, prove WAL segment cipher coverage or authorize key deletion alone.

For transfer-key retirement, pin the original deployment scope and
supply a recovery keyring containing the historical transfer keys.

```sh
antfly storage verify-raft-snapshot "$snapshot" "$owner" "$wal_ring" "$index" "$term" \
  --transfer-keyring "$transfer_ring" --transfer-scope "$scope"
```

Use the 32 lowercase hex digits from `ANTFLY_RAFT_DATA_SNAPSHOT_SCOPE`.
The verifier derives the group from the WAL owner. In one pass it checks
the WAL envelope, scoped transfer frames, native file hashes and footer,
and any sealed witness. It authenticates the primary and optional frozen
store envelopes against their respective manifests. The receipt records
`transfer_scope`, `payload_key_id`, `witness_key_id`, `primary_key_id`
and `frozen_key_id` separately. A missing witness or store has a null
ID. The recovery ring must contain every required key. A logical
snapshot has only a payload key inside its WAL envelope. When several
roles share a key ID, the audit counts one dependency per copy.

Cipher retirement uses the same pass. The receipt separates the WAL
key envelope from its frame cipher. With a transfer scope, the verifier
also reports the payload envelope, payload frames, witness and each
native store in `transfer_ciphers`. It authenticates the full transfer,
keeps each sorted run's fixed-size footer while hashing its bytes, and
uses the store key and run ID to verify the footer and its declared
physical size. This identifies the inner suite without spooling or
rereading a run. A cold restore must still test the contents of its pages.
Fleet reconciliation compares transfer roles and counts across rewraps.
Only identical outer files must agree on their WAL envelope cipher.

[Transported primary inspection](pkg/antfly/src/raft/storage/native_snapshot_receiver.zig)
uses an in-memory change journal for the initial read-only validation.
The recipient creates its own protected journal during repair and
reopens that journal before publishing. A transported frozen image
stays read-only and has no local journal. Local historical imports
retain their existing open policy.

On macOS, stripped Debug CLI `f3f8742f9c50` passed the three- and
five-data-voter [encrypted APFS checkpoint drills](e2e/antfly/test_backup_restore.py).
Both exercised offline catch-up, retained hard links, independent
transfer-key rotation, and an AES-256-GCM WAL envelope rewrap preserving
the original snapshot frames. Six native snapshot tests checked the
managed, portable and plaintext enrollment paths, including frozen
history. The same package passed the six-process managed rotation
drill with 257 additional protected rows and separate checks for frame
and envelope ciphers in retained Raft generations.

Set `transfer_scope` on every live `raft_snapshot` in the inventory,
including retained links. Pass `--snapshot-transfer-keyring` to
`scripts/verify_retained_backup_keys.py` or set a separate
`transfer_recovery_profile` on each copy. Both local and fleet decisions
include the transfer key IDs. Once one live snapshot opts in, the fleet
verifier rejects WAL-only evidence for any other live snapshot in the
plan, including unrelated cuts on offline voters.

On each local scope entry in a version 3 or newer retirement plan that
covers live snapshots, set `raft_snapshot_transfer_scopes` to the
nonempty list of expected deployment scopes. Pin these independently
of the audit output. The verifier requires an exact match and rejects
WAL-only reports even if the inventory also omitted the transfer checks.
Without this pin, an entirely WAL-only plan checks only outer keys.
Keep the original keys until all dependent cuts have expired or been replaced and the
replacement has passed a recovery drill. WAL rewrap preserves the
transfer ciphertext. These checks do not qualify payload cipher
migration or catalog-managed cohort rotation.

Stripped Debug CLI `e118617a1e4f` passed the encrypted APFS checkpoint
drills with three and five voters. For each stopped voter under audit,
the test included the main WAL segments alongside the snapshots and
directory key. It checked each segment's envelope digest and wrapping
cipher before and after rewrap. The expected retirement set includes
the wrapping cipher even when no record uses it.

Stripped Debug CLI `a825065b8893` passed the three- and five-voter
[checkpoint recovery drills](e2e/antfly/test_backup_restore.py) on
encrypted APFS. Live rewrap, over-limit inputs, damaged payloads, an
incorrect owner and a reused key ID with different key material were
rejected. After rotating the active snapshot and WAL, the local audit
rejected an inventory omitting the retained hard link. Including the link
showed the remaining dependency in both local and fleet audits. Rewrapping
the link cleared that dependency. The voters restarted with the replacement
WAL key alone and served local reads without installing a second checkpoint.
These cases exercise retries and partial rotation across files. They do
not simulate power loss during the atomic replacement.

Both drills also passed a second checkpoint cycle with a new transfer
key on the same binary. The donors kept the previous transfer key and
activated the new one. After 40 additional writes and at least two
compactions, each returning voter installed a checkpoint with only the
replacement transfer and WAL keys. Each served all 84 rows after another
unclean stop without a new installation. This verifies recovery from a
fresh cut.

Stripped Debug CLI `f7bc71c43234` repeated both drills with distinct
WAL and transfer key IDs. The local and fleet audits tracked the transfer
key on current and retained cuts before and after WAL rewrap. They still
reported that key after the WAL dependency cleared. A wrong scope and
wrong key material under the original ID failed verification. A fresh
checkpoint verified with the replacement transfer key alone. The focused
native test separately rejected a donor-bound primary and a witness
copied from an earlier materialization.

Stripped Debug CLI `07c499b5f570` passed both drills with transfer
scopes pinned in the retirement plan. After rollover, only the retained
link still required the old transfer key. Expiring that test link and
repeating the local and fleet checks with the replacement ring cleared
the old key for the audited copies. Each returning voter reopened all
84 rows without installing another checkpoint. A separate native test
used three different IDs for the payload, primary and frozen store.
Removing either historical store key prevented verification. These
tests do not establish that copies outside the inventory have expired.

#### Replacing an encrypted QuePaxa data voter

Provision the incoming voter with its local journal, data apply, and table
primary keyrings before it registers. The replacement replays the sealed
predecessor history into local stores under its own wrapping keys. Keep
the retained quorum's keys available until the new roster can reopen and
serve from the committed successor cut.

Include `api-transaction-sessions` in the primary keyring rotation on every
data voter. This directory belongs to the physical root and survives shard
replacement. Its owner is `antfly/data-sessions/v1/` followed by the root
incarnation encoded as 16 little-endian bytes in lowercase hex. Rewrapping
just the shard primary and change journal can leave the API unable to start
after withdrawal of the previous primary key. Inventory the session store
once per physical root, including offline copies.

Local stripped Debug five-voter drills covered an indexed relational outage
and a document voter drain. Each checked 30 live envelopes across the
successor roster. Ten historical copies blocked retirement, including
the retired session directory. After rewrapping retained copies and
replaying the sealed archives (four for the outage and five for the drain),
both inventories reported zero remaining dependencies on the previous
wrapping keys.

The document and indexed relational drills also replaced a voter, split
the successor shard, then restarted a metadata quorum and a data quorum.
Registration inherited the split's decoder 357 floor. Both ranges recovered
and accepted reads.

The [packaged split drill](bench/consensus/packaged_voter_recovery.py)
passed in both modes with stripped Debug arm64 packages on Linux
(`528413720ade`) and macOS (`ecfe85c883ab`). Each run read 96 documents,
updated both ranges in a single batch, then cold-started the data quorum
again. Both voters returned the changed rows locally. Index queries
found the new labels and excluded the old ones. After the third voter
caught up, the drill rotated all 30 active directory envelopes one voter
at a time. A full cold restart confirmed that both projections and
indexes survived, and each envelope rejected its previous key.

The split runs also inventoried the original offline voter and two
sealed journals on the surviving predecessors. The six directories on
the offline disk and both journals blocked retirement after live
rotation. Rewrapping those eight copies, verifying the sealed cuts and
cold-starting all three voters again cleared the local dependencies.
The [packaged runner](bench/consensus/README.md) compares the live and
retained entries in both manifest exports before reporting the counts
for each table mode.

The [QuePaxa directory inventory](../scripts/recovery/quepaxa.py)
derives the active owners for both kind and the packaged drills. Each
physical voter has one session store and one root apply store. Each
active shard adds a WAL, group apply store, primary and change journal.
Only the WAL changes identity with the membership epoch. Historical
WAL archives have separate owners and require independent reconciliation
before key retirement.

With the same arm64 packages, the five-voter document outage on Linux
and indexed relational drain on macOS each reconciled 30 live stores
and ten retained copies across six data roots. In each case the audit
reported ten dependencies after live rotation. It reported zero after
rewrapping the retained copies and replaying four sealed archives for
the outage or five for the drain. These counts cover only the local
fixtures. The Linux package ran in isolated container storage with
loopback peers, separately from the six-volume kind drill.

The [directory receipt checks](../scripts/recovery/key_dependency.py)
also compare the authenticated enrollment with the independently built
replica path. On the server, each group’s `table-db` and its explicit
`change_journal` use `graph`. Standalone session, apply and consensus
log stores use `primary`. This distinction matters when sessions and
tables share a wrapping key. The kind evidence records the role and
required WAL suite so the same checks run again during reconciliation.

Stripped Debug macOS CLI `8516dcf77f89` passed the role checks in the
two-shard Raft voter outage and both QuePaxa successor split drills.
Each split reconciled 30 active and eight retained directories, replayed
two sealed journals and reduced the local retiring-key dependency count
from eight to zero. These counts describe the disposable replicas only.

In separate runs, three consecutive replacements moved
a plaintext roster to encrypted storage using full relational history or
compacted document history. Both runs authenticated 18 live envelopes,
replayed the original receipt and committed a fresh write without the old
voters. These plaintext fixtures used current binaries. The counts below
from earlier builds predate session-directory coverage.

Stripped Debug CLI `50092dc24119` passed five-voter live-drain and
outage replacement for document and indexed relational tables on
encrypted APFS. After replacement, the drill stopped one successor
at a time and rewrapped its active consensus WAL, root and group
projections, table primary and change journal. Repeating each command
preserved the new envelope bytes. All 25 live envelopes retained their
store IDs and rejected the old keys. With only the new local keyrings,
the voters accepted a fresh indexed write and recovered it after a
full restart and replay of the original receipt.

Stripped Debug CLI `c00b0ab9c0b8` passed the same four drills with
[retirement reconciliation](bench/consensus/rotation_evidence.py).
Each run audited all six data directories while stopped, then matched
25 authenticated envelopes to local reads and quorum recovery on the
five successors. The version 4 retirement plan still reported nine
historical dependencies. A live drain left five archived WALs and four
envelopes on the retired disk for the root and group projections, primary
and change journal. An outage left four archived WALs and all five
original envelopes on the offline disk. Keep the historical projection
and primary keys as well as the WAL key in both cases. The drill checks
the data directories only. It does not restore a cluster from predecessor
archives or rotate the underlying data keys.

Stripped Debug CLI `446138dab685` passed all four five-voter replacement
drills on encrypted APFS. After the replacement accepted an indexed write,
a second cold majority recovered without it. Only one voter belonged to
both majorities. Direct local reads verified the new row on every returning
voter. Replaying the original receipt on a previously offline voter preserved
the update. All 25 envelope identities matched on the full cold roster.

On encrypted APFS, stripped Debug CLI `2b57ce57838f` passed live drain
and outage replacement on five-voter groups for both document and
relational tables. Each drill verified 15 envelopes on a cold successor
quorum and 25 after restarting all five successors. The incoming voter
rejected its predecessor’s keys. Checks covered replay of the original
receipt, rejection of a conflicting retry, a new write, index reads and
the archived predecessor WAL. Both three-voter live-drain controls also
passed. To repeat the five-voter drills, use `--five-voter-replacement`
or `--five-voter-outage-replacement` in place of
`--automatic-voter-replacement` below. Keep
`--verify-encrypted-replacement` and add `--relational-replacement`
for the secondary-index variant.

The stripped macOS arm64 CLI `eece12805835` passed manual replacement,
automatic replacement, consecutive replacements, and an automatic
replacement followed by an online split. The replacement used independent
wrapping keys for its journal, apply store, and table primary. The drills
authenticated ten envelopes across the retained and replacement voters,
including the group projections and change journals. The envelopes stayed
stable across a second cold restart. Both voters read the document written
before replacement and the document committed by the replacement, and both
served the recovered full-text index. The drill checked the local files
for the two plaintext markers and confirmed that the text segments used the
protected format. A voter with a missing admitted successor WAL stayed
unable to vote. A second replacement recovered the original receipt, and
both ranges recovered after splitting the first successor.

The same stripped package passed the relational variants of manual,
automatic, and consecutive replacement, plus an online split after
automatic replacement. The replacement recovered the original write
receipt. Both surviving voters returned the pre- and post-replacement rows
through the `by_label` secondary index after a cold restart. The drills checked the protected
local stores for both markers in raw and base64 form. The second replacement
recovered both index entries again. After a split, equality queries
returned one indexed row from each recovered range.

The stripped macOS arm64 CLI `1b5d7fc63c29` passed coordinator takeover
for both table types. The fixture stopped the metadata work owner after
the predecessor sealed the cut. A new owner activated the successor
while the former owner stayed offline. The cold successor quorum
recovered the original receipt, committed a fresh write, and served both
rows through the qualified index. The verifier opened each of the fresh
voter's five envelopes with its own keyrings and checked that the
predecessor keyrings could open none of them.

The stripped macOS arm64 CLI `ca9ca4d1002a` passed automatic replacement
on encrypted APFS for both table types with plaintext at-rest formats on
the original data voters. The original voters and the replacement shared
the snapshot transfer authority. After a cold restart, the mixed quorum
recovered every acknowledged increment, served the document full-text or
relational secondary index on both voters, and committed a new write. The
verifier authenticated the replacement's five storage envelopes and checked
its enrolled stores for the raw and base64 plaintext markers.
The consecutive replacement drill for both table types started with plaintext
local stores and transfers. It enabled authenticated snapshot encryption on
the existing voters one at a time, then replaced all three voters with full
retained history. After the second replacement, the two enrolled voters
cold-recovered the table with the original voters offline. After the final
replacement, all three enrolled voters cold-recovered under a new catalog
roster. The drill authenticated 15 storage envelopes, recovered the original
write receipt and the intervening write, queried the index on every voter,
and committed a fresh write. The same package passed automatic replacement
for both table types with all voters enrolled from the start.

The stripped macOS arm64 CLI `255d63bd0087` passed protected compacted-history
handoff on encrypted APFS for document and relational tables. The predecessor
started with plaintext stores and full retained history. The new voter staged
an encrypted native checkpoint and compacted consensus history, then
cold-recovered the original receipt, accepted new writes, and served the
index. The drill authenticated all five of the new voter's storage envelopes
and checked that a voter that lost its admitted successor WAL stayed unable
to vote.

The stripped macOS arm64 CLI `3b350daffca3` passed two consecutive compacted
handoffs on encrypted APFS for both table types, starting with all voters
enrolled. The second handoff used the first replacement as its donor. That
voter held compacted history from its own admission. The drill authenticated
the retired voter's archive WAL under an independent directory key, verified
that a corrupted snapshot was rejected on restart, and then recovered the
original receipt and committed a fresh write on the newest cold quorum.

Stripped Debug CLI `6e8f7e9a0ef9` also passed both repeated compacted
handoff cases. The offline verifier replayed the compacted archive with
the historical peer key, rejected a different peer key and refused the
damaged snapshot. Cold archive recovery independently rejected the same
damage. These checks cover sealed history and snapshot authentication.
Restoring an entire cluster from archived predecessors remains separate.

The stripped macOS arm64 CLI `6e77ef0b5d1e` passed three consecutive compacted
replacements from plaintext data voters on encrypted APFS for document and
relational tables. After the second replacement, the two enrolled voters
cold-recovered and sealed the next cut with every original voter offline.
The retained voter reused its own projection and verified the copied recovery
package against the compacted WAL. After the final replacement, all three
enrolled voters authenticated 15 storage envelopes, recovered the original
receipt, served the index, and read back a new write on the cold roster.
The same package qualified the first replacement from a plaintext donor that
had already compacted and reclaimed its original WAL before transfer enrollment.
For both table types, the cold quorum recovered the acknowledged increment
exactly once and kept a voter that lost its admitted WAL from voting.

The recovery drill accepts `--plaintext-predecessor-data-binary` with
`--plaintext-predecessors` and `--data-binary`. It restarts one plaintext
data voter at a time before encrypted replacement. On encrypted APFS,
local builds `e80145ea31fc` and `59747ce4f1cf` passed both document and
relational runs, including receipt replay, conflict rejection, index reads,
cold recovery of 15 storage envelopes and a fresh write. QuePaxa data
voters have not shipped in a release. These runs cover mixed local builds
only. The released Raft drills below exercise a separate path.

Before stopping any predecessor voter in a reserved manual replacement, send
the authorized `prepare_protected_compaction` action. It probes every
predecessor voter for protected-snapshot decoder support and returns the
applied index after committing the snapshot protocol barrier. An unavailable
decoder returns HTTP 426. The snapshot package carries an encrypted
application image and its encrypted witness. The consensus proof binds the
package to the sealed history, and the recipient's transfer key verifies
the image and witness independently of that proof. Protocol 119 enables a
protected donor to stream the pinned primary and frozen history under fresh
data keys wrapped by the shared transfer authority. Each envelope is scoped
to its group, applied index, and checkpoint role. The donor reads its
immutable runs in bounded batches and writes directly to the encrypted
snapshot stream. The recipient verifies the stream and publishes both cuts
and the change journal under its own directory keys before admitting the
new voter.

With `ANTFLY_QUEPAXA_WAL_KEYRING` configured, compacted voter WAL generations
and retired history archives are encrypted when written. Archive WALs use
the `quepaxa-history-archive/<incarnation>/<application>/<group>/<epoch>/<node>`
wrapping scope. Archive publication verifies the archived cut and the
original WAL before reclaiming the retired generation.

When enrolling a verified plaintext native checkpoint, the storage receiver
stages the primary and frozen history in separate private directories on the
encrypted volume. It streams the immutable runs into encrypted files and
seals a new manifest with their stored sizes and the recipient's key. This
preserves the original table records and frozen history without replaying
them as new user writes.

The enrollment installer checks the encrypted witness against the committed
term, the native stream, and the authenticated apply image. It also checks
the range against the receiving catalog. Before admitting the voter, the
storage owner creates and reopens the protected change journal and durably
records directory enrollment so a missing primary blocks recovery.

Run the drill with the keyring settings above and the packaged role
executables. The verifier creates per-node wrapping keys for fresh voters.
Add `--relational-replacement` to use the indexed relational table.
Add `--plaintext-predecessors` to run a replacement with the
snapshot key rolled out to the existing voters before the first replacement.
Use it with `--repeated-voter-replacement` to qualify all three consecutive
full-history replacements, including the cold restart of the fully enrolled
roster. Use it with `--compacted-voter-replacement` to qualify the first
protected voter through compacted handoff. That drill pauses a predecessor
to check that the prepare action refuses to activate until all decoders
respond. Add `--precompact-plaintext-donor` to prune the donor's WAL before
rolling out the transfer key and staging the first protected voter.
Use `--repeated-compacted-voter-replacement` with encrypted verification
to qualify two compacted replacements and retirement of an encrypted donor.
Add `--plaintext-predecessors` to that mode to qualify consecutive compacted
replacements of the entire original roster. The final handoff stages a
retained voter whose predecessor WAL is already compacted.
Use `--resume-voter-replacement` for coordinator takeover after sealing.
The replacement options also exercise manual, repeated, and split scenarios.

```sh
python3 zig/bench/consensus/hosted_catalog_recovery.py "$ANTFLY_METADATA" \
  --data-binary "$ANTFLY_DATA" --quepaxa-data --automatic-voter-replacement \
  --verify-encrypted-replacement "$ANTFLY"
```

[Hosted replacement drill](bench/consensus/hosted_catalog_recovery.py)

#### Rewrapping QuePaxa table keys

Stop one data voter at a time. For every enrolled group on that voter, run
`antfly storage rewrap-directory-primary` on both `table-db` and its
`change_journal`. Use the primary and change-journal owner IDs from the
trusted data-root incarnation and group ID. The storage owner derives each
ID in a separate domain. Preserve access to both key versions while work is
in progress so a retry can open any directory that still uses the previous
version. The command can confirm an already completed rewrap after a lost
acknowledgment. [Table owner key derivation](pkg/antfly/src/capi/server_owner.zig)

Before restarting the voter, run `antfly storage verify-directory-key`
on both envelopes with the intended keyring. Keep the authenticated key ID,
store ID, and envelope digest in the rollout evidence. Check that the voter
reopens and serves with a healthy quorum before stopping the next one.
Rewrapping the live copies leaves original envelopes in retained native
backups. Keep the historical key available to the recovery identity while
any retained backup still requires it. If that key is unavailable during a
native restore, `GET /restore/jobs/{job_id}` reports
`NativeBackupRestoreKeyringUnavailable` in `error` as the last retry reason.
The destination remains unpublished. Once the authorized recovery identity
can unwrap the historical key, the same job resumes from durable progress
and clears the diagnostic on success.

The stripped macOS arm64 CLI `e7d6a85f7ffa` rewrapped both table envelopes
on all three voters for document and indexed relational tables. Each
rewrap preserved the authenticated store ID and protection format. A
retry succeeded with the same target key, and the previous key failed to
open the updated envelope. Both drills recovered a pre-rotation native
backup after removing the original table. The recovery keyring supplied
the historical key while creating destination stores with the new active
key. After removing the historical key from the live keyring and cold
restarting all data voters, ranked document search and relational index
lookups returned the restored data. A repeat with the stripped macOS arm64
CLI `0fd2b8092bd4` withheld the historical key during restore. Both jobs
reported the key wait while every data endpoint kept the table unpublished.
Each job completed the same attempt after the key became available and
cleared the diagnostic on success. With the same stripped package, a
separate run for each table type killed the metadata coordinator during
the key wait. The surviving quorum took over the same job with a new
attempt and retained the key-wait diagnostic. Every data endpoint kept
the table unpublished. The new attempt completed after the key became
available while the original coordinator was still offline. The drill
then restarted the old coordinator and cold-restarted all data voters to
verify the restored document search and relational index reads.
[QuePaxa rotation and restore drill](e2e/antfly/test_backup_restore.py)

#### Rotating QuePaxa table data keys

For a table data-key replacement, quiesce writes for the final native
backup and hold them through cutover. Follow the wrapping-key rollout
above if the wrapping key is also changing. Keep the backup's historical
key available for recovery and set the successor wrapping key active on
the data voters. Request a cluster restore of the retained backup with
`restore_mode: overwrite`. The restore validates fresh table groups
before replacing the catalog binding. The original table can serve
reads while the restore waits for the historical key.

Verify the catalog now routes to the replacement groups. On each data
voter, authenticate the replacement primary and change-journal
envelopes with `antfly storage verify-directory-key`. Compare the
authenticated store IDs with the originals, check that the replacement
wrapping key opens each envelope, and verify reads after cold reopen.
Resume writes after the new groups are healthy. Reconcile older groups,
snapshots and retained backups before retiring their keys.

The stripped macOS arm64 CLI `c2935ef189f2` passed document and indexed
relational replacement drills. The original table remained readable
while the job waited for the backup key. In the relational drill a new
coordinator continued the same job after the previous owner crashed.
Both drills authenticated six new store IDs across the successor
primaries and change journals, verified that the original wrapping key
could not open their envelopes, and served indexed reads after restarting
all three data voters with only the successor key mounted. The retained
native backup still required the historical key. The relational
replacement and cold recovery also passed on the stripped macOS arm64
CLI `3a8d76f1fbb7`.
[QuePaxa rotation drill](e2e/antfly/test_backup_restore.py)

Stripped Debug CLI `ae6c7afebada` passed six QuePaxa cold recovery,
failover and rotation cases plus three-voter indexed splits and merges
on both Raft and QuePaxa. The [recovery tests](e2e/antfly/test_backup_restore.py)
scan stopped replica trees, retained native primary checkpoints and
fresh recovery replicas for selected raw values and their base64 forms
at all three alignments. A positive control checks matches that cross
a read boundary. The document case also checks the encrypted segment
footer after restore. These scans cover files present at inspection time.
They cannot detect temporary files removed before shutdown.

The retirement audit can require a complete `directory.key` inventory
for each stopped replica tree or immutable copy. Supply the trusted
owner and digest for each envelope, including the table primary and
change journal. Record historical backups and other wrapped formats
in the same audit using their own inventory entries. The stripped macOS
arm64 CLI `c2935ef189f2` authenticated six successor envelopes and the
retained historical primary envelope in each QuePaxa rotation drill.
The audit found the historical key dependency and rejected inventories
that omitted the retained primary or a successor change journal.
[Directory envelope coverage](../docs/reference/backup-preflight.md#check-a-retention-inventory-before-retiring-a-wrapping-key)

#### Migrating a plaintext Raft table to QuePaxa by backup and restore

Provision fresh QuePaxa replicas with the keyrings and scope above.
Quiesce writes at the source for the final cutover backup. Export the table
using the cluster backup API and store the repository on encrypted storage
with access restricted to the writer and recovery identities. In the
destination, register the repository connection, request a restore with
`fail_if_exists`, and wait for the restore job to succeed. Before routing
traffic, verify every intended voter has joined and reopened its protected
primary, then verify reads and indexes. Track the source replicas and
backup repository through their retention period. An ordinary native or
portable backup from a plaintext source can still expose contents if copied
out of protected storage. Use an encrypted portable export for copies that
require protection independent of the repository. From a client with
access to the source repository, use `antfly backup --table` with
`--out`, `--keyring`, and `--cipher aes256-gcm`. Rewrap the retained
archive for the recovery identity if it uses a separate key. Run
`antfly restore --input` against the target's active metadata restore owner
with the recovery keyring and a destination repository on encrypted
storage. Supply `--source-sha256` from the trusted inventory of the final
AFE after any rewrap. The server restore client checks the ciphertext
digest before writing to that repository. Antfly verifies a portable
multi-shard archive before writing
its shards to that repository. QuePaxa restores the independent table
snapshot into a staged generation. The catalog publishes that generation
after owner validation and rejects a cutover if the destination table
already exists. Use cluster backup and restore with the complete cohort
for tables that require coordinated constraint recovery.
[Encrypted export and restore](BACKUPS.md#encrypted-afb-exports)

The stripped macOS arm64 CLI `a0d702da8bfc` recovered a document and
an indexed relational row from portable backups after removing the source
cluster. It also recovered the indexed relational row from a native backup.
The drill wrote a second row to the destination, scanned all three table
primaries for the original and new values, and verified both rows across
a cold restart of all data voters. An earlier native document run passed.
In a repeat, the job published while one destination voter still lacked a
local consensus log, so that voter stayed unavailable with
`MissingReplicaLog`. The first restore mutation now waits for an
authenticated decoder response from every member of the new data group.
Each voter accepts the probe after its local journal and restore owner
are durable. Once the required decoder floor is active, the restore can
continue on a quorum. The linked owner test rejected the first mutation
with both commit and apply indexes still at zero, then recovered with
the decoder available. A voter in an already published group with a
missing local log still requires authorized replica recovery. The stripped macOS arm64 CLI
`c55d373831a7` passed all four Raft-to-QuePaxa migration cases and the
native and portable QuePaxa crash-recovery drills.

The stripped macOS arm64 CLI `c2935ef189f2` migrated separate three-shard
document and relational tables through AES-256-GCM portable archives.
The drill rewrapped each archive for a distinct recovery key and removed
the writer key, source repository and source replicas before importing.
A wrong recovery key left the destination unpublished and its repository
empty. The successful restore left the supplied staging path untouched.
After removing the restore repository and archive credentials, the drill
cold-restarted all three destination data voters, scanned all nine
protected primaries for the test values, and verified document search
and relational index reads on each endpoint.
[Cluster backup and restore](BACKUPS.md) · [Migration drill](e2e/antfly/test_backup_restore.py)

#### Migrating a plaintext QuePaxa table to encrypted QuePaxa

Use the encrypted portable workflow above with a fresh QuePaxa destination.
Export through a data endpoint of the plaintext cluster, then rewrap the
archive for the recovery identity. Enable the journal, metadata, data apply,
snapshot and table-primary keyrings on the destination before admitting its
replicas. Hold source writes from the final export through cutover and track
the old source replicas and repositories under the retention policy.

Qualification with the stripped macOS arm64 CLI (SHA-256 prefix
`5a927311c5e7`) exercised separate three-shard document and relational
tables. The source had plaintext row bytes on disk. The drill removed that
cluster, the backup repository, and the writer key before recovery. It
rejected an incorrect recovery key before publication. After restore and a
new write, it authenticated 18 distinct store IDs for the primaries and
change journals across the three destination voters, and scanned their
table files for plaintext row markers. After removing the recovery key
and archive and cold-restarting all data voters, the drill verified
ranked full-text search or relational index reads on every endpoint.
Stripped package `510de5eb1b67` passed both cases after stopping all
three catalog voters and all three data voters at the same time. The
restart recovered the same table identity and three ranges. Direct
group-local reads recovered the imported rows and a post-import write
from every data voter before public index and search verification.
[Packaged migration drill](e2e/antfly/test_backup_restore.py)

#### Recovering an encrypted QuePaxa table into Raft

Use the same encrypted portable export format for the reverse direction.
Quiesce the source for a cutover and export through a QuePaxa data endpoint.
Rewrap the AFE archive for the destination recovery identity. Provision a
fresh Raft cluster with encrypted storage for the destination state,
repository, and scratch before importing the archive. Submit the restore to
the active Raft metadata owner and wait for publication. Verify all voters
have recovered and check document search or relational index reads before
routing writes.

The portable export transfers the table definition and contents. Restore
allocates new Raft groups. The QuePaxa journal, group identity, and
historical primary key stay with the source. Verify the destination's
encryption policy independently. The reverse-direction drill places the
Raft replicas, scratch, and repository on encrypted APFS. It removes the
QuePaxa cluster, its keyrings, the original repository, and the writer's
archive key before restoring the rewrapped copy. After verifying that an
incorrect archive key leaves the destination unpublished, the drill restores
the table and writes a new row. It removes the archive and recovery key
before testing cold reopen from the destination volume.

The stripped macOS arm64 CLI `c2935ef189f2` passed both reverse-direction
cases on encrypted APFS. After detaching and remounting the volume, all
three Raft metadata voters and all three data voters restarted. The drill
confirmed full replication of each restored three-shard table and checked
the restored values and the new write through ranked document search or
relational index queries on every data endpoint. Both reverse cases also
passed on encrypted APFS with the stripped CLI at SHA-256 prefix
`5a927311c5e7`.
[Encrypted export and restore](BACKUPS.md#encrypted-afb-exports) · [Cross-backend recovery drill](e2e/antfly/test_backup_restore.py)

#### Recovering after the loss of a data volume

With a surviving majority, quiesce writers and export the affected table
to a new encrypted portable archive. Keep the recovery key separate from
the failed cluster. Verify the archive and restore into an independently
provisioned cluster before routing traffic. Check direct reads on each
voter and index results after a cold restart. This procedure covers
independent tables. Cross-table constraints require coordinated backup.

For QuePaxa, take an initial backup with every voter online. The first
backup may need to activate its decoder on each group. A majority can
continue using an activated decoder. A group that never completed
activation can still require all its voters. Keep a verified backup
outside the failure domain in case a fresh export cannot be taken.

Keep the failed volume in the key inventory. A failed read of an enrolled
envelope changes the audit verdict to `unverified`. Successful recovery
of the table elsewhere does not establish destruction of that volume or
clear its key dependencies.

#### Local encrypted replica recovery

Run the 23-case recovery check from the repository root with the E2E
Python environment and the CLI under test.

```sh
PYTHONPATH=scripts zig/e2e/antfly/.venv/bin/python -m recovery.local_transport \
  --focus encrypted-replica-recovery --binary zig/zig-out/bin/antfly
```

The Raft test `test_raft_encrypted_frozen_generation` commits a pgwire
`COPY FREEZE` after `TRUNCATE`, updates the live rows and stops all voters.
It checks for plaintext markers, authenticates the live and frozen keys
and the frozen checkpoint payload, and reads the updated rows after a
cold restart. Each frozen import has its own
`table-db.frozen-import-<scope digest>.enrolled` marker. Include its
directory, sealed generation images and installed frozen archives in
the retained key inventory.

A second case, `test_raft_encrypted_frozen_checkpoint_catches_up_offline_voter`,
stops a follower after the frozen import and forces two more compactions.
It checks the install counter and the newly installed frozen archive on
that voter, authenticates the archive and live directory with separate
owners, then checks the current row after cold restart. The follower
already had the initial import.

The replacement case, `test_raft_encrypted_frozen_checkpoint_installs_on_replacement`,
drains a nonleader after compaction and requires an initially empty
fourth node to catch up without another client write. Once the learner
reaches its replay target, the refresh worker can sample the installed
root through the storage owner within its DB open budget. Promotion still
requires the document watermark. The test checks the new roster across
metadata replicas, verifies the encrypted archive and restarts a quorum
including the incoming voter.

QuePaxa metadata sessions use the [replicated session adapter](pkg/antfly/src/metadata/quepaxa_sessions.zig).
The current work assignment fences writes at an exact catalog prefix.
The configuration epoch and committed index identify the result of a
conditional write. If a later result has replaced that slot, the caller
must resolve the unknown outcome. Activation must cover the current
membership and the transaction session decoder, including compact frames.

The session adapter applies request deadlines to quorum reads, publication
and receipt observation. It joins cancelled work before returning the
submission flag to the caller. A timeout after submission can still mean
the write committed. The linked voter test holds the quorum lock across
deadlines and checks that a timed-out proposal never dispatched. It also
checks lost ownership, conflicting writes and encrypted restart.

Raft and QuePaxa metadata issuers use the configured `transaction_sessions`
limits. Defaults are 1,024 sessions, 16 MiB per record, 64 savepoints,
a one-hour TTL and a one-minute cleanup interval. A full registry rejects
a new SQL transaction with retryable SQLSTATE `53300`.

The ready QuePaxa catalog owner schedules lease renewal and session expiry.
Queued cleanup checks its assignment generation again before running. The store
independently checks quorum ownership for reads and publications. This
worker has no general SQL command or replication maintenance authority.

The linked voter test starts with two open sessions and an existing catalog
row, changes ownership after a cold restart and expires only the older
session. A second cold restart checks the surviving session and lease,
the absence of the expired pair, the expiry index and the replicated count.
Deletion here means removal from the live projection. Retained encrypted
WALs and checkpoints can still contain historical records.

The encrypted volume tests `test_encrypted_quepaxa_session_expiry` and
`test_encrypted_raft_session_expiry` set a single available slot, a
60-second TTL and a one-second cleanup interval. A second pgwire client
must receive SQLSTATE `53300` on BEGIN before and after crashing all
metadata voters. The replacement quorum excludes the original issuer and
must admit a new transaction after expiry without operator intervention.

A pgwire connection with native command ownership pins its active transaction.
Creation and renewal use the shorter of the configured transaction TTL and
the one-hour connection limit. An existing lease keeps its recorded deadline
until renewal. Raft can retain an abort decision for another transaction
TTL after detachment. Capacity planning must include that interval and the
cleanup cadence. Unresolved commits still require recovery before removal.

The cluster case `test_encrypted_quepaxa_metadata_sessions` rolls back one
insert, commits another and reads a third private insert through pgwire.
It crashes the metadata nodes before the third transaction completes,
checks all three stopped WALs and projections for plaintext markers and
authenticates the directory keys. It retains a stopped copy of the issuer
and rewraps the six live envelopes. The local retirement audit requires
both historical keys and rejects either missing inventory entry. Rewrapping
the retained WAL clears only the WAL dependency. Rewrapping the retained
projection clears the remaining dependency. All other retained files must
match their original hashes. At each stage the fleet verifier must agree
with the local decision, bind the plan, inventory and audit digests and
index each of the eight envelopes separately under its observed key.

The first cold quorum uses successor keys and excludes the original
issuer. It must return only the committed row and accept a replacement
at the abandoned key. A second cold quorum includes the rewrapped retained
copy and one up-to-date voter. A new transaction must see both committed
rows. This drill covers these stopped directories. It does not establish
erasure of historical records, cloud retention coverage or resumption of
an in-flight connection.

#### Collect stopped QuePaxa catalog dependencies

Use [collect_quepaxa_catalog_inventory.py](../scripts/collect_quepaxa_catalog_inventory.py)
for a fixed epoch-one catalog. Supply the trusted 32-character lowercase
hex incarnation, the expected node IDs and one stopped replica root per
voter. For each root the last two arguments name the WAL and metadata
recovery profiles, in that order. List every retained disk separately,
even when its voter ID and keys match a live disk. Keep the output and
profile files outside the inspected roots.

```sh
python3.12 scripts/collect_quepaxa_catalog_inventory.py \
  --incarnation "$catalog_incarnation" --members 1 2 3 \
  --voter 1 "$node1" wal_current catalog_current \
  --voter 2 "$node2" wal_current catalog_current \
  --voter 3 "$node3" wal_current catalog_current \
  --retained 1 "$previous" wal_previous catalog_previous > "$inventory" &&
python3.12 scripts/verify_retained_backup_keys.py "$inventory" \
  --antfly "$ANTFLY_BINARY" --require-key-descriptors \
  --keyring-profiles "$profiles" \
  --directory-envelope-root "$node1" --directory-envelope-root "$node2" \
  --directory-envelope-root "$node3" --directory-envelope-root "$previous" \
  --retiring-key "$old_wal_id" --retiring-key "$old_catalog_id"
```

The collector derives the expected owners, hashes the two envelopes per
root and rechecks file generations across the supplied trees. The verifier
authenticates the envelopes. Compare the candidate inventory with the
independent retention register before pinning it for fleet reconciliation.
Neither step discovers an omitted volume or proves recovery of its payload.
Record data-voter histories and external backups separately.

#### Collect stopped QuePaxa data dependencies

Use [collect_quepaxa_data_inventory.py](../scripts/collect_quepaxa_data_inventory.py)
for live and retained data disks from the same catalog incarnation.
Supply each shard's group ID, application ID and epoch from trusted placement
records. For each disk, supply the node ID, root path, local root identity
as 32 lowercase hex characters from its apply owner, and the WAL, data apply
and primary recovery profile names. A retained copy can share its original
voter's root identity. Different voters require distinct identities.
The collector checks each disk's root checkpoint version, checksum and
identity against the supplied root ID before assigning owners.

```sh
python3.12 scripts/collect_quepaxa_data_inventory.py \
  --incarnation "$catalog_incarnation" --members 4 5 6 \
  --shard 12 91 2 --shard 13 92 1 \
  --voter 4 "$node4" "$root4" wal_current apply_current table_current \
  --voter 5 "$node5" "$root5" wal_current apply_current table_current \
  --voter 6 "$node6" "$root6" wal_current apply_current table_current \
  --retained 4 "$previous" "$root4" wal_previous apply_previous table_previous \
  > "$data_inventory"
```

Use `--shard` only when all disks have identical placements. For different
rosters or historical epochs, replace every `--shard` with one
`--disk-shard ROOT GROUP APPLICATION EPOCH` per assignment, including on
retained disks. For example, if the three voters above serve group 12 at
epoch two and the previous copy of voter 4 served only group 12 at epoch
one, the assignments for that group are

```sh
--disk-shard "$node4" 12 91 2 \
--disk-shard "$node5" 12 91 2 \
--disk-shard "$node6" 12 91 2 \
--disk-shard "$previous" 12 91 1
```

Include group 13 separately for each disk that hosts it. Live replicas of
a group must agree on the application ID and epoch. List removed voters
in `--retired-members` and include at least one `--retained` disk per
removed voter. The collector requires a live disk for every current
member even if a retained disk exists for the same voter.

For each sealed predecessor WAL add
`--history ROOT APPLICATION PROFILE PIN_FILE`. Supply the independently
approved `quepaxa_history` JSON object from the retention register. The
[history collector](../scripts/recovery/quepaxa_history.py) checks the
node and ready cut, derives the scoped archive path and owner, and
checks the pinned SHA-256 of `archive.v1.json`. The retained-key verifier
must still replay the WAL and verify any required transfer snapshot.

Each disk contributes two shared stores (apply and transaction sessions)
plus four stores per shard (WAL, apply, table and change journal). The
collector rejects missing and extra envelopes, including unlisted retained
generations. It also rejects missing or unlisted history manifests.
Inventory standalone snapshot packages separately. Authenticate the candidate inventory with
`verify_retained_backup_keys.py` as above, supplying all data roots and
retiring key IDs. Recovery still needs an independent drill.

The [encrypted replica test](e2e/antfly/test_backup_restore.py) compared
18 entries per run with authenticated engine receipts across three
stopped data voters. Both the document and relational single-shard
fixtures passed local cold restart and key rotation. The six-voter
archive restore checked 48 dependencies across three shards with
three replicas each. The populated and empty-middle-shard cases both
reopened after removing the source archive and historical keys.
These checks use
the application ID agreed by the three fixture cursors. A fleet audit
must supply independent placement records and account for retained
copies outside those disks.

The [QuePaxa enrollment test](pkg/antfly/src/storage/kernel_owner_handoff_reopen_test.zig)
starts with a native checkpoint containing paired current and historical
values. It checks the committed term and range before publication, opens
the installed pair after closing the donor and recipient contexts, and
checks that the primary, historical image and journal each reject the
other two directory owners. The compiled storage interface distinguishes
an invalid snapshot from a range mismatch. Rebuild providers and consumers
together for runtime failure ABI 96.

This fixture exercises physical enrollment. Creating frozen rows with
QuePaxa pgwire transactions and recovering them across a live QuePaxa
membership change remain unqualified.

The first test opens two serializable transactions before the import.
Both read the original frozen values after publication. The read-only
transaction that previously selected only a scalar commits successfully.
The transaction that scanned the predecessor table receives a serialization
failure at commit. Retry the entire transaction in that case. Streaming
pgwire opens the historical view under the admitted transaction's execution
lease. Delivery still checks the session owner on each page.

The test also authenticates retained generation envelopes and checks that
in-place directory rewrap leaves their bytes, inode and modification time
unchanged. Retain the wrapping key while these sealed images depend on it.

A separate local QuePaxa pgwire probe rejected transactional `TRUNCATE`
before the import. The Raft results do not cover that path.

The three-voter Raft case withholds one verifier through the compaction
threshold, checks continued writes, then completes enrollment. Both three-
and five-voter cases exercise offline catch-up and transfer key rotation.
Four replacement cases cover planned drains and outages with one or two
shards. Four disk-loss cases cover document and relational tables on Raft
and QuePaxa. They remove one of three data replicas by
detaching its dedicated encrypted disk. The surviving quorum overwrites
a row and inserts two more before exporting to a fresh encrypted Raft
cluster. The tests check the original and replacement store IDs, reject
wrong keys and read the restored indexes after remounting the volume.
Four portable handoffs cover document and relational tables in both
directions between Raft and QuePaxa with protection enabled on both
clusters. The tenant test withdraws a grant across failover and checks
document queries, change polling and jobs after restart while a second
tenant retains vector access. Four cases restore tenant policies on
document and relational tables from portable and native backups. The
test removes the source cluster and its keyring files before remounting
the encrypted repository volume. The fresh Raft cluster must quarantine restored rows across voter
restarts and reject archived grants after policy installation. Reissuing
current grants must leave a tenant withdrawn after backup unable to read.
The portable cases use volume encryption for the repository and do not
test a separately encrypted stream.

The native cases match each retained primary envelope to a source voter
and verify its owner and wrapping key. A fresh cluster starts with only
the replacement primary key. The restore must report
`NativeBackupRestoreKeyringUnavailable` and keep both tables unpublished
on all data endpoints. Supplying the historical key must let the same
attempt finish. The test then removes it from the destination keyring
before restarting each voter. The retained checkpoint still requires
the historical key for future recovery.

Every case must report a mounted encrypted
volume and complete cleanup. This scope uses local connections and provides
no evidence about deployed TLS or cloud recovery identities.

All four tenant restores, the grant withdrawal case and the Go gateway
SDK check passed on encrypted APFS with stripped macOS Debug CLI
`2c01887d55de`. Each restore transferred 140 tenants to a fresh cluster.
The two native runs verified six retained primary envelopes in total,
including one grant shard in each backup.
The original 15 cases passed on encrypted APFS in 707.19 seconds with
stripped macOS Debug CLI `d9f5a8216c1c`. The separate QuePaxa
activation tests verified that both backup endpoints returned
`503 backup_decoder_unavailable` with an offline voter before activation.
No backup was published. When the voter returned, the cluster accepted
another write and completed the backup under the original ID.

#### Go SDK tenant snapshot recovery

The [tenant snapshot probe](../go/pkg/sdk/tenant_backup_test.go) streams
the encrypted base, log segment and merged snapshot through separate
files. The [encrypted cluster test](e2e/antfly/test_tenant_failover.py)
remounts the volume between export and restore and checks the files for
known row markers. The destination writer has no source read grant.
Truncation must fail before any row is written. A second-pass interruption
after 128 rows must allow the same input to resume to 138 rows and repeat
without duplicates. This is a single-tenant data transfer. Full policy
recovery still requires the grants and dependent tables together.
Both the encrypted APFS and ordinary stream fixtures passed with the
file-backed Go SDK probe and stripped Debug CLI `2c01887d55de`.

The [Go streaming SDK](../go/pkg/sdk/tenant_stream.go) accepts the
trusted inventory's lowercase ciphertext SHA-256 with
`RestoreTenantSnapshotPinned`. It compares the digest during the existing
verification pass before contacting the destination, including on resume.
Keep the file immutable across both passes.

For [incremental recovery](../go/pkg/sdk/tenant_incremental.go), record
the SHA-256 of each encrypted file when publishing it. Keep the trusted
inventory separate from the archive. Use these digests at three points.

1. Pass the base key, segment key and base digest to
   `WriteTenantSnapshotSegmentPinned`. The SDK verifies the base before
   requesting the log or writing a segment.
2. Pass the base, segment and destination keys in that order to
   `ApplyTenantSnapshotSegmentPinned`. Supply both `BaseSHA256` and
   `SegmentSHA256` in `TenantSegmentPins`. The merge reuses the base hash
   and hashes the segment during replay. A mismatch returns no cursor and
   writes no output. Encrypted scratch can be used before replay finishes.
3. Hash the merged ciphertext as it is written, discard partial output on
   any error, and durably publish it before advancing inventory. Use its
   digest and destination key for every restore attempt.

To rotate a complete snapshot offline, call `RekeyTenantSnapshot` with
a separate destination, an immutable seekable source, tenant and source
table, distinct random 32-byte AES-256-GCM keys and the trusted source
digest. The SDK authenticates and validates the entire snapshot first.
It then decrypts and reseals one frame at a time, preserving the cursor
and page boundaries. It checks EOF and the ciphertext digest again before
writing the terminal frame. Discard the destination on any failure,
including a failed sync. Publish the durable replacement with its new
digest before starting a new restore. Resume existing restores with the
original ciphertext.

The caller must record each key reference and version alongside the
corresponding digest in trusted inventory. The SDK receives raw keys
and cannot infer their provider identities. Retain the old keys while
any retained input, copy or pending restore still depends on them.

For an offline key inventory, pass the trusted `TenantBackupPin` for
each input to [`VerifyTenantBackupInventory`](../go/pkg/sdk/tenant_inventory.go).
The resolver must fetch the exact immutable version requested. The SDK
resolves each distinct reference and version once per call, validates
the entire snapshot and optional segment in one pass, and returns a
versioned report with the input digests, key identifiers, cipher, base
row count and log positions. It writes no scratch files. Protect the
report as tenant metadata. The inventory establishes which inputs opened
under the supplied resolver. A retirement decision still requires a
complete inventory of retained copies and independent recovery evidence.

To include retained tenant streams in the
[fleet retirement verifier](../scripts/verify_key_retirement_evidence.py),
set both `tenant_backup_roots` and `tenant_backups` on the local scope
of a version 3 or newer plan. Name each dedicated retention directory
and give each restore chain a unique local reference. Paths can be
absolute or relative to the plan. For a standalone snapshot, omit
`segment` from both the pin and the SDK report.

```json
{
  "tenant_backup_roots": ["retained"],
  "tenant_backups": [
    {
      "ref": "archive-042",
      "inventory": "evidence/042.json",
      "sha256": "<lowercase SHA-256 of the exact SDK report bytes>",
      "base": "retained/042.snapshot",
      "segment": "retained/042.increment"
    }
  ]
}
```

Mount every retained volume and independently approve its roots and SDK
report digests. Include each offline copy under its own reference. The
verifier walks each directory recursively, including hidden files, and
requires exact coverage by the approved base, segment and report paths.
Reports may also live outside these directories. Unlisted files, missing
members, overlapping roots, links and special files block retirement.
After removing the last backup, keep its directory in the plan with
`"tenant_backups": []` to verify that it is empty.

The verifier streams each distinct ciphertext path once, even when
multiple increments share a base. It records each digest and key version
in the dependency manifest and rechecks directory and file generations
before publishing a decision. Scope results include `tenant_backup_count`
for chains, `tenant_backup_root_count` for directories and
`tenant_backup_files` for files inside them. Discovery covers the named
directories only. The operator still verifies mount identity, inventories
external copies and approves the SDK resolver used to authenticate them.
Use a Cloud KMS key family resource name with a separate numeric version.
Opaque references match retirement targets as a whole across versions.

When the plan requires `backup_recovery`, supply a receipt per chain.
Use the local scope's `inventory_sha256`, the chain's `{"ref":"archive-042"}`
as `source` and the pinned SDK report digest as `sha256`. Restore the
complete chain, cold reopen and check the data before recording success.
The manifest omits tenant IDs, table names and log scopes. Keep references
opaque and avoid embedding tenant identifiers in key names.

The SDK tests cover a 10,000-row base, a 15,001-row merge, empty snapshots,
encrypted scratch cleanup, interrupted rekey and source changes between
passes. The incremental encrypted APFS drill used stripped ReleaseFast CLI
`825e11933b23` and Go probe `b88019f33e15` with separate keys for the
base, segment, merged snapshot and replacement. After the destination
remount the fleet verifier accounted for all four ciphertexts and three
SDK reports using the digests retained before the crash. The restore
process had only the replacement snapshot key. It reconciled a lost acknowledgement,
resumed after interruption at 128 rows and completed twice at 138 rows.
After all three metadata and three data processes exited together, the
fixture unmounted and reopened the encrypted destination. The same table
and shard identities returned with full replication. Without restoring
again or reissuing grants, the original restore user read the same 138
labels in order and received HTTP 403 on the source table.
The SDK rejects a different inventory digest before any destination
request on both initial restore and resume.

The [large restore probe](../go/pkg/sdk/tenant_large_restore_test.go)
uses a fresh Go process for each phase and each restart check. It exports
8,193 rows to an encrypted file larger than 32 MiB and syncs the file
before tearing down the source. The fixture retains its digest outside the
volume and requires a matching measurement from each subsequent probe
before accepting its results. The SDK compares the last key and the
number of committed log events with the authenticated frame boundary at
the reported row count. The restart checks independently enforce the
same condition. The fixture loads the source through the
reported shard leader, remounts the encrypted volume and starts a new
cluster with fresh storage keys. Only the archive key is shared.
Each SDK process runs with a 32 MiB Go memory target. RSS may be higher.
Read phases time out after 600 seconds. Each write phase has a fixed
2,280-second deadline including reconciliation. The budget reserves
1,200 seconds for writes and three six-minute recovery windows. Further
unavailable responses consume the same budget. A prior resume timed out
at 600 seconds with 8,128 confirmed rows.

The fixture starts the restore through the elected metadata leader.
After complete file verification it interrupts the second read after 64
pages of 64 rows. It restarts one data voter at a time, requiring the same
archive ID and 4,096 committed rows after each restart. After resuming, a
separate process verifies the final checkpoint and exports the destination
under a table grant. It checks the count and digest of every ordered key
and document against the original file.
This verifies the destination independently of the restore response.
The test logs elapsed times for export through file sync and both restore
calls. Those calls include file verification and destination writes.
Cluster setup, voter restarts and final comparison are separate.

The [Go SDK](../go/pkg/sdk/tenant_backup.go) sends each page once per
restore pass. An explicit tenant unavailable response triggers read-only
checkpoint reconciliation. The initial checkpoint and reconciliation
each permit up to four reads. The first read is immediate. Subsequent
reads wait 100, 300 and 900 ms when the tenant endpoint reports
unavailability or the previous checkpoint remains unchanged after a
write. The context deadline applies throughout. The 1.3 s total backoff
excludes RPC time. Reads carry no inserts, offset or write scope.
Only an exact acknowledgement of the page permits the pass to continue.
The SDK returns the last confirmed count and an unavailable error if the
reads run out. Conflicts, authorization errors and inconsistent replies
stop immediately.

The incremental APFS fixture with stripped ReleaseFast CLI
`825e11933b23` and probe `3b3faa02cc4d` passed in 63.13 s. It substituted
the tenant unavailable response after the cluster acknowledged both the
first page and the first checkpoint read. Four requests reached the
injected file interruption at 128 confirmed rows (initial read, one
write, two reads). Resume and repeat each confirmed 138 rows.
A checkpoint that remains unchanged cannot establish whether a
coordinator will commit or abort.

Only an explicit tenant operation unavailable response allows another
restore attempt. The probe checks durable progress first and stops after
three consecutive stalls. Conflicts and permission errors stop immediately.
A failed transaction prepare can leave outstanding intents. Before
releasing any participant, the [transaction coordinator](pkg/antfly/src/api/distributed_txn.zig)
requires a durable abort. If submitting the abort fails, the coordinator
checks status. A pending result after a transient transport failure permits
one more submission of the identical abort, with the same transaction ID,
version, restore scope and plan. The status probe, retry and any final
probe share a five-second deadline on transports supporting bounded
recovery. A lost retry reply requires a confirmed abort. An unknown or
committed result cannot authorize cleanup. No user writes are replayed.

The focused `antfly-api-aborted-prepare-unavailability-test` step covers
this path. The packaged timings below predate bounded abort recovery.
They do not measure how often the retry avoids background maintenance.

The fixture polls promptly for a committed page. An unchanged checkpoint
can coexist with unresolved intents. It polls for up to six minutes before
re-entering restore, covering the default five-minute pending transaction
cutoff plus two 30-second maintenance intervals. Elapsed time cannot prove
an abort or authorize a write. The server still checks the current grant,
checkpoint, stream and key absence. The fixture keeps the overall write
deadline. [Server recovery defaults](pkg/antfly/src/storage/server_transaction_recovery_contract.zig)
and [coordinator recovery](pkg/antfly/src/storage/server_transaction_recovery.zig)
describe these timings.

Earlier local runs with both 64 and 128 rows per page stopped at 6,144
confirmed rows with a conflict following an unavailable response.
Another run stopped on a read-only probe after 4,800 confirmed rows
and an uncertain commit. A commit between the separate head and
checkpoint reads can produce an apparent conflict. The server now
confirms a newer checkpoint with one fresh head on read-only probes,
requiring exact agreement. The earlier logs did not record both
sequences, so the cause of those specific conflicts remains unconfirmed.
A 64-row run restored all 8,193 rows but exhausted the shared deadline
during readback. Separate verification now checks the final checkpoint and
row digest without sharing the restore process or its time budget.

With bounded checkpoint reads, the installed stripped ReleaseFast CLI
`825e11933b23` and Go probe `edce4ffa1263` completed the large APFS drill
in 2,247.49 s including setup. The source exported 34,359,815 bytes.
The [report verifier](../scripts/recovery/local_transport.py) accepted
all six source pin checks and required the observed row count and log
head after each restart. The final readback count comes from an independent
destination export whose ordered digest matched the original documents.

| Phase | Elapsed including process startup | Peak SDK RSS | Committed rows / log head |
|---|---:|---:|---:|
| Export and sync | 87.26 s | 27.08 MiB | — |
| Interrupt at 4,096 rows | 222.34 s | 32.23 MiB | — |
| After voter 1 restart | 9.26 s | 25.02 MiB | 4,096 / 64 |
| After voter 2 restart | 4.80 s | 29.45 MiB | 4,096 / 64 |
| After voter 3 restart | 0.16 s | 29.55 MiB | 4,096 / 64 |
| Resume | 1,464.38 s | 29.08 MiB | — |
| Read back 8,193 rows | 58.13 s | 31.19 MiB | 8,193 / 129 |

One interruption attempt and three resume attempts returned unavailable.
An earlier run passed all three checkpoint checks but timed out during
resume at 6,080 rows. Three setup attempts could not confirm a source
batch and another stopped at policy creation on a temporary SQL read
failure. The fixture now confirms visibility through all three data
endpoints and checks the final source row through SQL before submitting
policy DDL. Each destination phase checks the elected metadata leader
and the original table and shard identities with three healthy voter
reports. These changes and variable transaction availability prevent
attributing the timing difference to SDK retries alone.

The following measurements predate bounded checkpoint reads.
The installed stripped ReleaseFast CLI `825e11933b23` with Go probe
`b1fd9280247b` passed both pinned APFS cases on arm64 macOS. The
incremental case took 78.28 s. The large case took 3,870.29 s including
cluster setup. Each of the three restarted voters was followed by a
successful first checkpoint read at 4,096 rows. All six post-export
processes confirmed the digest of the 34,359,815-byte archive. Final
readback matched all 8,193 ordered keys and documents.

| Pinned phase | Wall time including probe startup | Peak SDK RSS |
|---|---:|---:|
| Export and sync | 62.03 s | 27.41 MiB |
| Interrupt after 4,096 rows | 1,239.13 s | 29.19 MiB |
| Check after each voter restart | 2.77 / 1.11 / 0.21 s | 27.19 / 28.66 / 28.23 MiB |
| Resume remaining 4,097 rows | 2,235.29 s | 29.25 MiB |
| Independent readback | 69.17 s | 30.08 MiB |

Three write attempts during interruption and seven during resume returned
unavailable. Resume finished only 44.71 s before its deadline. This run
confirms recovery correctness with limited timing margin. The earlier
attempt using cached CLI `01650b121fd0` stopped after 4,096 rows when
the executable disappeared before the first voter restart. Use the
installed binary throughout the drill. The historical timings below
predate the independent inventory checks.

Before adding the SDK checkpoint probe, both APFS cases passed with the stripped
ReleaseFast CLI `10603cf939da`. In the large run, exporting and syncing
34,359,815 bytes took 61.56 s. Restoring the first 4,096 rows took 164.37 s.
The probe verified the checkpoint after each of three voter restarts.
Resuming the last 4,097 rows took 519.47 s. Across both write phases the
probe observed 15 unavailable responses and reconciled progress before
continuing. Independent readback matched all 8,193 rows in 60.62 s.
The entire case took 1,004 s on a shared host. These timings describe one
recovery run and do not establish steady-state throughput or cloud recovery
performance.

After merging #2221 the stripped ReleaseFast CLI `5b123026b9b2` passed
both encrypted APFS cases. The 34,359,815-byte export and sync took 55.25 s.
The interrupted restore took 539.75 s, followed by three successful
restart checks. Resume took 734.03 s. Independent destination readback
matched all 8,193 rows in 66.58 s. Six unavailable responses reached the
outer recovery loop, including two waits with unchanged checkpoints at
3,264 and 6,784 rows. The full case took 1,622 s including both waits.

The stripped Debug CLI `9b2a7ea5beb7` passed the incremental case.
Two large Debug runs stopped without progress at 1,216 and 1,344 rows.
Earlier packaged attempts failed to confirm source setup or encountered
intent conflicts during preparation with shorter observation windows.
The current fixture uses 32-row source batches, refreshes the reported
leader for each batch and emits counts of selected transaction errors.
The pinned Debug drill with CLI `d3207fca2848` and probe `52dd0336c1d7`
verified the source digest but timed out during the first write phase.
The last checkpoint showed 1,344 rows after six unavailable responses.
The log tails included prepare failures with `UnexpectedHttpStatus`.
Subsequent drills scan complete lines up to 64 KiB in each available
voter log, stopping at its size when opened. Only allowlisted labels
and error categories are reported. A
single successful packaged restore does not establish predictable
recovery latency or resolve every transaction failure.

Run from the repository root with a built CLI on an encrypted-volume test host.

```sh
(cd go/pkg/sdk && GOWORK=off GOEXPERIMENT=simd go test -c -o ../../../zig/zig-out/bin/tenant-stream.test .)
ANTFLY_BIN="$PWD/zig/zig-out/bin/antfly" \
ANTFLY_TENANT_SDK_PROBE="$PWD/zig/zig-out/bin/tenant-stream.test" \
ANTFLY_QUALIFY_ENCRYPTED_VOLUMES=1 \
zig/e2e/antfly/.venv/bin/python -m pytest -q \
  zig/e2e/antfly/test_tenant_failover.py::test_encrypted_tenant_streamed_snapshot
```

For a machine-readable report, use the same probe to run the six local
tenant cases. The runner records hashes of the CLI and probe, rejects
missing or skipped cases, and requires evidence of an encrypted filesystem
on every case. It exercises transactions, backup and restore, snapshot and
log delivery, gateway grants, incremental recovery and the large restore.
The incremental case requires a `tenant_cold_recovery` record with four
inventory members, six restarted processes, one destination remount,
138 rows read back and source status 403. The source volume remount
before the merge is separate from this destination count.
The large case records elapsed nanoseconds, peak RSS, allocated bytes and
GC cycles separately for export, interruption, each of three checkpoint
checks, resume and final readback. Elapsed time includes process startup.
The runner requires the probe from this checkout with these measurements.

```sh
ANTFLY_TENANT_SDK_PROBE="$PWD/zig/zig-out/bin/tenant-stream.test" \
PYTHONPATH=scripts zig/e2e/antfly/.venv/bin/python -m recovery.local_transport \
  --focus encrypted-tenant-sdk --binary zig/zig-out/bin/antfly
```

The mounted SQL test for signed grants and graph evidence passed with
stripped Debug and SDK probe `0703176189d2`. The probe exercised encrypted
external ACLs, migration, three 10,000-entry publications and changes to
live source permissions and revisions. The full Go probe took 523 seconds.
This is a correctness check. The test allows 15 minutes overall.

The Go migration client retries a read of the source fence up to four
times when the server returns the specific migration fence unavailable
response. It never resubmits the DDL during this check. A committed
transaction awaiting recovery or visibility gets up to 30 seconds for
readback, subject to the caller's deadline. Confirmation requires the
same checkpoint before and after verifying every affected image and
deletion. Unconfirmed writes still return an error.

All six encrypted APFS cases passed together in 1,658 seconds on
stripped ReleaseFast CLI `01650b121fd0` and probe `0703176189d2`.
Independent readback verified 8,193 rows after three rolling restarts.
Peak process RSS includes memory outside Go's 32 MiB runtime target and
excludes server processes.

| Merged run phase | Wall time | Peak SDK RSS |
|---|---:|---:|
| Export and sync | 52.83 s | 30.3 MiB |
| Restore through row 4,096 and interrupt | 148.35 s | 31.1 MiB |
| Checkpoint after voter restarts 1, 2 and 3 | 4.48, 7.65, 0.15 s | 28.4, 28.2, 27.8 MiB |
| Reverify and resume | 1,006.75 s | 35.6 MiB |
| Independent readback | 53.37 s | 30.2 MiB |

Earlier runs separately hit an uncertain seed write, an unavailable SQL
update and the 20-minute resume timeout. Each write phase now allows
20 minutes plus three six-minute coordinator recovery windows. The clean
run stayed inside the original limit. These results establish a successful
recovery, without establishing a latency bound or eliminating intermittent
availability failures.

On encrypted APFS the six cases passed with CLI `5b123026b9b2` and
SDK probe `4bcf97b141dc`. Independent destination readback matched all
8,193 rows. The 32 MiB Go runtime target applied separately to each
process. Peak RSS includes the client process and excludes the cluster.
This baseline predates the coordinator abort retry and the #2216 merge.

| Baseline phase | Wall time | Peak SDK RSS |
|---|---:|---:|
| Export and sync | 61.87 s | 30.2 MiB |
| Restore through row 4,096 and interrupt | 872.14 s | 30.5 MiB |
| Checkpoint after voter restarts 1, 2 and 3 | 0.21, 0.18, 2.66 s | 27.8, 28.0, 28.8 MiB |
| Reverify and resume | 995.78 s | 29.3 MiB |
| Independent readback | 66.59 s | 31.1 MiB |

The [incremental merge](../go/pkg/sdk/tenant_delta.go) buffers ciphertext
in 32 KiB blocks on the active output and each of its two inputs. A run
must flush successfully before it can be read. Idle runs retain no I/O
buffer. On an Apple M4 Max, the median of three three-iteration samples
of `BenchmarkTenantEncryptedDeltaMerge` for 16,384 rows fell from 200.4
to 52.3 ms. Allocated bytes per operation fell from 34.0 to 30.5 MB.

After validating the source segment, the SDK now stores each scratch
record as an encrypted length-prefixed key followed by the original
document bytes. A missing document denotes a deletion. Each run uses
its own ephemeral AES-256-GCM key and authenticates record order.
Intermediate merges avoid parsing and encoding the document again.
On Unix, creation must unlink the empty file before the first write.
The open descriptor supports replay until close. Process exit releases
the descriptor even after an interrupted merge. Use a local filesystem
that supports unlinking open files. Other platforms remove each encrypted
file after close and can leave ciphertext after an abrupt exit.
The exported snapshot and segment formats are unchanged. On the same
machine, three five-iteration samples of the 16,384-row benchmark
immediately before and after this change gave median times of 81.2 and
28.9 ms and cumulative allocations of 19.0 and 5.6 MB per merge.
These are local Go SDK measurements. They exclude cluster writes and
do not measure peak resident memory.

Snapshot validation reads field names and the owner from each document
without materializing another field map. It rejects duplicate names and
reserved top-level fields. Both the reader and the incremental writer
use a conservative JSON size bound, falling back to exact encoding near
the 1 MiB page limit. Each active frame reader and writer reuses at most
2 MiB of scratch. The decoder clears its frame on return. Large log
records still require temporary space up to the 32 MiB log frame limit.

Restore reuses the cleared frame buffer across verification and replay.
Each pass authenticates the header and every frame independently. A page's
insert map leaves scope before decoding the next page. On an Apple M4 Max,
the median cumulative allocation for two passes over 512 rows with varying
document sizes fell from 7.20 MB to 5.57 MB in three five-iteration samples
of `BenchmarkTenantSnapshotReplay`. This measurement excludes destination
writes and does not establish peak memory or elapsed-time improvements.

The large encrypted drill launches a separate SDK probe for each phase.
On macOS and Linux the probe reports the process high-water mark in bytes
as `peak_rss_bytes`, including startup, verification and retries. It also
reports cumulative Go allocations and GC cycles from the start of the phase.
The Go memory limit is a soft runtime target. Measure the database processes
separately when sizing a host.

For validated documents of at least 1 KiB, the size bound counts possible
HTML and Unicode separator escapes in the existing JSON. This avoids
serializing a whole page to determine its length in the common case.
The Go SDK benchmark `BenchmarkTenantSnapshotVerification` authenticates
and validates a single encrypted page with 128 rows and a 4 KiB string
per row. On the Apple M4 Max the median of three 100-iteration samples
fell from 1.158 ms to 0.808 ms per pass. Median cumulative allocations
fell from 3,072,198 to 1,198,952 bytes per pass. These figures exclude
storage and network I/O. Run from the repository root with

```sh
(cd go/pkg/sdk && GOWORK=off GOEXPERIMENT=simd go test . -run '^$' \
  -bench '^BenchmarkTenantSnapshotVerification$' -benchtime=100x -count=3)
```

The Go SDK benchmark `BenchmarkApplyTenantSnapshotSegment` processed a
133.5 MiB encrypted base on the same Mac with `GOMEMLIMIT=32MiB`. Each
run used three iterations and allocation profiling.

| Measurement per iteration | Before page and frame reuse | After |
|---|---:|---:|
| Throughput | 98.78 MB/s | 184.26 MB/s |
| Total allocated bytes | 3,300,341,312 | 578,305,930 |
| Allocation count | 4,203,560 | 1,025,321 |

The optimized process peaked at 33,161,216 resident bytes. Cumulative
allocation includes memory reused by the garbage collector. The benchmark
discards output and excludes cluster writes. The Go memory limit is a
soft target.

```sh
GOMEMLIMIT=32MiB /usr/bin/time -l zig/zig-out/bin/tenant-stream.test \
  -test.run '^$' -test.bench '^BenchmarkApplyTenantSnapshotSegment$' \
  -test.benchtime=3x -test.benchmem -test.memprofile=zig/zig-out/tenant-alloc.pprof
```

A separate three-iteration run after the scratch lifetime changes processed
the 133.5 MiB base at 166.30 MB/s with a 36,421,632-byte peak resident set
on macOS arm64. It used the same 32 MiB soft target without allocation
profiling. The segment contains one insertion and one deletion. Use the
16,384-row benchmark above to exercise multiple scratch merge levels.

The SDK now encodes outgoing JSON directly into reusable frame storage
and seals it in place when there is room for the authentication overhead.
The wire test decrypts the frames and compares their bytes with the
original JSON encoding across growth, reuse and oversized records.
Three subsequent runs of the same unprofiled benchmark measured
420.8–422.8 MB allocated per operation, down from 581.8 MB immediately
before the writer change. Throughput ranged from 147.15 to 169.71 MB/s
and peak resident memory ranged from 27.7 to 34.3 MiB. The allocation
reduction does not establish a throughput gain or a hard memory bound.

### Managed directory primaries

An embedded directory database can enroll a fresh primary under a wrapping
provider. Supply a stable, nonsecret owner ID from trusted configuration on
every open. The root uses that ID directly. Each named table uses a digest
of the root owner and its persistent numeric catalog ID. Each physical primary
gets a new random 256-bit data key and 128-bit store ID. The owner and wrapping
key reference are visible in `directory.key`. Its authenticated ciphertext
contains the store ID and data key. The mounted database holds the derived
keys for WAL, runs and manifests and can serve ordinary reads and writes
without contacting the provider. [Embedded open API](CAPI.md#encrypted-directory-primaries)

Directory mounts with derived index protection encrypt both the active
index root pointer and the ready manifest for a physical generation.
The pointer key binds the index name. The manifest uses a separate domain
and survives the rename from staging to publication. Recovery and cleanup
authenticate the pointer before using it to select or reclaim a generation.
A plaintext replacement on a protected mount fails validation.
[Generation storage](pkg/antfly-embedded/src/storage/db/derived/index_generation_manifest.zig)

```python
import antfly_embedded as af

with af.open("patients", storage=af.Storage.DIRECTORY,
             directory_owner="cluster-83", directory_keyring="/keys/current.json") as db:
    db.create_table("visits", {})
```

The directory key envelope authenticates one of two storage roles.
`primary` covers standalone stores. Indexed tables use `graph` for full
index coverage. Mount and retained-key verification reject unassigned
roles, including partial enrollments from PR builds. Rewrapping cannot
promote a standalone store to an indexed table. Released plaintext stores
use the existing migration path.

Each full-text index derives separate
catalog and WAL keys using the table's mounted key and the logical index name.
Immutable segment files use authenticated 4 KiB pages bound to the segment ID.
A query reads the pages it needs. Builders that patch offsets stage their output
under a disposable key, then publish the final ciphertext atomically. A native
checkpoint pins the ciphertext generation and accounts for its physical size.
Relational secondary keys, uniqueness records and included column values share the
encrypted primary store. A full-text search over the same relational table
uses its own protected index. [Segment storage](pkg/antfly-embedded/src/storage/protected_text_segment.zig) · [Physical SDK regression](../py/packages/embedded/tests/test_file_encryption.py)

Sparse indexes derive a key bound to the parent table key, the sparse index
format and the logical index name. Their WAL, sorted runs, live manifests and
checkpoints protect posting lists, document mappings, scores and compaction
records. Restore an encrypted logical archive into a fresh owner to rebuild
the index under new keys. [Sparse storage](pkg/antfly-embedded/src/sparse/sparse.zig) · [Cold restore regression](../py/packages/embedded/tests/test_directory_sparse_encryption.py)

A replica can rebuild an external vector index from committed embeddings
under the same name when it owns the repair. The activation fence still
applies. Generated, aliased and multi-source embeddings remain outside
this path. The [encrypted follower test](pkg/antfly-embedded/src/storage/db/db.zig)
exercises dense and sparse repair with and without ownership.

Stripped macOS Debug CLI `f715d87104a1` passed the [encrypted APFS
vector and graph tests](e2e/antfly/test_backup_restore.py) on Raft and
QuePaxa. The vector tests check local rows on three voters and ranked
results through each API before and after two cold restarts. The second
write reverses the expected ranking. With the processes stopped, the
[physical checks](e2e/antfly/encrypted_indexes.py) authenticate dense
posting controls, segments and committed WAL extents, plus sparse runs
and WALs. Routed searches alone cannot prove local index readiness.

On Raft, a follower may advance replica-local repairs while its term,
leader, voter set and visible storage root remain stable. Joint consensus
or unknown leadership blocks follower activation. The same ownership
fence is checked again before publication. [Raft repair scheduler](pkg/antfly/src/data/runtime.zig)

For a self-named external vector index, the dense or sparse shadow
rebuild supplies the artifact keys for coverage accounting. Before saving
the rebuild cursor, repair checks the live generation, row and artifact
under the apply lock in groups of at most 64. Repeating a group after a
crash is idempotent. Coverage resumes with the candidate and needs no
separate discovery scan. The physical dense target count still has its
own bootstrap. Ordered coverage stays with the ordered publisher. Neither
a missing vector nor a count of physical postings proves a source outcome.

The embedded encrypted follower test forced one artifact per batch,
reopened the store after the first batch and verified the saved count and
cursor. It then deleted one vector behind the cursor and one ahead of it.
Both dense and sparse repairs finished with exactly one covered document.

Stripped macOS Debug CLI `2c01887d55de` passed all six vector and both
graph restart cases after this change. CLI `8965585072be` passed the previously failing
backfill ordering on encrypted APFS with Raft and QuePaxa. Both indexes
were created after 67 rows had reached the three voters. Each API reported
67 produced outcomes for each index, then 66 after one deletion and two
overwrites. The tests checked the exact counts across two cold restarts
and authenticated the stopped replicas' index files. The existing cases
with sparse storage installed before writes also passed. A third case
submitted the write immediately after both catalog requests succeeded
without waiting for local index files. Both backends passed. This case
allows an admission race but does not force a particular interleaving.

The `graph` enrollment also protects separate
forward and reverse adjacency stores. Each derives its key from the
mounted table, logical index name and direction. The two stores protect
their WALs, live manifests, runs and checkpoint manifests. A pinned
reader can finish after the index closes. Native backup preflight
authenticates both directions for a complete projection. A missing
direction requires repair before serving the projection.
[Graph storage](pkg/antfly-embedded/src/graph/graph.zig) ·
[Directory graph tests](../py/packages/embedded/tests/test_directory_graph_encryption.py)

Stripped Debug CLI `d82a3a57b777` passed the three-voter [graph recovery
drills](e2e/antfly/test_backup_restore.py) with QuePaxa and with Raft on
encrypted APFS. The drills queried both directions through each voter,
killed all data processes, checked each stopped replica for the source
and target identifiers, verified the directional WALs with the parent
keyring, then repeated the queries after restart. Both backends acknowledged
`full_index` for a single batch containing an edge-only source and a
searchable destination. The journal records the edge artifact without
requiring a primary row for its source. This prevents the text worker
from waiting indefinitely for a document that the write never creates.
The test requires the batch response even when document reads could
otherwise confirm a commit.

The [clustered index rotation drills](e2e/antfly/test_backup_restore.py)
passed with stripped ReleaseFast CLI `825e11933b23` on encrypted APFS
for Raft and QuePaxa. Each graph and vector backfill drill stopped all
three data voters. The Raft fixture rotated 18 directory envelopes.
Each voter had a session store, table primary, change journal, root and
group apply stores, and consensus WAL. QuePaxa also stopped all three
catalog voters because they share the WAL keyring with the data voters.
Their catalog WAL and metadata apply store brought the total to 24.

Before rotation the drills matched the complete set of directory
envelopes on disk to independently constructed owner paths. The
[shared receipt validator](../scripts/recovery/key_dependency.py)
checks both key references, a changed envelope hash and unchanged store
identity, index enrollment and WAL policy. The kind and hosted catalog
drills use the same checks. Each old keyring had to fail with
`error.Unavailable`. The drills removed the original directory keyrings
before authenticating the stopped index files and recovering the voters.

Graph probes checked outgoing and incoming edges through every data API.
The vector drills authenticated dense posting controls and segments and
sparse index storage, then checked both rankings after recovery. Two
overwrites and a deletion changed the top hits and reduced coverage from
67 to 66 rows. A second cold restart preserved the new rankings and counts.
These are offline wrapping-key rotations for one replicated data group.
The transfer key stays in place. The Raft drill checks any snapshot
files it finds, but does not force compaction. Use the dedicated
checkpoint catch-up drill for retained snapshot evidence. Online rotation
during membership changes requires separate qualification.

The same CLI passed the document lost-volume drill with each source
backend on encrypted APFS. The drill pinned each stopped directory's
store ID and matched the verifier's envelope hash against the disk
before detaching the volume. The retirement audit reported a dependency
while the disk was present and switched to `unverified` after detachment.
Both results blocked retirement. The surviving quorum exported the
documents for recovery on Raft.

The embedded library `fdae6ca31d97` passed cold
reopen and encrypted portable restore with independent keyrings, including
a plaintext graph source. The interrupted reverse rebuild test recovered
all 1,500 incoming edges after reopening an encrypted cursor.

Under the same enrollment, [rebuild cursors](pkg/antfly-embedded/src/storage/db/backfill_state.zig)
use authenticated frames with a key bound to the table, index kind, name
and coverage generation. This covers temporary writes and published
progress for full-text, sparse, dense and graph rebuilds. A damaged
cursor cannot authorize skipping rows. Rewrapping the table key leaves
the derived keys unchanged. Continue using encrypted volumes for other
sidecars, filenames and filesystem metadata.

Each fresh directory LEANN index derives a key for its atomic `leann.store`
graph file. Pending vectors, identifiers, metadata, encoded graph nodes and
elision entries remain encrypted in that file and in a pinned native copy.
A cold open authenticates every page before decoding the graph. Earlier
directory formats retain plaintext LEANN files until an encrypted logical
export and fresh restore. [LEANN store](pkg/antfly-embedded/src/storage/leann_store.zig) · [SDK restore regression](../py/packages/embedded/tests/test_directory_leann_encryption.py)

Fresh embedded directory owners protect `indexes/vector-blocks/CURRENT` and the active
and sealed `.afvw` files with separate keys derived from the table owner.
The WAL binds each authenticated frame to its generation and logical offset.
Recovery checks the sealed transaction receipts and truncates an interrupted
active append at the last committed vector transaction. A native backup pins
the ciphertext prefix for its captured commit. An encrypted logical restore
rebuilds the files under the destination owner's keys. Immutable exact-vector
blocks (`.afvb`) authenticate 4 KiB pages under a per-shard key bound to the
generation. Cold readers retain each block's verified directory and row keys.
Candidate and compaction reads decrypt selected pages into caller-owned buffers.
Sub-page blocks can stay resident until the generation closes. Exact-vector
primary-build and reshard spills use a disposable per-build key and verify the
shard, offset and captured length before sorting.

Fresh HBC indexes encrypt immutable base and delta posting segments (`.afps`)
under per-index keys. Checkpoint builders patch and checksum an encrypted
scratch file before publishing immutable authenticated pages. A cold reader
retains the fixed entry directory and authenticates the compact quantized
posting index at open.
A query reads only the leaves it selects and verifies their membership,
quantized values and projection checksums. It can reuse those rows until the
transaction ends, when the owner clears their plaintext. Each transaction
has a 64 MiB limit for its quantized rows and lookup table. Checkpoint
maintenance releases each leaf before advancing.

On 64-bit systems, an encrypted HBC base segment can span up to 4 GiB.
Publication checks a separate 64 MiB aggregate limit for retained posting
indexes, other base values and live deltas before replacing `CURRENT`.
The nested vector metadata directory and row chunks still count toward
this limit.

In three arm64 macOS debug runs, a 72.8 MiB checkpoint with 144 quantized
leaves and 864,000 membership entries took a median 6.89 ms to cold-open
and activate. The first 6,000-member leaf took 21.6 ms to select and verify.
Repeated same-transaction handle lookups averaged 0.66 µs at the median.
The posting generation charged 9,024 bytes for its retained indexes and
metadata, and one selected leaf occupied 530,228 bytes in the query. These
measurements used a warm filesystem cache and fresh processes.
[Native HBC qualification](pkg/antfly-embedded/src/storage/hbc_adapter.zig)

Directory owners read base HBC vector metadata one authenticated
block at a time. Queries retain the blocks and values they reference.
Checkpoint iteration releases processed blocks as it advances through
the two metadata planes. A 75,872,405-byte checkpoint with 36,864 metadata
values retained 81,152 bytes at cold open, used 66,315 bytes for one
selected value and cache, and used 629,883 bytes for 256 sparse selections.
A full iteration held at most 63,862 bytes across the active planes. Other
durable classes, including row-native chunks and deltas, still have size
limits.
[SDK vector recovery tests](../py/packages/embedded/tests/test_directory_vector_wal_encryption.py)

New directory owners also protect active and sealed HBC posting WALs
(`.afpw`) and the posting checkpoint (`CURRENT`). Each 64 KiB frame
authenticates its index, WAL generation and logical offset. The `AUTHORITY`
receipt binds the native posting store to its table and index. A physical
backup captures the encrypted prefix through its last committed transaction.
Recovery authenticates complete frames and repairs an interrupted active
append.

Fresh directory HBC and LEANN compatibility LSM stores derive a separate
key for each logical index. This protects their WAL, sorted runs and
manifest journals, including compatibility projections rebuilt during
logical restore and the files left by native HBC promotion. Lake partition
spools require separate storage protection.

When a freshly enrolled directory table uses `dense_embeddings: vector_store`,
its `source-vectors` store derives a table-specific key distinct from the ANN
index. It protects vector blocks, active and sealed WALs, the published
manifest, and the optional `SOURCE_DIRECTORY`, `SOURCE_CHECKPOINT` and
`GC_DEADLINE` maintenance files. Query cuts retain the encrypted blocks and
sealed WALs and charge active ciphertext bytes to the copy budget. The
portable backup reader resolves payload references against the pinned source
store.

[Exact vector reads](pkg/antfly-embedded/src/storage/vector_block_store.zig)
resolve the reference map and source generation before selecting a read
path. A plaintext map can point to encrypted source blocks. A protected
map can also point to a resident source that supports borrowing. Point
lookups, source collection and split processing share a buffer that grows
to the largest range read. It wipes its allocation before growth, on
failed payload reads and at release. A mixed-storage test reads 65,536
float32 coordinates in both configurations and repeats the lookup with
no allocation budget.

During HBC leaf splits, duplicate detection can retain a borrowed vector
only while its bytes remain stable under the generation lease. Authenticated
range reads reuse a buffer that the next read can overwrite. The loader
excludes these bytes from duplicate detection and wipes the buffer before
growth and release. The [split test](pkg/antfly-embedded/src/storage/db/catalog/index_manager.zig)
checks all 768 coordinates of each of 834 vectors across five leaves with
encrypted references and payloads. It requires zero fallback reads.

On arm64 macOS, 128 source embeddings of 512 float32 dimensions took a
median 71.5 ms to write and checkpoint with the earlier format and 125 ms with
the protected format. Reopening took 1.35 ms and 11.3 ms respectively. A
subsequent read and verification averaged 26 µs and 72 µs per artifact.
These figures use three interleaved runs per format in one debug process
with warm filesystem caches. [Vector storage](pkg/antfly-embedded/src/storage/vector_block_store.zig) · [SDK recovery test](../py/packages/embedded/tests/test_directory_vector_wal_encryption.py)

With 480 rows of 512 dimensions, three interleaved arm64 macOS processes
per version measured the previous exact-vector format and then encrypted HBC
postings. Median cold open was 53.1 and 53.7 ms, first top-five lookup was
8.50 and 8.86 ms, and subsequent lookups took 6.20 and 6.11 ms. These
process-reopen measurements used warm filesystem caches and debug libraries.

An arm64 macOS comparison used 160 rows with 512 float32 dimensions and
three interleaved fresh processes per version. With WAL-only and then
block-and-WAL protection, median batch and checkpoint time was 321 and
363 ms, cold open was 29.9 and 41.8 ms, and a warm top-five query took
1.92 and 2.29 ms. The debug libraries ran alongside other build work. One
block-protected batch took 3.82 s. Larger release-build workloads remain
to be measured.

**Released Raft upgrades and encrypted transfer.** Upgrade metadata
voters first and then data voters, restarting followers before each
incumbent leader. Keep a rollback copy. After each restart, wait for
stable metadata leadership, the original table and shard identities and
the full healthy voter count. Check the pre-upgrade row locally on every
restarted data voter. Stop the rollout if a check fails. A binary roll
alone leaves the source storage plaintext.

After the catalog revision fix, stripped Debug CLI `e442ffc4a7cb`
passed all 16 [rolling upgrade cases](e2e/antfly/test_backup_restore.py)
from v0.3.10 (`158465942293`) on encrypted APFS. They cover metadata
first, data first, data node order and data leader first for both document
and indexed relational tables with one or three shards. Writes went to
the reported leader. The three-shard tests checked rejected batches for
absence and issued separate per-shard writes during incompatible phases.
Each case verified the recovered rows after a full cluster restart. This
qualifies replacement of binaries over plaintext stores on encrypted
volumes. It does not demonstrate continuous cross-shard transactions,
engine key enrollment or mixed-version TLS checkpoint transfer.

The v0.3.10 metadata-first roll with stripped Debug CLI `ac6659a51c14`
passed on encrypted APFS for document and indexed relational tables.
After each voter restart the test sends an insert and a progress update
to the reported data leader and checks all rows locally on every voter.
Before the next write after a data restart, the test requires a
read-index lookup of the original row on the restarted voter. After
the roll it kills all six processes together, restarts the cluster from
the same roots and repeats the row and relational index checks.

The rolling test exercises metadata-first, data-first, data node order
and data leader first. Set `ANTFLY_QUALIFY_MIXED_FORWARDING=1` to send
each data-step batch through the restarted voter instead of the reported
leader. A read-index check establishes read availability only. Stop the
roll on a failed write. Reconcile an uncertain outcome before proceeding.

During an upgrade, a lookup can lack the incoming foreign key stamp.
The trigger coordinator can skip row preparation only after a complete
capture at the same catalog revision rules out the missing dependency
and there is no trigger or graph work. Typed preimage checks remain
mandatory when needed.

For fresh, single-shard ordinary Raft inserts and deletes, a stable
voter set containing a released protocol-31 peer can use the historical
unlabelled row envelope. All peers must report either 31 or support
the current row producer format. Missing routes, failed probes and
joint membership do not authorize compatibility. This selection occurs
before proposal and retains the catalog route fence. A storage root
that requires producer identity rejects unlabelled writes. The selection
does not cover transactions, CDC, typed JSON nulls, explicit seeds,
row-policy proofs or identified retries. Raft owner descriptors omit
absent SQL persistence and never carry process-local reset authority.

On encrypted APFS, stripped Debug CLI `be0a736e0b69` passed all 16
v0.3.10 (`158465942293`) one-shard rolls across the four orders, two
write routes and both document and indexed relational storage. It
also passed four v0.3.9 (`391aeac0b123`) rolls with restarted-voter writes
in metadata-first and data-leader-first order. Earlier packages hit
`InvalidResponse` during preparation, HTTP 400 on forwarding and
`UnknownField` on released follower apply. The final runs checked each
voter’s rows at every step and the relational index before and after
cold restart. These fixtures do not qualify multi-shard transactions
or live changes to the voting set during the binary roll.

**Multi-shard writes during the roll.** Pause atomic multi-shard batches
until both metadata and data voters have upgraded. During a data-first
roll, a released metadata group can still reject decision admission
after the last data restart. Released data leaders cannot validate
the version 2 decision fence used to guard commits during topology
changes. For ordinary stateless batches on one table, the upgraded
coordinator checks locally hosted Raft participant groups before the
first non-history BEGIN. A group below the required protocol floor
must pass a peer preflight. If that fails, the coordinator returns
HTTP 503 with `transaction_precommit_aborted`. Preserve the entire
batch for retry after the roll. Never split an atomic operation into
independent writes. Released ingress and remote-only participants
do not provide this coordinator check.

Stripped Debug CLI `1544ac0d5574` passed the v0.3.10 metadata-first
three-shard document and indexed relational rolls on encrypted APFS
with restarted-voter ingress. The tests checked the explicit abort
and absence of rejected keys, independent per-shard writes while
versions differed, atomic multi-shard writes before and after the
upgrade, every replica's rows and a six-process cold restart.
This does not qualify uninterrupted mixed-version multi-shard commits.

A backup that reopens a frozen participant must seal the durable
catalog at the backup cut. Replaying a newer descriptor during open
can conflict with the backup fence on a released store. The owner
now defers that update until the fence is released. The stripped Debug
restore owner suite passed 48 tests including reopen with a newer
descriptor, reads through the old schema, sealing and subsequent release.

Stripped Debug CLI `e442ffc4a7cb` also ran all 16 rolling encrypted
transfer cases from v0.3.10 on encrypted APFS. Each case exported the
upgraded three-shard roots and restored the archive on a fresh encrypted
Raft or QuePaxa cluster. Fifteen passed on their first run. The leader-first
relational transfer into Raft hit the 180-second CLI wait limit after
job admission. Two independent fresh runs passed in 141 and 136 seconds
without changing that limit. The original job's terminal state and the
cause of the timeout are unknown. On future failures the fixture records
the original job's phase and progress counters from each reachable
metadata voter without resubmitting the restore.

After the decoder 357 registration change, stripped Debug CLI
`ecfe85c883ab` passed two targeted rolling transfers from released
v0.3.10 Raft (`158465942293`) on encrypted APFS. The data-first run
restored an indexed relational table to encrypted QuePaxa. The
metadata-first run restored a document table to encrypted Raft. Both
used encrypted portable backups, rejected incorrect recovery keys and
verified the restored data after remount. The other upgrade orders
retain the earlier evidence below.

Stripped Debug CLI `a04e95225264` passed four metadata-first
[rolling transfers](e2e/antfly/test_backup_restore.py) from v0.3.10
plaintext Raft on encrypted APFS. Each three-shard document or indexed
relational source restarted all six processes, then exported the upgraded
store as an encrypted portable backup. After restoring to encrypted
Raft or QuePaxa, the test remounted the volume and checked each of
three data replicas. All 30 source rows survived, including one untouched
released row per shard. Six rejected keys remained absent and a new
destination write survived. The checks covered 30 distinct Raft store
identities or 39 QuePaxa identities including nine consensus WALs.

Stripped Debug CLI `40d0c303e439` passed the other twelve rolling
transfers on encrypted APFS. Both table types recovered on both backends
after data-first, data-node-order and data-leader-first upgrades.
Each data-first case confirmed three explicit aborts across three ranges,
including the interval with current data voters and released metadata.
All nine rejected keys stayed absent after encrypted recovery. The other
orders checked six rejected keys. Independent per-shard writes continued
during the transition. This does not qualify uninterrupted atomic writes.

With ordinary WAL protection added to the Raft recipient, stripped
Debug CLI `af254d246378` passed native and encrypted portable restore
from released v0.3.10 for documents and indexed relational tables on
encrypted APFS. The metadata-first rolling document transfer checked
39 distinct store identities across three recipient voters, including
nine WALs. These checks restore into fresh protected directories.

Two data-first document runs with that build stalled while current
voters reported to v0.3.10 metadata. Its JSON reader rejects unknown
capacity fields, even when they carry defaults. Stripped Debug CLI
`17a2ee3df80b` omitted the false capacity flag and absent shortfall,
keeping actual observations. Data-first encrypted transfers then passed
for three-shard document and indexed relational tables, including
recovery with all 39 recipient identities. The document case passed a
second time on a fresh volume. This drill does not qualify
a mixed-version cluster under an active capacity block.

All four v0.3.10 transfers to encrypted QuePaxa passed. Six of eight
transfers to encrypted Raft passed initially. Both portable relational
restores timed out, one in each key configuration, and passed on separate
reruns. On encrypted APFS, stripped Debug CLI `94fc84213b2e` then
passed four concurrent pairs of those portable relational cases with the
released v0.3.10 writer. Primary protection took 47–123 seconds and
transfer protection took 50–179 seconds, including fixture setup and
cold recovery. These eight successful transfers show substantial runtime
variation. They establish neither a production recovery deadline nor a
ReleaseFast throughput measurement.

Cold recovery after a v0.3.10 plaintext Raft transfer now tries incorrect
key material under the correct identifier before retrying with the original
keyring. The test checks that the failed opens leave the directory key
envelopes unchanged. It exercises the data key for protected Raft recipients
and the WAL, metadata and data keys for QuePaxa. Eight direct transfer
cases passed with stripped Debug builds `07c499b5f570` and `ae6c7afebada`.

The stripped Debug build from `67b453295b` passed four metadata-first
rolling transfers from v0.3.10 (document and indexed relational tables
to Raft and QuePaxa) on encrypted APFS. A subsequent check also rejected
incorrect primary key material on a data voter, including Raft recipients
with only primary protection. After cold restart with the correct keys
and indexed reads, the test rehashed every original directory envelope
at its original path. All six direct native transfers and five of six
direct encrypted portable transfers passed together within their
respective suites. The remaining portable Raft document case passed
on a focused rerun after a read-only leader discovery timeout. Discovery
now tries the next metadata voter on a connection timeout before the
single restore submission.

With `ae6c7afebada`, all 16 rolling cases had a passing run across four
upgrade orders, two table models and both destinations. Two overlapping
runs passed 8 of 8 and 11 of 12 cases. A repeated metadata-first QuePaxa
relational case hit a three-second cold index read timeout. The focused
rerun passed after allowing read-only connection failures and timeouts to
retry within the existing 30-second polling window. The full matrix ran
before that polling change.

The v0.3.9 test also exercises the reverse group order and a metadata-first
roll with data voters restarted in node-number order. After the roll it
inserts a row, overwrites the original row and checks both rows on every
data voter. For relational tables it queries the ordered index on all
three nodes. A released schema without a column identity registry can
accept writes only when the pinned schema has no stored trigger state.
The write path does not assign persistent column IDs.

Paged metadata snapshots negotiate the runtime status profile before
freezing the first page. An unversioned v0.3.9 reader receives at most
V19 so it can continue reporting its dense storage capability while
current readers use V20. This leaves durable activation and report
admission unchanged.

Stripped Debug CLI `c50c411ebe38` passed all six one-shard v0.3.9
rolling tests on encrypted APFS. Two additional leader-first runs saw
no report conflicts. Replaying each negotiated transfer preserved its
bytes.

During a data-first roll, v0.3.9 metadata can reject the
`store_report_basis` lookup after a report conflict. A forced conflict
reproduced the `InvalidCatalogName` voter exit on the earlier build.
Only the exact HTTP 400 response `invalid catalog request` for this
lookup causes the reporter to discard its cursor and send a fresh
full report. The disputed update is never treated as acknowledged.
Permission, identity and ordinary validation failures remain errors.

On stripped Debug CLI `99310c5178bd`, a forced conflict on each of
three data voters triggered a full report and then resumed incremental
updates. All voters returned both pre- and post-upgrade writes. The same
package passed all six v0.3.9 rolling tests on encrypted APFS.
Older metadata peers can still reject unrelated background maintenance
requests during the mixed-version interval.

The transfer test uses a fresh encrypted QuePaxa cluster. Native backup
staging needs an encrypted volume. The portable path uses a rewrapped
AES-256-GCM archive and removes the writer key before restore. Both
paths check the destination after restarting all six processes. Keep
source stores and native backup copies in the retirement inventory.

On encrypted APFS, the macOS arm64 v0.3.9 CLI `391aeac0b123` and current
stripped Debug CLIs `e4f52355c285` and `1f140b0d533c` passed all four
transfer cases with each current reader. Native backups covered one shard and encrypted portable backups covered three.
Both formats recovered document and indexed relational tables, accepted
a new write and served retained and new rows after cold restart.

For a Raft destination, restore into a fresh cluster on protected
volumes. Provision the primary keyring before opening the destination.
For protected apply stores and live checkpoint transfer, also configure
the data keyring, snapshot keyring and common snapshot scope before
startup. Existing plaintext stores are never retagged as encrypted.
Preserve the quiesced source for rollback until all voters have passed
local reads and the destination indexes have recovered.

The released Raft transfer drill checks both key configurations. It
verifies distinct primary and change journal identities on every voter,
plus the root and per-group apply identities when configured. The
three-shard portable case checks 18 or 30 identities. The one-shard
native case checks 6 or 12. It tests a new full-text index on document
tables and the restored ordered index on relational tables, then kills
all six processes, remounts the encrypted volume and checks local reads.

Stripped Debug CLI `f091afbe0b6f` passed the six rolling upgrades and
all eight transfer combinations from v0.3.9. An earlier primary-only
relational portable run exceeded the 180-second job wait while one voter
was still advancing through restore phases. A rerun completed within
the same deadline. Stripped Debug CLI `1de398663fad` also passed all
eight transfers after a scheduler change that keeps restore work
runnable when index repair is paused or delegated. The longest case
took 139 seconds including setup and recovery.
Allow for variable repair time and require completion on every replica
before retiring the rollback copy.

From `zig/`, set `ANTFLY_RELEASED_RAFT_BIN` to the release executable
and `ANTFLY_BIN` to the current executable. Run on a host that supports
the disposable encrypted volume fixture.

```sh
ANTFLY_QUALIFY_ENCRYPTED_VOLUMES=1 ANTFLY_E2E_QUEPAXA=1 \
  e2e/antfly/.venv/bin/python -m pytest -v e2e/antfly/test_backup_restore.py \
  -k released_plaintext_raft
```

An index catalog binds the exact schema bytes originally stored.
The portable reader verifies that binding before normalizing the schema
for the current query planner. When reopening the same schema version,
the writer keeps the original binding if the authenticated schema
normalizes to the proposed schema. A changed schema cannot reuse it.

**Upgrades from released plaintext stores.** Quiesce the source and
retain a rollback copy before opening it with a new writer. For a v0.3.10
directory, use the read-only export below before any new writes. Mixing
old and current document revision records in one image prevents migration.
The importer preserves the old revision counters without inventing content
proofs. It checks the original schema digest before comparing the decoded
schema with the current SQL plan.

For a v0.3.10 Lite file (format 7), use that release’s embedded SDK and
native library to open the file and call `db.backup_to_file(path)` with a
fresh `.afb` path on an encrypted volume. This export contains plaintext.
Use a separate process with the current CLI to seal the embedded image.
Keep the exported file isolated from server manifest sidecars. Set
`SOURCE_SHA256` to the SHA-256 digest recorded at export. The optional
pin covers the AFB file alone and is checked during encryption.

```sh
antfly backup encrypt --input /secure/source.afb --out /secure/transfer.afe \
  --keyring /keys/transfer.json --cipher aes256-gcm --source-sha256 "$SOURCE_SHA256"
```

Use the current embedded SDK to stream the archive into a fresh owner.
For example, with independently provisioned transfer and destination keys,

```python
import antfly_embedded as af

with af.create("/secure/new.aflite", file_keyring="/keys/destination.json") as db:
    db.import_encrypted_file("/secure/transfer.afe", keyring="/keys/transfer.json")
```

Cold-open the destination with only its own keyring. Verify row contents,
constraints and index lookups before cutover. Retire the plaintext export
according to the volume retention policy. This route does not require
the current Lite reader to open a format 7 file.
On encrypted APFS, stripped ReleaseFast CLI `a9a34a00d841` and stripped
Debug SDK `fe49ab1d967c` passed 13 v0.3.10 upgrade cases. For a plaintext
directory and a released Lite export, the CLI rejected a truncated archive
without publishing a destination. Retrying a restore to an existing path
preserved the published store. After rewrapping only the root, recovery
required both recipients. Rewrapping the two named tables preserved the
store IDs and allowed cold document and SQL reads with only the replacement
keyring. These were offline cutovers.

All 14 upgrade cases passed with CLI `76acb4249e4e` and embedded library
`ac40831fa9ef`. The POSIX interruption case killed the restore process
while it waited for the destination key. The original v0.3.10 directory
remained readable and no destination was published. After removal of the
plaintext source, a retry from the unchanged sealed archive reclaimed the
abandoned staging directory. The recovered database reopened with only
the destination keyring.

All 16 cases passed with CLI `6c10741cfbd7` and SDK `ac40831fa9ef`.
The two additional cases take a backup after rewrapping the root and
document table while the relational table still uses the old key.
Either key alone failed to publish a backup. With both keys, the backup
restored under a new owner after removal of the live store and original
keys. The SDK verified the root, document and relational rows.
An older local SDK build, `7f96ae34c2d9`, failed SQL reads with
`RelationalIndexCatalogSchemaMismatch` on both the cutover and
mid-rotation paths. That build predates the fixes for comparing released
schema metadata and retaining the original schema digest on replay.
SDK `ac40831fa9ef` also read the original v0.3.10 plaintext directory
before migration. Verify the intended reader build before retirement.

All 20 offline v0.3.10 upgrade cases passed on encrypted APFS with
stripped Debug CLI `89e2df812d54` and SDK `ac40831fa9ef`. For directory
and v7 Lite export sources, the expanded cases rewrapped or rekeyed a
backup taken during partial live rotation. Rewrap preserved stream
identity and rekey replaced it. The original archive remained unchanged.
The old archive key failed without publishing a restore or leaving staging
files. Cold recovery with only the replacement copy and keys verified
documents, SQL rows and the released full-text index. Rolling cluster
upgrades require separate qualification.

Stripped Debug CLI `2f9261657806` and stripped ReleaseFast SDK
`f84b108cb214` passed all 24 offline cases on encrypted APFS. Four cases
rotate the encrypted Lite file after importing a v0.3.10 directory or
v7 export. Rewrap retained the file ID and rekey changed it. Both rejected
the original key and recovered with only the replacement key. Verification
covered cold document and SQL reads, unique constraint enforcement and
full-text search before and after a new insert.

A subsequent run with stripped Debug CLI `75c9944c34b5` and SDK
`df157cd7811b` passed 28 offline cases on encrypted APFS. Four additional
cases interrupt a writer during directory key rotation after importing
a released directory or Lite export. Recovery preserved committed writes
and unique index changes, discarded an uncommitted delete and rejected
stale or incorrect keys. These tests cover offline cutover only.

[Released writer and recovery cases](../py/packages/embedded/tests/test_released_plaintext_upgrade.py)

Keyring mounts for embedded databases and managed QuePaxa table directories require
the current index protection profile. Support for migrating intermediate
encrypted directory formats from PR builds is outside this release.

Embedded plaintext-to-encrypted migration has been tested with relational
equality and full-text lookup, unique constraint enforcement, sparse ranking,
and exact/HBC vector search after cold reopen. The tests inspect the new
directory for source row markers and use separate archive and destination
keys. A logical restore rebuilds relational secondary indexes before
publishing the destination. It discards relational index progress from
older archive writers because that progress describes entries in the source
store.

Quiesce writes to the source before taking the final migration archive.
Export an existing embedded directory through a read-only database handle.
For a source enrolled in the current format, append
`--source-keyring <owner-id> <keyring>`
using that source's original credentials. The export streams directly to
an AFE file and refuses to replace an existing archive. Restore it to a
fresh path with a separate directory keyring.

```sh
antfly storage export-encrypted-directory /secure/old-directory migration.afe \
  /keys/archive.json
antfly storage restore-encrypted-directory migration.afe /secure/new-directory \
  /keys/archive.json recovery /keys/directory.json --source-sha256 "$SOURCE_SHA256"
```

Set `SOURCE_SHA256` from the trusted recovery inventory for the selected
AFE file. The optional pin includes the key envelope. The reader checks
it while authenticating frames and discards the private generation on
mismatch. Supplying the authority and the digest enforces both checks.

The command writes an encrypted sibling generation, verifies the complete
archive, rebuilds its indexes and publishes the new path with no replacement.
On success it prints a JSON object with `format` and `path`. Use the directory
keyring and the same owner ID to cold-open the result before routing traffic.

The stripped macOS arm64 Debug CLI `d3207fca2848` passed pinned
directory cutovers from the released directory and v7 Lite export.
Ten partial-rotation cases covered original, rewrapped and rekeyed
archives, including backups after abrupt writer exit. With the old
live keys removed, the recovery command rejected the previous archive
digest even with the correct new key. Retrying with the verified digest
restored the released records and indexes. The managed directory drill
also verified the authority and digest together.

The stripped ReleaseFast package `ca976fa18c13` exported both plaintext
and enrolled sources on encrypted APFS under an AES-256-GCM write policy.
It rejected a mismatched source owner and preserved the existing archive
on a duplicate export. Both destinations returned the named table's row
after cold reopen with the source and archive keys removed.

[CLI export and recovery tests](../py/packages/embedded/tests/test_directory_sparse_encryption.py)

For policy-managed tables, create the archive with the SDK's
`backup_to_file` under the source authority and supply the destination
authority at restore.

```sh
antfly storage restore-encrypted-directory migration.afe /secure/new-directory \
  /keys/archive.json recovery /keys/directory.json \
  --source-sha256 "$SOURCE_SHA256" --protected-authority /keys/authority.json < /keys/authority-signing-secret
```

The JSON is the same authority configuration accepted by the embedded SDK,
including `database`, `issuer`, `auth_revision`, `catalog_epoch`,
`file_keyring` and `field_keyring`. Standard input supplies the raw signing
secret bytes. The restore checks the archived authority tag and epochs,
authenticates each protected table and verifies its field key before
publishing. Keep the historical table-file and field keys available for the
retained archive. Configure the authority when reopening the protected tables.

Register a retained mixed archive as `managed_afe`. Record the managed
table names in `tables` and the ordinary named tables in
`ordinary_tables`. The retirement audit recovers the exact table
inventory and reports dependencies on historical file and field keys.
`backup verify` reports the embedded payload format from authenticated
frames. A managed payload listed as a plain AFE copy blocks retirement
until the managed table inventory and authority are supplied. The S3
audit can select a historical authority profile per pinned version and
include its recovered table key IDs and file ciphers in the retirement
decision. The separate pinned-version recovery drill opens an encrypted
destination and reads protected document fields and relational columns under
externally issued proofs.
[Managed S3 recovery drill](../docs/reference/s3-storage.md#recovering-managed-rows-from-a-retained-s3-archive) · [Retirement audit runbook](../docs/reference/backup-preflight.md#check-a-retention-inventory-before-retiring-a-wrapping-key)

The physical backup qualification compared the installed full-text segment
with the captured ciphertext before opening the restored database. After the
source was deleted, the recovery owner served the original term using the
capture's wrapping key. The background merge qualification covered 2,048
indexed documents and verified queries after each cold reopen. In five
alternating macOS ARM64 Debug trials, 128 distinct full-text queries took
510 ms managed and 111 ms plain on the first pass. Repeating the same 128
queries took 187 ms managed and 86 ms plain. Writing and closing took 1.43 s
managed and 1.18 s plain. Each trial used a fresh directory, 32-row batches
and a seeded 512-byte value per document. The filesystem cache was warm and
other builds were active. Reproduce with `--rows 2048 --value-bytes 512
--lookups 64 --searches 128 --trials 5`. [Benchmark](../scripts/bench/directory_primary_encryption.py)

Stripped ReleaseFast library `f9304ebdfd11` ran four paired trials
on encrypted APFS on macOS arm64. Both modes used the same SDK and
filesystem. The managed mode also encrypted the database directory.
Each trial streamed 65,536 rows in 32-row batches. Each row had a
unique term and 512 deterministic random bytes encoded as hex. The
reader ran in a new process, checked the full index count and replay
position, then verified 256 point reads and two passes of 512 unique
term queries. Each query returned exactly the expected row ID.

| Median across trials | Volume only | Volume and directory |
| --- | ---: | ---: |
| Index creation, input generation, writes and close | 56.65 s | 86.48 s |
| Writer peak RSS | 234.4 MiB | 241.1 MiB |
| Directory size | 95.9 MiB | 96.2 MiB |
| Reader peak RSS | 71.3 MiB | 104.1 MiB |
| First search pass | 179.5 ms | 629.3 ms |
| Repeat search pass | 29.5 ms | 195.0 ms |
| First pass p99 per search | 2.08 ms | 5.31 ms |
| Repeat pass p99 per search | 0.10 ms | 0.49 ms |

The trials alternated order. Filesystem caches were warm. Peak RSS
includes Python and native allocations. Percentiles use nearest rank
within each pass, then the median across trials. Build times ranged
from 54.27 to 109.25 s for volume only and 59.19 to 99.79 s with
directory protection. The host was shared and segment counts varied.
The repeat search cost warrants profiling before setting performance
targets. To repeat, set `ANTFLY_LIBRARY` to the stripped ReleaseFast
library and `PYTHONPATH=py/packages/embedded/src` at the repository root.

```sh
python3 scripts/bench/directory_primary_encryption.py --isolate \
  --work-dir "$ENCRYPTED_VOLUME" --rows 65536 --value-bytes 512 \
  --lookups 256 --searches 512 --trials 4
```

### Full-text readback after directory key rotation

Add `--binary "$ANTFLY_BINARY"` to the isolated directory benchmark to
rewrap each managed directory after the reader exits. The benchmark
checks that only `directory.key` changed, removes the writer keyring
and spawns a new read-only process with only the recovery keyring.
It checks the document count, replay progress, repair state and active
segment count before repeating the same primary lookups and both
search passes. The JSON output reports these measurements separately
under the `recovery_` prefix.

For a single batch that must be searchable before closing the writer,
pass `"sync_level": "query"` to `batch_json`. For a stream of batches,
call `db.run_until_idle()` once after the final write. Both directory
benchmarks now drain pending work before closing an indexed writer.
The timings below predate this explicit wait.

Two alternating pairs on encrypted APFS used stripped ReleaseFast SDK
`ca60734ee436` and CLI `825e11933b23`, with `--isolate --rows 65536
--value-bytes 512 --lookups 512 --searches 1024 --trials 2`. Each cell
shows the two observations in run order. Build time includes generating
inputs, writing rows, indexing and closing the database.

| Measurement | Volume only | Managed before rotation | Managed after rotation |
| --- | ---: | ---: | ---: |
| Build time, s | 35.44 / 79.08 | 36.93 / 85.69 | No rebuild |
| Reader peak RSS, MiB | 72.8 / 73.0 | 122.7 / 123.3 | 123.0 / 123.2 |
| Active text segments | 10 / 10 | 8 / 7 | 8 / 7 |
| First 1,024 searches, ms | 404 / 418 | 1,305 / 1,352 | 629 / 649 |
| Repeat 1,024 searches, ms | 66 / 66 | 377 / 505 | 375 / 389 |

The rewrap commands took 36.15 and 38.50 ms, excluding both directory
hash scans. Those scans warm the filesystem cache before recovery.
The different first-pass times do not establish a speedup. Both runs
used a shared macOS arm64 host and locally generated wrapping keys.

A full-text query that returns a document first checks that its primary row
is visible, then loads the row for the response. On encrypted directory runs,
the first point read can now admit its authenticated block into the existing
bounded LSM cache. Transient reads bypass admission and a denied cache
reservation still permits the lookup. A paired benchmark reopened a single
4,096-document directory in a fresh process for each library. It verified
all 256 hits on each pass and checked the hashes of the segment, run and key
files afterward. With the full inference and storage archives linked, the
median first pass took 635 ms before the change and 521 ms after it. The
repeat pass took 491 ms and 377 ms respectively. The five macOS ARM64 Debug
trials alternated library order after warmup, with other builds on the host.
[Paired search benchmark](../scripts/bench/directory_search_encryption.py)

The Python SDK test uses a signed local AWS KMS endpoint to check the root
and named table use different encryption contexts. It denies the writer key
after mount, serves writes and reads, and exports a portable backup under an
independent archive key. A separate directory owner imports and reopens all
rows using a recovery keyring. Cold reopen makes one decrypt request for the
root and one for the named table. Production AWS account and IAM qualification
remain open. The rebuilt v14 macOS CLI and SDK passed the three
local KMS recovery cases together, including a cold retry after the original
wrapping key was removed.
[KMS recovery test](../py/packages/embedded/tests/test_kms_encryption.py)

A native same-owner checkpoint retains the wrapped key present when the
checkpoint was pinned. The version 5 primary inventory requires both the
sealed manifest and the key envelope. Native backup restore checks the length and
SHA-256 digest of the bytes written into staging against the artifact inventory
before publication. A same-owner physical restore needs the wrapping
key for that capture and its original trusted owner. Use a logical export and
import to give an independent database a fresh encryption identity. A split
caller supplies the new child's provider and distinct owner through
`DB.SplitOptions.destination_directory_key`.

To change the wrapping key for one live primary, stop its writer and run the
following command with that primary's physical directory and owner ID. Keep
both providers available until a new writer has reopened successfully. The
command takes the same writer lock as the engine and authenticates the live
mode marker before atomically replacing the envelope. Rotation leaves the
data key and every retained backup's key requirements intact.

```sh
antfly storage rewrap-directory-primary patients cluster-83 /keys/current.json /keys/next.json
```

If the command is interrupted, run it again with the same directory, owner and
recipient. When the verified envelope already uses the replacement keyring's
active key, the retry authenticates the live mode marker and syncs its directory.
This takes one unwrap by the replacement provider and preserves the envelope
bytes. If publication did not complete, the source key is still required.

Named table primaries have separate envelopes. For each stopped named
primary, supply the root owner and the stable numeric table ID from the
trusted catalog. A rename leaves that ID unchanged. For table 2, run

```sh
antfly storage rewrap-directory-primary patients/embedded/tables/2 cluster-83 /keys/current.json /keys/next.json --table-id 2
antfly storage verify-directory-key patients/embedded/tables/2/directory.key cluster-83 /keys/next.json --table-id 2
```

Keep both recipients available during a partial rollout. A root envelope
check alone cannot establish that all named tables can reopen. Verify the
store IDs against the original inventory and cold-open every table using
only the replacement keyring. Account separately for retained checkpoints
and backups before retiring the old key. A mounted native writer can also call
`Backend.rewrapDirectoryKey` directly. Enrollment of an existing plaintext
primary requires migration. Continue to use encrypted volumes for secondary
indexes, generated files and every deployment that writes plaintext logs,
Raft records or scratch.

Lake checkpoint publishers carry the wrapped key with the manifest and runs.
Production Raft groups using NRSP1–3 reject a managed capture before sending
bytes. The NRSP4 codec reserves protocol 79 for transferring a bounded wrapped
key with each current or frozen primary cut. Each recipient needs a trusted
source owner and provider to authenticate the envelope and sealed manifest.
The native transfer can then authenticate each run page and write it under a
fresh destination data key and store ID, preserving the original run contents
and manifest ordering. A caller must bind the cut to its expected group,
namespace, range and applied position before installing it.

The macOS and Linux ARM64 tests transferred both cuts to independent
recipient keys, reopened their rows and rejected the source credentials.
A native database test also preserved pending intents, ordered-apply
receipts, opaque namespace bytes and a deleted row's version. Cancellation,
corrupt run pages and a competing destination creator left the existing
destination intact or the new path absent. The outer snapshot still reveals
frame lengths, run IDs, group and namespace IDs, and optional origin and
frozen-cut metadata. [Raft transfer](pkg/antfly/src/raft/storage/native_snapshot.zig)
· [Native checkpoint transfer](pkg/antfly-embedded/src/storage/db/managed_primary_transfer.zig)

With trusted sender and recipient key contexts, the native follower receiver
can stage the current primary and its relational frozen base in one private
generation. It checks namespace, range, applied position and frozen binding
before publication. The macOS and Linux ARM64 fixtures reopened the published follower
under its own credentials, advanced its ordered write receipt and verified the
frozen base still served the original value. The receiver takes a whole Raft
payload in memory. Derived stores it rebuilds have separate storage policies.
[Receiver](pkg/antfly/src/raft/storage/native_snapshot_receiver.zig)

The native data Raft apply store can also mount under trusted local keys.
It derives separate owners for the store sentinel and each group. New
controlled replicas keep their sentinel, projection, and snapshot spool in
the local range directory. First boot seals the encrypted WAL and apply
owners in a private sibling directory, then publishes both with one
nonreplacing rename. A retry holds the same initialization lock while it
clears any abandoned sibling. A storage node can host managed ranges with
different keys alongside its ordinary apply store. An existing controlled
replica can still open its original node-wide layout when all three
envelopes are present. A logical snapshot install stages a fresh encrypted
candidate. A group can continue
serving after its keyring goes offline and needs the keyring on cold reopen.
The basic managed apply regression passed on macOS and Linux ARM64, and all
31 macOS apply-store cases passed. [Raft apply store](pkg/antfly/src/data/storage/raft_apply_store.zig)

A controlled replica reserves `snapshot-spool/group-<group>-<nonce>.sealed-partial`
for unpublished encrypted snapshot output. On writable reopen it checks
the whole spool before removing abandoned files. Every entry must be a
regular file with the local group and a canonical positive decimal nonce.
An unknown file, directory, symlink or other group's output blocks startup
and leaves the spool intact. Published snapshots have a separate location
and remain part of the retention inventory.

With a trusted transfer key, a managed sender encrypts the projection and
native checkpoint directly into its spool. The recipient checks the expected
group and applied index. For a retained transfer it also checks the committed
term and reference, digest of the encrypted payload and manifest, and the
native checkpoint footer before installing. A macOS ARM64 test published a
real NRSP4 checkpoint, retained it, reopened the encrypted file and verified
it under an independent recipient configuration. The current receive interface
holds the decoded payload in memory up to its 1 GiB limit.

The v2 live upload authenticates both enrolled store roots and challenges the
recipient to decrypt a nonce with the group’s transfer key. The signed grant
binds the encrypted manifest generation, the stable voter set and current
leader term. The donor countersigns the upload authorization with ML-DSA-87
under a purpose distinct from a bootstrap read. The receiver rechecks the
hybrid grant at upload start and commit.
A macOS ARM64 loopback test used the real Raft HTTP listener, the linked
metadata owner and two file-backed Raft apply stores. Registering a physical
store root alone failed. Both roots signed enrollment requests that went
through metadata preflight and apply. The reopened metadata store supplied
the enrollment checks for the transfer. An older peer, an
incorrect transfer key, a replaced root, revocation before commit and unsigned
or forged requests all failed before installation. The matching receiver
installed the encrypted projection once. A cold reopen recovered the committed
row under the recipient’s independent local key.
Production resolves enrollment and placement through metadata.

For a recovering voter, the catalog's v2 bootstrap locator pins the SHA-256
generation of the donor manifest. Both enrolled stores sign the read grant
after a transfer-key challenge. The donor verifies the grant before metadata
or chunk reads. On a cache miss it pins its published encrypted WAL inode,
checks the portable payload against the requested generation and streams it
into the bounded artifact store with a 64 KiB buffer. The reader verifies the
ciphertext digest and rechecks enrollment before installation. A two-listener
macOS ARM64 test rejected a wrong key and a revocation before install, retried
the retained artifact and cold-opened the recovered row under the follower key.
The donor derived the locator generation by streaming its authenticated
checkpoint. The test wrote both voter assignments and the recipient's locator
through the metadata owner's placement compare-and-set and reopened the owner
before downloading. It supplied the live Raft status and donor WAL handle.
Live uploads and bootstrap downloads compare the checkpoint's voter set with
the signed grant. A checkpoint from an earlier membership cannot seed the
recovering voter. Clearing the durable locator also revokes the retained
artifact for that voter after a metadata restart.

A fresh recipient can authenticate the pinned donor term before it has a
local protocol marker. This requires an empty encrypted consensus WAL, an empty projection,
matching voter assignments and a countersignature from the current enrolled
leader with a durable v79 marker. The listener checks the table policy even
before the managed WAL opens. Loopback qualification rejected an old donor,
a changed leadership term, a changed assignment and a nonempty recipient.
Before creating local replica files, the host checks the pinned generation,
donor, term and v2 fetch URI and requires an encrypted WAL provider. Tests
with both a plaintext WAL and the file-image provider confirmed that rejected
placements created no group directory or local catalog entry.

A separate three-voter macOS ARM64 test used the Raft scheduler and HTTP
listeners with independent local keys for each voter's consensus WAL and
data projection. Two voters committed a row while the third was offline.
The returning voter caught up from the replicated log. Cold opens recovered
the row and the durable commit and applied positions on all three voters.
A scan of their consensus and projection files found no plaintext row marker.
The test supplied replica placement and keyrings. The recovery suite runs
with `zig build antfly-managed-raft-recovery-test` from `zig/`. Automatic
donor selection, adding a new voting ID, and apply-store provisioning for
that pinned bootstrap workflow still need qualification. The separate
six-process test qualifies operator proof activation and cold recovery for
an existing fixed voter set.

During reconciliation the recipient downloads the encrypted checkpoint before
publishing its Raft group. The process reserves the snapshot's bytes against
its shared admission limit. After the local catalog write it checks the
two-party read grant again, then installs through Raft under the owner lock.
Clearing the locator discards the staged bytes. If the process stops after
writing the local replica catalog, its next start leaves the pending voter
offline until metadata enrollment is available and reconciliation retries.
A cold voter can reuse an installed image with the donor offline when its
encrypted WAL, Raft term, voter set and authenticated payload reproduce the
pinned generation. A nonempty log suffix alone cannot authorize that restart. Cold
validation computes the transfer digest in the same bounded pass as WAL
authentication.
If compaction replaces the pinned image, the controller must clear or refresh
the old locator before a cold restart.

Registered data processes check the group’s WAL configuration or ask the
metadata service for that group’s snapshot format. After a linearizable read
barrier, the metadata owner looks up the range and its table in one storage
transaction. The reply identifies the metadata incarnation, group and
table. An unassigned group or unreadable record blocks the transfer.
Earlier metadata packages use the full linearizable catalog read during
an upgrade. A node without local transfer credentials still enforces the
format. Signed managed grants also verify the full placement and enrollment
before the transport can send or serve the checkpoint.

In a macOS ARM64 Debug process test, the authenticated reply for the same
group occupied 181 bytes with one table and with 16 tables. The full
linearizable snapshot grew from 15,407 to 69,650 bytes. Five warm loopback
requests had median response times of 2.85 and 3.33 ms for the group read,
and 4.02 and 9.39 ms for the full read, respectively.

A preserved pre-encryption macOS ARM64 package advertised data protocol 78
and snapshot protocol 2. Its data listener returned HTTP 404 to a signed
upload offer and a signed bootstrap-read offer. The current peers stopped
before requesting a manifest or sending a chunk. A separate test restarted
ordinary metadata and data processes at each stage of an upgrade and rollback.
Both mixed-version combinations read all previous documents and committed
a new one on the same replica roots. At each stage a native test projection
also published and fetched an ordinary v2 bootstrap artifact for that
table’s group through the data listener. The test follower installed the
checkpoint and recovered its row on a cold open.

The old data process opened a plaintext consensus WAL. With an encrypted WAL
and its key offline, startup stopped before the listener opened. Every file
under the replica directory retained its original content. The current owner
then reopened the WAL with its key and verified the applied index and
committed entry. These checks cover the local WAL and the pre-activation
ordinary table. A fleet-wide managed rollout still requires recovery through
the public table and routing paths. To repeat the package checks, set
`ANTFLY_PRE_MANAGED_RAFT_BIN` to a compatible pre-encryption binary and
`ANTFLY_BIN` to the current binary, then run
`pytest e2e/antfly/test_managed_raft_upgrade.py` from `zig/`.
[Previous-package regression](e2e/antfly/test_managed_raft_upgrade.py) · [Peer negotiation](pkg/antfly/src/raft/transport/managed_snapshot_peer.zig) ·
[Managed apply snapshots](pkg/antfly/src/data/storage/managed_apply_snapshot.zig)

The catalog retains a nonsecret 128-bit `storage.primary_key_policy_id`
rendered as 32 lowercase hex digits. A node can resolve the ID to a keyring
in its configured `storage.local.primary_keyring_dir`. The resolver binds
its owner to the verified metadata incarnation, physical root incarnation,
group and storage role. Directory primaries also bind table, shard and range.
Consensus WAL owners bind the logical Raft node. Private credentials stay
on each node. [Policy resolver](pkg/antfly-embedded/src/common/primary_key_policy.zig)

The native and compiled WAL interfaces accept that resolved owner and
keyring. A managed consensus log writes applied and completed positions into
its authenticated WAL. Recovery verifies checkpoint and delta state before
reporting progress. The managed regression passed on macOS and Linux ARM64.
The compiled provider rejected missing and incorrect credentials on reopen.
[Consensus recovery](pkg/antfly/src/raft/storage/wal_replica_state.zig)

A managed consensus store writes external snapshots using a fresh file key per
snapshot. The node authenticates its replica owner, Raft index and term before
opening the manifest, digests and payload. Retained copies keep the ciphertext
and require the historical wrapping key on reopen. The 53 macOS ARM64 tests
covered retained reads, restart, asynchronous supersession, header and body
corruption, wrong credentials and refusal to adopt plaintext.
[External snapshot storage](pkg/antfly/src/raft/storage/snapshot_payload_store.zig)

For schema validation, an enrolled data node can retain an encrypted snapshot
and sign its source evidence. The node resolves the table policy locally and
the transfer key through `storage.local.snapshot_keyring_dir`. The ASPO4 outbox
requires Ed25519 and ML-DSA-87 signatures over the same framed payload.
Before parsing or decrypting a record, the reader checks the supplied
ML-DSA verifier against the physical root’s existing key checkpoint.
A missing checkpoint stops recovery. The outbox never creates a new
signing key. The managed grant variant encrypts the evidence, the exact
metadata command and the body-bound grant under the node's primary keyring. A retry after an uncertain submission
reads the exact receipt. The pin survives Raft compaction and group removal.

The stripped Debug schema-validation recovery suite passed all 14 cases
on macOS ARM64. The ASPO4 checks cover a truncated signature trailer,
modified payloads and signatures, a missing key and a different key under
the same root. The outbox signature protects local recovery state. It
does not change the admission policy for the enclosed network receipts.

In the macOS ARM64 worker test, the configured metadata client submitted the
signed source grant through an in-process transport to a file-backed metadata
ledger. After a lost reply, a fresh handle verified the committed grant.
Both owners then acknowledged cancellation, and the worker retired the pinned
ciphertext with the Raft group offline. The test passed with physical and
separately compiled storage owners. Public managed-table creation and ordinary
distributed admission remain gated. Production groups advertise protocol 78.
The enrolled live snapshot protocol requires an activated group at protocol 79.
[Source outbox](pkg/antfly/src/metadata/schema_validation/source_outbox.zig)

A dedicated local voter can run the Raft scheduler with a managed consensus WAL
and apply projection. Its programmatic bootstrap verifies the catalog authority,
registered physical root, node, table, shard and range. Only planned or
bootstrapping placements can start this host. It accepts Raft no-ops and
projection key/value updates. Public table creation, client routing, peer
ingress, membership changes and snapshot transfer remain gated. On macOS ARM64,
both the native and separate C storage owners elected a leader, committed a
projection write, reopened the durable stores and replayed a committed entry
left above the applied watermark. These tests recreated the host in one process.
The ordinary placement planner and public routing generation rejected the
managed table. [Controlled replica](pkg/antfly/src/data/managed_replica.zig)

Managed SDK mounts reuse authenticated, decoded blocks within each physical
primary. The cache retains up to 2 MiB of payload across 64 entries and admits
individual blocks up to 256 KiB. The final reader wipes a protected cached block
when it releases its last reference. A cache miss authenticates every encrypted
page it reads. The filesystem cache holds ciphertext.

The Python SDK benchmark created a fresh directory per trial, wrote documents
in 32-row batches, closed the writer, reopened the database read-only and
verified each sampled value. Each value contained 512 seeded random bytes
encoded as hex. The first pass starts with an empty application cache and a
warm filesystem cache. Repeated passes read the same keys on that mount.
The macOS ARM64 Debug results below are medians in milliseconds per pass.
Other builds ran on the host during measurement.

| Rows / sampled keys | Mode | First pass before | First pass after | Repeated before | Repeated after |
| --- | --- | ---: | ---: | ---: | ---: |
| 512 / 128 | Plain | 12.28 | 16.01 | 12.68 | 11.18 |
| 512 / 128 | Managed | 105.55 | 38.55 | 101.31 | 2.17 |
| 8,192 / 512 | Plain | 147.42 | 127.59 | 75.03 | 48.84 |
| 8,192 / 512 | Managed | 675.22 | 563.12 | 519.87 | 281.95 |

The smaller workload used six alternating trials per mode with four repeated
passes. It occupied 687,922 bytes plain and 691,443 bytes managed after writer
close. The larger workload used four trials per mode with two repeated passes
and occupied about 11 MB per directory. Its sampled reads continued to incur
cache misses. Run from the repository root with Python 3.11 or newer and set
`ANTFLY_LIBRARY` to the built library. [Benchmark](../scripts/bench/directory_primary_encryption.py)

```sh
PYTHONPATH=py/packages/embedded/src python3 scripts/bench/directory_primary_encryption.py \
  --rows 512 --lookups 128 --trials 6 --repeat-reads 4
```

Add `--binary zig/zig-out/bin/antfly` to time a stopped rotation, compare
SHA-256 digests of every database file and verify the sampled values using
only the recovery keyring. An additional macOS ARM64 run timed five root
rotations each on 32-row and 2,048-row stores with a named table. Median
times including process startup were 147 ms and 155 ms. Each store had 59
files. After rotating the root and named table, only their two
`directory.key` files had changed. Both stores rejected the retired key
and reopened with the recovery key. The signed local KMS fixture observed
one decrypt under the old wrapping key, one encrypt under the new key and
one decrypt to verify the new envelope.

### Directory WAL protection

A directory LSM owner can pass a `WalProtection` to its open options. The
owner derives a WAL subkey from its table data key and a stable 128-bit store
ID. It must use a distinct ID for each physical store, retain that ID through
reopen and keep the key object alive until the backend closes. The WAL writer
uses the resident subkey for each batch. Key-provider work belongs at open
and rotation.

Protected state and changefeed records use AES-256-GCM. Each append
uses fresh randomness, including a retry at a previously used offset. The
authenticated header binds the store, stream, segment, offset and record type.
Recovery authenticates the length and sequence before using either and checks
the body in place before applying a mutation or invoking a changefeed consumer.
A complete damaged record stops recovery. A torn final record can be removed
from the active segment without rewriting the surviving records in plaintext.

The root retains a key verifier across checkpoints and WAL resets. Its current
segment index also binds the key and uses a distinct on-disk size that earlier
readers reject. The compatibility checks also preserve incomplete records once
their six-byte version prefix or eight-byte header declaration identifies an
incompatible format. A writer refuses to enable this format over an existing legacy
WAL. Existing deployments need a coordinated migration and a compatible reader
fleet. Key selection is currently available through the embedded LSM options.
Provisioning distinct store identities for splits, restores and distributed
replicas remains part of table policy work. WAL-only stores still need encrypted
volumes for sorted runs. WAL-only mode also relies on the volume for live manifest metadata. Both
modes still require volume protection for Raft, secondary artifacts and scratch. [Directory WAL](pkg/antfly-embedded/src/storage/lsm_backend/wal.zig)
· [Record format](pkg/antfly-embedded/src/storage/lsm_backend/wal_cipher.zig)

The database regression writes the same sensitive field to a document table
and a relational table through the batch API. It checks the primary WAL for
the row key and value, closes the database, verifies that an unkeyed reopen
fails and reads the original value with the table key. The native backend
test also abandons a writer immediately after commit and verifies its next
open recovers that commit. [Database regression](pkg/antfly-embedded/src/storage/db/db.zig)
· [Backend regression](pkg/antfly-embedded/src/storage/lsm_backend.zig)

Recovery and retention authenticate every primary WAL checkpoint in a
protected store, including the initial checkpoint covering zero segments.
Released plaintext stores continue to use unsigned checkpoints.

A protected directory's standalone native checkpoint seals its manifest
under a distinct key derived from the WAL scope. Managed checkpoints use
AES-256-GCM in version 6. The manifest
covers the exported run list and its key bounds. Each capture uses fresh
randomness. Copying the checkpoint or sealing it with hard links retains the
same manifest bytes. Opening the cut requires the original table key and store ID.
A read-only open authenticates the manifest and checks that the cut has no
mutable log. The first writable open authenticates the manifest before it
creates the restored WAL's key verifier and segment index. The native backup
inventory declares primary artifact version 1 for ordinary checkpoints and
version 2 for WAL-only stores. Restore checks the declared version
against the installed manifest header before opening the primary.
[Native backup inventory](pkg/antfly-embedded/src/storage/db/native_backup.zig)

For a replacement of the same store, the checkpoint carries its existing WAL
scope. For a WAL-only fork, the owner can call
`NativeCheckpoint.rebindRestoredWal` on the pin before transport, supplying
both source and destination scopes. It authenticates the original manifest
and seals it for the new writer. Protected runs require their original
store and run keys. Rebinding returns `LsmRunRekeyRequired`.
Forking these checkpoints requires a run rewrite. Files outside the protected
primary still require encrypted storage. The catalog must provision a new scope
for each independently writable replica. An authenticated complete older cut
can still be replayed without an independently trusted generation record.
[Checkpoint format](pkg/antfly-embedded/src/storage/lsm_backend/wal_checkpoint.zig)

On macOS arm64 the database regression captured and restored a document
table and a relational table with the native staged restore API. The
unkeyed attempt failed before publication. The source-pin regression
reopened a sealed relational cut after a simulated crash and verified the
portable copy. Native backend tests additionally exercised hard links,
copied files, a separately keyed fork, and recovery of the fork's first
committed WAL write. [Database restore test](pkg/antfly-embedded/src/storage/db/db.zig)
· [Source-pin test](pkg/antfly-embedded/src/storage/db/source_pin.zig)

The protected changefeed publishes its segment number, next sequence and
committed byte offset together in an authenticated replay index. Readers
consume only the published extent. On retry the writer discards any bytes
beyond that extent and reuses the unpublished position with a fresh nonce.
A short committed segment is a recovery error.

On macOS arm64, six paired ReleaseFast trials alternated which format ran
first. Each run overwrote 1,024 hot keys eight times using 4 KiB values, 64 writes per batch and a sync on each
commit. Both formats appended 128 WAL records. The legacy format wrote
33,819,136 bytes and the protected format wrote 33,826,816 bytes, an increase
of 60 bytes per batch. Median throughput for the overwrite phase was 79,744
rows/s with the legacy WAL and 55,834 rows/s with protection. Median time in
WAL append increased from 41.2 ms to 83.8 ms per trial. This comparison
measures one local writer on the native filesystem.

From `zig/`, build with
`zig build lsm-write-bench -Doptimize=ReleaseFast -Dstrip=true`.
Run the following command with and without `--wal-protected` and compare
the `overwrite_hotset` result. The `native_direct` mode uses the production
filesystem append and sync operations.

```sh
./zig-out/bin/lsm_write_bench --storage native_direct --mode default \
  --workload-set hot_overwrite --samples 1 --keys 2048 --hot-keys 1024 \
  --overwrite-rounds 8 --value-size 4096 --value-pattern keyed --batch-size 64 \
  --flush-threshold 100000 --wal-sync-on-commit --wal-protected
```

### Immutable directory run files

An embedded caller selects `WalProtection.initForDirectory(io, table_key,
store_id)` for a new native directory primary and passes it through the LSM
`wal_protection` option for its lifetime. This requires a filesystem provider
that can pin a fresh immutable mapping. The store derives separate keys for
WAL and immutable runs. Its authenticated mode marker and WAL index fence
writers opened with a missing key or a weaker mode. Enrollment refuses an
existing unprotected run directory or live manifest. Existing stores require
a verified migration. `initForStore` continues to open the WAL-only format.

Normal flushes, sorted ingestion and compaction stream directly into protected
files, including intermediate merge outputs. Each merge cursor pins its
ciphertext generation, authenticates the index and decrypts the windows it
uses. Point and batch reads use the same logical table layout. Cache identity
includes the protection scope. A split reads under the parent's key and
streams right-side records under a distinct child store identity, retaining
the newest value and any deletion marker. Embedded callers supply the child
scope in `DB.splitWithOptions` through `destination_protection` and use it
to reopen the child. A same-store native checkpoint copies or hard-links ciphertext
runs and seals the exported manifest.

The native database opener can admit a catalog key policy when its caller
supplies the authenticated replica binding and a matching directory key.
The binding identifies the metadata incarnation, physical replica root,
Raft group, table, shard and range. The opener checks the owner identity
and the directory envelope's index format before using that store. It
installs the policy marker on a new empty primary and requires the same
policy on reopen. Existing populated roots need an explicit migration.

A controlled pre-serving replica preparation validates the complete
assigned voter roster against a current catalog cut. Each assigned
store resolves its own mounted key and prepares the encrypted native
primary, consensus WAL and apply store in one staging directory. It
cold-opens the staged primary to verify the scope, range and schema.
It publishes the directory only after the three stores are durable.
Reopen requires the same policy, primary range and schema. A missing
key envelope leaves the replica unavailable. The preparation path
can sign a readiness receipt with the store root's Ed25519 and
ML-DSA-87 keys. Verification requires both enrolled signatures from every
assigned voter over the same policy, range, schema and placement versions.
Changing any assignment invalidates the old set of receipts.
Metadata decoder 306 can commit the verified plan through Raft. At
application it reads the current range, table, voter assignments and
enrollments from the same transaction. A stale or incomplete submission
leaves the recorded readiness unchanged. Metadata snapshots retain the
verified plan digest. After restart, the coordinator can read readiness
by table ID without retransmitting receipts. Metadata checks the table's
durable range membership and reports which ranges still need valid
receipts. The table plan digest is available only when every current
range has a matching admission. The metadata coordinator can request
preparation from each assigned data store over the authenticated
internal service route. Each recipient checks the requested plan against
its own linearizable catalog read before touching storage. The coordinator
commits one complete range at a time and skips ranges whose admission is
still current on retry.

Metadata decoder 307 can reserve the initial table identity, range groups,
and enrolled voter rosters in private Raft records. Ordinary catalog and
placement readers cannot see these records. The coordinator and each
recipient can read a bounded preparation cut for the requested group.
Snapshot recovery verifies that the table name, all range claims and the
reserved voter rosters agree with the committed reservation digest.
An authenticated internal catalog operation with setting authority
normalizes a CREATE definition, selects enrolled data roots using the
placement planner, and advances preparation. A retry of the same
definition resumes the durable voter roster. If too few eligible stores
have both verifier keys, the coordinator leaves the name unreserved.
A node-local writer can reopen the prepared primary with the exact
namespace, schema and range for ordered Raft apply. It requires the
durable Raft authority and existing encrypted envelopes for both
the primary and its change journal. The journal has its own directory
key and wrapping scope. A separate authenticated writer cut includes the
verified range plan when the current assignment still matches it. The preparation
response keeps its existing wire shape during upgrades. A controlled
Raft host consumes the writer cut, reopens the prepared writer, and uses the
committed voter roster. The private peer mount registers with the
authenticated Raft router. Its signed channel binds the admitted plan,
group and enrolled store roots, and takes peer addresses from that same
metadata cut. The Raft TLS policy still controls the connection's key
exchange and server authentication. Ordered apply makes primary writes
durable before advancing the apply projection. The projection records
entry digests and the encrypted Raft WAL retains the payloads. At startup
and after preparation, a registered WAL data server discovers its prepared
directories and checks the writer cut against its independently pinned
metadata identity before mounting. Pending ranges stay eligible for retry.
Mounted ranges advance through the private Raft progress lane. Before
publication, the coordinator can challenge the admitted voters to attest
the same leader, term, and index. Each voter checks that the current-term
entry has been durably applied and signs the challenge and plan with its
enrolled Ed25519 and ML-DSA-87 keys. Metadata Raft rechecks every signature
and retains a 120-byte record per range with its admitted plan, enrolled
verifier set, and durable Raft position. The private coordinator retries
pending ranges. Table-wide readiness requires a current record for every
range and survives metadata snapshot recovery. A private metadata Raft
command rechecks that readiness and publishes a single marker for the
table's initial routes. Authenticated point-route lookup then selects
the admitted range by key and returns its plan and voters. The
certified leader is a routing hint. The authenticated data service
rechecks the publication and range binding, then waits for a live Raft
ReadIndex and the mounted writer's apply completion before reading a
document and its version. Public document lookup in the default database
and namespace uses these published routes for native tables. It checks
table permissions and caller row filters, retries admitted voters when
a leader hint is stale, and returns the usual document and version header.
Derived fields and catalog row policies need separate serving support.
The private write endpoint supports unconditional document puts and
deletes within one published range. It checks route, range bounds, and
schema before proposing. A successful response confirms the exact
term, index, and payload digest after durable apply. Errors after
proposal without that confirmation report an unknown outcome.
Public document batches in the default database and namespace use the
published write route for unconditional puts and deletes in one range.
The gateway requires table write permission and refuses writes when a
caller row filter or catalog row policy applies. It tries another admitted
voter only after the transport confirms the request was unsent or the
peer confirms it was never proposed. A lost or invalid receipt is an
unknown outcome and returns HTTP 409 for reconciliation.

The packaged API and data owners compile separately. Their Zig error
numbers can differ. [RequestPort](lib/runtime/src/runtime_callback_abi.zig)
translates callback results through the shared status ABI for native
point operations, backup capture, preparation, retirement and managed
replica setup. The callback runs in the owner that registered it. A
follower that rejects a write before proposal returns HTTP 503 with
`X-Antfly-Raft-Mutation-Outcome: not-proposed-v1`. An unclassified callback
failure leaves the outcome unknown. Never replay a write on the strength
of HTTP 503 alone.

The [leader replacement test](e2e/antfly/test_managed_enrollment.py)
stops the certified leader, waits for a quorum read, then restarts that
voter. It verifies the follower's refusal and checks a single public
batch after a second cold restart. Run this test with the packaged binary.
A test linking both owners in one Zig unit can miss a callback that passes
raw error numbers. The [CI check](../scripts/test_storage_callback_abi.py)
also checks the registered storage callbacks for direct calls that skip
translation.

On macOS arm64 the leader replacement test reproduced HTTP 500 from
the rejoined follower with stripped Debug CLI `fe7d33b1ec79`. With
`6a465ad1fa81` the same follower returned `NotLeader` with the
not-proposed outcome. The subsequent public write survived cold restart.
Both signed backup coordinator cases, both native lifecycle cases and
offline signature verification passed with this binary. The metadata
case also wrote a new source revision after the writer-policy restart
and confirmed that the live table and both backup revisions remained
distinct after recovery. These checks used disposable loopback clusters.

Public CREATE in `default.public` accepts an operator-configured
`storage.primary_key_policy_id` for a local document table with empty or
omitted indexes. The gateway authorizes table administration before
requesting a reservation. Metadata protocol floor 294 fences the logical
name against ordinary catalog bindings, including those with generated
physical names, across reservation and publication. The response reports
success after the mount plan is verified and the matching publication is
confirmed. An unconfirmed response can be retried with the same name and
definition. A conflicting definition is rejected. The initial owner
supports local document schemas without TTL or SQL declarations. Public
list and status in the default namespace return published tables, their
schemas, initial ranges and key-policy IDs under the usual read permissions.
Native runtime storage counters are omitted. A local name index is rebuilt
from publication records after snapshot install or upgrade. Pagination
fences publication changes alongside ordinary catalog membership.
A native range can commit a retirement fence in its encrypted Raft log.
The first fence binds the range plan and retirement intent to a durable
apply position. Earlier writes finish before the position is acknowledged.
Later proposals already in the log record rejected outcomes without
changing rows. Cold reopen verifies the fence against the retained WAL
and encrypted apply projection. Metadata protocol floor 295 can commit
an exact retirement intent and withdraw the table's point routes in the
same mutation. Its private range lookup derives the fence intent from the
original publication and metadata incarnation. The reservation and writer
cut stay available for restart and retirement recovery. Snapshot install
checks that the intent still matches the original publication. The private
support probe challenges every admitted voter. Each voter signs the same
nonce, retirement intent and observed Raft position with its enrolled
Ed25519 and ML-DSA-87 keys. Metadata verifies both signatures for every
voter against the current plan and the durable intent. The private
coordinator sends the proof to the observed leader. The leader verifies
it with metadata and checks the live term and roster under the same lock
it uses to submit the fence. An accepted proposal can be retried for its
durable range receipt. The coordinator then challenges every admitted
voter to confirm the exact fence term and index in its durable WAL and
encrypted apply projection. Metadata protocol floor 296 verifies both
signatures on every receipt against the current enrollment in metadata
Raft apply. It records the resulting fence against the exact retirement
intent and admitted range plan. Snapshots preserve that record, so retries
can recover it without contacting data voters. The private table
coordinator withdraws the exact publication and advances its remaining
ranges. A fresh metadata read reports the ranges still pending, or an
empty list once every range has a durable fence. A private drain request
requires metadata protocol floor 297, checks that whole-table cut and
closes only the ranges assigned to the requested physical store root. Removal stops admission and waits for
in-flight owner borrowers. Metadata stops supplying mount and preparation
cuts once a range has a durable fence record, so startup cannot remount
its retained files. The private table coordinator sends one request per
physical store root. A store signs the exact fence records it drained
and the request challenge with Ed25519 and ML-DSA-87. Metadata verifies
both signatures against the current enrollment during metadata Raft apply
at protocol floor 298. It records the store root and its exact coverage
in a compact entry that survives snapshots. Retries send requests only
to stores without a committed acknowledgement. At metadata protocol floor
299, a private release command checks every committed acknowledgement
before removing the exact table name from the catalog. The original
publication and range claims stay available for cleanup. Recreating the
name uses a new table identity and generation, and an old release retry
cannot remove the new reservation. Public DELETE in the default database
and public namespace captures the exact publication, then advances the
fences, store drains, and name release under one deadline. It returns
204 after the release is observable and reports an unconfirmed outcome
when the sequence has not been confirmed. The background store sweep
reclaims each released range on its original enrolled root. Before
moving the node directory, it checks the exact retirement fence against
the authenticated local Raft WAL and apply projection. The sweep syncs
the rename before unlinking the files and resumes interrupted deletion
after restart. Reclamation can remain pending when metadata, the
original root, or the historical keys are unavailable. Backups follow
their repository retention policy.

A packaged macOS debug build at `b3e438976e` exercised this path with
three metadata voters and three data voters. The test wrote a document,
cold-restarted the data voters, and checked the committed value and the
replica files. It stopped a voter during DELETE, confirmed the outstanding
voter held up release, then restarted it and waited for reclamation.
It recreated the name with a different table and range identity and
replayed the original retirement request against the old identity.
The original directories disappeared and the successor still served its
new value. The first run timed out on the cold read. Five subsequent
runs passed with the same server binary.
[Packaged lifecycle test](e2e/antfly/test_managed_enrollment.py)

The native storage owner can export one shard directly to an authenticated
AFE file under a supplied wrapping keyring. The data server resolves the
exact table publication and group from a linearizable metadata read.
The local data leader waits for a quorum-confirmed, durable applied
prefix and pins its last document receipt under the Raft progress lock.
The storage owner checks the shard namespace and receipt on the pinned
transaction. The portable inventory and payload both use that view
while new writes can continue. The scan bypasses retained block-cache
admission and the writer publishes the completed file atomically. The
metadata owner supplies the full range inventory from one catalog read.
Each shard receipt binds the range plan and backup attempt to the
durable cut and the size and SHA-256 of the published ciphertext.
Coverage requires a matching receipt for each range. The public backup
coordinator can use the authenticated internal shard transfer with a
fresh range binding. Configure participating data processes with
`--native-backup-keyring <absolute-path>`. Each data process stages
only the ciphertext under its replica root, streams it with the receipt,
and removes the staging files when the request finishes. The receiver
checks the binding, size, and SHA-256 before returning the receipt.
The public table backup route uses the authorized `backup.write`
connection to store encrypted shards and an encrypted catalog in the
content-addressed repository. Use portable format for this table type.
Configure metadata processes that serve backup requests with
`--native-backup-keyring <absolute-path>` for their catalog wrapping
key. A data process that serves the public request uses its configured
backup keyring for the catalog as well. The coordinator checks the
catalog plan again before publishing a
create-only backup reference.
The packaged six-process lifecycle test published through both ingress
paths. It verified the catalog and shard files with their respective
keyrings, scanned the repository for the source document's plaintext,
and checked that every backup scratch directory was removed.
[Packaged lifecycle test](e2e/antfly/test_managed_enrollment.py)

The recovery reader pins that reference, decrypts the catalog in
memory, and checks the exact artifact inventory against its receipts.
It verifies the stored ciphertext, authenticated portable data, source
namespace, and row bounds before returning the staged shards. The
internal recovery coordinator can reserve a hidden destination with
the archived schema and range count and an explicit destination key
policy. The reservation binds the source table and verified repository
manifest in metadata Raft. The same binding resumes after a metadata
snapshot restore. Ordinary CREATE publication rejects the reservation.
The coordinator resolves replay routes through an administrative
metadata read. Each route carries the reservation, the current
admitted owner roster, and the mounted Raft position. Before replay,
the coordinator compares the destination key bounds with the
authenticated archive shard at the same ordinal.

The private document replay path reads the verified ciphertext
generation in bounded batches without staging plaintext. Each batch
requires internal service authentication and a setting-admin grant
bound to its request body. The receiving owner
rechecks the hidden reservation with metadata and validates the admitted
local range before proposing the batch through encrypted data Raft.
It returns a receipt only after confirming durable application of the
exact proposal.

The replay reader checks the repository ciphertext digest while it
authenticates the encrypted frame index. After this pass, it uses the
authenticated bundle footer to seek to an object and row offset without
decoding earlier document blocks. The coordinator can return this
position after each acknowledged batch.

Preflight records the exact document count and the highest archived
row version per range. It also reads the archived version watermark,
which can exceed every surviving row version after deletes. The
destination import must preserve that floor when it resumes allocation.

The packaged cluster test replayed an archived document into a hidden
encrypted range, checked the destination files for the plaintext marker,
and cold-restarted all three data voters. Each voter then proved a
durable mount position at or beyond the committed replay receipt.
[Packaged cluster test](e2e/antfly/test_managed_enrollment.py)

Resumable replay must commit the batch cursor and its row writes
together in the destination range. Bind the cursor to the restore
reservation, source shard digest, last archived key and batch digest.
Record the next logical bundle object and row offset so recovery can
seek to a committed boundary without decoding earlier document pages.
The owner stores the most recent page digest and original Raft
position in the cursor. It can acknowledge the same page after a lost
response or leader change and rejects conflicting rows at that
cursor. Resuming from an older position requires reading the current
cursor before sending more rows. Metadata publication requires a
completed receipt for each archived range, including empty ranges.

The native archive coordinator submits scoped pages through the
existing restore-staging transaction. It commits row effects, original
row versions and expiration timestamps, and the cursor together. Scope
admission checks the empty primary and canonical schema. Subsequent
ordered commands carry that scope and the prior cursor digest so
replicas apply them without querying metadata during Raft replay.
Verify the resulting logical digest against the pinned archive before
collecting a publication receipt.

Preflight and the owner compute the same row-ordered digest over each
document key, archived JSON, original version, and optional expiration
source. The owner checks the full digest before it proposes the page
that reaches the recorded row count. Batch limits and resume positions
do not affect the final digest. The page digest remains separate for
retry matching. A completion receipt also needs to bind the immutable
shard identity, expected row count and version floor.

After exhausting the verified archive, the coordinator submits a
separate ordered completion command. It checks the durable cursor,
row count and digest, and marks the scope imported. An empty archive
uses the same command with its initial cursor. A retry receives the
original completion position.

Each range owner can sign the completed scope with its enrolled
Ed25519 and ML-DSA-87 keys after checking the durable Raft position.
The recovery coordinator can request these receipts from every owner
with a body-bound administrative grant. It checks that they agree on
the reservation, source manifest and shard, row digest, count, version
floor and durable completion position. Metadata Raft verifies the
signatures under current enrollments and records the verified scope and
enrollment digest one range at a time. This bounds the Raft entry size
independently of the table's shard count. The internal publication
transaction checks every range against the current plan and enrollment,
then exposes all ranges and the table listing in one metadata Raft
entry. Empty ranges need completion receipts as well. Once published,
the table serves normal reads and the hidden replay route closes.

The recovery coordinator can discover the last durable cursor from the
current range leader after a Raft read barrier. It resumes from that
authenticated object and row position. If a range already completed, it
reuses the durable completion position without opening the replay stream.
The durable job record can bind the exact manifest and destination key
policy. The worker reopens the admitted generation by digest even if
the backup name moves. If metadata already published the matching
restore, the worker can finish the job without reopening the repository.
Before publication, the repository must retain the
manifest, seal, and blobs for the active restore. A missing generation
fails the restore with its original binding intact.
Job-owned destinations bind the job identity as part of their reservation.
Metadata checks that the job is running and uncanceled when it reserves
the name, resolves replay, or commits publication. A cancellation that
commits first leaves the restored rows hidden. If publication commits
first, the same Raft entry records the successful job result. A late
cancellation or a restarted worker observes that result. The table restore API
accepts `destination_primary_key_policy_id` for native encrypted document
archives and returns the durable restore job. The MCP `restore` tool takes the
same policy ID as `destinationPrimaryKeyPolicyId` (32 lowercase hexadecimal
digits, excluding the all-zero ID). Pass only the ID. The server resolves the
key material. Omit `routineMappings` for encrypted document restores. The
server rejects nonempty mappings for these archives.

Encrypted restore requires table
administration permission and a configured `restore.read` connection. Supply
`--native-restore-keyring` to the metadata recovery workers with the wrapping
keys for the archived catalog and shards. Give independent writer keys distinct
identifiers so one recovery keyring can hold both. Use the same idempotency key
to recover the original job even if the backup ref moves.

Filesystem repository restores acquire a fenced lease on the selected
generation before admission and record its owner with the job. An attempt
renews that exact lease before accessing the archive. Successful and terminal
failed attempts release it, as does cancellation of a queued job. An exact
replay of a terminal native restore retries release of its own fenced lease
using the stored digest, even if the source ref has moved. An offline repository
or lost admission response can still leave a lease until expiry. A lease
covers at least 24 hours from admission or renewal, or the configured attempt
timeout plus an hour if that is longer. A deployment that may queue restores
longer must retain those generations separately. Remote repository restores
use the same immutable generation binding and rely on the operator's object
retention policy. Their recovery credentials continue to use `restore.read`.

To restore a published encrypted native document backup from the CLI,
provide `--destination-primary-key-policy-id` with `--table`,
`--backup-id`, `--location` and `--connection`. The Go SDK accepts
the same ID through `TableRestoreOptions.DestinationPrimaryKeyPolicyID`.

New data voters request a scoped writer cut for cold restore recovery.
The legacy writer cut keeps its existing wire shape for older voters.
A new voter can use the legacy cut for ordinary owners when an older
metadata endpoint lacks the scoped request. A persisted restore
checkpoint waits for metadata that can bind its exact admitted plan.

With metadata decoder 318 activated, cancellation records the exact
unpublished reservation and destination key policy in metadata Raft.
The record survives job expiry and metadata snapshot recovery. It
closes ordinary preparation, mounting, replay and publication for that
reservation.

The cleanup design queues only ranges that still need voter
acknowledgments. An admitted range needs an ordered Raft fence.
Each reserved voter signs its closure with its enrolled store root and
ML-DSA-87 key. A prepared range that never reached admission can record
closure without a fence. Reclaiming its local encrypted directory
requires an empty consensus log and apply projection. The local sweep
checks the exact physical root and moves the verified directory out of
the mount path before deleting it. Keep the destination wrapping key
available on each assigned voter until its replica directory has been
reclaimed. An unavailable key defers verification of a directory still
in the mount path. An interrupted deletion after the authenticated
rename can resume after restart without the wrapping key.

Once every range has its acknowledgments, metadata releases the name and
records a distinct successor table identity and a higher transition
generation. A retry under that name can use fresh Raft groups while the
old reservation and its reclamation evidence remain available. A
packaged six-process test completed cold voter recovery, released the
source lease after a durable restore, and exercised cancellation with
one data voter offline across a metadata leader restart. After the
offline voter returned, it acknowledged closure and a same-name retry
restored the document into a new table identity. The test cancelled
before range admission. Packaged cancellation after admission,
cross-range batches, policy-aware mutations, search and typed
relational serving remain open.

The writer compresses the table before encryption. Keys, values, namespace
names, Bloom filters and the routing index inside the file all receive the same
protection. The keyed live manifest protects its own copies of namespace names
and key bounds. File sizes and filesystem names remain visible.

Each publication draws a fresh 256-bit salt. HMAC-SHA-256 derives a store key
from the caller's table key and store ID, then derives a publication key from
the store key, run ID, salt and cipher suite. Runs use AES-256-GCM on
all targets. Readers authenticate that choice in the footer.
Each 4 KiB page uses its page number as the nonce under the publication key. A reserved nonce authenticates
the footer and encrypts the 20-byte table prefix. The encoder can fill in its
final entry count and size in that prefix while streaming the rest of the run
once. The writer batches 64 pages per filesystem write and publishes through
the storage engine's existing atomic writer. A failed write requires a fresh
writer and salt.

An open reader pins the ciphertext generation and authenticates its footer and
physical size. A range read verifies each page it touches. A one-byte body
read fetches at most 4,112 bytes from a range source. An open does not verify
unread pages. An earlier complete generation under the same store and run ID
can still authenticate. Detecting whole-file rollback requires an independent
trusted generation record. [Sorted-run format](pkg/antfly-embedded/src/storage/lsm_backend/run_cipher.zig)
· [Repository writer and reader](pkg/antfly-embedded/src/storage/lsm_backend/repository.zig)

Repository tests cover an independent AES fixture and a reader that
holds its old generation while a separate storage instance replaces the file.

The native macOS arm64 integration tests exercised sorted ingestion, flush,
compaction, cached batch reads and scans, and native restores of both document
and relational records. A split test corrupted a later source run after the
first output could be written. The previous child still returned a committed
write recovered from its WAL, and a retry after repair installed the complete
replacement. Separate tests checked the mode marker after truncation and
the shared cache after replacing a store at the same path with a new run key.
[Backend integration tests](pkg/antfly-embedded/src/storage/lsm_backend.zig)
· [Database tests](pkg/antfly-embedded/src/storage/db/db.zig)

On a second macOS arm64 host (Apple M4, 16 GiB), commit `68a9a2268f`
passed 54 tests selected by `zig build lite-native-test -Doptimize=Debug
-Dstrip=true -Dmetal=false -Dcuda=false -j1 -Dtest-filter=encrypted`
with no skips. These included cold reopen after full-text and sparse
index builds, sorted merge scratch, interrupted Lite writes, backup
stream reads and vector maintenance recovery. This filter selects tests
by name across the native suite and does not cover every index type.

Each ReleaseFast benchmark ran six paired trials with 8,192 rows, 2 KiB
values and compression disabled. The protected file occupied 17,185,760 bytes
versus 17,118,816 bytes for the ordinary run, an increase of 0.39%. Both
readers returned identical bytes. The table gives median elapsed times.

| ARM64 environment | Build and publish, ordinary | Build and publish, protected | Read and hash 512 warm 4 KiB ranges, ordinary | Same reads, protected |
| --- | ---: | ---: | ---: | ---: |
| macOS, AES-256-GCM | 8.10 ms | 13.78 ms | 0.218 ms | 1.777 ms |
| macOS, Apple M4, AES-256-GCM | 7.34 ms | 12.32 ms | 0.104 ms | 1.661 ms |

The independent M4 run
used commit `68a9a2268f`, Zig 0.17.0 and a stripped ReleaseFast build
with one compiler job. The six paired trials alternated write order and
verified the same logical size and read digest. A second invocation of
the compiled test also passed. These timings cover the native file layer
and exclude table queries and KMS calls. From `zig/` run the paired benchmark
with the following command.
[Benchmark](pkg/antfly/src/storage_contention_benchmark.zig)

```sh
zig build lite-native-test -Doptimize=ReleaseFast -Dstrip=true \
  '-Dtest-filter=storage contention benchmark protected sorted runs'
```

A native macOS arm64 ReleaseFast run compared the three modes through the
LSM write API, with other builds active on the host. Six trials per mode
alternated order. Each overwrite phase wrote 4,096 keyed 1 KiB values in
64-row synced batches, flushed 16 times and completed four compactions.
Medians include foreground work and finalization. The last column counts
bytes published by compaction during that phase.

| Primary protection | Overwrites per second | Compaction output bytes |
| --- | ---: | ---: |
| Ordinary | 40,058 | 8,684,132 |
| WAL only | 38,535 | 8,684,132 |
| WAL and runs | 29,982 | 8,718,356 |

From `zig/`, build the write benchmark as above. Repeat the following with
each protection mode (omit the final flag for ordinary storage, or substitute
`--wal-protected` for WAL only).

```sh
./zig-out/bin/lsm_write_bench --storage native_direct --mode default \
  --workload-set hot_overwrite --samples 1 --keys 2048 --hot-keys 1024 \
  --overwrite-rounds 4 --value-size 1024 --value-pattern keyed --batch-size 64 \
  --flush-threshold 128 --flush-threshold-bytes 262144 --compact-threshold-runs 2 \
  --hot-maintenance-steps 40 --wal-sync-on-commit --directory-protected
```

Adding `--readers 2` runs two point readers over the hot keys while the
writer updates them. Across another six trials per mode, all 3,797,254
lookups succeeded. The median trial's p99 landed in the same histogram
bucket (upper bound 4,095 ns) in each mode. The workload repeatedly visits
1,024 keys and measures warm reads, including the transaction open and close.
Cold reads and larger working sets still need qualification.

### Live directory manifests

A directory primary publishes a small authenticated empty manifest before it
enrolls its first writer. Each live checkpoint streams the run inventory,
including key bounds and obsolete paths, into authenticated 4 KiB pages. It
uses the immutable-run codec with a separate manifest key bound to the
checkpoint ID and sequence. The writer appends the completed framing header
inside the encrypted payload before atomically publishing the file. This
keeps checkpoint scratch bounded as the run inventory grows.
[Checkpoint writer and reader](pkg/antfly-embedded/src/storage/lsm_backend/manifest_checkpoint_cipher.zig)

An edit appends to the journal using a fresh 256-bit salt and a per-edit
key bound to the store, segment and sequence. Replay authenticates the
encoded length and each page of up to 64 KiB before publishing the recovered
catalog. The current descriptor, segment header and rollover link carry
HMAC-SHA-256 tags. During rollover, readers can follow a concurrent append
from either published descriptor. A writable recovery can discard an
incomplete append at the end of an active segment. A damaged complete frame
or an incomplete sealed segment fails recovery. An enrolled store with a
missing current descriptor fails to open. Filesystem sizes, file IDs and
update timing remain observable. Detecting removal of whole trailing edits
or replay of an earlier valid directory image requires an independently
trusted freshness record.
[Manifest set](pkg/antfly-embedded/src/storage/lsm_backend/manifest_set.zig)
· [Edit codec](pkg/antfly-embedded/src/storage/lsm_backend/manifest_edit_cipher.zig)
· [Streaming replay](pkg/antfly-embedded/src/storage/lsm_backend/manifest_replay.zig)

**Native checkpoint compatibility.** Released plaintext native checkpoints
remain readable. The reader rejects the version 3 encrypted-run checkpoint
from PR builds. The active manifest recovery tests verify that a read-only
open preserves a torn append and a writable open repairs it before accepting
a new edit.
[Backend recovery tests](pkg/antfly-embedded/src/storage/lsm_backend.zig)

Ten alternating pairs on macOS arm64 compared the previous encrypted-run
build with the encrypted-manifest build. Each overwrite phase used the
`--directory-protected` command above and logged 16 manifest publications,
16 flushes and four compactions. Other builds were active. Manifest bytes
per phase rose from 4,381 to 5,661 (80 bytes per publication). The median
time spent publishing manifests rose from 2.02 to 2.15 ms. Throughput
ranges overlapped, at 14,135–28,516 rows/s with the earlier build and
12,700–27,172 rows/s with the new build.

## Delivery and acceptance

Measure production performance with the packaged ReleaseFast build and
`-Dstrip=true`. Use Debug builds or focused tests for authorization,
recovery, and failover. Repeat a correctness test on ReleaseFast when it
exercises optimization-sensitive behavior or release packaging.

Antfly owns the durable formats, authenticated reads and writes, grant
enforcement, peer protocol minimums, and the resumable migration and recovery
operations. Its verification commands supply machine-readable evidence
for the operator to advance a rollout and for Colony to retire a key.

The Kubernetes operator in Colony turns encryption policy into cluster
configuration. Its rollout responsibilities are to select approved storage
classes, mount key references, run isolated restore drills and coordinate
migration or rotation one voter at a time. Quorum health and successful Antfly
verification gate the next voter.

### Remaining Antfly work

The combined Raft and QuePaxa branch has packaged evidence for encrypted
portable recovery in both directions and a cold reopen of all five QuePaxa
data voters after an encrypted table restore. Separate packaged drills cover
replacement voters, an online split, and a data-key replacement using a
native backup. The stripped ReleaseFast package `8f292bb2cca3` passed
encrypted relational split and merge, indexed document and relational
cold reopen, restore after voter failure, data-key replacement for both
table types, and cold reopen after an index change. The remaining engine
qualification covers the full set of secondary indexes, derived artifacts,
checkpoint staging, and membership changes on the combined build. Use
portable restore to move tables between the two consensus backends. The
same ReleaseFast package passed six document and relational recovery cases
covering encrypted archives in both consensus directions and migration
from plaintext QuePaxa to a fresh protected QuePaxa cluster.
[Combined restore tests](BACKUPS.md#clustered-portable-archive-benchmark) ·
[Encrypted voter replacement](#replacing-an-encrypted-quepaxa-data-voter) ·
[QuePaxa data-key replacement](#rotating-quepaxa-table-data-keys)

The stripped CLI qualified migration of the complete data voter roster
in a plaintext QuePaxa group through full-history and compacted handoff.
Rolling migration of existing QuePaxa catalog and agent replicas is qualified
on encrypted APFS.
Antfly also owns general SQL
over protected values and inherited authorization across graph, search,
snippet, and embedding paths. Engine
acceptance also requires release-build measurements for large backups and
indexes, released SDK and filesystem qualification, and rolling compatibility
tests. The stripped ReleaseFast package `8f292bb2cca3` passed the
encrypted same-generation quorum recovery drill and eight 768-document
QuePaxa restores across engine-encrypted and volume-only clusters. Each
restore verified all 2,304 replica reads after cold restart. Repeat
qualification in other deployment environments remains open.
[Clustered backup benchmark](BACKUPS.md#clustered-portable-archive-benchmark)
Antfly owns the remaining Ed25519 proof migrations and must verify that
retained archives still recover under their enrolled historical verification
policy.

The [store-root family registry](pkg/antfly/src/metadata/store_root_attestation.zig)
pairs each Ed25519 signing domain with its acceptance domain. These strings
are part of the durable format, including trailing zero bytes where present.
Compilation rejects duplicate domains and requires a hybrid policy for new
families. The registry links index ownership, managed-file installation and
native restore to their respective decoder policies. The subscription
stage and physical acknowledgment receipts share a metadata-group
minimum. Every registered store-root family now declares exactly one
activation policy. Other signature protocols and historical key archives
still require independent qualification.

Decoder 351 binds schema validation initiated by a PostgreSQL command
to that command's executor, principal, database and sequence. The
[immutable plan](pkg/antfly/src/metadata/schema_validation/plan.zig)
includes the fence in its digest. Dispatch compares the submitted
identity with the caller's identity. Metadata checks the live owner before
staging a new admission. An exact retry of accepted work can recover
the recorded outcome after the command expires. Unfenced historical
plans retain their original encoding and digest.

Decoder 350 adds ML-DSA-87 to [schema validation receipts](pkg/antfly/src/metadata/schema_validation/attestation.zig).
Upgrade data owners before activating the policy. Preparation, native
observation, Raft observation, snapshot parent and bootstrap use separate
signature contexts. Bootstrap authenticates the enclosed preparation and
the outer certificate. Every new receipt requires both signatures and an
enrolled ML-DSA-87 verifier. Rechecking an accepted classical observation at install
or publish still checks live owner authority. A retained countersignature
must verify if present. A snapshot carrying hybrid evidence requires
decoder 350 or later, and a retained fenced plan requires 351.

The [packaged schema test](e2e/antfly/test_pgwire_replication.py) on
stripped Debug CLI `a3d658151083` returned SQLSTATE `55000` for both
classical-only enrollment and a missing signing seed. With the signer
restored, the server committed the constraint and enforced it after a
crash and restart. A second validation on the recovered table repeated
the signer check. This covers local restart of a native owner. Archived
metadata import requires separate qualification.

The [shared historical verifier](pkg/antfly/src/metadata/hybrid_proof.zig)
resolves the original store ID and root incarnation for schema receipts,
managed replica cohorts and managed file installation and rotation records.
A retained classical receipt still needs its original enrollment. For
hybrid evidence, the public ML-DSA-87 key must also match the enrolled
fingerprint. Live admission separately checks the current reporter.

The [managed file journal test](pkg/antfly/src/metadata/storage/apply_store.zig)
installed a hybrid receipt, replaced both signing keys and the reporter
on the same store, and transferred the metadata through a hot standby
checkpoint. The imported journal verified the old receipt while rejecting
its reuse for a fresh installation. Substituting the successor’s ML-DSA-87
signature or removing the predecessor’s verifier failed checkpoint
verification. Keep the original public enrollment in metadata for the
lifetime of any dependent receipt. The drill also removed the predecessor's
two public records from a checkpoint copy and used the independent
archive below to reconstruct the original checkpoint before import.

[Checkpoint verification](pkg/antfly/src/metadata/schema_validation/retained.zig)
checks each retained classical or hybrid preparation, observation, historical proof,
parent and root epoch against the public enrollment of the original
signing store and root incarnation. This includes completed jobs. Keep
that enrollment and its public verifier for as long as recovery depends
on these records. A successor's enrollment cannot replace it. Snapshot
installation and standby replay preserve both classical and hybrid
enrollment rows.
A classical enrollment may acquire its first post-quantum verifier.
It cannot be removed or replaced by another identity.

Snapshot installation checks the staged ledger before committing its
watermark. Both snapshots and HA checkpoints enforce the decoder
required by the records they contain. Classical evidence accepted before
activation remains readable. A hybrid schema receipt uses a separate
Ed25519 signing domain that commits to the presence of ML-DSA-87.
ML-DSA-87 covers the resulting physical proof. Removing the
countersignature changes the message checked by the classical verifier.
The bootstrap certificate and its enclosed preparation each bind their
own mode. This replaces the earlier PR-only hybrid schema encoding.
Recovery still requires the authenticated historical checkpoint and
original public enrollment.

#### Archiving public verifiers for a metadata standby checkpoint

Use a consistent, authenticated metadata HA checkpoint and the original
lowercase SHA-256 recorded in the trusted seed inventory. Run offline
in a private directory on an encrypted volume. Keep the digest separately
from both artifacts. The raw checkpoint contains sensitive metadata.

The [standby seed file helpers](pkg/antfly/src/storage/hot_standby/seed_files.zig)
request owner-only permissions on POSIX for new seed copies and atomic
writes, even when a source file has broader permissions. Restore checks
the file size, checksum and digest before publishing an assembled file.
It stages each replacement separately so that a payload whose name ends
in `.tmp` cannot collide with a neighbor. These permissions do not
encrypt the seed or change permissions on existing generations.
Use encrypted volumes for capture, staging and activation, and require
provider encryption on the object store.

```sh
antfly storage archive-checkpoint-verifiers \
  metadata.checkpoint roots.afver "$TRUSTED_CHECKPOINT_SHA256"
antfly storage verify-checkpoint-verifiers \
  incomplete.checkpoint roots.afver "$TRUSTED_CHECKPOINT_SHA256"
antfly storage restore-checkpoint-verifiers \
  incomplete.checkpoint roots.afver recovered.checkpoint "$TRUSTED_CHECKPOINT_SHA256"
```

The [archive writer](pkg/antfly/src/metadata/verifier_archive.zig)
streams the checkpoint once. The `AFVER001` file contains the original
digest, public store identities and their enrolled ML-DSA-87 verifiers.
It excludes private signing keys, activation markers, receipts and
application rows. Protect this identity inventory in independent storage.
Keep one archive per retained checkpoint. The command reports the input
checkpoint digest, output digest, byte length, enrollment and verifier
counts, and number of rows restored. It rejects an empty enrollment set.

Use `verify-checkpoint-verifiers` for a read-only recovery drill. It runs
the restore merge into a streaming SHA-256 digest and creates no output
file. Its JSON describes the checkpoint that restore would write.
`restored_rows` counts missing records that the archive supplies. On an
intact checkpoint the command still checks every enrollment against the
archive. On an incomplete checkpoint, a successful verification proves
that the reconstructed bytes match the independent digest. It does not
test whether a standby can import that checkpoint.

Recovery merges missing enrollment rows into a fresh file. Existing
enrollments must agree byte for byte. The command publishes only if the
result matches the trusted digest, leaves existing destinations alone
and never changes a live store. An intact input can be used for a drill
and should report zero restored rows. Normal standby import must still
verify the complete seed and enforce its protocol floors. Lost policy
markers, unrelated damage, a missing original digest or missing private
signing keys require a separate recovery source. This format applies
only to the metadata checkpoint inside a seed.

The [standby promotion drills](e2e/antfly/test_standby.py) take the
checkpoint digest from `standalone_metadata.sha256` in the trusted
capture's `content/TOPOLOGY.json`. They reconstruct
`content/standalone-metadata.bin` in a separate copy after removing
public enrollments. They publish with the original manifest and capture
receipt, restore, repeat activation, start live replication and promote.
Both the vector and artifact drills check the original primary's automatically
enrolled ML-DSA-87 fingerprint before transfer and on the promoted standby.
Only the exact `POST /store-roots/enrollment-status` observation is read-only
among these store-root operations. A table reader receives HTTP 403. An
administrator observing a different fingerprint receives HTTP 409. HA
continues to reject enrollment writes. The retained pin identifies the
source verifier and does not authorize the standby to sign as the source.

Both drills and the four offline archive cases passed on stripped Debug
CLI `1c96193302d6` on macOS arm64. The drills checked source authorization
after promotion, restrictive permissions on captured and staged files and
the activated catalog, and the absence of signing checkpoint filenames in
the seed copy, staging tree and activated generation before startup.
Never obtain the trusted digest from
the damaged copy.

For fleet retirement, pin all retained checkpoint and archive pairs in
the [standby recovery inventory](../docs/reference/s3-storage.md#checking-retained-standby-verifiers).
The verifier requires an intact checkpoint. A successful repair preview
that would add rows still blocks clearance. Run the actual restore into
a new protected location and validate the seed before updating the
inventory.

For snapshot-backed seeds, version 9 requires both the
checkpoint and its public archive on independently audited restored
snapshots. Each file must appear under the designated local scope in
the mounted scan. Use `dependency_manifest.standby_copies` to locate
the source snapshot and the restored store for each file. The local
drill used the packaged CLI with simulated Compute Engine and EBS audits.
It showed that a historical Cloud KMS version on the checkpoint snapshot
or an old wrapping key in its restored directory blocks retirement even
after the live stores move to the replacement. Public verifier retention
is independent of the lifetime of a signing key or storage wrapping key.

The [PostgreSQL recovery tests](e2e/antfly/test_pgwire_replication.py)
exercise a populated table through `ALTER COLUMN ... SET NOT NULL`.
Both a classical and a hybrid native owner preserve the row and reject a
null insert after a crash. Withholding the hybrid signing identity prevents
admission and leaves the column nullable. The encrypted Raft case uses
three enrolled data voters. It withholds their on-disk signing keys,
restarts all three metadata voters and reads the row after leader
election. It restores the keys and stops all three data voters. It checks the
stopped disks for the generated row marker, reopens the data voters, reads
the row through each listener and checks SQLSTATE `23502`.

The [schema ledger replacement test](pkg/antfly/src/metadata/schema_validation/ledger.zig)
archives a hybrid ready acknowledgment, adopts two replacement physical
images and cold-opens the ledger. The checkpoint decoder verifies the
historical acknowledgment against the original signing root. It rejects
a changed countersignature or a missing original verifier while continuing
to read a separate classical receipt with its own enrollment. This uses
a ledger fixture. Replacing the schema owner during pending validation
in a packaged cluster remains a separate drill.

Decoder 349 extends hybrid verification to all six logical capture
families. Upgrade data owners before activating the decoder. The
[receipt types](pkg/antfly/src/api/logical_replication_publisher_attestation.zig)
use distinct ML-DSA-87 contexts for the observation, owner guard,
capacity, outbox, terminal and abort fence. Each countersignature binds
the specific Ed25519 proof and its logical evidence. The issuer reads
the enrolled fingerprint at the activated catalog version and checks
its local signing identity. Admission checks placement and the enrolled
verifier in the same transaction. An inactive decoder or a missing enrolled
key prevents the owner from issuing fresh evidence. An older coordinator
returning a null fingerprint also stops issuance.

Both publication installation and prepared transaction commands carry
the detached signature during admission. A replication vote may carry
both a source receipt and a capture receipt. The prepared mutation budget
accounts for their framing separately. The aggregate catalog command
size limit still applies to a batch of observations. A large publication
may require smaller membership changes to fit this limit.

The installation journal retains the verified observation and guard
with their original Ed25519 proofs. It excludes the detached admission
signatures so re-signing leaves the plan digest unchanged. Replay of
an accepted plan does not require the current key to attest an old
operation. A new receipt for a pending step uses the active policy.
The metadata snapshot check rejects a restore that drops decoder 349
after activation.

Decoder 348 adds ML-DSA-87 to [logical publication cleanup
receipts](pkg/antfly/src/api/logical_replication_publisher_attestation.zig).
Upgrade Raft data owners before activating that decoder. A data owner
checks that the cleanup request is still authorized, then obtains the
enrolled key fingerprint for the exact root that observed the operation.
It loads and checks the local signer before proposing the purge or marker
clearance. After apply it checks the physical identity again and signs the
completed observation with the pinned key. A retry can sign an existing
observation without repeating the Raft write.
The countersignature binds the Ed25519 proof, the cleanup permission,
the purge or marker clearance observation and the completed Raft prefix.
The catalog rechecks activation and enrollment before accepting either
action. A classical-only acknowledgment leaves cleanup pending.

The cleanup journal retains the observation, so historical entries need
no rewritten signatures. Enroll the replacement verifier and activate
the decoder before handing collection work to a new owner. The QuePaxa catalog remains at decoder 347 and does not
admit this command.

Raft voters keep distinct physical root identities for the same capture.
For cleanup, each voter checks the local header against the authorized
capture, including the original Raft term and index. It hashes the header
with the capture root from the cleanup request. The stored purge marker
still names the physical voter that applied it. When clearing a marker,
each voter compares the locally validated purge to the accepted purge,
allowing only the reporting root to differ. The signed receipt retains
the reporter's identity. Native captures still require the original root.

At decoder 349 the [packaged journal test](e2e/antfly/test_pgwire_replication.py)
on stripped Debug CLI `a3d658151083` checked that withholding the enrolled signer left the publication draft
unbound. Withholding it during rollback stopped the terminal receipt
before cleanup. PostgreSQL returned SQLSTATE 40003. The test read the
durable abort decision and confirmed that the original capture remained
unresolved by a terminal proof. It restored the signer without replaying
the statement. The standalone test included a crash while the key was
absent. The encrypted Raft test withheld all three data signers and checked
the recovered rows on each voter.

During standalone restart, a historical Raft owner could block while
joining its transaction recovery worker. The next committed entry needed
that owner to close before it could open its own descriptor. Replay-only
owners now leave participant recovery to the serving owner, which reopens
against the current catalog. Six consecutive standalone hybrid runs
recovered within the original deadline. Each read back both committed
rows, excluded the aborted insert and checked that collection finished.
The test retries reads only after restoring the signer. It never repeats
the indeterminate rollback.

At decoder 348 the packaged journal test enrolled
a classical root, added its ML-DSA-87 verifier and confirmed activation of
decoder 348. It prepared a published insert, withheld the second signer
and rolled the transaction back. The pending purge referenced the prepared
capture and survived a crash of both processes. Restoring the signer
allowed the purge and marker clearance to finish. The test also required
a subsequent insert to succeed. The classical case checked publication
and inserts without a second signer.

A separate three-data-voter, three-metadata-voter run on encrypted APFS
withheld all three secondary signers during rollback. The purge stayed
pending until the keys returned. After the next committed insert, the
test stopped all data voters, verified the primary, change journal,
session, apply and WAL envelopes and scanned each replica for both row
markers in raw and base64 forms. Each SQL endpoint returned the committed
rows without the rolled-back row after cold restart. The preparation
path waits for the reporting voter’s acknowledged Raft status to cover
the receipt before returning a capacity or outbox vote. The catalog
independently validates the current owner when accepting the vote.
A mixed-version voter rollout still needs qualification.

Store-root enrollment and the six relational index proof formats use
the same [root signer](pkg/antfly-embedded/src/storage/db/root_signing_identity.zig).
When the wire format carries the public key, the signer derives the key
pair once, checks its fingerprint against the root identity and exports
the public key only after signing succeeds. The API and metadata codecs
retain their own signature contexts and encodings. A carried public key
still requires independent verification against enrollment.

Store-root enrollment and renewal probe the [registered proof
policies](pkg/antfly/src/metadata/hybrid_proof.zig) in descending decoder
order. A cluster capped at 338 can activate managed-file countersignatures
before it supports initial foreign-key retirement (339), SQL bindings (340),
index publication (341) or native foreign-key generation (343). Native restore uses 304. Only an explicit
protocol incompatibility permits the next probe. An unavailable catalog
stops enrollment. A cluster that supports key enrollment at 300 can stage
the verifier and renew it after upgrading. QuePaxa still checks its own
catalog command allowlist.

Decoder 354 requires an ML-DSA-87 countersignature on fresh standalone
native reporter registrations. Under the exclusive physical lease, startup
enrolls the Ed25519 and ML-DSA-87 verifier together before the first
registration. An existing classical enrollment can gain its first pin.
The enrollment transaction checks the previously admitted owner binding,
the catalog revision and any existing store header. A reporter cannot
supply its own verifier. Remote administrative enrollment still requires
a registered header and a matching physical enrollment.

The owner obtains the pinned key ID through a catalog projection. Metadata
rechecks the enrollment when admitting the registration. A missing pinned
signing seed stops startup without generating a replacement. If a restart left an
unfinished registration under an older activation, startup first
replays that cursor under the previous policy with the physical lease.
It then upgrades before preparing a fresh reporter. Schema preparation
and group reports wait for catalog confirmation. Standalone API startup
and standby cleanup preserve the catalog's retirement authority, which
delegates HA-only owners to the terminal ledger.

The stripped Debug `antfly-native-reporter-recovery-test` suite passed
all ten cases, including cold reopening between enrollment and registration.
The 15 cases in `antfly-standalone-initial-fk-test` passed, including
interrupted predecessor recovery, missing pinned seed rejection, private
child cancellation, TRUNCATE, CASCADE and prepared transactions.

The [packaged SQL boot drills](e2e/antfly/test_sql_boot_enrollment.py)
on stripped Debug CLI `1c96193302d6` observed the automatically enrolled
verifier after two clean restarts without submitting an enrollment write.
They checked unlogged row recovery across clean and crash restarts and
rejected substitution of a different physical root. Withholding the pinned
ML-DSA-87 checkpoint stopped startup with `StoreRootEnrollmentChanged`.
The failure observer checked that no replacement appeared before cleanup.

Upgrade native data owners to restore capability 6 before activating
decoder 343. When an owner with an enrolled ML-DSA-87 key publishes
a native foreign-key parent or source receipt, metadata requires a
countersignature over its signed commitment. This includes initial parent
publication and table retirement. An older reporter can still read its
SQL binding policy, but cannot publish a fresh classical receipt for an
enrolled root after activation. The owner checks the current boot and
reporter before countersigning. Metadata independently checks the pin,
owner, boot and enrolled key in the accepting transaction. A retry can
re-attest the same physical effect without changing the generation digest.
Raft positions keep their existing representation.

At decoder 344 a single unlogged child can retire its old read layout
in the same catalog transaction that records the final foreign-key
coverage acknowledgment. Metadata checks the locked table and range
definitions, the child installation receipt and the full parent roster.
A changed owner, an earlier migration or an independent index change
precludes this path. Raft placement progress still governs replicated
table layouts.

Decoder 345 adds a durable metadata decision for activation pages that
span multiple tables and include an unlogged participant. Each page
pins its participants' generation and schema version. Only the current
locked child can admit backfill against a transitioning read layout.
The registry records the prepared decision before commit and retains
the participants until delivery completes. A single native table still
uses its local atomic write.

Decoder 346 and data owner capability 7 support inline foreign keys on
a single unlogged child. Upgrade the metadata voters and learners and
the selected data owner before creating the table. Enrollment negotiates
the decoder and the registered owner must advertise the capability.
Preflight rejects an unsupported owner before it reserves a name.

The [private reservation](pkg/antfly/src/metadata/sql/relation_lifecycle/initial_child.zig)
binds the plan digest, table, namespace and captured owner. Initialization
signs the empty image. The hidden lifetime directory tracks that image
until publication. Each control write flushes and syncs before the owner
attests it, including a retry after a failed sync. Metadata checks the
current boot, physical pin and enrolled verifier before accepting a native
receipt. Publication transfers the initialized image to the public lifetime
and removes its private directory entries in the same transaction.

The [local Raft test](e2e/antfly/test_sql_boot_enrollment.py) exercised
inline creation and adding a reference with `ALTER TABLE` on both an
empty child and one with an existing valid row. It checks the enrolled
owner hint, catalog and range enforcement, and child contents before and
after clean adoption. It then drops the child and a separate unlogged
table. A separate case stops the data owner cleanly after provisioning
the private child and before publication. Recovery reconstructs the catalog
from the sealed plan, checks the signed creation scope and matches the
durable publication record before signing adoption. The binding-only open
cannot provision a missing child. The test verifies that the physical root
and creation scope survive the restart and that enforcement resumes.

After publication the Raft test also kills the owner with populated
parent and child tables. Both inline creation and `ALTER TABLE` recover
empty unlogged images with fresh table IDs, physical roots and signed
initialization receipts. The test inserts a new parent and child, then
checks that an orphan insert and deletion of the referenced parent each
return SQLSTATE `23503` and leave the rows unchanged.

For coordinated stateless native writes the [SQL adapter](pkg/antfly/src/api/sql/execution/execution.zig)
selects a metadata connection after authorized target resolution and
before starting the transaction. This keeps the durable decision with
metadata. An uncertain commit never triggers a second execution.
The test configures the same SQL preparation issuer and secret across
the participating processes and both boots.

When only a published unlogged child loses its image, the surviving
parent can belong to a different data store. The restore worker routes
parent controls to the store captured in the plan. That store obtains
the decision from metadata, verifies the parent fence and checks the
native image under a lease. Metadata checks both parent reservations,
the public lifetime and the signed initialization record. The owner
derives retirement entries from the plan and releases its fence only
after publication and verification of the activation receipt.

A drain can retain a hidden owner while a transaction is outstanding.
Resolution and acknowledgement can use that handle only when the close
failed with pending recovery and the admitted descriptor still matches,
including its restore bootstrap. New work cannot borrow a retired handle.

A data node can own native SQL images without hosting replicated groups.
An empty placement refresh retires only replicated owners. Native owner
retirement follows SQL lifetime and boot decisions.

The [distinct-owner test](e2e/antfly/test_sql_boot_enrollment.py)
passed on local encrypted Raft and QuePaxa clusters. It checks the
surviving parent image and row, a fresh empty child and deletion of the
formerly referenced parent row. After a valid insert it verifies that
both an orphan insert and deletion of the newly referenced parent fail
with SQLSTATE `23503`. Each mutation runs on the owning data endpoint.
Arbitrary endpoint forwarding, interrupted validation and rolling upgrades
still need qualification. Use upgraded data and metadata members for
cross-owner recovery.

Decoder 347 adds recovery for an unpublished unlogged child when the
child and every parent lost their images on the same owner. Upgrade the
data owner and metadata members before relying on automatic cancellation.
The [owner](pkg/antfly/src/data/runtime.zig) submits a cancellation bound
to the exact publication revision, private phase, signed child digest and
new boot claim. [Metadata](pkg/antfly/src/metadata/storage/apply_store.zig)
checks the current registration, recovering boot, sealed reservation and
each parent lifetime in the same transaction. A clean boot, surviving
parent, different owner or partition birth cannot use this path.

Decoder 355 extends private child recovery to surviving unlogged parents
on other owners. Upgrade all data owners and metadata voters before
using this path. The sealed plan determines which ranges require remote
receipts. While any are outstanding, metadata keeps the job in
`canceling`, retains the hidden image and holds the name and table locks.
Loss of the child boot cannot authorize resetting a surviving parent.

Each remote parent reads the cancellation decision from metadata.
The [owner transaction](pkg/antfly-embedded/src/storage/db/relational/integrity/generation_admission.zig)
retires only the matching initial generation and records the cancellation.
It checks the child ID, plan ID, decision digest and active generation
before retiring an activated scope. An activation awaiting acknowledgment
can release its barrier only for the same fence and transitions.
Metadata verifies the signed receipt against the current parent boot,
owner binding and enrolled verification policy for every remote range.

Decoder 356 handles a remote unlogged parent that also crashed. Upgrade
all participating owners and metadata voters before using this path.
For the next pending parent, the recovering child proposes the signed
image digest, table ID, boot generation and claim digest. Metadata
rechecks the private child reservation and the parent's locked table,
ranges, enrolled identity, signed image and current registration in one
transaction. Only a newer unclean boot in recovery on the same physical
owner with a different process instance can fence that table's pending
ranges. A timeout, clean restart or missing registration leaves the
reservation intact. Creation status retains these decisions in
`lost_parent_boots` alongside any signed receipts from surviving ranges.

Terminal cancellation preserves the phase and existing owner receipts,
releases the name and table locks and leaves a retirement tombstone. The native
owner prepares a local retirement journal before proposing cancellation.
During cleanup it checks the committed plan, registration of the group,
storage descriptor, physical root and private plan stamp from a read-only
inspection of the primary. A stale journal cannot authorize removal by
table name. Raft replicas retain their separate acknowledgment protocol.

There is a short interval between acceptance of the signed empty binding
and the first atomic write of the private stamp. Only an interrupted
`provisioning_child` with no provision receipt can retire an unstamped
primary. Before journaling the intent the owner matches the cold catalog
fingerprint to the signed binding. Both preparation and cleanup check the
exact physical root, namespace and descriptor. The cold primary must
have zero rows and no user data, transaction state, schema, integrity
catalog or restore markers. Unknown facts leave cleanup pending. Once a
child has been provisioned, loss of its stamp still blocks cleanup.

Recovery resets public parents on the lost boot. A surviving parent
keeps its rows. Check the creation status before issuing a fresh create
for a canceled child. If publication already committed, use the public
relation recovery path described above.

The control-write tests inject flush and sync failures. The local crash
cases cover parent staging, activation, acknowledgment and the intervals
immediately before and after private child release. They check the old
group directory before and after recovery, reuse the table name and
exercise the new constraint. A second Raft crash test blocks the rename
to trash and checks that the committed journal records the old child ID,
plan ID and digest. The owner crashes again after the name is reused.
On restart the worker removes the journal and the old group. The new
child remains accessible with its constraint enforced.

The [QuePaxa catalog](pkg/antfly/src/metadata/quepaxa_catalog_http.zig)
admits a single unlogged child after membership activation of decoder
346. It advertises the matching store registration capability separately
from the general DDL version. Loss cancellation requires decoder 347 for
one owner and 355 for surviving remote parents. These versions leave the
restore command ceiling unchanged. Upgrade the catalog
voters and re-register the data owner before creating these tables.

The encrypted Raft and QuePaxa tests each use three metadata voters and
three data nodes. They stop the owner before publication, verify the
private primary directory key offline and interrupt cleanup with a second
crash. Both tests match the journal address, committed batch and SHA-256
checksum against the exact group, table and sealed plan. They check that
the enrolled verifier and terminal cancellation survive replay and that
the old physical group and journal disappear before reusing the name.

The [mixed-owner cases](e2e/antfly/test_sql_boot_enrollment.py) passed on
local encrypted Raft and QuePaxa clusters with stripped Debug CLI
`f7b2d37c7ab2`. Each paused the surviving parent, checked the hidden
child and committed journal, and crashed the child owner again while
the parent receipt was outstanding. After the parent resumed, the test
verified the complete receipt set, restarted a cold metadata majority
and replayed the terminal cancellation. The surviving parent's signed
image and row were unchanged. The replacement child accepted a valid
reference. An orphan insert and deletion of the referenced parent both
failed with SQLSTATE `23503`.

Stripped Debug CLI `099f9fc57236` passed eight encrypted owner recovery
cases across Raft and QuePaxa. In the simultaneous-loss cases the test
killed both processes, restarted the child twice with the parent down,
and checked that the private directory and journal survived. After
parent restart it checked the recorded claim against the new boot,
replayed the terminal decision from a cold metadata majority, verified
the parent was empty, and recreated and exercised the constraint.
One earlier QuePaxa run completed cancellation but exceeded 60 seconds
waiting for the parent reset during constraint validation retries.
The matrix allowed 120 seconds for each owner. These runs establish
correctness for the tested schedules without establishing a recovery
time bound.

Stripped Debug CLI `96a858ccc104` passed the encrypted Raft and QuePaxa
crash drills after binding acceptance and before the first stamp. Set
`ANTFLY_E2E_DEBUG_FK_CRASH=1` for the Debug-only `before-stamp` cases
in [the owner loss test](e2e/antfly/test_sql_boot_enrollment.py).
The test holds only the first child process at this boundary. It kills
that process, checks the signed empty binding, interrupts cancellation
again with a remote parent paused, then replays cleanup after a cold
metadata majority restart. The surviving parent retains its row and
the recreated child rejects invalid references.

The same build exercised three encrypted data owners on both backends.
The `three-lost` drill kills the child and two remote parents. The
`mixed-parents` drill kills the child and one remote parent and pauses
the other parent. After the first parent restarts, the job still holds
the child's binding and retirement journal. The second parent's signed
range receipts or its own registered loss must arrive before cleanup.
Cold restart must preserve the exact decisions. Each surviving parent
retains its row and signed binding. Each crashed parent resets. The
replacement child must enforce both references and reject deletes from
both parents.

Repeated mixed Raft runs on the earlier build completed private
cancellation but exceeded 120 seconds waiting for the crashed public
parent to recover. The owner reported `RestoreValidationPending` at
native empty-image acceptance. A traced run also encountered an intent
conflict during constraint validation.

Native lost-image and schema-only resets can retain the schema's initial
constraint coverage when the staging transaction proves the target empty
and the enforced coverage matches the active catalog. The scope must
exclude imports, population and rewrites. A missing or stale proof still
requires validation. Ordinary imports always restart coverage for active
constraints. Unresolved transactions still block acceptance, and the
owner must install its receipt before publication. The change does not
repair a previously interrupted validation transaction.

Stripped Debug CLI `5c23e3fa7ef8` passed all 14 packaged Raft and
QuePaxa owner-loss and distinct-owner scenarios. Three additional fresh
Raft runs of the mixed-parent scenario passed in 63.73, 79.85 and
65.70 seconds including setup and teardown, with the original 120-second
recovery deadline. These runs do not cover failure before the signed
binding is accepted or a rolling upgrade during recovery.

At topology version 341, an enrolled Raft or native physical root must countersign
new [relational index publication acknowledgments](pkg/antfly/src/metadata/relational_index/publication.zig)
with ML-DSA-87. The signature binds the Ed25519 receipt commitment, the
enrolled key fingerprint and the digest of the canonical receipt and
witnesses. Keep the full proof with the metadata. Recovery grants carry
only the fingerprint and evidence digest and check the resulting commitment
against the accepted owner state. A missing or mismatched signing key
blocks the acknowledgment. Earlier receipts remain readable under the
historical policy.

The [hybrid proof module](pkg/antfly/src/metadata/hybrid_proof.zig)
also handles target claims, source delivery closures and [source consumption
receipts](pkg/antfly/src/metadata/relational_index/delivery_journal.zig).
The same module covers standalone physical audits and source batches.
Each of the six proof families has a distinct signing domain. Metadata
checks fresh proofs against the active enrollment in the transaction
that reads the owner and placement. A standalone audit carries its own
countersignature. An audit embedded in a validation or installation
acknowledgment is covered by the acknowledgment and must omit the
standalone countersignature.

Native and Raft source responses bind the batch header, which commits
to the canonical body. A receiver verifies that body when decoding the
batch. This transient response cannot authorize publication or consumption.
The durable steps use separate proofs.
A source owner signs the consumed prefix from its committed journal.
Metadata checks the signature and current owner before accepting the
next batch or completing the source. If enrollment activates after a
classical delivery, a new completion still requires the countersignature.
Standby replay preserves previously accepted bytes and checks a new
completion independently. Recovery verifies retained hybrid proofs
against the enrolled key and preserves historical classical receipts.

The stripped Debug publication suite covers native and Raft receipts,
activation between delivery and completion, tampering, cross-domain
substitution, standby replay and recovery. Live multi-node qualification
of the standalone proof paths and deployed peer transport remains open.

Native SQL relation initialization, empty replacement and adoption use
[version 2 bindings](pkg/antfly/src/metadata/sql/relation_lifecycle/attestation.zig)
when metadata has activated topology version 340, the store reports native
restore capability 5 and the physical root has enrolled its ML-DSA-87 key.
Re-enroll roots staged during a rolling upgrade to advance activation.
The first accepted hybrid binding pins the requirement for that store
across reporter and physical-root changes. Earlier version 1 receipts keep
their Ed25519 verification policy. Clean adoption and restore image
replacement also check the signed predecessor. A version 1 predecessor
can advance to a hybrid binding. Once a chain reaches version 2, a
version 1 successor fails even when its Ed25519 signature is valid.

The 4 KiB relation lifetime row cannot hold a 4,627-byte ML-DSA signature.
Metadata stores the raw signature separately under the binding digest.
The signature covers the verifier fingerprint, versioned binding digest
and Ed25519 signature. Keep these rows and the original root enrollment
with the metadata. Snapshot replacement and standby replay preserve the
pins. The [restore terminal](pkg/antfly/src/metadata/sql/relation_lifecycle/restore_terminal.zig)
checks the historical evidence on cold reads. The focused restore test
accepts a classical receipt after enrollment and rejects hybrid receipts
when the original activation row is missing or points to the successor's
fingerprint, even if the original public key is present. Detached signatures currently
accumulate with binding history. Qualify reclamation and mixed-version
cluster recovery before depending on bounded retention.

A point read of a SQL restore reservation checks the archived receipt
for its immediate predecessor when the reservation references one. The
digest, image, attempt and original verifier must agree before a retry
or new reservation can proceed. Older attempts require a full directory
audit. The 82 stripped Debug metadata tests included cold reopen,
missing or substituted receipts and a missing original ML-DSA verifier.
Admission, current reads and archived reads check the signing root and
native authority against the initialized image. A separately signed
receipt for the same store and image under a different root failed
the archive test even after its enclosing digest was recomputed.

Terminal restore evidence also binds the image at publication to the
image recorded before irreversible loss. The signer and creation scope
must agree. A clean adoption can advance the boot generation and proof
version. A directly succeeding boot must name the published predecessor.
The stripped Debug metadata suite reopened classical and hybrid images
with a successor root enrolled. It rejected a different root's valid
signature, a changed predecessor and a proof downgrade. The tests use
durable enrollment records. Live voter rotation still needs a drill.

SQL target retry and directory reads apply the same continuity checks.
The 82 stripped Debug metadata tests included two hybrid adoptions of a
cold-reopened classical image. Five independently signed ML-DSA-87
receipts failed the retry read for an incorrect predecessor, a changed
descriptor fingerprint, a reused process identity, a conflicting receipt
for the same boot or a missing adoption. Across nonconsecutive boots
the check compares retained identities, physical pins and versions.
Overwritten intermediate receipts cannot be reconstructed.

The focused Debug suite checks hybrid admission, lost-reply retry,
snapshot retention and cold recovery with missing or corrupted evidence.
The stripped Debug CLI `89e2df812d54` also passed the four
[standalone unlogged lifecycle cases](e2e/antfly/test_sql_unlogged_lifecycle.py)
on encrypted APFS. Those standalone cases exercise clean restart and
process loss without establishing cluster-wide hybrid enrollment.

#### Encrypted UNLOGGED relations

The catalog's SQL persistence descriptor selects a distinct authenticated
directory marker for stores without a row WAL. The primary, change journal
and configured LSM indexes retain encryption of runs and manifests. A
logged mount rejects the marker. Disabling an ordinary protected store's
WAL still fails. Seven managed directory tests passed, including cold
reopen after rewrapping the directory key.

On encrypted APFS, stripped Debug CLI `08aab3dd8757` passed the protected
Raft and QuePaxa [boot tests](e2e/antfly/test_sql_boot_enrollment.py).
Each six-process cluster initialized one image before ML-DSA-87 enrollment
and another afterward. After metadata failover and a clean owner shutdown,
both primaries and their change journals had key envelopes and protection
markers with no row WAL. Reopening retained both rows and adopted both
images under version 2. A cold metadata majority including the voter that
missed adoption recovered the same enrollment and receipts.

**Owner crash recovery.** Stripped Debug CLI `ddaef7af8bd5` passed the
extended protected cases on encrypted APFS. Run the boot tests with
`ANTFLY_E2E_QUEPAXA=1` to exercise both backends. After the third metadata
voter returned, killing the data owner forced an unclean boot under the
same enrollment pin. Both UNLOGGED tables reopened empty with new table
IDs, new physical roots, data generation 2 and version 2 initialization
receipts. New writes survived a subsequent clean restart. This drill uses
a single build throughout and keeps voter identities
fixed.

QuePaxa sends native recovery and lost-target cancellation through the
authenticated internal job endpoint. A worker must still hold the current
work generation. The probe rejects missing and mismatched grants and
returns HTTP 409 for an attempted reset of a healthy boot. Hybrid restore
receipts require the SQL proof decoder for the current membership.
Validation reads pin the hidden target through its restore plan and scope.
The native owner checks the physical pin against the current initialized
image. Resolution and acknowledgments use the same scoped descriptor as
transaction preparation.

**SQL owner recovery on encrypted volumes.** From the repository root,
run the protected SQL cases against both Raft and QuePaxa with

```sh
PYTHONPATH=scripts zig/e2e/antfly/.venv/bin/python -m recovery.local_transport \
  --focus encrypted-sql-owners --binary zig/zig-out/bin/antfly
```

All 16 cases passed on stripped ReleaseFast package `01650b121fd0` with
encrypted APFS. They cover boot pins through metadata failover, distinct foreign-key
owners, voter replacement and five combinations of private owner loss per
backend. The fixture checks that the cluster root, voter directories and
configured keyrings resolve onto the disposable encrypted disk before
and after the scenario. The Raft cases enable primary, transfer, snapshot
and WAL protection. QuePaxa also protects metadata. Fixture keys are
synthetic and local to the test disk. Production KMS isolation requires
separate qualification. The release selection excludes the Debug-only
pre-stamp crash injection.

The current replacement drill rotates five directory envelopes per incoming
voter. These cover both table primaries, both change journals and the API
transaction session store. Each store retains its identity, changes its
envelope digest and rejects the old keyring. The Raft WAL keeps its own
keyring. The boot drill creates both UNLOGGED images after enrollment and
checks that repeating enrollment preserves the verifier and first receipt.

**Replacement data voter.** Stripped Debug CLI `af254d246378` passed
`test_enrolled_owner_becomes_encrypted_replacement_voter` on encrypted
APFS with Raft and QuePaxa. Each cluster used three metadata voters and
four data nodes. The incoming data voter already owned an ML-DSA-87
enrolled UNLOGGED table. A live drain replaced one voter in the replicated
document group. With the incoming node stopped, the test rewrapped four
primary and change-journal envelopes, rejected the previous key and
restarted only two data nodes. That quorum recovered the existing
document and committed another. The SQL row, pin and root survived.
The test scanned the stopped incoming node's data, replica and snapshot
directories for both document markers in raw and base64 form.

Raft required the separate WAL keyring for that scan. With only primary,
apply and transfer protection, a marker appeared in a consensus WAL run.
The drill checks rejection of the wrong WAL key and owner at envelope
verification. It does not rotate the WAL key. Signed SQL group reports
and ordinary Raft inventory updates share one publication cursor. A
directly consecutive signed update for a separate group can preserve the
previous inventory base. QuePaxa can use complete WAL history before
protocol 119 enables protected native snapshots. A mandatory snapshot
still requires an available protected image. This drill keeps metadata
membership and software versions fixed.

Raft and QuePaxa use a shared storage image classifier. The QuePaxa
file and memory readers require agreement between the snapshot format,
witness protection and storage image. A valid package MAC alone cannot
authorize a plaintext image paired with a protected witness.

### Local Kubernetes recovery drills

Use a disposable kind cluster with two workers and a control plane, such
as Colony's `kind-config.yaml`. Use synthetic data and the default local
`standard` StorageClass. Each drill obtains an isolated kubeconfig from
kind, creates its own namespace and deletes it on exit. These drills use
no provider credentials. Run from the repository root with a local
image built for the nodes. For Linux arm64 workers on Docker Desktop use

```sh
(cd zig && zig build antfly --cache-dir ../.zig-cache --prefix-exe-dir bin/linux-arm64 \
  -Dtarget=aarch64-linux-gnu -Doptimize=Debug -Dstrip=true -Dcpu=baseline \
  -Dmetal=false -Dcuda=false)
binary_sha256=$(shasum -a 256 zig/zig-out/bin/linux-arm64/antfly | cut -d ' ' -f1)
image=antfly-recovery:local
docker build --network=none -t "$image" -f - zig/zig-out/bin/linux-arm64 <<'DOCKER'
FROM debian:bookworm-slim
COPY antfly /usr/local/bin/antfly
DOCKER
kind load docker-image "$image" --name "$CLUSTER"
uv run --no-project --python 3.12 python scripts/kind_encrypted_recovery.py --cluster "$CLUSTER" --image "$image" --binary-sha256 "$binary_sha256"
uv run --no-project --python 3.12 python scripts/kind_encrypted_voters.py --cluster "$CLUSTER" --image "$image" --binary-sha256 "$binary_sha256"
uv run --no-project --python 3.12 python scripts/kind_encrypted_data.py --cluster "$CLUSTER" --image "$image" --binary-sha256 "$binary_sha256"
uv run --no-project --python 3.12 --with cryptography python scripts/kind_encrypted_volumes.py \
  --cluster "$CLUSTER" --image "$image" --binary-sha256 "$binary_sha256" --shards 3 >kind-volumes.json
PYTHONPATH=scripts uv run --no-project --python 3.12 python -m recovery.kind \
  kind-volumes.json --audit kind-volume-recovery --binary-sha256 "$binary_sha256" --shards 3
```

Save stdout separately from progress messages on stderr. The last command
rechecks a single JSON report offline against the separately supplied build
digest and drill name. It also accepts `kind-lite-recovery`,
`kind-catalog-rotation` and `kind-data-rotation` for the corresponding
drills. It rejects duplicate fields and mismatched recovery stages. A
`consistent` result establishes internal agreement only. Preserve reports
in a trusted location and authenticate their provenance separately. The
verifier cannot establish freshness, independently identify a deployed
cluster or authorize key retirement from this evidence.

[Rotation receipt verification](../scripts/recovery/kind_receipts.py)
reconstructs the expected store paths and owners for each voter. It checks
the shared WAL incarnation, application and group, the per-voter root,
the successor key references and the old-key rejection results. It rejects
duplicates across the catalog and data inventory. At cold reopen the drill
derives each data root from its on-disk checkpoint and compares the owner
and envelope hash with the rotation receipt. The volume report also
links every source PVC to the rolling inventory and requires distinct
replacement claims, physical volumes and sealed archive digests.

The stripped Debug Linux arm64 binary with SHA-256 prefix
`ac7a6f05c90b` passed the Lite drill on a three-node kind cluster with
Kubernetes v1.37.0. The drill checked the binary digest against the build
and verified the restored file and document after the replacement
archive key was removed from the cluster.

The six-volume kind drill passed with the stripped Linux arm64 Debug
binary from `03f450d092` (SHA-256
`9dfb7c70c826db030a9a96bec8b9099828776f6de85181234764b229910ecfab`).
It rotated 18 data stores, including one session store per voter, and
six catalog stores. The drill checked all 24 distinct store identities
and compared the envelope hashes from authenticated rotation receipts
with the files on cold reopen and again on six replacement volumes.
All three data voters reopened in isolation. After quorum recovery and
a further write after volume restore, every voter read all nine rows.
Hosted IAM, KMS and snapshot retention require separate qualification.

The three-shard repeat used Linux arm64 binary `528413720ade` and the
role-aware receipt verifier. It rotated 42 data and six catalog envelopes.
Each isolated data voter read 21 rows. The drill restored all six volumes,
verified all 48 envelopes and reached 27 writes including three after
restore. Offline replay accepted the three-shard inventory and rejected
the same report with an expected shard count of one. This used local
kind storage and a different binary from the macOS vector recovery tests.

The older 15-store measurements below predate session encryption.

The first six-volume run timed out on table creation. The data and volume
drills now wait for a linearizable catalog snapshot with live status reports
from all three data voters before submitting that write. A fresh run with
the same pinned package verified rotation of 15 data stores and six catalog
stores. Each data voter reopened independently and read all seven rows.
After a new quorum write, the drill archived all six PVCs, replaced them
with six distinct claims and backing volumes, and restored them. All data
voters read the nine rows after the final write. This local drill used
synthetic encrypted archives and the kind storage provisioner.

The [Lite drill](../scripts/kind_encrypted_recovery.py) writes an encrypted
archive, removes the writer pod and key, and rotates the archive data key
in a second pod. A third pod restores the rekeyed archive from a read-only
mount onto a fresh PVC. The final pod mounts only the destination PVC and
file key. It verifies a known document and checks the entire closed file.
The [drill library](../scripts/recovery/drills.py) uses the same document
identity and digest check on kind, GCS and S3. Keyless Lite status must
exit with code 1, emit no data and report `LiteFileKeyRequired`. A missing
file, unrelated error or failed process cannot establish key enforcement.

The kind Lite receipt includes both authenticated archive descriptors
and seven rejection checks. A wrong source digest must prevent the
rotation pod from publishing a successor. The recovery pod must reject
the successor when given the original digest, then restore it with the
verified successor digest. The other checks cover both directions of
the key swap, a torn successor and the wrong or missing destination key.
Offline replay requires different stream IDs and ciphertext digests
and checks the exact rejection diagnostics. Regenerate earlier receipts
that omit these checks.

The stripped Linux arm64 Debug binary `c5076a2202f5` passed the four-pod
drill and offline receipt replay on a disposable single-node kind cluster.
This verifies pod and volume replacement on one host.

The kind report hashes the complete canonical JSON source for
`document_sha256`. Older kind reports
hashed only the marker string. The local packaged CLI test removes the
source file and writer key before restoring with independent archive and
destination keyrings. This exercises the cloud restore path after download.
Provider identity, permissions and object retention require separate drills.

The [QuePaxa catalog drill](../scripts/kind_encrypted_voters.py) uses three
voters on distinct nodes and rewraps the journal and metadata projection
on each PVC. It checks catalog writes during each outage and compares
table identities after rejoin. It then stops the entire catalog,
removes the old key Secrets and reopens the three original PVCs in
recovery mode. Every endpoint must return the same name-to-ID mapping
before the drill creates one more table.

Stripped Linux arm64 Debug package
`32720b3e51d5` passed both drills on three kind nodes. All six catalog
stores retained their IDs and rejected their former keys. Seven writes
succeeded, including one during each voter outage. The Lite drill also
rejected an archive requiring the old key and a truncated archive before
publication. The follow-up package `66803e7d29d0` passed both drills
with strict version 1 descriptors. The [shared verifier](../scripts/recovery/kind.py)
matches each key and store owner and checks that rewrapping preserves
the store ID, index enrollment and required WAL cipher.

The [data drill](../scripts/kind_encrypted_data.py) and volume drill default
to one shard. Pass `--shards 3` to exercise three ranges on three QuePaxa
data voters alongside three catalog voters. Supply the same count to
offline replay to reject evidence from a different topology. Each batch
writes one document per range, including when a data voter is offline.
The drill checks contiguous range boundaries, placement and group order.

Two successive pods rewrap the root apply store and transaction session
store once per data voter. Each shard adds a WAL, group apply store,
table primary and change journal. The three-shard drill checks 42 data
envelopes and six catalog envelopes. The replacement voter starts with
the new keys. Volume recovery enumerates directory envelopes on disk
and compares the complete set of paths and hashes with rotation receipts.

Public reads can route to a different replica. Before the first rotation,
after each of the three data and three catalog rotations, and after cold
recovery, the drill also reads every expected row locally on each data
voter. It checks the shard group and placement, all six original PVC
UIDs and the catalog table identities before proceeding. Both drills
reject duplicate store IDs before advancing to another voter.

For both catalog and data voters, the `prepare-rotation` init container
authenticates every predecessor without changing an envelope. It prints
an inventory marker and exits with code 77. A rotation worker verifies
the exit, marker, pod specification and original receipts. It writes
only selected inventory fields, the preparation pod UID and the plan
digest to an immutable ConfigMap. The plan binds the binary, targets,
voter, PVC UID and three pod manifests. A resource-version-conditional
PVC annotation pins the digest of the record and ConfigMap UID. Before
that pin exists, recovery requires the original inventory pod and
matching receipts. Recreating the ConfigMap after pinning fails closed.

[The local drill](../scripts/recovery/kind_rotation.py) terminates a
separate worker after ConfigMap creation, PVC annotation, inventory pod
deletion, interruption after the first rewrap and replacement pod creation.
Each fresh worker receives the plan and reads recovery state from
Kubernetes. The injected interruption pod exits with code 78 before the
voter can start. Deletion uses a Kubernetes UID precondition. Workers
check the PVC, Secrets, mounts, image and commands against the plan
before accepting an existing pod. For every envelope, including the
first, the final init container rewraps only if the predecessor still
authenticates. Every store must reject the predecessor and authenticate
with the successor. [Offline tests](../scripts/test_kind_recovery.py)
also interrupt the CLI after each write and retry from stored envelopes.

The `rotation_restarts` array binds each voter to its original PVC UID,
checkpoint digest and three distinct pod UIDs. The verifier checks
uniqueness across voters and compares every rejoin with the same PVC
inventory. After collecting each init container log by pod name, the
drill checks its UID and termination status again. It rechecks both the
immutable checkpoint and the PVC pin after the interruption and final
logs, and before creating a replacement. A terminating pod, checkpoint
or PVC cannot establish recovery. The interruption marker must be the
last line, and predecessor rejection requires exit 1 and a final storage
CLI diagnostic ending in `(error.Unavailable)`. Offline tests exercise
pod replacement during each log read, checkpoint replacement and loss
of the final PVC pin.
These checks assume a trusted Kubernetes control plane and
restricted access to the PVC annotations, pods and Secrets. The drill
keeps the supervising harness alive. It does not exercise Colony
controller failover or recovery after loss of the namespace.

On three local kind v1.37.0 nodes, stripped Linux arm64 Debug package
`9dfb7c70c826` passed the catalog and six-voter volume drills with all
five worker exits per voter.
The catalog drill completed eight writes, three during outages. The
volume drill verified 18 data and six catalog rewraps, read seven rows
on each isolated data voter, restored 24 envelopes on six new PVCs and
completed nine writes including one after restore. These runs used the
previously built Linux package and synthetic keys. They do not qualify
a hosted cluster or a production controller restart.

The `rolling_checks` array records each completed rejoin in order with
the voter, PVC UIDs and table count. The data drill also records the
group and local row count per voter. These observations cover a local
rewrap exercise. Retirement still requires independent successor-only
recovery evidence and retained dependency reconciliation.

For the isolated recovery phase, the drill deletes the generation-one
data key Secrets. It then starts one data pod at a time with its
original PVC and replacement keys, without the rotation init container.
The catalog remains online. Each voter must read every expected document
through its local group endpoint while both data peers are absent. The
report records the PVC UID and row count per voter in
`isolated_reopens`.

With all data pods stopped, the drill stops all three catalog pods and
checks that the namespace contains no pods. It deletes the old catalog
key Secrets and starts the catalog alone in recovery mode. It checks
each original PVC UID, all table identities and the shard placement
before restarting the data tier. Finally it commits one more document
and checks all three local projections and shard placement. The report
separates `catalog_rotations` from data `rotations` and records the
recovered catalog PVCs and table count in `cold_catalog`. This scenario
retains the volumes, cluster credentials and snapshot transfer key. Loss
of the volumes requires a separate backup restore.

The [volume replacement drill](../scripts/kind_encrypted_volumes.py)
runs the combined drill, then stops all six processes again. It uses
read-only mounts in helper pods without database keys to capture the
offline files with GNU tar and gzip. The local runner seals each copy
with AES-256-GCM before writing it to a temporary directory outside
Kubernetes. It binds the cluster incarnation, voter and source PVC UID
to each copy. Capture has a 90-second deadline covering both reads and
producer exit. The runner releases each compressed input before reopening
the sealed copy and compares plaintext digests. Before deleting any
claim, it rechecks all six archive lengths and digests and the complete
PVC-to-volume mapping. Each deletion carries a UID precondition. Each new PVC must have a new UID and
bind to a different physical volume from every source. Restore helpers
follow the same per-role pod anti-affinity as the database processes.
This puts the three catalog volumes on distinct nodes and does the
same for the three data volumes when using local-path storage.
The drill verifies the extracted files against the authenticated copy
before launching the catalog and then the data voters. It checks local
reads and requires another write to reach all three projections. It
checks all restored PVC and volume bindings before and after that write.

These physical copies are disposable test fixtures bounded to 128 MiB
compressed per voter. The archive key lives only in the running test.
The drill retains the namespace, services, identity Secrets and current
keyrings. It tests loss of all six database volumes within that cluster.
Portable backup compatibility, long-term key escrow and recovery in a
new Kubernetes cluster require separate evidence.

The streaming drill passed on three local kind nodes using the existing
stripped Linux arm64 Debug package `9dfb7c70c826`. Six sealed copies
totaled 1,616,032 bytes. All 24 envelopes verified on fresh PVCs and
the ninth write succeeded after recovery. Offline replay also passed.

A separate three-shard run used the earlier Linux arm64 development
binary with SHA-256 prefix `368cb966c08d`. Each isolated data voter
read 21 rows. The six sealed copies totaled 5,140,708 bytes. All 48
directory envelopes matched after restore. The drill wrote 27 rows
in total, including nine while a voter was offline and three after
volume replacement. Replay accepted the three-shard report and rejected
it for a one-shard target. This run predates the latest QuePaxa split
proof decoder and does not qualify that change.

The larger measurements below use synthetic data outside the cluster.

The [volume helper](../scripts/kind_encrypted_volumes.py) streams capture
into the existing AES-256-GCM format. It uses the voter, cluster incarnation
and source PVC identity as associated data. Restore reads up to 1 MiB at a
time into a [temporary encrypted spool](../scripts/recovery/spool.py).
The spool reader becomes available only after the complete stream passes
size, tag and any supplied receipt checks. Extraction and comparison each
rewind the verified spool and feed tar over a pipe with a 90-second
deadline. Allow extra disk space for one encrypted spool per active
restore. The temporary key is independent of the archive key.

On Python 3.12.11 with cryptography 51.0.1, `tracemalloc` around
`unseal` and a plaintext digest measured these peak Python allocations.
The streaming test supplied the retained ciphertext receipt and compared
the plaintext digest with the input. The baseline held the entire
ciphertext and plaintext together.

| Compressed fixture | Previous | Streaming |
|---:|---:|---:|
| 1 MiB | 2 MiB | 3.0 MiB |
| 16 MiB | 32 MiB | 3.3 MiB |
| 64 MiB | 128 MiB | 3.3 MiB |
| 128 MiB | 256 MiB | 3.3 MiB |

Streaming seal used about 1 MiB of traced memory with a preallocated
1 MiB input block. A separate 128 MiB synthetic pipe test measured
5.0 MiB peak across capture, seal, unseal and both output passes. Each
receiver checked the SHA-256 digest of its input. These measurements
exclude subprocesses, native allocations, filesystem caches and the
database engine.

Stripped Linux arm64 Debug package `615c5863fcb1` passed the Lite drill
and both rolling drills. The six catalog and fifteen data stores
retained their identities. The verifier required the old key to report
`error.Unavailable` followed by a successful open with the replacement.
Each rolling drill completed seven writes, including three during
outages. A repeat on three kind nodes with the same package verified
three, five and seven rows on every data voter after successive data
rotations and seven throughout catalog rotation. These results apply
to that binary only. The data drill then recovered all seven rows
independently from each of three distinct PVCs and verified the eighth
write locally on all voters after rejoin. The standalone catalog
recovered seven table identities and accepted an eighth table creation
after restart.

This build increases the private catalog HTTP handler stack reservation
to 32 MiB on Linux Debug after a registration stack overflow on the
six-pod fixture. Release settings retain their previous defaults.

Keep these local results separate from operator reconciliation, fleet
retirement, cloud volume encryption, IAM and retained provider backup
evidence.

### Operator and hosted acceptance

Colony's operator already resolves backup and restore storage through
named server connections and selects each PVC's StorageClass. Wire the
encryption policy into those existing reconciliation paths. The current
restore controller passes `--wait` to the CLI and reports completion from
the Kubernetes Job condition. For an encrypted recovery drill, submit
without `--wait` and use a stable restore `--idempotency-key` for retries
of the same request. Retain Antfly's opaque `job_id` as a string in
status and reconcile that job until it reaches a terminal phase.
Bind the verified archive identity to the result. Before reporting the
drill as verified, require `phase` to be `succeeded`, both
`published_table_count` and `completed_table_count` to match the expected
table count, and `durability_pending_table_count` to be zero. Record a key
wait as a recoverable condition while the Antfly job is still pending.
[Colony restore controller](https://github.com/antflydb/colony/blob/2d9f74b25c612e23fc2e89f951e8a636583e5a18/go/pkg/operator/controllers/antfly/antflyrestore_controller.go) ·
[Observe an Antfly restore job](../docs/reference/backup-preflight.md#resume-observation-of-an-admitted-restore)

The stripped macOS arm64 package `1358df97f31e` passed 13 restore
cases. A CLI timeout preserved the admitted job ID for read-only
observation. Encrypted portable recovery reported the same job's durable
publication and completion for document and relational tables in both
directions between Raft and QuePaxa and when migrating plaintext QuePaxa
tables to fresh encrypted QuePaxa clusters. The Raft recipients used
encrypted APFS. Mixed-table portable, native, and legacy-tree restores
reported both tables complete after coordinator and voter crashes.
[CLI timeout test](e2e/antfly/test_cli.py) · [Cluster restore tests](e2e/antfly/test_backup_restore.py)

Retain the captured directory owner for every protected shard alongside
the immutable archive identity in the trusted recovery catalog. The
operator supplies those bindings when verifying the retained native
primary with its mounted recovery keyring. A retained native AFE audit
authenticates the archive digest and checks both its outer wrapping key
and its protected primary envelopes directly from the archive. The operator
can run a physical checkpoint audit with read-only access to the AFE and its
key material. Cipher retirement
uses the authenticated formats of each captured primary manifest and run
and of the classified index artifacts. Exact-vector, source-vector, and
posting WAL auditing binds records to the generation and commit boundary
from the retained authenticated `CURRENT` file. It audits each extent
and leaves unreferenced WAL files unclassified. The
HBC posting `AUTHORITY` marker counts as a control without a payload
cipher only after its MAC verifies against the enrolled posting scope. A
native bundle with unclassified files can still prove a known dependency. A scan with no matches leaves
the copy unverified while those files remain unclassified. Cipher
clearance also requires complete projection, control, WAL extent and
record counts for every shard, including zero counts. Independent audits
of identical native archives must agree on their per-shard cipher
inventories. Identical checkpoints must agree on manifest and run
ciphers. A mismatch blocks fleet clearance.
[Native primary retirement evidence](../docs/reference/backup-preflight.md#check-a-retention-inventory-before-retiring-a-wrapping-key)
Use the provisioned volume and snapshot identities to check the effective
KMS policy. The Colony CRD declares `ebsEncrypted` and `ebsKmsKeyId` and
validates their combination. The PVC controller reads the requested
StorageClass independently of those fields. Colony provisions the
approved class and key policy. To enforce that policy, the operator must
check the selected class before provisioning and verify the encryption
and key on the bound volume before admitting a replacement voter. A
StorageClass change for an existing cluster requires replacement storage
and a verified recovery.
[Operator backup and restore](https://github.com/antflydb/colony/blob/main/go/pkg/operator/docs/operations/backup-restore.md) ·
[Operator storage](https://github.com/antflydb/colony/blob/main/go/pkg/operator/docs/operations/storage.md)

Colony owns hosted volumes, snapshots, buckets, KMS, workload and recovery
identities, and cloud retention. The backup writer and recovery identity
have separate permissions. Production drills must recover retained
copies with the deployed recovery identity and record evidence for the
provider and proxy connections. Before retiring a key, reconcile Antfly's
live and retained key dependencies, the operator's voter recovery results,
and Colony's cloud copies and recovery permissions.

For hosted tenant backups on GCS, Colony's JobsAF owns scheduling and
retention. Pulumi provisions the bucket, and JobsAF grants access to the
tenant's managed folder through Workload Identity. The operator's backup
CRD remains an entry point for operator-managed clusters. Use one scheduler
per installation. The hosted path retains native objects and a downloadable
ZIP, and GCS soft deletion can retain them beyond application expiration.
Record both copies, including retained object generations, in the recovery
inventory. Run the [native copy and ZIP check](../docs/reference/backup-preflight.md#verify-a-colony-native-backup-and-its-downloadable-zip)
against the retained inventory before an isolated native restore.
[Recovery evidence hashing](../scripts/recovery/evidence.py) feeds canonical
JSON to SHA-256 incrementally for Lite documents, managed probes and rolling
receipts. In a local Python 3.12 check, a 16 MiB ASCII field took 16.1 MiB of
peak traced allocations during hashing, down from 36 MiB. For 16,384 rows
with 1 KiB text fields, peak traced allocations fell from 32.7 MiB to
about 6 KiB and CPU time rose from 41 to 65 ms in one run. These measurements
exclude the already decoded input. The encoder can still allocate a whole
string and sort all keys of an object. They do not measure database restore
RSS. The [fixture file checks](e2e/antfly/recovery_files.py) scan for markers,
compare retained copies and hash archives in blocks.

The [recovery spool](../scripts/recovery/spool.py) protects the local ZIP
scratch file with independently authenticated blocks under a per-download
key. Only a complete download matching the pinned length and SHA-256
reaches the ZIP parser. The spool cannot be resumed after process exit.
Local [native-copy tests](../scripts/test_verify_gcs_native_copies.py)
checked raw scratch bytes, seeks across block boundaries, reordered and
truncated blocks, and failure without the encryption library. A synthetic
single-member ZIP stream on macOS ARM64 recorded process peak RSS of
37.3 MiB after 16 MiB of payload and 43.3 MiB after 256 MiB in the same
process. This includes the local producer and a two-chunk queue. ZIP
directory memory still depends on the number and length of file names.

If the deployment promises
confidentiality after download, require Antfly archive encryption for the
downloadable payload and demonstrate a restore independently of the bucket.
[Colony managed backup lifecycle](https://github.com/antflydb/colony/blob/336e380b2/docs/cloud/managed-backup-gcs.md)

Include [Compute Engine disk and snapshot evidence](../docs/reference/backup-preflight.md#check-compute-engine-disks-and-snapshots-before-cloud-kms-retirement)
for projects that store replicas or retained disks. Pin the independent
resource inventory and the full list of snapshot regions. Report recovery
of the snapshots separately from their key dependencies.

For supported envelopes, use the version 1 `key_dependency`
[descriptor](pkg/antfly-embedded/src/common/secret_record.zig). It records
the role, scope, member, revision, key reference, provider version when
known, wrapping cipher and recovery requirement. A null provider version
means that the authenticated key ID is opaque. The artifact revision does
not identify a provider key version. Retain the separate payload cipher
because a rewrap preserves the payload.

Ordinary Raft snapshot verification and rewrap expose the outer
snapshot descriptor. With transfer verification enabled, the CLI also
reports `transfer_dependencies` for the payload and each present native
primary, frozen checkpoint and witness. The transfer scope, Raft group
and index identify the payload. The witness additionally binds the
authenticated materialization ID. The two checkpoints use separate
directory owners. Retain each role even when provider IDs coincide.
Fleet reconciliation compares the descriptors and materialization across
identical logical snapshot digests, including after WAL rewrap.

The descriptor pin requires all present transfer roles whenever transfer
verification is requested. Pin `raft_snapshot_transfer_scopes` as well
to require transfer coverage. An outer descriptor alone cannot establish
that coverage. Keep manifest, run and payload cipher checks separate
from envelope cipher checks.

The [retained inventory writer](pkg/antfly/src/raft/storage/retained_dependency.zig)
uses the same authenticated dependency for the nested descriptor and flat
wrapping key ID. Standalone and physical primary reports share the file
and field projections. The physical scan takes all four dependencies
directly from the verified snapshot and keeps their identities in the
scan arena. JSON serialization happens at the report boundary.
The local collector and fleet reader reject cipher layers that the role
does not carry, even in a key-only audit. For example, a single-record
manifest cannot declare a separate envelope cipher.

To compare native and packaged inventory, build the candidate CLI first.
From `zig/`, run the following command and check for both
`packaged retained cohort inventory verified` and
`packaged retained cohort rejection verified` in the test output.

```sh
ANTFLY_RETAINED_TEST_CLI="$PWD/zig-out/bin/antfly" \
  zig build antfly-managed-raft-recovery-test -Doptimize=Debug -Dstrip=true -j1
```

On macOS arm64 the stripped Debug CLI `e1fc8e97971c` matched the native
inventory byte for byte and rejected a damaged primary without emitting
an inventory. The native suite also checked file and field ciphers,
the three ordinary directory owners, and cohort selection records.

Raft cohort snapshots expose separate descriptors for the outer snapshot,
manifest, projection and primary. Rotation captures contain the latter
three. Selection records carry one selection descriptor. The retained
key verifier checks every role against its own authenticated member.
The outer member commits to owner, index and term. The projection uses
scope, group and index. The manifest adds term and donor, and the primary
also includes the cohort digest. Selection binds the group, enrollment,
cohort and file ID. Use `--require-key-descriptors` and the fleet
`key_dependency_version` pin after updating readers. Legacy reports
without descriptors require an unpinned policy. A partially described
cohort always fails.

For Lite files, `backup inspect` reports the authenticated file ID as
the descriptor member. The page suite selects the scope. Both scopes use
revision 1. Rewrapping can change the envelope cipher independently.
The [shared inventory reader](../scripts/recovery/key_dependency.py)
checks both identifiers and ciphers and rejects unregistered formats.
For native primary archives, require one backup stream descriptor and
one directory descriptor per encrypted shard. Reconcile each group with
the owner in `native_primary_owners`. Partial descriptor sets fail even
without a version pin.

The shared GCS and S3 drill records the restored Lite descriptor after
a full scan. A pinned GCS recovery requires both the retained stream
and restored file descriptors. The temporary destination is deleted
after verification. Its key does not become a retained backup dependency.

When managed S3 and GCS recovery receipts share the same checks file
digest, they must agree on the probe count and the managed and ordinary
table lists. Table order and archive version can differ. A conflict
leaves the affected scopes unverified and withholds the fleet dependency
manifest. This comparison checks the consistency of the receipts. Each
drill must still run the pinned probes against its own restored data.

Physical generation and ordinary-state reports identify wrappers by both
role and path. Match the WAL owner and both apply-directory owners to
the independent inventory. Match each snapshot's four descriptors to
that path's cut, and the generation manifest to its base cut. Reject
duplicate or missing paths and partial sets of descriptors. A generation
with one snapshot has ten wrappers. An ordinary state without snapshots
has three. Each additional snapshot contributes four.

A managed primary has file and field dependencies, both when retained
separately and when included in a physical generation. The file key
reference belongs to the inner provider envelope and its cipher is
`scope_cipher`. The file identity binds the primary binding and file ID.
Revision 2 identifies AES-256-GCM pages. The field member hashes the document or column scope, a
zero byte, the binary binding and the binary file ID. Keep the outer
envelope, page and field-value cipher checks separate from both provider
dependencies.

For rolling rotation, include `voter_recovery.rolling` in the
[fleet plan](../docs/reference/s3-storage.md) starting at version 4.
Pin membership, quorum per consensus group and restart order. Require
operator evidence of replacement-only recovery on every voter and a
second round of direct reads after the final restart. Pin each voter's
exact successor key set with `voter_recovery.rolling[cluster].keyrings`
to reject extra keys as well as missing keys. Include pending voters.
Version 3 resume checkpoints bind retirement blockers to the evidence.
Regenerate earlier PR checkpoints before resuming.

For fleet retirement use a version 3 through 9 plan with independent inventory files
for local, EBS, AWS Backup, S3 and GCS scopes. The verifier hashes each
inventory and reconciles its retained resources against the report within
the audit window. An omitted copy fails reconciliation even when the report
repeats the expected digest. The [shared archive verifier](../scripts/recovery/archives.py)
compares byte-identical local archives, native repository blobs, S3 versions
and recovered GCS generations. Their format, stream ID, outer wrapping key,
managed table key assignments, reported ciphers, payload type and byte count
must agree wherever observed. Older reports can omit payload type and size.
Pinned native repository audits require one catalog and at least one shard,
with a distinct path, authenticated stream ID and content digest per object.
The number of descriptors must match the verified object count. An incomplete
or conflicting set leaves the audit unverified and blocks key retirement.
Pinned cloud restore receipts always supply both. Repeated Lite restores of
the same archive must yield the same document count, even when their probe
documents and temporary destination keys differ. S3 storage encryption is
compared per bucket, object key and version, so separate copies can use
different KMS settings.

Set `fleet_retiring_archive_ciphers` on a version 3 through 9 plan to
reconcile cipher dependencies across local artifacts, S3 versions and
GCS archive recoveries. The [retirement verifier](../scripts/verify_key_retirement_evidence.py)
rechecks the original scope verdict and independently evaluates each
fleet target. A positive match blocks retirement. Missing evidence for
any other target keeps the plan unverified and preserves known matches.
The packaged local drill checks distinct references for the original
Lite file and two byte-identical portable archives. A packaged mixed
archive drill also compares protected document and relational reads,
their key descriptors and the ordinary table inventory across the local
drill and both provider adapters. Cloud cases use
fixtures. See the [fleet plan instructions](../docs/reference/s3-storage.md)
for coverage requirements and rolling checkpoint behavior.

The [retirement target index](../scripts/recovery/retirement_targets.py)
matches provider dependencies for individual audits and fleet reports.
Compute Engine disk and snapshot details can supply a missing version for
the same Cloud KMS key. A changed family or a missing or changed listed
version makes the evidence incomplete. A versioned policy requires an
explicit version component. An object generation or snapshot ID cannot
supply the key version.

EBS and S3 inventory reconciliation requires immutable default key ARNs.
The [EBS verifier](../scripts/recovery/ebs.py) also recognizes the reserved
AWS-managed default. A resolved alias must identify the audited account
and region. An unprovisioned default must explicitly report
`alias/aws/ebs` and no target. A missing or malformed associated key
blocks EBS snapshot verification. These checks use local provider fixtures.
Hosted recovery still requires independent evidence.

Rerun older S3 audits that lack the authenticated stream ID in `object_id` before
using them in version 3 through 9 plans. Local native primary archives must
also agree on each group's wrapping key. Identical retained Lite files must report the same file
ID and wrapping key. New local audits also require a nonnegative integer
document count from a complete scan. For matching file digests, the
fleet verifier compares counts across local mirrors and restored Lite
files from provider drills. Conflicts leave both scopes unverified and
withhold the dependency manifest. Older audits without counts contribute
no count evidence. In versions 3 through 9, AWS Backup inventories
must agree on the key for each shared recovery point ARN. For EC2 snapshots
the primary key must also agree with the EBS inventory for the same region,
account and snapshot ID. When the ARN omits the account, the verifier uses
the owning vault's audit account. EBS associated keys remain separate
dependencies. Conflicting evidence blocks clearance across the fleet
while preserving reported dependencies. S3 storage keys can differ
between copies. Version 2 checks fleet keys but relies on
the auditor for inventory coverage. Version 4 additionally checks an
independently pinned operator report against the planned voter roster.
It binds each cold reopen, local read and quorum result to the rollout
and each live directory store to its audited envelope and replacement
key. A missing recovery result blocks every key. The plan owner still
supplies the full roster and scope list. No version initiates key
destruction. On encrypted APFS, stripped Debug CLI `99310c5178bd`
passed version 4 reconciliation after both document and relational
QuePaxa rotations. The drills verified cold local reads and six
replacement envelopes across three voters. The retained primary
still required the previous key, so both runs blocked retirement.
Stripped Debug CLI `446138dab685` repeated both drills on encrypted APFS
with the directory and an independently encrypted native archive in the
same inventory. Both retained copies blocked retirement of the original
table key after all six live envelopes moved to the replacement. The
verifier checks the owner and key for each identical primary envelope
across standalone copies and archives, even when the outer wrapping
keys differ. Both drills then exercised independent retirement decisions.
Rewrapping the archive preserved its stream ID and inner primary
evidence. After replacing the test copy and cold-opening all three
voters, version 4 reconciliation cleared the old transport key in that
inventory and still blocked the table key. Both drills passed again
with stripped Debug CLI `248ef94e5279` on encrypted APFS after enabling
stream ID reconciliation. The S3 tests used simulated AWS transfers
and the packaged CLI to authenticate downloaded archives.

Version 5 also requires an independently pinned recovery report for each
retained local backup and S3 archive version. It checks the source,
inventory digest, content digest, recovery identity and time of restore,
cold reopen and data verification. The verifier consumes trusted operator
observations. Provider recovery still needs deployment evidence.
[Recovery report format](../docs/reference/s3-storage.md#reconciling-retirement-evidence-across-storage-scopes)

On encrypted APFS, stripped Debug CLI `ac6659a51c14` passed the document
and relational QuePaxa rotation drills. With all six live envelopes
verified, an empty backup report blocked every key. Each drill restored
the retained native archive to a separate cluster, removed the drill
copy and staging repository, removed the historical key from the target
primary keyring and restarted all three data voters. Direct local reads
verified the restored row on each voter. Version 5 then cleared the old
transport key while retaining both dependencies on the old table key.
Rolling plans with backup recovery require a pinned drill for every
retained S3 version. The verifier compares the recovery role, provider
metadata, stream, ciphers and managed table generations with the separate
inventory audit. Pinned S3 reports replace generic observations for those
versions. Local tests used simulated AWS responses and real encrypted
Lite and managed archives. Hosted AWS recovery remains unqualified.

Each retained engine key in the dependency manifest names its required
recovery operation, including keys from older inventories without envelope
descriptors. Archive keys require restore and read. Nested data keys
require a cold reopen and read of the restored data. Lake cache entries
are disposable. A provider-only key cannot establish an engine recovery
operation. These requirements do not prove a drill succeeded or supply
missing key versions, ciphers or envelope evidence. Backup clearance
still requires separate evidence of restore, cold reopen and data checks.

Versions 6 and 7 join every global and regional Compute Engine snapshot,
EBS snapshot and AWS Backup recovery point to a separate local retirement
audit of the restored directory stores. The dependency manifest links each
restored scope to the exact provider resource and recovery report digest.
Compute Engine receipts pin the project, resource path, immutable ID and
audited Cloud KMS name. Each restore must occur after the provider
audit. The local audit precedes
cold reopen and data verification. Independent restores of the same
snapshot must agree across EBS and AWS Backup on every retained format,
payload digest, separate envelope digest and copy count. Each restore
requires independent paths for its directories, repositories, individual
payloads and envelopes. A missing, reused or overlapping restore scope
blocks clearance for all keys. On a single host with quiescent mounts,
pin `snapshot_recovery.verify_mounted_files` to true to compare physical
file identities, account for hard links and recheck filesystem generations.
The scan rehashes directory envelopes for live voters, retained stores
and restored copies on every invocation. Local tests resumed a three-voter
rollout against mounted fixtures for Compute Engine and AWS. Changing a
restarted voter key, a pending voter key or a restored key blocked the next
restart. The scan also rehashes individually pinned payloads and native
repository members across all local scopes. With no snapshot report,
enable `verify_mounted_files` on the voter report pin, or on the backup
report pin for an archive-only plan. A packaged CLI drill restored an
encrypted Lite file and two portable archive copies. Changing any of the
three files after the drill blocked the mounted retirement check. It also recomputes primary and index
checkpoint digests in authenticated manifest order using the `run_ids`
from [native checkpoint verification](pkg/antfly-embedded/src/storage/db/managed_primary_transfer.zig).
The [mounted scan](../scripts/recovery/snapshots.py) hashes each ciphertext
file once and retains its digest. Missing run order, unexpected members,
changed files and mismatched index identities block retirement. Obtain
fresh checkpoint reports before enabling this check on older inventories.
For filesystem artifact roots and pgwire spools the same walk recomputes
the [native inventory](pkg/antfly/src/serverless/artifacts/root_audit.zig)
from path-bound file digests, retaining one leaf per file. Packaged CLI
tests cover both formats, including renames and same-size changes.
A standalone version 3 plan with `artifact_recovery.verify_mounted_files`
verified each retained root against an independent cold copy. A same-size
change to the original encrypted object or spool key after that drill
blocked clearance and withheld the dependency manifest.
The same registry covers [ordinary and physical Raft generations](pkg/antfly/src/raft/storage/retained_physical_generation.zig)
and [rotation captures](pkg/antfly/src/raft/storage/retained_cohort_evidence.zig).
It checks each generation's native member count and digest, including
relative paths and sizes. Ordinary state spans the three voter subtrees.
List primaries and retained generations outside them independently.
A regression test requires every retained format to register a mounted
verification path. This covers listed copies and does not establish
completeness of the operator's inventory.
The default offline check uses only the inventory paths. Simulated fleet tests found an old wrapping key inside a restored directory despite current provider
keys and successful reads from all three live voters. Real IAM, KMS and
snapshot recovery drills remain deployment gates.
[Snapshot recovery evidence](../docs/reference/s3-storage.md#reconciling-retirement-evidence-across-storage-scopes)

A clear result applies only
to the inventoried copies and cannot cover unreported cloud versions.
The verifier preserves known dependencies when another scope is unverified and
requires the source-vault audit for restore-access views. Local reconciliation
recomputes key and cipher dependencies from the reported components.
It agreed with the auditor on 104 simulated copies across 20 formats.
The GCS command
reconciles live, noncurrent, and soft-deleted generations against the trusted
inventory. It keeps a scope unverified when Cloud Storage cannot show the
selected key version or a soft-deleted bucket needs separate recovery.
Simulated provider tests cover pagination, retained dependencies and
incomplete inventories. A separate read-only command pins a GCS
generation, checks its Cloud KMS metadata and authenticates the AFE
ciphertext before restoring a document to encrypted Lite. It passed with
simulated GCS responses and stripped macOS arm64 CLI `689aea8fdf26`,
including rejection of changed ciphertext and a wrong recovery key. Hosted GCS
identity and restore qualification remain deployment gates.

The recovery drill now scans the closed encrypted Lite destination after
the canary read and rechecks object metadata and both keyring mounts.
A simulated GCS recovery with stripped CLI `75c9944c34b5` covered 257
documents and two destination keys. Fleet verification requires a complete
Lite inspection for each requested Lite recovery. It also rejects conflicting
owners for the same physical directory store ID across retained copies
and voter inventories, including copies with rewrapped keys.

GCS provider scopes in versions 3–8 can [pin native object and ZIP
checks](../docs/reference/backup-preflight.md#pin-native-gcs-copies-in-a-retirement-plan).
The manifest links verified digests to individual live generations.
A failed comparison blocks clearance and preserves known storage-key
dependencies. Overlapping comparisons must agree on the source backup
ID for a ZIP generation and the digest of each shared generation.
Local tests used simulated GCS responses and an actual ZIP containing
two native files. The comparison supplies no restore or cipher clearance.

For aligned 1 MiB downloads the encrypted ZIP spool passes each complete
immutable block directly to AES-GCM. Six alternating pairs on macOS arm64
sealed 128 such blocks plus a four-byte tail using the same preallocated
input, then read back and compared each block. With Python 3.12 and
`cryptography` 51.0.1, median peak Python allocation measured by
`tracemalloc` during sealing fell from 4,200,375 to 1,054,835 bytes.
This excludes preallocated input, native allocations and ZIP parsing.
The directory read limit is derived from the pinned uncompressed payload
sizes and ZIP length.

When a native member matches independently authenticated archive bytes,
the verifier tracks the known application keys on both the live object
and its ZIP entry. Signed native repositories contribute one digest per
blob. The manifest itself cannot establish ownership of every blob's
keys by content equality. Simulated cross-provider tests found a
managed field key in both copies while keeping the S3 storage key on
its own version. All GCS generations still required independent recovery
for fleet cipher clearance.

A native copy check can also pin a local signed repository audit and
a trusted staging report using `signed_repository`. The staging digest
covers the ref, seal, manifest, attestation and each blob by path, length
and content digest. Reconciliation requires that exact generation in
the compared GCS objects and ZIP. Staging reuses authenticated blob
digests to avoid rereading large shards. Local dual-signature data and
metadata restore tests independently recomputed the digest from staged
files before restore. Stripped CLI `24e714692540` passed both coordinator
cases. Each test preserved the publication before the restore opened the
repository and added local control files. Using simulated GCS responses
and an actual ZIP of those bytes, the verifier attributed the original
catalog and shard stream IDs to both copies. The metadata case retained
the old shard key dependency on the historical generation alone after
rotation. A cold restore from the provider still requires its own drill.

For dedicated portable AFE prefixes, version 3 through 9 fleet plans can
pin a restore report for every GCS generation. Reconciliation checks
provider metadata, the known document digest and the authenticated
archive key against the fleet targets. Missing reports and soft-deleted
generations block clearance in this mode. Stripped Debug CLI `ac6659a51c14`
restored a retained archive to encrypted Lite on encrypted APFS using
simulated GCS responses. The fleet verifier cleared an unrelated Cloud
KMS version and blocked the archive wrapping key. Production recovery
identity and mixed native repository prefixes need separate evidence.

The [managed GCS drill](../docs/reference/backup-preflight.md#recover-managed-tables-from-a-retained-gcs-generation)
shares the S3 recovery worker. It reopens an encrypted directory and
checks authorized document and relational probes. Fleet plans pin the
checks digest, probe count and table inventory for each managed generation.
Reconciliation compares the archive stream, scoped file keys, field keys,
cipher requirements and physical generation identities with local and
S3 copies. A local test using simulated provider responses, a real archive
and the stripped CLI and SDK blocked retirement of a retained field key.
It also rejected a mismatched protected column digest. Hosted recovery
and provider identity checks remain open.

[Version 2 managed recovery checks](../docs/reference/s3-storage.md#recovering-managed-rows-from-a-retained-s3-archive)
require a separate public-only grant for every probe. The cold reader
checks the same redacted projection before and after the expected decrypt
denial. It then validates the authorized private values. A fleet plan pins
the checks digest, so using the old single-proof format changes the pin.
The packaged local drill with CLI `341c4bc308bb` and SDK `3ddd6ab1632e`
verified a nested document and two binary columns through local and
simulated S3 and GCS recovery. A second valid decrypt-capable grant passed
as a version 1 reader and failed as the version 2 public reader for both
table types. This checks the supplied grants at restore time only.

The local SDK recovery gate passed 18 cases with stripped ReleaseFast
CLI `825e11933b23` and SDK `ca60734ee436`. Three checks exercise the
default policy. With an RSA test identity and no key-exchange override,
the proxy observed X25519MLKEM768 and SecP384r1MLKEM1024 on separate
runs. Classical key exchange and TLS 1.2 were refused before a KMS
request. The private ML-DSA-87 test identity requires the explicit
`require_mlkem1024_mldsa87` profile. The other seven SDK KMS tests
use an explicit `compatible` policy on a classical loopback control.

The directory rotation fixture writes 32 rows with text, dense and
sparse vector indexes and a graph edge. Rewrapping preserved the hashes
of the text segments, dense posting segments and table runs, including
both graph directions. Denying the successor after publication blocked
both the writer-only and two-key transition rings while the writer was
still authorized. With the writer then denied and removed, a fresh
read-only process verified the indexes before any writable reopen.
The successor swapped two rows' vectors, replaced a text term and
redirected the edge. A second fresh process checked both nearest
neighbors for each vector index, the old and new text results, and
both directions of the graph including removal of the old reverse edge.
Each successor mount used one KMS decrypt. Updates and queries required
no additional KMS requests. This fixture covers embedded directories
on local storage. Cluster membership changes require separate drills.

One initial text-only control run returned the old term after
immediate close and reopen. The assertion remains in the suite. The
result did not recur in 25 paired KMS reruns or 1,400 local-key cycles.
The local-key stress logs included cancelled background index appends
and WAL tail repairs. The cause of the stale result remains unresolved.

That control omitted the query wait. The mixed-index fixture requests
`full_index` for both writes and drains outstanding work before checking
results. All 18 local SDK transport cases passed. A
separate 400-cycle local-key run with the query wait observed no stale
results. The encrypted merge regression also checks 32 replacements and
32 deletions across a cold reopen of a 1,024-row directory. These checks
cover acknowledged full-text updates. They do not establish that closing
the writer drains outstanding asynchronous work.

The [strict loopback KMS suite](../py/packages/embedded/tests/test_kms_encryption.py)
passed all fifteen cases with CLI `341c4bc308bb` and embedded library
`3ddd6ab1632e`. One drill took three encrypted backups while rotating a
document field and a relational column separately. The historical and
current scopes each cleared their own selected key. The version 3 fleet
plan matched the current scope's retirement target against the historical
inventory and blocked retirement. Its dependency manifest identified
both tables in the first backup and the relational table in the second.
With access to the original field key denied, the audit reported both
earlier copies as unverified. The last copy remained recoverable. No
keys or retained backups were retired. This exercise used local files,
the real SDK and CLI, and an emulated AWS KMS endpoint.

For fleet plans 3–8, inventory audits of the same bucket must agree
on the S3 owner, region and default key or the GCS project and default
key. GCS reports must also agree on the bucket creation time and
metageneration. Historical metadata-only reports without either revision
field can be reconciled together. Mixing those reports with ones that
identify the bucket revision blocks clearance. These checks apply even
to empty or disjoint prefixes. After changing a bucket default, refresh
all affected audits together.

When inventory prefixes overlap, the verifier compares evidence for the
same S3 object version or GCS generation across reports. Conflicting key
assignments or ciphertext digests block retirement. Distinct versions
can use different storage keys even if the encrypted payload is identical.
GCS restore tokens distinguish soft-deleted copies. Fleet dependencies
and the resource entries in the dependency manifest retain each token,
including when the object name and generation match. For the same
generation and restore token, reports must agree on state, reported
size and metageneration where available.
[GCS archive key reconciliation](../docs/reference/backup-preflight.md#reconcile-gcs-archive-recoveries-with-fleet-keys) ·
[GCS recovery drill](../docs/reference/backup-preflight.md#recover-a-retained-gcs-generation-to-encrypted-lite) ·
[GCS key retirement](../docs/reference/backup-preflight.md#audit-retained-gcs-generations-before-retiring-a-cloud-kms-key) ·
[Retirement evidence reconciliation](../docs/reference/s3-storage.md#reconciling-retirement-evidence-across-storage-scopes)

| Deployment gate | Evidence required |
|---|---|
| Fresh and replacement storage | Colony records the encryption key on each attached volume and retained source snapshot, plus the key policy for backup buckets. The operator verifies that each replacement PVC uses the approved storage class and gates voter admission on quorum health and Antfly recovery verification. |
| Retained backup recovery | Antfly verifies the archive and reports durable publication and completed replica recovery. The operator runs the drill in an isolated cluster and records the terminal restore result. Colony verifies that the recovery identity can read the retained copy and unwrap its key from that environment. |
| Key retirement | Antfly identifies the key versions required by live generations and retained artifacts. The operator verifies every affected voter after rotation and reopen. Colony reconciles retained snapshots, object versions, replicas, and recovery grants before removing the old key. Copies within their retention window must remain recoverable. |
| Post-quantum rollout | Antfly enforces and reports the configured peer protocol minimums. The operator stages changes across voters and verifies health after each rollout step. Colony records the negotiated protection from deployed clients through proxies and on storage and KMS connections wherever the endpoint exposes that evidence. |

The AWS deployment runbook includes read-only checks with JSON output for
attached EBS volumes, snapshot-backed replacements, and pinned S3 recovery
reads. The EBS retirement audit reconciles an account and Region's active
volumes and owned snapshots, including associated snapshot keys and the
default EBS key. Recycle Bin resources block that audit until their keys
can be accounted for. The AWS Backup vault audit checks separately
configured vault keys and retained recovery-point keys, including children
of composite backups. Restore-access views record their source vault for
a separate audit in the owning account. The S3 check can verify the recovery workload's IAM role ID,
and the TLS evidence can verify the exact version requested. For a
single-table portable AFE archive, `s3-restore` also authenticates the
complete retained object, restores it to a protected Lite file, and
verifies a known document. The stripped macOS arm64 CLI `eece128058355`
passed this drill with simulated S3 and STS responses. Preflight verified
released physical and logical fixtures. The stripped macOS arm64 package
`a0cf2210c5bb` counted three records in the retained multi-shard native
Raft archive, passed native and portable recovery on encrypted APFS,
and verified that an UNLOGGED export carries only the table definition.
An earlier combined run timed out on post-restart public reads, and an
isolated retry passed. The native drill now also reads each recovered
shard directly on every replacement voter after removing the archive
and its recovery key and restarting all data voters. It checks public
reads separately. A failure identifies the voter and record, with the
shard group for a local read. The strengthened native drill passed in
isolation and alongside the portable drill on the same stripped package.

The same package passed the QuePaxa document and relational data-key
rotation drills. The inspector counted the captured record with its
recovery keyring and expected directory owner and reported incomplete
scans when either credential was wrong. The recovery drills verified the
expected records on every replacement data voter after cold restart.
Both QuePaxa drills also passed on stripped package `c1ff7c378cbe`.
The retained native AFE audit matched the exact ciphertext and reported
the historical primary wrapping key alongside the independent outer key.
Both drills also passed on stripped package `b1b7910b0b80`. In the document drill,
the classified projection count matched the captured full-text segments
and the sealed catalog and WAL checkpoint files. Stripped package
`741e4fc39edb` passed both QuePaxa regression drills. The focused
retained WAL fixture authenticated records in exact-vector,
source-vector, and posting extents and rejected extra frames beyond the
retained commit. The vector-store suite verified recovery of protected
active and sealed extents. After integrating upstream `1873a57bfc`,
stripped package `e8f3813c764a` passed both QuePaxa rotation drills
and native Raft recovery on encrypted APFS. The merge through
`9f961f47f0` passed the regenerated Go SDK and native memory catalog
tests, including Raft replay and recovery of service ownership.
After merging upstream `8a21926714`, stripped package `510de5eb1b67`
passed both QuePaxa data-key rotation drills and native Raft recovery on
encrypted APFS. Native backup inspection checks coordinator export receipts
against the verified shard byte count. The managed-primary fixture counted
the valid receipt and left one artifact unclassified after changing the
receipt's declared generation length.
The stripped macOS arm64 ReleaseFast
CLI `15677ad39407` also passed the native Raft recovery, QuePaxa
relational data-key rotation, and pgcrypto interoperability drills.
Recovery from retained cloud repositories using production IAM roles
remains a deployment gate.
[Encrypted-volume cluster recovery](e2e/antfly/test_encrypted_volume_recovery.py)
[Storage verification runbook](../docs/reference/s3-storage.md)

Upgrades preserve upstream data Raft protocols 80 through 82 for split
finalization acknowledgments, cancellation, and destination apply results.
Protocol 83 adds OCR recovery. Context and artifact gates begin at
protocol 98. Versions 84 through 97
are reserved for advertisements from draft builds. Draft encryption
protocols are unsupported as migration sources.

1. **Deployment baseline.** Verify volume and bucket policies on a fresh installation and a replacement node. Restore a retained backup using the recovery identity after key rotation.
2. **Portable backups.** Copy an encrypted backup outside its original storage account. Restore it with the authorized recovery key. Repeat with a missing key, a wrong key, modified chunks and a truncated archive. Each failure must leave the target unpublished.
3. **Transparent tables.** Start with one storage engine and publish its coverage. Write a known value, force WAL replay, compaction, index rebuild, snapshot and restore, and check each durable representation for exposed content. Exercise queries and constraints after restart, then measure write throughput, search latency and restore time against an unencrypted baseline.
4. **Selective fields and compatibility.** Test the same protected value through SQL and document reads, patches, bulk writes and exports. Exercise queries and derived artifacts under roles with different grants. Qualify any PostgreSQL-compatible functions against PostgreSQL itself before exposing them under those names.
5. **Post-quantum migration.** Prioritize links that carry data or recovery material that must stay confidential for years. Record the negotiated key exchange on API, SQL, Raft, standby, object-storage and KMS connections. Verify that each endpoint configured to require ML-KEM rejects classical-only key exchange. For endpoints that require ML-DSA, verify rejection of classical server identities and retired issuers after rotation. Exercise key wrapping and recovery with the deployed service identities. Test durable-signature rotation across supported upgrade and restore versions, including proofs retained in backups. Record provider- or client-dependent evidence for each deployed path before claiming end-to-end coverage.
6. **Long-lived archive algorithm retirement.** Record the authenticated suite and key generation for each retained copy and the policy that authorizes its recovery. Disable a suite for new writes and prove that signer or KMS outages, an older writer, and a restored configuration cannot reactivate it. Cold-restore an eligible historical copy under explicit recovery policy. Independently remove or invalidate each required manifest signature and verify that recovery fails before publication. For a future multi-KEM recipient profile that claims protection after either component fails, require independent interoperability evidence and prove that access to either component's shared secret alone cannot recover the archive key. Repeat the drill after replacing the withdrawn suite and measure time to make the first replacement backup recoverable. [Cryptographic agility guidance](https://www.ncsc.gov.uk/blogs/cryptographic-agility-part-of-your-pqc-migration) · [Soghoian's analysis](https://soghoian.net/blog/internet-needs-new-locks/)

The stripped macOS arm64 CLI `7ab67bf089f5` qualified the exhaustive
retirement inventory for a local native backup repository. Independent
ML-DSA-87 and SLH-DSA-SHA2-256s signatures authenticated the retained
manifest. Adding an encrypted blob outside that manifest blocked the audit
until the blob had its own verified inventory entry. That entry still
required the retiring wrapping key, so the audit refused retirement.
[Retirement audit runbook](../docs/reference/backup-preflight.md#check-a-retention-inventory-before-retiring-a-wrapping-key)
