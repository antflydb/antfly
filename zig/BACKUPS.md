# Backup and Restore

This document describes the backup and restore design in `antfly-zig`: the
public contract, the manifest/blob storage model, and how table and cluster
backup/restore work today.

Use it to answer:

- what public backup and restore contract Zig implements
- how the manifest/blob storage model works
- which slices are stateful-only today and which remain to extend to
  serverless

## Contract Source

The public contract target is the finished Go implementation:

- [../antfly/openapi.yaml](../openapi.yaml)
  - `/backup`
  - `/restore`
  - `/backups`
  - `/tables/{tableName}/backup`
  - `/tables/{tableName}/restore`
- `go/e2e/backup_restore_test.go` (removed with the Go server; see [zig/e2e/antfly](e2e/antfly))

## Implementation State

### Storage Primitives

Low-level DB snapshot and restore primitives already exist in
[db.zig](pkg/antfly-embedded/src/storage/db/db.zig):

- `DB.snapshot(id)`
- `DB.restoreSnapshotTo(snapshot_root, path, opts)`

Those primitives already cover:

- logical store export
- derived log export
- durable LSM reopen / restore tests
- text, sparse, and graph index rehydration on restore

### Public API Surface

The public stateful API exposes:

- table-scoped backup and restore routes
- cluster `/backup`, `/restore`, and `/backups` routes
- manifest handling for table and cluster backup artifacts over `file://`,
  `s3://`, `gs://`, and `az://` (or `abfss://`) locations
- `gcs://` accepted as a compatibility alias for `gs://`

The remaining gap is not basic route presence; it is full Go-parity
verification, broader operational coverage, and backend depth such as
store/operator flows beyond the public API (see [Open work](#open-work)).

## Design Rules

### Canonical repository and bundle layers

The canonical backup is not a tar/ZIP tree. It is a manifest DAG over immutable
content-addressed blobs:

```text
refs/<backup-id>          -> root manifest SHA-256
manifests/<sha256>        -> immutable canonical snapshot manifest
seals/<manifest-sha256>    -> immutable receipt-complete proof
blobs/sha256/<storage-sha256> -> immutable artifact bytes
```

Every manifest declares table/catalog identity, an explicit `portable` or
`native` representation, shard ranges, capture/checkpoint revisions,
compatibility requirements, compression/encryption metadata, and two complete
inventories:

- `objects`, sorted by logical path, map each restorable path and semantic role
  to a blob digest. Shards list object paths, not bare digests.
- `blobs`, sorted by content digest, carry separate content and stored-byte
  digests and describe each unique stored representation once.
  Several objects may reference one blob without losing either path.

That split is required for native restore: a digest-only inventory can prove
bytes exist but cannot reconstruct their filenames. Manifest validation rejects
unsafe/duplicate paths, dangling object references, size disagreement, missing
catalog identity, non-canonical ordering, and shard membership outside the
complete object inventory.

A delta uploads only blobs absent from its parent, but its manifest still lists
the complete current object and blob inventories. The parent digest is therefore
lineage, accounting, and reachability information—not a chain that ordinary
repository restore must replay. A repository restore resolves its ref once,
pins that immutable manifest digest, downloads each unique blob once into a
private staging cache, rehashes it, materializes all logical objects, and only
then permits the owner to publish the generation.

Refs are published with compare-and-swap semantics through a fenced publication
session. The session first advances the repository epoch and installs a
durable, renewable lease naming the candidate digest and any exact incremental
base. Each newly required blob upload returns
a backend-issued receipt bound to the session fence and to the verified object
generation. Finalization accepts the complete receipt set, writes an immutable
completion seal, consumes the manifest-bound lease, and conditionally publishes
the ref while holding the repository coordinator.
It does not issue one remote existence request per blob.

Local garbage collection marks manifests, seals, and blobs reachable from refs
and active leases at one repository epoch, then applies a grace period before
deletion.
Every lease/ref transition advances that epoch and every deletion rechecks it
under the same coordinator. A publication that races an old mark therefore
forces that sweep to restart instead of deleting its candidate artifacts.
Failed writers cannot expose partial snapshots, stale writers are fenced, and
concurrent writers cannot silently replace one another. Parent links are
informational lineage, not retention edges: complete child inventories directly
retain every stored blob they need, avoiding unbounded ancestor retention.
Remote coordinator owners refresh through an ETag compare-and-swap around
control mutations, and epoch updates are themselves conditional writes. Remote
immutable storage is deliberately append-only: a renewable time lease cannot
fence an owner paused for an arbitrary duration between refresh and delete, and
a content-addressed object may be republished with the same ETag. Remote sweep
requires a future transactional catalog that first tombstones an exact storage
generation, lets publishers pin or replace it, and then deletes only that
version. Until then, remote cleanup may retain unreachable bytes but can never
delete bytes reachable by a backup.

Publication order is part of the durability contract:

1. validate a full capture or a typed committed base whose digest is recomputed
   from its canonical manifest and whose immutable completion seal matches;
2. advance the epoch, activate the fenced lease, and then write the candidate
   manifest immutably (a lease whose manifest is temporarily missing makes GC
   abort and retry);
3. stream only newly required `blobs/sha256/<storage-sha256>` objects with
   create-if-absent semantics. Each digest-sorted blob entry names one
   path-sorted representative logical object with the same digest and size,
   making source lookup bounded (`O(log objects)` per blob) while the source
   file generation remains pinned and the stored object generation is
   post-verified;
4. validate the backend receipts, write the completion seal, consume the lease,
   and conditionally update `refs/<backup-id>` with the expected prior digest
   and generation.

A crash before step 4 leaves unreachable immutable content but no visible
partial backup. Competing writers cannot silently replace one another. GC marks
from live refs and unexpired restore/export leases, retains an active delta's
exact base proof while publication is in flight, and deletes only unmarked
objects older than a grace cutoff from the same stable repository epoch.
Stable epochs are even. A backend writes the next odd epoch before changing a
lease or ref and the following even epoch after the new root set is durable.
Mark and sweep take the repository coordinator and reject odd epochs; if a
writer crashed, the next coordinator owner advances the abandoned odd value to
an even value before GC can enumerate roots. This prevents an epoch-first lease
activation or renewal from briefly looking like a complete namespace.

`.afb` is the transport layer over that model:

- AFB1 remains readable as the released v0.2.0 portable format.
- AFB2 has a representation-neutral root manifest with the same logical-object
  and unique-blob split. Each included digest has exactly one physical blob
  record, even when several paths or portable records share its bytes. Payloads
  use bounded chunks, the footer maps each digest to its byte offset, and a
  fixed-size checksummed trailer locates that footer without scanning payloads.
- AFB2 `full` is self-contained and is the normal offline/superquickstart
  artifact.
- AFB2 `delta` accepts one typed exact base containing the immutable canonical
  base manifest and its digest; callers cannot independently assemble a parent
  digest and a blob inventory. Writers recompute that identity before omitting
  bytes. Both native and portable readers require the same exact matching base,
  rehash every supplied base blob, and reject missing or mismatched bases.
  Delta manifests remain complete inventories; only their physical payload is
  partial.
- Native and portable are manifest values, never inferred from file extension
  or CLI flags during restore.
- A native table manifest uses version 4 when the primary snapshot stores
  dense payloads in the local vector store. Restore creates the destination
  with that storage setting and checks the staged primary before publication.
  Readers of versions 2 and 3 expect the primary LSM to own dense payloads.
  A portable backup can move logical rows between storage layouts.
- The AFB2 root manifest is sealed source identity. Import validates it before
  copying any artifact and never rewrites it for a renamed restore. Native
  staging instead derives a target-scoped restore envelope: the target table
  name changes, while backup id, generation, object inventory, digests, and
  compatibility facts remain identical. The ordinary table-restore path then
  consumes that envelope, so restoring `source_docs` as `restored_docs` has the
  same atomic publication and identity checks as a repository restore.
- AFB2 repository payloads declare their compression and encryption. Writers
  currently emit plain payloads. Restore rejects unsupported declarations.
  A file export can wrap the completed logical bundle in the following
  authenticated stream while packing it.

### Encrypted AFB exports

An AFE stream starts with eight bytes `ANTFLYE\n`, a little-endian u16 suite ID of 2
and a random 16-byte archive ID. A little-endian u32 gives the byte length
of an AFSE envelope. Its plaintext is a fresh 32-byte archive key. The AFSE
identity uses scope `antfly/backup-stream-key/v1`, the lowercase hexadecimal
archive ID as its key name, and revision 1. The wrapping key ID is visible to the recovery reader. A mounted keyring can
name an AWS KMS key for archive encryption, verification and rotation.
[AWS KMS keyring](ENCRYPTION.md#using-an-aws-kms-wrapping-key)

Each frame consists of a little-endian u32 ciphertext length, a 16-byte
AES-256-GCM tag and that many ciphertext bytes. Associated data is the
26-byte immutable prefix through the archive ID. Each 12-byte nonce starts
with four zero bytes followed by the little-endian u64 frame ordinal.
Each group of 4,096 frames uses a separate AES key derived from the
archive key with HKDF-SHA384. The salt is `antfly/backup-stream/aes256-gcm/v2`.
The expansion info appends the little-endian u64 group number to this
label. Frame 0 holds the optional portable companion manifest (zero bytes when absent,
16 MiB maximum). Subsequent frames hold up to 256 KiB each. A zero-length
authenticated frame ends the archive and must coincide with physical EOF.
File size, frame lengths and the key ID are observable. Archive contents and
the companion manifest require the archive key.

The AFB2 reader version describes what the restored data requires. It
is independent of the AFE encryption suite. Use the highest minimum
version required by the contents of the bundle.

| Contents | Minimum AFB2 reader |
|---|---:|
| Ordered cohort with a signed tenant row policy | 9 |
| Portable shard bundle | 10 |
| Source audience records in an online merge copy | 11 |
| Source audience records for restore | 12 |
| Artifact lineage | 13 |

An archive key grants access to the bytes. The receiving owner still
has to install the [tenant policy](../docs/design/tenant-isolation.md)
before serving rows. A detached restore cannot import a protected cohort.

For a portable server table that spans several ranges, the CLI streams one
AFB2 file bundle into the encrypted frames. Its representation is
`portable_shards` and its minimum AFB reader version is 10. The bundle holds
the table manifest and one independently verifiable portable file per range.
The manifest preserves range boundaries, shard IDs and artifact digests. A
single-range portable export keeps its existing AFB payload and companion.
Use `antfly restore --input` to restore the file bundle to a server table.

When a portable file export stages blocks for a single snapshot scan,
the storage owner uses [authenticated scratch](ENCRYPTION.md#shared-storage-protection)
with a disposable key. The temporary bytes cannot resume an interrupted
export. Retry from the pinned source. A final AFB file remains plaintext.
Choose an AFE export when the retained file needs encryption.

Lite CLI `restore` and `import` authenticate the AFE terminator and physical EOF,
then read the AFB directly from the original ciphertext. A sparse offset index
lets AFB2 seek to its footer and lets older AFB1 archives rewind. Each cache
refill verifies the frame tags and the digest recorded during the first pass.
The CLI checks the embedded companion against the recovered payload and stages
the database under the destination's file policy. It accepts the legacy
`--staging-dir` argument without creating plaintext scratch.

For a single portable shard, offline inspection and server input restore read
the AFB and its companion from authenticated frames. Server restore writes the
ordinary portable shard and manifest to the configured backup repository. Use
an encrypted filesystem or an encrypted object-store destination for that copy.
For portable multi-shard bundles, Antfly verifies every blob and the footer
index, then reads each shard from the open archive without extracting a
scratch tree. AFE reads authenticate the encrypted frames as needed. For
plaintext bundles, Antfly checks archive identity during publication and
verifies each local copy against the shard digest. Server restore validates
every shard before publishing any to the repository.
Server input restore of a full native AFB2 bundle verifies each complete
shard against the table manifest's SHA-256 tree digest directly from the
open archive. It streams files into a private generation beside the
local repository destination or uploads them directly to the remote
repository. Protect the repository with filesystem or object-store
encryption. The local generation publishes with a no-replace rename. A
remote repository stores each shard generation under its tree digest so
competing imports cannot overwrite each other's files. Antfly publishes the
restore manifest after all shard files are in place.

Offline inspection reads ordinary and managed physical checkpoints, classified
index artifacts and schema-only bundles directly from full AFB2 or AFE archives. Legacy logical shards
stream into an encrypted temporary database whose key exists only in memory.
For plaintext native and portable-shard bundles, the inventory scan pins
each 256 KiB page of the blob stream with SHA-256. Budget one page of cache
and 128 KiB of digests per GiB, in addition to the object and chunk index.
The reader checks every cache refill against the original digest. This
detects changes after admission. Only AFE provides keyed authentication.
Neither path extracts a temporary copy of the full native tree.
A native backup of an UNLOGGED table contains its definition and no shard
payload. Encrypted export, inspection and restore preserve that distinction.

The embedded SDK importer streams a multi-table
AFE into an unpublished generation and starts index and enrichment work after
the full archive authenticates.

`backup rewrap` verifies and copies the original
frames and wraps their archive key under the new recovery key. `backup rekey`
generates a new archive ID and data key, authenticates each source frame, and
streams the recovered bytes into the new ciphertext. Both operations publish
the destination after the authenticated end frame and physical EOF. They use
an exclusive temporary file, file sync and a no-replace link at the destination.

For a retained AFE, `antfly backup verify --input FILE.afe --keyring FILE`
authenticates the complete ciphertext in one read without staging plaintext.
Its JSON binds the wrapping key ID and stream ID to the ciphertext SHA-256.

When recording an AFE generation, keep the verified `sha256` in trusted
inventory. Supply it as `--source-sha256 HEX` to `antfly restore --input`,
`antfly lite restore`, `antfly lite import`, `antfly backup rewrap` or
`antfly backup rekey`. The digest includes the wrapping envelope. Update
the inventory after either rotation. For `backup encrypt` and direct AFB
restores, the pin covers the AFB file. Protect any adjacent companion
separately. Physical Lite files and server job lookups reject this flag.

Server input restore checks a supplied digest before uploading artifacts
or submitting a job. AFE checks it during frame authentication. Clear
portable input uses the digest computed while copying into encrypted
scratch. Clear native and multi-shard bundles require an extra bounded
read under the shared source lock when pinned.

The Lite CLI's portable archive contains one table. `antfly lite backup` checks
the embedded table catalog in the same snapshot it exports and rejects a
database with named tables. The same check applies when preparing a Lite file
for promotion or server restore into a single destination table.
Importing into a file with named tables requires
explicit replacement, even if its root table is empty. For a complete physical
copy, use `antfly lite snapshot`. The copy retains the source file's encryption
key. For a logical multi-table backup, use the embedded database backup API.
It can stream a full or table-scoped archive directly to an independent
wrapping key. Restore that archive through the embedded import API.
[Embedded backup and recovery](CAPI.md)

On macOS arm64, cold reads recovered a named document table and a SQL relation from
each of an encrypted physical snapshot, a rewrapped copy and a rekeyed copy.

See [offline inspection and recovery](../docs/reference/backup-preflight.md#encrypted-backup-exports).

To compare Lite export and restore costs, run the benchmark from the repository
root with an existing directory on the volume being measured. It builds one
synthetic Lite database, alternates plaintext and encrypted trials, and checks
generated document values after each restore. Its JSON output records wall
time, per-process peak RSS and total archive bytes, including sidecars.

```sh
python3 scripts/bench/lite_backup_encryption.py --binary zig/zig-out/bin/antfly \
  --work-dir /mnt/encrypted/bench --rows 512 --value-bytes 32768 --repeats 4
```

Add `--inspect` to measure offline inventory and verify the document count.
Add `--verify-all` to compare every restored document value against the
seeded fixture in bounded pages outside the measured operations.
Add `--encrypted-files` to benchmark an encrypted source and destination
with independent file keys. The benchmark checks that the restored file
requires its destination key. AFE restore and inspection receive a regular
file as the staging path so they must succeed without scratch.
AFE archives, encrypted Lite files and local key wrappers use AES-256-GCM.
The source and restored Lite files use
separate keys when running with `--encrypted-files`.
AES-GCM archive readers and writers reuse the derived key for each
4,096-frame epoch. They clear that key when replacing it or closing the
stream.

Use `--compare-archive-formats` to compare AFB and AES-256-GCM AFE with the
same source data and Lite file encryption
settings. The benchmark creates independent encrypted source and
destination files, rotates the trial order, verifies every restored
value, and checks that the destination requires its own key. AFE
restores run with scratch unavailable. The command measures offline AFE
authentication after the timed restore and checks the cipher, size and
SHA-256 against the retained file. Use `--without-text-index` to measure
the archive and primary storage paths without rebuilding the default
full-text index. The benchmark checks that the source and restored files
contain no configured index in that mode.

```sh
python3 scripts/bench/lite_backup_encryption.py --binary zig/zig-out/bin/antfly \
  --work-dir /mnt/encrypted/bench --compare-archive-formats --without-text-index \
  --rows 2048 --value-bytes 65536 --repeats 3
```

The JSON reports median elapsed time and archive MiB per second, along
with the highest process RSS for each operation. Fixture setup and
restored-value validation run outside the timed operations.

For large restores, use `--min-archive-bytes 1073741824` to require at
least 1 GiB in each archive file. The check uses the measured file size.
The throughput calculation still includes companion files. Choose enough
rows to reach the target after encoding and compression.

Set `--max-peak-rss-bytes N` for the highest restore process peak. With
`--index-searches`, `--max-cold-reopen-rss-bytes N` checks the independent
SDK reader through both query passes. With `--restore-baseline` these
limits apply only to the candidate. Otherwise they cover every restored
variant. These optional checks enable full row verification and report
the observed sizes in JSON before exiting unsuccessfully on a missed
target. They run after the processes finish and do not cap memory use.

Three trials per format on encrypted APFS used the stripped macOS arm64
Debug CLI `c2935ef189f2`. The 256-document fixture used 16 KiB of seeded
random input per document and produced archives of about 5.38 MiB. Restore
includes building the configured full-text index. Each elapsed time is a
median. Peak RSS is the highest observed for the restore process.

| Text index | Archive | Export | Restore | Verify | Restore peak RSS |
| --- | --- | ---: | ---: | ---: | ---: |
| Default | AFB | 0.74 s | 7.18 s | — | 315 MiB |
| Default | AES-256-GCM AFE | 0.64 s | 7.34 s | 0.12 s | 314 MiB |
| None | AFB | 0.46 s | 0.91 s | — | 130 MiB |
| None | AES-256-GCM AFE | 0.41 s | 1.27 s | 0.12 s | 131 MiB |

The larger fixture used 2,048 documents with 64 KiB of seeded random input
per document, with the index disabled. The plain AFB archive and companion
totaled 171.04 MiB. The AFE file was about 14.5 KiB larger. The
restores checked all 2,048 values on every trial.

| Archive | Export MiB/s | Restore MiB/s | Verify MiB/s | Export peak RSS | Restore peak RSS | Verify peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| AFB | 10.68 | 6.52 | — | 556 MiB | 274 MiB | — |
| AES-256-GCM AFE | 14.44 | 4.49 | 47.77 | 390 MiB | 275 MiB | 20 MiB |

Use `--index-searches` to verify indexed recovery. The benchmark adds a
distinct search term to each document. For each restored file a fresh
Python SDK process opens the file read-only with the destination file
keyring, runs a seeded full-text query batch, and repeats it on the same
handle. Each query must return exactly the expected document. After
the timed reads, the CLI must report the full document count for the
named index, no load failure, no pending repair ID and no degradation.
The JSON records the verified count, open time, both batch times and
process peak RSS separately from restore. The runner compares SHA-256
digests of the CLI and native reader before and after the run and records
them in the report. The filesystem may still cache data from the restore. Run
with a Python environment that can import `antfly_embedded` and point
`ANTFLY_LIBRARY` at the matching native library.

Add `--build-text-index-after-load` to measure a deferred full-text index
build on a populated Lite file. The runner loads and drains the primary
with the default index removed. It then measures admission and build
catch-up in separate CLI processes and verifies the published index
through a fresh SDK handle before exporting the archive. The report
records source file sizes, elapsed time and peak RSS for both steps.
Use `--build-text-index-after-load=inline` for synchronous creation.
With `--verify-all`, the runner checks the payload and search term of
every restored document. A 32,768-document inline trial using stripped
ReleaseFast CLI `514f09a803d6` loaded the source but reached
`ResourceBudgetExceeded` during index creation. The run stopped before
timing a successful build or restore.
An initial large deferred Debug run also reached the merge reservation
limit during the foreground drain. The drain exited successfully while
the index repair entered backoff. A named query confirmed the index
remained unavailable. The benchmark now addresses the intended index
by name so a pending build is distinguishable from an empty result.
The focused storage regression publishes a deferred index with a
one-byte merge budget and verifies all 24 documents through that index.
The stripped Debug recovery test admitted a deferred index on an
AES-256-GCM Lite file, resumed the build after reopening, and verified a
named search after a second reopen. The results included a document
written after admission. The test checked every file under the database
storage directory for the source marker before and after the drain and
verified that opening the database without the key fails.
During a separate 4,096-document encrypted build, two of twelve
concurrent status opens returned `UnexpectedNativePageKind`. The
writer completed and the file passed a cold check. The matching
plaintext build returned the same error on three of twelve probes, then
passed a cold check and 64 named index queries twice.
The native reader now verifies its recovered on-disk checkpoint after
acquiring the read fence. A focused test replaces that checkpoint
between recovery and admission. The stale open requests a fresh
snapshot, and a retry observes the current checkpoint.
On separate 8,192-document plaintext and AES-256-GCM fixtures, the
stripped Debug SDK `eb5db6a2a8f8` completed 24 status reads per fixture
while the writer was still building the index. The older SDK completed
the same probes without errors, so this comparison did not reproduce
the original CLI failure. Both files passed cold integrity checks and
64 named index queries twice.

The stripped Debug CLI `5b8a8c4df92a` then ran the writer and status
commands on fresh 8,192-document files. Eight concurrent workers issued
48 separate CLI status probes per file. Every probe returned a JSON
storage report while the drain process was still running, on both
plaintext and AES-256-GCM files. Each file passed a cold check and 64
named SDK searches twice. This run covers the packaged Debug CLI on
macOS. It does not establish how often the earlier race occurs.

The stripped Debug CLI resumed the retained 32,768-document encrypted
fixture that previously entered merge backoff. The completed index
reported all 32,768 documents and no pending repair. A fresh SDK
process verified 512 exact named searches twice. A bounded scan verified
every payload and search term after reopen, and the stored files
contained none of the sampled plaintext markers. This qualifies the
rebuild and cold search at that size. The Debug run logged a 254 ms
activation pause against a 250 ms budget. Production timings remain open.
The same fixture produced a 96,319,625-byte AES-256-GCM portable archive.
Restoring it with an independent destination key verified all 32,768
payloads and search terms and left the reserved scratch path untouched.
The restore reported success after the full-text loader reported
`CapacityUnavailable`. The first named query returned no hit for a
verified source row. Native catalog backfill now caps each page at 256
documents. Cooperative repairs target 256 KiB of retained source data.
Serial restore activation targets 1 MiB to reduce segment writes. Both
allow one larger document to make progress. The merge scheduler handles
compaction. See the [restore measurements](ENCRYPTION.md#encrypted-lite-export-and-restore-measurements). Lite restore rejects a failed index load
before replay and checks for unresolved index repairs before publication.
A stripped Debug regression injected a full-text failure after the first
batch, verified that the encrypted destination remained empty, and
retried the same archive successfully. A named search found the restored
document after cold reopen.

The stripped Debug CLI `5b8a8c4df92a` repeated the 32,768-document
restore from a fresh 96,319,625-byte AES-256-GCM archive into an encrypted
Lite file under an independent key. The archive digest and reserved
scratch file were unchanged. After removing the archive and its key, a
keyless open failed. A cold SDK scan verified every payload and search
term, and 512 named searches each returned the expected document on
both passes. The restored file and its sidecars contained none of the
sampled plaintext markers. This run checks correctness only.

```sh
PYTHONPATH=py/packages/embedded/src ANTFLY_LIBRARY="$PWD/zig/zig-out/lib/libantfly.dylib" \
  python3 scripts/bench/lite_backup_encryption.py --binary zig/zig-out/bin/antfly \
  --work-dir /mnt/encrypted/bench --compare-archive-formats \
  --rows 8192 --value-bytes 2048 --index-searches 128 --repeats 3
```

On encrypted APFS, the stripped macOS arm64 Debug CLI `3a8d76f1fbb7`
and native library `73377a16fd3e` ran three trials per archive format.
The 8,192-document fixture used 2 KiB of seeded random input per
document and produced archives of about 22.94 MiB. Each restored file
passed two batches of 128 full-text queries and verification of all
8,192 document values. The elapsed times are medians. Peak RSS is the
highest observed for the restore process.

| Archive | Export | Restore | SDK open | First 128 queries | Repeat 128 queries | Restore peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| AFB | 5.30 s | 41.01 s | 1.43 s | 149 ms | 94 ms | 513 MiB |
| AES-256-GCM AFE | 5.15 s | 41.16 s | 1.27 s | 145 ms | 83 ms | 626 MiB |

Use `--compare-file-encryption` to measure the cost of encrypting the
destination Lite file. Put the work directory on an encrypted volume
because one destination uses plaintext Lite pages. Both variants
restore the same authenticated archive from an encrypted source,
rotate trial order, and use a fresh destination with scratch
unavailable. The benchmark checks all restored values and requires
the file key for the encrypted output. Each sample reports the size
of the restored Lite file alongside restore time and peak RSS.

```sh
PYTHONPATH=py/packages/embedded/src ANTFLY_LIBRARY="$PWD/zig/zig-out/lib/libantfly.dylib" \
  python3 scripts/bench/lite_backup_encryption.py --binary zig/zig-out/bin/antfly \
  --work-dir /mnt/encrypted/bench --compare-file-encryption --cipher aes256-gcm \
  --rows 8192 --value-bytes 2048 --index-searches 128 --repeats 3
```

The stripped macOS arm64 ReleaseFast CLI `15677ad39407` and library
`cd21254a503c` ran three trials per destination on encrypted APFS.
The indexed workload used the same 8,192-document fixture described
above. The primary-only workload used 2,048 documents with 64 KiB of
random input per document and disabled the text index. Each comparison
restored one retained AES-256-GCM archive and verified every value
after each restore. The table shows median time and file size, the
observed time range, and the highest restore-process RSS.

| Workload | Destination Lite file | Restore median | Restore range | Restored file | Restore peak RSS |
| --- | --- | ---: | ---: | ---: | ---: |
| Indexed, 22.94 MiB archive | Plaintext | 14.06 s | 5.44–14.27 s | 97.04 MiB | 558 MiB |
| Indexed, 22.94 MiB archive | AES-256-GCM | 11.38 s | 11.20–14.50 s | 97.63 MiB | 473 MiB |
| Primary only, 171.05 MiB archive | Plaintext | 10.94 s | 10.89–18.41 s | 189.92 MiB | 197 MiB |
| Primary only, 171.05 MiB archive | AES-256-GCM | 14.45 s | 12.24–19.29 s | 190.24 MiB | 198 MiB |

Restore ranges overlapped for each workload. A fresh SDK process
opened the indexed plaintext and encrypted outputs in median times
of 85 and 165 ms. It verified the first 128 full-text queries in 34 and
54 ms and the repeat batches in 14 and 20 ms, respectively.

A separate embedded Python SDK trial on the same ReleaseFast library
exported 4,096 named-table documents and 2,048 SQL rows with a secondary
index into one 13.85 MiB AES-256-GCM archive. The source database and its
writer key were removed before restore. All six restored files reopened
read-only, returned every document and SQL row, and answered a secondary
index lookup. Both destination policies used the same archive and an
unavailable scratch path. Median import time was 5.21 s for plaintext
Lite and 8.13 s for AES-256-GCM Lite on this fixture.

Compare restore performance across builds with `--restore-baseline`. The
candidate exports one encrypted archive. Both builds restore that archive
in alternating order to fresh encrypted Lite files with an independent
destination key and an unavailable scratch path. The benchmark verifies
every restored value and checks that neither build can open its output
without the destination key. Fixture setup and verification run outside
the timed restore. The JSON includes each sample and each build's median.
Add `--without-text-index` to isolate archive and primary storage costs.

```sh
python3 scripts/bench/lite_backup_encryption.py --binary zig/zig-out/bin/antfly \
  --restore-baseline /opt/previous/antfly --work-dir /mnt/encrypted/bench \
  --cipher aes256-gcm --without-text-index --rows 1536 --value-bytes 65536 \
  --repeats 3
```

Two experiments compared the stripped Debug CLI `c2935ef189f2` with a
candidate on the same 128.29 MiB AES-256-GCM archive on encrypted APFS.
Each run verified every restored value and the archive's SHA-256 across
all six trials. Both experiments increased median CPU time. The archive
reader uses an independent SHA-256 pin for each reread group. An engine
regression rewrites an already authenticated frame with a different
plaintext and a valid tag and verifies that the reader rejects the
change before returning bytes.

| Candidate | Baseline CPU | Candidate CPU | Baseline elapsed | Candidate elapsed |
| --- | ---: | ---: | ---: | ---: |
| BLAKE3 reread pins | 25.23 s | 26.97 s | 27.94 s | 29.89 s |
| Aligned SHA-256 checkpoints | 25.31 s | 26.05 s | 28.18 s | 29.15 s |

Two macOS arm64 Debug runs used 1,024 documents with 32 KiB of seeded random
input per document. Three alternating trials per format in each run verified
the complete archive inventory and checked restored values at three row
positions. The encrypted-file run used independent file keys and rejected
opens without the destination key. Other builds shared the host. Peak RSS
covers the whole CLI process, including index finalization during restore.

| Lite files | Archive | Bytes | Median export | Median restore | Median inspect | Highest export RSS | Highest restore RSS | Highest inspect RSS |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Plaintext | AFB | 44,925,112 | 2.70 s | 41.55 s | 3.32 s | 601.0 MiB | 729.2 MiB | 104.7 MiB |
| Plaintext | AFE | 44,929,080 | 2.29 s | 44.07 s | 7.12 s | 559.9 MiB | 901.4 MiB | 105.7 MiB |
| Encrypted | AFB | 44,925,112 | 6.81 s | 60.18 s | 3.34 s | 600.8 MiB | 788.7 MiB | 104.7 MiB |
| Encrypted | AFE | 44,929,082 | 6.52 s | 63.11 s | 7.09 s | 555.9 MiB | 862.6 MiB | 105.5 MiB |

A larger macOS arm64 Debug run used 1,536 documents with 32 KiB of seeded
random input per document and independent source and destination file keys.
Two alternating trials per format inspected each archive and verified all
1,536 restored values. Both AFE trials restored with a regular file supplied
as the staging directory. Other builds shared the host.

| Archive | Bytes | Median export | Median restore | Median inspect | Highest export RSS | Highest restore RSS | Highest inspect RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| AFB | 67,388,002 | 10.67 s | 96.98 s | 5.08 s | 705.3 MiB | 985.6 MiB | 105.2 MiB |
| AFE | 67,393,772 | 10.79 s | 109.96 s | 10.74 s | 646.2 MiB | 944.2 MiB | 95.3 MiB |

A macOS arm64 Debug comparison used 64 rows, 16,384 random bytes per row and
three trials per format per binary. The encrypted archive was 1,414,206 bytes.
Median encrypted inspection took 0.39 s with the temporary decrypted file
and 0.88 s with the first sparse positional reader. Highest process RSS was
100.6 and 101.1 MiB, respectively. Plain AFB inspection medians were 0.43
and 0.45 s. Other builds were active, and the binaries ran in separate series.
The measured benefit at this size is eliminating the plaintext scratch file.

Offline inspection and Lite restore retain authenticated body frames in
memory when their wire representation fits in 2 MiB. They verify the
terminal frame and EOF and clear the cache when the reader closes. Larger
inputs use sparse positional reads. Lite restore computes the whole-body
SHA-256 when the archive carries a companion manifest. With an empty
manifest it still authenticates every frame and the terminal marker and
pins each sparse group before rereading it.

On macOS arm64, six alternating trials per path measured the positional
reader opening an AFE archive with an empty manifest, seeking to its
trailer, then reading the body. In ReleaseFast, the median fell from 5.99
to 2.34 ms for 1,409,024 bytes and from 185.08 to 169.13 ms for 44,933,120
bytes. These trials measured archive reading before database import and
index finalization.

Separate packaged macOS Debug runs each restored 64 documents with 16 KiB
of seeded random input per document. The median encrypted archive restore
was 1.09 s before the change and 0.99 s after it, over three trials per
build. Both runs verified every restored value, used independent source,
archive and destination keys, and passed a regular file as the staging path.
Peak process RSS was 217 and 219 MiB, respectively. Other builds shared the
host during the runs.

Five interleaved native Debug inspection trials on the same 1,414,206-byte
archive returned identical 64-document inventories.
Median inspection time was 0.856 s with sparse reads and 0.528 s with the
resident cache. A separate comparison through the packaged CLI discarded one
warmup per build and alternated their order across five trials. The medians
were 0.822 s and 0.525 s respectively. Highest process RSS was 103.8 MiB for
the sparse reader and 102.2 MiB for the cached reader. Each trial used a
regular file as the staging path and returned the same complete inventory.

A separate packaged Debug run compared the staged and direct multi-shard
readers on the same 2,832,868-byte AFE bundle. Its two shards held 128 documents
with 16 KiB of seeded random input per document. Both readers returned the
same complete inventory. Five alternating trials after warmup took 0.848 s
median with private staging and 1.382 s with direct reads. Peak process RSS
was 104.9 MiB and 104.5 MiB respectively. Direct inspection succeeded with
a regular file supplied as the staging directory. It removed plaintext
scratch and took longer on this fixture.
[Paired CLI benchmark](../scripts/bench/portable_backup_inspect.py)

On a 22,480,522-byte bundle with 512 documents across two shards, the same
packaged Debug readers took 5.91 s with staging and 8.66 s with direct reads
(medians of three trials per reader). A subsequent change lets inspection
retain up to 256 KiB of metadata and slice descriptors from the validation
pass. After validation, inspection presents this metadata before the documents.
When the catalog exceeds the budget, the reader streams a separate metadata
pass. In five paired runs on that larger fixture, the native Debug inspection
entry point took 5.37 s before the change and 4.17 s with metadata reuse.
The same entry point built with ReleaseFast took 0.475 s before the change
and 0.389 s afterward across 15 alternating pairs after warmup. Both optimized
builds inspected the same retained ciphertext with the same limits. These
entry-point timings exclude CLI initialization.

Five alternating trials with the rebuilt Debug CLI measured the full inspection
command, including initialization. Median elapsed time on the 128-document
fixture was 1.098 s with staging and 0.953 s with the bounded metadata reader.
On the 512-document fixture it was 8.336 s and 6.428 s respectively. The two
commands reported identical inventories for each archive. Peak RSS on the
larger fixture was 104.7 MiB with staging and 105.0 MiB with direct reads.

After validating every document against the expansion limits, encrypted
inspection reuses that admission when it rereads the same authenticated
blocks for the inventory. The source and each reloaded group still have to
match the validated archive. Five paired Debug CLI trials on macOS arm64
measured 0.966 s before the change and 0.700 s afterward on a 39,754-byte
AES-encrypted AFB1 fixture with 512 individually compressed documents of
about 256 KiB each after expansion. Each pair produced identical
inventory reports.

The pinned AFB2 reader also reuses the validated manifest and bounded
payload offsets during replay.

Five paired trials on a 126,112,085-byte archive with 1,440 documents
returned identical complete reports with scratch unavailable to either
build. Median elapsed times were 20.98 s before the change and 20.11 s with
reuse. Median process CPU was about 19.8 s for both builds, and peak RSS
was 104.7 MiB and 102.9 MiB, respectively.

To compare inspection of a retained portable archive on two CLI builds, run
the command below on the host that holds the recovery keyring. The earlier
CLI receives a private scratch directory on the selected volume. The current
CLI receives a regular file as its staging path. The benchmark requires
identical complete reports, discards one warmup per build, alternates the
remaining trials and records elapsed time, process CPU time, peak RSS and the
unchanged ciphertext SHA-256. Add `--baseline-no-scratch` when both
builds support inspection directly from encrypted frames.

```sh
python3 scripts/bench/portable_backup_inspect.py --baseline /opt/previous/antfly \
  --binary zig/zig-out/bin/antfly --archive /mnt/encrypted/retained.afe \
  --keyring /mnt/keys/recovery.json --work-dir /mnt/encrypted/bench
```

The server recovery regression also accepts `ANTFLY_RECOVERY_SERVER_BIN` for
testing a new CLI against an earlier server. It supplies an unusable scratch
path, checks a wrong key before publication, restores a row, removes the
archive and its key, restarts the server and reads the row again. The same
CLI and earlier server also passed all four replacement-volume drills on
encrypted APFS, recovering portable and native backups after both rewrap
and rekey. The rebuilt CLI and server containing the catalog encoding fix
(`c06b1fd9c5`) subsequently passed the cold restart and all four replacement
drills together on macOS arm64. The integrated arm64 package with SHA-256
prefix `7abef20537fa` passed the same no-scratch recovery and all four
encrypted APFS replacement drills. These runs used the same packaged
executable for the CLI, original server and recovery server.
[Recovery test](e2e/antfly/test_encrypted_volume_recovery.py)

For native file-key rotation, add `--rotation` to that command. The benchmark creates an encrypted source, measures physical snapshot, rewrap and rekey in rotating order, and reopens each output with its expected keyring. The JSON includes output bytes, elapsed time and peak process RSS for each trial.

To exercise cold recovery, build the Antfly binary and run this from the
`zig/` directory. The test mounts disposable APFS images on macOS or LUKS2
images with ext4 on Linux for the standalone source, retained export,
recovery key and replacement node. It removes the writer key and source
repository before restoring the original document on the replacement node.
The Linux run requires an isolated host with loop and device-mapper access.
[Volume requirements and qualification results](ENCRYPTION.md#exercise-failover-with-an-encrypted-data-volume-offline)

```sh
ANTFLY_BIN="$PWD/zig-out/bin/antfly" ANTFLY_QUALIFY_ENCRYPTED_VOLUMES=1 \
  uv run --project e2e/antfly pytest e2e/antfly/test_encrypted_volume_recovery.py
```

Remote repositories stay unpacked for deduplication, range access, and
incremental capture. The repository backend contract has streamed file upload
and materialization operations so native artifacts do not become whole-object
heap allocations. Exporting one snapshot to a file packs its reachable manifest
and blobs into AFB2; importing verifies the same hashes before publishing them
into a repository or native restore staging generation. Portable replay uses
the footer index for bounded-memory positional reads rather than caching the
whole archive.

Document inspection and restore validate the complete framing of a batch
before exposing a row. A cursor then borrows key and value slices from the
validated block. Native replay can resume at a row offset without building
a directory of every row. Staged restore preserves the encoded row bytes
when splitting a document batch into 128-row cache pages. The final page
can be shorter. Both document and artifact replay check the cached page
length against the checkpoint before applying any records.

The cursor test scans 65,536 uncompressed rows with allocation disabled
for the document size check. Each 128-row page of this small-row fixture
fits in a reusable 4 KiB buffer. Actual page bytes depend on row size.
Restore still holds the decoded block and pending cache writes until
commit. Document decompression, index updates and the destination store
have separate memory costs.

Dense vectors, sparse vectors and graph edges also pass a complete
framing check before restore consumes the first record. The readers
borrow unaligned little-endian bytes. Lite preflight reads the index and
document identities without allocating vector arrays. Standalone data
sync converts one dense vector at a time to native floats for validation
and scratch staging. Ordinary import retains the final writes for a whole
block to preserve atomicity.

Cohort and repository snapshot restore convert vectors, graph edges,
chunks, assets and lineage records in pages of up to 128 records. Page
scratch is released after encoding. A regression test converts 65,537
two-component vectors in 513 pages using a reusable 64 KiB scratch buffer.
This bound applies to that fixture. Encoded pages and the cache marker
stay together through commit, and larger vectors need more page scratch.

- The Go OpenAPI remains the public contract source.
- Zig uses the same public request and response structure as the Go
  implementation.
- If a Go-shaped request uses a backend or mode Zig does not support, it
  returns a clear error instead of inventing a Zig-only request shape.
- The production restore contract is asynchronous: restore requests validate
  and record durable restore intent quickly, while shard bootstrap and
  derived-index catch-up run outside the public HTTP request.
- Backup and restore use the existing DB snapshot/restore primitives. AFB2
  packages their portable logical stream or native physical generation; it
  does not invent another DB storage format.
- Stateful Raft/control-plane is the canonical owner of backup/restore.
  Backup/restore extends into serverless only once that stateful contract's
  remaining gaps (see [Open work](#open-work)) are closed.

#### Backup stream benchmark

Run the file codec checks and benchmark from `zig/` with a single
compiler job. The benchmark writes four synthetic archives in sequence
and uses a little over 2 GiB of temporary disk during rotation. The test
removes the fixture on exit.

```sh
zig build antfly-backup-stream-test -Doptimize=Debug -Dstrip=true -j1
zig build antfly-backup-stream-bench -Doptimize=ReleaseFast -Dstrip=true -j1
```

The benchmark alternates order across two pairs. Each file contains
4,097 full 256 KiB blocks and a 71-byte tail. Each block includes its
logical offset so a misplaced frame fails comparison. The write timer
includes the final file sync. The read timer covers sequential reading
and checking every byte on the same open file. The encrypted trials
also scan the entire archive to build a sparse index, then verify every
group in reverse order across the first AES-256-GCM key change. The
768 KiB allocator limit applies to the sparse reader. The keyring,
comparison buffers, stack and process runtime are separate. These
measurements exclude SQL, indexing, database publication and remote KMS.

The first encrypted trial rewraps the stream key. The second rotates the
data key and encrypts the payload again. Both read the original archive,
write a separate destination and sync it within the rotation timer. Each
operation uses a 320 KiB codec budget for this fixture with an empty
companion. After timing, the benchmark checks that the original keyring
cannot resolve the replacement ID and that the same ID with the wrong
key fails authentication. It then reopens with the replacement keyring
and verifies the length and SHA-256 digest of the entire plaintext.

Rekeying decrypts into the unused part of the destination frame and
advances its write position only after authentication. A companion
manifest is authenticated, resealed in its own allocation and wiped
before payload processing. A nonempty companion therefore adds its size
to the allocation budget. The destination remains private until the
source terminator and physical EOF have both been verified and output
finalization succeeds.

#### Clustered portable archive benchmark

`scripts/bench/cluster_portable_backup.py` captures one synthetic backup
across three shards with three replicas each. It alternates plaintext and
AES-256-GCM exports from the same retained snapshot. Each sample restores
into a fresh cluster, verifies the durable restore job and archive digest,
and removes the input archive, its key when present, and the staging
repository before reopening the stopped data voters. It verifies every
document directly on all three voters using group-local reads. The plaintext
restore uses an empty scratch directory.
The AFE restore receives a regular file as its scratch path so the run verifies
that the portable reader can restore without a scratch directory. Pass
`--scratchless-plaintext` to enforce the same condition for plaintext.
Use `--first-archive afe` to start the first pair with encrypted restore.

For QuePaxa, the benchmark can reselect the metadata owner up to twice
when the CLI reports the specific pre-admission owner rejection and
emits no receipt. It reuses the backup, restore idempotency key and
SHA-256 digest of the exact table manifest staged by the first request.
A lost reply, generic HTTP 503 error or even a partial receipt stops
submission. Each successful sample records the job ID, creation time and
manifest digest under `restore_job`. A later status response can supply
diagnostics only for the same admission.
When a retry occurs, `restore.admission_retries` records
the count. Elapsed time includes owner discovery between attempts, CPU
time sums all CLI attempts and peak RSS is the largest CLI peak.

`--identified-seed` uses QuePaxa's durable write identity for each
single-shard fixture batch. The runner retries ambiguous responses with
the same identity and payload within the original batch deadline,
cycling through the data coordinators after each retryable response. It
requires a committed receipt and reports the retry count for each shard.
`--restore-wait-seconds` sets the restore observation deadline and defaults
to 300 seconds. If the CLI exits after admission, the benchmark reads the
existing job and checks alternate coordinators if needed. It records the job's
phase and recovery counts before stopping that fixture and running the
remaining trials on fresh clusters. Each verified sample is also written to
standard error. A timed-out sample still fails qualification.
When a wait fails, the diagnostic server RSS includes follow-up status
requests. These samples are excluded from the paired performance report.

For Raft and QuePaxa, use `--protect-replicas` to enroll storage encryption
on the source voters and every fresh restore cluster. To exercise a
volume-only source and protected restore voters, use
`--protect-restore-replicas` instead. Each run stays on its selected
backend. The QuePaxa-specific flag names still require `--backend quepaxa`.

Pass the encrypted volume's mount point as `--work-dir` for protected Raft.
The runner puts each cluster in a new private directory, isolates scratch
and keyrings from caller settings, and checks the owners' device.
The mount check cannot establish the volume's encryption policy.
Provision and verify the encrypted volume before running the benchmark.

The benchmark authenticates primary, change-journal, projection and consensus
WAL envelopes and checks stopped data roots for a plaintext canary per shard.
Raft binds each WAL to the voter root, group and node. QuePaxa binds
it to the catalog incarnation, application, group, original membership
epoch and voter. After removing the archive, recovery key and restore
repository, the benchmark reopens the data voters and verifies every row.
It then stops the voters and repeats the envelope and canary checks.
Every injected crash requires live processes and the expected termination
status for each voter. For each authenticated owner, the store ID must
match the one observed before restart. Every portable restore must
use distinct store IDs from the protected source and earlier restores.
The JSON report counts verified directories without collecting key
material. The totals include WALs. The `source_verified_store_counts`
and `verified_store_counts_after_restart` fields separate consensus WALs
from other directories. With three shards on three voters the audit
checks 42 stores per cluster. Each voter has a session store and a root
projection. Each of the nine replicas has a group projection, primary,
change journal and consensus WAL.
These checks establish store identity and successful key unwrap.
They do not compare raw data keys. The audits run outside the timers.
For larger snapshots, `--backup-deadline-seconds` passes an explicit
deadline to the backup CLI and server. The CLI allows the usual socket
read window for delivery after that deadline.

Use a stripped ReleaseFast package for the 768-document qualification.
For an encryption-only build, run this command in `zig/`.

```sh
python3 tools/run_bounded_zig_build.py -- build antfly libantfly \
  -Doptimize=ReleaseFast -Dlocal-inference=false -Dstrip=true \
  -Dmetal=false -Dcuda=false -j1
```

Each trial restores one AFB and one AFE archive and alternates the order.
Source seeding and snapshot capture run once per invocation. For a
volume-only comparison, run the same command with a separate output
report and omit `--protect-replicas`. For a protected Raft comparison on
the same workload, change only `--backend` to `raft` and use a new report.

```sh
zig/e2e/antfly/.venv/bin/python scripts/bench/cluster_portable_backup.py \
  --binary zig/zig-out/bin/antfly --work-dir /mnt/encrypted \
  --backend quepaxa --rows 768 --value-bytes 65536 --trials 2 \
  --protect-replicas --backup-deadline-seconds 300 \
  --restore-wait-seconds 600
```

For the protected QuePaxa run above, save stdout in a new report. Use the
exit status to decide whether the run completed. A failed run can print a
partial report. Record the CLI digest before the run and the report digest
only after success. Keep both digests separately. To check the saved
measurements later, use the original options and those recorded values.

```sh
zig/e2e/antfly/.venv/bin/python scripts/bench/verify_cluster_portable_backup.py \
  --report "$REPORT" --report-sha256 "$REPORT_SHA256" --binary-sha256 "$CLI_SHA256" \
  --backend quepaxa --rows 768 --value-bytes 65536 --trials 2 \
  --protect-replicas --backup-deadline-seconds 300 --restore-wait-seconds 600
```

The [reviewer](../scripts/bench/verify_cluster_portable_backup.py) recomputes
the workload digest and archive costs. It checks the trial order, successful
job counts, manifest identities, three-way replication and store checks.
The example requires two complete AFB and AFE pairs, each with 2,304
verified replica rows per restore. A `consistent` result describes the
supplied report. It cannot certify the origin of a digest or a backup.

Run with the Python environment for `zig/e2e/antfly` and a filesystem that
encrypts the temporary cluster directories, snapshots, and scratch files.

```sh
zig/e2e/antfly/.venv/bin/python scripts/bench/cluster_portable_backup.py \
  --binary zig/zig-out/bin/antfly --work-dir /mnt/encrypted/bench \
  --backend raft --rows 384 --value-bytes 32768 --trials 2
```

The JSON separates snapshot creation, local archive export, restore, and
cold data-voter recovery. The cold recovery timer ends when the original
restored topology is present again. Document validation runs outside both
timers. The CLI peak RSS comes from the operating system. The
server RSS figure sums samples from all six server processes every 250 ms
and can miss shorter spikes. It may count shared pages in multiple processes.
`server_rss_by_process` records each server's starting RSS, its own sampled
peak and its RSS at the highest simultaneous total. Use the simultaneous
total for the cluster peak. Individual peaks can occur at different times.

The `cold_recovery_server_rss` samples start with the three metadata
processes. A stopped data voter contributes zero until the new process
starts. Each trial needs a simultaneous sample of all six live servers
before verification. Set `--max-restore-server-rss-bytes` and
`--max-cold-server-rss-bytes` independently on the reviewer to enforce
ceilings on the two sampled totals. Both checks apply to every trial.

The runner generates deterministic batches on demand and records the
SHA-256 of the ordered fixture. It regenerates the expected values in
bounded batches for source and cold reads. This keeps the Python driver
from holding all base64 values during restore. Source seeding wall time
includes generation and hashing. Individual write timings exclude both.

Source seeding reports the median, nearest-rank 95th percentile and maximum
batch completion time per shard. These times include any reads needed to
reconcile an uncertain write response, and the report counts those outcomes
separately. The volume-only and engine-encrypted modes seed the same canary
values. A 36-document smoke run on `06fcf44cf28f` verified the timing fields
and all 108 replica reads per archive in both protection modes.
The runner preserves completed source-shard measurements and the pending
batch in JSON if source seeding stops before snapshot capture. A generic
batch timeout has no pre-commit rejection evidence. The runner reads
back every expected effect within the original batch deadline and never
replays that write. The public batch API reports a timeout from the commit
hook as HTTP 409 with an unknown write outcome. Once the source snapshot
passes its checks, the runner
also preserves source measurements and completed samples if a trial fails.
Every entry in `failed_samples` identifies a restore CLI failure by
archive and trial, with the exit code and the last observed state of the
admitted job when available. An unexpected interruption leaves the active
trial under `incomplete_sample`. The runner exits with an error if any
trial failed. In a 36-document ReleaseFast fixture on encrypted APFS, an
intentional one-second AFE deadline preserved the admitted job and its
status. The subsequent AFB trial verified all 108 cold replica reads on a
fresh cluster and the series returned an error.

Staged snapshot import targets 1 MiB of logical key and value bytes per
page for primary rows and artifact and projection scans. A larger supported
record gets its own page. The durable cursor advances with the page's
effects, so a restart resumes at the next uncommitted record. This bounds
the replication and index work submitted together when an archive
contains large values.

Two pairs ran on encrypted APFS with the stripped macOS arm64 Debug CLI
`1b5d7fc63c29`. Raft captured the snapshot in 2.64 seconds. Each shard
contained 128 documents with 32 KiB of seeded input per document before
base64 encoding. All four restores verified all 384 values.

| Archive | Bytes | Export median | Restore median (range) | Highest restore CLI RSS | Highest sampled server RSS |
| --- | ---: | ---: | ---: | ---: | ---: |
| Plaintext bundle | 16,887,392 | 0.45 s | 48.53 s (48.01–49.06 s) | 36.9 MiB | 2,461 MiB |
| AES-256-GCM AFE | 16,889,103 | 0.92 s | 34.79 s (34.03–35.55 s) | 36.6 MiB | 1,501 MiB |

Restore includes repository preparation and waiting for the cluster to
publish the table. The encrypted samples started with lower server RSS.
The two pairs measure complete local recovery under these conditions.
Isolating cipher costs and qualifying remote storage and larger release
build workloads require separate runs.

The same package passed one QuePaxa pair using `--backend quepaxa`, with
36 documents and 16 KiB of seeded input per document. The benchmark waits
for the metadata restore owner before starting the timer. Both restores
verified every document across the three shards.

The stripped macOS arm64 Debug package `8acb14f61b12` passed one cold
recovery pair per backend on encrypted APFS with scratch unavailable for
both formats. Each shard held 12 documents with 16 KiB of seeded input
per document. Each restore checked all 108 replica rows after removing
the input and staging files. Other builds ran on the host.

| Backend | Archive | Bytes | Export | Restore | Cold reopen | Sampled peak server RSS |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Raft | Plaintext | 820,556 | 0.02 s | 13.64 s | 4.13 s | 1,830 MiB |
| Raft | AES-256-GCM AFE | 821,007 | 0.03 s | 11.43 s | 5.21 s | 1,832 MiB |
| QuePaxa | Plaintext | 820,567 | 0.02 s | 5.25 s | 1.08 s | 2,409 MiB |
| QuePaxa | AES-256-GCM AFE | 821,018 | 0.03 s | 6.63 s | 1.07 s | 2,555 MiB |

The stripped macOS arm64 Debug package `1be1d2726e56` passed one pair
per backend with 36 documents and 96 KiB of seeded data per document.
Each of the three shards crossed the logical page target. The plaintext
and AES-256-GCM archives were about 4.53 MiB on either backend.
Raft restored them in 22.85 and 22.43 seconds, respectively. QuePaxa
restored them in 14.92 and 14.86 seconds. Each of the four runs passed
all 108 local replica reads after cold reopen. Native tests also verify
cursor recovery and exact timestamps for an individual record larger
than the page target. Keep the same consensus backend when restoring
a portable archive. Transitions between Raft and QuePaxa are unsupported.

Larger trials used 64 KiB of seeded input per document. The 768-document
Raft fixture hit a write deadline while seeding. The 384-document
QuePaxa snapshot stopped on an ambiguous backup-freeze response. The
768-document QuePaxa plaintext restore lost a data voter after a
store-status reporting deadline. These attempts produced no paired timing
results. The data runtime now backs off and retries an expired store
report, preserving the pending observation while the data voter stays
online. A VoprIo regression verifies the backoff and pending report.
The stripped package `80149587b027` also passed the restore CLI timeout
and resume test and a mixed-table QuePaxa restore through coordinator and
data-voter crashes.

The 768-document QuePaxa rerun on `80149587b027` verified the complete
source fixture and exported a 67,309,290-byte plaintext archive. All
three voters were still running four minutes into restore. The CLI
reached its five-minute wait limit during staged import. Owner logs
reported `QuorumUnavailable` and `RaftBatchWriteOutcomeUnknown` while
applying import pages. The larger paired benchmark remains unqualified.
With byte-bounded pages, package `1be1d2726e56` again verified the
768-document source fixture and exported the plaintext archive. Its
restore reached the same five-minute wait limit. The run recorded
`RaftBatchWriteOutcomeUnknown` during page import and repeated
`QuorumUnavailable` during restore-job state reads.

The stripped macOS arm64 Debug package `280dec1fd41f` uses one
authoritative read per restore status poll. It passed CLI timeout and
resume and mixed-table QuePaxa recovery through coordinator and
data-voter crashes. Two earlier experiments changed consensus backends
and are excluded from recovery qualification. The [current fixture](e2e/antfly/test_backup_restore.py)
keeps the original replication mode through restore and restart.
The 768-document QuePaxa rerun verified the source
and exported the 67,309,290-byte plaintext archive. Its restore again
reached the five-minute wait limit. Logs recorded temporary metadata
quorum loss and `GroupLeaderUnavailable` while starting a restore owner.
The run produced no paired timing results.

The stripped macOS arm64 Debug package `f0b8d288529a` cold-reopened
all three encrypted QuePaxa data voters after restoring an AFE archive
and adding a full-text index. The test confirms the new index serves
before shutdown, removes the input archive and staging repository,
and checks every restored row by shard-local reads and the index
definition after restart. A pending index check keeps the replica off
the voting route until a reconciliation retry succeeds.

The stripped macOS arm64 Debug package `833e0b55e852` verifies the exact
durable publication receipt on the current owner when the original
restore descriptor is stale or index validation is pending. This lets
an already published voter resume quorum participation while later
index work follows ordinary query readiness. The encrypted cold-reopen
test verified strong public document lookups and searches explicitly
resolved to the newly added index from each data endpoint. The native
restore-owner tests rejected a mismatched scope and an unpublished
receipt and verified that receipt observation proposed no write.
[Cold recovery cases](e2e/antfly/test_backup_restore.py)

The merged QuePaxa package `68bd71465c4c` passed three same-backend
restore cases on encrypted APFS. In the protected five-voter case, a cluster
backup replaced a public table across three shards. With all five data
voters stopped, the test authenticated the protected primary and
projection stores, checked for plaintext sentinels, and verified the
restored rows locally on every voter after reopening. The package also
passed the five-voter control and cold recovery after adding an index.
Two additional experiments changed backends and are excluded.
The native QuePaxa metadata HTTP suite covered placement on
Raft data voters. The combined branch assigns distinct decoder versions
to the new QuePaxa capabilities and the encryption capabilities.
Rolling upgrades from the separate draft builds remain unqualified.

The 768-document rerun on `68bd71465c4c` verified the source and exported
a 67,309,294-byte plaintext archive. The restore CLI reached its five-minute
wait limit during staged import. The logs recorded `QuorumUnavailable`
on restore metadata reads and writes and `RaftBatchWriteOutcomeUnknown`
on import pages. Other local builds and cluster tests were active. The
benchmark stopped before the encrypted trial, so this run produced no
paired timings.

The stripped macOS arm64 Debug package `9f60f5b8a6e6` passed five
packaged recovery cases after sharing immutable checkpoint capture
between Raft and QuePaxa. The same public document workload survived
cold catalog and data quorum restarts on each backend and a fenced
standby promotion. The encrypted five-voter restore still recovered
every voter, and the cold restore with a new full-text index verified
strong reads and index queries across the three shards. Two QuePaxa graph
cases also recovered generated artifacts across disjoint voter groups,
with the index supplied at table creation and after shard placement.

The stripped macOS arm64 Debug package `119c4580b848` passed seven
packaged cases with unreachable-peer routing enabled. The shared
workload verified full-text index recovery after cold
Raft and QuePaxa quorum restarts and fenced standby promotion. Both
disjoint QuePaxa graph cases passed with cold peers unreachable. The
encrypted five-voter restore and the encrypted cold restore after index
creation also passed. Two native unit tests checked read transport error
classification, including that cancellation and local admission failures
do not put an endpoint in backoff.

An encrypted-first 768-document run on `119c4580b848` exported a
67,315,086-byte AES-256-GCM archive. The restore used the scratchless CLI
path and reached staged import. A read-only observation saw the job running
with zero tables published or complete. The CLI reached its five-minute
wait limit, and the original metadata endpoint returned HTTP 503 on the
follow-up lookup. Data-owner logs recorded uncertain import-page writes
on all three shards. The run produced no paired timings.

On the same package, a 36-document pair with 16 KiB of input per document
restored in 5.58 seconds for AFE and 5.30 seconds for AFB. Each verified all
108 local replica reads after cold reopen. A separate one-second wait
timed out after admission and reported the existing job as queued with zero
published tables. The forced timeout remained a failed benchmark sample.

The restore coordinator now uses the first import request to admit each
nonempty owner. The owner commits admission before reading the archive and
resumes subsequent requests from its durable cursor. This removes the
separate admission request on each worker slice. QuePaxa starts its peer
round budget after encoding the page, within the original caller deadline.
Native portable and table-cohort tests assert zero separate nonempty
admission requests. The stripped macOS arm64 Debug package `7b4ad1fcf736`
passed 11 cases, including encrypted five-voter recovery, encrypted recovery
after creating an index, and portable, native, and legacy-tree recovery
through coordinator and data-owner crashes on Raft and QuePaxa. The same
package recovered exact DAG receipts and lost metadata handoff replies.

On `7b4ad1fcf736`, the encrypted-first QuePaxa pair completed for 768
documents with 64 KiB of seeded input each. The local encrypted APFS
fixture captured the snapshot in 11.65 seconds. Each sample durably
published the restored table and verified all 2,304 replica reads after
cold reopen with the archive, staging repository, and archive key when
present removed.

| Archive | Bytes | Export | Restore | Cold reopen | Peak CLI RSS | Sampled peak server RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| AES-256-GCM AFE | 67,315,081 | 5.94 s | 249.41 s | 1.38 s | 37.8 MiB | 5,627 MiB |
| Plaintext AFB | 67,309,290 | 2.02 s | 260.75 s | 1.08 s | 43.7 MiB | 5,955 MiB |

Both trials logged peer wait expirations on import proposals around slots
15 and 24. Subsequent attempts advanced the durable import and completed.
The single Debug pair measures total local recovery latency. Release
builds, repeated trials, and a larger corpus remain to be measured.

The stripped macOS arm64 Debug binary `545f8ad9c7be` passed seven packaged
cases after integrating the shard deadline and named full-text write
coalescing changes. Raft and QuePaxa each retried native and portable
partial backups with the same backup ID after a cold catalog restart.
Each case verified that the partial backup stayed unpublished and that
the retry published one complete manifest. Encrypted five-voter recovery,
encrypted recovery after index creation, and QuePaxa cold full-text
recovery also passed. Two native tests verified coalescing eligibility for
plain full-text indexes and re-evaluation after a catalog revision change.
The stripped ReleaseFast binary `14f39b987125` passed the same seven
packaged recovery cases.
With engine-level protection enabled, the 36-document pair verified
all 108 replica reads per format. A 768-document Debug run under concurrent
compilation seeded and verified the source rows, then hit the CLI response
timeout while capturing the snapshot. Neither restore trial started.
The rebuilt ReleaseFast CLI `638601dd3a47` completed a backup whose test
server delayed its response for 31 seconds within a 40-second budget. The
previous CLI timed out at 30 seconds with the same request. The rebuilt
CLI also passed the admitted-restore timeout and job observation test.

The first 768-document run with protected replicas on `638601dd3a47`
stopped during seeding when one uncertain write could not be verified.
A fresh run captured the protected source snapshot and exported a
67,315,337-byte AFE archive using the explicit backup deadline. The stopped
source audit passed. The destination materialized encrypted source spools
for all three shards. The restore wait reached ten minutes. The admitted
job was queued with `RestoreValidationPending` and zero published or
completed tables. Logs recorded owner-routing and apply availability
errors. Large protected-replica restore qualification remains open.

After merging the QuePaxa cold-quorum and split recovery work, the
stripped macOS arm64 Debug binary `1a70676f3bcc` passed ten packaged cases
in 235 seconds. The cases covered automatic split and first cross-shard
write after a cold restart on Raft and QuePaxa, five-voter encrypted
QuePaxa restore, encrypted QuePaxa restore after index creation, and
DAG handoff and document recovery across Raft and QuePaxa quorums. A
focused native test checked that the restore path retries application of
the same committed slot through writer and owner contention, verifies
its exact receipt, and preserves a deterministic rejection.

The 768-document Debug retry with both source and restore voters encrypted
was stopped during source seeding after sustained writer contention on
the first shard. Use `--protect-quepaxa-restore-replicas` to exercise the
same destination checks with a source provisioned on an encrypted volume.
The harness reports source and destination engine protection separately.
It also reports source seeding time, per-shard batch outcomes recovered by
reading back the rows, and source replica verification time separately
from snapshot capture, archive export and restore.
On `1a70676f3bcc`, the destination-only 768-document run captured the
source and exported a 67,315,333-byte AFE archive. It advanced through
two shard imports and applied pages on the third. The ten-minute wait
expired with attempt 27 queued under `RestoreValidationPending` and zero
published or completed tables. The paired AFB trial did not start.
The same destination-only mode passed with 192 documents of 64 KiB raw
input each across three shards. AFE restored in 75.15 seconds and AFB in
75.25 seconds. Each run verified the stopped voters' protection and checked
all 576 replica rows after deleting the archive and recovery inputs and
cold-starting the voters. These are single Debug measurements on encrypted
APFS.

The sharded importer can advance one page on each of up to three owners
in a wave. It records each completed shard independently and still waits
for every import and validation receipt before publishing. A focused
test verified that an unavailable first shard leaves the coordinator
cursor at that shard while a later shard records its receipt. On retry,
the coordinator skipped the completed shard. The stripped macOS arm64
Debug package `148b02f41a95` also passed eight packaged cases covering
Raft and QuePaxa restore, coordinator crash, damaged archive rejection,
five-voter protected recovery, and protected recovery after index
creation.

The same stripped package restored 768 documents of 64 KiB raw input
each across three shards to engine-encrypted QuePaxa voters. The
67,315,342-byte AES-256-GCM AFE archive restored in 269.41 seconds and
the 67,309,551-byte AFB archive in 336.88 seconds. For each format the
stopped stores passed the protection audit and all 2,304 replica row
reads passed after a cold restart without the archive, its recovery key
when applicable, or the restore repository. These are single Debug
measurements with the source on encrypted APFS.

A second 768-document run used engine encryption on both clusters. The
source verified all 2,304 replica reads and passed the stopped-store audit.
During seeding, 53 batches returned an uncertain outcome and were confirmed
by reading the expected rows. AFE restored in 301.08 seconds and passed the
destination protection audit and all 2,304 cold-start replica reads. The
AFB trial reached the ten-minute wait after a metadata quorum interruption.
The original metadata worker regained the same ownership generation and
could serve quorum reads. The restore stayed on attempt 6 in `running` with
zero published or completed tables.
The regression test reproduced the stranded job by suspending two metadata
voters while the restore was running. The stripped package `06fcf44cf28f`
rebuilt the queue after the original worker regained the same generation
and completed the same job on a later attempt. It also passed both Raft and
QuePaxa coordinator crash cases and the encrypted five-voter restore case.

On `06fcf44cf28f`, a fresh 768-document protected source verified all
2,304 replica reads in 13.46 seconds and passed the stopped-store audit.
Seeding took 701.79 seconds and the harness confirmed 42 uncertain batch
outcomes by reading the expected rows. Snapshot capture took 35.89 seconds.
The 67,309,562-byte AFB archive restored in 274.29 seconds, and the
67,315,353-byte AES-256-GCM AFE archive restored in 288.09 seconds. Both
destination clusters passed the stopped-store audit and all 2,304
replica reads after cold restart with the recovery inputs removed. These
are single stripped Debug measurements on encrypted APFS.

The stripped macOS arm64 ReleaseFast CLI `3feee1435239` ran the same
768-document workload on encrypted APFS. With both source and restore
voters engine-encrypted, seeding took about 260 seconds and two uncertain
batch responses were verified by reading the expected documents. The
per-shard median batch time was 0.28–0.89 seconds and the 95th percentile
was 4.52–6.08 seconds. The source passed local reads on all three replicas
of each shard and the stopped-store protection audit.

The two AFB restores completed in 187.67 and 175.16 seconds. The first
AES-256-GCM AFE restore completed in 207.76 seconds. All three passed the
stopped-store protection audit and all 2,304 replica reads after cold
restart with the recovery inputs removed. The second AFE trial reached
the 600-second wait deadline. The admitted job was still `running` at
attempt 18 with `RestoreValidationPending` and zero published or
completed tables. Metadata and data voters logged quorum and authority
interruptions during the timed-out trial.

The volume-only comparison used the same binary and seeded rows on
another encrypted APFS image, with engine encryption disabled on both
clusters. Seeding took about 132 seconds. Reading the expected documents
confirmed one uncertain batch response. The per-shard median was 0.20–0.52 seconds
and the 95th percentile was 1.25–3.44 seconds. AFE restored in 177.68
seconds and passed all 2,304 cold replica reads. The AFB command reached
the 600-second wait deadline. The subsequent job lookup reported
`succeeded` at attempt 15 with one published and completed table and zero
tables pending durability. The harness stopped before it could verify
cold recovery or run the second pair. Cluster quorum and ownership
interruptions occurred with volume-only protection as well. These local
runs captured the incomplete comparisons before the retry change.

The restore coordinator preserves its current attempt when a data owner
cannot complete the QuePaxa read barrier before an import page, or when
metadata confirms that a staging command did not apply. It reads durable
progress again after a bounded delay. A submitted page with an uncertain
outcome still goes through receipt reconciliation. The linked data and
authenticated HTTP tests cover these retry classifications.

The stripped macOS arm64 ReleaseFast CLI `8f292bb2cca3` also passed a
packaged recovery drill that interrupted metadata quorum and verified
that the same job resumed when the owner regained quorum in the same
generation. Both protection modes completed two archive pairs for the
768-document workload on encrypted APFS. The engine-encrypted source
seeded in 252.98 seconds, checked all 2,304 replica reads in 8.16
seconds, and captured the snapshot in 13.23 seconds. The volume-only
source took 161.61, 4.91, and 8.72 seconds respectively. Read-back
verified two uncertain engine-encrypted batches and one volume-only
batch. The engine-encrypted clusters passed the stopped-store
protection audits. Every restore verified all 2,304 replica reads
after cold restart with the recovery inputs removed.

| Protection | Archive | Bytes | Restore trials | Highest restore CLI RSS |
| --- | --- | ---: | ---: | ---: |
| Engine and volume | AFB | 67,309,551 | 192.43 s and 183.20 s | 42.2 MiB |
| Engine and volume | AES-256-GCM AFE | 67,315,342 | 263.37 s and 275.50 s | 37.6 MiB |
| Volume only | AFB | 67,309,558 | 129.75 s and 188.19 s | 43.5 MiB |
| Volume only | AES-256-GCM AFE | 67,315,349 | 144.76 s and 137.07 s | 37.8 MiB |

The first 3,072-document scale attempt used stripped ReleaseFast CLI
`514f09a803d6`, 64 KiB of seeded input per document, and engine
encryption on encrypted APFS. The first 1,024-row shard seeded in
607.36 seconds. Read-back confirmed 27 uncertain writes. A generic
write timeout stopped seeding the second shard before snapshot capture,
so this attempt yielded no export or restore measurements.
The next attempt completed the first shard in 544.24 seconds and read
back 19 uncertain batches. Its report retained an unresolved four-row
batch at offset 796 of the second shard after a deadline response.
With durable write identities, the first two shards seeded in 549.25
and 868.96 seconds with 24 and 48 retries, respectively. The third
shard stopped at offset 400 before snapshot capture when the server
returned a JSON deadline response with HTTP 500. The benchmark now
treats that specific response as ambiguous and retries the same identity.
The public batch route now maps an unqualified deadline from the commit
hook to HTTP 409 and omits `Retry-After`. A caller can reconcile a
durable write identity without treating the deadline as an abort.
A 36-document drill discarded one committed response at the client and
presented that deadline response to the retry loop. A second coordinator
returned the committed result for the unchanged request. Both archive
formats then restored and verified all 108 cold replica reads each.

The next 3,072-document run on the same stripped ReleaseFast CLI
completed all three shards in 505.68, 760.59 and 747.74 seconds with
22, 33 and 36 identified batch retries. All 9,216 source replica reads
passed in 54.74 seconds. Snapshot capture took 38.15 seconds.
Exporting the 269,182,100-byte AES-256-GCM AFE took 7.31 seconds.
Restore took 1,400.02 seconds, with a peak CLI RSS of 37.8 MiB and a
sampled aggregate server RSS peak of 4.31 GiB. After removing the
archive, archive key and recovery repository, the three data voters
rejoined in 1.09 seconds and served all 9,216 group-local document
reads. This was a single run on a shared host with concurrent builds.
Metadata quorum interruptions and ambiguous import writes occurred
during restore. The paired 269,159,929-byte plaintext AFB exported in
10.99 seconds. Its restore returned HTTP 503 before job admission when
the selected metadata owner lost authority. The CLI emitted no job
receipt. This trial provides no paired restore timing.

A separate 36-document drill with `--exercise-restore-owner-handoff`
sent the first restore request for each
archive to a metadata node that did not own restore jobs. AFE and AFB
each recovered with one retry using the staged manifest. After removing
the restore inputs and restarting the data voters, each cluster passed
all 108 local reads and retained all 30 verified encrypted directory
identities. The large paired timing remains outstanding.

The next implementation checks for a late application receipt when
a QuePaxa restore proposal or apply wait expires. Once the peer task
has joined, a caller with remaining time can check the local journal
without waiting for the replica lock. The result must match the slot,
request ID, command bytes and prefix hash. A recorded rejection remains
a rejection. Unavailable or mismatched evidence preserves the unknown
outcome for durable reconciliation. The timing above predates this
change.

A separate 36-document verification run on `514f09a803d6` checked 30
directory store IDs on each of the source, AFE restore and AFB restore
clusters. Across the three voters these covered three root projections,
nine group projections, nine primaries and nine change journals. Both
restores passed all 108 cold replica reads and the second stopped-store
audit. All 90 store IDs were distinct across those clusters. The
consensus WAL enrollment files were checked separately and are excluded
from the ID count.

After the verifier began authenticating WAL envelopes, a 36-document
correctness run on encrypted APFS with stripped Debug CLI `50092dc24119`
checked 39 distinct stores per cluster. The source and both cold restore
clusters had nine consensus WALs and 30 other directories each. All 117
store IDs were distinct across clusters. The AFB and AFE restores each
retried once after an intentional owner rejection and passed 108 local
replica reads with recovery inputs removed and scratch unavailable.

#### QuePaxa paired recovery on December 29 UTC

Two new runs completed the 3,072-document comparison on an Apple M4
with 16 GiB RAM and FileVault. Both used CLI `adc9a347dd90` (SHA-256
prefix), Zig 0.17.0 and the stripped ReleaseFast configuration above.
The source diff over `9db1f584e8` had SHA-256 prefix `f919619c2618`.
The Python benchmark diff had prefix `f1181807505b`. This package
predates the later changes to the polling deadline and native checkpoint
receiver. These trials measure portable restore.

Each run used a fresh three-shard, three-voter source and two independent
restore clusters. Use the following arguments in addition to the CLI and
work directory paths, reversing the last argument for the second run.

```sh
--backend quepaxa --protect-quepaxa-replicas --identified-seed \
  --scratchless-plaintext --rows 3072 --value-bytes 65536 --trials 1 \
  --backup-deadline-seconds 600 --restore-wait-seconds 2400 --first-archive afe
```

The source data digest began with `00d452768a07` in both runs. The AFE
and AFB payload digests matched within each pair. Each source and each
cold restore passed all 9,216 replica reads and the identity audit of
nine consensus WALs and 33 other protected stores. The input archive,
archive key and staging repository were gone before each cold reopen.
No large trial retried admission. A separate 12-document run forced
owner handoff. Each format reselected the owner exactly once and
passed 36 cold replica reads.

| Order | Archive | Export MiB/s | Inspect s | Restore s | Peak restore CLI MiB | Sampled server peak MiB | Cold reopen s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| First pair, first | AFE | 937.9 | 2.67 | 82.27 | 27.52 | 5,721 | 1.57 |
| First pair, second | AFB | 1,531.6 | 2.09 | 90.73 | 26.89 | 5,792 | 1.49 |
| Second pair, first | AFB | 1,614.8 | 2.02 | 95.23 | 26.95 | 5,405 | 1.37 |
| Second pair, second | AFE | 957.9 | 2.61 | 93.60 | 27.50 | 5,400 | 1.41 |

Export rates use 269,182,108 AFE bytes or 269,159,932 AFB bytes.
Snapshot capture took 3.64 and 2.51 seconds separately. The server
peak is the highest simultaneous sum of RSS on the three metadata and
three data processes sampled at 250 ms intervals. It excludes the CLI.
Shared pages can appear in more than one process. The four trials do
not establish a restore speed advantage for either format.

The series measures complete local recovery on one macOS host. Isolating
cipher overhead requires controlling consensus, host load, and filesystem
I/O across larger repeated runs.

On the stripped macOS arm64 Debug CLI `2ea111038b36`, both formats passed
with `--scratchless-plaintext` on encrypted APFS. The Raft run restored
192 documents with 64 KiB of seeded input each, and each shard crossed
an archive chunk boundary. The QuePaxa run restored 36 documents with
16 KiB of seeded input each. The native preflight suite also rejected a
damaged later shard before creating the repository in either format and
rejected changed or mismatched plaintext during shard publication.

The same stripped CLI staged both formats into MinIO on encrypted APFS
with scratch unavailable. An incomplete archive left no objects under the
destination prefix and no visible table. The valid restores verified the
size and SHA-256 digest of each of the three shard objects against the
published repository manifest. After discarding the input archive and
its key, all three restarted Raft data voters returned the recovered rows
from their local shards. The test uses the S3 integration settings and
the AWS CLI for object verification.
[S3 recovery case](e2e/antfly/test_backup_restore.py)

The opt-in multipart case exported an AES-256-GCM archive from encrypted
Lite and restored a shard larger than 64 MiB through MinIO on encrypted
APFS. The same stripped CLI rejected the truncated archive before it
created any destination objects. For the valid archive, MinIO reported
multiple parts and a first part shorter than the complete object. The
downloaded object matched the manifest's size and SHA-256, and all three
cold-restarted Raft data voters returned the sampled documents after the
archive and its recovery key were removed. Enable this case with
`ANTFLY_S3_MULTIPART_E2E=1` and the existing S3 integration settings.

With a loopback HTTP S3 endpoint, the test also injects a failure after
MinIO accepts part one. A proxy rejects part two with `InvalidPart` and
observes Antfly abort the upload. The repository has no completed objects
or active uploads under the restore prefix, and the table remains hidden.
A retry from the same archive completes and passes digest and cold-restart
verification.

### Durable Restore Jobs

- Restore creation returns a durable `RestoreJob`. Its `job_id` is an opaque
  decimal string so every SDK can round-trip it without numeric precision loss.
- `antfly restore --wait-timeout SECONDS` starts the observation budget
  after admission. With `--job-id`, it starts before the first lookup.
  Polls share one deadline, including HTTP time and pauses. A zero budget
  issues no polls. A terminal admission response needs no poll. If a wait
  times out after admission, retain the printed receipt and continue with
  `antfly restore --job-id ID --wait`. A timeout does not cancel the job.
- When a caller supplies an idempotency key, table and cluster admission
  must return the same key. A missing or different key leaves the outcome
  uncertain. Reconcile the original request before making another submission.
  Later observations must match the admitted job ID, creation time, backup
  ID, scope, table and key, even after a worker change. A new admission can
  reuse a job ID after expiration. Its creation time distinguishes it from
  the original job. Protected native restores also pin the destination
  policy and signed manifest.
- For a `503` with `admission_outcome=unknown`, CLI diagnostics preserve
  the validated `job_id` so you can check whether the restore was admitted.
  For a `409` with `code=backup_outcome_ambiguous`, check the reported
  `backup_id` and `artifact_backup_id` against the backup inventory before
  retrying. The CLI only forwards validated identifiers from these receipts.
- A detached wait pins the first valid job it reads. From the first GET
  onward, it retries 408, 429, 502, 503 and 504 within the same deadline.
  It also tolerates up to five consecutive 404 or 500 responses during
  handoff. A lookup without `--wait` or `--wait-timeout` makes one GET.
  Neither path repeats the restore submission.
- Restore status uses one authoritative job record for both authorization and
  the response. If the replicated job store is temporarily unavailable,
  status returns `503` with `Retry-After`. Continue observing the same job ID
  when authority returns.
- `expires_at_ms` is absent while work is queued or running and is assigned only
  when the job reaches a terminal phase.
- Explicit idempotency keys are scoped by authenticated principal and restore
  resource. Reusing a key for the same scoped request returns the original job;
  unrelated users and tables cannot collide.
- Explicit table lists are bounded at 256 entries to keep request and initial job
  records bounded. Cluster-wide backup and restore support up to 4096 tables and
  reject larger clusters before backup artifacts are created.
- Publication and completion checkpoints are stored as canonical ordinal ranges.
  Sequential cluster restores therefore retain constant-sized progress state;
  even maximally fragmented progress remains below the durable 64 KiB job-record
  limit.

## Architecture Shape

### Table Backup Flow

On QuePaxa, exercise backup with every voter online after provisioning
or upgrading. The first backup requiring a new decoder needs all voters
to confirm support before the group can commit activation. If a voter
is unavailable or too old during that check, the table and cluster
backup endpoints return HTTP 503 with code `backup_decoder_unavailable`.
Check voter health and versions before retrying. After activation,
a majority can export another backup while one voter is offline.
See [recovery after disk loss](ENCRYPTION.md#recovering-after-the-loss-of-a-data-volume).

Table backup is a thin public API over:

1. metadata snapshot for the table
2. per-range/per-group local DB snapshot export
3. a table backup manifest written to the target location

The table backup artifact contains:

- table metadata
  - schema
  - `read_schema` / migration metadata
  - index definitions
  - shard/range layout needed for restore
- one snapshot payload per participating shard/group
- a table-level manifest that maps table metadata to shard snapshot locations

`POST /tables/{tableName}/backup` implements this: route match in
`zig/pkg/antfly/src/api/http_routes.zig`, handler in
`zig/pkg/antfly/src/api/http_server.zig`, a backup service module in the
API/metadata layer, metadata lookup for the target table, per-shard snapshot
export via `DB.snapshot(...)`, and manifest + metadata file output under a
`file://...`, `s3://`, or `gs://` location. The request is synchronous today:
it completes after files are written and returns a `201` response with a
Go-shaped body.

### Table Restore Flow

`POST /tables/{tableName}/restore` (route match in
`zig/pkg/antfly/src/api/http_routes.zig`, handler in
`zig/pkg/antfly/src/api/http_server.zig`) is shipped for `file://`, `s3://`,
and `gs://` single-range tables, and remains table-scoped and fail-if-exists,
matching the Go table API.

Table restore is an asynchronous table lifecycle operation. The public
request validates and accepts restore work, then returns the Go-shaped `202`
response without waiting for full-text, vector, graph, or
generated-enrichment indexes to drain.

The production restore flow is:

1. parse the request body and validate the backup location
2. enforce table restore error precedence before manifest I/O:
   - if the target table already exists, return `400 restore target already exists`
   - only then read and validate the backup manifest
3. create durable restore intent in metadata, including:
   - target table name and table id
   - `backup_id`
   - backup location
   - per-range `snapshot_path`
   - restore phase/progress records
4. return `202 RestoreJob` once the durable job store has accepted the intent
5. let placement/bootstrap workers restore shard snapshots into replica storage
6. write a local per-shard `.restore-state` marker after primary data restore
   completes, then reopen restored DBs and rebuild/replay derived state in
   background
7. clear restore intent and mark the table ready only after required shard
   restore progress and managed-index readiness have been observed

The local shard marker format is intentionally versioned and breaking while the
restore API is not yet used in production. `restore_state_v2` records:

- `backup_id`
- `location`
- `snapshot_path`
- `group_id`
- `phase`
- `primary_restored`
- `runtime_repair_complete`
- `last_error`

`primary_restored=true` means the logical store contents have been copied into
place. It does not mean the table is query-ready. Metadata restore progress must
keep the table restore intent active until every required placement reports
`runtime_repair_complete=true`.

Snapshot import also has a crash-recovery marker. `restore_import_v1` must be
written before primary-store import begins and must include `snapshot_root`,
`backup_id`, `location`, `snapshot_path`, and `group_id`. If the process dies
before `.restore-state` is written, startup recovery replays the primary-store
import from `snapshot_root` and then writes `restore_state_v2` with the same
identity. Restore code must not synthesize an empty restore identity during this
path, because metadata progress matching depends on the backup/table identity.

Runtime repair is resumable by phase. The current phase sequence is:

- `runtime_repair` / `reset_watermarks`
- `rebuild_graph`
- `rebuild_artifacts`
- `replay_enrichments`
- `drain_async`
- `sync_indexes`
- `complete`

The repair worker must not rely on a wall-clock timeout around the whole repair.
It should advance one durable phase at a time, yield between attempts, and allow
shutdown/deinit to observe bounded progress instead of blocking on a single
untracked restore operation.

#### Restore Status and Readiness

Restore state must be visible through the table status surface, not only through
the response to the initial restore request. Operators and clients need a stable
place to poll after the `202` response returns.

The table lifecycle distinguishes at least:

- `creating`
- `ready`
- `restoring`
- `deleting`
- `failed`

While a table is `restoring`, status includes restore-specific details:

- `backup_id`
- restore phase, for example:
  - `accepted`
  - `runtime_repair`
  - `rebuild_graph`
  - `rebuild_artifacts`
  - `replay_enrichments`
  - `drain_async`
  - `sync_indexes`
  - `ready`
  - `failed`
- started/completed timestamps where available
- last error string when failed
- per-shard progress from restore progress records
- per-index readiness/catch-up state from managed-index runtime status

Read behavior is explicit while restore is in progress:

- primary-key lookup and scan may become available once the primary store is
  restored
- full-text, vector, sparse, graph, and generated-enrichment queries either
  return a clear restoring/not-ready response or report degraded index
  readiness until their required indexes catch up
- when all required shards and indexes are ready, the table lifecycle becomes
  `ready`

Cluster restore returns per-table trigger/skip/failure statuses, but those
statuses are an admission result. The durable source of truth after admission
is the per-table lifecycle and restore status.

The metadata model has restore intent fields on table/range records, projected
restore progress records, and a restore-pending readiness overlay (see
[Open work](#open-work) for the remaining hardening to make public table
restore use this path consistently on every route).

### Bootstrap Model

Backup restore should not be modeled as ordinary Raft peer snapshot transfer.

Zig has two distinct bootstrap source kinds:

- `raft_snapshot_fetch`
  - used for real Raft replica catch-up from another node
  - carries a Raft snapshot locator and transport source node
- `backup_db_snapshot_restore`
  - used for backup/restore provisioning from backup artifacts
  - carries:
    - `backup_id`
    - backup `location`
    - per-range `snapshot_path`

Production replica/bootstrap metadata carries that source explicitly instead
of only a mode bit. Metadata restore intent carries the range-scoped backup
source, and both raw and managed hosts consume `backup_db_snapshot_restore`
directly before replica startup, including catalog replay on restart, instead
of treating backup restore as a Raft peer snapshot fetch. The remaining gap is
not bootstrap routing; it is deeper runtime coverage and operational hardening
around the explicit backup bootstrap source (see [Open work](#open-work)).

Metadata/operator status reports how many projected placement intents are
waiting on Raft snapshot bootstrap vs backup restore bootstrap, so the
bootstrap mix is visible without inspecting every placement record manually.

Host/runtime status exposes per-group backup bootstrap progress for the
explicit backup path:

- kind
- phase:
  - `preparing`
  - `succeeded`
  - `failed`
- attempt count
- last update time
- last error string when bootstrap fails
- source fields for backup restore:
  - `backup_id`
  - `snapshot_path`

That status is owned by `raft.Host` and is surfaced through `HttpHost`,
`ManagedHost`, and `ManagedHttpHost`, so the explicit backup source handling is
shared across raw, HTTP, managed, and managed-HTTP host entrypoints instead of
being reimplemented in each wrapper. The metadata admin snapshot now also
includes those local bootstrap status records, so operators can see concrete
per-group restore/bootstrap state next to placement intents and restore
progress.

## Cluster Backup and Restore

`/backup`, `/restore`, and `/backups` are implemented for stateful backups
over `file://`, `s3://`, `gs://`, and `az://`:

- cluster backup writes a cluster manifest plus per-table manifests under the
  same location
- backup IDs are immutable publication keys: generation-scoped payloads are
  committed by a conditional public manifest, and reuse returns `409`
- restore modes (`fail_if_exists`, `skip_if_exists`, `overwrite`) follow the
  Go cluster contract
- unsupported table layouts fail per-table instead of restoring

Cluster backup admission and maintenance share a repository reservation.
On remote storage, release writes a fresh vacancy marker conditional on the
observed object revision. A later writer can claim that vacancy once.
On a filesystem the publication lock protects the same transition.

When a committed manifest belongs to a different attempt, reconciliation
records the conflicting journal in quarantine before retiring its cleanup
fence. A canceled pass can resume by verifying the quarantined journal.
A legacy cleanup name can locate an attempt, but cannot authorize releasing
a newer fence. An active publisher retains its lease until expiry.

## Object Store Backends

Object-store backup locations are supported alongside `file://`, through a
backend-neutral backup IO seam; `file://` remains the reference path. `s3://`,
`az://`, and `gs://` (with `gcs://` accepted as a compatibility alias) are implemented
for both table and cluster backup/restore.

For Azure, keep credentials in the configured connection. Restore source
identities reject query strings, including SAS tokens. Streaming uploads
revalidate the source before publishing the block list. A failed attempt
can leave uncommitted blocks until Azure expires them.

Azure version inventory and exact-version deletion are outside the current
object-store interface for this backend. Account for retained blob versions
and snapshots separately before retiring a wrapping key. A successful
restore of the current blob only verifies that copy.

## E2E Parity Coverage

Public Zig parity coverage includes:

- table backup/restore route coverage
- cluster backup/list/restore round-trip
- cluster restore modes `fail_if_exists` and `skip_if_exists`; destructive
  overwrite fails closed
- cluster partial success reporting for mixed valid and invalid table sets
- cluster partial success reporting for unsupported multi-range tables
- table backup rejection while schema migration is still rebuilding
- table restore rejection for backup manifests that still carry
  migration-state metadata
- table restore rejection when the target already exists
- table restore rejection for manifest/table-name mismatches
- public request validation for malformed backup/restore bodies and
  unsupported locations
- `/backups` validation for missing or unsupported locations
- cluster restore rejection for invalid `restore_mode`
- managed embeddings backup/restore with index status and semantic query
  checks
- managed sparse embeddings backup/restore with index status and sparse query
  checks
- chunked managed embeddings backup/restore with chunk artifact checks
- graph backup/restore with graph index status and query checks

Request/validation parity runs in `e2e/antfly/test_backup_restore.py`, including a
split `metadata` + `data` round-trip gate that covers table backup/restore,
cluster backup/restore, restore modes, and partial-status reporting. The
remaining gap is broader Go-contract coverage breadth, not basic restore
viability (see [Open work](#open-work)).

## Risks

- metadata restore may drift from actual DB/index snapshot contents if the
  table manifest is underspecified
- object-store backend depth can blur storage-format problems with transport
  problems if changed alongside the core backup format
- a serverless-first backup design would likely conflict with the canonical
  mutable-table contract, which is why serverless integration follows the
  stateful contract rather than leading it (see [Open work](#open-work))

## Open work

- **Serverless integration**: serverless does not yet interact with
  backup/restore. The intended shape is for serverless to reuse the same
  public table contract, with the backup source of truth coming from
  canonical table metadata and backing storage rather than from published
  generations/manifests directly. This should not start before the stateful
  API is stable.
- **Broader Go-contract parity depth**: deepen cluster backup/list/restore
  parity coverage against the Go e2e contract beyond what is listed under
  [E2E Parity Coverage](#e2e-parity-coverage).
- **Backup bootstrap operational hardening**: deeper runtime coverage and
  operational hardening around the explicit `backup_db_snapshot_restore`
  bootstrap source (routing itself is done; see [Bootstrap
  Model](#bootstrap-model)).
- **Restore status path consistency**: make public table restore consistently
  use the durable asynchronous restore path on every route, and remove
  synchronous `runUntilIdle`/derived-index drain from the HTTP critical path
  where it still exists.
- **Provider-backed semantic embedding rebuild during restore**: not
  confirmed to exist; unverified whether embedding regeneration (as opposed
  to restoring already-computed embeddings) is supported during restore.
