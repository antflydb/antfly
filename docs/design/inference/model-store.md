# Managed model store

How `antfly inference pull` lays out models on disk, shares identical bytes,
removes installations, and reclaims space. For the checkpoint layout and
model compatibility contract for `--type memory_module`, see
[Memory modules](memory-modules.md).

## Problems with the previous layout

`registry.modelInstallDirAlloc` used to place the default (`auto`) selection at
`<models>/<owner>/<name>` and every explicit format, quantization, or revision at
`<models>/<owner>/<name>--antfly-<sha256(variant)[0..16]>`. Each installation was
an independent, transactionally published directory with its own receipt.

- **Duplication.** Nothing was shared between installations. Pulling
  `owner/model` and `owner/model:gguf:Q4_K_M` that resolve to the same file
  stored it twice, and sidecars common to several variants (tokenizers, configs,
  vision projectors, the tokenizer shared by the Qwen3-Embedding q8 and f16
  bundles) were downloaded once per installation.
- **No collection.** Failed pulls intentionally retain
  `.<leaf>.antfly-download-staging` so a retry can resume; if that model was
  never pulled again the partial download (often gigabytes) stayed forever.
  There was no way to remove an installation other than deleting directories by
  hand, which races pulls and loaded runtimes and bypasses catalog publication.
- **Opaque names.** A repository's installations were scattered siblings with
  hash suffixes; `ls` could not tell what `--antfly-a57de6cd832e5c07` was.

## Design

```
<models>/
  .antfly-blobs/sha256/<aa>/<digest>      content: each verified artifact once
  <owner>/<name>/                          one container per Hub repository
    default/                               the variant-less (auto) selection
    gguf%3AQ4_K_M/                           one installation per selection
    onnx@release%2Fv2/                     percent-encoded where needed
    .<install>.antfly-download.lock        per-installation pull state
```

This follows the Hugging Face cache's split between **content** (blobs, stored
once) and **views**, with one difference: an Antfly view is an *installation*
(a commit, a selected file set, and generated files), not a whole-repository
snapshot.

### Why not the Hugging Face cache layout verbatim

The HF cache (`blobs/`, `snapshots/<commit>/` of symlinks, `refs/`) puts every
quantization of a commit in one snapshot directory. That conflicts with four
runtime invariants:

1. **A model is a directory, and its path is its identity.** Loaded-model keys,
   publication leases, coherency signatures and selection are keyed by the model
   directory, and loaders scan it (for example for `*.gguf`). Two quantizations
   in one snapshot would be one model with ambiguous file selection; fixing that
   means rekeying the model manager and every loader on (directory, receipt).
2. **Containment.** Receipt validation requires every artifact's real path to
   stay inside the model root. Symlinks into a shared `blobs/` violate it, and
   symlinked or hard-linked files share identity across installations.
3. **Not everything comes from one repository commit.** Pulls write generated
   per-variant files (`model_manifest.json`, bundle descriptors), and pinned
   catalog bundles combine artifacts from several repositories and commits.
4. **Publication.** Antfly publishes, rolls back and recovers an installation by
   renaming one directory. An append-only shared snapshot needs a new protocol.

Per-installation views keep all four invariants while gaining the HF benefits
that matter: one directory per repository, readable names, and content stored
once.

### Installation names (`install_layout.zig`)

- `auto` is `default`. Any other variant keeps its spelling (`gguf%3AQ4_K_M`,
  `@main`, `onnx@<commit>`). Bytes outside `[A-Za-z0-9_+=,@.-]` are
  percent-encoded (`/` becomes `%2F`), as is `:` on every platform, a leading `.` (which
  would hide the installation from discovery), and the first byte of a variant
  matching `default` ignoring case. A trailing dot and the dot before a final `.onnx` or `.gguf` extension are escaped so directories cannot be confused with direct model files. The mapping is injective.
- Names longer than 160 bytes keep a readable prefix plus `~<16 hex digest>`.
- On a case-insensitive filesystem two variants that differ only in case would
  share a name. A pull detects a primary name already holding another variant's
  receipt and uses `<name>~<16 hex digest>` instead.
- The receipt is authoritative for identity. Names exist for people.

### Containers, discovery and selection

A directory is a **container** when it has no publication markers of its own and
at least one visible child directory carries publication markers. A README beside
the installations leaves discovery and publication unchanged.

- Discovery descends into containers and lists only managed installations
  inside them (`registry.discoverContainer`). `isModelDir`, the server's
  exact-path resolution (`dirContainsModel`) and the extractor's resolution
  never treat a container as a model.
- Every installation advertises its receipt selectors, including the bare
  `owner/name`. As the flat legacy path did, `owner/name/default` owns that bare
  selector (selection priority 2); with no default installation, one explicit
  variant resolves it and several are ambiguous, as before.
- The selection cache watches installations one level deeper so publishing into
  a container invalidates it.

### Content-addressed store (`blob_store.zig`)

`<models>/.antfly-blobs/sha256/<aa>/<digest>` holds one copy of every verified
artifact whose SHA-256 is known before download (every Hub LFS payload and every
pinned catalog artifact). It is dot-prefixed, so discovery ignores it.

`download.downloadFileAtRevision` is the single entry point for every artifact
download, including pinned bundles. With `HubConfig.blob_store_dir` set (registry
pulls set it), for an artifact with an expected SHA-256 it:

1. keeps an already-present verified destination file and records it in the store;
2. otherwise clones a stored blob into staging and verifies the private clone's
   digest before publication (adoption repairs a damaged blob), skipping the network;
3. otherwise downloads as before, records the verified file in the store, and
   if an identical blob already existed replaces the staged file with a clone of
   it so the installations share blocks.

All of this is best effort: a store failure falls back to the previous
behaviour and never fails a pull. Non-LFS sidecars without a payload SHA-256 are
small and are not shared.

**Clones, not hard links.** The store uses copy-on-write clones (`clonefile` on
APFS, `FICLONE` on Btrfs/XFS). Loaded runtimes fingerprint artifacts by inode,
size, mtime and ctime (`loaded_runtime`, `server` coherency signatures,
`runtime/file_snapshot` `SnapshotChanged`, speaker revision caches). Changing a
hard-link count changes the shared inode's ctime, so with hard links one
installation's pull, prune or removal would perturb every installation sharing
the inode, forcing spurious reloads or snapshot conflicts mid-load. A clone has
its own inode and metadata while sharing data blocks, so identities stay
independent and a write to one clone can never reach another. Filesystems
without clones (ext4, tmpfs, a store on another device) get no store copy,
because a full copy would double disk use; pulls there behave as before.

### Garbage collection (`model_store.prune`, `antfly inference prune`)

- **Blobs** are live when a validated published receipt under the models
  directory names their digest; others are deleted. Link counts cannot express
  liveness for clones, and receipts are the authority on what an installation
  contains anyway. Deleting a blob only releases blocks no installation still
  shares; a pull concurrently cloning a deleted blob falls back to downloading.
- **Abandoned staging** is deleted only after taking that installation's
  download lock without blocking, so a running pull is never touched.
- **Removal tombstones** and **interrupted container conversions** are finished.
- Publication backups are left to crash recovery.

### Removal (`model_store.remove`, `antfly inference rm`)

Follows the pull's lock order and publication protocol:

1. exclusive installation download lock: no concurrent pull of it;
2. `Publication.prepare` and `recoverDestination`: settle any interrupted
   publication first;
3. `Publication.start`: exclusive parent lease (no reader constructing from the
   installation) and the busy journal;
4. delete the backup and staging siblings, so recovery has nothing to restore;
5. rename the installation to `.<leaf>.antfly-removed-<nonce>`, fsync, `finish`
   (new stable catalog generation, so caches and selection refresh);
6. delete the tombstone outside the locks; `prune` finishes it after a crash.

The tombstone is never a publication backup, so recovery cannot resurrect a
removed model. The CLI resolves the reference to the container installation or,
if not yet migrated, its legacy location.

### Migration (`model_store.migrateLegacy`)

Every pull first migrates its repository's legacy installations, under the same
locks and publication protocol, so a re-pull reuses verified files instead of
downloading again:

- **Managed flat install** at `<owner>/<name>` (publication markers present):
  `rename(<name>, .<name>.antfly-migrating)`, `mkdir <name>`,
  `rename(.<name>.antfly-migrating, <name>/default)`, each fsynced, under the
  exclusive lease on `<owner>`. A crash after the first rename leaves a hidden
  `.antfly-migrating` directory that the next pull or `prune` finishes. Its
  resume staging moves with it.
- **Legacy variant leaf** `<owner>/<name>--antfly-<hash>`: renamed to
  `<owner>/<name>/<install name from its receipt>` under exclusive leases on
  both parents. If the container already holds that variant, the legacy copy is
  removed instead. Leaves without a valid receipt are left in place.
- **Hand-placed models** (no publication markers) at `<owner>/<name>` are never
  moved: moving them would hide them from unqualified lookup. Pulls of that
  repository keep the legacy locations, preserving previous behaviour.

Until migrated, legacy installations are still discovered and resolved:
`registry.installedModelDirAlloc` checks the container, the digest-qualified
name, then the legacy location.

### Paths derived from installations

- `native_chat` finds an existing installation in either layout before pulling.
- The Gemma 4 MTP drafter is the `default` installation of the sibling
  `-unquantized-assistant` repository (or the flat legacy sibling).
- Speaker models check the variant installation, then the repository's default
  installation, in both layouts.
- E2E helpers (`e2e/inference/models.py`, `e2e/antfly/conftest.py`) mirror
  `installNameAlloc` and fall back to legacy paths.

## Alternatives considered

- **Hugging Face cache layout verbatim**: rejected for the four invariants above.
- **One installation per repository** (`owner/name` only, pulling another
  variant replaces it): simplest, but loses side-by-side formats and
  quantizations that benchmarking and pinned revisions rely on.
- **Hard-linked store**: shares inodes, so ctime churn crosses installations
  (see above).
- **Store and collection without regrouping**: fixes duplication and leaks but
  leaves scattered, opaque directory names.
