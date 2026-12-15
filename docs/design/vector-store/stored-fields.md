# Stored fields for dense search

Use `stored_fields` on a dense HBC index when scoped searches often return a few small fields from much larger JSON documents. This example stores two fields for a page locator.

```json
{
  "type": "embeddings",
  "external": true,
  "dimension": 768,
  "stored_fields": ["document_id", "page"]
}
```

A search requesting just `page` still returns only `page`. Scoring, order and tenant filters are unchanged. Omit the setting to avoid the extra writes. Choose 1–32 distinct top-level names matching `[A-Za-z][A-Za-z0-9_]{0,127}`. Sparse and LEANN indexes do not accept this option.

## Storage and visibility

Each index owns a compact companion in the primary MVCC store. The row key identifies the index, its coverage generation and configuration, and the physical document key. This keeps the ANN posting format unchanged. Two documents with identical embeddings retain separate fields.

Index creation and managed rebuilds populate the companion in pages. Ordinary mutations stage replacements or invalidations in the primary write batch. Deleting an index clears the companion across generations after same-name creation has been fenced. Readers already holding a snapshot continue to see their version.

The dense snapshot executor applies the usual eligibility checks before hydration. An index with stored fields can build an immutable resident directory from the companion on open. Each entry carries the document ordinal, logical vector ID, certified mutation revision and projected bytes. The ANN snapshot still owns vector locations, filtering and ranking. The directory cannot independently establish access.

The primary store records an invalidation epoch before each document mutation. A generation fence invalidates all rows on store replacement. The query captures a token before opening the primary read view and checks it after copying projections. It rejects an active writer, a different store, a changed cut or a mismatched index configuration. Dense replay installs overrides after successful mapping publication, including when only projected fields changed. An acknowledged delete or update invalidates the older entry even if replay has yet to run.

A verified resident hit avoids both primary projection lookups. For misses, the executor sorts the companion and document-revision keys for a batched lookup in the pinned transaction and restores hit order. Each row must match the digest certified by its primary mutation revision. One unresolved miss sends the batch through ordinary document hydration. Readers that predate a mutation can still use the pinned MVCC companion.

## Limits and cost

The optimization requires an eligible dense snapshot and a nonempty subset of the configured fields. Uncovered fields, full documents, unsupported snapshots, absent proofs and insufficient scratch budget use normal hydration. A read takes at most 512 hits through this path. The writer skips documents larger than 4 MiB and projections larger than 16 KiB. Each index stops encoding further rows once its batch reaches 8 MiB. An empty value invalidates prior coverage.

The companion adds key storage, hashing and write traffic. The optional directory charges the dense search working set with a 64 MiB soft threshold per index. The primary allocates a 128 KiB invalidation table shared by all such indexes. Hash collisions can cause additional misses. The base is populated synchronously in batches of 128 on open. A partial directory is valid and the index releases it when the entry retires. Measure cold reads, write latency, space and rebuild time on the target workload before enabling it. The earlier precomputed projection experiment measured a different layout.

## Local checks

Run from `zig/` with the repository toolchain.

```sh
zig build install-filtered-passage-bench
zig-out/bin/filtered-passage-bench --suite-filter 'stored fields preserve' --require-no-skips
zig-out/bin/filtered-passage-bench --suite-filter 'with bounded source reads' --require-no-skips
ANTFLY_BENCH_PASSAGE_STORED_FIELDS=1 zig-out/bin/filtered-passage-bench --suite-filter 'with bounded source reads' --require-no-skips
```

The last command builds the synthetic index with stored fields, reopens it and requires each reader to hydrate 100 hits from the companion. The fixture checks the projected page and the scoped result set. This is a correctness check. A disk-cold performance comparison requires separately rebuilt indexes and matched storage conditions.
