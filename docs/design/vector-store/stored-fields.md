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

The dense snapshot executor applies the usual eligibility checks before hydration. It sorts the companion and document-revision keys for a batched lookup in the same pinned read view, then restores hit order. Each row must match the digest certified by the current primary mutation revision. A stale backfill or a write that bypasses companion maintenance cannot authorize an older projection. One miss sends the batch through normal document hydration.

## Limits and cost

The optimization requires an eligible dense snapshot and a nonempty subset of the configured fields. Uncovered fields, full documents, unsupported snapshots, absent proofs and insufficient scratch budget use normal hydration. A read takes at most 512 hits through this path. The writer skips documents larger than 4 MiB and projections larger than 16 KiB. Each index stops encoding further rows once its batch reaches 8 MiB. An empty value invalidates prior coverage.

The companion adds key storage, hashing, write traffic and two keyed lookups per hit. It has no separate resident cache. Measure cold reads, write latency, space and rebuild time on the target workload before enabling it. The earlier precomputed projection experiment measured a different layout.

## Local checks

Run from `zig/` with the repository toolchain.

```sh
zig build install-filtered-passage-bench
zig-out/bin/filtered-passage-bench --suite-filter 'stored fields preserve' --require-no-skips
zig-out/bin/filtered-passage-bench --suite-filter 'with bounded source reads' --require-no-skips
ANTFLY_BENCH_PASSAGE_STORED_FIELDS=1 zig-out/bin/filtered-passage-bench --suite-filter 'with bounded source reads' --require-no-skips
```

The last command builds the synthetic index with stored fields, reopens it and requires each reader to hydrate 100 hits from the companion. The fixture checks the projected page and the scoped result set. This is a correctness check. A disk-cold performance comparison requires separately rebuilt indexes and matched storage conditions.
