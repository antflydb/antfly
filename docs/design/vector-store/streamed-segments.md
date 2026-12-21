# Streamed HBC segment experiment

This standalone test compares incremental insertion, coalesced insertion and independent sampled Lloyd trees. It uses cosine distance, four-bit RaBitQ with rotation, 128-member leaves, fanout 16 and one external float32 vector source. It leaves database behavior and defaults unchanged. The streamed e-means builder requires squared L2.

## Reproduce

Run from `zig/`. The smoke test includes a final segment containing just 33 rows and a deliberately invalid ground truth file. Use a fresh directory for each run.

```sh
zig build bench-hbc-segments -Doptimize=fast -Dstrip=true
bin=zig-out/bin/bench_hbc_segments
uv run --with numpy python tools/hbc_segment_fixture.py .zig-cache/segments-smoke --smoke "$bin"
fixture=.zig-cache/segments-32k
uv run --with numpy python tools/hbc_segment_fixture.py "$fixture"
run_hbc_segment_trial() {
  "$bin" "$fixture/train.f32" "$fixture/queries.f32" "$fixture/truth.u64" \
    768 "$1" "$2" "$fixture/$1-$2-$3" "$3"
}
run_hbc_segment_trial replay 128 64
run_hbc_segment_trial coalesced 128 64
run_hbc_segment_trial lloyd 8192 64
run_hbc_segment_trial lloyd 8192 16
run_hbc_segment_trial global 8192 64
run_hbc_segment_trial global 8192 16
run_hbc_segment_trial lloyd 32768 64
```

The generator draws clustered training vectors with varying norms and independent queries from the same distribution. It computes the top 100 by exhaustive cosine similarity with float64 accumulation. Inputs are row-major native-endian float32 training and query matrices and one-based uint64 IDs for each query’s top 100. The held-out queries are generated first so that changing the training set size preserves them.

## Consolidation check

Append an extra search width to run an explicit consolidation after the segmented sweep. For example, this command scores each of four trees with width 16 and the consolidated tree with width 64.

```sh
"$bin" "$fixture/train.f32" "$fixture/queries.f32" "$fixture/truth.u64" \
  768 global 8192 "$fixture/merge" 16 64
```

The merge reads persisted metadata from the reopened segments in 256-ID windows and checks it against the append-only sequence ranges. It streams the corresponding external vectors in ID order through a single Lloyd build. It then publishes and reopens the successor, probes the original readers before closing them, and compares the successor with an independent fresh single-tree build. Both must return identical ordered IDs for every query, including after another reopen. The timer includes membership lookup, construction, native publication, reopen and tree validation. This measures a synchronous rebuild. The benchmark retains the output directories for inspection and does not model the database scheduler or file reclamation.

## What each trial measures

| Mode | Unit size | Construction and search |
|---|---|---|
| `replay` | Insert batch | Bulk bootstrap followed by incremental known-new inserts |
| `coalesced` | Insert batch | One ingestion session with coalesced leaf writes, quantized routing and splits deferred to the batch boundary |
| `lloyd` | Segment | Stream each disjoint range into its own native index. Merge up to 100 exactly scored hits per tree by distance and then ID |
| `global` | Segment | Same Lloyd construction. Merge up to 200 estimates per tree and read exact vectors for at most 200 global candidates |

Each segment reads only its range of the file. The exclusive end offset is also its publication sequence for this append-only experiment. Streaming applies the index transform to each row before spooling. The global mode changes candidate selection and can change recall. The 16 and 64 widths compare a fixed sum of nominal widths across four trees with a full width per tree. Equal nominal widths do not guarantee equal work. Keeping 100 candidates per tree in the local merge allows all true neighbors to come from one segment.

Build time includes native publication, reopen, sequence validation, tree-link checks and active counts for every segment. HBC allocations share a 512 MiB budget. The peak excludes process overhead, query fixtures, file cache and memory mappings. External reads count logical requests through the vector loader, excluding the linear input pass. Spool counters cover partition traffic inside the builder. Neither count measures physical device reads.

The benchmark times a first query sweep, then closes all trees, reopens them and requires identical ordered IDs for every query within each mode. Compare recall across modes against the same exact oracle. The single large Lloyd tree is a reference for a consolidated layout. Its construction time excludes retiring an older generation.

This test isolates HBC. It omits HTTP, primary storage, full text, concurrent writers, WAL replay, actual background compaction and the resource cost of retaining old views. It assumes append-only, disjoint IDs. Production use would require a pinned manifest, range coverage, an independently searchable tail, current version and tombstone filtering before candidate selection, tenant and TTL enforcement, crash recovery and safe retirement of superseded generations.
