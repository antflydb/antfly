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

## Cold construction under capped I/O

Use a private disposable copy of the input in a Linux cgroup v2 guest. Supply the major and minor numbers of the device containing the fixture and index, as shown in `/sys/fs/cgroup/io.stat`. Configure the read IOPS limit externally and check the matching device in `io.max`. This example assumes device `253:16`.

```sh
export ANTFLY_BENCH_COLD_INPUT_DEVICE=253:16
"$bin" "$fixture/train.f32" "$fixture/queries.f32" "$fixture/truth.u64" \
  768 coalesced 4096 "$fixture/coalesced-cold" 64
"$bin" "$fixture/train.f32" "$fixture/queries.f32" "$fixture/truth.u64" \
  768 global 8192 "$fixture/streamed-cold" 64 64
```

Run each case in an otherwise idle cgroup with a fresh output path. Repeat at 300 and 6,000 read IOPS in both orders. Before each timed build, consolidation and fresh reference, the benchmark syncs the training file, requests eviction of that file alone and requires zero resident pages. Each stage must account for at least the training file size in guest device reads. Stage counters include all cgroup activity and can miss delayed writeback. These reads may hit a host cache. The procedure leaves previously constructed trees in cache. It tests sensitivity to a read operations limit. Competing writes, eviction by other workloads and cold serving require separate tests.

`first_segment` reports the first range reopened and verified. Compare the number of rows it covers as well as time. It does not run a query at that instant. `build_reopen_ns` measures time to all ranges. Add the incremental `merged` time to measure construction through consolidation, excluding the interleaved validation sweeps. The `fresh` stage is an independent reference. Compare the ranking digests for the same method, input and width across limits. Keep private fixtures, logs and digests on the benchmark host.

### Competing builds

For a separate contention test, run two builds simultaneously in **one** capped cgroup. Use independent source files and indexes. Omit consolidation here so that both workers do the same work during the timed phase. Start with the fixture and environment from the preceding example and a fresh scratch directory for each run.

```sh
set -eu
scratch=.zig-cache/contended
mkdir "$scratch"
cat "$fixture/train.f32" > "$scratch/second.f32"
sync
run_contender() {
  "$bin" "$1" "$fixture/queries.f32" "$fixture/truth.u64" \
    768 global 8192 "$scratch/$2" 64 > "$scratch/$2.log" 2>&1
}
cat /sys/fs/cgroup/io.stat /sys/fs/cgroup/io.pressure
run_contender "$fixture/train.f32" a &
left=$!
run_contender "$scratch/second.f32" b &
right=$!
status=0
wait "$left" || status=1
wait "$right" || status=1
sync
cat /sys/fs/cgroup/io.stat /sys/fs/cgroup/io.pressure
test "$status" = 0
```

Repeat with `coalesced 4096`. For 131,072 rows use `global 32768` for four trees. Check both logs against the corresponding solo ranking digest. Report the slower build and device totals for the pair. The individual workers’ cgroup intervals overlap and must never be added. Require aggregate read bytes to cover both files. This case introduces competition for CPU, memory and writes as well as reads.
