# Streamed HBC segment experiment

This standalone test compares incremental insertion, coalesced insertion and independent sampled Lloyd trees. It uses cosine distance, four-bit RaBitQ with rotation, 128-member leaves, fanout 16 and one external float32 vector source. The [database replay policy](#database-replay) attaches new leaves to a single existing tree. Independent streamed trees remain a standalone experiment. The streamed e-means builder requires squared L2.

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
run_hbc_segment_trial coalesced 4096 64
run_hbc_segment_trial attached 4096 64
run_hbc_segment_trial tiered 4096 64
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
| `attached` | Replay window | Attach new leaf clusters within the existing tree. Fail the trial if the attachment path never ran |
| `tiered` | Run size | Publish separate sampled Lloyd trees and consolidate from the same immutable source while readers continue |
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

## Database replay

Adaptive leaf construction is enabled by default for eligible external four-bit cosine HBC indexes. Set `ANTFLY_EXPERIMENT_DENSE_REPLAY_SUBTREES=0` at server startup to disable it for subsequent replay. Unset the variable or set it to `1` to restore adaptive selection. The setting does not force every window to use the new path. It changes neither the on-disk format nor existing leaves. Turning it off does not undo earlier placement decisions.

For diagnostics, set `ANTFLY_BENCH_HBC_WRITE_PROFILE=1` and inspect `antfly_bench_replay_subtrees` counts. Confirm that an enabled trial attaches rows and a disabled trial attaches none. Keep profiling settings consistent when comparing performance.

The derived worker uses this strategy only for admitted catch-up of an external four-bit cosine HBC index with an exact-vector loader. An index can enter catch-up when at least 32 source sequence numbers remain beyond the current window, or when the current window alone contains at least eight leaves of embedding writes. While behind, windows of at least two leaves remain eligible through the final window. This counts coalesced small writes even when their last record reaches the durable target. These numbers are scheduling heuristics. The source journal and normal index publication still determine visibility.

The empty index uses its normal builder. After ID assignment the worker separates additions from existing members and deletes. Eligible windows contain at least two leaves. Large windows reuse one transformed matrix (at most 32 MiB and 16,384 rows) across multiple chunks under one transaction. Duplicate detection covers the whole window. They produce new leaves, reverse mappings and metadata in the existing transaction. Only routing nodes need to split. Rewrites and removals take the normal mutation paths. There is one searchable tree. Existing posting checkpoints consolidate storage. They do not restore the geometry of a fresh global build.

Run from `zig/` with the normal repository toolchain.

```sh
zig test lib/vectorindex/src/hbc_segments.zig
zig build index-manager-test -- --test-filter 'dense replay subtrees'
zig build dense-replay-construction-test
ANTFLY_EXPERIMENT_DENSE_REPLAY_SUBTREES=0 zig build dense-replay-construction-test
```

Keep recall against exhaustive cosine search separate from restart equivalence. Changing the builder can change approximate results. Reopening a fixed generation must reproduce its ordered hits. The database regression uses a populated index, explicit embeddings, delayed replay, updates and deletion. The standalone fixture measures the HBC portion without text, primary-store or HTTP costs.

## Background consolidation experiment

The `tiered` benchmark tests a separate controller on immutable, append-only input. It compacts four neighboring runs of comparable sizes, merges the smallest adjacent pair near the 16-run limit, blocks additional publication at that limit, and drains to one tree. Search pins the predecessor while the worker builds. A manifest commit revalidates the input ranges and preserves concurrent suffixes. Interrupted candidates are never considered published just because their directory exists.

Use `ANTFLY_BENCH_MEMORY_MIB` to bound the index allocator, `ANTFLY_BENCH_INTERRUPT_AFTER` to inject a pre-publication interruption and `ANTFLY_BENCH_RESUME=1` to reopen an existing tiered fixture. The reader samples at two arrivals per second. After two consecutive probes above 50 ms, a merge yields for 2 ms per 8 ms of work at cancellation checkpoints. Three probes at or below 40 ms end pacing. Construction always gets a positive work interval. Count missed probes separately from completed requests.

The independent-tree manifest does not encode database update, deletion or authorization coverage. It is confined to the benchmark. Do not use its consolidation times or recall to describe database replay. Report the time to all rows searchable, time to one consolidated generation, retirement delay, concurrent probe latency and misses, I/O and exact-oracle recall for each phase. A full paper trial requires an independently qualified database run.

## Embedded database comparison

The same fixture can be streamed through ordinary database writes. Use a distinct, absent output directory per arm. The benchmark retains each database for inspection. The command below uses the synthetic fixture created earlier.

```sh
zig build dense-stack-bench -Doptimize=fast -Dstrip=true
export ANTFLY_DENSE_FIXTURE_DIR="$fixture"
ANTFLY_EXPERIMENT_DENSE_REPLAY_SUBTREES=0 \
  ANTFLY_DENSE_FIXTURE_OUTPUT="$fixture/control-db" \
  zig-out/bin/dense_stack_bench --dims 768 --batch-size 4096
env -u ANTFLY_EXPERIMENT_DENSE_REPLAY_SUBTREES \
  ANTFLY_DENSE_FIXTURE_REQUIRE_ATTACH=1 \
  ANTFLY_DENSE_FIXTURE_OUTPUT="$fixture/attached-db" \
  zig-out/bin/dense_stack_bench --dims 768 --batch-size 4096
```

This mode derives row and query counts from the binary files. It uses one cosine index, explicit packed float32 embeddings, `sync_level=write`, top 100 and search effort 0.50. The first batch becomes searchable before further ingestion begins. A separate reader issues two requests per second. Late requests that exceed its single slot count as skipped. Compare acknowledgement and searchable times from the first batch, total applied rows and sequences, probe counts, write latency, read latency, held-out recall and ordered results after a clean restart. Probes run independently of the writer. The serving latency sample holds the most recent 65,536 successful requests. The internal benchmark has no network client, policy service or concurrent text index. It cannot establish the paper workload's tenant or serving guarantees.

### Check small writes and large replay windows

To check whether replay combines small writes into useful runs, generate a second fixture and send 128 rows per write. Use a separate, empty output path for each process.

```sh
pressure=.zig-cache/replay-128
uv run --with numpy python tools/hbc_segment_fixture.py "$pressure" \
    --rows 65536 --dims 768 --queries 128 --seed 591
ANTFLY_DENSE_FIXTURE_DIR="$pressure" \
    ANTFLY_DENSE_FIXTURE_OUTPUT="$pressure/control" \
    ANTFLY_EXPERIMENT_DENSE_REPLAY_SUBTREES=0 \
    zig-out/bin/dense_stack_bench --dims 768 --batch-size 128
ANTFLY_DENSE_FIXTURE_DIR="$pressure" \
    ANTFLY_DENSE_FIXTURE_OUTPUT="$pressure/treatment" \
    ANTFLY_DENSE_FIXTURE_REQUIRE_ATTACH=1 \
    ANTFLY_EXPERIMENT_DENSE_REPLAY_SUBTREES=1 \
    zig-out/bin/dense_stack_bench --dims 768 --batch-size 128
```

Check `attached_rows` and `attached_runs` before comparing timings. A worker that keeps up without coalescing can legitimately see no treatment. Such a run cannot measure the new path. Zero errors and zero missed probes are separate checks. The timing to first verified query after reopening includes a tree-link check and uses a clean shutdown.

The standalone smoke test also submits a single 4,097-row replay transaction at 2,048 dimensions. Its transformed matrix would exceed 32 MiB by one row. It requires all 4,097 rows to take the new path and checks the ordered result after reopening.

### Compare effort on completed databases

The local benchmark uses the embedded owner and the same fixture as
`dense_stack_bench`. Run `zig build dense-replay-bench` from `zig/`. The
executable defaults to 768 dimensions and writes 128 rows at a time. Set
`ANTFLY_DENSE_DIMS` and `ANTFLY_DENSE_BATCH` to override those values. Build
the two trees using the small-write instructions above. Omit the CLI
arguments when using `dense_replay_bench` in place of `dense_stack_bench`.

Use disposable copies of both trees. Opening them uses writer mode with
background replay disabled. Both must already have the complete row count
and pass the tree-link check. Keep the queries, vector ID order and oracle
identical across builds.

```sh
export ANTFLY_DENSE_FIXTURE_DIR="$PWD/.zig-cache/replay-128"
export ANTFLY_DENSE_FIXTURE_OUTPUT="$ANTFLY_DENSE_FIXTURE_DIR/control"
export ANTFLY_DENSE_FIXTURE_SWEEP="$ANTFLY_DENSE_FIXTURE_DIR/treatment"
zig-out/bin/dense_replay_bench 2> .zig-cache/effort.log
python3 tools/dense_effort_report.py .zig-cache/effort.log
ANTFLY_DENSE_FIXTURE_FINE=1 zig-out/bin/dense_replay_bench 2> .zig-cache/fine.log
python3 tools/dense_effort_report.py .zig-cache/fine.log --fine
unset ANTFLY_DENSE_FIXTURE_SWEEP
```

The first sweep covers 0.20 through 0.50 in steps of 0.05, and the fine
sweep covers 0.45 through 0.50 in steps of 0.01. Each arm receives a warm-up
pass over all queries. The first arm alternates, and the first effort rotates
across queries. Arm 0 is the ordinary tree. Report recall against exhaustive
cosine search and p95 together. The reducer checks completeness, then draws
3,000 paired bootstrap samples of the query IDs for each comparison to arm 0
at effort 0.50. Sampling uncertainty across queries excludes variation among
index builds and hosts. These settings apply only to benchmark requests.

### Embedded independent segments

`DB.SegmentedDense.Store` is an experiment for a dedicated embedded database
with one producer. The benchmark uses synthetic data only. It exercises
primary commits and HBC storage without the normal document encoding, HTTP
server, policy service or text index. Its timings cannot establish a speedup
in the paper workload.

```sh
export ANTFLY_DENSE_FIXTURE_DIR="$PWD/.zig-cache/replay-128"
ANTFLY_DENSE_FIXTURE_OUTPUT="$ANTFLY_DENSE_FIXTURE_DIR/runs-50k" \
  ANTFLY_SEGMENT_ROWS=50000 zig-out/bin/dense_replay_bench
ANTFLY_DENSE_FIXTURE_OUTPUT="$ANTFLY_DENSE_FIXTURE_DIR/runs-live" \
  ANTFLY_SEGMENT_ROWS=8192 ANTFLY_SEGMENT_LIVE=1 zig-out/bin/dense_replay_bench
```

Each write commits immutable version records and a high-water mark in one
primary batch. In memory, each version is visible until its successor. A
reader pins the manifest, captures the version frontier, and evaluates the
same tenant and version predicate across runs and the exact suffix. A
document ID is local to its tenant. Each run can contribute the entire top
100, and the merge compares exact cosine distances. Reopening reconstructs
the scratch file and version map from primary records before accepting
queries. This takes work proportional to the retained version history.

The worker seals contiguous ranges using the streaming Lloyd builder. The
producer waits when the unsealed suffix would exceed two runs. The first
command holds consolidation so the intermediate layout is observable.
The second allows size-tiered consolidation while the producer writes. The
controller merges four comparable adjacent runs, uses the smallest adjacent
pair near the fan-out limit, and drains remaining runs into one tree on
request. The new range map is committed only after the rebuilt run reopens
and passes validation. A pinned reader delays retirement. Failed publication
leaves old files available for recovery.

Report write and search latencies in nanoseconds. The first post-ack probe
checks a complete ranking. The sealed and consolidated phases also score the
whole oracle. Consolidation can change approximate rankings. The benchmark
requires exact ordered IDs across restart of the same tree. Checkpoint
bytes sum logical file sizes at build time, including intermediate runs.
Device I/O, WAL traffic and retained size need separate counters. The tiny
tenant regression covers update, deletion, interrupted publication and
reader pinning. Run it with `zig build dense-replay-construction-test`.

For per-stage Linux I/O, set `ANTFLY_BENCH_DENSE_IO_DEVICE` to the data
device's major and minor numbers, such as `8:0`. Give the process its own
cgroup and ensure that the device already has an entry in
`/sys/fs/cgroup/io.stat`. Counters cover all work on that device in the
cgroup, including overlapping workers. The fixture fails on missing or
decreasing counters. It omits device output when no device is configured.
`merges_at_ack` and `merges_at_seal` sample the published merge count.
`live` also includes merges completed during the sealed scoring pass
before the controller receives a drain request.

### Local placement experiment

To test the bounded placement pass, build a fresh attached tree with
`ANTFLY_EXPERIMENT_REFINE_REPLAY_PAIRS=1`. The default is off. Each
depth-first pair of adjacent leaf groups gets a cosine centroid per group.
Sort their new vectors by relative affinity to the two centroids and keep
both group sizes fixed. Walk adjacent pairs from left to right, allowing
a boundary to exchange vectors without reading any existing leaf payload.
Equal scores keep their previous order. Scratch space is proportional to two
centroids and at most two leaves of scores and row indices.

Use the same replay fixture with that setting disabled and enabled. Keep
`ANTFLY_DENSE_FIXTURE_REQUIRE_ATTACH=1` on both arms, record the number
and size of attached windows, and use disposable copies for paired requests.
The effort reducer uses the first arm at 0.50 as its reference. Check both
coverage and search quality because a change in tree geometry can change
approximate rankings. Repeat across seeds and insertion orders before
drawing a conclusion about defaults.

### Paired refinement and ordered-result checks

Use a separate checkout of the reference revision or copy its three vector
source files. From `zig/`, the following compares the original runtime-width
loop with the specialized loop. Each module uses the same tile implementation.

```sh
export ZIG_LOCAL_CACHE_DIR="$PWD/.zig-cache"
mkdir -p .zig-cache/phase-base
for f in rabitq_ex vector go_rand; do
  git show "11dc9fd61a:zig/lib/vector/src/$f.zig" >".zig-cache/phase-base/$f.zig" || exit 1
done
zig build-exe -O ReleaseFast -lc --dep before --dep after \
  -Mroot=bench/vectors/rabitq_refine_pair.zig \
  -O ReleaseFast --dep antfly_tile -Mbefore=.zig-cache/phase-base/rabitq_ex.zig \
  -O ReleaseFast --dep antfly_tile -Mafter=lib/vector/src/rabitq_ex.zig \
  -O ReleaseFast -Mantfly_tile=lib/tile/src/mod.zig -femit-bin=.zig-cache/refine_pair
.zig-cache/refine_pair
```

Each pass prepares the query for 358 leaves and scores 109 rows per leaf.
The synthetic code stream repeats 251 distinct rows at separate addresses.
Two warm-ups precede 32 measured pairs. The first scorer alternates.
Every distance and bound must match bit for bit. These timings exclude
routing, candidate selection, exact reranking and document lookup.

For an embedded check, set `ANTFLY_DENSE_FIXTURE_RANKINGS` to a fresh
output filename alongside `ANTFLY_DENSE_FIXTURE_SWEEP`. This replaces the
effort sweep with three passes at 0.50 after warm-up. Each pass must return
the same ordered IDs. Compare the complete output files with `cmp` across
binaries on copies of the same two trees. The file contains native-endian
uint64 IDs in query, tree, rank order. Keep it local to the fixture.

Use the same basename with `.log` for stderr and `.bin` for IDs. Alternate
the starting binary across pairs. The reducer verifies the files and all
three passes, takes the median per query across trials and resamples query
IDs for the paired p95 interval. Check per-run variation separately.

```sh
python3 tools/dense_fixed_report.py --before old1.log old2.log --after new1.log new2.log
```
