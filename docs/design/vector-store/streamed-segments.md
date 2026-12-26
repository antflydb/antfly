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

The derived worker uses this strategy only for admitted catch-up of an external four-bit cosine HBC index with an exact-vector loader. An index can enter catch-up when at least 32 source sequence numbers remain beyond the current window, or when the current window alone contains at least eight leaves of distinct new vectors after ID assignment. While behind, windows of at least two leaves remain eligible through the final window. This counts coalesced small writes even when their last record reaches the durable target. These numbers are scheduling heuristics. The source journal and normal index publication still determine visibility.

The empty index uses its normal builder. After ID assignment the worker separates additions from existing members and deletes. Eligible windows contain at least two leaves. Large windows reuse one transformed matrix (at most 32 MiB and 16,384 rows) across multiple chunks under one transaction. Duplicate detection covers the whole window. They produce new leaves, reverse mappings and metadata in the existing transaction. Only routing nodes need to split. Rewrites and removals take the normal mutation paths. There is one searchable tree. Existing posting checkpoints consolidate storage. They do not restore the geometry of a fresh global build.

Run from `zig/` with the normal repository toolchain.

```sh
zig test -fstrip lib/vectorindex/src/hbc_segments.zig
zig build -Dstrip=true index-manager-test -- --test-filter 'dense replay subtrees'
zig build -Dstrip=true dense-replay-construction-test
ANTFLY_EXPERIMENT_DENSE_REPLAY_SUBTREES=0 zig build -Dstrip=true dense-replay-construction-test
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

## Replay boundaries and geometric consolidation

`ANTFLY_EXPERIMENT_STABLE_HBC_REPLAY=1` opts the database into one complete
matching journal record per dense placement decision. The collector stops
before coalescing keys from different records. For external bulk replay, two
full leaves of distinct additions qualify for attachment independently of
the durable backlog and the worker's previous mode. Existing eligibility,
coverage, cancellation and mutation checks still apply. The builder sorts
new IDs, uses the persisted quantizer seed and traverses children in stored
order, keeping the first equal-distance child. The switch does not change
the search effort, quantization or persisted format.

This isolates timing effects for a fixed journal. Different client batches
can still produce different records. Small records can push indexing back
onto ordinary insertions and increase checkpoint traffic. Leave the switch
unset outside an experiment. Measure convergence and recall on real
ingestion before considering deployment.

From `zig/`, generate a separate synthetic fixture and run the comparison.

```sh
zig test -fstrip lib/vectorindex/src/hbc_geometry.zig
zig test -fstrip lib/vectorindex/src/hbc_segments.zig
zig build -Dstrip=true dense-replay-construction-test
zig build bench-hbc-segments -Doptimize=fast -Dstrip=true
fixture=.zig-cache/geometry
uv run --with numpy python ../scripts/bench/hbc_geometry.py "$fixture"
python3 ../scripts/bench/hbc_geometry.py "$fixture" \
  --compare zig-out/bin/bench_hbc_segments --repeats 2 > .zig-cache/geometry.jsonl
```

The fixture uses 32,768 normalized 128-dimensional vectors, 64 overlapping
clusters and 128 held-out queries. Its exhaustive cosine oracle scores the
persisted float32 values in float64. Each arm uses a fresh directory. The
runner reverses the order on alternate passes, verifies every ordered ID
after reopen, and treats changes to the algorithm separately from changes
to memory or arrival timing.

- `attached` varies the actual placement batches. The small and large controls
  must produce distinct rankings for this fixture.
- `stable` feeds 773 or 8,192 available rows at a time into 4,096-row
  placement units, including a short tail at the sealed end. The runner
  checks both the ordered IDs and the geometry against the large control.
  It also reopens one tree with 0, 32 and 512 cached nodes. The 128 and
  512 MiB construction caps are upper bounds. Inspect peak allocations
  before inferring that an arm experienced memory pressure.
- `geometric` builds attached leaves and lets the merger construct a new
  sampled Lloyd tree from a pinned source. The single-tree experiment
  rebuilds one specific generation once, using a distinct output path.
  The four-run experiment splits a total width of 64 among the visible
  trees and keeps up to 100 candidates per tree. Existing `tiered` mode
  keeps its original width per tree. Compare actual leaves, candidates
  and exact loads even at equal total width.
- The merger checks source membership and publishes through the synced
  manifest. The benchmark rechecks the predecessor after publication,
  compares the successor with a fresh Lloyd build and interrupts one
  build before manifest replacement. Recovery must find the committed
  prefix and complete the same rebuild. This experiment covers a sealed
  append-only source. Production updates, tombstones, policy changes
  and restores require additional validation before using that merger.

The explicit geometry scan reads a pinned tree after timing. The diagnostic
reports leaf depths, occupancy, mean cosine across nonzero sibling centroid
pairs and the mean squared distance of normalized vectors from their leaf
mean. The latter requires an exact source bound to the same generation.
The scan rejects repeated nodes and stops at a caller-supplied node limit.
Normal database searches never initiate a geometry scan.

On Linux, pass `--device MAJOR:MINOR` for a dedicated cgroup v2 block device.
The runner records physical I/O by phase and query interval. These counters
include overlapping background work and can be charged late. Use wave totals
for comparisons. `--cold-exact` also evicts only the synced synthetic training
file before the isolated query waves. It leaves the posting index mapped and
does not interrupt an active merge. Report this as a cold exact-vector test.
The scan-byte counter measures logical work and cannot substitute for a
device measurement.

### Reproduction on two synthetic fixtures

The following measurements use a total width of 64, top 100 and search
effort 0.50. The 32K fixture uses the defaults above. Generate the 65K
fixture with `--rows 65536 --dims 256 --queries 256 --seed 9421`. The
larger run changes both dimension and distribution, so comparisons should
stay within a column.

| Construction | Recall@100, 32K | Recall@100, 65K |
| --- | ---: | ---: |
| Attached, 1,024 rows per batch | 51.55% | 40.99% |
| Attached, 4,096 rows per batch | 59.98% | 62.44% |
| Four independently built runs, before consolidation | 49.74% | 44.06% |
| Single Lloyd tree, fresh or after consolidation | 68.05% | 72.45% |

The first two 32K controls produced the same ordered IDs at each batch size
on main at `38e1af4a47`, v0.3.x at `69c0f55b26` and the corresponding
memory branches at `56ac2e65c8` and `16732c6ce6`. This reproduces build
sensitivity on the bases. It cannot identify the cause of a latency change
on a different corpus.

The four-run comparison visited 16,384 leaves over 256 queries on the
larger fixture, just like the single tree. It still reranked 172,868
candidates compared with 45,351 after consolidation. Equal leaf counts do
not imply equal reranking work. Pass `--width-sweep --repeats 4` with
`--compare` to compare the attached control with fresh Lloyd trees at
widths 24 through 64. Use both first and warm passes and inspect the timing
breakdown before interpreting differences. Stage times can overlap.
