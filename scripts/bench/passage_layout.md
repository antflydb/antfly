# Adaptive filtered passage experiments

## Linux storage defaults

On 64-bit Linux builds linked with libc, unset switches in the following
table use the qualified storage path. Set any switch to `0` to disable it.
Setting `ANTFLY_EXPERIMENT_DENSE_LINUX_DEFAULTS=0` restores the previous
defaults for this group. Explicit switches still win. Use a new process for
each configuration so that no owner or mapped reader carries over.

| Switch suffix after `ANTFLY_EXPERIMENT_` | Scope |
|---|---|
| `CENTROID_READAHEAD` | Allow sequential advice on interior pages of the flat routing directory |
| `VECTOR_HASH_PREFIXES`, `COMPACT_VECTOR_REFERENCES` | Compact lookup hints for the exact vector store |
| `COMPACT_METADATA_READS` | Mapped vector directory metadata |
| `ORDINAL_ADAPTIVE` | Range cursor for sustained local stride-three batches |
| `STRUCTURED_ORDINAL_BITMAP` | Reuse snapshot-scoped membership for interleaved, fully indexed predicates |
| `CONSTRUCTION_SLABS` | Built-in linked owner, construction allocations only |
| `DEFER_CHECKPOINT_PATCHES` | Defer eligible non-root patches during a full rewrite |
| `FLATTEN_PAGE_PLAN`, `FLATTEN_SCAN_PLAN`, `FLATTEN_DIRECTORY_PLAN` | Bounded topology, quantized scan and vector directory reads |

The structured membership setting affects filters with at least 4,096 unique
document ordinals and a snapshot cache key. It allows Roaring bitmaps at
one member per 16 ordinal positions, the break-even density for 16-bit
array and bitmap containers. The ordinary conversion threshold remains one
in eight for other uses. Small and sparse sets retain their sorted lists.
The cache shares the existing predicate budget. Only membership is reused.
The snapshot, predicate bytes, index instance, projection revision and
deletion revisions must match. Each request reapplies primary visibility.

To measure this path on a disposable fixed index, pass
`ANTFLY_BENCH_RETAINED_WARM_PROFILE=1` to the retained pressure worker.
Use an identical build for both arms, changing only
`ANTFLY_EXPERIMENT_STRUCTURED_ORDINAL_BITMAP` between `0` and `1`.
Compare at least three passes through the same schedule, in both orders.
Check ordered results, eligible documents, projections, memory, device
reads and latency for every pass. The warm summary separates predicate
cache hits from ordinal range hits. The wall timers are nested and should
not be summed. Thread CPU excludes helper threads. The instrumented
worker measures embedded requests and excludes HTTP and serialization.

Construction uses up to 512 MiB of virtual address space per eligible
owner. Physical pages are committed on demand. An unavailable automatic
reservation falls back to the ordinary allocator. Explicit allocator
selections and caller-provided allocators take precedence. The checkpoint
planner retains the eight-delta limit. All changes use the existing format,
four-bit document codes and ordinary replay. Search effort remains 0.50.

The historical crossover runners pin the reference configuration before
selecting treatments. Reproduce older manual examples with the bundle
switch set to zero. For a current shipping measurement, leave all individual
flags and the bundle switch unset. On a fixed tree, check complete ordered
results and eligibility. On a fresh tree, also report recall and separate
two-copy and three-copy latency distributions. Faster overall p95 can
coincide with higher median latency or greater physical I/O.

These benchmark controls leave the shipping router and posting format unchanged.
The DB experiment checks returned documents. The separate storage replay checks
which synthetic blocks satisfy the recorded eligibility decisions. It does not
run ANN scoring.

## Reusing filtered ordinal mappings

Linux enables snapshot ordinal windows by default. Set
`ANTFLY_EXPERIMENT_SNAPSHOT_ORDINAL_WINDOWS=0` to restore the original
compact-page policy, or set it to 1 to opt in on other systems. Disabling
snapshot ordinal ranges bypasses both policies. The cache shares resolved
vector IDs across authorized selections of the same pinned primary snapshot
and index.
Each aligned window holds up to 1,920 IDs and 240 bytes of validity bits in
the existing 16 KiB slot. On Linux, a selection spanning more than 16
ordinals per requested ID or more than 2,048 windows at the default
budget uses compact selection pages. The first successful lookup of at
least 120 positions in an aligned window can fill a vacant slot. A
replacement still needs reuse. Publication rechecks vacancy after I/O.
Missing mappings still require primary proof. No page stores a permission
decision or extends the lifetime of a snapshot.

From `zig/`, run the two focused checks and the independent CPU experiment.

```sh
zig build -Dstrip=true antfly-cold-split-test -- --test-filter 'dense bulk-ingest populates primary ordinal'
zig build -Dstrip=true antfly-cold-storage-test -- --test-filter 'projection page'
zig test -fstrip bench/ordinal_membership.zig -O ReleaseFast
```

To check Linux defaults from another host, build the focused test executable
with `zig build -Dstrip=true install-cold-split-tests -Dtarget=aarch64-linux-musl`.
Run the following on the target in a writable directory. The first run
checks the platform default with no overrides. The second checks the opt-out.

```sh
./cold-split-tests --test-filter 'ordinal map budget keeps'
ANTFLY_EXPERIMENT_SNAPSHOT_ORDINAL_WINDOWS=0 ./cold-split-tests --test-filter 'ordinal map budget keeps'
./cold-split-tests --test-filter 'dense bulk-ingest populates primary ordinal'
```

The CPU experiment uses synthetic 64-bit vector identities, an exclusion
set and repeated posting memberships. It requires equal ordered positions
with the two hash sets and a hypothetical verified ordinal column. Counts
of empty groups assume independently readable groups. The experiment omits
column construction, bitmap-to-vector translation, I/O and scoring. It
neither enables posting skipping nor changes the persisted format.

For a retained database comparison, run the same binary with window mode
off, on, on and off. Keep the ordered dense queries, device cap, memory
budget, effort and starting database fixed. Compare first and repeat pass
latencies, physical reads and memory. In a separate profile pass sum
`ordinal_cache_hits` and `ordinal_lookups` over snapshot queries before
dividing. Both count requested positions, including duplicates. A zero
denominator means the probes provide no cache evidence. Record post-load
behavior separately because reopening changes memory residency.

For storage comparisons keep the scoring method fixed too. A snapshot can
run either HBC or exhaustive scoring. The profile's `search_route` describes
the snapshot path in that case. Check `exact_candidate_count` and
`route_reason` to identify scoring changes. Report any ordering differences
and compare both methods to exhaustive results separately.

Two local fixed-index trials used 262,144 generated 768-dimensional
four-bit cosine vectors with scattered predicates, a four-CPU Linux
container and a 3 GiB memory limit. Both selections exceeded the exact
work budget. Each trial ran a forward and reverse sweep with the same
query set, discarding the first pass per startup from warm timings.

| Eligibility | Original warm p95 (ms) | Windows warm p95 (ms) |
| --- | ---: | ---: |
| One in two | 180.0 / 197.3 | 23.7 / 24.3 |
| One in eleven | 71.1 / 74.4 | 45.0 / 48.2 |

Both comparisons preserved all ordered results. These observations
measure warm filtering on generated data. The default keeps the existing
cache ceiling and snapshot proof. First-pass latency after a full
replacement build needs separate measurement.

### Same-tree window comparison

The Linux policy was selected on a 3,901,463-row four-bit cosine index at
v0.3.x revision `93f10f50b1`. The test used four virtual CPUs, 8 GiB RAM
and 6,000 read IOPS. Each process reopened the same tree on the same VM,
ran two timed passes of 408 tenant-scoped searches, waited 60 seconds and
profiled a third pass. The guest page cache survived process restarts.

| Policy in execution order | First p95 (ms) | Repeat p95 (ms) | Profiled mapping hit rate |
| --- | ---: | ---: | ---: |
| Both switches off | 977 | 888 | 58.0% |
| Expanded windows and first fill | 396 | 150 | 93.1% |
| Also allow the three-position cursor | 317 | 215 | 95.4% |
| Also allow the three-position cursor | 399 | 163 | 95.4% |
| Expanded windows and first fill | 489 | 242 | 93.1% |
| Both switches off | 499 | 279 | 62.4% |

All 7,344 responses preserved candidate and projection order. Compared
with the previous policy, paired p95 fell 37% on first passes and 62%
on repeats. Resampling the 90 original questions together with their
variants gave conditional 95% intervals of 27–49% and 35–71% reductions.
The extra cursor had inconclusive intervals. Every profiled position
fit the expanded windows, so the overflow prefix was inapplicable.
Both additional options remain experimental.

Idle device reads fell from 266,534 to zero across these six processes.
The paired results do not capture all variation across builds or
background activity. On the fresh build with both switches active, write
p95 was 203 ms and all 8,378 scheduled reads succeeded. Dense p95 before
restart was still 1,834 ms at 26.46% page recall@20. The 795 ms
post-ingestion target and the separate 300-IOPS stress test remain open.

### Ordinal reuse diagnostics

These experiments require snapshot ordinal windows and snapshot range reads.
The Linux policy keeps the 32 MiB ceiling and full snapshot identity.
To restore the previous density and admission policy, set both switches
below to zero. On other platforms these two switches default to zero.

| Extra setting | Treatment |
| --- | --- |
| `ANTFLY_EXPERIMENT_ORDINAL_EXPAND=0` | Require at least 1/8 density within the selected ordinal span |
| `ANTFLY_EXPERIMENT_ORDINAL_SCOPE=1` | Reuse positions across unrelated memtable writes when the pinned LSM view proves the index's ordinal key prefix is unaffected |
| `ANTFLY_EXPERIMENT_ORDINAL_COMPACTION=1` | Request the scoped proof and preserve it across ordinary value-preserving LSM merges |
| `ANTFLY_EXPERIMENT_ORDINAL_FIRST_FILL=0` | Require reuse before filling an empty slot |
| `ANTFLY_EXPERIMENT_ORDINAL_PARTIAL=1` | Gather missing positions from a partially valid window in batches of up to 256 and scatter back to request order |
| `ANTFLY_EXPERIMENT_ORDINAL_TWO_WAY=1` | Probe a second slot for an existing match or a vacant slot before replacing the preferred entry |
| `ANTFLY_EXPERIMENT_ORDINAL_MIB=64` or `128` | Raise the shared mapping ceiling from 32 MiB when the manager admits the directory. Payloads are charged as they become resident |

The scoped identity includes the immutable run version, namespace, encoded
index prefix and ordered IDs of all pinned memtables containing that prefix,
including point tombstones. A new run version normally invalidates the proof.
With ordinal compaction enabled, an ordinary merge can inherit the point-value
identity of its final validated input version under the publication lock. This
keeps a concurrent flush fenced even when the merge has to rebase. Splits, GC,
flushes and restored backends acquire fresh identities. Full snapshot keys
always track the physical version. Unsupported or oversized proofs fall back
to a whole snapshot key or uncached reads. Every query computes its own
authorized selection.

Run the synthetic comparison from `zig/` after building
`install-ordinal-lookup-bench`. Each group contributes 3,840 mappings
split between two disjoint selections. The fixture warms them, consolidates
the overlapping L0 runs and checks all returned IDs and cache hit counts
under full, scoped and inherited proofs. It measures mapping resolution alone.
Use `ANTFLY_BENCH_ORDINAL_MERGE_STRIDE=10` for two disjoint 10% selections
instead of the default 50%. Setting the group count to 1,024 spans all
2,048 slots of the 32 MiB cache.

```sh
ANTFLY_BENCH_ORDINAL_MERGE_GROUPS=64 ANTFLY_BENCH_ORDINAL_IO=1 \
  ./zig-out/bin/ordinal-lookup-bench --test-filter 'bounded LSM consolidation'
```

For a server run, `ANTFLY_BENCH_ORDINAL_IO=1` logs numeric coverage for
completed scans of at least 256 positions. Pass that log to
`scripts/bench/passage_transition_io.py TIMELINE --ordinals LOG`. Groups
use completion time. Proof changes compare consecutive observations of
the same index on the same cache. The first observation, intervening
indexes, unavailable proofs and busy trace locks give unknown comparisons.
A changed proof can map to an empty slot. Slot outcomes count requested
positions before partial recovery. Hits already include partial hits.
No index names, keys, selections or IDs appear in the events.

The `dense bulk-ingest populates primary ordinal windows through unrelated`
test reads 4,096 IDs after each of five unrelated updates. With first fill
enabled, it checks zero hits on the first read and 16,384 on the remaining
four reads when scoped, versus zero hits across all five reads with the
whole snapshot key. It also compares every returned ID. Run the companion
update, deletion and retained reader checks with the same Zig checkout.

```sh
zig build -Dstrip=true lsm-backend-test -- --test-filter 'lifetime scratch ordinal prefix'
```

To compare filtered results across restart with the same durable index,
run the Linux server fixture from the repository root with a stripped
Linux binary and a local BusyBox 1.36 image.

```sh
python3 scripts/bench/passage_linked_owner.py zig/zig-out/bin/antfly \
  --rows 16384 --polls 16 --owner-slabs --require-attribution \
  --verify-restart --verify-ordinal-scope
```

Each of eight probes runs once without a filter and once per disjoint
group. The projected group field allows the detached snapshot path. The
fixture requires a nonzero mapping hit count before shutdown. Every query
with cache hits must resolve all its mappings through ordinal windows.
After a clean restart with range reads disabled, it requires mapping
lookups with zero window lookups and zero cache hits. It checks all 24
ordered top tens and rejects any out-of-group ID. This is a synthetic
predicate check. Tenant API keys and ingestion latency require the
separate full qualification.

The experimental `ANTFLY_EXPERIMENT_LSM_RELEASE_MIB` reduces the automatically
sized LSM cache limit by up to 128 MiB while retaining the minimum. It leaves
the managed host limit unchanged. Linux hot posting copies are accounted
separately by a process-wide counter. With `ANTFLY_EXPERIMENT_HOT_POSTING_MIB`
the experiment allows up to 256 MiB plus the requested offset capped at
128 MiB. The offset is an experimental allowance. An explicit LSM budget or
a cache already at its minimum can prevent an equal reduction in its actual
limit. Check measured occupancy and both limits before interpreting a run.
Neither setting reserves pages in advance.

Compare `ordinal_window_lookups` to `ordinal_lookups` to detect selection of
compact mappings. `ordinal_partial_hits` counts reused positions on a
partial fill and is already included in `ordinal_cache_hits`. Do not sum
these two counters.

The test-only HBC ordinal plane captures the ordered membership of a frozen
four-bit tree once and checks the full identity order on each selected leaf.
It applies the bitmap before scoring and retains explicit vector exclusions.
It fails closed on unmatched membership. It uses no serialized ordinal column
and makes no physical skip claim. Run with

```sh
zig build -Dstrip=true antfly-cold-split-test -- --test-filter 'HBC ordinal plane filters'
```

### Locally interleaved ordinal lookups

A filter can select 10% of an index while selecting every second or third
row within each matching source. The aligned page decision uses density
over the full selection. The cursor decision uses only the current batch.
Test those two decisions independently.

From `zig/`, build the stripped fixture for the test host and run it in a
writable directory. The example uses a native build.

```sh
zig build -Dstrip=true antfly-ordinal-lookup-test
zig build -Dstrip=true -Doptimize=fast install-ordinal-lookup-bench
export ANTFLY_BENCH_ORDINAL_GROUPS=380
ANTFLY_EXPERIMENT_ORDINAL_EXPAND=0 ANTFLY_EXPERIMENT_ORDINAL_FIRST_FILL=0 ./zig-out/bin/ordinal-lookup-bench --test-filter 'ordinal mixed density benchmark'
ANTFLY_EXPERIMENT_ORDINAL_EXPAND=1 ANTFLY_EXPERIMENT_ORDINAL_FIRST_FILL=0 ./zig-out/bin/ordinal-lookup-bench --test-filter 'ordinal mixed density benchmark'
ANTFLY_EXPERIMENT_ORDINAL_EXPAND=1 ANTFLY_EXPERIMENT_ORDINAL_FIRST_FILL=1 ./zig-out/bin/ordinal-lookup-bench --test-filter 'ordinal mixed density benchmark'
```

Each group creates 10,240 synthetic ordinal mappings. The fixture accepts
1–512 groups. Using 380 covers 3,891,200 mappings, close to the aligned
capacity of the 32 MiB cache. Four disjoint filters select one row per
triple within their source blocks. Two select one per pair. All six have
the same number of matches. The fixture reads all six in order six times
against one pinned transaction. Each line reports the resolved row count,
positions evaluated with windows, hit positions, requested IDs read by
cursor and elapsed nanoseconds.
Every ID is checked against its expected value outside the timer. Compare
the first wave, the second wave and waves 3–6 separately. Reverse the order
of the settings for a repeat.

This exercise uses the memory-backed LSM and the production snapshot
reader. It isolates lookup work and cache collisions. It cannot predict
device I/O, HBC scoring, cache invalidation by concurrent writes or API
latency. The generated ordinals follow insertion order. Measure the range
lookup share before assuming that order in a database run.

To isolate the adaptive cursor, set `ANTFLY_EXPERIMENT_ORDINAL_ADAPTIVE=1`
and leave `ANTFLY_EXPERIMENT_ORDINAL_INTERLEAVED` unset. The ordinary
two-position rule runs first. Only batches with at least 32 requested
IDs and a constant step of three can additionally use the cursor. The
minimum length is an experimental guard against short accidental runs.
The decision uses the actual missing positions on partial cache hits.
It has no access to tenant names or corpus labels. Compare the range
counts for both layouts and check the full ordered results after reopen.
If both flags are set, the wider experiment takes precedence.

Use `ANTFLY_EXPERIMENT_ORDINAL_INTERLEAVED=1` to test streaming up to three
ordinal positions per requested mapping in a strictly increasing batch.
The default allows two. A permit still covers at most 256 requested
positions. Unselected keys never supply IDs. Missing mappings use the
existing snapshot fallback. The `ranges` counter in this fixture and
`ordinal_range_lookups` in a dense profile count requested IDs resolved
by cursor. Subtract that count and `ordinal_cache_hits` from
`ordinal_lookups` to get positional lookups. These are logical counts.

Repeat with 400 groups for 4,096,000 positions. This exceeds the aligned
capacity of 32 MiB. By default an oversized span falls back to compact
pages. Add `ANTFLY_EXPERIMENT_ORDINAL_WINDOW_PREFIX=1` to keep the part of
an aligned scan that fits when it covers more than half the positions.
The suffix uses the pinned store and cannot wrap into an earlier slot.
Only the aligned part contributes to `ordinal_window_lookups`. The
density requirement and admission policy still apply. Compare against
`ANTFLY_EXPERIMENT_ORDINAL_MIB=64` separately. The three-position cursor
and overflow prefix are off by default.

### Filtered searches across the database lifecycle

Run the embedded comparison on Linux. Each case starts with a fresh store.
The driver fixes the initial small tree and subsequent replay boundary,
then checks ordered results across cases. The example uses 66,560 vectors.
With 32 test slots, the 61,440-position aligned span ends inside the dataset.
Use 56,320 rows for a comparison below capacity.

```sh
zig build -Doptimize=fast -Dstrip=true install-memory-cycle-bench
python3 ../scripts/bench/passage_memory_cycles.py zig-out/bin/memory-cycle-bench \
  --rows 66560 --cycles 1 --idle-ms 0 --filtered --transition-queries 96 \
  --interleaved --mapping-slots 32 --cases ordinal_control ordinal_expand \
  ordinal_fill ordinal_cursor ordinal_prefix ordinal_prefix ordinal_cursor \
  ordinal_fill ordinal_expand ordinal_control
```

The ordinal cases clear inherited ordinal overrides and enable snapshot
ranges and windows. The five cases shown add expanded windows, first fill,
the three-position cursor and the bounded prefix in succession. The third
case matches Linux defaults. For the compaction comparison, omit the slot
override and substitute `--cases ordinal_fill ordinal_scoped ordinal_preserved
ordinal_preserved ordinal_scoped ordinal_fill`. The last two treatments
use the prefix proof and then add inheritance. All cases use the same
collection settings.
The test-only slot mask scales the placement of ordinal mappings while
leaving file pages, page size, memory accounting and eviction intact.
Omit `--mapping-slots` to use the real cache capacity. The allowed override
is a power of two from 2 through 2,048. The shipped binary has no override.

Each 5,120-row period contains six disjoint groups of 512 documents plus
distractors. The groups exercise local strides of three or two. Each query
uses the text index to filter to one group, then runs four-bit cosine HBC
at effort 0.50 and requests the page and revision. Use multiples of six
held-out queries. Each run compares scores and ordered IDs after indexing,
after consolidation and the idle interval, on an immediate repeat, after
reopening the database and on a warm repeat. The zero idle interval in
the example skips waiting. Set `--idle-ms 300000` for five minutes.

Each phase reports logical ordinal positions, cache hits, aligned window
positions, cursor reads, ordinal resolution time and HBC time. Window
positions can include both hits and reads. The driver verifies every
phase's counts and the ordered ID digest. The Zig fixture independently
checks group membership and the projected fields on every hit, then
calculates recall@10 against exhaustive cosine search within each group.
These filters exercise the mapping path. Authorization with two API keys
is a separate lifecycle test.

## DB route controls

From `zig/`, run the standalone suite on the synthetic two-tenant fixture.

```sh
zig build -Dstrip=true install-filtered-passage-bench
for tiny in 0 1; do
  for callers in 1 8; do
    for route in auto hbc exact; do
      ANTFLY_BENCH_PASSAGE_ROUTE=$route \
      ANTFLY_BENCH_PASSAGE_TINY=$tiny \
      ANTFLY_BENCH_PASSAGE_CALLERS=$callers \
        zig-out/bin/filtered-passage-bench --require-no-skips \
        --suite-filter 'with bounded source reads'
    done
  done
done
```

The automatic route uses the existing DB cost model. Exact scoring requires a
positive native selection within the engine's work limit. The fixture checks
the eligible count, every ordered ID and its projection on both waves.
In a local Debug run all 12 combinations passed. Automatic routing chose exact
scoring on both eight and 112 eligible documents. Both fit easily in memory.
Do not use those timings to predict scattered cold exact-vector reads.

## Capture and model

Keep captures, generated plans and manifests on the private host. Use the
[four-bit trace instructions](passage_write_stall.md) with
`ANTFLY_BENCH_CAPTURE_REFINEMENT=1` and an independently verified reference.
The DB records eligibility after the pinned filters, leaf IDs, directory slots
and directory-relative byte ranges. The parser accepts older captures lacking
all extents and rejects partial or inconsistent extents. These offsets describe
immutable entries, not disk sectors.

```sh
umask 077
python3 passage_eligibility_plan.py CAPTURE REFERENCE PLAN.json
python3 passage_layout.py --plan PLAN.json
python3 passage_layout.py
python3 passage_layout.py --plan PLAN.json --schedule OFFSETS.json \
  --device auto --group 8 > DEVICE.json
```

With no input the model generates shuffled and clustered synthetic memberships.
Provide an optional per-row `partitions` array for stable within-leaf clustering.
The frozen capture has no tenant labels. It supports only the original order
and hypothetical sensitivity tests. No document moves across geometric leaves.

The model packs 504 bytes per row from the observed 768-dimensional encoding.
It charges four bytes per ordinal, 12 bytes per leaf and four bytes per
membership page and payload group for checksums. Gathering uses per-page
checksums. Metadata is assumed contiguous. The synthetic layout is independent
of the current entry offsets. For each candidate route a sliding minimum
chooses read intervals up to 1 MiB, charging 64 pages per issued read plus
one unit per page transferred. This illustrative seek cost is a tuning
assumption. The eight-query union is an optimistic locality bound. The device
plans are computed separately per caller without knowing future arrivals.

| Group rows | First empty groups | First pages saved | First ranges left | Eight empty groups | Eight pages saved | Eight ranges left | Eight CRC bytes |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 8 | 12,481 / 25,452 | 6,483 | 2,837 | 315 / 26,523 | 110 | 69 | 106,936 |
| 16 | 3,724 / 13,332 | 4,384 | 2,074 | 60 / 13,893 | 58 | 41 | 56,416 |
| 32 | 1,168 / 7,272 | 1,877 | 447 | 17 / 7,578 | 13 | 5 | 31,156 |
| 64 | 128 / 3,636 | 666 | 139 | 1 / 3,789 | 4 | 2 | 16,000 |
| 128 | 84 / 2,424 | 379 | 112 | 1 / 2,526 | 4 | 2 | 10,948 |

Before bridging gaps, the first selection had 25,088 pages in 35 ranges,
three empty leaves of 1,212 and 828,908 membership bytes. The union had
26,106 pages in one range, no empty leaves of 1,263 and 863,792 membership
bytes. With bridging, eight-row groups needed 106 modeled requests versus
103 for the first broad scan and 103 versus 102 across the union. In the
shuffled synthetic control with eight callers, sorting by tenant increased
pages avoided for eight-row groups from 29 to 2,144.

## Device replay

Use the standalone Zig compilation command for `refinement_blocks_bench.zig`
in [the replay guide](passage_write_stall.md). Supply eight nondecreasing
nanosecond arrival offsets starting at zero in OFFSETS.json. Generate a separate
plan per route with `--device broad|group|gather|auto`. Add `--sparse` to keep
only the first eligible position per caller as a synthetic stress control.
Select `ANTFLY_BENCH_ONE=1` for the first caller or unset it for all eight.

```sh
ANTFLY_BENCH_DENSE_IO_DEVICE=253:0 \
ANTFLY_BENCH_COLUMN=combined_codes \
ANTFLY_BENCH_REFINEMENT_PLAN=DEVICE.json \
ANTFLY_BENCH_REFINEMENT_MODE=selective \
ANTFLY_BENCH_REFINEMENT_KIB=4 ./refinement-blocks
```

Verify the cgroup device matches the scratch filesystem. The fixture checks
CRC32 on first access and verifies both ends of every selected row in scorer
order. All callers use the same immutable mapping. The replay excludes
membership construction and reads, routing CPU, exact reranking and projection.
It measures kernel and device behavior for the synthetic code plane only.

Two trials per arm on the matched 4-vCPU, 8 GiB VM at 300 read IOPS used
the frozen four-bit eligibility plan and arrival schedule. The three fixed
controls ran in opposite orders, then the adaptive plan ran twice.

| Route | Cold reads, one | Cold max ms, one | Cold reads, eight | Cold max ms, eight | Warm max ms, eight |
|---|---:|---:|---:|---:|---:|
| Broad | 154–200 | 516–628 | 202–289 | 618–926 | 6.3–6.5 |
| Groups of eight | 154–156 | 511 | 159–165 | 518–521 | 6.2–6.4 |
| Gather | 126–127 | 420–421 | 137 | 413–419 | 5.7–5.8 |
| Adaptive | 126–127 | 417–426 | 138–140 | 415–424 | 6.0 |

Adaptive chose gathering for seven queries and broad traversal for one.
Every eight-caller run transferred 106,930,176 cold bytes and zero warm
bytes. Scheduled waves completed in 4.04–4.08 seconds cold, dominated by the
four-second arrival span. Sparse eight-caller runs needed 221–405 broad
reads, three group reads or four gather and adaptive reads. The latter two
transferred 28,672 bytes. The one-caller sparse controls needed one read for
each selective variant.

Gathering warrants a DB-path experiment. These runs show no advantage for
adding an adaptive selector over gathering alone on this trace. The synthetic
page checksums and precomputed membership are optimistic. These results do
not establish subsecond end-to-end search or justify a format migration.

## When does exact search cost less?

Run `python3 passage_layout.py --crossover` to vary physical placement while
holding the eligible IDs and rerank order fixed. This is a synthetic I/O
model. The frozen traces contain eligibility inside visited leaves only.
Using those rows as the full exact search set could omit authorized hits.

The model generates 291,000 rows and visits the first 212,000 in leaves of
up to 192. The first 128 eligible IDs are sampled inside those leaves,
then further draws can land anywhere. Exact scoring reads every eligible
768-dimensional float32 vector. Each HBC route reads the same random sample
of up to 144 eligible visited vectors for reranking. The model counts code
and vector pages separately, with the same 1 MiB request cap and gap
bridging rule. It charges selective routes for membership and checksums.
It assumes the complete filter bitmap and vector addresses are available.
It excludes CPU, routing, projections, queueing and cache effects.

At the default cost of 64 pages per request, the paired model gives these
request counts for 1,024 eligible vectors.

| Placement | Exact | Broad | Groups of eight | Gather | Selected |
|---|---:|---:|---:|---:|---|
| Packed | 3 | 105 | 134 | 135 | Exact |
| Scattered | 758 | 243 | 272 | 273 | Gather |

Gather transfers 62.0 MB versus 108.1 MB for broad traversal in the
scattered case. At 512 scattered vectors the winner changes from exact
to gather as the request cost rises from 16 to 64 pages. The model
replans ranges at each cost. A fixed eligible-count threshold misses
both effects. These counts depend on the assumed rerank budget and
placement. Measure the full DB path before changing routing defaults.

## Independent page-image recall

Use Python 3.12 with NumPy on the private host. Verify the prepared corpus
against its receipts first. Keep the reference and result files there.
The reference stores page identifiers, scoped membership and distances.

```sh
python passage_exact.py "$CORPUS" "$WORKLOAD" "$REFERENCE"
python passage_exact.py "$CORPUS" "$WORKLOAD" "$REFERENCE" --results "$RESULTS"
```

Supply one JSON object per evolved query in frozen order, with the query
`id` and the ordered list of 100 `hits` including `_id`, `_source.tenant`
and `_source.page`. Capture these outside the timed trial. The exhaustive
reference checks the source filters against the workload judgments, scores
float32 coordinates in double precision, then rounds distances to float32.
At each cutoff, equal distances can fill the remaining tied slots only.
The report counts lists with inversions over 1e-6 and returns mean recall
at 10 and 100. This measures ANN agreement with exhaustive cosine search.
Use the separate frozen ordered-response checks to detect any ranking
change during publication or recovery.

For the replacement, call `passage_exact.audit_replacement` on the benchmark
host. Pass the frozen B chunk iterator, evolved queries in order, judgments,
a mapping from effort to ordered responses, and the expected row count
including tenant views. Each response needs the query `id` and the raw
`hits` with `_id` and `_source.page`. Use `cutoffs=(10, 20, 100)` for
100 candidates. The oracle streams blocks of 4,096 source vectors and
retains the closest distances and returned-hit distances for each query.
It checks the chunk identity against the tenant, the structured predicate,
the page and the eligible source documents. Keep inputs and responses
private. Report aggregate cosine neighbor recall separately from the
benchmark's relevance score after deduplicating pages.

### Reclaiming cold LSM blocks while serving

`ANTFLY_EXPERIMENT_POST_INGEST_READ_TRIM=1` enables a bounded attempt on
the data server's existing LSM maintenance tick. The default is off. The
parent `ANTFLY_EXPERIMENT_POST_INGEST_RECLAIM=0` disables both paths.

After the write quiet interval and two more seconds, continuous queries
can otherwise keep the idle pass deferred. The experiment targets seven
eighths of the LSM soft limit. Insertion already evicts to the soft limit.
A pass is limited to the initial excess per write epoch. Each turn requests
at most 2 MiB in up to eight callbacks. An indivisible block can overshoot
the byte target. Pinned blocks, metadata, raw tables and blocks accessed
after an owner's initial sample stay in place. The worker yields to writer
activity, queued interactive I/O, latency-sensitive replay and shutdown.
It stops after three unproductive turns. Idle reclamation still runs
independently when searches stop.

Run `cd zig && zig build -Dstrip=true resource-budget-test` to exercise continuous
readers, real block eviction, active leases, refills and write fences.
Compare the same binary with the flag off and on during uninterrupted
post-ingest reads. Record `antfly_resource_post_ingest_read_trim_bytes`,
LSM charges, cgroup anonymous and file memory, major faults, physical
reads and ordered results. The counter measures released cache charges.
Use cgroup measurements to establish how much resident memory returns
to the system and whether queries immediately refill it.

`ANTFLY_EXPERIMENT_POST_REPLAY_RECLAIM=1` also schedules an idle pass
when dense replay advances to the latest target observed at publication.
This handles replay that finishes well after the write-side cleanup ran,
including a recovery with no new writes. Intermediate windows and idle
polls cannot rearm the pass. The normal idle delay and lease checks apply.
With read trimming enabled, idle and active ticks share the same cold
block allowance. A refill cannot grow that allowance. Both experiments
remain off by default.

### Constant-cardinality memory cycles

Build the diagnostic in a worktree with the repository Zig toolchain.

```sh
cd zig
zig build -Dstrip=true install-memory-cycle-bench
python3 ../scripts/bench/passage_memory_cycles.py zig-out/bin/memory-cycle-bench \
  --rows 1024 --cycles 8 --idle-ms 3000 > .zig-cache/memory-cycles.jsonl
```

The standalone runner uses one fresh process per case. A small regression
also runs with `zig build -Dstrip=true antfly-memory-cycle-test`. Its zero idle delay
checks teardown only. Use the three-second interval above to exercise
the ordinary two-second quiet period. Check `trim_pending` for deferred
work at the end of that interval.

Every cycle overwrites the same keys in 64-row batches. The dense variants
use supplied 128-dimensional cosine vectors and four-bit HBC. Samples follow
write acknowledgement, full-index synchronization, explicit text compaction
and the database idle drain, a timed idle interval and resumed search.
The test checks the primary row count and current document revision, the
projected revision on every hit and the updated vector's cosine score.
The self-match rank is zero for a top-ten miss. If the updated vector
misses first place, a separate ID-constrained query forces exact scoring
even when the measured search forces HBC. This untimed check must
retrieve the updated vector at cosine one.
The final samples separate closing the database from releasing the shared
cache and resource manager.

To compare search effort on one final generation, run a separate sweep.
Use a multiple of five queries so each effort goes first equally often.

```sh
ANTFLY_EXPERIMENT_STABLE_HBC_REPLAY=1 python3 ../scripts/bench/passage_memory_cycles.py \
  zig-out/bin/memory-cycle-bench --cases collect --rows 4096 --cycles 2 \
  --filtered --idle-ms 3000 --effort-queries 100
```

The sweep forces HBC and uses synthetic queries outside the indexed ID
range. Each query gets the same exhaustive cosine reference for all five
efforts from 0.30 to 0.50. The reported median and p95 measure the DB
search call in microseconds. Whole-process elapsed time includes exhaustive
scoring and cannot be used to compare ingestion. Measure post-ingestion
cold latency separately before doing repeated reads of the same index.

To isolate insert-only construction from updates, repeat the command with
`--cycles 1 --seed-offset 1`. The final vectors, exhaustive neighbors and
queries are identical to the two-cycle example. Document revisions reflect
the actual write history. The progress series measures each cycle through
acknowledgement and full index synchronization, including the intermediate
memory sample in the latter. Each effort has a digest of all ordered top-ten
row IDs. Compare digests across runs with identical inputs to detect ranking
changes even if the mean recall is the same.

Use `ANTFLY_EXPERIMENT_STABLE_HBC_REPLAY=1` for single-record placement.
This also routes append-only replay splits using exact coordinates. The
availability of an immutable four-bit prefix depends on checkpoint timing
and would otherwise change split membership. This can increase vector reads.
Ordinary ingestion retains four-bit split reuse. Neither policy changes
the precision of persisted scoring codes or the default search effort.
The stable builder requires two full leaves of distinct additions to
attach a subtree. A 128-row batch alone cannot meet this threshold with
the DB default of 168 rows per leaf. For a separate experiment also set
`ANTFLY_EXPERIMENT_HBC_REPLAY_GROUPS=1`. This bounds coalescing to durable
sequence ranges 1–32, 33–64 and so on before key deduplication. Nonmatching
records leave holes. The next matching record starts a fresh range.
The strict record-boundary override takes precedence.

The range is an upper bound. A partial tail can publish immediately,
and a lower caller target or memory limit still wins. Consequently the
grouped experiment can still produce different trees under different
delivery schedules. Compare independent builds as well as repeated
searches on a single tree. Verify actual attached rows and exact recall
before comparing times.

### Separating memory release from warming

Use one fixed set of filtered, held-out queries at effort 0.50. This
example uses glibc on Linux. Run from `zig/` on an idle machine.

```sh
ANTFLY_EXPERIMENT_STABLE_HBC_REPLAY=1 \
  python3 ../scripts/bench/passage_memory_cycles.py zig-out/bin/memory-cycle-bench \
  --cases both purge purge both --cycles 1 --rows 65536 --seed-offset 1 \
  --filtered --transition-queries 128 --idle-ms 300000 --check-order
```

The diagnostic repeats the queries immediately after full indexing,
after consolidation and idle, after intervention or placebo, on a reopened
database with a fresh manager and cache, and once more on that database.
The new manager keeps the case's WAL allocation policy and any synthetic
pressure settings. Before timing, the fixture checks the WAL policy and
the scratch limit under synthetic pressure. It compares projected fields,
document order and scores with the first pass. The explicit order check
also requires the same documents across separate builds. A database reopen
preserves the process allocator and kernel page cache. Measure actual
process restart separately.

The transition report computes recall@10 against exhaustive cosine search
on the held-out queries after closing the database. It separates the full
consolidation operation, quiet interval and post-idle search. The five query
passes each have a separate I/O interval. The diagnostic reports process
bytes where available. For Linux cgroup v2 device counters, set
`ANTFLY_BENCH_DENSE_IO_DEVICE` to the backing device's major and minor number
inside the test container, for example `254:0`. Keep the choice fixed for
the run. Other workers in the same cgroup contribute to these counts.

On Linux, set `ANTFLY_BENCH_MAINTENANCE_IO=1` on the process at startup to
record per-thread block I/O and major faults for posting and exact-vector
checkpoints, posting refresh, source maintenance, text merges and LSM work.
The outermost instrumented operation on a thread owns its nested work.
Workers with no charged bytes or major faults produce no events. Thread
charges can exclude writeback or work performed elsewhere. They must never
be added to cgroup totals or interpreted as device operation counts.

For a separate server run, save its worker log and the aggregate sample
timeline on the same Unix clock. Keep both on the benchmark host.

```sh
python3 ../scripts/bench/passage_transition_io.py transition.jsonl --maintenance server.log
```

Omit `--maintenance` for older runs. The five quiet minutes run from
`start_idle` to `end_idle`. The following 408-query repeat ends at
`after_idle`. Do not treat the repeat's counters as idle work. A worker
span that crosses a boundary is reported once in a separate group. No
proportional allocation of its I/O to the two windows is assumed.

The `purge` case asks glibc to release unused pages. For the storage-owner
slab comparison use `--cases slabs slabs_release slabs_release slabs`.
On musl the intervention releases only idle slab spares. On glibc it
also requests a libc purge. The summary records whether the libc call
reported releasing any memory. Neither action revokes live allocations.

Compare the change from the idle pass to the intervention pass against
the change at the same point in the placebo. Check anonymous bytes across
that boundary, major and minor faults, process read bytes, first latency,
and p50/p95/p99. These process counters include background work. Measure
physical read operations separately on the benchmark device.

### Reproduce sustained dense search pressure

Use this check before interpreting a change in post-ingestion latency.
The smaller memory cycle benchmark below remains useful for tracing
allocations and isolating storage effects. A few expensive probes can give
it a high p95 even when most of the search pass fits in cache.

Build `install-memory-cycle-bench` for the architecture of an idle Linux
Docker VM with cgroup v2, four vCPUs and the Python 3.12 Alpine image already
installed. Choose the device backing Docker volumes and its major and minor
numbers. Each run checks the device, disables swap for that container,
uses a fresh direct volume and removes the disposable container and volume
on exit. Save the log and JSON receipt together.

```sh
cd zig
zig build install-memory-cycle-bench -Dtarget=aarch64-linux-musl -Doptimize=fast -Dstrip=true
binary=zig-out/bin/memory-cycle-bench
probe=../scripts/bench/passage_pressure.py
python3 "$probe" "$binary" zig-out/live.json \
  --schedule live --limit-mib 2048 --device /dev/vdb --device-id 253:16
python3 "$probe" "$binary" zig-out/controlled.json \
  --schedule controlled --rows 65536 --route hbc --limit-mib 896
```

Both modes search a 5,120-row serving DB every 500 ms from the start of
the second load through full indexing. Missed arrivals count even if a
long search spans the end of indexing. Both DBs share the resource manager
and a 64 MiB LSM cache. The second database accepts batches of 128 writes
with `sync_level=write`. Live replay runs throughout ingestion. Controlled
replay drains the first batch and holds the dense worker until all other
writes are acknowledged. Its convergence time includes the hold.

The driver requests 225,280 normalized 768-dimensional vectors by default.
It runs 40 held-out queries over ten interleaved text filters, checking all
100 projected pages per query for correct membership, identity and uniqueness.
Each measured query must use HBC with four-bit cosine indexing and effort
0.50. It repeats the same probes after explicit maintenance, after an
embedded reopen and immediately again. Reopening leaves the operating
system cache and process allocator intact. Synthetic exact cosine recall
at 20 and 100 is computed last, separately from latency. OfficeQA relevance
judgments and API-level authorization are separate qualification checks.

#### When a control is informative

The first pass must reach both lower bounds observed in six historical
408-query OfficeQA runs at 6,000 read IOPS.

* Device reads divided by the configured cap and query count must reach
  approximately 343 ms per query (839,041 reads in the reference pass).
  At 300 IOPS this requires about 103 reads per query. This measures demand
  on the whole cgroup, including maintenance.
* Median latency must reach 22.75% of p95. This rejects a short cold burst
  followed by cache hits.

Additionally, each of the final two quarters must show file refaults and
at least half the device demand per query above. This last guard is a
synthetic screening rule. A passing control establishes persistent pressure
only. It cannot predict full-corpus latencies or the effect of a treatment.

If pressure is insufficient, reduce `--limit-mib` or increase `--rows`
with a new receipt name. An out-of-memory exit or incomplete run supplies
no baseline. Inspect the receipt on a nonzero exit. A control with skipped
arrivals can demonstrate the problem but fails the serving target.

If the test exits with `ExpectedHbcTraversal`, adaptive routing chose
another scorer. Small filters can be eligible for exhaustive scoring
after a slow HBC observation. Investigate that run separately. To isolate
storage effects, rerun the control and treatment with `--guard-exact`.
This enables `ANTFLY_EXPERIMENT_CONSERVATIVE_EXACT` on both sides.
The guard can change recall. These runs describe the guarded configuration
only. They still fail on any measured query that bypasses HBC. For a
strict storage comparison use `--route hbc` on both sides. That test-only
setting pins the scorer on the measured database while leaving the serving
reader and replay schedule unchanged. The default size gives 22,528
eligible rows per filter, exceeding the exact scan component budget for
768 dimensions. The smaller controlled example isolates storage effects.
Use equal sizes and memory limits to compare schedules directly.

```sh
python3 "$probe" "$binary" zig-out/controlled-metadata.json \
  --schedule controlled --rows 65536 --route hbc --limit-mib 896 \
  --control zig-out/controlled.json \
  --enable COMPACT_METADATA_READS
```

#### Replaying a single tree under file-cache pressure

Use `scripts/bench/passage_fixed_tree.py` to isolate serving on Linux. The
driver needs an idle Docker context with cgroup v2 and a local Python
3.12 Alpine image. Build the Linux `install-memory-cycle-bench` target for
the VM. Supply the real backing device and parent ID for the direct volume.
For example, from the repository root on the benchmark host, run

```sh
python3 scripts/bench/passage_fixed_tree.py zig/zig-out/bin/memory-cycle-bench \
  run-fixed-01 --device /dev/vdb --device-id 253:16 --rate 3000 \
  --limit-mib 1280 --hold-mib 1102 --queries 20 --prime \
  --arms control no-scan guard lsm16 return64 lsm16 guard no-scan control
```

The driver creates a private, disposable volume. It checks the binary
digest, CPU quota, memory and swap limits, read cap and device identity.
It generates 65,536 rows by default using the controlled schedule above.
It excludes one conditioning reopen to let recovery finish any last vector
checkpoint. Each subsequent run opens the same tree in a fresh process.
File identities, sizes and modification times must match for postings,
vector blocks and vector metadata. Each pass must reproduce the seed's
digest of ordered IDs and scores. Keep the seed receipt for recall,
convergence and scheduled search counts.

Normally the full primary document count runs **after** the two measured
passes. Counting requires a key sweep that can fill the block cache.
Use `--prime` to move the sweep before serving and measure that effect.
The receipt separates DB reopen time from scan time. The device interval
labelled `open` includes both when priming. In all cases a missing document
or changed hit digest fails the trial.

* With `--prime`, use `no-scan` to move just that check back to the end.
  The `guard` arm keeps the sweep and enables
  `ANTFLY_EXPERIMENT_INGEST_CACHE_GUARD`. The cache serves new data blocks
  transiently throughout that synchronous count. Existing hits and pinned
  handles remain valid. The driver requires more bypasses within the
  sweep than either control. An inactive guard is inconclusive.
* With `--prime`, the `counter` arm sets
  `ANTFLY_EXPERIMENT_RANGE_PRIMARY_COUNT=1`. It reads the range-local
  count committed with primary mutations for an unfiltered owned range.
  Older stores lacking the counter still use the ordinary scan. Invalid
  encodings return an error. The driver requires a real counter hit and
  an independent physical row count after both timed passes. Filtered
  reads, subranges and user-visible eligibility checks are unchanged.
* The control uses the fixture's 64 MiB LSM cache. The `lsm32`, `lsm16`,
  `lsm8` and `lsm4` arms change only its capacity in MiB. Compare actual
  occupancy and charged memory at idle, after the first pass and after the
  repeat. Charges overlap the cgroup gauges.
* `resident16` enables a 16 MiB hot posting budget. `selected` reads
  contiguous selected posting ranges. `adaptive` uses selection density
  to limit those reads. `lsm16-adaptive` combines two treatments.
* `startup` routes small DB requests through a 64 MiB page-backed pool
  until the first full-index synchronization. Large requests and spills
  use the ordinary allocator. After synchronization the pool admits no
  new requests. Empty slabs are returned immediately and surviving
  allocations remain valid until their owners free them. The receipt
  reports peak and retained backing bytes at that barrier, plus missed
  slab allocations. Neither the count sweep nor the search passes use
  this pool for new allocations.
* `--hold-mib` keeps touched anonymous pages in the observer during
  measurement. `relief` holds 128 MiB less by default. This simulates
  reclaiming memory before serving. The embedded DB does no extra
  reclamation in this arm. Include the observer when interpreting
  anonymous bytes. Set `--release-mib` to test smaller differences.
* `return16`, `return32`, `return64` and `return128` start with the full
  allocation. After the last first-pass marker, the observer unmaps
  that many MiB while the database stays open. The first repeat request
  can overlap the release. Keep it in the latency distribution. Reject
  runs where the cgroup's anonymous memory drops by less than three
  quarters of the requested change. This check guards against an
  ineffective intervention. It does not identify a database allocator.

The observer advises eviction of clean fixture files only. It samples
posting and exact-vector block files separately with Linux `mincore`
at the start and as the child reports each interval. The `posting_pages`
and `vector_pages` counters describe whole files, including metadata.
The observer sees page returns when the same page was
present, absent and present again. It can miss transitions between
samples. Device I/O and file refaults include all work in the container.
Logical request bytes, page returns and physical reads are distinct.

`child_rss` records the generated DB process's Linux `RssAnon` in bytes.
The cgroup's `anon` counter also includes the observer's held memory.
Both are approximate. Compare them with resource-manager charges at idle
and after each pass. These measurements overlap and sample at slightly
different times. The last child sample can be null if the process has
exited. A missing earlier sample invalidates the run.

Add `--trace-open` for diagnostic runs. Each timed process records
requested bytes and Linux anonymous RSS before opening, after each major
open step, after synchronization, at idle, after each search pass and
after teardown. The seed build keeps its normal allocator. Keep traced
and untraced comparisons separate because allocator instrumentation can
affect timing and allocation lifetimes.

The `ownership` list records allocations routed through the fixture's DB
allocator, including calls from workers. Stage names refer to the opening
thread. Text and dense index markers may be absent with parallel opening.
The `replayed`, `journals`, `launched` and `optional` markers separate
the synchronous replay decision, graph cleanup and generated journal
resume, index worker startup and optional runtime startup. A marker
records crossing that boundary even if the work was skipped.
Worker activity may overlap a sample. The three `by_size` buckets cover
requests up to 32 KiB, above 32 KiB through 1 MiB, and above 1 MiB.
`sampled` and `idle` cover only a sparse sample of virtual pages seen by
the allocator. Never extrapolate them to the entire heap. A resident
page without any tracked request can have another owner.

The final sample must have zero outstanding requests and empty allocation
buckets. RSS can remain positive after close. Compare repeated controls
on the same tree before interpreting a change in RSS. Use an ordinary
untraced run for performance decisions.

The vector and posting inventory stays fixed, but writable opens can
rotate WALs or change LSM runs. The `files` entry records file count and
total bytes by suffix before opening, including LSM tables (`.tbl`),
journals, logs, vector and posting WALs (`.afvw` and `.afpw`), and
segments (`.seg`).
Compare matching reopen positions across runs if a spike recurs at a
particular position. Counts alone cannot establish identical LSM state.

For an isolated comparison add `--clone-storage`. After conditioning, each
probe gets a fresh directory on the same disposable volume. Hard links
preserve the immutable vector and posting inodes. Other files are copied
while the database is closed. The driver verifies a SHA-256 manifest of
their relative paths and contents before every probe and requires it to
match across the series. It drops clean file pages before opening and
checks the immutable inventory again after search. Copying and verification
are outside the measured process. Use ordinary repeated writable opens
separately to study accumulated maintenance debt.

The first and last arms must be controls. Both must pass the pressure
screen above, show device reads and file refaults on the repeat, and
show sampled posting returns equivalent to at least 10% of the file's
pages during the repeat. This last threshold is a fixture guard. The
same page can count more than once. Reject warm starts above 1% of
posting or vector pages and check that each requested treatment actually ran.
Inspect `status.json` before comparing results. Preserve rejected
calibrations separately. Only controls need to remain under pressure.
An interrupted series has no valid comparison. On failure before the
status check the driver attempts to save `failure.json` with the stage,
exception type and available cgroup memory event counters. The counters
cover the entire container lifetime, including the seed and earlier arms.

A short run screens for large differences. Use more queries, reverse
treatment order and repeat on independent runs before drawing conclusions.
The synthetic filters exercise eligibility and projection, while tenant
policies, ingestion memory retention and first-pass performance on
OfficeQA require a separate server run.

#### Four-bit scoring and filter selectivity

The study controls below run in the test binary. Keep the 768-dimensional
cosine index, effort 0.50 and k of 100 fixed. From the Zig directory,
set `probe` and `binary` as above. Give each output a fresh path.

Two independent, off-by-default server switches let a matched reader
study reuse one published tree. They require no wider codes or rebuild.

* `ANTFLY_EXPERIMENT_ADAPTIVE_RERANK=1` enables the adaptive batch
  order for external four-bit cosine boundary reranking. Exhaustive
  and distance-threshold requests keep their existing behavior.
  Statistical bounds can change which candidates reach exact scoring.
  Compare recall and ordered agreement separately.
* `ANTFLY_EXPERIMENT_SMALL_FILTER_EXACT=1` lets the planner try an
  exact scan for a small positive native filter on external four-bit
  cosine indexes. Cap the probe at 512 candidates, six times the
  requested result count, the ordinary exact work limit and 2 MiB
  of float32 payload. Existing exact observations within a factor
  of two take precedence. The conservative I/O guard can still veto
  a probe. Check `route_reason` for `exact_small_filter_probe` and
  count eligible requests before attributing a latency difference.

Run `antfly-hbc-routing-test` for the cost guards and the embedded
external-vector regression. It checks automatic dispatch and exact
filtered results after reopening. Measure the control, each switch
alone and both together, then repeat in reverse order. Keep timing
separate from profiling and verify the immutable posting inventory
and tenant-scoped results for every arm.

```sh
pressure_study() {
    study_name="$1"
    shift
    python3 "$probe" "$binary" "zig-out/$study_name.json" --study "$study_name" \
      --schedule controlled --rows 65536 --queries 20 --route hbc \
      --limit-mib 896 --rate 300 "$@"
}
pressure_study baseline
pressure_study adaptive --control zig-out/baseline.json
pressure_study guarded --control zig-out/baseline.json
pressure_study tight75 --control zig-out/baseline.json
pressure_study tight50 --control zig-out/baseline.json
pressure_study certified --control zig-out/baseline.json
python3 "$probe" "$binary" zig-out/routing.json --study routing \
  --schedule controlled --rows 65536 --queries 20 --route hbc \
  --limit-mib 896 --rate 3000
```

* Adaptive reranking visits candidates by increasing lower distance
  bound. It gathers a page of potential witnesses first, then uses
  smaller batches to check the remaining tail. Each physical batch is
  sorted by vector ID and obeys the existing count and byte caps.
  The guarded variant widens the remaining statistical intervals by
  2.5 times for priority and early stopping only. Initial candidate
  selection and deterministic projection intervals are unchanged.
  The wider statistical interval still offers no exact guarantee.
* The two width experiments multiply only extended four-bit bounds by
  0.75 and 0.50. These intervals are statistical. Changing the order
  of early stops can change results even without shrinking an interval.
  The `checked` and `outside` counts cover candidates actually completed
  from source. They cannot measure lost neighbors among skipped rows.
  Check the independent exhaustive recall and ordered result digest.
* The certified arm requests eight subgroups per posting. Global
  certification requires an unfiltered search, so measure it separately
  on eight broad probes after all four filtered passes. Count scored
  leaves, resolutions, stops and skipped vectors. Compare the broad
  ordered digest and count four-bit refinements in both arms. No
  subgroup activity means the path was bypassed. The global range
  scorer uses the same extended-code refinement as ordinary leaf scans.
  Pruning requires geometric bounds on both sides of the comparison.
  For requests above 256 hits, insufficient distinct IDs or missing
  proof, the experimental path scans the affected ranges. With float32
  source blocks and no retained projection plane, the builder can train
  from up to 8 MiB of temporary source bytes per leaf. It uses the
  ordinary verified batch reader and retains the subgroup metadata only.
  Training can also consume float32 rows from the pinned source WAL
  when the reference map covers the exact posting sequence and resolves
  into that same snapshot. It cannot persist WAL references. The focused
  subgroup suite checks that broad searches actually score grouped
  leaves both after ingestion and after reopening. Successful coverage
  alone does not imply a single row was safe to skip.
  Inspect the broad probe's coverage for plans, grouped leaves, missing
  groups and row snapshots before interpreting a zero skip count.
* Routing uses a separate text fixture with nested eligibility sets.
  After the four standard passes it measures four queries at each of
  seven populations from 256 to 16,384. Automatic decisions run before
  any forced exact observations. Alternate the forced scorer order and
  reverse the population order on alternate queries. Report total time,
  device reads, exact decisions and overlap with the filtered exact
  scorer per population. These are mixed-cache diagnostics on a shared
  tree. Four observations do not establish a p95 or a universal cutoff.

The driver saves the receipt before rejecting changed rankings,
insufficient pressure, missing certification evidence or skipped arrivals.
Keep rejected receipts separate from passing storage comparisons.

Run the native lifecycle checks and the smaller model without Docker from
the same Zig directory.

```sh
python3 tools/run_bounded_zig_build.py -- build antfly-hbc-subgroup-test
zig test -OReleaseFast --dep codec -Mroot=lib/vectorindex/four_bit_pruning.zig \
  --dep antfly_tile -Mcodec=lib/vector/src/rabitq_ex.zig \
  -Mantfly_tile=lib/tile/src/mod.zig --test-filter 'four-bit threshold'
```

The model encodes 4,096 generated rows in sixteen fixed leaves with
four, eight or sixteen groups per leaf. It compares a diffuse population
and eight well-separated populations, with all rows or every tenth row
eligible. It scores the estimated first 100 rows exactly to get a common
threshold, then counts which remaining rows each rule could skip. The
three statistical widths are reported in order 1.0, 0.75, 0.50. Lost
neighbors count excluded members of the exhaustive top 100. Angular
and group checks validate lower bounds against every source distance.
The angular calculation uses an empirical rounding margin. Empty group
counts include ineligible rows only. The encoded group metadata size
excludes the enclosing directory. These counts represent opportunities
before storage alignment, cache effects and traversal costs.

#### Exact rerank experiments

Keep construction, route and storage comparisons separate. A 65,536-row
live control at 768 MiB previously switched from HBC to scanning 6,554
eligible rows after a cold query. Compare automatic routing alone with
`--io-aware` on a fresh load. This uses the measured external cost per
miss as a floor for an unobserved broad scan. A comparable exact scan
keeps its own observation. This experiment can change recall. The driver
rejects combining it with a pinned scorer or the older guard.

For storage comparisons use a single controlled baseline per binary.
Keep `--rows`, `--queries`, resource caps and scheduling identical.
For example, after the controlled run above, run each arm separately.

```sh
for arm in EXACT_LOCALITY EXACT_CACHE COORDINATE_EXACT FLOAT16 ALIGN_EXACT_ARENA
do
  python3 "$probe" "$binary" "zig-out/controlled-$arm.json" \
    --schedule controlled --rows 65536 --route hbc --limit-mib 896 \
    --control zig-out/controlled.json --enable "$arm"
done
```

* `EXACT_LOCALITY` orders resolved float32 reads by file and offset and
  restores their original scoring positions. Check for backward jumps
  before ordering and their removal after ordering.
* `EXACT_CACHE` uses the bounded, reclaimable second-touch payload cache.
  Check hits on the **first** pass. A warm-only hit is insufficient.
* `COORDINATE_EXACT` shares a fixed hint table across cold serving reads
  using file identity, page and an eight-millisecond bucket. It can
  suppress a redundant hint. It cannot satisfy a read or authorize a hit.
  Sequential callers can miss this opportunity entirely. Use the eight
  caller test in `exact_io.zig` to exercise concurrent hint admission.
  For a database comparison use `--callers 8 --queries 32` on both
  the baseline and the treatment. Each quarter contains complete waves.
  The driver records individual latencies and wave completion separately.
  Concurrent callers start together, so the wave is a stress test and
  does not reproduce the scheduled arrivals of the paper benchmark.
* `FLOAT16` builds the existing bounded projection with exact residuals.
  Run it alone. Require both projection and completion reads, and the
  same ordered IDs and scores. Charge it for changed build and write costs.
* `ALIGN_EXACT_ARENA` adds up to 4,095 bytes once per streaming flush
  with at least 256 KiB of float32 payloads. Keys and payloads retain
  their respective order. The existing directory stores the adjusted
  absolute offsets. On a 4 KiB host compare page touches per uncached
  block request and inspect actual device traffic independently. A lower
  page count alone does not establish a latency or throughput win.

Every arm enables identical read profiling. `locality` counts requested
payloads after cache hits, including overlapping file pages and their
union in windows of at most 256 requests. These counts exclude WAL rows
and never imply a device access. Use the cgroup totals to measure disk
traffic. `hints` counts candidate hints before contiguous merging.
`hints_avoided` counts suppressed hints, including cache-resident bytes.
A missing activation signal fails the comparison even if p95 falls.
Compare per-phase reads, transferred bytes, first query and tails alongside
the time through convergence, load writes and skipped serving arrivals.
Keep ordinary live replay as a separate scheduling and convergence check.

Repeat `--enable` to combine treatments. The driver checks the control
before starting a treatment and requires the same executable, image,
device, schedule, load size, query count, memory and IOPS limits. Pressure
may fall in a treatment. Every within-tree comparison checks identical
ordered IDs and scores. Controlled treatments must also match the control
digest and recall. Review order and recall separately across fresh live
builds, since replay timing can change geometry. Require zero missed
arrivals and repeat the comparison in both orders before promotion.

### Memory pressure through ingestion and serving

Run `passage_memory_crossover.py` on an idle Linux Docker VM with cgroup v2,
four CPUs available and the Python Alpine image already installed. Use the
device backing Docker's local volumes. Its device path and major/minor number
must agree. The runner checks the actual read cap and memory limit inside
each container. Run one case at a time. Reuse the same binary and reverse
the case order on the second pass.

```sh
cd zig
zig build install-memory-cycle-bench -Dtarget=aarch64-linux-musl -Doptimize=fast -Dstrip=true
binary=zig-out/bin/memory-cycle-bench
digest=$(shasum -a 256 "$binary" | cut -d ' ' -f 1)
for arm in ordinary slabs; do
  python3 ../scripts/bench/passage_memory_crossover.py "$binary" "$digest" \
    "zig-out/$arm.json" --allocator "$arm" --device /dev/vdb --device-id 253:16 \
    --rate 300 --limit-mib 512 --quiet-ms 12000
done
```

Each invocation builds the same synthetic four-bit, 128-dimensional text
and vector dataset on a new direct volume, then removes its container and
volume. The default 65,536 rows and 128 filtered probes use a fixed seed and
replay boundary. The fixture checks ordered identities and scores across
indexing, post-idle, immediate repeat, embedded reopen and warm passes.
On follow-up runs, pass `--reference zig-out/ordinary.json` to require the
same rows, seed, query count, ordered ID digest and exhaustive recall.
An embedded reopen preserves the process allocator and the OS file cache.

* Use `--cache-mib` to vary the LSM cache ceiling on both opens. The
  default is 16. Verify observed occupancy before attributing an effect.
* `--ingest-guard` enables `ANTFLY_EXPERIMENT_INGEST_CACHE_GUARD`. After
  the cache reaches half its effective capacity, a first data-block miss
  from an ingestion, replay or checkpoint worker gets a transient handle.
  A second visit can admit the block. This policy leaves metadata and
  ordinary query admission alone. The driver requires a first-use bypass
  by the indexed pass. Compare under identical cache limits.
* `--drain-scratch` enables `ANTFLY_EXPERIMENT_DRAIN_IDLE_SCRATCH` and
  re-arms the post-ingest pass when dense replay catches up. The idle
  reclaimer targets 2 MiB of retained search scratch across the manager
  or a lower soft limit. It cannot withdraw an active lease. Check
  `idle_workspace` before claiming an effect on a small fixture.
* `--allocator storage` enables `ANTFLY_EXPERIMENT_STORAGE_SLABS` on
  64-bit Linux. It extends the construction policy to LSM reads and
  source-vector allocations. Each owner reserves 2 GiB of address space.
  Empty slabs beyond the per-class spare release physical pages. Ordinary
  query scratch, large objects and pool overflow use the original allocator.
  Compare pool peaks and capacity misses with `--allocator construction`.
  The experiments leave shipping settings unchanged.
* `--owners` records requested bytes by allocation origin and size class
  in `sizes_by_owner`. Each row sums to the corresponding origin total
  and each column to the size-class total. Measure timings separately
  because this census adds synchronization and its own memory overhead.
* `--release` asks the nonblocking production reclaimer to drop unpinned
  LSM entries once, after consolidation and before the quiet interval.
  Its duration and actual release are reported separately. The immediate
  repeat after post-idle search makes no second intervention.
* `--transient` forces the adaptive cache admission policy to its highest
  level during loading and restores the previous level once searchable.
  This tests admission independently of the pressure detector.
* `--allocator slabs` uses the storage-owner slab implementation for small
  requests. The `medium` and `large` controls page-back only requests above
  32 KiB through 1 MiB and above 1 MiB respectively.
* `--allocator construction` routes allocations up to 32 KiB during
  ingestion, replay and checkpoint work to slabs in a bounded 512 MiB
  virtual address range per owner. Queries and overflow use the original
  allocator. The range identifies the owner even when a different worker
  frees the allocation. The receipt requires a nonzero slab peak and
  records how often the pool ran out of space. Committed slab capacity
  and physical residency are separate measurements.
* Add `--defer-rewrite` to `--grouped --compact --retain` for the five
  storage switches used by the linked paper I/O fixture. The switch lets
  eligible, optional full posting rewrites wait briefly for readers.
  A configured switch alone does not show that a rewrite was deferred.
* `--grouped`, `--compact`, `--retain` and `--scratch` independently control
  grouped LSM reads, compact vector metadata reads, retention of clean
  posting and table pages, and LSM merge scratch.
* Use `--owners` separately with extra memory. The allocation ledger
  attributes requested bytes to the scope that created each allocation,
  even after a move to a different worker. A phase snapshot locks the ledger
  and checks its totals. The ordinary sample and ledger are consecutive
  observations, so concurrent allocations may change between them. The raw
  site log stays local. This diagnostic changes timing and memory use.

Read `intervals` for device deltas and `maintenance` for per-thread counters.
They overlap. Spans that cross a phase boundary have their own groups.
The external sampler reads cumulative cgroup gauges after phase markers.
Use the final `closed` sample in `groups` for I/O charged from container
startup through fixture close, including ingestion and compaction. This
excludes any later writeback or volume removal. The initial sample may
precede the first charge. Later samples must have monotone I/O counters.
Memory charged to a budget, live requested bytes, cgroup file bytes and
anonymous RSS measure different quantities. Never add these values. A
zero live count after close confirms that all tracked allocations were freed.
The process may still retain allocator pages.

### Measuring interference from a background merge

`ANTFLY_EXPERIMENT_LSM_MERGE_PACING=1` checks foreground demand at
the first optional merge input read and before each new batch of up to
128 KiB or eight input requests across its streams. An oversized scalar
block takes a batch of its own. A joined read is charged once. The check
can delay each batch by up to 50 ms. Cancellation checks continue at row
boundaries. Required merges retain their original policy. The control
checks for foreground demand every 256 consumed entries.

In a Linux cgroup with a known device limit, use the same stripped
`ordinal-lookup-bench` for all arms. Set `ANTFLY_BENCH_DENSE_IO_DEVICE`
to the actual device number from the cgroup. Run each arm in its own
writable directory, then reverse their order.

```sh
export ANTFLY_BENCH_DENSE_IO_DEVICE=253:16 ANTFLY_BENCH_MERGE_IO=1
for arm in solo rows paced paced rows solo; do
    ANTFLY_BENCH_MERGE_SOLO=$([ "$arm" = solo ] && echo 1 || echo 0) \
    ANTFLY_EXPERIMENT_LSM_MERGE_PACING=$([ "$arm" = paced ] && echo 1 || echo 0) \
      ./zig-out/bin/ordinal-lookup-bench --test-filter 'persisted merge interference'
done
```

Each arm verifies eviction on its own temporary files and checks 512
cold random mapped reads with a deterministic order by default. Increase
`ANTFLY_BENCH_MERGE_PROBES` to a power of two through 32,768 to span
several device scheduling periods at higher IOPS. Both merge arms use
grouped reads and consolidate two runs of 2,048 overlapping keys. All
arms check the newest value for each key and reread the probe pages after
the worker finishes. Foreground I/O covers both threads over the probe
interval and overlaps total I/O. The repeat counters are separate.
The fixture measures storage contention and reference correctness.
It does not measure HBC ranking, end-to-end search or large-cache eviction.

### Forward merge reads

The opt-in `ANTFLY_EXPERIMENT_LSM_MERGE_READS=1` experiment groups
consecutive physical blocks of each immutable merge input. It borrows
up to 128 KiB per stream and 1 MiB per merge from the LSM builder budget.
The planner skips single-block inputs without successors and sizes scratch
from the physical block lengths. If a fair share cannot hold a pair, fewer
streams receive buffers. Admission stays within soft limits without evicting
serving pages. A declined allocation, a gap or a single oversized block
falls back to the existing scalar reader. The
cursor still verifies each block before decoding it. Point reads and
resumable GC keep their existing admission boundaries.

Run the same executable with the switch off, on, on and off. The
`collect` and `merge_reads` cases explicitly set it in their child
processes. Use a dedicated cgroup and the device backing the test files.

```sh
ANTFLY_BENCH_DENSE_IO_DEVICE=253:16 ANTFLY_BENCH_MAINTENANCE_IO=1 \
  python3 ../scripts/bench/passage_memory_cycles.py zig-out/bin/memory-cycle-bench \
  --cases collect merge_reads merge_reads collect --cycles 1 --rows 65536 \
  --filtered --transition-queries 128 --idle-ms 15000 --cycle-truth --check-order
```

For a comparison with the same grouped reader and scratch settings, use
`--cases merge_reads merge_paced merge_paced merge_reads`. In
`passage_memory_crossover.py`, the independent flags are `--pace-merges`,
`--ordinal-scope`, `--ordinal-compaction` and `--trace-ordinals`. Use traces
for attribution and repeat without tracing for latency.

The controlled fixture holds the initial replay boundary fixed. Run
another comparison without `--cycle-truth` to check schedule sensitivity.
Require matching held-out orders before comparing storage costs. Compare
consolidation and quiet I/O together as well as separately. Some LSM work
can continue after the explicit collection step returns. Check for work
that spans the post-idle query pass before drawing conclusions.

To check whether rereading new sorted tables explains the post-idle
latency, rerun the control with `ANTFLY_BENCH_RETAIN_SST_PAGES=1`.
This test-binary-only setting keeps sequential writeback but omits
eviction of clean pages for streamed SST output. It does not pin pages.
Keep this separate from `ANTFLY_EXPERIMENT_VECTOR_WRITE_CACHE=all`, which
changes the vector writer. Check process and device bytes, page faults,
write volume and latency for each phase before attributing a gain.

### Cold posting reads and bounded output retention

These Linux experiments leave HBC geometry, quantization and scoring unchanged.
The fixture keeps grouped LSM merge reads and compact vector metadata reads on,
and merge scratch off. It clears the unconditional table-retention and
directory-priming controls in the child. Each case runs in a fresh process.

| Case | Additional settings |
| --- | --- |
| `posting_control` | No additional treatment |
| `posting_selected` | `ANTFLY_EXPERIMENT_SELECTED_POSTING_READS=1` |
| `posting_adaptive` | `ANTFLY_EXPERIMENT_ADAPTIVE_POSTING_READS=1` |
| `posting_keep` | `ANTFLY_EXPERIMENT_RETAIN_POSTING_PAGES=1` |
| `table_keep` | `ANTFLY_EXPERIMENT_RETAIN_TABLE_PAGES=1` |
| `directory_keep` | `ANTFLY_EXPERIMENT_RETAIN_VECTOR_DIRECTORY=1` |
| `keep_with_directory` | `keep_both` plus `ANTFLY_EXPERIMENT_RETAIN_VECTOR_DIRECTORY=1` |
| `leveled_keep` | Posting and vector directory retention with `ANTFLY_EXPERIMENT_RETAIN_LEVELED_PAGES=1` only for nonzero table levels |
| `keep_with_reserve` | `keep_with_directory` plus `ANTFLY_EXPERIMENT_RETAIN_LEVELED_PAGES=1` |
| `keep_both` | Posting and table retention |
| `posting_combined` | Posting and table retention plus adaptive reads |

For example, run the mirrored comparison on a dedicated Linux filesystem
and cgroup. Set the device number to the backing volume's major and minor.

```sh
ANTFLY_BENCH_DENSE_IO_DEVICE=253:16 \
  python3 ../scripts/bench/passage_memory_cycles.py zig-out/bin/memory-cycle-bench \
  --cases posting_control posting_selected posting_adaptive posting_keep table_keep keep_both posting_combined \
          posting_combined keep_both table_keep posting_keep posting_adaptive posting_selected posting_control \
  --cycles 1 --rows 65536 --filtered --transition-queries 128 --idle-ms 15000 --cycle-truth --check-order
```

When traversal selects one posting at a time, the selected mode issues a
positional read of at most 256 KiB for a cold leaf without a projection plane.
The adaptive mode does this only after the same request has selected another
posting in the same aligned group of 32. Four tagged counters bound each
request's history. For a flat frontier, adaptive mode caps sparse extents at
256 KiB and allows up to 1 MiB at 1/8 density or above. Neither path reads
across gaps in the selection. The original mapped entry remains authoritative
for checksum validation and scoring.

The retention settings exempt recently written clean pages from discard.
Tables and postings each have a process-wide 16 MiB burst allowance
that refills at 2 MiB/s. The vector directory shares the posting allowance.
The directory writer may retain a page-aligned suffix using the remaining
credit after the quantized output. The suffix contains the directory root
and nearby lookup blocks. The writer never fetches discarded data. The
crossover driver exposes directory retention separately with
`--retain-directory`. The writer skips admission under measured memory
pressure, respects existing file limits and only considers bytes still in
its last writeback window. The kernel can evict these pages at any time.

The leveled table experiment (`--retain-leveled` in the crossover driver)
reserves a separate process-wide 16 MiB burst at 2 MiB/s for levels 1 and
higher. Level 0 flushes cannot consume it. With both table switches on,
leveled output spends general credit first and takes whole pages of the
remaining suffix from the reserve. The two budgets together allow a
32 MiB burst at 4 MiB/s across tables, capped at 16 MiB per file.
Compare `keep_with_directory` against `leveled_keep` at the same total
table budget and `keep_with_reserve` at the higher budget. Reverse order
and repeat. Leave `ANTFLY_BENCH_RETAIN_SST_PAGES` unset in these arms.

In `posting_activity`, compare `l0_output_bytes` and `leveled_output_bytes`
with the corresponding `*_advised_bytes`. These counters include streamed
table attempts before publication. Page rounding can make advice larger
than the logical output. The admission counters describe the same advice
by writer path, so avoid adding the two sets of counts.

Check `transition.table_output` before interpreting a speedup. It groups
attempts by level zero and higher levels on each side of the
`memory_progress` log marker. A merge can move ahead of the first search
in one run and follow it in another. Compare time through searchable
convergence as well as the later I/O intervals. These markers describe
write attempts and do not prove publication time or reader visibility.

Compare `posting_activity` against the device counters. Zero calls indicate
that the corresponding read treatment was inactive. Count consolidation,
quiet time and the following search together to catch I/O shifted to earlier
phases. Check the first request, p95, p99, warm pass, bytes, memory and exact
order separately. The measured I/O includes concurrent work on the device.

### Attributing device reads in the embedded fixture

Use `--catchup-io` with `--transition-queries` in `passage_memory_cycles.py`
or set `ANTFLY_BENCH_CATCHUP_IO=1` in the fixture. This adds three intervals
before the first search. `update` covers writes, `ack_sample` measures the
benchmark's own statistics probe, and `full_index` measures the remaining
wait for indexing. On Linux, `catchup_stages` reports stages lasting at
least 50 ms with thread CPU and block I/O. A stage that spans a boundary
appears once under `crossing`. Client waits overlap worker activity.
The `dense_vector.apply` stage includes collection and multiple calls to
apply a batch. The `dense_batch` timers subdivide each call. The
`bookkeeping` timers measure mapping and coverage operations inside those
calls. Use interval device counters for totals. Adding the nested stage
counters would double count work, and short stages are omitted.

Use a dedicated Linux guest and a fresh disposable Docker volume. The
sampler needs access to tracefs and the volume's backing filesystem.
Run `passage_cycle_reads.py capture VOLUME --seconds 60` inside the guest
during ingestion, before the first measured search. Supply a 64-character
anonymous volume ID and save stdout to a local file. Let Docker remove the
volume when the process exits. The collector stops when the volume
disappears or the time limit expires. It uses its own tracing instance and
does not flush the filesystem or change the global trace settings.

For the 66,560-row reproduction, set the following in the container
running `memory-cycle-bench --require-no-skips`. Pin four CPUs, set the
read limit on the volume's device to 300 IOPS, and replace the device
number with the one reported by the guest. Keep the same binary and query
order across arms.

```sh
export ANTFLY_BENCH_MEMORY_ROWS=66560 ANTFLY_BENCH_MEMORY_CYCLES=1
export ANTFLY_BENCH_MEMORY_TRANSITION_QUERIES=96 ANTFLY_BENCH_MEMORY_IDLE_MS=2000
export ANTFLY_BENCH_MEMORY_FILTERED=1 ANTFLY_BENCH_MEMORY_INTERLEAVED=1
export ANTFLY_BENCH_MEMORY_TRUTH=1 ANTFLY_BENCH_MEMORY_CHECK_ORDER=1
export ANTFLY_BENCH_DENSE_IO_DEVICE=253:16 ANTFLY_BENCH_ORDINAL_IO=1
export ANTFLY_BENCH_MAINTENANCE_IO=1 ANTFLY_EXPERIMENT_ORDINAL_COMPACTION=1
export ANTFLY_EXPERIMENT_LSM_MERGE_READS=1 ANTFLY_EXPERIMENT_COMPACT_METADATA_READS=1
export ANTFLY_EXPERIMENT_RETAIN_POSTING_PAGES=1 ANTFLY_EXPERIMENT_RETAIN_TABLE_PAGES=1
export ANTFLY_EXPERIMENT_DEFER_SERVING_REWRITE=1
export ANTFLY_BENCH_MEMORY_SYNC=1 ANTFLY_BENCH_MEMORY_COLLECT=1
export ANTFLY_EXPERIMENT_POST_INGEST_RECLAIM=1
```

Compare `ANTFLY_EXPERIMENT_RETAIN_VECTOR_DIRECTORY=0` and `1`, then
reverse the arm order. To isolate the leveled table reserve, hold directory
retention on and compare `ANTFLY_EXPERIMENT_RETAIN_LEVELED_PAGES=0` and
`1` with both values of `ANTFLY_EXPERIMENT_RETAIN_TABLE_PAGES`. Keep
explicit sync and collection enabled for the comparison.

For the coverage marker comparison start with 133,120 rows, then repeat
at 204,800 if the point control does not reproduce a slow marker probe.
Keep a separate ordered reference for each size. Apply these overrides
to the container settings above for the larger reproduction.

```sh
export ANTFLY_BENCH_MEMORY_ROWS=204800 ANTFLY_BENCH_CATCHUP_IO=1
export ANTFLY_EXPERIMENT_CAPTURE_STAGES=1 ANTFLY_BENCH_HBC_WRITE_PROFILE=1
export ANTFLY_EXPERIMENT_RETAIN_VECTOR_DIRECTORY=1 ANTFLY_EXPERIMENT_RETAIN_LEVELED_PAGES=1
export ANTFLY_EXPERIMENT_LSM_MERGE_PACING=0 ANTFLY_EXPERIMENT_ORDINAL_SCOPE=0
```

Set `ANTFLY_EXPERIMENT_COVERAGE_BATCH_READS` to `0` for point lookups
and `1` for batches. Reverse the order for the second pair. Use the
same binary and a fresh database each time. The Python case
pairs are `keep_with_directory` and `keep_with_directory_batched`, and
`keep_with_reserve` and `keep_with_reserve_batched`. The experimental
path sorts at most 512 unique keys per probe and applies coverage
transitions in their original order. Compare `bookkeeping.markers` CPU
time, the full-index barrier, and the number of table flushes. Run
without file tracing first. Compare full `dense_vector.apply` CPU time
even if the individual marker spans fall below the logging threshold.
Table flush count alone does not identify a slow control. The sampler
labels early catch-up intervals it could not cover as
`capture_started_late`. Their cgroup counters remain in the fixture log.

#### Replay identical acknowledged bytes

Use the process fixture to isolate storage lookup work from differences in
flush order between independent ingestions. Run in a dedicated writable
directory with Python 3.11 or newer and the Linux memory-cycle binary.
The runner creates its own synthetic database, waits for the first 64
rows to be searchable, holds dense catch-up and acknowledges the remaining
writes at write durability. The seed process intentionally exits with code
86 before clean shutdown. Each child recovers a separate writable copy.
The runner verifies all relative names and file contents by SHA-256 before
opening each copy and rechecks the seed after each run. The optional
`--cold` hint applies only to the copy. It cannot guarantee eviction.

```sh
export ANTFLY_EXPERIMENT_RETAIN_VECTOR_DIRECTORY=1
export ANTFLY_EXPERIMENT_RETAIN_POSTING_PAGES=1
export ANTFLY_EXPERIMENT_RETAIN_TABLE_PAGES=0
python3 passage_frozen_replay.py ./memory-cycle-bench marker-results --cold
python3 passage_frozen_replay.py ./memory-cycle-bench cache-results --cold \
  --arms batch reserve combined leveled
```

The first command uses point, batch, batch, point order. The second
keeps batched coverage probes throughout. The reserve arm sets
`ANTFLY_EXPERIMENT_RESERVE_VECTOR_DIRECTORY=1` so earlier quantized
postings can spend at most half the 16 MiB shared output burst. The
leveled arm enables only the additional leveled-table credit. Combined
enables both. These are advisory policies for clean output pages.

Compare `replay_us` from before open through the full-index barrier.
It includes `open_us`. The fixture records neither foreground ingestion
throughput nor HTTP readiness during that interval. Each run checks
the same ordered search digest across five phases and against the first
copy. It checks exact coverage after recovery and reopen, then updates
513 documents, deletes four, and reinserts them outside the timed phases.
Only use results with a final `complete.json`. Compare copies within
one invocation. Independent seeds may differ in layout and geometry.

In one 204,800-row Linux crossover at 300 read IOPS, point recovery took
119.76 and 116.59 s. Batching took 82.04 and 82.09 s. Spans above the
logging threshold charged 34.65–38.38 CPU seconds to marker lookups
with points and 0.53–0.59 s with batches. All four recovered the same
rankings and 82.08% synthetic recall at ten. Recovery read roughly
1.22 GB in every arm. First-pass p95 ranged from 111 to 198 ms, so
this comparison supports a recovery CPU improvement only.

On a separate frozen image of the same size, reserving half the output
burst for the directory cut first-pass device reads from 1,007 to 539.
Directory reads went from 768 to zero while quantized posting reads
rose from 235 to 534. First-pass p95 fell from 110 to 26 ms but bytes
read rose from 13.39 to 16.24 MB. Leveled-table retention alone did
not reproduce this improvement. Keep byte counts beside operation counts.

For live ingestion use the memory-cycle runner and compare
`keep_vector_pair_batched` and `keep_vector_pair_reserved_directory`.
Add `leveled_keep_reserved_directory` or
`keep_with_reserve_reserved_directory` to test table retention. Use
interleaved filters and compare `ordinal_work` for the same 96 queries.
The timing fields are accumulated across a pass. Constraint time
includes ordinal resolution, document and key work. Request time
includes child stages. Do not add nested timings.

In seven live Linux arm64 musl trials at 300 read IOPS, two controls
had first-pass p95 of 212–214 ms. Five experimental runs with grouped
merge reads, compact metadata, batched probes, posting retention and
directory reservation (varying table retention) had 27–38 ms. All
matched the ordered digest and 86.56% synthetic recall at ten. Warm
p95 ranged from 5.3 to 12.9 ms despite zero warm device reads. These
are diagnostic runs with profiling enabled. They do not isolate each
flag or establish a steady-state win.

#### Compare glibc startup policies

The embedded test binary bypasses the CLI. The optional policy setting
applies the executable's allocator setup before opening the fixture.
Each entry starts a fresh process, since turning tuning off cannot undo
an earlier call to `mallopt`. The default fixture leaves libc untouched.
An explicit policy requires a GNU/Linux build. An inherited glibc mmap
or trim threshold invalidates the comparison and fails the run.

```sh
(cd zig && zig build install-memory-cycle-bench -Dtarget=aarch64-linux-gnu.2.36 \
  -Doptimize=fast -Dstrip=true)
ANTFLY_EXPERIMENT_DEFER_SERVING_REWRITE=1 ANTFLY_EXPERIMENT_ORDINAL_COMPACTION=1 \
  python3 scripts/bench/passage_memory_cycles.py zig/zig-out/bin/memory-cycle-bench \
  --cases keep_vector_pair_reserved_directory --rows 204800 --cycles 1 \
  --idle-ms 2000 --transition-queries 96 --filtered --interleaved \
  --check-order --cycle-truth --glibc-policy off startup startup off
```

Use the appropriate CPU target for the test host. Compare anonymous
residency with allocator usage and reservation at the same phase. The
three quantities overlap. Missing allocator totals mean that the runtime
cannot report them. A null sample must never be treated as zero.
The primary counters cover the whole backend during the pass. Request
arena capacity sums the individual query capacities. Neither measure
represents resident memory. Compare the warm pass with the first and
post-idle passes, including minor page faults even when reads are zero.
The fixture uses a 16 MiB LSM cache by default. Repeat with
`--cache-mib 64` to test whether that limit drives repeated block loads.
This setting applies to both the initial open and the in-process reopen.

In a Linux arm64 diagnostic with glibc 2.41, four cores, 8 GiB and 300 read
IOPS, the 204,800-row runs with the directory reservation and 16 MiB cache
gave the following results. Each pair shows individual runs in execution
order within the policy. These observations use stage tracing and fresh
ingestion. They do not fix flush boundaries.

| Policy | Indexed anonymous MiB | Closed anonymous MiB | Searchable seconds | First p95 ms | Warm p95 ms |
| --- | --- | --- | --- | --- | --- |
| Off | 1,107 / 1,101 | 351 / 509 | 44.17 / 60.71 | 26.7 / 28.3 | 5.2 / 11.2 |
| Startup | 981 / 968 | 347 / 323 | 44.50 / 46.76 | 34.5 / 31.3 | 6.0 / 11.5 |

All four closed with zero tracked live database allocations. The slow
warm pass in each pair had no hits in the primary shared block cache.
With the cache raised to 64 MiB and startup tuning on, both storage
controls and both directory-reservation runs had zero warm block loads.
All four had warm p95 between 4.7 and 5.8 ms. The first pass after idle
still cost 91–96 ms p95 in the reservation runs, with 789–886 device reads
after 49–89 MB of leveled output. Compare this phase separately before
promoting a storage policy. Every arm preserved the original ordered
digest and 86.56% synthetic recall at ten. These results do not describe
the static musl server or a full-corpus run.

For a diagnostic that omits explicit sync, collection
and reclamation, set the final three switches above to zero in both arms.
Preserve normal sync in qualification. Check the sum of reads across
indexed, consolidation, quiet, post-idle and repeat phases to detect
work moving between intervals. Verify the first ordered digest against
the control in addition to checking all five passes within each run.

For stable table extents, `table_reads_by_mtime` counts requests by the
interval in which the file was last modified. Older captures omit this
breakdown. The sampler reports `before_intervals` for earlier writes,
`gap` between intervals and `uncertain` if the timestamp follows the
read. Filesystem timestamps are approximate, especially at boundaries.
They identify recently written files without establishing the moment
of publication or which thread issued a read.

```sh
python3 passage_cycle_reads.py summary capture.json fixture.log
```

Only reads wholly within one unchanged physical extent in snapshots on
both sides of issue are attributed. The collector retains at most 64 small
posting file handles and parses their directory checksums after sampling.
A request spanning posting families is mixed. Missing ownership remains
unclassified. The collector emits no paths, sector addresses or document
identifiers. Keep event timing files inside the guest and export only
aggregates. Compare issue counts and bytes against the cgroup in each
phase. Nonzero deltas can reflect unrelated activity, request merging
or timing near a boundary. Treat those windows as approximate. Compare
identical arms without tracing before making a production decision.

### Optional full rewrites while serving

`ANTFLY_EXPERIMENT_DEFER_SERVING_REWRITE=1` lets a full rewrite for
scan acceleration or idle WAL cleanup wait for a two-second gap in
foreground reads. The candidate must have a healthy searchable base and
a full chain of deltas. Waiting can retain more WAL and raise the cost
of reads and restart. The first deferral sets a five-minute backstop
for the WAL generation. Further probes cannot move it. Publication
still uses the normal worker and WAL coverage checks.

Required checkpoints bypass the policy. Test with the option disabled
and enabled using `install-checkpoint-layout-bench`, filtering for
`checkpoint patch window waits for a real query gap` and
`native posting initial acceleration is distinct`. The latter exercises
the builder with a simulated full chain and checks that deferral leaves
the current WAL open. Compare otherwise identical ingestion runs and
count the actual deferral log events. A run that never reaches this
condition cannot qualify the scheduling change.

### Page-backed merge scratch and idle attribution

`ANTFLY_EXPERIMENT_LSM_MERGE_SCRATCH=1` independently requests up to
128 KiB per stream, capped at 2 MiB per forward merge, under the shared
checkpoint and LSM compaction limits. Each input keeps its own decoded
block alive through duplicate-key comparisons. A stream resets its space
when moving to another block. Retiring the merge releases the pages.
Denied reservations, oversized blocks and unrecognized allocators use
the original allocation path. This experiment and merge read-ahead are
both off by default.

Compare all four settings in reverse order on the second pass. Set the
device to the major and minor numbers of the volume under test.

```sh
ANTFLY_BENCH_DENSE_IO_DEVICE=253:16 ANTFLY_BENCH_MAINTENANCE_IO=1 \
  python3 ../scripts/bench/passage_memory_cycles.py zig-out/bin/memory-cycle-bench \
  --cases collect merge_scratch merge_both merge_reads merge_reads merge_both merge_scratch collect \
  --cycles 1 --rows 65536 --filtered --transition-queries 128 --idle-ms 15000 \
  --cycle-truth --check-order
```

Compare `merge_scratch` with `collect` and `merge_both` with `merge_reads`.
Check checkpoint scratch admissions, declines and spills (array index 1)
and verify that current scratch is zero at database close. Checkpoints
can share these counters, so isolate other scratch experiments. Compare
post-idle anonymous memory, device reads and search latency together.

On Linux, `lsm` groups for each maintenance interval include a
`by_work` breakdown when available. Each event describes one outer step
and its selected branch, which can include other required work and
publication. Thread bytes and major faults are additive within a group.
Anonymous memory and resource charges are process or manager samples
that may include concurrent work. The report keeps the observed range
of changes within single steps. Missing samples are omitted when a
manager lock is busy. Use uninstrumented repeats for timing decisions.

### Post-idle file residency

Run the diagnostic separately from latency qualification. The helper creates
a temporary database under the current working directory, using an isolated
Linux volume. It samples page residency 80% of the way through the idle
period, then again as the first post-idle pass completes. The samples must
bracket the timed query interval. They can include background activity or
the start of the following pass. The helper reads the posting directory
for classification only after taking both samples.

```sh
ANTFLY_BENCH_DENSE_IO_DEVICE=253:16 ANTFLY_BENCH_MAINTENANCE_IO=1 \
ANTFLY_EXPERIMENT_LSM_MERGE_READS=1 ANTFLY_EXPERIMENT_COMPACT_METADATA_READS=1 \
  python3 ../scripts/bench/passage_cycle_residency.py zig-out/bin/memory-cycle-bench \
  --rows 65536 --queries 128 --idle-ms 15000
```

`file_residency` counts gained and lost pages per file type and posting
record family. It compares only matching device, inode, size and modification
time tuples. Pages of files appearing or disappearing between samples are
reported separately. A page can contain multiple record families and is
then counted once as mixed. Page gains include read-ahead. Use the device
intervals to count physical requests.

Set `ANTFLY_EXPERIMENT_COMPACT_METADATA_READS` to 0 and 1 on the same
binary. This Linux experiment targets compact blocks where the row index
and the metadata checksum input can each be smaller than a single page.
It advises the guaranteed suffix of an accessed block, joining consecutive
requested blocks only across overlapping or adjacent page ranges. It uses
the existing shared advice budget. Unselected blocks and verified checksums
retain their existing handling.

For attribution, run each arm with `ANTFLY_BENCH_RETAIN_SST_PAGES` off and
on. Separately, `ANTFLY_BENCH_PRIME_VECTOR_DIRECTORY=1` primes the full
vector directory at open (up to 32 MiB). Both are test-only controls.
Include publication and reopen costs, ordered results, recall, and first
and tail latencies when interpreting a faster pass.

### Allocation controls

- `primary`, `text`, `dense` and `both` isolate the incremental effects of
  the two indexes over the same primary keys. In a mixed run, `--check-order`
  compares the cases with a dense index. It checks each cycle and any
  held-out queries in the effort or transition sweep.
  Small filters can switch between exact scoring and HBC as the planner
  learns their costs. Filtered order checks, scratch comparisons, fixed
  reads, effort and transition sweeps, cycle truth and paired admission
  use HBC for both self matches and held-out queries. The independent
  ID check for a missed self match still uses exact scoring. A plain
  `--filtered` run keeps automatic routing. Compare `indexed_routes`
  and `resumed_routes` in the summary.
- `sync` also checkpoints the source-vector WAL through database sync.
  `collect` requests full sync and advances deferred collection. Check
  `source_wal`, `payloads`, `obsolete` and `collections` for actual progress.
- Add `--cases both buckets collect buckets_collect` to repeat the two
  comparisons with a private, page-backed Zig debug allocator that unmaps
  empty buckets. `backing_bytes` tracks its outstanding page requests before
  OS rounding. This diagnostic changes allocation costs. Use a separate
  process for every case and avoid inferring production latency from it.
- On Linux targeting glibc 2.33 or newer, add `--cases both purge` to
  compare an explicit allocator purge after each idle sample. The purge
  is a diagnostic and does not run in the server.

The JSON records separate requested live bytes through the database
allocator, resource charges, process allocator usage and reservation,
Linux anonymous RSS or macOS physical footprint, and file-backed text
segments. These measures overlap. Allocations through other allocators
and direct mappings can bypass the counter. A reservation can include
nonresident pages. The source-view counters include owner references.
Retired views have been replaced and still await their last release.
Shared segment catalogs can outlive these views through snapshot clones.
All tracked allocations and references must return to the starting
counts at teardown. A rising series before a checkpoint is insufficient
to establish a leak. Compare samples across multiple checkpoints, check
retained version counts and inspect the effects of collection and purge.

Use `--sites` on the stripped Linux build for a separate live allocation
census at the first, middle and last idle samples. It groups requested
bytes and block counts by the original allocation return address, even
if an allocation grows or moves. Compare address groups within a single
process. The census serializes bookkeeping and uses a separate page-backed
map. Exclude those runs from timing and RSS comparisons.

#### Fixed-index read phases

Use the same database after the last idle/resumed pair. This isolates
allocations made without ingestion or a restart.

```sh
python3 ../scripts/bench/passage_memory_cycles.py zig-out/bin/memory-cycle-bench \
  --cases both --rows 4096 --cycles 2 --idle-ms 0 --read-repeats 408 --check-order
```

`summary.fixed_reads` holds three readings per counter. The first follows
one lexical and one dense request. The second follows 408 repeats of the
same dense request. The third follows 408 pairs of lexical and dense
requests. Each call must reproduce the reference order for its channel.
The dense checks also verify the current document revision and projection.
After sampling, the fixture clears both mapping caches and repeats the
checks on the same tree. This comparison avoids variations in partitioning
across independent asynchronous builds. The synthetic workload repeats one
query per channel. It does not model the distribution of a frozen corpus.

For a separate lexical sample, add `--isolate-lexical`. After the dense
phase the fixture repeats the same lexical request and checks the exact
lexical order on every call. It samples memory before issuing any more
dense searches. The paired phase still follows. Read the boundary names
from `summary.fixed_reads.phases`.

Repeat that run with `--lexical-arena` to allocate the lexical request's
temporary data and results from a fresh page-backed arena per request.
The database, caches, workers and dense searches keep their original
allocators. The arena ends before each sample. Its temporary allocations
are outside the fixture's live-byte counter, so compare retained memory
at phase boundaries. Peak live counts across allocators are incomparable.

```sh
python3 ../scripts/bench/passage_memory_cycles.py zig-out/bin/memory-cycle-bench \
  --cases collect --rows 65536 --cycles 2 --idle-ms 0 --read-repeats 408 \
  --check-order --isolate-lexical
```

#### Memory controls and counters

* Each storage resource manager shares a capacity limit across both dense
  ordinal hash tables and all its indexes. The automatic limit is 1/32 of
  the hard memory budget up to 128 MiB, or 128 MiB without a hard budget.
  Set `ANTFLY_DENSE_ORDINAL_MAP_MIB` to override it (0 disables admission,
  maximum 4096). Growth accounts for both tables during a rehash. A growth
  refusal falls back to storage. The existing ordinal page cache has its
  own budget. Monitor `antfly_dense_ordinal_forward_bytes`,
  `antfly_dense_ordinal_reverse_bytes`, `antfly_dense_ordinal_limit_bytes`
  and `antfly_dense_ordinal_bypasses_total`. The bypass counter counts
  refused growth attempts, including retries for the same key.
* `antfly_dense_hot_posting_bytes` covers retained posting images and
  outstanding reservations in the kernel. `antfly_dense_idle_workspace_bytes`
  counts reusable HBC search buffers currently idle across indexes.
  Workspace bytes already contribute to resource charges. Never sum
  these metrics with process RSS.
* On Linux, `ANTFLY_BENCH_OWNER_ALLOCATIONS=1` instruments allocations
  through the linked storage owner's allocator. Confirm
  `antfly_dense_probe_enabled` is 1. `antfly_dense_probe_live_bytes`
  measures requested bytes outstanding, excluding allocator rounding.
  `antfly_dense_probe_sampled_bytes` counts previously observed virtual
  pages at a stride of 256 pages, up to 4096 slots. The first address in
  a slot retains it. `antfly_dense_probe_idle_resident_bytes` counts
  sampled pages still resident without an overlapping live allocation
  from that owner. Other allocators may reuse addresses. The observations
  are approximate under concurrency and cannot identify leaks or estimate
  total fragmentation. Keep instrumented runs separate from latency gates.
* `ANTFLY_EXPERIMENT_RSS_TRIM=1` lets Linux maintenance sample anonymous
  RSS at most once a second after writes go quiet. Above the manager soft
  limit the worker asks existing read-safe LSM reclaimers for up to 2 MiB
  per tick and at most 1/8 of the cache soft limit per pressure episode.
  It preserves at least 7/8 of that soft limit as its target floor. The
  worker yields under read pressure, writes and latency-sensitive replay.
  A new episode requires RSS to fall to 7/8 of the manager soft limit.
  Disabling post-ingest reclamation also disables this experiment.

##### Fixed query and allocation controls

The stripped aarch64-linux-musl ReleaseFast v0.3.x development fixture
ran in a fresh process for each row below. These are synthetic memory
diagnostics using a tmpfs and a 3 GiB container limit on a four-vCPU
Linux guest. The binary SHA-256 was
`571d8ad8acc76a81e4bcf70eaca087a727da90769b0034c95d7cb2b3da6c6199`.
The subsequent test-only cache clearing check runs after these samples.
Each process updated the same 16,384 rows across four cycles with zero
idle delay and a 1 MiB mapping limit. No page census ran in this table.

```sh
ANTFLY_DENSE_ORDINAL_MAP_MIB=1 python3 ../scripts/bench/passage_memory_cycles.py \
  zig-out/bin/memory-cycle-bench --cases collect --rows 16384 --cycles 4 \
  --idle-ms 0 --check-order --read-repeats 408
```

Use one case per invocation. The order check applies within the same
serving tree. Each repeat count applies to both phases. All memory
columns use MiB. Live bytes cover the fixture's tracked DB allocations.

| Case | Repeats | Live before | Live after | Anonymous before | After dense | After paired | Anonymous after close |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| both | 408 | 267.38 | 267.38 | 594.49 | 594.51 | 594.53 | 535.62 |
| collect | 408 | 61.09 | 61.05 | 351.07 | 360.45 | 370.05 | 340.60 |
| buckets_collect | 408 | 53.20 | 53.20 | 248.97 | 249.60 | 249.65 | 14.91 |
| collect | 2,048 | 61.10 | 61.09 | 322.83 | 355.94 | 355.94 | 326.49 |
| buckets_collect | 2,048 | 53.28 | 53.28 | 252.21 | 252.96 | 253.02 | 18.54 |

All tracked DB allocations returned to zero on close. Forced sync and
source collection substantially changed the live working set. The page-backed
diagnostic retained fewer anonymous pages after teardown in both comparisons,
although its final cache occupancy was also lower (about 10 versus 16 MiB).
The observations constrain the diagnosis to this allocator and workload.
They do not attribute all anonymous memory to fragmentation, establish a
latency improvement, or reproduce the large corpus's search-only growth.

A separate run with 32,768 rows, two cycles, `collect` and 408 repeats
used 586,112 forward and 426,008 reverse bytes at the fixed-query
boundaries. The 1 MiB limit declined 20,284 growth attempts. Ordered
results remained stable within each run. Independent asynchronous builds
with the same settings can differ in top-ten order, so rebuilding is
unsuitable as a cache-only correctness control.

#### Fixed-index retention at 65,536 rows

The 65,536-row fixture command above without `--isolate-lexical` ran in
three new processes with the automatic map limit, two update cycles,
and the same four-CPU guest with a 3 GiB container limit and a tmpfs. The stripped Linux
fixture at `4002bd7aec` had SHA-256
`2340a679204781f128373658eff8962351987c5564936861024959bf1d5bfc75`.
Each process checked its own rankings, including after clearing the
ordinal maps. The two maps held 3,408,280 bytes in every run. Times
include loading, convergence, collection and query checks. Memory is MiB.

| Allocator in execution order | Elapsed s | Anonymous after dense | After paired | After close | Live after paired |
| --- | ---: | ---: | ---: | ---: | ---: |
| collect | 70.42 | 591.64 | 2,390.81 | 2,348.29 | 81.16 |
| buckets_collect | 89.46 | 571.34 | 571.28 | 100.36 | 79.23 |
| collect | 67.91 | 684.15 | 702.64 | 655.66 | 80.97 |

Live bytes returned to zero on close. Paired growth varied from 18 to
1,799 MiB across the two process-allocator runs. The magnitude did not
repeat. Page-backed buckets released more memory by close but increased
elapsed time. Keep this a diagnostic comparison.

In a separate `--sites` run at 32,768 rows, 285.25 MiB of the 339.32 MiB
anonymous RSS at close coincided with still-resident addresses previously
used for small allocations. No tracked live request overlapped those
pages. Other allocations can reuse addresses. The census records address
history and cannot establish current ownership.

This toolchain's static multithreaded Linux build uses Zig's
`lib/c/malloc.zig` for C allocation. Its `free` delegates to
`std.heap.SmpAllocator` for this target. Large blocks can be unmapped
individually. Freed small blocks go on reuse lists. A small
`aarch64-linux-musl` ReleaseFast program linked with `-lc` and the same
Zig 0.17 toolchain confirmed that path. It explains how idle blocks can
remain resident without demonstrating the source of every resident page
in the database.

#### Fixed-cardinality diagnostic results

Each arm used a fresh static aarch64 Linux Debug process, four CPUs and
a 3 GiB container with 2,048 live documents. Both text and four-bit dense
indexes were updated for 24 cycles with three seconds of idle time each.
The comparison changes reclamation policy or allocator in the fixture only.
All sizes are MiB. The idle columns refer to the final cycle.

| Allocation policy | Forced sync and collection | Live | LSM in-memory | Host charges | Anonymous RSS at idle | Anonymous RSS after close |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Process | No | 87.54 | 63.27 | 65.75 | 223.45 | 204.55 |
| Process | Yes | 26.22 | 0.05 | 4.23 | 132.95 | 114.16 |
| Page-backed buckets | No | 87.54 | 63.27 | 65.75 | 485.19 | 14.59 |
| Page-backed buckets | Yes | 26.22 | 0.05 | 4.23 | 249.80 | 15.56 |

The normal case retained 54.26 MiB of file-backed LSM WAL at the last
idle sample. The host charge excludes those file lengths. The WAL still
counts toward retention limits. Live bytes fell by about 61 MiB with
forced collection, mostly explained by reduced in-memory LSM state.
The page-backed diagnostic requested 471.67 and 236.41 MiB of backing
storage respectively. It released the pages on close but raised memory
use during service. These tests provide no reason to switch the server
allocator or force a full sync on every update.

No retired vector view remained at an idle sample. All tracked allocations
and references returned to baseline on close. All four arms missed the
updated self-match in the top ten on cycle 15, both before and after
reclamation. The ID-constrained check recovered that vector at cosine one.
This test distinguishes a retrieval miss from a lost update. It does
not establish recall quality or account for all memory in a full server.

#### Which WAL retains the updated versions?

The source payload store and the exact-vector serving generation have
separate checkpoints. Run these commands from `zig` with the same test
binary. Fresh processes separate the samples. The reverse pair checks
run order. Zero idle delay removes the timed wait in this attribution
test. Use the three-second variant above for scheduler measurements.

```sh
python3 ../scripts/bench/passage_memory_cycles.py zig-out/bin/memory-cycle-bench \
  --rows 1024 --cycles 72 --idle-ms 0 --cases ann_cut collect
python3 ../scripts/bench/passage_memory_cycles.py zig-out/bin/memory-cycle-bench \
  --rows 1024 --cycles 72 --idle-ms 0 --cases collect ann_cut
```

Both cases sync the database and advance deferred source collection.
`ann_cut` also exercises the existing serving WAL checkpoint at 2 MiB
instead of waiting for the usual 64 MiB. Only test builds can request
this lower threshold. The benchmark counts version nodes on the pinned
serving tree outside the latency measurement. `ann_wal_node_bytes`
counts the nodes alone. `ann_wal_bytes` measures committed bytes, a
logical file length that can overlap retained heap chunks. The reported
checkpoint advances are changes in coverage observed between samples.

| Run order | Serving threshold | Advances | Final nodes | Node MiB | WAL MiB | Live MiB | Charged MiB | Anonymous MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 2 MiB | 4 | 3,072 | 0.42 | 0.36 | 14.75 | 7.11 | 113.04 |
| 2 | 64 MiB | 0 | 72,704 | 9.98 | 8.60 | 29.33 | 4.35 | 193.38 |
| 3 | 64 MiB | 0 | 72,704 | 9.98 | 8.60 | 28.99 | 4.03 | 135.42 |
| 4 | 2 MiB | 4 | 3,072 | 0.42 | 0.36 | 13.38 | 5.87 | 133.99 |

All four runs retained 1,024 source payloads at the last sample and
returned the same self-match ranks before and after reclamation. The
five top-ten misses on cycles 20, 26, 32, 46 and 59 passed the separate
ID-constrained check. The controls accumulated 71 versions per live
document in the serving WAL after the initial base. A separate census
using `--sites --cases collect` attributed 9.98 MiB to
`vector_wal_view.Node.create`. The checkpoint experiment bounded sampled
node counts at 16,384 and reduced final requested live bytes in both
orders. The second pair differed by only 1.43 MiB in anonymous RSS.
The resource manager's charge even increased as cache usage grew.

These results identify retained state below a checkpoint threshold.
They do not establish an unbounded leak or size the effect on OfficeQA.
The extra checkpoints change I/O and cache pressure. Measure those costs
and search latency before considering a production threshold change.

#### Serving WAL ownership and allocator retention

The `antfly_dense_serving_wal_*` gauges count requested allocation bytes across
installed and still-pinned serving views. A successor being built from a
tracked parent can also contribute. The payload source has its own WAL.
These observations may overlap resource-manager charges. Do not add them to
the charged-byte total or interpret the logical WAL length as extra memory.

| Gauge suffix | What it counts |
| --- | --- |
| `replay_bytes` | Recovery buffer and allocated record and ordering arrays |
| `chunks_bytes` | Immutable transaction bytes and chunk headers, once per shared allocation |
| `nodes_bytes` | Individually allocated version tree nodes, including path copies |
| `pool_bytes` | Node pool headers and pages including unused slots |
| `pooled_nodes_bytes` | Live slots already included in pool bytes |
| `retained_bytes` | Sum of replay, chunks, individual nodes and pool bytes |

The counters follow ownership through reader retirement. A scrape during a
mutation can observe different instants across counters. At idle the fixture
can compare individual and pooled node bytes against a separate traversal of
the current tree. Old pinned readers can keep additional nodes alive.

`ANTFLY_EXPERIMENT_SERVING_WAL_POOL=1` lets a sufficiently large serving
transaction allocate nodes in pages of approximately 64 KiB. Later appends
reuse slots after the final reference to each node is gone. Checkpoint cuts
that drop only a prefix can copy the remaining nodes to a fresh pool and
share the immutable transaction bytes. Releasing the final pin frees the old
pages. Small chains use ordinary allocations. Page allocation failure falls
back to individual nodes, and a failed checkpoint copy can use the normal
subtree-sharing path. The experiment leaves WAL bytes, the 64 MiB checkpoint
threshold and the acknowledgement contract unchanged.

The following runs use a fresh process for each case. Use the benchmark's
`pool` case to select the pool in that process. Timings include process
startup and teardown in `elapsed_ms`. Keep the census separate from the
timed runs because it serializes allocation bookkeeping.

```sh
python3 ../scripts/bench/passage_memory_cycles.py zig-out/bin/memory-cycle-bench \
  --rows 1024 --cycles 24 --idle-ms 0 --cases pool collect collect pool
python3 ../scripts/bench/passage_memory_cycles.py zig-out/bin/memory-cycle-bench \
  --rows 1024 --cycles 24 --idle-ms 0 --sites --cases collect pool buckets_collect
python3 ../scripts/bench/passage_memory_cycles.py zig-out/bin/memory-cycle-bench \
  --rows 1024 --cycles 72 --idle-ms 0 --check-order --cases pool_cut ann_cut
python3 ../scripts/bench/passage_memory_cycles.py zig-out/bin/memory-cycle-bench \
  --rows 1024 --cycles 72 --idle-ms 0 --check-order --cases collect pool
```

On Linux, `--sites` records the union of virtual pages touched by tracked
requests of at most 32 KiB. At idle and after close, `mincore` counts resident
pages without reading their contents. `small_resident_without_live_bytes`
excludes every page intersecting a current tracked allocation of any size.
After close, all tracked allocations and reader counts must return to their
baselines. An address may have been reused by other code or allocator
metadata. This measure indicates potential retention and cannot establish
exclusive ownership or how much memory the OS would reclaim.

##### Synthetic retention measurements

On Stinkbug, an ARM64 Linux container used four CPUs, 3 GiB RAM and no
swap. A static Zig Debug build targeted `aarch64-linux-musl`. Each cycle
replaced the same 1,024 documents and their 128-dimensional vectors, synced
and collected source payloads, then checked the new projections and vectors.
All cases used zero idle delay. Time includes the full 24-cycle process.
For the reverse order use `--cases collect pool pool collect`.

The first prototype reserved a separate pool per transaction. Surviving
nodes across 23,552 version records kept 17.96 MiB allocated for 3.23 MiB of
nodes. The revised pool reused slots across appends and reserved 4.12 MiB.
The table compares the revised pool against individual allocations. Each
entry is the median of four runs per case. The latency statistic is the
median of four within-run p95s, each based on just 24 resumed searches.

| Allocation | Serving WAL MiB | Live MiB | Idle anonymous MiB | After close MiB | Elapsed s | Resumed p95 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Individual | 6.02 | 15.90 | 101.63 | 87.44 | 41.37 | 1.834 |
| Pooled | 6.90 | 16.83 | 84.40 | 66.22 | 41.56 | 1.841 |

Individual runs ended at 91.42–109.26 MiB anonymous and pooled runs at
73.23–101.67 MiB. The ranges overlap. Pooling spent 0.88 MiB more in
requested WAL allocations while median anonymous memory declined about
17%. All 192 idle samples agreed with the independent tree walk. All eight
runs returned the same self-match ranks before and after collection.
Each had one top-ten miss with the current vector
verified through the ID-constrained check. These runs preceded the
full-order check below. No serving checkpoint was observed in this short
comparison. Keep pooling opt-in pending larger tests under pressure.

##### Checkpoint and ordered search checks

For each of four fresh 72-cycle runs, the fixture issued a dense search
after indexing and another after reclamation on every cycle. It checked
the projected page against each hit ID and the revision against the
current update. All 576 top tens matched in document order for their
respective cycles, including across the two checkpoint thresholds. The
same five queries missed the self-match in all runs, with the current
vector verified separately by ID. The counters matched the independent
node traversal in all 288 idle samples. No tracked allocation, catalog
or reader survived teardown.

| Serving threshold | Allocation | Observed advances | Final nodes | Final live node MiB | Final pool MiB | Final chunks MiB | Final serving WAL MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 MiB | Individual | 0 | 72,704 | 9.98 | 0 | 8.61 | 18.59 |
| 64 MiB | Pooled | 0 | 72,704 | 9.98 | 11.16 | 8.61 | 19.77 |
| 2 MiB | Individual | 4 | 3,072 | 0.42 | 0 | 0.36 | 0.79 |
| 2 MiB | Pooled | 4 | 3,072 | 0.42 | 0.75 | 0.36 | 1.11 |

The test-only 2 MiB threshold reached 16,384 live nodes at peak.
The pool peaked at 2.99 MiB there and ended at 0.75 MiB. With the
normal threshold, pooled anonymous memory ended higher in this pair
(169.52 vs 156.92 MiB). The shorter-run reduction did not repeat
consistently. These four correctness runs shared the host with an
allocator diagnostic. Exclude them from latency comparisons.

##### Linux page census

The separate 24-cycle census kept the ledger outside the measured DB
allocator. Each row represents one diagnostic process. Sizes are MiB.
The unoccupied columns count resident pages in the historical small-request
set with no current overlap with any tracked DB allocation. Other memory,
including the ledger, can contribute to process RSS.

| Allocation | Idle anonymous | Idle unoccupied | Closed anonymous | Closed unoccupied | Closed tracked live |
| --- | ---: | ---: | ---: | ---: | ---: |
| Individual | 83.69 | 41.34 | 70.85 | 64.73 | 0 |
| Pooled | 100.52 | 69.54 | 83.23 | 77.24 | 0 |
| Page-backed diagnostic | 163.82 | 58.62 | 21.20 | 1.04 | 0 |

Page-backed buckets requested 144.29 MiB of backing at idle and returned
all tracked backing on close. They also changed the execution considerably.
The instrumented bucket process took 2,211 seconds, while the other two
took 46–47 seconds. It overlapped other diagnostic work. The bucket case
ended with 57 transaction chunks versus 23, inferred from the difference
between chunk allocations and logical bytes divided by the 48-byte header
in this fixture. The live node counts agreed. At cycle 16 the bucket
case missed the queried document in the approximate top ten both before
and after collection. All three cases missed at cycle 20. Exact lookups
found the current vector. Changes to batching prevent attributing the
extra miss to memory placement alone.

Resident pages after teardown support allocator retention as one source
of the gap between DB allocations and process memory. The census cannot
establish a byte count for the production server or explain the full
post-ingestion change on the paper corpus.

#### Separating temporary storage from the serving generation

The Linux memory experiments default to off. Use the same executable,
dataset, predicate and concurrency for both arms. First run a control
without scratch switches. Repeat with one switch at a time, then with the
combination. An example for the query arm follows.

```sh
cd zig
zig build install-memory-cycle-bench -Doptimize=fast -Dstrip=true
ANTFLY_EXPERIMENT_QUERY_SCRATCH=1 ANTFLY_BENCH_OWNER_ALLOCATIONS=1 \
python3 ../scripts/bench/passage_memory_cycles.py zig-out/bin/memory-cycle-bench \
  --cases collect --filtered --rows 65536 --cycles 4 --idle-ms 0 \
  --read-repeats 408 --isolate-lexical --check-order
```

Use the following order for a paired screen. Each arm runs in its own
process. The driver clears inherited scratch switches, verifies ordered
results across arms and reports unexercised domains. The Linux cgroup
limit and allocator diagnostics must be held fixed across comparisons.

```sh
python3 ../scripts/bench/passage_memory_cycles.py zig-out/bin/memory-cycle-bench \
  --cases collect --filtered --rows 16384 --cycles 5 --idle-ms 0 \
  --read-repeats 96 --isolate-lexical \
  --scratch-arms control query checkpoint construction phase \
    phase construction checkpoint query control
```

Run in a directory with temporary disk space above the database reserve.
For example, the 2,048-row check failed with a 768 MiB tmpfs. A 2 GiB
tmpfs with the same 1 GiB cgroup memory limit passed. The driver checks
the space available before each process. Leave room for the fixture and
its checkpoints beyond the reserve.

The five-update screen on a 16,384-row Linux fixture exercised all
three domains. Both combined arms admitted one construction region,
one checkpoint region and 203 request regions. All ten arms preserved
the same ordered hits. After fixed reads, anonymous memory was 412 and
440 MiB for controls, 351 and 382 MiB for query scratch alone, and 402
and 473 MiB for the combined arms. These observations were taken during
a separate build. They establish coverage and do not qualify a default.

The filtered synthetic workload includes every row through the same text
predicate. Check all ten returned IDs across arms as well as across cycles
of the same revision. A synthetic pass cannot establish OfficeQA recall,
tenant isolation or production throughput.

| Switch after `ANTFLY_EXPERIMENT_` | Temporary ownership |
| --- | --- |
| `CONSTRUCTION_SCRATCH` | A replay partition's order, matrix and input buffers, up to 40 MiB |
| `CHECKPOINT_SCRATCH` | A 512 KiB window reset after each streamed quantized leaf |
| `QUERY_SCRATCH` | A 512 KiB to 8 MiB window for dense constraints and a bound on returned search workspaces |
| `PHASE_SCRATCH` | All three, with an individual value of 0 taking precedence |
| `FILE_PRESSURE` | Independent maintenance experiment using cgroup v2 memory stalls, major faults and file refaults |

All three domains share one manager budget capped at 128 MiB and 1/32
of the hard limit, or 64 MiB when no hard limit was configured. Builders
can use up to three quarters of the pool, falling to one quarter under
sustained pressure. Capacity becomes available to any eligible operation
at release. The existing manager must admit each extent without eviction.
A denied extent or a request beyond its capacity uses the original
allocator. The extent limit bounds this optional pool alone. Returned
HBC workspaces keep their existing charge and share a separate process
ceiling of half the pool, at most 32 MiB, and 2 MiB per workspace. Active
requests and pinned generations retain their leases until release.

Sizing uses the number of already resolved include and exclude rows,
allowing 4 bytes for an ordinal and 8 for its vector ID. Unresolved
requests start with the minimum window. Last-in, first-out frees permit
reuse between key batches. The local 128-batch reproduction previously
fell back 235 times while holding the selection and now needs no fallback.
The construction ceiling accommodates a full 32 MiB transformed matrix,
permutation and descriptors. A window larger than the ceiling is counted
as a denial and retains its original workspace accounting. These are
bounds on optional scratch. They do not change replay batch boundaries.

Read scratch arrays in construction, checkpoint, query order. Check the
admission, denial and overflow counts for each arm. A zero admission count
is an unexercised path. A higher reservation peak can reflect unused
capacity. Compare anonymous RSS, requested bytes, charges, outstanding
superseded generations and resumed latency separately. A successor overlay
can retain its parent even without a live external reader.

On the linked kernel, `ANTFLY_BENCH_OWNER_ALLOCATIONS=1` enables live
demand gauges by budget slice and size buckets for requests routed through
the linked allocator. Small requests are at most 32 KiB and medium
requests are larger but at most 1 MiB. Counters can overlap and samples
can race concurrent operations. Direct scratch pages are measured
separately. These observations cannot be summed into resident memory.
Leave diagnostics off for the corresponding timing run.

The file-pressure policy requires two successive samples with at least
1% stall time, 90% occupancy and either 16 major faults/s or 256 file
refaults/s. When the leaf reports an unlimited cgroup, compare anonymous
process memory with the manager soft budget. Missing PSI disables the
signal. Three quiet samples clear it. Trimming uses the existing cold
block callbacks, replay and write exclusions, 2 MiB/s pacing and a cap
of one eighth of the LSM soft budget per episode. The policy can lower
the anonymous trigger to seven eighths of the manager soft budget.
Check pressure samples and actual reclaimed bytes before crediting a
workload improvement to trimming.

In two 65,536-row controls, the fixed lexical experiment ended with
629 and 650 MiB of anonymous memory after close. Two intervening runs
using only the lexical request arena ended with 553 and 569 MiB.
All four reported zero tracked live bytes at close. Elapsed times were
65.9 and 82.1 seconds for controls and 83.2 and 81.7 seconds for the
arena. This comparison isolates a request allocator and does not qualify
the phase scratch policy.

#### Pressure and allocation attribution

Use `zig build -Dstrip=true dense-replay-construction-test antfly-cold-split-test`
for the bounded replay, update, delete, reopen, pressure and cache tests.
The replay test holds the sequence range fixed, constrains the builder
to 128 KiB and checks that smaller matrices fit without spilling. It
checks the same top ten before and after reopening each generation.
A change in window size can change the tree. Compare recall against
exhaustive results separately before adopting that treatment.

Run synthetic pressure controls against the same ReleaseFast Linux
binary as follows.

```sh
python3 ../scripts/bench/passage_memory_cycles.py zig-out/bin/memory-cycle-bench \
  --cases collect --filtered --rows 49152 --cycles 3 --idle-ms 0 \
  --read-repeats 48 --isolate-lexical \
  --compare-geometry --scratch-arms pressured admission windows combined
```

All four arms use phase scratch, an 8 MiB shared pool and a forced high
pressure signal inside the fixture. The second adds transient admission,
the third adds adaptive replay windows and the fourth adds both. Report
the number of bypassed scan blocks, first touches, second touches and
smaller windows. Zero means that path was unexercised. The fixed repeat
checks use the same unchanged index. By default, the driver requires the same
order across cases. With `--compare-geometry`, the synthetic benchmark
seeds the first 64 rows separately, holds each remaining replay batch
until submission ends, and pins the HBC route so exhaustive search cannot
masquerade as better clustering. Runs that actually used narrower
windows form a separate group. Within each group, ordering
must match across cases. After database close the benchmark computes
exhaustive cosine neighbors for each synthetic revision. Compare
`truth_top_ten_matches` and account for this extra work in process
elapsed time. A single query per revision only screens for changes.

The server reads actual pressure. All three new switches default off.

| Switch after `ANTFLY_EXPERIMENT_` | Effect |
|---|---|
| `IO_PRESSURE` | Also recognize at least 10% I/O stall time, 75% occupancy and 256 file refaults/s in two consecutive samples |
| `TRANSIENT_ADMISSION` | Under sustained pressure keep one-pass data misses transient and admit interactive data on reuse. Existing hits and metadata retain their usual handling |
| `FLEX_REPLAY` | With construction scratch active, fit the row matrix and descriptors to available page-aligned headroom. Retain at least two leaves and use the normal fallback on denial |

For the allocator comparison, change one size class at a time. The
`small_collect` arm uses page-backed buckets up to and including 32 KiB.
`medium_collect` routes requests above 32 KiB through 1 MiB directly to
pages, and `large_collect` does so above 1 MiB. Requests in the other
two classes use the process allocator. Resize across a boundary uses
a copy if the two backings differ. Compare peak requested backing bytes
(`class_peak_bytes`), live requested bytes, anonymous RSS, and residual
RSS after close. The peak excludes page rounding. These are synthetic
controls to locate allocator retention, with no change to server defaults.

```sh
python3 ../scripts/bench/passage_memory_cycles.py zig-out/bin/memory-cycle-bench \
  --filtered --rows 49152 --cycles 3 --idle-ms 0 --read-repeats 48 \
  --cases collect small_collect medium_collect large_collect
```

On 64-bit Linux, add `--history` for a diagnostic run. The fixture
samples approximately one virtual page in 64 touched by requests up to
32 KiB. After all tracked allocations are freed, it checks residency
without faulting pages in. The summary groups counts by the last
recorded small allocation's scope and inclusive size bound. Addresses
can be reused and multiple requests can share one page. Treat the counts
as leads for follow-up experiments, never as exclusive or additive RSS
charges. The standalone fixture also reports local return addresses for
grouping samples within a process. The Python summary omits them.
Use `--cases collect small_collect --exact-small 120` to isolate a
particular request size. Different callers can use that size.

Check admission separately from the geometry of an independently rebuilt
tree. For each revision, issue eight filtered queries in alternating
control-first and treatment-first order. Reclaim evictable LSM entries
before each search, retaining pinned entries. The check requires equal
ordered IDs and scores, verifies projections against the current revision,
and reports recall against exhaustive cosine search. A run that never
bypasses a first touch after eviction cannot pass. Use the ordinary runs
for timing because these extra scans and evictions change the workload.

```sh
python3 ../scripts/bench/passage_memory_cycles.py zig-out/bin/memory-cycle-bench \
  --cases collect --filtered --rows 49152 --cycles 3 --idle-ms 0 \
  --paired-admission
```

The pressure monitor uses leaf cgroup statistics and the inherited-limit
fallback described above. The cache restores one quarter of ordinary
admission per quiet sample starting at the third quiet sample. The
1,024-entry reuse sketch holds only hints. Cache hits still require the
complete block key and generation. Reclamation remains independently
controlled. Use `antfly_memory_*_total` to distinguish pressure samples,
admission decisions and skipped, ineffective or successful trim attempts.
Compare these counters across the same process lifetime.

For the pressure experiments, the data server reserves a third maintenance
worker slot when capacity allows. The sampler runs once a second even if a
checkpoint occupies the LSM worker. When the third slot is unavailable,
sampling stays on the LSM worker. The owner gate still applies and reading
cache blocks never opens procfs. After ten seconds without a new sample,
cache misses resume normal admission, scratch returns to its ordinary limit,
and fault-rate gauges return to zero. Two fresh high intervals are needed
after a long gap before pressure can restrict admission again.

To detect a stalled sampler, compare the pressure decision totals at the
start and end of each long read pass. Check whether first-touch bypasses
continued to climb while all the decision counters stayed unchanged. Include
pre-restart repetitions and compare the same ordered results after recovery.

During owner diagnostics, `antfly_probe_medium_*_bytes` and
`antfly_probe_large_*_bytes` group live requests by the allocating
thread's active scope. Nested reads override the outer label. A
background scan remains a scan for admission. Scope attribution can
include persistent state created by the operation. It does not identify
which reader currently holds a reference. The bounded address table
uses 1 MiB per instrumented 64-bit owner. Inspect
`antfly_probe_unclassified_bytes` for collisions beyond eight slots.
No addresses or document keys are exported. Disable the probe for
timing and measure first-pass latency separately from repeated searches.

### Exact-vector capture allocation experiment

Run `--cases collect capture pool capture_pool --filtered --cycles 3` in
both orders. The capture cases enable `ANTFLY_EXPERIMENT_PACK_EXACT_CAPTURE=1`.
They copy groups of eight or more exact vectors and their metadata into
shared blocks of up to 64 KiB while assembling the WAL. Each mutation
holds a reference until it is replaced or released by the publisher.
A single surviving mutation can keep its block alive. Small batches
and oversized rows retain individual allocations. The format on disk
is unchanged. The fixture checks that at least one group was packed
and that no active block bytes remain after close.

On a Linux 49,152-row synthetic update fixture the first idle sample
was 275–278 MiB with packing and 319–329 MiB without it. By cycle three
the ranges overlapped at 679–757 and 680–807 MiB respectively. Both
orders returned to zero tracked bytes on close. Use these as a reason
to check reclamation across cycles before considering a default change.

### Tenant isolation, shutdown and recovery

Use a static Linux server, a local Docker context with cgroup v2 and
`busybox:1.36`, and Python 3.11 or later. Run from the repository root.
The fixture creates two tables in one disposable container with four CPUs
and a 3 GiB memory limit. All documents, 768-dimensional vectors, credentials
and probes are generated locally. The output contains aggregate measurements.

```sh
python3 scripts/bench/passage_linked_owner.py zig/zig-out/bin/antfly \
  --tenant-lifecycle --verify-restart --unprofiled --rows 4096 --polls 0 \
  --restarts 3 --idle-seconds 5 --snapshot-diagnostics
```

The first process uses the binary's ordinal defaults. Use `--force-windows`
only for a reference build that predates the Linux default. Two API keys
have disjoint server-side row filters. Each key submits eight queries without
a client filter. The fixture checks every returned ID and projected group,
requires hits on ordinal windows for both keys and verifies direct document
reads, including 404s for foreign and absent keys.

The fixture moves the first probe's nearest neighbor to the other tenant,
deletes it and reinserts the same key with a new vector. The deletion wave
can take guarded HBC while a tombstone invalidates the all-visible proof.
Reinsertion must restore verified window hits and rank the new vector first.
The Zig `dense bulk-ingest populates primary ordinal windows keep pinned`
test holds an older reader across all three operations and compares each new
snapshot with its own uncached mapping reads.

Both tenants continue searching while the second table acknowledges a
different document version and vector at `sync_level=write` before each
restart. A stop requires a clean exit and the close milestones for both
owners. Each reader completes one search and sends a second request before
shutdown can start. The fixture accepts transport disconnects only after
initiating shutdown. It checks every successful response through drain. Each restart
must return the acknowledged document and rank its vector first. It also
repeats all 16 ordered top tens on the unchanged tenant table with ordinal
ranges disabled and requires positive point lookup counts with zero cache
hits, window lookups or cursor reads on every control query.

The snapshot route in a profile identifies the reader. The same reader can
choose exhaustive scoring for one probe and HBC for the next. Each wave
reports scorer counts using the exact executor's positive candidate count.
`ordered_checks` pairs probes and counts scorer switches, changed lists,
lists that changed on a switch and replaced hits. Any changed list fails
the comparison, including pure reordering. The fixture completes the
independent shutdown checks before reporting ordering failures.
Run `--conservative-exact` separately to apply the experimental guard on
speculative exhaustive reads to both processes. Compare its aggregate
results with the ordinary run before drawing conclusions about the cache.

The receipt separates query waves and idle time. `rios`, `wios`, `rbytes`,
`wbytes`, major faults and file refaults are interval deltas for the whole
container. Anonymous and file bytes are end-of-phase gauges. Use
`--idle-seconds 300` to measure five minutes without client traffic.
`--snapshot-diagnostics` counts snapshot refusals in the last 4,096 lines
of the initial process log. Omit it for timing comparisons. The restart
timers include Docker launch and readiness polling. This small fixture
checks correctness and exposes background traffic. Use the matched
workload to evaluate latency targets and physical device contention.

### Check allocation scopes in the linked Linux server

Use Python 3.11+, a local Docker context with the matching platform and a local
busybox:1.36 image. Run from the repository root with the stripped static Linux
binary. This uses two disposable containers in sequence and only synthetic data.

```sh
python3 scripts/bench/passage_linked_owner.py zig/zig-out/bin/antfly \
  --rows 8192 --polls 64 --require-attribution
```

Compare text alone and text plus four-bit dense replay. Both arms wait for every
index to reach the inserted row count, repeat status calls without writing, then
sample idle memory. Both arms require a clean process exit, including runs
without restart. The check fails if the dense arm never reports any named
scope. This catches split builds that read the wrong thread-local context.

The allocation probe classifies requested bytes above 32 KiB by their scope at
allocation. Small allocations contribute to live bytes only. Other means a
tracked allocation outside a named scope. Missed counts bytes the bounded table
could not tag. Concurrent samples can have nonzero skew. Posting and workspace
counters overlap these totals. Compare with anonymous RSS separately and keep
instrumentation out of timing controls.

### Small storage-owner allocation experiment

The Linux linked storage owner can use `ANTFLY_EXPERIMENT_OWNER_SLABS=1`.
It is off by default. The allocator belongs to one storage context and
handles requests through 32 KiB. Larger or more highly aligned allocations
stay with libc. A supplied allocator takes precedence over the experiment.
The process allocator and buffers owned by C API callers remain unchanged.

A worker can free another worker's object. Each size class keeps a list of
partially filled slabs, returns empty slabs to the OS and saves at most one
empty slab for reuse. The maximum spare capacity is 3.25 MiB per owner.
A pressure tick can release unused spares without waiting for active bins.
Live slabs can still have unused capacity. Manager charges and allocation
probe counts describe requested memory and do not include all slab slack.

For an isolated Linux comparison, build `install-memory-cycle-bench`
with ReleaseFast and run the same binary with these settings in both arms.

```sh
export ANTFLY_BENCH_MEMORY_ROWS=49152 ANTFLY_BENCH_MEMORY_CYCLES=3
export ANTFLY_BENCH_MEMORY_READ_REPEATS=48 ANTFLY_BENCH_MEMORY_IDLE_MS=0
export ANTFLY_BENCH_MEMORY_SYNC=1 ANTFLY_BENCH_MEMORY_COLLECT=1
export ANTFLY_BENCH_MEMORY_FILTERED=1 ANTFLY_BENCH_MEMORY_ISOLATE_LEXICAL=1
export ANTFLY_BENCH_MEMORY_TRUTH=1 ANTFLY_BENCH_OWNER_ALLOCATIONS=1
zig-out/bin/memory-cycle-bench --require-no-skips
ANTFLY_BENCH_MEMORY_PAGE_CLASS=1 ANTFLY_BENCH_MEMORY_RECYCLE=1 \
    zig-out/bin/memory-cycle-bench --require-no-skips
```

Repeat in reverse order. Check fixed-index ordered results, exhaustive
recall, wall time, peak and final anonymous RSS, and zero backing bytes at
close. This fixture measures retention across updates at constant row count.
Check search and ingestion after a real linked build before changing defaults.

Use the Linux server to check allocator ownership across the linked storage
boundary. This exercises real HTTP batches and container shutdown. Use an
idle Docker context with the target architecture and a local busybox:1.36
image. For example, run the two arms on the same binary.

```sh
for arm in --owner-slabs ''; do
  python3 scripts/bench/passage_linked_owner.py zig/zig-out/bin/antfly \
    --context colima --rows 16384 --polls 128 --require-attribution \
    --verify-restart $arm
done
```

The text and dense arms each check indexed counts before and after restart.
The dense arm also requires eight queries to return the same ten ordered
IDs after restart. Different builds can construct different trees. The
diagnostic records anonymous RSS for the server process alongside requested
bytes from the storage owner. Sampling these counters is asynchronous.

For a shutdown stress run, use `--verify-restart --restarts 6 --unprofiled`
instead of `--require-attribution`. This omits the allocation probe, process
memory samples and 12-second sampling delays. Add `--verify-ordinal-scope` to compare the
initial filtered results to authoritative lookups on each reopen. Each arm
checks the process exit status after ingestion and after every recovered
pass, including the last one. A nonzero exit fails the run even if all
searches matched and Docker successfully completed the stop request.
Successful recovery from a copy of a failed run is a separate observation.

Add `--serving-transition` with `--verify-restart --verify-ordinal-scope`
to keep a 4,096-row owner active while the second owner ingests data.
The dense arm enables the 320 MiB posting budget, 64 MiB ordinal windows,
128 MiB LSM release setting and replay and read trimming. It also enables
the built-in close phase log. Use `--owner-slabs` to include the allocator
experiment. The fixture issues one serving query per 4,096 writes and
checks the ordering for both owners across restarts. Each stop requires
a zero exit code and at least two complete close sequences from that
process. The fixture checks each attempt separately so concurrent stops
may interleave. It rejects missing or reordered milestones, including
cleanup before executor shutdown. Use a binary built with the corresponding
close markers. A failure reports only the last phase per attempt. These
markers can narrow a failure to a stage but do not prove its cause.

To isolate the post-ingestion shutdown failure on the same server build,
use two generated text and vector tables with the five OfficeQA I/O
settings. Keep the public ordinal policy on both sides of each restart.
Run the following on an isolated Linux Docker context.

```sh
for arm in '' --owner-slabs --owner-slabs ''; do
  python3 scripts/bench/passage_linked_owner.py zig/zig-out/bin/antfly \
    --context colima --paper-io --verify-restart --restarts 3 \
    --unprofiled --rows 65536 --timeout 900 $arm
done
```

The fixture enables grouped LSM reads, compact vector metadata, retention
of new table and posting pages, and deferral of optional serving rewrites.
It checks ordered IDs and filtered projections across restarts. It uses
generated groups without the paper's tenant policies. Use the separate
tenant lifecycle test for policy changes and concurrent shutdown.

To isolate the cost of allocating query objects from slabs, repeat the
same sequence with `--construction-slabs` in place of `--owner-slabs`.
This enables `ANTFLY_EXPERIMENT_CONSTRUCTION_SLABS` on Linux with the
built-in allocator. Alternatively, `--storage-slabs` tests the storage
policy in either the paper I/O or the tenant lifecycle fixture. Use one
slab policy per process. The
runner checks the construction pool trace for each owner, requires usage
during ingestion and verifies that no slab remains committed on close.
A recovery-only process may never need to allocate a construction slab.

When reproducing a failure on the original executable built before shared
owner tracing, also pass `--legacy-close-trace`. Both DB close sequences,
clean process exits, and ordered results on recovery are still required.
The receipt records `owner_close_checked=false` because the original
binary cannot verify the shared runtime or the final slab count.

The close traces cover each DB and the shared storage owner separately.
The latter includes stores, query resources, the runtime, shared caches,
the allocator and the final context release. With slabs, the instrumented
server also has to report zero backing bytes after releasing spare slabs.
Missing phases, a surviving slab or any nonzero exit fails the check.
An exit after the final DB close can still fail the owner check.
The two tracing variables are for diagnostics only. Keep them out of
qualification timings.

Here are the idle readings from one Linux arm64 smoke comparison using
the v0.3.x build at `77c4e4dc79`, four CPUs and a 3 GiB container limit.

| Workload | Default anonymous MiB | Slabs anonymous MiB | Default live MiB | Slabs live MiB |
|---|---:|---:|---:|---:|
| Text | 94.71 | 64.48 | 42.89 | 42.88 |
| Text and dense | 235.18 | 84.32 | 42.88 | 42.80 |

These single diagnostic samples justify testing uninstrumented latency
and throughput separately. They do not establish a production budget.

The lifecycle driver runs these settings in separate processes. Use the
following command on Linux with an idle benchmark disk.

```sh
ANTFLY_BENCH_OWNER_ALLOCATIONS=1 python3 scripts/bench/passage_memory_cycles.py \
  zig/zig-out/bin/memory-cycle-bench --cases slabs slabs collect \
  --rows 49152 --cycles 12 --idle-ms 0 --read-repeats 48 \
  --filtered --isolate-lexical --cycle-truth
```

`--cycle-truth` requires unchanged ordered hits within each cycle and
reports overlap with exhaustive neighbors. Reference computation contributes
to elapsed time. Retain `--check-order` for identical-tree comparisons.
`idle_after_checkpoint` records the first idle sample following each
observed checkpoint advance, with the amount of WAL still outstanding.
The cycle field is zero-based. Multiple checkpoints can elapse between
samples. Compare at similar replay debt rather than assuming all idle
samples represent the same amount of live state.

On the same Linux build, after 12 cycles, the control and both slab runs
each held about 95 MiB of requested live memory. Anonymous RSS was
1,982 MiB for the control and 190 and 287 MiB for the slab runs. After
close, live allocations returned to zero in all three runs. Anonymous RSS
was still 1,928 MiB for the control and 65 and 160 MiB for the slab runs.

Two longer slab runs showed the following anonymous memory (MiB) after
advances at cycles 11, 22 and 33, counting completed cycles from one.

| Run | First advance | Second advance | Third advance | Highest idle sample |
| --- | ---: | ---: | ---: | ---: |
| 1 | 154 | 140 | 227 | 397 |
| 2 | 217 | 214 | 209 | 423 |

Both reached zero tracked live and backing bytes at close. Memory varied
with WAL debt, and the first run retained more after its third advance.
These finite measurements do not establish a hard upper bound on RSS.

## Retained search under file-cache pressure

Use this Linux diagnostic to vary memory or read policy on one stopped,
verified database copy. It bypasses HTTP, disables background indexing and
uses a query-only DB open. It does not reproduce the live heap after a load.
The worker times individual DB calls at effort 0.50. It checks every hit for
an eligible document, rejects duplicate hit IDs, and compares the first 20
distinct projected pages with an independently captured ordering. It hashes
the full ordered sequence of hit IDs, scores and projections for comparisons
across passes and processes. These checks complement API authorization tests.

Build with `cd zig && zig build install-memory-cycle-bench -Doptimize=fast -Dstrip=true`.
Use an isolated cgroup v2 container with its own memory limit, disabled
swap and a verified read IOPS cap on the data device. Mount a **disposable**
copy under `/snapshot` and create `/snapshot/.disposable-retained-probe`
on that copy. Storage open can require write access even in query-only mode.
Mount the input plan separately. Run as the file owner so Linux reports
page residency. Keep the inputs, raw output and result hashes private.

The plan is a JSON array. Each entry has a 768-number `vector`, a serialized
DB filter in `filter` including the authorization predicate, an `eligible`
array of allowed document prefixes, and 20 `expected` page strings of the
form `prefix#page=number`. The fixture requires a `vec` index, one text
index and a stored `page` field. Choose the shard root containing `indexes`.

```sh
ANTFLY_BENCH_DENSE_IO_DEVICE="$MAJOR_MINOR" python3 scripts/bench/passage_retained_pressure.py \
  --binary "$BENCH" --root "$SHARD" --plan "$PLAN" --disposable --cold \
  --queries 408 --passes 2 --stride 12 --idle 20 --iops 6000 > "$PRIVATE_RECEIPT"
```

Use a fresh process for each arm. With `--cold` the observer advises eviction
only on fixture files, then rejects an initial residency above 1% in any
tracked class. Compare receipts from the same copy and schedule.

```sh
PYTHONPATH=scripts/bench python3 - "$CONTROL" "$TREATMENT" <<'PY'
import json, pathlib, sys
from passage_retained_report import comparison
print(json.dumps(comparison([json.loads(pathlib.Path(p).read_text()) for p in sys.argv[1:]])))
PY
```

The observer samples file mappings between batches, outside search timing.
It records first observations, returns after observed absence and evictions
by file type. Vector files include metadata. Posting files include directories.
These transitions are sampled lower bounds. They cannot assign physical
requests to files. Use the cgroup device counters for physical operations
and bytes. Interval counters include observer overhead, while request
counters cover the DB call. Compare open and both passes together to detect
costs shifted between phases.

Use one switch at a time against the unmodified policy.

* `ANTFLY_EXPERIMENT_RESIDENT_DIGEST_METADATA=1` retains bounded metadata for
  eligible vector blocks.
* `ANTFLY_EXPERIMENT_COMPACT_METADATA_READS=1` limits selected HBC directory reads.
* `ANTFLY_EXPERIMENT_ADAPTIVE_POSTING_READS=1` plans selected posting reads according to density.
* `ANTFLY_EXPERIMENT_VECTOR_OPEN_PLAN=1` keeps Linux point-read advice during
  mapped native vector admission. It hints contiguous key runs and row index
  windows under the shared checksum budget, without spanning vector arenas.
  Index, key, manifest and on-demand payload checks still apply.
* `ANTFLY_EXPERIMENT_VECTOR_HASH_PREFIXES=1` builds a sorted array of the
  upper 16 hash bits for each eligible native vector block. This is a
  negative lookup accelerator. A matching prefix narrows the range for the
  normal hash, key, sequence and revision checks. No format change is
  required. The table uses two bytes per row, packed into shared allocations
  of at least 64 KiB per active lane. Pinned blocks retain the allocation and
  its metadata charge. The per-catalog and process ceilings also cover old
  leases. Blocks with fewer than 256 rows, existing lookup images, or no
  remaining budget keep their normal lookup. The experiment applies during
  parallel cold open and private source checkpoint preparation. A refresh
  can reuse an old reader without backfilling it.
* With hash prefixes enabled, `ANTFLY_EXPERIMENT_SMALL_VECTOR_PREFIXES=1`
  includes nonempty blocks below 256 rows at cold open. This tests whether
  repeated misses on short immutable runs justify indexing them too.
* With hash prefixes enabled, `ANTFLY_EXPERIMENT_COMPACT_VECTOR_REFERENCES=1`
  adds a private lookup column at cold open. It uses a 24-byte block header
  and 14 bytes per row for a sequence delta, revision and payload CRC.
  The builder verifies uniform key and digest strides, dimensions, scale
  and a sequence span of at most 65,535. Blocks with tombstones, other
  shapes or insufficient budget retain their ordinary lookup. Only a
  singleton prefix can use the column. The reader still checks the hash,
  exact key, sequence, requested revision and payload CRC. Repeated keys
  and prefix collisions use the original version search. The column
  shares the existing allocation budget and immutable block lease. Both
  cold-open options leave checkpoint encoding unchanged.

### Locating cold reads

Set `ANTFLY_BENCH_RETAINED_STAGE_IO=1` for both arms of a single-caller
Linux measurement. Sample the same cgroup and device at synchronous call
boundaries. The current meter separates the following intervals.

* `filter` and `mapping` for eligibility and identity translation
* `centroid_load` when loading a persisted flat routing directory
* `scan_admission` for the selected frontier, including computing leaf costs,
  planning adjacent reads and waiting for scan bandwidth
* `ordered_postings` inside the admitted ordered-read operation
* `traversal` for remaining routing, lookup and scoring work
* `vector_location` while locating native vectors and preparing payload requests
* `payload` inside exact batch reads, including calls outside reranking
* `rerank` for the remaining external batch scoring work
* `identity` and `projection` for hit resolution and document loading
* `other` for the rest of the request

These are nested scopes with exclusive counters. Sampling happens once at
each boundary, avoiding per-leaf polling. A cache hit or a different HBC
path may bypass a scope. The reporter accepts older three- and eight-stage
receipts independently and rejects comparisons that mix layouts.

The reporter checks that reads and bytes balance with each request total.
These counters indicate when I/O was charged. Read-ahead, helper threads
and background activity can cross a boundary. Do not infer filenames from
these counters. Tracing adds sampling overhead. Keep it constant across arms.
For a quick screen use 68 evenly spaced queries, two passes, stride six and
eight seconds idle. Repeat the control with the same executable. Confirm
the result over all 408 queries, including the warm pass and cold open.

### Relating a late ingestion slowdown to full checkpoints

Run `python3 scripts/bench/passage_checkpoint_windows.py "$TRIAL"` locally
on the host holding the private HTTP trial. Keep source logs and request
records there. The aggregate report uses the largest published full build
and its unique matching installation. It requires a sealed final publication
and a complete arrival schedule. It assumes one source increment per
acknowledged batch and tests placing all other increments at either end.
It also reports the intersection of the possible covered intervals. Client
batches can precede worker execution, so this is a sequence alignment,
not an elapsed-time trace of client blocking.

Use `python3 scripts/bench/passage_checkpoint_windows.py "$TRIAL" --limit-rewrites`
to check the entire chain using only `server.log`. It reports every
published full WAL checkpoint at eight deltas with broad rewriting off,
including builds during catch-up that have no writes after publication.
The denominator covers all published full worker builds. Compare
`phase_ns` with `pause_ns` for the same phase. Subtraction excludes explicit
foreground yields but still includes CPU, storage waits and other stalls.
Check the plan counters on each publication before crediting a planner.

Two fresh Linux v0.3.x builds at 6,000 read IOPS used four-bit HBC,
ordinary replay, centroid read-ahead, compact references, vector hash
prefixes and compact metadata reads. The second added construction slabs.
Each build reached the limit twice. The worker and pause columns below
are seconds. The last three columns exclude explicit pauses.

| Build and rewrite | Worker | Pauses | Overlay | Topology | Scans |
|---|---:|---:|---:|---:|---:|
| `6839f2b2c8` first | 130.73 | 25.16 | 5.25 | 27.89 | 62.93 |
| `6839f2b2c8` second | 144.35 | 26.49 | 11.34 | 30.65 | 64.29 |
| `8af03016a4` first | 151.72 | 27.80 | 25.45 | 44.98 | 43.70 |
| `8af03016a4` second | 146.23 | 11.90 | 13.04 | 18.41 | 83.67 |

The two rewrites accounted for 297.95 of 330.03 seconds of published full
builds on the second tree. None of the four rewrites deferred patches or
issued topology, scan or directory plan calls. The second rewrite overlapped
the final catch-up on that tree and finished before the dense pass. Hold the
depth limit fixed when comparing planned full rewrites. The separate trees
and different revisions confound any attribution to the allocator alone.

Use `ANTFLY_BENCH_FLATTEN_OVERLAY=1 ANTFLY_BENCH_SYNTHETIC_DIMS=1536`
with `scripts/bench/run_hbc_flatten.sh` for the independent 300-IOPS
checkpoint fixture. Each of two reversed passes compares the baseline,
`ANTFLY_EXPERIMENT_FLATTEN_OVERLAY_PLAN=1`, deferred patches with topology,
scan and directory plans, and all four plans together. Overlay advice
operates on the winning delta records in file order. It skips single pages,
gaps of a full page and spans over 1 MiB. The normal verified reads still
supply every value. Require identical input, output hash, WAL and output
sizes, rankings and recall. Check `inactive` before interpreting timings.
This 4,096-row fixture can test read grouping. It cannot predict the wall
time of a multi-gigabyte rewrite under concurrent ingestion.

### Full checkpoint and cold lookup observations

Two completed HTTP loads each reached eight deltas and selected a
WAL-triggered full checkpoint with broad rewriting off. The earlier run
staged 2.30 GB in 221 seconds and the later run staged 2.52 GB in 254
seconds. The later rewrite moved into the last 250K insert window. Across
the two source-sequence alignments, throughput near the later rewrite went
from 933 rows/s before to 492–496 rows/s during and 951–987 rows/s after.
The earlier run showed the same shape. These observations cannot establish
which client calls waited on which server operations.

On the separate 4,096-row Linux checkpoint fixture at 300 read IOPS,
the two orders both gave the following counts with identical output hashes,
ordered hits and recall. All arms read 1,478,656 bytes and emitted 5,305,622
bytes for 832,957 bytes of WAL.

| Strategy | Device reads | Overlay reads | Rewrite wall ms |
|---|---:|---:|---:|
| Baseline | 149 | 25 | 469–472 |
| Overlay | 146 | 22 | 401–407 |
| Deferred patches plus topology, scan and directory plans | 91 | 25 | 278–287 |
| All plans | 88 | 22 | 200–202 |

Both enabled arms issued three overlay hints covering 96 KiB per run.
The small operation-count difference is more informative than the elapsed
time change on a throttled device. No output amplification was removed.

On an archived 3.9M-row four-bit tree with 2 GiB for the worker and 6,000
read IOPS, the first 68 queries incurred 267,890 reads in the control.
115,885 were charged in external reranking outside exact batch reads,
and 11,056 inside exact batch reads. Enabling exact locality or caching
alone gave 269,314 and 267,999 reads. Two trials with separate prefix
allocations gave 192,557 and 192,498 but raised anonymous memory at open
by 74 MiB. Packing into shared pages brought that increase down to 16 MiB.

On all 408 queries with the same two-pass, 2 GiB protocol, switching
packed tables on in the same executable gave the following results.

| Pass | p95 off / on, ms | p99 off / on, ms | Reads off / on |
|---|---:|---:|---:|
| First | 787 / 485 | 3,918 / 4,309 | 1,048,949 / 735,958 |
| Repeat | 288 / 302 | 776 / 3,993 | 368,501 / 458,686 |

Order was identical. Aggregate request reads during repeat reranking
outside exact batches were only 79 / 64. Most extra reads were outside
both bins. Sampled peak anonymous memory was 788 / 988 MiB and repeat-pass
cgroup file refaults were 1.19M / 1.44M. A snapshot of residency every 12
queries can miss page churn between samples. These measurements do not
identify the owner of that additional memory.

This is one paired comparison on an archived tree. The repeat tail rules
out promoting the experiment on this evidence. The cold-open probe excludes
live checkpoint publication and does not establish post-ingestion latency.

### Retained-tree memory observations

Use `ANTFLY_BENCH_RETAINED_MEMORY=1` with the disposable Linux probe.
The worker records a sample at open and after each observation stride,
including the last partial stride of every pass. A sample follows result
teardown. The first pass and repeat share one open database. The observer
measures process anonymous RSS, cgroup file refaults and device reads.
Peak values are sampled and can miss temporary workspaces.

* `ANTFLY_BENCH_RETAINED_ALLOCATIONS=1` also tracks requested bytes through
  the instrumented database allocator. Keep this separate from timing runs.
  The 16 origin counters use the linked allocation probe's eight owner
  scopes, first for 32 KiB–1 MiB and then for larger allocations. Scope
  identifies the operation that allocated the bytes. It cannot determine
  whether a query allocation is still scratch or became persistent state.
  Resource charges, mapped metadata, requested bytes and RSS overlap.
* `ANTFLY_BENCH_RETAINED_CACHE_MIB=128` adds a shared LSM cache. Without it
  this read-only probe has no shared cache. Hold that budget fixed in both
  arms, sample pressure between queries, enable
  `ANTFLY_EXPERIMENT_IO_PRESSURE=1` in both and vary
  `ANTFLY_EXPERIMENT_TRANSIENT_ADMISSION`. Check the first-use bypass and
  reuse counters to distinguish a policy that ran from one that stayed idle.
* `ANTFLY_BENCH_RETAINED_DROP_VECTORS=1` is a diagnostic for clean pages
  read during validation. Use only with a cold, isolated disposable copy.
  The fixture drops exclusive translations after validation. The observer
  advises the kernel to discard clean vector file data before the idle
  interval and verifies a decrease in resident pages. Include the separate
  advice duration when comparing startup. None of these steps reads a
  query or warms a result before measurement.

On the same 3.9M-vector archive, 68 evenly spaced queries, two passes per
open, 6,000 read IOPS and reversed order, the ranges across two runs were

| Limit | Prefix table | First reads | First p95 ms | Repeat p95 ms |
|---|---|---:|---:|---:|
| 2 GiB | Off | 262,689–269,056 | 1,708–1,764 | 398–406 |
| 2 GiB | On | 187,463–189,072 | 1,472–1,587 | 365–398 |
| 3.375 GiB | Off | 114,306–115,292 | 815–838 | 65–69 |
| 3.375 GiB | On | 68,059–68,752 | 702–703 | 65 |
| 5.75 GiB | Off | 51,405–57,220 | 685–793 | 153–398 |
| 5.75 GiB | On | 52,207–53,276 | 682–702 | 177–180 |

The first two limits show a repeatable reduction in first-pass reads.
At the largest limit the ranges overlap. At the end of the repeat with
prefixes on, vector files occupied about 3.2 GiB at the largest limit
and under 400 MiB at 3.375 GiB. Repeat file refaults rose from 491–532 to
207,270–212,451. All arms checked eligibility, archived projected pages
and ordered result digests. These trials isolate a previously built tree.
They exclude concurrent ingestion and do not qualify shipping defaults.

A separate two-pass allocation run used all 408 queries, a 2 GiB
limit and 12-request observation intervals. The first-pass control and
prefix p95 were 706 and 465 ms. Reads fell from 1,112,997 to 724,700.
Repeat p95 was 308 and 290 ms, and repeat p99 was 3,459 and 595 ms.
This reverses the previous repeat-tail result. The instrumented allocator
can change timing and memory layout, so the disagreement remains open.

Both arms retained exactly 569,326,978 requested bytes after each pass,
including 208 MiB in allocations larger than 1 MiB first requested under
query scope. Packed pages used an additional 15.7 MiB outside that ledger.
Sampled anonymous peaks were 870 MiB without prefixes and 840 MiB with
them. This fails to reproduce the earlier 200 MiB gap. It does not rule
out peaks between samples or retention in uninstrumented allocators.

The validation-page experiment ran two pairs in opposite order at
5.75 GiB with packed prefixes. Both passes kept the same ordering.

| Action at open | Additional startup ms | First reads | First p95 ms | Repeat reads | Repeat p95 ms |
|---|---:|---:|---:|---:|---:|
| Retain | 0 | 50,712–51,745 | 674–686 | 26,755–30,956 | 111–187 |
| Discard | 142–143 | 66,948–67,088 | 709–721 | 0 | 65–67 |

Discarding 616,515 clean vector pages let the repeat run from memory
at the cost of more first-pass reads. Do not discard all vector pages
by default. The advice time excludes the diagnostic residency check.

The optional LSM cache changes the lookup path as well as capacity.
Without a shared cache the backend can retain run indexes locally.
For a controlled comparison, set the budget in both arms and measure
the data block hit and miss counts separately from SST index loads and
evictions. The report subtracts opening counts and keeps the last
occupancy in each pass. It also reports complete observation intervals
before the first bypass, excluding the interval in which bypass began.
Cgroup CPU time and full I/O and memory stall times are in microseconds
when available. They cover the worker and observer, so they cannot be
added to request times.

With a shared 128 MiB cache under the 2 GiB limit the read-only probe
already used 123 MiB of that cache at open. In both pressure-admission
runs the first 12 requests accumulated 110,601 block misses before the
first observed bypass. The two passes eventually bypassed 22,300–24,658
blocks. Across all four runs the repeat pass added 28,024 misses and
zero data-block hits. Pressure admission did not resolve the slow start.

| 128 MiB cache | First reads | First p95 ms | Repeat reads | Repeat p95 ms | Sampled peak anonymous MiB |
|---|---:|---:|---:|---:|---:|
| Ordinary | 224,896–227,179 | 18,254–18,767 | 140,808–149,157 | 1,212–1,612 | 544–560 |
| Pressure admission | 225,927–235,649 | 18,231–18,391 | 150,320–156,057 | 1,214–1,532 | 562–613 |

A separate diagnostic took six evenly spaced requests and repeated them
on the same open database, with pressure admission disabled. The instrumented
worker counted successful cache inserts and transient table-index serves
as loads. Each pass excludes open. CPU time is for the cgroup, including
the observer. With six requests use the maximum as a diagnostic only.

| Cache MiB | Index MiB after one query | First / repeat index loads | First / repeat CPU s | First / repeat device reads | First / repeat max ms |
|---:|---:|---:|---:|---:|---:|
| 128 | 120.3 | 15,566 / 3,181 | 78.10 / 16.24 | 24,409 / 14 | 24,930 / 11,174 |
| 384 | 354.5 | 57 / 23 | 3.94 / 1.68 | 24,219 / 41 | 2,056 / 149 |
| 512 | 409.5 | 16 / 0 | 3.63 / 1.51 | 23,959 / 5 | 2,058 / 76 |

At 128 MiB the first query alone loaded 4,858 SST indexes. The first
pass evicted 15,581. At 512 MiB the two passes evicted none. Similar
first-pass physical reads mask large differences in the CPU cost of
reloading indexes. This identifies table-index churn in the constrained
fixture. It does not attribute latency on a larger post-ingestion server
without those counters.

Back on the 68-query schedule, one 384 MiB run recorded 2,060 / 2,096 ms
first / repeat p95, 231,040 / 142,332 reads and 807 MiB peak sampled
anonymous memory. With a 512 MiB ceiling the worker recorded 1,450 /
351 ms, 196,610 / 121,137 reads and 860 MiB peak sampled anonymous
memory. It used 448 MiB of shared cache after each pass, including
409.5 MiB of indexes, loaded 16 SST indexes after open and evicted none.
Only the 512 MiB arm had the extra SST and cgroup instrumentation on
this schedule. Both used the same archive and checked the same rankings.
Treat this as a sizing diagnostic. It does not establish a global default.

### Consolidation at the eight-delta limit

`ANTFLY_EXPERIMENT_TIERED_POSTING_DELTAS=1` lets a normal WAL checkpoint
retain the base and older deltas, combining the newest three or four files
with the captured WAL. It only considers a full chain of compatible native
segments. Input sizes in the selected suffix must be within a factor of
two and fit with the WAL in the base size. Total delta and WAL debt above
three times the base falls back to a full rewrite. The existing tiny-chain
fold, explicit overrides, repair, native row and readiness paths keep
their own policy.

The writer walks winners newest first, resolves patches through all
dependencies, and emits complete values or tombstones. It copies current
scan rows from retiring files. Staging and publication check the complete
source segment sequence. The successor uses ordinary manifest descriptors
and retains the WAL tail. This changes no on-disk encoding.

Build the Linux `install-checkpoint-layout-bench` fixture. For example,
with the Docker volume on `/dev/vdb`, major 253 minor 16, run from the
repository root with `BENCH` set to the binary path.

```sh
python3 scripts/bench/hbc_tier.py "$BENCH" /dev/vdb 253:16 tier4 --batch 4
python3 scripts/bench/hbc_tier.py "$BENCH" /dev/vdb 253:16 planned4 --batch 4 --plan-against tier4/summary.json
python3 scripts/bench/hbc_tier.py "$BENCH" /dev/vdb 253:16 stages4 --batch 4 --plan-against tier4/summary.json --stages-only
```

The synthetic fixture uses 4,096 vectors, 384 dimensions, four-bit HBC,
eight full top-100 comparisons at ten boundaries and after reopen. Nine
equal insert batches follow the initial build. The fixture evicts the
chain before checkpointing and the successor before the first search.
Two control runs bracket two experimental runs. Planned full rewrites
were measured separately using the same binary, query-order proof and
control sizes. They enable deferred patch resolution, overlay, topology,
scan and directory plans together. Time below covers the final build
and publication at 300 read IOPS. The search column covers the next
eight queries. Retained size includes all current posting segments.

| Inserts per batch | Strategy | Written bytes | Retained bytes | Checkpoint reads | Wall ms | Search reads |
|---:|---|---:|---:|---:|---:|---:|
| 4 | Full | 1,509,624 | 1,509,624 | 128 | 398–407 | 65 |
| 4 | Tier | 856,816 | 2,867,510 | 160 | 499–507 | 89 |
| 4 | Planned full | 1,509,624 | 1,509,624 | 69 | 213–218 | 65 |
| 8 | Full | 1,509,624 | 1,509,624 | 164 | 508–512 | 65 |
| 8 | Tier | 1,404,652 | 3,959,652 | 260 | 804–807 | 97 |
| 8 | Planned full | 1,509,624 | 1,509,624 | 92 | 313–317 | 65 |
| 16 | Full | 1,509,624 | 1,509,624 | 187 | 589–592 | 65 |
| 16 | Forced tier | 2,197,746 | 5,547,093 | 377 | 1,185–1,186 | 107 |
| 16 | Planned full | 1,509,624 | 1,509,624 | 96 | 283–294 | 65 |

Use `--force` only to measure a fixed four-delta suffix independently of
the policy, as in the 16-row stress case. The two smaller batches used
automatic selection. All runs preserved order within each workload and
recovered 502 of 800 ground-truth hits. Synthetic recall does not estimate
OfficeQA recall. The tier saves some writes but increases device reads,
retained size and the first search cost. Keep it disabled. Planned full
rewrites deserve a sustained test before a change to defaults.

Use `--stages-only` to select the four flags in the sustained
VectorDBBench `flatten_stages` policy. The planned rows above also
include overlay read-ahead. In six additional runs without that flag,
the four-flag plan still saved 37–41% of checkpoint reads against the
same full controls. At batch sizes 4, 8 and 16 respectively it issued
80, 104 and 110 reads, taking 219–225, 306–315 and 294–302 ms. The
overlay flag saved a further 11–14 operations. Its timing benefit was
inconsistent. The next search used 65 reads in every planned run.
Output size, ordered results and recovery checks matched the controls.
These runs were sequential additions to the original comparison. Test
the four-flag policy under sustained ingestion and require that the
planner actually runs on a published full checkpoint.

### Decoded SST indexes under data-block pressure

The ordinary LSM cache prioritizes table indexes but still charges them
against the same local limit as disposable data blocks. If the indexes
alone exceed that limit, a cold miss can repeatedly decode metadata even
when the file pages are resident.

With `ANTFLY_EXPERIMENT_SST_NAVIGATION=1`, the constructor size limits
non-index entries. Indexes can use otherwise available capacity up to
the smaller of the manager's LSM soft and hard limits and the local
size plus 512 MiB. An unattached cache or a zero budget keeps the
ordinary policy. A data miss can bypass retention instead of displacing
a decoded index. Idle trimming favors disposable entries. The manager
can still reclaim unpinned indexes for aggregate pressure. All entries
retain their existing keys, generation checks and lease accounting.

Both paths now count the lower key and namespace bounds in addition to
the upper ones. Earlier table sizes undercounted these allocations.
`ANTFLY_EXPERIMENT_SST_COMPACT_PREFIXES=1` with navigation also discards
optional per-block prefix Bloom filters after validation. A missing filter
means a possible match. Point filters and table-level filters remain intact.

For the retained procedure above, use a 2 GiB cgroup, 6,000 read IOPS,
`--idle 8 --passes 2` and a fresh cold process per arm. Set
`ANTFLY_BENCH_RETAINED_MEMORY=1`, `ANTFLY_BENCH_RETAINED_STAGE_IO=1`,
`ANTFLY_EXPERIMENT_VECTOR_HASH_PREFIXES=1`, `ANTFLY_EXPERIMENT_IO_PRESSURE=1`
and `ANTFLY_EXPERIMENT_TRANSIENT_ADMISSION=0` throughout. Vary
`ANTFLY_BENCH_RETAINED_CACHE_MIB` and the two flags above.
Compare six evenly spaced queries with stride 1 first. CPU includes the
observer and the load count includes transient SST index handles.

| Local MiB | Policy | Index MiB at end | Index loads, first / repeat | CPU seconds, first / repeat | Device reads, first / repeat |
|---:|---|---:|---:|---:|---:|
| 128 | Pooled | 114.52 | 15,616 / 3,192 | 84.3 / 17.7 | 24,403 / 15 |
| 128 | Navigation | 423.48 | 16 / 0 | 3.6 / 1.5 | 23,793 / 5 |
| 128 | Navigation, compact prefixes | 422.91 | 16 / 0 | 3.9 / 1.6 | 23,766 / 6 |
| 512 | Pooled | 423.48 | 16 / 0 | 3.9 / 1.6 | 23,777 / 6 |
| 512 | Navigation | 423.48 | 16 / 0 | 3.6 / 1.5 | 23,789 / 6 |

The four arms without churn used about 448 MiB in total. The 128 MiB
navigation arm borrowed capacity. Its peak sampled anonymous memory was
816 MiB against 536 MiB for the undersized control. Removing optional
prefix hints saved 0.57 MiB. The larger pooled control is essential for
separating an eviction-policy effect from a capacity increase.

After the six-query screen, repeat with 68 queries and stride 6. Restart
cold for each row of the following table. Run the pair in both orders.
Each row contains two passes over the same query subset, first and repeat.

| Policy in execution order | p95 ms | p99 ms | Request reads | Peak sampled anonymous MiB |
|---|---:|---:|---:|---:|
| 512 MiB pooled | 1,491 / 396 | 4,326 / 4,170 | 188,440 / 120,922 | 832 |
| 128 MiB with navigation | 1,450 / 393 | 4,310 / 4,167 | 188,830 / 119,814 | 831 |
| 128 MiB with navigation | 1,449 / 507 | 4,297 / 3,710 | 196,030 / 120,887 | 849 |
| 512 MiB pooled | 1,381 / 572 | 4,106 / 3,913 | 188,315 / 119,583 | 831 |

All 604 requests across both schedules passed the scope and ordered
result checks against the archived reference for their schedule. Each
68-query arm loaded 16 SST indexes after open and none on repeat.
Correct sizing prevented churn. The navigation policy did not consistently
improve cold p95 over the larger pool at comparable measured occupancy.
Keep the experiments off. These read-only 2 GiB tests cannot establish
latency after ingestion or a change in search quality.

### Checking cache isolation alongside planned checkpoints

Use the same stripped Linux memory-cycle worker and Docker image for
all arms. The controlled schedule writes supplied vectors to a four-bit HBC index
in 128-row batches while probing a separate 5,120-row serving database
every 500 ms. Both databases share the resource manager and LSM cache.
The loader holds a bulk ingest session after the first batch. This
makes ordering comparable and can avoid the repeated full rewrites seen
under continuous ingestion.

```sh
pressure() {
  receipt=$1
  shift
  python3 scripts/bench/passage_pressure.py "$BENCH" "$receipt" \
    --schedule controlled --rows 65536 --queries 40 --route hbc \
    --limit-mib 896 --rate 300 --image "$IMAGE" "$@"
}
pressure plain.json
pressure plan.json --control plain.json --enable FLATTEN_STAGES
pressure both.json --control plain.json --enable FLATTEN_STAGES --enable SST_NAVIGATION
pressure nav.json --control plain.json --enable SST_NAVIGATION
```

Inspect each receipt and exit status. A skipped arrival fails the run.
Only a matched control with sustained device reads and refaults qualifies
for the treatment comparison. Compare ordered hits through settlement
and reopen, exhaustive recall, device counters, memory and convergence.
A configured policy can be bypassed. The experimental worker reports
the live cache limit and usage and emits per-publication counters even
when ReleaseFast removes info logging. A full planner result requires
positive scan, topology and directory calls and bytes on the same
published full checkpoint. Delta and compacted delta counts are separate.
The counters cover the process lifetime, including close. Inspect the
event order to establish whether a publication occurred during ingestion.

At 300 read IOPS with 896 MiB, the four runs produced these results. The serving p95 covers the separate active database. The last four columns measure the newly indexed database.

| Configuration | Searchable s | Rows/s | Load reads | Served / skipped | Serving p95 ms | First p95 ms | Settled p95 ms | Reopened p95 ms | Repeat p95 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Pooled | 97.49 | 672 | 25,826 | 195 / 0 | 105.1 | 2400.5 | 1796.2 | 1307.6 | 9.0 |
| Planner requested | 87.00 | 753 | 22,459 | 175 / 0 | 104.3 | 2197.6 | 1591.8 | 1187.6 | 9.4 |
| Planner requested with navigation | 139.13 | 471 | 38,452 | 279 / 0 | 98.5 | 2401.8 | 1704.5 | 1300.2 | 10.0 |
| Navigation | 77.65 | 844 | 19,997 | 156 / 0 | 109.1 | 2391.2 | 1614.5 | 1208.0 | 10.0 |

All 805 scheduled serving queries completed without skips or errors. The four builds returned
identical ordered results, including after maintenance and reopen.
Exhaustive synthetic recall was 556/800 at 20 and 2,707/4,000 at 100.
Each run published two full checkpoints totaling 44,579,875 bytes.
Neither planner arm recorded any page, scan or directory advice. This schedule builds initial
bases and does not require a rewrite over populated predecessors. The driver rejected both
planner results as unverified. No arm evicted a table index, with roughly
11 MiB retained. This fixture tests concurrent serving and recovery,
but cannot establish the benefit of retaining hundreds of MiB of indexes
or planning a rewrite over existing segments.

The combined arm issued 12,626 more load reads than the control.
At the device cap this costs about 42 seconds, close to the 41.6-second
convergence difference. One run per arm cannot attribute that difference
to the flags. A sustained test needs a populated base and incremental
updates, with evidence of both cache churn and a planned full rewrite.

### Locating the residual device reads

The Linux test worker partitions the existing single-request
`ANTFLY_BENCH_RETAINED_STAGE_IO=1` measurements at synchronous boundaries.
Nested location and payload work leaves the rerank bucket. Exiting a
nested scope restores its parent. The observer checks that stage reads
and bytes sum to the device totals. Older three-bucket receipts remain
readable on their own. The comparator rejects mixed layouts.

The following additional cold process repeated the 68-query pooled
control. Its 136 ordered results matched the reference. These are cgroup
device charges during each interval, including concurrent helper I/O.
They do not identify individual files.

| Stage | First reads | Repeat reads | First MiB | Repeat MiB |
|---|---:|---:|---:|---:|
| Document filter | 1 | 0 | 0.0 | 0.0 |
| Map constraints to vector IDs | 1,403 | 0 | 196.8 | 0.0 |
| Traversal and route selection | 109,347 | 92,772 | 2194.6 | 1500.5 |
| Rerank outside payload reads | 46,345 | 4 | 181.1 | 0.0 |
| Vector payloads | 10,842 | 10,495 | 67.7 | 66.0 |
| Hit identity and ordinal resolution | 5,609 | 5,010 | 233.7 | 157.3 |
| Projected document loads | 6,481 | 6,214 | 173.5 | 101.0 |
| Remaining request work | 11,857 | 11,631 | 79.3 | 45.4 |

Traversal and route selection accounted for 57.0% of 191,885 first-pass
reads and 73.6% of 126,126 repeat reads. The profile averaged 2,048
leaves explored and 154 rerank candidates per query in both passes.
Rerank reads outside payload fetching fell from 46,345 to four. The
traversal interval still incurred 92,772 reads on repeat. Drill into
routing, posting validation and reading selected leaves separately
before changing quantization or effort.

The instrumented process measured 993 / 604 ms p95. Additional device
sampling changes timing, so compare the cache policies using the
matched runs above. All results here are diagnostics. Qualification
immediately after ingestion with shipping defaults remains open.

### Full HBC rewrites over a populated base

Use the Linux memory-cycle worker and an idle VM. The seed counts toward
`--rows`. The measured load starts after publishing a populated native
base. It appends the remaining rows, waits for searchable convergence,
then joins a full checkpoint at the stable tip. The serving DB continues
its 500 ms schedule through publication. After that, the benchmark queries
the new generation before and after maintenance, reopens and repeats.

```sh
seeded_pressure() {
    python3 scripts/bench/passage_pressure.py "$BENCH" "$@" \
        --rows 65536 --seed-rows 61440 --schedule controlled --route hbc \
        --queries 20 --rate 300 --limit-mib 896
}
seeded_pressure plain.json
seeded_pressure plan.json --control plain.json --enable FLATTEN_STAGES
seeded_pressure inputs.json --control plain.json --enable FLATTEN_STAGES --enable FLATTEN_SCAN_INPUTS
seeded_pressure nav.json --control plain.json --enable SST_NAVIGATION
seeded_pressure page.json --control plain.json --enable FLATTEN_PAGE_PLAN
```

Inspect each exit status. A receipt with `no_planned_full_publication`
does not establish the three-stage policy ran. The topology-only arm
independently requires positive page calls and bytes on one full
publication. The seeded receipt excludes initial and final shutdown
publications. The `rewrite` interval is nested inside `load` and includes
concurrent serving. It reports explicit consolidation time and device
charges separately from automatic work that ran before catch-up. Do not
add its counters to the outer interval. Time through publication includes
checkpoint work that time to searchability excludes.

For a short correctness check, set
`ANTFLY_BENCH_PASSAGE_SCHEDULE=check-seed` on
`zig build antfly-memory-cycle-test`. It checks eight interleaved filters
over 6,144 seed rows and 2,048 inserts. All 100 IDs and scores must match
before and after the rewrite and after reopen. In an isolated Linux
cgroup with a populated device counter, also set
`ANTFLY_BENCH_DENSE_IO_DEVICE` and `ANTFLY_BENCH_RETAINED_STAGE_IO=1`
to validate that the traversal subintervals balance with device totals.
This extra instrumentation runs outside the timed pressure arms.

### Seeded checkpoint comparison at 300 read IOPS

One run per configuration, with 4 vCPUs, 896 MiB of cgroup memory,
no swap, 768 dimensions, four-bit cosine HBC and effort 0.50. Throughput
counts only the 4,096 new rows through searchable convergence. Load reads
also include the explicit rewrite. Serving p95 measures the separate
5,120-row database. First and repeat p95 use 20 queries each on the new
65,536-row database. Peak anonymous memory is the largest sampled value.

| Policy | Rows/s | Rewrite ms | Rewrite reads | Load reads | Served | Serving p95 ms | First p95 ms | Repeat p95 ms | Peak anon MiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Control | 813 | 2222 | 684 | 2,165 | 15 | 126.3 | 2301.6 | 12.4 | 717 |
| Three stages requested | 887 | 2044 | 617 | 1,962 | 14 | 124.3 | 2085.5 | 11.5 | 686 |
| Plus scan inputs | 867 | 2016 | 617 | 1,981 | 14 | 117.5 | 2400.4 | 13.0 | 713 |
| SST navigation | 809 | 2243 | 684 | 2,164 | 15 | 218.2 | 2299.2 | 11.9 | 719 |
| Topology only | 791 | 1992 | 617 | 2,100 | 15 | 217.2 | 2296.0 | 13.0 | 714 |

All 73 scheduled serving requests completed without skips or errors.
Each configuration published one full 41,105,024-byte checkpoint
inside the measured rewrite, about 10,035 bytes per inserted row.
All five returned identical ordered results through maintenance and
reopen. Synthetic exhaustive recall was 274/400 at 20 and 1,362/2,000
at 100. These fractions describe the generated fixture only.

All three planner configurations issued 15 topology hints covering
2,084,864 bytes. Scan and directory advice stayed at zero, including with
additional scan inputs. Both combined configurations failed the explicit
three-stage coverage check. The navigation control recorded no index
evictions, so this workload cannot establish a retention benefit either.

Topology alone reproduced the reduction from 684 to 617 reads (9.8%).
The device read 35,995,648 bytes in each rewrite interval. With topology,
the rewrite took 1.99 s versus 2.22 s. The 67 operations saved at
300 IOPS account for about 223 ms of that 230 ms difference. The inserts
were searchable in 5.18 s versus 5.04 s, before the measured rewrite.
Through publication the times were 7.17 s versus 7.26 s. No change to
defaults is justified by these single runs. The first-query distribution
remains far slower than the repeat pass.

The timed synthetic worker had SHA-256
`74600f5d26676b1a1c05516483f9eb288529c05f115d9daeb599ed631d0d5589`. The small
`check-seed` regression needed a separate correction for the two extra
documents when dividing 8,192 rows into ten groups. The timed
`controlled` schedule uses its ordinary per-hit eligibility checks and
does not execute that assertion.

The short Linux check initially used the page allocator for persistent
DB objects. The cgroup recorded an OOM kill at 896 MiB. The same check
passed at 4 GiB. After switching to the timed fixture's process allocator,
both `check-seed` and `check-flat-seed` passed at 896 MiB in a stripped
debug build. The latter sets `centroid_directory_mode` to `flat_exact`
for this check only. Automatic routing normally bypasses that path on
8,192 rows. The five timed runs already used the process allocator.

With stage tracing enabled, the flat check recorded one persisted
centroid lookup, eight admission scopes and eight ordered-read scopes
on each open. Device reads and bytes summed to the measured interval
on both opens for both routing modes. Ordered results matched across
publication and reopen within each mode. This validates counter coverage.
It does not compare retrieval quality across routing modes.

### Can a synthetic index reproduce the retained posting bottleneck?

Use one caller with `--trace-stages` to partition the cgroup I/O at the
same search boundaries as the retained worker. Each pass must reconcile
both device operations and bytes with all four quarter intervals. The
observer also records cumulative SST index loads, hits and evictions.
The scan and ordered-read counters require an actual flat frontier in
the controls. An ordinary mapped comparison must record scan admission
and no ordered reads. A small tree that takes another route cannot pass.

```sh
python3 scripts/bench/passage_fixed_tree.py "$BENCH" pressure-flat \
  --rows 262144 --queries 20 --rate 6000 --trace-stages --clone-storage \
  --limit-mib 6144 --hold-mib 5488 --arms control mapped resident16 control
```

The generated 768-dimensional, four-bit cosine index used automatic
routing at effort 0.50. Each arm reopened a cold copy of the same tree.
In a separate process without ballast, the first and second p95 were
178 and 14 ms. With 5,488 MiB of ballast, the following 20-query passes
matched every ordered ID and score. The mapped arm disabled
`ANTFLY_EXPERIMENT_ORDERED_POSTING_READS` and retained normal checksum
verification.

| Arm | First reads | Repeat reads | First p95 ms | Repeat p95 ms |
|---|---:|---:|---:|---:|
| Control | 30,433 | 28,267 | 599 | 403 |
| Mapped | 23,529 | 20,005 | 407 | 399 |
| Resident 16 MiB | 87,921 | 84,969 | 985 | 811 |
| Control repeat | 72,329 | 64,927 | 901 | 705 |

The first control failed the sustained read-volume gate. The fixture
visited 1,092 leaves per query, versus 2,048 in the retained diagnostic.
The SST index had zero evictions. This is a diagnostic comparison only.
The seed reached searchable convergence in 67.46 seconds. All 135
scheduled searches against the separate active index completed.

A prior seed at 5,552 MiB of ballast during probing reached searchable
convergence in 62.21 seconds with all 125 serving arrivals completed.
The first control issued 133,000 reads. The 128 MiB residency arm
triggered a cgroup OOM kill. That series has no closing control. Changing
the memory envelope and rebuilding the tree prevent a paired comparison
between series. Both used worker SHA-256
`fadffc7fe40d529a808c27a002f28801803e8308662326e6aff4045ec110aa5e`.

### Flat posting reads on the retained generation

The fixed-tree diagnostic used a cold process per arm, 4 vCPUs, 2 GiB
with no swap, a 512 MiB LSM maximum and 6,000 read IOPS. The common
settings were vector hash prefixes and I/O pressure enabled, transient
admission disabled, maintenance counters enabled and search stage
accounting enabled. Open took 13.3 seconds per arm, followed by eight
idle seconds. Each process ran the same 68 evenly spaced queries twice
at effort 0.50, sampling pages every six queries. All 544 responses
passed eligibility, projection and ordering checks against the reference.
This diagnostic measures DB searches on an existing index. Full ingestion
and end-to-end API latency are separate qualification steps.

| Arm | Pass | Device reads | MiB read | p95 ms | p99 ms | Final DB anon MiB |
|---|---|---:|---:|---:|---:|---:|
| Control | First | 186,481 | 2,940 | 1,461 | 4,185 | 819 |
| Control | Repeat | 96,726 | 1,653 | 380 | 4,047 | 823 |
| Resident 128 MiB | First | 221,259 | 3,234 | 2,075 | 4,479 | 996 |
| Resident 128 MiB | Repeat | 124,003 | 1,870 | 494 | 4,113 | 997 |
| Adaptive | First | 195,611 | 3,107 | 1,536 | 4,395 | 869 |
| Adaptive | Repeat | 123,412 | 1,797 | 612 | 4,310 | 869 |
| Control repeat | First | 187,340 | 2,940 | 1,487 | 4,280 | 824 |
| Control repeat | Repeat | 123,971 | 1,791 | 405 | 3,818 | 885 |

In the two initial control passes, the ordered-read scopes accounted for
18,372 and 18,074 reads, centroid loading for 4,893 each, and scan
admission for 563 and 554. The rest of traversal accounted for 79,137
and 78,820. These are exclusive cgroup intervals, including any concurrent
workers. The device need not issue one request per application read.
For example, the first control made 16,545 logical ordered reads within
1 MiB windows. Adaptive sizing selected 256 KiB on all 68 frontiers in
each pass. Neither treatment beat both controls. Keep the settings
experimental. The worker SHA-256 was
`b3b7446bb0bd7c18cc3cfd84aa7371754d57e97e8f5ba4f36dbcbcb250c069fe`.

### Distinguishing singleton lookup costs from ordered base reads

On Linux test workers, set `ANTFLY_BENCH_RETAINED_STAGE_IO=1` and
`ANTFLY_BENCH_LEAF_LOOKUPS=1` on both sides of a comparison. The worker
samples per-thread input charges and major faults on entry and exit of
native handle lookup. It counts one-entry directories separately from
multi-entry directories. A singleton normally represents a posting in a
delta, though a very small base can also have just one entry. These
measurements exclude subsequent scoring and can overlap device stages.
Use them to localize work. Do not add them to physical device reads.

Use `ANTFLY_EXPERIMENT_DELTA_POSTING_READS=1` to exercise bounded
positional reads for mapped singleton directories. The search checks the
directory identity against the pinned generation and borrows the retained
segment that owns the handle. Allocation pressure, unavailable positional
I/O, large entries and separate projection planes retain mapped access.
Reading bytes into the kernel cache confers no integrity or visibility
proof. Ordinary scoring still verifies the posting and applies filters.
Require positive singleton read counts before crediting this switch.

For a separate comparison, disable lookup sampling in all arms and set
`ANTFLY_EXPERIMENT_ORDERED_POSTING_READS=1` together with
`ANTFLY_EXPERIMENT_WINDOW_POSTING_READS=1`. The existing ordered reader
plans at most 256 probes ahead. Each later batch starts after the current
stopping proof, within the original admitted frontier. The test leaves
the leaf budget, scoring order, tie breaks, verification and cancellation
checks in place. Compare to the standard ordered path and to
`ANTFLY_EXPERIMENT_ORDERED_POSTING_READS=0`. For a generated tree,
use `--trace-stages --arms control window256 mapped control`. A window
comparison requires multiple ordered-read scopes per query on average
and actual ordered calls. Smaller trees may never exercise the split.

### Singleton result on v0.3.x

The same 68-query schedule identified 27,079 singleton and 112,185
multi-entry lookups per pass. In the first control pass, the singleton
lookups accounted for 282.5 MiB of 301.1 MiB of thread-charged input
during lookup and decoding. This share excludes scoring and ordered
prefetch. It cannot be applied to total physical reads.

| Arm | First reads | First p95 ms | Repeat reads | Repeat p95 ms |
|---|---:|---:|---:|---:|
| Control | 194,686 | 1,536 | 120,834 | 388 |
| Singleton reads | 192,823 | 1,508 | 120,183 | 531 |
| Control repeat | 193,516 | 1,545 | 120,431 | 376 |

The worker issued 4,322 direct singleton reads on the first pass and
3,282 on repeat. The selected byte and call totals matched the logical
read markers. All 408 responses across the three arms matched the
reference. The first-pass reduction compared with the closer control
was 693 device reads, 0.36%. The higher repeat latency and small read
difference give no basis for enabling the switch. Worker SHA-256
`a32ec317be686a8d0910fe0997693a136bf2dbd4cf9950f4ba52cb536ff0345a`.

### Checking filtered search before comparing posting reads

Use the same branch and storage generation to create the database and
measure it. A read-only open cannot repair missing replay progress.
For example, v0.3.x stores a scalar cursor and can use a checkpoint
sidecar. Main requires a v2 progress record. On an older 3.9M-row tree,
six diagnostic requests on main found a current ANN and a covering text
index, but no text cursor or journal proof of the gap. All six resolved
the predicate by scanning the primary store, taking 61.2 seconds in
aggregate. The results matched. Those timings cannot establish the cost
of posting traversal.

Set `ANTFLY_BENCH_RETAINED_STAGE_IO=1` with the matching test worker and
driver. The driver checks the new `primary_scan` counter before releasing
the next request. Even a fully cached scan disqualifies a posting trial.
The offline report still accepts complete older stage layouts separately.
They cannot show whether a scan occurred. The reopen test on main removes
only the text progress proof and checks both paths against the same tenant
and numeric filter.

### Bounded read windows on the v0.3.x archive

The 2 GiB, 6,000 IOPS screen used the same 68 queries and two passes
per cold process as the earlier singleton study. All 544 responses
matched the ordered reference and scope. The window arm issued eight
ordered scopes per request. Mapped access issued none.

| Path | First reads | First p95 ms | Repeat reads | Repeat p95 ms |
|---|---:|---:|---:|---:|
| Ordered control | 194,827 | 1,477 | 121,019 | 401 |
| 256 leaves | 190,483 | 1,466 | 116,787 | 401 |
| Mapped | 175,852 | 1,467 | 85,795 | 256 |
| Ordered control repeat | 192,676 | 1,440 | 120,524 | 368 |

Mapped access reduced reads in both passes. Both treatments landed
inside the control range for first-pass p95. This is an isolated read
experiment on the existing tree. The worker SHA-256 was
`912903fee2f5793aa0bee02b61e913d940cd68e661580a7c9121ae9409f227b5`.

### Calibrating the generated tree

```sh
python3 scripts/bench/passage_fixed_tree.py "$BENCH" calibration \
  --rows 524288 --queries 24 --trace-stages --rate 6000 \
  --limit-mib 6144 --hold-mib 5248 --clone-storage \
  --arms control window256 mapped control
```

The 768-dimensional four-bit seed acknowledged in 93.4 seconds and
became searchable in 153.3 seconds. A separate 5,120-row serving index
completed 307 concurrent searches with no skips. All four probe arms
preserved ordered IDs and scores. The second control returned 7,304 of
78,033 posting pages on repeat, below the 10% turnover gate. Keep this
fixture diagnostic only.

Compare `posting_profile` across both passes before extrapolating.
Each control visited 2,048 leaves per query. The generated controls
issued 121–147 MiB of logical ordered reads per query. The retained
controls issued 15–16 MiB. Device reads in the remaining traversal
interval averaged 4,854–11,629 versus 1,133–1,152 per query. Logical
bytes overlap device activity and must be reported separately. The
smaller windows reduced generated first-pass p95 to 872 ms from
2,029–3,198 ms. The retained measurements did not reproduce that gain.

### All frozen queries on the retained v0.3.x tree

The same v0.3.x worker ran all 408 queries in order, twice per policy,
with a fresh process and cold file-cache start for each policy. This
worker predates the new primary-scan detector. The setup retained the
2 GiB limit, 512 MiB cache and 6,000 read IOPS. All 1,632 responses
passed the archived scope, projection and ordered-result checks.

| Path | Pass | Reads | MiB | p50 ms | p95 ms | p99 ms | Max ms |
|---|---|---:|---:|---:|---:|---:|---:|
| Ordered | First | 697,347 | 7,644 | 211 | 483 | 3,419 | 4,524 |
| Ordered | Repeat | 397,491 | 4,982 | 94 | 302 | 3,089 | 4,022 |
| Mapped | First | 666,853 | 7,196 | 204 | 424 | 4,090 | 4,481 |
| Mapped | Repeat | 329,624 | 4,361 | 90 | 210 | 419 | 4,111 |

The first pass used 4.4% fewer reads with mapped access. Its p95 fell
12% while p99 rose 20%. On repeat, reads fell 17% and p95 fell 30%.
Each policy ran once. The 68-query subset has a different mix of cold
and warm accesses and gives a different estimate of the tail. Treat
it as a screen. These measurements do not include writes, API arrival
scheduling or post-ingestion reclamation.

### Linux base posting policy after ingestion

Linux now uses mapped base posting reads by default. Use
`ANTFLY_EXPERIMENT_ORDERED_POSTING_READS=1` to restore the previous
ordered policy before opening a generation. For a fixed tree run
`--trace-stages --arms control shipping mapped control`. The control
and its single-factor variants explicitly enable ordered reads, mapped
forces them off, and shipping inherits the binary's default. Check that
the last two policies reach scan admission without ordered windows or
ordered I/O, and compare the full ordered results.

Two fresh v0.3.x runs at `6ab8a77a0f` used the same Linux ARM64 binary,
4 vCPUs, 8 GiB of RAM and a 6,000 read IOPS cap. Each run reached
3,901,463 searchable rows, skipped no scheduled searches and reproduced
its own 408 dense rankings in each of three passes after restart.

| Metric | Ordered | Mapped |
|---|---:|---:|
| First dense p95 / p99, ms | 2,511 / 4,392 | 1,121 / 1,701 |
| Dense phase device reads including background work | 1,689,594 | 900,370 |
| Dense recall@20 | 26.96% | 26.21% |
| Concurrent search p95 during ingestion, ms | 251 | 293 |
| Rows/s through readiness | 908 | 929 |

The choice favors the lower dense p95 on both the fixed tree and the
fresh runs. Concurrent p95 was higher on the fresh mapped run, and the
fixed tree's first-pass p99 also rose. The fresh trees matched only
53 of 408 ordered dense page lists across builds. A full checkpoint
overlapped the start of the ordered dense pass, while the mapped run's
last checkpoint was a delta that finished earlier. These differences
limit causal attribution. Neither fresh run met the 795 ms dense p95
target. Keep ingestion and steady-state latency as separate gates.

### Distinguishing filter lookup from traversal on one tree

The two-copy and three-copy layouts differed in 408 searches after the
mapped load. Respectively, 4 of 138 and 66 of 270 took over 795 ms. The
saved wall times cannot identify which stage caused that difference.
Use this generated fixture to vary the lookup policy while holding the
indexed tree, query vectors and result checks fixed.

From `zig/` on Linux, build once and keep each run's output separate.

```sh
zig build install-memory-cycle-bench -Doptimize=fast -Dstrip=true
ANTFLY_BENCH_MEMORY_FILTERED=1 \
ANTFLY_BENCH_MEMORY_INTERLEAVED=1 \
ANTFLY_BENCH_MEMORY_TRUTH=1 \
ANTFLY_BENCH_MEMORY_LAYOUT=replicated \
ANTFLY_BENCH_MEMORY_ROWS=66560 \
ANTFLY_BENCH_MEMORY_CYCLES=1 \
ANTFLY_BENCH_MEMORY_TRANSITION_QUERIES=192 \
zig-out/bin/memory-cycle-bench --require-no-skips >layout.log 2>&1 &&
python3 ../scripts/bench/passage_layout_probe.py <layout.log
```

Each of 32 query vectors runs against six equally selective filters.
Four select one in three rows locally and two select one in two. Each
selects 10% overall. In `replicated`, copies of a source share coordinates
but have distinct keys and visibility. Use `matched` for the same workload
with independent row vectors. Separately set
`ANTFLY_BENCH_MEMORY_MAPPING_SLOTS=32` to stress the cache throughout the run.
At 1,920 positions per aligned window, 32 slots cannot span 66,560 rows.

The fixture compares the configured ordinal cursor with the alternate
setting of `ANTFLY_EXPERIMENT_ORDINAL_INTERLEAVED` in A–B–B–A order.
The wider setting admits sorted batches spanning up to three positions
per selected ordinal. The last two opens reverse the six filters within
each wave. Each open gets a fresh database handle and cache, then runs
a warm repeat. Kernel cache and allocator state survive these opens.
The three earlier passes measure post-indexing, idle and a no-op intervention.
The worker checks eligibility, projections, ordered IDs and scores
against the initial search and computes recall@10 against exhaustive
cosine within each filter. Compare policies within one run. Each new
process builds its own tree. Use `on_miss` to see requests with at least
one uncached ordinal even when fewer than 5% of requests miss. Each
pass reports process-wide reads, faults and anonymous memory when
available. These include concurrent work.

For a retained database, enable `ANTFLY_BENCH_RETAINED_STAGE_IO=1`
and add `--layout /private/layout.json` to `passage_retained_pressure.py`.
The private object contains `plan_sha256` for the exact plan bytes and
a `copies` array of 2 or 3 in full plan order. The observer applies the
worker's subsampling and requires at least ten requests in each group.
Keep the manifest and worker receipts on the data host. Use the
comparison report for aggregate counts and stage I/O. Each
`over_without_*` count subtracts one measured stage from each request
before testing the threshold. Timers can nest. These optimistic bounds
do not predict the effect of a change to the engine.

With at least 40 selected requests, the layout observer also reports
`by_position` for each pass. Compare reads per request in `first_quarter`
(the first quarter rounded down) with `remainder` to distinguish initial
faults from costs throughout the pass. Both groups must have at least
ten samples and their device totals must reconcile with the whole pass.
The cohort boundaries follow request order after subsampling. Compare
the same positions across passes to control for differences in query mix.

The older 2 GiB mapped replay recorded 213,531 reads in reranking outside
the exact payload read calls, then 61 on repeat. That accounts for 63%
of the 337,229 fewer reads on repeat. The mapping interval accounted
for just 1,066 fewer. The new worker separates `vector_location` from
`rerank` once per batch, covering vector-block lookup and preparation of
payload requests. Device charges during the interval can include other
work. Historical receipts cannot distinguish these intervals. Compare
only workers with the same stage counters.

On a fresh process with the same archived tree and mapped postings, the
split worker reproduced the archived order for all 408 queries and their
repeat. The run used four CPUs, a 2 GiB process cgroup, a 512 MiB cache
setting, 6,000 read IOPS, a stride of 12 and an eight-second idle period.
Vector hash prefixes and I/O pressure detection were enabled, with
transient admission off. This is a retained embedded diagnostic.

| Interval | First pass reads | Repeat reads |
|---|---:|---:|
| Traversal | 274,924 | 187,609 |
| Vector location and request preparation | 195,363 | 7 |
| Other external reranking | 18,193 | 54 |
| Exact batch payload | 61,663 | 62,833 |
| All request stages | 657,724 | 336,439 |

Location accounted for 91.5% of the new first pass's 213,556 external
reranking reads outside the payload interval. The first 102 queries
incurred 54,157 location reads and the remaining 306 incurred 141,206.
Both replication groups incurred about three location reads per reranked
candidate. Repeat location spans fell from 786 to 34. Repeated queries
can skip lookup altogether, so the reduction alone cannot establish
file residency. First and repeat p95 were 481 and 237 ms. At p99 they
were 4,016 and 618 ms. Eleven first-pass requests exceeded 795 ms, and
eight would still have exceeded it after subtracting all measured rerank
time per request. Investigate traversal alongside lookup for that tail.

#### Reference lookup under memory pressure

On the same tree, a 68-query screen selected every sixth request, with
two passes and memory samples every six requests. Each row ran in a new
process under the limits above. All rows used hash prefixes. The two
groups used different executables. Each group has its own control.

| Worker and extra setting | First location reads | Total first reads | Total repeat reads | First / repeat p95 ms |
|---|---:|---:|---:|---:|
| Original control | 43,570 | 175,796 | 85,469 | 1,688 / 308 |
| Resident digest metadata | 49,618 | 299,603 | 157,492 | 3,889 / 797 |
| LSM cache set to 320 MiB | 44,912 | 229,753 | 144,422 | 2,342 / 921 |
| Both changes | 53,827 | 554,493 | 392,097 | 2,508 / 2,035 |
| New control | 43,382 | 175,038 | 84,784 | 1,652 / 275 |
| Include small blocks | 43,145 | 175,245 | 85,522 | 1,566 / 419 |
| Compact reference column | 35,766 | 177,521 | 108,318 | 1,487 / 552 |

Repeating the full 408-query schedule with the new worker and the column
reduced location reads from 195,363 to 159,856 compared with the original
worker. First-pass traversal increased from 274,924 to 305,440 reads.
Total reads rose to 660,813 on the first pass and 378,190 on repeat.
First-pass p95 fell from 481 to 417 ms, with 11 requests above 795 ms
in each run. Repeat p95 rose from 237 to 288 ms. Opening took 13.33 s
and 13.75 s respectively. Sampled directory charges grew by 57.7 MiB.

All 2,584 responses across the nine runs passed the eligibility, projection
and ordering checks. The shorter screen included six requests over 795 ms
in each control. Use the full schedule for tail comparisons. These single
runs cannot establish statistical significance or the effect during live
ingestion. Neither extra lookup option reduced overall reads in the screen.
Keep both off by default.

In a local ARM64 Linux screen with four CPUs, a 3 GiB limit and no IOPS
cap, all 11 passes agreed within each of four runs. At normal capacity
the replicated layout resolved 96.8–96.9% of positions from cache on
reopen and all on repeat. Across the two orders, just nine of 256
three-copy requests per cursor missed. Mean resolution time on those
requests fell from 8.94 to 3.48 ms with the wider cursor. Overall
reopen p95 moved from 6.56 to 6.60 ms forward and 5.38 to 5.58 ms
in reverse. With 32 slots, overall p95 fell from 13.76 to 8.13 ms and
14.43 to 9.78 ms respectively. A separate overflow run with
`ANTFLY_EXPERIMENT_ORDINAL_WINDOW_PREFIX=1` achieved 92.3% coverage
on warm repeats in both orders. These runs exercised cache capacity
and CPU work. None of the reopened passes incurred major faults.
Keep both switches experimental.

### Centroid routing and posting budgets

From `zig/` run the standalone test on generated inputs.

```sh
zig test -OReleaseFast -fstrip --dep antfly_tile \
  -Mroot=lib/vector/src/centroid_routing_bench.zig \
  -Mantfly_tile=lib/tile/src/mod.zig --test-filter 'centroid routing'
```

The benchmark uses the branch's float32 dot product and the cosine
four-bit RaBitQ codec. The 768-dimensional INT8 codes are only for
centroids and the routing query. No new persistent fields are written.
The first screen rotates four routing policies over 48 queries and
40,000 centroids, retaining 2,048 leaves per query. `overlap` measures
membership. The refined mode also checks exact order and score equality.
It uses the kth upper distance endpoint, then refines candidates whose
lower endpoint can compete, including ties. The residual bound uses
floating-point slack tested against all 1.92 million reference distances.
Production use would need a rounding proof across supported kernels.

| Routing mode | Native main p95 | Native v0.3.x p95 | Linux main p95 | Selected leaves in common |
|---|---:|---:|---:|---:|
| Float32 | 2.73 ms | 2.70 ms | 3.12 ms | 98,304 / 98,304 |
| INT8 | 1.54 ms | 1.52 ms | 1.63 ms | 97,451 / 98,304 |
| INT8 with exact refinement | 3.25 ms | 3.15 ms | 3.35 ms | 98,304 / 98,304 |
| Coarse groups then refinement | 1.41 ms | 1.37 ms | 1.77 ms | 63,063 / 98,304 |

Native and Linux both used ARM64. The Linux container had four CPUs and
3 GiB of memory. The compact codes with scale and residual total 31.04 MB.
Exact refinement keeps the 123.04 MB reference directory too and rescored
18.4% of centroids. The approximate two-level policy visits the nearest
quarter of contiguous 64-leaf groups, rounded down, or enough to supply
the requested budget. Excluding the other groups lost too many candidates.

The second screen uses 4,096 synthetic leaves with 16 rows each and
48 held-out queries. It repeats the same seeded directions with two
levels of within-leaf noise. Both eligibility masks select 12.5% of rows.
One selects two per leaf, the other selects all rows in one leaf of eight.
Assume the masks are available and verified. Collect up to 154 four-bit
candidates for exact reranking. Compare with exhaustive filtered cosine
at 20 and 100. `changed` counts requests with different ordered top-100 IDs
or scores from the same-budget float32 route. `changed_full` compares
against the 2,048-leaf float32 route. Report logical nonempty postings
as `fetched`. This in-memory experiment omits the cost of creating masks,
disk access and hydration.

| Tight leaves, scattered eligibility | Nonempty postings/query | Recall@20 | Recall@100 | Changed vs full |
|---|---:|---:|---:|---:|
| Float32, 2,048 | 2,048 | 100% | 99.31% | 0 / 48 |
| Float32, 1,024 | 1,024 | 99.48% | 97.19% | 25 / 48 |
| INT8 with adaptive reranking | 1,312 | 100% | 99.15% | 8 / 48 |
| INT8 with shortlist stability | 1,920 | 100% | 99.31% | 0 / 48 |

The adaptive policy tests successive doublings from 256 to 2,048 and
stops when at least 98 of the top 100 survive. Repeated reranks cost
472 exact scores per query on average in this case. Checking turnover
of at most two candidates in the four-bit shortlist reranks just once.
With dispersed vectors both adaptive policies used the entire budget.
The 1,024-leaf float32 policy fell from 87.10% to 68.69% recall@100
there. Filter-first routing with a budget of 256 nonempty leaves changed
one tight and 27 dispersed results out of 48 under clustered eligibility.

The same-budget refined route preserved every ordered result across
both masks and both spreads. The other policies are approximate. Keep
the serving path and public effort unchanged. Time the full query on a
retained generation before interpreting fewer probes as saved device I/O.

### Separating posting refaults from allocator retention

Use the retained worker with a fixed cache size. Set
`ANTFLY_BENCH_RETAINED_DOMAIN` to select the allocator under observation.
This setting affects only the embedded fixture. It does not change the
server allocator. Use a fresh process on the same disposable database
for each arm. Record the executable hash and retain the receipts privately.

| Domain | Small allocations served from slabs | Large allocations |
|---|---|---|
| `control` | None | Process allocator |
| `owner` | Database, LSM cache and requests | Process allocator |
| `cache` | LSM cache only | Process allocator |
| `request` | Request only | Process allocator |
| `request_pages` | Request only | Page allocator for request overflow |

The cache domain requires a positive cache budget. Slabs cover eligible
allocations through 32 KiB. The allocator outlives the database and cache,
including for requests that leave retained state. Small unused slabs can
stay available between queries. Closing the owner must release them all.

For a first comparison, export the device and fixture settings from the
retained probe above and run the following inside the isolated worker.
Use a different private output for each arm.

```sh
ANTFLY_BENCH_RETAINED_CACHE_MIB=512 \
ANTFLY_BENCH_RETAINED_DOMAIN=control \
ANTFLY_BENCH_RETAINED_ALLOCATIONS=1 \
ANTFLY_BENCH_RETAINED_STAGE_IO=1 \
ANTFLY_EXPERIMENT_VECTOR_HASH_PREFIXES=1 \
ANTFLY_EXPERIMENT_COMPACT_VECTOR_REFERENCES=0 \
ANTFLY_EXPERIMENT_IO_PRESSURE=1 \
ANTFLY_EXPERIMENT_TRANSIENT_ADMISSION=0 \
python3 scripts/bench/passage_retained_pressure.py \
  --binary "$BENCH" --root "$SHARD" --plan "$PLAN" --disposable --cold \
  --queries 408 --stride 12 --passes 2 --idle 8 --iops 6000 > "$PRIVATE_RECEIPT"
```

Only `control` and `owner` support the allocation ledger. Switch tracking
off for timing and for the split allocator cases. Compare within each
instrumentation mode using `passage_retained_report.comparison`. The
68-query screen uses a stride of six. Do not compare it with all 408
queries as if they had the same distribution.

The `backing` series samples process anonymous memory after open, after
each pass, after database close, after cache teardown and after owner
release. The final sample precedes release of the fixture inputs and
process exit. A zero live count applies only to the tracked allocator.
The directory charge covers leased pages separately. Slab capacity,
requested bytes and resident memory overlap and cannot be summed.
`pressure_bands` groups observations within each pass into about 48
requests, folding a short final tail into its preceding group. A posting
page counted as returned had been observed resident, then absent, then
resident again. Further transitions between samples are invisible.
Compare these counts with the cgroup counters and request stages.
A device read can bring in many pages and concurrent reads can be
charged to the same interval.

#### Testing the cache allocation policy in the Linux storage owner

`ANTFLY_EXPERIMENT_LSM_CACHE_SLABS=1` gives the shared LSM cache its own
small-object allocator. The built-in owner retains the existing allocator
for construction, HBC metadata and query results. The cache budget and
eviction policy remain unchanged. A caller-provided allocator takes
precedence. With the built-in allocator, enabling this mode together
with another slab mode or the whole-owner allocation probe is an error.
A single allocation ledger would omit one of the two allocators.

Use a linked Linux server for this separate check. Repeat each command
without `--cache-slabs` as a control. Require a clean owner shutdown and
ordered results after every restart. The second command also exercises
tenant isolation, mutation visibility and shutdown with in-flight reads.

```sh
python3 scripts/bench/passage_linked_owner.py "$SERVER" --context "$CONTEXT" \
  --paper-io --unprofiled --cache-slabs --rows 65536 --verify-restart --restarts 3
python3 scripts/bench/passage_linked_owner.py "$SERVER" --context "$CONTEXT" \
  --tenant-lifecycle --unprofiled --cache-slabs --rows 16384 --verify-restart --restarts 3
```

The retained worker's `cache` domain uses the same allocator boundary
directly. It does not exercise the linked server's startup or shutdown.

### Cache allocation and posting I/O on a fixed tree

The embedded v0.3.x ReleaseFast worker opened the same four-bit tree in
a new process per setting. Each run had four CPUs, 2 GiB of memory,
no swap, 6,000 read IOPS and a 512 MiB LSM budget. The observer checked
cold file residency, paused for eight seconds after open and sampled
every twelve requests. The ledger remained off for the timing comparison.
Each row shows all 408 requests and the repeat in the same process.
Prefixes were enabled throughout. The column adds the optional compact
reference lookup. Rows appear in execution order.

| Reference lookup and allocator | Anonymous MiB | Posting pages returning | Traversal reads | Request reads | p95 ms | p99 ms |
|---|---:|---:|---:|---:|---:|---:|
| Column, ordinary | 927 / 955 | 412,050 / 464,459 | 345,923 / 225,696 | 698,988 / 381,462 | 667 / 273 | 3,592 / 2,730 |
| Column, cache slabs | 751 / 753 | 325,298 / 353,120 | 241,944 / 156,990 | 569,386 / 288,898 | 403 / 217 | 3,722 / 373 |
| Prefixes, cache slabs | 697 / 699 | 296,346 / 319,733 | 235,615 / 152,415 | 600,634 / 279,196 | 442 / 265 | 3,598 / 455 |
| Prefixes, ordinary | 889 / 914 | 375,252 / 431,121 | 285,384 / 219,653 | 669,518 / 370,453 | 681 / 695 | 3,872 / 3,294 |

Each combination ran once. Cache slabs reduced observed posting returns,
traversal reads and anonymous memory in both pairs, including the pair
run in reverse order. With the column, first-pass p95 fell 40% while
p99 increased 3.6%. Even the fastest arm had requests above four seconds.
Fewer reads during traversal do not establish which file issued each
device request. With cache slabs the column saved 33,508 first-pass
lookup reads at the cost of 57.7 MiB of directory space. Repeat lookup
reads were already in single digits.

Two additional runs toggled the column with the ordinary allocator and
allocation tracking enabled. Requested live bytes were identical after
each pass (595,515,914 then 595,516,403), reaching zero on teardown.
The directory charge is separate. The 32 MiB difference in anonymous
memory after the repeat did not reproduce the earlier roughly 160 MiB
gap between executables.

All 5,848 responses across the 68-query screen and 408-query comparisons
matched their respective archived ordered digests. The fixture exercises
filtering and projections at effort 0.50. It cannot establish post-ingestion
HTTP latency, ingestion throughput, independent recall or restart safety.
Keep the cache allocator opt-in pending those checks.

### Combining cache slabs and compact metadata reads

With `--layout`, the retained observer also groups the slowest 5% of
each pass and the remaining requests under `by_latency`. It rounds up
to 21 of 408, breaks ties in arrival order, and omits this split if the
smaller group would contain fewer than ten requests. Each group's stage
counts describe the same requests. The reporter checks that both groups
account for the entire pass. Neither group contains request identifiers.

The following fixed-tree comparison ran on the same 2 GiB configuration
as the cache experiment above. Each fresh worker used mapped postings,
hash prefixes, compact vector references and the cache slab allocator.
The only switch varied was `ANTFLY_EXPERIMENT_COMPACT_METADATA_READS`,
which changes read planning for cold HBC metadata. The compact reference
column remained enabled. All 3,264 ordered checks matched.

| Metadata reads in run order | First / repeat p95 ms | First / repeat p99 ms | First / repeat requests above 795 ms | First / repeat device reads |
|---|---:|---:|---:|---:|
| Ordinary | 463 / 220 | 3,211 / 1,076 | 9 / 6 | 578,466 / 310,667 |
| Compact | 454 / 312 | 2,398 / 1,119 | 12 / 6 | 577,476 / 310,320 |
| Compact | 417 / 332 | 2,088 / 1,258 | 12 / 8 | 577,452 / 310,359 |
| Ordinary | 405 / 223 | 3,583 / 686 | 9 / 4 | 577,362 / 310,517 |

Compact metadata reads lowered average first-pass p99 by 34%, but saved
less than 0.1% of reads and raised average repeat p95 by 45%. Traversal
accounted for 74–77% of reads across the slowest 21 first-pass requests.
These are two runs per setting. The p99 is the fifth slowest request.
We kept compact metadata reads off for the HTTP trial.

### Combined settings through fresh ingestion and restart

The v0.3.x Linux ARM64 server at `c8e0b4b7fd` used the following settings
on a 4-vCPU, 8 GiB VM with 6,000 read IOPS. Both the earlier mapped
control at `6ab8a77a0f` and this candidate used four-bit cosine HBC,
effort 0.50 and the frozen scoped workload. Only the first setting
below was explicit in the earlier control. The candidate ran from a
read-only tmpfs mount, adding a 248 MiB executable to guest memory.
The earlier executable was in a container image.

```sh
ANTFLY_EXPERIMENT_ORDERED_POSTING_READS=0
ANTFLY_EXPERIMENT_VECTOR_HASH_PREFIXES=1
ANTFLY_EXPERIMENT_COMPACT_VECTOR_REFERENCES=1
ANTFLY_EXPERIMENT_LSM_CACHE_SLABS=1
ANTFLY_EXPERIMENT_IO_PRESSURE=1
ANTFLY_EXPERIMENT_TRANSIENT_ADMISSION=0
```

| Metric | Earlier mapped control | Combined |
|---|---:|---:|
| Replacement rows/s through readiness | 929 | 855 |
| Rows/s over the final 250,007 acknowledgements | 761 | 977 |
| Write p95 ms | 202 | 223 |
| Scheduled reads completed during migration | 8,400 / 8,400 | 9,132 / 9,132 |
| Concurrent search p95 ms | 293 | 297 |
| Dense first pass p50 / p95 / p99 ms | 326 / 1,121 / 1,701 | 220 / 1,305 / 1,707 |
| Dense first pass seconds | 204.2 | 173.3 |
| Dense first pass read operations | 900,370 | 642,816 |
| Anonymous MiB after dense pass | 5,127 | 4,766 |
| Dense recall@20 | 26.21% | 26.82% |
| Pooled post-restart repeats 2 and 3 p95 ms | 330 | 490 |

Both builds converged and passed ordered recovery checks. In the new
run, 60 of the 64 first-pass requests above 795 ms came from the
270-request three-copy cohort. All 37 such observations on repeats
two and three came from that cohort, but only one request exceeded the
threshold on both repeats. This association alone cannot identify the
source of the stalls.

The two independently built trees agreed on 27 of 408 ordered lists.
Resampling the 90 question groups in 5,000 paired draws gave a 95%
interval of −4.5% to +28.2% for the first-pass p95 change and −1.27 to
+2.56 percentage points for recall@20. The warm p95 interval spanned
−60.4% to +333.7%. These intervals describe variation across questions
within one pair of builds. They cannot separate tree geometry, runtime
placement and ingestion timing from the allocator and lookup settings.
Keep the new settings experimental. The observed 8% throughput loss and
1,305 ms dense p95 both missed the qualification targets.

### Measuring posting eviction between requests

On Linux, add `--posting-turnover` to the retained pressure observer with
`--layout`, `ANTFLY_BENCH_LEAF_LOOKUPS=1` and
`ANTFLY_BENCH_RETAINED_STAGE_IO=1`. Use the same instrumented worker
and settings for every arm. Compare fresh processes against one
disposable copy with `--cold --queries 408 --passes 2 --stride 12 --idle 8`.
Use a separate results file for each arm.

The observer takes a baseline after the idle interval, then samples
posting file residency with `mincore` while the worker waits after each
request. The separate all-file observer still runs at its configured
stride. `new` counts pages seen for the first time since the baseline.
`returned` requires a page observed resident, then absent, then resident
again. `evicted` counts resident-to-absent transitions. These snapshots
miss changes within a request and include any other accesses to the
same files. A transition is a page observation, not a device operation.
Sampling time is recorded separately in `observer_ns`. Pauses are outside
request timings and can change cache behavior.

The worker measures native leaf acquisition through view creation.
`rows` counts members in those views, including ineligible rows.
`cached` counts borrows of application-owned scoring copies.
`faulting_ns` sums entire lookup spans with at least one major fault on
the acquiring thread, including any CPU work and admission delays in
those spans. It excludes subsequent scoring and cannot measure total
storage wait. Divide `longest_ns` by requests for the mean per-request
maximum. The layout, position and latency partitions each reconcile
to the full pass. Never sum across partitions or add thread counters
to stage I/O.

On one retained four-bit OfficeQA tree, the capacity check changed
only the memory limit. It used 4 CPUs, no swap, a 512 MiB LSM budget
and 6,000 read IOPS. The worker used mapped postings, the cache slab
allocator, compact vector references and hash prefixes. I/O pressure
detection was on, transient admission and compact metadata reads off.
The effort stayed at 0.50. Both runs reproduced the archived results
on all 408 requests in each pass.

| Limit | First / repeat device reads in requests | First / repeat p95 ms | First / repeat p99 ms | First / repeat over 795 ms |
|---|---:|---:|---:|---:|
| 2 GiB | 582,191 / 350,178 | 421 / 235 | 3,351 / 3,895 | 11 / 5 |
| 4 GiB | 246,478 / 6,845 | 180 / 88 | 496 / 89 | 4 / 0 |

The repeat at 2 GiB observed 514,010 posting page returns. At 4 GiB it
observed zero. On the 2 GiB first pass, two-copy and three-copy requests
each acquired 2,048 leaves containing about 245,000 rows on average.
They averaged 279 and 760 traversal reads respectively. The slowest 21
requests averaged 6,438 traversal reads and took 1,572 ms, of which only
74 ms came from acquiring native leaf views. Timings in that check did
not yet isolate the subsequent experiment's flat routing interval.
The largest 4 GiB cold request still took 6,975 ms.

### Isolating the flat centroid scan

The retained probe also records `routing_*` counters after the flat
directory is acquired. They include counting, scoring and selecting
centroids, and exclude the initial directory load. Device deltas cover
the whole cgroup over those intervals. The major faults count only the
query thread. `over_without_routing_ns` counts requests still above
795 ms after subtracting that interval from each request. It is an
optimistic bound. It cannot predict the effect of a storage change.

Linux normally uses random-read advice for mapped posting segments.
The flat router scans all exact centroids in order. With
`ANTFLY_EXPERIMENT_CENTROID_READAHEAD=1`, the native reader restores
`MADV_NORMAL` on whole pages inside the validated base centroid
directory. Both unaligned boundary pages keep their original advice.
This applies only to a borrowed mapping inside the pinned generation.
It changes no persisted bytes, coverage checks, selection or scoring.
Advice failure preserves ordinary demand reads. The benchmark reports
the successful advice length in `routing_advised_bytes`.

To isolate the effect, run this test from `zig/` on a disposable Linux
volume in a cgroup v2 container. Set the environment variable
`ANTFLY_BENCH_DENSE_IO_DEVICE` to the major and minor number of the
capped device as reported by `io.stat`. The temporary file must be on
that device.

```sh
ANTFLY_BENCH_CENTROID_REFAULT=1 zig test -lc -OReleaseFast -fstrip \
  pkg/antfly-embedded/src/benchmark_device_io_test_root.zig \
  --test-filter 'mapped centroid refault'
```

The fixture verifies eviction and scans the same unaligned 96 MiB
range in random, normal, normal, random order. Each cold scan has an
immediate warm repeat. All eight cold scans returned identical sums.
Each warm scan issued zero device reads and took 27–29 ms.

| Cold scan | Device reads | Bytes read | Major faults | 300 IOPS | 6,000 IOPS |
|---|---:|---:|---:|---:|---:|
| Random | 24,577 | 100,667,392 | 24,577 | 81.82–81.86 s | 4.04–4.06 s |
| Normal on interior pages | 770 | 100,794,368 | 2 | 2.48–2.57 s | 74–146 ms |

This is a synthetic sequential read over a directory-sized range.
It excludes all other query work and permits 124 KiB of extra I/O in
the measured kernel configuration.

#### Fixed-tree comparison at 6,000 IOPS

All comparisons below used a 2 GiB memory limit, 4 CPUs, the same
3,901,463-row tree and the same two 408-request passes. Each run used
a new ReleaseFast Linux ARM64 worker, an 8-second idle interval, a cold
first pass and a repeat in the same process. Each cell lists the first
pass followed by the repeat. Counts describe device operations within
timed requests and anonymous memory sampled at the pass boundary.
The per-request posting observer added 8.8–9.9 seconds outside the
timings per pass in the four runs below.

The first comparison used the cache settings in the capacity check.
Only `ANTFLY_EXPERIMENT_CENTROID_READAHEAD` varied, in off, on, on,
off order. With the hint enabled, the worker changed advice on
98,840,576 bytes and reported one routing scan per request.

| Run | p50 ms | p95 ms | p99 ms | Max ms | Above 795 ms | Routing reads | Total reads | MiB read | Anonymous MiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Control 1 | 186 / 111 | 392 / 226 | 3,093 / 561 | 4,446 / 4,075 | 10 / 4 | 120,665 / 96,532 | 581,525 / 318,774 | 6,669 / 4,128 | 757 / 758 |
| Read-ahead 1 | 184 / 108 | 373 / 210 | 786 / 293 | 2,450 / 463 | 4 / 0 | 10 / 8 | 460,257 / 220,588 | 6,180 / 3,703 | 748 / 748 |
| Read-ahead 2 | 184 / 106 | 363 / 211 | 681 / 292 | 2,464 / 370 | 4 / 0 | 14 / 8 | 460,564 / 220,899 | 6,186 / 3,712 | 750 / 750 |
| Control 2 | 185 / 107 | 386 / 259 | 4,194 / 735 | 4,456 / 3,586 | 9 / 4 | 120,665 / 96,532 | 581,016 / 317,620 | 6,662 / 4,110 | 752 / 755 |

In both controls, routing accounted for 89–90% of traversal reads on
the slowest 21 first-pass requests. Each control recorded 120,665
routing reads, 120,665 major faults and 21.1–21.2 seconds spent routing
over 408 queries. With read-ahead the same scan took about 1.33 seconds
in total. First-pass request time fell from 110–111 to 90 seconds. The
worker still observed 459–461 thousand returning posting pages with
read-ahead. The improvement came from the scan of a specific region,
while churn across the wider posting file continued.

The remaining four first-pass requests over 795 ms in each read-ahead
run were all in the first quarter and the three-copy cohort. All four
still crossed that threshold after subtracting routing time. Subtracting
ordinal resolution time alone left one or two over the threshold.
This makes cold filter and ordinal resolution useful areas to measure
next. These aggregates cannot identify whether the same individual
requests were slow on both runs.

For an independent check, the next pair used the ordinary allocator
(`ANTFLY_BENCH_RETAINED_DOMAIN=control`) with vector hash prefixes,
compact references, transient admission, compact metadata reads and the
I/O pressure experiment all disabled. This leaves the same explicit
512 MiB block cache, query schedule and observer.

| Run | p50 ms | p95 ms | p99 ms | Max ms | Above 795 ms | Routing reads | Total reads | MiB read | Anonymous MiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Ordinary | 362 / 107 | 683 / 232 | 4,476 / 569 | 4,582 / 4,104 | 13 / 4 | 193,064 / 96,532 | 1,021,583 / 336,118 | 9,113 / 4,573 | 816 / 851 |
| Ordinary + read-ahead | 363 / 110 | 573 / 216 | 835 / 295 | 2,586 / 408 | 5 / 0 | 18 / 10 | 834,965 / 240,937 | 8,416 / 4,307 | 840 / 877 |

Here the hint alone reduced first-pass reads by 18.3% and repeat reads
by 28.3%. Anonymous memory at pass end rose by 24 and 26 MiB respectively.
The five first-pass requests still above 795 ms all came from the
three-copy group during the first quarter. Vector location accounted
for 475,581 of 834,965 first-pass reads and only 25 on repeat.

All 4,896 timed requests across these six runs reproduced the archived
ordered results, scores, tenant eligibility and page projections.
They used the v0.3.x worker on one retained tree. A p99 here is the
fifth-slowest request of a pass. The paired controls and reversed run
order help check repeatability but do not establish significance across
independent builds. The final pair has only one run per setting.

Keep the hint opt-in. This experiment measures search after opening an
existing index. It does not qualify immediate post-ingestion HTTP p95,
concurrent serving, sustained write throughput, recovery or recall on
a freshly constructed tree.

### Measuring the transition from indexing to dense search

Use the memory-cycle worker with a fixed seed, immutable query plan and
one fresh direct volume per arm. These runs keep four-bit HBC and search
effort 0.50. The handoff settings hold centroid read-ahead, compact vector
references, hash prefixes and compact metadata reads on. The control uses
ordinary post-write reclamation. The other arms re-arm idle work when
dense replay reaches the observed target. `scratch` also drains oversized
idle workspaces, `trim` requests bounded cold-block release and `combined`
requests both. An independent `control --allocator construction` run
isolates the use of construction slabs.

From the repository root, with an idle Linux Docker VM and the worker
built as described above, use a fresh result directory for every series.

```sh
mkdir -p "$results"
run_handoff() {
  name=$1
  shift
  python3 scripts/bench/passage_memory_crossover.py "$binary" "$digest" \
    "$results/$name.json" --rows 131072 --queries 128 --lexical-queries 512 \
    --rate 6000 --limit-mib 1088 --cache-mib 64 --quiet-ms 4500 "$@"
}
run_handoff control --handoff control
for policy in replay scratch trim combined; do
  run_handoff "$policy" --handoff "$policy" --reference "$results/control.json"
done
run_handoff construction --handoff control --allocator construction \
  --reference "$results/control.json"
run_handoff repeat --handoff control --reference "$results/control.json"
```

Measure readiness first. The lexical loop repeats one synthetic query
and checks its ordered result. It runs maintenance at query boundaries
without sleeping or warming the dense path. The first dense pass runs
in the ingesting process, before explicit consolidation. Compare its
latency and device reads with the post-idle, immediate repeat, reopened
and warm passes. A lexical loop shorter than the two-second quiet window
can finish before the first reclaimer is eligible. Report the measured
elapsed time and `cold_bytes_before_dense` separately from
`cold_bytes_through_idle`. An armed replay pass alone proves no release.
An embedded reopen shares the process and filesystem cache.

For allocation attribution add `--owners` in a separate series with its
own control. The live allocation census, anonymous RSS and charges on
the resource manager overlap. A resident page with no tracked live
allocation may still contain untracked state. Never count all such
pages as reclaimable.

### Separating query order from eligibility on a retained tree

Use the disposable retained probe above with `--layout` and
`--posting-turnover`. Run it again with `--reverse` in a separate cold
process. This selects the same subset before reversing and keeps each
request with its original eligibility cohort. Results are hashed in the
original plan order. The comparison helper rejects crossing dispatch
orders in ordinary policy comparisons. Compare latency and traversal
reads per cohort across orders only as a diagnostic. Keep the raw plan,
per-request observations and ordered digests on the private host.

For a controlled test of which filter pays for the first posting reads,
run two cold, disposable probes with the same worker, tree and cgroup.
Supply the same authenticated `--layout`, enable stage I/O, and set
`--pair-order two-first` for the first process and `--pair-order three-first`
for the second. `--queries` selects the source sample before pairing. The
observer keeps the first request of each copy count for every shared
float32 vector. It requires distinct filters and eligible sets, and at
least ten shared vectors. Both processes visit vectors in first-appearance
order. Only the order of the two requests within each pair changes.

Use `passage_retained_report.filter_crossover(two_first, three_first)`
on the private host with the parsed receipts in that order. It verifies
the canonical results, selected requests, binary and resource settings.
Ordinary policy comparisons reject crossing orders. Compare per-request
filter, mapping, traversal and rerank reads in the returned layout groups
for each pass. A cost that follows the first request points to shared
page loading. A cost that follows a particular scope in both orders
warrants a closer look at its filter or vector lookup path. The paired
sample changes the request mix and cannot qualify production p95.

To isolate LSM capacity, adjust `ANTFLY_BENCH_RETAINED_CACHE_MIB` at a
fixed cgroup limit. To measure the impact of additional memory headroom,
keep that cache fixed and change only the cgroup limit. Each experiment
uses an already built, read-only tree with indexing workers off. The
public API after a fresh load remains the qualification workload.

#### Screen on the v0.3.x Linux ARM64 worker

With the handoff setup above at `b4a2f0a0aa`, two controls bracketed
the first set of interventions. Two more construction runs followed.
All nine runs reproduced the same ordering on all five passes, with
84.61% synthetic recall@10. Construction slabs peaked at 308–321 MiB
of claimed capacity with no capacity misses. The control and construction
ranges below are observed extrema. Each other intervention ran once.

| Policy | Searchable s | First dense p95 ms | First dense device reads | Catch-up anonymous MiB | Warm p95 ms |
|---|---:|---:|---:|---:|---:|
| Control | 27.63–28.27 | 20.61–20.91 | 9,212 | 737–740 | 11.98–12.13 |
| Replay | 28.20 | 19.37 | 9,202 | 742 | 12.21 |
| Scratch | 28.64 | 19.09 | 9,285 | 739 | 13.47 |
| Trim | 30.07 | 21.52 | 9,213 | 738 | 13.34 |
| Combined cleanup | 30.11 | 23.69 | 9,230 | 735 | 11.75 |
| Construction only | 25.69–25.87 | 13.40–14.91 | 1,331–4,918 | 261–448 | 11.67–11.93 |

The lexical loop took under a second in each run. None of the cleanup
arms released cold blocks before the dense pass. Treat those arms as a
check on when the mechanism runs. The construction comparison tests
allocation lifetime without relying on the idle deadline.

The retained-tree diagnostic on the same worker used a 2 GiB cgroup and
6,000 read IOPS. With a 512 MiB cache, frozen-order traversal averaged
288 and 391 reads per request for the two-copy and three-copy cohorts.
Reverse order moved these to 638 and 274. Reducing the cache to 256 MiB
raised first-pass p95 from 388 to 687 ms in frozen order and from 406
to 1,296 ms in reverse order. All 3,264 timed results reproduced the
archived reference. These measurements favor protecting hot filter
blocks. They leave the production cache policy and allocator unchanged.

#### Ordinal cursor at fixed filter order

The paired test on the same retained 3.9M-row tree selected 74 common
query vectors. With 512 MiB for the LSM cache, the three-copy filter
averaged fewer than one streamed mapping per request. The two-copy filter
averaged over 11,300. A regular one-in-three pattern exceeds the default
span of two positions per requested ID. Enabling
`ANTFLY_EXPERIMENT_ORDINAL_INTERLEAVED=1` raised the three-copy average
to 9,522. The ordinary cursor ran twice in each order and the wider cursor
once in each. All 1,776 requests including repeats matched the reference.

The original 408-request schedule used a separate verified control with
the same tree, worker and settings except for the cursor. Both passes
matched the reference. Device reads include the entire worker cgroup.

| Cursor | First p95 / p99 ms | Above 795 ms | First reads | Repeat p95 ms |
|---|---:|---:|---:|---:|
| Ordinary | 388 / 813 | 5 | 497,156 | 225 |
| Wider | 402 / 605 | 1 | 496,841 | 211 |

All six slow requests across the two first passes used three-copy filters.
Three-copy p95 fell from 438 to 402 ms while two-copy p95 increased from
364 to 408 ms. One pass per setting cannot establish a sustained change.
Keep this setting experimental and report both cohorts independently.

### Measuring a warm tail separately from opening

Use at least three passes of the same scoped request schedule on a
disposable copy. Use a matching branch to build and open the database.
Keep the device, cgroup limit, worker binary, index inventory, flags
unrelated to the experiment, and observation stride identical across
arms. Require a cold inventory, no primary scans and matching ordered
results. Do not mix runs across intervening writable opens or compaction.

The retained probe reports `repeat_latency` when it completes two or
more passes. It pools the individual request durations after the first
pass and applies the nearest-rank definition once. The 50 ms counter
uses a strict inequality. Report each pass separately as well, since
pooling can hide churn on a later pass. Historical receipts have only
per-pass quantiles. Averaging these cannot recover a pooled p95.

Compare vector pages resident at `open`, device reads, bytes and elapsed
time through first use, then the same counters on each repeat. A lower
repeat latency can come at the cost of additional open I/O. Keep idle
time, observer work and HTTP scheduling separate from the sequential
worker's request timings.

### Avoiding page-cache churn during a cold vector open

On Linux a native vector block is mapped for point reads. Its key and
index checksums cover runs near the ends of the file. Normal sequential
fault handling can pull vector payloads between those runs into the
page cache before a search selects any of them.

The large-index policy preserves point-read advice. Each validation lane
uses the previous shard in the same generation to estimate two read
hints, with a 64 KiB limit per end and the existing process-wide hint
budget. The first shard in a lane, a changed generation, compact metadata
and uncertain sizes need no prediction. Each reader still validates its
own offsets, keys, index and manifest. Vector payloads keep their
individual checksums. No estimate participates in validation or ranking.

The Linux default estimates potential read-ahead for a file without a
compact directory as the smaller of 256 KiB and one quarter of the file.
Files below 64 KiB contribute zero. Targeted advice is selected when the
total reaches both 64 MiB and one eighth of the memory limit visible to
the process. This estimate guides the policy. Kernel behavior and actual
read sizes vary between devices. Unknown limits keep the normal reader.

Use one matching worker and one unchanged tree for all arms.

| Arm | Setting |
| --- | --- |
| Normal fault handling | `ANTFLY_EXPERIMENT_VECTOR_OPEN_EDGES=0` |
| Read only known checksum regions | `ANTFLY_EXPERIMENT_VECTOR_OPEN_PLAN=1` |
| Predict and hint both ends | `ANTFLY_EXPERIMENT_VECTOR_OPEN_EDGES=1` |
| Automatic selection | Leave both unset |

A forced edge plan wins over the older plan switch. Leave both unset
when using `ANTFLY_EXPERIMENT_DENSE_LINUX_DEFAULTS=0` to disable the Linux
bundle. Observe resident vector pages immediately after opening, the
device reads and bytes through all three passes, posting pages that
return after eviction, and both repeat latencies.

On a fixed 3.9M-vector four-bit index, a 4-vCPU, 8 GiB Linux VM with
6,000 read IOPS ran one caller with 5,504 MiB for the worker and file
cache, including a 1,024 MiB LSM cache. Each cold start ran the same
408 scoped searches three times. The warm columns pool the last 816
requests. All four runs used the same worker and structured ordinal
bitmap. Each pass matched the ordered reference.

| Advice | Open s | Vector files resident after open MiB | First p95 ms | Warm p95 ms | Warm device reads |
| --- | ---: | ---: | ---: | ---: | ---: |
| Normal | 5.92 | 3,284 | 296.0 | 175.7 | 334,249 |
| Known checksum regions | 8.34 | 1,135 | 106.8 | 29.8 | 28,343 |
| Both ends, first run | 5.64 | 1,280 | 107.0 | 28.0 | 25,570 |
| Both ends, second run | 5.63 | 1,280 | 108.3 | 26.4 | 25,753 |

Forcing both ends on the 291K-vector serving index at 300 IOPS raised
the first eight sequential requests from 5,373 to 5,595 device reads.
Automatic selection keeps the normal reader in that case. These tests
isolate opening on a fixed index. A fresh HTTP ingestion run also pays
for concurrent recovery, checkpointing and other owners' working sets.

### Testing physical posting ranges

The Linux retained-query test binary accepts
`ANTFLY_EXPERIMENT_PHYSICAL_POSTING_SPANS=1`. The planner groups
unverified scoring entries by the pinned mapping they actually belong
to, even when a posting has a newer singleton directory in a delta. It
reads at most 1 MiB per range. `ANTFLY_BENCH_POSTING_SPAN_GAP_KIB` limits
each gap to 0–128 KiB with a default of 64. Total gaps are bounded by
one eighth of the selected bytes. Allocation and residency checks can
decline a hint. Every lookup still passes through the usual checked
reader in its original order.

Compare `ordered_postings` plus `traversal` and count the additional
bytes as well as device operations. A change in the first counter
alone can reflect I/O moving across a stage boundary. The reader does
not use this experiment for production traffic, WAL recovery, or
checkpoints.

### Opening a second index during search

For an isolated Linux recovery experiment, supply the first root to
`passage_retained_pressure.py` with `--disposable --cold`, at least
two passes, and a nonzero retained cache budget. Set
`ANTFLY_BENCH_RETAINED_PEER_OPEN` to the root of a distinct database
on the same disposable mount. The harness checks both inventories
before and after. The peer opens only its native source-vector store,
read-only, with the same manager as the foreground database.

The first search pass begins when peer validation makes progress.
`peer_open` records validated shards before and during this pass and
the elapsed open time through full validation. The worker joins the
peer before the next pass. A sample with no overlap is invalid. Device
counts in the overlapping pass include both owners and cannot establish
per-stage foreground costs. The ordinary single-index report rejects
these receipts.

Compare a Linux control with `ANTFLY_EXPERIMENT_PACE_VECTOR_OPEN=0`
against `ANTFLY_EXPERIMENT_PACE_VECTOR_OPEN=1`. Pacing is opt-in and
applies only to unpublished startup owners and the benchmark peer.
The retained test worker also accepts `ANTFLY_BENCH_VECTOR_OPEN_GRACE_MS`
from 0 to 1,000. Zero removes the foreground delay threshold while
retaining the validation speed check.

Each validation lane measures its own work in groups of 16 shards,
excluding time spent yielding. It enters slow mode at 200 ms per group
and exits below 100 ms. Only slow lanes can yield, after 50 ms of
continuous read demand with no observed return to zero active readers.
Overlapping readers can keep this signal active even as some requests
complete. Each yield is bounded by five times the last shard's validation
duration and capped at 200 ms. The lane rechecks demand and shutdown
after at most 2 ms of requested sleep. It holds no storage I/O ticket
during a delay. Measure time to full recovery as well as foreground
latency on both short and sustained workloads.
