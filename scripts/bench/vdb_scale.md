# Mixed indexing on VectorDBBench OpenAI 5M

For current Linux defaults use `--arm shipping` without overrides. To
reproduce the original full-rewrite planner experiments below, include
`--prior-linux-defaults` on **every** Linux ingestion arm, including the
reference. This pins the earlier defaults and lets each treatment enable
only the specified stages. Receipts record the common switch and the
comparison rejects mixed baselines. A pinned shipping arm measures the
previous configuration on the current binary.

This is an Antfly lifecycle extension using the VectorDBBench OpenAI large
dataset and public packed-vector interface. Results are distinct from stock
leaderboard scores. The input is public and requires no OfficeQA material.

Use a Linux Docker host or Docker Desktop with at least four CPUs and 8 GiB
available to the container, a target-compatible static Linux Antfly binary,
Python 3.12, numpy, pyarrow and httpx. Allow about 45 GB for the inputs
and additional space for the database, WAL and temporary generations.
The driver leaves a stopped container and an anonymous volume for diagnosis.
Use a fresh output directory per invocation. Retain the JSON receipts and
server log before releasing a completed trial volume.

From scripts/bench run the following for each arm on an otherwise idle host.

```sh
python vdb_scale_inputs.py "$DATA"
python vdb_scale.py --binary "$BIN" --dataset "$DATA" --output "$OUT/shipping" --arm shipping
python vdb_scale.py --binary "$BIN" --dataset "$DATA" --output "$OUT/candidate" --arm candidate
python vdb_scale.py --binary "$BIN" --dataset "$DATA" --output "$OUT/incremental" --arm incremental
```

Use `--preload 4096 --rows 32768` for a smoke test. Only the full five
million rows support the provided ground truth. Keep all arms on one
binary. Shipping sets no experimental flags. Candidate enables the
serving residency, scan scheduling, source filter and exact cache settings
listed in summary.json. The incremental arm adds native row deltas, trimming,
batched and deferred repacking, checkpoint yielding and publication during
capture, and small posting writeback to the candidate. It measures that
bundle as a whole. Checkpoint yielding checks for completions during
replay and at the start of a window. The latter can install a prepared
checkpoint only if the live generation still matches the builder, no
WAL tail needs rebasing, and the backup fence is free. A busy fence
allows replay to continue unless the separate headroom policy requires
a handoff. All arms use direct data volumes and loopback HTTP.
There is no simulated device limit. Disk counters from /proc/1/io include
all server work and cannot identify individual search reads.

Each table gets one shard, a cosine external index and deterministic text.
The fixed table contains the first 65,536 training vectors. The second
table gets all 5M as fresh inserts in shuffled file order with sync_level
write, packed little-endian float32 embeddings and batches of 128.
Its text and dense workers share one write stream. The independent tables
exercise shared-resource contention. This does not measure alias cutover
or prove tenant isolation on a shared table.

The client dispatches two serving probes per second with eight outstanding
slots during insertion and catch-up. Each checks 100 ordered IDs against its
own preload, with an additional lexical witness every eighth probe. The
timing includes queueing and that lexical request. Compare ordered_sha256
between arms. Check skips and errors alongside percentiles. The separate
warm waves run 256 vector searches each with one or eight callers. Time
spent serializing, reading inputs, probing progress and collecting metrics
is included in wall-clock ingest throughput. Write latency covers individual
batch requests. Full-scale recall uses the first 100 published neighbor IDs
for each of 1,000 queries, with no synthetic term in the vector score.

Inspect progress.jsonl for applied, durable, searchable and consolidated
sequences, independent text progress, device space and successful row
witnesses before consolidation. Unknown watermarks stay unknown. Search
results on probe rows provide direct observations even if the exact
sequence cannot be reported. The checkpoint summary covers both tables
and both process lifetimes. Release criteria require checking the frontiers,
resource costs and latency distributions in addition to driver completion.

Restart checks cover a clean shutdown, an acknowledged primary ID, sampled
document IDs across the load, final vector and lexical visibility, and the
original ordered serving results. They complement crash tests. The restart
timer includes Docker startup. Keep matched OfficeQA qualification separate.

### Compare checkpoints at the same row boundaries

Run `zig build antfly-checkpoint-layout-test -Doptimize=ReleaseFast`
from `zig/`. With no environment overrides this uses a deterministic
1,024-vector fixture. Set `ANTFLY_SEGMENT_FIXTURE` to the absolute path
of the public prefix generated in the next section for a larger test.
By default use a row count divisible by eight. Alternatively set
`ANTFLY_CHECKPOINT_PREFIX` to a base of at least 100 rows, leaving a
positive multiple of four for measured inserts. For a 16,384-row fixture
use 13,108 base rows and four increments of 819 to approximate the 1M
plus 250K workload. Stay below the mandatory WAL limit.

Each layout builds a common full base on the selected prefix (half by
default). Four publications divide the remaining rows equally, with up
to 768 supplied vectors per apply. The test drives optional publication explicitly.
It keeps the hard WAL limit and uses an external loader with HBC cache
bypass. It compares ordered top-100 IDs for the first eight queries
before and after every publication and after a clean reopen. It also
checks row counts and the covered sequence of every checkpoint.

Exclude the common base from totals. Use `checkpoint_apply` for the
mutation and WAL interval, then add `build_ns` and `publish_ns` from
`checkpoint_layout` for the whole path. Other timers overlap these stages.
Compare WAL bytes plus written segment bytes separately from elapsed time.
Keep the first update visible separately. It includes the transition from
the common base to native rows in the rows arm. Report the all-round total
as well. Before each checkpoint the fixture requires the new suffix to be
searchable while consolidation remains at the previous boundary.
`external_fetches` counts calls during apply, excluding the ranking checks.

`checkpoint_suffix` summarizes the four updates per arm. Divide inserts
by the sum of apply, build and publish seconds for a serial rate excluding
validation. `bytes_per_row` includes logical WAL and segment output.
Probe p95 covers sequential searches before each publication. Recall
uses the same queries against the final fixture oracle after clean reopen.
Use these as fast diagnostics. The sustained driver measures concurrent
latency, process restart, device traffic and the complete query set.

### Isolate cold exact-vector I/O across consolidation

Use the Linux checkpoint lifecycle command with the distance and batch
loaders. Set `ANTFLY_BENCH_COLD_PAYLOAD=1` and a cgroup device. For a
short reproduction use one window, 6,144 synthetic rows, a 4,096-row
prefix, and `ANTFLY_BENCH_SYNTHETIC_DIMS=768`. Keep the two window
pairing and calibration modes off. A worker can finish in fewer than 20
requests here, so unset `ANTFLY_BENCH_REQUIRE_POOLED_P95` for diagnostics.
Run this first with `ANTFLY_BENCH_PAYLOAD_ADVICE=0`, then with it set
to `1`. Use the same binary and separate fresh volumes. To inspect either
receipt run `python3 scripts/bench/hbc_lifecycle.py --payload-only run.log`.

This mode keeps insertion input in memory. Each arm has its own synced
read-only mapping of the exact float32 matrix in input order. ID,
metadata and visible-prefix checks precede access. The mapped file uses
random-access advice. The opt-in diagnostic reuses the native payload
window and adjacent-range planner. Native storage already enables these
hints. The comparison measures their effect on a packed synthetic file,
not a new default. The native database also has physical reference
resolution, checksums, WAL entries and possible shard boundaries.

The fixture evicts only the synthetic payload at the start of each
ingestion window and verifies nonresidency with mincore. After publication
and again after the drain, it evicts that file and repeats eight serial
searches cold and warm. Each search checks all ordered IDs against the
prefix oracle. Each cold wave must observe major faults and device reads.
The counters include concurrent device work. Report warm reads too.
Keep these extra probes separate from ordinary phase totals. They alter
how long a worker has to make progress and can change the idle schedule.
A payload diagnostic cannot qualify a lifecycle configuration.

One Linux ARM64 ReleaseFast run per setting at 300 read IOPS gave
the following ranges across both layouts before and after consolidation.
The 1,536-dimensional run used 3,072 rows with a 2,048-row prefix.
It reversed arm order between settings. Both dimensions used 18 MiB
of vector storage. All immediate warm repeats had zero device reads.

| Dimensions | Planner | Guest reads | Guest bytes | Eight serial queries, s |
|---|---|---:|---:|---:|
| 768 | Off | 4,257 | 17,436,672 | 14.04–14.13 |
| 768 | On | 2,783–2,786 | 17,436,672 | 9.15–9.23 |
| 1,536 | Off | 4,073 | 16,683,008 | 13.45–13.54 |
| 1,536 | On | 2,322–2,323 | 16,683,008 | 7.62–7.76 |

The 1,536-dimensional comparison used the same executable, SHA-256
`2cb1a92230e1f36c6d0b2a36a9b8834b6503cae178fc7e7b6d7b2e5c91a42b6d`.
The 768-dimensional comparison used that executable for advice and
the preceding fixture without the planner for the control. Ordered IDs
matched within each run, including recovery. Both settings recovered
472/800 exhaustive neighbors at 768 dimensions and 449/800 at 1,536.
These profiles intentionally replay a newly evicted matrix. They do
not measure the scheduled OfficeQA wave or establish that a particular
operation evicted live data.

### Reproduce cold incremental checkpoint chains

The `row_nodes` scale policy adds `ANTFLY_EXPERIMENT_CACHE_WAL_NODES=1`
to `row_sort`. The WAL encoder already resolves each previous packed node.
For a node of at most 16 KiB from the immutable root, retain a private
copy in that generation's reclaimable patch cache. Admission stops at
16 MiB of existing patch allocations per generation and also respects
the shared resource manager. An optional fill cannot initiate reclamation.
A lease keeps the entry charged until the final reader releases it.
Overlay values, tombstones and materialized WAL entries cannot populate
the cache. Compaction still resolves the original base directly.

The `row_inherit` policy adds `ANTFLY_EXPERIMENT_INHERIT_DELTA_SCANS=1`
to `row_nodes`. Only an identical retained prefix can reuse validated scan
directories. Run each policy against shipping and its immediate parent.
Require additional node cache hits and lower node lookup time for
`row_nodes`, and more inherited directories and lower reader block time
for `row_inherit`. Both need fewer device reads through catch-up and
validation, matching ordered results and the existing performance gates.
Do not compare binaries that lack the counters on the parent.

For the small Linux test, use the device setup in the following section.
Start with no experimental variables and use a fresh directory per run.
Run all four combinations of node reuse and inheritance, then reverse
the order. Compare each to the same binary with both settings off.
The encoder leases verified nodes from the immutable chain. A freshly
decoded patch transfers to the cache when the allocators match. Borrowed
mappings require a copy, and a failed reservation leaves ownership with
the caller. Materialized overrides win even when a cached node exists.

```sh
ANTFLY_BENCH_COLD_ROW_CHAIN=1 ANTFLY_BENCH_ROW_BASE=1 \
ANTFLY_BENCH_SYNTHETIC_ROWS=5120 ANTFLY_CHECKPOINT_PREFIX=4096 \
ANTFLY_BENCH_SYNTHETIC_DIMS=768 ANTFLY_BENCH_DB_POLICY=1 \
ANTFLY_BENCH_RESTART_PATH=fixture ANTFLY_BENCH_DENSE_IO_DEVICE="$device" \
ANTFLY_EXPERIMENT_TRIM_ROW_WAL=1 ANTFLY_EXPERIMENT_PACK_ROW_WAL=1 \
ANTFLY_EXPERIMENT_INGEST_ROW_REPACK=1 ANTFLY_EXPERIMENT_BATCH_ROW_REPACK=1 \
ANTFLY_EXPERIMENT_DEFER_AGE_REPACK=1 ANTFLY_EXPERIMENT_DELTA_METADATA_RANGES=1 \
ANTFLY_EXPERIMENT_DIRECTORY_CACHE=1 ANTFLY_EXPERIMENT_REPACK_CACHE=1 \
ANTFLY_EXPERIMENT_SCAN_EDGES=1 ANTFLY_EXPERIMENT_CACHE_WAL_NODES="$nodes" \
ANTFLY_EXPERIMENT_INHERIT_DELTA_SCANS="$inherit" \
"$fixture" --suite-filter "segmented HBC compares checkpoint layouts"
```

Before each publication the fixture syncs and verifies eviction of the
base and every retained delta, leaving the captured WAL and application
caches intact. Expect 1, 2, 3 and 4 evictions respectively. Each arm
checks the ordered top 100 against a separate full rewrite at every
boundary and again after reopening. Sum the four `checkpoint_cold`
records for device I/O and elapsed time. Eviction and post-publication
probes fall outside this interval. Application cache hits here cannot
establish the effect of real memory pressure.

Linux ARM64 ReleaseFast on four CPUs, 8 GiB and 300 read IOPS, using
binary `f7837a607b2aeb1a3704638948c3a287fafa2417f64dbb23691a88f034dd2d62`
before adding production telemetry and isolating the lifecycle control.
The 64-dimensional variant used 16,384 rows with a 13,108-row prefix.

| Dimensions and variant | Device reads | Read bytes | Publication time including build | Suffix apply |
|---|---:|---:|---:|---:|
| 64 control | 1,095 | 4,890,624 | 3.312 s | 106 ms |
| 64 node reuse | 244 | 1,404,928 | 0.583 s | 108 ms |
| 64 node and scan reuse | 124 | 913,408 | 0.071 s | 103 ms |
| 768 control | 857 | 4,403,200 | 2.526 s | 99 ms |
| 768 node reuse | 254 | 1,933,312 | 0.641 s | 101 ms |
| 768 node and scan reuse | 209 | 1,748,992 | 0.524 s | 106 ms |

Each 768-dimensional arm wrote 3,217,768 WAL bytes and 4,046,655
segment bytes and recovered 497/800 exhaustive neighbors. The analogous
64-dimensional counts were 1,808,399 and 1,929,498 bytes and 508/800.
Short I/O bursts can consume throttle credits. The 768-dimensional
combined arm lost about 6.6% apply throughput in this single observation.
These are diagnostics, insufficient to enable either setting by default.

A repeat with the final control isolation and counters used main binary
`ffe1a4f70340e74684ac08797d946b225c15f3cdcb6c26f294d0b8d3d1f21c67`.
With the control first at 768 dimensions, reads again fell from 857 to
209 and elapsed time from 2.501 to 0.509 s. Both wrote 4,091,904
device bytes. Apply took 119 versus 127 ms, a 6.1% throughput loss.
Keep this regression open. Each arm timed only four batches of 256 rows.

On that binary the separate nine-window lifecycle gate used the compact
sort recipe below, both reuse flags enabled on the candidate, and patch
windows and direct node fallback disabled. Both traffic profiles passed
in both orders with the same ordered digest, 549/800 recovered hits and
one full rewrite per arm. The largest post-drain regression was 3.21%.
Continuous worker p95 fell from 1.51–1.52 ms to 1.11–1.12 ms.
Intermittent worker p95 rose from 1.60–1.67 ms to 1.69–2.23 ms.
The incremental layout still accumulated 18.01–18.24 s of policy waits
over the nine drains. This comparison includes other optimizations
relative to PR defaults. It cannot isolate the cost of either reuse flag.

### WAL node leases and consolidation under load

The focused Linux ARM64 ReleaseFast binary
`6b8197c2f6388349c7e2e5154e2178c157c863ed8b174db6dce0e9b594450146`
used the same nine-window settings with WAL node leases. The synthetic
index grew from 4,096 to 22,528 rows. Each arm had four 512-row commits
per window. All four combinations of arm order and traffic passed the
ordered and steady-state gates with identical recovered recall (549/800).
The last window forced a full rewrite. The candidate reached 228 leaves
with debt and 990 chunks, clearing both at each drain. These are ranges
across runs. Ingestion, published and drained figures use the median of
nine window p95s per run. Worker p95 pools actual overlaps.

| Measurement | PR defaults | Incremental candidate |
|---|---:|---:|
| Search during ingestion | 2.31–3.07 ms | 0.96–1.01 ms |
| Published before drain | 1.19–1.28 ms | 0.77–0.83 ms |
| Worker, continuous | 1.44–1.55 ms | 1.00–1.06 ms |
| Worker, intermittent | 1.46–1.49 ms | 2.42–2.45 ms |
| Drained warm | 1.61–1.80 ms | 0.78–0.93 ms |
| Reopened interleaved | 1.18–1.25 ms | 0.88–1.00 ms |
| Guest reads / writes | 3,289 / 113–120 | 270 / 111–116 |
| Logical bytes per WAL byte | 2.64 | 2.28 |
| Device write bytes per insert | 1,460 | 1,470 |
| Active consolidation work | 3.44–3.79 s | 0.21–0.35 s |
| Eligibility wait over nine drains | 0 s | 18.01–18.27 s |
| Apply rows/s | 6,547–6,962 | 28,837–29,701 |
| Rows/s charging work and waits | 2,835–2,945 | 958–977 |

Intermittent runs included 124–127 overlapping candidate queries versus
3,181–3,199 control queries. At the 72 matched first-cycle positions per
order, 57 and 60 candidate calls were slower. Excluding position zero,
candidate p95 still reached 2.22–2.33 ms against 1.54–1.62 ms. Matched
cycles recorded zero major faults. Mean scoring time
rose from 0.40–0.41 to 0.74–0.78 ms. With continuous traffic every matched
position improved in both orders. The policy waits, intermittent tail and
device write overhead remain reasons to keep these settings experimental.
The fixture deliberately serializes draining and the next insertion window.

In the separate 768-dimensional cold-chain diagnostic on that same
binary, both runs with the two reuse settings off issued 857 reads
(4,403,200 bytes) versus 209 (1,748,992 bytes) with both on. Build plus
publication took 2.50–2.56 s versus 0.50–0.51 s. All four wrote
4,091,904 device bytes and recovered 497/800 hits. With reuse first,
apply took 119.6 ms versus 128.6 ms without it. With reuse second,
apply took 119.9 ms versus 104.1 ms without it. The read savings
repeat. These short apply samples cannot establish throughput parity.

### Adaptive idle scheduling

Repeat the preceding nine-window experiment with
`ANTFLY_EXPERIMENT_ADAPTIVE_ROW_IDLE=1` on the candidate. This experiment
only advances optional consolidation of due soft debt. It requires four
source commits since the last checkpoint. After the last commit it waits
for four times the largest of the three commit gaps, previous build and
handoff duration, and 25 ms. The regular quiet rule still applies if
earlier. A delta must have room in the chain, retained segments must
total at most 64 MiB, and the WAL must cover at least one eighth of that
size. Active replay pressure blocks acceleration. Urgent and required
work retain their existing triggers.

Binary `f0733628b44d04cd3480649e85c304bff4c965348262ab272f028f473b342da4`
ran both traffic patterns in both orders. All four matched the prior
ordered digest at 37 boundaries and recovered 549/800 hits. Eight delta
windows each waited one 500 ms polling interval. The final full rewrite
still waited two seconds. Total waiting dropped from 18.01–18.27 s to
6.00–6.09 s. The benchmark measures time until a successful poll, which
includes polling granularity.

| Measurement | PR defaults | Adaptive candidate |
|---|---:|---:|
| Search during ingestion | 2.44–2.79 ms | 0.99–1.17 ms |
| Published before drain | 1.32–1.44 ms | 0.82–1.01 ms |
| Worker, continuous | 1.54–1.62 ms | 1.11–1.15 ms |
| Worker, intermittent | 1.54–1.57 ms | 1.95–2.44 ms |
| Drained warm | 1.29–1.63 ms | 0.79–0.84 ms |
| Guest reads / writes | 3,289–3,290 / 106–118 | 269–270 / 103–115 |
| Logical bytes per WAL byte | 2.64 | 2.28 |
| Device write bytes per insert | 1,460 | 1,470 |
| Active consolidation work | 3.57–3.95 s | 0.22–0.32 s |
| Apply rows/s | 6,387–6,806 | 27,397–28,271 |
| Rows/s charging work and waits | 2,698–2,899 | 2,604–2,680 |

`lifecycle_ok` checks ordered results, steady latency, apply throughput
and coverage. Full lifecycle runs also require `drain_throughput_ok`, with less than
5% throughput loss after including work and eligibility waits in each
run. Three of four runs failed this additional check. Keep the setting
experimental. These small burst results do not establish a gain on
large replacement indexes.

### Reproduce packed row consolidation without a server build

Use the Linux checkpoint fixture on an isolated test device. Supply its
actual block device and cgroup device number, and choose a new directory.

```sh
ANTFLY_BENCH_PACKED_DIAGNOSTIC=1 bash scripts/bench/run_hbc_lifecycle.sh \
  "$fixture" /dev/vda 254:0 "$out"
```

The diagnostic inserts 2,048 synthetic 128-dimensional vectors after
a 4,096-vector seed. It runs both arm orders at 300 read IOPS and
keeps the fixture hash, environment, logs and per-order JSON reports.
Compare ordinary four-bit postings with incremental rows, WAL trimming
and packing, ingestion and batched repacking, metadata ranges, deferred
age work and adaptive idle scheduling. To exercise the native payload
read-ahead planner on both layouts, also set `ANTFLY_BENCH_PAYLOAD_ADVICE=1`
and use a separate output directory. The default lifecycle command still
runs the larger four-arm experiment.

Inspect both `apply_rows_s` and `apply_and_drain_rows_s`. A faster
writer can leave a longer wait for consolidation. The cold payload
probes themselves take time before the first idle request and can
consume the quiet period. The rates exclude those probes. Use the
reported wait, work and device counters together. This short test uses
50 ms polling, intermittent reads during idle waits and a small base
eligible for early consolidation. It cannot qualify a large retained
index or establish a statistically significant change.

### Identify which thread incurred storage traffic

On Linux, `hbc_lifecycle.py` reports `thread_charges` under each arm.
Use `apply` to separate mutation capture, updates and persistence at
each replay boundary. The first sample includes the seed. Each entry in
`observed_workers` covers a checkpoint worker after admission. Multiple
workers can cover the same sequence. A null list means no observations.
The `search` entries count whole queries touching each phase, including
ones that crossed a phase boundary. Do not add overlapping phases.

These are Linux thread resource counters. The benchmark converts block
units to bytes and reports major faults separately. The kernel can
charge read-ahead to the requesting thread and charge parallel work to
a helper. Use cgroup device counters for physical requests. A zero
thread read count alone cannot establish cache residency or rule out a
wait for another thread's read. Older receipts without these counters
report null.

### Check sensitivity to the idle polling interval

The fixture rechecks eligibility after each declined request. A 500 ms
poll can make a short timer appear much longer. To isolate this effect,
prefix the ordinary four-run `run_hbc_lifecycle.sh` command with
`ANTFLY_BENCH_FINE_IDLE_POLL=1` and use a fresh output directory. This
changes only the recheck interval to 50 ms. It preserves the quiet
period, debt limits and checkpoint admission rules. Sustained mode
keeps searching between polls. Intermittent mode submits one search per
poll, so its request count can rise. Compare each profile with the same
profile and arm order at 500 ms. Check ordered digests, work time, waits
and throughput including drain. The wrapper emits one
`*.diagnostic.json` per run. The acceptance comparator rejects this
cadence even when both arms used it.

With Linux ReleaseFast fixture SHA-256
`8437f1f18f8a3f4f751523f003bc1d633c962f8d3f3a7543823ab29b15432df2`,
all four 50 ms diagnostics matched the ordered digests of their 500 ms
counterparts at `f44f7a843d`. The following ranges span the two load
profiles and both arm orders. Times include all nine windows.

| Incremental rows | 500 ms recheck | 50 ms diagnostic |
|---|---:|---:|
| Waiting for eligibility, s | 4.50–4.56 | 1.06–1.11 |
| Active work, s | 1.84–1.89 | 1.84–1.90 |
| Total drain, s | 6.34–6.44 | 2.90–2.96 |
| Apply and drain, rows/s | 2,587–2,637 | 5,069–5,212 |
| Worker overlap search p95, ms | 1.03–1.05 | 1.02–1.05 |
| Device reads | 270 | 269–270 |

The default layout delivered 2,219–2,225 rows/s at the finer interval.
Polling granularity explains most of the measured incremental wait in
this small fixture. The database has its own wakeup and admission paths.
Use the 500 ms measurements for the existing gate and measure server
timing independently.

### Small full rewrites after an append burst

Use the adaptive idle schedule above. At the eight-delta limit an
optional full rewrite now requires eight missed intervals, twice the
delta delay. Including the base, all nine segments must total at most
64 MiB and the pending WAL must cover at least their mean size. This
rule only advances due soft work under the experimental adaptive policy.
The original idle deadline and required checkpoint paths still apply.

Linux ReleaseFast fixture
`315f2c3dc2b103780e26c6fc2d4e7b1affbd73ef01f4b067c6f64457ab5d65b3`
used 4 CPUs, 8 GiB and 300 read IOPS. Starting with 4,096 synthetic
vectors it added 18,432 in nine windows. Both trial orders under both
reader loads passed the full gate. All 37 ordered boundaries matched
the previous experiment. Reopening recovered 549/800 recall hits.
The candidate accumulated up to 990 chunks across 228 leaves and
cleared all due debt. Search figures below use final-window p95 for
ingestion, pre-drain and steady state, and pooled overlapping requests
across the nine windows for background work. Ranges cover trial orders.

| Measurement | PR defaults | Adaptive candidate |
|---|---:|---:|
| Ingestion | 3.09–6.22 ms | 1.32–1.40 ms |
| Published before drain | 1.76–1.92 ms | 1.12–1.21 ms |
| Worker, continuous | 1.54–1.59 ms | 1.09–1.10 ms |
| Worker, intermittent | 1.49–1.53 ms | 1.81–2.08 ms |
| Drained warm | 1.24–1.39 ms | 0.96–1.08 ms |
| Guest reads / writes | 3,289–3,290 / 104–120 | 270 / 103–115 |
| Logical bytes per WAL byte | 2.64 | 2.28 |
| Device write bytes per insert | 1,460 | 1,470 |
| Active consolidation work | 3.51–3.84 s | 0.21–0.26 s |
| Eligibility waits | 0 s | 4.50–4.56 s |
| Apply rows/s | 6,557–7,080 | 27,910–28,765 |
| Rows/s including consolidation and waits | 2,776–3,013 | 3,368–3,439 |

The slowest relative drained window still improved p95 by 15.8%.
Intermittent worker overlap regressed even for the 72 same-position
queries in each order. The candidate waited before launching work while
the control began immediately. Those paired samples recorded no major
faults. The scheduling change reduced the last eligibility wait from
four polls to one. It did not reduce physical bytes written per insert.
These measurements cover the combined experimental settings and
cannot attribute all differences to the scheduling change.

As a diagnostic, the same binary repeated both orders with
`ANTFLY_BENCH_MATCH_IDLE=1`. With equal two-second pauses, 72 queries
per order overlapped both workers at matching positions. Worker p95
was 3.21 vs 2.46 ms with defaults first and 3.13 vs 2.28 ms with rows
first (defaults vs candidate). Neither burst incurred major faults.
The candidate's additional worker penalty relative to its no-worker
burst, minus the equivalent control penalty, averaged −0.15 and −0.09 ms.
Its p95 was +0.88 and +0.91 ms. This points to differing idle history
as a contributor to the intermittent result. Individual queries can
still slow down. These diagnostics change the schedule and do not
replace the original measurements. Keep the policy experimental.

### Reuse verified row locations during a full checkpoint

Set `ANTFLY_BENCH_CHECKPOINT_ROW_LOOKUP=1` on the focused Zig
fixture only. During a full rewrite the prototype looks up row chunks
and quantization origins in the validated map of overlay and delta
values, then consults only the base segment on a miss. It still checks
chunk framing and origin identity. A generation pin protects the borrowed
bytes. The full lifecycle gate requires hits in a measured full-rewrite
window. Initial publication alone cannot qualify the experiment.

Linux fixture `c2dffa6d0fb6c87b701e06e3fa35e806f691c952df98105045ba679b135afa1d`
used the experimental switch before it was restricted to test builds.
The same binary ran with reuse on and off, once in each order and
traffic pattern. Each trial also ran the PR defaults. Window nine
resolved 1,244 locations for 241 leaves from the map with no base
fallbacks. All eight runs preserved ordered rankings and recovered
549/800 hits. The table compares just the two incremental configurations.

| Final rewrite, including handoff | Existing lookup | Verified map |
|---|---:|---:|
| Continuous, defaults first | 32.85 ms | 35.46 ms |
| Continuous, candidate first | 33.28 ms | 33.19 ms |
| Intermittent, defaults first | 37.53 ms | 39.64 ms |
| Intermittent, candidate first | 38.35 ms | 37.98 ms |

Every final drain read 144 KiB in 16 operations and wrote 2,813,952
bytes. The existing lookup passed all four lifecycle runs. With the map
enabled, the intermittent candidate-first run failed the window-eight
steady gate at 2.12 ms versus 1.79 ms for PR defaults. The slow sample
used 2.12 ms of CPU and recorded zero major faults. This window preceded
the full rewrite. The data do not establish that the lookup caused the
regression or that avoiding repeated directory searches improves
physical locality. Keep the map experiment confined to the fixture.

### Isolate cold checkpoint reads

Build just the checkpoint test with `zig build install-checkpoint-layout-bench`
from `zig/` for the Linux guest architecture. On an isolated, throttled Linux
volume with cgroup v2 I/O accounting, run the following from a disposable
working directory. Supply the installed executable and the backing block
device's major and minor numbers.

```sh
ANTFLY_BENCH_SYNTHETIC_ROWS=16384 ANTFLY_CHECKPOINT_PREFIX=13108 \
ANTFLY_BENCH_DB_POLICY=1 ANTFLY_BENCH_COLD_PATCH_BASE=1 \
ANTFLY_BENCH_DENSE_IO_DEVICE="$device" \
ANTFLY_EXPERIMENT_PATCH_WINDOW="$window" ANTFLY_EXPERIMENT_SCAN_EDGES="$edges" \
"$fixture" --suite-filter "segmented HBC compares checkpoint layouts"
```

Compare (window, edges) settings (0,0), (1,0), (0,1) and (1,1).
The test syncs and verifies eviction of the original mapped base before
each delta. Newer deltas retain normal cache state. Sum the four
`checkpoint_cold` records for reads, writes, bytes and elapsed time
through publication. Use `ANTFLY_BENCH_RESTART_PATH=fixture` for additional
reader timings. Check the ordered probes and reopened recall. This
isolates storage costs and cannot qualify concurrent serving.

On Linux, `ANTFLY_EXPERIMENT_SCAN_EDGES=1` excludes pages containing
the first and last 64 bytes of each streamed quantized directory from
the writer's clean-page discard. For native row admission it also covers
up to 4 KiB at either end of nodes, node patches, posting states and row
manifests. Full checkpoints use this same policy for node, state and
manifest records while streaming scoring chunks normally. All hints
share a 32 MiB limit per native sink. The delta `edge_hint_bytes`
counter measures page-aligned advice issued on that path. Inspect the
`dense_admission` stage and device counters for full checkpoints. The kernel
may still reclaim those pages.
All file syncs and validation still run.
The policy can add discard calls and compete with other working sets.
Check serving latency under pressure and include compaction costs.
The paired lifecycle test below clears both options on its defaults arm.

Use `ANTFLY_EXPERIMENT_PATCH_WINDOW=1` for a separate paired delta
checkpoint trial. The worker reads contiguous quantized patch bases from
its pinned base file into at most 1 MiB of scratch. Newer full values,
tombstones, repacked leaves and gaps stop a group. The scalar lookup
still resolves newer patches and verifies the base of each replacement.
Compare identical input prefixes with the flag unset and set. Check
`window_calls`, `window_entries` and `window_bytes` on delta publications.
These count logical positional requests and decoded entries. Use guest
device counters for physical I/O. Heap-only stores and mappings without
positional reads will show zero calls. On Linux and macOS a resident
prefix can also bypass positional reads. `window_warm` counts these
entries. A fully resident trial cannot qualify cold I/O savings.
Compare with `--policy patch_window`
using shipping and patch_window receipts. Require publication of a
grouped read and fewer guest reads per inserted row both through catch-up
and through validation. Report the change in lookup time, bytes written,
concurrent search p95 and time through searchable catch-up.

To isolate optional node patch reads, add
`ANTFLY_EXPERIMENT_NODE_PATCH_BUDGET=1` to the cold checkpoint fixture.
On a decoded-base cache miss, an ordinary delta can emit the complete
replacement node when it fits in 8 KiB. The builder charges the entire
node against the lesser of 64 MiB and 1/16 of the sealed WAL bytes.
`direct_node_bytes` reports this charge, which bounds foregone patch
savings before file framing and alignment. This policy does not bypass
quantized lookups or inherited patch resolution during compaction.
For a synthetic screen, run `scripts/bench/run_hbc_node_budget.sh BINARY OUT`
with the Linux `checkpoint-layout-bench` binary. Append the Docker VM's
volume device and cgroup identifier (for example `/dev/vda 254:0`) for
cold trials at 300 read IOPS. The cold run uses two pairs in opposite
orders and writes `cold.json`. It checks 4,096 synthetic 1,536-dimensional
vectors, starting at 3,840 rows and adding four batches of 64. Compare
the identical WAL cuts, ordered results at five boundaries, recovered
rankings and recall before interpreting the physical counters.

On local Linux containers, the four cold trials on each branch produced
4,122 reads per control and 4,067 per bypass across the four checkpoints.
Delta output grew from 16,291,661 to 16,301,069 bytes. Across both branches
the four checkpoints took 13.67–13.69 seconds for the controls and
13.36–13.39 seconds for the bypass. These are fixture totals without
concurrent search traffic. A lower device read count here does not
establish a sustained ingestion benefit.

For the database comparison, run `--arm shipping` and `--arm node_budget`
from the same stopped seed and compare with `--policy node_budget`.
Require a published delta with a positive charge within the per-checkpoint
cap, lower total node lookup time and fewer guest reads through both
catch-up and validation. Device bytes written per insert must increase
by less than 5% in each interval. Include failed worker attempts when
summing lookup times. Only publication proves use of the new layout.

With `ANTFLY_BENCH_RESIDENT_PATCH=1`, the test writer constructs optional
patches only when the base already resides in the decoded patch cache.
On misses it writes complete values. Compare `patch_savings`, `written`,
and build time. The switch is test-only and does not change compaction.
These are logical bytes. The fixture omits concurrent traffic and query
checks can warm the page cache. Use the sustained trial for physical I/O,
scheduler interactions and release decisions.

For an isolated encoder comparison run the same layout test with
`ANTFLY_EXPERIMENT_CHECKPOINT_ANCHOR_FILTER=1` and again with it unset.
The optional 4 KiB bitmap skips impossible matches when encoding a
fragmented replacement with at least 4 KiB on both sides and a base
of at most 512 KiB. A positive bit still requires a full key comparison.
Compare `encode_ns` and total build time. Run `zig build lib-vectorindex-test`
to verify identical encoded patches, including deliberate bit collisions.

### Isolate conversion cost

For the rows arm, set `ANTFLY_BENCH_ROW_PROMOTIONS` to limit conversion
attempts on existing classic leaves per mutation capture. Compare zero,
12 and an unset limit. New leaf IDs remain eligible and existing native
leaves keep their normal update path. Report actual attempts from
`promotions` and compare WAL plus checkpoint bytes over all four updates.
A smaller first WAL can hide larger subsequent checkpoint writes.

Separately set `ANTFLY_BENCH_ROW_BASE=1` to enable native rows during
the initial capture. Report the initial build cost separately since
this changes the starting representation. Both switches are test-only.
The full and delta controls always start with classic leaves.

### Isolate metadata directory lookups

From `zig/`, compare the default value and tombstone probes with the
single seek used by filtered immutable overlays.

```sh
zig test -O ReleaseFast --dep antfly_hash \
  -Mroot=lib/vectorindex/src/posting_metadata_bench.zig \
  -Mantfly_hash=lib/hash/src/mod.zig --test-filter 'compare immutable overlay'
```

Each distribution exercises 327,680 lookups in sorted batches of 128.
The filter admits every key so this measures the cost after filtering,
including misses. Compare resolved positions, values and deletions. Keep
these CPU timings separate from physical I/O and full search latency.

For a server comparison of the same storage settings, use `--arm row_batch`
and compare with `--policy row_batch` using shipping, row_repack and row_batch
receipts. This adds idle batching, age deferral and metadata ranges to
row_repack. Require a published delta with more than 64 repacked leaves
and ordered rankings before and after restart. This measures the combined
policy. Individual switch effects require separate controls.

### Retain an unchanged base during append repacking

Compare `shipping`, `rows` and `row_tail` using the same seed, binary and
asynchronous witness schedule. Select `--policy row_tail` in vdb_compare.py.
Only the last arm adds `ANTFLY_EXPERIMENT_REPACK_APPEND_TAIL=1`.
An ordinary WAL delta can keep a previously published complete first chunk
and pack the small append runs together. The original debt age remains in
the manifest. Deletions, older redirects, expired debt, large tails and
full consolidation use the existing whole-leaf path.

The comparator requires published repacks with nonzero
`retained_row_base_bytes` and identical ordering. Retained bytes count
references reused across checkpoints and can overstate net savings.
Require fewer checkpoint bytes and fewer device write bytes per row
both through ingestion and through validation against both controls.
Keep this experiment disabled unless the lifecycle and serving gates pass.

In a local Linux Debug test capped at 300 read IOPS, two runs per arm
used 3,840 initial synthetic vectors and four batches of 64. For 1,536
dimensions, the four checkpoints together wrote 7,389,213 logical bytes
with ordinary row repacking and 7,129,070 with tail packing. WAL bytes
increased from 2,229,056 to 2,229,176. Cold checkpoint device reads rose
from 2,074 to 2,091. Build times overlapped. All eight ordered queries
matched at all five boundaries in both repeats. At 384 dimensions the
checkpoint totals were 2,223,540 and 2,171,205 bytes respectively.
These runs establish a small encoding saving. They do not establish
lower physical write traffic or faster sustained ingestion.

### Measure private append packing

For a separate comparison add `ANTFLY_EXPERIMENT_PACK_ROW_WAL=1` to
the batched lifecycle command below. This requires trimmed row WAL.
The writer combines complete unpublished runs from one capture without
requantizing. It considers up to 1 MiB per leaf and 8 MiB of source frames
per capture. Shared origins, published prefixes, partial runs and mixed
refinement widths retain their existing representation. Idle work with an
already funded checkpoint may include up to two additional young fragments
within 16 KiB and one eighth of the captured WAL, subject to the same
aggregate cap. This never initiates a checkpoint.

With delta trimming and batched idle repacking enabled, that same checkpoint
can consolidate new leaves whose origin and every referenced chunk are
already present in the captured WAL. It checks up to 256 changed entries
and uses only spare slots and bytes in the bounded idle plan. Existing
debt keeps priority. This avoids writing the young chunks and rewriting
them again when they age. The optimization does not apply during ingestion,
delta-chain folding, or when the builder lacks its optional workspace.

After folding, the planner can reapply the ordinary one-eighth budget to
the remaining young leaves. The first scan can end at 256 changed entries
because several generations can name the same leaf. The residual check
allows up to 1,024 debt entries, including repeated keys, and never reads
scoring data to choose candidates. An incomplete census defers the tail.
The ordinary allowance covers up to 16 young leaves. A captured WAL
can fund a larger remainder under the additional limits below. It cannot initiate a new checkpoint or displace due leaves.

Measure migration from a classic base and a native base separately. Compare
the initial checkpoint WAL and segment cost as well as the incremental
window. A native base can shift conversion work into initial construction.

### Compare the packed configuration at server scale

The short lifecycle diagnostic corresponds to the `row_packed_idle` arm.
Use the same driver, binary, seed, async witness setting and recovery
audit mode for shipping and candidate. Compare sealed or completed
runs with the same read cap.

```sh
python3 scripts/bench/vdb_compare.py --device "$DEVICE" --require-matched \
  --policy row_packed_idle "$shipping" "$row_packed_idle"
```

This compares the whole bundle. Read `adaptive_idle.published` to see
whether early consolidation actually ran. A large base can exclude
that optimization. Zero publications leave the effect of the idle
policy unmeasured. The comparison checks for WAL folding, published
row manifests, concurrent searches before and during repacking, and
clean warm snapshots after consolidation and restart. Review faster
searchable convergence and lower checkpoint bytes per insert separately
from warm latency.

For an older driver with `row_pack` and no isolated adaptive option, use
`--policy packed_lifecycle "$shipping" "$row_pack"` instead. This keeps
the existing flags and driver hashes and compares the packing bundle
without adaptive idle scheduling. Avoid comparing across driver hashes
or crediting either bundle comparison to one component.

At server scale compare `--policy row_pack` with shipping, row_batch and
row_pack receipts. Require folded runs in a durable commit, matching
ordered results and fewer guest device write bytes per inserted row
against both controls through catch-up and through validation. Report
the WAL and installed segment sizes separately. A larger WAL can make
the logical amplification ratio fall even when more bytes reach disk.

### Compare checkpoint I/O on packed native rows

Use identical builds, drivers and pre-insert snapshots. Supply shipping,
row_pack and row_edges receipts to `vdb_compare.py --policy row_edges`.
The last arm adds only `ANTFLY_EXPERIMENT_SCAN_EDGES=1` to packing.
For mixed layouts try `--policy row_io` with row_io as the third arm.
It also enables grouped quantized patch reads. A fully native workload
can bypass those lookups entirely. Report that as an unexercised policy.

For a separate cache experiment compare shipping, row_edges and row_cache
with `--policy row_cache`. The last arm adds
`ANTFLY_EXPERIMENT_REPACK_CACHE=1`. A streaming checkpoint can exclude
up to 8 MiB of newly repacked scoring chunks from clean-page discard,
within the same 32 MiB per-file edge budget. This is reclaimable page
cache. The cap applies to each sink and does not reserve memory across
concurrent checkpoints. Redirects, source runs and metadata have separate
lifetimes. Require nonzero `compact_hint_bytes` on a published checkpoint.
Look for fewer guest reads than both controls through validation. The
candidate must preserve write bytes or improve them against row_edges.

Require committed WAL folds, published edge hints, ordered agreement,
warm replacement timings before and after restart, and fewer physical
reads than both controls through catch-up and validation. Require lower
device write bytes than shipping and no increase against packing alone.
For row_io also require a grouped read on a published delta. Inspect
`checkpoint_hints` in the focused fixture to check the loaded and drained
prefixes separately. A lower checkpoint read count can move I/O into
subsequent queries, so include the first and steady waves.

### Gate search through consolidation

From `zig/`, run the paired ReleaseFast test on the 16,384-row public
prefix. Start from a clean environment without unrelated experiments.

```sh
ANTFLY_SEGMENT_FIXTURE="$PWD/v16384.bin" \
ANTFLY_CHECKPOINT_PREFIX=13108 \
ANTFLY_BENCH_SEARCH_LIFECYCLE=1 \
ANTFLY_BENCH_ROW_BASE=1 \
ANTFLY_EXPERIMENT_TRIM_ROW_WAL=1 \
ANTFLY_EXPERIMENT_INGEST_ROW_REPACK=1 \
zig build antfly-checkpoint-layout-test -Doptimize=ReleaseFast
```

For the batched consolidation comparison, run these exports in a fresh
shell before the command above.

```sh
export ANTFLY_BENCH_BATCH_RERANK=1
export ANTFLY_EXPERIMENT_DELTA_METADATA_RANGES=1
export ANTFLY_EXPERIMENT_BATCH_ROW_REPACK=1
export ANTFLY_EXPERIMENT_DEFER_AGE_REPACK=1
```

Run the branches serially with no competing builds. Retain every pair,
including failures. Compare each candidate with its own control. A fast
reopen does not excuse a regression immediately after consolidation.

For an order check, set `ANTFLY_BENCH_ROWS_FIRST=1`. This reverses
build order and uses the candidate as the first ranking reference.
All ratios still use defaults as the denominator. Separately set
`ANTFLY_BENCH_DEFAULTS_PAIR=1` to build defaults twice. This diagnostic
prints `checkpoint_calibration` instead of `checkpoint_gate` and cannot
qualify the candidate. Use only one of these switches at a time.

The control uses the current PR's default posting representation and
scheduler. The candidate enables native rows and trimmed row deltas.
Repeat with ingestion repacking off to isolate that policy. Omit
`ANTFLY_BENCH_ROW_BASE` to measure conversion from a classic base.
Both arms use the same four-bit HBC settings, search effort 0.50 and
external vector loader. Set `ANTFLY_BENCH_BATCH_RERANK=1` to also test
the sorted metadata path with an in-memory batch payload loader. Keep
the loader identical across arms. This isolates posting storage within HBC.
It excludes HTTP, text indexing, tenant policy and production disk limits.

The historical low-level fixture passes normalized effort directly to HBC.
At approximate efforts it retains the index's configured search width.
Use `ANTFLY_BENCH_DB_POLICY=1` in a separate paired trial to resolve width,
epsilon and rerank factor from the database policy and request exact result
scores. The ingestion stream uses its pinned generation's topology. This
does not exercise the database router or filtering. Keep policy settings
identical across arms and label the selected mode in results.

Use `ANTFLY_BENCH_BATCH_RERANK=1` with
`ANTFLY_BENCH_DISTANCE_RERANK=1` to exercise the exact distance callback
on both arms. The callback uses the same in-memory vector source and checks
each reference before scoring. The fixture rejects probes that bypass
distance metadata lookup. This models the database scoring interface.
Filesystem payload resolution, filters and RPC overhead still require the
larger database test. Keep the loader mode fixed across comparisons.

For the batch scratch fallback alone, test
`ANTFLY_EXPERIMENT_LEASE_BATCH_METADATA=1` separately. Native transaction
leases already retain metadata until the callback finishes. This flag
skips heap cache insertion when external payload caching is bypassed and
the transaction holds a posting generation. The primary exact distance
reranker already uses this approach. Report its results separately.

Set `ANTFLY_BENCH_RECALL_SWEEP=1` to compare the reopened arms after
all timing gates. Each effort (0.50, 0.55, 0.75, 1.0) must yield the
same ordered IDs in both layouts. The receipt prints request settings,
aggregate search time and hits against the exhaustive fixture oracle.
Compare recall across efforts. Effort 1 requests complete coverage.

Use `ANTFLY_BENCH_OPEN_TIMING=1` to break down restart time in local
test builds. Each stage prints a duration since the previous mark within
that trace. These marks omit work outside the traced functions. They are
diagnostics and can perturb short timings. The Linux device trace takes
precedence when `ANTFLY_BENCH_RESTART_PATH` is set.

Set `ANTFLY_BENCH_PIN_REQUEST=1` for a separate paired run with a fresh
native HBC snapshot per search. Timing includes snapshot acquisition and
release. The ingestion stream always holds its previous-prefix snapshot
for the insert round so its ordered oracle remains valid across publication.
Compare both arms in the same mode and report the mode with the results.

For a short consolidation comparison, use the lifecycle settings above
with the following environment and no external fixture.

```sh
export ANTFLY_BENCH_PIN_REQUEST=1 ANTFLY_BENCH_BATCH_RERANK=1
export ANTFLY_BENCH_SYNTHETIC_ROWS=8192 ANTFLY_CHECKPOINT_PREFIX=6144
export ANTFLY_BENCH_REQUIRE_WORKER_P95=1
```

The last setting fails a lifecycle run if either arm records fewer than
20 searches overlapping actual checkpoint construction. Increase the
synthetic size if needed. Report the sample count with p95. Count the
entire duration of each overlapping query and exclude requests that only
overlap the idle timer. Record the wait for that timer separately from
active build and publication time. Compare total written bytes per
inserted row across arms because their WAL sizes can differ.

For short builds that naturally finish in fewer than 20 searches, use
`ANTFLY_BENCH_REQUIRE_POOLED_P95=1` in place of the per-window sample
requirement. Set `ANTFLY_BENCH_WINDOWS=5`, `ANTFLY_BENCH_SYNTHETIC_ROWS=16384`,
`ANTFLY_CHECKPOINT_PREFIX=6144` and `ANTFLY_BENCH_DB_POLICY=1`. Report
`building_all` as a request-weighted distribution across the five growth
windows. It includes searches overlapping a checkpoint during ingestion,
published probes and drain. A request spanning several builds contributes
one latency and the sum of its overlapping intervals. Report `building`
separately for drain-only overlap. Older receipts counted only drain
probes in `building_all`. Keep those populations separate.
The JSON report aligns each arm’s `window_costs` with the searchable
boundary. Compare leaf and chunk debt with the work and policy wait,
device counters per phase, logical bytes per WAL byte, apply rate and
drain-only search latency. Short drains report count and maximum with
a null p95. `non_drain_worker_probes` counts pooled requests outside
drain. Keep the last full rewrite visible alongside earlier deltas.
Each window still requires active overlap, ordered rankings and
a passing steady-state comparison. A pooled p95 does not establish p95
for any individual window. Each arm allows at most 65,536 active samples
across all windows and fails on overflow.

To measure whether initial conversion pays back, set
`ANTFLY_BENCH_WINDOWS=3`, `ANTFLY_BENCH_SYNTHETIC_ROWS=12288` and
`ANTFLY_CHECKPOINT_PREFIX=6144` with lifecycle mode enabled. This runs
three successive groups of four 512-row inserts on the same open index.
Each group drains before the next begins. The suffix must divide evenly
into four commits per window, with one to 32 windows. The default is one.
Use the same total size for each comparison so the query stream is fixed.

The `checkpoint_window` line identifies the following phase samples.
`checkpoint_cumulative` sums suffix WAL and installed segments and the
time spent applying inserts. It excludes initial construction and idle
waits. Include the base separately when comparing native initialization.
Every window must pass the steady p95 limit. Ingestion throughput uses the
entire suffix. The final paired live and reopen checks use all rows.

For a paired Linux run with device counters, run
`python3 scripts/bench/hbc_lifecycle.py /path/to/fixture.log` from the
repository root. Capture both output streams from one filtered test.
The report checks ordered recovery, complete debt removal, per-window
steady p95, the paired live and reopened measurements, and ingestion
throughput. It requires 20 samples for each reported p95. A regression
exits nonzero even when the worker is much faster. Use the per-window
ingest, published and drained arrays alongside the pooled worker p95.
The physical counters cover the measured phase intervals and exclude
base setup, reopen and the shared paired probes. Delayed kernel writeback
can shift costs across intervals. Compare bytes per inserted row alongside
the logical ratio to WAL bytes. Apply throughput excludes idle time.

To exercise a full base checkpoint as well as deltas, use the following
eight-window profile in a clean environment. Set
`ANTFLY_BENCH_DENSE_IO_DEVICE` to the guest device's major and minor
numbers as described below. Verify 300 read IOPS on that same device in
`io.max` before starting the fixture. Run the same binary again with `ANTFLY_BENCH_ROWS_FIRST=1` on a
fresh volume. Capture each run separately and check both reports.

```sh
export ANTFLY_BENCH_SEARCH_LIFECYCLE=1 ANTFLY_BENCH_ROW_BASE=1
export ANTFLY_BENCH_DB_POLICY=1 ANTFLY_BENCH_BATCH_RERANK=1
export ANTFLY_BENCH_REQUIRE_POOLED_P95=1 ANTFLY_BENCH_WINDOWS=8
export ANTFLY_BENCH_SYNTHETIC_ROWS=20480 ANTFLY_CHECKPOINT_PREFIX=4096
export ANTFLY_EXPERIMENT_TRIM_ROW_WAL=1 ANTFLY_EXPERIMENT_PACK_ROW_WAL=1
export ANTFLY_EXPERIMENT_INGEST_ROW_REPACK=1 ANTFLY_EXPERIMENT_BATCH_ROW_REPACK=1
export ANTFLY_EXPERIMENT_DEFER_AGE_REPACK=1 ANTFLY_EXPERIMENT_SCAN_EDGES=1
export ANTFLY_EXPERIMENT_DELTA_METADATA_RANGES=1 ANTFLY_EXPERIMENT_PATCH_WINDOW=0
export ANTFLY_BENCH_RESTART_PATH=fixture
```

For a separate distance-scoring run set
`ANTFLY_BENCH_DISTANCE_RERANK=1` and `ANTFLY_EXPERIMENT_REPACK_CACHE=1`.
Add `ANTFLY_EXPERIMENT_DIRECTORY_CACHE=1` to spend the remainder of the
same 8 MiB allowance on the vector directory during a full rewrite.
Use `--policy row_directory` to compare shipping, row_cache and
row_directory on the database. Check `directory_hint_bytes` to confirm coverage. A run without a full
rewrite can report zero. Hints affect clean-page discard on Linux and
provide no guarantee of continued residency.

Use `ANTFLY_BENCH_SUSTAINED_DRAIN=1` for a separate diagnostic with
continuous searches between scheduler checks. Both modes check for work
every 500 ms when waiting on fragment age. By default the reader runs one
search per check. Keep time waiting for eligibility separate from worker
time. The worker p95 pools probes that overlap real builds, so report
their sample count and the overlap duration. The fixture uses closed-loop
traffic and cannot measure skipped scheduled arrivals.

Report `apply_rows_s` for the indexing path, `apply_and_work_rows_s`
including active drain, and `apply_and_drain_rows_s` including quiet
and age waits. The latter two charge each window separately and exclude
the dedicated read-only probes between phases. They measure the cost
of repeatedly requiring consolidation. Searchability is checked after
every append. Use `steady_p95_regression_pct` to identify failing windows.
Every window and both interleaved checks must stay strictly below 5%.

### Focused distance-scoring results

On Linux arm64 with 4 CPUs, 8 GiB and a 300 read IOPS cap, the eight
windows above produced 473/800 exhaustive hits with identical ordered
IDs at effort 0.50. The synthetic payloads were in memory. The following
runs used the earlier 32-leaf idle allowance. The p95s cover the final
window except worker latency, pooled across the whole run. Reads are
guest operations across all eight windows, excluding reopen.

| Policy | Ingest p95 ms | Before drain ms | Worker overlap p95 ms | Drained p95 ms | Reads | Worst steady window vs paired control |
|---|---:|---:|---:|---:|---:|---:|
| PR defaults, first pair | 2.87 | 1.47 | 1.46 | 1.53 | 2,823 | reference |
| Packed rows and repack cache | 1.51 | 1.48 | 3.21 | 1.39 | 422 | +4.58% |
| Add directory hints | 1.42 | 1.25 | 2.95 | 1.53 | 419 | +15.74% |
| Add directory hints and continuous traffic | 1.55 | 1.39 | 1.30 | 1.26 | 304 | +5.14% |

Each candidate had a separate defaults run. The last two failed the
steady gate. With continuous traffic, 94 probes overlapped candidate
builds versus 2,939 for defaults. Fragmentation peaked at 206 leaves
and 885 chunks. The candidate spent 0.202 s in active drain and 72.077 s
waiting for eligibility across eight forced drains. Defaults spent
3.644 s in active drain and zero waiting. Physical write bytes per
insert increased from 1,405 to 1,448. Treat the traffic change as a
diagnostic. It changes cache and CPU activity as well as probe count.

Raising the leaf cap alone to 64 with the quarter-share budget still
left 47 leaves in window seven. Their later checkpoint wrote 377,720
bytes and filled the eighth delta slot. Window eight then required a
full rewrite. The following results used continuous traffic and fresh
volumes in opposite arm orders. Both orders passed every steady gate.

| Metric | Defaults | Packed rows with both cache hints |
|---|---:|---:|
| Ingestion search p95 in window eight | 2.84–2.86 ms | 1.77–1.84 ms |
| Before consolidation p95 in window eight | 1.50–1.63 ms | 1.29–1.51 ms |
| Pooled worker overlap p95 | 1.49 ms | 1.33–1.41 ms |
| Worker probes | 2,859–3,009 | 96–98 |
| After consolidation p95 in window eight | 1.44–1.57 ms | 1.20–1.42 ms |
| Interleaved p95 after reopen | 1.64–1.65 ms | 1.33–1.46 ms |
| Guest reads | 2,823–2,824 | 307 |
| Guest writes | 92 | 95–105 |
| Guest write bytes per insert | 1,405 | 1,448 |
| Logical bytes per WAL byte | 2.60 | 2.31 |
| Apply rows/s | 6,527–6,544 | 29,869–30,122 |
| Active consolidation | 3.52–3.72 s | 0.20 s |
| Eligibility waits | 0 s | 72.08 s |
| Rows/s charging all eight drains | 2,633–2,718 | 225 |

Both arms retained identical order and recall. All 16,384 inserts were
searchable at the checked boundaries. A higher apply rate alone cannot
establish a sustained throughput gain when consolidation falls behind.

### Require a full rewrite before promoting a policy

The eight-window benchmark can finish exactly at the chain limit.
Use the following extension for release decisions. Run it twice on
fresh volumes with opposite arm orders. Preserve the production
checkpoint triggers and the original four 512-row batches per window.

```sh
export ANTFLY_BENCH_WINDOWS=9 ANTFLY_BENCH_SYNTHETIC_ROWS=22528
export ANTFLY_BENCH_SUSTAINED_DRAIN=1 ANTFLY_BENCH_DISTANCE_RERANK=1
export ANTFLY_EXPERIMENT_REPACK_CACHE=1 ANTFLY_EXPERIMENT_DIRECTORY_CACHE=1
# Run the fixture with the other settings above, saving each log.
python3 scripts/bench/hbc_lifecycle.py --require-full forward.log --opposite-order reverse.log
```

Check `turn_kinds` for a second delta immediately after a full rewrite.
The parser reconciles the number of turns and bytes against the idle
summary. Both arms must execute a full rewrite. Ordered results must
match throughout and after restart. Each post-drain p95 and the paired
live and reopened p95s must rise by less than 5% against PR defaults.
Keep apply throughput above 95% of the control and report all waiting
time. Repeat with sparse traffic before enabling any policy by default.
Unset `ANTFLY_BENCH_SUSTAINED_DRAIN` for both intermittent runs. Use
one command to require full rewrites under both loads and reject any
failed order, missing profile or mismatched fixture.

```sh
python3 scripts/bench/hbc_lifecycle.py forward.log --opposite-order reverse.log \
  --other-load intermittent.log intermittent-reverse.log
```

During an idle full rewrite, packed batching can consolidate fragmented
leaves it has already decoded. Extra work is capped at 128 leaves and
the smaller of 1 MiB and half the sealed WAL bytes. A forced publication
or foreground read pressure ends further optional work. Explicit flushes
and ingestion checkpoints retain the ordinary repack criteria.

The one-third delta budget took 47 young leaves (360,064 bytes) in
window seven and 57 (433,600 bytes) in window eight. The earlier
quarter-WAL cap allowed only 356,350 and 378,377 bytes respectively.
Both orders passed at eight windows with 240 guest reads, 16.01–16.02 s
waiting and 0.18–0.19 s active drain. Neither exercised a full rewrite.

Extending that candidate to nine windows exposed 228 fragmented leaves
and 990 chunks. The full checkpoint wrote 2,792,146 bytes, followed by
a second 733,222-byte delta. The final drain spent 30.04 s waiting and
the reopened p95 rose from 1.24 to 1.62 ms. The idle full-rewrite policy
above targets this specific failure. The nine-window fixture generates
queries after a larger prefix of synthetic vectors. Compare recall and
rankings only within each matched fixture size.

Absorbing already-decoded fragments into the idle full rewrite produced
one 2,805,099-byte checkpoint in window nine. Eligibility waits across
the nine windows fell to 18.02 s under continuous traffic, including the
two-second quiet period per window. The reverse-order run still regressed
on reopen. Mean leaf scoring took 0.769 ms versus 0.568 ms for defaults,
while reranking took 0.503 ms versus 0.501 ms. The intermittent run also
failed on reopen. The report exposes these components in
`reopened_mean_ms`. Vector loading is part of reranking.

### Nine-window results with contiguous scoring

A leaf with one live run can use the ordinary native scorer directly.
Multiple runs still share a prepared query and a single admission buffer
in the unfiltered approximate path. Both continuous-search runs preserved
ordered top-100 IDs through all 36 batches and reopen. Each arm matched
549/800 exhaustive neighbors. Both orders passed all steady gates. The
largest paired p95 increase was 4.13% while live and 0.81% after reopen.

| Metric | PR defaults | Candidate |
|---|---:|---:|
| Final window ingestion search p95 | 3.25–3.32 ms | 1.66–1.70 ms |
| Final window before consolidation p95 | 1.76–1.84 ms | 1.36–1.53 ms |
| Pooled worker overlap p95 | 1.58–1.64 ms | 1.44–1.49 ms |
| Worker probes | 2,745–2,836 | 104–108 |
| Final window after consolidation p95 | 1.29–1.55 ms | 1.31–1.47 ms |
| Interleaved reopened p95 | 1.31–1.34 ms | 1.32–1.35 ms |
| Peak fragmented leaves / chunks | 0 / 0 | 228 / 990 |
| Guest reads / writes | 3,289 / 104–110 | 269–270 / 104–116 |
| Guest write bytes per insert | 1,460 | 1,470 |
| Logical bytes per WAL byte | 2.645 | 2.281 |
| Apply rows/s | 6,495–6,669 | 28,536–29,487 |
| Active drain | 3.68–3.71 s | 0.22–0.23 s |
| Eligibility waits | 0 s | 18.02 s |
| Rows/s charging all nine drains | 2,828–2,849 | 976 |

All nine candidate windows drained in one turn. The quiet period still
cost two seconds per forced drain. No evidence here establishes a gain
for applications that require consolidation after each batch.

With intermittent traffic the reverse order passed. The forward order
failed window four (1.260 ms versus 1.169 ms, +7.75%). The defaults
against defaults calibration also failed windows one, two and four
while passing both interleaved checks. Retain the failed run. Variance
between separate timed windows does not establish a pass.

Intermittent worker overlap p95 rose from 1.53–1.58 ms to 2.65–2.80 ms
in both orders. The slowest candidate probes spent 3.47 and 3.68 ms on
CPU with zero major faults. This comparison samples the candidate's
shorter build interval. It cannot isolate processor frequency, scheduling
or additional work per candidate. Do not enable this policy by default
based on the continuous runs alone.

### Interpret checkpoint patch costs

In the worker log, `hits` counts pinned cache hits. A cold lookup can
still find an uncached base and produce a useful patch. For nodes and
quantized checkpoints separately, `_bases` counts resolved bases,
`_patches` counts replacements encoded smaller than the input, and
`_saved` sums the payload bytes avoided. Compare each saving to the
corresponding lookup time. These are build attempts. Use publication
receipts for committed bytes and guest device counters for physical I/O.

Use `longest_builds_ns` to inspect the longest worker per kind and
success status. The reader, CPU, pause and wall times come from one
worker. Additional patch, delta scan and handoff measurements require a
unique match on generation, sequence, kind and attempt. Older logs may
lack the attempt on these stages. Missing timings remain unknown. A
pause can occur inside another stage, so the durations are not additive.

### Compare searches at worker startup

`worker_cycle` pairs the first cycle of probes by growth window and
query ID when both searches overlapped their first checkpoint worker.
The fixture resets its query cursor at the first worker of each window
so eligibility probes cannot shift the first query in one arm. Check
that `same_position` equals `matched` before interpreting wakeup costs.
Compare scoring,
reranking, thread CPU and major faults for the intersection alongside
pooled latency for all overlapping requests. Fewer than 20 matched
requests leave the cycle p95 unavailable. For traces with cycle records,
full qualification requires at least 20 pairs, the same query positions
and overlap in every growth window. Historical logs lack this measurement.
The ordinary steady-state gate still applies to every window.

### Diagnose intermittent search interference

For a diagnostic run use the same nine windows, unset
`ANTFLY_BENCH_SUSTAINED_DRAIN` and set `ANTFLY_BENCH_MATCH_IDLE=1`.
Both arms wait for two seconds without a worker, run eight queries,
pause for another two seconds and repeat the same queries at checkpoint
launch. Earlier runs used a 500 ms second pause. Their reports have
a null `each_idle_ns` and cannot isolate worker cost from wakeup effects.
The fixture rejects already-running builds and additional eligibility
waits before the first turn. It checks ordered IDs in both bursts.
The extra pause and reference search time appear in `diagnostic_s`
and are excluded from drain work. These runs change the schedule and
cannot pass `--require-full`.

Use `matched_idle` in the JSON report. For each growth window, the
parser keeps only query positions that overlapped the first worker in
both arms. It reports coverage and computes paired changes against
the corresponding no-worker queries. The full worker distribution can
be dominated by later requests when one layout has a longer build.
Report both. Compare CPU and major faults before attributing an increase
to storage. A short overlap says nothing about later unobserved probes.
For historical traces with a shorter second pause, a difference between
bursts cannot be attributed to the worker alone. Equal idle intervals
remove that timing difference, but the reference always runs first. Query position also
determines which fixed query runs. Use `by_position` to compare like
queries across layouts.

Both diagnostic orders matched all 72 positions across nine windows
and produced identical ordered results. The ninth window performed a
full rewrite. None of the matched bursts recorded a major fault.

| Layout order | Matched worker p95, defaults / rows | All overlapping probes, defaults / rows | Pooled worker p95, defaults / rows |
|---|---:|---:|---:|
| Defaults first | 3.40 / 3.34 ms | 3,059 / 99 | 1.64 / 3.30 ms |
| Rows first | 3.34 / 3.13 ms | 3,138 / 103 | 1.58 / 3.01 ms |

The pooled discrepancy persisted even with matched idle history. The
longer control checkpoints contributed far more late probes. At matching
positions the candidate showed no p95 penalty in either order. Keep the
original intermittent gate failure on record. The extra pauses make these
diagnostics unsuitable as replacements for acceptance runs.

### Pairing warm searches at each consolidation boundary

For diagnosis set `ANTFLY_BENCH_PAIR_WINDOWS=1` on the nine-window
fixture. This keeps two independent live indexes. It advances both
through the same four batches and idle drain before advancing either
index again. At each boundary it alternates the leading layout per
query and wave. It checks ordered results for two warmup waves and
32 timed waves of eight searches per arm. The last boundary uses
`live_pair`. Earlier boundaries emit `window_pair`. Inspect
`paired_window_p95_ms` in the JSON report.

The diagnostic preserves the original post-drain test. It also fails
if any interleaved window reaches a 5% regression. Extra queries can
change cache state before the next insert, so the qualification command
rejects paired-window diagnostics. Use the original independent runs
for acceptance. In either mode `ANTFLY_EXPERIMENT_FUSED_NO_COPY=1`
applies only to the candidate. The lifecycle header records both settings.

The ordinary array scorer decides which rows to refine against the
cutoff on entry to a leaf. Streaming eight-row batches or scoring a
prefix-filtered leaf in several runs now keeps that same cutoff.
The heap still admits candidates in order. The small regression fills
a two-hit heap before the second batch and checks both refinement count
and the final ordered heap against array scoring.

For eligible unfiltered native row spans, leave the fused switch off to
borrow member IDs while computing the two score columns with the array
kernel. The row lease keeps IDs in scoring order. This avoids copying
IDs and physical positions and allocating vector decode buffers in
the approximate leaf pass. It does not bypass exact reranking.

Before the final subgroup drain guard, the borrowed-ID diagnostic
passed in both orders with identical ordered hits (549/800 exhaustive).
Across windows one through eight, interleaved p95 fell 3.9–19.4%
against PR defaults. After the full rewrite the two advantages were
0.9% and 0.5%. Neither layout issued device reads in the paired waves.
A separate experiment streaming scores directly into the heap missed
the live p95 threshold by a wide margin in one order (1.53 vs 1.31 ms).
These fixture results include the other row-storage changes. They do
not estimate the isolated effect of borrowing IDs.

### Independent borrowed-ID runs

Both continuous orders passed. The intermittent runs failed the
strict post-drain p95 check at windows three (+24.2%, defaults
first) and four (+53.4%, rows first). Each run recovered 549/800
exhaustive hits and preserved ordered results, including after reopen.
The test used the nine-window configuration above with the subgroup
drain guard and fused scoring off, before adding percentile logging.
ReleaseFast Linux arm64 binary SHA-256 was
`2eab859bb0ec66c3a3c7ff7094b062eb3c8463560710ec715172a5ef9a0cce5c`.

| Metric | PR defaults | Borrowed IDs with row storage |
|---|---:|---:|
| Final insertion window search p95 | 2.98–3.24 ms | 1.59–1.68 ms |
| Final pre-consolidation search p95 | 1.68–1.77 ms | 1.41–1.60 ms |
| Continuous worker overlap p95 | 1.44–1.56 ms | 1.39–1.40 ms |
| Intermittent worker overlap p95 | 1.54–1.56 ms | 2.43–3.01 ms |
| Final post-consolidation search p95 | 1.27–2.04 ms | 1.26–1.35 ms |
| Interleaved p95 after reopen | 1.21–1.31 ms | 1.19–1.30 ms |
| Maximum debt leaves / chunks | 0 / 0 | 228 / 990 |
| Guest reads | 3,289–3,290 | 269–270 |
| Guest bytes read | 16,441,344 | 3,325,952 |
| Guest bytes written | 26,910,720 | 27,090,944 |
| Guest write bytes / WAL byte | 2.666 | 2.300 |
| Apply rows/s | 6,427–6,810 | 24,042–29,153 |
| Active consolidation work | 3.63–4.04 s | 0.23–0.39 s |
| Forced age waits | 0 s | 18.02–18.24 s |
| Rows/s charging work and age waits | 2,707–2,837 | 961–976 |
| Index reopen time | 1.16–1.24 ms | 1.49–2.12 ms |

The WAL denominators differ. At the same number of inserts the row
layout wrote 0.67% more device bytes, despite its smaller ratio.
The device totals cover insertion, pre-drain searches, consolidation
and post-drain searches. Initial index creation and reopen are separate.
Charging the age wait after each window models a client that waits
for consolidation before resuming writes. It is not a measurement of
uninterrupted ingestion. Keep these optimizations opt-in.

The percentile trace uses the original warm sequence. For each
window, `steady_tail` reports the zero-based position of the first
probe matching p95, the number of tied samples, and four consecutive
quarter means. CPU time, scheduling counters and stage timings belong
to that probe. Read them separately from `window_max_counters`.

Both traced intermittent repeats failed one window. Defaults first
missed window nine at probe 64 of 64 (1.323 vs 1.210 ms). Rows first
missed window two at probe six (1.373 vs 0.981 ms). Neither p95 sample
faulted a page into memory from disk. Thread CPU times were 1.325 and
1.375 ms. In window two the candidate averaged 1.107 ms over the first
16 probes and 0.810–0.842 ms over each remaining group of 16. In window
nine even the last group averaged 1.131 ms. Both orders passed the
interleaved live and reopened comparisons. These observations do not
establish one common cause or justify discarding early samples.

### Counting rerank witnesses during consolidation

Set `ANTFLY_EXPERIMENT_COUNT_RERANK_BOUNDS=1` on the nine-window fixture
above, with fused scoring and paired windows disabled. The PR control
continues sorting retained upper bounds. The candidate counts how many
are strictly below the smallest outstanding lower bound. At least k such
witnesses prove the same stopping condition. An equal distance remains
eligible for the ID tie break. Required exact source witnesses still have
to be present.

The arm64 Linux ReleaseFast binary had SHA-256
`6412875724614842e730890ca406a7ebb2158b831bf037b05de79ce1a7ca7984`.
The fixture used 4 CPUs, 8 GiB and 300 read IOPS, with 4,096 base rows
and nine additions of 2,048 64-dimensional vectors. Both execution orders
passed under intermittent and continuous load. Every ordered result
matched, including after reopen. Both arms recovered 549/800 exhaustive
hits. Across the 36 individual post-drain windows the largest p95
increase was 3.0%. Each live and reopened comparison also passed the
strict 5% gate.

| Measure across four runs | PR defaults | Incremental rows with witness counting |
|---|---:|---:|
| Final insertion window search p95 | 3.16–3.93 ms | 1.43–1.55 ms |
| Before final consolidation p95 | 1.53–1.91 ms | 1.18–1.38 ms |
| Continuous worker overlap p95 | 1.43–1.58 ms | 1.29–1.31 ms |
| Intermittent worker overlap p95 | 1.45–1.51 ms | 3.23–3.26 ms |
| After final consolidation p95 | 1.66–2.03 ms | 1.16–1.19 ms |
| Interleaved p95 after reopen | 1.20–1.30 ms | 1.11–1.21 ms |
| Maximum fragmented leaves / chunks | 0 / 0 | 228 / 990 |
| Guest reads / writes | 3,289–3,290 / 108–118 | 269–270 / 115–116 |
| Guest bytes read | 16,441,344 | 3,325,952 |
| Guest bytes written | 26,910,720 | 27,090,944 |
| Device write bytes / WAL byte | 2.666 | 2.300 |
| Active consolidation work | 3.45–3.70 s | 0.22–0.35 s |
| Policy waits across nine forced drains | 0 s | 18.02–18.21 s |
| Apply rows/s | 6,598–6,805 | 29,831–30,685 |
| Rows/s including active consolidation | 2,856–2,954 | 19,209–22,520 |
| Rows/s including work and forced waits | 2,856–2,954 | 962–979 |
| Index reopen time | 1.08–1.37 ms | 1.55–2.14 ms |

The intermittent worker comparison pooled 104–110 overlapping queries
for rows and 2,845–2,930 for defaults. The different worker lifetimes
change how heavily the first requests after idle influence p95. The
candidate still wrote 0.67% more bytes for the same inserts. Keep the
storage and scoring changes opt-in. These measurements compare the
combined candidate against PR defaults.

Use `--policy row_bounds` for the snapshot comparison against shipping
and the immediate parent `row_directory`. Require lower replacement
and reopened warm p95 than the parent, with identical ordered results.
Counting changes CPU work, so equal device traffic versus the parent
is acceptable. The existing shipping comparison still requires savings.

Use `--policy scan_edges` to isolate writer-side retention of directory
metadata on ordinary delta checkpoints. Run `shipping` and `scan_edges`
from the same stopped snapshot. The comparison requires observed
published delta hints, zero hints in the control, no experimental reader
hints, lower reader setup time per directory both overall and in the
newest segment, and fewer physical reads per row through catch-up and
through validation. It retains the ordered-result and latency gates.

The first published delta in the `1ccb16bd9a` public shipping trial wrote
1,050,236,932 bytes for a 130,949,883-byte WAL prefix. The worker took
183.64 s, including 152.20 s opening 7,470 new directories. Installation
took 155 ms. This observation describes one worker during ingestion.

To reproduce both sources of cold reads independently, use the cold
patch-base recipe above with 6,144 rows, prefix 4,096 and
`ANTFLY_BENCH_SYNTHETIC_DIMS=1536`. Linux fixture SHA-256
`8437f1f18f8a3f4f751523f003bc1d633c962f8d3f3a7543823ab29b15432df2`
gave the following totals over four checkpoints per setting at 300 IOPS.

| Patch window | Retain edges | Reads | Device read bytes | Directory setup, ms | Checkpoint wall, s |
|---|---|---:|---:|---:|---:|
| Off | Off | 4,042 | 16,805,888 | 852.14 | 13.41 |
| Off | On | 3,801 | 15,777,792 | 0.82 | 12.41 |
| On | Off | 904 | 17,039,360 | 591.82 | 3.08 |
| On | On | 663 | 16,011,264 | 0.50 | 2.10 |

Each delta arm wrote 32,266,555 segment bytes and recovered 503 of 800
exhaustive neighbors on reopen. Retention requested 3,391,488 bytes.
Patch windows covered 127 records. Forced eviction makes old-base I/O
a larger share here than in the server observation. These single runs
do not establish a server speedup or qualify a change of defaults.

### Checking where cold reads move across checkpoint stages

Use the Linux checkpoint-layout benchmark in separate disposable containers
with 4 CPUs, 8 GiB memory, swap disabled and 300 read IOPS. These synthetic
Debug diagnostics use 4,096 rows and a 3,840-row prefix. They measure guest
device operations. The controller permits short bursts. Do not extrapolate
these times to sustained throughput.

For the four-delta profile set `ANTFLY_BENCH_COLD_PATCH_CHAIN=1`,
`ANTFLY_BENCH_TIGHT_SCAN_EDGES=1`, `ANTFLY_BENCH_DB_POLICY=1`,
`ANTFLY_BENCH_SYNTHETIC_DIMS=384`, `ANTFLY_BENCH_SYNTHETIC_ROWS=4096`,
`ANTFLY_CHECKPOINT_PREFIX=3840`, `ANTFLY_BENCH_RESTART_PATH=fixture` and
`ANTFLY_BENCH_DENSE_IO_DEVICE` to the volume device number. Run the
`segmented HBC compares checkpoint layouts` test. Use the same binary and
device for every arm. Compare the three logs with
`python3 hbc_lifecycle.py shipping.log --member-chain delta_paired.log paired_members.log`.
Use the flags from `vdb_scale.arm_args` for each policy. The tight profile
caps retained edge hints at 384 KiB per delta for this fixture.

| Four cold deltas | Patch reads | Scan and seal | Reader setup | Total reads | First eight searches after reopen |
|---|---:|---:|---:|---:|---:|
| shipping | 1,173 | 41 | 161 | 1,375 | 25 |
| delta_paired | 1,173 | 41 | 19 | 1,233 | 18 |
| paired_members | 1,173 | 1 | 59 | 1,233 | 18 |
| checkpoint_plan | 84 | 41 | 161 | 286 | 25 |
| planned_reserved | 84 | 41 | 19 | 144 | 18 |
| planned_paired | 84 | 41 | 19 | 144 | 18 |
| planned_paired plus INHERIT_DELTA_SCANS | 84 | 41 | 12 | 137 | 18 |
| Previous row plus DELTA_MEMBER_HINT | 84 | 1 | 12 | 97 | 18 |

Both trials of each configuration agreed on read counts. Publication and
reopen itself each recorded zero additional reads. All 16 trials matched
the ordered IDs at five boundaries and after reopen, with 522 of 800
exhaustive top-100 hits. The four segments totaled 4,551,942 bytes plus
128 bytes when pairing was enabled. Pairing showed no extra read saving
over planned reservation here. Without reader inheritance, caching the
23 membership decisions moved 40 reads to the next stage. With inheritance
it saved 40 reads, but the two elapsed times overlapped the control.
These results support testing planned reservation first.

For full rewrites, set `ANTFLY_BENCH_FLATTEN_STAGES=1` when running
`run_hbc_flatten.sh BINARY DEVICE MAJOR:MINOR NEW_DIRECTORY`. The optional
profile replaces the private scan window arm with topology, scan and
vector-directory planning together. It compares two runs in opposite
orders, checks the ordered results, recall, WAL and rewritten size and
reconciles the five phase counters against the whole cold rewrite.
An I/O attributed to a phase can include work requested earlier.

| Full rewrite policy | 384 dimensions, reads | Wall ms | 1,536 dimensions, reads | Wall ms |
|---|---:|---:|---:|---:|
| shipping | 134 | 432–448 | 149 | 338–474 |
| flatten_defer | 134 | 443–448 | 149 | 256–297 |
| flatten_scans | 129 | 349–358 | 149 | 325–466 |
| flatten_stages | 80 | 236–241 | 91 | 99–325 |

For each dimension both repetitions agreed on reads. Within each fixture
the four policies matched on ordered results, recovery probes and bytes
read and written. At 1,536 dimensions the combined plan reduced directory
reads from 18 to 1. Topology and scans together fell from 99 to 58.
Elapsed time overlapped deferral alone. The 1,478,656 bytes read and
5,316,608 bytes written for each rewrite show no write amplification
improvement. The fixture forces the rewrite and does not measure frequency.

A second screen asked whether a complete scan row from the newest delta
could replace reconstruction from older patches. Use the cold suffix and
restart controls described below with 4,096 rows, 1,536 dimensions,
`ANTFLY_CHECKPOINT_PREFIX=3968`, scan directories enabled,
`ANTFLY_EXPERIMENT_DEFER_CHECKPOINT_PATCHES=1` and
`ANTFLY_BENCH_FLATTEN_HASH=1`. The digest covers the entire published
segment after checkpoint timing ends and before the next eviction.
Compare pairs with `python3 hbc_lifecycle.py control.log --replica-suffix copy.log`
or `--planned-suffix planned.log`.

| Full rewrite after three 32-row deltas | Device reads | Read bytes | Wall ms |
| --- | ---: | ---: | ---: |
| Deferred patch replay | 165 | 2,252,800 | 517–524 |
| Current scan rows | 494 | 2,297,856 | 1,615–1,618 |
| Current scan rows with read-ahead | 165 | 2,297,856 | 517–536 |
| Deferred replay with all three read plans | 65 | 2,252,800 | 210–217 |

Each arm ran twice. Each file had the same SHA-256 and all ordered results
matched. `ANTFLY_BENCH_FLATTEN_REPLICA=1` reconstructed 14 of 14 eligible
quantization values from verified current delta rows, checking canonical
membership, length and the patch result CRC. This only tests an alternative
copy of the result. It cannot prove every earlier patch base was valid.
The code runs only in the test binary. Adding `ANTFLY_BENCH_REPLICA_HINT=1`
requested 1,425,408 bytes of read-ahead per rewrite. Even with hints the
alternative did not beat replay. Keep normal chain verification.
For the last row use FLATTEN_PAGE_PLAN, FLATTEN_SCAN_PLAN and
FLATTEN_DIRECTORY_PLAN under `ANTFLY_EXPERIMENT_` without either replica
flag. Topology reads fell from 106 to 31, scan reads from 18 to 11 and
directory reads from 19 to one. These measurements isolate a single
cold full rewrite. They do not predict its duration during active serving.

To test pressure interruptions on the same 3,968-row prefix, keep all
three plans enabled. Run once with `ANTFLY_BENCH_FLATTEN_INTERRUPT=drop`
and once with `resume`, then reverse the order. Each window interrupts
after the first successful hint. The control discards the remaining
hints. The treatment releases the planner lock, resumes on a later
record and charges only unissued ranges against the remaining budget.
Ranges are sorted by file offset, so each merged range tracks the last
node ID that still needs it. Neither arm changes demand reads, checksum
validation or WAL ordering.

Use `python3 hbc_lifecycle.py replay.log --interrupted-suffix drop.log resume.log`.
The comparator checks both plans against the same canonical full file
and ordered results. It requires an interruption in both topology and
scan construction and checks the number of resumed calls independently
for each phase. On two local Linux runs at 300 read IOPS the dropped
windows took 471–476 ms and 145 reads. Resuming 20 topology and 7 scan
hints took 208–220 ms and 65 reads. All four read 2,252,800 bytes.
This injects a short interruption. Persistent pressure can still
prevent speculative reads for the remainder of a window.

For a separate sustained run use `--policy flatten_stages` with all four
arms listed above. The comparator requires actual topology, scan and
directory hints in the same full publication. For deltas use
`--policy planned_paired` with shipping, checkpoint_plan, planned_reserved
and planned_paired. Keep the driver, seed, binary and witness schedule
fixed across each group. Neither screen can establish serving performance
or justify switching production defaults by itself.

### Repeated reads between topology and scan construction

Run the following from the Zig directory with a Linux checkpoint fixture.
Replace the device and major/minor pair with those of the Docker volume.

```sh
ANTFLY_BENCH_REFAULT_SCANS=1 ANTFLY_BENCH_SYNTHETIC_DIMS=1536 \
  bash ../scripts/bench/run_hbc_flatten.sh "$binary" /dev/vda 254:0 "$new_output"
```

This runs the same three-delta full rewrite in forward and reverse order.
The retained pair leaves pages alone after topology. The evicted pair
drops the four synced synthetic inputs again before constructing the scan
directory. Both pairs toggle only FLATTEN_SCAN_INPUTS on top of
`flatten_stages`. The report checks the eviction markers, complete output
file hash and ordered query results. Forced eviction is a stress test.
It does not measure how much data a real deployment evicts.

On a 4,096-row synthetic fixture at 300 read IOPS, both evicted trials
went from 110 to 47 scan reads and 190 to 127 total reads, each reading
1,933,312 bytes. Wall time ranged from 486–666 ms for the control and
417–548 ms for the added planner. With retained pages both paths used
91 reads. These observations support fewer reads after eviction. The
timing ranges overlap and the encoded checkpoint size did not change.

For sustained tests, use `--policy flatten_inputs` with `shipping`,
`flatten_stages` and `flatten_inputs` from the same binary. The latter
adds immutable node dependencies and borrowed code ranges to the scan
plan. Its published `scan_input_ranges` counts extra candidate extents
before coalescing. It does not count physical reads. Require a full
publication with all three planners active and extra extents present,
matching ordered results, and lower device reads per row through both
catch-up and validation compared with each control. Keep the existing
throughput, recovery, serving and write amplification checks.

### Isolating the second node traversal

The centroid writer revisits nodes after topology serialization. To
separate that work from candidate scan reads, run the isolated Linux
fixture with the same synthetic inputs and cgroup as above.

```sh
ANTFLY_BENCH_REFAULT_CENTROIDS=1 ANTFLY_BENCH_SYNTHETIC_DIMS=1536 \
  bash ../scripts/bench/run_hbc_flatten.sh "$binary" /dev/vda 254:0 "$new_output"
```

This profile keeps the scan input planner on in every arm. The
`inputs` suffix toggles only `FLATTEN_CENTROID_PLAN`. Eviction runs
release the four synced fixture mappings just before centroid construction.
Retained runs leave them alone. The centroid interval is part of topology
and must not be added to total device reads. The planner visits only the
winning node and its patch dependencies. Hints yield to foreground pressure.
The ordinary reader still resolves and validates the data.

| Local Linux Debug, 4,096 rows, two orders | Centroid reads | Whole rewrite reads | Whole rewrite bytes read | Whole rewrite ms |
|---|---:|---:|---:|---:|
| Retained | 0 | 91–92 | 1,478,656 | 105–312 |
| Retained with planner | 0 | 91–92 | 1,478,656 | 64–182 |
| Evicted | 86 | 185–186 | 1,933,312 | 479–482 |
| Evicted with planner | 37 | 137 | 1,933,312 | 314–472 |

All eight runs matched on ordered results, recall counts and the SHA-256
of the 5,305,622-byte output. The test binary SHA-256 was
`41284fb33b89ddcbeaa707a6939be6ca9c97438dab4d8748389804876a8cbe22`.
Both retained treatments issued zero centroid hints. The timing spread
and forced eviction limit inference about sustained ingestion.

For sustained comparison use `--policy flatten_centroids` with
`shipping`, `flatten_stages`, `flatten_inputs` and `flatten_centroids`.
Require valid centroid hints and scan inputs on the same full publication.
A warm-only run cannot establish cold savings. Inspect
`staging.centroid` and `staging.topology_excluding_centroid` in milliseconds
alongside the inclusive topology cost. Require fewer device reads per row
through catch-up and validation against all controls. Checkpoint output
size and mutation throughput remain separate gates.

### Reusing verified nodes across full checkpoint passes

Run `run_hbc_flatten.sh` with `ANTFLY_BENCH_NODE_PREFIX=1` and
`ANTFLY_BENCH_SYNTHETIC_DIMS=1536`. Both arms use the centroid planner.
Only the treatment copies a prefix of verified topology records for
the centroid and scan passes. Each pass walks the buffer independently
in node order. The worker requests up to 32 MiB of optional compaction
credit, checks pressure between batches of 64 nodes and releases the
buffer before writing the vector directory. A refused reservation, a
missing record or early release falls back to the original resolution
path. Keep the separate patched-node retention experiment off.

In a local Linux screen with 4 vCPUs, 8 GiB and 300 read IOPS, four
64-row batches extended a 3,840-row prefix. Each treatment used 317,546
of 376,832 reserved bytes and reused 46 centroid inputs and 45 scan
inputs. Both orders produced the following physical read counts.

| Cache condition before centroid pass | Planner | Planner with retained nodes |
|---|---:|---:|
| Normal | 91 | 91 |
| Forced eviction | 136 | 119 |

After eviction, retention cut centroid reads from 37 to zero.
Other stages absorbed part of the saving. All eight runs matched on
ordered results, recall counts and the hash of the 5,305,622-byte output.
Wall times overlapped. This experiment isolates reuse under eviction.
It establishes no sustained throughput or write amplification gain.
Binary SHA-256 was
`448e81e42841905a4b3cc821ce1f513047e3d3e9ece909e2aa7ff3da2afcdb15`.

For sustained comparison, append `flatten_prefix` to the four
`flatten_centroids` controls above and use `--policy flatten_prefix`.
Require scan reuse on the same full publication as the plans. A fully
retained prefix may need no additional centroid or node hints. Report
reserved and used bytes per checkpoint together with physical reads
per row through catch-up and validation. Leave retention opt-in until
both read windows improve without compromising serving or recovery.

### Compact scan membership in the same node buffer

For large nodes, the centroid bytes can consume most of the 32 MiB
prefix budget. Once the centroid writer consumes a node, the scan pass
needs only its leaf flag and member IDs. `flatten_members` reuses that
space in node order and appends subsequent memberships until the buffer
fills. A complete packed prefix bypasses compaction. Missing entries
and pressure-triggered releases use ordinary node resolution. The
buffer belongs to one builder and has no persisted representation.

For the Linux screen, use a test-only 128 KiB budget in both arms to
force a partial prefix at 4,096 rows and 1,536 dimensions.

```sh
ANTFLY_BENCH_FLATTEN_MEMBERS=1 ANTFLY_BENCH_SYNTHETIC_DIMS=1536 \
  scripts/bench/run_hbc_flatten.sh "$binary" "$device" "$number" "$out"
```

Compare retained inputs and a forced eviction immediately before the
scan. Both controls retain packed nodes. Require identical output hashes,
ordered results, recall counts and WAL bytes. A treatment that cannot
serve additional scan nodes is inconclusive. Compare physical scan reads,
total reads, bytes and wall time independently. The small test cap has no
effect in a production build.

For a sustained comparison, append `flatten_members` to the
`flatten_prefix` arms and use `--policy flatten_members`. The comparison
requires at least one planned full publication with more scan hits than
centroid hits, and checks that the control lacks compact memberships.
`prefix_used` reports the representation retained for scans and
`prefix_reserved` reports the full allocation.

The local Linux screen (4 vCPUs, 8 GiB, 300 read IOPS) held the
centroid pass at 19 hits and raised scan hits from 18 to 45. Both
orders of each comparison matched on the 5,305,622-byte output hash,
all eight ordered queries at five boundaries, 635/800 recall hits
and the 832,957-byte WAL prefix. The first control overlapped the end
of a separate native fixture on the host. Treat timings as exploratory.

| Pages before scan | Buffer | Scan reads | Total reads | Total read bytes | Build ms | Build and publish ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Retained | Packed | 17, 16 | 92, 91 | 1,478,656 | 107, 126 | 163, 133 |
| Retained | Compact | 17, 16 | 92, 91 | 1,478,656 | 119, 117 | 174, 125 |
| Evicted | Packed | 43, 42 | 123, 122 | 1,794,048 | 227, 377 | 293, 421 |
| Evicted | Compact | 40, 40 | 120, 120 | 1,720,320 | 205, 184 | 212, 193 |

Compaction saved 72 KiB after eviction. With retained pages the two
configurations read the same bytes and timings overlapped. This is a
small checkpoint read optimization. It leaves write volume unchanged
and does not establish a sustained throughput improvement. Keep it
opt-in. Linux binary SHA-256 was
`44e3b58dea198b3e4f4b1479abc05eac60e8d86d3fce102dbc3f482a31b6543f`.

### Isolating delta and full checkpoint planning

Use the same cold suffix, hash, eviction and restart settings as the
3,968-row prefix above. Clear the experiment flags between runs. Compare
shipping, CHECKPOINT_PAGE_PLAN alone, the four flags in `flatten_stages`
and their union (`checkpoint_stages`). Run the four arms in reverse order
for the second repetition. For each repetition use

```sh
python3 hbc_lifecycle.py shipping.log --checkpoint-matrix delta.log full.log both.log
```

The comparison checks planner activity on each of three delta checkpoints
and the final full rewrite, including phase I/O totals. It requires the
same fixture, WAL size, ordered results across five boundaries, recall
counts and SHA-256 of the final segment. Each arm reopens the chain
before the rewrite. The four checkpoint intervals exclude insertions,
restart and search probes.

| Local Linux Debug, 4,096 synthetic vectors, 1,536 dimensions, 300 read IOPS | Checkpoint reads | Checkpoint seconds |
| --- | ---: | ---: |
| Shipping | 2,334 | 7.659–7.700 |
| Delta planning | 380 | 1.176–1.181 |
| Full rewrite planning with patch deferral | 2,234–2,235 | 7.348–7.362 |
| Both | 280 | 0.889–0.927 |

The combined planners saved 100 reads beyond delta planning in both
orders. The same 13,956,803 segment bytes were emitted in each arm.
Planning improves read locality. Reducing write amplification requires
a change in what gets written or how often checkpoints run.

For sustained validation run `vdb_compare.py --require-matched` with
`--device` set to the guest data device and `--policy checkpoint_stages`.
Supply trial directories in order of `shipping`, `checkpoint_plan`,
`flatten_stages` and `checkpoint_stages`. Keep the seed, driver, binary,
asynchronous witness schedule and recovery audit identical. Compare the
combined arm with each individual planner through validation. Review
unchanged or increased checkpoint bytes per row and any failure to
improve searchable throughput against shipping separately from read I/O.
Use `vdb_revisions.py compare-bases` for the independent base comparisons.
The small fixture cannot establish a production default.

### Cold immutable patch chains

For a focused Linux diagnostic, run the standalone checkpoint layout
fixture on a disposable volume with `ANTFLY_BENCH_COLD_PATCH_CHAIN=1`
instead of `ANTFLY_BENCH_COLD_PATCH_BASE=1`. The fixture syncs and evicts
every preceding segment before each of four classic deltas. The WAL and
application caches remain resident. Use separate processes, the same
binary, and the same device cap. For the 6,144-row synthetic case use
1,536 dimensions, a 4,096-row prefix and the DB policy. Enable scan
edges, patch windows and inherited scans in both processes. Set
`ANTFLY_EXPERIMENT_DELTA_PATCH_READS=1` only in the second process.

Run `python3 scripts/bench/hbc_lifecycle.py control.log --cold-chain candidate.log`.
The report requires matching ordered IDs across all five boundaries and
reconciles phase counters with device totals. The patch interval includes
key selection and writing logical values. The next interval covers scan
construction and sealing. Reader staging and publication are separate.
Counters include all cgroup I/O over each interval. The fixture excludes
concurrent production traffic and cannot establish a lifecycle pass.

The optional Linux patch-window extension issues a bounded WILLNEED hint
on the pinned mapping for a selected cold delta value larger than a
page. The range starts on the first cold page, ends at the selected
value and is capped at 256 KiB. Mapped bytes remain authoritative and go
through the same checksums and recursive patch validation. Values outside
the size bounds, warm values and unsupported mappings retain normal
access. For server comparisons use `--policy delta_patch_reads` with
`shipping`, `patch_window` and `delta_patch_reads`. Published call and byte
counters measure requested bytes. Use guest device counters to evaluate
actual savings through catch-up and validation.

The Linux ReleaseFast binary with SHA-256
`a05be725ab59a91ff618d5b9352d1669c44bda27c27d74e9f1b39fab8a9e0a70`
ran both orders under 4 CPUs, 8 GiB with swap disabled and 300 read
IOPS. Across four checkpoints each run read 26,103,808 device bytes
and wrote 32,266,555 segment bytes for 8,123,200 WAL bytes. Each run
returned identical ordered results, including after reopen, with 503/800
exhaustive neighbors recovered. Eight queries at five boundaries had
the same ordered ID digest.

| Cold chain total | Patch window | Patch window plus bounded delta advice |
|---|---:|---:|
| Physical reads during patch processing | 3,113 | 1,564 |
| Additional reader preparation reads | 14 | 14 |
| Build and publish seconds | 10.21–10.25 | 4.99–5.02 |

A discarded buffered-read prototype took 3.00 seconds but increased
device bytes to 34,353,152. The server comparison flags over 5% extra
bytes per insert through catch-up or through validation against either
control. The isolated trial does not establish concurrent serving
performance. It leaves Linux advice off by default.

### Grouped cold patch inputs

Repeat the cold chain with `ANTFLY_EXPERIMENT_DELTA_PATCH_READS=1` on
both sides. Enable `ANTFLY_EXPERIMENT_GROUP_DELTA_READS=1` only on the
candidate. Keep the node budget off. The planner looks ahead at most 32
keys in the pinned generation and extends a hint up to 256 KiB. It stops
before a gap containing an unselected page, a newer complete replacement
or tombstone, a cache hit or a repacked value. A newer patch still depends
on the previous value. The hints leave checksum verification and logical
patch application unchanged.

The isolated Linux ReleaseFast binary with SHA-256
`9f143ccc35d807367277d702a97de751572321d7e607ade83de3d32359ed1b07`
ran both orders with the 6,144-row profile above.

| Four cold checkpoints | Individual advice | Grouped advice |
|---|---:|---:|
| Patch phase physical reads | 1,563–1,564 | 996 |
| Reader preparation reads | 14 | 14 |
| Total device read bytes | 26,103,808 | 26,103,808 |
| Build and publish seconds | 5.03–5.10 | 3.19–3.25 |
| Segment bytes | 32,266,555 | 32,266,555 |

All four runs recovered 503/800 neighbors and the same ordered ID digest
across five boundaries. Requested advice bytes increased even though
device bytes were constant. This measures neither foreground interference
nor full-server throughput. For that comparison use `--policy group_delta_reads`
with `shipping`, `patch_window`, `delta_patch_reads` and `group_delta_reads`.
Publication logs count successful grouped advice calls. Require fewer
physical reads through catch-up and validation than both the individual
advice arm and shipping. Keep the optimization opt-in pending those checks.

### Bounded direct node writes with grouped patch reads

Compare grouped reads alone with grouped reads plus
`ANTFLY_EXPERIMENT_NODE_PATCH_BUDGET` using
`hbc_lifecycle.py control.log --cold-chain candidate.log --direct-nodes`.
The planner skips prospective direct writes without charging the budget.
Only serialization spends it. The planner still rejects gaps containing a
whole unused page.

On the 6,144-row, 1,536-dimensional Linux fixture at 300 read IOPS, both
arm orders reduced physical reads from 1,010 to 954 and bytes read from
26,103,808 to 25,255,936 across four 512-row increments. Segment bytes
rose from 32,266,555 to 32,307,707 for 8,123,200 WAL bytes. Direct nodes
consumed 490,989 budget bytes. Ordered results matched at all five
boundaries and both arms recovered 503 of 800 exhaustive neighbors.
Build plus publication fell from 3.436 to 3.004 seconds in one order and
rose from 3.195 to 3.281 seconds in the other. Faster node lookup coincided
with slower quantized lookup. Keep this option experimental until the
physical savings produce a repeatable lifecycle benefit.

### Writer advice under pressure

Use `--policy reserve_scan_edges` with `shipping`, `scan_edges` and
`reserve_scan_edges` to isolate contention within the existing 32 MiB
writer allowance. The last arm adds `ANTFLY_EXPERIMENT_RESERVE_SCAN_EDGES=1`.
In a classic delta, the writer sets aside up to two pages per estimated
directory, capped by the remaining budget. The estimate uses the smaller
of node count and suffix key count. The reservation ends before the
directory stream. Native row indexes keep their node and manifest policy.
This mechanism neither pins pages nor changes the stored representation.

`scan_edge_bytes` counts additional pages in bytes excluded from discard
during directory emission. A boundary sharing a page with an earlier
record adds no new bytes. The comparator requires a higher share of
advice spent on directories than `scan_edges`, reduced per-directory
setup time, fewer reads through validation, and unchanged ordered
results against both controls. A small fixture that fits both sets of
hints cannot establish a gain.

The bounded stream test models 7,470 directories with 64-byte alignment
and a 52-byte trailer after an 8 KiB per-node stream. The unreserved
plan exhausts its allowance before the first directory. The reserved
plan covers all 14,940 boundary positions at 4 KiB page size. These
are modeled hints, not observed device reads.

The standalone Linux ReleaseFast cold patch fixture with 6,144 synthetic
1,536-dimensional vectors, a 4,096-row prefix and four 512-row checkpoints
issued 663 reads with either policy at 32 MiB. To force competition on
this small fixture, set `ANTFLY_BENCH_TIGHT_SCAN_EDGES=1` alongside
`ANTFLY_BENCH_COLD_PATCH_BASE=1`, DB policy, patch windows and scan
edges. This caps advice at 384 KiB per checkpoint in tests only. With
4 CPUs, 8 GiB and 300 read IOPS, running both orders gave these totals
for the four classic deltas.

| Policy | Physical reads | Bytes read | Checkpoint seconds | Reader block setup |
|---|---:|---:|---:|---:|
| First come | 895–896 | 16,982,016 | 2.71–2.73 | 641–714 ms |
| Reserve directory boundaries | 671 | 16,068,608 | 1.86–1.94 | 0.50–0.53 ms |

Both wrote 32,266,555 segment bytes for 8,123,200 WAL bytes and had
503/800 recall hits. This isolates advice exhaustion. Qualification
still requires ordered-result verification and concurrent lifecycle
measurements with the normal allowance.

#### Classifying the new delta without replaying classic payloads

Use the mixed migration fixture below, with scan edge reservation on
in both arms. Toggle `ANTFLY_EXPERIMENT_CLASSIC_DEBT_PROOF` from 0 to 1.
Run both orders in fresh volumes and compare each pair with

```sh
python3 scripts/bench/hbc_lifecycle.py control.log --mixed-checkpoint candidate.log
```

The diagnostic requires a common ordered digest, cuts, evictions,
directory counts and bytes, WAL lengths, manifests and recovery recall.
It does not qualify steady serving. During staged delta preparation,
the candidate uses the pinned input and the new segment's validated
singleton scan directory to identify classic leaves. It still applies
manifest removal and space accounting. Reopen, materialized overrides
and suffix compaction retain their ordinary resolution path.

Local Linux ReleaseFast prototype `b5b5d57cda36` used the same algorithm
before the opt-in switch was added. With 6,144 synthetic 1,536-dimensional
vectors, a 4,096-row prefix and four 512-row insertions at 300 read IOPS,
both orders matched at all five boundaries and scored 503/800 on reopen.

| Four checkpoints, then one reopen | Resolve payloads | Staged classification |
|---|---:|---:|
| Checkpoint reads | 940 | 786 |
| Checkpoint read bytes | 18,341,888 | 15,081,472 |
| Checkpoint write bytes | 29,724,672 | 29,724,672 |
| Reader debt calculation ms | 521–535 | 2.0–3.4 |
| Checkpoint wall seconds | 2.63–2.66 | 2.48–2.50 |
| Reopen ms | 12.0–12.7 | 42.3–44.1 |
| Reopen debt reads | 0 | 34 |

The control warmed pages reused on reopen. Charging the 34 reads for
reconstructing debt on reopen leaves 120 fewer reads over these measured
stages. The write volume did not change. Keep the switch off pending
a broader recovery comparison. The earlier prototype verified a patch
target against the writer overlay and still needed 940 checkpoint reads.

#### Charging the first ordered wave after reopen

The mixed fixture now reports device operations for reopen and for the
first eight ordered searches. `through_first_wave` sums these two phases.
`combined` also charges all four checkpoints. These are measured intervals
only. Neither includes the intervening inserts, close or time spent
sampling counters. Search time includes comparison with the reference
and exhaustive recall accounting. The nested debt scan is diagnostic
and is never added to the whole reopen counter.

An experiment classified a classic patch on reopen using its matching
scan directory and publication sequence. We removed this shortcut.
On the same local 300-IOPS fixture, both orders of binary
`43d55e1668e6` produced the following counts. Reopen alone understated
the work. Every variant matched the same ordered digest and scored
503/800 on reopen.

| Device reads | Baseline | Staged only | Staged plus reopen shortcut |
|---|---:|---:|---:|
| Four cold checkpoints | 939–940 | 786 | 786 |
| Reopen | 1 | 36 | 8 |
| First eight searches | 18 | 18 | 52 |
| Reopen through first wave | 19 | 54 | 60 |
| Total over measured intervals | 958–959 | 840 | 846 |

The shortcut reduced bytes through the first wave from 901,120 to
774,144 relative to staging alone. It increased operations and elapsed
time in both orders. All configurations wrote 29,724,672 bytes. This
fixture evicts the original base before each checkpoint. Reopen uses
the resulting cache state and is not a cold machine restart.

#### Checkpointing across an incremental migration

Enabling native rows does not convert a classic generation on reopen.
To test this boundary, run the same cold patch fixture twice with
`ANTFLY_BENCH_ROW_PROMOTIONS=4`. Set
`ANTFLY_EXPERIMENT_RESERVE_SCAN_EDGES=1` only in the second run. Reverse
the order on fresh volumes. Each run measures the classic delta arm first.
For the mixed comparison use the four `checkpoint_cold` records that
follow `checkpoint_rows`. Verify each base eviction and require both
nonzero `manifests` and `quantized_directory` entries. Compare total
reads, bytes, elapsed time, `checkpoint_reader.blocks_ns` and
`checkpoint_layout.scan_edge_bytes` at equal WAL and segment lengths.
Require identical `checkpoint_order` digests and recovery recall.

With row mode enabled, the reservation counts each distinct changed
posting with scan-affecting keys once unless the pinned generation
already proves a native manifest. Unknown postings count toward the
estimate. The writer spends the same bounded allowance and releases
the reservation before serializing the scan directories.

The local Linux ReleaseFast fixture (`8c029ce8fd12`, 4 CPUs, 8 GiB,
300 read IOPS) produced 153 classic directories across four checkpoints
and ended with 33 manifests. Each checkpoint started with all 1,296
base pages evicted. Totals with a 384 KiB budget in both orders follow.

| Measurement | First come | Reserved |
|---|---:|---:|
| Device reads | 1,086–1,087 | 940 |
| Device bytes read | 18,145,280 | 18,341,888 |
| Reader block setup ms | 314–323 | 0.56–0.57 |
| Checkpoint seconds | 2.97–3.21 | 2.75–2.79 |

The change traded 1.1% more bytes for 13.4–13.5% fewer reads under
pressure. Timing is indicative because other compilers were active on
the host. With the ordinary 32 MiB budget, one comparison measured 907
reads and 17,018,880 bytes both ways. All six runs wrote 29,724,672
device bytes and matched ordered results across five boundaries and
503/800 exhaustive neighbors. Keep the reservation opt-in pending a
large mixed checkpoint with the ordinary budget.

Use `--policy metadata_pages` to compare shipping against only
`ANTFLY_EXPERIMENT_DELTA_METADATA_PAGES=1` on Linux. The worker can hint
the final index entry and the next directory header when their mapped
pages touch. The existing checksum hint budget bounds the requests.
`reader_hint_bytes` counts accepted advice, including repeated pages.
Use guest reads per inserted row to measure physical savings. The gate
requires fewer reads and less block preparation time per opened directory.
Check the latest/prior mix, foreground latency and total time separately.

`reader_latest_ns` and `reader_prior_ns` time batches of directory opens
in the newest segment and earlier retained segments respectively. Their
row counters count selected directories in those batches. These intervals
are nested in `reader_blocks_ns`, which also includes key discovery,
sorting and inheritance. A canceled batch can be partially processed.
Only compare successful workers with observed block times.

To diagnose slow checkpoint preparation, read `reader_open`,
`reader_blocks`, `reader_scan` and `reader_debt` in the worker stage
report. They measure opening staged files, discovering delta scans,
rebuilding scan admission and reconstructing consolidation debt.
`reader_pause` overlaps those stages and is included in both
`readers_stage` and `build_pause`. Missing stage timings are omitted.

When incremental row storage is active, the worker can copy a leaf's
logical scan cost from the newest captured overlay that changed its
membership, posting state or quantization record. This requires exactly
one new delta and the same physical prefix. A new shadow without a cost
forces lookup. Reopen reconstructs from the files independently. Published
directories still take precedence. Row membership, checksums and cursor
validation remain part of loading a leaf for scoring.

The lifecycle report lists `reader_costs` by turn. `captured_costs`
counts the borrowed costs and `resolved_costs` counts fallback resolutions.
Neither includes unchanged prefix summaries or directory-covered leaves.
A null scan time means no completed staged scan was recorded. Database
worker logs use `reader_captured_costs` and `reader_resolved_costs` and
include unsuccessful builds. These counters measure logical work, not
physical I/O.

In two additional diagnostics using the earlier unequal idle delays,
the defaults-first run missed window five (+38.1%) and the reversed run
passed. Neither run is eligible for the full gate. The newer diagnostic
reports `excess_worker_ms` for equal-delay runs only. For each matched
window and query it subtracts the defaults' worker-minus-alone latency
from the candidate's worker-minus-alone latency. Positive values indicate
greater additional latency for the candidate. Both bursts still run in
a fixed order, so the second can benefit from the first warming caches.

We repeated the diagnostic with a two-second pause before each burst
using ReleaseFast binary SHA-256
`c6e46b28c78e3f49c9b2388903d94ba1ce7c9407e6e1b8d22d97f434f7ec09a9`.
All ordered results matched. Neither order incurred major faults on the
matched requests.

| First arm | Overlapping pairs | Defaults worker p95 | Candidate worker p95 | Mean excess | p95 excess |
|---|---:|---:|---:|---:|---:|
| Defaults | 71/72 | 3.20 ms | 3.01 ms | +0.041 ms | +1.15 ms |
| Rows | 72/72 | 2.89 ms | 2.87 ms | −0.218 ms | +0.89 ms |

The first worker probe averaged 2.62–2.79 ms across arms and orders.
The eighth averaged 1.15–1.40 ms. Shorter workers put more weight on
those first probes in the pooled measurement. The matched comparison
found no consistent increase in mean interference, but individual
queries still slowed. Retain both measurements. The forced drains also
reduce effective throughput, so these tests alone cannot authorize a
default change.

A follow-up arm64 Linux ReleaseFast run with captured scan costs used
binary SHA-256
`1bcb68295f611e5fcb2c7787476a2f1d016d0e0fc6ec522cdb4840a342cf0b4a`.
Both loads and orders passed the combined gate. In each run, the
incremental arm used 1,151 captured costs and no fallback resolutions
during drain turns. Final-window search p95 was 1.55–1.66 ms during
ingestion, 1.32–1.47 ms before consolidation and 1.17–1.24 ms after it.
Continuous worker p95 was 1.29–1.37 ms versus 1.52–1.63 ms for defaults.
Intermittent worker p95 was 2.25–2.65 ms versus 1.52 ms. Guest reads
remained at 269–270 for rows, indistinguishable from the preceding
candidate. This small run establishes reuse and equivalent results.
The cost of reconstructing cold node patches at scale remains open.

A single continuous defaults-first diagnostic with the same binary and
the node budget enabled charged 636,257 direct node bytes. Compared
with the continuous defaults-first row arm above, guest reads changed
from 270 to 268 and guest write bytes per insert rose from 1,470 to
1,486. Active work changed from 227 to 225 ms. Neither the small timing
difference nor two saved reads establish a win. Keep the budget off
pending a cold, larger comparison.

### Aligned first-cycle measurements

Commit `edf12d2bb3` reset the query cursor when each first worker began.
The Linux ARM64 ReleaseFast fixture had SHA-256
`ba216e1b2d7d701837e1443c6e565905d73257607efce416dcfe9eb2e605addc`.
We ran the nine-window synthetic comparison above with witness counting
enabled for incremental rows. The guest had 4 CPUs, 8 GiB and 300 read
IOPS. Each profile ran once in each arm order. Each run paired 72/72
first-cycle queries at identical positions. Both layouts preserved ordered
results, recovered 549/800 exhaustive hits and rewrote the base in window
nine. All 36 post-drain p95 comparisons favored incremental rows, as did
the interleaved live and reopened checks. These ranges describe two to
four runs, not confidence intervals.

| Search p95 in ms | PR defaults | Incremental rows |
|---|---:|---:|
| Final window during ingestion | 3.20–3.28 | 1.54–1.68 |
| Final window before consolidation | 1.68–1.76 | 1.29–3.22 |
| Continuous, first worker cycle | 1.63–1.72 | 1.29–1.37 |
| Continuous, all overlapping probes | 1.55–1.58 | 1.29–1.40 |
| Intermittent, first worker cycle | 1.70–1.74 | 2.90–3.00 |
| Intermittent, all overlapping probes | 1.54–1.57 | 2.57–2.66 |
| Final window after consolidation | 1.30–1.87 | 1.19–1.38 |
| Interleaved after restart | 1.29–1.49 | 1.19–1.42 |

One intermittent run reached 3.22 ms before consolidation. Its slowest
probe spent 3.83 ms on CPU with zero major faults. The other three
pre-consolidation p95s were 1.29–1.40 ms. In the intermittent worker
cycle, incremental rows were slower on 23 and 26 of 72 matched queries.
The p95 of the paired time increases was 1.44 and 1.53 ms. Neither
layout incurred a major fault in those cycles. The incremental arm had
an eligibility wait before starting its worker. The default arm did
not. Query alignment alone cannot isolate the cost of the worker.

| Across nine windows | PR defaults | Incremental rows |
|---|---:|---:|
| Peak fragmented leaves / chunks | 0 / 0 | 228 / 990 |
| Active consolidation seconds | 3.56–3.69 | 0.23–0.27 |
| Eligibility wait seconds | 0 | 18.02–18.22 |
| Apply rows/s | 6,442–6,796 | 28,126–28,876 |
| Rows/s including active consolidation | 2,816–2,926 | 19,967–20,923 |
| Rows/s including all forced drains | 2,816–2,926 | 963–975 |
| Guest reads | 3,288–3,290 | 270 |
| Guest write bytes | 26,910,720 | 27,090,944 |
| Device write bytes per WAL byte | 2.666 | 2.300 |

The device counters cover ingestion, published searches, drain and
steady searches. Three runs lacked the first backend-open sample before
window one. All measured windows had device counters in both arms.
The WAL denominators differ. The incremental layout wrote 0.67% more
device bytes for the same inserts despite a lower ratio. The fixture
forces a drain after every window and cannot establish sustained database
throughput. Keep the candidate opt-in pending the snapshot comparison.

#### Equal-idle control and a shorter reproducer

With equal two-second pauses, the first order paired 71/72 probes and
the reverse order paired 72/72. Mean additional latency attributable
to the worker burst relative to each layout's own reference burst was
−0.143 and +0.006 ms for incremental rows versus defaults. The paired
p95 differences were +1.37 and +0.99 ms. Neither burst comparison
supports a consistent improvement. No matched worker probe recorded
a major fault.

Both diagnostic orders failed the strict steady-state gate in window
three, after reaching 10,240 vectors. Post-consolidation p95 increased
from 1.160 to 1.255 ms (+8.2%) and from 1.169 to 1.321 ms (+13.0%).
The incremental worker finished in 17–20 ms versus 421–423 ms for
defaults. Mean latency over the first 16 of the 64 timed searches
was 1.18–1.21 ms for rows and 0.99–1.01 ms for defaults. Over the last
16 it was 0.76–0.77 ms versus 0.95–1.01 ms. The two layouts enter
the timed phase with different amounts of recent CPU activity. The
cause of the early slowdown remains open. Keep all 64 samples.

To replay only those three windows, keep the original prefix of 4,096,
unset `ANTFLY_BENCH_SUSTAINED_DRAIN` and set the following variables
alongside the nine-window candidate settings.

```sh
export ANTFLY_BENCH_MATCH_IDLE=1 ANTFLY_BENCH_WINDOWS=3
export ANTFLY_BENCH_SYNTHETIC_ROWS=10240
export ANTFLY_BENCH_SYNTHETIC_QUERY_OFFSET=22528
```

The offset advances the generator past the omitted training rows
before drawing queries. It defaults to the training row count.
The fixture recomputes exhaustive neighbors on the inserted prefix.
Both orders reproduced the original full query hash
`6c28de516e4f2407`, 3,464 consolidated row scans over 64 searches
and 1,318,669 checkpoint bytes in window three. The short runs did
not reproduce the latency regression. Their third-window p95s were
0.925 and 1.208 ms versus 1.673 and 1.548 ms for defaults. This is a
diagnostic, and both failures in the longer experiment still stand.

#### Stable overflow under four-bit scoring

The opt-in `ANTFLY_EXPERIMENT_SKIP_STABLE_OVERFLOW=1` checks whether
pushing a strictly worse overlapping candidate at capacity and removing
it again would leave every heap slot unchanged. It falls back on ties or
unordered comparisons along the path. This matters because an equivalent
set in a different heap order can affect later cutoff decisions. Exhaustive
search and the defaults arm keep the original admission path. For HTTP
comparisons use `--policy row_overflow` with shipping and `row_bounds`
controls from the same binary.

Linux ARM64 ReleaseFast fixture SHA-256
`089fcb7f74329c672dcc4be901a4ec5ad096949eefa5b9068ee406f8c34ccb51`
used the same nine windows, two orders and two loads as above with the
shortcut enabled for incremental rows. All ordered comparisons and 72/72
first-cycle pairs per run matched. The table gives p95 ranges across runs
in milliseconds. Ingestion and pre- and post-drain values use window nine.

| Phase | PR defaults | Incremental rows with shortcut |
|---|---:|---:|
| Ingestion | 3.09–3.22 | 1.45–1.80 |
| Fragmented, before drain | 1.71–1.99 | 1.24–1.34 |
| Continuous during worker | 1.53–1.61 | 1.24–1.29 |
| Intermittent during worker | 1.53–1.56 | 2.44–2.60 |
| After drain | 1.28–1.37 | 1.15–1.24 |
| Interleaved after restart | 1.30–1.51 | 1.12–1.37 |

Both intermittent orders failed at 10,240 vectors. Window three rose
from 1.119 to 1.364 ms and from 1.063 to 1.202 ms. The incremental p95
samples occurred at positions 0 and 4 with no major faults. Both continuous
orders passed. The full gate requires paired worker observations in every
window. Inspect `failed_steady_checks` even when final p95 improves.

Across the four runs, the incremental layout peaked at 228 fragmented
leaves and 990 chunks. Active consolidation took 0.21–0.27 s versus
3.56–3.77 s for defaults. Apply throughput rose from 6,468–6,808 to
27,312–28,729 rows/s. Charging all forced idle waits reversed that
comparison to 961–977 versus 2,786–2,904 rows/s. Guest reads fell
from 3,289–3,290 to 270. Device write amplification fell from 2.67 to
2.30 bytes per WAL byte while bytes per insert increased slightly.
Both layouts retrieved 549/800 exhaustive hits. These synthetic searches
load exact vectors from memory. The device counters exclude real payload
fetches.

Equal-idle diagnostics paired all 72 first-cycle probes in both orders.
One passed, the other failed at 14,336 vectors (1.664 to 1.810 ms).
The mean paired differences in worker overhead relative to each arm's
own idle reference were +0.079 and −0.076 ms. Neither arm took a major
fault during these probes. A consistent worker penalty remains unproven.

Two more continuous runs of the same binary disabled only the shortcut.
Incremental p95 during worker activity was 1.34 and 1.42 ms, compared
with 1.24 and 1.29 ms enabled. Final drained p95 was 1.22 and 1.32 ms,
compared with 1.15 and 1.21 ms enabled. Each order ran once per setting.
This comparison supports further focused testing. Keep the optimization
off by default and block scale promotion on the intermittent failures.

#### Sorting compact rerank keys

Set `ANTFLY_EXPERIMENT_COMPACT_RERANK_SORT=1` in addition to the stable
overflow settings above. The candidate uses the existing ID and position
buffers to sort distance keys with original positions. Equal distances
retain the vector-ID tie break, including signed zeros. Each permutation
moves the full candidate at most once per destination. Small sets, NaNs
and unsupported scratch layouts retain the ordinary comparison sort.
The HTTP comparison uses `--policy row_sort` against `shipping` and
`row_overflow` with the same server binary.

The Linux ARM64 ReleaseFast fixture SHA-256 was
`611167b1fba6af6c2be314caf1b88822b83c0014cec852a4ef456416cfd3bd5c`.
Both arm orders under both loads passed the nine-window gate. In every
run 72/72 first-cycle positions matched. Both layouts returned identical
ordered results, recovered 549/800 exhaustive neighbors and performed a
full rewrite in window nine. The smallest post-drain p95 improvement
across the 36 windows was 20.2%. These ranges compare the combined
candidate against PR defaults. They do not isolate the sort.

| Search p95, ms | PR defaults | Incremental rows with compact sort |
|---|---:|---:|
| Final window during ingestion | 3.04–3.34 | 1.39–1.69 |
| Final window before consolidation | 1.69–1.75 | 1.13–1.28 |
| Continuous during background work | 1.56–1.60 | 1.11–1.27 |
| Intermittent during background work | 1.55–1.56 | 1.73–2.18 |
| Final window after consolidation | 1.32–1.51 | 0.97–1.20 |
| Interleaved after restart | 1.28–1.31 | 1.01–1.04 |

| Across nine windows | PR defaults | Incremental rows with compact sort |
|---|---:|---:|
| Peak fragmented leaves / chunks | 0 / 0 | 228 / 990 |
| Active consolidation seconds | 3.58–3.81 | 0.22–0.27 |
| Apply rows/s | 6,514–6,636 | 27,163–27,904 |
| Rows/s charging forced idle waits | 2,800–2,894 | 961–975 |
| Guest reads | 3,289–3,290 | 270 |
| Guest write bytes per insert | 1,460 | 1,470 |
| Guest write bytes per WAL byte | 2.67 | 2.30 |
| Index reopen, ms | 1.12–1.21 | 1.41–1.68 |

The device counts exclude the in-memory exact payloads. The two-second
eligibility wait is charged at every forced drain in the second throughput
measure. The sustained snapshot test must measure searchable convergence
directly. Intermittent worker p95 and reopen times still favor defaults.
Keep the candidate opt-in.

Both equal-idle diagnostics passed the post-drain gate and paired all 72
positions per run. With a worker, first-cycle p95 was 2.44 and 2.76 ms
for rows versus 2.97 and 3.01 ms for defaults. Without a worker, p95 was
3.74 and 3.63 ms versus 4.50 and 4.16 ms. The paired mean difference in
worker overhead changed sign (−0.054 and +0.132 ms). A brief cross-compile
ran on the host during the first diagnostic. Treat these as diagnostics
only. The four-run gate above ran separately. The intermittent pooled
percentile weights early queries more heavily in the shorter worker run.

### Checkpoint isolation from the search cache

A checkpoint that inspects a changed leaf validates the cursor, source
coverage, payload state, chunk checksums and ordered membership. It can
reuse an existing reader. On a miss it compares the runs directly with
the packed node and releases the temporary snapshot. Only a reader
needs to retain a materialized membership array for that generation.
This bounds the lifetime of discovery allocations. It still reads the
chunks on a miss.

The combined command above checks the observed arm order, reported
fixture settings, distance loader, workload boundaries, recall, load
mode and fragmentation. It excludes calibration and matched bursts.
Run both orders from the same binary with the same environment apart
from arm order. Save the binary digest and environment alongside the
logs since the fixture header does not identify every experiment flag.

We repeated the synthetic Linux fixture with 4 CPUs, 8 GiB and 300 read
IOPS. The main ReleaseFast binary had SHA-256
`84044505ddb4fe6bad67daf3db888670ac8241ee8eb579c8787dfc2fb73bfd0a`.
Both continuous and intermittent trials passed in both orders, including
the full rewrite in window nine. Every order matched rankings and
recovered 549 of 800 exhaustive hits. Across all windows and paired
live and reopened comparisons, the largest steady p95 increase was
4.67%. Keep the strict 5% limit. These runs compare the entire candidate
against PR defaults and cannot isolate the contribution of cache isolation.

| Measure across four runs | PR defaults | Incremental rows |
|---|---:|---:|
| Final window ingestion p95 | 3.19–3.72 ms | 1.56–1.73 ms |
| Final window before consolidation p95 | 1.62–1.79 ms | 1.31–1.53 ms |
| Continuous pooled worker p95 | 1.54–1.56 ms | 1.37–1.38 ms |
| Intermittent pooled worker p95 | 1.44–1.67 ms | 2.38–2.67 ms |
| Final window after consolidation p95 | 1.24–2.13 ms | 1.28–1.37 ms |
| Maximum fragmented leaves / chunks | 0 / 0 | 228 / 990 |
| Guest reads / writes | 3,289 / 104–120 | 269–270 / 103–116 |
| Device write bytes per WAL byte | 2.666 | 2.300 |
| Consolidation work over nine windows | 3.57–3.92 s | 0.22–0.28 s |
| Policy wait over nine forced drains | 0 s | 18.02–18.25 s |
| Apply rows/s | 6,467–6,867 | 28,904–29,937 |
| Rows/s charging work and policy waits | 2,782–2,892 | 962–977 |

The intermittent worker samples remain uneven (94–100 probes for rows
versus 2,969–3,226 for defaults). The forced drains serialize a
two-second age threshold with each append window. Measure sustained
progress separately before changing defaults.

Both additional matched-burst diagnostics on the same binary preserved
rankings but exceeded the steady threshold. With defaults first, windows
one and three regressed 12.8% and 18.3%. With rows first, window nine
regressed 6.9%. At all 72 matched worker positions per order, p95 was
3.11 versus 3.49 ms and 2.90 versus 3.04 ms (defaults versus rows).
Neither arm incurred major faults in those bursts. In window three of
the first order, mean post-drain scoring rose from 288 to 340 µs while
mean reranking fell from 616 to 552 µs. The maximum probe used 536 µs
for candidate scoring versus 294 µs for defaults. Inspect
`window_mean_ms` and `window_max_counters` separately. The slowest
probe does not identify the probe at p95. The cause of the remaining
variation is unresolved. Keep the candidate opt-in.

Linux builds also print `checkpoint_slowest` for the slowest probe in
each measured phase. These thread counters cover CPU time, major faults
and voluntary and involuntary context switches. The report associates
them with the maximum elapsed time in the same phase. CPU and wall
clocks are sampled separately and can differ by the sampling overhead.
A page fault may wait for a read already in flight. Use the cgroup
counters for actual guest operations.

The first wave after publication can pay for cold scoring blocks even when
metadata is resident. Inspect `first_wave_max_ms` and `age_wait_max_ms`
alongside warm p95. Worker means include vector loading within reranking.
The two arms can have very different worker durations and numbers of
overlapping queries. Use both the sample count and worker time when
interpreting the pooled latency. A passing focused gate alone does
not qualify these flags as defaults.

#### Eight-window focused measurements

The ReleaseFast Linux fixture at main PR revision `43962e5a74` used
four CPUs, 8 GiB and 300 guest read IOPS. Two runs reversed arm order.
Both checked the same eight queries at effort 0.50 after each commit,
across publication and on reopen. All 16 windows met the strict steady
p95 limit. Reopened recall was 473/800 for both arms. The seeded
64-dimensional vectors and in-memory external loader make this an HBC
storage experiment. The application would also pay for routing,
authorization, filtering and external vector I/O.

| Measurement | PR defaults | Packed rows and edge retention |
|---|---:|---:|
| Apply rows/s excluding idle drains | 6,069–6,349 | 31,902–32,340 |
| Last window search p95 during inserts, ms | 2.83–3.44 | 1.23–1.28 |
| Last window warm p95 before drain, ms | 5.58–5.65 | 5.21–5.47 |
| Search p95 overlapping builds, ms | 5.40–5.46 | 11.33–12.97 |
| Overlapping queries per run | 940–942 | 27–28 |
| Last window warm p95 after drain, ms | 5.52–5.62 | 5.24 |
| Paired warm p95 after reopen, ms | 4.36–4.38 | 3.99–4.18 |
| Guest reads across four measured phases | 2,823–2,824 | 1,208 |
| Guest bytes written per insert | 1,405 | 1,448 |
| Active drain time across windows, s | 3.89–3.92 | 0.28 |
| Additional drain waits across windows, s | 0 | 71.85–71.89 |

An additional diagnostic used `ANTFLY_BENCH_SMP_ALLOCATOR=1`. The
candidate still recorded 11.22 ms p95 across 33 overlapping searches,
compared with 5.47 ms across 951 default searches. Changing the
allocator alone did not resolve this difference.

The last window reached 206 fragmented leaves and 885 chunks before
draining to zero. Consolidation took ten turns across eight windows.
The last two windows exceeded the funded remainder budget. Search
continued while the young fragments aged, with a worst observed wait-phase
request of 588 ms. These results leave worker interference, first access
to cold scoring blocks and write cost open for qualification. Keep the
candidate opt-in.

For the three-window synthetic case above with private packing active,
check the number of `checkpoint_idle` turns per window. The prior planner
needed two passes in the second and third windows, including a 30-second
age wait. The bounded residual check should finish in one pass per window
without increasing written bytes. Do not apply this expectation to
arbitrary workloads that can exceed the planner's limits.

The leak-checked test allocator is the default. For a separate diagnostic,
`ANTFLY_BENCH_SMP_ALLOCATOR=1` runs the checkpoint fixture with the SMP
allocator. Keep leak checks enabled for correctness runs.

* **Ingest** holds the previous prefix in a pinned reader during each of
  four commits. Compare each ordered top 100 with its prefix oracle.
  After each commit check the new searchable frontier and ranking.
  Divide inserted rows by summed apply seconds for indexing throughput.
  This excludes validation between commits.
* **Published** measures the searchable suffix before the final drain.
  Automatic checkpoints may already have run. The first wave follows
  correctness probes and is not a cold-cache test.
* **Building** counts the full latency of requests intersecting an admitted
  worker's execution interval. Report the actual overlap separately. The
  idle scheduler handles existing work first. If it leaves a WAL suffix
  below threshold, `checkpoint_boundary` identifies the explicit flush
  needed for a matched final sequence. Separate worker duration, handoff,
  publication and deliberate quiet or age waits. A worker may have started
  before drain, so these times need not sum to drain wall time.
* **Age wait** keeps checking the published generation twice per second
  while young fragments wait for the idle policy. Report these searches
  separately from actual worker overlap and break out each worker turn.
* **Drained** requires consolidation through the final sequence. Compare
  first-wave latency and 64 warm searches separately. Reopen and compare
  every ordered ID again, then report recall against exhaustive truth.
* **Live pair** keeps both completed indexes open. Warm each with two
  waves and alternate the first arm on every question and successive
  waves. Compare 32 timed waves, or 256 searches per arm for eight
  questions. This separates timing differences between sequential runs
  from costs specific to the live generations.
* **Interleaved** repeats that comparison after closing and reopening
  each database. Use the same revision, loader and ordered-result checks.
  Both paired p95 measurements must independently meet the 5% limit.
  The original post-drain gate still applies.

On Linux, set `ANTFLY_BENCH_DENSE_IO_DEVICE` to the data device's
`major:minor` in the isolated benchmark cgroup. Start with a device that
already has an accounting row. Compile first and run the fixture in
a fresh cgroup with the built binary, or flush completed build output
on the isolated VM before timing. Check for delayed writes attributed
to read-only phases. Invalidate write comparisons if unrelated traffic
can dominate the counters. `checkpoint_device` reports cgroup v2
read and write operations and bytes for ingestion, published searches,
drain including age waits, steady searches and the two paired comparisons.
Missing counters or a reset invalidate the run. Buffered writeback can
cross phase boundaries. These are guest device operations. Report
`checkpoint_io` process bytes separately. Neither counter proves how
many operations reached the physical host disk.

Keep the ingestion reader issuing queries through each commit and the
drain probe issuing queries through the final worker turn. Each commit
must overlap at least one search. A worker already finished when the
drain starts can report zero overlap, but the whole drain must have
measured overlap. The fixture reserves space for 65,536 samples per
insert round and 65,536 aggregate timings in each active phase. Treat
`IncompletePhaseSampling` as an invalid run. Never compute p95 from
a truncated prefix. The filtered scalar and batch loaders both resolve
verified metadata or deletion records before consulting older layers.

Reject missing ingestion or build overlap, changed rankings, unfinished
debt, a steady warm p95 increase of 5% or more, or an indexing throughput
drop of 5% or more. Report the maximum and sample count when fewer than
20 requests overlap a phase. Repeat passing pairs on an isolated host
before promotion. A focused pass alone cannot qualify a shipping default.

`checkpoint_fragmentation` counts leaves with live debt and their chunks
and runs. `checkpoint_cost` reports cumulative suffix WAL plus published
segment bytes and that sum divided by suffix WAL bytes in thousandths.
Compare bytes per inserted row too, since the WAL representation changes.
`checkpoint_io` samples OS-attributed process read and write bytes on
Linux and macOS. Async writeback can cross phase boundaries. These are
byte counts across all threads, not device operations. Missing counters
require a separate storage measurement before qualification.

### Consolidation acceptance across traffic profiles

Use the nine-window compact rerank recipe with both arm orders and both
traffic profiles. The paired gate now requires a SHA-256 digest of all
ordered top-100 IDs for every query at the prefix and every append boundary.
The Zig fixture checks each layout directly against the same reference,
including pinned reads during ingestion, worker probes and recovery.
The digest additionally detects changes across processes even at identical
recall. Keep the same architecture and binary across trials. Older logs
without a digest remain usable for single-run diagnostics only.

The report compares p95 by phase and window, including the pooled sample of
queries overlapping a checkpoint. Inspect the matched first cycle as well.
It separates the first request maximum from subsequent latency while keeping
every request in the original comparison. Every drained window, the paired
live probe and the reopened probe must stay strictly below 1.05 times the
corresponding default p95. The apply throughput floor is strictly above 95%.
Report elapsed time including the policy delay separately.

On Linux ARM64 ReleaseFast with four CPUs, 8 GiB and 300 read IOPS, the
main fixture binary with SHA-256
`e5987eca7045f972b84bdb91c566ef2f0a6b25014ea2a1c0055b38df64e665f7`
used a 4,096-row prefix and nine 2,048-row windows of 64-dimensional
synthetic vectors. All four runs included a full rewrite in window nine,
matched at 37 boundaries and recovered 549/800 exhaustive neighbors.
Values for ingestion, published and drained search are the median of nine
window p95s, with ranges across trials. Worker p95 pools overlapping probes.

| Measurement | PR defaults | Incremental rows and compact sorting |
|---|---:|---:|
| Ingestion search p95 | 2.58–2.77 ms | 1.01–1.12 ms |
| Published before drain p95 | 1.27–1.38 ms | 0.82–0.94 ms |
| Worker p95 under continuous traffic | 1.52–1.61 ms | 1.03–1.10 ms |
| Worker p95 under intermittent traffic | 1.55–1.57 ms | 2.01–2.24 ms |
| Drained p95 | 1.33–1.79 ms | 0.73–0.83 ms |
| Peak leaves with debt / chunks | 0 / 0 | 228 / 990 |
| Guest reads / writes | 3,289–3,290 / 108–120 | 269–270 / 111–116 |
| Logical bytes per WAL byte | 2.64 | 2.28 |
| Physical write bytes per inserted row | 1,460 | 1,470 |
| Consolidation work | 3.55–3.58 s | 0.22–0.30 s |
| Total eligibility waiting | 0 s | 18.01–18.25 s |
| Apply rows/s | 6,527–6,583 | 26,538–29,267 |
| Rows/s including work and waits | 2,881–2,902 | 960–977 |

The intermittent first cycle had 72 matched query positions in each order,
zero major faults and up to 3.26 ms on the first query after waiting.
Subsequent p95s were 1.51 and 2.06 ms against 1.64 and 1.67 ms.
Continuous traffic improved both orders. The two-second quiet period per
forced drain dominates charged throughput. This fixture alone cannot
justify removing that safeguard or enabling incremental rows by default.

The lifecycle runs enabled patch windows but grouped zero entries.
Measure that optimization separately with the cold delta recipe.
With patch windows enabled, adding directory edge retention reduced the
four checkpoints from 927 to 250 device reads, 8.44 to 5.65 MB read,
and 2.93 to 0.59 s. The `checkpoint_reader` records attribute 2.174 s
versus 0.85 ms to loading delta scan blocks. Both wrote 6,289,459 segment
bytes. The combined arm requested 3,739,648 bytes of retention across the
four files. This is cache advice and the OS can reclaim those pages.

### Throttled checkpoint and lifecycle diagnostics

Local Linux ARM64 Debug, four CPUs, 8 GiB, 300 device reads/s.
Synthetic 64-dimensional vectors, four-bit cosine, database search policy
and effort 0.50. These are focused HBC tests with an external vector
loader. They omit the HTTP server, tenant policy and text indexing.

For the cold checkpoint recipe above, four publications on main totaled
1,782 device reads in 5.90–5.91 s with both flags off, 927 in 3.11–3.12 s
with patch windows, 1,118 in 3.90 s with directory edges and 263 in
1.13 s with both. The first two configurations ran twice in ABBA order.
Edge runs included stage profiling. The combined run on v0.3.x took
1.14 s and 263 reads. All wrote 6,332,416 device bytes and passed the
ordered comparisons with their own full checkpoint references.

For concurrent search, use the batched lifecycle recipe above with
`ANTFLY_BENCH_SYNTHETIC_ROWS=8192` instead of the external fixture,
prefix 4096, two windows, DB policy and both checkpoint options.
Compare with and without private append packing. Reverse arm order on
v0.3.x. Use device counters as in the cold recipe, without forced eviction.
The table compares packed rows with each branch's PR defaults. Times
are p95 ms from the last window except for pooled worker overlap and
the paired searches after both windows.

| Metric | Main defaults | Main packed | v0.3.x defaults | v0.3.x packed |
|---|---:|---:|---:|---:|
| Ingestion | 23.41 | 7.33 | 10.63 | 6.87 |
| Published warm, before drain | 19.59 | 17.87 | 18.43 | 19.52 |
| During worker execution (requests) | 19.48 (36) | 18.72 (40) | 18.56 (35) | 18.47 (40) |
| Drained warm | 19.12 | 17.58 | 18.58 | 17.52 |
| Paired live | 19.02 | 18.00 | 18.78 | 17.74 |
| Paired reopened | 18.96 | 17.66 | 17.93 | 16.89 |
| Active apply rows/s across windows | 3199 | 4948 | 3362 | 4924 |
| Active drain ms across windows | 953 | 806 | 920 | 816 |
| Additional scheduler wait ms | 0 | 3037 | 0 | 3042 |
| Reopen ms | 8.98 | 12.15 | 9.32 | 12.06 |

Both branches preserved ordered results, including recovery (632/800
exhaustive hits), with less than 5% steady-state regression in each
window and paired check. Pre-drain v0.3.x p95 rose 5.9% on 32 probes.
A defaults-first v0.3.x repeat measured 18.40 vs 18.08 ms before
drain, 18.28 vs 18.47 ms during worker overlap and 18.59 vs 17.63 ms
after drain. Ordered comparisons and all steady gates passed again.
The pre-drain slowdown did not repeat. Recheck under sustained ingestion.
The faster active
drain does not offset the added scheduler wait. Searchability preceded
that wait. Apply throughput excludes wait, drain and verification.

Across both windows on each branch, defaults issued 443 device reads
(2,392,064 bytes) and wrote 4,177,920 bytes. Packed issued 373 reads
(2,068,480 bytes) and wrote 3,960,832 bytes. This covers ingestion,
published probes, drain and immediate steady searches. Logical WAL plus
segments per inserted row fell from 1,009 to 955 bytes. Dividing that
output by the corresponding posting WAL gives 2.33x and 1.94x. The
denominator grows with native rows. Without packing
the same experimental configuration wrote 5,193,728 device bytes and
1,256 logical bytes per row. It had 1,716 and 1,805 chunks before the
two drains. Packing reduced these counts to 225 and 310, with at most
five chunks per indebted leaf. Debt cleared in every arm. Keep these
options experimental pending larger paired runs.

### Packed native rows with admission metadata retention

The original edge policy above applied only to classic directories.
Instrumentation showed zero grouped patch reads and just 8 KiB of
edge hints in the two-window packed case. For the native extension,
compare the same policy with patch windows off and admission retention
off or on. Across those two windows, reads fell from 374 to 200 and
active drain from 823 to 314 ms. Write bytes stayed at 3,960,832.
The faster worker overlapped only nine probes, so the two-window
candidate failed the pooled sample requirement on both branches.

For a longer diagnostic on main, use the same throttled Linux Debug
configuration with 16,384 rows, prefix 4,096 and six windows. Enable
DB policy, batched reranking, native base, trimmed WAL, ingestion
repacking, batched consolidation, private append packing, scan edges,
restart profiling and the pooled p95 requirement. Leave patch windows
and the optional node patch budget off. Times are p95 ms for the
last window except pooled overlap and paired measurements.

| Measurement | PR defaults | Packed with admission retention |
|---|---:|---:|
| Ingestion | 18.85 | 10.05 |
| Published warm before drain | 29.44 | 27.54 |
| Worker overlap (requests) | 28.92 (133) | 26.55 (32) |
| Drained warm | 29.32 | 25.59 |
| Live paired | 28.98 | 25.73 |
| Reopened paired | 25.89 | 22.82 |
| Active apply rows/s | 2,553 | 4,140 |
| Active drain across windows, s | 4.03 | 1.22 |
| Additional scheduler wait, s | 0 | 34.37 |
| Device reads | 1,859 | 709 |
| Device read bytes | 9,232,384 | 4,685,824 |
| Device write bytes | 15,867,904 | 15,507,456 |
| WAL plus segments / WAL | 2.51 | 2.12 |
| Logical bytes per inserted row | 1,279 | 1,250 |

Both arms matched ordered IDs and recovered 508/800 exhaustive hits.
All six steady windows passed. Reopen rose from 26.4 to 41.2 ms.
The last window went from 707 chunks across 164 leaves to zero debt.
The final 27 leaves required a second turn after a 27.8 s policy wait.
Serving continued during the wait. Include it in time to consolidation,
and keep the active apply rate separate from end-to-end throughput.
These results do not qualify a default change.

### ReleaseFast lifecycle control with checkpoint row lookup disabled

The 22,528-row synthetic fixture starts at 4,096 rows and adds nine
2,048-row windows. Four runs cover both arm orders and both worker load
profiles at four CPUs, 8 GiB and 300 read IOPS. The incremental arm reached
228 fragmented leaves and 990 chunks before the final drain. Ordered
results matched and each arm found 549/800 exhaustive neighbors. Ranges
below span trials. The first three latency rows use the last window.
Worker p95 uses same-position, overlapping query pairs across all windows.

| Measure | PR defaults | Incremental |
|---|---:|---:|
| Ingestion search p95 (ms) | 3.17–3.59 | 1.27–1.32 |
| Published before drain p95 (ms) | 1.62–1.81 | 1.09–1.23 |
| Drained warm p95 (ms) | 1.29–1.56 | 0.91–1.20 |
| Worker p95 after idle (ms) | 1.62–1.66 | 2.23–2.40 |
| Worker p95 under sustained probes (ms) | 1.64–1.67 | 1.11–1.17 |
| Active consolidation total (s) | 3.57–3.71 | 0.21–0.26 |
| Inserts/s including drain waits | 2,812–2,911 | 3,369–3,447 |
| Guest reads / writes across phases | 3,290 / 110–120 | 270 / 107–115 |
| Logical bytes per insert | 1,448 | 1,458 |
| Logical bytes per WAL byte | 2.645 | 2.281 |

All four steady and throughput gates passed. The lower amplification
ratio includes a larger WAL. The after-idle worker penalty persists
when excluding the first request (1.96–2.08 ms versus 1.60–1.65 ms).
Inspect `worker_cycle.by_window` alongside `window_costs` by window
number for paired changes in latency, scoring, reranking, CPU and major
faults. Positive values mean extra cost in the incremental arm. The
after-idle runs show increased mean scoring time in most
windows and falling rerank costs with no excess major faults. The
timings alone cannot establish a cause. Keep this load profile visible
even when sustained traffic improves.

### Focused consolidation measurement, December 17

On main dfb1aa4d09, the five-window synthetic case used Debug, DB policy,
pinned requests, batch rerank, native base, the batched consolidation
settings above, `ANTFLY_EXPERIMENT_PACK_ROW_WAL=1`, open timing and the
recall sweep. The local Linux arm64 container had four CPUs and 8 GiB
without a device rate cap. Build output was flushed before measurement.
The first trial had 88 MB of writeback during read-only probes. Exclude
its write counters. The repeat had 8 KiB in that phase.

| Metric | PR defaults | Incremental rows |
|---|---:|---:|
| Last window ingest search p95, ms | 25.28 | 9.95 |
| Last window published warm p95, ms | 34.43 | 32.13 |
| Active worker overlap p95, ms (requests) | 32.45 (25) | 29.15 (29) |
| Last window drained warm p95, ms | 35.98 | 26.45 |
| Paired live / reopened p95, ms | 37.59 / 34.45 | 26.39 / 23.55 |
| Inserts per apply second | 3,013 | 3,893 |
| WAL plus installed segment bytes per inserted row | 1,346 | 1,322 |
| Same bytes divided by WAL bytes | 2.541 | 2.152 |
| Active drain / idle wait, seconds | 1.50 / 0 | 1.17 / 32.85 |
| Reopen time, ms | 21.73 | 37.76 |
| Guest reads during ingestion / drain / steady | 491 / 705 / 494 | 78 / 903 / 442 |
| Guest writes across all four phases | 65 | 66 |

All five windows passed. Both layouts found 508/800 exhaustive neighbors
at effort 0.50 and matched ordered results at all four efforts. Peak
fragmentation reached 164 leaves and 707 chunks. The final drain needed
two turns and 27.81 seconds of age waits, then cleared all debt. The
candidate moved some reads into consolidation. It cut total reads from
1,690 to 1,423 across the four single-arm phases. The larger WAL accounts
for most of the improvement in the amplification ratio. Retain opt-in
status pending isolated sustained testing of recovery and I/O costs.

Test idle batching with `ANTFLY_EXPERIMENT_BATCH_ROW_REPACK=1` and
`ANTFLY_EXPERIMENT_DEFER_AGE_REPACK=1`. Batching delays optional work
during ingestion. An idle delta can consider up to 256 due leaves under
the same 64 MiB limit, falling back to the 64-entry plan if the workspace
is unavailable or readers are queued. If the entire young remainder
fits within 16 leaves, one eighth of due leaves rounded up to a whole
leaf and one eighth of due bytes rounded down, the idle batch can absorb it under the same aggregate cap.
With packed WAL capture, the planner can take up to 64 young leaves
when they fit in one third of the resulting batch by count and bytes,
one third of captured bytes and 512 KiB. This second allowance applies
only to an entire remainder. Larger remainders retain their normal deadlines.
Young fragments alone never trigger this optimization. The `planned` count in the idle
probe is a sample capped at 64 before each request. Compare actual
publication counts and residual debt to measure progress.

For separate candidate-only experiments add one of the following settings.

* `ANTFLY_EXPERIMENT_DELTA_METADATA_RANGES=1` collects the minimum and
  maximum metadata IDs, including tombstones, for each immutable delta.
  This skips negative scalar and sorted lookups even on repack-only layers.
* `ANTFLY_EXPERIMENT_BATCH_SCALAR_METADATA=1` gathers metadata for scalar
  payload callbacks using the same sorted lookup as a batch callback.
  Use the scalar fixture for this comparison. The optimization requires
  an immutable read lease and decoded vector cache bypass.
* `ANTFLY_EXPERIMENT_STAGE_HOT_ROWS=1` uses recent cache hits as hints
  for the next WAL-free delta. The worker may begin up to 32 leaf decodes
  within a four-millisecond slice, subject to memory and I/O pressure.
  An individual read can overrun the slice. Check `checkpoint_idle_turn`
  for the actual number warmed. Include all staging time in the comparison.

### Account for consolidation after the last insert

Use `ANTFLY_BENCH_DRAIN_ROWS=1` with the layout test. After all four
updates the rows arm runs idle maintenance, waiting for quiet or age
thresholds only when work is deferred. It fails on stalled or unbounded
work and rechecks the searchable frontier and ordered rankings before
close and on reopen. This opt-in adds about 30 seconds. Add
`checkpoint_idle.written` and `work_ns` to suffix totals. The intentional
wait is excluded from work. Report both sets of numbers. The
`checkpoint_component` records account for payloads by kind from the
installed segment directory, with header, alignment and index costs
grouped as framing.

Compare with and without `ANTFLY_EXPERIMENT_INGEST_ROW_REPACK=1`.
This switch applies the ingestion thresholds to append-only leaves
during WAL and ingestion-triggered delta checkpoints. It preserves
the age, fragmentation and byte bounds. Idle work, deletes, folds
and full rewrites retain their ordinary rules. Keep WAL pruning the
same in both arms. Check probe latency and idle bytes as well as the
cost of publishing while writes continue.

For a sustained comparison use `--policy row_repack` with shipping,
row_wal and row_repack receipts from the same seed and binary. The
last two differ only in this switch. A published delta must report
`deferred_append_repack=1` to demonstrate that the rule applied.
This flag records an eligible deferral in the planner. It does not
measure bytes saved. Compare output and serving metrics directly.

The comparator includes both shipping-relative and parent-relative
changes. A regression against the parent arm requires review even when
the combined settings outperform shipping. The driver samples the same
guest cgroup again after warm queries and the replacement recall sweep,
before stopping the process. `validation_io` reports that additional
traffic and `write_bytes_per_row_through_validation` includes it in the
total since ingestion began. This window includes query traffic and
any maintenance that ran concurrently. Its duration varies with query
speed and it does not establish that all debt drained. Check the
standalone idle experiment separately.

`document_s`, `recovered_ready_s` and `recovered_query_s` use the same
restart origin. They record the first observed correct document, ready
index counts and coverage, and successful lexical and dense witnesses
respectively. All observations are sequential. Earlier runs without the
additional interval remain readable separately.

### Test WAL pruning independently

Set `ANTFLY_EXPERIMENT_TRIM_ROW_WAL=1` for the checkpoint fixture's
native rows arm. Run the same command with it unset as a control. To
vary the number of 768-vector applies per capture, keep the 16,384-row
input and compare controls separately at prefixes 13,108 and 4,096.
The latter uses four applies per capture. Compare WAL bytes, apply time,
segment output and publication time at the same prefix.

In the server driver use `--arm row_wal` to add only that switch to the
`rows` configuration. Run `vdb_compare.py --device "$DEVICE" --policy
row_wal trial-shipping trial-rows trial-row_wal`. Compare the two native
rows arms directly. The reported percentages use shipping as the common
reference. The report flags a trial with no confirmed pruning. The event
counter `omitted_row_payload_bytes` counts superseded frame payloads
at successful publication. It excludes record framing and filesystem
overhead. Check guest write counters separately.

Only private chunks from the current capture are candidates. The
reference bitmap covers at most the newest 8,388,608 serials (1 MiB).
It protects final manifest run references and shared quantization origins.
Earlier allocations, cursors and unknown frames are retained. A redirect,
incarnation mismatch or bitmap allocation failure disables pruning for
the capture. The same surviving keys feed the WAL and the new reader.

### Match the storage limit

The scale driver sets four CPUs and 8 GiB. For the constrained comparison,
also pass `--read-iops-device /dev/vdb` to **every measured arm** if
`vdb` is the Docker guest disk backing `/data`. Substitute the actual
whole-disk device for other VMs. Use its major and minor numbers for
`vdb_compare.py --device`, even if the data mount is a partition.

For constrained lifecycle qualification pass `--require-matched` to
`vdb_compare.py`. It rejects historical receipts without a verified
four-CPU quota, 8 GiB memory limit, zero swap and 300 read IOPS. Omit
the switch to inspect those runs as diagnostics. The recorded limits
describe the container cgroup. The host can impose tighter constraints.

The driver sets a cgroup v2 limit of 300 read IOPS at container creation.
It resolves the mounted partition to its parent in sysfs and checks
`io.max` after startup, before shutdown and after the restart measurements.
This keeps the verification outside the timed restart path. The comparison
rejects missing phases, changed limits, mismatched accounting devices
and mixtures of verified and unverified arms. A null `matched.read_cap`
leaves the read limit unverified. Earlier scale trials without this option
remain useful for diagnosis. Never present those as capped results.
A limit bounds issued reads and does not guarantee device throughput.

### Iterate from one million indexed vectors

Before comparing revisions, run the catalog compatibility smoke test with
the oldest intended writer first. Use local Linux executables for the Docker
host architecture and the same local Python image as the benchmark.

```sh
python scripts/bench/vdb_seed_probe.py "$RELEASE_BIN" "$MAIN_BIN" "$PR_BIN"
```

The probe creates a single synthetic document with a 1,536-dimensional
external embedding and a four-bit index. It cleanly stops the writer,
then checks dense and lexical retrieval on independent copies for each
binary, including the writer. The disposable database stays in memory.
A successful smoke test still requires the full ordered serving check.
A newer writer can persist catalog fields an older reader rejects. If
startup fails before the IOPS check, archive the diagnostic separately
with `vdb_revisions.py capture --startup-failure`. Never compare timings
across different seed hashes. Keep prior sealed controls for their own seed.

Build one cleanly stopped four-bit seed. Keep its stopped container,
anonymous data volume, ID bitmap and seed manifest together. Use a fresh
output directory for every invocation and the same Docker context throughout.

```sh
cd scripts/bench
python vdb_scale.py --dataset "$DATA" --binary "$BIN" --output seed \
  --arm shipping --rows 1000000 --seed-only
python vdb_prefix.py "$DATA" 1250000 oracle.json
for arm in shipping broad
do
  python vdb_scale.py --dataset "$DATA" --binary "$BIN" --output "trial-$arm" \
    --arm "$arm" --snapshot seed --rows 1250000 --prefix-oracle oracle.json
done
python vdb_compare.py --device "$DEVICE" --policy broad trial-shipping trial-broad
```

### Short replay diagnostic

For quick feedback on the same seed, use 16,384 inserts. If the worker
doesn't build a checkpoint during the observed load and drain window,
try 32,768 inserts (`rows=1032768`) with a new oracle and a fresh control.
`$DISK` is the guest data disk path and `$DEVICE` is its major:minor pair.
Run the two arms serially with identical flags apart from the policy.
Allow space for separate direct copies or preserve each trial's receipts
and release its stopped disposable volume before starting the next.

```sh
rows=1016384
python vdb_prefix.py "$DATA" "$rows" "probe-$rows.json" --replay-probe
for arm in shipping storage_io
do
  python vdb_scale.py --dataset "$DATA" --binary "$BIN" --snapshot seed \
    --arm "$arm" --output "probe-$rows-$arm" --rows "$rows" \
    --prefix-oracle "probe-$rows.json" --replay-probe --async-witness \
    --read-iops-device "$DISK"
done
python vdb_compare.py --device "$DEVICE" --replay-probe \
  "probe-$rows-shipping" "probe-$rows-storage_io"
```

The diagnostic keeps the normal 128-row writes and two scheduled searches
per second through catch-up. The readiness polling budget is 600 seconds.
Outstanding requests can extend wall time. If readiness times out, inspect
the last sampled frontiers and outstanding work with `--diagnostic`.
Use `--partial-ingestion` if writes stopped before the final acknowledgement.

The exact cosine oracle covers only the first 32 fixed questions against
all rows of this prefix. Search effort stays at its default. The driver
repeats those questions after restart and retains the warm passes and the
sampled recovery checks. Review skipped arrivals, checkpoint overlap,
bytes per insert, ordered results, recall, and recovery independently.
Checkpoint bytes include the full server log. The overlap counter uses the
guest load baseline through the post-drain witness and excludes restart.
These runs always set `complete=false`. They cannot replace a sustained
control or a full recovery audit.

To isolate diagnostic load, repeat a short replay with the **same** arm and
add `--quiet-drain` to the second run only. Compare the two directories with
`vdb_compare.py --device "$DEVICE" --replay-probe`, normal first. This
suppresses new intermediate replacement-vector and lexical witnesses while
waiting for readiness. Already running requests may finish. The active serving
schedule, ingestion probes, readiness polling, final witness and restart
checks remain in place. Check `drain_probes` for actual dispatches and
suppressed opportunities. If the drain is too short to observe both, the
report flags missing contrast. Compare `phase_skip_rates` (null for no arrivals) because the two drains
can differ in length. This diagnostic never changes the sustained workload.

### Sustained control and treatment

After the final seed acknowledgement the driver samples both index
backlogs every 30 seconds and at readiness. Check `progress.jsonl` for
drain records and `summary.json` for the drain outcome and elapsed
`seed_drain_s`. Acknowledgement alone cannot certify the snapshot.

For checkpoint publication under sustained ingestion, run `shipping`,
`capture` and `replay_handoff` against separate copies of one stopped seed.
Compare with `--policy replay_handoff`. The final arm enables checkpoint
yield at replay boundaries in addition to publication during capture.
Require identical ordered results and a lower maximum completed-to-install
wait than both controls. Report installation time separately. A published
checkpoint marked `replay_prepared=1` had its WAL tail prepared by a worker
scheduled from replay. `replay_install=1` records who installed the result.
Another worker may install it. Neither count by itself proves faster serving.

For the end-to-end comparison of the focused lifecycle candidate, use
the same binary and seed for both arms. In the loop above use
`for arm in shipping row_lifecycle` and pass `--read-iops-device` with
the guest data disk to both trials. Compare using
`vdb_compare.py --device "$DEVICE" --policy row_lifecycle trial-shipping trial-row_lifecycle`.
Here `$DEVICE` is the major and minor pair from the guest. Supply the
device path to the driver and the numeric pair to the comparison.

The candidate adds adaptive row idle scheduling to `row_inherit`.
After the initial server campaign at `1ccb16bd9a`, the resident
maintenance sweep also revisits due row debt after the last write when
adaptive scheduling and batch repacking are both enabled. It can stage a
checkpoint on a resident base with only a WAL overlay. This is independent
of space reclamation. The sweep skips cold owners, busy writers, foreground
pressure, latency-sensitive replay and shutdown. An existing builder keeps
its publication slot. Record the binary revision when comparing campaigns. The
comparison requires actual WAL folding and published row manifests,
unchanged serving order and identical replacement rankings before and
after restart. It flags missing physical read savings or a write byte
increase of at least 5% through catch-up or validation. The write check
is a diagnostic budget for this candidate. Report any increase alongside
the measured benefit. Both throughput and steady search retain their
independent limits.

Require a complete serving request outside checkpoint work on a stable
fragmented replacement before a confirmed repack, and another wholly
inside a successful repacking worker. Check `outside.before_repack` and
`building.published_repack` under `worker_windows`. Require duration and
physical I/O observations. These requests measure interference with
the active serving index. Use the focused Zig fixture for direct searches
of the fragmented replacement itself. Neither timing includes client
queue delay. Scheduled arrivals and skips remain separate.

Inspect `lifecycle_publications` for peak staged manifest and debt counts.
A matched publication requires a positive WAL prefix and one start,
successful worker, handoff and publication for the same tagged attempt.
The published prefix and output size must match the start and handoff,
and the staged root must contain native row manifests. The adaptive
count includes only matched publications with `row_burst`. Ordinary row debt
has priority in attribution. The 64 MiB retained-chain budget can rule
out early idle scheduling on large indexes. A zero count means the run
cannot support a performance claim about that individual switch.

For single-shard indexes, `dense_posting_frontier.layout` records the
immutable segment count, overlay depth, and the leaves, chunks and runs
with outstanding native row debt in the applied generation. A run is a
contiguous range of rows in a chunk. Multiple runs may refer to one
chunk after deletions. The gauges reflect the current reader, including
updates above the checkpoint. The `consolidated` watermark tracks the
source sequence covered by the checkpoint. It can reach the target
while that checkpoint still contains fragmented leaves.

`checkpoint_generation` identifies the latest physical segment even when a
rewrite leaves the sequence and segment count unchanged. `scan_verified`
reports a cached successful check for the pinned reader and its projection
policy. A false value can mean that no check has run yet. Status requests
never scan cold leaves to establish readiness.

The sampled maxima in `progress.peak_layout` are independent lower bounds
on the peaks. The candidate must exhibit row debt during the run.
Both warm waves on both arms require matching layout observations with
zero row debt at their boundaries. Multiple immutable segments are
allowed. Identical observations do not exclude intervening publication.
Receipts without layout telemetry remain diagnostic only. The focused
Zig fixture independently checks the gauges against a traversal of
the visible leaf debt maps before and after each consolidation.

Each trial mounts the seed read-only in a helper, copies it into a new
volume and verifies its contents before starting the server. Allow room
for a full copy, growth and the 18 GiB reserve. Verify the guest device
independently. Copying warms filesystem pages, so this tests sustained
ingestion under concurrent serving. Measure cold search separately.

The serving table stays fixed at 65,536 rows. The replacement starts at
1M rows. The driver skips the first two verified Parquet shards, checks
IDs against the saved bitmap and inserts the next 250K while serving.
Throughput and bytes per inserted row use 250K. Replay, recovery and
exhaustive recall use the entire 1.25M prefix. Require the same seed digest
across arms. A seed is a setup artifact and cannot qualify an arm.
Promote promising policies to 2M before final 5M and OfficeQA qualification.

### Isolate the cost of HBC construction

Run `zig build antfly-segmented-hbc-test` from `zig/` for a deterministic
1,024-row, 64-dimensional smoke test. For a public VectorDBBench prefix,
start in the repository root and choose a new fixture filename.

```sh
export ANTFLY_SEGMENT_FIXTURE="$OUT/segment-16384.bin"
python scripts/bench/vdb_prefix.py "$DATA" 16384 "$ANTFLY_SEGMENT_FIXTURE" --segment-queries 100
cd zig
export ANTFLY_SEGMENT_EXTERNAL=1
for mode in incremental replay bulk segmented
do
    ANTFLY_SEGMENT_MODE="$mode" zig build antfly-segmented-hbc-test -Doptimize=ReleaseFast
done
```

Use absolute paths on a filesystem supporting hard links. The driver verifies
the public inputs, preserves file order, maps rows to one-based IDs and
computes exhaustive cosine top-100 neighbors on the same float32 vectors.
The fixture stores the training and query matrices and the exact neighbor
IDs. Size the prefix to fit memory. All four modes load the complete input
before timing, which costs 6,144 bytes per training row for the public data
in addition to HBC, its build scratch and the backing store.

Compare four constructions of the same four-bit cosine index at effort 0.50.
The example uses an external loader backed by the immutable float32 input.
This isolates the HBC cost when vectors are already stored elsewhere.
The loader rejects references outside its own segment and supplied prefix.
External mode bypasses the HBC vector cache by default. Set
`ANTFLY_SEGMENT_CACHE=1` to measure cache reuse. The counters
`build_lookups`, `query_lookups` and `reopen_lookups` count loader
callbacks during construction, the first query pass and reopening
including the second query pass. They do not measure physical reads.
Use `ANTFLY_SEGMENT_EFFORT` in [0, 1] for a benchmark-only effort sweep.
Report recall alongside latency because fan-out changes the candidate budget.
Unset `ANTFLY_SEGMENT_EXTERNAL` for the original inline vector store.
Compare modes only within a storage configuration.

* `incremental` commits consecutive batches of 128 to one tree.
* `replay` bulk-builds the initial batch and appends known-new IDs through
  the HBC batch-apply path. Both batched modes accept `ANTFLY_SEGMENT_BATCH`
  to vary the construction window independently of application request size.
  In replay mode the initial bulk build defaults to that same size.
  Set `ANTFLY_SEGMENT_BOOTSTRAP=128` to hold it fixed while varying
  subsequent windows. This models index operations after replay has
  collected a window. It excludes the replay scheduler, checkpointing
  and document I/O.
* `bulk` builds one tree from the entire input.
* `segmented` builds four trees in order on disjoint, contiguous quarters.
  Each tree remains unchanged after its build. Each query requests 100 hits
  per tree serially, orders the union by distance and row ID and takes 100.
  Set `ANTFLY_SEGMENT_QUOTA` from 25 to 100 to change the hit count per
  tree in this mode. At 25, the merge receives 100 hits in total. That
  matches the single-tree output count while internal search work can
  still differ. Divide `reachable_hits` by `recall_total` for the maximum
  ID recall possible under the quota, even with exact local searches.
  A concentrated neighbor distribution can make that ceiling low.

The test checks each tree's active count after construction and after
reopen. `first_batch_ns` measures time to finish the first construction unit, whose
size differs by mode. `build_ns` covers temporary directory creation, index
open and all insertion or bulk calls. Query p50 and p95 include fan-out and
merging. Divide recall hits by total neighbors and check that every ordered
ranking survives closing and reopening. Run modes separately in rotated
order for timing. Always report the query count, segment size and total
candidate budget. Four segments can return four times as many candidates.

This isolates construction and fan-out. It omits concurrent ingestion, full
text, replay, cross-segment updates, policy filtering and consolidation.
The elapsed build time cannot establish end-to-end catch-up or durability
for the mixed benchmark. Compare it separately from the published WAL
and checkpoint measurements below.

### Reproduce checkpoint contention during index close

Run `zig build antfly-cold-split-test` from `zig/`. The native suffix test
holds the only checkpoint permit on behalf of a sibling index. A second
index with a small durable WAL queues a full rewrite, a delta and a
delta-chain consolidation in separate trials. Close must cancel each
wait while the manager stays live. The test checks the captured prefix
and durable tail after each cancellation. Forced workers, unverified
WALs and tails of 32 MiB or more still join normally. The test
also discards a queued build, exercises cancellation before opening mapped
directories and rebasing a WAL suffix, and checks an acknowledged insert
and deletion after reopen. A two-second watchdog releases the test permit
on failure so the suite can report `CloseBlockedByUnrelatedCheckpoint`.

The negative control with only manager-wide cancellation timed out. This
test isolates one source of delay when storage scheduling is enabled.
It cannot identify the cause of earlier process watchdog failures or
bound completion time for a required durable checkpoint.

For process teardown, run both checks from the Zig workspace.

```sh
zig build antfly-data-runtime-test -Dtest-filter="data runtime lsm maintenance scheduler defers under resource pressure" -j2
zig build antfly-cold-split-test -j2
```

The idle publication worker must exit within two seconds of physical
maintenance stop, before an explicit join and without another checkpoint.
The old worker failed this assertion. The native suffix test injects both
local and process stop between pacing checks. The old reader reached
directory parsing after process stop. Cancellation must win before parsing
or preparing the WAL suffix, and the next attempt must retain coverage.
These checks isolate cooperative cancellation. A retained-corpus shutdown
still has to verify the process watchdog deadline.

### Check directory emission without building the server

From `zig/` run

```sh
zig test --dep antfly_hash -Mroot=lib/vectorindex/src/posting_segment.zig \
  -Mantfly_hash=lib/hash/src/mod.zig --test-filter "posting segment" \
  --test-filter "immutable metadata overlays"
```

The directory regression uses 4,097 entries. One append per 37-byte
entry plus the footer required 4,098 sink calls. Batching 128 entries
per append uses 34 calls including the footer. The test verifies the
entire segment against the non-streaming writer. This counts calls at
the sink boundary. Device write counts and latency require a matched
storage trial. A stop before sealing aborts the temporary output. The
final sync and publication retain their existing durability contract.

For the standalone positional-write measurement on a native filesystem,
run this command from the same directory.

```sh
zig test -j2 -OReleaseFast --dep antfly_hash \
  -Mroot=lib/vectorindex/src/posting_directory_bench.zig \
  -Mantfly_hash=lib/hash/src/mod.zig --test-filter "measure posting directory"
```

The benchmark uses 200,000 tombstones to isolate index sorting, encoding,
checksumming and emission. Each trial syncs the file and validates its
size, entry count and admission checksum on readback. Compare `write_ns`
and `sync_ns` separately. To reproduce the control, copy just the benchmark
source into a checkout of the previous codec revision. The test uses the
same public writer API on both revisions. It excludes payload reads, WAL
reconstruction, publication and concurrent load.

### Inspect checkpoint costs

For existing logs, recompute the stage breakdown with the same parser across
all arms. Stage timings overlap and can include unpublished workers. Count
published bytes only at handoff. Missing timing fields stay absent.

```sh
python -c 'from pathlib import Path; from vdb_scale import checkpoint_summary; import sys; print(checkpoint_summary(Path(sys.argv[1])))' "$OUT/shipping/server.log"
```

Each replacement progress record includes `serving_completed` for slots that
finished since the previous sample. Pending requests can cross intervals.
The final arrival check requires one outcome per slot through the end of
the catch-up window. An unexpected scheduler exception fails the run.

`wal_comparison` divides total published posting segment bytes by total
captured posting WAL prefix bytes across uniquely matched positive-prefix
builds. Match generation, sequence and kind together. Exclude ambiguous
matches across tables, zero-prefix maintenance and unmatched handoffs.
All handoffs still contribute to total written bytes. The ratio describes
posting reconstruction only. It excludes the primary store and does not
measure device write amplification.

The offline comparator reports `checkpoint_work` for both tables. Worker
attempts are grouped by checkpoint kind and success. Compare reader staging
on the worker with reader opening at installation. Queue time, CPU time,
worker wall time and overlap with active mutation capture are separate
observations. Their intervals can overlap, so summing them would overstate
elapsed time. Missing CPU samples are excluded.

`checkpoint_work.matched_layouts` compares segment bytes per WAL byte and
worker seconds per GiB of WAL separately for each layout. It requires one
start, one successful worker and one handoff sharing generation, sequence
and kind, with a positive prefix. It excludes ambiguous and incomplete
attempts. These ratios use sums across builds. Even at equal prefix sizes,
different leaves and different mutation histories can have different
costs. Use matched trials to assess a change in policy.

Use the total and sample count for `completion blockers.during_source_capture`
to identify publications that finished inside an open source window.
Older logs omit this field and can undercount overlap when the checkpoint
publishes first. Compare completed wait independently of this counter.

The `patch costs` counters split delta append time into node lookup,
quantized lookup and replacement encoding. These are subsets of append
time. Attempts include missing bases, larger patches discarded in favor
of whole values, and compactions that must bypass the cache. Hits count
temporary pins on existing immutable values. Hit bytes measure reused
logical data, not physical disk savings. Compare against device reads and
published bytes separately. Older binaries omit these counters.

Use `checkpoint_work.published_patch_costs` to compare the cost of
retrieving old node and quantized values per MiB of patch savings.
This groups deltas by trigger and requires a matching start, successful
worker, patch accounting, handoff and publication for one attempt.
Counts and byte savings must reconcile with the installed segment.
Zero savings yield a null ratio. These are lookup costs under concurrent
load. They exclude encoding and cannot predict the latency of direct
writes, which also change the next checkpoint's input.

For a separate reader preparation experiment, set
`ANTFLY_EXPERIMENT_INHERIT_DELTA_SCANS=1` and enable
`ANTFLY_DB_OPEN_PROFILE=1` on both the control and treatment for timing.
Only the treatment should enable inheritance. Compare `inherited_scans`
against `delta_scans` and measure `scan_blocks_ns` and `admission_ns`.
The experiment requires a staged delta with identical pinned prefix
mappings and no materialized WAL overrides in either root. A cold reopen
or a consolidated segment always rebuilds the directory map.

To isolate duplicate patch reconstruction on full checkpoints, enable
`ANTFLY_EXPERIMENT_DEFER_CHECKPOINT_PATCHES=1` only on the treatment.
The root and generations with native row storage retain their existing
path. The scan pass still authenticates each deferred non-root patch.
Compare `staging.topology`, `staging.scans` and `staging.total` together
to detect a transfer of work between phases. Report deferred patch counts,
published patch bytes and the logical bytes they replace separately.
Older binaries omit the deferral counter. An absent counter is unknown.

### Prefix comparisons

Run the same three arms on the first 2,000,000 shuffled rows before
selecting an arm for 5M. Build a separate exhaustive cosine oracle once
outside the timed window. The published full-dataset neighbors cannot
supply 100 correct neighbors for the smaller corpus.

```sh
python vdb_prefix.py "$DATA" 2000000 "$OUT/top-2m.json"
for arm in shipping candidate incremental
do
  python vdb_scale.py --dataset "$DATA" --binary "$BIN" --rows 2000000 \
    --prefix-oracle "$OUT/top-2m.json" --output "$OUT/$arm" --arm "$arm"
done
```

The oracle compares all 1,000 queries with every vector in the prefix,
using float64 cosine over the same float32 training values, breaking
ties by ascending ID. Compare oracle digests between runs. The tail rate
starts at the last acknowledged batch boundary at or before 250,000 rows
from the end. Report the actual tail row count. A 250,000-row run is
suitable for development. Use its own oracle if measuring recall.

Use the final acknowledged batch time as the boundary between ingestion
and catch-up. Serving slots are assigned by scheduled arrival. A request
that crosses the boundary stays in its original phase. The diagnostic
probes are separate from the timed active-table reads. A rank-one probe
proves visibility before consolidation only when the checkpoint sequence
sampled after the read is at or below the replay target observed before
that document was inserted. This relies on unique IDs, one writer and
one shard. Unknown coverage does not establish progress.

`load_and_drain_io` reports cgroup v2 device counters between the pre-load
sample and the final visibility checks, before warm and recall queries.
Select the data disk using the VM's block-device inventory. Do not sum
layers or interpret missing devices as zero. For a virtual disk, these
counts measure guest operations, not physical media operations on the host.
The progress summaries report sampled peak and end-of-load backlog in
rows independently for text and dense indexes.

On macOS the scheduler uses the same monotonic kqueue timer as the
OfficeQA lifecycle driver. The interval stays at 500 ms with eight active
slots. A tick delayed by a full interval counts as scheduler lateness,
even if all slots are occupied. An on-time tick with eight outstanding
requests counts as a client-limit skip. Arrival latency includes dispatch
delay. Request time starts in the worker and includes client processing.

### Isolate replay capacity and checkpoint layout

Run this separate comparison with the same binary, guest disk and prefix
oracle for all three arms. Reuse a shipping receipt only if the binary,
driver, inputs and workload match. Set DEVICE to the guest data disk's
major and minor numbers, for example `253:16`.

```sh
for arm in shipping headroom broad; do
  python vdb_scale.py --dataset "$DATA" --binary "$BIN" --rows 2000000 \
    --prefix-oracle "$OUT/top-2m.json" --output "$OUT/$arm" --arm "$arm"
done
python vdb_compare.py --checkpoint-policies --device "$DEVICE" \
  "$OUT/shipping" "$OUT/headroom" "$OUT/broad"
```

Each experimental arm changes one setting from shipping.

* **headroom** enables `ANTFLY_EXPERIMENT_REPLAY_HEADROOM`. Before a fresh
  replay window, defer to an in-flight checkpoint of the same WAL when
  less than twice the last committed state batch remains free. The reserve
  is capped at 64 MiB. The estimate resets on open. Require an explicit
  `rejected=false` observation (`headroom_predictive`) to show this policy
  ran. A capacity rejection alone cannot establish predictive deferral.

  Both arms now defer replay after a hard rejection while the same WAL
  builder owns the checkpoint slot. Publish the completed checkpoint before
  another replay window. If a backup owns the publication fence, retry
  without opening a mutation capture. Discarding or consuming the builder
  clears the rejection. The 512 MiB append limit remains authoritative.

  When the completed checkpoint covers only a prefix, the replay and
  completion paths can schedule preparation of the remaining committed
  tail against the staged reader. Replay retries without opening a capture.
  The next handoff rechecks the WAL and generation before installing it.
  Explicit recovery, inline storage and runtimes without a worker retain
  the synchronous fallback. Run the focused test filtered by
  `completed native publication defers to capture` to exercise a committed
  tail, rejected batch, backup fence and busy generation lock together.
* **broad** enables `ANTFLY_EXPERIMENT_BROAD_POSTING_REWRITE`. Compare a
  full native rewrite with patch reconstruction when distinct scan keys
  changed across the uncheckpointed prefix reach three quarters of the
  published node count. Repeated changes count once across replay windows.
  A collapse retains the union and a new checkpoint starts a fresh count
  with only the rebased suffix. Only WAL-triggered builds with at least
  128 MiB of committed WAL and a native vector directory qualify. Incremental row mode retains its existing policy.

Use `checkpoint_work.layouts_by_trigger_depth` to separate successful
publications by layout, trigger and number of preceding deltas. For
example, `delta.wal.1` has one predecessor and a WAL trigger. Missing
fields form an explicit `unknown` group. Compare equivalent triggers
before interpreting build seconds per GiB. Readiness and space reclamation
can rewrite a large index from a tiny WAL prefix.

Inspect `checkpoint_work.events` for `headroom_blocked_builds` (once per
deferred builder), `headroom_rejected` (a hard rejection preceded that
deferral), `headroom_completed` (the worker was already done when replay
first deferred), `broad_rewrite_started` and `wal_capacity_rejection`
(publication failures only). A trial without its intended trigger is
inconclusive. Compare committed bytes per row, worker time, scheduled
reads, write p95, catch-up, restart, and ranking against shipping. A
larger full checkpoint may save random reads at the cost of more writes.

`checkpoint_work.wal_rejections` groups publication failures by index name
and source sequence in the trial log. The repeated count excludes the first
failure for each pair. It cannot distinguish shards with identical names and
sequence numbers, or prove that a checkpoint was ready. Use worker and
handoff events to establish that timing independently.

`source_progress.dense_stalls` reports the longest sampled interval with
an unchanged sequence behind a nondecreasing target. It measures the
active replay cursor, applied sequence and searchable coverage separately.
An aborted worker can retain its last cursor after returning to idle.
The `idle_debt` interval requires an unchanged applied sequence, an
inactive catch-up session in the idle phase and an unchanged progress
counter at each observation. This can include legitimate waits. It does
not prove continuous inactivity or a terminal worker failure. Inspect
`derived_worker_failures` in the server log analysis for that evidence.
A missing watermark gives
no evidence of searchability. Each interval runs from the end of the
first status request to the start of the last. Missing or overlapping
observations break the interval. Scheduled slots, skips and errors use
arrival times within that window. The overlap alone cannot establish
what caused the stall or the skips.

If the writer finishes but the drain reaches its deadline, compare-bases
retains the last observed backlog, elapsed drain, WAL failures, device I/O
and serving phases. Elapsed drain is a lower bound on observation time.
A candidate deadline fails. A baseline deadline leaves the corresponding
performance comparison inconclusive. Neither supplies a convergence time,
ordered replacement comparison or successful restart proof.

For the broad policy, compare `checkpoint_work.broad_eligible_layouts`
across arms. The same eligibility check runs on shipping. Require a
published eligible delta in shipping and an eligible full rewrite in
the broad arm. A previous checkpoint can leave a large WAL suffix
when writes continue during preparation. The opt-in policy accepts
`wal`, `acceleration` and `idle_wal` at the same 128 MiB minimum.
Explicit, capacity, readiness, obsolete and row operations remain excluded.
Older builds tagged only `wal` as eligible. Keep the original eligibility
tag when analyzing their receipts. The report checks the trigger, prefix size and count
of distinct changed scan keys against the node count. It includes the minimum and
maximum changed keys per node across those publications. Retired keys
can make this ratio exceed one. Older logs without those fields cannot
pass this check. A worker start alone cannot demonstrate publication. These
cohorts control for the policy threshold, but may cover different WAL
prefixes. Compare whole-run costs through catch-up as well.
Use `handoff.full`, `handoff.delta` and `handoff.compact_deltas` to compare
wait, preparation, installation, and retained and written bytes separately.
These break down the same publications counted in the aggregate metrics.
Do not add them to those totals or interpret retained bytes as new writes.

To isolate apply size, run `--arm slices` and compare with
`python vdb_compare.py --policy slices --device "$DEVICE" "$OUT/shipping" "$OUT/slices"`.
This enables only `ANTFLY_EXPERIMENT_DENSE_REPLAY_SLICES`. After the first
applied sequence, the worker divides a single ordinary dense replay window
into up to 16 groups sharing a source capture. At the default 25,000-item
limit, a record with 128 document keys and 128 embedding keys fits six
times per group, subject to byte limits. Whole records stay intact and
explicit catch-up barriers keep their normal behavior. The first applied
sequence need not coincide with the first nonempty HBC build.
Check `checkpoint_work.events.sliced_calls` for calls with multiple
successful applies. The corresponding `sliced_windows`, `sliced_items`,
`sliced_collect_ns` and `sliced_apply_ns` cover only those calls before
durable publication. Compare end-to-end convergence, serving, checkpoint
amplification and exhaustive recall separately.

To test elapsed apply time independently, run `--arm apply` and compare
with `python vdb_compare.py --policy apply --device "$DEVICE" "$OUT/shipping" "$OUT/apply"`.
This sets only `ANTFLY_EXPERIMENT_DENSE_APPLY_BUDGET`. Check
`checkpoint_work.events.apply_yields` for calls ending with journal work
outstanding after crossing the time budget. This counts decisions before
publication, not durable commits. Check elapsed time through catch-up,
checkpoint bytes per row, scheduled reads, and ranking changes. Smaller
apply groups can change batching and the resulting ANN tree.

### Write and search intervals during consolidation

At each replacement load sample the driver saves `last_write_window`
before making status and witness requests. It contains the zero-based
first batch, count, total request time, slowest request start and duration,
and last acknowledgement time. Only committed writes enter this window.
In particular, the elapsed time between two lines of `progress.jsonl`
includes diagnostic and client work. It is an upper bound on request
time, even when exactly one batch was acknowledged.

Each completed load observation records the same window. After the
trial the comparator recomputes it from the request intervals. A transport
failure may leave a final acknowledged prefix without a completed
observation. In that case the driver records the prefix and unconfirmed
request separately before joining outstanding search requests.

A local delayed-response regression held the first replacement vector
response for two seconds with 4,096 synthetic inserts. The synchronous
arm committed zero additional batches during the hold. The independent
arm committed 27. Both recovered every supplied vector and document
after a clean restart, with identical ordered serving results and zero
skipped arrivals. This verifies driver behavior only.

The driver retains the start and acknowledgement time of each successful
replacement write in memory. It writes `write_intervals_s.json` after the
scheduled window. The comparator checks the intervals against the write
latencies and bounds each request by guest monotonic observations, just as
it does for searches. Each worker group reports `write_interval` including
the number of batches and the latency distribution. A transition can
include both active and inactive time. Requests without two observations
stay unbracketed. A timed-out write never counts as an acknowledgement.

The 2 Hz schedule covers every arrival strictly before the cutoff. If
the stop signal wins the race with a timer, apply the ordinary half-second
lag limit and eight-request cap to the final due slots. The report counts
actual dispatches after the cutoff separately. Existing receipts retain
their original outcomes. One synthetic 4,096-write smoke run ended 54 µs
after the final scheduled arrival and the old scheduler dropped that
arrival despite an empty queue. The deterministic timer regression covers
this boundary, a full queue and a genuinely late arrival.

### Interrupted replacement loads

For a stopped trial with acknowledged batches and a complete scheduled-read
log, use `python vdb_compare.py --partial-ingestion --device "$DEVICE" "$TRIAL"`.
The command validates the observed prefix and never issues a qualification
verdict. A client transport error leaves the batch's commit status unknown.
New receipts time that request separately. Older receipts include the
unconfirmed interval in residual driver time. The last guest I/O sample
can precede the failure by minutes. Do not report it as whole-trial I/O.

The report bounds each checkpoint worker's overlap with an unconfirmed
write using the guest monotonic samples immediately before and after it.
This assumes a stable clock offset within those two observation brackets.
Incompatible clocks, duplicate attempts and missing completions leave
overlap unknown. A worker's eventual exit status is separate from its
state at the failure observation.

The shipping arm at 1ccb16bd9a acknowledged 95,360 of 250,000 additional
inserts on the 1M snapshot. The next 128-row write timed out. A full
checkpoint triggered by 1,754,323,960 obsolete scan bytes after three
deltas overlapped 179.97–180.01 s of that request. The worker was still
active when sampled and later exited unsuccessfully. This establishes
overlap only. During that request, 26 of 360 scheduled searches were
skipped. The entire prefix skipped 1,327 of 8,026 with zero search errors.
This run used synchronous diagnostic probes. It cannot qualify the
asynchronous driver or establish comparable time through consolidation.

The matching incremental trial at 1ccb16bd9a acknowledged 11,648 inserts
and skipped 261/1,103 arrivals. The next write timed out at 180 s with
62/360 arrivals skipped during that request. The first delta worker spent
202.5 s preparing 7,470 scan entries. The second worker spent 94.0 s
reconstructing row maintenance metadata within its 171 s build. The build
succeeded but no second publication was recorded. The shutdown watchdog
expired after 30 s in `http_join`. Neither arm reached the intended
250,000 insert boundary. Their partial totals cannot rank throughput.

The capped shipping trial at e5f8158aa4 acknowledged 9,344 inserts, then
timed out in a batch request. It skipped 97/890 scheduled arrivals and
recorded no search errors. Of those skips, 24/263 occurred inside vector
witness intervals and 73/627 outside. The last recorded dense count was
1,002,304. The 189 s delta worker ended around second 93 relative to the
guest baseline. A 120 s witness began around second 144. The write timeout
followed that probe. The log contains no completed handoff for that worker.
It does not establish where publication waited. The shutdown watchdog
subsequently expired in provider drain. Treat this as a failed control.

To isolate publication during a source mutation capture, run the same
driver with `--arm capture` and compare with a matched shipping run using
`python vdb_compare.py --policy capture --device "$DEVICE" "$OUT/shipping" "$OUT/capture"`.
This enables only `ANTFLY_EXPERIMENT_CHECKPOINT_DURING_CAPTURE`. Time spent
waiting for a capture to finish does not establish that the policy ran.
Require at least one completed handoff with `during_source_capture=1`.
Compare publication wait, installation time and replay progress separately.
The two-arm comparator also accepts `--policy headroom` or `--policy broad`.

The `independent maintenance broad checkpoint selection` regression
uses nine nodes. Two batches both change keys 1 through 6. Summing
batch sizes would incorrectly select a full rewrite. A third batch
changes key 7, crossing the threshold even though no individual batch
reaches it. The previous largest-batch rule misses that transition.
Selection uses a counter carried by each pinned generation. Building
that counter requires probes of earlier in-memory overlays on the first
change to a key in a batch. Include this cost when comparing ingestion
throughput against a revision without the counter. The shipping and
broad arms of the same binary both pay it.

To decide whether incremental blocks earn their additional complexity,
use the same workload with `--arm rows`. This enables only
`POSTING_ROW_DELTAS` and `TRIM_ROW_DELTA` under the
`ANTFLY_EXPERIMENT_` prefix. It leaves scheduling, writeback, repacking
and residency at shipping settings. Compare all three layouts with

```sh
python vdb_compare.py --policy layouts --device "$DEVICE" \
  "$OUT/shipping" "$OUT/broad" "$OUT/rows"
```

The rows arm requires a published delta with row manifests in its
staged root. Compare the peak manifest count and outstanding leaf debt
using `published.delta.row_manifests.max` and `published.delta.row_debts.max`
under `checkpoint_work.work`. These counts describe a generation and
can repeat across publications. Trimming measures omitted payloads
and may be zero even when row blocks are in use.

Compare `published.delta.wal_prefix_bytes` with the corresponding
published segment bytes to detect cost shifting into the WAL. Prefixes
exclude the uncheckpointed tail. The comparator reports changes in
checkpoint bytes per acknowledged row and guest reads and writes in
bytes per row through catch-up. Guest counters include other stores.
Never add logical checkpoint bytes to guest writes. Check tail indexing
rates, latency, catch-up and restart even when segments shrink.

For a small publication control, run
`ANTFLY_BENCH_BATCH_PROFILE=1 zig build antfly-cold-split-test -j2` from
`zig/` and inspect `checkpoint_pair`. The fixture adds one or 128 vectors
to a 256-row four-bit index. It replays the same deterministic mutations
on separate fresh stores with full rewrites, ordinary deltas and native
row deltas. It reports the base, WAL prefix and published segment sizes
separately because each layout can change all three. It compares the
ordered filtered hits across stores and verifies them after publication
and reopening. It bypasses the production WAL size threshold. The reported
time includes worker dispatch through publication on a small test store.
It does not measure physical I/O or sustained ingestion.

### Compare search effort on the recovered index

When a prefix oracle or full ground truth is available, the driver runs
three additional passes after checking restart availability, document
contents and serving rankings. Use `--skip-effort-sweep` on every arm to
omit them. The load, drain, warm and original recall phases keep their
original settings. The last shutdown and full server log include the sweep.

Each pass sends the same 1,000 replacement queries serially, rotating
`search_effort` among 0.50, 0.55 and 0.60 by query ordinal and pass. Each
query sees every setting once, with 999 intervening requests. This balances
which setting encounters cold pages first across nearby queries. Cache
state still evolves across the three passes.

`effort.json` stores elapsed HTTP milliseconds, top-10 overlap and top-100
overlap in query order for each setting. Each request returns 100 hits,
so recall@10 uses the first ten results of that request. The comparator
recomputes recall, latency percentiles, serial throughput and the number
of queries gaining or losing hits at depth 100 relative to 0.50.
For each pair, `paired_effort` reports recall changes in percentage points
and relative changes in p95 latency and serial throughput. Each draw
recomputes both p95s and both throughput estimates on the same sampled
questions. Positive changes indicate higher recall, slower p95 or faster
throughput, respectively. The comparator reports 95% percentile intervals from 10,000 paired bootstrap draws of whole queries
(seed 104729). These intervals describe query sampling variability on
one recovered index. They do not measure run-to-run variability or adjust
for multiple comparisons. The driver also compares the ordered digest of each replacement top 100
from the default pass before restart with the corresponding explicit 0.50
result after restart. A change fails verification even if recall is equal.
The comparator flags receipts without this proof, including trials that
omit the sweep. The pre-restart default recall and the post-restart explicit 0.50 result
are separate measurements. Compare effort on the same index before
comparing storage configurations. These three arms leave the experimental
row-manifest split reuse disabled.

Keep the public default at 0.50. Evaluate a balanced-policy change against
the current 0.55 behavior at scale. Under the stock HBC policy, both efforts
round to a rerank multiplier of nine, but epsilon rises from 1.45 to 1.505
and the width can exceed the balanced anchor of 2,048 leaves. For example,
a tree with 15,625 estimated leaves and k=100 allows 2,048 versus 2,509
leaf visits. Actual traversal can stop earlier. Compare paired recall,
p95 and serial throughput, then check concurrent serving before changing
the policy. Preserve monotonic effort, explicit and implicit 0.50 parity,
and exhaustive coverage at 1.0.

New receipts declare `effort_sample_order=query_v1`. Earlier drivers
appended samples in execution order even though the restart digests were
already in query order. For these unmarked receipts the comparator first
verifies the original summary, then inverts the three-pass rotation before
computing paired statistics. Use the corrected comparison for win counts
and paired confidence intervals. Per-effort aggregate recall and latency
percentiles are unaffected. Keep the original receipt intact.

`replacement_drift_vs_shipping` separates cross-arm differences stable
through both restarts from within-arm restart changes. It also reports
query-level gains and losses against the common oracle at effort 0.50.
Equal counts at both cutoffs do not establish equal hit membership.
On the 1M + 250K asynchronous runs at `37e6297d2a`, 132 of 1,000
ordered top-100 lists differed between shipping and planned reads, with
zero changes across either restart. At depth 100 the planned arm gained
hits on 69 queries and lost hits on 54. This fails the storage equivalence
gate even though the net change was +21 hits out of 100,000.

### Isolate checkpoint timing from replay grouping

Run the focused fixture from `zig/` on each branch.

```sh
zig build install-checkpoint-layout-bench
ANTFLY_BENCH_CHECKPOINT_SCHEDULES=1 ANTFLY_BENCH_DB_POLICY=1 \
ANTFLY_BENCH_SYNTHETIC_DIMS=1536 ANTFLY_BENCH_SYNTHETIC_ROWS=2048 \
ANTFLY_BENCH_SCHEDULE_BATCH=32 zig-out/bin/checkpoint-layout-bench \
  --suite-filter 'segmented HBC compares checkpoint layouts'
```

This checks every vector's leaf assignment and the native ordered top
100 at the common base and four mutation boundaries. Each arm starts
and ends with a full checkpoint. At the three intermediate boundaries
it publishes full checkpoints, leaves the WAL searchable, publishes
deltas, or interleaves deltas with a full rewrite. Each schedule must
match the full reference, then reproduce its final order on reopen.
`ANTFLY_BENCH_SCHEDULE_BATCH` additionally varies just the suffix batch
size from 128 while keeping full checkpoints. Inspect the separate
`regroup` rows for placement and ranking changes. This diagnostic only
requires identical base and successful reproduction of its own final
ranking on reopen. Synthetic equality does not establish equality for
concurrent replay of the retained snapshot.

### Replay routing control

The ordinary schedule fixture uses direct append options. Add
`ANTFLY_BENCH_SCHEDULE_REPLAY=1` for the external dense replay settings
from the index manager. Each cut opens a streaming session inside a
source capture and finishes it before advancing the applied sequence.
This enables grouped routing and deferred leaf splits, which make the
number of vectors routed against the same tree significant.

```sh
ANTFLY_BENCH_CHECKPOINT_SCHEDULES=1 ANTFLY_BENCH_DB_POLICY=1 \
ANTFLY_BENCH_SCHEDULE_REPLAY=1 ANTFLY_BENCH_SCHEDULE_BATCH=256 \
ANTFLY_BENCH_SYNTHETIC_ROWS=4096 zig-out/bin/checkpoint-layout-bench \
  --suite-filter 'segmented HBC compares checkpoint layouts' > replay-cuts.log 2>&1
python3 ../scripts/bench/hbc_replay_cuts.py replay-cuts.log
```

With a multiple of 128 greater than 128, a matching journal cursor
collects synthetic records. Each record stands for 128 external vectors
(or the remaining partial group). The fixture replays its observed
callback boundaries through HBC. The `regroup` control uses the joined
cuts and the `records` arm preserves the source boundaries. Both use
the same ordered inserts, four suffix captures and full publications.
Require matching leaf assignments and ordered results for `records`
at every cut, including equality of live and reopened results. The
negative control is sensitive only when `regroup` differs. Inspect
`checkpoint_record_cuts` and `checkpoint_schedule` together.
This isolates routing from journal payload decoding, embedding
materialization and live background activity.

For a sustained diagnostic, compare `shipping`, `record_replay` and
`record_plan` in that order using `vdb_compare.py --policy record_plan`.
The latter two enable `ANTFLY_EXPERIMENT_DENSE_RECORD_BOUNDARIES=1`.
Dense replay limits each collection to one matching journal record
before deduplication. The existing outer session may still amortize
durability across windows. Fewer records per collection may increase
apply, publication and sync costs. This policy also limits opportunities
to coalesce repeated updates. Measure throughput, convergence and
checkpoint amplification before any default decision. The comparator
retains both comparisons against shipping and checks ordered results
against the record-preserving control. Only the last arm adds planned
checkpoint reads. A difference against shipping remains a review item
even when the two record-preserving arms match.

### Compare staged trials

Run the comparison on the benchmark host after all three trials finish.
Replace the device number with the guest data disk from that VM.

```sh
python vdb_compare.py --device 253:16 two-shipping two-candidate two-incremental > comparison.json
```

The report checks matched binaries, driver, manifest, oracle and batch sizes,
recomputes counts from the raw schedule and checks the server logs.
A completed trial with skipped requests remains visible with a serving
warning. Review warnings across all three arms, including shipping.
Percentages are relative to shipping. Negative latency changes and positive
throughput changes indicate improvement. The 5% checks apply to throughput
and to warm search and write p95. The separate `tail_window` shows latency,
errors and skips over the same final batch-aligned 250,000 rows used for
tail throughput. Its start is reconstructed from the reported row count
and rate. Reads are assigned by scheduled arrival, including calls that
finish after insertion ends. Short smoke trials omit this measurement.

Inspect any ordered-result change before drawing conclusions
about storage equivalence. An independently built preload can differ even
when each run preserves its own results.

Checkpoint bytes cover the full server log including preload and recovery,
normalized by replacement rows. Guest I/O and disk growth cover only load
and drain. Peak cgroup usage includes preload and filesystem cache.
These diagnostics cannot authorize a default change or replace the
separate cold, recovery and tenant-isolation qualification.

During loading, wait for at least 30 seconds of insertion work after
each diagnostic finishes before sampling again. Always sample the final
batch. A cold replacement probe can take longer than the interval.
Starting the timer before the probe caused the next probe to run after
one batch. Diagnostics remain in elapsed ingestion time up to the last
acknowledgement. Keep driver digests identical across comparison arms.

The offline `ingestion_windows` analysis groups insertion intervals with
a skip or error separately from intervals with all arrivals served.
Each interval includes its starting slot and excludes its end. A slow
response belongs to the interval where it was scheduled. The counters
cover all guest workload I/O on the selected device. Status calls between
the interval timestamp and the device sample introduce boundary skew.
Use these time-weighted rates to locate contention, without attributing
reads to a particular file or claiming the interruption caused the I/O.
Drain traffic is excluded. Missing counters leave the analysis unavailable.

The `publication_windows` report brackets changes in the replacement
index's consolidated frontier between consecutive progress samples. It
uses the same scheduled-slot convention as `ingestion_windows`. It
excludes arrivals outside the sampled span and separates the transition
from ingestion to drain. Missing frontier readings remain unknown and
regressions have a distinct group. Missing device samples suppress that
group's device totals. A checkpoint may have run without advancing the
frontier. Use this report to locate intervals for investigation and the
embedded worker timestamps for actual overlap. Guest counters include
all activity, with the same observation skew described above.

Distinguish two sequence gaps. The posting frontier reports durability
inside the vector index. A zero gap between its durable and searchable
positions can coexist with a large backlog in the primary replay queue.
The comparison therefore also tracks the peak gap from the source replay
target to the searchable position. Unknown positions stay unknown.
A concurrent progress sample requires two adjacent known searchable
positions, an advance, new acknowledged rows and a successful active
read during ingestion. Drain progress cannot satisfy this check.
`serving_windows_with_new_rank_one_witness` counts concurrent intervals
where a replacement probe returned a newer acknowledged row at rank one.
`uncertified_windows_with_new_rank_one_witness` counts the subset without
a searchable sequence. Neither certifies all mutations through that row.
`uncertified_projection_pending` counts samples across both phases with
a missing searchable sequence and an outstanding vector projection.
If this persists after applied reaches target, check the first posting WAL
capacity rejection. A rejected batch must leave both posting and exact
vector coverage unchanged. Compare their last committed sequences before
the rejection, after retry and on reopen. A later projection rebuild can
mask earlier divergence. The focused `antfly-checkpoint-layout-test` gate
injects this rejection and an ambiguous posting append. Record projection
rebuild time separately from consolidation when interpreting drain latency.

The indexing summary splits sampled dense and text rates, backlog and
flat periods across ingestion, the portion sampled within the last 250,000
rows and drain. Drain starts at the final ingestion sample. Missing counters
and resets break a flat period and exclude affected intervals from rates.
These rates omit the unsampled prefix and may differ from driver throughput.
The separate rank-one checks establish
whether new rows were searchable before consolidation.

The comparator checks final dense readiness and the full row count for
both indexes. Text replay must cover its own target as well as the dense
target. The final drain probe must identify the last inserted row at rank
one and find its lexical witness. A lower rank calls for review of ties
or routing even when the driver found the row in the top ten.

The report compares each of the 1,000 replacement top-100 rankings with
shipping before and after restart. Changes across separately built trees
require investigation even if average recall agrees. The report includes
only the number of changed queries. A change across restart within one
arm is a separate failure. Check the absolute 50 ms warm p95 threshold
at both one and eight callers alongside the relative regression checks.

### Serving while checkpoints run

`worker_windows` groups scheduled arrivals by the checkpoint worker's
lifetime in the guest, including pauses and unsuccessful builds. Each
system observation samples the same monotonic clock as the server.
Only intervals wholly inside a build or wholly outside all builds count
toward those groups. Overlapping workers count once. Intervals spanning
a worker boundary and arrivals without two bracketing observations are
reported separately. Incomplete worker logs cannot establish idle time.

Compare latency, errors and skipped slots alongside guest interval duration,
device operations and bytes per second. Device counters cover the entire
benchmark container. They cannot identify which worker issued an operation.
This sampled comparison can miss short builds and groups by scheduled
arrival, even when a request finishes in another phase.

For a separate view, `request_interval` groups successful timed requests
by the interval from dispatch to completion, excluding client queue delay.
It uses the last guest sample observed before dispatch and the first
sample observed after completion. Both bounds must fit inside the union
of uninterrupted worker activity to count as `building`. A boundary
inside those bounds means uncertain overlap (`transition`). Missing
bounds count as `unbracketed`. Legacy requests without dispatch timings
contribute only to scheduled arrivals. The lifecycle comparison flags
either arm lacking a fully bracketed search during checkpoint work.
For the incremental policy a worker alone cannot establish that any
leaves were consolidated. The comparator also requires a completed
search bracketed inside one successful worker whose published checkpoint
reported a positive `repacked_leaves` count. The join requires a unique
start, completion and publication with the same generation, sequence,
kind and attempt. Two adjacent workers cannot jointly satisfy this gate.
A full rewrite without a repack count remains general worker evidence.

Within each worker group, `request_interval.frontier` reports dispatch-to-
completion latency by observed replacement state. Both the guest clock and
dense observations must bracket the entire request. If successive observation
pairs change classification during the request, it counts as a transition.
These are searches on the active table under replacement load. Use the
Zig fixture to measure searches of the fragmented index itself.

`building.published_repack` reports request latency excluding dispatch
delay and device counters from complete observation intervals inside
individual repacking workers. Device traffic includes other activity.
`whole_worker_ns` sums entire builds completed within the sampled period,
including any overlapping work. Leaf visits count repeated repacks.
Partial workers can contribute bracketed requests and I/O, but stay out
of the whole-worker totals. The worker can also perform other checkpoint
tasks. The focused Zig fixture measures consolidation and fragmentation
directly.

Within each worker group, `frontier` subdivides scheduled searches on the
serving table by the replacement's observed state. `searchable_ahead`
requires the earlier searchable sequence to exceed even the later
consolidated sequence. When both sequences match and remain unchanged,
`stable_consolidated` requires equal layouts, zero row debt and verified
scans at both observations. Unverified scans count as `scan_unverified`.
Older receipts without either scan field can establish `stable_layout_only`.
The final candidate gate with `--require-vector-audit` requires positive
scan evidence before and after restart. Stable layouts with debt count as
`checkpointed_with_debt`.
Changed layouts count as `layout_transition` even at the same source
sequence. Missing layout telemetry counts as `checkpoint_only`. Other
sequence changes are transitions. Missing or regressing cuts and arrivals outside the dense
observation brackets remain unknown. These counts assume monotone
frontiers during the same-process trial. They measure interference on
the active table. The next probe measures the replacement directly.

### Replacement search after catch-up

`warm_after` queries the unchanged serving table. To measure the replacement
itself, the driver repeats the first 32 queries after the exhaustive-oracle
comparison, once to warm the index and four times for timing at one caller.
Each ordered top 100 must match its original digest. The 128 timed requests
count toward validation I/O. Compare only runs with the same protocol.

The comparator requires searchable and consolidated sequences to equal
the same positive replay target before and after timing in both arms.
Missing measurements or incomplete coverage block acceptance. The
replacement p95 must be below 50 ms and less than 1.05 times the control.
Coverage establishes a checkpoint boundary. Use the Zig lifecycle fixture
to check residual leaf fragmentation, overlap with actual worker execution
and post-drain latency. A checkpoint alone cannot prove zero row debt.

After restart and the effort sweep, `reopened_warm` repeats this gate
independently using the recovered default-effort digests. The restart
receipt records posting coverage after the first recovered witness and
elapsed seconds from container start around the repeat. These samples
bound the time when consolidation was observed. Passing after restart
cannot erase missing coverage or a regression before restart.

### Restart observations

The driver sets `ANTFLY_DB_OPEN_PROFILE=1` identically in each container.
After the measured shutdown, `restart_observations.database_opens`
retains numeric stage timings from the last invocation. `logged_s` uses
Docker timestamps relative to that invocation's start. It records when
the DB-open message was logged. It cannot establish when a document was
readable. Independent opens can overlap. An empty list means no complete
profile was observed. The driver checksum changes with this instrumentation.


`document_s` still starts before container startup. The separate
`restart_observations.client_ready_s` includes container launch, port
verification and HTTP client initialization. It does not establish
listener availability. Document and index probe counters distinguish
transport errors, 404, 503, pending responses and success. Their elapsed
times include HTTP calls and exclude the retry sleeps. Use these to
separate slow responses from repeated failures. A successful index
probe also checks the lexical index.

### Synthetic witness scheduling regression

Run `python scripts/bench/vdb_witness_smoke.py --binary /path/to/antfly --output /new/output`
with a Linux binary for the local Docker architecture, NumPy, HTTPX
and the driver image available. The synchronous control detects a
replacement vector probe on the write thread. The independent arm holds
the first probe response until a later batch commits and a subsequent
sampling opportunity records the busy lane. It requires 4,096 acknowledged
inserts, rank-one visibility, uninterrupted scheduled reads, two clean
shutdowns and successful document and ranking recovery. The fixture
removes its stopped disposable containers and leaves the receipts.
This uses synthetic vectors and an accelerated sampling cadence. Exclude
these runs from performance comparisons.

For an abrupt process restart, add `--crash`. After the ordinary smoke
checks, the independent fixture reopens its disposable volume, appends
another 128 rows at `sync_level=write` and requests SIGKILL as soon as
the client confirms commit. It checks exit status 137 and excludes OOM
kills. It reopens the same volume, waits for primary visibility and both
index frontiers, and requires the final inserted ID to rank first in both
text and vector search. The audit compares all 4,224 documents and every
float32 embedding with the deterministic inputs. Require a successful exit
and `complete` in `crash.json`. The interval to Docker's kill return includes
command overhead. The test exercises process death with a live OS cache.
It cannot establish power-loss durability or which checkpoint phase was
active when the process stopped.

For a completed run in each mode, add `--delay-pair`. Both arms delay
the first replacement vector response by two seconds after the server
answers. A synchronous probe must block the writer for that interval.
The independent probe must overlap at least one subsequent batch
acknowledgement. The driver records the count of batches, elapsed load
and catch-up times, serving order and recovered identities in
`delay-pair.json`. This isolates driver scheduling on the same binary.
The injected delay is outside the server and cannot predict large-scale
throughput.

### Deferring scan directories during broad WAL checkpoints

For a single checkpoint writer, `retired_delta_scans` reports how many
delta bytes were obsolete scan payload at the next full rewrite. It uses
complete chains between two observed full publications, checks retained
bytes and generation continuity, and excludes the partial seed chain and
open tail. A missing share means no complete chain qualified.

On the 1M + 250K asynchronous runs at `37e6297d2a`, 3.81 of 7.21 GB
(52.85%) across two shipping chains and 5.37 of 10.22 GB (52.54%) across
three planned-read chains were obsolete by rewrite time. These directories
may have served queries before being superseded. Measure actual writes,
search cost and recovery with deferral before claiming any savings.

The opt-in `logical_wal` arm sets `ANTFLY_EXPERIMENT_LOGICAL_WAL_DELTAS=1`.
The ordinary WAL delta persists node, membership, posting state, centroid
and quantization changes. It omits the redundant scan directories when the
existing broad-rewrite predicate holds, the checkpoint is WAL-triggered
and no required projection or native row manifest depends on the build.
Newer mutations shadow obsolete directory entries. Search can resolve
logical values until idle acceleration or a full checkpoint rebuilds the
directories. Disabling the switch restores ordinary publication. It does
not immediately accelerate previously published logical deltas.

Run the sustained comparison with `--policy logical_wal` against shipping.
To attribute a change, require evidence from the same worker attempt,
including a broad WAL prefix, successful handoff and a matching publication.
The control must have written scan rows, and the treatment must explicitly
report deferral and zero rows. Check checkpoint bytes and guest device
traffic through validation. A matching consolidated sequence establishes
WAL coverage. It cannot prove that every optional scan has been rebuilt.

For fast iteration, use the full-rewrite fixture below on an isolated
Linux volume with `ANTFLY_BENCH_DENSE_IO_DEVICE` set to the capped device.
Use 4,096 rows, 1,536 dimensions and a 3,584-row prefix. Set
`ANTFLY_BENCH_DB_POLICY=1`, `ANTFLY_BENCH_FLATTEN_CHAIN=1`,
`ANTFLY_BENCH_COLD_FLATTEN=1` and `ANTFLY_BENCH_COLD_SUFFIX=1`.
Run both processes with the same flags except for
`ANTFLY_BENCH_LOGICAL_DELTAS=1` in the candidate. This forces the
representation on a small prefix below the production WAL threshold.
Compare with `python3 hbc_lifecycle.py control.log --logical-suffix candidate.log`.
Add `ANTFLY_BENCH_EVICT_SUFFIX=1` to both arms to evict immutable files
before post-publication search, followed by four warm rounds. Add
`ANTFLY_BENCH_REOPEN_SUFFIX=1` to reopen both the full reference and
the delta chain after the third delta, then append again. Keep the two
restart schedules separate. A fresh split after restart may differ from
one in an uninterrupted process. Each schedule requires identical ordered
IDs at every boundary and after the final reopen.

Local Debug measurements used four CPUs, 8 GiB and 300 read IOPS. Both
arms enabled CHECKPOINT_PAGE_PLAN, DELTA_SCAN_EDGES, RESERVE_SCAN_EDGES,
PAIR_SCAN_EDGES, DELTA_MEMBER_HINT and INHERIT_DELTA_SCANS under
`ANTFLY_EXPERIMENT_`. Each pair ran twice in reversed order.
The device counters cover the four checkpoint windows and the following
eight-query waves separately. They exclude fixture setup, eviction,
ingestion and reopening.

| Measurement | With scan directories | Logical deltas |
| --- | ---: | ---: |
| Segment bytes including final rewrite, uninterrupted | 19,768,672 | 8,068,465 |
| Device write bytes during those checkpoints | 19,808,256 | 8,110,080 |
| Search reads over four waves after eviction, uninterrupted | 349 | 322 |
| Search reads in the first wave after pre-rewrite reopen | 324 | 442 |
| First wave after pre-rewrite reopen | 1.14–1.16 s | 1.49–1.51 s |
| Warm p95 at that same boundary | 29.6–29.8 ms | 29.8–30.5 ms |
| Checkpoint reads across all four windows with reopen | 171 | 211 |

The write saving survives consolidation. The reopen penalty warrants a
separate cold-read experiment. The small fixture cannot establish the
sustained throughput or the timing of background acceleration at scale.

To isolate the cold restart penalty, repeat the reopened logical trial
with `ANTFLY_BENCH_PRIME_SUFFIX=base` and then `deltas`. Reverse that order
for the second pair. Compare with
`python3 hbc_lifecycle.py unprimed.log --prime-suffix base.log deltas.log`.
The standalone Linux fixture requests read-ahead in chunks of at most
1 MiB after eviction, inside the timer for the third wave. The 32 MiB
limit applies to the total size of the files selected for read-ahead.

| Third wave after reopen | Device reads | Device bytes | Eight queries | Warm p95 |
| --- | ---: | ---: | ---: | ---: |
| Unprimed | 442 | 6,066,176 | 1.49–1.51 s | 29.8–30.5 ms |
| Base only | 323–325 | 6,684,672 | 1.11–1.12 s | 31.8–33.6 ms |
| Three deltas only | 130 | 6,787,072 | 0.49–0.50 s | 30.6–32.1 ms |

The delta hints covered 2,762,843 bytes in four calls. Both repetitions
preserved every ordered result. The warm rounds issued zero device
reads. The 71% reduction in cold requests cost 12% more bytes. The two
repetitions cannot establish the warm latency budget. Whole-file hints
remain a diagnostic for small segments. A large or sparsely accessed
segment needs a separate range selection test.

For a narrower diagnostic, repeat with `ANTFLY_BENCH_PRIME_SUFFIX` set
to `codes`, `ranges` and `demand` in separate processes. Run
`python3 hbc_lifecycle.py unprimed.log --range-suffix codes.log ranges.log`
and `python3 hbc_lifecycle.py unprimed.log --demand-suffix ranges.log demand.log`.
The first pair ran twice in reverse orders. The two demand trials ran
afterward. All three consult the pinned directory, skip WAL shadows and
accelerated leaves, and restrict hints to deltas. The planner inspects
at most 1,024 changed IDs and hints at most 4 MiB. It does not select
the specific leaves a particular query will score.

| Plan | Hinted bytes | Calls | Cold reads | Eight queries |
| --- | ---: | ---: | ---: | ---: |
| Quantization dependencies | 1,617,920 | 41 | 271 | 0.91–0.96 s |
| Node and quantization dependencies | 1,978,368 | 3 | 145 | 0.49–0.50 s |
| Same plan on the first delta lookup | 1,978,368 | 3 | 149 | 0.49 s |

All six trials read the same 6,066,176 device bytes as the unprimed
wave. Each preserved ordered results, with zero device reads on the
warm repeats. In both demand trials a node lookup triggered planning
before quantization scoring. Waiting until a missing scan row during
scoring was too late in two earlier tests. The three spans were already
resident and the wave still issued 442 reads. The demand trigger runs
only in the standalone test. The 43 changed IDs on this fixture do not
establish a safe read-ahead policy for sparse searches on larger shards.

A discarded per-leaf read-ahead experiment issued hints for the logical
patch dependencies of each missing scan row. The first post-restart
wave still needed 442 device reads. The first two waves rose from
78 and 86 reads to 137 and 184. Some immutable inputs were already
available through application caches, and prefetching them added I/O.

A separate four-delta screen tested NODE_PATCH_BUDGET with the same six
switches and no restart between deltas. Two runs in each arm matched
on ordered results. Direct node emission cut cumulative node lookup from
46–47 ms to about 5 ms, but increased quantized lookup from 84–85 ms
to 289–292 ms. Total checkpoint reads rose from 96–97 to 120. Total
checkpoint time rose from 0.97–0.99 s to 1.12 s. A faster individual
lookup does not justify enabling the combined policy.

### Measuring restart and the first search together

The eviction point matters. Use the same 3,968-row prefix and three
32-row deltas as the checkpoint planner comparison. Keep
`ANTFLY_BENCH_FLATTEN_HASH=1` and the five `checkpoint_stages` switches
enabled. Compare ordinary scan directories, logical deltas
(`ANTFLY_BENCH_LOGICAL_DELTAS=1`) and logical deltas with
`ANTFLY_EXPERIMENT_REOPEN_NODE_PLAN=1`. The small fixture forces
deferral below the production WAL threshold. Set
`ANTFLY_BENCH_COLD_RESTART_SUFFIX=1` in all three arms. At 4,064 rows
this evicts the four immutable posting files before close and leaves
the pages read during reopen available to the first eight searches.
Only those files are deliberately cold. The restart window includes
close, reopen, activation and checking acceleration debt. The fixture
runs in one process and does not measure HTTP service readiness.

Compare the scan control against each logical arm using
`python3 hbc_lifecycle.py scan.log --logical-suffix candidate.log`.
Check `cold_restart.through_first_wave` for combined cost. The reader
rejects mixed eviction schedules and different final segment hashes.

| Local Linux Debug, 300 read IOPS | Admission reads | Close through first wave, reads | Close through first wave, ms | Segment bytes over four checkpoints |
| --- | ---: | ---: | ---: | ---: |
| Scan directories | 3 | 260 | 1,069–1,076 | 13,956,803 |
| Logical deltas | 119 | 195–196 | 787–799 | 7,076,846 |
| Logical deltas with node planning | 17 | 93 | 434–445 | 7,076,846 |

Two runs per arm used 4,096 synthetic vectors of 1,536 dimensions. The
first two arms ran in opposite orders. Both node trials ran afterward.
Every arm matched on ordered hits, recall counts and the final file
digest. Both logical arms read 5,709,824 bytes through the first wave.
Warm repeats issued zero device reads. The optional Linux planner
inspects at most 1,024 changed IDs on open, skips current scan rows and
recovered node overrides, and hints up to 8 MiB of aligned node
dependencies. Existing resolution still enforces checksums and deletion
precedence. Background checkpoint staging does not issue these hints.

A separate eviction **after** reopening showed that a second cold miss
is still costly. On the same logical fixture without node planning,
the third wave took 351 reads. The test-only `inputs` mode hinted each
selected value when requested and took 256 reads. The broader `demand`
mode took 151 reads. Each arm ran twice and transferred 5,709,824
bytes per wave. Leave the cold restart switch off for this comparison
and use `python3 hbc_lifecycle.py off.log --input-suffix demand.log inputs.log`.
The two candidates use `ANTFLY_BENCH_PRIME_SUFFIX=demand` and
`ANTFLY_BENCH_PRIME_SUFFIX=inputs`. Neither search hint is enabled in
production.

For sustained runs use `--policy logical_stages` with shipping,
checkpoint_stages and logical_stages. Require deferral on a published
broad WAL delta and fewer bytes written through validation. Add
logical_reopen as the fourth directory with `--policy logical_reopen`.
It adds only the reopen planner. Compare its first recovered query time
and newly started cgroup device counters with logical_stages. The sample
follows the lexical and dense witness checks and precedes further probes.
It includes concurrent startup activity. The comparator flags missing
plan activity, no read or latency savings, and read byte growth of 5% or
more. Record the 1M + 250K comparison before advancing any settings.

### Isolating a full rewrite after three deltas

Run from `zig/` with the experimental switches initially unset.

```sh
zig build install-checkpoint-layout-bench
export ANTFLY_BENCH_FLATTEN_CHAIN=1 ANTFLY_BENCH_SYNTHETIC_ROWS=4096
export ANTFLY_BENCH_SYNTHETIC_DIMS=128 ANTFLY_CHECKPOINT_PREFIX=3840
./zig-out/bin/checkpoint-layout-bench --suite-filter "segmented HBC compares checkpoint layouts"
```

The final 64-row batch forces a full rewrite after three delta publications.
Compare ordered searches against a full publication at each boundary and
after reopen. The small warm fixture exercises correctness. For device
measurements set `ANTFLY_BENCH_COLD_FLATTEN=1` on Linux with the benchmark
device configured. Eviction covers the base and all three deltas.
Read `checkpoint_flatten` alongside device counters and publication time.

| Policy | Experiment switch after ANTFLY_EXPERIMENT_ | Expected evidence |
| --- | --- | --- |
| shipping | none | Full rewrite |
| flatten_nodes | FLATTEN_NODES | Reconstructed node hits, at most 32 MiB retained per worker |
| flatten_defer | DEFER_CHECKPOINT_PATCHES | Deferred nonroot quantized patches |
| flatten_scans | DEFER_CHECKPOINT_PATCHES and FLATTEN_SCAN_PLAN | Deferred patches and nonzero scan hints on the same publication |
| flatten_window | DEFER_CHECKPOINT_PATCHES and FLATTEN_SCAN_WINDOW | Deferred patches and completed positional reads on the same publication |

Compare `flatten_window` separately against shipping and flatten_defer.
It uses up to 1 MiB of private scratch per worker and combines at most 129
adjacent base entries. Each consumed entry still passes checksum validation
before patch replay. A warm run can bypass the buffer entirely. The counters
measure logical calls and decoded entries. Use the guest device counters to
determine whether those calls reduce actual I/O.

Set each listed switch to 1. Node retention stops under resource pressure.
The Linux scan planner follows deferred patch dependencies in windows of
up to 256 nodes and 8 MiB. It skips warm spans and yields to read pressure.
The verification and reconstruction paths still own all reads.
Hint bytes measure advice issued, not physical I/O saved. Compare
`--policy flatten_scans` against both shipping and flatten_defer on
independent copies. Require lower physical reads per row through validation
and in the guest, plus ordered-result agreement. A run without actual hints
does not establish a planner benefit.

For the isolated Linux comparison run the following from the repository
root, substituting the device and cgroup number for the Docker volume.

```sh
(cd zig && zig build install-checkpoint-layout-bench -Dtarget=aarch64-linux-musl -Dstrip=true)
scripts/bench/run_hbc_flatten.sh zig/zig-out/bin/checkpoint-layout-bench /dev/vda 254:0 cold-results
```

This uses 384 dimensions by default. Set `ANTFLY_BENCH_SYNTHETIC_DIMS` to
128 for the small-entry bypass control or 1536 for wider entries. Each
of two opposite-order rounds uses a new volume per policy and evicts
all four sealed segments before the final rewrite. Reprocess the logs
with `python3 scripts/bench/hbc_flatten.py cold-results`. Exit 2 means
a variant issued no requests. Exit 0 means the comparison was exercised.
Inspect `beats_controls` separately for device reads, build time and total
time including publication. These two repeats screen candidates only.

### Borrowed topology inputs during full checkpoints

On the 1M plus 250K `checkpoint_plan` trial at `37e6297d2a`, the final
full rewrite staged 1,489,877,084 bytes in 2,122.55 s. Scan construction
took 1,383.19 s, topology including centroids 613.95 s, vector directory
106.32 s, overlay discovery 19.07 s and final sync 0.025 s. These are
wall times under contention. The trial exercised delta planning and
does not establish the benefit of planning full rewrites.

Set `ANTFLY_BENCH_REFAULT_TOPOLOGY=1` on the isolated Linux runner above.
The control plans base and patch dependencies. The treatment also plans
the winning mapped node, range and posting-state values borrowed from
immutable deltas. Both keep the same scan and vector-directory plans.
The retained pair follows normal overlay discovery and cache advice.
The evicted pair drops all four input mappings again before topology.
Each pair runs in both orders. Require positive `borrowed_ranges`,
identical full segment hashes and ordered results, and inspect topology
and whole-checkpoint physical reads, bytes and wall time separately.
Range counts alone cannot establish a device improvement. This switch
only affects the Zig test binary.

Local Docker screening results with 4 vCPUs, 8 GiB, 300 read IOPS,
4,096 synthetic vectors and 1,536 dimensions follow. Each cell gives
the two runs in round order. Times include publication.

| Cache and policy | Topology reads | Total reads | Read bytes per run | Wall ms |
|---|---:|---:|---:|---:|
| Normal control | 42, 42 | 92, 91 | 1,478,656 | 145.5, 107.6 |
| Normal with borrowed ranges | 42, 42 | 92, 91 | 1,478,656 | 311.2, 109.1 |
| Forced eviction control | 54, 54 | 110, 109 | 1,646,592 | 357.8, 369.7 |
| Forced eviction with borrowed ranges | 52, 52 | 107, 107 | 1,646,592 | 187.6, 197.5 |

All four treatments planned 11 additional ranges. All eight runs emitted
identical 5,305,622-byte checkpoints and ordered results for eight queries
across five boundaries. All scored 635/800 recall hits. Normal topology
reads were unchanged. Forced eviction saved two topology reads at equal
bytes. The short runs are sensitive to device throttling bursts and cannot
establish a sustained latency gain. Keep this experiment test-only.

### Private reads of unchanged quantized rows

Use the isolated Linux runner above with `ANTFLY_BENCH_SYNTHETIC_DIMS=1536`
and `ANTFLY_BENCH_PRIVATE_PREFIX=4092` or `3968`. Both arms keep deferred
patches and the topology, scan input and directory plans active. The prefix
sets the initial row count before four equal batches ending at 4,096 rows.
The last batch forces a full rewrite. The treatment groups adjacent unchanged
directory entries in at most 1 MiB per private read. A root, changed node,
changed quantization record or physical gap stops lookahead. Each consumed
entry still passes independent verification. Batching is test-only.

The harness runs scalar then batched, followed by the opposite order. It
checks the segment SHA-256, ordered results at five boundaries, recall,
WAL size, number of deferred patches and total private entries. A hit
means an entry came from an earlier private read. Exit 2 with
`private_hits` in the inactive list means that batching had no opportunity.

Local Docker, 4 vCPUs, 8 GiB, 300 read IOPS, two rounds per prefix.
These are whole-rewrite device counters from the initial screening build
`4369629403a0cf0cdb2de763e31e641fe986b8b8f35bc71ac5cba2403c9e4b2d`.

| Inserts | Policy | Private calls | Device reads | Read bytes | Wall ms |
|---:|---|---:|---:|---:|---:|
| 4 | Scalar | 41 | 69 | 5,206,016 | 94–119 |
| 4 | Batched | 6 | 34 | 5,062,656 | 42–43 |
| 128 | Scalar | 2 | 84 | 2,326,528 | 110–145 |
| 128 | Batched, inactive | 2 | 84 | 2,326,528 | 162–270 |

At four inserts, five batches served 40 entries and one entry stayed
scalar. At 128 inserts both remaining private entries were isolated.
All runs emitted 5,305,622 bytes and matched 635 of 800 exhaustive hits.
Paired rankings matched within each prefix. This forced rewrite leaves
write amplification unchanged. The short runs can fit within device
throttling bursts. Use physical read counts alongside wall time.

The instrumented build
`4621b189a8f28d123f871c23776a72db9a203098330e42d6c3a753bd329faa1d`
repeated the four-insert comparison in both orders. Both controls again
issued 69 reads and both treatments issued 34. Wall times overlapped
(50–116 ms scalar and 48–108 ms batched).

For sustained trials, inspect `checkpoint_work.stages_ms` for the
inclusive `staging.scans` interval. Instrumented binaries break it down
into node resolution (`scan_node`), projection loading (`scan_projection`),
logical quantization lookup including patch replay (`scan_logical`),
private descriptor reads (`scan_private`) and the remainder (`scan_other`).
The remainder includes encoding, checksum work, staging writes and pacing.
These are elapsed times. The scalar private call count appears under
`checkpoint_work.work.staging.scan_scalar_reads`. Historical receipts
retain the inclusive interval only. Check that private reads account for
material time before considering this change for sustained ingestion.

### Delta membership discovery

Compare `--policy delta_members` to shipping on fresh copies of the same
snapshot. This enables `ANTFLY_EXPERIMENT_DELTA_MEMBER_HINT=1` at directory
open. The reader remembers whether a verified singleton directory can
supply member IDs and projections. Ambiguous legacy layouts still check
the entry. Shadowed rows cannot supply a hint. This only affects discovery
of optional maintenance work. Search still verifies the accessed row.

Require positive `member_hints` on published deltas, matching ordered
results and lower guest reads per row through validation as well as during
the trial. Include reader staging and reopen costs in the comparison.
A hint counts an avoided metadata lookup, not necessarily a device read.

### Reproducing discovery after eviction

Run from the repository root with the Linux fixture above. Use distinct
output directories for the original writer and paired placement.

```sh
export ANTFLY_BENCH_MEMBER_DISCOVERY=1 ANTFLY_BENCH_STREAM_BINARY=1
fixture="$PWD/zig/zig-out/bin/checkpoint-layout-bench"
bash scripts/bench/run_hbc_lifecycle.sh "$fixture" /dev/vda 254:0 discovery
ANTFLY_BENCH_DISCOVERY_PAIRED=1 bash scripts/bench/run_hbc_lifecycle.sh "$fixture" /dev/vda 254:0 discovery-paired
```

The Linux Debug fixture used binary
`fd7c957294930e9569db83f5057db945572daa81d93d807ea498fe0feb1cef0c`
on four CPUs with 8 GiB and 300 read IOPS. Each geometry ran twice per
policy in control, hint, hint, control order. It staged 512 four-bit
singleton directories at 1,536 dimensions, evicted the synced file,
then checked every fifth directory. This approximates the fraction of
unchanged leaves during broad writes. It measures the metadata operation
alone and excludes mutation capture, search and publication.

| Placement | Geometry | Stage reads | Stage ms | Discovery reads without / with hint |
| --- | --- | ---: | ---: | ---: |
| Discard | Uniform | 1,024 | 3,405–3,414 | 206 / 0 |
| Discard | Mixed | 520 | 1,711–1,714 | 206 / 0 |
| Paired | Uniform | 1 | 1.10–1.38 | 206 / 0 |
| Paired | Mixed | 1 | 1.13–1.31 | 206 / 0 |

Paired placement includes reservation of a 2 MiB page budget and added
128 bytes of padding for uniform and 1,600 for mixed directories. After
eviction, all 103 decisions matched. Discovery took 603–699 ms without
the hint and 8–24 microseconds with it. The test requires at least one
device read for the uncached control and checks the count of decisions
using the hint. The guest may evict retained pages under concurrent load.

For a sustained comparison use `--policy paired_members` with receipts
for `shipping`, `delta_scan_edges`, `delta_reserved`, `delta_paired` and
`paired_members`. The last step adds only the membership hint. Require
matching ordered results, measured padding and retained scan edges on
both paired arms, and fewer physical reads than both shipping and
`delta_paired` through validation. Check write bytes and the lifecycle
gates independently. This comparison keeps native row blocks disabled.

### Measuring completed checkpoint handoff

For each matched publication, compare `completed_wait_ns` with
`first_attempt_delay_ns` on the same generation and attempt. The first
interval runs from the original build completion to receipt preparation.
The second ends when a publisher first observes the finished build under
the build mutex. It includes any earlier scheduling, catalog and lock
delays. `first_attempt_sweep=1` identifies the opportunistic publication
sweep. Other paths can claim the build first, including replay itself.

The linked kernel and server have separate resource managers. The kernel
forwards completion to the server worker, which still needs the normal
owner, backup, apply and WAL checks. Check for a reduction in the time
to first attempt separately from any deferrals after the attempt.
Capture overlap and staged rebase may overlap these intervals. Do not
sum them or attribute an entire gap to an absent wakeup. Older binaries
omit both first-attempt fields.

### Diagnosing slow writes independently of checkpoint timing

For a separate diagnostic, restore the same verified seed on a fresh volume.
Keep the matched read cap and the same background search schedule.

```sh
python vdb_scale.py --arm checkpoint_plan --dataset inputs --binary ./antfly \
  --output trace-plan --snapshot seed --rows 1250000 --prefix-oracle oracle.json \
  --read-iops-device /dev/vdb --async-witness --trace-inserts 16384
```

The prefix must contain whole batches and at most 32,768 inserts. The
driver enables server write tracing and stops after that prefix, before
convergence or restart. The normal comparison and control archive reject
these diagnostic receipts. Keep the server log for detailed investigation.

`slowest_write_trace` in `summary.json` reports consecutive server phase
gaps for the slowest acknowledged batch. A timed-out HTTP request can
still commit. Its separate `unconfirmed_write_trace` may span more than
the client interval. Neither missing markers nor time between markers
establish the cause of a stall. Check the corresponding admission and
storage events and compare with the concurrent search and witness windows.
Correlation assumes one shard, disjoint document keys and no retries.

`probe_write_trace` contrasts the acknowledged batch with the longest
single vector-probe overlap and the slowest batch outside all such probes.
A null arm means no matching request. For each phase gap the overlap
bounds allow the entire unobserved client time to fall before or after
the server trace. They assume equal clock rates and require the server
events to fit inside the request. The maxima for different gaps may occur
at different alignments. Do not sum them. `apply_wait_readers` counts
reader operations and last-reader activities correlated by lock and
server time with the batch's apply wait. They may describe the same
reader. The counts establish overlap, not exclusive responsibility.

### Serving a supplied-vector prefix during append-only replay

Compare `shipping` with `append_snapshot` using the same server,
`--async-witness`, the 1M seed and 250K additional documents. Use
`vdb_compare.py --policy append_snapshot --require-matched` with the
shipping and experimental directories in that order. This arm sets
`ANTFLY_EXPERIMENT_APPEND_SNAPSHOT=1`. It leaves the ordinary equal-cut
policy unchanged. The option is off by default.

A plain IDs-only dense read can retain a searchable ANN prefix while
new supplied-vector documents await replay. The write path records a
contiguous sequence window under apply admission. It checks the new
identity count, overwrite flags and artifact counts. Updates, deletes,
artifact-only batches, sequence gaps and catalog changes break continuity.
Reopen starts without proof. Capture requires a matching current primary
cut, all-visible identities and an authoritative float32 generation at
or between the ANN and primary cuts. Existing catalog and generation pins
remain held. Requests with filters, stored fields, TTL or authority
requirements cannot use the relaxed cut. This gives no additional
read-your-writes guarantee for pending vectors.

The first completed lagging snapshot per index emits the lag and a
monotonic completion timestamp. Require a positive lag inside the measured
ingestion window, no such event in shipping and actual probe/write overlap
in both runs. Compare writes completing inside probes, request p95/p99,
skipped arrivals, time through searchable catch-up, ordered results and
recovery. Overlap alone does not prove a wait. Use the separate trace
prefix to locate the wait when needed.

From `zig/` run the focused regression with

```sh
zig build install-checkpoint-layout-bench
zig-out/bin/checkpoint-layout-bench --suite-filter 'append snapshot'
```

The test holds dense replay behind primary, pauses a pinned reader before
scoring, acknowledges another insert, and checks the new primary row and a
second search before releasing the first reader. The pending vector must
stay out of both rankings. The test also checks fallback on an update,
a later append behind the update, deletion and a vector-only mutation.

### Driver delays and sampled progress

Use `--async-witness` on **every** arm of a sustained ingestion comparison.
The original synchronous mode remains available for reproducing prior runs.
In one shipping control, just one replacement-vector request occupied
180 seconds of a 227.62-second gap between progress samples. Its lexical
check took another 3.14 seconds. Attributing that interval to a write would
overstate write latency.

The independent mode allows a single replacement check in flight. A busy
lane records a missed diagnostic opportunity without queueing requests.
The serving schedule, skip accounting, readiness checks and write
acknowledgement contract stay the same. The driver records the selected
witness at dispatch and joins its result to that sample after timing ends.
Use the actual `witness_s` intervals for overlap. Completion can be later
than the originating sample. `witness_join_s` includes final receipt assembly.
Device totals through validation include outstanding work. A failed probe
still fails review. Compare `independent_operations_s` separately because
it overlaps ingestion, and preserve the measured wall-clock throughput.
The comparator rejects mixing witness modes.

The driver records monotonic start and end offsets for synchronous status,
system and witness calls. The comparator splits time through the last
acknowledgement into batch requests, timed diagnostics and other driver
work. Final post-acknowledgement probes are excluded. Reported throughput
still includes all driver time. Older receipts identify only time inside
and outside batch requests.

After a transport failure on a replacement batch, the driver stops
scheduling reads and attempts one device sample with a three-second
timeout. The partial report groups reads by scheduled arrival before,
during and after that request. The I/O delta starts at the last ordinary
device sample and can include probes and other work outside the request.
The terminal observation contains no new indexing frontier. A missing
sample leaves that interval unmeasured. An unconfirmed write contributes
neither acknowledged rows nor a claim about whether the server committed it.

For repeated indexed counts with a backlog, `longest_flat_lower_bound_s`
measures the separation between the first request's end and the last
request's start for a contiguous series of timed samples. Missing timing
breaks the series. This bounds the separation of equal observations and
cannot establish a stopped worker. `flat_intervals_with_frontier_progress`
counts intervals where the dense searchable or text applied sequence
advanced despite a flat count.

### Inspecting an incomplete drain

Once the driver has stopped and saved the final logs, run
`python3 scripts/bench/vdb_compare.py --diagnostic --device 253:16 two-shipping`
with the trial's guest device. This checks the completed write and read
schedules and reconciles progress and checkpoint summaries. It separates
ingestion from drain and measures device traffic through the last sample.
A missing catch-up time or searchable sequence remains unknown. A diagnostic
cannot qualify a configuration or replace the restart and recall checks.

### Replacement witness overlap

When request intervals are available,
`source_progress.driver_timing.vector_probe_writes` intersects each
acknowledged batch interval with the vector probes through the final
acknowledgement. Report the overlap in seconds, batches with any
overlap, batches acknowledged during a probe and batches entirely
inside a single probe. A batch spanning several probes contributes
once to the count and only the intersecting seconds to the duration.
Synchronous overlap invalidates the timeline. A positive count of
complete batches during asynchronous probes demonstrates concurrent
progress. Zero can also occur when probes are short. Keep the full
wall time in the throughput denominator in both modes.

For timed receipts with observation intervals,
`source_progress.driver_timing.scheduled_reads` separates serving arrivals
scheduled inside a replacement vector probe from other ingestion arrivals.
Membership uses the half-open interval from probe start to finish and
includes skipped slots. The final acknowledgement ends ingestion.
Out-of-order finishes do not affect grouping. The benchmark charges all
diagnostic time to ingestion and retains every slot in the main gates.

In the earlier 1M plus 250K campaign, shipping skipped 240 of 2,329 slots
during probes and 5 of 3,846 outside. The row repack trial skipped 8,136
of 13,116 during probes and 371 of 12,896 outside. These are associations.
The replacement probe and active reader may stall on the same resource.
A separate controlled experiment must distinguish shared pressure from
contention induced by the probe. Neither rate includes post-ingestion
drain arrivals.

### Isolate file cache eviction in the standalone Zig fixture

Build `install-checkpoint-layout-bench` in ReleaseFast for Linux. Run in
a disposable directory on the capped device with the cgroup device
number in `device` and the absolute binary path in `bench`. Start with
no experimental flags. Use the same binary twice.

```sh
export ANTFLY_BENCH_DENSE_IO_DEVICE="$device"
export ANTFLY_BENCH_EVICT_SERVING_POSTINGS=1 ANTFLY_BENCH_DB_POLICY=1
export ANTFLY_BENCH_SYNTHETIC_ROWS=5120 ANTFLY_CHECKPOINT_PREFIX=4096
export ANTFLY_BENCH_SYNTHETIC_DIMS=768
filter="segmented HBC compares checkpoint layouts"
"$bench" --suite-filter "$filter"
ANTFLY_EXPERIMENT_HOT_POSTING_MIB=64 "$bench" --suite-filter "$filter"
```

This diagnostic stops after publishing the 4,096-row four-bit base.
Each phase runs eight serial top-100 queries against the same generation.
The first two passes expose and promote eligible leaves. The fixture
times a warm pass, syncs and evicts the fixture's own posting files,
verifies eviction, then measures the first and second passes after
eviction. Each query checks ordered IDs against its pre-publication
reference. Compare `order` across processes too. The control requires
physical reads after eviction. The protected run requires actual reuse.
Device counts include directory metadata. Exact vectors are in memory.
This isolates a cold serving set without replay or competing scan traffic.

#### Refill verified leaves after eviction

Repeat the eviction fixture with 17,408 rows and a 16,384-row prefix.
Compare `ANTFLY_EXPERIMENT_REFILL_EVICTED_POSTINGS=0` with the default of 1.
Repeat the pair with `ANTFLY_BENCH_EVICT_FLAT=1` on both arms. Compare
order within each pair. Changing traversal can change neighbors.

On Linux a verified checksum can outlive the cached file pages. The
experiment checks residency on demand. Flat traversal can batch adjacent
selected entries through the ordered reader. Tree traversal and follow-up
probes advise a bounded extent until scoring releases the leaf. Both
paths retain the normal integrity checks. The feature defaults off.

| Traversal | Branch | Device reads, control → refill | Eight serial queries after eviction, ms | Warm pass, ms |
|---|---|---:|---:|---:|
| Tree | main | 2,264 → 270 | 7,425 → 814 | 38.2 → 38.9 |
| Tree | v0.3.x | 2,264 → 270 | 7,505 → 822 | 39.0 → 38.4 |
| Flat | main | 2,401 → 144 | 7,788 → 426 | 37.4 → 38.2 |
| Flat | v0.3.x | 2,401 → 145 | 7,906 → 276 | 37.9 → 39.2 |

The 300-IOPS fixture preserved every ordered top 100. Tree traversal
read 9,273,344 bytes either way. Flat traversal increased from 9,834,496
to 9,945,088 bytes. With a 4 MiB hot cache on main, flat refill increased
bytes from 8,003,584 to 9,097,216 while reducing reads from 1,954 to 339.
Partial residency breaks up adjacent spans. These single passes isolate
eviction. They cannot establish the steady p95 gate or identify the
cause of eviction in an ingestion trial.

#### Partial residency under eviction

With 17,408 synthetic vectors and a 16,384-row prefix, the main fixture
produced the following eight-query totals on Linux arm64 with four CPUs,
8 GiB and a 300 read-IOPS cap. The ReleaseFast fixture SHA-256 was
`f853911055606e56d64bb4a299837e96468d2e62f0849e2010cc825eaff099d7`.
Vary only `ANTFLY_EXPERIMENT_HOT_POSTING_MIB` in the command above.

| Budget | Warm ms | Reused leaf scans after eviction / 712 | Device reads | Post-eviction ms |
|---|---:|---:|---:|---:|
| Off | 39.5 | 0 | 2,264 | 7,414 |
| 1 MiB | 41.0 | 55 | 2,264 | 7,384 |
| 4 MiB | 40.6 | 321 | 1,976 | 6,484 |
| 8 MiB | 40.7 | 595 | 1,038 | 3,395 |
| 16 MiB | 39.8 | 712 | 95 | 209 |

Every run matched order digest `b018595747b9f0ad`. The release branch
repeated the off, 1 and 16 MiB cases with identical reuse and read counts.
The initial 1 MiB policy had reused nine scans after eviction and took
58.4 ms warm on main. When an evicted image has never been reused, the
updated cache skips the next 31 replacement opportunities. It can still
fill available space immediately. At 1 MiB the warm copy cost fell, but
even 55 reused scans saved no device reads because the file pages could
still be touched by other scans. These single-pass totals do not establish
steady p95 or an appropriate production budget. The feature remains opt-in.

### Isolate a replacement scan on the 1M snapshot

Run these diagnostics in separate slots on the same guest. Each command
restores a fresh copy. Keep the original snapshot and benchmark receipts.
Use the same binary in all three arms.

```sh
for arm in shipping rotation timed_rotation; do
    python3 scripts/bench/vdb_scale.py --dataset "$dataset" --binary "$binary" \
        --output "$root/scan-$arm" --arm "$arm" --snapshot "$snapshot" \
        --rows 1000000 --scan-interference --read-iops-device "$disk"
done
```

No rows are inserted. After verifying the serving order against the seed,
the driver runs three 32-slot waves at two scheduled queries per second
with eight outstanding requests allowed. The middle wave adds one top-10
replacement query a quarter second after the first scheduled slot. Both
sides finish before the next wave. The driver verifies the replacement
order again afterward. This first replacement query uses the first frozen
test vector. It does not require the replacement to be cold. Restoring
the snapshot and background maintenance can affect cache residency.

Check `scan_waves` in each summary. Compare the two flanking waves to the
middle one, retaining skips, errors, completed counts, whole-wave device
I/O and actual request overlap. A wave with fewer than 20 successes has
no latency distribution. Zero overlap cannot establish a contention
benefit. Inspect `hbc_scan_bandwidth_queue_ns`, leaf lookup and scoring
time, rerank time and `hbc_timed_scan_yields`. These timings may overlap.
The last field counts voluntary early FIFO rejoins. It cannot establish
which other request received the permit.

For each arm, `paired_all` subtracts the mean of the same query's
before and after times from its time in the middle wave. It reports
scheduled latency, driver dispatch delay and individual server stage
times in milliseconds. `paired_scheduled` restricts the same calculation
to slots due while the competing request was outstanding. Its positions
include skipped slots. Only positions with three completed searches
contribute differences. Compare matched counts with positions and
inspect every wave's errors and skips. Fewer than 20 complete triples
give no p95. Stage times are nested, so do not add them. A slow
middle wave may also leave the final control cold.

The rotation control checks for waiters every 16 leaves. The candidate
also sets `ANTFLY_EXPERIMENT_TIMED_SCAN_ROTATION=1`. A pinned scan with a
waiter can rejoin the FIFO after one millisecond at a leaf boundary. A
single slow leaf can still exceed that time. Neither policy changes the
requested bytes, leaf order, generation or scoring. For an injected test
run `zig build antfly-checkpoint-layout-test` from `zig/`. With two
milliseconds of synthetic delay per leaf the existing control queued the
reader for 16 flat leaves or 17 progressive tree leaves. Tree admission
acquires the initial permit inside the first leaf. The historical
control counted only subsequent boundaries. In local Debug tests across both branches,
the reader waited 43.7–46.5 ms with ordinary rotation versus 2.2–3.1 ms
with timed handoff after one leaf. This tests the admission mechanism
independently of physical disk behavior.

Progressive tree scans now count that first leaf toward the same 16-leaf
limit. A separate regression queues a competing reader behind a 16-byte
grant. At the next timed handoff the selected work grows to 72 bytes on
a 64-byte budget. The original code made three reservations including
the initial one. It reacquired 16 bytes before requesting the larger
grant. The new path releases capacity, resolves the next cost against
the pinned generation and makes a single 64-byte reservation. The test
requires the competitor to run first and checks the member IDs after
handoff. This is an admission test. It does not predict device latency
or qualify either rotation setting for use by default.

On Linux, the timed variant also checks the queue between ordered
posting reads, before scoring begins. Each read covers at most one
contiguous span. A waiting search can take the next turn after the
current span has been checked and the one-millisecond slice has expired.
The reader releases directory claims, the buffer, the worker and the
I/O permit before rejoining bandwidth admission. The selection bitmap
and pinned generation survive the handoff. Time in that queue is
charged to scan admission and excluded from posting lookup time.

The focused test queues a second reader before two disjoint extents.
With timed rotation disabled the first reader reaches the second read
before handing off. With it enabled the waiter receives the permit
before the second read. The directory test also forces a yield after
every extent and checks verified slots, skipped holes, bytes and calls
against an uninterrupted scan. Neither test establishes a latency gain
on the retained workload. Binaries through `1ccb16bd9a` rotate during
scoring only, so their timings exclude the ordered-read handoff.

The snapshot regression also exercises an HBC tree built entirely
in the WAL before its first immutable checkpoint. Its scan reserves
the whole estimated cost up front. A queued second reader must get
a turn after the delayed first leaf. The first retains its pinned
generation and reacquires the original charge. A change of storage
authority between admission and transaction creation invalidates the
attempt before it can traverse a different view.

For a separate ingestion diagnostic, add `--profile-scans` to each
1M plus 250K arm and use `vdb_compare.py --policy timed_rotation`.
Only selected numeric scan counters are retained. The comparison rejects
mixed profiling settings and flags diagnostic runs for review. Use
ordinary unprofiled traffic to qualify any performance claim.

Compare the three restored trials offline with
`vdb_compare.py --scan-interference --device MAJOR:MINOR shipping rotation timed_rotation`
using the actual guest device number and trial directories. The report
checks ordered serving and probe digests across policies, recomputes
arrival counts and includes only completed requests in latency summaries.
Inspect skips and errors even when latency improves. A wave with zero
overlapping completions or no timed probe yield cannot demonstrate that
handoff improved serving. These diagnostics never qualify a configuration.

For an isolated exact-vector cache diagnostic, run the same scan interference
commands with `exact_control` followed by `exact_cached`. Both enable vector
read profiling. Only the second enables the exact cache. Compare with
`vdb_compare.py --scan-interference --device "$device" "$control" "$cached"`.
The `exact_payloads` report restricts each wave to positions completed in all
six waves. Require complete coverage, matching per-query vector block counts
and nonzero control mapped work. A negative difference means fewer mapped
requests or bytes. Physical reads must be compared separately using the
guest device counters. Neither a cache hit nor an avoided mapping establishes
a saved disk read. These three short waves cannot qualify sustained ingestion.

For a separate Linux refill diagnostic, compare `shipping no_refill` or
`timed_rotation timed_no_refill` in that order. Only the second arm sets
`ANTFLY_EXPERIMENT_REFILL_EVICTED_POSTINGS=0`. Neither enables hot copies.
Use the original `refill` and `timed_refill` arms only with older binaries
that default to refill disabled.
Compare physical reads and bytes at the same scheduled slots, including
requests that finish after the competing probe.

Before running the protected arm, run the cache regressions from `zig`.

```sh
zig build lib-vectorindex-test -Dtest-filter="hot posting"
```

The protected cache shares one process budget across immutable row
snapshots and classic directories. Only idle copies participate in
replacement. Each attempt scans up to eight oldest idle entries. It can also check
the newest idle copy if it would avoid evicting a reused leaf. It can
evict at most eight entries in total.
Entries hit since the last sweep get a second chance. If those eight
cannot fund the entire reservation, all stay resident. The tests exercise
an oversized request, simultaneous borrowers and admissions, mixed
allocation sizes and generation retirement. They establish cache
behavior under controlled pressure. They cannot establish that serving
latency improves on the capped device. Use a matched server binary for
the latter comparison and keep the budget opt-in until that run.

For a Linux device comparison, build the same standalone fixture on both
revisions. For the admission comparison, copy the candidate's
`lib/vectorindex/posting_pressure.zig` into a disposable checkout of
`e93ffcec9a`. Run from each Zig directory with an appropriate Linux target.

```sh
zig build install-posting-pressure -Dtarget=aarch64-linux-musl -Doptimize=ReleaseFast -Dstrip=true
```

From the candidate Zig directory, point `control` at the other executable.

```sh
bash ../scripts/bench/run_posting_pressure.sh "$control" zig-out/bin/posting-pressure /dev/vda 254:0 "$new_output"
```

The optional sixth argument reuses a previous output directory's control
logs. Keep the same device and runtime settings. The runner checks the
control binary hash, device cap, expected cases and ordered proof. The
fixture uses one process per treatment to isolate eviction cooldowns. It
warms 12 leaves of 76 rows each, introduces an optional competitor, drops
the synced file's page cache and verifies eviction with mincore before
each of three searches. Each query scores the same 912 rows with four-bit
extended codes at 1,536 dimensions. The `admission=1` proof covers posting
ID resolution, both filtered and unfiltered scan charges, ordered row
IDs and float scores against an uncached reference. This starts with
preselected posting IDs and excludes centroid routing, eligibility,
exact reranking and document retrieval.

The opt-in cache can retain IDs and both scan charges with the leaf slots.
It copies at most 1 MiB of source index, rechecks the directory checksum
and reserves at most one sixteenth of the configured budget per table
without displacing other data. Identical mappings share the table until
the last owner releases it. On Linux, unknown or partial page residency
skips the copy. Residency is a point-in-time hint and can change during
the copy.

On Linux with 4 CPUs, 8 GiB, 300 read IOPS and a 1 MiB budget, both
repeats gave these first-search device reads after eviction. Each pair
lists the extended control at `e93ffcec9a` followed by the candidate.

| Treatment | Random mapping | Normal read-ahead |
|---|---:|---:|
| Cache disabled | 210 → 210 | 3 → 3 |
| All 12 leaves retained | 1 → 0 | 3 → 0 |
| One competing leaf | 21 → 21 | 3 → 3 |
| Oversized request | 1 → 0 | 3 → 0 |

The competing case still fetched 86,016 bytes with random mapping and
1,974,272 bytes with normal read-ahead. A separate cold one-leaf probe
over 1,024 entries exposed a cost of copying a cold admission table.
Reads rose from 5 to 16 before the residency check. With that check,
all eight probes across cache settings read 20,480 bytes in 5 reads
and charged 48 scan bytes. These are fixture results only.

#### Reusing postings across checkpoint publication

Build the same updated fixture against `e2b1538fd5` and the candidate,
then run from the candidate Zig directory.

```sh
ANTFLY_BENCH_POSTING_SUCCESSOR=1 bash ../scripts/bench/run_posting_pressure.sh \
  "$control" zig-out/bin/posting-pressure /dev/vda 254:0 "$new_output"
```

A fresh reader pins the same immutable mapping and inherits 12 serving
copies. Its own payload verification state starts empty. After eviction
the fixture selects adjacent ranges before acquiring scoring leases.
On the same capped Linux device the old planner touched the mapped
projection offsets even though every selected posting was resident.
Random advice cost one read of 4,096 bytes and normal advice cost three
reads totaling 1,974,272 bytes. Both repeats of three evictions per
advice mode gave zero reads with the fix and identical ordered proofs.
The uncached comparisons still issued 210 and three reads respectively.
This measures selection and scoring only. It excludes checkpoint
construction and the initial reader open. Separate Zig tests evict the
inherited payload and require ordinary verified reads to resume.

#### Historical pre-resolved leaf comparison

The earlier fixture at `e93ffcec9a` compared against `629ca4f1ea` without
repeating ID resolution or scan charging. Its proof is incompatible with
the admission runner. Use the earlier runner, build step and fixture
from `e93ffcec9a` for both historical binaries.

On local Linux with 4 CPUs, 8 GiB, 300 read IOPS and a 1 MiB cache budget,
the first search after eviction gave these read counts in both trials.
The original control logs were reused for the final candidate.

| Treatment | Random mapping, original | Random mapping, candidate | Normal read-ahead, original | Normal read-ahead, candidate |
|---|---:|---:|---:|---:|
| Cache disabled | 210 | 210 | 3 | 3 |
| All 12 leaves retained | 1 | 0 | 3 | 0 |
| One competing leaf | 241 | 21 | 3 | 3 |
| Oversized request | 161 | 0 | 3 | 0 |

One competing leaf left 11 resident entries on both binaries. With
random access, restoring the missing entry required 86,016 bytes on
the candidate versus 987,136 on the control. Normal Linux read-ahead
fetched the entire small file in this case on both binaries. The
oversized request left four entries on the original and all 12 on the
candidate. The device can burst above the configured rate over short
intervals. Do not extrapolate these timings to sustained searches.

To isolate posting residency, use the same commands with just
`shipping protected` or `timed_rotation timed_protected` as the two arms.
Pass both trial directories in that order to the scan comparator. Each
pair changes only `ANTFLY_EXPERIMENT_HOT_POSTING_MIB=256`. Compare device
traffic, skipped slots and latency alongside cgroup memory before and
after each wave and peak memory since startup. The peak includes startup
and prior waves. Compare anonymous and file-backed byte gauges with
the wave's major faults and file refaults. Event counters cover the
whole cgroup and cannot attribute eviction to a particular file.
A serving wave needs observed reuse to demonstrate
benefit from the cache. `hbc_native_directory_reuses` counts only ready
directory views borrowed before storage admission. Promotion, mapped
fallback and incremental row images do not count. The control must show
zero reuses. Empty waves provide no evidence.

Restoring a snapshot can trigger acceleration checkpoints even without
client writes. Each wave records the guest monotonic interval spanning its
device samples. `checkpoint.worker_ns` measures the union of logged worker
lifetimes inside that interval, including pauses and unsuccessful work.
This measures concurrent activity, not its share of device traffic. Missing
clocks or incomplete logs leave overlap unknown. Check `overlap_minus_before`
and `after_minus_before` on the same matched positions before interpreting
the mean relative to both flanks. A slow final wave can reverse its sign.

For a cross-policy comparison, use `common_slots.all` for the entire
wave and `common_slots.shipping_exposure` for slots scheduled during
the shipping probe. Each includes only query positions completed in
all three waves of all three policies. Check `positions`, `matched`
and `complete` before interpreting latency. A faster probe can finish
before later control queries arrive. Keep those positions in the
comparison. Each arm reports the excess over its own flanking controls.
The per-arm `paired_scheduled` statistic describes that arm's actual
exposure and can include different queries.

#### Fragmented search and consolidation acceptance

At main PR revision `3d965ffa91`, the reader finds the newest leaf owner
once for both directory and row access. State changes, membership changes
and tombstones still shadow older entries. The query retains the entire
chain until it releases the snapshot.

The local Linux ReleaseFast fixture used 4 CPUs, 8 GiB, a 300 read IOPS
cap, 4,096 initial vectors and nine windows of 2,048 inserts each. Each
load ran in both arm orders. The candidate used packed row updates,
adaptive idle repacking, inherited scans, edge retention, cached nodes
and the compact reranker. The optional row lookup remained off.
The exact distance loader used memory. Physical counts below come from
the guest block device and exclude an external vector store.

| Measurement | Current PR defaults | Incremental candidate |
|---|---:|---:|
| Peak fragmented leaves / chunks | 0 / 0 | 228 / 990 |
| Final window p95 during ingestion, ms | 3.14–3.51 | 1.30–1.36 |
| Final window warm p95 before drain, ms | 1.70–1.83 | 1.08–1.20 |
| Worker overlap p95, continuous traffic, ms | 1.54–1.63 | 1.05–1.09 |
| Worker overlap p95, intermittent traffic, ms | 1.57–1.58 | 2.26–2.31 |
| Final window warm p95 after drain, ms | 1.34–1.69 | 0.92–1.00 |
| Active consolidation across windows, s | 3.69–3.82 | 0.21–0.27 |
| Additional eligibility waits, s | 0 | 4.50–4.55 |
| Apply and drain including waits, rows/s | 2,754–2,905 | 3,376–3,442 |
| Guest read operations | 3,289–3,290 | 270 |
| Guest write operations | 104–112 | 103–116 |
| Guest bytes written | 26,910,720 | 27,090,944 |
| Guest write bytes per WAL byte | 2.666 | 2.300 |

All four traces matched the prior ordered results, including restart.
Recall was 549/800 for each arm. All 36 drained windows and both paired
warm checks per run passed the strict less-than-5% regression gate.
The prior candidate also passed, so this comparison cannot attribute
the overall gain to the owner lookup alone. WAL denominators differ.
The candidate wrote 0.67% more bytes for the same inserts.

During intermittent traffic, matching by window, query and position
still gave first-cycle p95 of 2.49–2.56 ms versus 1.62–1.66 ms for
defaults. Neither arm recorded a major fault in those paired probes.
Keep the candidate experimental. The steady-state gate alone cannot
establish safe concurrent serving.

Set `ANTFLY_BENCH_FOREGROUND_QUERY=1` to bracket direct HBC searches
with database foreground sessions in both arms, including the pinned
ingestion reader. Record worker pacing separately from eligibility waits.
The first matched cycle starts at query zero after worker admission.
Earlier overlapping samples still count in the pooled distribution.
Admission pauses precede worker execution. Subsequent pauses count
toward worker elapsed time. Both are already charged to wall time. The comparison rejects mismatched
request profiles and incomplete pacing counters.

#### Reproducing the foreground lifecycle gate

Build the focused Linux binary for the guest architecture. On a Docker
host with an arm64 guest, for example, run the following from the repo
root. Use the data device and matching major and minor numbers for Docker
volumes. The example uses the local guest's virtio disk.

```sh
(cd zig && zig build install-checkpoint-layout-bench -Dtarget=aarch64-linux-musl -Doptimize=ReleaseFast -Dstrip=true)
scripts/bench/run_hbc_lifecycle.sh "$PWD/zig/zig-out/bin/checkpoint-layout-bench" /dev/vda 254:0 lifecycle-results
```

The runner requires cgroup v2 and a new output directory. It writes a
binary digest, environment profile, four logs and a JSON report. Each
run uses a fresh anonymous volume. The first digit of each log name
selects continuous (1) or intermittent (0) traffic during eligibility
waits. The second selects rows first (1) or defaults first (0).
The release comparison uses `--require-foreground` with both orders
and both loads. Either arm missing measurable worker yields invalidates
the comparison. Check the exit status even when the report exists.

The report's `costs` array shows the worst per-window p95 change while
inserting, before consolidation and after consolidation. The steady
maximum includes the paired live and reopened searches and any intermediate
window pairs in diagnostic runs. Worker p95
uses two views of the same run. The pool includes all searches that
overlapped an admitted build, including cooperative pauses. The paired
view uses only corresponding query positions from the first aligned
cycle in each window. The two distributions can differ substantially
when one worker finishes sooner.

On `50eb39ff48` with foreground sessions enabled, all four orders and
loads failed the throughput gate after charging eligibility waits.
The incremental arm processed 1,511–1,595 rows/s versus 2,197–2,250
for defaults. Its eligibility waits totaled 9.09–9.62 seconds. One of
36 steady windows also failed. At 16,384 rows, intermittent traffic
with defaults first gave 1.531 ms versus 1.424 ms (+7.5%). The sample
responsible for the candidate p95 spent 0.953 ms in scoring, recorded
no major faults and used 1.533 ms of thread CPU. Keep this regression
in the control record.

#### Adaptive consolidation under foreground traffic

Revision `9f7dddf6c2` charges elapsed time from queueing to publication
when estimating the cost of the next optional checkpoint. It subtracts
only the worker's measured voluntary pauses. Previously each pause was
charged once when the worker yielded, then multiplied by four or eight
in the next idle decision. Actual disk and handoff delays still count.
The post-publication quiet period, four-commit requirement, chain and
size limits, replay checks and forced checkpoints remain in force.

The main-branch Linux ReleaseFast binary had SHA-256
`16e91709249809315049a77da965b82a532daefdc6374201c338363d4ac95a9d`.
Two matrices each ran both arm orders with continuous and intermittent
readers. The guest limits and in-memory exact loader match the preceding
22,528-vector fixture. Reopening measures HBC only. The table shows
ranges across all eight runs. Ingestion, fragmented and drained search
use the last window. Worker overlap uses all windows.

| Measurement | PR defaults | Incremental candidate |
|---|---:|---:|
| Peak fragmented leaves / chunks | 0 / 0 | 228 / 990 |
| Ingestion search p95, ms | 3.11–4.43 | 1.26–1.41 |
| Warm search p95 before consolidation, ms | 1.64–1.76 | 1.04–1.17 |
| Worker overlap search p95, ms | 1.51–1.56 | 0.99–1.08 |
| Warm search p95 after consolidation, ms | 1.23–1.57 | 0.90–1.09 |
| Paired reopened p95, ms | 1.26–1.33 | 0.95–1.03 |
| HBC reopen time, ms | 1.07–1.26 | 1.43–1.71 |
| Apply rows/s | 6,490–6,847 | 27,869–29,229 |
| Apply and drain including waits, rows/s | 2,209–2,247 | 2,587–2,667 |
| Active consolidation across nine windows, s | 5.50–5.53 | 1.78–1.92 |
| Additional eligibility waits, s | 0 | 4.50–4.57 |
| Guest reads | 3,289–3,290 | 270 |
| Guest read bytes | 16,441,344 | 3,325,952 |
| Guest writes | 106–120 | 111–116 |
| Guest write bytes per insert | 1,460.00 | 1,469.78 |
| Guest write bytes per WAL byte | 2.666 | 2.300 |

Both matrices passed. Every ordered trace matched the control from
`50eb39ff48`. Each layout recovered 549 of 800 exhaustive neighbors.
All 72 drained windows and all live and reopened comparisons passed.
The worst paired steady p95 increase was 2.6%. The pooled worker p95
fell by 30.3–36.2% and throughput including waits rose by 15.6–19.7%.
The incremental arm still took longer to drain when including eligibility
waits. Faster application more than offset that difference. It wrote
0.67% more device bytes per insert and took longer to reopen.

An interrupted repeat lost its fourth log when the runner's header
changed during execution. The table includes only complete matrices.
One retained window from the interrupted set recorded a pre-drain p95
of 3.217 ms versus 1.529 ms with no guest device reads in either arm.
The cause is unresolved. Subsequent fixtures record the individual
`published_tail` probe with scoring, reranking, CPU, faults and context
switches alongside `steady_tail`. These are separate from the measured
binary above. Keep incremental rows opt-in until the seeded ingestion
test validates serving and convergence at scale.

### Restored scan diagnostic on main at `1f42bc4a02`

One trial per policy used a fresh copy of the same 1M snapshot. The
machine had four CPUs, 8 GiB and a 300 read-IOPS cap. Each wave scheduled
32 reads. Entries show completed-query p95 in milliseconds and skipped
arrivals. All completed searches matched the serving order, all replacement
probes agreed, and all three servers shut down cleanly.

| Policy | Before | Competing scan | After | Replacement probe, s |
|---|---:|---:|---:|---:|
| PR defaults | 8.7 / 0 | 3,594 / 1 | 16,808 / 9 | 6.27 |
| Rotation | 9.4 / 0 | 1,933 / 0 | 8.7 / 0 | 10.23 |
| Timed rotation | 9.3 / 0 | 42,836 / 9 | unavailable / 19 | 3.58 |

Only 13 requests completed in the final timed-rotation wave. Only ten
positions completed in every wave of every policy. The default and
rotation trials each logged a checkpoint worker. The timed trial logged
none. These receipts predate the guest-clock wave brackets and the
ordered-read handoff. They cannot isolate scheduling from background I/O.

For completed requests over 100 ms during the competing scan, the
default arm spent 18.67 of 18.77 summed request seconds queued for scan
bandwidth. Timed rotation yielded seven times and spent 2.76 of 316.80
summed request seconds in that queue and 271.91 seconds scoring leaves.
The whole container issued 15,389 reads during that wave. Timings sum
over overlapping requests. The apparent improvement in queue time came
with worse serving latency and coverage. Neither rotation policy qualifies here.

### Fragmented search and consolidation repeat on main at `1e04fc83f4`

The Linux ReleaseFast checkpoint fixture had SHA-256
`b37a17a41cead09c8777b39558fb9e7f348ff32e61396253694153a4778ab2b5`.
The seven-window diagnostic used 18,432 rows, a 4,096-row prefix and
`ANTFLY_BENCH_SYNTHETIC_QUERY_OFFSET=22528` to preserve the query set.
Window seven recorded 0.875–1.016 ms fragmented p95 against 1.478–1.621 ms
for defaults. The earlier spike did not repeat. Both arms missed full
rewrite coverage, so the diagnostic correctly failed qualification.
The report lists missing coverage separately from throughput and steady
latency failures in `costs[].failed_checks`.

The nine-window repeat used the same binary and query set, 22,528 rows,
both execution orders and both reader loads with `--require-foreground`.
Both arms performed a full rewrite in window nine in all four comparisons.
All ordered results matched and both arms recovered 549/800 exhaustive
neighbors. The candidate's smallest steady p95 improvement was 23.3%.
Search values below use the final window except for the pooled worker
phase. Totals include all nine windows. Exact vectors reside in memory.

| Measurement | PR defaults | Incremental rows |
|---|---:|---:|
| Ingestion search p95, ms | 3.29–4.52 | 1.15–1.30 |
| Fragmented search p95, ms | 1.57–1.70 | 0.97–1.12 |
| Worker overlap search p95, ms | 1.46–1.55 | 0.95–0.96 |
| Drained search p95, ms | 1.23–2.05 | 0.86–0.93 |
| Peak fragmented leaves / chunks | 0 / 0 | 228 / 990 |
| Active consolidation, s | 5.50–5.51 | 1.83–1.91 |
| Eligibility waits, s | 0 | 4.50–4.54 |
| Apply and drain rows/s including waits | 2,211–2,251 | 2,612–2,645 |
| Guest reads / bytes | 3,290 / 16,441,344 | 270 / 3,325,952 |
| Guest writes | 110–120 | 101–116 |
| Device write bytes per insert | 1,460.00 | 1,469.78 |
| Device write bytes per WAL byte | 2.666 | 2.300 |
| HBC reopen time, ms | 1.08–1.21 | 1.43–2.64 |

Charging eligibility waits, the candidate spent longer consolidating
but indexed 17.5–19.1% more rows per second overall. Its larger WAL
denominator makes the write ratio look favorable even though device
bytes per row increased by 0.67%. This repeat predates the nonblocking
completion sweep and does not measure that change or the server path.

### Live fragmentation verification on main at `1ccb16bd9a`

The same nine-window Linux fixture used checkpoint binary SHA-256
`d602321c5a3ea8c14453263ee07fe5ba145a10f8595a675df7b03511d2e072a3`.
The new incremental counters matched an independent traversal of visible
row debt at all 72 publication and 72 drain boundaries. The candidate
peaked at 228 fragmented leaves and 990 chunks. No row debt remained
at any drain boundary. Both arms performed a full rewrite at window nine.

All four comparisons passed with identical ordered results and 549/800
exhaustive neighbors recovered by both arms. The smallest steady p95
improvement was 21.4%. Ranges below use the final window for ingestion,
fragmented and drained searches, and all windows for worker overlap,
throughput and device counters.

| Measurement | PR defaults | Incremental rows |
|---|---:|---:|
| Ingestion search p95, ms | 3.14–3.98 | 1.29–1.56 |
| Fragmented search p95, ms | 1.57–1.75 | 0.96–1.34 |
| Worker overlap search p95, ms | 1.53–1.68 | 1.01–1.06 |
| Drained search p95, ms | 1.31–1.52 | 0.92–0.98 |
| Active consolidation, s | 5.49–5.56 | 1.77–1.95 |
| Eligibility waits, s | 0 | 4.50–4.57 |
| Apply and drain rows/s including waits | 2,224–2,250 | 2,560–2,660 |
| Guest reads / bytes | 3,290 / 16,441,344 | 270 / 3,325,952 |
| Guest writes | 106–118 | 103–116 |
| Device write bytes per insert | 1,460.00 | 1,469.78 |
| Device write bytes per WAL byte | 2.666 | 2.300 |
| HBC reopen time, ms | 1.07–1.21 | 1.47–2.37 |

Throughput including waits improved 13.8–19.6% despite a longer total
drain interval. The local fixture uses in-memory exact vectors. These
figures do not establish sustained server performance at one million rows.

### Lifecycle comparison on main at `f44f7a843d`

The Linux ReleaseFast fixture SHA-256 was
`e4ef476ecbbeaf7966d745c67e652739157b6f2b19514215a53bed26205afe3b`.
Run `scripts/bench/run_hbc_lifecycle.sh` with that fixture, the guest block
device, its major:minor pair and a new output directory. Refill and hot
copies stayed off. The four runs crossed both arm orders with both load
modes at four CPUs, 8 GiB, no swap and 300 read IOPS. The 64-dimensional
synthetic fixture appended nine batches of 2,048 to a 4,096-vector base.

| Search p95 in ms | PR defaults | Incremental rows |
|---|---:|---:|
| Ingestion | 3.16–4.75 | 1.37–1.41 |
| Published before consolidation | 1.69–1.73 | 1.11–1.22 |
| Overlapping background work | 1.54–1.70 | 1.03–1.05 |
| After consolidation | 1.29–1.39 | 0.93–1.00 |

Worker overlap pools all nine windows per run. The other rows use
window nine. Every ordered comparison matched. Both arms recovered
549/800 exhaustive neighbors. The smallest steady p95 improvement
across the window, live-pair and interleaved checks was 22.1%.
Peak fragmentation was 228 leaves and 990 chunks. All drains cleared
the debt. Guest reads fell from 3,289–3,290 to 270. Device write bytes
per WAL byte fell from 2.666 to 2.300 while device write bytes per
insert rose 0.67%. Active consolidation fell from 5.50–5.53 s to
1.84–1.89 s, but eligibility waits raised total drain time to 6.34–6.44 s.
Including waits, indexing throughput rose from 2,204–2,236 to
2,587–2,637 rows/s. Reopen took 1.51–1.65 ms versus 1.16–1.42 ms.
The next gate uses the 1M snapshot and 250K inserts with disk-backed
exact vectors. These synthetic results alone do not qualify defaults.

### Lifecycle check at main `60622005de`

The four foreground comparisons with the preceding fixture and workload
passed on Linux ReleaseFast binary SHA-256
`86efea45832830dbe183fdbb9253b64673a7c70b07bedcc9b145d5209a8c8bda`.
All ordered results matched and both arms recovered 549/800 neighbors.
The smallest steady p95 reduction across all checks was 20.4%. As
above, worker overlap pools nine windows and the other search rows
report the final window. Totals cover all nine windows.

| Measurement | PR defaults | Incremental rows |
|---|---:|---:|
| Ingestion search p95, ms | 3.08–3.29 | 1.31–1.37 |
| Published before consolidation p95, ms | 1.72–1.81 | 1.09–1.20 |
| Background worker overlap p95, ms | 1.50–1.58 | 1.04–1.07 |
| After consolidation p95, ms | 1.31–1.92 | 0.96–1.01 |
| Peak fragmented leaves / chunks | 0 / 0 | 228 / 990 |
| Active consolidation, s | 5.51–5.58 | 1.73–1.85 |
| Drain including eligibility waits, s | 5.51–5.58 | 6.24–6.40 |
| Apply and drain rows/s | 2,212–2,229 | 2,614–2,674 |
| Guest reads | 3,289–3,290 | 270 |
| Guest writes | 106–120 | 109–116 |
| Device write bytes per insert | 1,460.00 | 1,469.78 |
| Device write bytes per WAL byte | 2.666 | 2.300 |
| HBC reopen, ms | 1.18–1.29 | 1.51–1.82 |

Paired throughput improved 18.1–20.9% including all waits. The incremental
arm wrote 0.67% more per insert. Its larger WAL denominator lowered the
write ratio. The separate classic delta reservation and test-only pressure
cap stayed off. The in-memory exact vectors exclude storage contention
from fetching exact payloads on the server.

### Foreground lifecycle retest with grouped-read planner support

The same four Linux ReleaseFast comparisons on binary SHA-256
`b9cc355d7a63e4e8e2f51e469434b65da14e7062fb749386f5392051042194bc`
**failed the steady-state gate**. The separate direct node and grouped
patch experiments were off in this comparison. All ordered results
matched and both arms recovered 549/800 exhaustive neighbors. The search
rows use the last window except for pooled worker overlap.

| Measurement | PR defaults | Incremental rows |
|---|---:|---:|
| Ingestion search p95, ms | 3.26–3.39 | 1.40–1.65 |
| Published before consolidation p95, ms | 1.78–1.96 | 1.21–1.31 |
| Background worker overlap p95, ms | 1.58–1.61 | 1.07–1.09 |
| After consolidation p95, ms | 1.47–1.67 | 1.00–1.08 |
| Peak fragmented leaves / chunks | 0 / 0 | 228 / 990 |
| Active consolidation, s | 5.52–5.62 | 1.83–2.07 |
| Drain including eligibility waits, s | 5.52–5.62 | 6.36–6.57 |
| Apply and drain rows/s | 2,206–2,246 | 2,487–2,615 |
| Guest reads | 3,289–3,290 | 269–270 |
| Guest writes | 106–116 | 101–116 |
| Device write bytes per insert | 1,460.00 | 1,469.78 |
| Device write bytes per WAL byte | 2.666 | 2.300 |

One of 36 steady windows exceeded the limit. In window eight with
intermittent traffic and defaults first, p95 rose from 1.708 to 2.521 ms
(+47.6%). The candidate probe at position 42 spent 2.522 ms on CPU,
including 1.613 ms of elapsed scoring time, with no major faults or
recorded task switches. Its quarter of the wave took 26.25 ms versus
13.43–14.72 ms in the other quarters. In the continuous run at the
same position, elapsed time was 1.047 ms with 0.490 ms scoring. The
cause of the excess CPU time is unresolved.

Newer receipts report the query position and mean times for its other
repetitions within each wave. `changed_work` counts repetitions whose
rerank candidate count or native row scan count differs from the p95
probe. These diagnostics do not change the percentile or the gate.

### First native rows after classic checkpoints

The first native manifest requires the row allocation cursor at key zero.
On publication and reopen, debt accounting skips older immutable segments
that precede the first cursor. It still resolves patch dependencies across
that boundary and accounts for WAL overrides.

Run the standalone segmented HBC checkpoint fixture with 8,448 synthetic
1,536-dimensional rows, an 8,192-row prefix, DB policy, scan edges,
patch windows, inherited delta scans, delta patch reads and grouped delta
reads. Set `ANTFLY_BENCH_ROW_TRANSITION=1` and
`ANTFLY_BENCH_RESTART_PATH=fixture`. Set
`ANTFLY_BENCH_RESCAN_CLASSIC_PREFIX=1` for the control only. Use fresh
volumes, verify device counters, and repeat in reverse order.
`python3 hbc_lifecycle.py control.log --row-transition candidate.log`
checks the ordered trace, recall, segment lengths, and eviction of the
base and three deltas. It requires fewer physical reads, bytes read and
lower checkpoint time, less than 5% reopen regression and no increase
in reads or bytes for debt accounting on reopen.

Linux ReleaseFast, 4 CPUs, 8 GiB, 300 read IOPS, both orders.
The fourth 64-row update produced 47 native manifests in each trial.

| Metric | Forced rescan | Skip classic prefix |
|---|---:|---:|
| Checkpoint device reads | 521 | 258 |
| Checkpoint bytes read | 6,246,400 | 1,409,024 |
| Checkpoint seconds | 1.656–1.658 | 0.753–0.765 |
| Reopen ms | 7.98–8.58 | 3.18–3.81 |
| Reopen reads for row debt | 2 | 0 |

All eight queries matched in order across five boundaries. Exhaustive
recall was 508/800 in both arms. The checkpoint still wrote 5,356,724
segment bytes for 5,067,512 WAL bytes. This fixture isolates reader
setup. Sustained ingestion and consolidation require separate gates.

### Isolated lifecycle after the prefix change

The Linux ReleaseFast binary above had SHA-256
`d1083e117b9d29da71aa1ada78e6b9259d166b31b1c96455a5234feb08fd3d43`.
The 22,528-vector in-memory exact-loader profile starts with native
rows in the candidate, so it does not measure the classic transition.
The four runs cover both orders under sustained and intermittent traffic.
Search rows show the last window except for matched worker overlap and
the maximum first-wave request across all windows.

| Metric | PR defaults | Candidate |
|---|---:|---:|
| Ingestion p95 ms | 3.38–4.24 | 1.46–3.79 |
| Before consolidation p95 ms | 1.86–2.11 | 1.17–1.44 |
| Paired background worker p95 ms | 1.67–1.81 | 1.14–1.49 |
| After consolidation warm p95 ms | 1.38–1.64 | 1.03–1.16 |
| First wave after consolidation max ms | 613–627 | 40–94 |
| Peak leaves in debt / chunks | 0 / 0 | 228 / 990 |
| Active consolidation seconds | 5.58–5.83 | 1.84–2.04 |
| Drain seconds including waits | 5.58–5.83 | 6.34–6.57 |
| Apply and drain rows/s | 2,127–2,195 | 2,497–2,619 |
| Guest reads / writes | 3,290 / 106–120 | 269–270 / 111–116 |
| Write bytes per insert | 1,460 | 1,470 |
| Write bytes per WAL byte | 2.666 | 2.300 |

The strict steady gate failed. Ordered results matched, including
reopen, and recall was 549/800. With intermittent traffic and defaults
first, window eight reached 2.892 ms versus 1.762 ms (+64.1%).
The responsible query spent 2.896 ms on CPU with no major faults or
task switches. Every repeat reported 107 native row scans
and 900 candidates. The four quarters of that
wave took 26.6–31.5 ms, versus 14.1–15.5 ms with the order reversed.
In the reverse run, ingestion p95 in window eight rose from 4.07 to
6.61 ms. Neither observation establishes the cause of the slowdown.

### Checking changes shared by both HBC layouts

Changes to common scoring code can move both arms together. Run
`run_hbc_lifecycle.sh` once for each binary on the same idle guest,
using separate output directories. Preserve the binary digests and
use the same device, image, resource limits and loader. For a guest
without a shared host filesystem set `ANTFLY_BENCH_STREAM_BINARY=1`.
The runner copies the executable over stdin before measurement and
verifies its digest. `ANTFLY_BENCH_ALPINE_IMAGE` selects the container
image, which must provide the Alpine shell and checksum utilities.

```sh
python3 scripts/bench/hbc_lifecycle.py --baseline-dir previous \
  --require-foreground current/10.log --opposite-order current/11.log \
  --other-load current/00.log current/01.log > comparison.json
```

The comparator matches traffic and arm order. It requires the same
ordered result digest, recall, insertion boundaries, fragmented leaf
and chunk counts, and full rewrite windows. It compares the same
layout across binaries for each phase. A steady p95 increase of 5%
or more fails the gate, as does losing 5% of apply throughput or
throughput including drain time. The candidate must also pass the
ordinary within-binary checks. The earlier binary's verdict remains
visible even when the new binary fixes an earlier failure.

#### Matched VM lifecycle on the current PR binary

The synthetic 22,528-vector fixture (64 dimensions, 4,096 initial
vectors, nine windows of 2,048 inserts) ran in fresh guest volumes
with four CPUs, 8 GiB and a verified 300 read IOPS cap on the data
disk. It used the same binary as the preceding isolated local run
(`d1083e117b9d`). Both orders passed under both traffic patterns.
The slowest relative steady comparison was 25.7% faster. All ordered
digests matched across eight queries and 37 boundaries, including
the checks against the reference layout. Reopen preserved ranking
and both arms scored 549/800 against exhaustive search.

| Metric | PR defaults | Incremental candidate |
|---|---:|---:|
| Last ingestion window search p95 ms | 3.98–4.49 | 0.81–0.97 |
| Last pre-consolidation warm p95 ms | 1.23–1.29 | 0.76–0.78 |
| Matched consolidation worker p95 ms | 1.20–1.23 | 0.75–0.82 |
| Last consolidated warm p95 ms | 2.44–2.68 | 0.66–0.73 |
| Interleaved reopened p95 ms | 0.93–1.07 | 0.68–0.78 |
| Peak leaves in debt / chunks | 0 / 0 | 228 / 990 |
| Active consolidation seconds | 6.42–7.24 | 2.83–3.36 |
| Drain seconds with eligibility waits | 6.42–7.24 | 7.84–8.66 |
| Apply rows/s | 4,825–5,444 | 11,127–18,548 |
| Apply and drain rows/s | 1,724–1,831 | 1,892–2,070 |
| Guest reads / writes | 3,289–3,290 / 119–123 | 269–270 / 117–118 |
| Guest bytes read | 16,441,344 | 3,325,952 |
| Guest write bytes per insert | 1,460 | 1,470 |
| Guest write bytes per WAL byte | 2.666 | 2.300 |
| HBC reopen ms | 0.79–0.91 | 2.11–2.37 |

The candidate spent longer waiting to become eligible for consolidation,
wrote slightly more bytes per insert and took longer to reopen. The
larger WAL denominator accounts for the lower write-to-WAL ratio.
The exact loader uses memory. This comparison cannot establish the
cost of disk-backed reranking, full database restart or API availability.

When comparing revisions, inspect `device_change` for each of the four
phases. The report gives new minus old device operations and bytes.
`consolidation_change_s` separates active work and eligibility waits,
with publication and handoff counters for attribution. These counters
can overlap. Compare bytes per insert as well as write amplification
because a larger WAL changes the denominator. The diagnostic paired
windows also enforce the strict 5% steady threshold when compared
directly. Qualification still requires independent runs in both orders.

#### Measuring the first searches on reopened lifecycle arms

The lifecycle fixture also emits `checkpoint_device` records for
`reopen` and `reopened_search` per arm. The latter includes the first
ordered queries after reopen, before the warm interleaved test.
`recovery_io.through_first_wave` charges both intervals. Check
`reopen_through_first_wave_change` for the candidate minus defaults
in a run, or new minus old for the same arm across binaries.
Comparisons with older receipts leave this change unreported when
either revision lacks measurements. The four profiles of one matrix
must agree on instrumentation coverage.

Local Linux ReleaseFast binary `223bf926a11c` ran the 22,528-vector
fixture in both orders under both loads. Other local Zig compilers
were active. Ordered results matched across 37 boundaries and eight
queries. Both throughput checks passed on each run. Four of 36
consolidated warm windows failed the strict 5% p95 check. This matrix
failed qualification.

| Metric | PR defaults | Incremental |
|---|---:|---:|
| Last ingestion window p95 ms | 3.57–7.69 | 1.72–2.42 |
| Last pre-consolidation p95 ms | 1.97–2.82 | 1.47–1.69 |
| Matched worker p95 ms | 1.74–3.36 | 1.23–1.51 |
| Last consolidated warm p95 ms | 1.42–1.74 | 1.17–1.78 |
| Active consolidation seconds | 5.90–7.30 | 2.09–2.41 |
| Apply and drain rows/s | 1,791–2,080 | 2,365–2,503 |
| Bytes written per insert | 1,460 | 1,470 |
| Reopen reads | 0 | 0 |
| First eight searches after reopen, reads | 63 | 0 |
| Reopen through first eight searches, ms | 220–233 | 14.7–20.7 |

All four failed candidate p95 samples recorded zero major faults
and thread CPU time within 1% of elapsed time. A separate defaults
versus defaults calibration missed one of nine windows (1.420 ms
to 1.516 ms). This establishes variability on this host. It does
not excuse a failed gate or establish the cause of each regression.
The first-wave saving applies to the cache state left by this specific
workload. The exact-vector source was in memory.

#### Separating source lookups during ingestion

A width-specialized extended RaBitQ kernel reduced median time spent
scoring after consolidation by 7–8% in the rows arm on this VM.
It failed the cross-binary steady gate. In the intermittent rows-first
profile it also lost 8.3% in apply-and-drain throughput against its own
defaults. The production change was dropped. Concurrent compiler load
on a separate laptop run makes its results unsuitable for attribution.

In that VM profile the batch ending at 16,384 rows took 576 ms and
the sixth drain waited 2.04 s for eligibility. The old counter reported
870,027 external fetches. Concurrent readers share that source, so it
cannot establish how many vectors the writer retrieved.

The fixture now logs `checkpoint_apply_stage` for each boundary.
`caller_fetches` counts successful lookups on the applying thread and
`reader_fetches` counts them on the concurrent snapshot reader thread.
`other_fetches` includes any additional worker threads. Counting starts
before launching the reader and ends after it joins. The apply timer
excludes that launch and join. The report checks capture, mutation and
persistence times against each batch and the cumulative window time.
`apply_stages` omits bootstrap. Older receipts leave this field null.

An intermittent, rows-first probe on the matched guest with the original
scorer (binary `1ebec4ccbcae`) passed the steady, apply and drain gates for this
profile. Each arm processed 36 batches of 512 inserts. Snapshot readers
continued searching the preceding generation during each batch.

| Measurement | Defaults | Incremental |
|---|---:|---:|
| Applying thread fetches | 25,269 | 25,269 |
| Concurrent reader fetches | 1,200,343 | 1,678,598 |
| Other fetches | 0 | 0 |
| Concurrent reader queries | 1,367 | 1,921 |
| Total capture ms | 0.340 | 0.320 |
| Total mutation ms | 2,393 | 367 |
| Total persistence ms | 1,282 | 668 |
| Slowest batch ms | 475 | 37 |
| Apply and drain rows/s | 1,824 | 2,109 |

Of 321,376 source fetches recorded for the slowest defaults batch,
612 came from the applying thread. It spent 169 ms in mutation and
307 ms in persistence. The earlier 576 ms incremental batch did not
recur. Its stage breakdown remains unknown.

### Fragmentation and refinement at fixed search effort

The lifecycle report keeps ingestion, published rows before consolidation,
overlapping background work and drained reads separate. Each order and
load must satisfy every steady p95 comparison, including the live and
reopened pairs. A 5% increase fails. Use `costs[].arms` for the phase
summaries and device counters, and `failed_steady_checks` for the exact
nanosecond comparisons. The worker p95 pools overlapping samples.
Other phase summaries take the median of the nine window p95s.

On the local 4 CPU, 8 GiB, 300 read IOPS fixture, the 22,528-row
synthetic run used eight fixed queries at effort 0.50. The table gives
medians across both orders under intermittent and sustained reads with
`ANTFLY_EXPERIMENT_REFINE_MASK=1` in `run_hbc_lifecycle.sh`. Only the
incremental arm uses the eight-lane near-cutoff comparison. The fixture
keeps exact vectors in memory. Device totals cover the four lifecycle
phases and exclude reopen.

| Measurement | PR defaults | Incremental with mask |
|---|---:|---:|
| Ingestion search p95 (ms) | 3.464 | 1.559 |
| Before consolidation p95 (ms) | 1.548 | 1.074 |
| During consolidation p95 (ms) | 1.807 | 1.220 |
| After consolidation p95 (ms) | 1.438 | 1.028 |
| Peak leaves with row debt | 0 | 228 |
| Peak row chunks | 0 | 990 |
| Worker time (s) | 5.12 | 1.51 |
| Drain wall time including waits (s) | 5.80 | 6.64 |
| Device reads | 3,290 | 269.5 |
| Device writes | 116 | 106.5 |
| Physical bytes per insert | 1,460 | 1,470 |
| Device write bytes per WAL byte | 2.67 | 2.30 |
| Apply rows/s | 6,278 | 22,996 |
| Rows/s including drain | 2,098 | 2,480 |

All eight runs across both scalar and mask matrices had the same
ordered ID digest (prefix `0ded4f8392ea`) and 549/800 recall hits.
Both matrices failed. Scalar incremental missed seven of 36 drained
windows. Masked incremental missed one (1.361 vs 1.070 ms).
In that window the candidate p95 sample used 1.343 ms of thread CPU,
with no major faults. The worker had already finished.

Set `ANTFLY_BENCH_MASK_PAIRS=1` for an additional post-gate diagnostic.
After reopening, alternate the first scorer for each query and wave on
one quiescent candidate reader. Discard two warmup waves and check all
ordered IDs in 32 measured waves. The two local repeats gave scalar
and masked p95s of 1.136 and 1.079 ms, then 1.034 and 1.037 ms.
Both repeats missed an earlier drained window. The mask remains a
fixture experiment. The comparisons do not establish a repeatable
scoring gain or qualify a change to production defaults.

For new scale trials, `worker_windows` also reports cgroup pressure
deltas for each checkpoint state. Divide `some` or `full` microseconds
by the corresponding `covered_ns / 1000` for the stall fraction.
`pgmajfault` and `workingset_refault_file` are counts. Coverage includes
only adjacent samples with both endpoints present. Older receipts can
lack these counters. They describe the whole server cgroup and cannot
attribute eviction to a specific file or worker.

### Separating saturated reads from checkpoint overlap

The driver makes a dense request every half second. Every eighth arrival
also checks a lexical witness in the same client slot. For those requests,
`lexical_start_ms` records the switch relative to the scheduled arrival.
Existing receipts lack this timestamp, so their combined slots have
unknown stage. The timed interval includes client work.

For each client-limit skip, `worker_windows.saturation` reconstructs the
eight successful requests still occupied at the decision time (due time
plus observed driver lag). Unresolved cases include queued or failed
requests without complete timing. Bracket the entire interval from the
oldest dispatch through the decision against guest-clock checkpoints.
An outside interval cannot contain a request carried over from a recorded
worker build. Transition includes uncertainty between clock samples.
The eight slot observations per resolved skip are time samples. A slow
request may be counted many times. The four-second age threshold is the
time to fill all eight slots at two arrivals per second.

Within each worker state, `by_arrival_status` splits whole device samples
according to whether the bracket contains scheduled skips, successful
dispatch opportunities without skips, or no arrivals. These counts use
the scheduled instant alone and can differ from the occupied interval
counts. Use the actual covered durations for pressure fractions and
device rates. These observations cannot identify the operation causing
a stall or exclude competing replay outside checkpoint builds.

On the 1M plus 250K asynchronous `checkpoint_plan` trial at `37e6297d2a`,
852 of 1,530 client-limit skips fell entirely inside builds, 578 outside
and 100 in transition. At 660 skip decisions all eight requests had
run for at least four seconds. Outside builds, windows with skips
recorded 72.7% full I/O pressure versus 46.8% without skips, at 299.8
and 299.5 reads/s respectively. These are concurrent serving diagnostics
from a single trial. They do not establish a treatment effect.

The same trial had 241 runs of consecutive client-limit skips. The
longest spanned 60 scheduled slots (30 seconds). The 912 distinct
completed requests present at those decisions had p95 29.47 s. This
is a sample selected for long occupancy, so report the full serving
distribution separately. The optional `occupied_requests.scan` reports
each such request's full scan profile once when recorded.

`worker_windows.saturation.vector_probe` groups arrivals by scheduled time
relative to replacement vector probes, including probes that cross the
last write. Probe intervals include their start and exclude their end.

| Scheduled phase | Skips during vector probes | Skips outside vector probes |
|---|---:|---:|
| Ingestion | 107 / 998 | 368 / 3,133 |
| Catch-up | 759 / 2,876 | 296 / 4,411 |

For resolved skips, `occupied` also checks the full interval from the
oldest occupied dispatch through the decision, including scheduler lag.
The last probe started by that decision determines whether it had already
ended, all eight requests started before it, all started during it, or
their starts straddled its start. A disjoint interval is `no_overlap`.
Missing timing evidence cannot establish disjoint intervals.

During catch-up, 263 skips occurred with all eight requests starting
inside the same still-running probe and the full interval outside recorded
checkpoint builds. Across both phases 139 skips (93 ingestion, 46 catch-up)
had no overlap with either. This does not isolate cause. Probe duration
itself can increase under contention. The report covers replacement vector
queries only. Text probes and replay work can run outside those intervals.

### Directory admission during a broad delta checkpoint

The shipping 1M snapshot trial on Wolfspider (server `bd24056990`)
began a checkpoint at sequence 8010 shortly before insert timing.
It emitted 7,470 singleton directories. Of 307.56 s of build time,
265.89 s went to opening those new directories. Installation took
0.087 s. Between the 33 s and 159 s observations the guest issued
35,223 reads and skipped 146 scheduled arrivals. The old log records
duration alone. It cannot assign individual skips to directory opens.
Later windows also contained skips outside that checkpoint.

New workers record the start and duration of reader block preparation
on the guest monotonic clock. `worker_windows.building.reader_blocks`
includes device deltas only when both endpoints fall inside one
recorded stage. Arrival counts use the interval between completion of
the earlier observation and dispatch of the later one. This measures
concurrent device activity across the cgroup, including other requests.

Use the Linux checkpoint fixture to isolate page placement. Run on
an otherwise idle guest with 4 KiB pages. Supply the block device and
its matching cgroup device number. The driver runs each geometry in
reserved, paired, paired, reserved order on fresh volumes.

```sh
ANTFLY_BENCH_DIRECTORY_STREAM=1 bash scripts/bench/run_hbc_lifecycle.sh \
  "$PWD/zig/zig-out/bin/checkpoint-layout-bench" /dev/vda 254:0 stream-results
```

The fixture writes 7,470 synthetic node records and the same number of
four-bit cosine directories with 1,536 dimensions. The uniform case
uses 134 rows, giving a 139,264-byte aligned stride. The mixed case
draws from 64 sizes spanning 102 to 165 rows using seed 42. Reader
setup verifies directory metadata and compares aggregate scan cost
with the in-memory reference. The fixture does not score queries.
Advised bytes are a limit on clean pages excluded from discard.
The kernel may reclaim those pages.

For a database comparison, `--policy row_reserved` adds page reservations
to `row_lifecycle`. Use `--policy row_paired` to compare against
`row_reserved` and shipping. Pairing inserts up to 128 bytes before
a singleton to keep the trailer and next header in one page without
moving the current header to another page. The serialized records
and their checksums are unchanged. Require positive measured padding
only in the paired arm, lower reader preparation time per directory,
fewer reads through validation, identical ordered results and all
lifecycle gates. Both switches remain experimental.

The local Linux ReleaseFast fixture with SHA-256
`3084332a3f0a4d57b8d0ec8fba37c8c16b1a488815c799c37da2aa774f10ee7a`
ran both orders with the normal 32 MiB allowance at 300 read IOPS.

| Geometry | Strategy | Stage reads | Stage ms | Output ms | Added bytes |
|---|---|---:|---:|---:|---:|
| Uniform | Reserved | 6,748 | 22,415–22,427 | 661–858 | 0 |
| Uniform | Paired | 0 | 7.4–13.2 | 604–606 | 128 |
| Mixed | Reserved | 0 | 7.7–8.0 | 722–745 | 0 |
| Mixed | Paired | 0 | 7.3–14.1 | 726–922 | 21,568 |

In a separate mixed run with `ANTFLY_EXPERIMENT_SCAN_EDGES=1` and
reservation and pairing disabled, nodes consumed the entire allowance.
Metadata setup read 31,117,312 bytes in 7,597 requests over 25.31 s.
Reserving space prevented those reads on the mixed fixture. Pairing
helped the aligned stress case and showed no repeatable advantage on
the mixed stream. No serving or sustained indexing claim follows from
this isolated admission test.

### Bounding reader setup on wide deltas

The 1M plus 250K `checkpoint_plan` run at `37e6297d2a` opened
4,353–8,491 new singleton directories per delta. Across 12 deltas,
the newest directories accounted for 673 seconds and prior directories
for under a second. The trial did not use edge retention. Those times
include contention and cannot be attributed to a 32 MiB retention limit.

Use the largest observed batch count to stress the paired planner
separately. On Linux with 4 KiB pages the ordinary 32 MiB ceiling
allows 8,192 pages. Even ideal sharing between adjacent directories
needs one more boundary than there are directories.

```sh
ANTFLY_BENCH_STREAM_BINARY=1 ANTFLY_BENCH_OVERFLOW_STREAM=1 \
  bash scripts/bench/run_hbc_lifecycle.sh "$binary" /dev/vda 254:0 "$new_output"
```

The fixture keeps pairing and reservation enabled and changes only
`ANTFLY_EXPERIMENT_ELASTIC_SCAN_EDGES`. It estimates one page per
boundary plus one per 32 directories for alignment. This is a heuristic.
A worker can reserve up to 8 MiB beyond the ordinary allowance from
the shared compaction and memory budgets through reader staging. If
accounting is busy, either soft limit would be exceeded, or shutdown
is underway, the writer uses the ordinary limit. The credit controls
advice to skip cache discard. It does not pin pages.

Local Linux Debug, 4 vCPUs, 8 GiB, 300 read IOPS. Each row covers two
runs with 8,491 synthetic four-bit directories and 1,536 dimensions.
The fixture SHA-256 was
`8b17f6789f7bbf2e43681ddccb1c6d9b45a69c2dda95727f8089412638a59896`.

| Geometry | Extra credit | Setup reads | Setup ms | Output plus setup ms |
|---|---:|---:|---:|---:|
| Uniform | 0 | 300 | 925–930 | 1,706–2,298 |
| Uniform | 2.21 MiB | 0 | 20–22 | 716–807 |
| Mixed | 0 | 305 | 1,026–1,029 | 1,751–2,133 |
| Mixed | 2.21 MiB | 0 | 20 | 732–905 |

Within each geometry the file length, padding, device bytes written and
admitted scan cost matched. Both modes run the same directory validation.
The fixture excludes concurrent serving, replay and restart.

Use `--policy planned_elastic` with shipping, checkpoint_plan,
planned_reserved, planned_paired and planned_elastic for a sustained
comparison. Require an actual planned delta using more than 32 MiB of
directory advice. Check the latest directory cost and total device reads
through validation against the paired parent. Keep the policy opt-in
until serving, write amplification, recovery and memory gates pass.

### Reusing a seeded control

Keep the shipping control on the benchmark host. Use a new archive directory
for each distinct baseline. The archive includes the server, driver, dataset
manifest, seed metadata and IDs, oracle and receipts. Keep the original seed
volume and dataset separately. The archive does not copy those large inputs.
It can contain identifiers and server logs and must stay out of Git.

```sh
# Once the initial resource limits are in summary.json
python vdb_control.py "$archive" prepare "$run/shipping" "$binary" "$bench" "$seed" "$oracle"
# After the shipping driver exits, including on failure
python vdb_control.py "$archive" capture "$run/shipping"
python vdb_control.py "$archive" verify
# For a complete control, check compatibility before the normal comparison
python vdb_control.py "$archive" verify --candidate "$run/row_lifecycle"
python vdb_compare.py --device 253:16 --policy row_lifecycle "$archive/shipping" "$run/row_lifecycle"
# If either load stopped early, compare only the shared prefix
python vdb_control.py "$archive" prefix "$run/row_lifecycle"
```

Reuse the archive for matching binary, driver, seed, oracle, dataset,
schedule, instrumentation and machine limits. Verify the host and volume
setup separately. Recheck the comparison gates for each candidate.
An intact archive can contain a failed run. A partial load gives diagnostic
evidence only. The prefix report cuts writes at the last common acknowledged
batch and reports reads both through each arm's own cutoff and through the
earlier cutoff for equal scheduled positions. It retains overall skips and
errors. An unconfirmed write may have committed. Neither convergence nor
recovery can be inferred from that prefix. Run another control only when
the comparison changes or requires evidence the saved control lacks.

### Comparing a PR to its actual base

Use one pinned driver and seed for all revisions. Build the base and PR
with identical compiler, target and optimization settings. Record the full
commit of the clean checkout that supplied each binary. Run shipping on
the base, then shipping and the experimental arm on the PR. After each
driver exits, archive the final receipts separately. Keep these files
local to the benchmark host.

```sh
python vdb_revisions.py capture "$base_run" "$base_archive" "$base_sha" "$base_binary" "$driver"
python vdb_revisions.py capture "$pr_run" "$pr_archive" "$pr_sha" "$pr_binary" "$driver"
python vdb_revisions.py compare "$base_archive" "$base_sha" "$pr_archive" "$pr_sha"
```

For release qualification, use `--recovery-audit vectors` for both shipping
branches and the candidate. Check each archive's `audit_mode` before reuse.
The audit runs before the second shutdown, so this comparison requires
matching modes. Reuse document-only archives for development comparisons
with the same mode.

```sh
python vdb_revisions.py compare-bases --require-vector-audit "$main_archive" "$main_sha" "$release_archive" "$release_sha" "$pr_archive" "$pr_sha"
```

The progress report checks monotonicity for the replay target and the
durable, applied, searchable and consolidated sequences. Layout fields
are separate observations. Consolidation can reduce segment counts or
clear debt while all five sequence values remain unchanged.

Both comparisons require a stable target matched by searchable and
consolidated sequences at each end of the replacement warm passes, both
before shutdown and after restart. The two boundary layouts for each
pass must agree and have zero leaves awaiting consolidation. Historical
receipts lacking layout evidence cannot establish a consolidated
steady state. These endpoint checks cannot detect a transient change
that returns to the same layout counters within a pass.

The cross-branch comparison exits 0 on success, 1 on a failed check and
2 for inconclusive evidence. Missing consolidation, sampled recovery alone,
or a latency interval spanning the 5% boundary cannot establish a win.
This check covers relative performance and document recovery. Run the
same-binary policy checks, absolute latency gates and full vector audit
separately before changing defaults.

Repeat for each target branch. Compare both PR arms with the same
archived base. This command requires distinct binaries and checks the
remaining workload identity and initial serving rankings. Use the existing
same-binary comparison to isolate the effect of the flags alone.

Ratios divide the PR measurement by its base. Higher throughput and lower
latency are better. The steady-state gate requires less than 5% regression
in each of the active, replacement and reopened p95 samples. Report skips,
errors, ordering, restart and recall independently. A missing or failed
lifecycle cannot establish a win. An interrupted ingestion produces only
a matched prefix diagnostic. The comparison does not prove that the
declared commit produced the binary. Retain build provenance separately.

### Fast HBC regression loop

Run from the repository root. Use the same checkout of the benchmark
driver for every revision. This builds the isolated HBC module, caches
the executable under `zig/zig-out/quick` and creates a fresh temporary
index for each invocation. The wrapper exposes the native checkpoint
worker only in a temporary archive of the specified commit. Commit
storage changes before testing them. The cache key includes the resolved
revision, driver, Zig version, platform and optimization mode.

```sh
scripts/bench/run_hbc_quick.sh origin/main 4096 search
scripts/bench/run_hbc_quick.sh origin/main 4096 ingest
scripts/bench/run_hbc_quick.sh origin/main 4096 mixed
scripts/bench/run_hbc_quick.sh origin/v0.3.x 4096 mixed
scripts/bench/run_hbc_quick.sh HEAD 4096 mixed
scripts/bench/run_hbc_quick.sh HEAD 16384 mixed
scripts/bench/run_hbc_quick.sh HEAD 4096 ingest bypass
```

The cache argument defaults to `local`. Use `bypass` to disable HBC's
local exact-vector cache, as the index manager does when a mapped
vector generation is present. Both policies default to the same memory-backed
loader. The comparison isolates cache accounting and lookup overhead
without simulating storage latency. Only compare revisions under the
same policy. Both policies use the same binary.

The fixture starts with 4,096 deterministic 128-dimensional cosine
vectors and a four-bit index. Search alone measures the initial state.
Ingest applies 128-row captures without a concurrent reader. Mixed also
runs one closed-loop reader pinned at the starting sequence. Each write
run measures search after the last capture, during a forced delta build
in mixed mode, after publication and after reopening at the final
sequence. Only requests that finish before worker completion count in
the build sample. A missing sample provides no overlap evidence.
Check the ordered top ten for eight fixed queries, the durable sequence,
and the recovered row count. Compare ordered hashes across runs.
The WAL and segment counts report logical bytes. Physical I/O requires separate measurement.
Timing includes the HBC write and persistence path. Reopening includes
a 64-query verification pass.

Use Debug for fast correctness checks. For performance comparisons use
`OPTIMIZE=ReleaseFast`, run the arms sequentially in both orders and
record interference from other host activity. This fixture isolates
HBC from HTTP shutdown and text replay. It does not impose a disk limit. Use the seeded trial for those checks and the exhaustive
oracle for recall.


### Isolating external vector reads

Run the same mixed workload with a private file of exact vectors.

```bash
scripts/bench/run_hbc_quick.sh HEAD 4096 mixed bypass mapped
```

The fifth argument selects the vector source. The default is `memory`.
The `mapped` fixture syncs the file once and allows ordinary OS caching.
For Linux `cold` trials, place TMPDIR on the measured volume, set
ANTFLY_BENCH_DENSE_IO_DEVICE to its major:minor pair, and run in a
dedicated cgroup with a readable io.stat. Use `bypass` to prevent the
local HBC vector cache from answering the probe.

`cold` evicts only the private exact-vector file before capture and
the first eight-query pass at each boundary. It checks zero resident
pages and requires actual loader calls and device reads on each first
pass. The immediate repeat measures reuse. Posting and metadata pages
retain their natural residency. Device totals cover the entire cgroup.
A null counter means unavailable. Loader calls can hit the page cache.
Compare ordered hashes across modes and keep mapped and cold timing
series separate. The synthetic file uses contiguous 128-dimensional
rows and does not model production block placement.

### Small checkpoint readback control

On Linux, compare the default against
`ANTFLY_EXPERIMENT_KEEP_SMALL_POSTINGS=1` using the same binary.
For example, in a dedicated Linux cgroup after setting the device
and TMPDIR as above, run

```bash
for keep in 0 1 1 0; do
  ANTFLY_EXPERIMENT_KEEP_SMALL_POSTINGS=$keep \
    scripts/bench/run_hbc_quick.sh HEAD 16384 mixed bypass cold
done
```

The experiment skips the final discard of clean pages for newly
staged posting segments of at most 8 MiB. Linux remains free to
reclaim them. The size bound applies per output and provides no
aggregate residency guarantee. Larger streams keep the existing
writeback and discard policy. Compare the delta segment size in
`quick_build` with the bound. Include an above-bound negative control.
Check that the ordered hash is identical, then compare checkpoint
device reads, reader preparation time, publication time, the first
post-publication wave and reopen plus verification. Measure serving
interference with many active shards before changing the default.

### Longer steady-state and memory-pressure comparison

The sixth argument to `run_hbc_quick.sh` sets the number of searches
before insertion, after insertion and after publication. It defaults
to 64 and must be a multiple of eight between 64 and 262,144. Reopen
always includes the original 64 verification queries. Write-batch
timings cover each 128-row apply and persist operation. A background
reader checks every response while writes advance. During capture and
checkpoint build, the histogram counts all completed samples at 1 µs
resolution below 200 ms. Above that it reports the upper end of a 1 ms
bucket capped at the observed maximum. Overflow beyond the last bucket
reports the observed maximum. Fixed-size phases use sorted durations.

Build the isolated ReleaseFast driver for the Docker host architecture.
The build-only target prints the cached executable path. Use
`x86_64-linux-musl` for x86 Linux. For example, on an ARM64 Docker host
where the container filesystem charges reads to /dev/vda at 254:0, run

```bash
set -e
HBC_BUILD_TARGET=aarch64-linux-musl OPTIMIZE=ReleaseFast \
  scripts/bench/run_hbc_quick.sh HEAD > quick.build
bin=$(sed -n 's/^binary=//p' quick.build)
scripts/bench/run_hbc_edge_trials.sh "$bin" normal /dev/vda 254:0 8g
scripts/bench/run_hbc_edge_trials.sh "$bin" pressure /dev/vda 254:0 160m
python3 scripts/bench/summarize_hbc_edges.py normal pressure
```

Each series uses eight fresh, network-disabled containers. Each
container inserts 24,576 rows into a 4,096-row prefix and measures
2,048 warm queries per fixed phase. Only the scan-edge setting changes
within a series. Small-segment retention stays enabled in both arms.
The delta must exceed the 8 MiB cutoff. The runner requires the
synthetic fixture's frozen ordered hash. The summary reports medians
across four runs per arm. Positive changes indicate larger values.
Compare latency and throughput independently. Check limit events and
reclaimed pages before describing the smaller container as pressured.
Repeated queries are correlated. Use the run as the comparison unit. Use an idle host and keep
the original build receipt alongside each series.

On Linux, set `ANTFLY_BENCH_HBC_BATCH_TRACE=1` inside the container to
record one `quick_batch` line per 128-row write after capture ends.
Each sample divides wall time between mutation (including capture setup)
and posting-sidecar persistence. Loader calls and major faults count only
the writer thread. Worker and pinned reader activity may contribute to
wall time and whole-cgroup counters. Use paired `ingest` and `mixed`
runs with the same insertion order. Compare `bypass mapped` against
`bypass cold` to separate the effect of evicting the private payload.
Keep trace runs separate from uninstrumented performance receipts.

For an independent warm control use `24576 ingest bypass mapped 16384`
as the executable arguments following the index path. That removes
concurrent searches during the build and measures the same number of
warm searches on each side of publication. Keep the same edge-flag
order, CPU, memory, disk limit and small-output policy. The cold mixed
series and warm control answer different questions.

`quick_boundaries` separates synchronous preparation before enqueue
(including WAL sealing), the interval from enqueue through worker
completion, and the remaining time until the driver observes completion.
The three durations sum to `quick_checkpoint.build_us` before rounding.
`start_call_ns` can overlap the worker. Publication is timed separately.

### Reproduce immediate split routing without building the server

Run this from a clean PR checkout with Zig available. It builds the HBC
driver once, reuses the executable and opens a fresh index per arm.

```bash
set -e
run_split() {
  OPTIMIZE=ReleaseFast ANTFLY_BENCH_HBC_RECALL=1 \
    ANTFLY_EXPERIMENT_IMMEDIATE_SPLIT_REUSE="$1" ANTFLY_HBC_SPLIT_REUSE="$2" \
    scripts/bench/run_hbc_quick.sh HEAD 4096 ingest bypass mapped >"$3" 2>&1
}
out=$(mktemp -d)
echo "$out"
run_split 0 1 "$out/control"
run_split 1 1 "$out/reuse"
run_split 1 0 "$out/rollback"
python3 scripts/bench/check_hbc_split.py 4096 "$out/control" "$out/reuse" --rollback "$out/rollback"
```

The opt-in arm defers the transient oversized payload for eligible
append-only splits. Routing may change. After restart and outside timed
phases, compare 256 synthetic queries to exhaustive cosine at k=10.
The checker reports a paired bootstrap interval over queries and fails
on a point loss over 0.5 percentage points, a provisional screening
budget. It also checks the rollback's ordered probe hash, per-query
hit counts and loader count. Use identical order for storage-only changes.
The random vectors stress routing and cannot establish real-world recall.
For physical reads use the Linux cold fixture above with the same flags.
Mapped runs alone cannot establish cold I/O savings.

### Check recall across the posting lifecycle

Run `scripts/bench/run_hbc_recall.sh /tmp/hbc-quality-01 4096` from the
repository root. Use a fresh output directory. The optional third argument
pins an engine revision with HBC posting frontier support. The wrapper
builds the standalone driver once and runs two fresh indexes. Both use
four-bit cosine search at effort 0.50. Only the second enables immediate
split reuse. The receipt header records the engine commit and driver hash.
Keep these runs separate from latency measurements because the exhaustive
oracle and additional probes change cache residency.

Each probe uses up to 256 fixed random queries and counts distinct IDs
meeting the exhaustive cosine cutoff at rank ten. The synthetic vectors
are independent random points. Use the deltas for routing diagnostics,
not as estimates of retrieval quality on a real corpus.

| Phase | Corpus used by the oracle |
|---|---|
| ingest_pinned | The initial 4,096 rows pinned by the concurrent reader |
| ingest_tip | The published prefix plus the first half of insert batches, rounded down |
| fragmented | All inserts searchable before the delta checkpoint |
| consolidating | Same rows, only probes completed before the checkpoint worker finished |
| published | Same rows immediately after the delta is installed |
| settled | Same rows after an explicit full checkpoint and idle maintenance |
| reopened | Same rows after closing and reopening the settled index |

The HBC settlement check walks the live tree and reverse mappings, checks
for dirty postings and pending repairs, and requires one segment with
no overlays, outstanding row debt or active builder. Durable, applied,
searchable and consolidated sequences must all equal the final row count.
The driver fails if the maintenance loop cannot converge in 16 passes.
This is a forced HBC maintenance boundary. The test does not exercise
server scheduling, text maintenance or the time to automatic convergence.

Within each run the driver checks exact ordered IDs against the fragmented
results through consolidation, publication, settlement and reopen. Across
runs the checker compares common query IDs. Concurrent sample sizes depend
on worker speed, so those rows are diagnostic and zero overlap fails.
A loss above 0.5 percentage points on any fully sampled stage returns a
nonzero exit and preserves both logs. Recheck with
`python3 scripts/bench/check_hbc_split.py --lifecycle 4096 /tmp/hbc-quality-01/{0,1}.log`.

### Measure real-vector split quality

Use the OpenAI large 5M training and test shards with the same names
and shapes as the scale driver. The example takes 8,192 vectors in file
order and 256 held-out queries, independent of the synthetic text. The
extractor emits little-endian float32 rows and prints a SHA-256 digest.

```bash
out=$(mktemp -d)
uv run --with pyarrow --with numpy python scripts/bench/hbc_real_prefix.py \
  "$DATA/shuffle_train-00-of-10.parquet" "$DATA/test.parquet" "$out/sample.f32"
HBC_QUICK_DIMS=1536 ANTFLY_BENCH_HBC_F32="$out/sample.f32" \
  OPTIMIZE=ReleaseFast scripts/bench/run_hbc_recall.sh "$out/pair" 4096
```

For the first 8,192 rows and 256 queries, the sample SHA-256 was
`090bc852ae9e987556abe1c351e3d8c330c69ad47178b38aaad15e3cf439e10a`.
The lifecycle checker rejects different input hashes across arms. Each
run uses exact cosine ground truth for its own visible prefix, four-bit
HBC at effort 0.50 and 64-row leaves. This measures the small split
fixture. The larger production index has a different tree and workload.

An optional routing experiment sets
`ANTFLY_EXPERIMENT_SPLIT_REFINE_PERCENT` to 1–100 on top of
`ANTFLY_EXPERIMENT_IMMEDIATE_SPLIT_REUSE=1`. Zero leaves reconstruction
unchanged. A trial split estimates the absolute difference in cosine
distance to the two centroids. Reload that percentage of old rows with
the smallest gap in batches of up to 32, restore the original random
stream and split again. At 100% the splitter uses exact coordinates
directly. Child scoring still inherits quantized codes. This is a
routing heuristic and carries no exact-ranking guarantee.

### Distinguish scheduling, memory and search work

The standalone driver prints thread CPU nanoseconds for each steady
query phase before computing latency percentiles. Divide by the matching
query count. Set `ANTFLY_BENCH_WAVE_RSS=1` on Linux to record the process
resident, anonymous, file and high-water sizes between phases. Collect
cgroup memory events and peak in parallel. The cgroup includes file cache
and other memory beyond process RSS.

The historical control uses Zig's SMP allocator. Set
`ANTFLY_BENCH_HBC_PROCESS_ALLOCATOR=1` to select the same process allocator
as the server for the index and driver. Hold inputs and storage settings
fixed. Report these arms separately, including failed runs.

Use `ANTFLY_BENCH_WAVE_RSS=2` for a diagnostic that counts live bytes
through the driver allocator before and after the search loop and after
close. This excludes allocations routed elsewhere and filesystem cache.
Keep these instrumented runs out of latency comparisons.

To isolate repeat searches without a concurrent reader or forced eviction,
use the steady profile. It samples 16,384 queries per stationary phase.
Keep the mixed profile for concurrent ingestion and consolidation.

```sh
ANTFLY_BENCH_HBC_PROCESS_ALLOCATOR=1 scripts/bench/run_hbc_edge_trials.sh "$bin" warm /dev/vda 254:0 8g steady
python3 scripts/bench/summarize_hbc_edges.py warm
```

### Focused HBC results, December 17

Local arm64 Linux containers used four CPUs, 8 GiB and 300 read IOPS.
The synthetic mixed fixture appended 24,576 128-dimensional rows to 4,096
rows with mapped, cold source vectors. These are single observations
subject to host load. The last column includes 64 queries after reopening.
Edges means only `ANTFLY_EXPERIMENT_SCAN_EDGES=1` on the same PR binary.

| Engine | Inserts/s | Fragmented / consolidating / published search p95 (µs) | Checkpoint ms | Device reads in checkpoint | Reopen + probes ms |
|---|---:|---:|---:|---:|---:|
| main 81daa532bd | 1,587 | 335 / 329 / 329 | 2,302 | 666 | 2,425 |
| PR 96fbeced33 | 2,273 | 204 / 217 / 192 | 2,222 | 658 | 3,332 |
| PR with edges | 2,278 | 209 / 249 / 193 | 84 | 9 | 817 |
| v0.3.x 084bf3bf51 | 2,250 | 413 / 468 / 323 | 2,322 | 666 | 2,424 |
| PR d2fb6fc910 | 2,279 | 563 / 263 / 227 | 2,288 | 658 | 3,317 |
| PR with edges | 2,279 | 296 / 288 / 275 | 127 | 9 | 827 |

All six returned the same ordered digest `e7906771abc533b0`.
Both PRs regressed on reopening at default settings. Under a separate
160 MiB cap, every stress run hit the memory limit without an OOM kill.
The main PR with edges had one 2,356 ms checkpoint under pressure.

With the historical SMP allocator, median published p95 over four steady
trials per arm moved from 195.5 to 190 µs on main and 199 to 235.5 µs on
the backport. In a search-only backport diagnostic, anonymous RSS grew
from 48,196 to 350,276 KiB between 2,048 and 32,768 requests. A change
to an unused environment variable also changed this behavior. The process
allocator stayed near 34,728 KiB. Both reported 23,228,360 live bytes
before and after each loop and zero after close. This isolates sensitivity
to allocation and process layout without establishing the cause.

For the 1,536-dimensional public sample above, both PRs returned 1,580
of 2,560 exhaustive top-ten hits after maintenance. Immediate reuse gave
1,578 (−0.078 percentage points, paired 95% interval −2.227 to +2.031).
Refining half the old rows gave 1,560 (−0.781 points), outside the
provisional 0.5-point budget. Exact routing with inherited codes recovered
all baseline hits and order. Each arm preserved its own order through
publication, settlement and restart. These 256 queries cannot establish
noninferiority of approximate routing.

With the server process allocator, the steady profile ran four times
per arm in alternating order on each branch. Each trial verified its
ordered result digest. The table shows medians with scan edges off → on.

| PR | Checkpoint reads | Checkpoint ms | Reopen + probes ms | Published p95 µs | Published CPU µs/query |
|---|---:|---:|---:|---:|---:|
| 96fbeced33 | 658.5 → 9 | 2,196 → 96 | 3,324 → 828 | 201 → 215 | 161.57 → 166.21 |
| d2fb6fc910 | 658.5 → 9 | 2,190 → 87 | 3,320 → 823 | 209 → 222 | 164.86 → 169.13 |

The p95 increases of 7.0% and 6.2% exceeded the original point-estimate budget.
The timing samples alone cannot attribute this difference to edge hints.
Even before the delta checkpoint, fragmented p95 moved −7.6% on main
and +16.4% on the backport. Keep scan edges experimental. Under the interval rule below, these small screens are inconclusive.

### Randomized checkpoint retention comparison

Use a fresh results directory for each engine binary. Run one series at
a time on a Linux Docker host. The paired profile uses the steady workload,
the process allocator, four CPUs, 8 GiB and 300 read IOPS. Each container
creates its own 4,096-row index and adds 24,576 synthetic 128D rows.

```sh
ANTFLY_BENCH_HBC_PROCESS_ALLOCATOR=1 scripts/bench/run_hbc_edge_trials.sh "$bin" paired /dev/vda 254:0 8g paired
python3 scripts/bench/summarize_hbc_edges.py paired
```

The runner fixes the order before dispatch. Ten pairs start with retention
enabled and ten start with it disabled. Each arm of each pair has 16,384
warm searches per phase. The statistic is the median trial p95 with
retention divided by the median trial p95 without retention, minus one.
The checker resamples whole pairs 10,000 times within each order, preserving
the balance between orders. The reported percentile interval estimates
variation across trials on this host. Query repetition within a trial adds
no independent trials. Require both the measured regression and the upper
endpoint of the 95% interval below 5% before considering promotion. A
failed gate can indicate insufficient precision. Check recall, memory and
sustained ingestion independently before changing defaults.

The Linux writer can exclude up to 32 MiB of clean pages per output file
from discard. In the tested configuration the flag affects the initial
full checkpoint as well as the delta. It changes neither score calculation
nor the ordering of candidates. Earlier phases can therefore reflect
initial checkpoint effects. Concurrent host work can also affect timings.

For attribution, use a binary built with the seed override and run
`scripts/bench/run_hbc_edge_isolation.sh "$bin" isolate /dev/vda 254:0`.
The driver applies `ANTFLY_BENCH_HBC_SEED_EDGES` before attaching the
resource manager, waits for the initial checkpoint to publish, then restores
the experiment setting. Compare live bytes with anonymous memory after
insertion, repeated search and publication. These diagnostic runs are
excluded from timing comparisons.

The December 17 local Linux arm64 comparison used ReleaseFast at
96fbeced33 and d2fb6fc910. All 80 trials verified the same ordered digest
after reopening. An unrelated build shared the host and the isolated
diagnostic compiled at low priority during part of the backport series.
These are fixture measurements. The insertion rate excludes the later
checkpoint and the workload has no concurrent ingestion reader.

| Median per arm, off → on | Main PR | Backport PR |
|---|---:|---:|
| Checkpoint reads | 658 → 9 | 659 → 9 |
| Checkpoint ms | 2,194 → 83 | 2,179 → 74 |
| Reopen and 64 probes ms | 3,322 → 820 | 3,326 → 822 |
| Published p95 µs | 212 → 214.5 | 197 → 199.5 |
| Published p95 change, paired 95% | +1.2% [−3.48%, +8.25%] | +1.3% [−1.49%, +11.64%] |
| CPU per published search, paired 95% | +0.6% [−1.22%, +3.76%] | +1.5% [−1.08%, +3.40%] |
| Inserts/s | 20,143 → 18,938 | 22,888 → 19,965 |
| Insert rate change, paired 95% | −6.0% [−12.77%, +5.58%] | −12.8% [−17.74%, +5.39%] |
| Batch write p95 ms | 8.75 → 10.12 | 7.72 → 9.33 |
| Anonymous MiB before delta | 99 → 153 | 101 → 119 |

Neither branch cleared the warm latency gate. The data are consistent
with no warm regression and also with a regression larger than 5%.
Keep the flag off by default. The archived 178,816-insert shipping run
at bd24056990 is an interrupted PR run. It cannot supply the base
branches' complete throughput, convergence or restart baselines.

The main-branch byte-counting diagnostic ran once per combination.

| Initial retention | Delta retention | Anonymous KiB after inserts | Anonymous KiB after publication | Delta reads |
|---|---|---:|---:|---:|
| Off | Off | 102,948 | 101,576 | 658 |
| Off | On | 102,940 | 101,624 | 9 |
| On | Off | 107,868 | 105,648 | 658 |
| On | On | 107,872 | 105,664 | 9 |

All four reported 41,366,352 live bytes through the driver allocator
after inserts, 45,606,856 after fragmented search, 27,539,110 after
publication and zero after close. The extra anonymous memory tracked
the initial checkpoint. Its magnitude differed from the timed build.
Allocation layout may affect this result. Retaining only the delta
edges preserved the reduction in reads in this fixture. A subsequent
delta would itself precede more inserts in sustained operation, so this
diagnostic alone cannot establish the cost over multiple checkpoints.

### Repeated ingestion with delta-only scan edge retention

The optional Linux policy `ANTFLY_EXPERIMENT_DELTA_SCAN_EDGES=1` retains
scan metadata only when the streaming worker writes an ordinary delta.
Full rewrites and consolidations keep their existing cache policy.
Keep `ANTFLY_EXPERIMENT_SCAN_EDGES` disabled to isolate this change.
The two policies use the same per-file bound. The writer decides locally
without mutating a shared resource manager. The default remains off.

Build the isolated benchmark on the engine revision being evaluated.
Use the correct Linux target for the Docker host.

```sh
bin=$(HBC_BUILD_TARGET=aarch64-linux-musl OPTIMIZE=ReleaseFast \
  scripts/bench/run_hbc_quick.sh HEAD | sed -n 's/^binary=//p')
scripts/bench/run_hbc_cycle_recall.sh "$bin" quality
scripts/bench/run_hbc_cycles.sh "$bin" cycles /dev/vda 254:0 screen
python3 scripts/bench/summarize_hbc_cycles.py cycles
```

The screen runs four balanced randomized pairs. Use `repeat` and a
fresh directory for 20 pairs. The initial full checkpoint contains
4,096 rows. Each of three rounds appends 8,192 more rows in batches of
128 and publishes a delta. While inserting, an independent reader
must continue returning the previous round's ordered results. During
checkpoint construction the reader verifies the new results. Require
all three durable sequence boundaries, correct row counts, unchanged
order at publication and reopening, equivalent output sizes and proof
of retention only for the intended checkpoint type. A separate untimed
run checks 256 ordered results per round and exhaustive cosine recall@10
after publication, forced maintenance settlement and restart. The timed
test measures publication of successive deltas. It does not measure
automatic consolidation of a full base under simultaneous writes.

The fixture uses mapped 128-dimensional synthetic vectors, bypasses the
external vector cache and keeps search effort at 0.50. Read counts are
container device counters shared by the writer and concurrent reader.
The first insert round precedes the first delta. Report the last two
rounds' combined rate separately to capture any deferred cost. The
combined rate including checkpoint time divides inserted rows by the
sum of insertion and checkpoint intervals, excluding separate search
probes and restart. Peak memory includes kernel file cache.

Require fewer checkpoint reads and less than 5% regression in overall
insertion rate, subsequent insertion rate and published search p95 at
each boundary. The short screen uses point estimates. The repeated run
requires the relevant endpoint of each paired 95% bootstrap interval to
clear the same threshold. Check serving during insertion and publication,
write latency, memory and reopening independently before promoting.
For the next scale trial use `--arm delta_scan_edges` and compare against
`shipping` on the same server binary with `--policy delta_scan_edges`.
The comparison flags any reported scan edge retention outside deltas.

### Interpreting the 5% budget and deciding whether to scale

For repeated comparisons, express latency regression as on/off minus one
and throughput regression as one minus on/off. Compare each metric's
paired 95% interval to +5%. An interval entirely below the limit passes.
An interval entirely above it demonstrates a regression on that fixture.
An interval touching or spanning it is inconclusive. Short screens only
supply point estimates and remain inconclusive. No read saving also
precludes promotion. The edge and cycle summaries exit 0 for a pass,
2 for an inconclusive result and 1 for a confirmed regression or an
invalid run. A malformed receipt raises an error. Check each interval
individually. The intervals do not control simultaneous coverage across
all metrics or establish effects on another workload.

An inconclusive result can justify a larger experiment. Review absolute
latency, CPU per query, peak memory, serving under load, throughput through
catch-up and recovery together. Never promote a setting solely because an
experiment lacked enough precision to detect a regression. Ordered result,
durability and isolation checks remain mandatory.

### Delta-only results on the three-cycle fixture

Local arm64 Linux ReleaseFast measurements used the writer setting with
the same full checkpoint policy in both arms. We ran 20 randomized pairs
on main PR revision 10d8e34450. The backport c52e6fa470 ran a separate
four-pair screen. Both used the process allocator and concurrent readers.
Numbers below are medians of per-trial values, off → on.

| Measure | Main PR | Backport screen |
|---|---:|---:|
| Insert rows/s | 5,624 → 14,233 | 5,802 → 15,085 |
| Rows/s in cycles two and three | 4,147 → 12,282 | 4,212 → 13,090 |
| Rows/s including checkpoint intervals | 2,719 → 12,891 | 2,757 → 13,764 |
| Device reads during insertion | 990 → 177 | 990 → 177 |
| Total checkpoint time, ms | 4,677 → 149 | 4,679 → 155 |
| Last-cycle write p95, ms | 96.36 → 14.33 | 97.89 → 15.04 |
| Search p95 during last insert cycle, µs | 89.5 → 96 | 82 → 97.5 |
| Search p95 during last checkpoint, µs | 223 → 234.5 | 206.5 → 236.5 |
| Warm p95 after last checkpoint, µs | 215 → 219 | 202 → 224 |
| Reopen plus 64 probes, ms | 2,721 → 721 | 2,722 → 723 |
| Peak cgroup MiB | 170.4 → 164.2 | 169.0 → 161.4 |

Main's aggregate checkpoint reads fell from 1,423 to 14. Segment output
stayed at 18,262,170 bytes. The insertion gain was +153.1% with a paired
95% interval of +118.4% to +175.2%. Warm p95 after publication changed
by −1.1% [−9.1%, +5.1%], −0.8% [−12.3%, +7.6%] and +1.9% [−11.0%,
+15.0%] across the three cycles. All three latency intervals are
inconclusive. Final published CPU/query changed by −0.7% [−6.4%, +4.2%].
The host also ran unrelated build work. The duration of concurrent
serving differs because checkpoints complete much sooner with retention.

All four quality runs matched ordered digests at each of the three
publication boundaries. Publication, settlement and restart each gave
134/2,560 exhaustive top-ten hits on this synthetic sample. This tests
preservation of rankings under a storage change. Assess absolute recall
on real embeddings. The results support an exploratory 1M + 250K run
with a matched shipping control. The default stays disabled.

### Isolating foreground write pacing

Compare `--arm delta_write_slice` with `--arm shipping` on the same
instrumented binary and seed. Use `vdb_compare.py --require-matched
--device 253:16 --policy delta_write_slice shipping delta_write_slice`
on the matched VM. Leave scan retention off in both arms.

An ordinary delta worker can yield for 50 ms before a 4 ms work slice.
The experimental arm reduces that pause budget to 4 ms while only writes
or their quiet interval are observed. A waiting read takes priority over a
query, and either takes priority over a write. The worker samples pressure
again after each sleep. Overdue and forced workers keep their own rules.

The worker attributes actual sleep intervals to the pressure immediately
before sleeping. These counters include admission and reader preparation.
They overlap existing stage measurements. Do not add them to build time
or interpret residual wall time as disk wait. Check that both trials had
write pressure and successful delta workers actually took shorter pauses
only in the experimental arm. Compare throughput through catch-up,
ordered results, skipped arrivals, read and write tails and restart.
A reduction in intentional sleep alone does not justify a default change.

For a local pressure reproduction, run from the repository root.

```sh
for setting in 0 1 1 0; do
  OPTIMIZE=ReleaseFast ANTFLY_BENCH_HBC_WRITE_PRESSURE=1 \
    ANTFLY_BENCH_HBC_CYCLES=3 ANTFLY_EXPERIMENT_DELTA_WRITE_SLICE=$setting \
    bash scripts/bench/run_hbc_quick.sh HEAD 24576 mixed local memory 256
done
```

This holds a foreground write lease during each delta checkpoint. It
exercises the scheduling signal without a second concurrent WAL writer.
The search loop checks the ranking during publication. Compare all three
`quick_cycle end` hashes and the reopened hash across runs. Check
`quick_pressure` for actual shortened slices and compare the sum of
the three delta `quick_checkpoint` build times separately from sleep.

A local arm64 screen at 154e20ba8f yielded the following totals.
Other compilation ran concurrently. All three ordered hashes agreed
across the four trials, and reopening preserved the final hash.

| Trial | Shortened slices | Write sleep (s) | Delta builds (s) |
|---|---:|---:|---:|
| Control 1 | 0 | 4.195 | 4.573 |
| Short 1 | 90 | 0.406 | 1.955 |
| Short 2 | 84 | 0.382 | 6.713 |
| Control 2 | 0 | 4.910 | 5.367 |

The second short trial spent 5.655 s finishing its first delta. This
measurement includes several operations and cannot isolate sync latency.
The screen confirms the policy changes time spent yielding. It leaves
total checkpoint time and concurrent serving performance inconclusive.

### Cold checkpoint selection on public embeddings

Use a fresh Linux container for each observation. Substitute the guest
device and its major and minor numbers where needed. Use a Linux target
matching the guest architecture. The driver reads 28,672 training vectors
and 256 test queries. The extractor counts training rows above 4,096,
even when the benchmark starts at 25,600.

```bash
set -euo pipefail
out=$(mktemp -d)
uv run --with pyarrow --with numpy python scripts/bench/hbc_real_prefix.py \
  "$DATA/shuffle_train-00-of-10.parquet" "$DATA/test.parquet" "$out/sample.f32" --inserts 24576
HBC_QUICK_DIMS=1536 HBC_BUILD_TARGET=aarch64-linux-musl OPTIMIZE=ReleaseFast \
  bash scripts/bench/run_hbc_quick.sh HEAD 3072 mixed bypass mapped 2048 | tee "$out/build.log"
bin=$(sed -n 's/^binary=//p' "$out/build.log")
for profile in nodes cold-nodes small-delta-nodes layouts layouts-quality layouts-window; do
  bash scripts/bench/run_hbc_cycles.sh "$bin" "$out/$profile" /dev/vda 254:0 "$profile" "$out/sample.f32"
  case "$profile" in
    layouts-quality) continue ;;
    layouts-window) python3 -B scripts/bench/summarize_hbc_nodes.py "$profile" "$out/$profile" "$out/layouts" ;;
    *) python3 -B scripts/bench/summarize_hbc_nodes.py "$profile" "$out/$profile" ;;
  esac
done
```

The first two profiles apply three increments of 8,192 rows to 4,096
initial rows. Only the second evicts checkpoint files. The remaining
profiles start with 25,600 rows and add 1,024 rows three times, in
batches of 128. They set leaf size and branching factor to 168, use
boundary reranking, width 1,008 and epsilon 7. Keep comparisons within
one profile because the geometry and update fraction both change.
All profiles use four-bit cosine HBC, 1,536 dimensions and effort 0.50.

The node profiles compare ordinary patches, budgeted direct writes and
WAL node caching in forward and reverse order. The layout profile runs
delta, full, full, delta. The window profile reuses those same delta
controls and checks for actual grouped reads. It requires the same
executable, sample, ordered probe results and delta output size.
Run quality separately to compare exhaustive cosine recall@10 and the
ordered IDs of all 256 queries after each publication, final maintenance
and reopening. The quality run keeps data resident and checks for ordering
changes from the fragmented view. It contributes no latency samples.

Before each timed cold checkpoint the driver synchronizes and evicts
only the disposable index's current immutable posting files and verifies
absence with mincore. This leaves other caches intact. Physical reads
include concurrent searches in the same cgroup. The output/WAL ratio
measures logical segment bytes per sealed WAL byte. Device bytes written
are reported separately. Throughput including checkpoint time divides
insert count by capture plus checkpoint time, excluding the seed, cache
setup, separate query probes and reopening. These short comparisons
identify bottlenecks. Two observations per policy cannot qualify defaults.

On a local 4-vCPU, 8-GiB Linux VM at 300 read IOPS, engine e265f37202
produced the following total checkpoint reads across three large increments.

| Policy | Without eviction | With eviction | Cold checkpoint time (s) |
|---|---:|---:|---:|
| Ordinary delta | 1,526 | 14,092 | 47.48–48.15 |
| Budgeted direct nodes | 1,524 | 13,397 | 45.02–45.33 |
| Cached WAL nodes | 1,526 | 13,425 | 44.62–44.63 |

The ordered probes agreed. Under eviction, caching increased capture reads
from 2,090–2,103 to 2,265–2,281. Direct writes added 108,608 logical bytes
over three checkpoints. Neither result establishes a sustained throughput
win. The without-eviction checksum list was recreated from the six retained
logs after the original runner failed at finalization. Treat those results
as diagnostic.

### Broad mutations in small batches

The small-increment node screen on the same engine reproduced the cliff.
The two control trials spent 66.53–68.12 of 75.02–75.46 checkpoint seconds
in quantized base lookup. The six trials sustained 36.94–37.40 inserts/s
including checkpoints. Neither node optimization addressed the main cost.

The layout screen used engine ac9c323bcb and the same benchmark driver
for both arms. The public sample SHA-256 was
`3840495efad2296b1aba3729b6f4d979198a89898a3e8f93a68bfcf12304d248`.
The increments changed 231/236, 238/249 and 254/259 scan keys relative
to the node count. Even though each batch added only about 4% more rows,
the checkpoint touched almost the entire tree. Each run sealed the same
8,705,946, 9,684,044 and 9,086,680 WAL bytes. The harness explicitly
requested each layout. The automatic WAL trigger has a separate size gate.

| Across three increments unless specified | Delta | Full |
|---|---:|---:|
| Device reads during checkpoints | 22,521 | 1,297 |
| Checkpoint seconds | 75.27–75.56 | 4.29–4.30 |
| Segment output bytes | 104,320,649 | 99,193,641 |
| Inserts/s including checkpoints | 36.94–37.12 | 351.77–355.12 |
| Final ingestion search p95 (ms) | 2.03–5.61 | 1.64–1.65 |
| Final pre-checkpoint search p95 (ms) | 1.73–1.89 | 1.66–1.75 |
| Final checkpoint search p95 (ms) | 1.74–1.90 | 1.72–1.93 |
| Final published search p95 (ms) | 1.59–1.88 | 1.53–1.56 |
| Reopen and search (s) | 3.01–3.02 | 0.90–0.91 |
| Peak cgroup memory (MiB) | 911–913 | 901–933 |

All four trials preserved the ordered probes at each boundary and after
reopen. In the separate quality run, the two layouts produced identical
ordered IDs for all 256 held-out queries at each boundary. Both had
2,557 of 2,560 hits against the exhaustive cosine cutoff (99.88%
recall@10) after the last publication, after maintenance and after reopen.
The repeated physical counts support testing broad rewrites at
scale. Search times are descriptive. The trials shared a host with other
builds and have too few independent repetitions for a 5% regression test.

To compare another engine build against the same window runs, use the
same sample and driver, rerun only the `layouts-window` profile into a
new directory and pass that directory as the last argument below.

```bash
python3 -B scripts/bench/summarize_hbc_nodes.py layouts-window \
  "$out/layouts-window" "$out/layouts" "$out/candidate-window"
```

This mode requires a distinct candidate binary. Both candidate runs must
use the same public sample, match the ordered hashes and preserve sealed
WAL and output sizes in each cycle. Keep both binary hashes with the
results and review the engine diff before attributing any difference.

On the same build as the layout screen, grouping quantized patch reads
reduced the ordinary delta's 22,521 reads to 2,681–2,687. Checkpoint
time fell to 8.86–8.87 s, with 194–196 inserts/s including checkpoints.
The reduction in operations came at the cost of more data transferred
(97,845,248 versus 92,700,672 bytes). Full rewrites read 6,963,200 bytes
and still finished sooner. These are cgroup reads during checkpoints.
They include searches and exclude eviction, initial loading and the
separate post-publication probes. They do not measure total storage
traffic over a production migration.

The isolated-leaf extension at d8f986736d produced 2,691–2,698 reads,
8.85–8.89 s and 191–195 inserts/s with identical ordered probes and
output sizes. Both versions issued 30 positional windows and grouped
11 delta reads per run. The broad fixture shows no additional benefit
from handling isolated leaves. A focused test checks that a single cold
leaf uses one bounded read, rejects a corrupt payload and falls back to
mapped access on a warm prefix. Sparse device performance remains open.

### Separating checkpoint installation from cold search

The original cycle driver ran searches on the thread that installed
the checkpoint. A query that straddled worker completion delayed publication
and disappeared from the consolidation latency distribution. This happened
in all three localized delta checkpoints in the initial screen. In that
run the first query was still reading when each worker finished. Discard
that screen for timing. The earlier broad screen also used the original
driver. Keep its observations separate from the pinned-reader series.

The current driver retains a query snapshot before dispatching the worker.
A separate reader compares each result to the expected ranking, including
a search that finishes after the new generation is installed. The driver
stops admitting searches on this reader after installation and waits for
the in-flight query before starting the next phase. The report distinguishes
these measurements.

- `to publication ms` sums dispatch through installation.
- `reader drain ms` sums the remaining time to join the reader.
- `checkpoint ms` includes both intervals, setup, scheduling and reporting.
  Device counters span the whole interval, including the reader.
- `through publication/s` uses capture plus installation time.
  `incl checkpoint/s` includes the reader tail as well.

Report query counts alongside p95 and maximum. A phase with one slow
search demonstrates a stall but cannot estimate population p95. Reuse
controls only within the same driver and sample identity.

To reproduce a localized append workload, use the same public sample,
binary and device as the broad test. Each new row is a normalized sum
of one of 16 existing vectors and 1/16 of an independent suffix vector.
The default leaves all queries unchanged. The second file applies the same
transformation to held-out queries to probe the updated clusters. Both
fixtures contain exactly the same training rows. Run each device test
in a separate slot.

```bash
for mode in hot near; do
  args=()
  if [[ "$mode" == near ]]; then args+=(--cluster-queries); fi
  uv run --with numpy python scripts/bench/hbc_locality.py \
    "$out/sample.f32" "$out/$mode.f32" --audit "${args[@]}"
  bash scripts/bench/run_hbc_cycles.sh "$bin" "$out/$mode-quality" \
    /dev/vda 254:0 layouts-quality "$out/$mode.f32"
done
for profile in layouts layouts-window layouts-refill; do
  bash scripts/bench/run_hbc_cycles.sh "$bin" "$out/hot-$profile" \
    /dev/vda 254:0 "$profile" "$out/hot.f32"
done
python3 -B scripts/bench/summarize_hbc_nodes.py layouts --localized "$out/hot-layouts"
for profile in layouts-window layouts-refill; do
  python3 -B scripts/bench/summarize_hbc_nodes.py "$profile" --localized \
    "$out/hot-$profile" "$out/hot-layouts"
done
```

For the public prefix above, one original query reached any inserted
row in its exhaustive top ten. The three increments contributed 3, 1
and 0 hits respectively. All 256 near-cluster queries reached inserted
rows, with 804, 798 and 787 hits from successive increments. Neither
sample had a tie at rank ten. This coverage audit measures the exhaustive
reference set. Report the two ANN recall measurements separately.

The localized report rejects a cycle that changes at least 75% of scan
keys relative to the visible node count. The refill comparison also
requires matching binary and sample digests, mutation breadth, sealed WAL
sizes, output lengths and ordered results for each layout. The refill flag
requests bounded reads for verified posting pages after eviction. Its
presence alone cannot establish savings. Compare device operations,
transferred bytes and warm serving on the same inputs.

### Pinned-reader layout results and recovery control

The public 1,536-dimensional fixture started with 25,600 vectors and
inserted three batches of 1,024 vectors in groups of 128. Each run used
four CPUs, 8 GiB and 300 read IOPS. Two trials per layout compared the
same input and executable (SHA-256 prefix `7f216c39d96e`). The delta,
full, full, delta sequence preceded two windowed delta trials. The driver
evicted the posting bases before each checkpoint. Times and device reads
sum the three checkpoints. The last column counts concurrent searches
across all three intervals in each trial.

| Updates | Writer | Installation (s) | Reader drain (s) | Device reads | Searches |
|---|---|---:|---:|---:|---:|
| Broad | Delta | 74.92–74.93 | 0.004–0.019 | 22,526–22,530 | 43,867–50,110 |
| Broad | Full | 4.25–4.27 | 0.041–0.046 | 1,297 | 551–623 |
| Broad | Windowed delta | 8.90–8.91 | 0.021–0.022 | 2,689–2,707 | 4,151–4,299 |
| Localized | Delta | 16.34–16.54 | 12.09–12.29 | 8,632–8,650 | 3 |
| Localized | Full | 27.53–27.84 | 0.79–1.12 | 8,525–8,701 | 7–9 |
| Localized | Windowed delta | 6.14–6.52 | 17.59–17.79 | 7,229–7,292 | 3 |

The ordered probes matched within each workload. For broad updates,
the full writer emitted 99.19 MB versus 104.32 MB for deltas. Localized
updates reversed that comparison (99.33 MB versus 20.06 MB). Each
localized windowed cycle still had one slow search, reaching 8.41 s.
Early publication alone therefore overstates the benefit to serving.
The closed-loop reader issued more queries during long checkpoints.
Device reads include that work. These small samples guide checkpoint
selection experiments and cannot establish a steady-state latency gate.

Use the separate `layouts-wal` profile to isolate recovery. It creates
one full segment and two deltas, retains the last 1,024 committed inserts
in the WAL, captures all 256 ordered top tens, evicts the three segment
mappings and simulates interrupted teardown. The WAL itself may still be
cached. The `wal_reopen` interval ends before the verification searches.
The driver checks durable, applied and searchable progress, row count
and every ordered result after recovery. The batched arm must exercise
a positional read or a delta hint. A hint counts requested work only.
Compare device counters separately.

```sh
bash scripts/bench/run_hbc_cycles.sh "$bin" "$out/recovery" \
  /dev/vda 254:0 layouts-wal "$out/hot.f32"
```

`ANTFLY_EXPERIMENT_WAL_PATCH_READS=1` allows each recovery lane to
allocate up to 1 MiB of scratch for cold immutable quantized entries
(four lanes maximum). Small or warm isolated entries use the existing mapping.
Verification still authenticates every privately read payload. This
switch leaves live suffix publication and checkpoint selection unchanged.

To test whether the patch windows complement refill of evicted postings,
reuse the three verified localized profiles from the same executable.
Run only the two missing combined trials.

```bash
bash scripts/bench/run_hbc_cycles.sh "$bin" "$out/hot-combined" \
  /dev/vda 254:0 layouts-combined "$out/hot.f32"
python3 -B scripts/bench/summarize_hbc_nodes.py layouts-combined --localized \
  "$out/hot-combined" "$out/hot-layouts" "$out/hot-layouts-refill" \
  "$out/hot-layouts-window"
```

The report groups trials by the refill setting. Within each group the
last two rows use patch windows. Compare both installation and reader
drain, then inspect per-cycle search counts, maxima, device operations
and warm latency. Treat identical ordered results and checkpoint boundaries
as prerequisites for interpreting timing differences.

### Refill costs and sampling

The combined trial above reduced checkpoint-interval reads to
1,700–1,807 and raised throughput including reader drain to 274–287
inserts/s. Plain localized deltas reached 95–96 inserts/s. Combined
runs read 84.08–85.14 MB versus 35.72–35.79 MB. They completed 8 and
117 searches versus 3 in each control, so the byte counts describe the
entire concurrent interval. The slowest reader in each combined run
took 1.81–2.32 s versus 9.91 s in the controls. The separate near-cluster
quality pair found 2,465 of 2,560 exhaustive top-ten hits (96.29%) in
both layouts, with the same ordered results after publication, maintenance
and reopen.

The refill path can pay for a residency syscall in both planning and
scoring. Test `ANTFLY_EXPERIMENT_SAMPLE_POSTING_RESIDENCY=1` together
with `ANTFLY_EXPERIMENT_REFILL_EVICTED_POSTINGS=1` to sample the first
four eligible probes in each pass and one in sixteen thereafter. A
detected eviction restores per-entry checks for that pass. Missed hints
can increase demand faults. Verification, scoring and visibility stay
on the ordinary read path.

```bash
bash scripts/bench/run_hbc_cycles.sh "$bin" "$out/sampling" \
  /dev/vda 254:0 layouts-sampling "$out/hot.f32"
python3 -B scripts/bench/summarize_hbc_nodes.py layouts-sampling \
  --localized "$out/sampling"
```

The six delta trials used a single executable and the order control,
refill, sampled, sampled, refill, control. Each pair preserved all
ordered probes. Throughput includes checkpoint and reader drain.
The warm column is the final 2,048-query phase in each trial.

| Policy | Reads | MB read | Inserts/s | Warm p95 (ms) |
|---|---:|---:|---:|---:|
| Control | 8,640–8,655 | 35.7–35.8 | 95.1–95.4 | 1.673–1.880 |
| Refill | 4,084–4,182 | 88.2–88.6 | 174.3–177.0 | 2.115–2.755 |
| Sampled refill | 3,944–4,326 | 87.6–89.2 | 178.1–179.8 | 1.771–2.090 |

Two trials per policy cannot establish the 5% steady-state gate.
Keep these optional pending a larger paired comparison.

### Checking WAL replay independently

The per-entry trial read exactly 33,673,216 bytes on the broad input
and 3,579,904 on the localized input in every run. It took 3.716 s
versus 3.709–3.715 s for broad controls and 0.303–0.305 s versus
0.303–0.307 s for localized controls. There was no repeatable win.
The cross-worker alternative, `ANTFLY_EXPERIMENT_WAL_PAGE_PLAN=1`,
orders page hints by immutable segment and offset before workers start.
Each wave can plan up to 32,768 ranges, with 1 MiB per hint and 64 MiB
of requested page coverage. A process admits only one speculative wave
at a time. Other callers continue demand replay. Singleton pages use
demand reads. Compare each experimental arm
with its own same-binary control.

```bash
for profile in layouts-wal layouts-wal-plan; do
  bash scripts/bench/run_hbc_cycles.sh "$bin" "$out/$profile" \
    /dev/vda 254:0 "$profile" "$out/sample.f32"
  python3 -B scripts/bench/summarize_hbc_nodes.py "$profile" "$out/$profile"
done
```

The recovery report checks the input, immutable segment sequence and
eviction receipts, the active optimization after eviction, and the
post-reopen ordered digest. It separates measured device reads from
hinted byte counts. Each executable compares all returned IDs with
the in-process pre-interruption result before emitting that digest.

The initial single-wave planner at `754a1eabe3` retained the same byte
counts and ordered IDs on both inputs. Broad recovery took 268–272 ms
with 83 device reads versus 3,714–3,719 ms with 1,124–1,128 reads.
Localized recovery took 206–212 ms and 69 reads versus 310 ms and
115 reads. These are HBC reopen measurements. They exclude the server,
transaction recovery and query execution. Large-log wave boundaries
and the effect of simultaneous recovery still require device testing.

### Planning delta checkpoint reads

The Linux trial `ANTFLY_EXPERIMENT_CHECKPOINT_PAGE_PLAN=1` plans reads of
immutable patch dependencies before serializing the next batch of keys.
It scans at most 512 keys per batch with an 8 MiB hint budget. Each hint
covers at most 1 MiB. The writer still resolves and verifies the original
values in order. Contended planners leave reads to normal resolution.
This opt-in trial excludes direct node writes, patch windows and compaction.

Use separate output folders for the broad and localized inputs.

```bash
bash scripts/bench/run_hbc_cycles.sh "$bin" "$out/plan" \
  /dev/vda 254:0 layouts-plan "$out/sample.f32"
python3 -B scripts/bench/summarize_hbc_nodes.py layouts-plan "$out/plan"
bash scripts/bench/run_hbc_cycles.sh "$bin" "$out/local-plan" \
  /dev/vda 254:0 layouts-plan "$out/hot16.f32"
python3 -B scripts/bench/summarize_hbc_nodes.py layouts-plan "$out/local-plan" --localized
```

The standalone report checks the two planned runs between same-binary
controls for matching ordered results, identical checkpoint boundaries
and output sizes, and a pinned reader during publication. It requires
hint activity in every cold candidate cycle. Count device reads from the
cgroup separately from accepted hints. Warm pages can require no hints.

For the retained snapshot, compare `shipping` and `checkpoint_plan` with
the same witness scheduling mode. The comparator requires activity on
published deltas, lower total quantized lookup time, fewer device reads
per inserted row through both ingestion and validation, and less than
5% additional written bytes per row. Also inspect checkpoint coverage,
serving skips, memory, recovery and post-maintenance recall. The trial
does not switch on WAL replay planning.

The broad Linux fixture at `e594078cc2` ran two controls bracketing
two trials with the same ReleaseFast binary at 300 read IOPS. Across
three batches of 1,024 additions to 25,600 vectors, checkpoint time
fell from 75.12–75.57 s to 6.07–6.24 s and checkpoint device reads
from 22,530–22,536 to 1,834–1,847. The four runs read 92.73–92.82 MB
each during checkpoints and produced 104,320,649 encoded bytes each
with matching ordered digests. Quantized lookup fell from 66.54–66.55 s
to 2.21–2.24 s. Ingestion including checkpoints rose from 36.6–37.2 to
210–225 rows/s. The simultaneous closed-loop reader completed fewer
queries during shorter checkpoint phases. This experiment cannot
establish sustained server throughput or the warm latency gate.

### Separating publication and reader completion

Use the verified `layouts-plan` folder as the reference. The follow-up
runs only the combined arm twice. This adds
`ANTFLY_EXPERIMENT_REFILL_EVICTED_POSTINGS=1` and
`ANTFLY_EXPERIMENT_SAMPLE_POSTING_RESIDENCY=1` to checkpoint planning.

```bash
bash scripts/bench/run_hbc_cycles.sh "$bin" "$out/combined" \
  /dev/vda 254:0 layouts-plan-refill "$out/hot16.f32"
python3 -B scripts/bench/summarize_hbc_nodes.py layouts-plan-refill \
  "$out/local-plan" "$out/combined" --localized
```

For the broad case use the original sample and its matching plan folder
and omit `--localized`. The comparator verifies binary and sample identity,
ordered results, WAL boundaries and output sizes. The `publication_io`
object sums device reads, bytes and instrumented durations for the
checkpoint with a pinned reader and the first and repeated search waves
on the successor. It excludes insertion, CPU-only loops between samples
and process restart. The checkpoint duration includes the old reader
finishing after publication. Report installation and drain separately.

On Linux arm64 at `e594078cc2`, each cell below spans two runs on the
same 300-IOPS device. Combined trials followed both reference trials.

| Input | Policy | Stage sum (s) | Device reads | MB read |
|---|---|---:|---:|---:|
| Broad | Control | 77.70–78.01 | 23,318–23,326 | 176.83–176.86 |
| Broad | Planner | 8.70–8.80 | 2,623–2,636 | 176.86–176.91 |
| Broad | Planner and sampled refill | 8.86–9.15 | 2,582–2,599 | 176.84–176.90 |
| Localized | Control | 32.37–32.56 | 9,746–9,779 | 100.11–100.25 |
| Localized | Planner | 27.99–28.00 | 8,407–8,411 | 101.63 |
| Localized | Planner and sampled refill | 7.98–8.16 | 2,411–2,466 | 100.23–100.47 |

On localized input the planner installed three successors in a combined
2.77 s, then the fixture spent 21.39 s draining readers. Sampled refill
reduced drain time to 4.40–4.88 s. Checkpoint-stage reads alone grew
from 37.24 MB to 86.72–86.95 MB because the first successor search
needed fewer bytes. Refilling helped the localized case most. Broad
runs took slightly longer than planning alone. These runs predate the
extension of refill to mapped delta directories. Neither policy is a
shipping default.

### Stressing WAL replay boundaries

Run the `layouts-wal-short` profile with the same commands as
`layouts-wal-plan`. It compares the normal planner to a shortened
256-record limit compiled into the fixture only. The comparator requires
one wave in both references and multiple waves in each stress run.
The transaction log, checkpoint segments, byte limits, verification
and resulting ordered IDs must match.

On the broad input at `7416b4d4e5`, forcing 22 waves took 2.16–2.22 s
and 652 reads versus 0.31–0.42 s and 82 reads for one wave. Each read
33,673,216 bytes in total and recovered the same top ten for 256
queries. Small waves reduce grouping opportunities. Keep the normal
65,536-record ceiling with earlier stops at the byte and range budgets.
This stresses the owner handoff independently of large-log capacity.

### Keeping delta scan metadata within budget

Compare `shipping`, `delta_scan_edges` and `delta_reserved` using
`--policy delta_reserved`. The last arm reserves scan directory edges
only during delta output. The 32 MiB limit is unchanged. Require a larger
share for directories, faster preparation per directory, fewer device
reads and matching ordered results. A positive total hint count can
hide zero directory coverage. The comparator flags this with
`no_directory_edges_retained` in the unreserved arm.

On the retained 1M snapshot the first two delta checkpoints of the
`e60fc83a19` delta-only run each spent 33,554,432 bytes on earlier
records and zero on scan directories. In the second checkpoint, opening
8,506 latest directory rows took 242.93 s of 265.06 s of reader setup.
The counter measures exclusion from cache discard. Actual residency
and the benefit of reservation still require a device comparison.

### Checking mapped delta refill through consolidation

Run the isolated ReleaseFast binary on each input in a separate output
folder. The harness compares ordinary deltas with checkpoint planning
and sampled refill for both the base and mapped delta directories.

```bash
bash scripts/bench/run_hbc_cycles.sh "$bin" "$out/quality-refill" \
  /dev/vda 254:0 layouts-quality-refill "$out/sample.f32"
```

Three append boundaries must preserve all ordered top-ten IDs across
publication. At the last boundary the driver scores 256 queries against
exhaustive cosine search with ties at the cutoff. It finishes pending
maintenance, checks a single consolidated segment at the final durable,
applied and searchable sequence, and repeats the oracle after both
settlement and restart. The comparison checks every query's hit count
and ordered digests across both arms. This is an untimed correctness
test. The separate evicted-page trial establishes the refill I/O cost.

The following diagnostic compares two pairs of combined runs per input
before and after applying the mapped reader settings to delta directories.
The binaries changed from `e594078cc2` to `0268ef976e`. Both used the
same samples, checkpoint sizes, WAL boundaries and ordered digests. This
cross-build comparison also includes changes to recovery wave scheduling.
The WAL planner was disabled in these tests. The table uses the same three
publication and successor search stages as the earlier combined trial.

| Input | Mapped directories with refill | Stage sum (s) | Reads | MB read |
|---|---|---:|---:|---:|
| Broad | Base | 8.86–9.15 | 2,582–2,599 | 176.84–176.90 |
| Broad | Base and deltas | 7.99–8.49 | 2,431–2,445 | 176.82–176.88 |
| Localized | Base | 7.98–8.16 | 2,411–2,466 | 100.23–100.47 |
| Localized | Base and deltas | 6.73–6.85 | 2,041–2,069 | 99.77–99.89 |

The stage sum spans three cycles with concurrent readers. The separate
eight-query OfficeQA cold-wave target measures one scheduled request
wave through the public API.

Use `layouts-quality-cold` with the same arguments to force the disputed
paths. The ordinary quality run can encounter a fully resident working
set and legitimately issue zero hints. The cold run drops the synced
checkpoint files once before each checkpoint and again after a first
search has verified the published reader. Across all three boundaries
this yields 15 segment eviction receipts. The driver requires the same
ordered IDs after eviction and the harness requires nonzero planning
activity at each candidate checkpoint. Compare the resulting query
scores with the corresponding warm quality run. This diagnostic evicts
only disposable fixture files and leaves the system page cache intact
for other workloads.

The Linux ReleaseFast fixture at `519b63853b` matched the ordinary delta
control after forced eviction at every boundary. On the broad input,
both recovered 2,557 of 2,560 exhaustive neighbors. On the localized
input with queries drawn near the changed clusters, both recovered
2,465 of 2,560. Ordered digests and per-query tie-aware hit counts
matched through consolidation and restart, including the corresponding
warm runs. This verifies correctness on 28,672 vectors, without measuring
concurrent throughput or qualifying a shipping default.

### Planning around direct node writes

A checkpoint can spend up to one sixteenth of its WAL prefix, capped
at 64 MiB, on uncached base nodes of at most 8 KiB each. When both
`ANTFLY_EXPERIMENT_NODE_PATCH_BUDGET` and
`ANTFLY_EXPERIMENT_CHECKPOINT_PAGE_PLAN` are on, each lookahead window
uses a private copy of the remaining allowance. This avoids requesting
immutable patch bases for nodes expected to be written directly.
Only serialization consumes the real allowance. A difference in cache
residency between planning and serialization can change advice efficiency
but cannot change which values are eligible to be encoded.

Run these commands with a fresh output directory for each input. Add
`--localized` to the summarizer for localized mutations.

```bash
bash scripts/bench/run_hbc_cycles.sh "$bin" "$out/quality" \
  /dev/vda 254:0 layouts-quality-direct "$sample"
bash scripts/bench/run_hbc_cycles.sh "$bin" "$out/timing" \
  /dev/vda 254:0 layouts-direct "$sample"
python3 scripts/bench/summarize_hbc_nodes.py layouts-direct "$out/timing"
```

Keep the binary and input identical in both commands. Both arms use
checkpoint planning and sampled refill. Only the candidate enables
direct writes. The correctness run checks the published plan against
actual advice, each predecessor and successor eviction, and direct bytes
against the individual checkpoint budget. The timed run reverses arm
order for its second pair. Match all WAL boundaries, changed key counts
and ordered results. Allow output sizes to differ across policies and
compare those bytes with the reads and time for both checkpointing and
the first two successor search waves. A reduction in node lookup time
alone cannot qualify the change.

### Classic delta reader inheritance

Use `--policy classic_inherit` with `shipping` on the same executable,
seed and observation schedule. This enables only
`ANTFLY_EXPERIMENT_INHERIT_DELTA_SCANS`. A staged append over an identical
immutable prefix can inherit unchanged scan metadata and use captured
logical costs for changed records without an accelerated directory.
The latter requires exactly one appended segment, a matching quantizer
and a cost in the newest relevant overlay. Restart recomputes costs.

Require both paths to run. Report time in reader block preparation and
scan admission per logical record, including inherited and captured
records. Also require fewer physical reads per inserted row through
catch-up and through validation, with ordered comparisons available.
Use this comparison separately from directory-edge retention.

For context, three consecutive delta builds on the retained 1M seed
with `delta_scan_edges` at `e60fc83a19` took 1,364, 924 and 1,556 s.
In the last build, staging readers took 301 s, including 210 s opening
6,988 latest rows, 39 s opening 1,865 prior rows and 32 s in scan
admission with 66 resolved costs. The next full checkpoint took 253 s
including 1.8 s of reader preparation. It covered a different WAL prefix
and touched 8,682 keys versus 7,054 in the preceding delta. These
observations identify costs to reproduce. They cannot estimate the gain
from switching policies on identical inputs.

### Direct node comparison and checkpoint dispatch timing

At `356a7a6ad1` the 1,536-dimensional fixture preserved ordered results
and tie-aware recall through restart on both inputs. Each row below
spans two runs, summing the three checkpoint stages and their first
two successor waves per run. The segment bytes exclude the initial
base. Timings include contention with the pinned reader.

| Input | Direct nodes | Reads | Stage sum (s) | Segment bytes |
|---|---|---:|---:|---:|
| Broad | Off | 2,431–2,454 | 8.10–13.62 | 104,320,649 |
| Broad | On | 2,431–2,439 | 9.26–11.03 | 104,517,961 |
| Localized | Off | 1,959–2,014 | 6.48–6.76 | 20,060,354 |
| Localized | On | 1,933–1,947 | 6.36–7.19 | 20,083,842 |

The broad read counts overlap. Localized reads decreased, with no
repeatable latency gain. Keep direct writes experimental. The first
broad control spent 2.60 s and 1.80 s before queueing its first two
delta builds. Attribute that time separately from worker execution.

Use a fresh output path to run the instrumented checkpoint planner
twice without direct writes.

```bash
bash scripts/bench/run_hbc_cycles.sh "$bin" "$out/start" \
  /dev/vda 254:0 layouts-start "$sample"
python3 -B scripts/bench/summarize_hbc_nodes.py layouts-start "$out/start"
```

This profile enables `ANTFLY_EXPERIMENT_CHECKPOINT_START_TIMING=1`.
Each cycle reports `start_ns` matched by sequence and attempt. The
breakdown partitions prequeue time into build-slot lock wait, selection,
metadata, old WAL sync, next WAL creation, CURRENT publication, remaining
seal work, worker setup and time outside the instrumented region. The
synchronous start call may overlap the worker. Adding it to worker time
would double count that overlap. These are end-to-end storage calls,
including filesystem and scheduling waits.

In two local Linux runs of the 28,672-vector fixture, the six delta
starts took 8.0–43.2 ms before queueing. Creating the next WAL and
publishing CURRENT accounted for at least 90% of each interval. The
three ordered result hashes matched between runs and the final hash
survived reopening. Neither run reproduced the earlier multi-second
dispatch delay. These timings do not establish its cause or justify
changing the durability barriers.

The isolated `defer_wide` arm sets
`ANTFLY_EXPERIMENT_DEFER_WIDE_MAINTENANCE=1`. It tests whether gaps
between source batches cause premature WAL seals. With at least half
the nodes changed and 64 to under 128 MiB of WAL, optional idle or
acceleration work can wait up to the previous checkpoint cost (excluding
voluntary yields), capped at 30 seconds from the last source mutation.
Required work, obsolete scan reclamation and full chains bypass this
delay. Compare the trigger mix, checkpoint bytes per insert, serving
skips and time through final consolidation with shipping. Measure the
quiet tail too, since delaying discretionary work may shift cost there.

The comparison joins the first deferred WAL prefix to a successful
worker, handoff and publication by generation, sequence, kind and
attempt. `resumed_layouts.advanced` requires growth in both source
sequence and prefix bytes. `deferred_only` counts postponement without
that evidence. Neither proves a checkpoint disappeared. Use all
checkpoint bytes per inserted row through shutdown, guest writes,
convergence and recovery to assess net savings. A failed, mismatched
or incomplete resumption requires review.

Warm latency comparisons retain submission-order timings for 32 fixed
queries. Each of 10,000 paired bootstrap draws resamples query positions
and keeps all repetitions together across arms. Compare the ratio of the
two nearest-rank p95s. A 95% interval entirely above +5% flags a
regression, entirely below passes, and touching or crossing +5% is
inconclusive. These intervals capture variation across the sampled
queries within a trial. They cannot establish repeatability across runs
or isolate shared device stalls. Keep absolute latency, throughput and
correctness gates separate. Historical receipts without raw samples
retain point-estimate review flags only.

### Isolating witness scheduling

Run `python vdb_revisions.py compare-probes SYNC_ARCHIVE ASYNC_ARCHIVE FULL_SHA`
on two sealed, completed lifecycle trials of the same arm. The binary,
driver, seed, limits, workload and rankings must match. Both receipts
must include actual probe and write intervals. Inspect probe count and
overlap, skipped arrivals and errors alongside both throughput ratios.
Asynchronous probes can skip a dispatch when busy. They also share the
device with writes. Subtracting synchronous probe duration cannot predict
the speedup. A faster writer may simply move time into the final drain.

In `driver_timing.vector_probe_writes`, compare `probe_intervals` with
`writes_fully_inside` and `writes_started_during_finished_after`. The
latter counts each write once against the probe containing its start.
`median_s_after_probe` measures time from that probe's end to acknowledgement
for this subset. Probe windows are clipped to the ingestion interval.

On the 1M + 250K asynchronous trials at `37e6297d2a`, every vector
probe during ingestion overlapped a single write that started during
the probe and finished later. For PR defaults, 54 probes overlapped
900.73 s of writes with a median 267 ms remaining after the probe.
For planned reads, 47 probes overlapped 495.81 s with 283 ms remaining.
Concurrent client dispatch alone cannot establish independent server
progress. Correlate the request intervals with server admission traces
before attributing the wait to serialization or storage contention.

Use `--report-drift` to retain the timings if replacement rankings differ.
Exit 3 with `ranking_match=false` means the ranking check failed. The report
separates queries that changed across restart from queries stable on both
restarts but different between schedules. These timings cannot establish an
isolated probe speedup. A serving mismatch, a missing proof or invalid input
still stops comparison without a report.

This comparison is diagnostic only. Keep the witness schedule fixed for
all checkpoint comparisons and both branch baselines. If a historical
control uses another binary or driver, report its timing separately.

### Validation progress

The driver appends phase, completed count, planned count and elapsed seconds
to `validation.jsonl` during replacement recall, the 32 serving checks on
restart, each effort pass and the post-restart recovery audit. The audit
reports checked rows at page boundaries and records completion only after
the empty terminal page and bitmap check. Updates occur before the first request,
after a completed request when at least 30 seconds have elapsed since the
previous update, and at the end of each pass. These writes happen outside
individual latency timers. Overall validation wall time includes them.
A long request can leave this file unchanged. Use the final receipt for
the lifecycle verdict. The file contains no vectors or document IDs.

The comparison reports the guest validation interval separately from
ingestion and drain. `validation_windows.through_validation` includes
the active-index warm probes, replacement recall and the replacement
warm passes. The intersection with the union of recorded checkpoint
builds is wall time. Device operations, bytes and memory counters include
background work. Missing worker timestamps leave overlap unknown.

For a separate diagnostic trial, `--profile-scans` samples guest counters
around each 32-query window of the replacement recall sweep, including
the final eight queries of the 1,000-query schedule. Inspect
`validation_windows.replacement_recall` in order. The
`recall_by_checkpoint` summary groups requests by whether a recorded build
covered the entire window, part of it, or none of it. Missing timing
evidence yields an unknown group. Each group pools individual latencies
and divides total device counters by the number of queries. Windows
cover different queries, so compare matching offsets across trials before
attributing latency to checkpoint activity.

The same flag samples the priming pass and each of four measured
32-query passes before and after restart. Review scan queueing, leaf lookup, scoring, exact
reranking, major faults, file refaults and physical reads together.
The first pass is labeled priming. All four subsequent passes remain in
the paired p95 interval even if early passes are slower. Profiles and
guest samples can change resource contention. Use unprofiled receipts
for release qualification.

### Isolate the storage scheduler

Use the same binary and asynchronous witness schedule for `shipping` and
`storage_io`, then compare with `--policy storage_io`. This enables the
storage scheduler alone. It tests the combined effect of lane limits,
checkpoint pacing and replay helper scheduling. Each resource manager logs
its first observed replay batch constrained by foreground demand. The
comparator requires an observation between the load baseline and the
pre-validation guest sample. A missing marker leaves exposure unproven.
Compare skipped arrivals and latency during both writes and drain, alongside
time to searchable convergence. This trial cannot attribute a speedup to a
single scheduler mechanism.

### Check for deferred reads

`search_io` adds the selected guest device's counters from the load baseline
through validation to the fresh restart cgroup's cumulative counters through
the last search pass. The first restart witness is counted once. The remainder
includes the serving checks and any effort sweep and warm repeats, including
concurrent background work. Shutdown, the interval between cgroups and the
exhaustive recovery audit are outside these windows. Compare identical search
schedules. Historical receipts without the final sample have unknown coverage.

The `planned_elastic` comparison against `planned_paired` requires fewer
observed reads per inserted row across these windows without increased read
bytes per row. Missing coverage requires review even if checkpoint reads fell.

### Restart audit

Use `--recovery-audit documents` on every arm to scan the replacement
table after the timed restart and search measurements. The audit checks
each expected key exactly once, including the restored seed, and compares
all synthetic fields. Use `--recovery-audit vectors` on final qualification
to compare each supplied embedding with the source as little-endian
float32 bytes using SHA-256. The latter adds up to 160 MB of host-side
hashes and scans the embedding payloads after timing. Record audit time
and guest I/O separately. Both scans precede the second shutdown, so
compare shutdown only between like audit modes. Sample mode retains the
historical witness checks and cannot prove complete recovery. These are
clean-restart checks. Crash recovery requires separate fault injection.

A document audit should not fetch the external embedding stored beside
each primary row. The focused Zig test `primary scan skips external
vectors unless explicitly projected` uses a counting payload resolver.
Before the cursor change a title-only scan resolved the interleaved
embedding once. Require zero resolutions for the title scan, document
count and identity coverage, and one for an explicit embedding projection.
The test checks logical fetches. Measure physical I/O separately on a cold
snapshot. Keep the same binary and audit mode across checkpoint strategies
so a faster audit cannot be mistaken for faster searchable convergence.

### Isolating source-vector open costs

Build `install-source-vector-checkpoint-bench` on Linux. Set
`ANTFLY_BENCH_DENSE_IO_DEVICE` to the scratch device's major:minor and
`ANTFLY_BENCH_COLD_SOURCE=1`. Select the suite filter
`source checkpoint foreground write latency benchmark cold source admission`.
Each arm starts from an empty source store, ingests 20,480 vectors of
1,536 dimensions and checkpoints every 4,096 rows. The first four arms
alternate ordinary, compact, compact and ordinary writers. The fifth
enables metadata only for the last checkpoint, modeling the 80% legacy
share in the retained snapshot. It does not model the full snapshot size.
The fixture requires identical native block digests, the expected number
of covered rows and 32 byte-exact lookups after reopening each arm.

Compare preparation and checkpoint time, cgroup writes and written bytes
before the digest pass. The open phase evicts synced block and metadata
files, then reports device reads and elapsed time at open and through the
lookups. Set `ANTFLY_SOURCE_VECTOR_TARGET_SEGMENT_BYTES=16777216` in
a separate invocation to compare 16 initial shards against 128. This
append-only fixture keeps the initial count. Changing that parameter
does not reshard an existing append-only seed.

For sustained measurements use `--policy source_metadata` with fresh
`shipping` and `source_metadata` trials from the same seed and binary.
The metadata flag affects native vector stores across the process. Existing
seed blocks may lack metadata. Inspect the largest source store's measured
coverage and the device counters through the first lexical and dense
witnesses. Compare checkpoint bytes, ingestion and convergence as well.
Missing coverage or counters cannot establish a restart benefit.

### Final qualification

For final VectorDBBench comparisons pass `--require-vector-audit` to
`vdb_revisions.py compare-bases` and use `--recovery-audit vectors` on
all matched arms. The final comparison marks document-only evidence
inconclusive. Development comparisons default to requiring documents,
and the output records which level was required.

Across revisions, report `faster_searchable_convergence` and
`lower_checkpoint_bytes_per_row` separately against each pinned base.
The rate through catch-up includes ingestion. A partial prefix or different
probe schedule cannot supply that comparison. Compare `warm_p95_pairs`
for the active and replacement indexes. A base without an exposed
consolidation watermark can provide measured warm latencies, while
`consolidation_proven_on_both` remains false. An inconclusive confidence
interval does not establish a regression or a release pass.
The cross-revision gate also checks absolute limits on the candidate.
Require warm p95 below 50 ms at both serving widths, write p95 below
500 ms and the first acknowledged document within strictly less than
two seconds after restart. Apply the same warm limit to replacement
and reopened searches when both trials prove consolidation. A failed
absolute limit remains a failure even when the branch comparison is
inconclusive. A failed replacement probe, unavailable active index
or backwards frontier fails the candidate even if final search succeeds.
Missing evidence of concurrent progress leaves the comparison inconclusive.
A baseline with a failed probe cannot establish a clean comparison.

A single asynchronous probe may still be active at the last readiness
sample. In this case `final_probe_busy` means there was no new dispatch.
Keep the scheduled probes intact. After the lane joins, record the rank
and lexical match from the existing 100-hit replacement check separately
as `post_drain_witness`. Require rank one there. This check cannot
overwrite a failed probe or count toward visibility before consolidation.


### Interrupted checkpoint plans

Build the isolated Linux fixture with the public 1,536-dimensional sample
and a 3,072-row suffix. Use the same device and limits as the layout trials.

```sh
bash scripts/bench/run_hbc_cycles.sh "$bin" "$out/interrupt" /dev/vda 254:0 layouts-interrupt "$out/sample.f32"
python3 -B scripts/bench/summarize_hbc_nodes.py layouts-interrupt "$out/interrupt"
```

The isolated binary interrupts each nontrivial planning window after
its first successful hint. The outside two runs discard the remaining
ranges. The middle two retain unissued ranges within the same 8 MiB
window and skip consumed keys when resuming. Both use the same residency
sampling and refill policy. The report checks interruption counters,
ordered results, checkpoint boundaries and output sizes. Sum the three
checkpoint intervals separately from ingestion and first search.
This fault injection measures the cost of losing a plan. It cannot
estimate how often foreground reads interrupt production checkpoints.

On the broad Linux sample at `83f66cba59`, the three checkpoint
intervals totaled 69.45–69.72 s and 20,849–20,854 reads when dropping
the remaining plan. Resuming took 5.49–5.67 s and 1,675–1,677 reads.
Including the first and repeated search on each publication gave
71.98–72.08 s versus 8.02–8.22 s, respectively. Both transferred about
176.8 MB over those stages. Ordered hashes matched across all four runs
including reopen. This reduced read operations with unchanged checkpoint
output sizes. Write amplification remains a separate measurement.

### Cold delta admission costs

Run the same broad fixture with `layouts-charges` in place of
`layouts-interrupt`, using a fresh output folder. After the third
publication the fixture evicts the four mapped segments before each
of four passes. The outside passes fetch both scan charges from the
singleton directory index. The middle passes use the two u64 values
retained when verifying that index. Each pass checks the same number of
current blocks and hashes the leaf IDs and both charges in traversal order.
The fixture excludes eviction time from the lookup interval and requires
physical reads in each control.

On Linux at `f554c8f62f`, both controls issued 255 reads totaling 1,044,480
bytes each for 255 blocks in 792–809 ms. Both retained passes issued zero
reads in 22–24 microseconds. The two fields add 16 bytes per block slot
before allocation overhead. The benchmark forces eviction and measures
only cost lookup. It leaves the initial validation and subsequent
scoring reads intact. The forced eviction also affects reopen timings,
which should be excluded from restart comparisons.

The updated harness requires the retained passes to exercise production
selection for both filtered and unfiltered scans. With the main engine at
`5594b51f00` each control took 797–809 ms for 255 reads and 1,044,480
bytes. Both production passes issued zero reads in 34–51 microseconds.
All four ID and charge hashes matched. Scoring may still fault in the
same pages. Measure end-to-end latency separately.

### First write after posting publication

```sh
bash scripts/bench/run_hbc_cycles.sh "$bin" "$out/capture" /dev/vda 254:0 layouts-capture "$out/sample.f32"
python3 -B scripts/bench/summarize_hbc_nodes.py layouts-capture "$out/capture"
```

Use the actual device and major/minor pair of the benchmark volume.
The four runs use natural cache state, forced eviction twice, then natural
cache state again. Eviction applies to mapped posting segments before
checkpointing. The page planner stays enabled in all runs. Each round
inserts eight batches of 128 vectors. Compare the first batch of round
three after two publications on the same 28,672-vector fixture.

| Cache treatment | First batch (ms) | Mutation (ms) | Persistence (ms) | Writer major faults | Lifecycle reads |
|---|---:|---:|---:|---:|---:|
| Natural | 1,311 | 726 | 585 | 24 | 3,001 |
| Evict | 10,309 | 2,330 | 7,980 | 174 | 5,287 |
| Evict | 3,456 | 2,335 | 1,121 | 173 | 5,290 |
| Natural | 1,313 | 735 | 578 | 25 | 2,993 |

All four runs wrote 104,320,649 checkpoint bytes and matched ordered
results through reopen. The next seven batches in each round had zero
writer major faults. Forced eviction increases mutation cost, while
persistence varies substantially even at similar fault counts. A first
batch delay remains without forced eviction. These are isolated batch
timings, unsuitable for estimating sustained ingestion throughput.

### Separating mutation and WAL patch costs

On `e4503bbd5a` the ungrouped streaming loop forwards the caller's
profiling clock and counts a routed insert once. Earlier streaming
routing and leaf mutation timers could read zero regardless of work.
The first batch of round three took 9–13 ms routing with natural cache
state, 115–122 ms loading split inputs and 180–197 ms finalizing splits.
Patch preparation took 572–581 ms. The durable append took 5 ms in one
run and 1,254 ms in the other. With forced eviction the same four splits
spent 898–907 ms loading inputs and 600–612 ms finalizing children.
Partitioning took less than 10 ms in both natural runs.

Use `layouts-prime` in place of `layouts-capture` in both commands
above, with a fresh output directory. This keeps normal cache behavior
in all four runs. The two inner runs set
`ANTFLY_EXPERIMENT_CAPTURE_PAGE_PLAN=1`. The planner advises up to
8 MiB per source commit from the first 1,024 sorted keys, skips newer
overlay values and tombstones, and yields to storage read pressure.
WAL encoding, authentication and publication still resolve each base
through the usual path. Advice bytes are separate from device reads.

Check the first batch after each checkpoint and the total across all
24 batches. The routing and mutation counters cover parts of the apply
interval. Split timers nest inside leaf mutation. Persistence includes
patch construction, durable append, handoff, publication and cleanup.
The report matches capture stages by source sequence. It rejects
missing phases and a planned run with no accepted advice.

The Linux run at `9e0de42fac` used 4 vCPUs, 8 GiB and 300 read IOPS.
Times below sum the 24 foreground batches. Lifecycle reads include
the pinned reader, checkpoint, inter-stage queries and reopen.

| Run | Patch preparation (ms) | WAL append (ms) | Batch total (ms) | Ingest reads | Lifecycle reads |
|---|---:|---:|---:|---:|---:|
| Control | 1,686 | 1,817 | 6,635 | 1,109 | 2,994 |
| Plan | 1,533 | 2,918 | 7,560 | 1,068 | 2,953 |
| Plan | 1,521 | 183 | 4,814 | 1,070 | 2,955 |
| Control | 1,679 | 95 | 4,880 | 1,113 | 2,998 |

Each planned run advised 5,603,328 bytes. All four runs read
99,692,544 device bytes, wrote 131,919,872 device bytes and produced
27,476,670 WAL bytes and 104,320,649 checkpoint bytes. Ordered results
matched at every boundary through reopen. Both planned runs reduced
patch CPU-plus-wait time and read count. The spread in durable append
times precludes a conclusion about throughput. This optimization does
not reduce checkpoint write amplification. Keep it opt-in.

### External vector loading during splits

The database registers a transformed batch loader alongside the point
loader. Use `layouts-matrix` in place of `layouts-capture` to compare
the point fallback with the batch interface. Both read the same mapped
float32 file. The callback validates each metadata ID and fills the
requested matrix position using the index transform. This isolates HBC
metadata and transformation costs. The fixture excludes the database
artifact store and source replay session.

With the engine at `3ea4ff091d`, both batch trials loaded 5,368 rows.
Metadata resolution across all batches took 289–390 ms. Reading and
transforming mapped values took 110 ms. In the first batch after the
second checkpoint, split loading fell from 106–113 ms to 16–24 ms.
The point runs spent 4.69–4.79 s in all 24 batches and the matrix runs
spent 4.77–4.87 s. Lifecycle reads increased from 2,988–2,992 to
3,010–3,028. All ordered results and checkpoint sizes matched. The
faster split phase alone does not establish higher throughput.

### Bounding the interval between a delta and an obsolete-scan rewrite

On Wolfspider, `e60fc83a19` with `delta_scan_edges` acknowledged
249,728 of 250,000 additional rows. The following 128-row batch hit
the 180 s read timeout. Its commit status is unknown. The verified
receipt contains 1,951 acknowledged requests with p95 9.40 s and
maximum 131.38 s. Of 31,270 scheduled reads, 5,881 hit the client
limit and zero dispatched requests reported errors. Synchronous vector
probes occupied 9,260.74 s and acknowledged write requests occupied
6,099.80 s before the timed-out batch. This diagnostic cannot establish
the throughput of the asynchronous driver.

Generation 40 spent 1,877.48 s constructing a delta. It installed with
127,623,146 WAL bytes left. An acceleration request for generation 41
started a full rewrite with three deltas and 1,644,994,204 obsolete
scan bytes. The worker overlapped at least 179.97 s of the timed-out
batch, then exited unsuccessfully during teardown. The watchdog fired
in `provider_kernel`. Neither overlap nor the watchdog stage identifies
the blocking call.

Test `--policy defer_obsolete` against the same binary's `shipping`
control. This independent experiment applies only to optional dead
scan reclamation following delta publication. For a tail already in
[64, 128) MiB, the delay starts at installation. For a smaller tail
that later enters this range, the first eligible optional request uses
the most recent source commit since installation as its starting time.
The maximum wait is the preceding build and publication time excluding
voluntary pauses, capped at 30 s. A poll after the deadline consumes
the opportunity without delaying the build. Further writes cannot
extend it. A change of WAL generation, a 128 MiB prefix, or a required
checkpoint bypasses it. Maintenance retains its ordinary opportunity
to retry after the deadline. The timer does not guarantee dispatch.

Require a successful full publication with measurable obsolete scan
debt, a larger prefix and a later covered source sequence than at the
deferred request. Compare output bytes per inserted row, convergence,
search latency, skipped arrivals and shutdown. The delay can amortize
work across source batches. It does not cap a running worker's I/O
or establish recovery from the observed timeout.

### Extending the quiet period under source writes

Use `zig test pkg/antfly-embedded/src/storage/posting_rewrite_window.zig`
from `zig/` to exercise the same scheduling policy without building the
server. The fixture starts at 68,336,604 WAL bytes, the prefix of a
2,124 s full rewrite triggered by obsolete scans in the 1M + 250K
planner trial. Changed scan keys were 5,340 against 10,975 nodes.
Two WAL-triggered full builds in the defaults trial took 26.6 and
29.7 s, with changed-key counts near 90% of the node count. These
observations differ in input, cache state and timing. They motivate
testing whether accumulating more writes reduces consolidation work.

At a synthetic 1 MiB/s with one poll per second and a slow previous
build, the first permitted optional rewrite is at second 0 for defaults,
30 for the fixed policy and 63 for the growing policy. These are dispatch
decisions, not checkpoint or search latencies. Only a committed source
write can renew the quiet period. Stop at four windows in total, each
at most 30 seconds, or when the prefix reaches 128 MiB. Required WAL,
capacity, readiness and explicit requests bypass the delay. Scans and
WAL replay continue to use the current generation.

Run `--policy coalesce_growth` with matched `shipping`,
`defer_obsolete` and `coalesce_growth` receipts. The latter uses
`ANTFLY_EXPERIMENT_COALESCE_OBSOLETE_GROWTH=1` independently of
the fixed delay switch. Require an actual deferral beyond the initial
deadline followed by a full publication at an advanced sequence and
larger prefix. The logged `growth_window_ns` is the extension of the
deadline at that refusal, not elapsed wall time. Require fewer segment
and device write bytes per insert through validation, faster convergence
and unchanged rankings against both controls. Use separate gates for
availability, warm latency and recovery.

### Optional acceleration after reopening a broad WAL

The `37e6297d2a` shipping, planned and broad trials each published a
610,859,844-byte delta at sequence 7819 for a 52,269,102-byte recovered
WAL. That is 11.7 output bytes per prefix byte. The planner run rebuilt
4,353 scan entries and spent 30.36 s of the 33.45 s worker interval
preparing readers. This is an opening cost on the common seed. It does
not measure how many of the following writes could share that checkpoint.

The `coalesce_reopen` treatment sets `ANTFLY_EXPERIMENT_COALESCE_REOPEN=1`.
It allows the first optional acceleration of an existing vector base to
wait for writes when recovered scan keys cover at least one third of
the node count and the initial WAL is in [32, 64) MiB. The quiet period
is five seconds, bounded by 30 seconds from the first deferral. The
ordinary 128 MiB delta threshold and required checkpoints retain priority.
A read-only restart can therefore pay up to five seconds of extra delay
before optional acceleration. Include the cold queries in the comparison.

Screen with `vdb_compare.py --replay-probe` on shipping and treatment
receipts from the same binary and 16,384-insert schedule. Require the
control's published acceleration delta and the treatment's deferred
prefix to match on generation, sequence and bytes. The treatment must
then publish at a higher sequence with more WAL coverage. Repeat with
250,000 inserts and `--require-matched --policy coalesce_reopen` only
after a promising diagnostic. Include physical reads and writes through
validation, checkpoint bytes, convergence, ordered results and restart.
Reject unchanged coverage even when the optional work starts later.

### Charging an obsolete-scan rewrite at the full checkpoint threshold

The matched planned-read run at `37e6297d2a` started full rewrites at
123.7, 83.8, 87.4 and 68.3 MB of WAL. Each followed a delta that left
enough obsolete scan data to warrant rebuilding the base. The last
rewrite emitted 1,489.9 MB. The following acceleration delta emitted
900.0 MB for an additional 84.4 MB of WAL. The effect of combining them
is unknown because a different schedule also changes the available
prefix and the cost of maintaining a longer WAL.

The `obsolete_full_cost` arm uses
`ANTFLY_EXPERIMENT_OBSOLETE_FULL_COST=1`. After a delta leaves measured
obsolete scan debt, an automatic 128 MiB WAL request can already require
a full rewrite. Allow the same bounded growth interval as
`coalesce_growth` until the WAL reaches the existing 192 MiB full
checkpoint threshold. A quiet interval expires within 30 seconds of the
last source commit. The total interval is at most 120 seconds from
arming the first deadline. The 256 MiB promotion threshold, explicit
requests, readiness and capacity work retain priority. Ordinary delta
checkpoints keep their existing threshold.

The standalone `posting_rewrite_window.zig` test uses the last two WAL
volumes with 80 seconds of synthetic uniform arrivals and a preceding
build costing at least 30 seconds. It permits dispatch at second 63
under the growing policy and second 110 under full-cost scheduling.
This reproduces the scheduling decision only. It does not predict
elapsed build time or saved segment bytes.

Use `vdb_compare.py --require-matched --policy obsolete_full_cost` with
`shipping`, `defer_obsolete`, `coalesce_growth`, `obsolete_full_cost` in
that order. A successful full publication must include more WAL bytes
and a higher source sequence than the first refusal in [128, 192) MiB.
An ordinary delay below 128 MiB or a request that wakes without progress
does not exercise the treatment. Check for faster convergence, lower
published and staged bytes per row, lower device writes through
validation and identical ordered results against all three references.
Check replay and restart cost separately before considering a default.

### Checking segment output and device pressure

`checkpoint_bytes_per_row` counts worker handoffs. For instrumented
binaries, `completed_segment_bytes_per_row` counts every finished
worker segment plus direct builds, including files discarded before
publication. The denominator is the inserted suffix. The underlying
`checkpoint_work.segment_output` records installed and unpublished
bytes separately. Direct bytes are a subset of completed bytes.
Ambiguous attempts, missing output counters or unmatched installs
leave totals unknown. A worker that exits before finishing a segment
may still have written partial data. Keep the device counters alongside
the file totals. Neither counts only the logical payload of new rows.

For a quick integration check, run the checkpoint layout binary with
`ANTFLY_BENCH_SEGMENT_ACCOUNTING=1` and
`--suite-filter "native posting row integration survives"`. Pass the
combined stdout and stderr log to `vdb_compare.checkpoint_work`.
With the two trim settings and three distance metrics, the local
fixture observed 791,340 completed bytes, including 96,458 direct
bytes. Of the completed bytes, 776,222 were installed and 15,118
unpublished. These are fixture counts. Do not extrapolate a savings
rate to the retained corpus.

Final cross-revision qualification with `--require-vector-audit`
also requires the candidate's completed segment total. Archived older
bases still provide a lower bound using published bytes. Failure to
beat that bound alone leaves the comparison inconclusive.

For the slowest acknowledged batch and an unconfirmed batch, inspect
`enclosing_io` and `unconfirmed_write_enclosing_io` respectively.
These are whole-device samples bracketing the request. Check the
request fraction, physical reads per second, major faults and pressure
before interpreting latency. The samples can include other writers,
queries and maintenance. Incompatible clocks or absent counters leave
the corresponding evidence unavailable.

### Testing the broad rewrite threshold

`checkpoint_work.delta_threshold_coverage` reports published deltas
by changed scan keys divided by node count. It includes WAL, idle WAL
and acceleration triggers with at least 128 MiB of WAL. It requires a
unique start, successful worker, publication and handoff for the same
attempt, with matching input and output sizes. The report separates
otherwise excluded checkpoints above the threshold. It does not infer
eligibility for a different storage format or predict rewrite costs.

At the 1M + 250K diagnostic checkpoint through sequence 9625 on
`e60fc83a19`, four eligible deltas accounted for 6,069 seconds of
worker time. Two more between two-thirds and 75% accounted for
3,137 seconds. One above 75% was ineligible and took 1,439 seconds.
These durations are sums of worker intervals during a synchronous
diagnostic. The last group includes an acceleration trigger on an
older revision. Recompute the groups for each measured binary.

Generate intermediate breadth by retaining 240 original rows in
each 1,024-row increment and clustering the rest around 16 anchors.
The original rows occupy deterministic positions. The measured key
fraction depends on tree geometry. The fixture leaves queries unchanged.

```sh
uv run --with numpy python scripts/bench/hbc_locality.py "$out/sample.f32" "$out/mix240.f32" --original-per-round 240 --audit
bash scripts/bench/run_hbc_cycles.sh "$bin" "$out/mix240-cut" /dev/vda 254:0 layouts-cut "$out/mix240.f32"
python3 -B scripts/bench/summarize_hbc_nodes.py layouts-cut "$out/mix240-cut"
```

Both layouts use the transformed matrix callback. The two outer
trials run planned deltas and the inner two run full rewrites. Every
checkpoint follows forced eviction and runs with a pinned reader.
Compare the sealed WAL size, changed key count, writer loads, splits
and ordered results at each publication. Include reader completion
and the first post-publication query in lifecycle cost.

On the public fixture with digest prefix `6c23dce54becee99`, the
exhaustive audit found inserted rows in the top ten for 64 of 256
queries, with no ties at the cutoff. The timing loop uses eight queries.
The three rounds changed 158/240, 165/248 and 175/255 scan keys per node
respectively. All three stayed below the current 75% threshold. The
fixture forces the layout independently of the production WAL floor.

| Measure across three rounds | Planned delta | Full rewrite |
|---|---:|---:|
| Time to install (s) | 10.94–11.64 | 14.13–14.23 |
| Reader drain (s) | 2.18–2.19 | 0.13–0.44 |
| Checkpoint output (MB) | 74.33 | 99.17 |
| Checkpoint reads | 3,951–3,973 | 4,345–4,381 |
| Ingestion reads | 1,263–1,278 | 860–862 |
| Insert throughput excluding checkpoints (rows/s) | 580–613 | 738–835 |
| Reopen and search (s) | 2.31–2.41 | 0.80–0.81 |
| Lifecycle reads | 6,950–6,985 | 6,450–6,489 |
| Lifecycle elapsed (s) | 42.13–42.69 | 40.34–40.49 |
| Final warm p95 (ms) | 1.59–1.60 | 1.59–1.67 |

The four runs matched all eight ordered top tens through reopen. Full
rewrites wrote 33% more checkpoint bytes and delayed installation.
Fewer later reads outweighed that delay in this fixture. Its lifecycle
includes 2,048 warm queries per phase and a restart after three rounds.
With two trials per layout, the numbers do not establish a steady-state
latency regression or the best crossover point for sustained writes.
The largest observed search during consolidation exceeded three seconds
in every run. These trials do not qualify either layout for release.

### Testing the first delta on a flat base

Use `--policy flat_base` with `shipping`, `broad` and `flat_base` from the
same binary and seed. The last arm adds
`ANTFLY_EXPERIMENT_FLAT_BASE_REWRITE=1` to the broad rewrite experiment.
It picks a sequential full checkpoint for a WAL-triggered classic delta
with no preceding delta segments, at least 128 MiB of WAL and a changed
key fraction from two thirds inclusive to three quarters exclusive.
The 75% rule still handles broader mutations. No other trigger changes.

The motivating 1M + 250K run at `37e6297d2a` recorded 7,237 changed
scan keys across 9,697 nodes at generation 45. The delta wrote 1,010,043,655
bytes in a 293.6 s worker interval. Node and quantized base lookups
accounted for 110.1 s and 91.3 s, respectively. Reader preparation
took 51.1 s. The previous three full workers with zero preceding deltas
took 70.3–79.7 s and wrote 1.25–1.30 GB each on different prefixes.
These observations motivate a comparison. They do not establish the
time a full worker would have taken on generation 45.

`checkpoint_work.flat_base_layouts` counts only confirmed publications
inside this band. Require a delta in the broad control and a full
rewrite in the candidate, with matching ordered results and faster
searchable convergence. Compare bytes through shutdown to shipping,
including completed output that was never installed. Inspect WAL tail
growth, skipped arrivals, consolidation and cold restart separately.
Older receipts lack the eligibility field and cannot prove exercise.

### Planning cold topology reads for full rewrites

Use the same mixed sample and build the Linux driver with the full
rewrite planner. The outer two runs use ordinary full rewrites. The
inner two enable `ANTFLY_EXPERIMENT_FLATTEN_PAGE_PLAN=1`. The planner
looks ahead at most 256 node IDs and issues at most 8 MiB of advice per
window. It uses the checkpoint overlay to skip superseded base records
and follows outstanding node patches to their backing segments. Reads
and checksums still follow the ordinary writer path.

```sh
bash scripts/bench/run_hbc_cycles.sh "$bin" "$out/mix240-flatten" /dev/vda 254:0 layouts-flatten "$out/mix240.f32"
python3 -B scripts/bench/summarize_hbc_nodes.py layouts-flatten "$out/mix240-flatten"
```

On the same sample at 300 read IOPS, each treatment issued 193 hints
covering 2,957,312 page-rounded bytes across three rounds. This counts
requests to the kernel. The device counters below cover both the worker
and the concurrent pinned reader.

| Measure across three rounds | Ordinary full | Planned full |
|---|---:|---:|
| Topology (s) | 6.32–6.42 | 2.42–2.43 |
| Scan construction (s) | 5.61–5.71 | 6.60–6.81 |
| Directory (s) | 1.78–1.79 | 2.09–2.10 |
| Time to install (s) | 14.04–14.24 | 11.45–11.63 |
| Checkpoint reads | 4,344–4,374 | 3,541–3,617 |
| Full lifecycle reads | 6,447–6,499 | 5,653–5,724 |
| Full lifecycle elapsed (s) | 39.83–40.06 | 36.96–37.47 |
| Inserts/s including checkpoint and reader drain | 168–170 | 197–200 |
| Worst concurrent reader during consolidation (s) | 3.61 | 3.21–3.22 |
| Final warm p95 (ms) | 1.60–1.63 | 1.58–2.01 |

All trials produced 99,173,434 checkpoint bytes and matched the eight
ordered top tens through reopen. The topology savings outweighed slower
scan and directory construction. Write amplification remained 5.53
checkpoint bytes per sealed WAL byte. Each checkpoint overlapped only
4–8 measured queries, and the warm tail varied. Keep the planner
experimental pending sustained measurements.

For a subsequent scale comparison, use `--policy broad_flatten` with
matched `shipping`, `broad` and `broad_flatten` runs in that order.
The third arm adds only the topology planner to adaptive rewrites.
Require hints on a published, eligible full rewrite and lower reads
per row than `broad` through both catch-up and validation. A standalone
staging message cannot establish publication.

### Separating checkpoint work from concurrent serving

Use the same mixed sample as the topology experiment. Both modes keep
the previous snapshot pinned during the full rewrite and run queries
during inserts. The parked mode holds the snapshot without issuing
searches during publication. The active mode runs a closed-loop reader
until installation. Both check the same eight ordered top tens after
publication and reopen. The parked control isolates background work
and supplies no concurrent latency or availability evidence.

```sh
bash scripts/bench/run_hbc_cycles.sh "$bin" "$out/mix240-worker" /dev/vda 254:0 layouts-worker "$out/mix240.f32"
python3 -B scripts/bench/summarize_hbc_nodes.py layouts-worker "$out/mix240-worker"
```

The standalone build samples cgroup I/O counters at five worker
boundaries. Differences cover every task in that cgroup. The outside
bucket includes time before staging, sync, publication and reader drain.
Reject missing boundaries, decreasing counters or totals exceeding the
outer checkpoint interval. Device accounting may lag the issuing call.

With the topology planner enabled on revision `e549b270bb`, the two
parked runs bracketed the two active runs. Totals cover three rewrites.

| Measurement | Parked | Active |
|---|---:|---:|
| Time to install (s) | 3.38–3.41 | 11.44–11.56 |
| Reads during topology | 373 | 690–720 |
| Reads during scan construction | 242 | 1,995–2,002 |
| Reads during vector directory merge | 392 | 610–633 |
| Other checkpoint reads | 33 | 195–308 |
| Checkpoint reads | 1,040 | 3,513–3,640 |
| Lifecycle reads | 3,133–3,143 | 5,618–5,744 |

The excess concentrated in the scan interval. Active searches also
change the duration of that interval and can compete for the same
pages. These measurements cannot attribute individual reads to a
particular thread.

### Planning the full rewrite's vector directory

The next mirrored screen adds 256 KiB read-ahead windows as the base
directory cursor advances. A separate arm also samples posting
residency and refills evicted postings during search. Run on Linux
with the same device, limit and input as the worker experiment.

```sh
bash scripts/bench/run_hbc_cycles.sh "$bin" "$out/mix240-directory" /dev/vda 254:0 layouts-directory "$out/mix240.f32"
python3 -B scripts/bench/summarize_hbc_nodes.py layouts-directory "$out/mix240-directory"
```

Each row covers two runs with active readers and three rewrites per
run. All include topology planning. Times to install exclude reader
drain. Lifecycle totals include ingestion, queries, drain and reopen.

| Measurement | Topology only | Add directory | Add directory and sampled refill |
|---|---:|---:|---:|
| Time to install (s) | 11.44–11.54 | 9.62–9.74 | 3.97–3.98 |
| Reads during scan construction | 1,982–2,010 | 1,980 | 474–500 |
| Reads during directory merge | 622–675 | 125–128 | 75 |
| Checkpoint reads | 3,513–3,541 | 2,961–3,031 | 1,208 |
| Checkpoint read MB | 43.92–44.04 | 43.04–43.30 | 61.71 |
| Lifecycle reads | 5,617–5,647 | 5,069–5,137 | 3,311–3,314 |
| Lifecycle read MB | 139.93–140.04 | 139.05–139.30 | 157.72 |
| Lifecycle elapsed (s) | 37.15–37.54 | 35.53–35.73 | 30.60–30.74 |
| Worst search during consolidation (s) | 3.21 | 3.11 | 0.71 |
| Final warm p95 (ms) | 1.58–1.60 | 1.58–1.61 | 1.64–1.66 |

All ten runs matched on ordered probes, sealed work and output size
(99,173,434 bytes). With a parked reader the directory planner cut
directory reads from 392 to 14 at unchanged checkpoint read volume.
Sampled refill traded about 13% more lifecycle read bytes for fewer
operations on the IOPS-limited device. These changes address read
cost. They leave checkpoint write amplification unchanged. Two runs
per treatment cannot establish the warm latency bound.

For a scale comparison, use `--policy broad_directory` with
`shipping`, `broad`, `broad_flatten` and `broad_directory` in order.
For `--policy broad_refill`, append a fifth run named `broad_refill`.
The latter explicitly enables both posting residency sampling and refill.
On Linux builds with refill on by default, this pair isolates sampling.
Use the `shipping no_refill` scan pair to isolate refill itself. The
checker requires topology and directory advice on the same installed
broad rewrite, matching ordered results, and fewer reads per row
through catch-up and validation than the preceding treatment. It flags
increased read bytes for review. Keep these experiments opt-in until
sustained runs establish the tradeoff.

### Comparing both layouts with posting refill

Reuse the sealed active full rewrites from `layouts-directory`. Run only
the missing planned delta pair on the same mixed sample and binary.

```sh
bash scripts/bench/run_hbc_cycles.sh "$bin" "$out/mix240-cut-refill" /dev/vda 254:0 layouts-cut-refill "$out/mix240.f32"
python3 -B scripts/bench/summarize_hbc_nodes.py layouts-cut-refill "$out/mix240-cut-refill" "$out/mix240-directory"
```

The verifier checks both manifests, the input hash, the changed keys,
node counts, sealed WAL sizes, exact loads, matrix rows, splits and
ordered probes at every boundary. The full rewrite fixture also samples
cgroup counters at worker phase boundaries. The trials ran separately
and the first delta trial had a slower initial warm p95 (3.84 ms versus
1.42 ms for the second). Treat elapsed differences as diagnostic.

| Three checkpoints with sampled refill | Planned delta | Planned full |
|---|---:|---:|
| Time to install (s) | 5.72 | 3.97–3.98 |
| Reader drain (s) | 0.72–0.73 | 0.006–0.030 |
| Checkpoint output (MB) | 74.33 | 99.17 |
| Output bytes per WAL byte | 4.15 | 5.53 |
| Checkpoint reads | 1,965–1,986 | 1,208 |
| Reads through reopen | 4,448–4,461 | 3,311–3,314 |
| Read MB through reopen | 170.47 | 157.72 |
| Elapsed through reopen (s) | 33.31–34.18 | 30.60–30.74 |
| Worst search during consolidation (s) | 0.81 | 0.71 |
| Final warm p95 (ms) | 1.62 | 1.64–1.66 |

At 66–69% changed keys the full rewrite saved about a quarter of reads
and wrote a third more bytes. The delta trials spent 2.22–2.34 seconds
looking up quantized data. The test forces both layouts below the
production WAL floor. Keep the 75% experimental cutoff unchanged until
a sustained test accounts for the later cost of merging deltas. To
isolate sampled refill on the delta path at scale, compare `shipping`,
`checkpoint_plan` and `planned_refill` with `--policy planned_refill`.
On Linux builds with refill on by default, both planner arms refill
evicted postings and only `planned_refill` enables sampling.
The comparator requires published delta advice in both planner arms and
reports read counts and bytes through catch-up and validation.

### Competing for directory retention during checkpoint output

The 1M trial at `e60fc83a19` spent 256.9 seconds preparing scan blocks
during checkpoint 9248. All 32 MiB of the writer's retention budget
went to earlier records. Directory retention was zero. The delta wrote
1,138,279,832 bytes for 175,963,095 WAL bytes. The next checkpoint used a
full rewrite because earlier scans became obsolete.

Use the Linux quick fixture, a 1,536-dimensional sample, and a 3,072-row
suffix. Run with the same device and cgroup limits as the interruption
experiment.

```sh
bash scripts/bench/run_hbc_cycles.sh "$bin" "$out/reserve" /dev/vda 254:0 layouts-reserve "$out/sample.f32"
python3 -B scripts/bench/summarize_hbc_nodes.py layouts-reserve "$out/reserve"
```

Only the disposable benchmark archive applies the test budget. One MiB
for about 250 directories approximates the 32 MiB available for about
8,000 directories. All four runs use checkpoint page planning and delta
edge retention. The two middle runs reserve pages for scan directories.
The outer two spend the same allowance in write order. The comparison
requires identical scan populations, WAL boundaries, segment lengths,
ordered probes and reopen results, plus greater directory coverage in
both reserved runs. Change in coverage alone cannot qualify the policy.

On Linux at `6aa5bd1bb3` the first series gave the following ranges.
The device was capped at 300 read IOPS with 4 vCPUs and 8 GiB RAM.
Each trial covers three checkpoints. The publication measurement includes
the first two search waves after each checkpoint.

| Measurement | Write order | Reserved |
|---|---:|---:|
| Scan block setup | 2.395–2.460 s | 4.07–6.82 ms |
| Publication reads | 2,617–2,623 | 1,898–1,904 |
| Capture plus publication reads | 4,107–4,131 | 3,656–3,667 |
| Reopen and 64 probes | 2.509–2.582 s | 3.056–3.058 s |
| Logical delta bytes | 104,320,649 | 104,320,649 |

The first series lacks reopen device counters. Keep its elapsed time
separate. New runs record `reopen reads`, `reopen open ms` and
`reopen probes ms`. Probe time includes reporting the memory sample.
The sum `capture_publication_reopen_reads` excludes seed construction,
standalone warm timing loops, shutdown and forced eviction.

For new Linux mapped trials, use `lifecycle reads` to compare total
device demand. The continuous `insert_through_reopen` interval starts
after the initial warm-up and ends after the 64 reopened searches.
It includes the three insert rounds, ranking probes, warm loops,
publication, close and reopen. It excludes seed construction and final
teardown. The guest cgroup counters describe I/O charged during that
interval. Delayed writeback can extend beyond it. Compare logical
checkpoint output independently.

The `between stages` counters subtract all disjoint capture, fragmented
probe, checkpoint, published probe and reopen windows from the continuous
interval. This residual includes uninstrumented ranking and close work.
It cannot attribute a read to one of those operations. Concurrent readers
run during insertion and publication, so also report the number of
queries completed in each trial. Do not pool receipts with different
counter coverage.

A repeat with reopen counters on the same sample produced the following
observations. Each row represents a separate run in dispatch order.

| Directory reservation | Capture reads | Publication reads | Reopen and search reads | Open ms | First 64 searches ms |
|---|---:|---:|---:|---:|---:|
| Off | 1,459 | 2,628 | 724 | 10.4 | 2,596 |
| On | 1,764 | 2,153 | 2,154 | 73.5 | 7,638 |
| On | 1,768 | 1,905 | 900 | 72.5 | 2,960 |
| Off | 1,457 | 2,612 | 724 | 5.6 | 2,697 |

All four trials used 760 exact loads after reopen and preserved the
three ordered ranking hashes. The reserved trials saved publication
reads and added capture and reopen reads. The 2,154-read observation
did not repeat. These windows predate the continuous counter. Their
sums overlap across policies, so publication alone cannot justify a
default change.

With continuous counters, the same four-run schedule measured the
following device operations between insertion and the reopened probes.
Both arms used planned reads. The only difference was reservation within
the scaled 1 MiB budget.

| Reserved | Capture reads | Publication reads | Reopen reads | All reads | Checkpoint queries | Elapsed s |
|---|---:|---:|---:|---:|---:|---:|
| No | 1,478 | 2,626 | 724 | 4,828 | 2,164 | 41.98 |
| Yes | 1,785 | 1,898 | 898 | 4,581 | 673 | 42.90 |
| Yes | 1,778 | 1,897 | 900 | 4,575 | 818 | 41.68 |
| No | 1,470 | 2,626 | 724 | 4,820 | 1,736 | 41.97 |

No additional reads occurred between measured stages. Directory setup
fell from 2.30–2.37 seconds to 3.92–4.37 ms, but about two thirds of
the saved publication reads reappeared during capture and reopen.
Total reads fell about 5% at essentially unchanged volume (193.86–193.88 MB).
All four runs emitted 104,320,649 logical bytes with identical ordered
rankings. A shorter checkpoint gives the closed-loop reader less time
to run. The different query counts and overlapping elapsed times
preclude a sustained throughput claim. Keep reservation opt-in.

For a future sustained comparison use `--policy planned_reserved`
with `shipping`, `checkpoint_plan` and `planned_reserved` from the same
binary and driver. The candidate combines the checkpoint planner with
delta-only retention and reservation. It retains the production 32 MiB
budget. Verify the plan actually ran in both planner arms and check
directory setup, guest reads and write amplification against the controls.
Compare restart timing separately. Keep the experiment opt-in.

### Distinguishing a shutdown stall from checkpoint time

On profiled servers the existing `ANTFLY_DB_OPEN_PROFILE=1` setting also
emits `antfly_close` markers. Use `vdb_compare.py` with the retained server
log. In `checkpoint_work`, `close_phases_ms` records completed intervals
by starting phase. Each close attempt has its own ID, including retries.
Overlapping attempts can make the sum larger than wall time.

A watchdog exit reports the supervisor stage, including point opens,
apply joins, registry admission, owner close and outstanding owner waits.
For each interrupted close, `watchdog_exits[].open_close_phases` gives
the last phase and the interval observed up to the watchdog on the server
monotonic clock. Older watchdog records may lack a timestamp. Check
`invalid_close_events` and `unfinished_close_attempts` before interpreting
the timings. Overlap alone cannot identify a blocker. A watchdog exit
always disqualifies a trial, even if all writes were acknowledged.

### Verifying a reusable seed

Before publishing a new seed manifest, the Linux helper hashes the
stopped source twice. On the first pass it flushes each file and asks
the guest kernel to discard its clean pages. This hint cannot force
physical reads through host caches. The manifest requires identical
path, size and content fingerprints on both passes.

Before hashing each restored file, the helper flushes its contents
and requests the same clean-page eviction. This happens before server
startup and outside all timed phases. Each restored copy must
independently match the sealed fingerprint.
If it fails, compare the original source with the manifest before
retrying. Preserve the original hash and failed receipt. A changed
source invalidates reuse. Never update the manifest to accept drift.
A failure before the read cap was established is a setup failure and
cannot contribute throughput, latency or a matched control.

### Attributing checkpoint publication waits

Use `checkpoint_work.publication_costs` to identify the slowest handoff
per layout, trigger and WAL class. The record associates that wait with
the same attempt's build, preparation, installation and segment size.
`no_wal` groups include rewrites that cannot be normalized per prefix byte.
Stage totals are sums across attempts and can overlap in real time.

Capture overlap and rebase intervals describe the wait. They may overlap
each other. Missing or ambiguous blocker records leave the corresponding
fields absent. Never treat a missing overlap field as zero. Unmatched
handoffs remain in the overall published byte count.

For the slowest acknowledged batch, `slowest_acknowledged_write` counts
scheduled arrivals from dispatch up to, but excluding, acknowledgement.
It reports vector witness overlap in driver time and bounds worker overlap
using guest clock samples on each side. Missing brackets leave worker
attribution unavailable. These intervals can overlap and cannot establish
which operation delayed the write. An unconfirmed request is separate.

### Reusing committed posting patches during checkpoint construction

Run `scripts/bench/run_hbc_compose.sh BINARY /dev/vda 254:0 NEW_DIRECTORY`
with a Linux `install-checkpoint-layout-bench` executable. Substitute the
actual block device and cgroup device number for the disposable volume.
The script checks the binary digest and the 300 read IOPS cap. It places
the executable in tmpfs to exclude its delayed writeback. Each process
gets a separate scratch volume, four CPUs, 8 GiB of memory and no swap.
The default synthetic workload starts at 3,840 vectors and appends four
batches of 64 at 1,536 dimensions. Set `ANTFLY_BENCH_SYNTHETIC_DIMS=384`
for a smaller smoke test without the direct arm. The smoke data have
no full replacements.

The test evicts the committed posting files at each boundary. The sealed
WAL can still be resident. Control performs ordinary base lookups. Plan
adds checkpoint page planning. Compose translates successive WAL copies
and literals into one patch relative to the original immutable value.
Direct also skips an optional diff when the WAL contains a full value
equal to the pinned source. It still emits the pinned source bytes.
The ordinary decoder independently reconstructs each published patch
after timing. Every full base and quantized value in the new segment is
also compared with the pinned source. A byte mismatch, changed ordered
result or missing treatment evidence invalidates the comparison.

Two reversed-order Debug runs of fixture SHA-256
`1a681828eced06a70c851fb5ee4dbbb30fe848aeaafaf9a2f7ebc90f43a03df7`
gave these totals across the four checkpoint windows. The fixture used
the full replay index. Subsequent test code indexes just the posting
history needed for patch composition and still validates every WAL frame.

| Method | Device reads | Device bytes read | Checkpoint wall time | Fallback base lookups |
| --- | ---: | ---: | ---: | ---: |
| Control | 4,122 | 16,920,576 | 13.658–13.671 s | 274 |
| Plan | 337 | 16,920,576 | 1.154–1.158 s | 274 |
| Compose | 414 | 1,732,608 | 1.286–1.313 s | 10 |
| Direct | 241 | 1,024,000 | 0.732–0.736 s | 0 |

All eight trials verified 264 patches and ten full values. Ordered IDs
matched across five boundaries and after reopening. Recall was 484/800
against exhaustive top-100 results. The first eight reopened searches
issued 30 reads. Direct spent 194 of its 241 reads preparing readers and
47 constructing and sealing scans. The device allows short bursts.

Each run produced 16,291,661 segment bytes from 2,113,490 WAL bytes.
Quantized scan directories alone accounted for 13,351,788 bytes. These
results support reducing base lookups. They show no write amplification
saving. The test accepts one sealed extent up to 32 MiB, reads it into
memory, and checks the retained segment identity and commit boundary.
Repeating Direct with this reduced index on main and v0.3.x produced
241 reads, the same 16,291,661 output bytes and matching order hashes.
A separate test fits three relevant records alongside 4,096 unrelated
metadata records in an 8 KiB indexing budget. It rejects corruption in
a skipped record as well as a partial commit. The input buffer is outside
this budget. The production
recovery parser retains all records. Neither the fixture nor its reduced
lookup index authorizes WAL trimming or a production policy change.

### Attributing skipped arrivals to checkpoint work

`worker_windows.building.by_trigger` splits complete guest observation
windows by ingestion, drain or the boundary between them. A window must
fit in exactly one worker to receive its kind and trigger. Overlapping
workers and merged intervals across retries fall into `mixed`. Failed
workers count toward interference. Missing device evidence stays unknown.

In the `37e6297d2a` planned-read trial on the public 1M + 250K workload,
377 of 2,021 scheduled arrivals were skipped in drain windows wholly
inside full obsolete-scan cleanup. An additional 153 of 1,224 were
skipped in drain windows inside WAL-triggered delta workers. Across the
entire run 590 skips fell outside checkpoint workers. These are timing
associations. Worker activity alone cannot explain all missed arrivals.

### Checkpoint strategy selection under concurrent load

Keep the synchronous witness comparison separate from the asynchronous
1M + 250K trials. Reuse sealed controls with the same snapshot, executable,
witness mode, workload and device limits. Measure wall time from first
insertion until both indexes are searchable, including drain. Report
consolidation and restart separately.

On PR revision `37e6297d2a` the initial asynchronous measurements were

| Policy | Insert seconds | Drain seconds | Total seconds | Skips / arrivals |
|---|---:|---:|---:|---:|
| PR defaults | 3,264.7 | 707.0 | 3,971.7 | 1,023 / 7,944 |
| Planned checkpoint reads | 2,065.0 | 3,643.6 | 5,708.6 | 1,530 / 11,418 |

Both runs missed arrivals. These single-run measurements cover load and
drain only. The planned run saved time during writes but lost more during
catch-up. The independent controls for adaptive full rewriting and
deferring optional wide work are `broad` and `defer_wide`. If both warrant
combination, run `broad_defer` and use `vdb_compare.py --policy broad_defer`
with shipping, broad, defer_wide and broad_defer in that order. Check for
actual full publications, deferred work resuming with a larger prefix,
matching rankings, faster convergence and lower amplification against
each individual setting. Deferring wide work excludes obsolete-scan
rewrites. Investigate the latter separately with `defer_obsolete`.
A matched diagnostic cannot authorize a default change. Retain the
cross-branch, consolidation, latency and exhaustive recovery gates.

### Identify work that moves across the searchable cutoff

`checkpoint_work.installed_worker_windows` groups published segments by
the worker's execution interval on the guest clock. The load interval
ends at the device sample after the final replacement witness. Workers
that span this point are in `crosses_drain`. Their overlap times can be
measured, but attributing bytes in proportion to elapsed time would
miscount pauses. Compare guest counters separately. Check excluded
publications and the completed segment totals for unsuccessful work.

`worker_windows.saturation.simultaneous_by_worker` starts at the latest
dispatch of the eight requests occupying the client slots and ends at
the skip decision. A single worker must bracket that interval to receive
a specific trigger label. Compare the oldest request age with the time
all eight slots were busy. Simultaneous activity alone cannot establish
which operation caused the wait.

To test whether adaptive full rewrites avoid long delta chains while
planned reads help the remaining deltas, compare four trials from one
binary, driver and seed using the same asynchronous probe schedule.

```sh
python3 vdb_compare.py --require-matched --device 253:16 --policy broad_plan \
  shipping broad checkpoint_plan broad_plan
```

Use the actual cgroup device number for the trial. Require eligible full
publications and nonzero delta planning in the combination. Compare
reads through convergence and validation, checkpoint output, write
amplification, search performance and ranking against both isolated
settings and shipping defaults. Keep earlier driver versions separate.

### Checkpoint policy decision for the 1M + 250K trials

Keep both checkpoint page planning and broad rewrites opt-in. The Linux
trials used the same 1M-vector seed, 250K additional rows, four vCPUs,
8 GiB RAM and two scheduled searches per second. Times include catch-up.
Each cell is one run. The repeat reversed the order of the two arms.

| PR binary | Read IOPS | Default seconds | Planned seconds | Default skips | Planned skips | Default / planned replacement warm p95 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| cc0e21259e | 3,000 | 483 | 543 | 0 | 0 | 209 / 25 |
| cc0e21259e repeat | 3,000 | 618 | 502 | 0 | 0 | 195 / 290 |
| cc0e21259e | 6,000 | 292 | 262 | 0 | 0 | 70 / 21 |
| 13939c9c45 | 3,000 | 637 | 557 | 4 | 0 | 72 / 22 |
| 13939c9c45 | 6,000 | 231 | 235 | 0 | 0 | 22 / 266 |

The last row warrants a repeat with checkpoint activity traced during the
warm sweep. The paired bootstrap in `paired_warm_p95` samples 32 query
positions with four passes kept together. Its interval exceeds the 5%
regression threshold for that sweep. It does not capture run-to-run
variation. After restart the same pair measured 22 / 28 ms and the
interval spanned the threshold. Compare both phases separately.

The deterministic Zig fixture matched all ordered results over eight
queries at five checkpoint boundaries in both orders on both branches.
This checks fixed-boundary storage equivalence. Independently ingested
indexes still differed in ordered results. Broad rewrites improved time
to convergence on the main PR but skipped 8 of 991 arrivals on the
release PR at 3,000 IOPS. Combining both policies skipped 5 of 834 there.

### Screen isolated checkpoint changes before combining them

Run `--policy checkpoint_plan`, `--policy broad` and `--policy defer_wide`
against the same asynchronous shipping receipt. A saving in lookup time
alone cannot qualify a configuration. Each comparison flags unchanged or
slower searchable convergence and unchanged or greater published bytes
per inserted row. Where available, compare all completed segment bytes
as well, including discarded work. A legacy shipping receipt supplies
only a lower bound on this cost. Keep the same checks on `broad_defer`
in addition to its comparisons with both isolated policies.

On the matched 1M + 250K runs at `37e6297d2a`, successful delta workers
accumulated 4,375 s under PR defaults and 1,524 s with planned reads.
Full workers accumulated 680 s and 3,728 s respectively. These are sums
of worker intervals across the trial, including consolidation. They can
overlap foreground work. Compare elapsed time through searchable catch-up
separately. The two configurations produced 11 and 16 checkpoints with
different trigger mixes. These observations do not isolate a causal
effect of planning on full rewrites.

The archived receipts give the following totals for successful handoffs
and the subsequent document audit. The audit ran outside the timed load.

| Policy | Handoff GB | Output / WAL prefix | First document after restart | Audit device reads |
|---|---:|---:|---:|---:|
| PR defaults | 13.04 | 6.30 | 3.57 s | 2,111,278 |
| Planned checkpoint reads | 18.18 | 8.58 | 3.28 s | 2,045,307 |

All 11 and 16 handoffs respectively matched unique positive WAL prefixes.
These ratios measure segment bytes relative to the covered WAL bytes.
Device writes also include other traffic. Both audits recovered all
1,250,000 documents with matching ID digests across 612 pages. Neither
audit checked every vector. Each arm reproduced its own 1,000 ordered
replacement results across restart, but 132 results differed between
arms both before and after restart. This fails the storage-only ranking
gate. A fixed mutation and publication schedule is needed to distinguish
a planner defect from different index evolution during the timed runs.
Neither arm met the two-second restart or zero-skip targets.

### Attribute full rewrite time by trigger

For each group in `checkpoint_work.publication_costs.groups`, compare
`staged_count` with `count` before using `staging_totals`. The totals
include only full builds with one tagged stage and one successful worker
and handoff for the same generation, sequence, kind and attempt. The
byte count must match the installed extent. `slowest_staging` retains the
corresponding build and publication times. Centroid time is nested in
topology and individual scan timings are nested in scans. Older untagged
stage logs still contribute to the overall distributions.

In the two asynchronous trials above, the historical stage logs each
had a single compatible handoff by sequence and output bytes. The four
planned full rewrites matched obsolete-scan triggers, while the three
control rewrites matched two WAL triggers and one acceleration trigger.
The slowest planned staging interval lasted 2,122.55 s, including 613.95 s
in topology and 1,383.19 s in scans. These wall times include pauses.
The differing trigger mix prevents attributing the gap to planned reads
alone. Compare the obsolete-rewrite policy independently and include
eventual consolidation costs even when they fall outside the drain window.

### Planned delta reads with obsolete scan cleanup

In the asynchronous 1M + 250K comparison at `37e6297d2a`, the sum of
`delta_append_ns` fell from 3,832 s across eight deltas to 824 s across
twelve. Full worker build time rose from 680 s to 3,728 s. Those intervals
include pauses and overlap serving. The number of checkpoints and their
triggers changed, so these totals cannot isolate the planner's effect.

First measure the delay policies independently. For the most promising
delay, run its paired treatment with the same binary and seed. Pass
`vdb_compare.py --require-matched --policy` the combined arm name and
the receipt directories in the order below.

| Combined arm | Receipt order |
|---|---|
| `planned_defer_obsolete` | shipping, defer_obsolete, checkpoint_plan, planned_defer_obsolete |
| `planned_coalesce_growth` | shipping, defer_obsolete, coalesce_growth, checkpoint_plan, planned_coalesce_growth |
| `planned_obsolete_full_cost` | shipping, defer_obsolete, coalesce_growth, obsolete_full_cost, checkpoint_plan, planned_obsolete_full_cost |

Reuse matched receipts. A changed binary requires a new baseline. Check
that the planner issued hints on published deltas and that the selected
delay advanced a published prefix. Compare physical read counts and write
bytes through validation against shipping and both isolated treatments.
Require faster searchable convergence, reduced checkpoint amplification
and identical ordered results. Inspect the restart and consolidation
receipts for work displaced beyond the validation interval.

### Cold checkpoint, restart and consolidation interaction

Set `ANTFLY_BENCH_WAL_LIFECYCLE=1` when running `run_hbc_compose.sh`
with the 1,536-dimensional fixture. Start at 3,840 synthetic vectors,
publish three deltas of 64 inserts each, reopen cold, append 64 more and
consolidate. The fixture evicts pages again after the independent patch
audit. Each run checks eight ordered queries at five boundaries, WAL
coverage, zero device reads on warm repeats and the final segment digest.

Two reverse-order passes on local Linux ARM64 Debug with four CPUs,
8 GiB and 300 read IOPS produced the following results.

| Patch source | Scan directories | Segment bytes | Reads | Measured seconds |
|---|---|---:|---:|---:|
| Planned base reads | Immediate | 17,075,850 | 859 | 3.41–3.46 |
| Direct sealed WAL | Immediate | 17,075,850 | 792 | 3.26–3.27 |
| Planned base reads | Deferred | 7,188,159 | 555 | 2.39–2.45 |
| Direct sealed WAL | Deferred | 7,188,159 | 844 | 3.35–3.36 |

The totals sum checkpoint build and publication, cold reopen and cold
query waves. They exclude ingestion, audits and warm repetitions.
Direct WAL reuse with deferred scans spent 1.53–1.54 s preparing scan
admission metadata for delta readers versus 0.31–0.32 s with planned
reads. Reducing base lookups in the writer can shift work into reader
preparation. These are fixture measurements only.

### Reusing scan costs on logical deltas

The experimental logical WAL policy now takes scan costs for changed
nodes from the checkpoint's pinned overlay when the writer actually
omitted the scan directories. This applies only to one segment appended
to the identical immutable prefix with matching dimensions and quantizer.
Missing costs, WAL shadows and reopened readers retain ordinary resolution.
The newest mutation of any scan input shadows older metadata. This
optimization leaves physical scan directory inheritance independent.

Use `ANTFLY_BENCH_WAL_LIFECYCLE=1 ANTFLY_BENCH_COST_PAIR=1` with
`run_hbc_compose.sh` to measure this decision in both orders. The Zig
fixture forces physical resolution in the control, computes each changed
node's cost independently from the published files outside the measured
interval, and checks equality before evicting files for the next probe.
Both arms use the same test-only sealed WAL composer. In each pass,
30, 34 and 36 costs were checked at the three successive boundaries.

| Reader preparation | Physical reads | Bytes read | Scan admission across three deltas | Checkpoint + cold restart + cold search |
|---|---:|---:|---:|---:|
| Resolve from segments | 844 | 15,863,808 | 1.536–1.547 s | 3.36–3.40 s |
| Reuse captured costs | 360 | 13,422,592 | 0.380–0.388 ms | 1.82–1.83 s |

The main Linux ARM64 Debug fixture used binary SHA-256
`433f1de92d13a62a46a6383ccd2dde7e55a2df5b233f97a29e0a0688a8b21c32`.
The captured-cost run on v0.3.x also used 360 reads with the same WAL
cuts, ordered query results and final file digest. One early warm p95
reached 38.7 ms with reuse versus 28.3–28.8 ms in the controls. Two
runs cannot establish warm latency equivalence. These measurements
precede the additional quiet-period accounting below.

For sustained trials, inspect `broad_eligible_layouts.delta` in the
checkpoint report. `logical_captured` and `logical_resolved` count
costs from successful staged workers linked to the same published
logical WAL attempt. Require evidence of reuse before crediting it.
The ordinary shipping policy remains unchanged.

### Separating checkpoint pauses

In each publication group, compare `paced_build_count` with `count`.
`slowest_build` pairs the wall time with the same worker’s recorded
foreground yields when available. In the planned-read run at `37e6297d2a`,
generation 54 spent 44.37 s of 2,124.22 s yielding after admission.
That leaves about 2,080 s outside those yields. The worker used 23.61 s
of thread CPU. The remaining wall time can include disk waits, scheduling
and synchronization. No single cause follows from these counters.

New full builds also snapshot the worker’s yield counter at each phase
boundary. Compare `paced_staging_count` with `staged_count` before using
`paced_staging_totals`. Each phase reports paired `*_pause_ns` and
`*_unpaced_ns` for the same subset. Missing or inconsistent samples
contribute only to the ordinary wall times. A phase pause cannot exceed
its duration, and the sum cannot exceed the worker’s build pauses.
Reader preparation is already included in build wall time. Its pauses
can overlap the build pause counter.

On the shipping PR control at `37e6297d2a`, one broad WAL delta took
1,489 s. Its worker recorded 598 s of query-related pause and 738 s
of combined node and quantized base lookup time. These intervals can
overlap and must not be added together. The original counter included
the 25 ms quiet interval after the last active query. New workers
preserve `query_pause_ns` and also emit `query_quiet_pause_ns` as a
subset. The report subtracts the latter within the same worker to
estimate `query_active_pause` before aggregation. The counters classify
each sleep at its start. An absent quiet counter leaves that split
unknown. Queued reads continue to take priority over both kinds of
query pressure.

### Sealed WAL replay

From `zig/`, run this focused, memory-resident comparison.

```sh
zig test -O ReleaseFast --test-filter 'sealed prefix benchmark' \
  --dep posting_wal -Mroot=../scripts/bench/sealed_replay.zig \
  --dep antfly_hash --dep antfly_platform \
  -Mposting_wal=lib/vectorindex/src/posting_wal.zig \
  -Mantfly_hash=lib/hash/src/mod.zig -Mantfly_platform=lib/platform/src/root.zig
```

The fixture builds eight sealed extents and a committed active tail
(137,388,134 bytes and 66,050 frames). Four runs of each parser in
alternating order measured 32.4–32.8 ms for the previous main parser
and 15.6–15.8 ms for one-pass replay. The release branch measured
32.4–39.1 ms and 15.4–15.8 ms respectively. The control constructs
and drops an index for each extent before parsing the whole stream.
One-pass replay checks the commit boundary, batch and coverage of each
extent, carries ordering across boundaries and builds one index.

Timing covers frame validation and index construction on the local Mac.
It excludes filesystem reads, final replay destruction, posting reader
activation and service startup. The storage path now reads sealed files
directly into their final buffer where the backend supports it. The
separate parser regression compares every active-tail cut with ordinary
replay and rejects truncated sealed extents, mismatched receipts,
damaged checksums and repeated batches.

### Split routing across durable captures

Run from `zig/` with the focused benchmark installed. Use a fresh output
directory on each run.

```sh
bash ../scripts/bench/run_hbc_replay_cuts.sh zig-out/bin/checkpoint-layout-bench .zig-cache/replay-proof
```

Append `extended` to exercise 1,536 dimensions and a 28,672-vector
tree. The tree test requires an internal split to change the parent of
a leaf without changing its payload. For a published code plane, the
pre-batch parent can supersede the published parent only when ordered
membership and centroid bytes still match. Using the published parent
alone caused an extra exact split and changed three of 16 rankings at
22,528 rows. The smaller fixture did not expose this case.

Use `captures` to isolate persistence grouping from routing batches at
the same 4:1 prefix-to-insert ratio as the retained benchmark.

```sh
bash ../scripts/bench/run_hbc_replay_cuts.sh zig-out/bin/checkpoint-layout-bench .zig-cache/capture-pair captures
```

The fixture starts with 8,192 synthetic 128-dimensional vectors and adds
four groups of 512. Each group contains four 128-vector records. The
first negative control disables split-prefix reuse across batches. It
must change leaf placement and at least one ordered top-100 result on
the first suffix. With prefix reuse enabled, compare one durable capture
per record with one per group. Both arms still route records separately.
A second negative control joins routing batches in pairs and must change
at least one ranking. The checker compares every placement and order hash
across arms, verifies the three delta checkpoints and final full rewrite,
and checks each serialized segment's component accounting. The Zig test
also checks the final order on reopen. See `captures.json` for the
individual intervals, including the last full rewrite.

On the local Linux fixture, both branches wrote 2,532,111 logical WAL
bytes across 16 captures and 1,426,334 across four. Both installed
6,220,357 segment bytes. All five placement and ordered-result hashes
matched across the four runs. On main the legacy control changed five
of 16 rankings at the first suffix. With validated prefixes, joining
routing batches changed 15, 16, 16 and 16 rankings over the four suffixes.
These are ordered-result differences, not recall losses. Logical WAL
savings do not establish lower physical I/O or faster convergence on
the capped device.

Local Linux test binaries used four CPUs and 8 GiB of memory without
a device rate limit. Rates below cover only the 2,048 inserted vectors.
Each row is one pair. The first main shared run spent 1.30 s persisting
the final group and 2.48 s building the final segment. The opposite
order did not reproduce those delays. Keep both measurements.

| Branch and order | Individual searchable rows/s | Shared searchable rows/s | Individual including checkpoints | Shared including checkpoints |
|---|---:|---:|---:|---:|
| Main, individual first | 1,733 | 965 | 1,245 | 404 |
| Main, shared first | 1,786 | 2,392 | 1,324 | 1,437 |
| v0.3.x, individual first | 1,608 | 2,738 | 1,158 | 1,789 |

The fixture holds the sequence of 128-vector inserts fixed and varies
how often the replay session finishes. Each suffix contains four records.
`ANTFLY_BENCH_RECORDS_PER_CAPTURE` limits the number of records per durable
capture only in the `records` arm. The `every` reference shares a single
capture across each suffix. The `regroup` negative control also combines
the routing batches, which can change the tree. The checker requires
identical placement and hit order relative to each configuration's own
reference at every cut, with the last ranking checked again after reopen.

The legacy run must reproduce a placement and ranking change on the first
suffix. Disabling four-bit split reuse is an independent diagnostic.
With `ANTFLY_EXPERIMENT_CAPTURE_SPLIT_PREFIX=1`, an append-only batch
temporarily retains the previous membership and revision of changed leaves
within the current source capture. A clean, matching code plane can then
supply the split prefix as it would after publication. A deletion, a
replacement code plane, a row manifest or a failed revision check prevents
this extra reuse. The split path still verifies the prefix IDs, exact
suffix and duplicate-heavy fallback. The temporary references expire on
success and error. No stored representation changes.

Use `hbc_replay_cuts.py --require-costs` to require all twelve suffix
measurements. The searchable interval covers apply, session finish and
persistence. The second rate includes checkpoint build and publication.
Neither rate includes the initial load, exhaustive placement checks,
query probes or restart. WAL prefix and installed segment bytes are
logical sizes. Use device counters separately for physical amplification.

For a sustained comparison, `--policy record_prefix_plan` requires
`shipping`, `record_replay`, `record_prefix`, then `record_prefix_plan`.
Only the last arm adds planned reads. Each of the last two arms must
report resolving an in-capture prefix. This reports eligibility before
the final split checks. The server reports the first occurrence per
index instance. Because the routing choice can change relative to
shipping, retain exhaustive recall validation and the ordered comparison
against shipping. An isolated match between the last two arms alone
cannot qualify new defaults.

### Sharing a durable capture without joining routing batches

Use the standalone worker tests alongside the HBC schedule fixture. From
`zig/`, run

```sh
zig build install-checkpoint-layout-bench
zig-out/bin/checkpoint-layout-bench --suite-filter 'io threaded dense replay slices'
```

Eight journal records with overlapping keys must result in eight separate
apply callbacks. In the unshared control the worker closes eight captures.
With slicing enabled the worker closes one. With checkpoint yielding
enabled and a completion injected after the first callback, it persists
the first record, returns to the scheduler and persists the remaining
seven in a second capture. The test checks callback and token ownership,
session counts and final sequence using the worker's test hooks. The HBC
fixture separately checks the physical WAL and reopened index.

For the sustained diagnostic, reuse the same asynchronous probe schedule,
seed and binary for each arm. The policy determines the required input
order for `vdb_compare.py --require-matched`.

| Policy | Required arms in order | Added behavior |
|---|---|---|
| `record_shared` | shipping, record_replay, record_shared | Share bounded replay slices while retaining record boundaries |
| `record_handoff` | preceding three, record_handoff | Yield at a complete record when a checkpoint finishes |
| `record_shared_prefix` | first three, record_shared_prefix | Reuse validated split prefixes within a shared capture |
| `record_shared_plan` | first three, record_shared_prefix, record_shared_plan | Plan sequential checkpoint reads |

`record_publications` separates ordinary background work from forced
drains. Count only calls that advanced the sequence and confirmed
persistence. Failed attempts can appear in collection and apply counters.
Each shared arm must show an ordinary durable publication with multiple
callbacks. The handoff arm additionally needs a checkpoint yield.
A forced drain alone cannot demonstrate sharing. The item count is the
worker's applied item count, which may include both document and artifact
keys. Use the externally acknowledged row count for throughput.

Compare against the immediate parent and shipping. Keep the same
ordered-result, convergence, consolidation and recovery gates. A lower
publication count alone cannot establish improved throughput or lower
write amplification.

### Reading patched and unchanged base rows together

A full rewrite walks quantized entries by node ID. The patch window
previously stopped at an unchanged row, which a separate reader fetched.
The test-only mixed window can include adjacent unmodified rows in the
same bounded request. Each patch still runs against its authenticated
base, including dependent patches. Each unchanged row must independently
pass the generation visibility check and private entry verification.
Lookahead stops at a root, an override, a missing base or a physical gap.

From `zig/`, use the Linux fixture below with a fresh output directory.

```sh
ANTFLY_BENCH_MIXED_PREFIX=4064 ANTFLY_BENCH_SYNTHETIC_DIMS=1536 \
  bash ../scripts/bench/run_hbc_flatten.sh zig-out/bin/checkpoint-layout-bench \
  /dev/vda 254:0 .zig-cache/mixed-4064
```

Run separate, mixed, mixed, separate. Compare the hash of the installed
segment and ordered results at all five boundaries. Sum scalar and window
reads of unchanged entries to verify equal coverage. Require a single
window to cross between patched and unchanged rows in both treatments.
Exit 2 signals missing exposure.

Local Linux Debug runs used four CPUs, 8 GiB and a 300 read-IOPS cap,
with 32 inserts onto 4,064 synthetic rows.

| Branch | Dimensions | Scan reads, separate → mixed | Full rewrite reads | Full rewrite wall ms |
| --- | ---: | ---: | ---: | ---: |
| main | 384 | 32 → 8 | 63 → 39 | 56–67 → 25–27 |
| v0.3.x | 1,536 | 32 → 10 | 160 → 138 | 413–533 → 309–326 |

Both repetitions matched the listed read counts. On main with 128 inserts
onto 3,968 rows at 384 dimensions the mixed window crossed zero boundaries.
Keep this as a screening experiment. The independent 1M + 250K run must
establish the actual mix of rows before changing production reads.

### Testing cold reader preparation independently

From `zig/`, use the same Linux fixture and scratch volume as the planner
comparison below. Choose a fresh output directory for each build.

```sh
bash ../scripts/bench/run_hbc_replay_cuts.sh zig-out/bin/checkpoint-layout-bench \
  .zig-cache/record-readers readers /dev/vda 254:0
```

Keep the page planner enabled throughout. First retain the directory edges
of new deltas within the checkpoint hint budget. Then enable
`ANTFLY_EXPERIMENT_REUSE_DELTA_PREFIX=1` to reuse a verified prefix of
immutable segments without borrowing scan costs from WAL capture.
Filter-specific loads and builds lacking a compatible prefix continue
through the existing lookup path.

On broad updates every old leaf may be superseded. Count skipped segments
separately from inherited scans. Require zero, one and two skipped prior
deltas on successive cuts, zero captured costs, and the same number of
current and prior directories accounted for at each cut. Check the installed
segment hashes, replay boundaries, routing, ordered results and reopen.
The grouped replay sensitivity control must still detect a difference.

In the local Linux fixture with four CPUs, 8 GiB and a 300 read-IOPS cap,
the three delta cuts produced the following cgroup read counts. The two
branches ran concurrently, so use these measurements for I/O counts only.

| Rows × dimensions | Planner | Add reserved edges | Also reuse prefix | Patch reads in each arm |
| --- | ---: | ---: | ---: | ---: |
| 4,096 × 64 | 144 | 38 | 6 | 31 |
| 2,048 × 1,536 | 74 | 18 | 6 | 32 |

The first three numeric columns cover reader preparation only. The physical
layout and amount written stayed constant. Every earlier leaf was replaced
in this workload, so the saving came from avoiding directory lookups even
when no prior leaf scan was inherited.

For sustained ingestion compare `shipping`, `checkpoint_plan`,
`planned_reserved` and `planned_prefix` with the same seed and probe mode.
Check that delta publication actually exercised the planner and edge hints.
Compare reader preparation time per directory and physical reads per row
through validation against the parent. Include write amplification and
restart. A run that chose full checkpoints throughout cannot demonstrate
prefix reuse. Keep these experiments opt-in pending the sustained gates.

### Focused cold replay and consolidation screen

Use the following from `zig/` on a Linux Docker host. Replace the example
device and major/minor with the scratch volume's actual cgroup device.

```sh
zig build install-checkpoint-layout-bench -Dtarget=aarch64-linux-musl -Dstrip=true
bash ../scripts/bench/run_hbc_replay_cuts.sh zig-out/bin/checkpoint-layout-bench \
  .zig-cache/ratio-screen focused /dev/vda 254:0
```

The synthetic fixture preloads 8,192 vectors and appends 2,048 in
128-row records with 1,536 dimensions and four-bit HBC. It compares the
ordinary delta writer, checkpoint page planning, reserved scan edges and
reuse of the verified reader prefix. Each treatment adds one step to the
previous one. The runner checks the binary checksum and 300 read-IOPS cap.
Use `planner.json` and `readers.json` together. Both include the same planner
run. Each delta has separate device counters for patch lookup, scan and seal,
reader preparation and publication.

The focused screen uses the SMP allocator and runs three schedules. It
retains full checkpoints as the reference, changed replay grouping as a
negative control, and record-preserving delta publication as the treatment.
The regular six-schedule tests still cover the remaining checkpoint orders.
The checker requires an explicit focused marker and a changed ranking in the
negative control. It also compares segment digests, routing, WAL boundaries
and ordered results across arms.

At the same 10,240 searchable rows the driver runs two passes over 16 queries
with a base, three deltas and a searchable suffix, then repeats after the
final full checkpoint and again after reopen. Every pass must match the
reference order. Recall@10 and recall@100 use the exhaustive cosine oracle.
The first pass can warm files before consolidation. Only the delta inputs
have explicit eviction evidence. Treat each p95 as descriptive given the
small sample. Use the concurrent lifecycle and retained-corpus tests for
serving interference, confidence intervals and release decisions.

### Isolating checkpoint advice from replay grouping

Build the Linux checkpoint fixture and run this pair from `zig/` on a
Docker host. Substitute the device and cgroup major/minor for the scratch
volume. The runner needs a locally available Alpine image.

```sh
zig build install-checkpoint-layout-bench -Dtarget=aarch64-linux-musl -Dstrip=true
bash ../scripts/bench/run_hbc_replay_cuts.sh zig-out/bin/checkpoint-layout-bench \
  .zig-cache/record-planner planner /dev/vda 254:0
```

Hold replay at one 128-vector record per capture. Publish a base, three
deltas and a final full segment. Evict all prior segment files immediately
before each delta. Compare the same five publication cuts with checkpoint
page planning off and on. Require positive planner calls and bytes on each
treated delta and none in the control. A warm run with no advice cannot
establish planner correctness. Hash the complete installed extent after
publication outside the timer. Require identical SHA-256 digests, WAL sizes,
leaf assignments and ordered top-100 results at each cut. Reopen and verify
the final rankings. The separate regrouping control must change rankings.

The following local Linux ARM64 Debug runs used four CPUs, 8 GiB and a
300 read IOPS cap. Counts sum the three delta windows from patch construction
through publication. They exclude the full rebuild, searches and recovery.

| Vectors × dimensions | Patch reads, ordinary → planned | Reader preparation reads in each arm | Total reads, ordinary → planned | Bytes read in each arm |
|---|---:|---:|---:|---:|
| 4,096 × 64 | 235 → 31 | 144 | 379 → 175 | 1,708,032 |
| 2,048 × 1,536 | 1,329 → 32 | 74 | 1,403 → 106 | 5,836,800 |

Main and v0.3.x produced the same counts. The planner changed physical requests while leaving serialized output
and rankings intact in these fixtures. The sustained runs varied both
checkpoint triggers and publication boundaries. Their ranking differences
remain unresolved. Keep the sustained ranking gate and measure reader
preparation and final consolidation when evaluating the planner.

### Directory deferral with fixed replay boundaries

From `zig/`, with the focused benchmark installed, run

```sh
bash ../scripts/bench/run_hbc_replay_cuts.sh zig-out/bin/checkpoint-layout-bench .zig-cache/record-chains chains
```

Use a fresh output directory. The `extended` mode also runs these pairs.
The records arm starts with one segment, adds three deltas and rewrites
the full index. Each capture contains one record of up to 128 vectors.
The treatment forces directory deferral on the tiny deltas, bypassing the
production size threshold. The checker reconciles component sizes with
each publication, requires the full rewrite to restore scan directories,
and compares leaf placement and ordered top-100 digests at all five cuts.
The Zig fixture checks the final ranking again after reopening. The
`regroup` negative control must change rankings.

Local Debug runs on both branches produced the following segment totals
for the suffix, including the final rewrite and excluding the common base.

| Synthetic rows × dimensions | Ordinary bytes | Deferred bytes | Reduction |
|---|---:|---:|---:|
| 4,096 × 64 | 1,714,415 | 1,001,957 | 41.6% |
| 2,048 × 1,536 | 9,728,731 | 4,846,058 | 50.2% |

The WAL byte totals matched within each pair. At the third delta the
1,536-dimensional batch of 16 searches took 208 to 233 ms on main
and 207 to 240 ms on v0.3.x (ordinary to deferred). These are single
observations after placement verification, with result checks and hashing
included. They flag a potential cost of reading fragmented postings.
They establish neither steady-state regression nor physical I/O savings.

For the sustained test, `vdb_compare.py --policy record_shared_logical`
takes shipping, record_replay, record_shared, record_shared_prefix and
record_shared_logical in that order. The last pair retains shared captures
and split-prefix reuse. Only the last arm enables logical WAL deltas.
Require actual accelerated WAL publications on the parent, logical
publications with captured costs on the candidate and successful shared
background publications on both. Check physical write savings, read
amplification through validation and ordered rankings against the immediate
parent as well as the ordinary shipping comparison.

### Repeated searches on logical deltas

Run the test-only decoded leaf experiment with the same focused binary.

```sh
ANTFLY_BENCH_HOT_LOGICAL_LEAVES=1 bash ../scripts/bench/run_hbc_replay_cuts.sh \
  zig-out/bin/checkpoint-layout-bench .zig-cache/repeated-chains chains
```

The fixture pins membership and four-bit codes together in the immutable
root's reclaimable patch cache on repeat access. It declines changed WAL
or overlay rows, manifests, required projections and dirty revisions.
The ordinary packed-node fallback stays available on memory pressure.
The probe alternates ordinary and promoted scans in six pairs of 16
queries against the same tree after each publication. Each request must
return the same ordered top 100. The checker requires equal total leaf
coverage, fewer delta fallbacks at each fragmented cut and no residual
benefit after the full rewrite. The first access batch is separate from
the paired timings. These local Debug observations do not measure cold
device reads or establish a release latency bound.

With 1,536 dimensions, promotion avoided 864 fallbacks across the six
batches at the third delta. Median elapsed time for 16 searches moved
from 206.7 to 207.7 ms on main and 203.3 to 202.6 ms on v0.3.x.
An earlier run moved from 218.3 to 217.6 ms and 210.2 to 209.9 ms
respectively. The additional resident copy stays confined to the fixture.
The ordinary path now remembers when opening an immutable root proved
that no row-chunk cursor existed. Overlay writes still check their own
state. Quantized cache accounting includes the extended code and factor
arrays until the last outstanding borrower releases the entry.

### Distinguishing checkpoint pressure from concurrent serving stalls

Use `worker_windows` on the original timed samples. Within each trigger,
divide a pressure counter's delta by its own covered time. Missing counters
contribute neither faults nor time. The `oldest_to_newest_dispatch` breakdown
groups client-limit misses by the checkpoint state bracketing the oldest and
newest dispatch among eight known occupants. Count a set once even if it
blocks multiple arrivals. A dispatch crossing an uncertain clock boundary
stays unclassified. A set whose requests finish within one 500 ms slot is a
candidate for investigating shared blocking. Completion times alone do not
identify a lock.

On the 37e6297d2a adaptive 1M + 250K run, the following intervals were
observed before restart. Arrival attribution uses schedule time. Pressure
and refaults cover the entire container.

| Checkpoint interval | Skips / arrivals | Full I/O pressure | File refaults/s |
| --- | ---: | ---: | ---: |
| WAL full | 0 / 790 | 55.4% | 76 |
| WAL delta | 119 / 470 | 72.3% | 187 |
| Outside build | 138 / 570 | 72.0% | 465 |
| Transition | 49 / 1,294 | 54.8% | 120 |

The remaining 120 arrivals fell outside the clock brackets and none were
skipped. Of 50 distinct saturated sets only one finished within one slot.
The workload and replay phase vary across intervals. These observations
justify tracing the files faulted outside builds before attributing all
misses to checkpoints or enabling a rewrite policy by default.

### Replay workers between interactive reads

Compare `shipping`, `storage_io`, and `query_scope` on the same build and
snapshot with asynchronous witnesses. Use `vdb_compare.py --policy query_scope`
with all three receipts. The second arm bounds replay helpers when an
interactive device request is active or queued. The third adds
`ANTFLY_EXPERIMENT_REPLAY_QUERY_SCOPE=1` to that scheduler. An active query
can suppress speculative replay workers between device requests. An already
claimed vector finishes, and the replay caller continues processing the batch.
The last query exit restores normal fan-out at the next dispatch.

Require a logged reduction from two or three available participants to one
strictly inside the guest-clock bounds for ingestion. The event is sampled
at most once per second per resource manager. It measures dispatch capacity,
not physical reads saved. A quiet workload, missing clock bounds or a log
from recovery alone cannot qualify this policy. Compare ordered rankings,
search skips, foreground latency and time through searchable convergence
against both controls. A lower skip count bought by starving replay would
fail the release criteria. The policy is disabled by default.

### Replay pacing under a read IOPS cap

Build the focused Linux binary using `zig build install-cold-storage-tests`
from the Zig workspace with the Docker VM's target architecture. Run
`scripts/bench/run_replay_device.sh BINARY NEW_DIRECTORY DEVICE MAJOR:MINOR`
from the repository root. Use a dedicated local Docker device. The script
requires a 300 read IOPS limit on that device and cold reads of exactly
one 4 KiB page per request. It rejects extra device traffic or cache hits
that change those totals. No host cache flush is required.

Eight readers start 500 ms apart. Each retrieves 64 distinct pages with
a 1 ms pause between reads. Concurrent replay retrieves 2,048 different
pages in 32-page batches through the production positional read dispatcher.
The fixture checks the stored page number at each position. It measures
device contention only. It does not execute HBC scoring, apply mutations,
acquire database admission or measure recall.

The final arm adds `ANTFLY_EXPERIMENT_PACE_COLD_REPLAY=1` to `query_scope`.
After a replay request takes at least 2 ms in the read callback, the caller
can yield before its next permit while foreground sessions are active.
The signal expires after 100 ms. At most twelve 8 ms sleeps are requested
per batch. Shutdown bypasses remaining yields. This limits requested sleep
time per batch, and does not bound elapsed time or aggregate apply duration.
For sustained trials use `--policy paced_replay` with shipping, storage_io,
query_scope and paced_replay receipts. Require actual pacing during ingestion
and check replay completion alongside latency.

Two local Linux main fixture runs in opposite orders, 4 vCPUs and 8 GiB,
produced the following timings in seconds. Each concurrent run issued
2,560 reads and transferred 10 MiB. The single-workload control issued 512
reads and transferred 2 MiB.

| Policy | Scheduled wave | Slowest reader | Replay completion |
| --- | ---: | ---: | ---: |
| Readers alone | 3.708–3.711 | 0.211–0.213 | — |
| Shipping dispatcher | 8.468–8.517 | 6.259–6.311 | 8.355–8.411 |
| Storage permits | 7.475–8.171 | 4.473–4.968 | 8.462–8.476 |
| Query-scoped helpers | 6.852–7.009 | 3.448–4.109 | 8.451–8.508 |
| Bounded pacing | 3.863–3.873 | 0.365–0.373 | 8.461–8.465 |

In both paced runs replay had read 664 pages when the readers finished.
Repeating on v0.3.x yielded 8.468–8.475 s with shipping dispatch and
3.794–3.875 s with pacing. Replay took 8.360–8.365 s and 8.464–8.469 s
respectively, with 655–664 pages completed at the paced wave boundary.
The two runs screen for contention and cannot establish a steady-state
throughput bound. Keep pacing off by default pending sustained results.


### Short database replay screen

Use the same 1M seed, driver, binary and 32-query prefix oracle for four
serial runs. The short screen uses 16,384 inserts. Keep the incoming search
schedule active through catch-up. The two-arm command above remains valid.

```sh
rows=1016384
python vdb_prefix.py "$DATA" "$rows" "probe-$rows.json" --replay-probe
for arm in shipping storage_io query_scope paced_replay
do
  python vdb_scale.py --dataset "$DATA" --binary "$BIN" --snapshot seed \
    --arm "$arm" --output "$arm" --rows "$rows" --replay-probe \
    --prefix-oracle "probe-$rows.json" --async-witness --read-iops-device "$DISK"
  python vdb_revisions.py capture --replay-probe "$arm" "saved-$arm" \
    "$REVISION" "$BIN" vdb_scale.py
done
python vdb_compare.py --device "$DEVICE" --replay-probe \
  saved-shipping saved-storage_io saved-query_scope saved-paced_replay
```

Keep enough disk space for all copies or verify and release each disposable
database after sealing its receipts. Review the ordered replacement digests
against both shipping and the preceding arm. The report checks for activation
during ingestion and unexpected treatment events in earlier arms. Missing
activation, insufficient checkpoint overlap and unchanged activation outside
the measured interval cannot establish effectiveness. The archive command
can preserve failed probes. Only completed probes with a successful restart
enter the diagnostic comparison. Release controls reject these archives.

### Separate routing from replay publication frequency

Use the same short replay protocol, oracle and async writer for all four arms.
Reuse the shipping receipt only when the driver, binary, snapshot, workload
and resource limits match.

```sh
python vdb_compare.py --device "$DEVICE" --replay-probe \
  saved-shipping saved-record_replay saved-record_shared saved-record_shared_prefix
```

The direct comparison in `record_contrast` holds source record boundaries
fixed. It compares individual publications with shared publications that
retain the split prefix. Require matching persisted item and callback totals,
fewer publications and identical ordered results before and after restart.
The unprefixed shared arm tests sensitivity to placement drift. A run with
no drift there provides weaker diagnostic evidence. Forced drains contribute
to totals but cannot establish that background sharing ran. Differences
from shipping remain visible even if this direct comparison passes.

These short runs use sampled recovery and 32 queries. They cannot qualify
a default or replace sustained checkpoint and full recovery measurements.

### Interpreting checkpoint output changes

For equal insert counts, `checkpoint_output_vs_shipping` separates the
difference in published bytes into the change in checkpoint count times the
average of the two mean output sizes, plus the change in mean size times
the average count. The effects sum to the observed difference and reverse
sign when the reference and candidate swap. The maximum count that would
beat the reference assumes an unchanged candidate mean. These are accounting
identities. Physical writes, failed builds, and work deferred past catch-up
need separate device and lifecycle counters.

Check `installed_worker_windows.groups` before raising a WAL trigger. Each
group records the peak prefix plus tail and counts at the 256 MiB promotion
threshold and 512 MiB format limit. Neither counter proves a rejected append.
For WAL-triggered work, `additional_promotions_at_fixed_tail` counts builds
below promotion whose unchanged tail plus a 192 MiB prefix would reach it.
This sensitivity check cannot predict tail growth under a different schedule.

### Coalescing consecutive broad rewrites

Run the opt-in `coalesce_broad` arm with matching `shipping` and `broad`
receipts, then use `vdb_compare.py --policy coalesce_broad` in that order.
Use the same build, driver, seed, async witness and device limits for all
three. Compare the result to each control. Historical binaries cannot
establish the effect of this policy.

`ANTFLY_EXPERIMENT_COALESCE_BROAD=1` requires
`ANTFLY_EXPERIMENT_BROAD_POSTING_REWRITE=1`. After a full publication
leaves a nonempty WAL tail, the next automatic full rewrite of a flat
base with at least 75% changed scan keys can wait for a larger prefix.
The first of 192 MiB, five seconds of source inactivity, or 30 seconds
since the first deferral ends the hold on the next scheduling attempt.
The previous tail estimates writes during construction. Require at least
128 MiB or two recent batches of spare capacity beyond that tail and the
192 MiB target. This estimate cannot guarantee that a future burst fits.
Readiness, explicit seals, repair debt and capacity work bypass the hold.

Require successful publication of a larger WAL prefix at a later sequence,
fewer checkpoints and lower published and physical write volume per row
through validation, faster convergence and identical rankings. Inspect
promotion counts and WAL pressure alongside serving, restart and shutdown.
A changed schedule that delays work past the measurement window cannot
establish a reduction in total work.

Run the scheduling model from `zig/` with
`zig test pkg/antfly-embedded/src/storage/posting_rewrite_window.zig`.
It offers 2 MiB/s for 1,024 seconds and accounts for the final seal.
The 75-second worker case models fewer builds at higher peak WAL occupancy.
The 115-second case checks immediate fallback. The 140-second overload
control must exceed the format limit for both schedules. These are
deterministic timing assumptions, not measured server latencies.

## Native Mac comparison

Run on one otherwise idle Mac, sequentially, with pinned ReleaseFast macOS
binaries. Stop timed VM work on the same storage before starting. Use the
same boot, data volume, verified Parquet inputs and driver for every arm.
The server binds to loopback with authentication disabled. Each invocation
creates a new database under its output directory and keeps it after restart.
Allow space for the inputs, all retained databases, WAL and staging files.
Use the same Python dependencies as the Linux driver.

The optional synthetic check exercises ingestion, search, restart and a
full audit of 512 documents and vectors. It uses a separate manifest and
cannot serve as a scale receipt.

```sh
ANTFLY_NATIVE_SMOKE_BINARY="$PR_BIN" python -m unittest test_vdb_scale.NativeTests.test_native_lifecycle
```

For the 2M comparison, set WINNER to the policy selected on the constrained
VM. The PR defaults and treatment must use the same executable. Preserve
the main and PR commit IDs and binary hashes with the report.

```sh
set -eu
python vdb_prefix.py "$DATA" 2000000 "$OUT/oracle.json"
native_trial() {
  python vdb_scale.py --native-macos --dataset "$DATA" --async-witness \
    --recovery-audit vectors --binary "$1" --arm "$2" --output "$OUT/$3" \
    --rows 2000000 --prefix-oracle "$OUT/oracle.json"
}
native_trial "$MAIN_BIN" shipping main
native_trial "$PR_BIN" shipping defaults
native_trial "$PR_BIN" "$WINNER" proposed
python vdb_native_compare.py "$OUT/main" "$OUT/defaults" "$OUT/proposed"
```

Only after reviewing the 2M comparison, use fresh directories at 5M,
omit both `--rows` and `--prefix-oracle`, and use the full dataset oracle.
At 5M the PR control is optional. Pass main and the selected build as
two positional arguments when the selected settings have become defaults.

Review both comparison reports, including skipped arrivals, checkpoint
output per inserted row, throughput through catch-up, repeatable ordered
rankings, recall at each effort, recovery and paired warm p95 intervals.
A confidence interval spanning +5% leaves the regression question open.
A successful comparison command indicates usable evidence, not release
approval. Separate native results from VM results. There are no cgroup or
device caps in native mode. Process-attributed disk bytes and page-ins
come from Darwin proc_pid_rusage v4 and cannot establish device IOPS.
CPU counters use raw Mach time units. Peak physical footprint is sampled
before each shutdown. Load through drain, validation, restart after the
first query and the final exhaustive recovery audit have separate counters.

### Sealed WAL replay at a 4:1 preload ratio

From `zig/`, run
`bash ../scripts/bench/run_hbc_replay_cuts.sh BINARY NEW_DIRECTORY compose /dev/vda 254:0`
with the checkpoint fixture binary and the device for the scratch
volume. This runs three isolated 300-read-IOPS trials of the same
8,192-vector prefix and 2,048 inserts at 1,536 dimensions. Each trial
audits three delta publications before a final full consolidation.

* `planned` computes replacement patches against immutable base values.
* `composed` also plans base reads but reuses sealed WAL operations
  when possible. A full WAL value equal to the pinned value allows the
  writer to skip its optional diff.
* `unplanned` uses the same WAL operations with base read planning off.
  Compare this with `composed` to detect reads issued speculatively
  for data the writer no longer needs.

Each delta audit decodes published values from disk and compares them
with the pinned source outside checkpoint timing. Delta encodings may
differ from the planned control. Both WAL runs must produce identical
files. All three runs must agree on placement, ordered results, WAL
boundaries, audited value counts and the initial and final file digests.
The fixture reports search latency and recall before consolidation,
after consolidation and after reopening. Audit and digest reads warm
pages outside the checkpoint intervals. The next delta starts with
fresh eviction. These search probes measure warm behavior.

Inspect `compose.json` for physical reads and bytes by phase, segment
bytes, build and publication cost, and any increase in reader preparation
I/O. The fixture uses a single sealed extent per delta and may read
resident WAL pages. Production checkpoints can span larger or multiple
extents. This experiment alone cannot establish sustained throughput.

### Matched read IOPS tiers

For a capped VectorDBBench trial, pass `--read-iops-device /dev/vdb`
with `--read-iops 300`, `--read-iops 3000` or `--read-iops 6000`.
Omitting the rate with a device retains the 300 IOPS stress test.
Native trials omit both arguments. Record the effective device,
CPU quota, memory limit and swap setting at startup, before restart
and on reopening. Pair only runs from the same tier and seed.
A cap sets an upper bound on guest read operations. Measure achieved
throughput separately. Host caches, write bandwidth and queue depth
can differ from those of a deployed volume.

Use the 300 IOPS trial to expose stalls and check progress. Report
timeouts, skipped arrivals, checkpoint output, admission waits and
latency even when the system fails a performance target. Use 3,000
and 6,000 IOPS to compare performance under less restrictive caps.
Retain the same durability, ordered ranking, visibility, recovery and
isolation requirements across tiers. The driver keeps the existing
latency thresholds in every report. A faster tier cannot erase a
failure at another tier.

### Observe consolidation independently of searchable progress

For the Linux 1M + 250K seeded comparison, add `--posting-lifecycle` to
**both** runs with the same binary, prefix oracle, asynchronous witness,
read cap and `--recovery-audit vectors`. Use the shipping arm as control.
Run this command on the two completed directories.

```sh
python3 vdb_lifecycle_report.py shipping legacy_checkpoint
```

Shipping now uses the combined checkpoint policy. Eligible sustained
WAL checkpoints with at least 75% of scan keys changed can rewrite the
native base sequentially. Other eligible Linux checkpoints can use planned
reads. The existing WAL thresholds, forced work and row-delta exclusions
still apply. To restore the prior policy, leave adaptive mode off and set
both `ANTFLY_EXPERIMENT_BROAD_POSTING_REWRITE=0` and
`ANTFLY_EXPERIMENT_CHECKPOINT_PAGE_PLAN=0`. Each switch also works alone.

The shipping arm passes no overrides. On this build, `broad_plan` explicitly
selects the same two defaults. Use `legacy_checkpoint` for the former
defaults and `broad` or `checkpoint_plan` to isolate each feature. The
report measures the second arm relative to shipping, so a positive latency
change for legacy means shipping was faster. Use the original driver and
binary to reproduce historical four-arm comparisons.

Compare `adaptive_checkpoint` against shipping in another matched pair.
The adaptive arm estimates full rewrite time from retained bytes and
observed full-build throughput. It estimates delta time from WAL bytes
and observed delta service time. Samples include reader preparation and
exclude deliberate yields. The estimate is a heuristic, with one quarter
extra delta cost per patch layer capped at double, and a 10% margin
increased to 25% under recent query or rewrite activity. Explicit,
capacity and required compactions retain their existing policies.
A recent full publication can coalesce a growing WAL only within the
existing deadline and headroom fences. Queued searches veto optional
broad rewrites. Planned hints use at most 8 MiB per window when idle,
4 MiB during writes, 1 MiB during the read quiet period and zero during
active queries or queued reads. The planner reuses the shared try-lock.

Use `adaptive_isolated` to add storage admission and scan rotation,
then `adaptive_protected` to additionally test the existing 256 MiB
hot posting setting. The normal cold sequential output policy stays
in place. Adaptive selection, isolation and residency remain opt-in.

The driver samples file allocation by inode at progress observations.
Peaks are lower bounds. Linked bytes include both tables. Posting bytes
include all posting directories. An unlinked mapping prevents a retirement
claim even when it has no open descriptor. File sampling itself costs
metadata I/O, so do not mix these runs with previous controls.

After the normal timed schedule and witness, the probe repeats eight
fixed top-100 queries in order. It compares ordered IDs, samples both
sides of each wave, and waits five seconds between waves. Pending windows
may include idle time. Transition windows bracket a frontier or layout
change. Neither proves that a worker occupied the entire window. The
probe checks coverage, a single matching segment, zero overlay and row
debt, and no observed deleted mappings or open deleted bytes. It requires
an initial stable observation followed by four matching repeats. Times
are observation bounds from probe start. Coverage already present at
the first observation may have been achieved earlier. A 300-second
deadline checked between waves leaves final storage and retirement
unreported. The normal restart and vector audit still run. Report
recovery and retirement separately. The probe cannot prove that every
reader lease has been released or that the filesystem freed every extent.

The offline report additionally checks whether a valid *multi-segment*
chain remained stable across restart. It requires a matching generation,
a count matching the published layout, unchanged segment sets and posting
allocation over consecutive observations and both restart samples, and
no evidence of deleted mappings. This leaves the original single-segment
outcome intact. A live delta can be fully covered indefinitely. Compare
the first four complete waves after the first stable observation across
arms when available. These short samples include any competing maintenance.

The probe compares the eight ordered rankings with the first eight
recall results as well as across waves. Keep the effort sweep enabled
to capture the restart rankings. The paired report requires clean
shutdowns, recovered witnesses, matching ordered results across arms
and restarts, and counters for the capped device during both load and
observation. It checks coverage and zero debt at the warm boundaries
on either side of restart before labeling a chain stable. A frozen
lifecycle control includes the exact probe source used for that run.
