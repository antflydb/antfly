# Dense batch-write stall benchmark

Use Python 3.11 or newer and a standalone Antfly binary. This public-API workload uses generated vectors and requires no model, service, or private dataset.

```sh
python3 scripts/bench/passage_write_stall.py \
  --binary ./zig/zig-out/bin/antfly --output /tmp/passage-write-candidate
```

Run the control and candidate sequentially in fresh output directories with the same seed, dimensions, batch size, CPU allocation, RAM, and storage. For the constrained OfficeQA scenario, run both inside the same 4-vCPU, 8-GiB VM. The default preloads 4,096 rows per table and adds 16,384 rows to the build table in batches of 128. Increase the row count if the original stall requires more sustained load.

After both dense indexes become searchable, the driver runs the serving query set once at two arrivals per second with eight requests allowed in flight. It starts the write trial after those reads finish. During writes and catch-up it schedules two dense reads per second against the serving table, with at most eight outstanding. It records each write acknowledgment at `sync_level=write`, then separately measures time until every new row is query-visible. After graceful restart it reads back every row and compares its stored vector and label.

Inspect `summary.json` for write and read percentiles, maxima, catch-up, split coverage, and verified rows. Inspect `writes.jsonl` for dispatch, acknowledgments, and five-second observations of the latest correlated server phase during outstanding writes. These phase names identify the last observed boundary. Older binaries can lack this instrumentation. `serving-only-reads.jsonl` and `reads.jsonl` record arrivals before and during the build. The `serving_only` and `during_build` summaries report successful-request latency, errors and skipped arrivals separately. A complete run requires serving reads to succeed, restart verification to pass, and measured non-root splits. Older builds can demonstrate those splits through leaf-split counts with an unchanged, already-internal root and a growing tree.

The driver enables batch profiling and write-phase tracing on both binaries. Profiling selects the instrumented derived-worker path. Use these receipts to diagnose stalls, and measure production latency separately with profiling disabled.

For fast regressions, run these from `zig/`:

```sh
zig build antfly-cold-serving-test
zig build antfly-cold-storage-test
zig build antfly-cold-split-test
```

The queued-batch case pauses startup inspection at the kernel-owner boundary, starts a writer through production group admission, and waits for it to register on the same group. It checks that inspection yields before owner open, the writer finishes, and the exact group remains queued for another inspection. It exercises the scheduling interleaving seen in the Wolfspider trace. The 180-second duration and the operation performing I/O require the matched replay.

The serving suite also holds a read open and checks write admission with and without a queued transition. The storage suite exercises foreground writes during a checkpoint and recovery from a torn WAL tail. The split suite compares reconstructed vectors with their expected generation and matrix position. For the integration test with a real kernel owner, run `zig build antfly-storage-owner-source-test -Dstorage-owner-source-test-filter="query joins cold owner recovery while"`.

To reproduce the cold filtered-query cache path, run `antfly-cold-split-test`. Four readers resolve persisted ordinals and their reverse mappings through the same dense index. A second case grows the cache from four threads and attempts to repopulate a deleted key from an old snapshot. The cold storage test opens 64 native shard files and requires a corrupted key to fail validation.

For a synthetic source-store timing on Linux, run the following from `zig/`. Use a fresh directory for ingestion. The read command reports source-store open time in `open_ns` separately from payload retrieval in `run_ns`.

```sh
zig build vector-payload-bench --release=fast
work=$(mktemp -d)
./zig-out/bin/vector-payload-bench ingest "$work/source" 16384 256
./zig-out/bin/vector-payload-bench read "$work/source" 16384 256
```

Record the filesystem-cache state. A fresh process on the same host can still read from the OS page cache. Use identically provisioned guest snapshots for cold-disk comparisons.

After restart the harness probes the catalog, the final document from the last acknowledged build-table batch, and a serving-table dense query concurrently from process launch. The `restart_probes` section records first-success times and observed errors for each capability. Each probe allows five seconds per request and uses the configured overall timeout. The local harness disables authentication. Use the deployed authentication mode when measuring a release.

Keep the raw receipts for both builds. Report the longest stall alongside throughput and catch-up so moving work out of write acknowledgment is visible. A short smoke run verifies the harness. The matched full workload determines whether the original stall recurs.

Use `--filtered --dense-embeddings vector_store` to exercise dense ordinal lookups and source-backed restart in the same run. The driver alternates even and odd document cohorts and checks the cohort of every returned hit. Compare the document and dense restart probes separately. The peak RSS field reports the largest child-process RSS across server starts.

For a cache-only contention comparison, compile the same benchmark source in both worktrees. From each `zig/` directory run

```sh
zig build-exe -O ReleaseFast --dep antfly_platform \
  -Mroot=pkg/antfly-embedded/src/storage/dense_cache_contention_bench.zig \
  -Mantfly_platform=lib/platform/src/root.zig -lc -femit-bin=zig-out/dense-cache-bench
./zig-out/dense-cache-bench
```

Four readers each issue 512 closed-loop batches of 256 warm ordinal lookups while one publisher fills 1,048,576 other entries. The second distribution spaces page starts 4,096 ordinals apart. Alternate control and candidate runs on the same CPU allocation and compare fill duration with reader p99. This isolates map and lock costs. The HTTP workload includes storage, query execution and queueing.

The reverse lookup benchmark reports nanoseconds per warm batch for 1, 10, 64 and 128 scattered vector IDs. Compare the checksum for each batch size across builds.

Use `--read-start-after-batches 16` to time the first 16 writes before the concurrent reader starts, matching the phase boundary in the Wolfspider replay. `worst_write` in `summary.json` retains the batch ID, key, acknowledgement latency and correlated server events. Timestamps prefixed to the raw server log are the driver's monotonic time when it received each line.

For a latency qualification, pass `--write-max-ms`, `--dense-p95-ms`, `--document-ready-ms` and `--dense-ready-ms` with budgets for the test machine and workload. The driver exits unsuccessfully when a supplied budget is exceeded or its measurement is missing. Write latency covers dispatch to acknowledgement. Dense latency includes scheduled dispatch delay. The readiness clocks start at process launch. Runs without budgets retain the diagnostic completion criteria.

With write-stall tracing enabled, the worst-write trace joins database apply-lock holder intervals and source-checkpoint wakeups to the waiter. The raw log also records shard dense-query phases from read admission through kernel return, including error exits.
