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

The queued-batch case pauses startup inspection at the kernel-owner boundary, starts a writer through production group admission, and waits for it to register on the same group. It checks that inspection yields before owner open, the writer finishes, and the exact group remains queued for another inspection. It exercises the scheduling interleaving seen in the Wolfspider trace. The retained file and pressure receipts below identify the operation that overlapped the long wait.

The serving suite also holds a read open and checks write admission with and without a queued transition. The storage suite exercises foreground writes during a checkpoint and recovery from a torn WAL tail. The split suite compares reconstructed vectors with their expected generation and matrix position. For the integration test with a real kernel owner, run `zig build antfly-storage-owner-source-test -Dstorage-owner-source-test-filter="query joins cold owner recovery"`.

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

## Matched diagnostic on revision `80e5e0ad15`

The 4-vCPU, 8-GiB Linux guest acknowledged all 128 build batches of 128 rows. Write latency was 333 ms at p50, 1.552 s at p95, 2.461 s at p99 and 168.949 s at maximum. The trace for that maximum spent 168.385 s between source-checkpoint admission and preparation. WAL sync took 122 ms on the same request.

| Serving-table dense reads | Scheduled | Completed | Skipped at eight in flight | p95 of completed | Maximum |
| --- | ---: | ---: | ---: | ---: | ---: |
| Before build writes | 408 | 96 | 312 | 66.004 s | 68.676 s |
| During the build | 401 | 325 | 76 | 10.624 s | 22.263 s |

The serving-only phase ran first. Its slowest request started after both owners had opened. It resolved metadata for 517 of 521 exact candidates and spent 32.5 s in metadata lookup and 11.1 s in artifact reads. Cache state changed between phases.

After restart the catalog succeeded at 2.005 s and the serving table returned a dense hit at 2.668 s. The acknowledged build-table document succeeded at 95.564 s after 15 five-second timeouts. Its owner spent 90.479 s loading indexes, including 42.373 s materializing posting WAL records and 25.751 s opening delta scan directories. Opening source-vector blocks on this restart took 76 ms. These are diagnostic timings for the named revision.

The repeated-patch regression in `antfly-cold-split-test` uses eight synthetic postings, two value kinds and 21 committed updates per value. The retained build-table WAL contained 23,241 replacement patches across the same two kinds, with a maximum of 21 patches per value. The small case verifies ordered reconstruction and the serving-cache accounting independently of guest storage latency.

The adaptive read regression models a warm pair of mapped vectors followed by a cold page in a 128-candidate batch. A deterministic clock checks that the caller offers the remaining reads to the bounded worker pool and consumes an entirely warm suffix inline. In the serving-only run at `17b7ffbfba`, query 136 spent 26.8 s on the read caller while its adaptive probes totaled 8 µs. Those counters span multiple batches. They motivated testing mixed residency within a batch and do not establish the latency benefit of changing dispatch. The current adaptive probe counter includes every timed inline window used to decide whether to dispatch.

## Attributing the 173.784-second write at `17b7ffbfba`

The writer spent 173.176 seconds between source checkpoint admission and reacquiring the primary apply lock. The retained build-table directory identifies the checkpoint. Source-vector generation 72 consists of 128 shard files totaling 51,084,800 bytes. Shards 10 through 127 have consecutive modification times spanning 0.756 to 173.049 seconds after client dispatch. The prior generation of the same byte size completed its shard writes in 3.316 seconds in a different run. File timestamps establish which generation was being built. They cannot separate writing, file sync, and verification within an individual shard.

Across the 174.25 seconds of guest kernel samples bracketing the write, Linux reported full I/O pressure for 93.3% of the interval, 46,272 major page faults and zero swap-ins or swap-outs. Full memory pressure rounded to 0.0%. Of 2,887 sampled Antfly major faults in this interval, 716 mapped to the new build-table generation 72 and 1,556 mapped to serving-table source generation 23. Sampling recorded every sixteenth major fault. The writer used cold sequential output and immediately read each new block for verification. These counters describe the entire guest.

## Reproducing WAL capacity contention independently

On Linux, run the following from `zig/`. The benchmark creates its own temporary source store and needs no corpus files.

```sh
zig build install-source-vector-checkpoint-bench --release=fast -Dstrip=true
ANTFLY_BENCH_SOURCE_CHECKPOINT=1 ANTFLY_BENCH_SOURCE_CHECKPOINT_PRESSURE=1 \
  ANTFLY_BENCH_WRITE_STALL_TRACE=1 zig-out/bin/source-vector-checkpoint-bench \
  --suite-filter 'source checkpoint foreground write latency benchmark'
```

The fixture preloads 16,384 generated 768-dimensional vectors, sets the WAL admission limit near the retained byte count, and issues batches of eight while a checkpoint is active. Join `antfly_stall_capacity` and `antfly_stall_checkpoint` on checkpoint ID. The final distribution counts foreground writes started during the checkpoint. Its sample count can decrease when the checkpoint finishes early.

| 128-shard trial on the 4-vCPU, 8-GiB guest | Finish and sync shard files | Verify shard files | Longest of 256 foreground writes |
| --- | ---: | ---: | ---: |
| Per-file directory sync, `d49a73fbce` | 6.108 s | 448 ms | 6.619 s |
| One directory sync per generation, `9893be86ab`, trial 1 | 4.377 s | 422 ms | 4.878 s |
| One directory sync per generation, `9893be86ab`, trial 2 | 3.338 s | 389 ms | 3.770 s |

Each candidate shard still receives a data-file sync and readback verification. All shard names pass the directory barrier before manifest publication. The failure regression injects an error at that barrier, reopens the preceding generation, retries the checkpoint and verifies both vectors after restart. These small trials measure write-side capacity contention. A serving read workload and the historical guest-wide I/O pressure can add substantial latency.

Among 42 profiled during-write dense reads on the same revision, the slowest took 17.667 s. It rescored 709 candidates and spent 17.466 s reading vector artifacts, including 17.358 s on the calling thread. Admission took less than 1 ms. Its 705 mapped projection reads returned 2,165,760 bytes. The 80.109 s serving-only request also spent 34.416 s resolving rerank metadata. The two tails exercise different parts of the read path.

The following four trials alternate back to the original binary after two candidate runs. Each uses the shared directory barrier, 128 shard files and 256 foreground writes. A parent process used Linux `wait4` to collect kernel counters for the entire benchmark process.

| Trial | WAL output cache policy | Block verification | Process major faults | Input blocks (512 B) | Longest foreground write |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 | Evict after file sync, `9893be86ab` | 453 ms | 12,837 | 102,696 | 4.932 s |
| 2 | Keep clean pages, `1708b71a65` | 19 ms | 0 | 8 | 6.006 s |
| 3 | Keep clean pages, `1708b71a65` | 16 ms | 0 | 0 | 2.694 s |
| 4 | Evict after file sync, `9893be86ab` | 447 ms | 12,837 | 102,704 | 9.315 s |

Retaining clean output removed approximately 50 MiB of input per trial and preserved checksum verification. File completion and sync remained variable enough that a candidate trial had a longer foreground wait than the first control. Durability and the hard WAL bound still apply under sustained device contention.

### Cold dense reads

Run the production exact-read dispatcher on 709 frozen candidates from 16,384 generated float32 vectors of dimension 768. The benchmark drops the synthetic block's mappings and file-cache pages before each cold pass, follows it with a warm pass, and checks each returned vector against its selected row. The same four-lane runtime performs both arms. After the adaptive prefix detects slow reads, the candidate hints at most two pages for each of the next 16 vectors. Hot batches can finish inline.

```sh
ANTFLY_BENCH_DENSE_COLD_READS=1 zig-out/bin/source-vector-checkpoint-bench \
  --suite-filter 'cold mapped exact candidate latency benchmark'
```

On the matched Linux VM, the two cold passes without advice took 15.24 and 15.92 ms with 1,201 major faults each. The two cold passes with advice took 5.15 and 5.34 ms with 148 and 161 major faults. Warm passes across both settings took 0.24–0.31 ms. The measurement covers the vector read and checksum path in six batches. The full query also performs routing, filter evaluation, metadata lookup and result projection.

### Eight concurrent cold reranks without the server

The retained replay of `1f319b71c9` recorded a successful filtered request with 701 mapped float32 vectors (2,153,472 bytes). Its external rerank spent 60.398 s reading those vectors. During the serving-only phase, a kernel sample found 16 Antfly threads waiting for file-backed pages. Eight initial requests timed out. Use the storage-only benchmark to isolate the mapped read path independently of query parsing, filtering, and owner recovery.

From `zig/` on Linux, build just the benchmark. To cross-compile on Apple Silicon for the Linux ARM64 container below, append `-Dtarget=aarch64-linux-musl` to the build command.

```sh
zig build install-source-vector-checkpoint-bench --release=fast -Dstrip=true
ANTFLY_BENCH_DENSE_COLD_READS=1 ANTFLY_BENCH_DENSE_COLD_CONCURRENT=1 \
  zig-out/bin/source-vector-checkpoint-bench --suite-filter 'cold mapped exact candidate latency benchmark'
```

The fixture creates one approximately 50 MiB file. Eight callers start together, each with 709 deterministic scattered reads in batches of up to 128. They share the production dispatcher and its helper budget. The benchmark discards the fixture file’s cached pages before the cold wave, repeats the same requests warm, and checks every returned vector against its requested row. `ns` and `fastest_ns` give the slowest and fastest caller durations. `major_faults` and `input_blocks` (512 bytes each) cover the process during that wave.

For a repeatable I/O-bound run, use a Linux Docker engine with the cgroup I/O controller. Set `READ_DEVICE` to the Docker data filesystem’s backing device as seen by the daemon. The local ARM64 Linux VM used `/dev/vda`. Keep the fixture on disk in the disposable container’s writable layer. This example limits reads for that container to 300 IOPS.

```sh
READ_DEVICE=/dev/vda
docker run --rm --cpus=4 --memory=512m --workdir /tmp \
  --device-read-iops "$READ_DEVICE:300" -v "$PWD/zig-out/bin:/bench:ro" \
  -e ANTFLY_BENCH_DENSE_COLD_READS=1 -e ANTFLY_BENCH_DENSE_COLD_CONCURRENT=1 \
  alpine:3.22 sh -ec 'cat /sys/fs/cgroup/io.max; /bench/source-vector-checkpoint-bench --suite-filter "cold mapped exact candidate latency benchmark"; cat /sys/fs/cgroup/io.stat'
```

Set `ANTFLY_BENCH_DENSE_COMPARE_ADVICE=1` in the benchmark environment to compare advice off/on/on/off in the same process. Local eight-caller cold maxima at 300 IOPS were 22.41 and 22.38 s without advice, and 14.67 and 14.69 s with it. Warm maxima ranged from 0.63 to 1.34 ms. All four cold waves read 53,808 input blocks. The IOPS limit is an experimental control. The retained system also has metadata lookups, serving queues, and concurrent maintenance.

For an equal-work comparison, enable `ANTFLY_BENCH_DENSE_COMPARE_CALLERS=1` together with the concurrent mode. Both arms use the same eight query lists. The serial arm executes one list at a time, and the concurrent arm starts all eight together. Both evict the fixture before the cold wave. `wave_ns` is the elapsed time for all eight, and `ns` is the longest individual execution. The oracle checks every float32 component and every exact squared-L2 score, preserving ties and destination slots.

`DENSE_FOOTPRINT` counts the union of requested file pages, the subset requested by multiple callers, and the sum of the callers’ individual page counts. For per-device operations and bytes, set `ANTFLY_BENCH_DENSE_IO_DEVICE` to the major:minor ID shown by `io.max` (for example, `254:0`). The `DENSE_DEVICE` lines report the change in cgroup `rios` and `rbytes` across each wave. Use a dedicated benchmark container so these counters exclude other workloads.

On the retained Wolfspider replay, 908 of 1,000 sampled major faults during the first eight requests mapped to dense posting segments, 66 to source vectors, and 26 to full-text segments. During the later 129.685 s request, 301 samples mapped to source vectors and 154 to dense posting segments. Perf sampled every sixteenth major fault across the server process. These intervals can include maintenance and other queries. The focused vector benchmark isolates the exact-vector stage of the later request.

At 300 read IOPS, the main and v0.3.x fixtures requested 6,726 distinct 4 KiB pages, including 2,208 shared by multiple callers. Both schedules read exactly 27,549,696 bytes. Sequential execution took 15.27–15.29 s across eight lists (longest individual execution 2.47–2.49 s, excluding queue time), with 4,579–4,594 device read operations. Concurrent execution took 14.67 s with 4,395–4,409 operations. The warm waves recorded zero device reads. These observations cover one paired trial per branch on the synthetic exact-vector fixture.

In the retained `1f319b71c9` trace, the first batch reached group admission after 141 ms. The group's native reconciliation was in its schema phase throughout the entire 180.029 s client request. The last server log was 497.041 s after that phase began, with no subsequent phase recorded for that operation. This is a lower bound on the observed interval. The six preceding completed schema calls on the same shard each recorded one apply-lock acquisition from the same caller. The corresponding acquisition immediately after the stalled schema marker queued for 1.71 μs and held the lock for 71.14 μs. An earlier completed call spent 2.558 s waiting for that lock. The 180 s timeout therefore warrants separate attribution from the earlier apply-lock delay. The subsequent index-catalog lock is one candidate covered by the storage regression. The newer trace splits schema preparation, publication admission, rehydration, installation and algebraic catalog work so a repeat can be attributed more precisely.

The one-batch control-plane regression reproduced the original wait in `waitForGroupOperation` while startup preparation was on the stack. Run `zig build antfly-cold-serving-test antfly-cold-split-test` from `zig/` to exercise group admission, durable schema publication, stale candidate rejection and vector retrieval after restart. For the linked native owner, use `zig build antfly-storage-owner-source-test "-Dstorage-owner-source-test-filter=query joins cold owner recovery"`. Its staged-configuration case checks that the live owner has one shared pin at publication, submits an acknowledged vector-bearing batch, and exercises a concurrent metadata revision change. The linked case closes the seeded owner before reconciliation. It checks cold-open admission, the write against the reopened owner, and stale publication. After another restart, it interleaves primary reads with bounded repair turns, requires the dense applied sequence to reach a positive target, and queries the index with the acknowledged embedding. The acknowledged document must rank first. The control-plane case separately submits a group-local batch inside the physical-open reservation and again during schema preparation.

The retained perf trace contained 1,341 process-wide major-fault samples in one 82.6 MiB mapped posting segment, at 1,337 distinct page offsets. Matching each virtual address to the authenticated on-disk entry index attributed 678 to the quantized directory, 371 to the vector directory, 162 to base postings, 124 to centroids, four to the segment index and one each to a quantized checkpoint and posting state. These totals span the recording. A repair-shadow pathname alone does not identify the thread or activity that accessed a page.

### Cold posting directory reads

The storage benchmark builds a 60,149,546-byte immutable segment containing the production quantized-leaf and vector-metadata formats. It uses 768 dimensions and 2,624 leaves, as in the sampled segment. The fixture generates its own rows and deterministic request lists. Eight workers share the production readers. Each checks the returned leaf code and document ID. The broad case fetches 64 leaves and 701 metadata rows per caller, and the sparse case fetches one of each. Each arm starts with an evicted file and fresh verification state, then repeats the same requests warm.

Use the standalone Linux binary built above with the following invocation. Add `-e ANTFLY_BENCH_POSTING_SPARSE=1` for the sparse case. Select the major:minor ID and device corresponding to the benchmark filesystem.

```sh
docker run --rm --cpus=4 --memory=512m --workdir /tmp \
  --device-read-iops /dev/vda:300 -v "$PWD/zig-out/bin:/bench:ro" \
  -e ANTFLY_BENCH_POSTING_READS=1 -e ANTFLY_BENCH_DENSE_IO_DEVICE=254:0 \
  alpine:3.22 /bench/source-vector-checkpoint-bench --suite-filter "cold posting directory traversal benchmark"
```

Two cold waves per mode on each branch gave these ranges. Device counters are local to a dedicated cgroup. Latency is the slowest of eight concurrent callers.

| Shape | Mapping policy | Slowest caller | Device reads | Device bytes |
|---|---|---:|---:|---:|
| Broad | Random | 22.39–23.00 s | 6,722 | 27,533,312 |
| Broad | Bounded checksum read-ahead | 9.10–9.20 s | 2,743–2,745 | 27,533,312 |
| Broad | Linux default | 0.31–1.00 s | 79–294 | 39,174,144 |
| Sparse | Random | 197–296 ms | 75 | 307,200 |
| Sparse | Bounded checksum read-ahead | 101–104 ms | 27 | 307,200 |
| Sparse | Linux default | 396–606 ms | 116–178 | 34,500,608–39,743,488 |

Set `ANTFLY_BENCH_POSTING_MIXED=1` for four broad and four sparse callers in the same wave. Each caller retains its deterministic request list and validates every returned leaf code and document ID. `POSTING_MIXED` reports the slowest caller in each group. I/O counters cover all eight callers.

On a local Linux Docker VM with four container CPUs, 512 MiB and a 300-read-IOPS cap, two cold mixed waves per policy produced:

| Policy | Slowest broad caller | Slowest sparse caller | Device reads | Device bytes |
|---|---:|---:|---:|---:|
| Random | 18.00–18.10 s | 204–296 ms | 5,425 | 22,220,800 |
| Bounded checksum read-ahead | 7.89–7.91 s | 1–104 ms | 2,374 | 22,220,800 |
| Linux default | 0.500–0.501 s | 300–400 ms | 129–164 | 39,174,144 |

All six warm waves issued zero device reads. Linux default accelerated the broad callers while increasing device bytes by 76% and slowing the sparse callers. These numbers measure posting and metadata retrieval on synthetic data. The fixture does not execute final ranking or establish an end-to-end policy for a production query.

The bounded policy hints up to 256 KiB of a contiguous span when first verifying mapped checksummed data. Projection planes with separate verification and already verified blocks keep their original access paths. This measures the storage traversal in isolation. End-to-end latency requires a separate serving trial.

### Matched recovery and serving trial

On the retained 4-vCPU Linux VM (8,112,404 KiB guest RAM), the ReleaseFast candidate `893ebd1790` acknowledged all 128 batches of 128 passages at `sync_level=write`. The first acknowledgement took 193 ms. Across the 60.603 s write window throughput was 270.35 rows/s, with batch p95/p99/max of 1.121/1.325/2.882 s. The prior revision `1f319b71c9` timed out on its first batch at 180.029 s. The replacement index advanced from 1,086,080 to 1,096,704 indexed rows and still reported active repair at the final progress check.

| Dense read phase | Scheduled | HTTP 200 | Timeouts | Skipped at eight in flight | Successful p95 / p99 / max |
|---|---:|---:|---:|---:|---|
| Prior, serving only | 408 | 8 | 8 | 392 | 129.685 / 129.685 / 129.685 s |
| Candidate, serving only | 408 | 223 | 0 | 185 | 24.779 / 30.935 / 34.419 s |
| Candidate, during writes | 91 | 91 | 0 | 0 | 1.465 / 4.459 / 4.459 s |

The serving-only schedule used the same 408 frozen arrivals on both runs. During-write reads followed the serving-only phase on the same instance and benefited from its warmed state. The prior run ended before that phase. All 31,400 candidate hits passed the tenant and filter oracle. The 21 arrival pairs that succeeded in both candidate phases had identical ordered results. On restart, the catalog succeeded at 1.545 s, the last acknowledged passage matched its stored page, tenant and body at 1.591 s, and the filtered dense probe succeeded at 1.634 s. The earlier failed trial's restart probe read the previously acknowledged control document at 17.985 s.

For the candidate's slowest serving-only request (34.419 s), the matched shard kernel-query interval was 34.416 s. Its inner dense profile covered 6.633 s, including 3.993 s reading reranking vectors and 2.555 s loading the 100 projected hits. The outer kernel interval includes work on either side of that inner profile. A second request took 27.910 s, including 10.923 s reading reranking vectors. These are individual measurements. The single matched replay changed multiple components and does not isolate each component's contribution.


During the 34.419 s request, 262 of 392 sampled process-wide major faults mapped to the serving group's source-vector files and 110 to the replacement group's posting segments. The other 20 mapped to serving-group posting segments (18) and replacement-group source vectors (2). The same two file families dominated the other three slowest successful request windows. Linux sampled every sixteenth major fault, and multiple requests and background recovery overlapped. These counts identify files active during the interval. They do not apportion that request's wall time or establish that throttling recovery would improve it.

### Filtered-projection candidate on the matched VM

The exact ReleaseFast binary from `4652a32681` served the previously acknowledged document, then returned HTTP 503 on all 128 lookups of the first expected-absent batch. The preflight stopped before the timed query and write schedules. This trial supplies no latency percentiles or write throughput. The index-status receipt reported zero live groups out of one expected. A host compiler was active during this run.

Trace operation 9 held document-compatible admission for 46.556 s during cold open. The replacement group's exclusive publication operation 28 then acquired admission, and the embedded reconciler returned immediately from its child-fence check. The captured log ends without the outer owner's return or a matching release for operation 28. The preflight recorded HTTP status only. On restart of this disposable copy the catalog succeeded at 2.144 s, the previously acknowledged document at 4.871 s and the scoped dense probe at 18.477 s. A separate four-caller diagnostic subsequently observed one live group and obtained 404 on all 16 absent-document lookups. Those later observations cannot recover the original 503 response body.

### Filtered passage query regression

Run `zig build antfly-filtered-passage-test` from `zig/`. The fixture creates two tenants, writes 256 external 768-dimensional vectors, closes the database, then reopens it and releases eight readers together. Each asks for the top 100 in one tenant subject to a minimum retention period, with only the page field projected. An independent oracle checks every result ID, its rank and its projected JSON. The fixture checks the number of storage batches rather than imposing a machine-dependent latency threshold. The initial regression issued 100 separate projected reads for each query.

On Linux the fixture asks the kernel to evict its own clean files before reopen. For a storage-constrained run, build `install-filtered-passage-bench` with the same Linux target as the posting benchmark and run `filtered-passage-bench` in its limited-I/O container. `PASSAGE_PAGE` reports elapsed DB time for the slowest caller, preparation of its dense request, the inner dense search, and the projected-read portion of that search. The small fixture measures the database entry point used by the local query provider and exercises bounded hydration independently of HTTP transport, the OfficeQA corpus and the full Antfly executable.

For a first query and its immediate warm repeat, run the installed test binary once per caller count. Each invocation seeds and reopens a fresh 256-row database. Every caller verifies all 100 ordered IDs and projected pages against the fixture oracle. `db_ns` is the slowest individual DB request. `wave_ns` runs from releasing the ready threads to the last DB return, excluding subsequent oracle checks.

```sh
for callers in 1 8; do
  ANTFLY_BENCH_PASSAGE_CALLERS=$callers ./zig-out/bin/filtered-passage-bench --suite-filter "filtered passage page projects top 100" --require-no-skips
done
```


### Recovery publication and filtered projection on the matched VM

ReleaseFast revision `ccbac02b20` and the build-reservation revision `9894d80da0` produced identical binaries (SHA-256 `88a61626cc0bb2165e634d458b56284c047e22853d5ed22aced69f2e3f9b9501`). One replay ran on the retained VM. Both 128-document preflight batches returned the expected 404s and the previously acknowledged control document returned 200.

| Phase | Scheduled | HTTP 200 | Skipped at eight in flight | Timeouts | Successful p95 / p99 / max |
|---|---:|---:|---:|---:|---|
| Serving only | 408 | 65 | 343 | 0 | 89.980 / 91.790 / 91.790 s |
| During writes after serving only | 279 | 147 | 132 | 0 | 18.575 / 22.247 / 22.737 s |

All 21,200 hits passed the scope oracle. The 22 arrivals with successful responses in both phases had identical ordering. All 128 batches acknowledged (16,384 rows in 173.446 s, 94.46 rows/s). First acknowledgement took 336 ms and batch p95/p99/max were 2.831/4.476/18.794 s. The longest write spent 16.151 s between source checkpoint admission and source preparation on the deferred path after releasing DB apply. The WAL suffix reached its bound at 63,268,608 bytes in generation 71. Of the wait, 15.377 s overlapped WAL staging and 0.768 s overlapped manifest commit. Across the entire generation-72 checkpoint, the block writer staged 128 shard files serially and measured 86.073 s in finish/sync, 1.105 s in encoding/flush and 0.009 s in verification. The writer joined an already running checkpoint, so its wait covers only the remaining portion. Restart probes first succeeded for the catalog at 2.566 s, filtered dense search at 2.664 s and the last acknowledged document at 6.306 s. The replacement index remained at 1,086,080 published rows and applied sequence 8485 while target sequence advanced from 8560 to 8690. This window established continued writes but did not establish catch-up.

In the slowest serving-only query, metadata resolution for 521 reranking mappings took 31.507 s, child expansion took 17.917 s and one projection batch for 100 hits took 5.627 s. During writes, profiled arrival 104 spent 15.502 of its 15.624 s reading reranking artifacts, with 563 mapped requests for 1,729,536 bytes. Another profiled arrival (200) spent 7.881 of 10.633 s waiting for DB access. Profiles cover sampled requests and include nested intervals.

Guest block-device counters over the sampled serving-only window averaged 59.4 ms per completed read versus 15.2 ms on the earlier successful run. During writes the corresponding averages were 85.5 ms and 8.4 ms. These are device-wide counters and include background repair. A compiler was also active on the host during this trial. The measured tails worsened, but the runs do not isolate the contribution of the code changes. Under concurrent load, a durable write, visibility after restart and progress of the replacement index require separate checks.

### Isolated shard-file durability cost

Run `zig test scripts/bench/checkpoint_shard_sync.zig -lc -O ReleaseFast` from the repo root. The standalone test creates 128 files of 384 KiB, syncs and renames each, syncs their parent, reopens every file and verifies its content hash. Six runs on a disposable volume on the idle matched Linux VM produced the following elapsed times. Readback is outside the timed interval.

| Shard files staged together | File sync schedule | Elapsed in the two runs |
|---:|---|---|
| 1 | Serial | 4.523 s, 2.857 s |
| 8 | Serial | 3.198 s, 3.557 s |
| 8 | Concurrent | 2.158 s, 1.975 s |

Each file retained its own durability barrier in every arm. The reversed arm order exposes timing variation in the serial control. This fixture measures the file operation in isolation. It does not exercise the source store's WAL suffix fence, failure cleanup or concurrent serving.

### Production checkpoint and mixed dense reads on Wolfspider

The pressure fixture preloaded 16,384 768-dimensional vectors and ran 256 foreground batches in each trial on fresh VM volumes. Set `ANTFLY_BENCH_SERIAL_CHECKPOINT_SYNC=1` in the test executable for the serial control. The same ReleaseFast binary ran both arms, SHA-256 `0d7507766e78ee7fe8b64eb78eec80c530080e7123c67303e035a2b2b07a6753`.

| Execution order | Checkpoint wall (s) | Foreground write p95 / p99 / max (s) | Process peak RSS (MiB) |
|---|---:|---:|---:|
| Serial | 15.367 | 0.086 / 0.198 / 4.728 | 76.7 |
| Concurrent | 12.722 | 0.053 / 0.410 / 2.307 | 85.2 |
| Concurrent | 12.445 | 0.095 / 0.220 / 1.717 | 79.5 |
| Serial | 10.776 | 0.068 / 0.222 / 2.238 | 80.0 |

Concurrent file sync shortened the longest observed write across the two trials. The trial ranges overlap and one concurrent trial had the highest p99. The foreground maximum still exceeded one second in every trial. The store limits each builder to eight pending files and the process to eight additional sync workers. Temporary files keep their original descriptor through fsync. A worker releases its descriptor permit before the builder joins, so descriptor pressure cannot make the builder wait for its own join. Only verified shard files enter the directory barrier and ordered manifest publication.

In the retained during-write profile for arrival 104, 563 of 586 reranking requests used mapped vectors and positional reads were zero. The old dispatcher disabled adaptive cold-page advice for a whole batch when even one request resolved to resident WAL data. Set `ANTFLY_BENCH_DENSE_MIXED_WAL=1` with the eight-caller advice comparison above to insert one resident vector per 25 requests and apply the production per-batch physical ordering. Each caller still checks the exact value and L2 score of all 709 candidates.

On the matched VM at 300 read IOPS, the old mixed-batch policy took 21.841 and 21.867 s for the slowest cold caller. The new policy took 14.963 and 15.065 s. Device reads fell from 6,562 to 4,520 and 4,511 for the same 26,877,952 bytes. All warm waves issued zero device reads. This isolates the reranking payload path; metadata resolution, query admission and concurrent repair contribute separately to end-to-end latency.

### Shared DB admission during passage writes

Serving query 1976 (arrival 200) in the `ccbac02b20` replay spent 7.881 s acquiring DB access. Sparse compaction had queued for exclusive apply admission with eight readers already active. It waited 13.714 s and held exclusive access for 7.75 µs. The query entered the kernel 7.882 s before that waiter acquired the lock. The writer-preferring lock closes admission to later readers as soon as a writer queues, including when the serving shard has no sparse index. The immediately preceding text merge waiter abandoned its attempt after 52.4 ms.

The predecessor binary was stripped. Matching instruction windows around its return addresses to function sections in the corresponding storage archive identified `PlatformSparseCompactionRuntime.runOnce` at offset 56 and `PlatformTextMergeRuntime.runOnceTask` at offset 148. The trial used the ordinary shared-apply path for filtered dense queries. Its controller did not enable `ANTFLY_EXPERIMENT_QUERY_SNAPSHOT`.

The regression in `antfly-cold-split-test` holds one foreground reader, runs idle sparse maintenance, and requires a second reader to enter without releasing the first. A companion test builds a real sparse index up to the background compaction threshold and checks that discovery admits a task at the threshold. Background discovery borrows shared admission and counts at most one candidate cohort per root type per index. A positive result is rechecked during exclusive task capture. Publication and mandatory retirement retain their existing fences.

### Replacement convergence with a foreground reader

Two 128-row diagnostics used the retained VM corpus and ReleaseFast revision `4d95aa999b` (SHA-256 `df7bb0bf916a74f1cfbebac6be7d687b4441620913fc36d0808e1b5c593cb1da`). The full schedule on that revision stopped after preflight because the harness lacked its frozen eligibility file. Both diagnostics used the same disposable copy. The server acknowledged each batch once with HTTP 201 and `sync_level=write`.

After the first batch and a restart, the last acknowledged document matched its page, tenant and body. The 10.834-second sample from the start of the verification probe reported 1,095,808 indexed rows and applied and target sequences of 8561. A tenant-filtered dense search using that row's embedding exceeded its 60-second client deadline.

For the second batch, one client continuously queried the replacement index. The batch acknowledged in 559 ms. The first status sample 45 ms later still showed the old target. At 10.100 s after acknowledgment, the target had advanced to 8562 and the applied sequence was still 8561. At 20.213 s, while the reader was active, both sequences were 8562 and the indexed count had increased by exactly 128 to 1,095,936. The reader recorded 30 requests, two failures, and zero tenant-scope violations. After it drained, a tenant-filtered top-100 search returned the last acknowledged vector at rank one in 20.151 s.

The three longest completed server-side dense searches in the second diagnostic spent 41.109, 33.003 and 20.106 s between kernel query entry and return. Each went from the initial read gate to kernel entry in under 0.2 ms. This isolates the delay to the database query path in those searches. One other search entered the kernel without a recorded return. The trace also recorded 93 publication attempts declined for outstanding owner leases on the queried group. The applied sequence nevertheless caught up during the trial.

On a further restart, dense queries filtered by tenant and document ID found the previously indexed control and both batches' final passages. The unwritten control returned no hits. This establishes visibility of those acknowledged vectors. The broad-query timeout and the 20.151-second success remain part of the latency evidence. These short diagnostics test convergence for two batches; the 128-batch schedule exercises sustained ingestion.

### Matched replay after sparse maintenance admission and concurrent checkpoint fixes

ReleaseFast v0.3.x commit `b853ec9614` (SHA-256 `abc380d982546efe5df82a01e534f5c5bb7ff361af7db61e375f7c948be5a9d9`) ran on the 4-vCPU, 8-GiB VM after compilation finished. The acknowledged control returned 200 and all 256 absent-document probes returned 404.

| Phase | Scheduled | Successful | Skipped at eight in flight | Timeouts | Successful p95 / p99 / max |
|---|---:|---:|---:|---:|---|
| Serving only from cold start | 408 | 214 | 194 | 0 | 25.803 / 47.727 / 50.063 s |
| During writes after the serving phase | 88 | 88 | 0 | 0 | 1.107 / 1.395 / 1.395 s |

The 128 batches acknowledged 16,384 rows in 58.209 s (281.47 rows/s). The first batch took 189 ms and write p95/p99/max were 0.994/1.702/1.863 s. All 30,200 returned hits passed the scope check. All 15 common successful arrivals across phases had identical order. Against `ccbac02b20`, order matched for all 48 common successes in serving only and all 45 during writes. The write phase starts with a warmed serving index and its duration varies with write throughput.

After restart, the listener opened at 1.073 s. The first correct catalog, filtered dense and last acknowledged document responses arrived at 1.791, 1.857 and 1.971 s. A subsequent missing-ID probe returned 404 at 2.021 s. At the 15.144 s observation of the post-restart quiet probe, replacement applied and target sequences were both 8688, with 1,112,064 indexed rows and no pending publication. The last acknowledged vector ranked first in a tenant-filtered top-100 search (1.685 s) and in a tenant-and-ID search (52 ms). Two tenant credentials each retrieved the expected owned document. A cross-tenant lookup and an absent lookup both returned 404.

The 50.063 s cold request spent 16.541 s resolving reranking metadata, 9.726 s expanding children, 7.383 s loading reranking artifacts and 4.468 s projecting hits. Its DB admission wait rounded to zero. A separate 23.943 s cold request waited 6.131 s for DB access and spent 15.154 s loading reranking artifacts. Device-wide mean read service plus queue time was 36.11 ms in serving only and 3.26 ms during writes. Those measurements include concurrent recovery. This replay resolves the earlier sustained-write and catch-up failures on this corpus. The cold tail and skipped arrivals remain material, and the comparison cannot assign the end-to-end improvement to any single change.

### Idle graph directory discovery

On the serving shard of the `b853ec9614` replay, operation 374 queued behind three readers and waited 8.405 s to acquire exclusive apply admission. It released admission 30 µs later. Query 482 entered the database during that wait. The captured caller address resolves to the common portable-runtime apply wrapper, which prevents exact attribution of operation 374 to an individual maintenance task.

A separate 22-second trace of the same executable on the stopped-and-restarted disposable copy recorded 495 entries into that wrapper without client traffic. Graph endpoint cleanup accounted for 335, artifact metadata repair for 154, schema publication for three and replication outbox flushing for three. These counts identify recurring callers during the diagnostic. They cannot distinguish which caller made the earlier operation 374.

The focused regression deletes the incoming-directory ready marker on a table with no graph index. Standalone cleanup and replicated batch planning formerly requested exclusive apply admission once each to discover that no directory work existed. Both now discover index membership under shared admission before requesting exclusive access. Actual queued endpoint cleanup still runs even if the index is absent. The test then installs a graph index and verifies the same maintenance step completes directory backfill. The matched latency results above precede this change.

### Isolating sorted metadata reads

The frozen serving shard's base segment contains one 23,788,411-byte vector directory with 290,936 rows in 1,137 blocks. It was the only immutable posting segment on that shard in the frozen source. Three delta segments present after replay contained zero metadata values and zero metadata tombstones. During the 50.063-second request, 319 process-wide major-fault samples mapped to the serving base: 131 in base postings, 123 in the centroid directory, 64 in the vector directory and one in posting state. These samples span concurrent readers and maintenance.

Set `ANTFLY_BENCH_POSTING_METADATA_ONLY=1` alongside `ANTFLY_BENCH_POSTING_READS=1` for the eight-caller base-directory fixture. Each caller resolves 521 deterministic IDs through the production sorted lookup in batches of at most 256. It checks every returned metadata byte. The benchmark evicts the synced file before each arm, reports opening I/O separately and repeats the lookups warm. The directory arm changes Linux advice on the pages containing the vector directory after opening the readers. The normal arm uses default Linux advice from open onward.

| Advice | Open reads / bytes | Slowest cold caller, two trials | Query device reads | Query bytes |
|---|---:|---:|---:|---:|
| Random | 55 / 225,280 | 14.997–15.005 s | 4,492 | 18,399,232 |
| Bounded checksum | 55–56 / 225,280 | 7.699–7.704 s | 2,306–2,318 | 18,399,232 |
| Default on directory after open | 55 / 225,280 | 0.008–1.400 s | 15–448 | 33,468,416 |
| Default on whole mapping | 13–18 / 20,975,616 | 0.002–0.007 s | 3 | 6,283,264 |

These local Linux trials used four container CPUs, 512 MiB and a 300-read-IOPS cap. Whole-mapping advice moved substantial I/O into open. Directory-only advice also increased query bytes by 82% over the bounded checksum policy. The fixture measures a broad batch on an otherwise idle device. It does not measure contention with recovery or sparse-reader eviction.

On a first mapped metadata lookup, the row index and the metadata it authenticates occupy adjacent parts of the same block. Issuing one bounded hint for the block lets Linux fetch both before the reader verifies the index and then the metadata. The combined hint is limited to 256 KiB and the maximum possible leaf-plane size must be at most one quarter of the hinted span. Larger and leaf-heavy blocks retain separate hints. The reader verifies both checksums before returning the value.

In two metadata-only cold trials the slowest caller fell from 7.699–7.704 s to 3.696–3.800 s. Device operations fell from 2,306–2,318 to 1,124–1,126, and bytes increased from 18,399,232 to 18,444,288 (0.24%). In the mixed fixture, the slowest broad caller fell from 7.89–7.91 s to 4.303–4.398 s, with 1,302 device reads versus 2,374. The slowest sparse caller in each mixed candidate wave took 99 and 108 ms. The sparse-only candidate read 323,584 bytes in 16 operations versus 307,200 bytes in 27 operations in the earlier bounded trial. Sparse maximum latency varied substantially between trials. These are storage-fixture measurements on the local capped Linux VM.

### Matched replay at `32bc1c7c96`

The 4-vCPU, 8-GiB VM acknowledged all 128 batches (16,384 rows) in 66.185 s, or 247.55 rows/s. Batch p95, p99 and maximum were 0.962, 1.772 and 2.261 s. Neither this run nor its predecessor recorded a vector WAL suffix-limit wait. In the slowest batch, 1.770 s elapsed in primary LSM WAL append and sync, and 0.319 s in source WAL sync. Moving the vector checkpoint trigger earlier would leave both durable operations on the write path.

| Phase | Successful / scheduled | Skipped at client limit | Timeouts | Successful p95 / p99 / max (s) |
|---|---:|---:|---:|---:|
| Serving only, cold start | 186 / 408 | 222 | 0 | 22.697 / 59.101 / 60.051 |
| During passage writes | 99 / 99 | 0 | 0 | 2.139 / 3.576 / 3.576 |

All 28,500 hits respected the tenant filter. Eight queries completed in both phases and preserved their rankings. The predecessor's cold maximum was 50.063 s with 194 skipped arrivals. Device mean read latency during the cold phase rose from 36.11 to 89.16 ms across these runs. The scheduled arrivals that the client skipped have no request latency observation.

After restart, the first catalog response arrived at 1.301 s, the last acknowledged document at 3.255 s and the missing-document 404 at 3.304 s. The first successful dense request completed at 29.234 s after four five-second timeouts. At the 90-second quiet check, the replacement had applied sequence 8560 against target 8689. It had advanced to 8658 at the last observation of that process. An untimed follow-up restarted the same disposable volume again with no new ingestion. By its 5.078-second sample the replacement had applied 8689 of 8689 and indexed 1,112,064 rows. The last acknowledged vector ranked first in a broad top-100 search (8.448 s) and in an ID-scoped lookup (178 ms). Time to convergence during the first restart remains unknown.

### Bounded checksum reads across concurrent queries

On the four-CPU local Linux fixture capped at 300 read IOPS, eight readers issued identical requests in each arm. A process-wide 1 MiB budget limits page-aligned hints held through checksum consumption. A reader that cannot reserve space proceeds by demand paging. Large mapped posting payloads and segment indexes feed the existing CRC in chunks of at most 256 KiB. Heap-backed input and already verified entries keep their direct paths.

| Cold fixture, two trials | Demand CRC, slowest caller | Bounded CRC, slowest caller | Device reads, demand / bounded | Device bytes in each trial |
|---|---:|---:|---:|---:|
| Centroid directory | 6.513–6.604 s | 0.599–0.686 s | 1,978 / 176–200 | 8,101,888 |
| Quantized postings | 1.503–1.598 s | 1.504–1.600 s | 464 / 464 | 8,859,648 |
| Centroids, postings and metadata | 11.895–12.000 s | 5.897–6.100 s | 3,585 / 1,775–1,832 | 35,676,160 |

Use `ANTFLY_BENCH_POSTING_PLANE=centroid|posting|together` with the posting fixture. Set `ANTFLY_BENCH_POSTING_DEMAND_CRC=1` for the demand control. Both arms use the same production nested-directory advice. The centroid check scores the same 2,624 candidates, validates every first coordinate and checks the top-ranked ID. The combined arm also checks posting codes and metadata IDs. Each wave reports elapsed time, slowest caller, reads and bytes, then repeats warm.

In the separate metadata overlay fixture, set `ANTFLY_BENCH_POSTING_METADATA_ONLY=1` and `ANTFLY_BENCH_POSTING_DELTAS=0|1|4`. Each immutable delta replaces or deletes every eighth ID and the test checks every result. Before adding chunked segment CRCs, the slowest cold caller was 3.697–3.769 s for the base, 3.693–3.695 s with one delta and 3.694–3.763 s with four. Opening the readers took 0.030–0.196, 1.209–1.299 and 4.610–4.696 s respectively. The retained serving shard had only a base segment. These synthetic deltas exercise precedence and segment-open costs.

### Replacement progress and acknowledged writes under active reads

In the retained run at `32bc1c7c96`, 276 of 324 incomplete replacement reconciliation attempts ended at algebraic catalog refresh before restart. Of 157 incomplete attempts sampled after restart, 104 stopped there. The other attempts stopped at owner publication admission. An unchanged catalog refresh requested exclusive access even when the database had no algebraic indexes. The focused catalog test holds a reader open and exercises empty, unchanged and changed configurations. Only the configuration change requires exclusive access.

The owner test pauses preparation, acknowledges a vector-bearing write, and exercises publication and named repair. With a lease held across repair, it checks progress through the last acknowledged sequence, ranking on the successor, and document access through the held lease. It repeats the checks after restart and separately invalidates a candidate by changing the catalog while preparation is paused. Structural publication retains its exclusive fence. A completed whole-catalog configuration can be reused for bounded repair against its exact catalog revision, descriptor and root generation.

With dense open deliberately paused, the public document handler authenticates two API keys. Both tenants read their own document, receive 404 for the other tenant's document, and receive 404 for a missing key. The route in the fixture maps the test table to a single group. Startup profiling emits separate timestamps for primary WAL replay and storage row-policy gate installation. Tenant access at the API is independently exercised by the public read assertions.

The synthetic matched-VM write fixture runs 32 batches of 128 vector-bearing documents with production primary LSM options and a concurrent source-vector reader. It recovered all 4,096 primary rows and vectors on reopen. Batch p95 was 54.657 ms and maximum was 78.540 ms. The reader completed 522,343 lookups. In the slowest batch, the source-file sync took 55.325 ms and the primary-file sync took 22.009 ms. Across the 32 batches, primary-lock admission p95 was 0.010 ms, source write syscall p95 was 0.117 ms and primary write syscall p95 was 0.017 ms. These intervals are paired begin/end events, including the sync syscall within each WAL operation. The source vector must be durable before the primary reference can recover. The failed-prepare, ambiguous-primary-commit and grouped-acknowledgement tests exercise these ordering boundaries.

Run the synthetic fixture with `ANTFLY_BENCH_PASSAGE_WAL=1` and the suite filter `durable passage writes during vector reads benchmark`. Add `ANTFLY_BENCH_WRITE_STALL_TRACE=1` for the per-batch monotonic timestamps. The API workload also accepts `--verify-replacement` to keep a scoped reader active after its scheduled writes and verify last-vector rank in the same process.

With chunked CRC enabled, two cold runs of the capped metadata fixture opened the base in 0.056–0.194 s, one delta in 0.207–0.288 s and four deltas in 0.305–0.611 s. The slowest of the eight lookup callers took 3.695–3.708, 3.596–3.605 and 3.687–3.692 s respectively. All lookups checked update and deletion precedence and repeated warm.

### Ordered WAL and cold rerank controls

In the 59.101 s profiled serving request on `32bc1c7c96`, 4 of 521 rerank members hit the generation-scoped row cache. The remaining 517 needed metadata. The profile attributed 17.435 s to metadata, 9.567 s to vector artifact reads and 14.386 s to child expansion. The 27.002 s vector-load total includes metadata and artifact reads. Of 501 major-fault samples in the overlapping process-wide interval, 262 mapped to the serving shard's posting segment, 198 to the replacement shard's vector blocks, 31 to serving segments and 10 to serving vector blocks. Per-request attribution comes from the query profile. The 60.051 s maximum did not have a request profile.

The supplied-vector WAL control uses the same transactions, source vectors, production primary settings and concurrent reader with `ANTFLY_BENCH_PASSAGE_INLINE_WAL=1`. Inline mode stores the bytes and document in one primary transaction. External mode durably prepares the source bytes before committing the primary reference. Each arm checks all 4,096 documents and vectors on reopen. Two trials in external–inline–inline–external order on the matched disk yielded:

| 32 durable batches of 128 | Write p95 | Throughput (rows/s) | Primary / source WAL append bytes | Reopen storage handles | Concurrent seed lookups/s |
|---|---:|---:|---:|---:|---:|
| External payload | 32.4–85.5 ms | 2,612–4,898 | 1,064,830 / 12,978,176 | 20.0–39.0 ms | 385,000–425,000 |
| Inline primary WAL | 29.5–34.0 ms | 4,788–5,142 | 13,481,598 / 0 | 13.9–19.4 ms | 101,000–107,000 |

The inline control also changes the seed reader's storage path and puts the vector bytes through primary LSM compaction. The fixture does not measure long-run write amplification. Both trials retained the configured durability, and the external layout continues to support dedicated vector access.

The subprocess crash regression pauses a real generated-embedding callback on the superseded text. It acknowledges an updated document plus two distinguishable supplied vectors and immediately sends itself SIGKILL. A fresh process opens the same primary LSM and external source store. It verifies both documents, every supplied coordinate, and the new generated coordinates and source hashes. The same-process replacement regression uses a five-second deadline for asynchronous progress and requires coverage of sequence two (the seed and acknowledged update). It passed five consecutive standalone runs on each branch with the old lease held across repair.

The isolated candidate-layout prototype uses the existing eight-caller `cold mapped exact candidate latency benchmark`. Set `ANTFLY_BENCH_DENSE_COLD_READS=1`, `ANTFLY_BENCH_DENSE_COLD_CONCURRENT=1` and `ANTFLY_BENCH_DENSE_REFERENCE_LAYOUT=separate|embedded`. Add `ANTFLY_BENCH_DENSE_REFERENCE_SPARSE=1` for one candidate per caller. Both arms group exact reads by block in bounded waves. Separate mode stores an 8-byte candidate ID and uses sorted metadata batches. Embedded mode stores a 24-byte candidate record with its immutable generation, shard and row. The fixture checks generation, shard, member revision, every coordinate and every exact score against the same oracle.

| Eight callers on Linux, 300 read IOPS | Cold slowest caller | Physical reads | Bytes read | Warm slowest caller |
|---|---:|---:|---:|---:|
| Separate, one candidate each | 78.5–81.0 ms | 27–30 | 561,152 | 0.012–0.041 ms |
| Embedded, one candidate each | 52.7–59.5 ms | 24 | 98,304 | 0.011–0.021 ms |
| Separate, 709 candidates each | 15.825–15.969 s | 4,760–4,789 | 29,503,488 | 0.901–1.116 ms |
| Embedded, 709 candidates each | 15.875–15.885 s | 4,767–4,777 | 29,130,752 | 0.698–0.923 ms |

Each arm ran twice with private cold files and zero warm device reads. The eight-caller wave finished within 1.4 ms of the slowest caller in each cold trial. Co-locating references saved sparse lookup I/O. Broad trials still needed roughly 4,770 reads for eight callers. These results support retaining the production format while investigating the actual vector payload reads. The separate WAL layout trials above used the matched VM while a release build was running on the host.

### Matched corpus qualification on a17ea4db15

The 4-vCPU, 8-GiB Wolfspider guest ran the release binary from the v0.3.x PR at `a17ea4db15` (SHA-256 `fa0f01d72686c5838dd9bdc74947eda2796581b99b33ed1ac61112c50c830def`). Reads followed the frozen arrival schedule with eight client slots. Quantiles describe completed requests. An arrival skipped at the slot limit has no measured latency.

| Timed operation | Completed / scheduled | Skipped | Errors or timeouts | p95 | p99 | Maximum |
|---|---:|---:|---:|---:|---:|---:|
| Cold serving reads | 229 / 408 | 179 | 0 | 20.771 s | 41.177 s | 42.310 s |
| Reads during writes | 105 / 105 | 0 | 0 | 1.268 s | 1.661 s | 1.791 s |
| Durable 128-row batches | 128 / 128 | 0 | 0 | 1.409 s | 1.935 s | 2.013 s |

All 16,384 writes acknowledged in 68.725 s (238.4 rows/s). Across the read checks, 33,400 hits stayed in scope and all 21 overlapping arrivals preserved their rankings. The worst write spent 1.730 s waiting for primary apply. Source and primary syncs took 76 and 48 ms respectively. No batch reached the vector WAL suffix limit.

After the timed phase, 62 scoped reads succeeded while the replacement advanced in the same process. At the 32.289 s sample its applied and target sequences both reached 8689, with 1,112,064 rows indexed. The last acknowledged vector ranked first in both a broad top-100 query (13.528 s) and a targeted query (59 ms). After restart, the listener opened at 1.241 s, catalog access succeeded at 1.395 s, the replacement shard completed primary WAL replay at 1.447 s and installed its storage policy gate at 1.753 s. A serving-shard dense query succeeded at 1.534 s. The acknowledged document matched at 3.872 s and the absent ID returned 404 at 3.926 s. Each tested tenant could read its own document and received 404 for the other tenant's document. The storage policy phase was disabled in this deployment. Tenant filtering was exercised through the authenticated API.

The slowest profiled cold request took 41.687 s; the 42.310 s maximum had no request profile. All 521 rerank mappings missed the row cache. Metadata took 21.418 s, vector artifact reads 5.625 s and child expansion 0.336 s. Of 285 major-fault samples across the process in that interval, 176 fell in replacement vector blocks, 56 in serving postings, 30 in serving segments, 15 in replacement postings and eight in serving vector blocks. These samples include concurrent requests and background work.

A separate request waited 6.015 s for DB access. The symbolized acquisition trace identified artifact-repair metadata maintenance queued behind six readers. Writer preference held up a later query until maintenance acquired and released the lock. The exclusive work took under 1 ms. The subsequent fix lets scheduled maintenance inspect outstanding work under shared access when the exclusive lock is busy. Durable repair and aged collection audits retain fair admission. The focused regression holds one reader open through an idle maintenance turn and admits a second reader. The corpus timings above precede this follow-up.

### Scoped dense admission and cold payload placement

The scoped Zig regression pauses an alpha query after it captures the primary transaction, algebraic tenant filter, ANN generation and exact-vector source. An exclusive checkpoint installs a freshly opened source at the same logical sequence. A beta query using the same query vector returns only its own document before the alpha query resumes and returns its original result. An explicit document exclusion returns zero hits. Two distinct source/ANN bundles may be pinned per index. Concurrent readers share each bundle; a third distinct bundle falls back to synchronized search. For overlapping bundles the earlier bundle's counted file extents must fit within the incoming bundle's extent size. This accounts for vector blocks, posting segments and their committed WAL extents. It is a logical file-retention bound, separate from RSS and primary-store snapshot accounting.

Eligible document-scoped dense queries use this path by default. Setting `ANTFLY_EXPERIMENT_QUERY_SNAPSHOT=0` disables it, and `1` also enables eligible unfiltered queries. A store with an incomplete generation, residual filter, unavailable ordinal proof, or an unsupported visibility policy uses synchronized execution. The catalog lease continues to protect the lifetime of the index.

Run `zig build install-source-vector-checkpoint-bench --release=fast` from `zig/` for a native build. On Linux, pass that binary to `sh scripts/bench/dense-layout-matrix.sh` from the repository root. For comparable device receipts, put the runner in a disposable cgroup capped at 300 read IOPS and set `ANTFLY_BENCH_DENSE_IO_DEVICE` to the backing device's major:minor. This local trial used four virtual CPUs, 512 MiB and one fresh file per arm. Eight fixed callers each queried one member or 709 members drawn from neighboring lists. Every returned coordinate and exact L2 score was checked. The narrow fixture has one primary placement per member and overlapping query windows. Production multi-list membership and shortlist dispersion can reduce locality.

| Competing scan | Candidates per caller | Payload order / directory | Cold slowest / wave (ms) | Physical reads / MiB | Warm slowest (ms) |
|---|---:|---|---:|---:|---:|
| off | 709 | member / separate | 11,514.42 / 11,514.68 | 3,478 / 14.01 | 1.046 |
| off | 709 | member / compact | 11,406.72 / 11,406.96 | 3,462 / 13.57 | 0.528 |
| off | 709 | posting / compact | 1,351.70 / 1,351.94 | 445 / 12.99 | 0.439 |
| off | 1 | member / separate | 13.31 / 14.15 | 11 / 0.48 | 0.015 |
| off | 1 | member / compact | 21.97 / 22.17 | 10 / 0.04 | 0.002 |
| off | 1 | posting / compact | 14.88 / 17.62 | 17 / 0.07 | 0.005 |
| on | 709 | member / separate | 12,140.51 / 12,141.40 | 3,634 / 35.38 | 1.914 |
| on | 709 | member / compact | 12,087.32 / 12,087.71 | 3,630 / 34.57 | 3.074 |
| on | 709 | posting / compact | 2,042.28 / 2,042.46 | 606 / 33.24 | 0.494 |
| on | 1 | member / separate | 61.49 / 62.59 | 30 / 2.36 | 0.013 |
| on | 1 | member / compact | 57.11 / 58.02 | 29 / 2.41 | 0.006 |
| on | 1 | posting / compact | 92.31 / 92.55 | 23 / 0.82 | 0.011 |

The compact ordinal plane occupied 128 KiB for 16,384 vectors. The standalone hashed-ID variant needs 16 bytes per entry. Cold compact-plane open took 1.13–77.70 ms. The vector artifact was 51,920,996 bytes in every arm and its build took 42.55–84.54 s. The scan-on device counters include both the measured wave and an independent direct sequential reader. Each cell represents one cold wave and one warm wave. The warm pass and the later trials can experience different host scheduling.

A compact directory alone removed little of the broad I/O. Posting-order payloads plus adjacent-range read-ahead reduced broad physical operations at a similar byte count. One-candidate requests did not consistently improve. Production now merges adjacent advice ranges within its existing request waves and preserves source generation, slot identity, and ranking. The compact directory and posting-order writer are benchmark variants. Adoption of a new disk layout requires a representative membership distribution and the cost of duplicating or relocating shared members. The retained-corpus measurements above came from the earlier revision.

All twelve timed Zig processes completed their correctness checks. The shell runner reported a syntax error after the last result because the repository header tool rewrote its bind-mounted script during execution. The final script subsequently completed all twelve dispatches and cleanup in the same Linux image with a no-op benchmark.

### Replaying the retained rerank metadata requests

The standalone Linux benchmark opens a retained AFPS file read-only and calls the production AFVD sorted metadata lookup. It needs one base segment and a private JSON manifest. Each outer array entry is one query. Each inner entry has an integer member ID and its expected metadata string, in rerank candidate order. The benchmark sorts within 128-candidate waves, matching the maximum batch size in the sampled 768-dimensional query, and compares every returned value to its expected metadata. It starts with file eviction and fresh checksum state, times opening separately, and repeats the queries warm. Run one and eight callers in separate processes. Set the device counter to the actual data device in the container's cgroup. Use a disposable file copy for cold eviction.

```sh
TARGET=aarch64-linux-musl scripts/bench/build-retained-metadata.sh -femit-bin=/tmp/retained-metadata
# Inside a Linux container on the target architecture, with the file on its data disk
ANTFLY_BENCH_DENSE_IO_DEVICE=253:16 /tmp/retained-metadata serving.afps manifest.json 1
ANTFLY_BENCH_DENSE_IO_DEVICE=253:16 /tmp/retained-metadata serving.afps manifest.json 8
```

The retained capture used eight scoped queries whose ordered top-100 results matched their timed results. Each candidate count matched the server's rerank count (376–899 per query). The first query had 521 candidates. Expected metadata came from an independent full-directory enumeration. The experiment preserved AFPS offsets and used the same cold segment, VM disk, 4 vCPUs and 300-read-IOPS cap across arms. Each comparison used control/change/change/control ordering. The benchmark isolates the base metadata directory. It excludes the HBC traversal, source payload lookup, projection, and concurrent replacement activity.

| Final metadata lookup | Control | Coalesced requested blocks |
|---|---:|---:|
| First query, cold | 1.37–1.43 s | 0.89–0.90 s |
| First query, device reads / bytes | 417 / 9,793,536 | 269 / 9,875,456 |
| Eight concurrent queries, slowest cold caller | 4.07–4.85 s | 2.97–3.36 s |
| Eight concurrent queries, device reads / bytes | 1,194–1,216 / 23,605,248 | 906–1,025 / 23,605,248 |

In the one-candidate controls, both versions issued one physical read (20,480 bytes) for one caller and three reads (73,728 bytes) for eight callers. Sub-11-ms latencies were variable. All warm passes in the final comparison had zero device reads. Independently issuing four speculative hints increased device operations. Expanding to neighboring blocks based on prior demand increased single-query bytes. The production change coalesces only ranges covered by the sorted requests, allows up to 25% gap bytes, and retains the existing byte budget and independent block checksums. It changes no persisted representation.

On the predecessor server revision `c254a7ed42`, 141/408 cold arrivals succeeded and 267 were skipped. Successful p95/p99/max were 58.668/63.380/64.482 s. During writes, 174/209 succeeded, 35 were skipped, and p95/p99/max were 9.642/14.243/14.666 s. A separate host compiler overlapped part of the replay. The first cold request spent 24.17 s in rerank metadata lookup, 7.12 s reading artifacts and 5.60 s loading projected documents. These clocks cover different stages and some nested counters overlap. The isolated benchmark reproduces expensive physical lookups but does not reproduce the full 24.17 s. All eight subsequent diagnostic queries used HBC and declined the detached DB snapshot at request eligibility.

All 128 batches acknowledged. In the same process, the replacement reached sequence 8690/8690, and the last acknowledged vector ranked first in both broad and targeted queries. The continuing reader recorded 672 successes and 406 ValueErrors, so the combined continuous-serving check failed. The checker aggregates several positive-control failures under one exception. These counts do not identify which condition failed.

To iterate on a laptop without retained data, generate the deterministic public fixture with the same small executable. It writes 290,936 synthetic rows in the production AFPS/AFVD formats and eight synthetic shortlists with the captured query sizes. It creates new files exclusively. The following ran on local ARM64 Docker Desktop with its data disk at `/dev/vda` (254:0):

```sh
TARGET=aarch64-linux-musl scripts/bench/build-retained-metadata.sh -femit-bin=/tmp/retained-metadata
docker run --rm --network none --cpus 4 --memory 512m \
  --device-read-iops /dev/vda:300 -e ANTFLY_BENCH_DENSE_IO_DEVICE=254:0 \
  -v /tmp/retained-metadata:/bench:ro alpine:3.22 sh -ec \
  '/bench --generate /tmp/fixture.afps /tmp/queries.json &&
   /bench /tmp/fixture.afps /tmp/queries.json 1 &&
   /bench /tmp/fixture.afps /tmp/queries.json 8'
```

In the local control/change/change/control comparison the first cold lookup went from 1.39–1.40 s and 422 reads to 0.49–0.50 s and 142 reads. For eight callers the slowest went from 3.70–3.80 s and 1,130–1,132 device reads to 1.70–1.80 s and 527–536 reads at the same 21,946,368 bytes per wave. Warm waves used zero device reads. The synthetic workload favors adjacent requested blocks more often than the retained shortlists.

The contention control keeps the query and its storage layout fixed. Inside the same disposable, IOPS-limited container, generate the fixture as above and run the following script. Keep all readers in the measured cgroup. Device counters now include their reads. The file contains synthetic bytes and is independent of the metadata directory.

```sh
dd if=/dev/zero of=/tmp/competitor bs=1M count=64 conv=fsync 2>/dev/null
dd if=/tmp/competitor iflag=direct of=/dev/null bs=4096 count=1
i=0
while [ "$i" -lt 16 ]; do
  (while dd if=/tmp/competitor iflag=direct of=/dev/null bs=4096 \
     skip=$((i * 768)) count=768 2>/dev/null; do :; done) &
  i=$((i + 1))
done
sleep 1
/bench /tmp/fixture.afps /tmp/queries.json 1
```

With those readers running throughout a control/change/change/control comparison, the 521-candidate metadata lookup took 35.40–36.10 s on the control and 12.70–14.10 s with coalescing. Each metadata value matched the oracle. This experiment reproduces a tens-of-seconds metadata delay through device contention. It does not establish which tasks competed with the production query or reproduce end-to-end retrieval. During the retained server's serving-only phase, device reads averaged 132 ms per operation across concurrent activity.

The retained payload-only experiment matched all 5,307 distinct candidate members from the eight queries. Equal vector bytes can belong to distinct document-specific artifact identities. Native positions were resolved using checksummed manifests, block indexes, and committed WAL frames with per-member identity and exact float32 payload checks. The scorer grouped up to 16 candidates per positional-read window, used the same exact cosine arithmetic on both layouts, and verified the ordered scores and member IDs on all four cold/warm pairs. Broad cold waves took 75.50–76.69 s for native physical positions and 67.15–67.91 s for posting order. Physical reads fell from 5,287 to 4,966–4,967 and bytes from 37,511,168 to 29,519,872. These results cover the scorer's disk reads, including WAL-backed positions that may be RAM-resident in the server. The 0.98 MiB duplication estimate compares two *packed* layouts. A separate payload copy alongside the authoritative store would itself require about 339 MiB on this shard.

An equal-storage control separated physical ordering from packing and deduplication. Both arms used one 354,938,880-byte exact-vector file and the same shortlist and scorer. On broad queries, frozen input order issued 4,759–4,761 physical reads (27,799,552 bytes) versus 4,967–4,968 (29,519,872 bytes) for posting order. The slowest caller was 28.64–51.55 s in input order and 50.52–58.47 s in posting order. The eight single-candidate queries read 45,056 bytes in eight operations in both arms. All per-query score/rank hashes agreed across cold and warm runs within each shape. Individual broad shortlists spanned 172–414 posting lists. These results favor retaining the production payload format.

To replay a private placement plan with the standalone scorer, use `zig build-exe -OReleaseFast -target aarch64-linux-musl -lc zig/bench/vectors/retained_payload.zig -femit-bin=/tmp/retained-payload` from the repository root. On Linux, run `/tmp/retained-payload plan.json native` and `/tmp/retained-payload plan.json posting` in isolated containers on the same disk. The JSON plan has a `paths` array (packed file first), and eight `queries`, each carrying an `ordinal`, a 768-float `vector`, and ordered `rows`. Each row has its member `id`, native file index `file`, native byte `offset`, and packed byte `packed_offset`. Compare the SHA-256 of ordered member IDs and exact scores per query before comparing timings.

Append a frozen query ordinal to either command for the one-caller control. Omitting the ordinal launches all eight against the same files. The Linux wave receipt includes elapsed time for the entire wave and each caller, logical read counts and bytes, ranking digests, and before/after cgroup I/O counters. For a quick local correctness check, run `zig test zig/bench/vectors/retained_payload.zig -lc` on the host. It exercises both layouts and eight simultaneous readers against a hand-derived cosine ranking, including ties, two read waves and a deliberately misdirected vector reference.

### Active serving and replacement freshness probes

Run `python3 scripts/bench/passage_lifecycle.py URL PLAN.json RECEIPT.jsonl` against a disposable replacement table. The plan supplies `active_table`, `replacement_table`, `active_row`, and `replacement_row`. Each row needs `id`, `tenant`, `page`, and a numeric `vec`. Choose a previously verified active document and a fresh replacement ID with a distinct vector. Provide tenant API-key Authorization headers through `ANTFLY_ACTIVE_AUTH` and `ANTFLY_REPLACEMENT_AUTH`, and a writer header through `ANTFLY_WRITER_AUTH`. The runner inserts one replacement document and leaves it available for inspection. For a scheduled workload, pass its write dispatcher to `run_http(..., write_schedule=...)`; it must return immediately after the last tracked acknowledgement. Extra probe traffic belongs in a diagnostic run or a declared common schedule.

The runner first verifies the active result and checks the new replacement ID is absent. A separate reader repeats the targeted active lookup throughout writes and catch-up. Dispatch wakes the reader so even a short write can overlap a sample. Every query records transport status, inner query status, hit count, ID match, tenant match, projection match, rank and duration; the receipt omits document contents and credentials. A zero count of active reads overlapping dispatch and acknowledgement means the test did not sample that interval and the CLI exits unsuccessfully. After a committed write the runner samples applied and target sequences, a targeted replacement query, and a broad tenant-scoped query. It records first observed targeted visibility and first observed broad rank one separately from the ACK. These are polling observations. Each probe samples the sequences before its own lookup and allows one outstanding request, and successful rank alone does not prove the replacement has drained its entire backlog.

#### Eight frozen queries on the retained serving index

On the matched 4-vCPU, 8-GiB VM, each binary served one cold wave and one warm wave of eight requests. A successful request had to return the frozen ordered results under the tenant credential. The two binaries succeeded on different cold requests. The cold latency comparison uses the five ordinals that succeeded on both.

| Metric | Control `c254a7ed42` | Candidate `68a5102737` |
|---|---:|---:|
| Cold requests matching the frozen ranking | 6/8 | 6/8 |
| Cold end-to-end median, five shared successes | 95.72 s | 107.43 s |
| Cold end-to-end maximum, five shared successes | 95.98 s | 107.60 s |
| Median HBC search time, five shared successes | 78.42 s | 92.65 s |
| Median reranked vectors, five shared successes | 737 | 737 |
| Maximum rerank metadata time, five shared successes | 23.78 s | 18.78 s |
| Warm requests matching the frozen ranking | 8/8 | 8/8 |
| Warm end-to-end median, eight successes | 0.16 s | 0.10 s |

Each binary returned two first-pass API errors. The receipt preserved the failure class but omitted the specific response codes. The lower metadata maximum coincided with a higher end-to-end median in this single cold wave. These paired timings describe successful requests only.

#### One acknowledged vector on the retained replacement index

On the same VM, candidate `68a5102737` accepted a new synthetic unit vector on a disposable copy in 119 ms with `sync_level=write`. The active tenant query returned the expected document in 124/124 reads, including one that overlapped the write. Independent targeted and broad replacement queries first returned the expected row at rank one 0.75 s and 70.44 s after acknowledgement, respectively. The status samples preceding those successful queries showed applied/target sequences of 8692/8693 and 8693/8693. No response exposed a foreign tenant. Poll completion times include request latency. This one-row exercise verifies the observation protocol and gives no distribution for migration latency.

### Gates before retained-corpus qualification

* **Cold search.** First identify the dominant production operation in a frozen eight-query wave and the reason for each unsuccessful request. Exercise that operation through its production Zig entry point with deterministic queries and an independent ranking oracle. Compare one and eight callers, cold and warm, with the same resource limits. Record physical reads and bytes, errors, wave completion time and slowest caller. Require the fixture to exhibit the production failure or contention signature on the control. Across repeated counterbalanced trials, require correct ordered tenant-scoped results for every request, lower cold maximum and wave time beyond control variability, and check warm latency, sparse-read amplification and memory. Report the cold-cache reset and verify it with device counters.
* **Continued serving.** Pause recovery preparation at a deterministic barrier, keep a known-positive tenant reader active, acknowledge vector-bearing writes, and require successful reads that overlap writes. Verify document ID, tenant and projected contents, plus denial of foreign documents. After releasing the barrier, keep readers active until the replacement reaches the last acknowledged sequence in the same process. Verify the supplied vector by ID and at rank one in a broad tenant query. A stale publication must be rejected. Demonstrate the test detects a known-bad revision or an injected fault, including a wrong or empty active result.
* **Qualification.** Run these focused tests without building the full server. Once both gates pass, use one exact-revision matched replay to check the same invariants on the retained corpus, including skipped arrivals, failures and per-phase latency. Keep failed requests in the denominator.

#### Matched-VM latency targets

Use the 4-vCPU, 8-GiB Wolfspider VM for absolute times. These are engineering acceptance targets. The local Zig tests check the failure mechanism, correctness and repeatable relative improvement.

| Workload | Target |
|---|---|
| Cold dense search | p95 ≤2 s across repeated independently cold waves. For every eight-reader wave, slowest request and whole wave each ≤5 s. |
| Warm dense search | p95 ≤300 ms and p99 ≤1 s over at least 1,000 requests. |
| Serving during replacement at 2 scheduled reads/s | p95 ≤1 s, p99 ≤2 s, maximum ≤5 s. Every scheduled read must complete with the expected scoped result. |
| Supplied-vector writes, 32 rows per batch, `sync_level=write` | Batch acknowledgement p95 ≤500 ms and maximum ≤2 s. Verify acknowledged rows recover. |
| Replacement freshness under continued reads | From final acknowledgement, first correct targeted hit ≤2 s. Applied sequence must reach the acknowledged target and broad tenant search must return the final vector at rank one within 10 s in the same process. Record both observations independently. |

Time search from client dispatch to the complete response, and each concurrent wave from release of the readers to the last completion. For scheduled serving, start at scheduled arrival to include client queueing. Require zero errors, skipped arrivals, timeouts, scope violations and ranking mismatches. Report counts alongside latency quantiles and identify any target lacking enough samples or receipt fields as unverified.

#### Cold owner admission and bounded serving follow-up

A second cold wave traced eight requests through owner admission on the matched VM. On candidate `68a5102737`, all eight spent 57.386–57.392 s between entering owner admission and entering the kernel query. Five returned the frozen scoped results at about 57.8 s end to end, with about 0.38 s in the database request profile. Three returned HTTP 503 after entering the kernel. On control `c254a7ed42`, all eight spent about 13.98 s in owner admission. Four then failed with HTTP 503 and the four successful database profiles took 70.69–72.14 s. All eight warm requests matched on each binary. The public route logged `StorageReadTemporarilyUnavailable`. These receipts localize two intervals: they do not distinguish catalog descriptor acquisition from opening or waiting for an owner, or establish the kernel decision behind the 503.

On a disposable replacement table, 32 sequential batches of 32 supplied vectors committed with `sync_level=write`. Nearest-rank acknowledgement p95 was 527 ms and maximum was 751 ms. The active known-positive tenant read succeeded 330/330 times and 18 reads overlapped the write schedule. After the final acknowledgement, targeted visibility was first observed at 166.61 s and applied/target equality (8725/8725) at 173.26 s. The only broad search sampled after observing equality timed out at the 180 s deadline. Broad rank one was unverified. The active reader polled after each completion, so this trial establishes correctness for observed reads and cannot qualify the scheduled two-reads-per-second latency gate.

In a separate 32-batch repeat on the same candidate, all 158 active reads were correct and 29 overlapped dispatch through final acknowledgement. The final row first appeared by ID at 72.50 s and ranked first in broad search at 73.45 s. The replacement shard logged 73 publication refusals due to other owner leases after the last write. Of those, 72 occurred while one kernel query held its owner lease from 0.05 s to 72.42 s. A second query spent 62.51 s in the kernel over the same interval. The subsequent broad query completed in 0.40 s. This establishes contention at the publication fence. The receipt cannot distinguish when the row became searchable during either outstanding lookup or attribute its entire observed latency to a declined publication.

#### Single-reader and eight-reader controls

On candidate `68a5102737`, frozen ordinal 0 returned the expected ordered results in 2.456 s alone and 15.634 s in an eight-reader wave. All eight cold requests succeeded in this wave, completing within 15.67 s. For ordinal 0, HBC rerank vector-load time rose from 1.49 s to 14.63 s. In the eight-reader arm, metadata lookup took 8.40 s and artifact reads took 6.24 s. Both arms used the existing immutable-file eviction procedure at startup. The previous 503 and long owner-admission wait did not recur in this pair. Both the admission delay and the concurrent rerank cost therefore need distinct controls.

Run the production cold-open notification gate directly from `zig/`:

```sh
zig test --dep antfly_platform -Mroot=pkg/antfly/src/api/cold_owner_open.zig -Mantfly_platform=lib/platform/src/root.zig -lc
```

The standalone test checks one and eight registrations, group identity, early point-read wakeup, deferred dense wakeup, cancellation and release of admission claims. A cached local run took 0.17 s. Changing the primary-ready notification to wake every reader made the eight-registration test fail. This isolates a gate invariant. The linked owner test additionally runs the real physical open and checks all eight callers complete.

In an eight/one/one/eight counterbalanced repeat, the first eight-reader wave had one HTTP 503 and a maximum of 86.04 s. The last had eight correct rankings and a maximum of 3.58 s. The two single-reader requests succeeded in 1.43 s and 0.12 s. Container device counters for the two cold eight-reader waves were 39,224 reads / 1,343,172,608 bytes and 10,696 reads / 82,829,312 bytes. Those counts include server maintenance. Startup order and residency matter even with the same file-eviction procedure.

In the first wave all eight serving-shard requests spent about 72.95 s in owner admission. During that interval the **replacement shard** spent 72.75 s opening its database, including 71.93 s loading indexes. Its nine-segment dense activation recorded 43.69 s loading delta scan blocks, 16.43 s materializing the WAL and 11.51 s rebuilding scan admission. The serving shard subsequently reopened in 0.14 s. The late eight-reader wave had no measurable owner admission delay at 10 ms resolution. A warmed serving shard and an unrelated cold foreground open behind replacement recovery exercise different registry paths.

For the bounded write trial, pass `--scheduled` to `passage_lifecycle.py` or `scheduled=True` to `run_http`. The scheduler releases one active read every 500 ms with an eight-request limit. It counts arrivals missed by the scheduler and arrivals encountering a saturated client. The write-window receipt includes successful, failed and skipped counts and nearest-rank p95, p99 and maximum from scheduled arrival through response. The CLI requires at least one successful scheduled write-window sample, zero failures or skips and the matched-VM latency thresholds. The default single-reader diagnostic still wakes at dispatch for short writes.

Scheduled qualification also scores the full interval from write dispatch through the freshness probes, including the catch-up deadline on failure. The receipt breaks that interval into write and post-ack windows. An independent status sampler confirms applied/target equality above the pre-write target after the targeted reader has observed the unique final row on the single-writer replacement. An unchanged preflight sequence fails the gate even if both search probes succeed. The scheduled CLI enforces both serving windows (write and full replacement), targeted visibility within two seconds, and observed equality and broad rank one within ten seconds of the final acknowledgement.

In the first retained eight-reader control wave on `68a5102737`, failed query 8 spent 72,953.801 ms between entering owner admission and entering the kernel. The kernel then returned an error in 3.647 ms. The adjacent server error was `StorageReadTemporarilyUnavailable`. This places the failure after admission. The trace carries no inner call site that would distinguish contention on the numeric range proof from another transient kernel error.

Score the retained eight-reader cold receipts with `python3 scripts/bench/passage_cold_wave.py --control control-first.jsonl control-last.jsonl --candidate candidate-first.jsonl candidate-last.jsonl`. Each file must contain the same eight distinct cold ordinals and measure completion from simultaneous release. The report shows every wave, pooled request p95, correctness, and whether both candidate maxima fall below the observed control ranges. An incomplete or incorrect control cannot establish a timing improvement on equal work. The absolute candidate gate is reported independently.

For an independent exact-ranking check, run `python3 scripts/bench/passage_rerank_oracle.py plan.json posting.f32 trial-*.log`. Add `--ordinal N` for a one-caller receipt. The oracle reads each frozen candidate from its packed reference location and independently computes cosine distance, sorts by distance and member ID, and verifies the candidate count and score digest for every cold and warm wave. On the retained eight queries (5,766 candidates total, 376–899 per query), all 64 per-query observations across four native and packed trials matched. In-memory substitutions of a wrong digest, a missing ordinal and a duplicate ordinal each failed verification. This verifies exact reranking within the frozen candidate sets. Candidate generation and tenant enforcement use separate query-path checks.

#### Paired cold and bounded lifecycle controls on 6719e02ff6

In control/candidate/candidate/control order, independent eight-query cold waves finished in 15.34/16.30/34.08/14.93 s. All controls and the first candidate wave returned eight correct rankings. The second candidate wave returned HTTP 200 and the correct tenant scope for ordinal 288, but its ranking changed. Its profile had no native filter candidates and reranked 5,256 members from 28,800 approximate candidates. In every matching execution of that ordinal the native filter had 34,722 candidates and reranked 871 from 900. On this candidate, transient contention loading a numeric witness or typed-column proof could decline filter pushdown. The local regression now holds the witness lock and requires an expiring request to honor its deadline. Cold callers can join proof initialization before choosing their candidate set. The profiled divergence identifies the lost filter path; the receipt does not name the contended proof. In the first correct candidate wave, the slowest request used 5.31 s for rerank metadata and 10.85 s for vector reads. The largest owner-admission waits in the two candidate waves were 2 and 33 ms. Across 1,000 sequential warmed requests per revision, all rankings matched. Candidate p95/p99 were 17.7/18.6 ms and control p95/p99 were 16.2/17.5 ms.

On the same VM, all 1,024 supplied-vector rows acknowledged in 32 batches. Batch p95/max were 1.248/1.638 s. All 376 scheduled active reads through catch-up returned the expected tenant and projection with zero skips and errors, at p95/p99/max 0.152/0.254/0.387 s. The replacement started at target 8757, reached applied/target 8790/8790 at 152.74 s after acknowledgement, showed the last row by ID at 149.18 s and ranked it first at 175.37 s. The server recorded 182 publication refusals due to other owner leases during the diagnostic. The trial passed continued serving and warm search, and missed the write-p95, cold correctness/latency and freshness targets.

The standalone payload-only replay used the same native candidate locations and checked every ordered score digest against the independent oracle. At 300 read IOPS, one broad cold caller took 1.64–1.85 s and eight broad cold callers took 17.53–17.81 s. With one candidate per query the cold eight-reader waves took 0.35–10.35 ms. These are storage-fixture results on the capped device. The VM server measurements include separate metadata, owner and projection work.

### Reproduce the cold payload tail without the paper corpus

The standalone Zig scorer takes about a minute to exercise the known-slow control. The public seed reproduces the eight qualification candidate counts, 768 float32 coordinates per vector and 5,307 distinct vectors across 5,766 requests. It randomizes values, candidate overlap positions and file offsets. The sparse control reads one candidate per caller. The runner uses the same first caller in every wave, evicts the file before each cold wave, immediately repeats warm, and checks every ordered score digest against a separate Python implementation after timing.

Build only the scorer with the repository Zig toolchain. Run the following on Linux inside a cgroup with the fixture data device limited to 300 read IOPS. Set `DATA_DEVICE` to its major:minor from `io.max`. Use fresh directories on that device.

```sh
zig build-exe zig/bench/vectors/retained_payload.zig -OReleaseFast -lc -femit-bin=/tmp/passage-scorer
python3 scripts/bench/passage_rerank_fixture.py "$DATA_DIR/fixture"
python3 scripts/bench/passage_rerank_replay.py /tmp/passage-scorer "$DATA_DIR/fixture" "$DATA_DIR/receipts" --device "$DATA_DEVICE" --require-slow-control
```

Pass `--wave opening` to the fixture generator to exercise the first eight scheduled qualification queries' shortlist shapes. The opening wave has 5,316 candidate occurrences, 5,020 distinct members and two query vectors. Readers 0 and 2 share 148 members, as do readers 1 and 5. All other pairs are disjoint. Member IDs, payloads and offsets are synthetic. This isolates rerank payload contention. The scheduled DB replay exercises metadata, document projection and arrival spacing, and the public HTTP trial also includes admission and recovery.

The known-bad gate requires both eight-reader cold waves to exceed five seconds, the same caller to slow by over 2× relative to both solo runs, and 3,500–8,500 device reads per broad wave. Sparse cold and broad warm controls must finish under one second with at most 16 reads apiece. Use the flag only to validate the control. For an optimization, compare the receipts for the same seed, device and limit, including the slowest caller, total wave, bytes and exact rankings. These timings isolate vector payload I/O. The filtered-plan DB test, owner-admission test and scheduled replacement trial cover different parts of the qualification.

On local Linux with four CPUs and the 300-IOPS cap, the broad cold waves took 17.69 and 17.70 s, with 5,307 reads and 37,957,632 bytes each. The first caller took 1.68–1.75 s alone and 11.29–11.49 s under contention. Warm broad waves took 4.52–4.90 ms and read zero bytes from the device. All 72 cold and warm ordered score digests matched the independent oracle.

### Replacement publication after an apply lease ends

Run `zig test zig/pkg/antfly/src/api/owner_apply_pins.zig` from the repository root. The test holds a preparation pin and a reader while apply publishes two releases. Publication must decline while a live reader or apply pin remains, succeed after the final release, and leave the preparation pin intact when the control worker accounts for releases a second time. Restoring the previous user-count-only check fails the final promotion assertion. The linked owner regression is selected by `-Dstorage-owner-source-test-filter=startup promotion accounts` on the `antfly-storage-owner-source-test` target. The qualification trace reported other owner leases but did not distinguish live leases from released pins awaiting accounting.

The public scorer also records Linux process peak RSS after each wave. On a repeat the cold eight-caller waves took 17.68–17.69 s with peak scorer RSS of 3.37–3.38 MiB. The solo broad controls peaked at 1.37 MiB. Each process runs cold followed by warm, so the warm high-water mark includes the cold phase. Filesystem page cache and server memory are outside this measure.

The status-only replacement diagnostic on `6719e02ff6` sampled 8790/8822 through 39.3 s after acknowledgement, then observed 8822/8822 at 40.0 s. In the earlier search-and-status diagnostic, 244 samples retained 8757/8790 through 152.2 s and one observed 8790/8790 at 152.7 s. Neither series exposed an intervening applied sequence. These endpoints constrain when convergence became observable. They do not establish whether replay, checkpoint publication or status refresh consumed that interval.

The cold-wave scorer records the ordinal and duration of each unsuccessful request. It distinguishes transport and HTTP failures, errors inside a successful HTTP envelope, tenant mismatch and ranking mismatch where the receipt records tenant scope separately. Replaying the previous receipt identified ordinal 288 as a query-status-200 ranking mismatch after 34.08 s. The wave failed correctness and latency.

An optimistic payload-only diagnostic used the independent cosine oracle to select the best 100 candidates for each of the eight queries *before* timing. It then read those vectors from their original scattered offsets in original candidate order and scored them with Zig. With the public seed and 300 read IOPS, two waves took 2.59–2.61 s and issued 782 device reads each. All 32 cold/warm score digests matched. The frozen real candidate lists had 779 distinct winners across 272 native files, spanning 1,364 pages in 771 disjoint runs (4 KiB pages). The real page counts describe file layout. The timed winner-only result is synthetic and excludes winner selection, metadata and serving. It motivates measuring physical locality or exact reconstruction alongside candidate pruning.

### Independently verify the frozen rerank windows

Run `python3 scripts/bench/passage_scope_oracle.py PLAN PACKED_VECTORS MEMBER_DOCS_TSV QUESTIONS_JSON SOURCE_DOCUMENTS_DIR > oracle.json` beside the private inputs. Pass `--oracle oracle.json` to `passage_cold_wave.py` for receipts containing ordered response digests. The verifier reconstructs each candidate's tenant-specific document key, checks the structured predicate and exact source-vector bytes, and independently scores the frozen shortlist. It hashes the top 100 document IDs and projected pages. It measures exact ordering within that shortlist. ANN recall against the entire corpus requires a separate exhaustive reference.

On the eight frozen queries, all 5,766 candidate occurrences passed source-vector and tenant/predicate checks. The eight independently computed digests matched the earlier correct API receipts when ties in float32 distance were ordered by document key. For ordinal 240, ranking by unrounded double-precision distance changed the digest. The gate reports any new response divergence independently of the historical comparison.

An exhaustive cosine scan of the eligible source vectors found 796 of the 800 frozen top-100 results in the global top 100 across these eight queries. The per-query overlaps, in ordinal order, were 100, 100, 99, 100, 99, 99, 99 and 100. This checks ANN retrieval against source vectors. OfficeQA relevance recall uses separate judgments.

On the four-wave matched trial of `0525924c5a`, the candidate returned all 16 source-verified cold rankings. The two eight-request waves finished in 0.570 s and 1.504 s. The first control timed out on all eight requests at 180 s and the last control returned eight correct rankings in 0.358 s. The absolute cold gate passed. The paired improvement gate failed. The server containers had no explicit cgroup read-IOPS limit. The standalone 300-IOPS numbers describe a separate device condition.

The first control spent about 154 s in owner admission. During that interval the replacement group's open took 152.68 s, including 60.25 s in table storage and 91.38 s loading indexes. The serving group's later reopen took 0.108 s. With write-stall tracing enabled, `cold_wait_begin` and `cold_wait_end` now identify the requested and blocking groups. The physical owner's begin/end events describe its recovery and admission modes.

On the same candidate, the 32-batch status-only run acknowledged all 1,024 rows (batch p95 608 ms, max 652 ms). After the final acknowledgement, dense collection for sequence 8854 finished at 60.55 s. The worker reported 59.17 s in apply and 1 ms collecting records. Capture finish reported persisted progress at 62.10 s and the status endpoint observed equality at 62.27 s. The last vector ranked first at 148.36 s. These measurements identify worker apply as the dominant delay before equality in this run. The broad query started after status convergence.

The standalone cold-owner wave holds replacement open throughout a one-reader and an eight-reader interleaving. Only the serving owner completes. Restoring a global reservation makes the first serving request select the paused replacement as its blocker. This tests the admission dependency without waiting for a client timeout. It does not reproduce the physical open duration or establish the historical opener's mode.

A second 32-batch diagnostic on the same runtime observed sequence equality after 13.78 s and broad rank one after 30.78 s. In the final worker apply, five non-root leaf splits involved 856 input members. Of 7.447 s in splitting, 7.439 s went to the external matrix loader and 1 ms to matrix metadata lookup. Run `ANTFLY_BENCH_METRICS=1 zig build antfly-split-matrix-test` from `zig/`. The retained loader reported five generation attempts, 834 native vectors, zero rejected generations and zero source fallback batches. The fixture opens a file-backed immutable generation and loads 834 permuted vectors in five groups, checking those counters and every coordinate at its original destination. With metrics enabled, the loader separately times native location resolution and payload ordering, reading and transformation. The per-group counts are synthetic. File placement, cache residency and device contention affect elapsed time.

Build the test executable with `zig build install-split-matrix-bench` and run `zig-out/bin/split-matrix-bench` for repeated measurements. On Linux, set `ANTFLY_BENCH_SPLIT_COLD=1` to evict only the fixture's mapped blocks, verify zero resident pages with mincore, then run the same five splits twice. Wave 0 starts cold and wave 1 follows immediately. Both verify all 834 vectors. Set `ANTFLY_BENCH_DENSE_IO_DEVICE` to the device's major:minor to record cgroup reads and bytes for each wave. A failed residency check invalidates the cold run. Set `ANTFLY_BENCH_SPLIT_COSINE=1` to run the production cosine transform on the same file layout and member order. The default squared-L2 control uses the production transform too. Both verify every output component after timing against the analytic result for the input vector.

The stopped replacement group's CURRENT manifests identify 128 shards per plane. Its artifact-reference directory names 384 segments and its float32 payload store names 2,944. A matrix lookup can therefore traverse both the artifact directory and the digest-keyed payload directory. The split benchmark defaults to both planes, using a single compacted base per plane and 128 shards. Set `ANTFLY_BENCH_SPLIT_DIRECT=1` for the single-plane control at the same shard count. The fixture preserves key indirection and destination ordering. The retained delta history and observed 7.44-second wait require separate verification.

On the matched VM the two-plane compacted fixture took 34.5 and 48.3 ms cold (851 device reads each). Its direct controls took 28.3 and 33.8 ms (721 reads each). The four immediate warm repeats took 0.51–0.68 ms and issued zero device reads. Every vector matched in all eight waves. Compact synthetic generations did not reproduce the 7.439 s external load.

For an offline storage comparison, build `zig build install-retained-split-bench`. On Linux set `ANTFLY_BENCH_SPLIT_TABLE` to a read-only mount of a **stopped disposable** table-db directory and `ANTFLY_BENCH_SPLIT_PLAN` to a JSON array of 834 objects. Each object carries a hexadecimal artifact `key` and the independently computed `sha256` of its 768 little-endian float32 coordinates. Run `zig-out/bin/retained-split-bench --require-no-skips`. It opens both CURRENT/WAL cuts read-only, evicts their immutable blocks, checks residency, and records location and payload times separately for a cold wave and warm repeat. Each group uses the production storage lookup, physical ordering and exact decode functions. It checks all output hashes outside timing. Sampled artifact keys exercise the real storage geometry. The retained trace did not record the exact membership of its five splits.

The first retained-file trial verified 907,767 evicted pages and all 834 sampled vector checksums on both waves. The cold lookup took 6.105 s (0.798 s locating vectors, 5.307 s ordering and reading payloads). The cgroup issued 24,159 reads totaling 98,955,264 bytes for 2,562,048 bytes of requested coordinates. The warm repeat took 4.17 ms with zero device reads. The benchmark container needed permission to observe Linux page residency on its read-only mount. A run that fails this check produces no cold timing. Set `ANTFLY_BENCH_SPLIT_RANDOM_PAYLOAD=1` to test random-access advice on the benchmark's private mappings of the source blocks.

Four subsequent retained cold waves used the same 24,159 device reads and 98,955,264 bytes each. Default mapping advice took 856 and 891 ms. Random payload advice took 953 and 914 ms. Across the four waves, location resolution consumed 806–894 ms and payload access consumed 50–59 ms. The first 6.105-second sample and these later samples all began with zero guest block pages resident. Host storage residency was uncontrolled. The experiment supplied no evidence for changing production read-ahead. Set `ANTFLY_BENCH_SPLIT_SOURCE_DIRECTORY=1` to build the existing digest location directory before eviction and compare the same requests. The receipt records the cost of building the entire directory and its allocated slot capacity.

The counterbalanced default/directory/directory/default comparison returned all 834 expected checksums in every cold and warm wave. Cold times in run order were 4.127 s, 0.419 s, 0.370 s and 0.954 s. Both default trials issued 24,159 reads (98,955,264 bytes). Both directory trials issued 10,875 (44,544,000 bytes), a 55% reduction. Directory construction took 66–86 ms under the observed host cache conditions, before eviction and timing. It held 1,114,915 digests in 2,097,152 allocated slots. This measures the value of directing a lookup to its source segment. A default production policy still needs a bounded memory cost and generation-safe behavior during updates and retirement.

A 1,706,848-byte segment membership filter checks only the stored hash of each index row, including tombstones. It can skip segments that cannot contain the requested hash. Positive probes retain the normal version, key, deletion and payload checks. On the same 834 members, two filtered runs issued 11,248 physical reads / 46,071,808 bytes and took 454 and 414 ms cold. The two controls issued 24,159 reads / 98,955,264 bytes and took 4.045 s and 980 ms. The filtered warm repeats took 3.1–3.2 ms. All outputs matched. Construction took 3.8–4.2 ms before guest cache eviction. Set `ANTFLY_BENCH_SPLIT_MEMBERSHIP=cold-build` to charge construction to the first cold wave instead of preparing it before eviction. The production source store now prepares the filter during admission of shared, multi-segment catalogs. It shares one filter across WAL-only updates. A physical successor copies filter slices for retained blocks and builds slices for newly validated blocks. Existing unfiltered blocks keep ordinary lookup across that transition. A filter that exceeds the 4 MiB catalog limit, or cannot be allocated, leaves authoritative lookup available. Use `ANTFLY_BENCH_SPLIT_MEMBERSHIP=admission` to exercise this path in the retained benchmark.

On `cb19777916`, the production catalog-admission path built the 1,706,848-byte filter in 5.5–5.8 ms following block validation. Its two cold waves took 363 and 394 ms, with 11,248 device reads each. The controls took 3.876 s and 732 ms, with 24,159 reads each. Every cold and warm coordinate checksum passed. A separate regression in the same executable kept the old reader pinned across a deletion and reinsertion, verified both cuts, and verified catalog sharing on a WAL-only successor. These measurements cover storage lookup. They exclude HTTP admission, HBC traversal and continued serving during a real replacement.

For a matched-VM negative control, run the unoptimized retained split benchmark with `--require-no-skips`, the device counter enabled, and `ANTFLY_BENCH_SPLIT_REQUIRE_SLOW_CONTROL=1`. After checking every coordinate digest on both waves, it requires at least 10,000 cold device reads, 16 bytes read per requested byte, a cold wave of at least 500 ms and ten times the warm latency, and zero warm device reads. These fixture-specific floors leave margin below both observed controls (24,159 reads, 38.6 bytes per requested byte, 732 ms and 3.876 s). Apply the flag only to the control. Use ordinary counterbalanced trials to measure improvements. This checks the replacement split loader; the serving-owner interleaving and frozen HTTP query waves exercise separate qualification symptoms.

For paired HTTP receipts, pass `--check-warm` and the independent `--oracle` to `passage_cold_wave.py`. Each start must then include a correct warm repeat of the same frozen queries. The report includes each repeat’s slowest request and wave time. The 1,000-request warm p95/p99 gate requires its own longer measurement.

The first eight-reader cold wave on `68a5102737` had one outer HTTP 503. Ordinal 288 failed after 72.971 s. The serving shard logged one failed kernel query in that wave (query 8) and one public read error, `StorageReadTemporarilyUnavailable`. From the first read-gate event, owner admission started at 0.09 ms, kernel query started at 72,953.89 ms, and the error occurred at 72,957.54 ms. Almost the entire delay therefore preceded kernel execution. The trace preserves the normalized error only. It does not identify the underlying storage error or establish that the admission delay caused the 503. The eight timeouts on the separate `6719e02ff6` control are a different observation.

To isolate the cost of looking through multiple source generations without private data, set `ANTFLY_BENCH_SPLIT_SOURCE_DELTAS` to 0, 1 or 22 on the standalone split-matrix benchmark. The 22-delta case has the same source generation count as the retained replacement shard. Each checkpoint adds 834 unrelated, digest-keyed vectors while all 834 requested vectors stay in the base. This deliberately exercises negative probes through the whole source history. For a nonzero delta count, add `ANTFLY_BENCH_SPLIT_FILTER_SOURCE=1` to enable the production catalog filter. Record the emitted segment count and use the existing verified Linux cold/warm and device-counter options for timing. The synthetic files are smaller than the retained shard, and timing excludes fixture creation and catalog admission.

On the local Debug build, one delta produced 256 source segments. Twenty-two produced 2,941, compared with 2,944 on the retained shard. Both filtered and ordinary lookups decoded every coordinate into its expected position over all five splits. These checks ran after fixture creation with no cold-cache reset.

On local Linux (four CPUs, 8 GiB), both 22-delta controls issued 3,855 cold device reads for 15,790,080 bytes. With the production source filter, both runs issued 911 reads for 3,731,456 bytes. Without an IOPS cap, control elapsed times were 234 and 253 ms and filtered elapsed times were 54 and 345 ms. The compacted base alone issued 851 reads in 39 ms.

Under a cgroup limit of 300 read IOPS on the fixture device, the control/filter/filter/control cold waves took 12.774, 2.979, 2.975 and 12.777 s, with the same device counts. Each warm repeat issued zero device reads and took 1.95–3.98 ms. All four runs checked all 834 vectors in their expected matrix slots. These measurements reproduce the replacement worker’s source lookup amplification with public synthetic input. They do not measure a serving query or identify the production device’s IOPS limit.

To reproduce this comparison, build `install-split-matrix-bench` in ReleaseFast and set `ANTFLY_BENCH_SPLIT_SOURCE_DELTAS=22`, `ANTFLY_BENCH_SPLIT_COLD=1`, `ANTFLY_BENCH_METRICS=1` and `ANTFLY_BENCH_DENSE_IO_DEVICE` to the capped device’s major:minor. Confirm `riops=300` for that device in `/sys/fs/cgroup/io.max`. Start a fresh process per trial, run `split-matrix-bench --require-no-skips`, and set `ANTFLY_BENCH_SPLIT_FILTER_SOURCE=1` only for the two middle trials.

Ordinal 288 in the historical 503 used the numeric `retention_years` predicate. A two-record Zig control on the exact `68a5102737` query implementation held the immutable numeric range directory lock and called `searchQueryCanUseSnapshot`. It returned `StorageReadTemporarilyUnavailable` while held, then selected the indexed plan and returned the one matching document after release. All ten control repetitions reproduced the outcome (median 25 ms including process startup). The public HTTP handler maps that error to 503. On the fixed backport, `antfly-filtered-passage-test` passed all six cases, including the bounded wait on this exact predicate and eight callers joining proof initialization. This establishes a reproducible cause consistent with the recorded kernel failure. The historical trace lacked the originating proof operation. The separately measured 72.95 s preceding kernel execution was an admission wait.

#### Matched bounded trial on `cb19777916`

The eight-reader candidate cold waves completed in 0.347 and 0.467 s (pooled request p95 0.466 s). Controls took 0.615 and 0.285 s. All ordered scoped results and warm repeats matched. The absolute eight-reader gate passed; the control and candidate ranges overlapped. The solo candidate cold starts took 0.131 and 2.173 s against 0.132 and 0.076 s for the controls. On the slow solo request, kernel execution began at 2.058 s, with 109 ms in the DB. Two recorded waits for the replacement shard consumed 648 ms and 356 ms. A third wait for the serving shard consumed 93 ms. Both replacement opens were ordinary shared startup inspections; these three explicit waits cover only part of the admission interval. The 1,000 sequential warm candidate requests all matched, with p95/p99 of 15.7/16.8 ms.

All 1,024 supplied vectors acknowledged in 32 batches (p95/max 0.419/0.530 s). All 110 scheduled active reads succeeded with zero skips and p95/p99/max 0.150/0.153/0.153 s. After the final acknowledgement the unique row was first found by targeted search at 42.29 s, the first witnessed applied/target equality was at 47.69 s, and broad search returned the row at rank one at 47.86 s. There were zero targeted, broad or status probe errors. The 2 s targeted and 10 s catch-up goals were missed. In the instrumented mutation summary, finding leaves took 21.69 s and splitting leaves took 13.80 s. The split counters included 4.02 s of matrix metadata lookup and 9.75 s of external loading. These clocks are nested. This is a bounded trial; the final retained-corpus replay remains gated on cold and freshness results.

An initial attempt exited during candidate startup because the staged executable had mode 0700 and the inference worker ran as UID 10001. The reported pair started fresh after changing the staged binary to 0755 and verifying its original checksum. The initial attempt is excluded.

### Closing serving owner and replacement routing

The bounded qualification on `cb19777916` recorded a 2.173 s solo request, with 2.058 s before kernel execution and waits attributed to an unrelated replacement shard. The trace identifies the blocking shard but omits the serving owner's state. Run the linked owner regression from `zig/`:

```sh
zig build antfly-storage-owner-source-test '-Dstorage-owner-source-test-filter=query joins cold owner recovery'
```

For the inner iteration run the actual reservation selector directly, without linking the storage kernel:

```sh
zig test --dep antfly_platform -Mroot=pkg/antfly/src/api/cold_owner_open.zig -Mantfly_platform=lib/platform/src/root.zig -lc
```

It checks that all eight admission attempts select teardown while the replacement remains open and that same-path exclusion survives. Both branches passed all five standalone tests. A cached local invocation took 0.126 s. Restoring peer-first priority in a fault-injected control failed the closing-owner case by returning replacement group 9. The linked case pauses a replacement open, then pauses the serving owner's close. Releasing only the close must allow the serving shard to reopen and answer before the replacement resumes. The test distinguishes waiting on the closing owner from joining the unrelated opener by checking the actual admission result. Its timeout is a deadlock guard.

The same qualification recorded 21.685 s finding leaves for 1,024 supplied 768-dimensional vectors, with 2,048 quantized decisions and zero exact child scores. Run the small routing regression by default or opt into its seeded 8,192-row tree and 1,024-vector transaction:

```sh
zig build antfly-hbc-insert-route-test
zig build install-hbc-insert-route-bench --release=fast
ANTFLY_BENCH_HBC_INSERT_ROUTE=1 ANTFLY_BENCH_HBC_INSERT_REOPEN=1 ./zig-out/bin/hbc-insert-route-bench --suite-filter "coalesced batch insert routes writes with quantized child scores"
```

Compare child centroid handle acquisitions, exact scores, routing time and the digest of final leaf assignments and eight top-20 rankings across binaries. The quantized-only fixture requires zero child centroid handles. The exact fallback fixture forces cache eviction and checks that exact routing still loads stable handles. The scaled index is smaller than the 1.12-million-row replacement and uses synthetic vectors. A matched retained trial is needed to measure its effect on time to first visibility and convergence.

With the original index still open, the scaled control on `cb19777916` (counter instrumentation only) made 2,048 quantized decisions, computed zero exact scores and acquired 272 child centroid handles. The lazy-loading variant acquired zero. Both returned SHA-256 `b0de1c8eebb13d12efba3537114cb053504ba23cf05b2ab28fd997dbe453001b` for ordered leaf assignments and rankings. Its paired routing times were 44.4/35.3 ms on control and 52.4/52.5 ms with lazy loading during concurrent compilation. This establishes the excess acquisitions and does not establish a latency improvement. Setting `ANTFLY_BENCH_HBC_INSERT_REOPEN=1` closes and reopens the index before routing, clearing process-owned index caches. The operating-system page cache may remain warm.

Retaining the parent's quantized routing data for the batch reduced handle acquisitions from one per decision to one per visited internal node (17). The same 2,048 decisions and all digests matched on both branches. In two control/fixed/fixed/control series, routing after reopening took 37.1/36.8/30.8/237.7 ms and routing immediately after building took 39.1/14.9/9.1/64.3 ms. These clocks cover leaf selection only. Concurrent compilation affected timings, particularly the final reopened control. The zero redundant centroid loads and one parent handle per visited internal node are deterministic regression checks.

On the matched 4-vCPU Linux VM (8 GiB configured), an isolated container per invocation ran the same ReleaseFast control/fixed/fixed/control series. After index reopen the leaf-selection times were 29.71/3.48/3.39/28.55 ms. Immediately after building they were 30.35/4.92/5.09/31.12 ms. All eight matched the placement and ranking digest above. Each control then failed the zero-redundant-load assertion with 272 handles, as intended. Both configurations used the same disk and CPU allocation. This isolates routing cost; it does not measure document visibility, full-corpus replacement, or physical cold reads.

#### Matched bounded trial on `32ac372b8c`

All frozen cold and warm rankings matched the scoped oracle. The two candidate solo cold requests took 0.093/0.070 s against 0.695/0.585 s on control. The eight-reader candidate waves completed in 0.439/0.272 s against 14.271/1.033 s on control (candidate pooled request p95 0.438 s). Both widths passed the absolute and relative gates in this series. Candidate eight-reader waves issued 5,110/5,693 device reads for 56.6/59.8 MiB; peak container memory was 2,117/2,127 MiB. The 1,000 subsequent warm candidate queries had zero errors, p95 15.7 ms and p99 16.8 ms.

All 1,024 supplied-vector writes acknowledged in batches of 32 (batch p95 414 ms, maximum 437 ms). All 71 scheduled active-index reads during replacement succeeded with the expected tenant and projection, zero skips, p95 149 ms and maximum 153 ms. Fifteen overlapped writes. The new vector first appeared in the targeted query at 24.23 s, the replacement reached 8950/8950 at 25.12 s, and broad search returned rank one at 27.99 s. The three probe streams recorded zero errors. The 2 s targeted and 10 s convergence goals remain unmet.

The 1,024-row apply took 19.31 s. Leaf selection took 4.43 s for 2,048 quantized decisions across 77 internal nodes, with 77 parent handles and zero child centroid handles. Six leaf splits took 8.11 s including 2.25 s resolving matrix metadata and 5.33 s loading external vectors. All 994 external vectors came from the native generation. Location resolution took 4 ms; the remaining native loader time includes physical ordering, payload access and transformation. The previous bounded transaction had eight splits and a different marker and starting index state. These are observed phase times, not an isolated estimate of production speedup.

In that receipt the first and last of the 32 foreground row-pipeline completions were 7.495 s apart. The log records 17 full-text applies and one dense apply. Relative to the final row-pipeline completion, the dense worker finished at +24.228 s and reported 23.738 s elapsed; its 1,024-row HBC mutation finished at +24.162 s and reported 19.307 s elapsed. The implied starts of the profiled apply and HBC mutation were +0.490 s and +4.855 s respectively. Using the client's final acknowledgement instead, the profiled apply began about 0.52 s later (host and VM wall clocks). The apply timer starts after dense admission and the check that the batch affects the index. It does not timestamp worker wake-up, source capture or admission to replay. These are server phase boundaries. The freshness gates use the client's final acknowledgement. A fixture that times only routing or a leaf split omits both the accumulated batch and time before HBC mutation.

Run `zig build install-passage-replacement-bench` from `zig/`, then `./zig-out/bin/passage-replacement-bench --require-no-skips`. This DB-level fixture prepares synthetic 768-dimensional payloads before timing, writes 32 batches of 32 with write acknowledgement while a known-positive reader queries a separate active DB, and leaves the normal replacement worker running. It reports the first observed targeted projected hit, applied sequence reaching the final target, and broad rank one from the final batch acknowledgement. The default starts with one indexed row. Set `ANTFLY_BENCH_REPLACEMENT_SEED_ROWS=8192` to prepopulate a larger tree before the timed writes. Both modes first require the tracked row to be absent. On the matched hardware, set `ANTFLY_BENCH_REQUIRE_FRESHNESS=1` to fail the executable if targeted visibility exceeds 2 s, or sequence catch-up or broad rank one exceeds 10 s after the final acknowledgement. With metrics or freshness gates enabled, the fixture opens both databases and issues searches with the process allocator. The default correctness run uses the leak-checking test allocator. The receipt records the allocator mode. The measured milestones are emitted before applying the thresholds. Three independent probes start from the same acknowledgement timestamp so a slow broad search leaves targeted lookup and sequence polling free to proceed. The retained VM trial exercises a populated index, tenant credentials and HTTP scheduling.

For that same retained apply, the derived-worker profile charged 23,733 of 23,738 ms to embedding application, which includes coverage accounting. From 04:56:54 through 04:57:07 UTC on December 11 the lagging shard recorded nine startup publication refusals for other owner leases and five for group admission. Refusals also continued during HBC mutation. They cannot be added to the measured apply duration. Enable `ANTFLY_BENCH_METRICS=1` to emit one `antfly_bench_dense_prepare` record per completed preparation. The fields distinguish source preload, ordinal and mapping lookups, metadata presence checks, and item assembly before HBC insertion. All phase clocks are outside the per-row loop.

The first local Debug run of the one-seed DB fixture acknowledged all 1,024 rows and completed 1,304 known-positive reads during dispatch. From the final acknowledgement it observed the projected targeted hit at 155 ms, sequence 33 at 155 ms, and broad rank one at 276 ms. Those probes ran sequentially on this revision. Dispatch itself took 331 s under concurrent compilation; samples showed the test allocator unwinding allocation stacks during writes and reads. This one-seed control did not reproduce the retained post-acknowledgement delay. In separate ReleaseFast split fixtures on macOS, squared-L2 and cosine loaded the 834 vectors in 1.33 and 1.21 ms respectively and checked every coordinate. Neither run established cold page residency.

On the matched 4-vCPU/8-GiB VM, the original one-seed synthetic fixture observed targeted visibility at 170 ms, catch-up at 350 ms and broad rank one at 350 ms. With 8,192 extra seeds it found the final row at 126 ms and reached the target at 207 ms, yet failed to observe broad rank one within 90 s. That diagnostic requested a single unfiltered neighbor. The retained HTTP protocol requests 100 tenant-filtered neighbors and checks the first hit. The Zig fixture now uses the same broad width, indexes two tenants, and checks the tenant and projected page of every returned hit. The historical synthetic miss is evidence about the original one-neighbor search.

The retained dispatch generates its 1,024 supplied vectors as independent normalized uniform draws in 768 dimensions and writes a single tenant. The initial synthetic control used two nonzero axes per ordinary row and an orthogonal marker. The fixture now generates deterministic normalized uniform vectors and assigns every timed write to the tracked tenant, while the prepopulated population spans two tenants. The fixture uses Zig's PRNG and a fixed seed per row; the retained driver uses Python's PRNG. This matches the input distribution while keeping the fixture independent of private data.

In the retained trial a single HBC batch inserted all 1,024 rows into a tree with 1,119,235 active vectors and 10,153 nodes. In the synthetic streaming run on an initially one-row tree the worker was already applying subsets of the writes before dispatch finished. For a backlog control use `ANTFLY_BENCH_REPLACEMENT_BACKLOG=1`. This pauses only the replacement dense worker before dispatch, verifies its sequence stayed fixed through the final acknowledgement, and resumes it immediately. The active reader and the text worker continue. The ordinary streaming run and backlog control report the applied sequence at acknowledgement. Compare actual HBC batch sizes and trees as well as time after acknowledgement; a paused worker creates a known backlog but does not reproduce the production scheduling cause.

On the stopped retained split fixture, `ANTFLY_BENCH_SPLIT_PREFETCH=1` tests Linux WILLNEED advice for the next 16 known float32 locations in physical order, merging adjacent pages within a file. Compare identical 834-member plans and catalog settings with the flag absent, including the immediate warm repeat. Inspect checksum equality, cold and warm payload time, device reads and bytes. This flag affects only the offline split benchmark.

With 8,192 prepopulated rows and dense normalized inputs, both same-revision streaming and paused-worker cases on the matched VM actually issued one 1,024-row HBC transaction. Each routed through one internal node to 67 leaf groups, and each HBC transaction took 12 ms. The streaming and accumulated runs reached targeted visibility at 187/158 ms, sequence catch-up at 163/156 ms and broad rank one at 196/164 ms. Both passed all projection checks while reads overlapped writes. The retained worker routed through 77 internal nodes to 605 leaf groups, spent 19.31 s in HBC and had a much larger file working set.

On Linux, set `ANTFLY_BENCH_REPLACEMENT_COLD_REOPEN=1` to close only the seeded replacement DB, flush and evict its private fixture files, verify zero resident pages per file with mincore, then reopen it before dispatch. The receipt records reopen time separately. Set `ANTFLY_BENCH_DENSE_IO_DEVICE` to the cgroup device's major:minor in both warm and cold controls for aggregate reads and bytes from dispatch through freshness polling. The control measures cold start of the replacement DB; its open may bring files back into cache before the writes.

On the stopped retained files the demand/prefetch/prefetch/demand trials read 57,380,864 device bytes each and verified all 834 vector hashes cold and warm. Cold physical reads were 14,009/13,400/13,400/14,009. Cold payload times were 3.459 s/5.45 ms/5.19 ms/52.9 ms, with host residency uncontrolled. Unconditional advice increased warm payload time from 0.67 ms to 1.34–1.41 ms. The split loader therefore starts with demand reads, samples elapsed time over small windows, and issues bounded advice only after observing slow consumption. Use `ANTFLY_BENCH_SPLIT_PREFETCH=adaptive` for the same policy in the retained fixture. The receipt reports the number of advised windows on both cold and warm passes.

On the matched VM at `d0e17ca8ec`, the two demand controls took 477 and 500 ms for the 834-member split wave. Adaptive advice took 451 and 446 ms. Payload consumption fell from 51–52 ms to 7.3–7.5 ms. Location lookup still took 426–448 ms across the four runs. Demand issued 14,009 physical reads and adaptive issued 13,423, each transferring 57,380,864 bytes. Both adaptive cold runs advised 55 windows. All warm repeats issued zero device reads and advised zero windows. Every vector matched its frozen hash. Use payload time to assess the advice mechanism and total wave time to assess its contribution to split loading.

The separate synthetic production-loader check loaded 834 cosine vectors from five leaf groups across 22 deltas in 20.6 ms cold and 0.71 ms warm. Its smaller working set exercises the cold/warm path, but neither that check nor the retained split wave reproduces the entire 24.2-second post-acknowledgement visibility delay. The bounded serving trial measures that deadline independently while polling the active index, replacement sequence and last acknowledged vector.

For a routing fan-out control on the small populated replacement, also set `ANTFLY_BENCH_REPLACEMENT_COMPACT_TREE=1`. It uses eight children per internal node and a 16-member leaf target on the replacement only. Pair it with the default topology using the same seed count, backlog mode and cold-reopen setting. Compare actual routed internal nodes, touched leaves, splits and HBC duration before interpreting freshness. Smaller leaves also change split costs. This experiment varies tree shape while keeping source vectors and the active reader fixed.

On the local Mac in Debug, the default and compact trees applied the same 1,024-row backlog. The default routed through 1 internal node and 67 leaf groups with 4 leaf splits. The compact tree visited 146 internal nodes and 422 leaf groups with 84 splits. HBC insertion took 133/416 ms, targeted visibility 400/677 ms, sequence catch-up 610/1,259 ms and broad rank one 651/1,441 ms (default/compact). The active reader verified 96/93 requests during writes. Both runs passed. The retained slow transaction visited 77 internal nodes and 605 leaf groups with six splits. Increasing fan-out substantially on the small warm dataset still left visibility below two seconds. These single-host measurements establish coverage of the routing paths; the two tree shapes have different split rates and the host cache was warm.

#### Matched bounded trial on `d0e17ca8ec`

All 1,024 writes acknowledged. During replacement, 93 of 93 scheduled active reads returned their expected tenant and page, with p95 154 ms and no skips. The separate 1,000 warm queries passed (p95 20.35 ms, p99 21.56 ms). The last acknowledged vector appeared at 34.78 s, the sequence caught up at 37.19 s, and broad rank one appeared at 40.27 s. The freshness gates failed. Dense apply split into 64- and 960-row batches. The latter spent 3.71 s checking existing metadata and reverse mappings (including transaction acquisition), then 30.19 s in HBC. Leaf splits took 18.34 s, with 1,509 native split vectors loaded and 9.88 s spent consuming payloads. The earlier run used one 1,024-row HBC batch. Neither run isolates the production effect of adaptive advice.

All frozen cold and warm rankings matched. Single-reader control waves took 0.101/0.438 s and candidate waves took 2.493/0.076 s. Eight-reader control waves took 13.855/0.332 s and candidate waves took 0.348/0.290 s. Both widths missed the comparison against the fastest control repetition. Only the singleton also missed the absolute latency gate. Its trace recorded 2.273 s from entering descriptor acquisition to joining an in-flight open of the requested group, then 0.107 s waiting for that open and 0.110 s in the kernel. The trace did not identify what occupied the first interval.

On the matched VM at `25ae08d474`, the cold-reopen default and compact trees touched 67 and 422 leaf groups. The 1,024-row transactions took 13 and 30 ms in HBC. From final acknowledgement, targeted visibility took 280 and 382 ms, catch-up took 196 and 321 ms, and broad rank one took 293 and 394 ms. Both passed. Device reads from dispatch through freshness were 37 (909,312 bytes) and 40 (921,600 bytes). This fixture evicts before open and dispatch. Even with deeper routing it incurred little device I/O during replay compared with the retained split workload.

To isolate payload consumption on the frozen 834-member plan, build `install-retained-split-bench` and point `ANTFLY_BENCH_SPLIT_PLAN`, `ANTFLY_BENCH_SPLIT_TABLE` and `ANTFLY_BENCH_DENSE_IO_DEVICE` at the private plan, stopped read-only table and measured device. Run the following on Linux, first with the prefetch variable unset, then twice with `ANTFLY_BENCH_SPLIT_PREFETCH=adaptive`, then once more with it unset.

```sh
ANTFLY_BENCH_SPLIT_LOCATIONS_READY=1 ANTFLY_BENCH_SPLIT_MEMBERSHIP=admission \
  ./zig-out/bin/retained-split-bench --test-filter 'retained split matrix native lookup benchmark' --require-no-skips
```

This mode resolves all immutable locations before evicting the mapped files. On the matched VM at `045c292004`, cold payload times in run order were 2,222 / 8.97 / 9.13 / 50.04 ms. Demand issued 1,445 device reads and adaptive issued 856, each transferring 5,918,720 bytes. Both adaptive runs advised 55 cold windows and zero warm windows. All immediate repeats had zero device reads and every vector digest matched. The controls show considerable host-cache variability despite verified guest eviction. These measurements isolate the loader with known locations and exclude HBC mutation and owner admission.

For the stale-owner close race, run `zig build antfly-storage-owner-source-test "-Dstorage-owner-source-test-filter=query joins cold owner recovery after stale descriptor close"` from `zig/`. The test pauses physical close, starts an unrelated root open, then permits the close to finish while keeping that open paused. With the original lifecycle-wide lock restored, the isolated control failed at the five-second `finished_close` wait. With state-only reacquisition after teardown, both branches passed all eight owner-recovery cases. The timeout detects an ordering dependency; it does not measure normal teardown latency. The earlier retained trace did not identify this as the cause of its 2.27-second admission interval.

The standalone replacement benchmark uses the same dimension- and resource-dependent split workspace limit as the server. The ring-eviction unit test overrides its own live workspace capacity. Older standalone binaries used an eight-entry test limit unless launched with `ANTFLY_BENCH_SPLIT_PRODUCTION_BUDGET=1`. This includes the stable-plan small controls on fd08ec95cd. Account for that difference when comparing payload reuse and device reads.

With backlog mode and the cgroup device configured, `passage_replay_io` counts physical reads and bytes from just before worker release through completion of the three probes. To validate a known-bad control, set `ANTFLY_BENCH_MIN_REPLAY_DEVICE_READS` to a floor established on the same device and workload. The benchmark fails if the control stays too warm to exercise that signature. Leave the floor unset on candidate runs, where fewer reads can be a genuine improvement. These counters include concurrent probes and other I/O charged to the cgroup.

On macOS the Debug fixture with 8,192 seeds, compact topology and paused replay passed on both branches with each budget. The final transaction loaded 1,198 native vectors with the eight-entry test cap and 1,196 with the server budget. Across four runs targeted visibility took 618–632 ms and broad rank one took 1.32–1.40 s. Varying the cache budget alone did not reproduce the retained freshness delay. Requiring replay device reads with no device configured failed with `MissingBenchmarkDevice`.

#### Matched bounded trial on `045c292004`

Eight-reader candidate waves took 234 and 245 ms against 14.35 s and 554 ms on control. Solo candidate waves took 82 and 250 ms against 90 and 76 ms. All ordered rankings matched. Both widths passed the absolute targets. The solo comparison missed the relative gate. Its 250 ms request spent 245 ms in the kernel and 0.10 ms before kernel entry. The 1,000 warm queries returned zero errors (p95 19.9 ms, p99 21.1 ms).

All 1,024 writes acknowledged. Batch p95 was 565 ms against the 500 ms target, with a 633 ms maximum. All 378 scheduled active reads returned the expected scoped projection, including 18 overlapping writes. Read p95 was 149 ms. Targeted visibility took 32.33 s and sequence equality took 32.88 s. The 1,024-row worker apply took 8.73 s, beginning about 23.6 s after the final acknowledgement. Two replacement queries remained in the kernel until just before the apply. The timings establish overlap. Apply included 0.36 s checking presence and 7.78 s in HBC, including 2.85 s resolving split metadata and 4.66 s consuming native payloads.

The broad rank-one check had an invalid uniqueness assumption. Three bounded trials reused a volume and supplied identical coordinates under different IDs. A separate read after timing returned the three trial markers at ranks one through three, all scoring 1.0000001192092896 with correct projected contents. The newest marker ranked third. Prior broad rank-one times on this shared volume depend on tie order. The 180 s of I/O collected in the last post-ack interval includes continued polling after catch-up.

Use `bounded_supplied_batches(template, seed)` to generate deterministic 32-by-32 supplied batches before measurement. Its final marker and each document ID are bound to the float32 coordinates and tenant. Pass the first dispatched ID through `preflight_absent_ids` in `run_http` to reject a partially applied prior trial. The final marker is checked automatically. For paired timings restore independent copies of the same frozen starting snapshot, including its index state. Keep the seed fixed across arms. The ID check detects earlier writes from this generator; old nonce-based trials require a clean restore or explicit checks of their recorded marker IDs.

A bounded diagnostic on the same executable used a new fixed seed and coordinate-derived IDs. It accumulated on the previously used volume, so it is a correctness and phase diagnostic. All 1,024 writes acknowledged and 52/52 scheduled active reads succeeded (p95 148 ms). The marker ranked first after 18.98 s, appeared by targeted lookup after 19.15 s and the applied sequence reached target after 19.43 s. Independent concurrent probes can observe these milestones in any order. Write p95 was 570 ms. All three replacement probes recorded zero errors. From the post-ack device sample through completion the cgroup issued 3,805 reads for 73,961,472 bytes. The initial sample spanned 42 ms just after acknowledgement and includes all cgroup activity.

In the standalone matched-VM fixture both workspace budgets issued **36 reads for 851,968 bytes** from worker release through the probes. The eight-entry and server-budget runs reached broad rank one at 447 and 402 ms respectively. Even with a cold reopen and 8,192 seeds this fixture did not reproduce the retained replay I/O. With metrics enabled, `antfly_bench_dense_session` now reports monotonic boundaries for session registration, replay admission, index apply guard acquisition, sidecar capture and streaming-session startup. These clocks precede the previously reported worker apply and exclude the executor's time before invoking the session callback.

To exercise the replacement shard's existing tree in the standalone binary, mount a stopped OfficeQA `table-db` read-only and set `ANTFLY_BENCH_REPLACEMENT_FROZEN_SHARD` to that directory. Run the binary from a scratch filesystem with room for the shard and its writes. It copies the regular files into its test directory, opens that copy with the persisted identity, and uses the existing `vec` and `full_text_index_v0` indexes. The active reader uses its small known-positive database. Omit synthetic seed rows and the compact-tree override. Use `ANTFLY_BENCH_REPLACEMENT_BACKLOG=1`, `ANTFLY_BENCH_REPLACEMENT_COLD_REOPEN=1`, and the scratch device for I/O accounting. Compare the final HBC transaction's `active_before`, split counts and phase times with the retained HTTP run. The DB-level binary excludes routing, API policy and owner publication.

On the matched VM with the frozen shard copied to the guest root disk, the standalone ReleaseFast binary evicted 1,404,513 file pages and reopened the copy in 1.55 s. The final 1,024-row transaction started with 1,123,331 active vectors, split five leaves, and took 332 ms in HBC. All writes acknowledged and 359 active reads completed during dispatch. From the final acknowledgement, targeted visibility took 937 ms, sequence equality 799 ms and broad rank one 4.49 s. The interval starting at worker release issued 18,872 device reads for 257,265,664 bytes, including concurrent probes. Every returned page and tenant in the successful broad result was checked against the primary document for its exact ID after sampling. A wrong-page negative control also runs in the local test. Existing passage IDs are opaque to the projection oracle.

This reproduces seconds of cold broad-query latency with the real populated tree. The standalone fixture still reaches the marker substantially earlier than the 19 s HTTP diagnostic, which used different supplied vectors, the VM data disk, and the server ownership and routing paths. Its ten splits loaded 1,649 native vectors in 7.40 s; this standalone workload loaded 839 in 8.2 ms. Device read counts and the complete apply interval should be compared alongside the payload-only timer.

In a second, read-only cold campaign on `045c292004`, each width ran candidate/control/control/candidate followed by control/candidate/candidate/control. All 16 cold waves and their warm repeats matched the scoped oracle. Candidate singleton waves ranged from 0.386 to 1.729 s against 0.124–0.311 s on control. The first eight-caller candidate wave took 20.19 s. The other three took 0.19–0.52 s, and all four control waves took 0.30–0.66 s. The repeat failed both relative gates and the eight-caller absolute gate. Order matters when interpreting the earlier 234/245 ms candidate waves.

In the 20.19 s wave all eight calls succeeded; the container issued 30,198 reads for 1,372,930,048 bytes. The slowest request (ordinal 144) had 376 rerank candidates. It spent 8.31 s resolving rerank metadata, 4.73 s reading vector artifacts and 4.23 s loading projected documents. It requested 1,152,000 bytes of mapped vector payload. The device total covers concurrent requests and background activity. The first attempt at cold setup found residual pages and stopped before timing. On retry, residual files were synced and eviction was rechecked before admitting each wave.

For identical replacement inputs, use `write_bounded_plan(path, batches)` from `passage_lifecycle.py` before dispatch. Set `ANTFLY_BENCH_REPLACEMENT_WRITES` to the saved plan. The Zig binary submits each supplied document under the same key in the same batch order, and takes the replacement probe's tenant, page, ID and coordinates from the last document. Both arms check for prior application before dispatch. The original synthetic replacement used the archive tenant; the bounded HTTP trial used public. This option preserves that distinction when comparing broad lookup and split routing.

The equal-input pair started at 1,123,331 vectors and 10,184 nodes. With the same 32 batches of 32 both arms ended at 1,124,355 vectors and 10,190 nodes, did six native matrix loads and fetched exactly 1,003 split vectors. Native payload consumption took 11.2 ms in Zig and 11.7 ms through HTTP. From final acknowledgement the standalone test observed targeted/sequence/broad-rank-one milestones at 0.88/0.75/6.06 s. HTTP observed them at 1.36/3.76/3.23 s. HTTP acknowledged 1,024 writes at batch p95 302 ms, served all 20 scheduled reads (p95 140 ms), and recorded zero replacement probe errors. It passed the bounded lifecycle gate on this repetition. Post-ack device counts were 17,827 reads for 245,207,040 bytes in Zig and 5,513 reads for 109,072,384 bytes during HTTP. The Zig copy ran on the guest root disk first; copying from the data disk can warm its backing storage before HTTP. Equal inputs reproduced the split workload in both arms without reproducing the earlier 19 s HTTP delay.

For the frozen serving-side DB comparison, create the manifest from the question inputs, an eight-caller HTTP receipt, and the independently generated scoped oracle. Build `install-filtered-passage-bench` for Linux. Mount the stopped serving shard as the read-only lower directory of a private overlay and give each run a writable scratch upper directory for DB marker housekeeping. A private writable copy also works. Point the example at the merged mount and run it at widths eight and one in separate processes. Each runs a cold wave followed immediately by its warm repeat.

```sh
python3 scripts/bench/passage_serving_plan.py questions.json cold-wave.jsonl scoped-oracle.json db-queries.json
ANTFLY_BENCH_FROZEN_SERVING_SHARD=/frozen/table-db \
ANTFLY_BENCH_FROZEN_SERVING_QUERIES=/private/db-queries.json \
ANTFLY_BENCH_PASSAGE_CALLERS=8 ANTFLY_BENCH_DENSE_IO_DEVICE=253:16 \
  ./filtered-passage-bench --suite-filter 'filtered passage page projects top 100' --require-no-skips
```

The direct query uses the tenant predicate enforced by the HTTP policy and the question's additional filter. It checks the native eligible count, rerank count and ordered digest of all 100 ID/page pairs. The receipt records per-caller DB, metadata, artifact and projection time, plus whole-wave device reads and bytes. API authorization and owner admission are measured in the separate HTTP trial.

On the matched 4-vCPU/8-GiB VM, the standalone frozen eight-query wave took 17.94 s cold and 31.7 ms warm. Cold device counters recorded 10,883 reads for 122,380,288 bytes. Warm counters recorded zero reads. Ordinal 144, the slowest caller in the 20.19 s HTTP wave, took 16.81 s in the direct DB call, including 6.27 s resolving metadata, 3.84 s reading vector artifacts and 5.60 s loading projected documents. The direct wave's slowest caller was ordinal 288. All eight matched their expected eligible counts, rerank counts and ordered 100 ID/page pairs. A separately launched single-caller control took 339 ms cold on ordinal 0. Replacing its expected digest produced `OrderedSourceOracleMismatch`.

Use the eight-caller wave to iterate on the multi-second storage tail without building the server. Record cold setup, wave order and the immediate warm repeat for each comparison; verified guest eviction still permits variation in the host cache. A fast control wave alone cannot establish a speedup. The HTTP run separately covers admission, scheduling, authorization and HTTP failures.

Set `ANTFLY_BENCH_PASSAGE_INFLIGHT=2` with eight callers to measure whether limiting concurrent DB searches relieves cold-device contention. All eight threads arrive before the release barrier. Each permit covers the DB call. The receipt separates waiting for a permit, DB service and completion from the common release. The whole-wave clock includes queueing. Leaving the option unset uses the ordinary unconstrained path. Counterbalance both orders across fresh processes, use identical queries and compare the warm repeats. Linux verifies eviction of selected immutable files with `mincore` before DB open, reports the number of pages checked, and records the process peak RSS in KiB after each wave. DB open can populate some of those pages. For physical ordering trials compare `ANTFLY_SOURCE_VECTOR_PHYSICAL_RERANK_ORDER=0` and `1`; the ordered batch and request counters show where the policy was exercised.

In an uncapped guest-storage pilot, eight simultaneous DB searches finished in 13.82, 0.68, 0.72 and 0.73 s. With at most two DB searches running, the same eight arrivals finished in 0.81, 0.67, 0.70 and 0.81 s. Every cold wave read 113,197,056 bytes. All cold and warm rankings matched. The immediate warm waves took 29–34 ms with eight in flight and 49–51 ms with two. The pilot requested file eviction and measured device reads; it predates the residency check. The overlapping cold ranges and slower warm results give no basis for a production two-query limit.

On the same VM, with a container limit of 1,500 read IOPS on the data disk, all 16 cold waves below verified eviction of 261,591 guest immutable-file pages before DB open. Every wave returned its eight expected ordered top-100 projections. All immediate warm waves issued zero device reads. Cold times include queueing from simultaneous release. Peak RSS is for the benchmark process after the cold wave.

| Policy | Four cold wave times (s) | Pooled cold p95 (s) | Warm wave range (ms) | Peak RSS range (MiB) |
|---|---|---:|---:|---:|
| Eight DB searches | 17.09, 7.45, 7.37, 7.41 | 14.99 | 29–55 | 570–572 |
| Two DB searches | 7.33, 7.06, 7.21, 7.12 | 7.21 | 50–81 | 564–565 |
| Eight, physical ordering disabled | 7.22, 7.22, 7.52, 7.65 | 7.52 | 52–54 | 571–572 |
| Eight, physical ordering enabled | 7.58, 7.50, 7.48, 7.57 | 7.57 | 33–52 | 568–571 |

All cold waves read exactly 113,197,056 device bytes. Physical ordering enabled issued 10,735–10,800 reads versus 10,488–10,659 disabled. Those two arms tested the configuration switch on the same binary; they predated the per-wave ordered-batch counter. Neither policy reached the five-second maximum. The IOPS limit gives a repeatable slow control for storage experiments and does not reproduce every source of the original server delay.

For a read-footprint analysis with the production cosine scorer, build `zig build -Doptimize=ReleaseFast vector-projection-bounds-bench` from `zig/`. Run `zig-out/bin/vector_projection_bounds_bench --retained plan.json posting.f32` with the native-placement plan described above. It encodes each candidate using the production FP16 encoder, checks its certified distance interval against its authoritative float32 score, and retains any candidate whose lower distance bound is at most the 100th smallest upper bound. The oracle checks every exact top-100 member including boundary ties.

On the eight captured lists, 1,471 of 5,766 candidates survived (145–218 per query). Their authoritative native locations covered 2,469 distinct 4-KiB file pages versus 9,158 for the full set. A separate flat projection file, using the captured packed order with 1,548 bytes per row for the half coordinates, scale and two norm bounds, would itself touch 5,833 pages. Together that model touches 8,302 pages, about 9% fewer than exact-only. These are file offsets, not timed device operations. The estimate assumes known locations and excludes directory, projection-fetch and publication overhead. Placing or reading the certificates cheaply matters more than the survivor count alone suggests.

For a private-data-free correctness control of the certificate analysis, generate the public fixture with `python3 scripts/bench/passage_rerank_fixture.py /tmp/passage-fixture --packed-copy`. Pass its `broad.json` or `sparse.json` and `packed.f32` to `--retained`. The optional file stores the same 768 float32 values at a densely numbered offset for each member. Native storage offsets still match the scattered synthetic workload. With the default seed the broad control retains 966 of 5,766 occurrences and the sparse control retains all eight single candidates. The smaller public packed file has a different page footprint from the 115,540-payload retained layout.

### Isolate the posting-directory and exact-payload costs

Use the frozen DB wave above for the qualification latency gate. The standalone posting experiment below holds the candidate lists fixed to identify storage costs inside exact reranking. It omits traversal, DB admission, document projection and HTTP. Compare both wave completion and the slowest caller at widths one and eight.

```sh
vector_projection_bounds_bench --build-posting-plane source.afqd vectors.f32 members.json bounded.afqd
vector_projection_bounds_bench --measure-posting-plane source.afqd vectors.f32 broad.json exact 8 native random
vector_projection_bounds_bench --measure-posting-plane bounded.afqd vectors.f32 broad.json bounded 8 native random
```

Supply the original immutable AFQD directory and a packed little-endian float32 payload file. The build manifest contains `postings` in directory order and `members` as unique [member ID, packed byte offset] pairs. The query manifest contains eight queries with `ordinal`, a 768-coordinate `vector` and `rows`. Each row identifies its `id`, posting ID `leaf`, member `slot`, `packed_offset`, native file index `file` and byte `offset`. Native placement resolves file indexes against the manifest's `paths` array (slot zero is reserved). Use a private read-only mount for native files and a separate destination for the new directory.

Run sparse and broad lists, widths 1 and 8, with exact/bounded/bounded/exact order in fresh Linux processes. Compare `packed_file` and `native` placement, and `normal` and `random` kernel advice. Native mode verifies coordinates byte-for-byte against the packed source before eviction. Each worker checks the leaf/member association. The benchmark compares every ordered top-100 ID and float32 score against exhaustive scoring of the packed input. Cold setup checks guest residency. Each cold and immediate warm wave emits per-query timings, a wave duration, peak process RSS and before/after cgroup device counters. Peak RSS includes setup. Record the kernel, device limit and physical bytes with timings. Native file offsets include persisted WAL payloads for some members; the server can also serve those vectors from memory.

On the retained eight broad lists, adding the production FP16 certificates grew the posting directory from 43,559,872 to 495,091,200 bytes. With packed authoritative vectors and normal kernel advice at 1,500 read IOPS, exact-only waves took 1.98–1.99 s and issued 3,021–3,025 reads. Bounded waves scored 1,471 of 5,766 candidates but took 2.87–2.89 s and issued 4,425–4,428 reads. Sparse eight-caller reads grew from 16 to 31. Ordered results agreed and warm repeats issued zero reads.

In the direct DB wave on the same capped guest, positional payload reads took 7.21–7.35 s across four eight-caller cold waves, compared with 7.29–17.79 s for mapped reads. Peak RSS fell from 569–575 MiB to 535–536 MiB. Every cold and warm scoped top-100 agreed with the independent oracle. Both modes exceeded the five-second maximum. The posting-only times and the direct DB times measure different parts of the same request.

Using native payload locations on the matched guest reproduced a larger tail. With random advice, exact-only broad waves took 6.93–6.94 s (10,446–10,447 reads, 61.8 MB). With normal advice they took 3.26–3.29 s (5,020–5,022 reads, 470–471 MB). The bounded directory took 7.65–7.68 s with random advice and 3.25 s with normal advice. Normal advice on the first sparse exact eight-caller wave read 1.21 MB versus 0.21 MB with random advice. Both the posting directory and the payload mappings received the selected advice. This comparison measures their combined effect. It does not establish that a global advice change would improve the application under replacement traffic.

To compare complete receipts, run `python3 scripts/bench/passage_posting_waves.py --device 253:16 packed-results native-random-results native-normal-results`. Each input directory must contain the 16 cold/warm log pairs named `{sparse,broad}-{1,8}-{1,2,3,4}-{exact,bounded}.log` for the trial order above. The scorer rejects missing trials and inconsistent ordered digests. Across these 48 pairs the native and packed rankings agreed. A final eight-caller pass with the inline exhaustive oracle verified the native random-advice results in both modes. Altering a known member's posting slot made the negative control fail with `MemberMismatch`.

### Public cold-tail control

On Linux, generate the public fixture in the filesystem where the benchmark will run. Use the data disk's cgroup limit of 1,500 read IOPS for the slow control. With Docker, set `--device-read-iops /dev/vda:1500` if the data device is vda and confirm the major/minor and limit in `/sys/fs/cgroup/io.max`. Use a Linux volume or the container filesystem. Each benchmark invocation verifies eviction and checks its ordered results against exhaustive scoring.

```sh
python3 scripts/bench/passage_rerank_fixture.py /tmp/passage-fixture --packed-copy
cd /tmp/passage-fixture
vector_projection_bounds_bench --synthetic-posting-directory packed.f32 source.afqd
vector_projection_bounds_bench --build-posting-plane source.afqd packed.f32 members.json bounded.afqd
for trial in 1 2; do
  vector_projection_bounds_bench --measure-posting-plane source.afqd packed.f32 broad.json exact 8 native random > "control-$trial.log" 2>&1
done
python3 "$REPO/scripts/bench/passage_posting_waves.py" --cold-control --device 254:0 control-1.log control-2.log
```

Use the actual device in the scorer. The negative control requires all eight broad exact lists, unchanged ordered scores, a slowest caller exceeding five seconds, at least 5,000 physical reads, and a warm repeat within 300 ms with no physical reads. This verifies that a candidate is being tested against a reproducibly slow storage control. It does not assign server qualification latency to storage alone.

With the default seed on a local four-vCPU Docker container, two cold random-advice waves took 6.21 and 6.17 s, issuing 9,310 and 9,309 reads for the same 38,719,488 bytes. Immediate warm repeats took 5.2 and 2.0 ms with zero reads. With normal advice the two cold waves took 3.48 and 3.58 s and correctly failed the slow-control signature. Across a separate broad/sparse, one/eight, packed/native, exact/bounded matrix, all 32 cold and warm waves matched exhaustive scoring. The synthetic directory has 5,307 unique vectors in postings of up to 128 members, with the measured qualification candidate counts and overlap. It exercises the rerank I/O mechanism without gated data or a server build.

### Attribute read-ahead in the database wave

Use `ANTFLY_BENCH_PASSAGE_MAPPING_ADVICE=control|posting|vector|both` on the frozen Linux DB fixture. The test-only switch enables normal kernel read-ahead for immutable posting segments (.afps), vector block files (.afvb), or both, from mapping creation onward. The control preserves the point-read advice. Each enabled family must record an actual mapping call, and control families must record zero. Each wave measures DB open separately. To isolate the corresponding families in the posting-only executable, pass `posting_normal` or `vector_normal` in its advice argument.

On the 4-vCPU/8-GiB guest capped at 1,500 read IOPS, two trials per arm at each width ran in forward and reverse order. Each evicted 261,591 pages before DB open. Every scoped ranking in the 16 cold waves and their immediate warm repeats matched. Warm repeats issued zero device reads.

| Families using normal read-ahead | One caller cold (s) | Eight callers cold (s) | Eight-caller reads | Eight-caller device MB |
|---|---:|---:|---:|---:|
| Control | 4.126–4.128 | 7.393–7.439 | 10,619–10,643 | 113.2 |
| Posting | 2.351–2.364 | 5.615–5.761 | 7,925–8,015 | 110.8 |
| Vector | 4.124–4.125 | 7.368–7.494 | 10,560–10,588 | 171.0–172.6 |
| Both | 2.259–2.370 | 5.611–5.683 | 7,873–8,005 | 167.3–168.5 |

Posting-only saved roughly 2,600 device reads at both widths and transferred slightly fewer bytes during the wave. DB open read 293.7 MB on posting-only versus 291.3 MB on control. The first observed eight-caller opens took 1.49 and 1.53 s respectively. Opening accounted for almost all of the small change in query bytes, but only about 0.04 s of the time difference. The vector-only change increased traffic without a repeatable latency gain. Each posting-enabled process applied normal advice to eight posting mappings; each vector-enabled process applied it to 640 vector mappings. The best DB arms still missed the absolute cold gates.

On the same native candidate lists, the isolated exact-payload benchmark selected a different winner. Its first broad vector-only trial took 3.34 s and read 470.4 MB. Posting-only took 6.95 s and read 61.6 MB. In its first sparse eight-caller trial, vector-only read 1.21 MB versus 0.21 MB for posting-only. All four advice modes returned the same ordered results in all paired sparse/broad, cold/warm, one/eight trials. The retained directory was derived from the same SHA-256-verified 86,637,219-byte base segment present in the direct DB fixture. The fixture also contains seven smaller immutable posting segments. Use the isolated executable to identify component costs and the direct DB wave to decide whether an optimization helps the query.

To inspect which immutable posting pages become resident, run the following on Linux. Both the observer and the benchmark must see the same underlying segment files. The observer reads and checks each AFPS v4 footer and index before benchmark eviction, then samples page residency when the foreground process emits the eviction, DB-open and wave-completion markers. For a containerized run, its command can be `docker start -a CONTAINER` if the observer can read the same volume on the guest.

```sh
python3 scripts/bench/passage_posting_residency.py "$ANTFLY_BENCH_FROZEN_SERVING_SHARD" \
  ./filtered-passage-bench --suite-filter 'filtered passage page projects top 100' --require-no-skips
```

In the matched control, all posting pages were nonresident at the eviction marker. Across eight segment files, 199 of 11,211 pages containing only quantized data were resident at the open marker. After one frozen query, 10,776 were resident. Eight simultaneous queries reached the same count. Both widths also reached all 1,959 centroid pages and all 2,645 pages shared between entry families. Vector-directory residency rose from 2,430 of 5,807 pages with one query to 5,782 with eight. The two independent trials per width reproduced these counts. Each observer sample runs after receipt of a log line and can overlap the next phase. Counts include demand and kernel read-ahead. Use fault stacks to identify the initiating operation.

The repeated singleton profile resolves the caller behind most demand faults on the baseline. Linux perf recorded user major faults with DWARF call chains on the benchmark process and its threads. Inside the query interval (excluding 30 ms at either boundary), 2,093 of 2,237 samples included `pinUpperTreeCache`. Its eager node reads triggered 1,632 base-record checksum faults, 412 quantized-record checksum faults and 49 state/other posting faults. Each verified immutable row was correct. The wasted work came from traversing the tree to populate a cache after flat routing had selected its own posting frontier. These are process faults; device operation counts also include positional I/O and read-ahead.

The routing regression runs as `filtered-passage-bench --suite-filter 'flat routed search leaves the unrelated upper tree cold' --require-no-skips`. It builds a multi-level tree with 16 vectors, searches the same point through each route, verifies the nearest ID, and checks the contents of the upper-tree caches. Flat routing can still use its selected posting caches. Hierarchical routing must pin its root.

The direct DB benchmark verified the routing change on the matched 4-vCPU, 8-GiB guest with a 1,500-read-IOPS limit. Each cell used four independently evicted waves, followed by an immediate warm repeat. The same frozen requests returned the expected ordered, tenant-scoped top 100 in every arm. Cold p95 uses nearest rank over requests measured from wave release. The single-caller p95 therefore equals the slowest of four observations.

| Callers | Cold request p95, control → fixed | Slowest fixed wave | Physical reads per cold wave, control → fixed |
|---|---|---|---|
| 1 | 4.23 → 1.54 s | 1.54 s | 6,070–6,083 → 2,116–2,130 |
| 8 | 7.40 → 5.46 s | 5.46 s | 10,456–10,540 → 7,506–7,589 |

All warm repeats issued zero device reads. At eight callers the fixed process peaked at 489–491 MiB, down from 570–573 MiB. The eight-caller fixture still exceeds the 2 s cold p95 and 5 s maximum gates. It provides a failing control for the remaining concurrent tail. The public synthetic fixture above isolates storage contention. The direct DB fixture additionally exercises routing, filtering, scoring and document projection. HTTP errors, time before DB entry, and replacement progress require their own serving probes.

For each frozen query, join `passage_frozen_phases` and `passage_frozen_query` by ordinal and warm flag within the same wave. The numeric profile includes DB-access wait, HBC admission and leaf scoring, rerank read time and document lookup. Some intervals nest and workers overlap. Use the release-to-completion clock for the request latency gate. Keep instrumented fault traces separate from the unprofiled timing receipts.

To compare a query in isolation with the same query under eight-way contention, set `ANTFLY_BENCH_PASSAGE_CALLERS=1` and pass a single-element JSON array containing its original manifest entry. Preserve its ordinal, vector, filter, expected digest and candidate counts. Evict between singleton invocations. A full eight-entry manifest with one caller still selects the first query.

Eight independent single-query cold starts on the matched VM took 1.49–2.11 s. All eight source-oracle comparisons passed. With the same requests arriving together, releasing scan bandwidth before reranking cut the longest scan admission interval from 4.12–4.47 s to 1.43–1.47 s. A rerank permit then delayed at least one caller by 1.79–2.00 s per wave. Across four repetitions per arm, the whole wave finished in 5.31–5.40 s with default admission and 5.29–5.38 s with phase admission. The ranges overlap. Keep these results separate from instrumented runs.

In one instrumented posting-read-ahead wave, 517 recorded major faults occurred inside the whole-section checksum in the mapped segment reader. Joining the sampled addresses to mapped files and their immutable section directories identified eight distinct threads faulting inside the same 530,949-byte document ordinal section. Eight also faulted in the same 344,039-byte typed-value section. The perf recording dropped events. These counts establish concurrent access to the same section, but the sample cannot estimate the fraction of request latency spent there.

Run `zig test pkg/antfly-embedded/src/common/section_checksum.zig -lc` from `zig/` for the immutable checksum regression. The fixture holds the first checksum calculation open, waits for the second reader to contend, and checks the number of calculations and the result seen by each reader for valid and damaged bytes. Restoring the previous unlocked verification path makes the counting assertion fail with two calculations.

The instrumented eight-caller wave also exposed repeated positional reads from the local LSM sorted-batch path. On the busiest file descriptor, the control trace contained 55,916 read entries over 807 distinct offset/length pairs (372.5 MB requested). Of those, 55,450 stacks passed through the sorted snapshot directory lookup and direct compressed-prefix block lookup. With posting read-ahead the same path accounted for 61,039 of 61,654 sampled reads. Kernel page caching, tracing overhead and lost events prevent converting these counts to storage latency or physical bytes.

Run `filtered-passage-bench --suite-filter 'sorted local passage probes reuse a compressed block within the batch' --require-no-skips` to exercise that LSM path with in-memory storage. The unmodified reader loaded one compressed block 24 times for 24 sorted hits. The changed reader loaded it twice: a direct prefix lookup for the first key and a decoded block for subsequent keys. At most one block stays pinned by the batch between lookups. Its returned values remain owned by the probe. The regression also checks a missing key, a newer deletion and a newer value. Corpus speedup must be measured independently.

Across 32 independently evicted database waves comparing checksum coalescing with its parent, all ordered scoped results matched. Default mapping eight-caller p95 was 5.430 s before and 5.432 s after. With posting read-ahead it was 5.211 s before and 5.216 s after. The single-reader change was within 6 ms for both policies. Checksum coalescing removed duplicate work in the regression without a measurable improvement to the end-to-end cold tail.

To check whether local LSM batch reuse reduces logical reads in the retained fixture, wrap each binary in the same Linux shell. Start a new process for each trial. The shell waits for the benchmark child before reading its counters, which include DB open, the cold and warm waves, shutdown, and the shell's own activity. Keep the existing per-wave device counters and source-oracle checks. Kernel page-cache hits count toward process reads and can leave device I/O unchanged.

```sh
sh -c '
  "$@"
  rc=$?
  while read -r name value; do
    case "$name" in rchar:|syscr:) echo "process_io ${name%:}=$value";; esac
  done < "/proc/$$/io"
  exit "$rc"
' sh ./filtered-passage-bench --suite-filter 'filtered passage page projects top 100' --require-no-skips
```

On the two local Debug builds containing batch-local block reuse, the paused replacement acknowledged all 1,024 supplied rows while its applied sequence remained at 1. Main completed 54 overlapping known-positive reads. After the last acknowledgement it observed the targeted result at 461 ms, sequence 33 at 487 ms and broad rank one at 507 ms. The v0.3.x build completed 59 overlapping reads and observed those milestones at 472, 509 and 520 ms. Both used the synthetic one-seed fixture and a process allocator on macOS. The retained Linux trial separately measures cold reopen and catch-up on the populated replacement shard.

Score standalone receipts against the same absolute and relative cold gates as the HTTP trial. Save the SHA-256 of the actual frozen input at dispatch and keep it with the campaign receipts. Each Zig test checks its ordered scoped digest internally. The scorer verifies input identity, per-query ordinals and counts, cold eviction, the immediate warm repeat, device I/O, process peak RSS and release-to-completion times. It exits unsuccessfully when any cold latency target or the comparison against control variability fails.

```sh
python3 scripts/bench/passage_cold_wave.py --width 8 \
  --zig-plan queries.json --zig-input-receipt input.sha256 \
  --control control-w8-*-control.log --candidate control-w8-*-fixed.log
```

For batch-local LSM block reuse, the four default-advice waves per revision on the 1,500-IOPS fixture all matched the ordered source oracle. Single-caller p95 fell from 1.528 s to 1.438 s. Eight-caller p95 fell from 5.408 s to 5.102 s. Every candidate wave finished before the fastest control at each width. At eight callers the physical read counts overlapped (7,445–7,558 control, 7,497–7,559 candidate), and peak RSS was 488–493 MiB across both arms. All eight-caller candidate waves exceeded five seconds. The original qualification container had no Docker read-IOPS or bandwidth cap. Its I/O configuration is a separate comparison.

With posting read-ahead, eight-caller cold p95 fell from 5.143 s to 4.746 s after batch reuse. Each of the four candidate waves met the 5 s maximum (4.740–4.849 s); the 2 s p95 gate remained open. The one-caller p95 was 1.356 s before and 1.360 s after, with overlapping trial ranges.

The process accounting comparison used default mapping advice and four eight-caller repetitions per revision. Each invocation included DB open, a cold wave, its immediate warm repeat and shutdown. Reads fell from 238,247–238,248 to 8,797–8,804 calls and from 1.718 GB to 188.47–188.51 MB of logical input. The wrapper calibration added exactly 1,000 reported read calls for a child running 1,000 4-KiB reads. Every cold and warm projection matched in both arms. The much smaller change in physical reads explains why the logical reduction alone is insufficient to meet the capped cold latency target.

The standalone replacement benchmark emits `passage_write_acks` with one monotonic duration for each of the 32 `sync_level=write` batches, in dispatch order. Each clock starts immediately before the DB call and ends when it returns. Set `ANTFLY_BENCH_REQUIRE_WRITE_LATENCY=1` to require p95 ≤500 ms and maximum ≤2 s. Set `ANTFLY_BENCH_REQUIRE_FRESHNESS=1` separately to enforce the replacement visibility and convergence targets. For this sample size nearest-rank p95 is the 31st sorted observation and p99 is the maximum. These are direct DB acknowledgements; the bounded HTTP trial additionally includes client, policy and owner dispatch time.

For the qualification-tail reproduction, add `--require-control-tail-s 40` to the eight-caller command. This threshold tests for the observed 42 s class of delay. Every control wave must return the correct results and contain a request taking at least 40 s. A pass still requires checking the same phase in the per-request trace. Four uncapped VM control waves with the frozen queries and retained serving shard took just 0.697–0.777 s at their slowest. Candidate waves took 0.180–0.764 s. All rankings matched. This isolates the direct search path but leaves the full serving tail unexplained. Guest eviction leaves host caching uncontrolled. Compare these receipts with a bounded public-endpoint run during replacement, capturing pre-DB admission, search, projection, and HTTP failures separately before attributing the original delay.

The a17ea4db15 serving-only receipt puts all eight longest requests in the opening wave (ordinals 0–7, 38.238–42.310 s). The requests started over a 4.011 s interval and used two distinct query vectors across six distinct scopes. The mixed eight-query fixture above includes only ordinal 0 from that wave. On the retained serving shard, a separate standalone diagnostic issued the original eight simultaneously. A first planner-count calibration reached 12.216 s and intentionally failed count verification; it supplies no ranking evidence. With counts frozen, both control waves (0.670 and 0.680 s) and both candidate waves (0.187 and 0.188 s) reproduced every historical ordered top-100 projection, cold and warm. Cold guest reads fell from 10,431–10,550 to 6,491–6,495 and input from 112.3 MB to 83.6 MB. Host cache state was uncontrolled. Historical ranking concordance is a differential check; the source-derived oracle still covers the separate mixed wave. These runs omit the original dispatch offsets and concurrent replacement recovery and do not pass the 40 s reproduction gate.

A separate retained replacement trial used 32 batches of 32 fresh supplied vectors on a disposable copy. The applied sequence was 9078 at final acknowledgement and reached 9110 in the same process 0.650 s later. The targeted vector was visible by 0.781 s and ranked first in broad search by 2.689 s. The concurrent direct-DB probe completed 450 known-positive reads. Total write time was 4.999 s; that binary predates per-batch acknowledgement timing.

A frozen manifest can include `arrival_offset_ns` per query to replay the original dispatch schedule. The first offset is zero and subsequent offsets are nondecreasing. The default releases all callers together. The Zig receipt records planned and actual dispatch for every caller against a common monotonic release clock. The scorer counts dispatch lateness toward the individual latency and reports whole-wave duration separately, including the scheduled spacing.

Use `passage_serving_plan.py --arrival-receipt control-reads.jsonl` with the matching source-verified wave inputs to freeze offsets. It joins by ordinal, checks the historical top-100 projection digest and scope, and rejects incomplete or out-of-order schedules. The original opening wave covered 43 s of available guest counters with 318 completed reads/s, 3.10 MiB/s, 56.2 ms per read, 95.4% device busy time and 48.8% full I/O stalls. Four host samples inside that interval spanned 31 s with unchanged swap usage, zero additional pageouts or swapouts and no Zig compiler. These are whole-machine measurements. A replay throttled to a similar read rate needs separate phase attribution.

During the a17ea4db15 opening wave, 44 replacement-shard publication attempts reported `other_owner_leases`. The interval from `prepare_schema` to that decision totaled 3.78 ms across all 44 attempts (median 0.079 ms, maximum 0.167 ms). The three serving-shard `phase=error` events in the same interval followed `kernel_query` by 0.285–0.983 s. The original receipt lacks their error names; all eight scheduled opening requests succeeded. With tracing enabled, the owner now records the returned error name on its terminal error event for correlation with kernel and client receipts.

Set `ANTFLY_BENCH_PASSAGE_EVICT_PRIMARY=1` on the retained Linux fixture to evict and verify the serving shard's primary table and segment files in addition to posting and vector files before DB open. The fixture reports the number of verified primary pages. Use `ANTFLY_BENCH_CAPTURE_SHORTLIST=1` in a separate untimed invocation to collect per-query internal member IDs. Run `passage_scope_oracle.py --shortlist-receipt diagnostic.log queries.json member-doc.tsv source-queries.json source-documents` to independently recompute the scoped top 100 over that ANN shortlist. The timing scorer rejects shortlist-capture receipts.

The original eight arrivals were replayed twice per binary with their measured offsets. Each revision returned every historical ordered top-100 projection in both cold and warm waves. Nearest-rank cold p95 at this sample size is the maximum of the 16 requests.

| Scheduled direct DB wave | Historical control p95 | Candidate p95 |
|---|---:|---:|
| Original uncapped VM I/O settings, posting and vector pages evicted | 2.255 s | 0.111 s |
| 320 read IOPS, same eviction | 31.864 s | 19.002 s |
| 320 read IOPS, additional verified eviction of 28 primary tables and four segment files | 38.414 s | 25.731 s |

For the last row, control maxima were 38.218 and 38.414 s, and candidate maxima were 25.718 and 25.731 s. In the first control, query 0 spent 2.101 s loading projections, compared with 0.006 s when only postings and vectors were evicted and 2.709 s in qualification. Its metadata phase took 9.268 s compared with 21.418 s in qualification. This controlled reproduction isolates a multi-second projection delay and an I/O-sensitive dense tail. Both the 40 s historical gate and candidate performance targets remain open. The explicit throttle is an experiment matching historical aggregate read rate; the original VM had no such configured limit.

For the historical opening wave, independent enumeration across 118,524 source pages reproduced all eight eligible counts. Exact search over the full eligible corpus agreed with six ordered top-100 digests. In a separate untimed Zig invocation, the eight ANN shortlists contained 521, 521, 872, 789, 503, 872, 789 and 449 members (5,020 distinct across the wave). The source oracle mapped each member back to its document, checked its tenant and predicate, and recomputed its cosine distance from the frozen source vector. All eight resulting ordered top-100 digests matched qualification. This verifies ranking and scope on the ANN shortlist while keeping exhaustive retrieval agreement separately visible.

The committed primary-cold mode independently verified 76,119 primary pages nonresident on each of two matched candidate runs. Slowest caller DB time was 25.614 and 25.610 s. The historical ReleaseFast server on the later retained snapshot served all 32 public requests with the expected rankings across two cold/warm pairs. Cold scheduled maxima were 1.678 and 0.304 s with no configured IOPS limit. Query 0 spent 21–22 ms resolving metadata in these two cold waves.

Starting the same historical binary from a copy-on-write view of the original pre-qualification volume produced a different result. The initial acknowledged-document request timed out before the search schedule began. A separate untimed document probe succeeded during the same server run. The serving shard's DB open took 38.021 s. The replacement shard reported 53.670 s opening its source-vector store. Its three-segment posting activation reported 65.057 s materializing WAL and 29.902 s loading delta scan blocks. The host applied both checksum-verified vector-block corrections to the disposable overlay. These measurements use the historical server; the timed HTTP tail on that starting state remains unmeasured by this bounded attempt.

Pass the independent source-oracle output as `--oracle shortlist-oracle.json` alongside `--zig-plan` and `--zig-input-receipt` when scoring the frozen opening wave. The scorer requires an exact match of ordinals and ordered digests before evaluating the timings.

In the original a17ea4db15 qualification, the serving and replacement DB-open profiles both completed before the opening wave. The replacement completed 8.03 s before arrival zero. Its status immediately before serving reported an active backfill with applied sequence 8485 and target 8560. Startup activation timing from a separate run cannot attribute I/O in this historical search window.

### Charge directory prewarming to cold open

Use `ANTFLY_BENCH_PRIME_VECTOR_DIRECTORY=1` on the frozen Linux DB fixture to touch the mapped base vector directory in 512 KiB windows during open. The diagnostic rejects a directory larger than 32 MiB. Compare the default and prewarmed arms with primary eviction enabled, using the same scheduled wave. Include open time and device reads in both totals.

On the matched VM at 320 read IOPS, priming the 23,788,411-byte directory cut opening query 0's metadata time from 8.11–8.38 s to 5.8–6.3 ms in the eight-reader runs. The full cold wave fell from 25.50–25.70 s to 23.01 s, and open plus wave fell from 53.32–53.62 s to 51.02–51.13 s. Each arm ran twice. Cold search still issued 7,373–7,383 device reads after priming. For a single reader, open plus wave improved from 36.92–37.02 s to 36.33–36.43 s while transferring an additional 13.8 MB and using about 13 MiB more peak RSS. These results cover one shard with a base directory under a calibrated device limit.

### Reproduce cold serving and document readiness separately

Two bounded starts of historical revision `a17ea4db15` used independent writable overlays of the original replacement state, with the original preflight and the first eight recorded arrivals. On the first start the replacement reported one fresh group at 8485/8560. All eight ordered, scoped results matched. Cold requests took 58.02–63.66 s. Ordinal zero spent 61.97 s inside the DB request, including 19.91 s in rerank metadata and 8.52 s reading vector artifacts. These two stages are included in the DB time. The server container issued 14,507 reads on the data device during the cold wave, including concurrent recovery.

On the second start the acknowledged document returned 200, but the replacement reported zero fresh groups and one missing group. All 128 lookups in the first absent-document batch returned 503. Preflight stopped before issuing any timed query. This repeats the public symptom and group-status signature on `4652a32681`. A missing group in the status response is an observation. The HTTP status alone does not identify which owner or routing operation failed.

Two separate standalone candidate runs used the frozen serving shard, a second container running the historical replacement, and an uncapped data device. From before invocation to after its warm repeat the replacement advanced from 8485/8560 to 8560/8560 both times. The scheduled cold waves took 4.157 and 4.208 s. The slowest requests took 1.863 and 2.00015 s. The benchmark container issued 8,468 and 8,496 data-device reads in cold search and zero on warm repeat. All 32 ordered projections matched. This interval includes opening the serving shard and the warm repeat, so the two sequence samples cannot establish the instant replacement caught up relative to an individual cold query.

During a separate historical start we sampled one missing group while the public index-status endpoint itself returned 200. The previously acknowledged document and a known-absent key each returned HTTP 503 after 5.04 s, both with code `storage_read_temporarily_unavailable` and `retryable=true`. When the replacement instead reported applied/target 8485/8560, 32 interleaved present reads returned their correct contents and all 96 absent reads returned 404 across two independent starts.

The paused-dense-open owner regression exercises both explicitly stale and default public document reads with two tenant API keys. The default requests must invoke the read-index barrier. An injected barrier timeout on the absent key must propagate before storage can report absence. The fixture supplies a controlled group proof; it does not recreate a missing live-group report.

In the uncapped matched standalone control/fixed/fixed/control comparison, each admitted start observed a nonzero replacement backlog after a successful primary lookup. Three starts were excluded before timing. The two historical cold waves issued 11,837 and 12,067 data-device reads and completed in 6.887 and 8.450 s. The candidate issued 8,552 and 8,194 reads and completed in 4.332 and 6.100 s. Candidate cold p95 was 4.946 s; all 32 cold queries matched their ordered scoped oracle. In the slower candidate repetition, ordinal 2 spent 2.22 s reading vector artifacts, 0.70 s locating vectors and 0.89 s loading projected documents. On the last historical warm repeat the device served 1,116 reads (4,571,136 bytes), failing the zero-device-read warm control.

For public point reads, enable `ANTFLY_BENCH_WRITE_STALL_TRACE=1` to log an underlying read-barrier, owner-admission or kernel-lookup error before it is mapped to an HTTP response. The readiness retry records its first transient error and changes of normalized reason. Normal missing-key returns do not emit owner errors. Run the paused-owner test above with the trace enabled; its injected barrier failure should emit `phase=read_barrier consistency=read_index err=ReadIndexTimeout`. A trace of that injected fault verifies diagnostic coverage. It does not attribute the historical 503.

### Isolate repeated exact-vector payloads in the opening wave

The captured 5,316 candidate occurrences refer to 5,020 member IDs. Joining each ID to its document, current source artifact and verified float32 payload on the retained shard yielded 2,987 distinct payloads. Each of 2,033 identical pairs occupies separate physical locations. No query contains two members with the same payload; the overlap is across queries. The native windows span 8,468 distinct 4 KiB pages. Redirecting each identical pair to its lexicographically first native location would span 5,153 pages. These page counts cover vector payloads alone.

For a public comparison, generate the fixture with `--wave opening --opening-payload-sharing`. The ordinary and `shared-` plans use the same synthetic document IDs, query vectors, candidate order and exact payload bytes. Only the native addresses of byte-identical partners change. Use `passage_rerank_replay.py` with and without `--shared-locations` and separate receipt directories. Both layouts are scored against the original member-by-member oracle.

In two local Linux eight-reader waves per layout at 300 read IOPS, distinct locations took 16.68–16.71 s and 5,020 physical reads. Shared locations took 9.90–9.99 s and 2,987 reads. The first query alone issued 521 reads for either layout. Across broad and sparse, one and eight readers, all 144 ordered score digests agreed with the independent reference. This isolates redundant payload I/O under a fixed device limit. It does not measure a production format change or a public HTTP response.

Of the 2,033 equal-payload pairs on the retained source checkpoint, 1,852 crossed files within the same generation and 181 were in one file. Sharing identical payloads only within each file would still touch 8,319 pages across the wave. The standalone Zig regression redirects a member first to identical bytes in another file, then to different bytes at a valid address. It requires the first redirect to preserve the ordered digest, the second to change it, and the independently addressed packed control to keep its original digest.

Add `--opening-arrivals` to the replay command to issue eight callers at the recorded opening offsets (0 through 4.011 s). Each receipt includes intended arrival, actual dispatch, service time and latency from intended arrival. The scorer checks every offset. The single-caller control still starts immediately. For scheduled warm and sparse waves, use the slowest response to check the one-second control threshold because the recorded arrivals alone span four seconds.

At 300 read IOPS with the recorded schedule, two broad native waves took 16.71 s each and their slowest responses took 14.58 s. Both shared-location waves took 9.90–9.91 s and their slowest responses took 7.47–7.48 s. The native and shared waves still issued 5,020 and 2,987 device reads respectively. Staggering requests reproduced the payload penalty seen with simultaneous dispatch.

### Attribute the time outside exact vector loading

On the original-state public cold start, ordinal 0 returned in 63.66 s. Its DB request took 61.97 s, including 50.83 s in the HBC search call. Exact vector loading accounted for 28.43 s of that call (19.91 s metadata and 8.52 s payload). This leaves 22.40 s inside the HBC call outside the vector-load timer. The request visited 1,212 leaves and checked 137,347 filter candidates. These counts alone cannot attribute the remaining wall time to traversal.

The standalone frozen-wave receipt and the public dense profile expose the index's own total (`hbc_index_search_ns`), setup, root load and entire rerank duration. Compare the outer HBC call with the index total to locate overhead outside the index's measured search. Compare whole rerank with vector loading to locate time within reranking. Setup, root load and rerank are subintervals of index search; the worker wall counter can accumulate overlapping time from concurrent readers. These fields reuse clocks already collected by profiled search.

The original-state public server opened the serving shard in writer mode with index workers enabled. Its last open completed 5.29 s before the first cold arrival. The standalone frozen fixture historically opened the same shard in query-readonly mode with workers disabled. To compare these paths, set `ANTFLY_BENCH_PASSAGE_OWNER_MODE=readonly` or `writer` on the filtered-passage executable. Both explicit modes copy the frozen directory to fresh scratch before eviction and timing. Writer mode enables index workers and optional runtimes. Mount the stopped source read-only and run from scratch on the measured data device with space for a full serving shard. Compare open and wave times separately, and verify every ordered projection. The writer arm exercises in-process workers; it does not instantiate the distributed owner registry.

### Reproduce post-open point-read unavailability

Two bounded public starts on `b06ab4eaf8` diverged. One served all 64 present/absent probes correctly under default and stale consistency. On the other, the replacement owner finished physical open in 1.883 s, then reconciliation logged `child_fence_deferred` and entered `release_preparation_pin`. Over the next 496 s, 62 attempts to read an acknowledged document returned 503. The typed point errors were `owner_admission` with `StorageBusy` or `Timeout`. The child-fence check can defer either for a busy apply lock or a durable child fence. The receipt does not distinguish them.

Run the owner-source regression filtered to `startup reconciliation keeps an admitted busy owner`. It exercises lease release after a successful owner promotion followed by a retryable storage result, reads the acknowledged row through the same owner, and checks that the idle transient owner can still retire. It separately exercises rejection before promotion and failure after admission. On a matched run, `retry_prepared_owner` identifies this specific transition; `antfly_stall_owner_close` brackets physical teardown.

Set `ANTFLY_BENCH_PASSAGE_PUBLIC_PROFILE_MIX=1` to replay the qualification’s request mix. Ordinal zero requests a dense profile. Other callers use ordinary DB search and verify the same ordered IDs and page projections. Their receipts report elapsed and queue time only. The default profiles all callers for phase attribution. Compare the two modes in separate cold processes on the same schedule and owner mode.

The qualification has two distinct cold-read observations. At 300 device IOPS, eight broad callers using the retained candidate addresses took 16.44–16.92 s per wave and issued 4,952–4,953 reads. The standalone synthetic control took 16.68–16.71 s. Sharing addresses for identical payload bytes reduced retained waves to 9.85–9.86 s and 2,977–2,978 reads. Repeat the one-caller and sparse controls alongside the broad wave. A single broad reader needed 521 reads with either addressing scheme.

With the recorded arrival schedule and no artificial IOPS limit, the native payload-only control still issued 4,956 reads, but the slowest caller finished in 76–79 ms. One cold public wave took 18.53 s for its slowest request. For qualification, require the known-bad DB or public-path control to reproduce the slow request under matched startup activity and attribute its time before crediting an end-to-end fix. Record per-caller latency separately from wave completion because the scheduled arrivals themselves span four seconds.

Use the host-timestamped request intervals to align both public control runs with the server trace. The slower cold wave overlapped 38 publication refusals with reason `other_owner_leases` across two shards, 19 on the serving shard. Seven kernel searches finished within about 0.6 s of one another after staggered arrivals. The faster cold wave overlapped zero publication refusals and issued more device reads (8,073 versus 5,733). Across the entire slower trial, the 52 refused attempts spent a cumulative 0.86 s between entering schema preparation and declining admission. This timing motivates a control with overlapping startup work and a matching quiet control. It does not attribute the 18.5-second request to time spent in the publication callback.

A scheduled standalone run at `047f6eb926` reproduced clustered completion beside an independently running historical replacement. All eight cold top-100 projections matched. Requests completed 14.44–14.86 s after release despite arriving over 4.01 s. The warm repeat’s slowest DB call took 12.7 ms. The serving container issued 8,093 device reads cold and zero warm. The replacement container issued 21,698 reads across the enclosing observation interval, which also included setup and the warm wave.

The slowest DB call took 14.47 s. Its HBC search took 3.80 s (including 3.72 s of reranking), document ordinal lookup 5.20 s, and projected document reads 5.25 s. In contrast, ordinal 3 spent 9.31 s on vector artifacts and 0.20 s on document ordinals. Compare matched callers across runs. Averaging these phases across the eight obscures two different slow paths. In profiled waves, `doc_ordinal_vector_lookup_ns` measures the vector-ID mapping callback including visibility checks, and `doc_ordinal_fallback_lookup_ns` covers the remaining document-key lookups. The corresponding ID counts identify which path actually ran.

Run the standalone case `cold reverse ordinal misses batch sorted current and legacy keys` to exercise cache misses in vector-ID to document-ordinal resolution. It checks that one sorted current-format read and one legacy read return the correct ordinal to each original result slot. It includes repeated IDs, a prefilled slot, an absent mapping, and malformed metadata. The retained wave is required to measure the contribution of this change to cold search latency.

In the standalone replacement benchmark, `overlapping_reads` counts successful known-positive reads that started after dispatch began and finished by the final observed acknowledgement. Preflight and worker-resume activity are outside that count. The active DB contains two documents with identical vector coordinates and different tenants. Before dispatch and after convergence, each tenant filter must retrieve its own projected page and return zero hits for the other tenant’s ID. The fixture rejects a nonempty targeted response containing a different ID and a broad response containing the marker twice. A broad response containing the marker once below rank one continues polling. Public API-key authorization is exercised in the matched HTTP trial.

The cold-wave scorer measures the predecessor tail from dispatch through the HTTP response, or within the Zig DB call. An artificially late client dispatch can fail the arrival-latency gate but cannot establish a slow server control. `completion_spread_s` gives the interval between the first and last completed requests in each wave. Compare it to the frozen arrival offsets when investigating clustered completions.

The ranked-page reverse-ordinal regression uses an actual LSM read transaction over a closed and reopened compressed table in memory. It requests 100 keys from a 6,400-row table in a fixed permuted ranking with the local block cache disabled. The scalar control loaded table blocks 100 times in each pattern. Batching loaded blocks twice for a contiguous set of keys and 28 times for keys spaced 64 rows apart. Both patterns returned all 100 ordinals in rank order. These are logical table-block loads. The paired retained trial records physical reads and request time separately.

Two retained public startup trials on `c9227e7f1d` (Linux ReleaseFast binary SHA-256 `f2eb2f39fdd26ce8232dfa0ae10796593dd25beb8be50bf0483a9d1cf2b4a8ce`) returned 128/128 correct default and stale present/absent responses. Each initial acknowledged-row probe returned HTTP 200 on its first attempt. From container start to the first content-verified default read, the two observations took 9.60 s and 3.79 s. From first document probe to verified contents they took 0.804 s and 0.096 s. The second trial exercised `retry_prepared_owner` on the replacement shard, with 1.04 microseconds between entering and leaving preparation-pin release. On the historical failing start that interval was 538.73 s, and 66 initial probes returned HTTP 503. The earlier quiet startup also succeeded, which is why verification requires observing the deferred-owner branch.

On Wolfspider the standalone Zig control at `ee7fc91e66` ran the same first frozen query on two fresh starts during active replacement. With eight scheduled callers it took 10.501 s, including 3.983 s locating rerank metadata and 3.565 s reading vector artifacts. With one caller it took 0.516 s. The eight-caller cold wave finished in 10.566 s and issued 8,103 physical reads. Its warm repeat issued zero reads and the slowest DB call took 12.7 ms. These two starts reproduce contention sensitivity. They do not independently reproduce the qualification's 42 s maximum or establish a candidate improvement. Background replacement activity varied between starts.

The Zig receipt scorer reports the ordinal and recorded phase profile of the longest DB call for each wave. A null profile means the caller was unprofiled or the receipt predates phase instrumentation. Compare that caller's phases with the qualification trace before attributing the delay. The wave clock includes the full arrival schedule.

During the original opening wave, while all eight HTTP requests were outstanding, 38 guest samples covered 37.04 s. The device completed 11,172 reads (302/s) at 66.9 ms per read and average queue depth 20.7. I/O full pressure was 49.1%. This is an observed service rate. The fresh-start control with active replacement later sustained 9,471 reads/s over four sampled seconds and its slowest search took 417 ms.

At a verified 300 read IOPS on the isolated search container, the scheduled eight-reader control/fixed/fixed/control waves took 24.60/21.50/21.51/21.52 s. The candidate batches reverse document-ordinal lookups. Device reads were 7,389/6,441/6,452/6,437. Every ordered projection matched on cold and warm repeats. The two candidate waves overlapped the closing control and exceeded the cold latency goal. These runs isolate device service rate from replacement work and used the same retained serving files across fresh processes.

In a historical public wave, caller 1 spent 1.922 s waiting for DB access and 4.457 s reading vector payloads in a 7.049 s request. An exclusive artifact-metadata maintenance operation queued behind a reader, waited 2.439 s, and held the lock for 37 microseconds. The retained trace leaves its repair reason unresolved. The local `idle artifact metadata maintenance admits new readers` regression covers direct drain and scheduled entry with an existing shared reader. A predecessor run timed out on the direct path. Genuine contended maintenance now labels its exclusive admission by repair reason.

The isolated 300-IOPS run evicted vector and posting files on every start. Its launcher omitted `ANTFLY_BENCH_PASSAGE_EVICT_PRIMARY`, so primary projection data could remain resident between starts. The closing control and both candidates read the same number of bytes. For fully cold standalone trials, set `ANTFLY_BENCH_PASSAGE_EVICT_PRIMARY=1` on every invocation. The Zig receipt scorer reports the verified primary page count and rejects comparisons that mix the fixture's primary eviction modes. If a companion launcher evicts primary files before server start, keep its separate residency receipt and report the timing of that eviction.

In the shared-device 300-IOPS opening wave, the first candidate's caller 0 spent 22.70 s in `hbc_scan_admission_wait_ns`. That interval includes looking up posting costs and obtaining scan bandwidth. The new `hbc_scan_bandwidth_queue_ns` records only enqueue-to-grant time for selected scan bandwidth, accumulated across reservations on this search. Immediate grants add zero. Compare the counters on the same caller before changing scan concurrency. The historical interval alone cannot identify how long the caller spent in the permit queue.

### Isolated scan-bandwidth and rerank admission on the frozen opening wave

On the matched 4-vCPU/8-GiB VM, one ReleaseFast standalone binary ran the eight frozen queries with their recorded arrival offsets, a 300-read-IOPS device cap, and verified eviction of 76,119 primary-store pages before every open. These runs had no concurrent recovery. Each query was profiled. The candidate enabled `ANTFLY_EXPERIMENT_PHASE_ADMISSION` on the same binary. Times below are seconds. Each pair lists independent cold starts in execution order within that arm.

| Mode | Slowest request | Wave elapsed | Largest scan-bandwidth queue wait | Largest rerank admission wait | Device reads |
|---|---:|---:|---:|---:|---:|
| Default | 26.42 / 26.40 | 26.71 / 26.50 | 17.59 / 17.49 | 0 / 0 | 8,005 / 7,967 |
| Separate scan and rerank admission | 26.29 / 27.10 | 26.90 / 27.60 | 3.28 / 3.21 | 7.99 / 9.00 | 8,069 / 8,272 |

All cold and warm top-100 rankings matched the independent scoped oracle. Warm repeats issued zero device reads. The solo default request took 9.80 s and issued 2,947 reads with no scan-bandwidth queue wait. The phase counters identify two distinct costs. Separating admission shortened the scan queue, but both candidate waves took longer to finish than either control. Keep the default admission policy. At this cap, 8,000 operations consume about 27 seconds of device budget. Reaching a five-second wave requires substantially fewer operations under the same cap. Both controls missed the historical 40-second tail threshold. This fixture isolates the storage and admission costs of executing the queries after database open.

### Reproduce opening-query posting traversal without the server

Each of the eight frozen opening queries reported 1,212 native leaf hits. The earlier broad storage fixture drew 64 leaves with replacement. Set `ANTFLY_BENCH_POSTING_PLANE=posting`, `ANTFLY_BENCH_POSTING_OPENING_EFFORT=1`, and `ANTFLY_BENCH_POSTING_CALLERS=1|8` on the standalone posting benchmark above. The synthetic opening case draws 1,212 distinct leaves from 2,624 per caller. The sparse control draws one. The captured-order option below also preserves the order and overlap between callers.

Use `ANTFLY_BENCH_POSTING_VERIFICATION=fresh|fresh_demand|validated`. Each arm verifies zero resident file pages with mincore before first access. The fresh arm uses production bounded read-ahead while verifying checksums. Fresh demand performs the same verification with demand paging. The validated arm first reads and checks the exact request sequence, then evicts the file again while retaining the generation's verification state. The receipt reports preparation time and device I/O separately. All arms check the posting code against the requested leaf on cold and warm reads.

| Local Linux fixture, 300 read IOPS | One caller, cold wave | Eight callers, cold wave | Device reads, one / eight |
|---|---:|---:|---:|
| Fresh | 4.10–4.21 s | 8.80–8.81 s | 1,246 / 2,643 |
| Fresh demand | 17.70–17.82 s | 33.39–33.51 s | 5,328 / 10,034 |
| Validated, then evicted | 4.20–4.29 s | 9.80 s | 1,276 / 2,955–2,961 |

With fresh verification, both paging policies read identical bytes at each width (21,823,488 / 41,099,264). All immediate warm repeats issued zero device reads. The fresh sparse eight-caller wave issued 26 reads and completed in 101–108 ms. The retained solo DB search spent 4.27 s loading native leaves. These synthetic runs reproduce its traversal width and latency scale. They isolate the benefit of coalescing reads and show the cost of serving cold data even after integrity verification.

For a private capture, enable `ANTFLY_BENCH_CAPTURE_SHORTLIST=1` on the untimed eight-query frozen DB diagnostic. Run `python3 scripts/bench/passage_posting_plan.py capture.log slots.json`, then mount the resulting plan and set `ANTFLY_BENCH_POSTING_OPENING_PLAN=/path/to/slots.json`. The extractor checks each ordered visit count against the cold query profile, requires eight successful cold and warm queries and rejects contradictory slot assignments. The small benchmark uses those slots in its generated directory. Actual payload sizes and physical addresses remain properties of the retained data.

The frozen visit capture included 9,226 base-directory hits and 470 hits in 73 distinct single-posting delta directories. Ordinals 0–1 had one traversal order and 2–7 had another. The orders shared 992 of 1,212 postings. The extractor assigns each singleton its own fixture directory, so a delta's slot zero cannot alias slot zero in the base. The generated fixture preserves base slot, request order, repeated singleton identities and cross-caller overlap. It synthesizes leaf contents and delta placement. All 16 cold and warm ranked projections passed the source oracle during the untimed DB capture.

Set `ANTFLY_BENCH_POSTING_VERIFICATION=adjacent` to test read-ahead on access. The benchmark groups adjacent selected entries of the same base directory into spans of at most 128 KiB and checks each posting in its original request order. Sparse callers and singleton delta readers retain their ordinary reads. The exported native base had 2,624 entries of 9,856–23,296 bytes, with no separate projection payloads.

| Matched VM, captured order, 300 read IOPS | Default wave | Adjacent wave | Default / adjacent physical reads | Bytes read in either arm |
|---|---:|---:|---:|---:|
| One broad caller | 4.30–5.08 s | 2.00–2.01 s | 1,304 / 616 | 20,983,808 |
| Eight broad callers | 5.40–5.51 s | 3.80–4.11 s | 1,617–1,656 / 1,140–1,244 | 24,584,192 |
| Eight sparse callers | 2–105 ms | 2–92 ms | 10–11 / 10–11 | 73,728 |

Each range spans four cold waves per arm. Every immediate warm repeat issued zero device reads. Eight-caller broad warm wave time peaked at 3.64 ms in both arms. This experiment times posting access and checksums. The retained DB and HTTP gates also charge for filter preparation, exact reranking, document projection, admission and concurrent recovery.

For the retained DB comparison, set `ANTFLY_EXPERIMENT_ADJACENT_LEAF_READS=1` on the filtered-passage executable. The Linux experiment plans hints from the selected flat frontier on its pinned immutable base. It skips singleton deltas, already verified leaves, and entries with independent projection checksums. As each planned posting is visited, it can reserve a bounded hint for adjacent selected base entries. Queries retain their original probe order, cancellation checks and integrity checks. The per-request profile reports issued hints and charged bytes as `hbc_native_adjacent_leaf_hints` and `hbc_native_adjacent_leaf_hint_bytes`. These counters measure accepted advice. The cgroup read counters measure device operations. The default policy stays in use unless the experiment is enabled.

To compare cross-query hints, keep the adjacent-leaf experiment on in both arms
and set `ANTFLY_BENCH_SHARED_POSTING_HINTS=1` only for the pooled arm of the
filtered-passage benchmark. Each eligible query registers its selected cold base
leaves with the pinned directory. Outstanding selections retire with the query.
The benchmark prints `passage_shared_posting_registered` for each registration.
Check that the pooled trials exercised this path. Compare scheduled cold wave
time, slowest caller, physical reads and bytes, and every ordered scoped result.
Use warm and sparse runs as controls.

Use `--qualification-opening` on the eight-caller Zig comparison when checking the historical public opening. Supply the frozen manifest, its input receipt and the independent scoped oracle. This requires the staggered opening ordinals, verified primary eviction, only ordinal zero profiled, and a successful request lasting at least 40 s in each control. Inspect that request's phase evidence separately. Solo and isolated component runs remain diagnostic controls.

### Same supplied writes on the bounded HTTP and standalone DB paths

On the matched VM, a bounded HTTP run on 768aec55f6 and two standalone
DB controls built from fd08ec95cd used the same frozen 32 batches of 32
supplied vectors and stable marker. Times below start at the final write
acknowledgement and end at the first successful observation.

| Path | Targeted hit | Applied sequence caught up | Broad rank one |
|---|---:|---:|---:|
| Standalone, one initial row | 0.710 s | 0.762 s | 0.763 s |
| Standalone, 8,192 extra seed rows | 0.294 s | 0.215 s | 0.300 s |
| Public endpoint, retained replacement shard | 8.168 s | 8.294 s | 8.166 s |

These are single observations with different initial storage and runtime
paths. Both small controls passed the two-second targeted-visibility gate.
Neither reproduced the public miss. The public run verified 31 scheduled
active reads with zero skips and 153 ms maximum rounded up. Its last dense
worker batch applied 64 documents in 931 ms, including 904 ms loading
vectors for a leaf split. Seven replacement maintenance attempts reported
other owner leases during the interval. Those observations do not establish
who held a lease or whether it blocked the normal worker. For attribution,
time the interval from the last acknowledgement to entry into the final
apply callback separately from callback execution and probe completion.

The public trace separates two simultaneous replacement queries. One held
shared apply access for 6.345 s while searching. Scheduled source GC waited
6.344 s for exclusive access and held it for about 54 µs. The second
query spent 5.753 s waiting for DB access and 123 µs executing after
admission. The GC wait overlapped the broad search. Attribution of the
remaining time to worker scheduling needs a separate measurement.

The standalone fixture emits one `passage_freshness_probe` receipt per
probe with its first dispatch offset after acknowledgement, attempt count,
first and maximum service time, last completed miss and first completed
match. These distinguish a slow request from repeated quick misses.

The isolated retained serving shard also exercised adjacent leaf read-ahead
through the DB entry point, using the same Linux executable on both sides,
all callers profiled, verified primary eviction and a 300-IOPS cap. Each
arm had two cold starts and immediate warm repeats. The source oracle
matched all ordered scoped projections, including the warm repeats.

| Callers | Control / adjacent cold p95 | Control / adjacent wave | Control / adjacent device reads |
|---|---:|---:|---:|
| One | 9.807 / 7.599 s | 9.805–9.807 / 7.511–7.599 s | 2,939–2,942 / 2,261–2,271 |
| Eight | 26.406 / 24.411 s | 26.692 / 24.500–24.701 s | 7,996–8,017 / 7,368–7,395 |

For eight callers, each arm read 112.68–112.80 MB and every warm repeat
issued zero device reads. On the slowest caller, ordinal zero, leaf lookup
fell from 5.16–5.18 s to 3.37–3.38 s. Rerank vector loading still took
14.70–14.79 s with the change. The controlled improvement exceeds the
observed trial ranges, but neither width met the 2 s cold p95 gate.
This component comparison ran without concurrent recovery.

To exercise the scheduled maintenance that queued for exclusive DB access
in the public freshness trace, repeat the standalone replacement trial with
`ANTFLY_BENCH_REPLACEMENT_MAINTENANCE=1`. Both arms retain autonomous vector
replay. The added arm registers the independent maintenance owner on the
replacement DB after its final open, runs its production callbacks, and
requires a completed repair turn by the end of the probes. Its turn count
and maximum duration cover the whole repair callback. Enable
`ANTFLY_BENCH_WRITE_STALL_TRACE=1` to attribute a wait specifically to GC.

On the cold retained replacement shard, the 1,024 stable supplied vectors
were applied together with 1,124,355 existing vectors. A standalone control
on fd08ec95cd took 49.55 s to return the targeted hit, 49.44 s to observe
sequence convergence and 52.26 s for broad rank one. Its worker spent
10.12 s checking 2,048 possible metadata IDs, then 34.36 s inserting into
611 leaf groups with eight splits. This used the older eight-entry split
workspace, disposable VM root storage, and no independent maintenance owner.
The public stable-marker run applied eight smaller groups and observed
targeted visibility at 8.17 s. Both missed the two-second target.

Native mutation metadata reads now resolve staged replacements and deletes
before batching unresolved IDs against the same pinned base used by point
lookups. Set `ANTFLY_BENCH_SCALAR_MUTATION_METADATA=1` in the standalone
executable for the historical writer lookup on an otherwise identical
binary. Compare the presence timer, device counters and freshness probes
with the same split-workspace budget. Read-only queries retain their own
generation, including during an uncommitted write.

For a single-writer storage control, run `source-vector-checkpoint-bench`
with suite filter `cold posting directory traversal benchmark` on Linux.
Set `ANTFLY_BENCH_POSTING_READS=1`, `ANTFLY_BENCH_POSTING_CALLERS=1`,
`ANTFLY_BENCH_POSTING_DELTAS=4`, and `ANTFLY_BENCH_POSTING_PRESENCE`
to `scalar` or `batched`. Each cold and warm pass checks 2,048 interior
misses, half sequential and half dispersed, with identical IDs and
synthetic directory contents. Cold passes verify zero resident pages
across the base and deltas. The retained DB trial additionally exercises
the writer overlay, reads primary mappings and inserts the vectors.

#### Calibrating the replacement metadata fixture

On the matched VM at 300 read IOPS, four cold repetitions of 2,048 absent
IDs over a base and four immutable deltas took 6.89–6.91 s with scalar lookup
and 4.99–5.01 s with batched lookup. Device reads fell from 2,071 to 1,506
at the same 17,883,136 bytes. This isolates one operation seen in the
retained replacement trace. The retained standalone control took about 50 s
to expose the acknowledged vector and also spent time inserting into leaves.

Set `ANTFLY_BENCH_POSTING_PRESENCE=resident_filter` to compare against a
prebuilt base membership filter. The fixture checks all 293,888 inserted keys
for false negatives and still consults newer deltas first. The filter occupied
440,848 bytes, needed 3,091,264 temporary bytes for hashes, and sent 27 of
2,048 absent IDs to the base directory. Four cold repetitions took 4.49–4.93 s
(1,367 reads, 5,861,376 bytes). This experiment measures a resident filter.
Persisting it, opening it on restart, and looking up positive rerank candidates
require separate measurements.

#### Scheduled cleanup behind a retained reader

In the bounded public trial a broad query held shared DB admission for
6.345 s. Scheduled source GC waited 6.344 s for exclusive admission, held it
for 54 µs, and a targeted probe spent 5.753 s waiting to enter. The trace
identified the queued owner but did not record its source-store preconditions.

The cold split suite exercises the same admission ordering with a shared reader,
an expired GC deadline, and a checkpoint held open. A scheduled cleanup turn
must finish its inspection and leave a second reader able to enter while the
first remains pinned. The cold storage suite checks that the same debt regains
required admission once the checkpoint completes. This models one cause of
unproductive exclusive admission. Attribution of an individual public retry
requires a trace from that request.

Removing the owner-fence admission check makes the DB regression time out
while the original reader is held. The other 44 cold-split tests passed in
that control. With the check present all 45 passed on both branches.

The standalone replacement test emits `passage_active_reader` after joining
the known-positive reader. It records completed queries, maximum service
time, and the terminal error. The fixture checks the reader outcome before
applying the write and replacement latency gates so a slow replacement cannot
hide a concurrent reader failure.

#### Retained autonomous replacement with scalar and batched metadata lookup

The matched VM ran both settings of the same standalone binary (SHA-256
`64df4df792d43c67dfad47125a35fad16494584793bcd2b365ac915aa5f43d59`)
on independent cold scratch copies on the VM root device. Each started at
1,124,355 active vectors, accepted the same 1,024 supplied rows in 32 batches,
and advanced to sequence 9110. Each reached broad rank one and then failed
the two-second targeted freshness gate.

| Observation | Scalar lookup | Batched lookup |
|---|---:|---:|
| Foreground batch p95 / maximum | 3.922 / 13.353 s | 0.040 / 0.046 s |
| First dispatch to final acknowledgement | 19.883 s | 0.872 s |
| Final acknowledgement to targeted / sequence / broad rank one | 20.029 / 22.253 / 35.470 s | 50.782 / 50.666 / 53.595 s |
| First dispatch to broad rank one | 55.353 s | 54.467 s |
| Worker group sizes | 32, 448, 544 | 1,024 |
| Device reads / bytes | 15,263 / 224,370,688 | 14,906 / 226,791,424 |

The autonomous worker overlapped much more replay with foreground writes in
the scalar run. The pair establishes that the retained freshness delay recurs.
One run per setting with different group sizes cannot isolate a latency
benefit from the lookup change. In the batched run, presence checks accounted
for 7.09 s and HBC insertion for 38.85 s. Compare fixed worker group sizes
when attributing performance to lookup or insertion.

#### Scattered replacement insertions

In the retained 1,024-row transaction, 611 routed leaf groups included
184 coalesced groups containing 597 items. Each of the remaining 427 groups
contained one item and followed scalar insertion. The profile recorded
13.49 s finding leaves, including the initial batch route.

Add `ANTFLY_BENCH_HBC_SCATTERED_INSERTS=1` to the scaled, reopened HBC
insert-routing command above. It inserts 128 vectors into the same 8,192-row
tree. The fixture requires the batch to reach at least 64 leaves and reports
the number of scalar routes, insert time, and a digest covering placements
and eight ordered top-20 rankings. The baseline reached 94 leaves with 66
scalar routes. A prototype skipped opening the original destination for each
singleton before its scalar route. The placement and ranking digest matched
in all four control/candidate/candidate/control runs. Local insert times were
623/627/625/614 ms. This experiment used a reopened index with the OS page
cache available. The prototype was discarded.

#### Shared-recovery eight-caller opening

The scorer reports `db_open_before_wave` separately from scheduled request
latency. In control/adjacent/adjacent/control order, the same standalone binary
read the same frozen shard with the original arrival offsets, verified primary
eviction, public profiling mix, and a historical replacement sharing the
300-read-IOPS device limit. A startup with zero live groups was excluded
before the four timed starts.

| Observation | Control starts | Adjacent-read starts |
|---|---:|---:|
| Open before dispatch (s) | 88.27, 76.02 | 67.32, 52.18 |
| Slowest dispatched DB request (s) | 47.42, 33.70 | 29.90, 32.99 |
| Eight-request wave (s) | 47.72, 33.80 | 30.41, 33.28 |
| Cold wave device reads | 7,891, 7,963 | 7,192, 7,260 |
| Ordinal zero leaf lookup (s) | 12.71, 7.47 | 4.36, 6.05 |
| Ordinal zero rerank metadata (s) | 13.09, 9.29 | 10.89, 11.32 |

All 64 cold and warm responses matched the scoped oracle. Warm waves issued
zero device reads; maximum warm service across all starts was 46 ms.
Both candidate waves finished below both control waves with similar bytes
read (112.8–113.1 MB across arms) and peak process RSS (480–482 MiB).
Cold candidate p95 was 32.99 s. The second control missed the 40 s tail
threshold, and the candidate missed both absolute latency targets.
Replacement device counters bracket open and both query waves; they cannot
attribute the difference between controls to I/O during an individual query.

For a subsequent shared-device trial, bind-mount the recovery container's
cgroup `io.stat` read-only into the benchmark and set
`ANTFLY_BENCH_RECOVERY_IO_STAT` to its mount path. The Zig fixture samples
the selected `ANTFLY_BENCH_DENSE_IO_DEVICE` immediately before releasing
the callers and after joining them. The scorer reports this delta under
`concurrent_recovery_io` for cold and warm waves. The peer must have an
accounted device row before the wave. Missing peer measurements are null.

Scalar insertion still reroutes singleton groups against the current mutation
transaction. It now borrows cached routing nodes while copying child IDs or
scoring centroids, releasing the lease before descent. The focused test warms
an exact route, disallows further allocations, and requires the same leaf.
Restoring node cloning fails the test with `OutOfMemory`.

On the reopened 128-insert scattered fixture, all four runs performed 66
scalar routes and matched the original placement and ranking digest. Leaf
selection took 24.76/23.61/23.13/24.77 ms in control/borrow/borrow/control
order. Entire inserts took 625/640/632/634 ms. This demonstrates an
allocation-free cached route; it does not establish an end-to-end speedup.

#### Verifying the qualification symptoms in isolation

The metadata fixture verifies eviction with `mincore` before each cold start.
Set `ANTFLY_BENCH_METADATA_QUERY_ORDER=1` to sort candidate references once
per query within the lookup timer. Both modes issue at most 128 IDs per call
and check every returned value against the manifest. On the public fixture
above, four cold starts per shape ran in control/change/change/control order.
With eight broad callers, wave time was 1.73–1.80 s versus 1.30 s and physical
reads were 534–535 versus 384–395, with 21.95–22.00 MB read. One broad caller
issued 143 versus 96 reads. Sparse waves retained the same device footprint
(one read for one caller, eight for eight). All warm waves issued zero device
reads. A deliberately incorrect expected value failed both modes. These
measurements isolate directory access. Use the shared-recovery opening test
above for ranked query latency, and public requests for HTTP availability.

In the matched fixed-backlog diagnostic both insertion modes received the same
1,024 supplied vectors in one recovery group. Scalar/batched write p95 was
336/424 ms, but last acknowledgement to targeted visibility took 59.53/57.82 s
and broad rank one took 62.56/60.88 s. Both correctly failed the two-second
visibility gate. From first dispatch to broad rank one the times were
65.57/66.33 s. A write-only benchmark would miss this delay entirely.

#### Previously acknowledged row on the replacement shard

On the historical `c254a7ed42` replay, the continuing reader queried
`rows[0]` on the replacement table. Preflight verified the primary document.
It did not verify a dense hit for that ID before writes to rows 1–16,384.
At 235.521 s the reader had accumulated all 406 failures and zero successes.
At 237.610 s it had three successes. Both samples still reported applied
sequence 8485. The aggregate exception omits which response check failed.

Set `ANTFLY_BENCH_READ_REPLACEMENT_SEED=1` on the standalone replacement
benchmark to keep reading a previously indexed row on the same shard through
writes and catch-up. On a retained copy, supply the private historical row
as `ANTFLY_BENCH_REPLACEMENT_READER_ROW` (JSON fields `id`, `tenant`, `page`,
`vec`). The reader checks the scoped ID and projected contents before the
first batch and on every subsequent read. On synthetic one-seed main/backport
Debug runs with replay paused during writes, 39/31 reads completed within
dispatch, and the last acknowledged vector ranked first at 525/512 ms.

On the retained metadata-only shortlists, query-wide ordering gave eight-caller
cold waves of 2.40–2.51 s versus 2.41–2.51 s with the existing window order.
All four read 23,605,248 bytes. The single-caller broad cases issued 268 reads
in both arms. Eight-caller sparse waves issued three reads in both arms.
These results do not support changing production metadata ordering.

#### Negative metadata lookups during replacement

In the fixed 1,024-write backlog, 2,048 metadata checks and memo population
took 7.24/7.72 s in scalar/batched mode. The 1,024 reverse mapping checks
took 5.4/7.6 ms. The standalone posting fixture can isolate these misses:
set `ANTFLY_BENCH_POSTING_PRESENCE=resident_layer_filters` with four deltas
and one caller. Each immutable delta gets a membership filter built from all
its row hashes, including deletions. A probe that may hit any delta goes
through ordinary newest-first resolution. The fixture checks every stored
hash before eviction. Filters remain resident in this experiment.

On local Linux with a 300-IOPS limit, the base-filter control took 4.50–7.09 s
and issued 1,367 reads / 5,861,376 bytes. Adding the four delta filters took
0.98–1.31 s and issued 295 reads / 1,470,464 bytes across four cold samples.
The delta filters occupied 220,456 bytes total. These times exclude filter
construction and cover absent IDs only. A production decision also needs
positive lookup costs and generation-open measurements on the retained shard.

To compile just this test from `zig/` without the database or server:

```sh
zig test -OReleaseFast -target aarch64-linux-musl -lc --test-no-exec \
  --test-filter 'cold posting directory traversal benchmark' \
  --dep antfly_vectorindex --dep antfly_platform \
  -Mroot=pkg/antfly-embedded/src/storage/posting_directory_reads_bench.zig \
  --dep antfly_hash --dep antfly_vector --dep antfly_platform \
  -Mantfly_vectorindex=lib/vectorindex/src/mod.zig \
  --dep protobuf --dep antfly_tile -Mantfly_vector=lib/vector/src/mod.zig \
  -Mprotobuf=lib/protobuf/src/root.zig -Mantfly_tile=lib/tile/src/mod.zig \
  -Mantfly_hash=lib/hash/src/mod.zig -Mantfly_platform=lib/platform/src/root.zig \
  -femit-bin=/tmp/posting-reads -fstrip
```

Set `ANTFLY_BENCH_POSTING_MIXED_PRESENCE=1` for a control containing 512
base values, 512 replacements, 512 deletions and 512 misses at four layers.
It verifies each metadata value or absence at its original input position.
With the same local 300-IOPS limit the base-filter control took 4.49–4.51 s
and issued 1,356 reads / 8,810,496 bytes. The per-delta resolver used by
the retained benchmark took 2.09–2.10 s and issued 630 reads / 5,836,800
bytes across four cold samples. All warm samples used zero device reads.
The single-delta scalar and base-only controls also passed the value checks.

For the retained standalone DB comparison, set
`ANTFLY_BENCH_DELTA_METADATA_FILTER=1`. During its existing authenticated
delta-index scan the test executable records metadata updates and deletions
in generation-owned filters, subject to a 1 MiB total budget per root.
It publishes the filters only after a complete scan. A missing filter falls
back to the ordinary lookup. The lookup resolves mutable writes first and
processes immutable generations newest first. Check the
`passage_delta_metadata_filter` receipt to establish the filter was active,
and include DB-open time when comparing total latency.

On the stopped pre-write image, two isolated starts of historical binary
`c254a7ed42` reproduced the old checker's failure before inserting any new
rows. After a successful primary lookup, the scoped dense query returned
HTTP and inner status 200 with zero hits 111 and 110 times. Its first
verified hit arrived at 71.34 and 71.21 s, respectively. Both runs sampled
applied/target 8485/8560 through their first three verified hits. The second
start also checked the same API key against the primary document and a
structured ID-and-tenant query without embeddings. Both returned the expected
page while dense lookup returned zero hits even with only the ID predicate.
This reproduces delayed dense visibility for the acknowledged seed; the old
aggregate receipt cannot identify the response to each of its 406 failures.

The standalone test `passage replacement distinguishes a prior primary
acknowledgement from a searchable seed` uses three two-dimensional rows.
It pauses dense replay, acknowledges the pending row, waits for the text
index, checks the acknowledged primary directly, and requires a zero-hit
scoped dense lookup. A previously searchable row remains visible and a
foreign-tenant row with the same coordinates remains excluded. Resuming the
worker makes the pending row searchable in the same process. Both branches
passed. Ten backport repetitions took 1.40–1.68 s each including process
startup. This reproduces the visibility distinction independently of storage
latency and HTTP routing.

The strict `--qualification-opening` scorer checks the cause-specific
signature on ordinal zero in **each historical control**. The public trace
recorded 61.97 s in the DB, including 19.91 s locating metadata and 8.52 s
reading vector artifacts. The diagnostic thresholds are 40 s DB time,
10 s metadata and 4 s artifact time on that same caller, with physical reads
during the wave. These rounded lower bounds allow variation. Each receipt
reports all three times. A different slow caller, a stalled client or a long
admission wait alone cannot establish reproduction of this rerank symptom.
The candidate retains the separate absolute latency and correctness gates.

A third historical public start checked a separately selected searchable row
on the same replacement index with the same tenant key. All 110 probes for
that row matched its projection while the acknowledged marker had 107 empty
dense responses before its first verified hit at 68.45 s.

Two more starts on the same pre-write snapshot compared the default dense
replay item limit with 256 items per window. Both started at 8485/8560.
Times are from the probe origin to the end of the first verified marker
request and the first sample at target, respectively.

| Historical replay window | First marker hit | First sample at 8560 | Verified previously searchable row |
| --- | ---: | ---: | ---: |
| Default (25,000 items) | 33.25 s | 38.00 s | 61/61 |
| 256 items | 109.19 s | 109.19 s | 167/167 |

The default logged one 9,600-vector shared mutation. With the 256-item cap
the applied sequence advanced through intermediate values while the marker
remained absent. Smaller publications made progress observable but delayed
this marker and completion in this pair. These are one historical start
per arm without new writes. They give no basis for reducing the default.

A synthetic cold-reopen negative control used the fixed-backlog Linux binary
(SHA-256 `64df4df792d43c67dfad47125a35fad16494584793bcd2b365ac915aa5f43d59`)
on the matched VM, with 8,192 existing vectors and 32 batches of 32 new
vectors. With repair enabled and replay paused during writes, eviction covered
11,564 pages. Reopen took 51 ms. Between worker release and the final probes,
the container issued 29 physical reads for 823,296 bytes. The retained batch
control evicted 1,410,991 pages, reopened in 34.96 s and issued 15,914 reads
for 239,886,336 bytes in the corresponding interval. Both clocks include probe
I/O. With `ANTFLY_BENCH_MIN_REPLAY_DEVICE_READS=15000`, the synthetic run
correctly failed `ReplayDeviceReadSignatureMissing` despite reaching broad
rank one at 193 ms. Use the data disk's cgroup device number (253:16 on this
VM). Its mounted partition (253:17) produced no usable counter.

For the three eligible peer-I/O trials, the serving and recovery cgroups
together issued 12,322, 8,880 and 10,683 reads during their 41.148, 29.603
and 35.607 s cold waves. That is 299.45–300.03 reads/s at the configured
300-IOPS cap. Between the two primed repetitions, serving added 181 reads
and recovery added 1,622. Their combined increase of 1,803 operations at
300/s accounts for the six-second difference in wave duration. Even the
smaller primed wave charged 6,339 reads to serving alone. At the measured
steady rate, those reads take about 21.1 s with the entire device budget;
five seconds allows about 1,500 operations across both cgroups. This
quantifies the fixed-rate fixture. It does not establish a device limit for
uncapped deployment or the critical path of an individual request.

### Opening-wave device attribution with recovery paused

On the retained 4-vCPU, 8-GiB VM, prime the 23.8 MB vector directory, pause
the recovery peer and run the eight frozen arrivals under the shared 300
read-IOPS limit. In one 21.409 s cold wave, the serving cgroup recorded 6,439
reads and 89,391,104 bytes. Recovery recorded zero reads. All eight ordered
top-100 ID and page projections matched their scoped oracle. The immediate
warm wave required zero serving reads.

Record disk-wide Linux `block_rq_issue` read events, including kernel worker
threads. Match their sectors to immutable-file extents using the partition
start offset. For binaries emitting `passage_io_interval`, use the monotonic
counter boundaries to reconcile accounting and the release/last-response
boundaries to isolate query execution. This historical binary used a window
reconstructed from the cold-wave duration and timestamped output.

| Storage file class | Issued read requests | Bytes |
|---|---:|---:|
| Immutable source-vector blocks | 3,841 | 26,357,760 |
| Dense posting segments | 935 | 33,665,024 |
| Primary store | 929 | 26,959,872 |
| Text index | 587 | 2,404,352 |
| Total | 6,292 | 89,387,008 |

Issued requests and cgroup reads differ by 147 operations and one 4 KiB
page in aggregate bytes. The file classification measures device traffic.
Primary-store reads can serve multiple query stages. The task-scoped trace
captured only 1,448 issued requests in a separate wave and substantially
underrepresented source-vector reads.

Source-vector blocks accounted for 61% of issued operations. The earlier
address-sharing control above shows how much duplicate payload access can
cost on these candidates. A full DB comparison must retain each key's artifact
identity and test the same ordered results, including sparse and warm controls.
Even eliminating all source-vector I/O in the traced wave leaves 2,451 issued
reads across the other files, above a five-second budget at 300 read IOPS.

Within each source block, verify the entry-directory CRC and translate the
issued sector range back to logical file offsets. All 3,841 source-block reads
fell entirely within float32 vector bytes. None crossed a key or directory
region. Source-vector metadata misses cannot explain this portion of the wave.

| Recovery during opening | Cold wave (s) | Serving reads | Recovery reads | First observed catch-up from dispatch (s) |
|---|---:|---:|---:|---:|
| Paused | 21.42 | 6,433 | 0 | 191.24 |
| Active | 34.18 | 6,406 | 3,844 | 184.94 |
| Active | 38.70 | 6,393 | 5,217 | 181.95 |
| Paused | 21.80 | 6,528 | 0 | 218.10 |

These four eligible starts each verified eight cold and eight warm scoped
rankings. Pausing covered DB open and both waves. After the warm repeat,
recovery resumed on the same capped device. Each run reached 8560/8560 from
8485/8560. Catch-up times include opening and status sampling. The separate
traced run above is outside this counterbalanced series. In a separate startup
attempt the acknowledged document returned ten HTTP 503 responses before
timing. The historical log provided no underlying error code for those probes.

For cold DB optimization trials, score repeated independent starts with
`passage_cold_wave.py --require-fewer-reads` and the frozen plan, input receipt
and scoped oracle. The highest candidate serving read count must fall below
the lowest successful control count. The qualification-opening mode also
enforces this comparison alongside its correctness and latency checks.

#### Bounded freshness and recovery I/O controls

The retained replacement trial used 32 batches of 32 supplied 768-dimensional
vectors. It held the worker until the final write acknowledgement, then released
it and independently polled the applied sequence, targeted visibility, and
broad rank one. Both runs used binary SHA-256
`610634410c9c634b1654f6a37063aae8180887d5ecaf00165f7fc4f08cb081a7`
and plan SHA-256
`fc8bea839cef84e266d70d77969b063f789afaa57369918656e82471b1462190`.
The filter arm enabled the experimental delta-metadata membership filter and
DB-open profiling. Each arm ran once.

| Observation | Control | Filter |
|---|---:|---:|
| Write p95 over 32 batches (ms) | 293 | 184 |
| Applied sequence reached target after last ack (s) | 54.206 | 62.467 |
| First targeted match after last ack (s) | 54.339 | 62.590 |
| First broad rank one after last ack (s) | 57.265 | 65.393 |
| Device reads during replay and concurrent probes | 14,393 | 14,392 |
| Bytes read during that window | 210,046,976 | 210,046,976 |

Both runs advanced from 9078 at acknowledgement to 9110 in the same process.
Each recorded 31 known-positive reads during dispatch and verified 100
projected hits. Both missed the two-second targeted and ten-second convergence
and broad-search targets. The control's longest targeted request took 90 ms.
Its last miss completed 54.329 s after acknowledgement. Loading vectors for
leaf splits took 10.61 s and 10.18 s respectively across the insertion batch.
Stage timings can nest.

Two additional eight-query starts capped the competing recovery process at
60 read IOPS during DB open and the cold and warm waves. Both retained the
shared 300-read-IOPS parent cap after recovery's child cap was released.

| Cold wave (s) | Serving reads | Recovery reads | Catch-up from dispatch (s) |
|---:|---:|---:|---:|
| 25.61 | 6,432 | 1,263 | 172.18 |
| 26.51 | 6,738 | 1,218 | 176.70 |

Across the paused, unrestricted and 60-IOPS starts all 96 cold and warm
answers matched the scoped oracle. These durations cover the tested cap
schedule. Sustained throttling through convergence requires another trial.

The DB wave scorer records `alias_preparation` on the cold wave for trials
using `ANTFLY_BENCH_PASSAGE_PAYLOAD_ALIAS`. Both arms build the same mapping
before cache eviction. Compare their query I/O using `physical_reads` and
report the absolute preparation time, I/O, and process peak RSS separately.
Earlier receipts without preparation counters report those values as null.
The control must have zero redirects. A shared cold wave must redirect at
least one exact read.

For a standalone Linux preparation comparison, set
`ANTFLY_BENCH_DENSE_IO_DEVICE` to the mapped file's backing device in the
benchmark cgroup and run the following from `zig/`.

```sh
zig test -lc -O ReleaseFast pkg/antfly-embedded/src/storage/benchmark_payload_aliases.zig --test-filter 'cold payload alias preparation'
```

The fixture checks zero resident pages before each scan and checks the
representative row for every 768-dimensional payload. On local ARM64 Linux,
the two point-advice controls took 306 and 304 ms with 12,288 physical reads
each. Normal read-ahead took 14 and 12 ms with 25 and 19 reads. All four read
48 MiB and identified the same 8,192 duplicates. This isolates the generation
scan on one synthetic file. The frozen DB trial includes opening multiple
files, validating vectors and executing queries. Its original binary used
point advice during preparation in both arms.

#### Shared exact payloads through the retained DB search path

The matched 4-vCPU, 8-GiB VM ran the same ReleaseFast benchmark at
`2a91ba349a` in control/shared/shared/control order. Each eligible start
paused recovery and retained the 300-read-IOPS parent cap. The independent
source oracle checked the ordered tenant-scoped top 100 and their projections
for all 64 cold and warm responses. Every warm wave issued zero device reads.
The controls built the same alias table and redirected zero reads.

| Arm | Cold reads | Cold wave (s) | Slowest request (s) | Preparation (s) | Preparation reads | Process peak through preparation (KiB) |
|---|---:|---:|---:|---:|---:|---:|
| Control | 6,618 | 22.01 | 21.91 | 563.65 | 169,060 | 930,996 |
| Shared | 5,048 | 16.80 | 16.71 | 565.67 | 169,698 | 896,684 |
| Shared | 5,051 | 16.90 | 16.59 | 550.76 | 165,190 | 931,060 |
| Control | 6,688 | 22.30 | 22.12 | 550.81 | 165,190 | 930,936 |

All starts found 170,009 duplicate rows across 512 files. Both shared runs
used fewer physical reads and finished sooner than both controls. The
five-second cold-wave target remains unmet. The fixture computed the alias
table before evicting pages and dispatching queries. This measures the cost
of constructing an in-memory alias table on an existing frozen generation.
It does not measure a persisted generation format or eliminate bytes on disk.

### Physical reads after exact-payload sharing

On the matched 4-vCPU, 8-GiB VM, one additional traced eight-query shared wave on `2a91ba349a` took 17.11 s from dispatch to the last response. Recovery stayed paused during serving. The serving cgroup charged 5,120 reads and 78,548,992 bytes. The device issued 4,949 reads for the same byte total in the execution interval. These counters observe different layers. The immediate warm wave charged zero reads. The companion reached applied = target = 8560 at the sample 167.10 s after the wave.

| Physical location | Device reads | Bytes |
|---|---:|---:|
| Entirely inside exact float32 vector payloads | 2,367 | 15,724,544 |
| Dense posting segments | 1,020 | 33,665,024 |
| Primary store | 974 | 26,750,976 |
| Text index | 588 | 2,408,448 |

The exact-vector requests covered 2,165 disjoint sector runs without rereading any sectors. Packing identical payloads once at immutable generation creation is the next placement experiment. Compare against the shared-address reader, using the entire generation to choose byte-verified representatives and their order before opening the frozen queries. Preserve independent artifact identity, member versions, tenant visibility, and ordered score digests. Measure generation write/open time, memory, total disk footprint and sparse and broad waves at widths one and eight. Even removing all 2,367 vector requests would leave 2,582 device requests, about 8.6 s at a sustained 300 IOPS.

Of the primary-store accesses, issue-time stacks identified 634 projection reads, 77 constraint vector-ID reads and 58 result-ordinal reads. Overall 3,109 of 4,949 device issues lacked a classifiable stack. The physical extent map accounts for all 4,949. The 3.30 s profiled ordinal lookup therefore does not establish that ordinal mapping dominates physical I/O. For the 989 reads wholly inside quantized posting leaves, grouping adjacent same-file extents in offline 10 ms windows with a 128 KiB limit produced 731 reads at the same byte count. This is a placement and scheduling opportunity, not a measured latency reduction.

The retained input-order packed fixture contains 115,540 unique 768-float payloads for 290,936 members. Across the eight opening broad queries, byte-verifying all 5,316 candidate visits against the original coordinates gave 3,853 distinct 4 KiB file pages for the packed layout and 5,153 for shared addresses in scattered files. One broad caller touched 671 and 918 pages respectively. Eight sparse callers touched 11 and 14 pages. These are distinct virtual file pages. The scheduled standalone ABBA measures actual device reads, latency, warm repeats and ordered scores.

#### Coalescing cold posting reads across current queries

Use `ANTFLY_BENCH_POSTING_VERIFICATION=shared_adjacent` with the standalone posting fixture and its captured opening plan. Compare with `adjacent` on the same binary. The candidate pools the selected base slots of arriving broad callers on one pinned reader. A caller claims a contiguous span under the planner lock and issues the bounded mapping hint after releasing it. Leaf consumption remains in the query's original order. Sparse single-slot readers bypass the scheduler. Report eight-caller broad and sparse cold/warm device operations, bytes, slowest caller and completion time, plus a one-caller broad control. The 989-to-761 operation estimate is an offline 1 ms grouping model.

The ordered-score companion uses `--measure-posting-plane` with modes `exact_adjacent` and `exact_shared_adjacent`. With the synthetic directory, eight callers, packed payloads and random kernel advice, the two modes matched exhaustive scoring on all 64 broad/sparse cold/warm query observations per branch. Substituting an incorrect member ID made the candidate fail with `MemberMismatch`. This checks ranking on the synthetic fixture. Physical reads on the captured traversals and end-to-end scoped rankings on the matched database have separate gates.

On a separate local Linux VM capped at 300 read IOPS, eight simultaneous synthetic broad callers consumed 41,099,264 bytes in each cold wave. Across the ABBA, per-query hints took 5.201–5.298 s and 1,561–1,571 device reads. Cross-query hints took 2.086–2.1065 s and 615–635 reads. All eight sparse cold waves issued 26 reads for 229,376 bytes. Broad warm waves issued zero reads and the slowest caller stayed below 0.7 ms in both arms. These waves use seeded synthetic leaf permutations and simultaneous release. The matched captured-slot comparison runs separately.

The frozen input-order writer on Wolfspider's macOS host took 18.18 s from reading membership and decoding the inputs through exact byte comparison and fsync of the packed file, member directory and enclosing directory. Its 290,936 logical members reference 115,540 distinct payloads. Payloads used 354,938,880 bytes and the fixed-width member/offset directory used 4,654,976 bytes. Peak process RSS was 275,431,424 bytes. Independent readback verified every member and equality of the entire packed file with the input-order control. These sizes cover the experimental payload plane and member offsets. Production generation publication and other index components have separate costs.

Each of the eight opening queries had distinct float32 payloads within its own candidate list. Across queries, the 5,020 distinct members referenced 2,987 distinct payloads. Redirecting identical bytes changed the first caller's payload footprint from 921 to 918 distinct 4 KiB file pages, while the eight-caller union fell from 8,468 to 5,153 pages. On these frozen lists, sharing therefore exploits overlap between queries. The one-caller comparison separately measures physical locality and service time.

All 588 text-segment device reads in the shared execution window were 4 KiB. Matching their sector ranges to the checksummed section directories of four immutable AFSM segments located 281 wholly within system document ordinals, 184 within the retention-years typed values, 115 within the tenant inverted index and eight across section boundaries. These regions support the scoped structured query. Issue-time user stacks were unavailable for these 588 operations, so the requesting function and the share spent on validation versus retrieval remain unresolved.

#### Public packed-generation control

Generate the fixture on the timed Linux filesystem with `python3 scripts/bench/passage_rerank_fixture.py FIXTURE --wave opening --opening-payload-sharing --packed-copy --packed-generation-payloads 115540`. This retains the 5,020 logical members and 2,987 distinct exact payloads of the synthetic opening shortlists. It scatters those payloads at seeded positions among 115,540 materialized vector slots. The other slots contain synthetic finite float32 vectors. Placement uses generation members before inspecting query order. The production input-order layout is a separate experiment on the private matched VM.

Run the standalone `retained_payload.zig` binary at 300 read IOPS. For each of `broad` and `sparse`, use widths eight and one and arm order shared, packed, packed, shared. Pass `FIXTURE/shared-SHAPE.json native` or `FIXTURE/packed-SHAPE.json posting`, followed by `--opening-arrivals` for width eight or `0` for width one. Write stdout and stderr to `RECEIPTS/SHAPE-WIDTH-TRIAL-ARM.log` using zero-based trial numbers. Score all waves with `python3 scripts/bench/passage_packed_comparison.py RECEIPTS FIXTURE FIXTURE/packed.f32 --device MAJOR:MINOR`. The scorer verifies 144 cold/warm query observations against the original per-member file.

On local Linux at 300 read IOPS, both broad eight-caller shared-address controls issued 2,987 physical reads for 21,426,176 bytes and finished in 9.908–9.909 s. Packed trials issued 2,964 and 2,965 reads for 18,182,144 bytes and finished in 9.804 and 9.811 s. The slowest shared callers took 7.470 and 7.477 s; the packed callers took 7.474 and 7.374 s. The packed layout passed the read-count and wave-time gates but missed the strict slowest-caller gate. Both sparse eight-caller arms issued eight reads. The single broad caller issued 521 shared or 520 packed reads. All 144 ordered observations matched the independent oracle and all warm waves issued zero reads. This uniformly scattered synthetic layout reduced bytes by 15% but read operations by less than 1%. The retained layout preserves actual input order and requires its own measurement.

### Check RaBitQ precision before timing a new generation

Build a fresh HBC tree for each precision. Reopening an existing tree retains
its persisted bit width. Keep inputs private and use the same frozen source
membership, original float32 payloads and scheduled query vectors for both.

```sh
umask 077
mkdir "$fixture"
cp "$packed" "$fixture/unique.f32"
python3 scripts/bench/passage_rabitq.py "$manifest" "$questions" "$members" \
  "$member_docs" "$documents" "$fixture/unique.f32" "$fixture/fixture.json"
(cd zig && zig build install-passage-rabitq-bench -Doptimize=ReleaseFast)
ANTFLY_BENCH_RABITQ_INPUT="$fixture" zig/zig-out/bin/passage-rabitq-bench
```

Use the array of eight frozen requests, source questions, posting member
offset JSON, member-to-document TSV and source JSONL directory in that order.
The generator checks every source vector and reconstructs each tenant filter.
It computes an exhaustive float64 cosine top 100 over the eligible float32
vectors, breaking ties by member ID.

This diagnostic bulk-builds two temporary HBC trees in sorted member order
with the balanced DB search policy, exact result scores, boundary reranking
and near-cutoff refinement. Four bits also enables rotation as in the DB.
Compare build time, scored, refined and exact counts, exhaustive overlap and
position matches. Require 800 distinct-within-query, in-scope hits per arm
and equal or better aggregate recall against exhaustive search. Between
precision settings, order is diagnostic. Within a fixed setting, storage
and cache changes must preserve order. The default sequential run requires
a lower sum of query times. It does not measure cold storage.

Set `ANTFLY_BENCH_RABITQ_COLD=1` and `ANTFLY_BENCH_DENSE_IO_DEVICE=major:minor`
on Linux with the original arrival offsets in the manifest. Limit the trial
cgroup to 300 read IOPS. The test rebuilds in 1/4/4/1 order. For each tree
it clears HBC caches and verifies zero resident pages of the external
float32 file before dispatch. The posting generation remains open after
preparation. Eight threads use the original arrival schedule, followed by
a warm repeat with identical ordered hits. Each four-bit arm must beat
both controls on device reads, slowest request and wave time. These are
external-payload cold searches. Filtering uses precomputed scoped IDs and
the benchmark omits DB projection, HTTP and concurrent recovery.

### Diagnose the frozen DB wave

The standalone filtered passage test accepts these independent controls.

* `ANTFLY_BENCH_PASSAGE_THREAD_IO=1` records Linux input sectors converted to
  bytes and major faults on the request thread. Search includes routing and
  posting reads, excluding nested reranking. Identity covers result ordinal
  resolution. Projection covers the two batch hydration paths. Remaining
  work, including filter preparation, is grouped under other. Worker I/O and
  kernel readahead can be charged elsewhere. Use the isolated device counter
  for physical operation counts. These byte counters cannot count commands.
* `ANTFLY_BENCH_PASSAGE_COVER_KEYS` names a private JSON array of all document
  keys on a frozen read-only shard. The fixture uses the DB projector to
  materialize page-only responses once, retaining the same open owner until
  both waves finish. Missing keys fail the experiment. Report preparation
  time, memory, reads and bytes separately. Building the cover warms primary
  files, so compare only to an equivalently prepared control. This experimental
  in-memory view has no persistence or live invalidation mechanism.
* `ANTFLY_EXPERIMENT_INTERACTIVE_REPLAY=1` limits unforced dense replay to a
  single window of at most 1 MiB of source data per turn when the resource
  manager has active queries. An indivisible record may exceed this budget.
  This is a work quantum, not an IOPS limit. Forced drains retain their
  existing policy. Compare catch-up time alongside serving latency.

The forward ordinal hint is request-local. A mapped primary-only filter may
retain at most 65,536 ordinals. For pages up to 1,024 hits, reverse misses
can be joined against the forward cache under its mutation epoch. A missing
mapping or changed epoch falls back to the snapshot lookup. Live-document
checks still run against the requested identity generation.

#### Retained-shard precision diagnostic

On the 4-vCPU, 8-GiB VM, the eight frozen 768-dimensional requests selected
25,344–34,722 of 290,936 members each. Both arms used fresh external HBC
trees and the same verified in-memory source. Preparation includes an
explicit quantized rebuild and posting publication. One trial per setting
gave the following totals.

| Bits | Preparation | Exact reranks | Exhaustive top-100 overlap | Same position as exhaustive |
|---|---:|---:|---:|---:|
| 1 | 77.6 s | 6,170 | 759/800 | 83/800 |
| 4 | 138.9 s | 1,157 | 778/800 | 398/800 |

The four-bit path refined 51,044 estimates. Only 130 of 800 positions
matched the one-bit order. The original equality check reported `OrderedRankingChanged`. That check now applies only within a precision setting.
These results describe different ANN operating points. They cannot
establish a ranking-preserving improvement, a cold-device speedup or the
cost of a normal production rebuild. The membership overlap measures
agreement with exhaustive cosine neighbors, not OfficeQA answer relevance.

#### Scheduled cold-vector results

Two rebuilds per setting ran in 1/4/4/1 order on the same 4-vCPU, 8-GiB
Linux VM with a 300 read IOPS limit. The last of eight requests arrived
at 4.011 s. The benchmark cleared HBC caches and verified the external
payload was cold before each wave. All four warm repeats returned the
same ordered IDs as their respective cold wave and issued zero device
reads. All 64 queries returned 100 distinct, eligible members each.

| Metric per eight-query wave | 1 bit | 4 bits |
|---|---:|---:|
| Exhaustive cosine recall@100 | 94.88% | 97.25% |
| Exact reranks | 6,170 | 1,157 |
| Cold wave | 27.65–27.78 s | 13.47–13.52 s |
| Slowest cold search | 25.44–25.53 s | 13.15–13.21 s |
| Device reads | 8,337–8,358 | 4,056–4,068 |
| Device input | 63.93–64.34 MB | 127.75 MB |
| Slowest warm search | 44.4–44.6 ms | 38.9–39.8 ms |
| Tree preparation | 80.3–81.7 s | 162.5–165.6 s |

Both four-bit runs passed the relative comparison. Device input nearly
doubled and neither met the five-second goal. These fresh trees and the
packed payload file differ from the retained DB generation. Compare arms
within this experiment only. The trial used precomputed filter membership
and did not time document projection, concurrent recovery or HTTP.

#### Retained DB ordinal reuse

With recovery paused during serving, the paired DB benchmark kept the
one-bit tree, shared payload lookup, tenant filters and page projection.
All 64 cold and warm results matched the ordered source oracle. In the
single profiled request per cold wave, ordinal lookup took 3.20–3.60 s in
the controls and 6.14–7.14 ms with reuse. Device reads fell from 4,957–4,984
to 4,866–4,883. Wave time fell from 16.61–16.63 s to 16.20–16.31 s.
Overlapping I/O means a reduction in one stage's elapsed time need not
translate to an equal reduction for the whole wave.

#### Compare fresh precision settings through the DB

Use the same private inputs as the isolated precision benchmark above.
Add `--db-inputs "$scoped"` to the generator command and place an identical
copy of `unique.f32` in the new private directory. Keep the source shard
read-only. Run the filtered passage test with the same frozen manifest and
device counters on each invocation. Set `ANTFLY_BENCH_DB_REBUILD="$scoped"`
and `ANTFLY_BENCH_DB_BITS` to 1, 4, 4 and 1 in that order. Use a fresh
process and scratch directory each time and pause the recovery companion.
The harness refuses a writer and requires the DB's external vector loader.

Preparation builds an HBC tree with the real document keys and the original
external float32 vectors, closes the tree, and checks file eviction before
reopening it. The test briefly substitutes the reopened tree in the private
read-only owner before starting query threads. The normal DB path evaluates
the filters, loads exact vectors from the retained shard and projects pages.
The scratch tree uses its own cache. Report build time, scratch file bytes,
DB open including the original tree and scratch reopen, and process peak RSS
including preparation separately from cold and warm wave times. This design
measures search configuration. It does not measure online index publication.

Each returned page must hash with the requesting tenant to the returned
document key. The key must map to a distinct eligible member of the frozen
source. Compare the 100 hits with the scoped exhaustive oracle. Require the
same ordered ID and page digest on cold and warm waves and across repeats
of a given setting. Preserve the original fixed-digest check for storage
changes. A precision change may alter the shortlist and order. Require
nondecreasing mean recall and report all eight per-query differences.
For example, score four ordered receipt paths from the repository root with

```sh
PYTHONPATH=scripts/bench python3 - "$manifest" "$inputs_receipt" "$a1" "$b1" "$b2" "$a2" <<'PY'
import json, sys
from pathlib import Path
from passage_cold_wave import load_db_plan
from passage_rabitq import compare_db
manifest, receipt, *logs = map(Path, sys.argv[1:])
print(json.dumps(compare_db(logs, load_db_plan(manifest, receipt)), indent=2))
PY
```

Record the read count, bytes and slowest caller for each wave. Both 4-bit
runs must beat both 1-bit runs on reads, slowest caller and completion time
to claim a repeatable latency improvement. Report the five-second target
separately. Only one query in the public profile mix provides a candidate
count. Do not extrapolate that count to the wave.

#### Native serving controls for a frozen rebuilt index

Set `ANTFLY_BENCH_DB_NATIVE=1` with the precision inputs above on the
read-only Linux fixture. This publishes **only the scratch generation** at
the retained posting generation's covered source sequence. Reopen and
activate it against that same sequence before binding it to the private
owner. The ordinary DB gate, including document eligibility, page identity
and scoped cosine recall, still applies. Keep the ordered ID and projection
digest fixed across all storage arms of the same precision.

* Compare `ANTFLY_BENCH_PASSAGE_PAYLOAD_ALIAS=control` and `shared` with
  identical alias preparation, native activation and directory priming.
  The shared trial must redirect actual payloads. Keep the corresponding
  native 4-bit control as the baseline for measuring sharing.
* Set `ANTFLY_BENCH_DB_PIN_BYTES=67108864` on one native generation to
  charge page-rounded memory for the mapped centroid directory and posting
  index first. Previously verified quantized entries compete for the remaining
  space on reuse. The generation releases its locks at teardown. Set the
  Linux memlock limit high enough for the requested budget. A failed lock
  invalidates the sample. Report the open time, pin charges at open and
  after both waves, physical bytes and process peak RSS. The budget applies
  to locked mappings of the fixture. Heap allocations, other indexes and
  unpinned file cache contribute to overall memory use separately.
* Compare `ANTFLY_BENCH_DB_FILTER_COVER=control` and `use` on the same
  immutable owner. Both prepare the distinct predicates through the DB's
  native resolver. Only the latter reuses the selection and ordinal hints.
  Pass a private JSON array of all document keys in key order through
  `ANTFLY_BENCH_PASSAGE_COVER_KEYS` in both arms. Set
  `ANTFLY_BENCH_DB_COVER_CONTROL=1` on the control only. Both arms pay
  for normal page projection in batches of 256 before dispatch. Report
  that time and I/O separately. This evaluates a fixed set of predicates
  and a page-only projection in memory. Mutable data and policy changes
  require lifecycle support before such a cover can serve live requests.
* `ANTFLY_EXPERIMENT_INTERACTIVE_REPLAY=1` on a server with a shared
  resource manager gives each background dense worker one bounded window
  under foreground demand. After advancing, the worker yields its scheduler
  slot for up to four times the work duration, capped at 50 ms. Explicit
  drains bypass pacing and fresh notifications can accelerate dispatch.
  Measure foreground reads, recovery reads and time to convergence together.
  The delay is a per-worker scheduling experiment. It provides no fixed
  device IOPS reservation. Separate processes require device-level controls.

#### Matched DB precision results on December 11

The v0.3.x DB benchmark at `9ecf46b0bd` (SHA-256
`26afc908f85e5afebf4d09ac3a139afc074e99906c818198ee1394f1a59fc317`)
ran the same eight scheduled queries through the filter, DB external vector
loaders and page projection, twice cold and twice warm per precision. The
companion was paused throughout each wave on the 4-vCPU, 8-GiB VM at
300 read IOPS. Each query returned 100 distinct eligible documents with correct pages. Within a precision the ordered digests matched across
cold, warm and both builds. The retained source had 290,936 members.

| Rebuild | Top-100 overlap | Cold reads | Cold MB | Wave s | Slowest s | Warm max ms | Build s | Scratch MB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 bit A | 759/800 | 12,413 | 138.64 | 41.33 | 39.55 | 90.9 | 170.1 | 516.84 |
| 4 bits A | 778/800 | 4,881 | 124.08 | 16.30 | 16.10 | 76.6 | 184.9 | 738.57 |
| 4 bits B | 778/800 | 4,863 | 123.48 | 16.21 | 16.02 | 79.8 | 178.6 | 738.57 |
| 1 bit B | 759/800 | 12,416 | 138.65 | 41.42 | 39.17 | 89.1 | 169.6 | 516.84 |

Every warm wave issued zero device reads. Peak process RSS including
preparation was about 2.56 GiB for 1 bit and 2.47 GiB for 4 bits. Owner
open plus scratch reopen took 30.41–30.62 s outside the wave. The first
profiled request reported 554 and 145 rerank candidates respectively.
Across precisions the changes in correct hits by query were +4, +4, +6,
−2, +5, +6, −2 and −2. Both 4-bit runs cleared the relative gates. Both
missed five seconds. These measurements cover the reopened scratch layout
with payload redirection disabled. An earlier setup with sharing enabled
failed its zero-redirect guard. Keep that setup failure outside the timed
comparison. The scratch trees differ from the retained native layout.

#### Locate the remaining 4-bit reads

Use a separate repeat for tracing. On Linux collect device-wide
`block:block_bio_queue` and `block:block_rq_issue` reads on the same capped
device with the monotonic clock. Retain the private file extent inventory
for the scratch tree before teardown. Match sectors to FIEMAP extents
including the partition start offset and count only requests wholly
contained in the corresponding file range. Separate source payloads from
metadata with the verified source block directory. Keep a bucket for
unmapped and cross-extent requests. Use the cold counter interval and
check the shorter query execution interval independently.

The trace repeat used the same 4-bit benchmark binary as the 4,881-read
sample. It took 16.14 s and recorded 4,857 cgroup reads. A second repeat
used native activation at retained sequence 2273 with sharing enabled and
took 13.11 s. Neither trace had a concurrent recovery worker. Each returned
the same ordered projected pages as the original 4-bit DB run.

| File class | Rebuilt queued | Rebuilt issued | Rebuilt MB | Native shared queued | Native shared issued | Native shared MB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Scratch HBC tables or native posting segments | 1,765 | 1,754 | 88.13 | 1,955 | 1,773 | 118.34 |
| Exact float32 payload only | 1,445 | 1,445 | 5.92 | 582 | 564 | 3.67 |
| Primary store | 1,059 | 1,056 | 27.66 | 819 | 815 | 22.69 |
| Text index | 588 | 588 | 2.41 | 588 | 588 | 2.41 |
| Unmapped or crossing extents | 0 | 0 | 0 | 6 | 4 | 0.34 |
| Total | 4,857 | 4,843 | 124.13 | 3,950 | 3,744 | 147.46 |

Queued counts and both layers' byte totals matched the cgroup in both
traces. Six native queued reads (344,064 bytes) remain unclassified.
`python3 scripts/bench/passage_io_trace.py wave.log wave.counter.json`
checks the interval, extent errors and totals. It exits nonzero when
attribution is incomplete. Primary store counts combine all uses of that
store. The table changes two factors together, activation and sharing.

Separate native controls isolate payload sharing. The DB-only Linux
executable had SHA-256
`68f0df67facdd7967b3edb7e617196f056e0050652ae4747cf7f26f3b01382be`.
Both controls prepared the alias directory. With redirection off they took
14.11 and 14.21 s for 4,235 and 4,257 reads. The two enabled waves redirected
660 payloads each and took 13.11 and 13.31 s for 3,950 and 4,004 reads.
The first enabled run included device tracing. The other did not.
The 64 MiB residency trial charged 5,447,680 bytes at open and 67,047,424
bytes after the cold wave. It took 13.41 s and 4,016 reads. Owner open
including scratch reopen took 30.09 s and process peak RSS reached
3,822,808 KiB. The residency trial did not improve first-wave latency.
All five native trials preserved the 4-bit order and scoped recall.

#### Covering control and treatment

The corrected covering fixture (Linux SHA-256
`4dab8fc45fb6bae01d098bfc297c5a7ce16d20b6ec371422ae889a02a2b5d9c5`)
bound the original predicate before algebraic lowering and retained the
resolved include and exclude sets under the frozen identity generation.
The previous fixture stopped at preparation when lowering consumed the
predicate. It supplied no measurement.

Both arms built the same six filter selections and 290,936 projected rows.
The ordinal and ID arrays accounted for 2,068,944 bytes and serialized
pages for 21,230,289 bytes, excluding maps, allocator overhead and resolved
sets. The control prepared these structures but served from the normal DB
path. The treatment served all 800 projected pages from the cover in each
wave. All ordered and scoped checks passed.

| Arm | Preparation s | Prep reads | First wave s | Reads | Wave MB | Slowest s | Peak RSS KiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Control | 4.62 | 1,007 | 7.90 | 2,391 | 122.01 | 7.70 | 3,822,852 |
| Cover | 4.44 | 1,050 | 7.78 | 2,337 | 123.33 | 7.77 | 5,486,604 |

Each row represents one run. Peak RSS includes the full rebuild. The
profiled request spent 4.48 ms projecting pages in the control and 0.20 ms
with the cover. Both warm waves issued zero reads. Preparation warmed the
primary and text files in both arms. Counting preparation and the first
wave together yields 3,398 versus 3,387 reads. The slowest caller did not
improve. These results do not support a claim of faster cold serving from
cover reuse.

The older companion server at `a17ea4db15` performed startup and recovery
in the original four precision trials. After resuming it, two runs caught
up to 8560 within 180 seconds. Two remained at 8485. On one excluded
startup the first acknowledged document returned 200, then four point
probes returned 503 in both consistency modes. Neither the isolated native
waves nor this older server measured the new opt-in replay pacing.

### Distinguishing posting hints from full-section reads

In the native shared trace above, the 1,773 issued posting requests
occupied 97 contiguous device ranges after sorting. This is an upper
bound on locality. Different callers may need neighboring blocks at
different times. The 588 issued text reads were all 4 KiB. Intersecting
them with the four segment directories showed complete coverage of the
four document ordinal columns (1,163,764 bytes), along with inverted and
typed-value sections. The requests span section boundaries.

Run the same native 4-bit shared DB fixture with the following benchmark
switches. Keep the arrival schedule, filters, projection and device limit
fixed. The scratch owner lacks the ordinary DB resource manager, so the
production adjacent-leaf switch alone does not exercise that path.

| Treatment | Additional benchmark settings |
| --- | --- |
| Baseline | None |
| Narrow grouping | `ANTFLY_BENCH_DB_POSTING_LIMIT=131072` |
| Wider grouping | `ANTFLY_BENCH_DB_POSTING_LIMIT=262144` |
| Shared selections | Wider grouping and `ANTFLY_BENCH_SHARED_POSTING_HINTS=1` |
| Mapped text checksums | `ANTFLY_BENCH_TEXT_CRC_HINTS=1` |
| Combined | Wider grouping and mapped text checksums |

Only selected neighboring cold leaves qualify. Text hints run inside
the existing checksum gate on local mapped sections that require a full
CRC. The remote selective posting path retains its bypass. Both paths
charge the same 1 MiB budget and fall back to demand reads if full.
`passage_posting_groups` and `passage_text_hints` count accepted advice
calls, which can include resident pages. Check actual reads separately
and reject a claimed treatment effect if no advice was issued. Compare
cold and warm ordered results with the frozen 4-bit reference and scoped
exhaustive overlap. Include preparation time, wave and slowest-caller
latency, bytes and peak RSS. These switches are test-only.

### Selective verification of mapped v5 text segments

`ANTFLY_EXPERIMENT_MAPPED_TEXT_PAGES=1` opts newly opened local file
mappings into page verification. Segment metadata and the page-checksum
directory are checked on open. Ordinal lookups and cursors, scoped inverted
readers and scoped typed values verify the 64 KiB pages they access,
including partial pages and pages shared across sections. A query can
therefore detect corruption in neighboring bytes on its page. A distant
untouched page is outside the guarantee for that query.

The reader owns one validation byte per page and eight independent
checksum gates. Concurrent users of the same immutable generation share
successful and failed checks. Validation uses the process-wide mapped
read-ahead budget. Unrestricted section access retains the section CRC.
V4 falls back to whole sections. Native and remote capabilities retain
their own validation paths. No on-disk conversion is required.

For an explicit integrity scan, pin a v5 mapped reader and call
`SegmentReader.checkMappedIntegrity(allocator)`. This reopens metadata,
checks every payload page with fresh validation state and checks the
section CRCs. Call it outside the timed request path. The scan has no
background schedule and does not repair or replace a damaged file.

Run the `mapped v5` Zig tests for corrupt touched and untouched pages,
the full scan, generation isolation and v4 fallback. In the frozen DB
fixture keep `ANTFLY_BENCH_TEXT_CRC_HINTS=1` fixed in both arms, leave
posting grouping off, and toggle only the mapped page experiment. The
`passage_text_pages` counter reports successful entries into the checksum
hash routine, including attempts on corrupt pages. Require nonzero cold
activity, no revalidation in an identical warm wave, and compare ordered
results, device requests, bytes and memory. Count metadata/open I/O
separately. The selective path may cost more when an access touches
nearly every page of many small sections.

### Matched 4-bit read-ahead trials

Each trial rebuilt a scratch index with shared exact payloads on the
four-vCPU, 8 GiB Linux VM capped at 300 reads/s. All eight scheduled
queries reproduced the ordered 800 scoped results and projections on
both passes. Warm passes issued zero physical reads. RSS includes
preparation. MB is decimal. Cold read totals use cgroup counters before
device merging.

| Treatment in run order | Prep s | Cold reads | MB | Wave s | Slowest s | Warm max ms | Peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Baseline | 175.8 | 4215 | 152.79 | 14.378 | 14.378 | 65.2 | 4235 |
| Wider | 182.4 | 4510 | 150.60 | 15.022 | 15.020 | 49.8 | 4190 |
| Combined | 177.3 | 3095 | 147.59 | 10.306 | 10.223 | 52.1 | 3733 |
| Text | 185.1 | 3275 | 146.90 | 10.913 | 10.912 | 58.2 | 3733 |
| Narrow | 179.7 | 4009 | 146.79 | 13.309 | 13.214 | 68.4 | 2847 |
| Shared selections | 178.8 | 3481 | 147.56 | 11.603 | 11.603 | 50.5 | 3733 |
| Combined | 188.5 | 3574 | 147.84 | 11.902 | 11.902 | 53.8 | 4235 |
| Wider | 180.8 | 4600 | 147.09 | 15.303 | 15.303 | 51.2 | 3733 |
| Baseline | 184.3 | 4043 | 146.82 | 13.415 | 13.412 | 55.1 | 3733 |

In the first baseline and first combined traces, issued text-index
requests fell from 588 to 21 for the same 2,408,448 bytes. Wider
grouping alone lost to both controls and narrow grouping issued no
grouped hints. The single text trial falls between the combined trials.

Linux now uses bounded read-ahead by default when checksumming a local
mapped text section. Set `ANTFLY_EXPERIMENT_MAPPED_TEXT_CRC=0` to disable it.
For the historical baseline and grouping-only arms in the table above,
set `ANTFLY_BENCH_TEXT_CRC_HINTS=0` explicitly. The test-only setting takes
precedence. Selective page verification remains opt-in.

### Isolated default decision on a855b54750

The standalone Linux DB fixture rebuilt the 4-bit generation for each
trial. It used neither payload aliases, directory priming, covering fields
nor adjacent-leaf grouping. The two treatments differed only in bounded
text checksum hints. At 300 read IOPS, the order was off, on, on, off
for each caller count. All cold and warm results matched the eight
independent scope and cosine digests for their respective query slots.

| Callers | Hints | Cold wave (s) | Physical reads | MB read | Warm slowest request (ms) |
| --- | --- | --- | --- | --- | --- |
| 8 | Off | 19.01–21.07 | 4,893–5,142 | 166.1–170.0 | 57.6–59.6 |
| 8 | On | 17.20–17.53 | 4,281–4,319 | 165.5–165.6 | 56.3–58.0 |
| 1 | Off | 7.64–7.87 | 2,234–2,235 | 133.0 | 14.3 |
| 1 | On | 5.79–6.23 | 1,666–1,719 | 133.0–138.2 | 14.2–14.7 |

Preparation took 170–186 s and opening took 37–39 s outside the wave.
Peak process RSS ranged from 2.8 to 5.7 GiB in both treatments, including
generation construction. Warm waves issued zero physical reads. Each
eight-caller treatment supplied just 16 warm observations, insufficient
for a sustained p95 claim. One single-caller trial read 3.9% more bytes
with hints. The checksum winner still verifies every byte and releases
each hint reservation before advancing to the next 256 KiB window.

### Ordered posting follow-up without payload aliases

Using the same a855b54750 fixture and checksum hints, set
`ANTFLY_EXPERIMENT_ORDERED_POSTING_READS=1`. No other read optimization
was added. The first two eight-caller trials issued 3,135 and 3,166
physical reads, transferred 168.0 and 169.0 MB, and finished in 12.72
and 10.61 s respectively. Slowest service times were 12.61 and 10.51 s.
The slowest warm requests took 59.3 and 58.4 ms. One cold trial exceeded
the 12 s target. Two subsequent single-caller runs finished cold in
3.91 and 4.82 s but took 38.9 and 39.1 ms warm.

Because the earlier single-caller control was much faster warm, we
repeated the comparison in interleaved order with the same binary.
The shared VM slot excluded competing trials throughout each series.

| Ordered | Physical reads | MB read | Cold (s) | Warm (ms) |
| --- | --- | --- | --- | --- |
| Off | 1,688 | 133.0 | 5.61 | 37.5 |
| On | 1,163 | 141.8 | 3.91 | 42.1 |
| On | 1,143 | 141.8 | 4.42 | 39.1 |
| Off | 1,662 | 133.0 | 5.51 | 38.5 |

All cold and warm rankings and projections passed the same checks as
the baseline. The interleaved control also slowed down warm. Ordered
reads improved cold single-query latency at a cost of 6.5% more bytes.
Two warm observations per arm cannot establish a 5% regression bound.
Keep the planner opt-in pending sustained warm and sparse controls.

### Sustained warm control on b8620120c6

Set `ANTFLY_BENCH_PASSAGE_WARM_ROUNDS=125` with the rebuilt 4-bit
eight-query manifest. After the scheduled cold and warm waves, the
standalone Zig DB fixture runs each query once per round in manifest
order, sequentially without per-request profiling or arrival delays.
Each request checks all 100 IDs and projected pages against its verified
cold digest and repeats the tenant, eligibility and uniqueness checks.
Latency covers the DB request. Device counters span the entire loop,
including result checks. The separate `passage_sustained` record reports
nearest-rank percentiles in nanoseconds. The scheduled wave measures
concurrent latency separately.

The Linux binary SHA-256 was
`016e5440778052fba7aeb4ce8690a12265edd7df854abb82ac7dde3bc7c377aa`.
The 300-IOPS VM used the default bounded checksum path without payload
aliasing, priming or covering projections. Each arm rebuilt its own
generation. Set `ANTFLY_EXPERIMENT_ORDERED_POSTING_READS` explicitly to
0 or 1 for each run. Check every cold digest against the independent
scope oracle before accepting the warm measurements.

| Ordered | Cold reads | Cold MB | Wave (s) | Slowest service (s) | Warm p50 / p95 / p99 / max (ms) |
| --- | --- | --- | --- | --- | --- |
| Off | 4,082 | 165.6 | 13.86 | 13.84 | 18.25 / 19.14 / 19.70 / 26.23 |
| On | 3,167 | 168.4 | 10.60 | 10.42 | 14.24 / 15.10 / 15.49 / 20.23 |
| On | 3,128 | 169.5 | 10.51 | 10.41 | 18.18 / 19.01 / 19.52 / 25.58 |
| Off | 4,150 | 166.0 | 14.02 | 14.02 | 14.32 / 15.20 / 15.64 / 20.48 |

All 4,000 warm responses matched and issued zero physical reads. Cold
ordered reads reduced the request count while transferring up to 2.4%
more bytes. Both warm configurations showed comparable run-to-run
variation. This experiment measures the isolated DB path on a single
serving shard without concurrent recovery or HTTP.

The sparse control repeated the same off/on/on/off schedule with
`ANTFLY_SEARCH_WIDTH_MID_CAP=96` and a separate reference ranking
for that width. All four waves selected at most 96 leaves and recorded
zero ordered planner calls. The respective cold waves took 9.71, 8.39,
8.42 and 8.38 s with 2,431, 2,495, 2,520 and 2,440 reads (64.8–65.2 MB).
All 4,000 warm results matched with zero physical reads. Warm p95 was
8.37, 12.21, 8.51 and 8.82 ms. The sparse path bypassed the planner
in both configurations. These timings show variation even on that same
path and do not establish a sparse speedup.

### Whole-section and selective checks on the same scheduled queries

The ABBA trial used the same VM, 4-bit reference and shared exact
payloads. Both arms used bounded whole-section read-ahead. Only B
enabled mapped v5 page validation. Posting grouping was off. The DB
fixture binary had SHA-256
`297f12d2733feb238bb720aed43222d9e4242bed7601dba7524a97b670db08d8`.
This experiment preceded the correction to avoid copying atomic section
state in the page-view lookup. It measures the DB fixture with recovery
paused, outside HTTP and the full replay. All 64 cold and warm responses
matched. The warm waves issued zero physical reads.

| Arm | Prep s | Open s | Open reads | Open MB | Cold reads | Cold MB | Wave s | Slowest s | Warm max ms | Peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A | 177.4 | 30.13 | 9047 | 395.32 | 3142 | 151.76 | 10.424 | 10.420 | 65.7 | 4235 |
| B | 176.1 | 30.03 | 9036 | 395.16 | 3168 | 147.57 | 10.595 | 10.424 | 64.9 | 3002 |
| B | 174.5 | 30.02 | 9035 | 395.16 | 3392 | 147.42 | 11.302 | 11.207 | 68.0 | 3333 |
| A | 173.8 | 30.00 | 9037 | 395.32 | 3334 | 152.00 | 11.122 | 10.999 | 65.4 | 4220 |

Both B trials validated 42 pages cold and zero warm. The first pair's
block traces account for all cgroup reads and bytes at queue time.
Device merging reduced the totals to 3,046 and 3,054 issued requests.

| File class | A issued reads | B issued reads |
| --- | ---: | ---: |
| Native posting files | 1605 | 1647 |
| Primary store | 803 | 800 |
| Exact vector bytes | 556 | 554 |
| Text index | 22 | 53 |
| Unassigned or crossing extents | 60 | 0 |

Text traffic increased from 2,412,544 to 2,859,008 bytes. Neither page
trial beat both controls. Keep selective verification experimental.
The corrupt-tail ordinal test verifies sparse access separately.
Both traces show 118,341,632 unique posting bytes and zero duplicate
bytes, spread over 100 and 97 contiguous sector runs after sorting.
Those counts bound potential locality. They do not establish which
ranges can be combined as queries arrive.

### Startup status under a cold open

On diagnostic build `a17ea4db15`, eight serialized starts issued two
status checks per start before probing documents. Four first responses
reported a missing group. Three took 26.23–32.72 s. All 636 subsequent
point probes returned correct responses. Seven internal admission
timeouts were recorded across those starts. These trials did not
reproduce the historical public 503 responses.

The focused owner test checks a local status cache miss with the dense
open paused. The observer can borrow an already resident sibling and
leaves an opening owner to the recovery report. The report distinguishes
missing, recovering and primary-readable recovering groups. Only the
regular readiness checks can establish queryability.

### Which refinement rows actually participate?

On a 768-dimensional index, Antfly stores a 96-byte sign code and,
when configured for 4-bit refinement, a separate 384-byte extended code
plus two float32 factors. The extended plane consumes 392 bytes per
row. The existing reader checks the extended bytes in the candidate
CRC even when the score never crosses the refinement cutoff.

For a private diagnostic, repeat the native 4-bit frozen DB wave with
`ANTFLY_BENCH_CAPTURE_SHORTLIST=1` and
`ANTFLY_BENCH_CAPTURE_REFINEMENT=1`. Keep the trace and plan private.
Capture adds logging to the scoring path and invalidates elapsed times.
Use the ordered digests and exhaustive overlap from a separate successful
4-bit reference. The parser checks that all eight cold and warm responses
match, native leaf visits agree with the profile, each posting has a
consistent shape, and every refinement event reconciles with the
independent HBC counter. It rejects fallback scans.

```sh
python3 scripts/bench/passage_refinement_plan.py CAPTURE REFERENCE PLAN.json
cd zig
zig test -OReleaseFast -target aarch64-linux-musl -lc --test-no-exec \
  --test-filter 'independent refinement block trace replay' \
  --dep antfly_hash --dep antfly_vectorindex --dep antfly_platform \
  -Mroot=pkg/antfly-embedded/src/storage/refinement_blocks_bench.zig \
  --dep antfly_hash --dep antfly_vector --dep antfly_platform \
  -Mantfly_vectorindex=lib/vectorindex/src/mod.zig \
  --dep protobuf --dep antfly_tile -Mantfly_vector=lib/vector/src/mod.zig \
  -Mprotobuf=lib/protobuf/src/root.zig -Mantfly_tile=lib/tile/src/mod.zig \
  -Mantfly_hash=lib/hash/src/mod.zig -Mantfly_platform=lib/platform/src/root.zig \
  -femit-bin=/tmp/refinement-blocks -fstrip
```

Run the binary in the isolated Linux cgroup with the device cap.
Set `ANTFLY_BENCH_DENSE_IO_DEVICE` to its major:minor pair and
`ANTFLY_BENCH_REFINEMENT_PLAN` to the JSON path. Vary
`ANTFLY_BENCH_REFINEMENT_KIB` over 4, 16, 64 and 256. Use
`ANTFLY_BENCH_REFINEMENT_MODE=eager` for every visited leaf,
`selective` for the exact refinement decisions or `sparse` for
the first selected row per caller. Set `ANTFLY_BENCH_ONE=1` for a
one-caller control. Otherwise eight threads start simultaneously.

The prototype packs synthetic records for the visited union in slot
order and omits unvisited slots. It uses the trace to coalesce each
caller's known ranges up to 256 KiB, then checks row identities in
scoring order. This is an optimistic I/O experiment. It excludes sign
codes, projection, live selection cost and HTTP. The sparse control is
a sensitivity test. It does not represent a new tenant predicate.
The separate DB digest check covers the original scoring path only.

The cold pass requires zero initial resident pages and verifies each
touched block once across readers. The warm pass must hash zero bytes.
`REFINE_PLAN` records the SHA-256 of the exact JSON bytes and the
projected column. The replay verifier requires the matching plan and
refinement column in every receipt.
`REFINE_HASH` measures an additional resident CRC pass. Cold verification
time includes faults and is summed across threads. RSS includes fixture
creation. Report validation state bytes separately from process peak.

#### Filter membership and resident columns

The refinement flag enables shortlist tracing and full profiles for all
callers. Each leaf reports a mask for every 64 physical rows, including
empty masks, after all predicates. To check these against the filter
counters and actual refinement decisions, run

```sh
python3 scripts/bench/passage_eligibility_plan.py CAPTURE REFERENCE ELIGIBLE.json
```

The summary counts both query visits and the union of touched rows.
Only the union estimates bytes the device could avoid on a cold wave.
The last group of each posting can be short. The 1,000,000-row control
treats each observed leaf as one group. To generate an I/O plan that
charges all rows in each nonempty group, add `--charge-subgroups N`
with N equal to 16, 32, 64 or 128. Use a fresh output file per run.
The expansion affects synthetic reads only. It must never grant access.

Use the same Linux replay with the eligibility file and
`ANTFLY_BENCH_COLUMN=directory` (12 bytes per row for ordinal and offset)
or `ANTFLY_BENCH_COLUMN=sign` (96 bytes). Compare eager and selective
4 KiB reads. Set `ANTFLY_BENCH_REFINEMENT_SHARED=1` to read the union
with up to four workers fetching adjacent ranges up to 256 KiB each.
The union is known at dispatch in this fixture. Set
`ANTFLY_BENCH_PIN_COLUMN=1` only for the resident trials. Allow at
least 64 MiB locked memory. The fixture separately charges the initial
load and verification, then unlocks and evicts the column and repeats
the cold pass. It models a compact column over the visited union,
excluding the cost of building that column and the unvisited rows.

#### Scheduled DB control

Repeat the native 4-bit wave with no capture flags. Keep bounded text
CRC hints and payload sharing on for both arms. Add
`ANTFLY_BENCH_DB_ORDERED_READS=1` and
`ANTFLY_BENCH_DB_POSTING_LIMIT=262144` for the ordered arm. Each
caller discovers its own selected slots after scan bandwidth admission.
The pinned directory coordinates claims on cold slots across readers.
At most four 256 KiB buffers are active per directory. Positional reads
populate the page cache. The normal mapped reader verifies each entry
and scoring retains probe order. Sparse frontiers, oversized entries,
overlays and warm hits retain demand access. Compare device counters,
not the number of positional calls. Verify scoped projected results
and ordered digests before using timings.

#### Matched 4-bit observations

Of 1,628,734 row visits across eight queries, 51,044 triggered extended
scoring. The 47,369 distinct refined rows represented 22.3% of the
212,159 distinct rows visited. In the compact model they touched 79.6%
of the 83.17 MB refinement plane even at 4 KiB granularity.

| Block KiB | Selective MB | Independent reads | Shared reads |
| ---: | ---: | ---: | ---: |
| 4 | 66.17 | 11,472 | 2,237 |
| 16 | 79.82 | 2,744 | 366 |
| 64 | 82.51 | 1,764 | 319 |
| 256 | 83.17 | 2,304 | 318 |

In a separate 64 KiB control, shared reads took 1.017 and 1.024 s
versus 5.408 and 5.817 s for independent callers at equal byte counts.
These timings cover only the synthetic plane with simultaneous starts.
The shared eager pass needed 318 reads. Separating the refinement plane
alone offers little benefit for these broad queries.

#### How much can a filter skip?

The eight frozen queries admitted 153,801 of 1,628,734 row visits.
Together they admitted 122,495 distinct positions out of 212,159.
Per-query work and the shared device footprint diverge sharply.

| Rows per group | Row visits avoided | Distinct rows avoided | Share of distinct rows |
| ---: | ---: | ---: | ---: |
| 16 | 363,638 | 856 | 0.40% |
| 32 | 133,046 | 232 | 0.11% |
| 64 | 31,076 | 40 | 0.02% |
| 128 | 18,404 | 40 | 0.02% |
| Whole leaf | 2,016 | 0 | 0% |

All 1,263 visited leaves had a match for at least one caller. Even
selecting individual eligible positions touched every 4 KiB sign-code
block in the compact replay. Every group size cost 78 reads and
20,369,408 bytes, equal to reading the entire sign plane.

The compact ordinal and offset model needed 10 reads and 2,547,712
bytes. Pinning that column cost 10 reads at load and saved 10 on the
first query wave. Pinning the sign plane cost 78 reads and 223–225 ms
at load. Both pinned columns took zero reads during serving and returned
to their original counts after eviction. These are independent synthetic
replays. The sign replay does not rescore or change refinement decisions.

In separate DB runs, a 64 MiB budget charged 5,447,680 bytes initially
for centroids and navigation, rising to 67.03–67.04 MB after serving.
The two waves took 10.90–11.38 s and 3,254–3,299 reads versus
10.42–11.12 s and 3,142–3,334 reads on their unpinned controls. Both
pinned runs saved about 5 MB of device traffic. Neither demonstrated
a repeatable latency benefit. Their opens took 30.1–32.7 s.

#### Scheduled database results

These are two trials per configuration on the same 4-vCPU, 8-GiB
Linux VM at 300 read IOPS. The standalone DB binary used the v0.3.x
test code from `200531d0e9` (binary SHA-256
`c8eccd5caf5ca86be35c9fe0e4d95e3f20c42844d31fac0ca4a8b90d1b7510da`).
The eight arrivals spanned about four seconds. All 192 cold and warm
responses matched both frozen 4-bit references on ordered IDs, page
projections and overlap with the scoped exhaustive results. Every warm
wave took zero device reads.

| Preparation and use | Posting reads | Cold reads | Cold MB | Wave s | Slowest request s | Warm max ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| None extra | Default | 3,196–3,404 | 146.9–147.3 | 10.61–11.30 | 10.52–11.22 | 65–70 |
| None extra | Ordered | 2,159–2,161 | 150.9–151.9 | 7.200–7.204 | 6.41–7.02 | 65.7–66.3 |
| Prepare only | Default | 2,277–2,323 | 122.0 | 7.55–8.94 | 7.55–8.65 | 67–69 |
| Prepare and use | Default | 2,363–2,401 | 122.0 | 7.86–7.96 | 7.55–7.75 | 53–56 |
| Prepare only | Ordered | 1,367–1,369 | 127.5–127.9 | 4.54–4.56 | 3.75–3.83 | 64–72 |
| Prepare and use | Ordered | 1,345–1,370 | 126.9–127.1 | 4.48–4.54 | 3.45–3.53 | 52–56 |

Three separate four-run sequences alternated controls and experiments
in ABBA order. The first compared ordinary and ordered reads. The second
compared preparation alone with combined reuse and ordering. The third
compared preparation plus ordering with preparation plus reuse.
Use the filter and projection controls together as described above.
Only reuse trials served all 800 projections per wave from the cover.

All trials shared the native rebuild, payload sharing, vector directory
priming and bounded text CRC hints. Wave times exclude opening the DB
(29.9–30.1 s) and preparing the native generation (169.8–181.2 s).
Process peak RSS including setup was 3.03–3.66 GiB. Extra preparation
resolved six predicates (2.07 MB) and loaded page projections for
290,936 keys (21.23 MB payload). It cost 440 reads and 1.55–3.16 s
per prepared trial and warmed data even when reuse was disabled.

Charging that extra work to the combined waves gives 1,785 and 1,810
reads and 6.04 and 6.11 s. Reuse reduced warm maxima, but cold read
counts overlapped the prepared, reuse-disabled controls. Ordering was
the repeatable cold improvement without knowing future predicates.
It traded a few additional MB for fewer operations. The five-second
target remains open without extra preparation. These trials exercised
a frozen, read-only shard without live recovery or HTTP.

A separate replay with SHA-256 plan checks validated all 16 configurations
per strategy. The selective 64 KiB wave needed 319 shared reads in 1.018 s
and 1,521 independent reads in 5.012 s, both at 82,509,824 bytes. The
sparse control needed two shared reads at every size with the same bytes
as independent reads at that size. Larger blocks still amplified sparse
traffic from 12 KiB at 4 KiB to 512 KiB at 256 KiB.

#### Generation-scoped ordered read path

Linux uses mapped base posting reads by default. To restore ordered reads,
set `ANTFLY_EXPERIMENT_ORDERED_POSTING_READS=1` before opening a mapped
generation that supports positional reads. The selected and adaptive
posting experiments also request ordered reads unless explicitly disabled
with `ANTFLY_EXPERIMENT_ORDERED_POSTING_READS=0`. Refill of evicted
postings remains independent. Omit both `ANTFLY_BENCH_DB_ORDERED_READS`
and `ANTFLY_BENCH_DB_POSTING_LIMIT` for production behavior.
Posting format and refinement and reranking decisions are unchanged.

Each enabled mapped directory reserves a claim per slot at open, up to
1,048,576 slots. Allocation failure or a larger directory keeps the
ordinary mapped path. After scan admission, each broad caller builds
a private bitmap of selected cold slots for this generation. Four
workers per directory can each use one 256 KiB scratch buffer. A shared
limit of eight buffers bounds scratch space across generations. A
caller encountering global pressure falls back to mapped access.
Contending readers check request cancellation before waiting, on each
wake and at most 10 ms apart while parked. An in-flight synchronous
read can take longer. Completion releases claims before waking readers.
The original mapping remains authoritative if a backing file is
replaced or its descriptor cannot be retained.

Run the vectorindex test filtered to `ordered posting reads coordinate`.
It checks cancellation, a failed read, the unselected gap between two
runs, eight overlapping callers, reuse without further reads, a
single-slot bypass and corruption in another generation.

For the serving gate run `zig build antfly-storage-owner-source-test`
from `zig/`. In the staged configuration test, an owner lease acquired
before the write must remain readable after acknowledgement. Its
presence must defer exclusive promotion. A new reader verifies the
acknowledged row before the old lease drains. The test then checks
sequence coverage and tenant-filtered rankings in process and on reopen.
The separate paused-open and restore tests exercise the public route
and its consistency proof.

#### Independent 4-bit scope check

Capture a diagnostic with the refinement flag. Use the original
member-to-document mapping, frozen question manifest and source rows.
On the private host run

```sh
python3 scripts/bench/passage_scope_oracle.py --four-bit \
  --shortlist-receipt CAPTURE MANIFEST MEMBERS.tsv QUESTIONS.json DOCUMENTS
```

This takes the expected shortlist sizes from each query's full rerank
profile. Reusing 1-bit counts would reject the rebuilt workload. It
rejects duplicate or missing candidates, checks the source vectors,
tenant and predicate, and recomputes cosine ordering on the recorded
shortlist. Compare the resulting digests with every timed wave.
Exhaustive recall is a separate measurement.

All eight source orderings matched the captured 4-bit DB results on
1,157 candidate visits (1,127 distinct members). Overlap with exhaustive
top 100 was 100, 100, 97, 96, 99, 97, 96 and 93. The opt-in Linux
planner at `6c073ebe01` matched those digests on all 72 cold and warm
responses across four eight-caller runs and four single-caller runs.
No warm trial issued device reads. Without extra projection or filter
preparation, the two eight-caller waves took 7.200–7.205 s versus
10.709–11.400 s and 2,165–2,171 reads versus 3,216–3,427. A single
caller took 3.405–3.406 s versus 5.104–5.115 s and 1,033–1,038 reads
versus 1,546–1,548. Ordered reads increased traffic by about 5 MB for
eight callers and 10 MB for one. This revision included ordered I/O
in the scan admission clock. Its admission duration does not establish
queue contention. Later builds charge this work to native leaf lookup
and restrict it to the initial scoring frontier.

#### Initial-wave planner verification

The v0.3.x standalone Linux DB test at `c6f9fc645c` used binary
SHA-256 `27744833248ece49b254b8156a7f414a6943bdec1444f8350cee234781ae2d79`.
The paired trials changed only the ordered posting flag within each
width. They used the same frozen predicates, public profiling mix,
4-bit index, shared exact payloads, primed vector directory and bounded
text checksums as the previous comparison. No filter or projection
cover was prepared. Results are ranges across two trials in ABBA order
for each width on the 300-read-IOPS VM.

| Callers | Read path | Device reads | MB | Wave s | Slowest s | Warm max ms |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 8 | Control | 3,234–3,409 | 146.91–146.93 | 10.706–11.302 | 10.700–11.302 | 50.5–67.2 |
| 8 | Ordered | 2,161–2,179 | 150.47–150.64 | 7.200–7.207 | 6.303–6.406 | 48.4–53.6 |
| 1 | Control | 1,545–1,548 | 129.65 | 5.105–5.113 | 5.105–5.113 | 28.3–29.3 |
| 1 | Ordered | 1,023–1,024 | 138.37 | 3.403–3.410 | 3.403–3.410 | 28.4–28.5 |

All 72 cold and warm responses matched the source oracle. Warm device
reads were zero. Process peak RSS including rebuild was 3,100–3,136 MiB.
On the slowest ordered request in each eight-caller trial, scan admission
took under 0.4 ms, native leaf lookup took 2.39–2.40 s, exact artifact
access took 0.97–0.98 s and projection took 2.60–2.70 s. These elapsed
times include device contention. The single-caller warm samples cannot
establish a p95. The timed runs cover the DB path on a frozen generation.
They exclude HTTP, concurrent recovery and restart.

A separate traced repeat completed in 7.197 s. Over both the counter
and execution intervals, the device queue matched cgroup accounting
at 2,156 reads and 150,048,768 bytes. The issue trace had 2,126
operations and the same byte count. The 30-operation difference
was confined to posting and vector files. Use the queue counts for
comparisons to the cgroup gate.

| File class | Queued | Issued | Bytes |
| --- | ---: | ---: | ---: |
| Primary store | 803 | 803 | 22,413,312 |
| Rebuilt native postings | 735 | 723 | 121,556,992 |
| Exact vector payloads | 597 | 579 | 3,670,016 |
| Text index | 21 | 21 | 2,408,448 |

Per-thread counters attributed 18,231,296 bytes to projection and
zero bytes to identity resolution. They do not associate each individual
block request with its caller. Treat the 803 reads as a file-class total.
The primary path already sorts keys and calls `getManySorted` once per
batch. To isolate projection, compare the same filters and ordered hits
with and without stored fields, keeping presence and policy checks
equivalent. Do not credit the savings to a covering layout until it also
returns correct projected values under updates and deletes.

#### Projection reuse versus primary warming

A final ABBA control on the same binary kept ordered posting reads on
and omitted filter preparation. Both arms loaded all 290,936 page
projections before dispatch using the private key list. The control
kept the prepared data alive but served zero hits from it. The reuse
arm served all 800 hits per wave from it. All 64 cold and warm query
responses matched the independent digests. Warm waves issued zero
reads.

| Trial | Preparation reads | Preparation s | Wave reads | Wave s | Preparation plus wave s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Control 1 | 349 | 1.378 | 1,415 | 4.626 | 6.004 |
| Reuse 1 | 349 | 1.294 | 1,409 | 5.005 | 6.299 |
| Reuse 2 | 355 | 1.340 | 1,430 | 4.768 | 6.108 |
| Control 2 | 349 | 1.351 | 1,429 | 4.768 | 6.119 |

Preparation read 51,228,672 bytes for 21,230,289 bytes of projected
values. Warming alone accounted for most of the gain relative to the
unprepared 7.20 s ordered wave. Reuse did not consistently improve
on warmed primary reads. This experiment includes neither a persisted
cover nor maintenance of mutable projected fields. It supports testing
bounded primary read grouping before adding a second copy of projected
values. All four combined times still exceed five seconds.

#### Primary data range replay

Use the standalone Zig test to isolate grouping from ranking, document
decoding and query admission. From the timed guest block trace select
issued reads wholly inside immutable primary table data blocks. Match
the device and time interval to the DB counters. Use file extents and
the table index to exclude metadata and cross-section requests. Assign
consecutive integer IDs to extents and issuing threads in encounter
order. Write a JSON array of rows in issue order. Each row contains
`[extent_id, offset_bytes_in_extent, length_bytes, ns_since_first_issue, thread_id]`.
Use 4 KiB alignment, up to 64 extents, 1 MiB per request, 65,536 rows
and 512 MiB total extent high-water marks. Keep the plan private.
For a small input, use `[[0,0,4096,0,0],[0,8192,4096,10,1]]`.

```sh
cd zig
zig test -lc -OReleaseFast --test-filter 'primary ' \
  --dep antfly_platform -Mroot=pkg/antfly-embedded/src/storage/primary_ranges_bench.zig \
  -Mantfly_platform=lib/platform/src/root.zig \
  --test-no-exec -femit-bin=/tmp/primary-ranges
export ANTFLY_BENCH_PRIMARY_TRACE=/path/to/plan.json
export ANTFLY_BENCH_DENSE_IO_DEVICE=253:16  # replace with fixture device
/tmp/primary-ranges
ANTFLY_BENCH_PRIMARY_SPARSE=1 /tmp/primary-ranges
ANTFLY_BENCH_PRIMARY_REVERSE=1 /tmp/primary-ranges
```

Run on an isolated Linux cgroup with 4 KiB pages and a 300 read IOPS
cap. The fixture writes synthetic pages stamped with their addresses,
checks eviction before each policy and immediately repeats warm. It
checks addresses, demand coverage and device bytes against distinct
pages. A single synchronous reader drains the plan as fast as possible.
Trace times define grouping and recent demand only. Reversing changes
policy order. Sparse mode takes every 32nd original issue.

The traced ordered wave supplied 793 of 803 primary requests across
four extents and twelve issuing threads. Four index reads and six
cross-section reads were excluded. The input SHA-256 was
`431b77c9b7f6edf58fd00695f6afc7fb7838894aa5d8c04cc54469d50f1a8978`.
Both policy orders gave identical cold device counts and zero warm I/O.

| Grouping | Reads | MB | Replay s |
| --- | ---: | ---: | ---: |
| Original demand | 793 | 15.05 | 2.588–2.601 |
| Recent demand, 64 KiB extension | 762 | 21.63 | 2.487–2.507 |
| Three requests in a 1 MiB region | 473 | 32.87 | 1.509–1.591 |
| 1 ms bucket, adjacent only | 750 | 15.05 | 2.488–2.504 |
| 10 ms bucket, 64 KiB gap | 538 | 18.89 | 1.784–1.789 |
| Whole wave, 16 KiB gap | 415 | 16.82 | 1.296–1.389 |
| Whole wave, 128 KiB gap | 74 | 37.25 | 0.188–0.200 |

The three-request policy uses one second of history and credits each
extent up to three speculative bytes per requested byte with a 4 MiB
balance cap. Its log field `gap` gives region size in KiB. It preserved
all 25 sparse reads and 471,040 bytes, but more than doubled broad
traffic. The bucket, thread and whole-wave policies see future demand
and omit collection delays. Their timings bound opportunities in this
fixture only. A DB implementation should measure ranges known when
each sorted batch arrives before introducing speculative reads.

#### Projection batch opportunities

Set `ANTFLY_BENCH_PROJECTION_TRACE=1` on a separate Linux test run
with device counters. The trace brackets sorted document probes and
records synchronous table block loads and async point block submissions
on the caller thread. Each record carries a batch ID, monotonic time,
hashed file name, byte offset and length. Keep the log and plans private.
A submission may hit the kernel page cache. Index loading, worker-thread
reads and unrelated DB activity fall outside these two hooks.

```sh
python3 scripts/bench/passage_projection_ranges.py DB.log --plan submissions.json
python3 scripts/bench/passage_projection_ranges.py DB.log --batch-clock --plan batches.json
```

The parser selects the cold execution interval using release and final
response timestamps. Both plans round ranges out to 4 KiB pages. The
last field replaces the synthetic range fixture's issuing thread with
a batch ID. The second plan moves each submission to the beginning of
its batch and keeps submission order within a batch. Feed it to the
primary range replay above. The `thread` arm now groups a single probe's
ranges and the time buckets group by batch arrival. These plans use the
observed misses after the fact. A real reader must obtain the table
index, check memtables and filters, resolve overlapping runs and retain
the correct read generation before using those offsets.

The diagnostic binary SHA-256 was
`d59ca896201eaeef459c93aa0903ae234b84ea974883578c3151e1ff059bd492`.
The scheduled 4-bit ordered DB wave took 7.201 s and 2,154 reads.
The eight cold and eight warm rankings and projected results passed the
scoped checks. All 800 cold submissions were synchronous across two
files. Each query used one sorted batch of 100 keys. The first batch's
first block submission came 505 ms after its start. Six other batches
started within 1.7 ms of one another. These observations come from a
single traced run.

The synthetic batch-clock plan SHA-256 was
`0f6eb3e5eff3982b51fc84eeff330f6182eeff0accd31b631ffe7bd44e701a4f`.
The following replay uses a 64 KiB gap for grouping and caps each span
at 1 MiB. Device counts repeated in reverse policy order.

| Scope | Logical calls | Device reads | Device MB | Replay s |
| --- | ---: | ---: | ---: | ---: |
| Demand | 800 | 717 | 10.01 | 2.313–2.392 |
| Single batch | 660 | 606 | 13.09 | 1.990–2.077 |
| 1 ms bucket | 502 | 471 | 15.79 | 1.573–1.591 |
| 10 ms bucket | 357 | 348 | 18.98 | 1.086–1.196 |
| Whole wave | 186 | 186 | 21.43 | 0.581–0.589 |

All five arms retained 25 reads and 372,736 bytes on the sparse sample
and zero warm device reads. Timings exclude planning and waiting for
other batches. The 10 ms model nearly doubled cold traffic, and the
first probe spent substantial time before submitting its first block.
Prefer measuring the overlap of ready block offsets before introducing
a waiting period. These measurements do not establish an end-to-end
speedup or a reason to delay isolated readers.

#### Live grouping of projection reads

Run the same 4-bit ordered DB benchmark with the projection trace
disabled. Alternate control, grouped, grouped, control in separate
processes at each width. Only the grouped runs set
`ANTFLY_BENCH_PROJECTION_GAP_KIB=64`. This Linux test-only switch
accepts a maximum gap of 128 KiB. Use the standalone command below to
check generation matching, the span cap, contention, retry and interleaving.

```sh
cd zig
zig test -lc --test-filter 'projection ranges' --dep antfly_platform \
  -Mroot=pkg/antfly-embedded/src/storage/projection_ranges.zig \
  -Mantfly_platform=lib/platform/src/root.zig
```

A sorted probe of 16–128 keys starts with ordinary reads. After a
synchronous read takes at least 1 ms, the probe uses pinned table
indexes, key bounds and filters to register candidate block offsets.
Other probes can claim forward ranges for the same backend, generation,
run and file. The registry holds at most 16 lists and each caller
retains at most two lists. A busy or full registry falls back to demand.
No delay is added to collect callers. Each widened read spans at most
256 KiB and runs outside the registry lock. Only the requested block
goes into the existing decode and checksum path. The kernel caches
the remaining pages. Failed widened reads retry the original range.
The planner makes no key visibility decisions.

The original prototype retained one table at a time. The trace showed
7–47 file visits per query across two interleaved tables. With a limit
of four registrations, the first prototype widened just 27–28 requests
per wave. Its two waves took 7.108–7.109 s within the control range
of 7.095–7.199 s. Retaining both tables raised that to 113–115 widened
requests. The following results use the two-table v0.3.x standalone
binary with SHA-256
`bbbcad35731b47f77a26e6ece37ae55091060dff0cb061ff4498a74d96aba02b`.

| Callers | Grouping | Device reads | MB | Wave s | Slowest s | Warm max ms |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 8 | Off | 2,145–2,162 | 149.93–150.25 | 7.100–7.202 | 6.325–6.335 | 51.9–56.5 |
| 8 | On | 1,995–2,012 | 154.14–154.23 | 6.619–6.714 | 5.906–5.990 | 52.1–55.6 |
| 1 | Off | 1,029–1,036 | 138.37 | 3.407–3.614 | 3.407–3.614 | 15.4–29.3 |
| 1 | On | 1,007–1,012 | 138.96 | 3.313–3.487 | 3.313–3.487 | 16.6–17.1 |

All 72 cold and warm responses matched the scoped checks and the
independent ordered digests. Every warm wave issued zero device reads
and the planner widened zero warm requests. Native preparation took
166–181 s outside the wave. Peak process RSS including preparation
was 2,856–2,887 MiB for eight-caller controls and approximately
3,100 MiB with grouping. Single-caller controls reached 3,450 MiB.
These peaks cannot isolate incremental serving memory. The single
caller's latency ranges overlap, and these runs exclude active recovery.
Both cold targets remain open. The experiment leaves production
defaults unchanged.

#### Wider ordered posting reads and memory during dispatch

On Linux with ordered posting reads enabled, the default maximum is
1 MiB. Set `ANTFLY_BENCH_WIDE_POSTINGS=0` in the test binary to
reproduce the previous 256 KiB control. The four-worker directory and eight-buffer
process limits still apply. At most 8 MiB of temporary read buffers
can be active in the wide arm. The planner still stops at an unselected
slot and authenticates each selected entry. Run the standalone check
with `zig build lib-vectorindex-test -Dtest-filter="ordered posting reads"`.
The 5,000-entry case requires fewer calls with equal byte counts and
checks that the unused slot remains unverified.

Set `ANTFLY_BENCH_WAVE_RSS=1` in both arms to record Linux
`/proc/self/status` immediately outside the device-counter interval.
The receipt parser returns `resident_kib.before` and `resident_kib.after`
with current RSS, anonymous, file-backed and lifetime peak readings.
These snapshots cannot measure transient allocations within a wave.

The v0.3.x Linux DB binary had SHA-256
`d0acf96f08d98179b9df09136094b974157da40f25a3927a3f883210ccbbb852`.
The VM reported a 1,280 KiB maximum request size. The same 4-bit
ordered workload used a 64 KiB projection gap and a 300 read IOPS cap.
For each width the trial order was 256 KiB, 1 MiB, 1 MiB, 256 KiB.

| Callers | Span | Posting calls | Device reads | Wave s | Slowest s | Warm max ms |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 8 | 256 KiB | 682 | 2,002–2,077 | 6.922–7.098 | 6.294–6.903 | 57.3–67.5 |
| 8 | 1 MiB | 215–216 | 1,553–1,565 | 5.207–5.416 | 3.794–4.314 | 55.0–63.5 |
| 1 | 256 KiB | 636 | 996–1,019 | 3.406–3.762 | 3.406–3.762 | 15.5–29.1 |
| 1 | 1 MiB | 176 | 493–500 | 1.600–1.720 | 1.600–1.720 | 16.5–20.6 |

Posting calls read 112,586,176 bytes at width eight and 108,039,424
at width one in every trial. Total cold device traffic at width eight
was 153.58–159.90 MB for controls and 151.84–153.29 MB for wide reads.
At width one it was 138.96 and 137.61 MB respectively. Native generation
preparation took 167–177 s outside the wave. All eight lifetime peaks
were already reached before dispatch. Cold RSS increased 177.5–178.5 MiB
on eight-caller controls and 175.7–177.1 MiB on wide reads. File-backed
growth accounted for 126.9–127.8 MiB across the four runs.

A second eight-caller sequence fixed posting spans at 1 MiB and set
`ANTFLY_BENCH_PROJECTION_GAP_KIB` to 64, 128, 128 and 64. The new
64 KiB controls took 6.049–6.232 s with 1,513–1,519 reads. The 128 KiB
runs took 6.128–6.483 s with 1,426–1,444 reads. They increased traffic
from 150.58–153.00 to 156.51–158.92 MB. The profiled first request
spent 3.07–3.24 s projecting fields on the 128 KiB runs. Both larger
gaps fell below 1,500 reads without meeting the five-second target.
Keep these sequences separate given the variation between controls.

All 136 cold and warm responses across the twelve trials matched the
independent ordered and scoped checks, with the same exhaustive overlap
per ordinal. Warm device reads were zero. Two singleton repeats cannot
establish warm p95. These runs exclude concurrent recovery and HTTP.

#### Cold projection and document presence

Use the 1 MiB ordered read configuration above with the 64 KiB
projection gap, cold primary eviction and two waves. Set
`ANTFLY_BENCH_COLD_PROJECTION` to `control`, `use`, `use`, `control`
for each width. Run the same sequence with
`ANTFLY_BENCH_IMAGE_PRESENCE=1` in both arms. Leave the filter and
prepared projection covers off.

Both arms build the same private image from the frozen primary before
eviction. It stores exact keys and page projections for 290,936 rows
in 42,177,685 bytes. The presence variant also checks each key against
the primary before sealing. The benchmark checks primary and dense
sequences on reopen, then verifies eviction of all 10,298 image pages.
The control continues to read primary storage. The use arm pays for
loading and verifying the entire image on first access. Only the
presence variant can also satisfy the ordinary document existence
check from that image. This requires the pinned owner, index, primary
sequence, exact key and projected bytes to match. Scoped filtering
remains active. The fixture assumes an immutable source throughout.
It does not model concurrent publication, mutation or eviction.

The Linux v0.3.x binaries had SHA-256
`cb0ce419f422f701f965ef6c3050a8ef25513cd782d943dca57cd57da87c2596`
for projection only and
`f13158862dcb1047bd5f7c8538d6c7c0ccfb2b80a884a7787300b331ce83c2df`
for the additional presence check.

Each comparison below has its own two controls. All rows used the same
4-vCPU, 8-GiB VM at 300 read IOPS. Time includes the first image load.
The two eight-query repeats used the same four-second arrival schedule.

| Image contents used | Callers | Control reads | Image reads | Control wave s | Image wave s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Page | 8 | 1,509–1,630 | 1,688–1,689 | 5.492–5.496 | 5.768–6.221 |
| Page | 1 | 503–504 | 556–564 | 1.702–2.599 | 1.882–2.190 |
| Page and presence | 8 | 1,546–1,568 | 960–979 | 5.197–5.206 | 4.478–4.487 |
| Page and presence | 1 | 494 | 445–447 | 1.793–2.098 | 1.789–2.024 |

Page projection alone retained a second primary lookup for presence.
With both lookups covered, the slowest of eight requests took
2.603–2.713 s versus 3.803–3.906 s. Cold traffic rose to 172.72–174.47 MB
from 152.28–152.83 MB. Cold RSS growth rose to 210.9–211.4 MiB from
175.3–175.4 MiB. First load took 0.511–1.317 s. Warm maxima were
49.5–50.4 ms versus 50.6–54.1 ms. The single-caller variant read
170.35 MB versus 137.55–137.61 MB. Its latency overlapped controls
and missed the one-second goal.

The presence series spent 24.09–24.73 s and 6,886–6,892 reads preparing
the image outside the wave. Native preparation took another 170–180 s.
Across both series all 144 cold and warm responses matched the scoped
ordered reference and projected pages. Warm waves issued zero device
reads. These DB trials exclude HTTP and concurrent recovery. A production
design would need bounded residency, invalidation and publication tied
to the authoritative primary read view.

#### Startup reader contention and retirement controls

Run `ANTFLY_BENCH_WRITE_STALL_TRACE=1 zig build antfly-storage-owner-source-test`
from `zig/`. For focused iterations, use `-Dstorage-owner-source-test-filter=`
with one of these substrings.

* `startup reconciliation keeps an admitted busy owner` exercises the
  former retirement decision after a shared inspection. The final peer
  starts closing the primary. Pausing that close makes a lone lookup
  exhaust the five-second transition budget with StorageBusy. The test
  checks that the lookup encountered closing and neither saturation nor
  a transient storage response. It repeats with a current descriptor and
  an actual promotion refusal due to a live peer. After release, the same
  transient primary still returns the acknowledged marker. A changed
  generation blocks promotion even with a peer present. An exact retry
  can promote and the idle owner can retire.
* `query joins cold owner recovery and reads its acknowledged document`
  first verifies successful tenant-scoped reads. The negative control
  holds eight opening callbacks and checks that the ninth request returns
  HTTP 503 with storage_read_temporarily_unavailable and Retry-After 1.
  A new request releases the borrowers only after observing saturation.
  The original eight reads and both tenant probes must then succeed while
  dense recovery remains paused. A failed consistency proof has a
  separate group-leader response.

For a failed admission, `antfly_stall_point_wait` reports the initial
and last wait reasons and counts encounters with a closing owner, full
borrower pool or transient opening read. Counts measure retries by one
lookup. The coordinator can already have completed the read barrier
before invoking the local storage lookup with stale consistency.
`retry_shared_owner` identifies a deferred publication that preserved an
exact shared owner. The next publication repeats the catalog and
descriptor checks. It cannot reuse a partially prepared generation.

In seven historical starts with 503s and paired replacement DB open
timestamps, the writer opened twice, 7.45–80.00 seconds apart. The
ten-503 start recorded a competing lease before the gap. The original
logs lack per-request closing counters. A second open alone cannot
identify the cause. In eight later traced diagnostic starts, all 648
public probes were correct despite 22 internal owner admission
timeouts. Neither injected failure identifies an individual historical
HTTP failure conclusively.

#### Matched HTTP trial on `bc16ec69f2`

The Linux aarch64 ReleaseFast executable had SHA-256
`26108012b7dba25bda987f8a73bdd942bd67692c6fedc664820d9b68a5f578ee`.
Both starts used a fresh writable overlay on the same retained lower
volume, 4 vCPUs, 8 GiB, the same deterministic plan
`fc8bea839cef84e266d70d77969b063f789afaa57369918656e82471b1462190`
and 32 sequential HTTP batches of 32 supplied vectors at write sync.
The active and replacement probes used scoped API keys. The batch
writer used administrator Basic authentication. No cache eviction or
per-container IOPS limit was set between runs. The second start could
reuse lower-file pages. This was a diagnostic pair, separate from the
300-IOPS scheduled 4-bit DB trials. Neither server used the test-only
projection image. The first run included five seconds of process-wide
major-fault sampling during replacement.

| Measurement | First | Repeat |
| --- | ---: | ---: |
| Acknowledged rows | 1,024 | 1,024 |
| Dispatch through final acknowledgement (s) | 13.85 | 8.84 |
| Acknowledged rows/s | 73.9 | 115.8 |
| Batch p95 / p99 / max (ms) | 753 / 1,018 / 1,018 | 830 / 1,176 / 1,176 |
| Verified active reads during writes | 27 | 17 |
| Verified active arrivals through convergence | 262/262 | 23/23 |
| Active arrival p95 / p99 / max (ms) | 155 / 1,310 / 2,310 | 154 / 155 / 155 |
| First targeted hit after last ack (s) | 100.37 | 0.61 |
| Applied reached target after last ack (s) | 112.45 | 0.74 |
| Broad rank one after last ack (s) | 117.40 | 2.71 |
| Slowest broad replacement lookup (s) | 64.37 | 1.14 |
| Lower device reads after ack through completion | 21,620 | 634 |
| Lower device MB in that window | 320.52 | 11.99 |
| Restart to first correct authorized document (s) | 1.92 | 1.96 |

Both processes advanced from 9078 to 9110/9110 before restart with
zero skipped arrivals, query errors or observed scope violations.
The probes checked one known-positive active hit throughout. Ordinary
misses before replacement visibility count toward freshness latency.
Both failed the 500 ms batch p95 gate. Only the repeat met the
2 s targeted and 10 s sequence and broad gates. On restart, two and
five transport attempts respectively preceded the first correct read.
After that read each start passed 252 checks over twelve seconds.
Both tenants saw the expected page and tenant for their own key and
404 for foreign and absent keys in both consistency modes. Neither
run recorded a shared-owner retention event, so these outcomes cannot
establish a causal effect of the new retirement rule.

The first start spent 106.13 s opening 3,072 source-vector blocks,
versus 0.030 s on repeat. A maintenance open had already hit its
deadline. Applying the 1,024-row dense replay window took 91.09 s
versus 0.182 s. The first broad request spent 64.36 s inside kernel
query execution. During a five-second sample, 162 of 170 process
major faults mapped to posting files and eight to vector blocks.
This sample includes concurrent replay and cannot allocate those
faults to a single query. The first run had thirteen apply waits over
200 ms, all with one shared reader observed at queue time. Its slowest
write waited 872 ms for apply. The two slowest repeat writes spent
731 and 1,067 ms respectively in the source WAL sync interval. The
identity of the shared reader remains unverified.

#### Cold source-vector admission

From `zig/`, run the local negative controls with

```sh
zig test -lc --test-filter 'metadata admission fences' \
  --dep vector_block -Mroot=pkg/antfly-embedded/src/storage/vector_admission_bench.zig \
  --dep antfly_hash -Mvector_block=lib/vectorindex/src/vector_block.zig \
  -Mantfly_hash=lib/hash/src/mod.zig
```

For the retained Linux fixture replace the filter with
`'source block admission'` and add `-target aarch64-linux-musl -Ofast
-fstrip --test-no-exec -femit-bin=/tmp/af-block-admit`. Set
`ANTFLY_BENCH_BLOCK_DIR` to the read-only source-vectors directory,
`ANTFLY_BENCH_DENSE_IO_DEVICE` to the cgroup device and
`ANTFLY_BENCH_WAVE_RSS=1`. Use a private writable working directory on
the same device for the temporary metadata image. The image contains
private source keys. Allow at least one descriptor per block plus 32.
The fixture caps each native file at 16 MiB and the image at 256 MiB.

The control opens the reader on the original mappings. The candidate
reads a sequential image in chunks of up to 1 MiB. It checks each
block's SHA-256 against the in-memory preparation record and scatters
its header, key spans, index and footer into one reusable scratch
buffer per recovery lane. This accommodates interleaved keys. Both
paths validate the resulting view with the ordinary vector block
reader, check generation, shard, covered sequence and admission CRC,
and compare a sampled vector location per nonempty vector block.
After timing, the fixture verifies those payloads against the native
files. No scratch reader is retained. The local test exercises both
key layouts, tombstones, a changed generation, a damaged image and
a damaged native payload.

The same Linux executable built on both branches (SHA-256
`ef54790e4c0520de149775accb7765ce7a9198c979f87daf6d92986c548bf7f9`).
The 4-vCPU, 8-GiB VM capped device reads at 300 IOPS. Directory
enumeration, file opens, mapping and image preparation together took
2.001 s with zero device reads from an already cached source. Each
subsequent cold pass verified eviction of 911,354 pages across the
3,072 files (3,582,711,144 bytes) and image (143,962,496 bytes).
Warm validation immediately followed each cold pass.

| Layout | Cold s | Reads | Device MB | Warm ms |
| --- | ---: | ---: | ---: | ---: |
| Native | 61.898 | 8,183 | 880.70 | 9.61 |
| Sequential | 1.269 | 197 | 143.97 | 113.18 |
| Sequential | 0.738 | 196 | 143.97 | 110.90 |
| Native | 59.662 | 8,183 | 880.70 | 7.82 |

All four warm passes issued zero device reads. All 3,072 sampled
payloads verified. The process retained the same image buffer in both
arms. RSS after eviction was about 148 MiB and lifetime peak RSS
including preparation was 634 MiB. Warm sequential validation still
copies and authenticates the image. Its extra cost argues for reusing
validated metadata within a pinned generation.

This isolates validation on existing mappings. The experiment excludes
manifest and WAL processing, live query execution and publication.
A new image built by scanning cold blocks would still pay the native
read cost. A serving implementation would need to emit metadata at
generation build time, bind it to the manifest, preserve lazy payload
checks and retain a verified native fallback. No production format or
readiness behavior changed.

#### Lookups through a retained metadata view

The current fixture uses the same commands as the admission experiment.
To reproduce the earlier scratch-buffer run, use `0f8c0f9745` on main or
`88c9ea7fb3` on v0.3.x. The new binary on both branches had SHA-256
`db39b2f2e38073de1d9fd16dcc2961fb495ec682be6a1f92f7726950f4af421c`.

The compact reader borrows the native mapping for payloads and the
sequential image for keys and indexes. It keeps the original index
and footer bytes. Key offsets in the image must form an exact contiguous
partition in index order. Admission checks the original key CRCs,
hashes, order, shard, native offsets, sequence, generation and descriptor
checksum. The fixture also checks each image slice against a SHA-256
digest retained since preparation. The native control uses the same
reader code with no auxiliary slice.

Preparation took 1.899 s with a cached source. The new image used
139,473,268 bytes. Each cold pass verified eviction of 910,258 pages.
The VM, read limit and trial order were unchanged. Each admission was
followed by a separately timed scan of all 1,122,307 identities,
resolving each key at its sequence and revision. The scan checks each
returned vector row against its original index position.

| Layout | Cold s | Reads | Device MB | Warm ms | Lookup after cold admission (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Native | 62.461 | 8,183 | 880.70 | 8.91 | 18.67 |
| Compact | 1.601 | 187 | 139.48 | 109.63 | 18.22 |
| Compact | 0.716 | 186 | 139.48 | 109.61 | 18.07 |
| Native | 59.179 | 8,183 | 880.70 | 8.99 | 18.92 |

All eight scans and all four warm admissions issued zero device reads.
The last phase used compact readers to retrieve one live vector per
block, checking all 3,072 payload CRCs and native byte addresses.
Cold RSS after admission was 134 MiB for compact and 620 MiB for native.
Both arms retained the same anonymous image buffer. The native RSS
increase came from file-backed pages. The warm compact arm rereads,
hashes and validates the whole image on every open. The per-row scan
reuses the admitted reader. These measurements do not include publishing
the image with a new generation or serving overlapping HTTP queries.
The ordinary store still opens native files.

#### Source checkpoint metadata and cold reopen

Set `ANTFLY_EXPERIMENT_VECTOR_METADATA=1` on a native source store to
write optional per-generation metadata after snapshot checkpoints.
The default remains off. After CURRENT commits and the writer fence
opens, the checkpoint still owns its staged block leases. It writes
an atomic cache from those leases. Failure leaves the committed
checkpoint intact. A writer reaching the WAL hard cap can still wait
for the builder reservation. This path does not retrofit previously
published checkpoints or build caches on read-only opens.

The mapped recovery path starts at 64 blocks. It validates the image
digest and matches each active shard to the mapped file's device,
inode and change timestamp before checking native descriptor fields
and CRCs. A copy on a different filesystem can therefore fall back to
native validation. The cache accelerates admission under the existing
immutable-file contract. It does not scrub dormant native metadata
pages for bit rot. Payload checks remain lazy. Each block lease pins
its image, including across WAL successors. Removing the last shard
retires the directory. Startup cleanup can remove orphan cache files.
Limits are 16 MiB per image and 192 MiB per opening catalog. Multiple
catalogs can coexist. These are experimental limits, without a global
eviction policy.

Run `zig build antfly-cold-storage-test` for the forced directory and
native controls. The metadata publication test appends a vector at
the cache write boundary and injects NoSpaceLeft at the next one.
Reopening must recover all 512 original vectors and the suffix. The
mapped block test checks corruption, inode replacement, stale file
reclamation and the old generation's contents after cutover.

For Linux, build `zig build install-retained-split-bench --release=fast`.
Use a stopped, read-only source-vectors mount as the absolute
`ANTFLY_BENCH_BLOCK_DIR` and set `ANTFLY_BENCH_DENSE_IO_DEVICE` to the
cgroup device. Leave the experiment flag unset. The test toggles it
internally. Run the following from an empty private directory on the
same device. Allow at least 200 MiB for temporary cache images.

```sh
/path/to/retained-split-bench --test-filter 'compact source reopen' --require-no-skips
```

The fixture links the unchanged manifest, WAL and blocks into scratch.
Only scratch receives metadata. The two paths open the same scratch
root, including link traversal. Each cold pass verifies eviction of
all native block and image pages. The manifest, WAL and filesystem
metadata may remain cached. Timings include read-only store open and
source segment catalog preparation. The key scan follows separately.

On the 4-vCPU, 8-GiB Linux VM at 300 read IOPS the retained source
contained 3,072 blocks and 1,122,307 rows. The 24 images occupied
139,597,108 bytes. The first harness attempt counted only regular
files in scratch and stopped before timing. The corrected harness
enumerated 3,096 paths from the manifest and image outputs, verifying
910,292 nonresident pages before each cold open.

The first comparison checked the cache digest through sequentially
advised mappings. SHA-256 of the benchmark was
`dc0c2f2af2e1e4a42f4ef7ae90f2f22ebc7dc6cb8e715de069d9e94aca312bd0`.
Preparation took 3.50 s with one device read. Each trial used native,
compact, compact, native order. Native opens took 58.36–64.38 s
(8,183 reads, 880.70 MB) and compact opens took 3.60–3.68 s
(1,077 reads, 139.62 MB). Warm opens took 63–68 and 367–369 ms
respectively.

The current Linux path checks residency for images of at least 256 KiB.
For a cold image it hashes bounded positional reads using one reusable
1 MiB buffer per opening catalog. The mapping remains pinned for
subsequent lookups. A resident image uses the mapped digest path.
The v0.3.x executable's SHA-256 was
`a9b17e28da837b06ee452632fde59e709b0058f782c26fce74a5cf036d914f75`.
Preparation took 4.35 s with zero device reads.

| Open mode | Cold s | Reads | Device MB | Warm ms |
| --- | ---: | ---: | ---: | ---: |
| Native | 62.727 | 8,183 | 880.70 | 58.84 |
| Compact | 1.176 | 229 | 139.62 | 371.61 |
| Compact | 0.782 | 221 | 139.62 | 369.98 |
| Native | 58.770 | 8,183 | 880.70 | 61.87 |

All eight subsequent identity scans verified all 1,122,307 row
locations and issued zero additional reads. Both compact cold opens
beat both native controls on reads and time. The warm regression
remains. Each independent reopen rechecks every image. Existing
reader clones share the verified catalog. This test covers source
storage recovery in isolation. It excludes startup of the public
server, active replacement, posting traversal, projection and ranking.

For an offline bounded server trial, `ANTFLY_BENCH_METADATA_EXPORT`
selects a separate preparation mode in the compact source reopen test.
Supply a new absolute directory name on private storage. The test
refuses an existing directory. It generates only cache images, verifies
eviction and exits before the timed opens. Keep the source mount and
native file identities stable when installing these images on a stopped
disposable overlay. Do not install them in the original corpus.
Enable `ANTFLY_DB_OPEN_PROFILE=1` on the server. Compare `compact_blocks`
with the total block count on the initial writable source open.
`compact_bytes` counts the aggregate image slices actually admitted,
excluding framing. Record partial coverage explicitly, including any
fallback on restart.

#### Bounded HTTP comparison on `be32b3c7bb`

The Linux aarch64 ReleaseFast server had SHA-256
`c0816d03b81265199211a5131169421f307cdfccf181c8fd56f0c9a76be275b5`.
Repeat the plan and authentication setup of the `bc16ec69f2` HTTP
trial on four fresh overlays in the order below. Keep the original
lower files read-only. Prepare the same 24 metadata images in each
overlay and set `ANTFLY_EXPERIMENT_VECTOR_METADATA` to 0 for native
and 1 for compact. Check all 910,292 source block and image pages
are nonresident before each start. Other files and host caches remain
uncontrolled. The VM has 4 vCPUs and 8 GiB, with no per-container
IOPS limit. Each initial compact open admitted 3,072 of 3,072 blocks
and 139,473,268 image bytes. Neither native open used an image.

| Arm | Offline preparation s | Initial block open s | Restart block open s | Restart to authorized document s |
| --- | ---: | ---: | ---: | ---: |
| Native | 65.35 | 81.845 | 0.032 | 1.605 |
| Compact | 2.72 | 8.151 | 0.389 | 1.761 |
| Compact | 72.99 | 0.426 | 0.368 | 1.731 |
| Native | 6.71 | 64.912 | 0.041 | 1.650 |

Offline preparation ran before eviction in every arm to control
the file set. It incurred 8,183, 0, 9,444 and 0 device reads
respectively. A native deployment needs no such preparation.
The block timer covers only the source catalog. The restart reused
guest pages. These observations do not establish faster public
readiness or a fixed cold-open speedup.

Each process acknowledged 32 batches of 32 rows at write sync.
The active probe checked a known positive on a separate serving
table at two arrivals per second. The replacement probes measured
elapsed time from final acknowledgement. Polls run independently,
so broad rank one can precede observation of the final sequence.

| Arm | Rows/s | Write p95 / max ms | Active successes / scheduled | Active p95 / p99 / max ms | Targeted s | Caught up s | Broad rank one s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Native | 92.0 | 884 / 1,059 | 57/57 | 155 / 871 / 871 | 16.61 | 17.12 | 17.51 |
| Compact | 112.3 | 931 / 1,089 | 54/54 | 153 / 244 / 244 | 16.51 | 17.89 | 17.91 |
| Compact | 154.9 | 393 / 541 | 46/46 | 151 / 153 / 153 | 16.34 | 16.42 | 16.35 |
| Native | 117.2 | 586 / 975 | 47/47 | 154 / 156 / 156 | 14.52 | 15.16 | 15.12 |

All four processes reached 9110/9110 from 9078 before restart.
The active checks verified identity, tenant and projection on all
204 arrivals, including 70 during writes. There were no skips,
replacement probe errors or observed scope violations. Each restart
passed 252 post-readiness probes over 12 seconds using two tenant
identities, both consistency modes, owned documents, foreign keys
and absent keys. Only the second compact run met the 500 ms write
p95 target. All four missed the 2 s targeted and 10 s convergence
and broad-rank targets.

| Arm | Post-ack device reads | Replay apply s | Find leaf s | Split leaf s | Split vector load s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Native | 3,000 | 14.385 | 7.104 | 7.000 | 6.991 |
| Compact | 3,530 | 15.985 | 0.091 | 15.390 | 15.382 |
| Compact | 4,476 | 9.230 | 0.057 | 8.950 | 8.942 |
| Native | 3,396 | 13.697 | 6.739 | 6.599 | 6.591 |

Device counts span final acknowledgement through probe completion
for the server cgroup. They include other activity. Replay timers
cover the derived batch and can overlap foreground writes. Vector
load is nested within split time. Compact metadata reduced cold
source open time in both trials, but neither compact run beat both
controls on visibility. Both compact runs spent over 96% of replay
apply time loading split vectors. A useful next control would replay
the same split membership and payload locations with bounded grouped
reads, checking every exact vector and the resulting partitions.

#### Split payload capture and isolated replay

In all four `be32b3c7bb` processes the matrix loader accepted eight
generation lookups and read 1,334 vectors without fallback. Native
location resolution took 4.7–7.5 ms. Native payload reads took
6.51–14.52 s despite 73–75 adaptive advice windows. The earlier
834-member plan sampled identities independently of the split.
Use a separate untimed run to recover the actual ordered loads.

1. On a private disposable copy, enable `ANTFLY_BENCH_METRICS=1` and
   `ANTFLY_BENCH_SPLIT_CAPTURE=1` together for the 1,024-write trial.
   Keep the logs private. They contain linkable artifact-key digests.
   Verify the matrix summary has eight attempts, zero rejections,
   1,334 generation vectors and zero fallbacks for a single replay.
2. Run `python3 scripts/bench/passage_split_capture.py TABLE LOG PLAN`
   against the stopped original table directory, with Python 3.12.
   The output must be a new private file. The reader checks the load
   sequence, resolves the keys against native records and hashes the
   exact source bytes. Never publish the plan, which contains raw keys.
3. Use the retained split binary with `ANTFLY_BENCH_SPLIT_PLAN`,
   `ANTFLY_BENCH_SPLIT_TABLE`, `ANTFLY_BENCH_DENSE_IO_DEVICE`,
   `ANTFLY_BENCH_SPLIT_MEMBERSHIP=admission`,
   `ANTFLY_BENCH_SPLIT_LOCATIONS_READY=1` and
   `ANTFLY_BENCH_SPLIT_PREFETCH=series`. The binary opens once,
   retaining locations across four cold/warm pairs. It verifies
   eviction before every cold arm and checks all matrix slots after
   each pass. Set `ANTFLY_BENCH_WAVE_RSS=1` for memory snapshots.
   Only payload I/O and decoding are in scope. This replay excludes
   partitioning, concurrent recovery, publication and HTTP.

The control uses the production cold detector with 16-vector advice.
The wide experiment uses that detector, then advises remaining entries
in the current 64-vector wave and subsequent waves of that same load.
Both retain the same physical sorting and the same destination slots.

A preliminary 834-member replay used four separate processes on the
4-vCPU, 8-GiB VM without a container read limit. In control, wide,
wide, control order the cold passes took 5.418, 5.352, 5.277 and
4.822 s. The controls issued 856 device reads each. Wider windows
issued 839 each. All transferred 5,918,720 bytes and verified all
834 vectors. Warm repeats took 0.83–1.15 ms with zero device reads.
The time difference was within control variation. Keep the wider
policy experimental.

#### Actual eight-load receipt on `16b96c54e3`

The Linux ReleaseFast server (SHA-256
`62c9e2fe464979c0aa98e7856eb823fab9d16b0790e5b58b7439ee5c36c264ca`)
ran the compact HTTP arm once with member logging. Treat this as a
capture. The extra log traffic prevents a clean timing comparison.
All 1,024 writes acknowledged. The process advanced from 9078 to
9110/9110 before restart. Targeted visibility, broad rank one and
observed convergence took 12.15, 12.66 and 13.62 s after the final
acknowledgement. The scheduler recorded 41 successes and one late
skip on the last arrival. No issued read failed or violated scope.
All 264 post-readiness checks passed. This misses both the zero-skip
and freshness gates.

All eight generation lookups succeeded with no fallback. The loads
contained 167, 163, 168, 168, 168, 166, 166 and 168 vectors. Location
resolution took 5.08 ms, payload loading 10.28 s. The independent
reader found 160 reference keys in the committed active WAL beyond
the manifest byte count. It checks the complete file, rejecting
partial frames, bad CRCs or an uncommitted tail. The payload layer
had 106 WAL and 1,228 mapped positions. These counts measure
different layers. There were 581 distinct payload digests.

On the 4-vCPU, 8-GiB VM the repeated in-process control verified
932,254 guest pages nonresident before each cold arm. The host cache
was uncontrolled. Without a device cap, the first and last controls
took 65.8 and 17.5 ms for the same 1,331 reads. The following
comparisons use a 300 read IOPS limit on the lower device. The
baseline includes the production adaptive advice policy.

| Mode | Device reads | Bytes | Cold payload pass s |
| --- | ---: | ---: | ---: |
| Control | 1,331 | 8,761,344 | 4.410 |
| Wide | 1,280 | 8,761,344 | 4.217 |
| Wide | 1,280 | 8,761,344 | 4.114 |
| Control | 1,331 | 8,761,344 | 4.428 |

The wider policy reduced reads by 3.8%. Warm passes took 2.2–3.0 ms
and issued zero reads. The capped fixture reproduces multi-second
payload delay. It does not explain the full 10.28 s server observation.

Set `ANTFLY_BENCH_SPLIT_PREFETCH=share_series` for a second comparison
using the production advice width throughout. Before eviction the
fixture groups actual payloads by SHA-256 and compares all bytes with
the representative. It prefers resident WAL values. Only the middle
two trials use these slots. Every pass validates every decoded matrix
destination against the independent plan. The representative map
uses future requests from all eight loads and remains test-only.

| Mode | Device reads | Bytes | Cold s | Warm ms | RSS after cold KiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Control | 1,331 | 8,761,344 | 4.364 | 2.92 | 26,516 |
| Shared | 534 | 3,407,872 | 1.725 | 1.95 | 21,300 |
| Shared | 534 | 3,407,872 | 1.621 | 2.06 | 21,248 |
| Control | 1,331 | 8,761,344 | 4.427 | 2.99 | 26,484 |

All warm passes issued zero reads. Grouping cost 21.45 ms with
already resident payloads and zero device reads. The process peak
including shard opening was 750,592 KiB. The measured 60% reduction
in reads requires representatives to be available when the split
starts. Building them on demand from cold vectors would incur
the very reads the experiment avoids. A production trial should
construct verified representatives on the write or checkpoint path,
bind their lifetime to the data generation, and charge preparation
and reopening separately. No production read policy changes here.

#### Checkpoint representatives without a future request list

With both `ANTFLY_EXPERIMENT_VECTOR_METADATA=1` and
`ANTFLY_EXPERIMENT_SOURCE_SHARING=1`, the optional cache writer
records a shard and one-based row for identical float32 vectors in
the same generation. It runs after checkpoint publication, outside
writer admission, while still holding the checkpoint builder
reservation. The lookup table holds up to 131,072 distinct checksum
entries. A CRC match requires byte comparison before an alias is
written. The metadata digest covers the representatives. Oversized
images retry without aliases. Older readers ignore the new cache
version and can still open the original native blocks.

After normal visibility resolution, both files must share the same
admitted directory lease. Compaction can remove the representative,
in which case the original payload remains usable. Reads preserve
the logical revision and sequence and verify the selected payload.
WAL locations stay unchanged. Enable benchmark metrics and inspect
`native_redirects` in the dense matrix summary to confirm use after
reopening. Existing mappings do not switch directories in place.

Use `ANTFLY_BENCH_SPLIT_PREFETCH=checkpoint_series` with the same
private plan and location flags as above. The test constructs complete
images in a temporary directory over read-only source files, evicts
the images and reopens them before resolving any requested locations.
Both arms retain the images and pre-resolve the original rows.
Only the middle two passes consult the representative directory
during timing. Each pass checks all 1,334 destination vectors.

The main Linux standalone executable (SHA-256
`1ee9cf0aeb568bf4c87b8d914c2c87e7246833d3acc0c721a2708fed9708db80`)
ran on the same VM at 300 read IOPS before the server counter was
added. It admitted all 3,072 source blocks. The 1,228 mapped inputs
contained 475 distinct float32 payloads, or 496 when counted separately
in each generation. Restricting sharing to each file would leave 1,202.

| Mode | Redirects | Reads | Bytes | Cold s | Warm ms | RSS after cold KiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Control | 0 | 1,331 | 8,761,344 | 4.347 | 1.28 | 171,980 |
| Checkpoint | 736 | 555 | 3,592,192 | 1.843 | 2.73 | 166,888 |
| Checkpoint | 736 | 552 | 3,592,192 | 1.708 | 2.61 | 166,908 |
| Control | 0 | 1,319 | 8,761,344 | 4.316 | 2.95 | 171,976 |

All warm passes issued zero reads. Time ranges overlapped when warm.
The complete offline retrofit took 145.88 s and 26,883 reads
(2,702,249,984 bytes), including writing and evicting the images.
Images grew from 139,597,108 to 148,587,852 bytes. Source reopening
took 2.04 s. Peak RSS including preparation reached 3,730,348 KiB.
The retrofit starts with the original catalog open. It differs from
building one incremental checkpoint at a time. The split results
exclude foreground writes, partitioning, publication and HTTP.

#### Incremental source checkpoint cost

For new source checkpoints the optional writer collects byte matches
from the float32 output page before flushing it, including during
base rewrites, resharding and WAL delta merges. It retains up to 256
initial distinct samples. The first two distinct samples that repeat
earn eight slots each. Starting at three distinct repeats, the limit
becomes 256 plus 128 slots per distinct repeated sample. Further hits
on the same sample add no growth credit. The limits are
65,536 samples and 131,072 matches per builder. The process-wide 96 MiB
scratch cap includes sample copies, hash buckets, sparse hit lists and
overlapping allocations during growth. Each allocation is rounded up
to 64 bytes plus 64 bytes of overhead. This is an admission estimate,
not a limit on process RSS. Sampling leaves 8 MiB for list growth.
The collector stops hashing if fewer than 32 matches occur in the first
2,048 live vectors. A generation qualifies only if at least one in 64
rows matched and the matched payload bytes cover twice the estimated
extra directory size. This estimates potential reuse before query traffic.

The writer releases samples before validating staged files. It attaches
a private, immutable row directory to the validated blocks before taking
the publication fence. New readers can use sharing immediately. The
optional disk image is written after publication. The 192 MiB catalog
and 384 MiB process limits charge live directory payloads and reopened
image mappings until their last reference is released. When a reservation
fails, native blocks remain authoritative. Restored snapshots also work
without images. Explicitly set both `ANTFLY_EXPERIMENT_VECTOR_METADATA=1`
and `ANTFLY_EXPERIMENT_SOURCE_SHARING=1` to experiment. Setting the second
to zero disables redirects while retaining compact metadata.

With `ANTFLY_BENCH_METRICS=1`, `antfly_bench_source_sharing` reports
observed rows, matches, matched bytes, attached directory bytes, charged
scratch peak, pressure, early stop, sampling failure, directory binding
time and sidecar construction time. The timings exclude hashing during
encoding. Compare total checkpoint duration and ingestion separately.

The initial 8 MiB prototype was used for the incremental timings below.
Build `install-source-vector-checkpoint-bench` on Linux and select
`--suite-filter 'source checkpoint foreground write latency benchmark incremental payload sharing' --require-no-skips`.
Set `ANTFLY_BENCH_INCREMENTAL_SHARING=1` and point
`ANTFLY_BENCH_DENSE_IO_DEVICE` at the lower device. Leave sharing
flags unset. The test controls image version internally. Each trial
writes 8,192 distinct references in batches of 128 before starting
the timer. It times one online append-only WAL checkpoint, then closes,
reopens and verifies every artifact and the number of redirects.
No concurrent workers or per-container device limits were configured.

On the 4-vCPU, 8-GiB VM the standalone binary had SHA-256
`76d3639e2d7574f5be1312c7d1e8550cd501edaa295993eecdd4f3b5ee6e4b21`.
Each row below uses control, streaming, streaming, control order.

| Distinct 768-D payloads | Control s | Streaming s | Control image bytes | Streaming image bytes | Redirects |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 8,192 | 1.774 / 1.359 | 1.675 / 1.281 | 1,033,768 | 1,033,768 | 0 |
| 64 | 1.763 / 1.300 | 1.255 / 1.490 | 1,033,768 | 1,099,816 | 8,128 |

All eight trials wrote 26,161,664 native block bytes and recorded
zero physical device reads during the timed checkpoint. This includes
the existing readback verification of recently written pages, which
can be served by the guest cache. The timing ranges overlap. These
two trials per arm cannot bound overhead under memory pressure or
concurrent serving.

### Sampling coverage in retained writer order

Select `ANTFLY_BENCH_SPLIT_PREFETCH=writer_series` in the retained split
fixture. It feeds the streaming collector from immutable blocks in
generation, shard and row order, then compares the resulting image
with redirects disabled and enabled in control, enabled, enabled,
control order. This offline replay measures coverage and load cost.
Its build time includes rereading the source files. The live writer
takes those bytes from the encoder. Neither experiment measures HTTP
latency.

The same eight captured loads on the 300-read/s VM verified all
1,334 vectors on every pass. Results below are from two cold trials
per arm. The warm runs issued zero physical reads.

| Sampling | Redirects | Cold reads | Cold bytes | Cold seconds | Warm ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| 8 MiB control | 0 | 1,331 | 8,761,344 | 4.357 / 4.410 | 2.95 / 2.81 |
| 8 MiB per builder | 169 | 1,156 | 7,602,176 | 3.717 / 3.821 | 2.99 / 2.94 |
| 96 MiB control | 0 | 1,331 | 8,761,344 | 4.336 / 4.311 | 2.75 / 2.87 |
| 96 MiB shared | 638 | 648 | 4,272,128 | 2.110 / 2.125 | 2.58 / 2.40 |

Both streaming variants generated 148,584,156 image bytes. Offline
construction took 90.05 and 84.65 seconds respectively. Opening took
555 and 547 ms. The larger budget recovered 638 of the exhaustive
scan's 736 redirects. Concurrent builders may capture fewer matches.
The budget is experimental. Test checkpoint overhead with a large
mixed-cardinality stream under concurrent serving before enabling it
by default.

The respective Linux benchmark SHA-256 digests were
`91b06e8be73d6cefa4081c4525230f11cb6bc8f361b71e3f56ac69c936abbfb7`
and `0bf4ee142b642a8a13e49e88ec73d2d11f67de1ba5a0cbd4774736bc7071c0fe`.

### Mixed incremental checkpoint at the shared budget

The incremental suite also exercises one 65,536-row generation with
49,152 singletons and 16,384 rows cycling through 64 hot values.
The fixture sets a 256 MiB WAL admission threshold and checks that no
checkpoint ran before timing. Production admission is unchanged.
On the same VM, with standalone binary SHA-256
`6aae4996242a49d052de14d8c2571563eeae592cd9b20e0179cd021fceb734d6`,
all four trials reopened and verified every artifact.

| Arm in run order | Seconds | Native bytes | Image bytes | Device reads | Redirects |
| --- | ---: | ---: | ---: | ---: | ---: |
| Control | 5.738 | 209,203,712 | 8,144,424 | 0 | 0 |
| Streaming | 3.818 | 209,203,712 | 8,669,224 | 0 | 16,320 |
| Streaming | 4.507 | 209,203,712 | 8,669,224 | 8 | 16,320 |
| Control | 2.922 | 209,203,712 | 8,144,424 | 0 | 0 |

The eight lower-device reads totaled 32 KiB. Device counters are
system-wide. These trials show no bulk reread of the native generation.
Timing variation exceeds the difference between arms. This fixture
uses a single builder without concurrent serving or memory pressure.

### Synthetic HTTP comparison of live payload sharing

Use Python 3.11+ in an isolated Linux VM with a disposable path on a
block device. The server binds to loopback with authentication disabled.
This tests filtered cohort membership. The separate two-key retained
replay is still required for tenant authorization. The script writes
synthetic vectors through the public API and never retrofits metadata.

```sh
python3 scripts/bench/passage_sharing.py --binary "$candidate" \
  --legacy "$v1_reader" --cold --distribution duplicate --output "$trial"
```

Use a fresh output directory for each of `unique`, `mixed` and `duplicate`.
Repeat with the same cgroup memory limits across all arms and record
`memory.events` to distinguish actual reclaim from an unused limit.
Pass `--require-pressure` in an isolated cgroup v2 with a finite
`memory.high`. Each trial must increment the high counter under the same
limits, without an OOM. See each arm's `pressure.json` for the event delta.
The harness runs control, enabled, enabled, control. It records every
acknowledgment, during-build reads, replacement convergence, restart
probes and post-restart document/vector checks. The comparison rejects
a 5% or larger median regression in throughput, warm or concurrent read
p95, write p95 or either document or dense restart time. Two runs per
arm are a screening test, not a confidence interval.

On the first enabled database, `--cold` evicts only immutable vector
blocks while stopped, checks residency, then alternates read settings
in the same four-arm order. Eight simultaneous HTTP requests use the
same filtered inputs. Ordered hit IDs must agree across cold and warm
waves. For duplicate-heavy inputs, both enabled trials must beat both
controls in wave time, slowest caller, device reads and combined open
plus cold reads. Counters include other traffic on the same device.
The separate frozen scheduled workload remains the latency gate for
the retained corpus. `--legacy` exercises a candidate, older reader,
candidate sequence against that same database. It verifies stored
payloads and ordered results after each change.

### Live checkpoint reader, before the first reopen

Linux binary SHA-256
`0c4c2956e2724af3966ec6ce6d4e1cd7acb2ac94948bc78a1320cd55998e7db0`
ran the incremental suite with a 1,536 MiB cgroup, no swap and a 300
reads/s limit on the lower device. A fresh logical reference map pointed
at each newly published source snapshot. The fixture verified eviction
of every immutable source block page and made 1,334 deterministic
lookups through `locateMatrixPayload` and `viewExact`. Every returned
version and payload was checked, followed by two warm repeats, a full
scan and artifact verification after reopening. The numbers below
measure serial storage access, excluding HBC traversal and HTTP.

| Distribution | Control reads | Enabled reads | Control cold s | Enabled cold s | Control checkpoint s | Enabled checkpoint s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 8,192 unique | 2,448 | 2,448 | 8.109 / 8.114 | 8.109 / 8.114 | 1.403 / 1.096 | 0.907 / 1.104 |
| 8,192 rows, 64 values | 2,443 | 474 | 8.112 / 8.114 | 1.527 / 1.528 | 1.302 / 0.903 | 0.831 / 0.875 |
| 65,536 mixed | 4,128 | 3,651 | 13.714 / 13.719 | 12.119 / 12.121 | 4.962 / 3.379 | 3.746 / 4.563 |

These measurements predate the distinct-sample growth limit.
On both mixed trials scratch pressure stopped further dictionary
growth at 92,565,824 charged bytes. The writer retained 16,320 matches
and installed 524,288 directory bytes. The unique workload used 815,744
peak charged bytes and no directory. The first warm unique passes took
9.25 and 10.64 ms with sharing enabled versus 9.00 and 8.04 ms in
controls. The second passes took 4.53 and 5.95 ms versus 5.56 and
4.46 ms. These are totals for the 1,334 lookups. They cannot establish
the warm p95 gate. No warm pass issued a lower-device read.

### Streaming HTTP comparison with distinct-sample growth

The v0.3.x ReleaseFast Linux arm64 server at `a285d026c7` had SHA-256
`62e8cde29a9da5131d06aa9e30607d49e836a86714d1f04d46ffd339bb032faf`.
Use the synthetic command above with `--preload 8192 --rows 24576
--require-pressure` for each distribution. The VM had four vCPUs and
8 GiB of RAM. The entire series shared a cgroup with 768 MiB memory.high,
4 GiB memory.max and no swap. Each arm reported reclaim events.
No device rate limit applied during ingestion. The earlier 512 MiB
diagnostics included timeouts with sharing both on and off. A full
backing image interrupted that campaign. Those runs are excluded here.

Each cell below gives control and enabled medians, two observations per
setting. The two control trials bracketed the enabled trials. Reclaim,
checkpoint timing and other activity varied between trials. These
measurements can reject rollout without establishing how much of the
variation was caused by sampling.

| Input | Rows/s | Write p95 ms | Serving-only p95 ms | Concurrent p95 ms | Document ready ms | Dense ready ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Duplicate | 1,775 / 1,469 | 162 / 248 | 19.4 / 21.0 | 249 / 1,133 | 1,295 / 1,197 | 1,554 / 1,205 |
| Mixed | 1,945 / 1,693 | 134 / 151 | 21.1 / 17.8 | 316 / 1,454 | 1,391 / 658 | 1,090 / 631 |
| Unique | 1,957 / 1,802 | 153 / 164 | 20.3 / 19.7 | 534 / 1,071 | 855 / 893 | 887 / 890 |

All 12 trials verified 40,960 documents and their vectors each after
restart. All 384 serving-only and 365 concurrent scheduled requests
completed without errors or skips. Each replacement reached rank one
in the original process. All three candidate / AFVMETA1 reader /
candidate round trips preserved the sampled payloads and ordered IDs.
The unique runs emitted no representative directory. An 8,192-row
mixed checkpoint kept 1,976 matches with 2,501,760 charged scratch bytes,
down from 19,736,448 with frequency-based growth. Sharing remains opt-in.
All three distributions missed the throughput and write p95 thresholds.

On the duplicate database, the uncapped controls issued 588 and 589
cold reads versus 33 and 37 with redirects. Wave times overlapped
(20.79 and 17.78 ms versus 18.90 and 26.54 ms). In a separate sensitivity
test at 300 read IOPS on the parent device, the same streaming-built
database gave the following results. These are eight simultaneous
requests with only vector blocks evicted. They exclude opening time.
The counter for opening plus cold reads includes startup.

| Mode in run order | Cold reads | Open plus cold reads | Cold wave ms | Slowest ms | Warm wave ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Disabled | 847 | 1,291 | 2,873 | 2,872 | 29.2 |
| Enabled | 88 | 251 | 216 | 215 | 14.9 |
| Enabled | 87 | 267 | 302 | 300 | 23.5 |
| Disabled | 624 | 804 | 2,089 | 2,087 | 28.4 |

To repeat only this sensitivity test, use the stopped first enabled
synthetic database on the same Linux filesystem. Run from
`scripts/bench` under the desired cgroup I/O limit, verify `io.max`
for its parent block device and supply absolute paths. Reopening the
disposable database can update its files.

```sh
python3 - "$candidate" "$trial/1" <<'PY'
from pathlib import Path
from types import SimpleNamespace
import json, sys
from passage_sharing import ARMS, cold_gate, cold_trial, digest
root = Path(sys.argv[2])
data = json.loads((root / "summary.json").read_text())
args = SimpleNamespace(binary=Path(sys.argv[1]), port=19836, timeout=180,
                       preload=data["preload_per_table"])
assert data["complete"] and data["binary_sha256"] == digest(args.binary)
assert data["source_sharing"] == "1" and data["payload_distribution"] == "duplicate"
runs = [cold_trial(root, args, arm) for arm in ARMS]
print(json.dumps(runs, indent=2))
assert cold_gate(runs)
PY
```

### Retained two-tenant diagnostic on the same binary

The preexisting serving generation used retrofitted metadata in this
separate bounded diagnostic. Each arm loaded the same 1,334 vectors
in eight batches with zero fallback. Enabled arms redirected 736 each.
All four arms acknowledged 32 writes of 32 rows, converged without a
restart and returned the final witness at rank one. Scheduled reads
continued until convergence, so the arrival counts vary.

| Mode | Arrivals served | Write p95 ms | Targeted hit s | Caught up s | Broad rank one s | First correct document after restart s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Disabled | 106/106 | 757 | 39.64 | 40.89 | 41.36 | 1.79 |
| Enabled | 28/28 | 491 | 4.57 | 5.00 | 4.92 | 2.05 |
| Enabled | 22/22 | 1,010 | 2.04 | 2.40 | 2.14 | 1.97 |
| Disabled | 22/22 | 652 | 2.03 | 2.66 | 2.81 | 1.93 |

The post-ack probes sampled each milestone independently. Each arm
exceeded the two-second targeted visibility budget. The two control
arms varied substantially, so the first control's long catch-up cannot
be attributed to disabling redirects. After first success, 1,032 checks
over at least 12 seconds per trial returned the expected contents for
owned keys and 404 for foreign and absent keys in default and stale
modes. These runs did not reproduce the historical startup failures.

### Applied sequence admission and startup handoff

On `a285d026c7`, 54 of 128 batches waited at least 100 ms for table
apply. Every one overlapped a shared applied-sequence flush for over 90%
of that wait. Join `antfly_stall_apply` queued and acquired events by
lock and operation ID, then intersect the monotonic intervals with
`antfly_stall_reader` on the same lock. This measures admission, only
one part of the HTTP request.

The optional flush now admits all pending names together. After a
contended publication longer than 100 ms it leaves writers one
publication duration of headroom, capped at one second. Busy retries
cannot extend the admission deadline. Forced flushes bypass this delay.
For a batch containing only full-text updates, a catalog pin allows
private LSM WAL checkpoint preparation outside table apply. Publication
checks the portable activation gate, manager, write-plan generation,
artifact root and configuration hashes after regaining apply. The
checkpoint file, seal and status writes still run under admission.
The `text_stage_and_reentry_ns` field includes waiting to regain apply.
It overlaps `effects_ns`. Neither should be added to total elapsed time.

Run the coalescer unit tests directly and use `zig build antfly-cold-split-test`
for the DB tests. The pinned text preparation case acknowledges a
`sync_level=write` batch inside the preparation hook. An injected
generation change must reject publication. The intermediate split
binary `186575bf08` saw two admission waits over 100 ms across 128
batches. One waited 617 ms behind a different exclusive storage operation.

On the admission-only revision `c44d1b4aaf` the second trial returned
HTTP 503 before the first batch. Following a deferred child fence,
the next startup inspection reached runtime status, released its lease
and entered owner close. At the final point failure the request logged
3,671 closing encounters, zero saturated slots and zero transient
primary retries. Close had started over seven seconds earlier. This
identifies the failing stage for that start. It cannot retrospectively
attribute failures lacking per-request traces.

The owner now offers a successful staged retry one idle handoff slot per
source. The next idle inspection can retire it. Foreground admission
still validates identity and restore fences. The owner regression
`startup reconciliation keeps an admitted busy owner` exercises the
handoff and the old close path.

The final v0.3.x binary `5b4dce45c6` had SHA-256
`9241a13b210e9e51a2544ce9557a894ba586278fdc1ee59a69ba910bee3d606a`.
Each bounded trial acknowledged 1,024 rows in 32 batches. Six of 128
admission waits exceeded 100 ms, one with over 90% overlap with an
applied-sequence flush. A 1,007 ms checkpoint spent 972 ms on staging
and reentry and 35 ms on publication. Other operations still held
apply for up to 489 ms of checkpoint file work alone.

| Sharing | Split vectors | Rows/s | Write p95 / max ms | Scheduled reads | Read p95 ms | Targeted / caught up / rank one s | Restart document s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Disabled | 1,169 | 194 | 554 / 557 | 14/14 | 154 | 1.427 / 1.813 / 1.476 | 1.720 |
| Enabled | 1,166 | 194 | 295 / 386 | 15/15 | 149 | 1.663 / 2.330 / 1.933 | 1.728 |
| Enabled | 1,334 | 201 | 297 / 349 | 14/14 | 145 | 1.710 / 1.941 / 2.045 | 1.749 |
| Disabled | 1,334 | 179 | 326 / 392 | 17/17 | 154 | 2.225 / 2.518 / 3.027 | 1.543 |

Read p99 and max equal p95 in each small window. No scheduled read
failed or was skipped. All 1,056 post-readiness checks passed. These
runs observed retries but no explicit `startup_handoff` trace. Only
the last two matched the frozen split vector count. The first trial
missed the 500 ms write p95 gate and the last missed the two-second
targeted visibility gate. These observations support a lock contention
diagnosis, not a controlled estimate of a speedup or full qualification.

### Separating sidecar preparation from publication on v0.3.x

For background flushes with a checkpoint file, measure
`stage_file_ns` outside apply admission separately from `file_ns` inside
publication. The former includes loading the old map, merging, encoding,
writing and syncing scratch bytes. The latter includes revocation when
needed, rename and directory sync. `installed=true` identifies a successful
speculative publication. When a competing sidecar writer or dense count
change invalidates the staged bytes, `file_ns` also includes a fresh merge
and sync. Compare `publish_ns` with actual exclusive writer waits. Do not
add stage timings to `total_ns`, which already includes them.

Forced flushes and batches containing authoritative posting WAL updates
keep the synchronous path. Storage without a checkpoint file uses its
existing metadata transaction. Main uses a separate progress transaction
with deferred durability for ordinary background updates. The table above
predates speculative sidecar preparation.

### Checkpoint admission profile

With stall tracing enabled, the Python write-stall receipt records
`checkpoint_profile` for the first server lifetime, including preload.
For retained runs, call `passage_write_stall.checkpoint_profile` with
the lines of each pre-restart profile log separately. Lock identifiers
can repeat after restart. Check the admission count, checkpoint count
and incomplete records before interpreting zeroes.

The report pairs queued and acquired events by lock and operation and
takes the union of overlapping shared flush intervals on that lock.
It counts waits of at least 100 ms and the subset with strictly more
than 90% overlap. The timing measures overlap with logged flushes.
It cannot identify an uninstrumented holder or prove causality.
The three time distributions for staging, publication and the whole
checkpoint describe different intervals. A long checkpoint can spend
most of its time outside admission.

#### Bounded HTTP replay after file staging

Wolfspider ran v0.3.x commit `89f0db3d6b` with ReleaseFast aarch64
Linux server SHA-256
`e0850f4049ecf0a3f4ec36d5d7d3734b05a2a3d8aaf30ad9fe772dac33500ca6`.
Each run used the previous retained plan and acknowledged 32 batches
of 32 supplied vectors. All four reached 9110/9110 in the original
process and returned the last vector at rank one. All 1,032
post-readiness tenant and absence checks passed across both consistency
modes. No startup handoff was observed.

| Sharing | Split vectors | Rows/s | Write p95 / max ms | Served / scheduled | Read p95 ms | Targeted / caught up / rank one s | Restart document s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Disabled | 1,335 | 202 | 337 / 349 | 14/14 | 151 | 1.628 / 2.045 / 2.332 | 1.519 |
| Enabled | 1,335 | 143 | 642 / 926 | 19/19 | 141 | 1.855 / 2.513 / 1.966 | 1.723 |
| Enabled | 1,335 | 220 | 193 / 360 | 13/13 | 153 | 1.774 / 1.921 / 1.944 | 1.934 |
| Disabled | 1,493 | 167 | 427 / 1,248 | 15/16 | 155 | 1.816 / 1.872 / 1.884 | 1.993 |

The first enabled run missed the 500 ms write p95 gate. The last
disabled run skipped one late client arrival. Completed reads had
zero errors and no scope mismatches. Read p99 and maximum equal read p95 in these short
windows. Write p99 equals the write maximum. None matched the frozen 1,334-vector split
workload. These observations cannot establish a sharing speedup.

All 84 logged checkpoints installed staged files. The longest
publication was 78.4 ms and the longest whole checkpoint was 970.2 ms.
Of 127 complete admission pairs, four waited at least 100 ms. None
overlapped a logged shared flush for over 90% of the wait. Interleaved
log messages obscured one pair. The 715 ms and 230 ms waits began with
one reader present. The logs did not identify that reader. Exclusive
holds overlapped 330 ms and 108 ms waits. The caller at 0x6b16528
returns from the text merge scheduler's runOnceTask in this binary.
The longest write included 784 ms between LSM append open and write,
which covers opening the file, checking its size and seeking.

### Isolating first-append costs and merge admission

The 387 and 784 ms open-to-write intervals on `89f0db3d6b` occurred
on the first source-vector append of each affected trial. Both came
before primary backend submission. Subsequent builds split this interval
at `lsm_append_stat` and `lsm_append_seek`. The storage interface also
handles the primary WAL, so use the surrounding phases to identify it.

Run this independent fixture from the repository root with Zig 0.17.
Use a disposable directory on the Linux device under test. Build each
filter separately and copy the binaries to the guest if cross compiling.
Use `-target aarch64-linux-musl` for Wolfspider.

```sh
for phase in seed measure; do
    zig test scripts/bench/source_append.zig -O ReleaseFast --test-no-exec \
        --test-filter "$phase source append" -femit-bin="$PWD/$phase"
done
```

In a fresh directory run the absolute path to `seed`. For a direct run,
execute `measure` there. For an overlay run, use the seeded directory
as the lower layer of an OverlayFS mount with fresh empty upper and work
directories on the same device. Execute `measure` in the mounted view.
Repeat in direct, overlay, overlay, direct order with new directories.
Each run generates four files per size, advises eviction after sync,
checks file size before timing, appends two 98,304-byte batches with
a sync after each and verifies every byte. The seek timer includes writer
setup. Eviction advice alone does not establish cold residency.

On the matched VM, the two median first opens for 3,246,080 bytes
were 0.001 and 0.002 ms direct versus 53.6 and 47.1 ms on the overlay.
Median overlay opens of an existing empty file took 11.6 and 13.6 ms.
All 96 appends verified. The slowest overlay open took 84.6 ms. Stat
and seek each took less than 0.005 ms across all four runs. This exposed
a first-open cost without concurrent load. It did not reproduce the
784 ms delay. The separate file sync reached 205 ms on a direct volume.

For a local diagnostic with real merge transactions, run from `zig/`
with `ANTFLY_BENCH_WRITE_STALL_TRACE=1 zig build lite-merge-publication-runtime-test antfly-cold-split-test -j2`.
`antfly_stall_text_publish` separates validation, storage admission,
materialization, transaction setup, writer preparation, metadata, commit,
snapshot swap and remaining work on normal returns. It is emitted after
exclusive release. Join by lock and operation ID. A zero can mean that a
stage was skipped. `antfly_stall_last_reader` identifies the release
that drained the last shared lease while a writer held the gate. The
caller address belongs to the exact binary. This is a release site, and
a lease can be transferred between tasks. It does not prove the duration
of a particular reader. The write-stall checker joins these late messages
to the relevant wait using monotonic timestamps.

### Runtime merge commit and writer admission

The merge fixture holds a real text-index transaction immediately before
commit. With the original database-wide guard, the foreground batch
missed the two-second test deadline. The runtime now keeps the index
lease and deletion fence across the transaction. It pins the outgoing
snapshot until readers admitted during publication have drained.
Structural changes must still pause and drain registered merge turns.
A direct maintenance call has no such lifetime guarantee and retains its
caller's admission.

In the trace, `op` identifies input validation and `finish_op` identifies
the scheduler update. Join each separately to its acquired and released
events on the same lock. `rejoin_ns` measures waiting to reacquire the
database lock. `total_ns` includes the detached transaction and that wait.
It cannot be used as an exclusive hold time. Same-index replay and the
underlying storage device can still contend with foreground traffic.

### Bounded VM baseline before the status and publication changes

ReleaseFast v0.3.x commit `34529ad30b` ran four 32-batch trials of 32 rows
per batch on the matched VM. All 68 scheduled reads during replacement
succeeded, with zero skips or scope violations. All 1,032 probes after
the first successful restart read returned the expected contents or 404
across two identities and both consistency modes. All four replacements
reached sequence 9,110 and returned the last vector at rank one.

| Trial | Rows/s | Write p95 ms | Write max ms | Targeted hit s | First document after restart s |
|---|---:|---:|---:|---:|---:|
| Control 1 | 202 | 280 | 437 | 2.167 | 1.641 |
| Shared 1 | 129 | 1,004 | 1,450 | 1.961 | 1.708 |
| Shared 2 | 181 | 727 | 846 | 0.658 | 1.685 |
| Control 2 | 162 | 536 | 724 | 0.650 | 1.774 |

The first control exceeded the two-second targeted visibility limit.
The other trials exceeded the 500 ms write p95 limit. Observed matrix
loads covered 1,334, 1,336, 1,504 and 1,166 vectors respectively. Only
the first trial matched the frozen matrix counts. These trials establish
restart and convergence behavior but cannot isolate a sharing speedup.

One contended writer waited 562 ms for a shared reader. In this binary
the last release returned into the storage callback with method ID
`0x18addd545bd4193a`, the FNV-1a hash of
`runtimeStatusStatsConsistentIfAvailable`. Optional status probes now
decline a busy publisher and check writer demand during collection.
An individual in-flight storage call may still block. The same series
also recorded a 308 ms merge commit and a 947 ms WAL sync on separate
requests. Remeasure those effects independently on the changed binary.

### Optional status reads under write pressure

The matched four-trial diagnostic on v0.3.x `793a102c60` used a
ReleaseFast binary with SHA-256
`33dfbbcc4244e8e83ff0c2a2b778c94290dadc1df057f36213fe1e0e85b56080`.
Each trial acknowledged 1,024 writes, caught up to sequence 9,110 and
returned the final vector at rank one. All 1,032 restart probes passed.

| Trial | Write p95 (ms) | Write max (ms) | First document after restart (s) | Bounded gate |
| --- | ---: | ---: | ---: | --- |
| 0 control | 261 | 340 | 1.979 | Pass |
| 1 shared | 256 | 1,660 | 1.564 | Pass |
| 2 shared | 423 | 526 | 1.877 | One scheduled read skipped |
| 3 control | 550 | 803 | 1.932 | Write p95 above 500 ms |

Of 59 scheduled reads, 58 completed successfully. The client was
67.64 ms late dispatching the skipped arrival. Only the last trial
matched the frozen matrix counts, so these timings cannot establish a
payload-sharing benefit.

On `d0dedccee3`, 20 storage fingerprint observations overlapped a waiting
writer for more than 5 ms. On `793a102c60`, none did. A separate writer
still waited 404 ms behind LSM maintenance statistics. The stalled-WAL
regression holds a text backend mutex and exercises the readiness
snapshot followed by optional storage diagnostics. The readiness
snapshot must succeed, the contended counters must be absent and a
writer must gain admission before the mutex is released.

A separate overlay copy-up diagnostic on `030a7b2aae` measured first WAL
open times of 11.336 and 18.705 ms in controls and 0.024 and 0.023 ms
after prestaging the two WAL files. Sync still reached 1,373.732 ms.
This isolates an opening cost in that fixture. It does not explain the
entire historical 784 ms sample or establish a reduction in sync cost.

### Isolating WAL barriers on Linux

Build with `zig build-exe zig/bench/passage_wal_sync.zig -O ReleaseFast -target aarch64-linux-musl`.
Run the binary from an empty scratch directory on the test filesystem.
It creates one exclusive file per trial, verifies every batch after
reopening and removes its own file. Each trial writes 64 synthetic
384 KiB batches. Every acknowledgement follows fsync. Grouping assumes
four queued batches and excludes waiting for a group to fill.

On the idle four-vCPU Wolfspider VM in a fresh Alpine container, two
passes in reverse order gave the following batch p95 values. The
baseline uses open and seek-to-end. It does not model the server's
separate stat or first copy-up of an existing lower-layer WAL.

| File handling | Sync calls | First p95 (ms) | Reverse p95 (ms) |
| --- | ---: | ---: | ---: |
| Reopen | 64 | 36.0 | 29.7 |
| Reopen with 4 MiB reservations | 64 | 126.5 | 25.1 |
| Retained descriptor | 64 | 23.9 | 25.1 |
| Retained with full 24 MiB reservation | 64 | 18.2 | 24.3 |
| Retained with four queued writes per barrier | 16 | 31.1 | 119.8 |

A baseline batch reached 984 ms. Open and seek together took under
0.21 ms cumulatively per baseline trial. Grouping reduced total time
to 345–594 ms from 1,344–2,320 ms. These data justify testing larger
reservations under a disk budget. They cannot establish the cost of
reserving space for many mostly idle WALs. Reopening verifies bytes
and logical length, without simulating a power failure.

With `ANTFLY_EXPERIMENT_WAL_EXTENTS=1` on native threaded Linux storage,
a source checkpoint can reserve the newly rotated WAL after releasing
the source mutex. Reservations require known available space and
capacity admission. The request is bounded by the previous extent,
the WAL admission limit and 24 MiB. It skips amounts below 8 MiB and
leaves at least 1 GiB available at the time of the check. The storage
manager also applies its normal floor. KEEP_SIZE preserves logical EOF.
A missed reservation leaves ordinary WAL appends in place.

With `ANTFLY_EXPERIMENT_SYNC_PRIORITY=1`, a checkpoint builder finishes
a new shard sync inline while a foreground append sync is active.
Existing workers still drain. This limits new fan-out per builder and
does not preempt a device operation or remove a durability barrier.

### Interpreting source admission

On the instrumented c8adc6e967 build, four bounded 1,024-row trials
(control, shared, shared, control) recorded write p95 of 1,101, 658,
508 and 614 ms. One shared trial skipped a scheduled read. All four
reached the target sequence and rank one before restart. No status
poll overlapped a queued writer on the same lock by more than 5 ms.
Only one run matched the frozen candidate matrix, so these observations
cannot establish a sharing advantage or qualify the shipping defaults.

The longest observed WAL sync took 1,273 ms. Separately, two trials
spent 607 and 633 ms between `primary_submit` and `source_admission`.
This interval precedes the source mutex attempt. For new traces, group
events by batch and order them by `at_ns`. Inspect batch open and
staging, replay, retained data, artifact inputs and footprint, revisions,
history where supported, certificates, reference epoch, session preparation,
capacity and decoding. Measure source lock acquisition from
`source_admission` to `source_locked` within the same attempt. A retry
can repeat phases, so retain each occurrence.

### Matched write diagnostics on a855b54750

ReleaseFast Linux binary SHA-256
`d34bdc061d25660f964d687f67c6e33a6bef21ac31a5eab61cb981970881ae6a`.
Four disposable overlays retained their original codec. Each ran
32 batches of 32 supplied vectors at `sync_level=write`. Active reads
used tenant API keys. The writer used administrator Basic authentication.
No source metadata was retrofitted. Only the two trace arms set
`ANTFLY_BENCH_WRITE_STALL_TRACE=1`. The two uninstrumented containers
had no Antfly benchmark, experiment or DB open profile overrides.

| Trace | Rows/s | Write p95 / max (ms) | Served / scheduled | Catch-up (s) | Rank one (s) | Restart (s) |
| --- | --- | --- | --- | --- | --- | --- |
| On | 200.8 | 376 / 427 | 15 / 15 | 2.669 | 1.980 | 1.299 |
| Off | 179.8 | 474 / 639 | 16 / 16 | 1.938 | 2.440 | 1.382 |
| Off | 175.7 | 583 / 855 | 15 / 15 | 1.848 | 1.392 | 2.023 |
| On | 224.3 | 248 / 326 | 14 / 14 | 2.538 | 2.350 | 1.685 |

Catch-up and rank one are independent samples after acknowledgement.
All four processes reached sequence 9110 before restart. The 1,044
post-readiness probes verified own, foreign and absent keys for two
tenants in default and stale modes. One uninstrumented trial missed
both write and restart targets. Its internal cause is unknown.

The first traced run spent up to 264 ms staging the primary batch before
replay staging. The two traced runs recorded writer waits of 104 and
30 ms respectively behind applied-sequence checkpoint publication.
The longest traced WAL syncs were 224 and 161 ms. These trials do not
establish a speedup from tracing or isolate a payload-sharing effect.

### Release comparison

Use the shipping defaults on a fresh HBC generation. Check the stored
quantization width since reopening an older index preserves its codec.
Leave experimental overrides and the read-only projection fixture off.
The fixture precomputes its key set and remains a separate research
benchmark for the covering-index follow-up.

For the matched four-vCPU, 8 GiB VM at 300 read IOPS, require a scheduled
eight-query cold wave of at most 12 s (15 s with recovery), warm search
p95 below 50 ms, write p95 below 500 ms and first correct document after
restart below 2 s. Require no read failures, skipped arrivals or tenant
violations. Verify same-process catch-up to the final acknowledged
sequence and rank one before testing restart. The longer-term 5 s and
7 s targets belong to the follow-up.

### v0.3.x prepared text checkpoint handoff

For an opportunistic text-only checkpoint, revision validation, completion
revocation when required, and atomic rename still take place under shared
apply admission. The file publisher retains the checkpoint mutex and a
catalog lifetime pin across the parent directory sync. It releases shared
apply admission after rename, so a foreground write can commit during the
sync. It releases both the pin and the file mutex before reentering apply
and checking the manager, catalog generation and projection root again.
The trace reports directory sync and reentry in `sync_and_reentry_ns`.
That interval remains part of `file_ns` and is excluded from the shared
lease estimate `publish_ns`.

Replay truncation must retain the log while a renamed checkpoint is
awaiting durability, including after a failed directory sync. Run
`zig build antfly-cold-split-test` and check the pinned text preparation
case. It injects a post-rename error, checks the actual replay entries,
then acknowledges a write during the retry. Retiring the old prefix must
preserve the new write. In the negative control, bypassing the async
truncation guard lost the previously acknowledged entry. Forced, dense and
mixed checkpoints retain their original admission. Main uses a different
progress commit protocol and has no equivalent sidecar handoff.

### Bounded retained-index trial on 72b8ff4c4d

The v0.3.x Linux ReleaseFast executable had SHA-256
`b561b77ee18d1ea8a0f993a4b9dd774ff1caa0f6f790352754aa7b938bfca493`.
The four matched VM trials used the existing index, 32 batches of 32
supplied vectors and two scheduled active reads per second. Only the
outer two trials enabled tracing. The fresh 4-bit DB comparison above
uses a separate fixture. Times below are seconds from the last
acknowledgement for replacement milestones and from restart for the
first correct document.

| Trial | Rows/s | Write p95 / max ms | Scheduled reads | Read p95 / p99 ms | Targeted / caught up / rank one s | Restart s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Trace 0 | 154 | 319 / 704 | 69 | 152 / 154 | 26.37 / 27.33 / 28.09 | 1.35 |
| Defaults 1 | 163 | 666 / 713 | 18 | 146 / 146 | 2.53 / 3.11 / 2.71 | 1.39 |
| Defaults 2 | 205 | 342 / 774 | 14 | 140 / 140 | 1.95 / 2.02 / 2.01 | 1.27 |
| Trace 3 | 259 | 169 / 174 | 12 | 144 / 144 | 0.80 / 1.36 / 2.09 | 1.35 |

Every trial reached sequence 9110 from 9078 in the same process. All
113 scheduled reads succeeded with zero skips or scope failures. Across
both tenants and consistency modes, all 1,032 post-readiness checks
passed. The first two trials missed the two-second targeted visibility
gate. Trace 0 also missed ten-second catch-up and rank one. Defaults 1
exceeded 500 ms write p95. Keep full qualification pending.

Generation 69 in trace 0 spent 59.006 s in the worker after admission
(161 ms thread CPU, 9.6 ms reader staging). Its queue and admission
together took under 34 microseconds. Installation took 34 ms. The other
three builds took 40–89 ms. The worker timer covers construction and
staging. It does not distinguish I/O from pacing or other waits, or
establish that publication delayed visibility. The longest measured
primary append-and-sync in trace 0 was 531 ms. Defaults 1 has no
per-batch phase trace to attribute its write tail.

### Checkpoint progress when foreground traffic resumes

On 72b8ff4c4d the first broad replacement probe in trace 0 ran for
20.41 s. The targeted probe saw the new vector before generation 69
was installed. Checkpoint publication was therefore unnecessary for that
read. The historical log cannot separate foreground pacing from disk wait.

Run `zig build antfly-cold-split-test`. The small posting checkpoint
regression admits an ordinary worker before a foreground query starts,
keeps the query active through 1,024 scan visits, and requires completion
without forcing progress or marking serving debt. The previous worker
timed out after two seconds and required shutdown to exit. Under continuous
traffic each ordinary pause now has a 50 ms budget followed by a 4 ms work
slice. Overdue workers retain their shorter pause. This bounds deliberate
waiting at each pacing point, not individual I/O or total build time.

Use `scripts/summarize_dense_publication.py` on server logs. The worker's
`build_pause_ns` excludes initial admission and can overlap
`delta_append_ns`. The latter includes constructing scan blocks and writing
entries. `delta_open_ns` covers temporary output creation and
`delta_finish_ns` covers final encoding, sink finish and length validation.
Only completed delta phases have timings. Keep these nested intervals
separate from handoff and foreground request latencies.

### Dispatch a fresh 4-bit wave during retained recovery

The Linux native frozen DB fixture accepts an optional
`ANTFLY_BENCH_PASSAGE_RELEASE_FILE` path on tmpfs. Use a new container for
each run. Do not create the file until the fixture reports
`passage_wave_ready` after preparing the generation. The fixture rejects
a stale signal and times out after 120 s. This wait precedes the serving
I/O counters, reader setup and release clock. Leave the variable unset
for ordinary runs.

Start the retained recovery server first, without the shared throttle.
Require a correct acknowledged document and a positive applied sequence
below target. Pause the peer before preparing the fresh serving generation
in a separate process. A cold peer may need longer than the fixture's
120 s release window just to open. Mount the peer cgroup's io.stat
read-only and point `ANTFLY_BENCH_RECOVERY_IO_STAT` at that file.

After preparation, apply a common 300 read IOPS parent to both cgroups.
Resume the active peer immediately before dispatch. Leave the control
peer paused until both cold and warm waves finish. Require zero peer
reads during the paused cold wave and positive reads in the active one.
Keep the original arrival offsets. Report internal cold wave latency
separately from preparation, dispatch overhead and the warm wave.
Poll for replacement equality under the same cap for up to 180 s after
both waves. Record time from dispatch and from the end of the warm wave.

### Bounded progress and write timing on 8f382f5460

The retained-index run used Linux arm64 ReleaseFast server SHA-256
`0bfd659692e0128c9d15c50cbb61f1351acca90a9d7e26e15b19138696038fc0`.
The four overlays and 32 × 32 write schedule follow the 72b8ff4c4d trial.
Trace arms enabled both `ANTFLY_BENCH_WRITE_STALL_TRACE=1` and
`ANTFLY_EXPERIMENT_CAPTURE_STAGES=1`. The two default arms had no
experiment, benchmark or DB open profile flags. Each trial used the
existing persisted codec. Replacement times start at last acknowledgement.

| Trial | Rows/s | Write p95 / max ms | Scheduled reads | Read p95 / p99 ms | Targeted / equality / rank one s | Restart s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Trace 0 | 160 | 517 / 917 | 17 | 154 / 154 | 0.89 / 1.29 / 2.22 | 1.45 |
| Defaults 1 | 237 | 277 / 384 | 13 | 153 / 153 | 1.43 / 1.98 / 1.49 | 1.43 |
| Defaults 2 | 145 | 578 / 672 | 20 | 141 / 149 | 2.67 / 3.25 / 2.81 | 1.49 |
| Trace 3 | 198 | 231 / 520 | 14 | 147 / 147 | 0.66 / 1.38 / 2.17 | 1.49 |

All four reached 9110 and returned the final vector at rank one before
restart. All 64 scheduled reads and 1,056 post-readiness probes passed
without errors, skips or tenant violations. Trace 0 and defaults 2 missed
write p95. Defaults 2 also missed two-second targeted visibility.

Generation 69 worker times in trial order were 311, 49, 42 and 58 ms.
The first spent 277 ms finishing its delta. All four reported zero
foreground pacing inside this build. These trials did not reproduce the
historical 59-second worker or establish its cause. The held-query Zig
test isolates the previously unbounded pacing path.

In trace 0 the slowest write included a 738 ms LSM file sync. The p95
batch included 312 and 41 ms syncs and 88 ms writing. The slowest write
in trace 3 included 398 and 58 ms syncs. These are wall intervals between
successive trace markers. Defaults 2 lacks per-phase attribution.

### Cold standalone point reads during source-vector open

The first 4-bit recovery comparison on server 8f382f5460 never reached
dispatch. A previously acknowledged document timed out at 180 s, then
returned correctly in 45 ms on retry. The fixture rejected this start.
A separate diagnostic on the retained cold source measured 74.47 s opening
2,688 source blocks, followed by 27.68 s loading indexes. The first default
present-key request took 102.96 s, while the three other default/stale
present/absent requests took 85.78 s. All four returned correct results.
Status eventually reached 8560 from 8485 in the original process.

The standalone owner now has a bounded executor for cold point opens even
without a Raft apply loop. A matching primary can also be borrowed while
private source-vector files open. Publication requires a matching durable
catalog, namespace and root, with no active restore, hidden child or vector
migration. Borrowers drain before the payload interface is installed.

Run `zig build antfly-cold-split-test` for the primary-only and vector-store
cases. The negative control failed because the reader was never published
before source-vector installation. Run `zig build antfly-storage-owner-source-test
"-Dstorage-owner-source-test-filter=query joins cold owner recovery"` for
the initiating standalone lookup and subsequent scoped public reads while
the opening task is paused. The fixture checks both consistency modes.

### Limits of the presence experiment

A projection alone does not establish current membership. The frozen
fixture can certify ordinary hits only because it checks every source
row before sealing the image and matches owner, generation, primary
sequence, key and projected bytes on lookup. It requires stored data,
so the page-and-presence result does not measure an IDs-only query.

In production, `filterPresentSearchHitsMany` probes sorted physical
keys and applies member-generation overrides. A named embedding or
artifact may have a different authoritative key than the public hit.
Forward ordinal hints cannot substitute for that check. Keep the primary
probe until a pinned read view proves membership for the exact member
through acknowledged deletes, replacement and restore. TTL and tenant
checks must still run. Qualify any independent shortcut with IDs-only
and projected queries, including a deletion before dense replay catches
up, reuse of the same key and an old reader spanning publication.

### Fresh native serving and a separate recovery peer on 1cf274e5e8

Linux arm64 ReleaseFast, four vCPUs, 8 GiB, shared 300 read IOPS.
Server SHA-256 `1dc152ba368cbe185006390559d5afc4e81c40c221349ca81ce71ac1b5c71820`.
Fixture SHA-256 `7e6f690bd41c53cad6507685d357b6a3fcb0cf64a98b10a4f8780320350f6079`.
Each arm rebuilt a native 4-bit index over 290,936 members before
dispatch. No image, sharing retrofit or experimental projection cache
was enabled. This measures storage contention across processes.
The DB fixture excludes HTTP, generation preparation and initial open.

| Peer | Cold wave s | Slowest service s | Serving reads | Serving bytes | Peer reads | Warm max ms | Equality from dispatch s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Paused 1 | 11.412 | 11.411 | 3,253 | 172,703,744 | 0 | 56.38 | unobserved |
| Active 2 | 17.249 | 17.249 | 3,265 | 172,150,784 | 1,718 | 20.78 | 186.13 |
| Active 3 | 14.377 | 14.250 | 3,174 | 167,555,072 | 1,063 | 20.89 | 151.72 |
| Paused 4 | 11.204 | 11.125 | 3,199 | 167,784,448 | 0 | 60.89 | 162.17 |

All 64 responses matched the independent ordered, scoped reference and
projected values. Warm waves issued zero device reads. With eight observations
the nearest-rank p95 equals the maximum. Both paused waves missed 50 ms
warm, although both passed 12 s cold. Active 2 missed 15 s cold.
The first scorer rejected the added synchronization test before polling
for equality. We rescored the original log with the two-test parser.
The remaining peers advanced from 8485 to 8560 in process.

Before preparation, the four peer starts returned the acknowledged
document in 2.23, 13.04, 2.35 and 10.34 s from launch, including setup.
Request times were 0.82, 11.73, 1.02 and 8.91 s. These cold starts
are separate from the bounded HTTP trial's post-write restart checks.

#### Recovery budget sensitivity

Two additional active waves limited only the peer cgroup to 60 read
IOPS from just before resume through warm completion, then cleared
that child limit. The common 300 read IOPS cap stayed in effect through
catch-up. This external limit applies to all peer reads, including
foreground work inside that container.

| Trial | Cold wave s | Slowest service s | Serving reads / bytes | Peer reads / bytes | Warm max ms | Equality from dispatch s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 17.167 | 16.968 | 3,236 / 172,298,240 | 815 / 97,665,024 | 50.62 | 193.50 |
| 2 | 16.554 | 16.343 | 3,182 / 168,890,368 | 707 / 53,940,224 | 44.08 | 163.56 |

All 32 responses matched and warm device reads were zero. Both peers
advanced from 8485 to 8560. Neither wave beat both uncapped trials or
met 15 s. The ranges overlap for both latency and catch-up. These
measurements do not support a fixed production throttle.

### Bounded HTTP trials on 1cf274e5e8

The same server used the retained index's persisted codec, separate
from the fresh 4-bit DB fixture. Each trial wrote 32 batches of 32
supplied vectors with `sync_level=write` on its own overlay. Trace arms
used the two diagnostic flags described above for 8f382f5460.
Targeted visibility, applied/target equality and first broad rank one
are independent samples from last acknowledgement.

| Trial | Rows/s | Write p95 / max ms | Scheduled reads | Read p95 / p99 / max ms | Targeted / equality / rank one s | Restart s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Trace 0 | 156 | 337 / 409 | 149 | 150 / 197 / 321 | 59.88 / 63.66 / 67.96 | 1.135 |
| Defaults 1 | 279 | 151 / 175 | 11 | 139 / 139 / 139 | 1.37 / 1.95 / 2.13 | 1.087 |
| Defaults 2 | 212 | 178 / 633 | 13 | 143 / 143 / 149 | 0.97 / 1.36 / 2.12 | 1.674 |
| Trace 3 | 298 | 184 / 223 | 10 | 153 / 153 / 153 | 1.36 / 1.92 / 1.42 | 0.877 |

All four reached 9110 and verified rank one before restart. All 183
scheduled reads succeeded without skips or scope violations. The longer
freshness wait in trace 0 extended its scheduled window. There were
1,044 successful post-readiness checks. Both default trials passed.

Trace 0 missed freshness. A generation 69 delta worker at sequence 9078
spent 80.53 s in append, 80.67 s wall total, 154 ms thread CPU and
113 ms in deliberate pacing. It deferred without publication, reporting
zero pending projections. The next delta at 9110 took 495 ms and
published 611 scan rows. The no-op path requires an empty captured WAL,
zero source values and zero scan rows written. It can still visit
previously deferred leaves, resolve current scan views and probe dirty
state. The trace cannot assign time among these operations or establish
how much of the visibility delay was caused by this worker. Measure
pending-leaf discovery and rebuild separately before changing admission
or durability.

Later builds emit `dense checkpoint delta scan` with generation and
sequence. Use the `delta_scan` group from the publication summarizer.
Discovery includes selection of changed and previously pending leaves.
Source begin measures the projection callback. Rebuild covers the row
loop including retained rows, dirty skips and writes. All three are
nested in delta append. The original receipts lack that breakdown.

### Empty checkpoint control

Run `zig build antfly-cold-split-test` and `zig build lib-vectorindex-test`
from `zig/`. The native posting initial acceleration test publishes a
projected row, pins the generation and forces an empty delta. Before the
directory change the worker wrote zero rows but authenticated the cold
posting body during pending-leaf discovery. The test now requires both
the worker and the subsequent scheduler inspection to leave that entry
unverified. A real leaf lookup must then verify it.

The hint uses the checksummed projection range after resolving generation,
WAL and delta shadows. An extended code column can contribute scan bytes
even without member IDs, so scan byte count alone cannot prove membership.
Both writers reject a projection plane without members. A known checksum
failure still propagates, and the hint cannot certify a document's current
presence or authorize a query. This control demonstrates avoided payload
access for current projected entries. It does not identify which leaves
were visited in the 80.53 s historical append.

### Plain scan discovery on the retained generation

On d390747a59 the first default trial reported 10,016 pending checks
at sequence 9078. Discovery took 23.700 s. The rebuild loop spent
41 microseconds deferring 14 dirty leaves and emitted no rows. Warm
discovery on the same sequence took about 4 ms. The first default
trial still passed freshness. In trace 0 a worker at 9110 was canceled
after the last vector had already become visible. The two traced
windows showed repeated other-owner lease refusals. The evidence
separates expensive discovery from the unresolved visibility tail.

| HTTP trial | Rows/s | Write p95 / max ms | Scheduled successes / arrivals | Targeted / equality / rank one s | Restart s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Trace 0 | 194 | 327 / 342 | 108 / 108 | 43.32 / 48.94 / 48.41 | 0.838 |
| Defaults 1 | 235 | 191 / 224 | 13 / 13 | 1.85 / 2.58 / 2.38 | 1.022 |
| Defaults 2 | 229 | 177 / 226 | 13 / 13 | 1.90 / 2.39 / 1.90 | 1.369 |
| Trace 3 | 193 | 225 / 306 | 64 / 65 | 24.19 / 26.80 / 27.18 | 1.174 |

Trace 3 counted a scheduler-late arrival at the end of the window.
There were no failed dispatched reads or scope violations. Both traced
trials missed the targeted visibility deadline.

The next change handles rows without projections. AFQD v3 charges a
memberless row only for extended codes and their factors. If the charge
and aligned length admit any such layout, inspect the verified entry.
Otherwise an ordinary serving row can stay cold during discovery.
The directory doesn't replace a query's checksums, policy or document
presence checks. The 768-dimensional control compares memberless and
ordinary rows with no extended bits and with four or eight extra bits.

### Checkpoint and cleanup observations on 66612ce105

Use the same 32 × 32 supplied-vector schedule, independent overlays
and legacy persisted codec as on d390747a59. ReleaseFast server SHA-256
`a0c076a98b5f90a6f741b60a4f54fca7aaebc8340b5a8a684393dc3798647d81`.

| HTTP trial | Rows/s | Write p95 / max ms | Scheduled successes / arrivals | Targeted / equality / rank one s | Restart s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Trace 0 | 233 | 278 / 498 | 141 / 141 | 65.65 / 65.91 / 66.20 | 1.092 |
| Defaults 1 | 272 | 228 / 499 | 15 / 15 | 2.59 / 3.77 / 3.43 | 0.986 |
| Defaults 2 | 212 | 552 / 835 | 13 / 13 | 1.45 / 1.88 / 1.51 | 0.872 |
| Trace 3 | 210 | 430 / 636 | 15 / 15 | 1.96 / 2.69 / 2.07 | 0.866 |

All 184 scheduled requests succeeded with zero skips or scope errors.
All four processes reached 9110 and returned the last vector first.
Trace 0 and defaults 1 missed targeted freshness. Defaults 2 missed
write p95. Restart measurements here follow writes on a retained overlay.

In trace 0, discovery at 9078 checked 10,016 entries in 1.529 s and
deferred 14 dirty leaves. It completed before the last acknowledgement.
One replacement query entered kernel execution 0.01 s after the last
acknowledgement and returned at 35.33 s. Scheduled source cleanup
queued at 0.02 s, waited 35.314 s and held admission under 1 ms.
A second query entered kernel execution at 1.48 s and returned at
35.33 s. Of 65 other-owner lease refusals during the first 66 s after
acknowledgement, 45 overlapped replacement requests. These timings
cannot establish which session held the lease or assign the entire
freshness delay to cleanup.

The subsequent admission regression holds a source payload session
and shared DB access with collection due. The old scheduler requested
exclusive access despite the collector's precondition for a new mark.
Scheduled cleanup now waits for a gap while another session prevents
mark setup. Active marks, collection in progress, explicit drains and
the existing maximum deferral budget preserve progress. Verify both
`antfly-cold-storage-test` and `antfly-cold-split-test` for the transition
back to required admission and the second reader's ability to enter.

### Scheduled cleanup under a long reader

The four bounded HTTP overlays on 47463790da used ReleaseFast server
SHA-256 `af0e03281b1ef32441d645306ca0a5fb9acff1dc834539bba3eb20d7be8d3d30`.
They preserved all 208 scheduled reads and reached 9110 with the last
vector ranked first before restart. The two defaults reached targeted
visibility in 4.236 and 2.018 s. Their write p95s were 698 and 215 ms.
All four restarts returned the acknowledged document in 0.916–1.235 s.

A source-session check alone did not eliminate contention. In trace 0,
two replacement requests entered kernel execution at 0.08 and 1.69 s
after acknowledgement. Both returned at 44.25 s. Scheduled source
collection waited 44.165 s for exclusive access and held it for less
than 1 ms. The first targeted match took 70.213 s. In trace 3 the
longest observed source collection wait was 815 ms and the first
targeted match took 1.533 s. These intervals overlap. The queued
writer can delay the second reader but cannot explain the duration
of the first search.

The extended DB control holds shared access without a payload session,
sets a past reclaim deadline and requires a scheduled collection turn
to yield while another reader enters. On 47463790da it timed out
after two seconds. The bounded path requests writer preference for
2 ms on a contended turn, then returns pending on timeout. The source
store carries the age of the first deferral across retries. Once that
budget expires, normal fair writer admission applies. An uncontended
turn still runs immediately. Explicit drains, metadata rebuilds and
graph cleanup retain their normal admission. The timeout applies to
lock acquisition only.

### Cold DB controls preceding the cleanup change

These repeat the native protocol above with independent peers. All
128 cold and warm responses matched the ordered scoped reference and
all warm waves issued zero device reads. A dash denotes a peer still
at 8485/8560 at the 180 s post-wave deadline. The process stopped
there, so later catch-up is unknown.

| Build | Peer | Cold wave s | Serving reads | Peer reads | Warm max ms | Equality from dispatch s |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| d390747a59 | Paused 1 | 13.887 | 3,247 | 0 | 57.78 | 188.74 |
| d390747a59 | Active 2 | 20.673 | 3,264 | 1,359 | 20.88 | 180.68 |
| d390747a59 | Active 3 | 24.489 | 3,177 | 2,007 | 18.89 | — |
| d390747a59 | Paused 4 | 14.327 | 3,216 | 0 | 55.35 | 179.72 |
| 66612ce105 | Paused 1 | 13.877 | 3,264 | 0 | 56.98 | — |
| 66612ce105 | Active 2 | 23.376 | 3,235 | 1,700 | 20.82 | — |
| 66612ce105 | Active 3 | 24.300 | 3,186 | 2,053 | 16.52 | — |
| 66612ce105 | Paused 4 | 14.593 | 3,167 | 0 | 59.33 | 167.50 |

On 66612ce105 the peer logs showed 72–84 one-row delta scans per
run with a 122-byte WAL at sequence 2273. The serving shard was
refreshing dirty postings while the replacement needed to advance
to 8560. Matching source sequences do not establish duplicate work.
Measure checkpoint frequency separately from useful leaf repairs
before changing how they are batched.

### Bounded cleanup and scheduled HTTP dispatch on a545b70ddd

ReleaseFast Linux arm64 server SHA-256
`15ea2ad6d97b84d1210b734a9f217d23283e69a726245ec8caf95cc3a124e938`.
The contended cleanup control timed out on the previous release head
and passed ten consecutive runs on each patched branch. In the first
four overlays both traces showed queued scheduled collection, with a
maximum observed wait of 3.04 ms or less in the interval from ten
seconds before final acknowledgement through the end of the trace.
No 44 s wait recurred. The 2 ms lock deadline allows scheduler overshoot.

Both default runs in that series missed one scheduled arrival each.
The coordinator recorded scheduler_late 2.33 and 26.67 ms after the
respective due times at shutdown. Ordinary 500 ms Event.wait calls
in an independent macOS control woke up to 149 ms late. Use a Darwin
one-shot kqueue timer with minimal coalescing for the scheduled client.
Keep the same monotonic deadlines, concurrency limit and skip accounting.
Earlier receipts remain failures. The client change affects latency
from scheduled arrival, so keep the two series separate.

Client SHA-256
`e6ac5b76818041bf458b95bc00b27b7c8d4e34ebf2bdbf87112133ffdd6d4436`.
Each fresh overlay acknowledged 1,024 rows. All 58 scheduled arrivals
during replacement succeeded with zero skips and no scope violations.
Maximum measured dispatch lag across the four runs was 3.50 ms.
Times below are seconds except write p95 in milliseconds.

| Arm | Rows/s | Write p95 ms | Targeted | Equality | Broad rank one | Restart document |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Trace 0 | 250 | 177 | 1.714 | 1.904 | 2.705 | 1.055 |
| Defaults 1 | 262 | 245 | 0.634 | 0.703 | 2.129 | 1.153 |
| Defaults 2 | 231 | 324 | 0.633 | 1.988 | 2.135 | 1.038 |
| Trace 3 | 288 | 164 | 5.207 | 5.661 | 6.521 | 0.888 |

Trace 3 failed the 2 s targeted visibility gate. The replacement group
reported other_owner_leases at 0.730, 1.742, 2.748, 3.753 and 5.043 s
after the last acknowledgement. Sampling showed 9078, 9104 and finally
9110 applied against 9110 targeted. No scheduled source GC queue event
appeared during the gap. The trace identifies contention at promotion
but does not attribute the leases to individual readers. All runs
converged before restart. These bounded trials do not measure the
scheduled cold DB wave.

### Repeated startup inspection with a pinned reader

On a545b70ddd the replacement group had two successful configuration
turns before the 32 batches. A repeat inspection still attempted
exclusive promotion. The linked control exercises the real owner after
an acknowledged vector write, catalog reconciliation and dense catch-up.
It retains a reader and requests another ordinary startup inspection.
Before the change the release control failed with
`ConfiguredInspectionBlockedByReader`.

The shared path reuses only the proof of a completed whole-table
configuration. It declines publication, drops the prepared candidate
and reads live repair state under the same pin. Group and catalog
admission, exact owner identity, restore and child-generation fences
still apply. A changed catalog with the old reader held must return
busy. Unsupported kernels return busy until exclusive admission is
available. No cached progress counters are substituted for live ones.

From `zig/`, run `zig build antfly-storage-owner-source-test
'-Dstorage-owner-source-test-filter=query joins cold owner recovery'`.
All ten linked cases passed on each branch and the staged configuration
case passed ten additional runs per branch. This verifies inspection
under contention. It does not time the original 32-batch replay.

### Shared inspection comparison and merge publication contention

The same timer-corrected client ran four series in the order shown.
Each overlay submitted 32 batches of 32 rows. The first and last
arms in each series enabled tracing. The middle two used defaults.
Server a7e80bc6af SHA-256
`23317472a1bff80f890c17794c95a75c9ac0ff9850be47d3a2778e3fdc67ce43`.
The merge admission change below was absent from both binaries.

| Server | Series | Scheduled reads | Default gates passed | Trace gates passed | Default targeted s | Default rank one s |
| --- | --- | ---: | ---: | ---: | --- | --- |
| a545b70ddd | First | 58 | 2/2 | 1/2 | 0.634, 0.633 | 2.129, 2.135 |
| a7e80bc6af | First | 144 | 0/2 | 0/2 | 6.265, 14.209 | 6.973, 15.015 |
| a545b70ddd | Repeat | 112 | 2/2 | 0/2 | 0.640, 0.613 | 2.237, 2.250 |
| a7e80bc6af | Repeat | 71 | 2/2 | 0/2 | 0.686, 0.541 | 2.408, 2.139 |

All 385 scheduled reads succeeded. No skips, scope violations or probe
errors were recorded. Every replacement converged and returned the
last vector at rank one in process. The eight candidate restarts
returned the document in 0.747–1.399 s. Scheduled counts depend on
window duration. Only two of eight candidate overlays passed all gates,
compared with five of eight control overlays. The candidate's two
traced first arms missed write p95 at 672 and 509 ms. The control
also produced a 23.494 s broad rank-one delay. These samples establish
neither a performance win nor the absence of a regression.

On the first candidate trace 3, lock 12 operation 2224 queued behind
two readers 100 ms after final acknowledgement. It waited 7.143 s.
The same operation appeared in antfly_stall_text_publish with a 44 ms
commit. The compiled object's release site for the last reader was
searchWithCapturedRequest. The writer was publishing a prepared merge.
Seven shared owner inspection attempts returned busy between seconds
one and eight. These intervals overlap. Trace 0 separately showed
a 17.24 s broad request already inside kernel execution.

Run `zig build lite-merge-publication-runtime-test` from `zig/`.
Hold a reader after task selection and try admitting a second reader
when the prepared merge reaches publication. The release control
failed with MergeBlockedSecondReader. The candidate drops any borrowed
index lease before waiting for a gap. It restores fair writer admission
on producer pressure, shutdown, cancellation or expiration of one
backpressure budget shared across preparation retries. Commit and
post-commit rejoin retain their existing fences. All 15 tests passed
on each branch, plus ten repetitions of the held-reader test each.
The on-device latency effect remains unmeasured.

### Separating broad replacement filters from document presence

For a diagnostic run only, pass `--profile-replacement` to
`passage_lifecycle.py`. Active scheduled reads retain their original
request. Replacement observations retain only selected nonnegative
integer counters from the dense profile. Counters can overlap. Keep
profiled runs separate from qualification.

On the a7e80bc6af control, all 18 replacement calls across four trials
returned counters. Each trial's slowest broad probe took 787–835 ms,
including 60–67 ms in HBC. In two separate server traces with
`ANTFLY_BENCH_QUERY_PROFILE=1` and `ANTFLY_BENCH_QUERY_PROFILE_EVERY=1`,
mapping 454,569–454,665 eligible document ordinals into vector IDs took
622–725 ms. That step precedes ranking and candidate presence checks.

A further run with `ANTFLY_BENCH_METRICS=1` showed the ordinal cache
growing from 896 to 454,665 entries around a write. The first broad
constraint took 474 ms, followed by 6.1 ms for the next broad request.
The eligible sets differed by 128 rows in cardinality. This observation
does not identify why another request took 17.24 s or establish a hit
rate. The standalone dense_cache_contention_bench.zig control checks
all 454,665 mapped IDs over 11 warm passes. On the matched VM, median
lookup took 2.25 ms at stride one and 2.48 ms at stride eight. It
excludes cache construction, primary reads and server contention.

A mapping proves neither current document presence nor access rights.
Retain primary probes and member overrides in both arms. The frozen
page-and-presence image remains a benchmark-only comparison.

### Merge admission control and optional acceleration

ReleaseFast 604a2b2766 used server SHA-256
`e857cdb74ace4dfc109189a83151555f4de6b2bd150b8d88fa58e9416396bb47`
and the original unprofiled client. Each HTTP trial acknowledged all
1,024 rows and reached sequence 9110 in process. All 46 scheduled
requests succeeded with no skips or scope violations.

| Arm | Rows/s | Write p95 ms | Targeted s | Equality s | Broad rank one s | Restart document s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Trace 0 | 221 | 576 | 0.550 | 0.622 | 1.677 | 0.801 |
| Defaults 1 | 313 | 138 | 0.583 | 1.226 | 2.118 | 0.841 |
| Defaults 2 | 278 | 200 | 0.641 | 0.741 | 2.007 | 0.935 |
| Trace 3 | 228 | 437 | 0.539 | 0.615 | 2.040 | 1.002 |

Trace 0 missed write p95. The two longest batch admissions had
sub-millisecond queue times. The trace included 466.53 ms in WAL fsync
and 442.32 ms between append open and stat. The previous multi-second
merge wait did not recur. Four trials cannot exclude a rare stall.

A separate 4-bit DB fixture ran eight scheduled queries and a warm
repeat with an independent recovery process on the shared 300-IOPS
device. The 64 ordered, scoped results matched the oracle. Warm waves
issued zero reads. The recovery process resumed after each paused wave.
Catch-up is measured from the end of each wave, with a 180 s deadline.

| Peer | Cold wave s | Serving reads | Peer reads | Warm max ms | Catch-up s | One-row scans |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Paused 1 | 14.183 | 3224 | 0 | 54.62 | >180 | 86 |
| Active 2 | 22.489 | 3183 | 1619 | 20.64 | >180 | 101 |
| Active 3 | 20.778 | 3179 | 1327 | 18.43 | 144.78 | 92 |
| Paused 4 | 13.936 | 3189 | 0 | 57.50 | 153.98 | 84 |

The first two peers remained at 8485/8560. The other two reached
8560/8560. Every peer reported one-row delta scans on the serving
shard at sequence 2273 with 122 captured WAL bytes. The counts include
the entire peer lifetime. Neither equal source sequences nor scan counts
identify the repaired leaves or establish why replay missed its deadline.

The subsequent candidate batches optional acceleration after committed
repairs on an existing searchable base. Try eight repair transactions or
two seconds from the first repair, extending the window to five seconds
under foreground or replay pressure. These are experimental thresholds.
A new source sequence or generation bypasses the old batch. The delay
does not apply to initial base creation, forced publication, or WAL
pressure. Measure the same four arms before attributing a benefit.
Run `zig test pkg/antfly-embedded/src/storage/posting_refresh_progress.zig`
and `zig build antfly-cold-split-test` from `zig/`.

### Dense ordinal range lookup

Run `ANTFLY_BENCH_ORDINAL_RANGE=1 zig build antfly-cold-split-test`
from `zig/`. In the Debug fixture, 32,768 contiguous current-format
mappings took 67–84 ms per streaming pass across both branches. Repeated
batched probes took 303–307 ms after the first pass (335 and 1,765 ms).
Each pass checked the returned bytes for every key. These are local
read-transaction costs and exclude cache installation and HTTP handling.

Only sorted and deduplicated primary mappings with at least 1,024
uncached ordinals and a span at most 1.125 times the requested count
use the cursor. Copy values before advancing the cursor. Ignore unrequested
ordinals, preserve missing slots for legacy fallback and retain the
existing revision check on cache fills. No new cache is populated at open.

### Post-merge investigation of a slow replacement query

The retained VM ran 6d59d3f420, server SHA-256
`69741bd226a16ade7cad10d3c1cb3dd6eaeba8292db2d76001365c87b1229247`.
This included ordinal streaming and optional acceleration batching.
It preceded the point-lookup activation change in 544c695b96.

All 202 scheduled HTTP requests succeeded with zero skips and no
scope violations. All four replacement trials reached 9110 and returned
the final vector at rank one in the same process. Two missed timing
gates. One default run included a 2.750 s scheduled read. Trace 0
first retrieved the acknowledged vector after 73.754 s and ranked it
first after 77.197 s. Write p95 was 147–329 ms. Restart document
visibility took 0.827–1.144 s.

In trace 0 the first broad query returned 100 hits without the last
vector after 66.637 s. The owner's kernel call accounted for 66.63 s.
During that call 67 recovery turns declined exclusive promotion for
other owner leases. Shared inspection still ran. Status showed the
vector sequence advancing from 9078 to 9083 during the interval.
The trace did not time individual kernel stages.

Run `zig build antfly-storage-owner-source-test
'-Dstorage-owner-source-test-filter=query joins cold owner recovery'`
from `zig/`. The staged batch case separately checks an old pin during
catch-up and a real scoped query paused at kernel entry. The latter
runs 67 whole-catalog inspections under that query lease. Each must
observe live status without reprovisioning, then both tenants must
receive their own projected hit. This models the lease overlap, not
the latency of cold disk access. Keep the owner alive through the
kernel call. The lease also protects its lifetime during restore
and eviction. An independent immutable read view would have to own
those dependencies before the lease could be released earlier.

The separate 4-bit eight-query DB waves all matched the scoped oracle,
including the warm repeats. One-row scans on sequence 2273 with 122
captured bytes fell from 84–101 per peer on 604a2b2766 to 1–5.
Two of four peers reached 8560 before the deadline on each revision.

| Peer | Cold wave s | Serving reads | Peer reads | Warm max ms | Catch-up after wave s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Paused 1 | 15.413 | 3260 | 0 | 56.15 | >180 |
| Active 2 | 20.885 | 3200 | 1312 | 16.72 | 159.47 |
| Active 3 | 24.026 | 3175 | 2346 | 17.18 | >180 |
| Paused 4 | 15.337 | 3186 | 0 | 58.70 | 169.91 |

The local v0.3.x ReleaseFast ordinal fixture with 32,768 contiguous
keys measured 4.289–4.332 ms streaming versus 14.941–17.749 ms for
batched probes. This isolates the mapping lookup, excluding cache
insertion, search, projection and cross-process contention.

### Synthetic WAL copy-up on Linux

On disposable storage run `python3 scripts/bench/passage_wal_copyup.py
seed LOWER DIRECT` with two empty directories. Mount a fresh overlay
using LOWER as the read-only layer, with empty upper and work
directories on the same device. Run `python3
scripts/bench/passage_wal_copyup.py probe MERGED DIRECT`. The fixture
requests cache eviction of the seeded files, reverses arm order for
the second pass, appends two 96 KiB blocks with separate syncs,
then checks every byte. Discard all scratch directories after unmounting.

On the matched VM, two first writable opens of inherited 24 MiB files
took 217 and 414 ms. At 64 MiB they took 372 and 1,548 ms. Direct
first opens took at most 32 µs and overlay reopens at most 29 µs.
The slowest direct sync still took 274 ms. Copy-up is a plausible
source of first-open stalls. We did not capture the layer or size of
the WAL in the historical 442 ms event. Retaining a descriptor after
first open would not avoid that first copy.

### Diagnostic replacement replay on 6d59d3f420

With the server's dense profile enabled on every query, a separate
32-batch diagnostic reproduced a 57.38 s broad probe. The dense query
reported 53.75 s inside HBC, including 20.28 s for native leaf lookup
and 30.52 s for rerank vector loading. Metadata and artifact timings
overlap that load. Constraints took 2.46 s. The DB wrapper reported
57.78 s inside locked search. A dense replay window reported 51.35 s
in apply during the same interval. Overlap cannot determine which
operation caused the delay. The query requested stored fields and
declined the independent snapshot path.

The series checker rejected this diagnostic. Preflight reported target
zero, although the first post-write target was 9110. The sequence later
reached 9110 and the broad probe returned rank one. Keep the diagnostic
out of qualification. Use `--expected-initial-target 9078` on this
retained fixture or pass `expected_initial_target=9078` to `run_http`.
Read the expected sequence from the source receipt for other fixtures.
A mismatch records the observation and aborts before dispatch.

One guarded retry passed preflight and all bounded checks. Targeted
visibility, equality and broad rank one took 0.552, 0.723 and 2.158 s
from acknowledgement. All 13 scheduled arrivals succeeded. The first
broad request spent 864 ms mapping 454,569 ordinals and 63 ms in HBC.
The next spent 639 ms mapping 454,665 ordinals. The local contiguous
scan result does not establish a gain on these filters. This retry
did not reproduce the long HBC interval.

### Projected dense snapshots

The projected control on v0.3.x selected exact_native_filter under
normal admission. The revised two-tenant fixture requires the snapshot
route for ordinary requested fields. Pause after capture and acquire
exclusive apply access before releasing the query. Publish a successor,
change the physical primary row, then remove it while leaving its
posting and identity intact. A new reader must see the update and then
no hit. The other tenant must still read its own projection. The old
reader must return its original row. Run `zig build antfly-cold-split-test`
from `zig/` to exercise both the existing score-only cases and projection.

This still reads primary storage. It retains the query's primary
transaction and schema view across scoring, reuses batched projection,
and releases apply admission before scoring. The owner and catalog stay
pinned. Missing primary rows are dropped before postprocessing. Special
fields, TTL, unsupported request forms and incomplete generation coverage
retain the synchronized path. In particular, this does not prove that a
replacement behind the source tip can detach its cold query.

### Shutdown at the dense replay boundary

On the retained four-bit run at `2695236f60`, all 16,384 writes acknowledged
and 1,036 continuing reads matched. Dense replay had 106,624 outstanding
rows before dispatch and still lacked 27,264 rows 600 seconds after the
last acknowledgement. The 30-second shutdown watchdog fired during both
preparation and the post-write shutdown. After restart, broad rank one
was observed at 102.88 seconds and sequence equality at 103.25 seconds.
The log showed successive groups of 12,416 vectors separated by tens of
seconds. The gaps include work outside the apply call.

Run these from `zig/` to exercise the worker with a memory journal.

```sh
zig test pkg/antfly-embedded/src/storage/db/derived/replay_quantum.zig -lc
zig build antfly-storage-index-worker-lifecycle-test
ANTFLY_EXPERIMENT_DENSE_APPLY_BUDGET=1 zig build antfly-storage-index-worker-lifecycle-test
```

The shutdown test requests shutdown inside source capture. The old worker
started another dense apply. The revised worker abandons the unstarted
window and a fresh worker can replay its record. In-flight applies still
finish atomically. The historical watchdog did not log the blocking stage.

The optional controller checks cumulative apply time between complete
groups of journal records. For the default 25,000-item background window,
32 groups of up to 781 items share one capture. A group can include one
oversized first record. After three seconds of apply time the worker stops
collecting more groups and publishes the completed prefix. This is a soft
limit. It cannot interrupt an expensive group and excludes collection,
publication and sync time. The journal regression simulates a first slow
group with an immediately expired budget and verifies that a subsequent forced
drain processes the remaining records. Fast groups share a single commit.

Producer backlog pressure skips coalescing and pacing delays. With the
dense apply budget or checkpoint yield enabled, this signal still permits
a bounded handoff even when the worker target exceeds the urgent prefix.
Explicit visibility waits retain their forced drain semantics.

The controller also learns per worker from completed single-window
background applies. Above eight seconds, it scales the next item limit
toward three seconds. It grows by a quarter after a fast, at least
half-full apply. Forced drains, explicit unlimited item settings and
multi-window dispatch retain their ordinary limits. The journal test
injects an illustrative 79-second apply, verifies a shorter next window,
then exercises an oversized record and a forced drain. This tests scheduling
and sequence accounting. To evaluate throughput, compare equal backlogs
with the opt-in off and on. Use `ANTFLY_EXPERIMENT_CAPTURE_STAGES=1`
in separate diagnostics to distinguish collection from apply and compare
admitted items, checkpoint bytes, write p95 and shutdown time.

### Reproducing large replay windows without building the server

Run this from `zig/`. The default remains 32 batches of 32. The large
fixture queues 128 batches of 128 supplied 768-dimensional vectors while
the dense worker is paused. An active reader continues checking scoped
projections. After the final acknowledgement, three probes independently
check the targeted vector, applied sequence and broad rank one.

```sh
zig build install-passage-replacement-bench
ANTFLY_BENCH_METRICS=1 \
ANTFLY_BENCH_REPLACEMENT_LARGE=1 \
ANTFLY_BENCH_REPLACEMENT_BACKLOG=1 \
ANTFLY_BENCH_REPLACEMENT_SEED_ROWS=4096 \
ANTFLY_EXPERIMENT_CAPTURE_STAGES=1 \
./zig-out/bin/passage-replacement-bench --suite-filter 'passage replacement times final acknowledgement' --require-no-skips
```

With the default 25,000-item limit, 97 journal records contributed 24,832
items and 12,416 vectors to one apply. The next window had 3,968 vectors.
The fixture reproduces the window size. Its small tree and local disk
do not recreate the retained corpus's cold I/O or checkpoint size.

In four sequential local Debug runs on the release branch, the two default
runs caught up in 12.18–13.31 s. A fixed limit of 2,048 items reduced
the longest HBC batch from 5.18–5.87 s to 0.62–0.63 s but increased
catch-up to 18.92–19.25 s. In a further traced pair, collection took
61–63 ms in total. The two large applies took 9.90 s combined and the
sixteen small applies took 11.28 s combined. The remaining time from
acknowledgement to observed equality grew from 1.87 s to 7.91 s.
That residual includes publication, scheduling and polling.

Two additional runs combined the fixed 2,048-item limit with
`ANTFLY_DERIVED_REPLAY_MAX_WINDOWS_PER_PUBLISH=4`. They caught up
in 14.33 and 14.34 s. The fixed limits are diagnostic controls. These
measurements do not establish a throughput gain from adaptive sizing.

The large fixture starts the resident maintenance scheduler by default.
Set `ANTFLY_BENCH_REPLACEMENT_MAINTENANCE=0` for the unscheduled control.
The short fixture keeps its previous default. For per-batch phase timing
set `ANTFLY_BENCH_WRITE_STALL_TRACE=1`. Run traced trials separately.

On Linux ARM64 with four vCPUs, 8 GiB and a 300-read-IOPS cap, the first
four unscheduled ReleaseFast trials with 4,096 seed rows all stalled on
batch 125 (one-based). The maximum was 2.15–3.01 s. Adding 1,024 seed
rows moved the stall eight batches earlier. With 8,192 seed rows it
occurred at batch 93. Each of those batches ended at 20,096 additional
rows beyond the initial marker. The traced 4,096-seed control spent
2.837 s of its 2.926 s maximum in a foreground source checkpoint, of
which 2.798 s was staging.

With maintenance enabled in the traced pair, checkpoint staging ran for
3.510 s in the background. The slowest acknowledgement took 808 ms,
including 360 ms for source WAL sync and 436 ms for primary WAL sync.
Those barriers protect different state. The test preserves both.

The first four trials reached equality in 2.15–3.28 s. The 97-record
apply took 0.94–1.08 s, below the adaptive threshold. Both settings
admitted identical window sizes. This fixture demonstrates a repeatable
checkpoint boundary and a way to separate it from replay window sizing.
The retained-corpus watchdog and write tail require their own traces.

A final VM check verified schedule selection in the receipt. The large
default had 738 overlapping reads, 1.79 s targeted visibility, 1.97 s
catch-up and 1.98 s broad rank one. Acknowledgement p95 / maximum were
270 / 764 ms. The unscheduled control reproduced the batch-125 stall
with 149 / 2,627 ms. Scheduling improved the maximum in this pair while
raising p95. Both verified 100 projected hits. One pair is insufficient
to establish a distributional improvement.

#### Replaying large replacement splits independently

Capture a single completed HBC apply with `ANTFLY_BENCH_METRICS=1` and
`ANTFLY_BENCH_SPLIT_CAPTURE=1`. Keep the capture, table and plan private.
Extract just that apply's member lines in order. Read the expected
load and member totals from its `antfly_bench_dense_matrix_load` summary.
Require zero rejected loads and zero fallback vectors. Use the stopped
pre-apply table when all requested keys belong to that snapshot.
For the first 97-record apply on the populated 4-bit shard, run

```sh
python3 scripts/bench/passage_split_capture.py "$TABLE" "$CAPTURE" "$PLAN" \
  --loads 76 --members 11717
cd zig
zig build install-retained-split-bench --release=fast
export ANTFLY_BENCH_SPLIT_TABLE="$TABLE" ANTFLY_BENCH_SPLIT_PLAN="$PLAN"
export ANTFLY_BENCH_SPLIT_LOADS=76 ANTFLY_BENCH_SPLIT_MEMBERS=11717
export ANTFLY_BENCH_SPLIT_MEMBERSHIP=admission ANTFLY_BENCH_SPLIT_PREFETCH=adaptive
export ANTFLY_BENCH_WAVE_RSS=1 ANTFLY_BENCH_DENSE_IO_DEVICE="$DEVICE"
./zig-out/bin/retained-split-bench \
  --suite-filter 'retained split matrix native lookup benchmark' \
  --skip-test-filter 'benchmark ' --require-no-skips
```

Use absolute paths and supply the Linux device major and minor as
`DEVICE` (for example `253:16`). Run on a read-only mount with the
VM's read cap applied. The decoder counts requested 4 KiB file pages
and excludes WAL vectors. The timed fixture samples actual device I/O,
including location lookup, and verifies all decoded coordinates after
each wave. Eviction covers the native immutable mappings. WAL state,
admitted membership filters and any compact checkpoint images can
remain resident.

Repeat with `ANTFLY_BENCH_SPLIT_NORMAL_REFS=1` to allow kernel read-ahead
only on artifact reference blocks. Leave the flag unset for the control.
To compare checkpoint representatives with full reference resolution,
set `ANTFLY_BENCH_SPLIT_PREFETCH=writer_lookup_series` and leave
`ANTFLY_BENCH_SPLIT_LOCATIONS_READY` unset. Both arms use the same
temporary compact images. Only the two middle cold/warm pairs redirect
identical payloads. The offline image scan measures the writer's
coverage and has a separate preparation cost. It cannot establish
live checkpoint overhead or public query latency.

The 76-load capture on the 1,112,064-row shard had 4,263 distinct
payload hashes. Excluding 30 WAL rows, the original locations touched
20,313 distinct 4 KiB payload pages across 20,479 page references.
On the 4-vCPU, 8-GiB Linux VM capped at 300 read IOPS, the isolated
replay ran in control, normal reference advice, normal reference
advice, control order. Each arm verified every digest cold and warm.

| Reference advice | Cold seconds | Device reads | Bytes | Warm ms |
| --- | ---: | ---: | ---: | ---: |
| Random | 202.73 | 60,807 | 282,779,648 | 33.56 |
| Normal | 127.03 | 38,137 | 335,147,008 | 32.70 |
| Normal | 127.08 | 38,137 | 335,147,008 | 32.53 |
| Random | 202.59 | 60,807 | 282,779,648 | 32.00 |

All warm passes issued zero reads. Normal advice reduced location time
from 163–164 s to 88–89 s at the cost of 18.5% more bytes. The full
apply that supplied these keys already had some pages resident and
also ran concurrent probes. These forced-eviction times measure storage
behavior independently of that scheduling.

For the one-leaf control, preserve all 166 members of load one and
set the expected totals to 1 and 166. Random reference advice took
8.39 s twice (2,534 reads and 10,850,304 bytes). Normal advice took
5.08–5.10 s (1,537 reads and 66,514,944 bytes). This sixfold increase
in bytes motivates a separate bounded experiment.

Set `ANTFLY_BENCH_SPLIT_BULK_REFS=1` alone with adaptive payload reads,
or `ANTFLY_EXPERIMENT_SPLIT_REFERENCE_ADVICE=1` in the DB loader. The
Linux experiment counts rows in location waves averaging at least
100 µs per row. After 512 such rows it advises up to 8 MiB of reference
files per wave, capped at 256 MiB per load session. It skips oversized
files and keeps the shared mapping policy unchanged. Look for
`antfly_bench_split_reference_advice` with benchmark metrics enabled.
Advice bytes measure submitted ranges. Use the device counters for
actual I/O.

Two cold storage replays took 155.78 and 155.88 s, each with 46,771 reads
and 335,769,600 bytes. Both advised 153,255,936 bytes. The one-leaf
control took 8.39 s with the original byte and read counts. All warm
passes issued zero advice and zero reads. These trials preceded the
128-descriptor scan bound and resource-manager opt-out check.
Repeating with both guards took 156.39 s (46,940 reads, 335,769,600
bytes) and 8.39 s (2,534 reads, 10,850,304 bytes) respectively.
The guarded warm waves took 33.39 ms and 3.43 ms with no device reads.

Separately, the offline `writer_lookup_series` comparison constructed
141,598,960 bytes of images and admitted representative directories for
1,405 of 2,688 blocks. Preparation took 82–117 s and reopening took
455–459 ms. The process peak of about 3.56 GiB includes the offline
scan. The shared arms redirected 2,534 vectors each. Every cold and
warm pass checked all 11,717 vector hashes.

| Resident compact metadata | Sharing | Cold seconds | Reads | Bytes |
| --- | --- | ---: | ---: | ---: |
| Random reference advice | Off | 121.70 twice | 36,531 | 183,468,032 |
| Random reference advice | On | 113.72–113.81 | 34,139–34,148 | 165,576,704 |
| Normal reference advice | Off | 46.09–46.22 | 13,861 | 235,835,392 |
| Normal reference advice | On | 38.22 twice | 11,478 | 217,944,064 |

Both controls in each series used the same images as the shared arms.
Sharing and bounded advice remain opt-in. The tested cold waves omit
primary-store contention and the other steps of HBC insertion.

#### Resident source metadata without an offline image

Set `ANTFLY_EXPERIMENT_RESIDENT_DIGEST_METADATA=1` to copy validated
source keys and index entries immediately after cold mapped block
validation. Leave the persisted metadata and sharing experiments off
for this comparison. This path accepts nonempty float32 blocks with
distinct 32-byte keys and no tombstones. Other blocks and denied
allocations keep native lookup. An existing compact image takes
precedence. Each lease charges the page-rounded image and its owner
against the existing 192 MiB catalog and 384 MiB process budgets.
Pinned old blocks keep their charges. This experiment spends anonymous
memory on metadata, adds no files and leaves exact payloads on disk.

On the stopped 4-bit fixture, request eviction of the source block
files with POSIX_FADV_DONTNEED before each process. Measure
`split_source_open` independently from the subsequent forced cold wave.
The opening interval includes source validation and image construction.
It excludes reference-store opening, membership setup and test eviction.

With a single 166-member load in native, resident, resident, native
order, source open took 25.15–25.24 s with identical 7,585 reads and
816,631,808 bytes. Both resident trials admitted all 2,688 source
blocks and charged 154,210,304 bytes. Native cold lookup took 8.38 s
and 2,534 reads versus 5.79 s and 1,760 reads with resident metadata.
Anonymous RSS after the cold wave rose from 106,300 to 256,892 KiB.

On all 76 loads, one resident run with normal reference advice took
46.09 s and 13,861 reads. One with bounded reference advice took
75.49 s and 22,664 reads. All decoded values matched the private
oracle. These are storage diagnostics on one shard. The extra memory
and cost of rebuilding metadata on warm opens still need evaluation
under concurrent recovery.

The populated DB diagnostic used both resident digest metadata and
bounded reference advice on the v0.3.x standalone binary. Its scratch
copy used the VM root device capped at 300 reads/s. The first replay
window processed 97 records and 12,416 supplied vectors in 115.68 s.
All 76 split loads resolved natively, with 51.9 ms in location lookup
and 82.25 s in payload access. The earlier run on the same shard had
54.88 s and 74.32 s respectively. Both had concurrent probes and
different cache histories. No advice submission was logged on the
resident run.

The 128 batches acknowledged 16,384 writes in 10.18 s, with p95
235 ms, maximum 746 ms and 903 overlapping active reads. The broad
replacement probe took 87.41 s on its first attempt. All three
freshness observations missed 90 s. Replay logged the target sequence
8,844 during close. The VM space guard then stopped the process.
This run established neither rank one while serving nor clean shutdown.

For diagnosis, `ANTFLY_BENCH_OBSERVE_LATE_REPLACEMENT=1` keeps the
three probes dispatching for up to 300 s after acknowledgement. A
completed response later than 90 s still fails the test, even when
the request started earlier. The stricter freshness gates still
apply when selected. This observation option was added after the
populated run.

Use `ANTFLY_BENCH_REPLACEMENT_WRITER_IMAGES=1` on Linux with the
frozen shard, `ANTFLY_EXPERIMENT_VECTOR_METADATA=1` and
`ANTFLY_EXPERIMENT_SOURCE_SHARING=1` to measure replay with the
streaming collector's decisions. The fixture reconstructs images in
physical writer order inside the test's private copy before opening
the replacement DB. It checks eviction of the images and native
payloads and reports reconstruction separately as
`passage_replacement_images`. This isolates the effect on replay.
Measure actual checkpoint costs with the incremental writer fixture.

With the expanded sampling credit, the retained 76-load test used
`ANTFLY_BENCH_SPLIT_PREFETCH=writer_lookup_series` and
`ANTFLY_BENCH_SPLIT_NORMAL_REFS=1` at 300 reads/s. Reconstruction
matched 616,536 of 1,109,120 live rows with peak charged scratch
93,720,768 bytes. Offline construction took 82.86 s and produced
146,275,056 bytes. Source open took 500 ms. Both arms used these
images and differed only in following the shared payload locations.

| Arm in execution order | Redirects | Cold reads | Cold bytes | Cold s | Warm ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Control | 0 | 13,861 | 235,835,392 | 46.21 | 33.25 |
| Sharing | 6,751 | 7,100 | 187,912,192 | 23.61 | 30.65 |
| Sharing | 6,751 | 7,098 | 187,912,192 | 23.61 | 32.47 |
| Control | 0 | 13,861 | 235,835,392 | 46.22 | 32.47 |

All 11,717 members matched the oracle on each pass. Warm passes
issued zero device reads. These timings cover replay matrix loads
in isolation. They exclude checkpoint ingestion and foreground search.

The populated 4-bit DB run on v0.3.x `f394349084` used writer images,
bounded reference advice, late observation and the 300-read/s VM root
device. Reconstruction took 99.50 s outside timing. All 16,384 writes
acknowledged in 15.68 s (128 batches, p95 322 ms, p99 515 ms, maximum
554 ms), with 1,410 overlapping active reads during writes. The first
replay window spent 34.45 s on native payload access and redirected
6,751 of 11,717 requests. The two apply windows took 61.25 and 10.56 s.

After final acknowledgement, targeted visibility took 82.07 s and
applied sequence advanced from 8,715 to 8,845 in 83.17 s. Broad rank
one was first observed at 140.65 s. The slowest broad request took
65.16 s, so observation time cannot pinpoint when the result changed.
All 100 projections and active tenant checks passed in the same
process. Close took 55.65 s. The run failed the 90 s observation
deadline. This single diagnostic does not qualify sharing by default.

### Checkpoint discovery on 4-bit leaves

During that run the full checkpoint at sequence 8,812 took 57.48 s.
The next delta spent 35.73 s discovering pending leaves, checked
10,062 entries and took 68.34 s overall. Its completion overlapped
close. Only 1.22 s went into rebuilding the scan blocks.

Run `zig build lib-vectorindex-test -Dtest-filter="quantized directory discovers"`.
The fixture compares identical posting bytes with and without the
authenticated membership hint in AFQD v3 header byte 7. Earlier readers
ignore this byte and check the same header CRC. Earlier writers left it
zero. A value of one indicates every row has members. Two indicates
that all memberless rows have exactly one sign bit per dimension, rounded
up to whole 64-bit words. Other layouts retain the conservative fallback.
For 768 dimensions and four extended bits the scan charge can
also describe a memberless row with five extended bits. The old control
must verify eight leaf payloads to resolve the ambiguity. The certified
width rules out this alternative for all eight leaves in a directory
containing an additional routing row. A missing required projection
still counts as debt and serving still verifies the payload checksum.

The first prototype certified only all-member directories. On the
populated replay at `471fa41cc4`, with query profiling enabled, discovery
took 56.99 s and close took 64.80 s. Targeted, applied and broad
observations arrived at 106.19, 106.77 and 178.98 s. Both the 60.34 s
and 75.26 s searches reported zero DB lock wait. This failed the
deadline. The mixed-directory test and the diagnostic counter
`passage_scan_discovery` were added after this run.

On the same populated benchmark at `285e450843`, maintenance checked
10,062 entries and requested 71 payload checks. Discovery took 604 ms,
the delta worker took 46.58 s and close took 6.62 s. The 128 batches
acknowledged 16,384 writes in 12.50 s, with 1,137 overlapping reads.
Write p95/p99/max were 273/389/458 ms. Targeted visibility took
102.02 s, applied sequence reached 8,844 in 103.83 s and broad rank
one arrived at 217.05 s. All 100 projections and the tenant checks
passed. The 90 s deadline failed. These are single observations with
different overlap between checkpointing and close.

`ANTFLY_BENCH_QUERY_PROFILE=1` profiles the outer DB calls but samples
the detailed search profile every 100 requests by default. Set
`ANTFLY_BENCH_QUERY_PROFILE_EVERY=1` for the diagnostic pass to include
the first broad attempt even under frequent targeted probes.

The every-request repeat on the same binary also observed 71 payload
checks over 10,062 entries. Discovery took 1.06 s and close 5.97 s.
Targeted, applied and broad observations took 115.90, 116.91 and
222.72 s. The same 100 projection checks and tenant checks passed.
This run also failed the 90 s deadline.

| Broad request | DB wall s | HBC s | Native lookup s | Fallback scoring s | Artifact reads s |
| --- | ---: | ---: | ---: | ---: | ---: |
| First | 82.48 | 73.72 | 37.63 | 33.35 | 33.55 |
| Slowest | 109.09 | 109.05 | 0.003 | 105.63 | 108.91 |

Timers nest. In particular, fallback scoring includes artifact reads.
Both requests had zero measured DB lock wait, 678 native scan hits
and 1,370 fallbacks over 2,048 leaves. Newer WAL state shadowed 1,300
leaves and deltas shadowed 70. Both scored 4,674 exact vectors, including
225 final reranks. The slowest call loaded 4,674 artifacts. The trace
does not distinguish waiting for the device from synchronization inside
the artifact reader. Reproduce the shadowed-leaf mix before changing
search effort or admitting an older scan row.

### Isolating the lagging source path

For a local control run `passage-replacement-bench` with
`--suite-filter "passage replacement times final acknowledgement" --require-no-skips`.
Set `ANTFLY_BENCH_REPLACEMENT_LARGE=1`, `ANTFLY_BENCH_REPLACEMENT_BACKLOG=1`,
`ANTFLY_BENCH_REPLACEMENT_SEED_ROWS=4096`, `ANTFLY_BENCH_METRICS=1`,
`ANTFLY_BENCH_WRITE_STALL_TRACE=1`, `ANTFLY_BENCH_QUERY_PROFILE=1` and
`ANTFLY_BENCH_QUERY_PROFILE_EVERY=1`. Record the logical native requests
and primary keys in `antfly_bench_dense_artifact_source`. A failed native
lookup may count in both. Other fast paths can contribute block hits.

Set `ANTFLY_BENCH_UNCHANGED_VECTORS=1` for cut diagnostics. Repeat the
isolated replacement trial with `ANTFLY_BENCH_DISABLE_UNCHANGED_VECTORS=1`
as a negative control. Use the suite filter above because disabling
the optimization deliberately fails the mixed-key regression. The scorer
permits only best-effort exact float32 loads in a query session with
a newer source at a pinned primary snapshot boundary. An existing
point probe cannot establish this proof. Resolve each key at that newest
boundary first and require a positive last mutation sequence no higher
than the posting cut. Leave changes, deletes and uncertain coverage to
the ordinary fallback. Skip publication to the member binding cache.
The staged WAL test holds an old lease through updates, a tombstone,
a concurrent insert, checkpoint and reopen, with and without WAL sealing.

The small main fixture saw posting/source cuts of 33/130 and 130/161
against primary 161. The first continued to use primary reads. The
second admitted native lookups. This checks routing under lag. It
does not reproduce the retained shard's cold storage working set.

On the matched 300-read/s populated shard with every-request profiling,
the control logged 4,665 primary keys after a sequence mismatch. Primary
access took 103.59 s of a 103.79 s broad call. The test-only candidate
logged 4,076 native attempts and 598 primary keys in a 19.64 s call
with mixed access. This does not establish that every native attempt
used the experimental path. Publication can race a multi-batch request.
Broad rank one arrived at 206.80 s and 107.85 s respectively. Both
missed the 90 s deadline. The candidate's close overlapped an extended
primary table rewrite. These observations predate the exact-batch lease
change and cannot qualify it.

With the matching-generation lease alone the retained DB trial reached
sequence 8,844 at 91.51 s and broad rank one at 189.64 s. A query
starting with mismatched coverage still sent 4,665 keys to primary
storage (90.50 s). Shutdown took 7.19 s. Both opened indexes reported
4 bits. These results precede the snapshot-based per-key path.

The ordinary exact scorer now keeps its matching float32 generation
until the scoring scope ends. The member-binding regression publishes
a replacement between two batches, checks both original distances,
checks lease release, and exercises the replacement and deletion in a
new session. A lookup proven safe for just one key cannot establish
this lease.

### Check generation width and separate close from catch-up

The standalone passage replacement benchmark checks both opened HBC
indexes after the optional cold reopen and before timed dispatch. With
`ANTFLY_BENCH_METRICS=1`, retain both `passage_replacement_quantization`
lines. Qualification requires `bits=4` for both roles. To check that a
fresh 4-bit fixture rejects an incompatible expectation, set
`ANTFLY_BENCH_REQUIRE_QUANTIZATION_BITS=1` and require
`UnexpectedQuantizationBits` before any timed writes. This override
only changes the assertion. It cannot convert a retained generation.

With `ANTFLY_BENCH_WRITE_STALL_TRACE=1`, correlate `antfly_close` phases
with `antfly_l0_pressure` intervals on the monotonic clock. The latter
record hard-limit pressure only. A long interval before a checkpoint
handoff alone does not establish that checkpoint installation blocked.
Keep close time separate from the deadline for observing rank one.

On v0.3.x `363de132a5`, 16,384 writes took 12.18 s with 1,087
overlapping reads. A broad request crossed from posting/source/primary
8,715/8,812/8,845 (reuse refused) to a current source. It loaded 586
primary keys in 18.59 s and 4,079 native keys. A subsequent request at
8,812/8,845/8,845 permitted reuse. Catch-up took 103.14 s and broad
rank one 105.34 s, exceeding the 90 s gate. This single trial does
not isolate the effect of reuse from the timing of publication.

Close took 649.35 s, including 649.17 s between projection shutdown
and executor deinitialization. An LSM table was being written in that
interval. The subsequent owner cancellation change brackets the primary
lane drain with `primary_drain` and `primary_drained`. The standalone
suite checks optional merge cleanup and acknowledged versions across
reopen for both per-owner and shared shutdown. Required merges continue
to honor their own cancellation contract.

### Measure the cost of deferring a full posting rewrite

On `563aa85530` the primary lane drained in 24 and 37 ms. Closing the
replacement still took 24.00 and 23.02 s. Both trials acknowledged all
16,384 writes and verified 100 projected hits and tenant scope. Broad
rank one took 84.24 and 103.34 s, so only one met the 90 s deadline.

Use the isolated replacement suite filter above. Set
`ANTFLY_BENCH_REPLACEMENT_VERIFY_REOPEN=1` in both arms. Production
finishes the checkpoint. Set `ANTFLY_BENCH_DEFER_CLOSE_CHECKPOINT=1`
only on the experimental arm. The control can explicitly set
`ANTFLY_BENCH_FORCE_CLOSE_CHECKPOINT=1`, which overrides deferral
and intentionally fails the paused rewrite test
if run without the suite filter. Check the log for an actual deferred
full checkpoint before attributing a difference to cancellation.

The extra probes run after timing and never extend the freshness gate.
Compare close, reopen, targeted and broad lookup separately and together
in `passage_verified_reopen`. This is a same-process reopen without cache
eviction. Both default searches must return the marker first, retain the
hit count and match the primary projections and tenant. Record
`default_same_rank` alongside `default_hits`. Adaptive costs can switch
between exhaustive filtered scoring and HBC after reopen, as observed
with 1,025 eligible vectors in the synthetic fixture. Separate HBC probes
on either side of close require identical IDs and pages at every rank.
They do not change the timed request plan. Neither check substitutes for
the independent frozen-query oracle or a process restart.

One matched pair on v0.3.x `04c990ea58` (4 vCPU, 8 GiB, 300 read IOPS,
4-bit retained shard, writer images and split reference advice enabled)
used the same ReleaseFast binary. The control ran first. The second run
confirmed deferral at sequence 8,812 with 181,806,124 captured WAL bytes.

| Measurement | Forced | Deferred |
| --- | ---: | ---: |
| Close | 20.056 s | 1.022 s |
| Reopen | 12.765 s | 1.249 s |
| First targeted read | 1.23 ms | 1.08 ms |
| First broad read after reopen | 6.437 s | 0.867 s |
| Write p95 | 244.6 ms | 243.0 ms |
| First broad read during replay | 65.43 s | 63.90 s |
| Catch-up after final acknowledgement | 97.18 s | 94.36 s |
| First broad rank one | 99.28 s | 96.24 s |

Both acknowledged all 16,384 writes, reached 8,845 in the original
process, and retained all 100 ordered hits and pages on both routes.
Both failed the 90 s observation gate. Close occurs after that gate's
measurements. The same-process reopen may benefit from retained pages
and leaves compaction work outstanding. Measure a cold process restart
and subsequent maintenance before extrapolating this pair.

For a fresh process, replace `ANTFLY_BENCH_REPLACEMENT_VERIFY_REOPEN`
with `ANTFLY_BENCH_REPLACEMENT_PROCESS_RESTART=1` on the isolated
4-bit replacement benchmark. Use the deterministic synthetic writes,
with or without a retained shard. On Linux the parent closes its scratch
database, syncs files, evicts only those files and checks their residency
with mincore. Other platforms report zero evicted pages and exercise
process recovery only. The child runs the same executable. It checks
the marker document, tenant, page, vector width, applied sequence,
targeted and broad rank one, and compares a length-prefixed SHA-256
digest of ordered HBC IDs and projected pages against the pre-close
result. Both HBC runs verify the projections against primary storage.

Record `passage_process_close` and `passage_process_reopen`. The child
reports DB open time separately from the first primary lookup, targeted
query and default broad query. These intervals exclude process launch,
API readiness and the subsequent fixed-route HBC verification. Linux
eviction does not clear host or device caches. Use
`ANTFLY_BENCH_DENSE_IO_DEVICE` for the parent cgroup's timed reads and
bytes through replacement. This sample ends before shutdown.

The Linux restart probe also reports `passage_restart_stage` intervals.
These are cgroup totals, including concurrent work. Do not add nested
intervals to the parent DB or persistent-index totals. Missing counters
are printed as null.

The cold process pair on v0.3.x `f6a9522fe1` reversed the earlier order
and ran deferral first. Both arms used the same 300-read/s device,
verified eviction, 4-bit indexes and 16,384 acknowledged synthetic writes.
Both recovered sequence 8,844, verified tenant and projection contents
and reproduced the fixed-route top 100 in order.

| Measurement | Forced | Deferred |
| --- | ---: | ---: |
| Write p95 | 230.8 ms | 224.7 ms |
| First broad search during replay | 50.75 s | 49.66 s |
| First broad rank one | 82.32 s | 79.97 s |
| Closed DB | 16.735 s | 1.170 s |
| Verified evicted pages | 1,570,497 | 1,800,776 |
| Child DB open | 107.59 s | 204.28 s |
| Full text within open | 82.70 s | 82.70 s |
| Dense within open | 12.73 s | 109.06 s |
| First broad search after open | 8.22 s | 33.71 s |

Deferral moved substantial work into cold recovery. Keep it test-only.
Embedded open includes all indexes and does not measure the HTTP server's
early document-read path. This comparison isolates one shutdown policy
on the instrumented fixture, not overall performance at release defaults.

#### Mandatory text checksums at cold admission

In the isolated Linux replacement fixture, use the process restart and
device counters above. Keep close checkpoint completion enabled. Leave
storage experiments unset. The child now inherits the text checksum,
mapped page and DB open profiling switches. To disable all bounded
mapped text checksum hints for a negative control, set
`ANTFLY_BENCH_TEXT_CRC_HINTS=0`. Compare the `text_segments` interval
separately from query time. The control switch also affects later
section checks. The additional `source_blocks`, `source_inventory`,
`source_reclaim` and `source_directory` intervals split writable
source-vector open within DB open.

One before/after pair on the retained 4-bit shard used 128 batches of
128 supplied vectors, 4 vCPUs, 8 GiB and 300 device reads/s. Both runs
explicitly requested checkpoint completion on close. The control binary
had SHA-256 `6a379b66080bdf744d74fcceddbdb460af17d16bc9be6334dd271c08849fec93`.
The v0.3.x candidate `293801176d` had SHA-256
`7f810bbdc9d02b2b95e551ea18400c8894a37dc9bdb12fd3a6133a98f6d487a9`.
Both used default text settings. The candidate applied bounded read-ahead
to the mandatory metadata checksums before the first query.

| Measurement | Control | Candidate |
| --- | ---: | ---: |
| Verified evicted pages | 1,534,319 | 1,534,330 |
| Text segment admission | 82.813 s | 4.084 s |
| Text admission device reads | 24,868 | 1,212 |
| Text admission bytes | 101,859,328 | 101,912,576 |
| Source vector open | 26.759 s | 26.957 s |
| Dense WAL materialization | 12.004 s | 12.088 s |
| Total child DB open | 134.385 s | 55.405 s |
| First broad query after open | 7.896 s | 7.993 s |
| Write p95 (nearest rank) | 283.0 ms | 341.1 ms |
| Active reader successes (errors) | 12,969 (0) | 11,876 (0) |
| Same-process catch-up | 127.395 s | 114.601 s |
| Same-process broad rank one | 129.739 s | 115.948 s |

Both recovered the acknowledged marker and all 100 ordered HBC hits
with projected pages. Both failed the 90 s replacement deadline.
The active reader used a separate small DB. These runs isolate restart
cost on a populated replacement shard and do not qualify HTTP serving.
The text stage accounts for 23,656 of the 23,735 fewer reads during
DB open. A single pair cannot establish a write or convergence speedup.

#### Isolate shared reads during replacement

Run the populated Linux fixture with the same 4-bit source, worker
pause, process restart, metrics and device counters on every arm.
Set all three switches in both arms.

```sh
export ANTFLY_BENCH_REPLACEMENT_WRITER_IMAGES=1
export ANTFLY_EXPERIMENT_VECTOR_METADATA=1
export ANTFLY_EXPERIMENT_SOURCE_SHARING=1
```

Set `ANTFLY_BENCH_IGNORE_IMAGE_REDIRECTS` to 1, 0, 0 and 1 in four
separate processes. Each reconstructs the same writer decisions in a
fresh scratch DB. The control validates and uses the compact directory
but ignores the shared locations attached from disk. Live checkpoint
writers run with identical settings. Use the single replacement suite
filter. The control would deliberately disable redirection in other
on-disk sharing tests. Omit the control switch for ordinary runs.

Check `passage_image_admission` for complete compact coverage before
dispatch. Compare `native_redirects` in the matrix reports and require
zero on controls and positive counts on candidates. Keep the private
`passage_image_results` digests for comparison. Require identical
ordered IDs and projected pages for the fixed HBC route and check
the timed result separately. Report mismatches even if adaptive routing
differs. Compare replay device reads and bytes, split location and
payload time, cold broad latency, convergence, close and recovery.
Do not count late observations as passes. The active reader and cold
restart checks are unchanged. Offline generation reconstruction remains
outside replay timing and must be reported separately.

On v0.3.x `395d362615` the arm64 ReleaseFast executable had SHA-256
`efa093d23e801cd2676efcb6af48d42654fb54e3d51e9b8c485db06021ace20e`.
The first shared arm finished replay but failed to evict every page
before restart. Retain that measurement through replay and exclude its
restart. The series resumed with the second shared arm and second
control, then ran one additional shared arm for restart coverage.

| Arm in order | Image build s | Replay reads | Replay MB | Split payload s | First broad s | Write p95 ms | Catch-up s | Rank one s | Cold DB open s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Control | 79.17 | 28,657 | 346.87 | 68.70 | 63.85 | 248.8 | 115.20 | 117.08 | 31.98 |
| Shared | 68.33 | 25,739 | 285.75 | 36.64 | 65.39 | 249.4 | 93.69 | 94.99 | Unverified |
| Shared | 80.69 | 27,403 | 506.97 | 40.77 | 69.78 | 275.6 | 102.97 | 104.17 | 30.37 |
| Control | 92.97 | 33,186 | 336.24 | 69.17 | 73.40 | 217.6 | 124.06 | 126.16 | 33.47 |
| Shared | 80.72 | 20,880 | 238.99 | 37.99 | 51.97 | 229.7 | 79.35 | 79.64 | 31.65 |

All five opened 2,688 compact blocks before dispatch and acknowledged
16,384 writes. Shared runs attached 2,557 redirect directories and
redirected 8,161 of 14,677 split vector requests. Controls redirected
zero. Both result digests matched across all arms, all 100 projected
hits and tenant checks passed, and the small active DB recorded
54,174 successful reads with zero errors. All four verified cold
restarts reproduced the ordered HBC hits. Split payload time overlaps
the broad probe. Replay reads include concurrent activity. MB is decimal.

Only the additional shared arm met the 90 s deadline. Replay read counts
and split payload time separated across arms, while first broad latency
and write p95 overlapped. One shared arm read more bytes than either
control. This comparison does not establish steady-state writer overhead,
warm latency or suitability as a default.

The preceding default-storage diagnostic on `2033fc6ed5` measured
40.83 s and 7,822 reads for 2,816 native source blocks during reopen.
Inventory, reclamation and directory setup together took under 0.1 s
with zero reads. With compact metadata the four verified restarts used
175–177 reads for source blocks. Both arms used compact metadata, so
that difference cannot be credited to payload redirection.

Subsequent fixtures retry transient page residency before restart with
1, 4, 16 and 64 ms sleeps, retaining the final mincore requirement.
They also report `quantized_append_load_ms` separately. Older append
compute timings included the existing quantized posting lookup and
clone. These are wall times and can include storage waits.

#### Mapped posting deltas

The immutable base advised mandatory quantized checksum ranges, but
directories borrowed from a mapped delta omitted that advice. The
regression in `native posting initial acceleration` failed on v0.3.x
`9fc477034c` because the directory did not inherit its segment's
mapping state. The companion heap-backed replacement test requires
advice to remain off. Verification still runs on first use.

One matched pair with shared writer images on v0.3.x compared
`9fc477034c` (SHA-256
`c8c0da89c26edb03e92f86fcc9eae15be7d2b8ae94bd0c221a3a12863063c9b2`)
with `dcbd395f3b` (SHA-256
`f76f8f55542d48cd362ea9e75ad2201ed0218dcb5fe9b082efae447e19a7f50f`).
Both ran with open profiling, 8,161 split redirects, the same
4-bit retained source, 16,384 writes and the same 300-read/s limit.
The candidate opened 1,781 delta scan directories across two deltas.

| Measurement | Before | After |
| --- | ---: | ---: |
| Offline image reconstruction | 92.58 s | 76.76 s |
| Existing quantized posting loads, both batches | 44.647 s | 4.768 s |
| Quantized compute, both batches | 158 ms | 151 ms |
| Split vector load, both batches | 38.97 s | 47.61 s |
| Replay reads | 25,805 | 15,400 |
| Replay bytes | 266,248,192 | 230,649,856 |
| First broad replacement probe | 67.52 s | 41.64 s |
| Write p95 | 238.9 ms | 214.4 ms |
| Same-process catch-up | 94.38 s | 62.87 s |
| Broad rank one | 96.30 s | 64.03 s |
| Cold DB open | 32.20 s | 32.21 s |

Both matched the previous control's timed and fixed-route digests.
All four tenant and projection checks across the two trials passed,
and both verified 100 ordered HBC hits after cold restart. Only the
candidate met the deadline. The broad replacement probe is a single
request under replay load and does not measure the scheduled wave.
This experiment isolates mapped delta advice with sharing enabled.
It cannot qualify the shipping storage configuration.

The reverse pair ran the identical candidate first and control second.
Both met 90 s and matched both earlier result digests. All 100 ordered
HBC hits survived verified cold restart in both runs.

| Measurement | After (first) | Before (second) |
| --- | ---: | ---: |
| Offline image reconstruction | 90.96 s | 110.18 s |
| Existing quantized posting loads | 8.131 s | 38.668 s |
| Split vector load | 43.38 s | 38.71 s |
| Replay reads | 16,859 | 22,755 |
| Replay bytes | 275,496,960 | 261,373,952 |
| First broad replacement probe | 43.27 s | 55.54 s |
| Write p95 | 245.3 ms | 265.1 ms |
| Same-process catch-up | 70.68 s | 88.13 s |
| Broad rank one | 72.15 s | 89.35 s |
| Cold DB open | 32.07 s | 32.20 s |

Both candidates beat both controls on physical read count, posting load
time, first broad probe latency and catch-up. Bytes read and write p95
overlapped. These are two observations per arm. They do not measure
the independent eight-query serving wave or the live writer cost.

On the same `dcbd395f3b` binary, omit writer images, sharing and
persisted metadata. Set `ANTFLY_EXPERIMENT_RESIDENT_DIGEST_METADATA`
to 0, 1, 1 and 0. The first default used the unset value. These are
direct embedded calls with a deliberate backlog, diagnostics and a
small separate active reader. Keep the original timed arrival plan
for the independent HTTP test.

| Arm | Location s | Payload s | Replay reads | Replay MB | First broad s | Write p95 ms | Catch-up s | Rank one s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default | 31.633 | 60.125 | 28,091 | 335.23 | 54.21 | 329.0 | 109.61 | 110.89 |
| Resident | 0.051 | 60.715 | 19,334 | 353.86 | 48.16 | 185.2 | 86.85 | 89.10 |
| Resident | 0.052 | 68.169 | 19,093 | 299.04 | 50.07 | 280.5 | 92.65 | 93.77 |
| Default | 37.012 | 66.241 | 30,361 | 390.67 | 63.33 | 340.4 | 125.75 | 128.31 |

Location and payload are the summed native timings for the two split
matrix loads. The resident runs admitted all 2,688 source blocks and
reported 137,799,680 compact bytes before dispatch. This excludes
page rounding and ownership costs. Both beat both defaults on read
count and catch-up. Payload time overlapped. Only one met 90 s.
Replays acknowledged all writes and verified projections, tenant scope
and rank one. Every restart recovered all 100 ordered HBC results.
The child in this binary used default residency in every arm. Subsequent
fixtures forward the residency option so restart cost can be measured
with the same policy. Do not use this series to claim a restart benefit.

### Resident digest rows

Subsequent builds of the same opt-in experiment retain 72 bytes per
eligible row instead of constructing another serialized metadata image.
For 1,109,120 live rows this is 79,856,640 bytes before page rounding and
lease accounting. Record actual admitted blocks and bytes from
`source_vector_open_profile`. Do not infer admission from the flag.
The aggregate and per-catalog budgets still apply. A partial directory
uses native lookups on unadmitted blocks.

The reader checks full keys, source sequence and revision. It keeps
the original payload checksum and norm. Hash ties, multiple versions,
tombstones, noncanonical scales and offsets beyond the 32-bit range
use the native block path. No files change. Run the two
`cold mapped vector blocks retain digest metadata` tests for lookup,
export, old-lease lifetime, payload corruption and budget fallback.
For timing, repeat the default and resident arms with no writer image,
compare the first open and child reopen separately and verify both
roles report four bits.

On v0.3.x `0e81d9d1ec`, both resident runs admitted 2,688 blocks and
79,856,640 bytes of rows. Both controls admitted zero. Each run used
the same retained source, 4-bit indexes, 128 batches of 128 supplied
vectors, paused replay until acknowledgement, one separate active
reader, 4 vCPUs, 8 GiB and a 300-read/s cap. No writer images or
payload redirects were used. Runs are in execution order.

| Arm | Location s | Payload s | Replay reads | Replay MB | Write p95 ms | Catch-up s | Rank one s | Child open s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Resident | 0.051 | 74.28 | 20,101 | 300.50 | 239.6 | 101.84 | 103.01 | 74.59 |
| Default | 49.639 | 72.08 | 29,571 | 335.45 | 447.6 | 144.65 | 145.86 | 100.40 |
| Default | 39.050 | 71.26 | 29,781 | 349.30 | 379.9 | 133.60 | 134.82 | 92.16 |
| Resident | 0.051 | 79.61 | 18,701 | 294.07 | 192.7 | 103.50 | 104.87 | 91.50 |

Both resident runs beat both controls on read count and catch-up.
Payload loads were slower. All four exceeded 90 seconds, caught up
in-process, verified 100 projected hits and tenant scope, then recovered
100 ordered hits in a separate process. The active reader reported no
errors in 10,647, 15,540, 14,784 and 10,853 completions respectively.
Its separate small index does not measure read pressure on the
replacement shard. Child open is embedded DB open after eviction,
distinct from public document readiness. Keep residency opt-in.

### Four-bit leaf split routing diagnostic

From `zig/`, run the production two-way k-means partitioner and the
RaBitQ codec without building the server.

```sh
zig test --test-filter 'four bit split routing' --dep antfly_vector -Mroot=lib/vectorindex/src/hbc_index.zig -Mantfly_vector=lib/vector/src/mod.zig
zig test --test-filter 'posting row selection' --dep antfly_vector -Mroot=lib/vectorindex/src/hbc_runtime.zig --dep protobuf -Mantfly_vector=lib/vector/src/mod.zig -Mprotobuf=lib/protobuf/src/root.zig
```

Each distribution uses 512 synthetic unit vectors in 768 dimensions,
64 independent queries and three initialization seeds. The query visits
the nearer child only. Compare membership of the exhaustive cosine top
100 with that child. This isolates routing loss. It excludes posting
scoring, production traversal, tenant filters, disk traffic and updates.
All arms use the same generated inputs and initial RNG state per seed.

| Signal | Exact routing recall@100 | Decoded routing recall@100 | Members changing sides | Exact rows inspected for radius |
| --- | ---: | ---: | ---: | ---: |
| 0 | 56.38% | 56.60% | 9.64% | 5–7 |
| 0.12 | 73.15% | 73.13% | 0.07% | 24 |
| 0.40 | 100% | 100% | 0% | 106 |

Measuring cosine radius directly on the normalized reconstructions
excluded 14 original rows across nine splits. Replacing the 128 rows
closest to the partition boundary with exact values and repartitioning
still excluded six. Routing ambiguity and radius uncertainty differ.

For the decoded partition, project the child center onto the unit
coding origin and its orthogonal complement. The stored origin dot
supplies the first term. Bound the second using the residual length
times sqrt(2 - 2 cos), where cos measures alignment of the unit residual
with its decoded direction. Visit the lowest possible dot first and
stop when no remaining row can lower the observed minimum. All nine
minima matched exhaustive float32 dot products. The numeric slack is
experimental. Production would need conservative rounding, non-unit
origin handling and a safe fallback when a bound cannot be certified.
The row counts exclude the oracle and describe logical payload requests.

The current splitter needs the matrix again for the radii and to
encode both children. To avoid that load, retain the original scoring
origin and select complete, version-matched rows in membership order.
Keep the routing centroids separate. Require an exact fallback for
missing or stale codes and verify append, split, restore and recall
on retained leaves before considering a production change.

`passage_replay_progress` records observed sequence changes, longest
interval without observed advancement and successful continuing reads
through the last observed change. Sampling can combine multiple commits.
The benchmark still reports missed deadlines independently of catch-up.

Set `ANTFLY_BENCH_SPLIT_CODES=1` only in a separate diagnostic trial.
The splitter first constructs its normal exact matrix. For each
available four-bit posting it then joins member IDs to scoring rows,
re-encodes the exact vectors and compares codes, both factors, residual
norm and centroid dot product. A staged overlay permits inspection of
the pinned predecessor for this diagnostic only (`prior=true`).
Missing members and disagreements require further investigation.
Even perfect agreement cannot replace production mutation fences.
`split_external` counts distinct IDs per split submitted to the external
matrix loader after workspace hits. `matched_external` counts the
intersection of those IDs with the validated codes. In contrast,
`split_codes` covers the whole leaf, including newly appended rows.
Neither counts physical reads. Exclude these timings from comparisons.

In the retained 4-bit diagnostic with resident digest rows on both
open and restart, 95 binary splits requested 14,677 external rows.
The audit first tried the native view and then resolved paired
membership and quantization through the pinned generation, requiring
clean posting state and matching payload and mutation versions for
the latter path.

| Source | Splits | External rows | Matching external codes |
| --- | ---: | ---: | ---: |
| Native directory or row snapshot | 31 | 4,614 | 4,614 |
| Resolved generation values | 62 | 9,823 | 9,823 |
| Unavailable after WAL or overlay changes | 2 | 240 | 0 |

The 14,437 matches (98.4%) are a coverage measurement. Production
would need to establish freshness without loading originals. Repeated
IDs in different splits count separately. The experiment loaded all
exact rows and made no change to partitioning or pruning.
The replay acknowledged 16,384 writes and advanced twice from 8715
to 8844, with an 83.39 s longest observed plateau and 9,518 successes
on the separate active reader through the last advance. Catch-up at
100.60 s and rank one at 101.93 s exceeded the 90 s deadline. Tenant
and projection checks passed. The child recovered the same sequence
and 100 ordered HBC hits.

### Reusing four-bit rows during append-only splits

The review branches enable reuse by default for eligible append-only
splits. Set `ANTFLY_HBC_SPLIT_REUSE=0` to force exact splits for
subsequent writes. This does not change existing partitions.

From `zig/`, run the synthetic activation and restart regression with
no server or retained data.

```sh
zig build install-passage-replacement-bench
python3 ../scripts/bench/passage_split_reopen.py zig-out/bin/passage-replacement-bench
```

Each arm seeds 512 rows and appends 1,024 with a 16-row leaf limit.
The default must reuse at least one prefix. The exact arm must reuse
none. Each arm must reproduce its own ordered top 100 after restart.
Before both eager paths persisted the clean child posting state, the
exact arm failed with `ChangedReopenedHbcRanking`. Comparing the two
arms against each other would conflate recovery with ANN routing.

The standalone benchmark also accepts `ANTFLY_BENCH_SPLIT_REUSE=1`
for diagnostics. Leave `ANTFLY_BENCH_SPLIT_CODES` unset. Require
nonzero `split_reuse` counts on the default arm and zero on the
control. Start both from the same snapshot. Keep resident digest
rows on in both arms. The standalone Zig test above also exercises
the append and fallback cases when filtered by `four bit split`.

Require broader recall validation before merge. Compare multiple
fresh builds per arm against an exhaustive scoped cosine oracle on
held-out real queries, including selective filters and multiple tenants.
Report paired differences at 10 and 100 and repeat after updates,
deletes and reopening. Synthetic counts below are insufficient.

The candidate accepts a version-matched four-bit cosine posting from
the pinned mutation base only for known-new external writes, an
unchanged ordered prefix with no current-batch IDs, and a complete
batch suffix. The routing matrix uses normalized reconstructions for
the prefix and original transformed values for the suffix. Children
retain their original scoring origin, codes and factors for old rows.
New rows are encoded at that same origin. The runs below used the
whole unit sphere for each child, which can weaken pruning.

On the same v0.3.x Linux standalone binary (SHA-256
`ec71d39f3bc4696ad501d9f185bd12f6e405353eb1dbf14fc3fd26c99b4a9f3c`),
the four runs used the resident digest setup above. The candidate
decoded 14,385 rows in 91 of 95 splits each time.

| Arm | Replay reads | Replay MB | Longest plateau s | Catch-up s | Rank one s | Write p95 ms | Child open s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Reuse | 7,822 | 202.22 | 31.21 | 36.73 | 41.46 | 201.1 | 87.06 |
| Exact | 19,035 | 293.80 | 86.71 | 104.89 | 107.27 | 235.5 | 100.92 |
| Exact | 19,918 | 301.90 | 91.15 | 107.55 | 110.10 | 274.3 | 101.29 |
| Reuse | 7,718 | 198.42 | 31.96 | 36.16 | 40.81 | 227.5 | 92.05 |

All trials acknowledged 16,384 writes. The separate active reader
reported zero errors. Each trial verified 100 projections and tenant
scope and recovered its own ordered HBC results in a fresh process.
Both controls exceeded the 90 s observation deadline. The split
experiment changes ANN routing, so cross-arm recall needs a separate
exhaustive comparison.

For a separate quality run set `ANTFLY_BENCH_SPLIT_RECALL=32`.
After timing ends, alternate the archive and other tenant filters
on 32 deterministic held-out query vectors, forcing the HBC route.
Supply the full set of 16,384 inserted IDs, including both tenants,
as the corpus restriction. Do not supply the expected ranking or a
tenant-specific ID set. The first unrestricted control encountered
an ID outside the oracle universe and stopped before recording recall.
Recompute cosine order in float64 over eligible synthetic writes.
The checker rejects duplicate, out-of-scope, unknown and misprojected
hits. Missing hits contribute zero. This assesses synthetic writes
on the retained tree. It does not measure OfficeQA answer quality.

The scoped comparison used one run per arm on Linux binary SHA-256
`c9d6ef6cdf62b2fe77db6d4cdd4da98cd4f58707ae0300b34306fd10137ce330`.
Each arm returned 100 unique projected hits per query. The two tenant
populations had 8,704 and 7,680 eligible rows. The candidate reused
codes in 91 splits. Both recovered their own 100 ordered marker hits.

| Measure | Exact splits | Reuse | Reuse minus exact, pp (95% interval) |
| --- | ---: | ---: | ---: |
| Recall@10 | 123/320 (38.44%) | 122/320 (38.13%) | −0.31 (−1.56 to +0.94) |
| Recall@100 | 1,154/3,200 (36.06%) | 1,149/3,200 (35.91%) | −0.16 (−0.59 to +0.31) |

For each cutoff, pair scores by query ordinal and sample 32 differences
with replacement 20,000 times (Python `random.Random(8135).choices`,
reset for each cutoff). Report sorted mean differences at zero-based
positions 499 and 19,499. This captures variation across these queries
only. It excludes build variability. At 100, five queries improved,
15 tied and 12 declined, with differences ranging from −3 to +5 pp.
These data do not establish equivalent recall. This diagnostic includes
a 16,384-ID restriction and mixes cold and warm queries (median 400
and 257 ms). It cannot evaluate the separate warm latency gate.
Use repeated serving waves and independent relevance judgments before
changing production behavior.

### Follow-up split bound (benchmark only)

The next variant encloses each child in the original leaf's spherical
cap translated to the new routing center. A lower bound on distance
from the opposite direction gives an upper bound on distance from
the child center. Invalid centers and unknown radii fall back to the
whole sphere. No exact vector reads are needed for this bound.
The standalone `four bit split` tests check 4,225 angle pairs and
18,432 exact member distances across the routing treatments. Inspect
`split_cap` for how often a useful bound survives repeated appends.
The timing and recall results above predate this variant.
The 1,024-row local restart check recovered 100 ordered hits on both
branches but did not activate split reuse. It cannot establish the
new bound's effect on pruning or recall.

### Retained split bounds and continued reads

On the v0.3.x standalone Linux binary at `70766d6562` (SHA-256
`101b88eec70861ccb0374f06f9f5613d59341983639771953f38a38ea7ad25e8`),
each trial started from a fresh copy of the retained replacement
shard. Both opened indexes reported four bits. Use the 128 × 128
backlog, post-acknowledgement replay, process restart and 32-query
recall setup above with split reuse enabled. Run serially on the
4-vCPU, 8-GiB VM capped at 300 reads/s. Only the first arm set
`ANTFLY_EXPERIMENT_RESIDENT_DIGEST_METADATA=1`. For the third arm
also set `ANTFLY_BENCH_READ_REPLACEMENT_SEED=1` and supply the
private historical row via `ANTFLY_BENCH_REPLACEMENT_READER_ROW`.
This checks the existing row on the replacement shard itself.
The other two arms read a separate active index.

| Metadata and reader | Write p95 / max ms | Reads during dispatch / total | Max read ms | Replay device reads | Targeted / caught up / broad rank one s | Child DB open s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Resident, separate | 257.5 / 347.3 | 922 / 4,744 | 3.81 | 7,293 | 33.46 / 35.72 / 40.31 | 90.01 |
| Native, separate | 308.3 / 643.7 | 1,381 / 5,967 | 2.52 | 13,438 | 33.01 / 34.13 / 49.87 | 65.39 |
| Native, same shard | 209.2 / 949.9 | 130 / 5,023 | 1,218.04 | 14,045 | 32.16 / 33.29 / 54.17 | 57.39 |

Each arm reused 14,385 rows in 91 of 95 splits. All 32 per-query
hit counts at both cutoffs matched the earlier whole-sphere reuse run.
Equal counts do not establish identical rankings. With residency,
all 182 child radii fell below the unit sphere diameter, but only
six were smaller than a hemisphere. No pruning speedup is established.
The resident child admitted 2,816 blocks and 81,008,640 bytes of rows.
Its source-block open took 57.19 s and 7,818 reads. The native children
used 7,816 and 7,819 reads. These are fully evicted embedded opens.
The public primary-read readiness gate needs a separate server trial.

All reader loops reported zero errors. The same-shard run advanced
from 8,715 to 8,843 in process with 3,050 reads through its last
observed advance. The longest observed plateau was 29.53 s.
All runs verified 100 projected hits and tenant scope and recovered
their own 100 ordered HBC hits in a fresh process. These loops issue
targeted queries as each previous one finishes. They cannot measure
scheduled skips or HTTP errors. One run per configuration is
insufficient to infer a latency improvement from residency.

### Distinguishing device stalls from query work

Use Linux guest `time.monotonic_ns()` immediately before reading
`/sys/block/vdb/stat` every 50 ms. Write each timestamp followed by
all whitespace-separated counters on one line. Start before dispatch
and stop after the last response. Run
`python3 passage_io_trace.py --disk-stats w8.log disk.txt`.
The report brackets the cold interval only. It rejects gaps over
150 ms, counter resets and incomplete coverage. These whole-device
samples include other VM traffic and partial boundary intervals.
Keep serving cgroup counts separate. Cumulative read milliseconds
can include many concurrent requests.

Matched four-bit DB waves on the same 300-read/s VM, in run order.
All cold and warm orders and projections matched the independent
oracle. Warm p95 uses 80 sequential calls after the scheduled waves.
No split reuse is evaluated here. A fresh generation is built before
each wave. Peak process RSS including preparation was 2.74–4.01 GiB.
The last two runs waited 30 s after `passage_wave_ready` on tmpfs.
The first five bins cover approximately five seconds after release.

| Revision | Preparation s | Cold wave / slowest s | Serving reads / MB | Device reads/s first five bins / rest | Warm p95 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| 2695236f60 | 169.43 | 14.45 / 14.24 | 3,209 / 168.96 | 292 / 182 | 38.36 |
| 70766d6562 | 172.41 | 14.55 / 14.14 | 3,202 / 168.64 | 285 / 183 | 34.07 |
| 70766d6562 | 175.49 | 14.09 / 13.70 | 3,209 / 169.04 | 296 / 187 | 35.80 |
| 2695236f60 | 177.40 | 14.12 / 13.58 | 3,194 / 169.24 | 292 / 186 | 33.84 |
| 70766d6562 delayed | 178.46 | 13.78 / 13.38 | 3,184 / 169.11 | 291 / 193 | 37.68 |
| 70766d6562 delayed | 175.94 | 13.83 / 13.24 | 3,188 / 168.47 | 289 / 192 | 33.85 |

Both revisions exceeded the 12 s release target. Waiting after
preparation did not remove the slowdown. In the four undelayed runs
mean cumulative device read time per completed read rose from
0.40–0.61 ms during the first five bins to 145–153 ms afterward.
This identifies a device queueing or service delay. It does not
identify the host-side cause. In separate uninstrumented runs on
`70766d6562`, one cold caller took 4.41–4.95 s (1,138–1,141 reads).
The width-capped sparse control took 11.59 s for eight queries,
2,458 reads and 64.89 MB, with 26.79 ms sequential warm p95.

### Default split review on the matched VM

The retained pair ran the v0.3.x standalone binary at `da0974e4ca`
(SHA-256 `408bcaf6589ea10872ebe593c74e8b0d9fdefe0acf4a1959707c7ffc8a1a72c9`).
Use the same-shard setup above without resident digests. Leave
`ANTFLY_BENCH_SPLIT_REUSE` unset. Run defaults first and then
`ANTFLY_HBC_SPLIT_REUSE=0` from the same original snapshot. Both
acknowledged 16,384 writes and served a previously indexed row from
the replacement shard while ingest and catch-up proceeded.

| Metric | Exact | Default |
| --- | ---: | ---: |
| Reused splits | 0 | 91 |
| Writes s | 11.85 | 11.34 |
| Write p95 / p99 / max ms | 224 / 335 / 757 | 272 / 340 / 485 |
| Overlapping reads during writes | 146 | 127 |
| Reader successes / errors | 9,631 / 0 | 4,699 / 0 |
| Slowest continuing read ms | 673 | 1,050 |
| Replay reads / MB | 29,053 / 342.87 | 14,007 / 295.59 |
| Longest observed plateau s | 86.40 | 35.86 |
| Targeted / caught up / broad rank one s | 101.67 / 102.21 / 104.32 | 37.58 / 39.08 / 50.37 |
| Final applied / target | 8,844 / 8,844 | 8,843 / 8,843 |
| Synthetic recall@100 hits out of 3,200 | 1,154 | 1,152 |
| Evicted child DB open s | 50.14 | 56.44 |

The exact arm failed the 90 s deadline and continued under late
observation. Both verified projections and tenant scope and reproduced
100 ordered hits across process restart. The serial reader loops cover
different durations. This single pair shows faster catch-up with
higher write p95 and a slower worst read. The pair does not establish
a sustained latency bound or HTTP readiness.

### Scoped quality check on frozen page vectors

Use `passage_split_quality.py scoped.json unique.f32 quality.json`
on the private host with the precision inputs above. Treat the output
as private. In the replacement test binary, `ANTFLY_BENCH_SPLIT_QUALITY`
selects a separate quality-only run in place of the timed backlog.
Point it at that output. Set `ANTFLY_BENCH_SPLIT_ORDER` to 17, 31 and
83, with one fresh exact and default DB per order. Run only the
`passage replacement times final acknowledgement` suite filter.
Pass the logs as `{order: (exact_text, default_text)}` to
`passage_split_quality.compare`. It rejects missing activations,
unpaired scopes, partial runs and inconsistent reopens. Use the same
quality JSON file for every run. The comparison checks its SHA-256
digest across both arms and all orders. Earlier logs without the
digest need a fresh run.

Use Python seed 812 to reserve eight held-out pages per scope, excluding
the query vectors. Sample 4,096 distinct byte vectors from the remaining
union of eligible members. Preserve the two tenant labels by mapping
them to local aliases. Restrict by the original scope membership within
the sampled tenant, adding every foreign row to the ID restriction so
the DB must still apply the tenant filter. This isolates routing from
predicate compilation. Each probe has 584–847 eligible rows. Compare
forced HBC against exhaustive cosine with double-precision accumulation.
All six builds used 128-row full-index batches, checked unique IDs and
projected page and tenant fields, and verified each ordered top 100 after
closing and reopening the DB. These reopens are in-process.

The Linux arm64 ReleaseFast fixture SHA-256 was
`4ae8af230e0c0d50d114458a7116b1b99c0fb0fe1e97c4e34f4680e828f1b969`. Default reused
34, 34 and 33 splits. Controls reused zero. Reopened results do not
count as new observations. The eight question assignments contain
only two distinct query vectors. The 64 held-out page probes measure
page-to-page retrieval separately from question retrieval.

| Group across three insertion orders | Recall@10 hits exact / default | Recall@100 hits exact / default |
| --- | ---: | ---: |
| Questions | 226 / 231 of 240 | 1,813 / 1,888 of 2,400 |
| Held-out pages | 1,911 / 1,911 of 1,920 | 18,426 / 18,535 of 19,200 |
| Tenant 0 | 1,063 / 1,065 of 1,080 | 9,998 / 10,133 of 10,800 |
| Tenant 1 | 1,074 / 1,077 of 1,080 | 10,241 / 10,290 of 10,800 |

Across scopes 0–7 the changes in recall@100 hit counts were +41,
+27, +38, +2, +54, +25, +6 and −9 out of 2,700 each. At 10 the
changes were −1, 0, +3, −1, +1, +2, +1 and 0 out of 270 each.
Averaged over orders, 15 of 64 page probes lost recall@100, 32
improved and 17 tied. On order 17 the default lost 30 page hits
out of 6,400. These are descriptive comparisons. Broader question
coverage remains a merge gate. Mixed updates are evaluated below.

### Mixed updates after four-bit splits

Repeat the scoped quality procedure with
`ANTFLY_BENCH_SPLIT_MUTATIONS=1` and use
`passage_split_quality.compare(pairs, mutations=True)`.
The verifier requires both targeted passes. The same 4,096 logical
rows and oracle are used in all builds. After initial indexing, swap
the complete contents of 64 pairs of keys across tenant boundaries
and move 64 other rows to new keys in one full-index batch. This
changes vector, projected page and tenant at each of 128 existing
keys, and deletes 64 old keys while inserting 64 new ones. Every
vector stays with its original tenant and page. The expected physical
key changes independently of the exhaustive ranking.

For each affected key, perform a targeted search under both tenants.
Require the current owner's self-query to return zero cosine distance
within 0.0001 and the correct projection. Require no hit for the other
tenant or a deleted key. Keep deleted keys and foreign rows in the
broad ID restrictions. Check the 72 forced-HBC queries, then close and
reopen the DB and repeat both checks. This tests post-apply visibility
and clean reopen. It does not exercise a crash or visibility during an
unapplied update.

The v0.3.x Linux arm64 ReleaseFast binary SHA-256 was
`83ef4dba81312c7a7b6856fce7ccec5697222c30b12dd498fd4e072200dcb8d4`.
The same three orders reused 34, 34 and 33 splits with defaults
and zero with the exact switch. All six runs completed both targeted
passes (6,144 checks total) and recovered all 432 ordered rankings.

| Group across three orders | Recall@10 hits exact / default | Recall@100 hits exact / default |
| --- | ---: | ---: |
| Questions | 230 / 231 of 240 | 1,922 / 1,963 of 2,400 |
| Held-out pages | 1,918 / 1,913 of 1,920 | 18,637 / 18,733 of 19,200 |
| Tenant 0 | 1,072 / 1,064 of 1,080 | 10,191 / 10,270 of 10,800 |
| Tenant 1 | 1,076 / 1,080 of 1,080 | 10,368 / 10,426 of 10,800 |

Default minus exact by scope 0–7 was −2, 0, 0, −5, −1, +2, +1, +1
out of 270 at 10 and +35, +16, +32, −22, +34, +10, +9, +23 out of
2,700 at 100. Held-out page recall@100 fell by 38 hits on order 17
and improved by 36 and 98 on orders 31 and 83. The two distinct
question vectors still limit conclusions about question retrieval.

### All frozen question assignments on the split sample

Use the same scoped plan and vector payload as above. Add
`--questions /private/path/to/queries.json` to the fixture command.
Use the generated fixture for both split settings and orders 17, 31
and 83 with mutations disabled. Supply its `probes` to both
`compare(pairs, probes=probes)` and `clustered_recall(pairs, probes)`.
Keep the inputs and per-request logs private.

The eight anchor requests covered all six unique tenant and filter
predicates in the 408 post-change assignments. Match each anchor to
its original ordinal, tenant and float32 query, require equal sampled
membership for repeated predicates, and reject unknown predicates.
Use the predicate masks as ID restrictions while retaining all foreign
rows for the DB tenant filter to exclude. Recompute exhaustive cosine
top 100 for each assignment. The query vectors are disjoint from
the indexed sample. This tests search quality on the same 4,096
distinct page vectors as above, with the real assignment frequencies.
It does not measure full-shard recall or predicate evaluation costs.

On the matched VM, the v0.3.x ReleaseFast binary from the mixed
update trial ran each order from scratch with each setting. The
fixture generator reproduced both the original and expanded inputs
byte for byte. Each arm checks all 100 distinct IDs, tenant scope,
page and tenant projections, then requires identical ordered results
after reopen. Reopen observations do not count twice toward recall.

All six builds passed, including 2,448 ordered reopen checks. The
default reused 34, 34 and 33 splits respectively, against zero for
the controls. Both cutoffs favored reuse on each insertion order.

| Cutoff | Exact splits | Default reuse | Difference (pp) | Paired 95% interval (pp) |
| --- | ---: | ---: | ---: | ---: |
| 10 | 11,229/12,240 (91.74%) | 11,304/12,240 (92.35%) | +0.61 | −0.17 to +1.35 |
| 100 | 97,734/122,400 (79.85%) | 99,020/122,400 (80.90%) | +1.05 | +0.40 to +1.69 |

The percentile bootstrap draws 90 question vectors with replacement
20,000 times (seed 8135), keeping all variants and insertion orders
together. Intervals describe variation across questions conditional
on this sample and these insertion orders. At each cutoff 27 of 90
questions lost hits in aggregate. Scope IDs use the first matching
anchor for each predicate.

| Scope | Assignments per order | Change in hits@10 | Change in hits@100 |
| --- | ---: | ---: | ---: |
| 0 | 67 | +13 | +360 |
| 1 | 67 | +19 | +302 |
| 3 | 68 | −15 | +96 |
| 4 | 65 | −6 | +315 |
| 6 | 68 | +39 | +77 |
| 7 | 73 | +25 | +136 |
| Tenant 0 | 200 | −8 | +771 |
| Tenant 1 | 208 | +83 | +515 |

Keep the merge hold. The top-ten interval still permits a small loss.
Check transfer to larger, duplicate-bearing populations and repeated
splits before treating the sampled improvement as a general guarantee.

### Split recall with duplicate payloads

For the larger archive trial add `--duplicate-sample` alongside
`--questions`. This preserves repeated payloads when sampling 16,384
distinct members. Held-out vectors remain excluded. When a cosine
score straddles a cutoff, the fixture records the entire tied group.
The benchmark credits at most the number of slots occupied by that
group in the exhaustive top k. A second tied hit cannot replace a
missed higher-scoring ID. Reopen still requires exactly the same
ordered IDs. This changes only the benchmark.

A separate local Debug stress check used 4,096 synthetic rows in
eight disjoint scopes across two tenants. Within each scope, in row
order, copy the first vector of each group of seven onto the other
members, including the final partial group. Recompute cosine labels
for one query per scope. All 16 cutoffs crossed a seven-way tie.
The v0.3.x runs gave these hit counts out of 80 and 800 per order.

| Order | Exact @10 | Reuse @10 | Exact @100 | Reuse @100 |
| --- | ---: | ---: | ---: | ---: |
| 17 | 47 | 32 | 476 | 470 |
| 31 | 61 | 60 | 506 | 480 |
| 83 | 53 | 54 | 578 | 473 |

Main reproduced order 17. Every build passed the tenant, projection
and ordered reopen checks. Across the three release-branch orders,
reuse lost 15/240 hits at 10 and 137/2,400 at 100. These eight
synthetic queries expose sensitivity to repeated vectors and insertion
order. They do not establish the cause or estimate the effect on
OfficeQA. Keep the merge hold while investigating this regression.

### Reusing distances inside a split

Run `zig build lib-vectorindex-test --release=fast -Dtest-filter='duplicate partition distances'`
from `zig/`. This test compares the same K-means partition with
and without adaptive distance reuse. It alternates execution order
over 40 seeds, checking both child ID sequences and centroid bytes.

The splitter samples four coordinates to choose a scratch slot,
then compares the full partition row byte for byte. A match allows
reuse of the initial seed distance and each assignment margin.
Centroid additions, balance decisions and random draws stay in input
order with one contribution per document. A match between decoded
rows never implies that the original float32 payloads are identical.
The optional representative table takes four bytes per member when
at least one eighth of the rows can reuse distances. Collisions
and allocation failure can only reduce reuse.

Local v0.3.x ReleaseFast results, 512 rows of 768 dimensions,
total milliseconds over 40 partitions per setting

| Inputs | Control | Adaptive |
| --- | ---: | ---: |
| 512 distinct | 37.75 | 38.19 |
| 73 distinct | 21.06 | 17.46 |
| 73 source vectors, 448 reconstructed and 64 fresh rows | 23.67 | 19.15 |
| One vector | 64.45 | 33.19 |
| 512 distinct with identical fingerprints | 20.39 | 20.51 |

These timings cover partitioning only. They exclude storage reads
and quantization. Because the assignments are unchanged for the
same input matrix, this optimization cannot correct routing changes
introduced by reconstructing the input matrix.

### Holding a scoped reader through two acknowledged batches

From `zig/`, run the embedded regression without starting a server.

```sh
zig build install-passage-replacement-bench
zig-out/bin/passage-replacement-bench \
  --suite-filter 'passage replacement distinguishes' --require-no-skips
```

The fixture holds a tenant-filtered reader after snapshot capture and
before scoring. A foreign document is initially the best unfiltered
match. Pause the vector worker, acknowledge two separate supplied-vector
batches at `sync_level=write` and let the text worker reach each cut.
Check that the incumbent still serves its projected page and that
targeted reads cannot see the pending vectors. Resume the vector worker
while the old reader remains paused. Require the applied sequence to
cover the last acknowledgement and both new IDs to be visible. A broad
tenant query must return the final vector first. Only then release the
old reader, which must still see the original winner and projection.

Negative controls demand the future winner before catch-up and the old
winner after catch-up. Both must fail with `WrongReplacementWinner`.
The two-tenant test passed ten repeated local Debug invocations per
branch. The timeouts guard against deadlock. This test exercises DB
snapshot and replay visibility, separate from the public HTTP readiness
and stale catalog publication checks.

### Reusing byte-identical four-bit residuals

Run `zig build lib-vector-kernel-test --release=fast -- 'four-bit duplicate'`
in `zig/`. The local ReleaseFast fixture times only the extended-code
loop. It alternates control and reuse order on 12 passes over 512
normalized 768-dimensional rows. Below are total milliseconds per
variant across three independent invocations on each branch.

| Input | Reused rows per pass | Control ms | Reuse ms |
| --- | ---: | ---: | ---: |
| 512 distinct | 0 | 30.70–32.01 | 30.77–31.86 |
| 73 distinct, interleaved | 343 | 30.77–31.78 | 10.55–10.95 |
| One residual | 511 | 30.88–31.78 | 0.52–0.56 |
| 512 distinct with the same fingerprint | 0 | 30.73–31.92 | 30.83–31.78 |
| Two alternating with the same fingerprint | 510 | 30.87–31.52 | 0.59–0.63 |

Within one encoder invocation, a 1 KiB table retains two positions per
bucket for batches of at least 16 rows and dimensions of at least 128.
The first four coordinates choose a bucket. Copy extended words and
both factors only after comparing the entire normalized residual byte
for byte. The other columns, including residual length, remain per row.
Debug also compares the serialized append against single-row calls
with reuse bypassed, including padding at 131 dimensions.

This removes duplicate encoding work where the vectors are already
available. It saves no exact-vector reads and cannot restore information
lost during approximate split routing. The earlier matched trials used
the previous encoder.

### Separating split routing from child publication

Repeat the seven-copy stress test using the standalone Debug binary.
Leave reuse enabled and set `ANTFLY_BENCH_SPLIT_DIAGNOSTIC` to one
mode below. Pass the same value as `diagnostic` to `receipts`.
The scorer requires one marker per activated split and rejects
diagnostic markers in a normal run. These settings are test-only.

| Mode | Partition input | Child codes and bounds | Hits@10 of 240 | Hits@100 of 2,400 |
| --- | --- | --- | ---: | ---: |
| Reuse disabled | Exact | Fresh | 161 | 1,560 |
| Default | Reconstructed prefix and exact suffix | Inherited | 146 | 1,423 |
| `exact_route` | Exact | Inherited | 161 | 1,560 |
| `fresh_children` | Reconstructed prefix and exact suffix | Fresh | 138 | 1,222 |
| `uniform_route` | Reconstructed prefix and suffix | Inherited | 125 | 1,324 |

On v0.3.x, exact routing with inherited child data matched the
control hit counts on all 24 query/order pairs at both cutoffs.
Each build preserved its own ranking across clean reopen. Main
reproduced the default and disabled counts after distance reuse.
The first two diagnostic modes load exact vectors and are unsuitable
as performance measurements. Across successive splits, changing
child codes also changes the input to later reconstructions. These
checks implicate approximate partitioning on this synthetic fixture,
without isolating a single split or proving a general recall effect.

### Selective routing experiments

The test-only split modes below group rows by identical extended
code bytes inside a single posting with one scoring origin. Such
a group is a routing approximation. It is never proof of float32
identity. Neither the stored scoring rows nor exact vector identity,
tenant scope or independent document placement changes to match a
representative. Use `route_budget(log, mode)` for requested prefix
rows, separately from physical reads. These counters exclude wholly
ineligible splits. They cannot measure cache hits or device traffic.

* `batch_route` replaces a reconstructed row for routing only if
  its group includes a new vector from the batch.
* `guard_route` loads every prefix row if the number of rows beyond
  the first in each group adds up to at least 25% of the leaf.
* `representative_route` uses the same threshold but loads one row
  per group, preferring a vector already in the incoming batch.
* `all_groups` uses one representative per group on every eligible
  split. A group with only one old member and no new member requires
  a lookup. Nearly unique data can therefore lose most of the
  savings from routing on reconstructed vectors.

The original seven-copy stress fixture, v0.3.x Debug, three orders

| Mode | Prefix rows requested / available | Hits@10 | Hits@100 |
| --- | ---: | ---: | ---: |
| Default reuse | 0 / 16,114 | 146 | 1,423 |
| Batch only | 0 / 15,408 | 153 | 1,514 |
| Exact above threshold | 14,800 / 15,155 | 157 | 1,546 |
| Representative above threshold | 4,157 / 15,155 | 157 | 1,546 |
| Representative on every split | 4,509 / 15,821 | 161 | 1,560 |
| Exact routing | 15,821 / 15,821 | 161 | 1,560 |

Every-split representatives matched both hit counts for all 24
query/order pairs. The threshold skipped one eligible split in each
order. Different routes can change subsequent split populations.
In a separate lower-duplication check on order 83, only every eighth
document within a scope copied its predecessor. Every-split
representatives then requested 4,512 of 4,850 rows. Exact routing
and every-split representatives both returned 57/80 and 489/800
hits compared with 40/80 and 458/800 for the default. No threshold
guard activated in the corresponding main control.

For an independent, public synthetic stress fixture run the following
from `zig/`. This seed generates new vectors. It does not reproduce
the earlier fixture byte for byte.

```sh
python3 ../scripts/bench/passage_split_quality.py --synthetic-copies 7 /tmp/duplicate-splits.json
zig build install-passage-replacement-bench
ANTFLY_BENCH_SPLIT_QUALITY=/tmp/duplicate-splits.json \
ANTFLY_BENCH_SPLIT_ORDER=17 \
ANTFLY_BENCH_SPLIT_DIAGNOSTIC=all_groups \
zig-out/bin/passage-replacement-bench --suite-filter 'passage replacement times final acknowledgement' --require-no-skips
```

Repeat with orders 31 and 83. Unset the diagnostic to run the
default, then set `ANTFLY_HBC_SPLIT_REUSE=0` to run the exact control.
Use the generated fixture's `probes` in `receipts` and pass the
diagnostic name only for that mode.

The generated seven-copy fixture gave the following v0.3.x Debug
results. Each entry reports hits at 10 and at 100 out of 80 and 800.

| Insertion order | Exact | Default | All groups | All groups prefix requests |
| --- | ---: | ---: | ---: | ---: |
| 17 | 48 / 476 | 53 / 540 | 48 / 476 | 1,568 of 5,481 |
| 31 | 60 / 465 | 60 / 538 | 60 / 465 | 1,556 of 5,619 |
| 83 | 56 / 542 | 44 / 465 | 56 / 542 | 1,462 of 4,949 |

All groups matched exact hit counts on each query and order. It
requested 4,586 of 16,049 prefix vectors. Default reuse lost seven
hits at 10 and gained 60 at 100. Neither synthetic fixture supports
a universal preference for one routing method. The representative
experiment remains disabled outside the standalone diagnostic.
Use `clustered_recall(..., diagnostic="all_groups")` when pairing
that mode with an exact control. The verifier rejects diagnostic
receipts passed as defaults.

### Larger split sample with natural duplicates

The v0.3.x standalone Linux arm64 ReleaseFast binary
`870189dc28ca11b85e56c80d6662f34699333b86a33e1ddba00074361c693574`
ran the 16,384-member sample on the matched VM with
`--duplicate-sample --questions` and no mutations. This binary
predates the independent K-means distance reuse change. Of 15,507
distinct float32 payloads, 473 occurred more than once. All 473
groups spanned tenants. The largest group had 184 members. The six
predicate masks included 2,348 to 3,328 eligible members each, with
53 to 79 repeated rows beyond the first occurrence in a mask.
None of the 408 exhaustive rankings tied across cutoff 10 or 100.

| Order | Eligible splits reused | Exact @10 | Default @10 | Exact @100 | Default @100 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 17 | 139 | 4,038 | 4,020 | 38,595 | 38,786 |
| 31 | 141 | 4,034 | 4,022 | 38,915 | 38,724 |
| 83 | 143 | 4,020 | 4,012 | 38,847 | 38,662 |

Each build checked 408 scoped queries and their clean reopen.
All 2,448 ordered reopen comparisons passed, including tenant and
projection checks. Counts above include each query only once.
Using the same paired question bootstrap as the smaller trial

| Cutoff | Exact | Default | Difference (pp) | Paired 95% interval (pp) |
| --- | ---: | ---: | ---: | ---: |
| 10 | 12,092/12,240 (98.79%) | 12,054/12,240 (98.48%) | −0.31 | −0.63 to −0.02 |
| 100 | 116,357/122,400 (95.06%) | 116,172/122,400 (94.91%) | −0.15 | −0.32 to +0.02 |

At 10, 38 of 90 questions lost hits across assignments and orders.
At 100, 50 lost hits. The two tenants lost 27 and 11 hits at 10,
and 67 and 118 at 100. The sample changes both population size and
duplicate prevalence relative to the earlier 4,096-member sample.
It establishes a top-ten regression on this workload without
identifying duplicates as its cause. Keep the merge hold.

### Routing controls on the larger scoped sample

The v0.3.x Linux arm64 standalone benchmark at `581fc4c696`
(SHA-256 `15aab0fdeaaf020b4ebda33b981d527ce3b13ed77e701a24d8c3cad9eab17d8d`)
ran the 16,384-member sample with all five treatments per insertion
order. This binary included duplicate distance reuse and predates the
adaptive exact-routing fallback. Fresh exact and unguarded counts
matched their prior results for every probe. All 6,120 scoped rankings
survived reopen with the expected tenant and projected fields.

| Routing | Recall@10 | Paired change at 10 (pp, 95% interval) | Recall@100 | Prefix vectors requested / available |
| --- | ---: | --- | ---: | ---: |
| Exact split | 98.79% | Reference | 95.06% | Full split input |
| Unguarded reconstruction | 98.48% | −0.31 [−0.63, −0.02] | 94.91% | 0 / 69,897 |
| Batch only | 98.53% | −0.26 [−0.61, +0.05] | 94.97% | 0 / 69,894 |
| Representative above 25% | 98.39% | −0.40 [−0.67, −0.14] | 94.70% | 291 / 70,734 |
| Representative on every split | 98.79% | 0.00 [0.00, 0.00] | 95.06% | 67,622 / 70,199 |

The last arm lost four hits at 100 across 122,400 slots and requested
96.3% of prefix vectors. Requests count input rows passed to the loader.
They do not measure physical reads. Prefix counts for the unguarded
arm refer only to eligible reconstructed splits. This experiment does
not establish a replacement latency improvement.

Use `ANTFLY_BENCH_SPLIT_EFFORT=0.55` for the separate effort diagnostic.
Leave it unset for balanced effort (0.5). Pass `efforts=(None, 0.55)`
to `clustered_recall` for exact balanced versus tuned reuse, and
`efforts=(0.55, 0.55)` for equal-effort comparison. The scorer rejects
a marked diagnostic when asked to score shipping defaults.

### Adaptive exact routing for repetitive leaves

For eligible four-bit append splits, count repeated extended codes
within the same scoring origin. If at least one sixth of the rows
repeat an earlier code, load the original vectors for K-means routing
and retain the validated scoring columns for the children. Each
document contributes its own original vector. Equal codes trigger a
fallback and never establish float32 identity. Classification also
falls back to exact routing above 8,192 rows or on scratch allocation
failure. The existing `ANTFLY_HBC_SPLIT_REUSE=0` control still forces
the complete exact split.

The one-sixth rule is a heuristic. The old 25% diagnostic missed
one split per order on the original seven-copy workload. In the
exact-matching representative runs the least repetitive leaves had
20.2%, 23.8% and 21.8% repeated codes. The threshold was chosen
after examining this failure. Validate it on other distributions.

Use the seven-copy procedure above with three fresh builds per
order. Compare exact splits, the default and the test-only negative
control `ANTFLY_BENCH_SPLIT_DIAGNOSTIC=unguarded_route`. Pass
`diagnostic="unguarded_route"` only for that control. Use
`guarded_routing(log)` to count fallbacks and requested prefix rows.

| Local Debug fixture | Unguarded hits at 10 / 100 | Adaptive | Exact | Exact routes / eligible splits |
| --- | ---: | ---: | ---: | ---: |
| Original seven-copy, both branches | 146 / 1,423 | 161 / 1,560 | 161 / 1,560 | 99 / 99 |
| Public seven-copy, main | 157 / 1,543 | 164 / 1,483 | 164 / 1,483 | 100 / 100 |
| Every eighth row copied, main | 139 / 1,382 | 139 / 1,382 | — | 0 / 96 |

The first two fixtures matched exact hit counts on every query and
order. Each row covers eight queries in three orders with 240 and
2,400 possible hits. Each build verified scope, projections and
its own ordering on reopen. The original fixture recovered 6.25 pp
at 10 and 5.71 pp at 100. The public fixture lost the unguarded
improvement at 100. The fallback requested all 15,821 prefix vectors
on the original fixture and all 16,049 on the public fixture. The
lower-duplication fixture requested none of 15,455 prefix vectors.
These are logical requests. Prior measured replay savings cannot
be attributed to this revision until its device traffic is measured.

### Admission limits on the four-bit cold wave

On the matched 4-vCPU, 8-GiB VM use the same frozen eight arrivals
and set `ANTFLY_BENCH_PASSAGE_INFLIGHT` to 8, 2, 1, 4, 4, 1, 2, 8
in that order, with recovery paused. Use the same standalone
filtered-passage binary throughout (SHA-256
`9ea37fa2bb7a80638fde21313d80527b25058bc5ef7f3183b1422f4377718202`).
Each process rebuilds the 290,936-row index before eviction and
timing. The 300 read IOPS setting is a ceiling. The observed rate
varied across the wave. Use `db_wave(..., precision=4)` on each
cold and warm receipt and require the same ordered digests across
all arms. Every one of the 64 cold and 64 warm responses matched.

| Limit | Slowest from scheduled arrival (s) | Wave (s) | Max queue (s) | Device reads | MB read | Sustained warm p95 (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 13.44–14.38 | 13.89–14.38 | <0.001 | 3,171–3,187 | 168.38–168.80 | 34.10–41.18 |
| 4 | 11.57–12.02 | 13.82–14.30 | 6.47–6.91 | 3,185–3,191 | 168.25–169.03 | 33.79–33.81 |
| 2 | 10.32–10.65 | 13.83–14.11 | 8.06–8.35 | 3,149–3,176 | 168.95–169.53 | 33.55–33.74 |
| 1 | 10.49–10.55 | 14.50–14.56 | 8.95–9.13 | 3,142–3,149 | 173.42 | 37.66–37.98 |

Peak process RSS across trials was 2.76–4.01 GiB including preparation.
Queue and service maxima may come from different requests. Limiting
admission to two improved the slowest caller in both trials, but the
wave and physical read ranges overlap the control. No arm reached
12 seconds. Keep this as a diagnostic, without a production cap.

### Comparing contiguous posting reads

Run the standalone four-bit fixture at widths one and eight in
control, candidate, candidate, control order. Use `ANTFLY_BENCH_WIDE_POSTINGS=0` for the 256 KiB
control and `ANTFLY_BENCH_WIDE_POSTINGS=1` for 1 MiB. Keep
the frozen schedule and the same generation inputs. Collect ten
sustained warm rounds after each cold and warm wave.

Use `passage_cold_wave.ordered_posting_trial(path, plan, width, span)`
with the span in bytes. For isolated fixtures without recovery
counters, explicitly set `recovery_metered=False`. This checks that
the counters are absent. It cannot establish zero recovery traffic.
Compare ordered digests and overlap across treatments at each width.
Report requested posting bytes and calls separately from device
bytes and reads. Require both candidate runs to improve cold wave
and slowest caller times over both controls without changing results.
Check warm p95 and peak memory separately.

Pass the four receipt paths in execution order to
`compare_posting_trials(paths, plan, width, oracle)`. Supply the
independent four-bit shortlist digests from `passage_scope_oracle.py`.
The comparison requires primary eviction, unchanged profiled queries
and candidate counts, identical ordered results and the same requested
posting bytes. A tie or overlap between timing ranges does not count
as an improvement. The wider allocator starts with 256 KiB for short
ranges and releases that buffer before requesting 1 MiB for a longer
range. Run `zig build lib-vectorindex-test -Dtest-filter='ordered posting reads'`
to exercise the allocation failure and retry paths.

The matched 4-vCPU, 8-GiB run used the same `70766d6562` binary as
the admission sweep. It predates the scratch allocator adjustment and
adaptive routing. Recovery was isolated without separate recovery
counters. Three earlier 4-bit captures agreed on all 1,157 shortlist
positions and matched the independent scoped oracle. All 36 cold
and 36 warm responses in this comparison matched those digests.

| Width | Span KiB | Ordered calls | Device reads | Device MB | Slowest s | Wave s | Warm p95 ms | Preparation s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 256 | 636 | 1,137 | 141.75 | 4.448 | 4.448 | 28.95 | 180.92 |
| 1 | 1,024 | 176 | 636 | 140.41 | 2.430 | 2.430 | 29.40 | 179.19 |
| 1 | 1,024 | 176 | 652 | 140.41 | 2.105 | 2.105 | 31.26 | 181.77 |
| 1 | 256 | 636 | 1,155 | 141.75 | 3.807 | 3.807 | 32.50 | 181.71 |
| 8 | 256 | 736 | 3,209 | 169.07 | 12.715 | 13.141 | 40.96 | 177.75 |
| 8 | 1,024 | 220 | 2,647 | 168.65 | 9.352 | 11.119 | 38.25 | 183.26 |
| 8 | 1,024 | 218 | 2,683 | 168.86 | 8.222 | 8.997 | 33.75 | 176.82 |
| 8 | 256 | 736 | 3,198 | 168.12 | 10.310 | 10.626 | 33.54 | 180.05 |

Ordered bytes were identical at each width (108,039,424 for one,
112,586,176 for eight). Peak RSS including preparation was 2.74–4.01
GiB. Both wider runs beat both controls on device reads and slowest
caller at each width. Eight-caller wave ranges overlap. Keep the wider
span experimental until the scheduled wave and sparse controls pass.

### Checking sparse posting bypass

Repeat both widths and the same span order with
`ANTFLY_SEARCH_WIDTH_MID_CAP=96` and
`ANTFLY_BENCH_PASSAGE_WARM_ROUNDS=10`. Profile every query. Freeze
the independent four-bit scoped oracle at this search width before
comparing spans. A narrower search can change the shortlist.

Pass `sparse_cap=96` to `compare_posting_trials` with those digests.
The standalone benchmark records the configured cap and span once
per process. Both cold and warm phases must show 1–96 explored leaves
per caller and no ordered read records. Missing profiles, missing or
duplicate configuration, changed candidate counts and unrelated
projection or sharing treatments invalidate the comparison. Zero
ordered calls means the planner was bypassed. Compare whole-device
reads and bytes, wave and slowest-caller time, warm p95 and peak RSS
to check for regressions. No speedup is expected on this path.

### Check replacement sequence continuity

A scheduled lifecycle trial tracks one replacement in one process. Its
summary returns `initial_target`, `highest_target`, `last_applied` and
`sequence_regressions`. Inspect the sequence events alongside the
targeted and broad probes. After the final row is visible, catch-up
requires the applied sequence to equal the highest target observed
and that target to exceed the pre-write value.

A decrease in either counter invalidates freshness even if the
replacement later recovers. A flat backlog may still pass. The
negative controls inject 2/4 followed by 3/3 or 1/4 and then 4/4.
The first two transitions respectively lower the target and the
applied sequence. Another control starts at 3/3 before dispatch,
drops to 2/4 on the first post-write sample and recovers to 4/4.
The positive control repeats 2/4 before 4/4.
These checks can detect a discontinuity in sampled progress. Also
verify the server process identity across the trial because a restart
can restore monotonic counters.

### Linux ordered posting span decision

On the matched four-vCPU, 8 GiB VM at 300 read IOPS, the standalone
DB fixture rebuilt 290,936 rows with four-bit HBC for each invocation.
The binary came from `7385046dfd`, before changing the default. Both
spans ran in the same binary. Rebuilds took 170.40–184.38 s outside
the query window. Primary pages were evicted. Recovery ran separately
and had no independent I/O meter here. Each row below is a separate
process. The order within each width is control, candidate, candidate,
control. Device MB uses decimal units.

| Callers | KiB | Ordered calls | Device reads | Device MB | Slowest s | Wave s | Warm p95 ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 256 | 636 | 1,140 | 141.75 | 3.799 | 3.799 | 29.32 |
| 1 | 1,024 | 176 | 636 | 140.41 | 2.102 | 2.102 | 31.82 |
| 1 | 1,024 | 176 | 660 | 140.41 | 2.203 | 2.203 | 31.86 |
| 1 | 256 | 636 | 1,162 | 141.75 | 3.808 | 3.808 | 31.35 |
| 8 | 256 | 734 | 3,220 | 168.92 | 10.322 | 10.699 | 37.35 |
| 8 | 1,024 | 220 | 2,644 | 168.53 | 7.907 | 8.818 | 33.94 |
| 8 | 1,024 | 224 | 2,685 | 169.99 | 8.397 | 8.916 | 33.90 |
| 8 | 256 | 729 | 3,203 | 169.22 | 10.603 | 10.712 | 37.92 |

Ordered bytes stayed at 108,039,424 for one caller and 112,586,176
for eight. Peak RSS including rebuild ranged from 2.76 to 3.14 GiB.
Both wide runs beat both controls on device reads, slowest caller and
wave time at both widths. Single-caller warm p95 increased. The ten
samples per single-caller run give a noisy upper percentile. Keep that
metric visible in release qualification.

The sparse control capped selection at 96 leaves. No caller entered
ordered reads. One caller issued 516–531 reads and took 1.703–1.712 s.
Eight callers issued 2,450–2,522 reads for 64.91–65.24 MB and finished
in 8.214–9.363 s. Warm p95 stayed below 29 ms. These differences
measure variability on the bypass path. Across both workloads the
72 cold and 72 warm results matched their respective scoped oracles.

With ordered reads enabled on Linux, use the 1 MiB maximum for adjacent
selected cold ranges.
The buffer starts at 256 KiB for short ranges and is released before
growth. Eight simultaneous buffers bound process scratch to 8 MiB.
Sparse and already verified slots retain their existing paths.
`ANTFLY_EXPERIMENT_ORDERED_POSTING_READS=0` disables ordered reads.
The DB comparison establishes neither concurrent recovery latency nor
HTTP availability. Keep those as separate gates.

### Isolating the repetitive-leaf guard on a populated replacement

Use the frozen 128 × 128 standalone trial with scheduled maintenance,
late observation, 32 recall probes and evicted process restart. Check
persisted four-bit precision on both indexes. Keep the retained source
read-only and restore each trial into an empty writable directory on
the capped device. The first three arms used the same v0.3.x binary at
`32c42928dd` (SHA-256
`3d3b3c3d653b76bbf3e2a736cc7dba1d6b0e4ce90f23ee2cd1402b31ebcc8521`).

| Split routing | Prefix loads / 14,385 | Replay reads | Write p95 ms | Targeted s | Caught up s | Broad rank one s | Reader successes | Child DB open s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default | 14,247 | 28,763 | 326 | 100.52 | 100.86 | 102.09 | 9,372 | 48.18 |
| `unguarded_route` | 0 | 11,836 | 237 | 33.19 | 34.15 | 43.63 | 4,022 | 54.99 |
| `all_groups` | 5,553 | 19,617 | 257 | 68.43 | 69.15 | 71.11 | 6,603 | 55.28 |

Set `ANTFLY_BENCH_SPLIT_DIAGNOSTIC` only for the named controls.
The default paid for exact routing on 90 of 91 eligible splits.
All arms acknowledged 16,384 writes, continued serving the known
positive, verified scope and projections, reached the target sequence
in the original process and preserved 100 ordered HBC hits after
restart. Only the default exceeded the 90-second deadline in this
comparison. The independent child opens measure an embedded DB with
evicted pages. They cannot establish public document readiness.
Reader counts cover different durations. Device totals include
competing work in the cgroup. Prefix loads are logical requests.

Run `python3 scripts/bench/passage_replacement_audit.py LOG` with
`--mode` matching the diagnostic, if any. It checks both process
summaries, applied coverage, three observation times, the reader,
write percentiles, restart and routing counters. A diagnostic receipt
cannot serve as a default pass. Leave `ANTFLY_BENCH_DISABLE_SPLIT_PROOF`
unset for timed comparisons. Its presence disables document-bound
digest reuse even when the value is zero. The audit rejects this control
and logs with per-member capture enabled. This check covers the bounded DB trial.
Public HTTP qualification and separately paired recall remain required.

### Complete encoded-row representatives

The test-only `matching_rows` treatment keeps the existing one-sixth
repeat threshold. Only guarded splits group by all encoded scoring data
under the same origin. The hash selects possible matches. The comparison
checks the extended bytes, sign words, code count, centroid distance,
both dot products and both refinement factors bit for bit. Equal encodings
still permit different float32 payloads. A representative affects only
the clustering input. Each document keeps its identity, stored vector,
scoring data, and independent placement.

Prefer exact coordinates from the batch suffix. Fetch one existing
vector for each remaining group into compact slots at the start of the
split matrix. Expand in reverse order so no destination overwrites an
unconsumed source. Unique rows in a guarded leaf retain their own exact
coordinates. No second full matrix is required.

Repeat the public seven-copy procedure above with
`ANTFLY_BENCH_SPLIT_DIAGNOSTIC=matching_rows` on the candidate. Pair
with `ANTFLY_HBC_SPLIT_REUSE=0` controls, then repeat both sides with
`ANTFLY_BENCH_SPLIT_MUTATIONS=1`. Supply the matching `mutations`
argument and `diagnostic="matching_rows"` to `paired_observations`.
Use `matching_budget` for the prefix counts.

Across orders 17, 31 and 83, the local main Debug trial loaded 4,586
of 16,049 prefix vectors for the 100 guarded splits. For all 24
query/order pairs it matched exact split hit counts at both cutoffs.
The aggregate hits at 10 and 100 were 164 and 1,483. Repeating with
128 tenant changes, 64 deletes and 64 inserts per build gave 181 and
1,691 hits for each method. Each arm checked its own ordering on reopen.
These are paired recall checks, not a guarantee of identical ANN rankings
across routing algorithms.

### Bounded matching-row experiment

In a single matched four-bit run with 128 batches of 128 rows, complete
encoded-row matching requested 5,445 of 14,385 old coordinates across
90 guarded splits. The cgroup issued 20,435 reads (271,032,320 bytes).
Write p95 was 235 ms. Targeted visibility took 70.48 seconds, applied
sequence reached 8845 of 8845 in 70.90 seconds and broad rank one took
72.58 seconds from the last acknowledgement. The active reader completed
6,663 checks without an error. The evicted child took 55.49 seconds to
open and reproduced the 100 ordered hits.

The repeated shipping control issued 28,392 reads and reached the target
in 100.20 seconds, again missing the 90-second gate. The diagnostic
passed once. Treat its result as provisional pending replication and
paired recall. Neither an embedded open nor a diagnostic run qualifies
the public service.

### Cross-tenant split control

Use Python 3.11 or later from `zig/` with the local DB test binary.

```sh
zig build install-passage-replacement-bench
python3.13 ../scripts/bench/passage_split_mirror.py zig-out/bin/passage-replacement-bench
```

This generates a public synthetic fixture without a corpus or server.
It pairs eight scopes across two tenants. Each pair shares a query and
identical seven-copy vector groups with distinct document identities.
The filter ID list includes foreign keys, so an incorrect result can
have a perfect score. Exhaustive scoped cosine labels include boundary
ties. Each run checks tenant, page, uniqueness and ordered hits after
reopening its own DB. The current comparison checks both recall and ordered
identity. For each probe, the fixture hashes the 100 physical row numbers
in rank order as little-endian 64-bit integers. This catches substitutions
even among tied results. The checker rejects incomplete or changed reopen
digests and fails if matching rows change any ranking or recall count
relative to the default. It reports the separate exact-split comparison
because changing the partitioning algorithm can change ANN results.

The mirrored driver also sets `ANTFLY_BENCH_VERIFY_SPLIT_ROUTING=1` on
the matching arm. Each guarded split loads the original vectors through
the same read view and compares the complete transformed float32 matrix
byte for byte. The extra loads affect cache residency. The replacement
performance audit rejects any receipt with these checks enabled.

For each of three insertion orders, build with exact splits, current
defaults and the matching-row diagnostic. Repeat after moving 128
documents between tenants, deleting 64 and inserting 64. The receipt
requires the observed diagnostic markers, the fixture digest, both
search passes and the targeted mutation checks. Compare requested
prefix rows separately from physical reads. A matching-row plan
declined for size or allocation pressure falls back to exact routing
and emits a distinct diagnostic so neither arm can count it as a pass.
A real vector load failure still propagates to the caller.

On both local Debug builds the three insertion orders agreed across
all three treatments on each of 24 query/order hit counts at both
cutoffs, separately before and after mutations. They scored 208 of
240 hits at 10 and 1,756 of 2,400 at 100 before mutation. The mutated
builds scored 220 and 1,800. The 96 guarded splits requested 2,128
old vectors with matching rows versus 15,246 with the default in
each comparison. The broad search checks reject foreign IDs even
when an identical vector belongs to the other tenant.

The ordered comparison on main `e6554c8b10` and v0.3.x `8f4705bc1b`
verified 33,718 routing rows across 192 guarded splits per branch. All
48 scoped probe/order/mutation combinations returned the same ordered
100 hits on all three arms and on reopen. Running without the additional
coordinate reads produced the same comparison results. These checks
establish equality on this synthetic workload. Equal encoded rows in
general do not prove equality of the underlying float32 inputs.

### Matching-row recall on the frozen sample

The v0.3.x Linux diagnostic used 16,384 sampled members with natural
duplicates, 408 scoped variants of 90 questions, orders 17, 31 and 83
and balanced effort. Each fresh process checked the ordering again on
reopen. The 1,224 query/order pairs matched the corresponding earlier
shipping guard's hit counts at both cutoffs on the same fixture digest.
The 12 guarded events out of 427 eligible splits requested 424 old
vectors versus 1,997 for the guard. Across all eligible splits there
were 70,563 old rows. The sample has much less repetition than the
populated replacement shard.

| Cutoff | Exact splits | Matching rows | Difference in percentage points | Paired 95% interval |
| --- | ---: | ---: | ---: | ---: |
| 10 | 98.791% | 98.325% | −0.466 | [−0.703, −0.235] |
| 100 | 95.063% | 94.573% | −0.490 | [−0.685, −0.302] |

The bootstrap resamples whole questions with their variants and
insertion orders. Both intervals include losses beyond 0.5 points
relative to exact splits. Matching an earlier approximate control
does not establish that budget or generalize to other corpora.
The Linux trial preceded the collision and allocation hardening.

### Comparing the repeated replay

Use `passage_replacement_audit.py --compare-matching LATE_A LATE_B MATCH_A MATCH_B`
on the private host. Only the two historical controls may have a
deadline failure. Both must otherwise pass the reader, sequencing,
maintenance, restart, write and scope checks. Each diagnostic must pass
individually and beat both controls on reads, old vectors requested and
all three milestones. The comparison also checks sequence observations,
split counts, guard activations and prefix population. Keep the binary,
input snapshot and device settings fixed within each arm independently
of this receipt check.

| Treatment | Applied at ack | Target | Physical reads | Write p95 ms | Targeted s | Caught up s | Rank one s | Active checks |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default A | 8715 | 8845 | 28,763 | 326 | 100.52 | 100.86 | 102.09 | 9,372 |
| Default B | 8715 | 8845 | 28,392 | 262 | 99.89 | 100.20 | 101.20 | 9,299 |
| Matching A | 8715 | 8845 | 20,435 | 235 | 70.48 | 70.90 | 72.58 | 6,663 |
| Matching B | 8715 | 8844 | 19,856 | 269 | 69.07 | 69.51 | 71.27 | 6,460 |

Each diagnostic independently covered its target and reproduced 100
ordered HBC hits on reopen. Both requested 5,445 prefix vectors versus
14,247 for each default. The strict comparison **fails** because the
second diagnostic observed a different target. All four acknowledged
128 batches of 128 writes. The target comes from the primary store's
last replay sequence sampled after resuming the worker. That number
alone cannot tell when the difference arose. New receipts record
`passage_replay_cuts` immediately before dispatch, after the last
acknowledgement and after resuming. Do not mix those receipts with
older ones for a paired pass. The production default remains unchanged.

### Separating acknowledged batches from primary progress

With `ANTFLY_BENCH_METRICS=1`, the fixture records
`passage_write_sequences` from each successful batch profile. This
uses the same DB commit path and write acknowledgement level as the
timed fixture. Sequence output occurs after the timed write loop.
A sequence must advance strictly and stay within the primary cuts
recorded at dispatch and acknowledgement. The replacement must still
cover the target observed after worker resume, including any intervening
work. The audit reports positions before the first foreground commit,
between commits, after the last commit and after acknowledgement.
A gap alone does not identify a particular writer. The primary store
can reserve a position without committing it.

For a synthetic cross-check, run the standalone replacement test with
metrics, `ANTFLY_BENCH_REPLACEMENT_LARGE=1`,
`ANTFLY_BENCH_REPLACEMENT_SEED_ROWS=1024`,
`ANTFLY_BENCH_REPLACEMENT_PROCESS_RESTART=1` and
`ANTFLY_BENCH_REPLACEMENT_BACKLOG=1`. Independently toggle
`ANTFLY_BENCH_REPLACEMENT_MAINTENANCE` and
`ANTFLY_BENCH_READ_REPLACEMENT_SEED` between 0 and 1.

All four local release-branch Debug runs started at 9, committed
sequences 10 through 137 and reopened at 137 with the same ordered
100 hits. They did not reproduce the extra positions seen on the
populated shard. Older receipts without a batch profile array
report no foreground breakdown. A paired comparison cannot mix
instrumented and uninstrumented receipts.

For a separate diagnosis, set `ANTFLY_BENCH_REPLAY_INVENTORY=1` with
metrics and backlog enabled. Before the worker resumes, the fixture
checks every acknowledged batch against one primary journal snapshot.
It counts absent positions, other committed records, their dense hints
and document and artifact key counts. An absent position alone cannot
distinguish a skipped reservation from a record removed before inspection.
This diagnostic reads journal pages and the performance audit rejects
its receipts. Use `--suite-filter 'passage replay inventory'` on the
standalone binary to test skipped reservations, unrelated commits,
missing acknowledgements and incorrect lane attribution.

### Repeat with three primary sequence observations

The four-bit standalone fixture at `7d5f865eed` ran on the matched
4-vCPU, 8 GiB Linux VM at 300 read IOPS. Each fresh copy began at
8715 and acknowledged 128 batches of 128 rows while replay was paused.
The primary sequence after worker resume always equaled the sequence at
acknowledgement. All four reopened with 100 ordered HBC matches.

| Run order | Ack sequence | Physical reads | Write p95 ms | Targeted s | Caught up s | Rank one s | Active checks |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default A | 8845 | 30,968 | 284 | 108.35 | 108.90 | 111.34 | 10,444 |
| Matching A | 8843 | 19,725 | 267 | 68.90 | 69.57 | 70.79 | 6,472 |
| Matching B | 8843 | 20,183 | 290 | 70.52 | 71.86 | 72.93 | 6,579 |
| Default B | 8843 | 29,083 | 279 | 100.30 | 100.77 | 103.08 | 9,419 |

Both controls exceeded the 90-second deadline. All runs split 91 leaves
with 90 guarded and 14,385 prefix rows. Matching requested 5,445 old
vectors versus 14,247. The strict paired comparison still fails.
Default A had already advanced two additional positions before worker
resume. The binary predates per-batch sequence and journal diagnostics.
An individual run cannot attribute those two positions retrospectively.

Run the standalone binary with
`--suite-filter 'document write progresses while vector writer'` for
a deterministic example. The vector writer reserves a position, defers
payload preparation under WAL pressure and releases admission. Another
document commits before the vector retries. The snapshot then contains
two committed records and one absent position. After reopen both
documents are visible and the vector ranks first.

A separate populated diagnostic at `ffee23ab61` enabled both inventory
and `ANTFLY_BENCH_WRITE_STALL_TRACE=1`. It advanced from 8715 to 8844
with 128 foreground records, one absent position and zero additional
records. Restrict phase counts to the final 128 completed submissions
before inventory, excluding setup writes. The batch after 108 commits
crossed the gap. It entered primary submission twice, deferred and
completed source preparation once and committed once. Every other batch
submitted once and committed once. This identifies the cause in this
diagnostic. The default again exceeded the deadline. Inventory timing
is excluded from performance comparisons.

### Populated four-bit routing oracle

At `8f4705bc1b`, the matched VM ran the bounded replacement with
`ANTFLY_BENCH_SPLIT_DIAGNOSTIC=matching_rows` and
`ANTFLY_BENCH_VERIFY_SPLIT_ROUTING=1`. All 90 guarded splits had
identical transformed coordinates across all 16,140 rows. The planner
requested 5,445 of 14,247 old rows before the oracle loaded the originals.

The run failed its 90-second deadline with the additional reads enabled.
The same process subsequently reached 8843 of 8843 from 8715, returned
the last vector at rank one and verified 100 projections and tenant
scopes. The active reader completed 9,602 checks without error. The
reopened process reproduced 100 ordered HBC hits. This diagnostic
supports routing equivalence for the observed splits only. Exclude
its timings from performance comparisons.

### Isolating exact payload redirection with a populated reader

Use the writer-image comparison above, with the scoped reader on the
replacement seed and the default repetitive split guard. Compare the
receipts privately with
`python3 scripts/bench/passage_replacement_audit.py --compare-images CONTROL_A SHARED_A`.
For two repeats supply `CONTROL_A CONTROL_B SHARED_A SHARED_B`. Keep the
binary, original snapshot, inputs and VM settings fixed. The checker
requires matching ordered result and page digests for each route, full
image coverage, matching split work and verified redirect activity. It
returns only aggregate observations. Run the ordinary release audit
without writer images. It rejects both image treatments.

The matched 4-bit Linux run at `8f4705bc1b` reconstructed 146,275,056
bytes in 2,688 compact blocks per trial. Each run processed 14,539
native matrix vectors. Both returned the same ordered results on each
route, verified tenant scope and projections, and reopened at 8844 with
100 ordered HBC hits. Preparation is outside the replay interval.

| Run order | Preparation s | Redirects | Replay reads | Payload s | Write p95 ms | Catch-up s | Rank one s | DB open s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Shared | 80.43 | 8,161 | 15,124 | 34.63 | 207 | 56.16 | 57.25 | 37.43 |
| Control | 56.12 | 0 | 23,806 | 65.96 | 280 | 87.27 | 88.26 | 30.52 |

Both runs acknowledged all 128 batches and started at 8715. Each had
one unassigned journal position, after batch 111 with sharing and 115
in the control. The checker reports different replay windows. These
single observations cannot establish a repeated improvement.

New receipts include `passage_source_deferrals`. Each counter records
a reservation deferred before primary publication during source WAL
admission. Counters cannot exceed the observed gaps before their
respective commits. The checker reports any remaining positions as
unassigned and compares the complete commit and deferral schedules.
This collection adds no journal reads.

The subsequent streaming collector reuses the open writer page's CRC
to find one candidate per checksum. It requires identical length and
bytes before recording a redirect. A collision loses a sharing
opportunity. The collector releases its sample dictionary once the
131,072-entry hit list fills and continues counting rows for admission.
The measurements above predate this change. Sharing remains opt-in.
Run `zig build antfly-cold-storage-test` locally or build the standalone
Linux suite with `zig build install-cold-storage-tests -Dtarget=aarch64-linux-musl`
and run `cold-storage-tests --require-no-skips` on the matched VM.

### Streaming checkpoint verification with writer CRC reuse

At v0.3.x `f1a7eab844`, the Linux arm64 ReleaseFast
`source-vector-checkpoint-bench` had SHA-256
`ba4aceff88715ef266443e8e3849e852fc0e2b37f726499ebd344974f9e523b3`.
Use `zig build install-source-vector-checkpoint-bench --release=fast -Dstrip=true -Dtarget=aarch64-linux-musl`.
On the 4-vCPU, 8 GiB VM the container used 1,536 MiB, no swap and
a fresh ext4 workspace on the device capped at 300 reads/s.
Set `ANTFLY_TEST_WORKSPACE` to that writable directory and
`ANTFLY_BENCH_DENSE_IO_DEVICE` to the underlying device's major:minor.

```sh
ANTFLY_BENCH_INCREMENTAL_SHARING=1 ./source-vector-checkpoint-bench \
  --suite-filter 'source checkpoint foreground write latency benchmark incremental payload sharing' \
  --require-no-skips
```

Each distribution ran control, shared, shared, control. Both arms
created compact metadata. Each cold probe resolved 1,334 logical
references, checked the returned versions and compared the original
payload bytes. The probe excludes HBC traversal, concurrent ingestion,
projection and HTTP. Times below are seconds for the complete probe or
checkpoint. The two observations per treatment appear in execution order.

| Input | Control reads | Shared reads | Control cold | Shared cold | Control checkpoint | Shared checkpoint |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 8,192 unique | 2,448 | 2,448 | 8.120 / 8.110 | 8.116 / 8.107 | 1.572 / 1.497 | 1.533 / 2.359 |
| 8,192 rows, 64 values | 2,443 | 474 | 8.117 / 8.114 | 1.526 / 1.522 | 1.426 / 1.171 | 1.454 / 1.450 |
| 65,536 mixed | 4,129 | 3,652 | 13.710 / 13.724 | 12.122 / 12.108 | 2.534 / 2.061 | 2.234 / 1.955 |

All 24 warm repeats issued zero device reads. Every reopened store
preserved the live redirect count and original artifacts. Enabled runs
retained 0, 8,128 and 16,320 redirects respectively, with peak charged
scratch of 821,888, 528,832 and 27,584,320 bytes. Unique inputs emitted
no redirect table. The isolated cold gains on repeated and mixed inputs
do not establish the concurrent ingestion, p95 or restart gates. The
comparison varies sharing itself and cannot isolate the cost of CRC
reuse from the earlier collector.

### Exact payload reuse during guarded four-bit splits

ReleaseFast v0.3.x `a2498a2be2` ran on the matched 4-vCPU, 8 GiB
Linux VM at 300 read IOPS. The standalone arm64 binary had SHA-256
`c731b94e3a7e018bd97109ed5e108194819ddf9b439b8523ef2f3e5858ffd1fe`.
Use the populated 128-batch replacement workload with the retained
four-bit shard and default split routing. Set the test-only variable
`ANTFLY_BENCH_DISABLE_SPLIT_PROOF=1` for the control. No offline
sharing image or approximate routing override was used.

The loader borrows raw float32 bytes within one pinned matrix load.
A checksum nominates a candidate. Reuse requires a SHA-256 match
against the resolved artifact reference using the requesting key,
a supported unsourced header, dimensions and exact component bits.
A failed proof takes the ordinary read path. Run the standalone tests
with `--suite-filter 'split matrix payload proof' --require-no-skips`
both ways, then `--suite-filter 'replay matrix reads exact native base' --require-no-skips`.
To reproduce the mixed-origin fixture, set `ANTFLY_BENCH_SPLIT_COSINE=1`,
`ANTFLY_BENCH_SPLIT_SOURCE_DELTAS=3` and `ANTFLY_BENCH_METRICS=1`.
With proof enabled, the fixture reused 526 of 789 candidates and
checked all 834 transformed rows.

The table follows execution order. Times to applied sequence and
broad rank one start at final write acknowledgement, before the worker
resumes. Device reads and bytes use a separate baseline sampled just
before resume. Open measures the cold standalone DB reopen.

| Arm | Target | Reads | Bytes | Applied s | Rank one s | Write p95 ms | Concurrent reads | Open s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Enabled A | 8845 | 22,098 | 271,237,120 | 78.21 | 79.64 | 335.4 | 7,277 | 48.65 |
| Control A | 8844 | 29,325 | 337,563,648 | 102.10 | 104.04 | 291.3 | 9,615 | 56.99 |
| Control B | 8845 | 30,170 | 332,689,408 | 105.26 | 107.07 | 333.0 | 9,739 | 55.07 |
| Enabled B | 8844 | 23,021 | 276,836,352 | 79.91 | 81.48 | 281.5 | 7,412 | 55.18 |

Both controls failed the 90-second deadline and later converged.
All arms began at 8715 and requested 14,247 old vectors across
90 guarded splits. Each enabled arm verified 7,862 candidates.
Control A and Enabled B had identical committed sequences. The
other pair each deferred two reservations at different positions.
Every gap was accounted for. All active readers reported zero errors,
100 projected hits passed scope checks and each child verified 100
ordered HBC hits against its own pre-close result. These runs did
not record cross-arm ranking digests. Cold DB open and public
document readiness are separate measurements. This bounded trial
does not qualify full-corpus serving latency.

### Comparing ranked results during split payload reuse

The earlier receipts preserve order across each restart. To compare
across runs, use the same populated four-bit fixture and set
`ANTFLY_BENCH_SPLIT_RECALL=32`. Enable
`ANTFLY_BENCH_DISABLE_SPLIT_PROOF=1` only in the control. Keep the
receipts on the private host and run the following for each pair.

```sh
python3 passage_replacement_audit.py --compare-proof control.log enabled.log
```

The check requires the same automatically chosen route, the same ordered
IDs and projected pages for both the first successful broad probe and
a forced HBC probe, and the same ordered IDs on 32 additional scoped
queries. Each additional query checks page, tenant and uniqueness and
measures recall against exhaustive cosine over the eligible new rows.
Those queries exercise the 16,384 synthetic writes within a populated
shard. They do not measure OfficeQA retrieval accuracy. The control may
miss the observation deadline only if it subsequently passes the
same-process convergence, rank, scope and restart checks.

In 12 local four-query smoke runs across both branches, the adaptive
planner sometimes chose exact scoring and sometimes HBC. Within each
route the broad result order was stable. The two routes produced
different orders. The auditor rejects a change of route.

On Wolfspider the v0.3.x ReleaseFast binary at `72c5c1a9ef` had SHA-256
`00b74d21f8f23a0b667c14350743c2298fe083b492dbb363f454790e20135acc`.
The 4-vCPU, 8 GiB VM used the same 300-read-IOPS cap. Times are seconds
from final acknowledgement. Rows follow execution order.

| Arm | Deferred reservations | Reads | Applied s | Rank one s | Write p95 ms | Active reads |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Control A | 1 | 27,876 | 95.79 | 97.84 | 266.0 | 8,868 |
| Enabled A | 0 | 22,173 | 78.20 | 78.47 | 243.9 | 7,117 |
| Enabled B | 1 | 23,403 | 80.25 | 81.93 | 206.9 | 7,642 |
| Control B | 2 | 28,552 | 99.19 | 100.48 | 264.4 | 9,332 |

All four runs selected HBC. Each enabled run verified 7,862 payloads.
All four pairings matched on ordered results and recall counts
(123/320 at ten and 1,153/3,200 at 100). There were zero errors in
32,959 active-reader checks. Each restarted process reproduced its
100 ordered HBC hits. Both controls missed the 90-second deadline.
No pair had identical commit and source-deferral positions, including
the two runs with one deferral. Treat these as observed ranges.
The strict timing comparison remains unqualified.

### Reproducing a successful point read followed by four HTTP 503s

Run the linked HTTP handler tests from `zig/`. The narrow filter runs
the positive and negative cases against the same two-tenant fixture.

```sh
ANTFLY_BENCH_WRITE_STALL_TRACE=1 zig build antfly-storage-owner-source-test \
  '-Dstorage-owner-source-test-filter=query joins cold owner recovery during the first successful transient inspection'
zig build antfly-storage-owner-source-test \
  '-Dstorage-owner-source-test-filter=restored primary fences old tenant'
```

Both cases pause the first transient inspection after its primary opens.
The handler verifies both tenants' acknowledged documents, foreign-key
denial and missing-key 404s through default and stale reads. The control
then clears only the recorded foreground demand under the registry lock.
The real idle inspection releases the last lease and enters physical
close. Hold it there. Each present and absent request in both modes must
wait at least five seconds and return the temporary storage error with
HTTP 503 and Retry-After 1. Default requests acquired a consistency proof
before the storage wait. Stale requests made no barrier calls. All four
wait records had positive closing counts, zero saturated attempts and zero
transient reads on both branches. Both modes worked again after close.

The unmodified handoff kept the owner resident. Both tenants continued
reading through the next six seconds with no additional owner open.
The separate borrower saturation control had positive saturated attempts
and zero closing observations. These are distinct reproducible paths to
the same response. The historical logs lack the counters needed to
identify a particular failed request. This test excludes network startup,
and the separate numeric filter contention test exercises dense queries.

### Retained four-bit snapshot preflight

Before making the timed copy, run
`python3 passage_snapshot.py /path/to/stopped/snapshot` inside the
private VM against a read-only source. Reset the cache after verification.
The check follows the two posting checkpoints' CURRENT pointers, ignores
retired segments, validates the referenced AFPS directories and checks
the AFQD member postings in every referenced base and delta. Streaming
writers can omit the whole-directory CRC. Entry checksums cover the
candidate data and exclude the separately verified projection plane.

The retained four-bit source returned four segments covering sequence
2274 and three covering sequence 8111. Physical memberships were
301,933 and 2,073,375 respectively. These counts include old versions.
The sequence describes checkpoint coverage before WAL replay. Neither
value is a live row count or a freshness target. Check persisted
precision and applied and target sequences again in the running engine.
The earlier cold benchmark's original snapshot has one-bit postings and
requires a separate four-bit rebuild.

### Retained HTTP schedule adapter

Use `passage_frozen.py` inside the private VM. This module supplies the
schedule and checks. The operator's launcher still owns the disposable
volume, server process, auth, frozen inputs, cache reset and restart.
Keep private inputs and event streams on that VM. Export only aggregates.

Use a separate four-bit control copy for the untimed reference. Each
transport accepts a tenant name and encoded query body, selects that
tenant’s credential and returns the HTTP status and decoded outer response.
Use the same table name on both copies. The binder checks the exact request
bytes, including the structured filter, and makes no warm-up requests.
It validates every control hit against the source scope, page, identity
and cosine order. Exhaustive recall@10 and recall@100 measure ANN quality.
Only the audited control order is required for storage-only changes.
Keep the control file private and use a fresh path for a new configuration.

The batch transport takes encoded bytes and returns the HTTP status and
decoded batch response. Construct both adapters before timing.

```python
from passage_exact import capture_control, bind_frozen
from passage_frozen import FrozenWrites
from passage_lifecycle import run_http

inputs = (corpus, workload, exact_path, control_path, plan["active_table"])
quality = capture_control(*inputs, control_post)
reads, checked_quality = bind_frozen(*inputs, trial_post)
writes = FrozenWrites(post_batch, batches, plan["replacement_row"])
serving = reads.serving_only(serving_events_path)
replacement = run_http(
    url, plan, replacement_events_path, scheduled=True, frozen=reads,
    write_schedule=writes, expected_initial_target=initial_target,
    active_auth=active_auth, replacement_auth=replacement_auth,
    writer_auth=writer_auth, timeout=deadline_s,
)
ingestion = writes.report
```

Run each opening test on a separate cold copy before any serving query.
Use `reads.opening_wave(path, single=True)` for the single-query goal and
`reads.opening_wave(path)` for the scheduled eight-query wave. For the
recovery trial, pass `recovery_status` as a callback returning the
replacement index status from the same running process. Status probes
bracket the timed wave. The recovery check requires outstanding work
before dispatch, a nondecreasing target and a higher applied sequence at
the second observation. These observations establish progress across the
sampling interval. They cannot prove overlap for each individual request.
If a publication batch spans the entire wave, record the unproven progress
separately from the latency result.

The single-query goal is under one second. Eight arrivals at 0.5-second
intervals have budgets of 12 seconds alone and 15 seconds during recovery.
Measure completion from the first scheduled arrival to the last response,
including dispatch delay. Missing, duplicate or skipped slots and failed
checks cannot pass. The 408-arrival schedule retains its own latency gates.

The frozen writer supplies all first-batch IDs to the preflight along with
the last marker. Check those keys before issuing any inserts. A committed
reply containing row errors contributes no confirmed batch to the receipt.

Serving starts cold with no warm-up. Replacement retains the existing
known-positive preflight and cycles through the frozen list from slot
zero until observation ends. Each skipped arrival consumes its slot.
Report successful arrival latency alongside failed and skipped counts.
After a write exception, keep the partial acknowledgement totals and
discard the disposable trial. Restart checks run separately after
same-process convergence. These helpers do not establish that the
retained qualification ran.

Run `restart_window(read, rows, absent, started)` from `passage_frozen`
on a separate restart trial. Supply the monotonic process launch time,
two acknowledged rows from distinct tenants and a known absent key.
Bind `read(identity_index, mode, key, timeout_s)` to the public document
endpoint with the corresponding tenant credential and requested default
or stale consistency. Return the HTTP status and decoded document and
honor the per-request deadline. Keep credentials and row data private.

The probe distinguishes launch-time connection failures and 503s from
failures after a correct response. It requires both default reads before
two seconds. It checks contents, foreign denial and absent-key 404s in
both modes, repeating complete rounds for at least six seconds after all
four own-document probes have succeeded. A later success cannot erase a
failure. The result describes sampled availability during that window.
Keep the restart probes out of the timed cold and ingestion schedules.

### HBC delta locality and checkpoint amplification

Use a disposable, offline AFPS v4 delta on a Linux block filesystem. Stop the
owner before eviction. The following probe drops only this file's cached pages
on a best-effort basis. It checks the footer, directory and each vector
membership and metadata payload. It emits only aggregates.

```sh
python3 scripts/bench/passage_delta_order.py --evict-disposable /path/to/segment.afps
```

Compare directory order, file order, file order, directory order. The probe
counts jumps over 64 KiB between consecutive payloads. It includes the offset
sort in elapsed time and limits sorting to 262,144 references per batch.
Measure on an otherwise idle disk because device counters include other users.
The Python probe reads all membership records in one file. Production selects
winners across segments, resolves patches and writes a new generation.

On the four-bit insertion fixture at eed4d259f5, the final 516,674,200-byte
delta contained 391,770,288 bytes of quantized directories and 55,592,436 bytes
of patches. The 199,845 membership and metadata records totaled 5,949,736 bytes.
The verification comparison below used that existing hash-ordered file on the
4-vCPU, 8-GiB VM. The capped runs used a transient service with IOReadIOPSMax
set to 300 on the parent disk.

| Order | Jumps | Reads at cap | Process bytes read | Seconds at cap | Seconds uncapped |
|---|---:|---:|---:|---:|---:|
| Directory | 199,525 | 1,067 | 96,301,056 | 3.593–3.598 | 0.133–0.134 |
| Offset | 96 | 953 | 96,804,864 | 3.303–3.310 | 0.187–0.190 |

Fewer jumps translated to 10.7% fewer device reads and about 8% lower elapsed
time at the cap. Uncapped runs favored directory order. These measurements
isolate membership verification. The sorted writer and complete checkpoint
still need a matched comparison. Include bytes written per family, foreground
write latency, time to searchable coverage, and peak temporary space.

For insertion trials, verify the first batch is absent before timing. Budget
space for staged checkpoints, pinned generations and text work files above
the filesystem safety floor. Check both text and dense replay positions and
require a tenant-filtered positive hit. In this run dense reached 8770 while
text remained at 8651 with CapacityUnavailable. The final vector missed both
600-second windows. A separate diagnostic reproduced the miss, released disk
space and observed text reach 8770 with targeted and broad rank one in the
same process. Record that as diagnostic evidence separately from qualification.

### Four-bit insertion qualification at eed4d259f5

The Linux ReleaseFast executable had SHA-256
`57b22f82e7fbd3b4898697a3e1759028a6cc550641b3adebb52b5066fa5f504d`.
This run predates the ordered delta writer. The matched VM used 4 vCPUs,
8 GiB and 300 read IOPS. The original four-bit snapshot already contained
the insertions. Rebuilding to the pre-write boundary yielded 290,936
serving rows and 1,095,680 replacement rows, both 768-dimensional with
four-bit codes. Wait for both starting indexes before scheduling requests.
The initial build required a separate drain. Exclude it from serving times.

| Window | Successful / scheduled | Skipped | p50 ms | p95 ms | p99 ms | Max ms |
|---|---:|---:|---:|---:|---:|---:|
| Cold serving | 367 / 408 | 41 | 384.50 | 6631.62 | 16046.90 | 17508.20 |
| During writes | 65 / 65 | 0 | 226.29 | 749.05 | 1264.10 | 1264.10 |
| Write acknowledgement | 128 / 128 | 0 | 217.15 | 556.30 | 1672.11 | 4793.69 |

The reader scheduled two arrivals per second with eight outstanding.
Latencies cover issued requests. Every completed search returned 100
scoped hits. The 25 common successful slots had identical ordered results.
The separate scoped shortlist oracle covers the frozen opening fixture.
The HTTP schedule does not independently establish exact recall for all
408 slots. Writes acknowledged 16,384 supplied vectors in 37.57 seconds
(436.05 rows/s) at write sync.

Of 47 profiled cold requests, the slowest took 14.62 seconds end to end.
DB execution accounted for 13.81 seconds, including 12.74 seconds inside
HBC. Leaf lookup took 7.60 seconds. Reranking took 4.72 seconds including
3.42 seconds resolving metadata and 1.28 seconds reading artifacts. The
0.81 seconds outside the DB includes both sides of the call. The maximum
17.51-second request had no such breakdown.

The same process reached dense sequence 8770 at 147.10 seconds after the
last acknowledgement. All 1,198 continuing reads succeeded. Six transport
resets preceded the first correct authorized document 1.05 seconds after
restart. All 300 isolation checks and 1,172 subsequent continuing reads
passed. Neither 600-second window produced a targeted hit. Broad rank was
unobserved because the checker waited for that hit. Both windows failed
freshness. Retain the separate disk recovery result above as a diagnostic.

To isolate the two dependencies, run the paired Zig cases from `zig/` with
`zig-out/bin/passage-replacement-bench --require-no-skips --suite-filter 'passage replacement distinguishes'`.
Each interrupts one replay worker while the other reaches the final write.
Both require the incumbent's scoped projection throughout the pause and
targeted visibility and broad rank one after both workers catch up. This
models the blocked worker without filling a filesystem.

### Four-bit incremental leaf publication

Run the read-only classifier against a stopped, ordinary four-bit posting
generation. It uses the files named by CURRENT, checks each segment's
admission checksum (or full checksum for older descriptors), and verifies
the directory and scored rows. It keeps the segment buffers in memory
and needs additional space for membership maps. It excludes WAL tails.
Only accept output from a successful exit with an unchanged manifest.
The input is the legacy layout before enabling native row deltas.

```sh
cd zig
zig build test-quantized-reuse
zig build install-quantized-reuse -Doptimize=ReleaseFast
zig-out/bin/quantized-reuse /path/to/posting-segments
zig build antfly-cold-split-test
```

The source below is an earlier retained OfficeQA insertion chain. Its base
has 888,448 memberships. The 516.7 MB delta from qualification was on
a separate disposable volume. These are independent measurements.

| Observed | Delta 21 | Delta 22 |
|---|---:|---:|
| Segment bytes | 457,418,947 | 466,033,410 |
| Quantized directory bytes | 313,521,960 | 326,636,752 |
| Published leaf directories | 5,042 | 5,252 |
| Unchanged scoring rows throughout leaf | 274 | 180 |
| Compatible append | 3,859 | 3,959 |
| Cross-leaf movement | 891 | 828 |
| Split sources inferred from one-to-many placement | 249 | 233 |
| Output leaves touched by inferred splits | 502 | 482 |
| No prior serving view | 18 | 285 |
| Prior view invalidated without a replacement directory | 430 | 363 |
| Compatible append within 25% of prior count | 3,429 | 3,697 |
| Existing directory bytes for those appends | 220,545,284 | 238,183,284 |
| Encoded appended chunk bytes | 15,944,592 | 14,660,944 |
| Encoded manifest bytes | 630,936 | 680,248 |
| Equivalent base chunk and origin bytes | 204,806,432 | 223,744,160 |

A 768-dimensional row has 96 bytes of sign codes and 384 bytes of
four-bit extension codes. Match the centroid and norm bitwise, check
metric and widths, and compare every old ID, code and factor in order.
Exclude structural changes, reordered subgroups and stored projections
from encoding. A missing prior view can also mean a deferred build.
Split counts are inferred from member movement and can include rebalancing.
Leaf tombstones count previously observed serving leaves only. Neither
transition had an explicit deletion of a tracked serving leaf or a
nonstructural partially changed or requantized directory.

For each qualifying leaf independently, construct a compact base with
the native chunk writer and append one chunk with its original origin.
Encode a new two-run manifest and compare every run's member IDs and
scoring columns against the full replacement. Across 7,126 leaf transitions
the appended chunks and manifests totaled 31.92 MB versus 458.73 MB for
the corresponding full directories. Creating equivalent bases cost another
428.55 MB across those independent comparisons. With resident bases, simple
substitution models a 46.2% reduction across both segments. That estimate
excludes WAL, segment framing, redirects, compaction and repeated appends.
It does not establish sustained throughput, recall or query latency.

The existing experimental native row path uses
`ANTFLY_EXPERIMENT_POSTING_ROW_DELTAS=1` on supported native indexes.
Use disposable indexes for evaluation. The writer records origin,
chunk and manifest dependencies inside the posting WAL transaction.
Queries score borrowed runs and updates replace row references. Idle
maintenance and already-required checkpoints can consolidate after
four appended chunks, above 25% tail growth relative to surviving base
rows, or at 20% removed rows. During writes the separate trigger retains
the prior 16-chunk, 25%-removed and 30-second pressure limits. The
hard WAL and row limits remain unchanged. This separation lets small
changes share a checkpoint during ingestion. The cold split suite covers
deletes, replacement, concurrent publication, repacking and reopen.

### Sustained four-bit ingestion and serving

Use a single verified executable and two fresh, direct volumes, one at a
time. Leave the control environment unmodified. Set only
`ANTFLY_EXPERIMENT_POSTING_ROW_DELTAS=1` for the second volume. Check
the image environment, actual row chunks, persisted four-bit precision
and disk headroom independently. The opt-in can change how long the
quantization origin remains stable. Compare search quality separately
if rankings change.

Use the original prefix ending before the first timed insertion.
Insert 290,936 pages (A) and 1,095,680 passages (B) in batches of 128,
with supplied embeddings, API keys and write acknowledgement. Serve
the frozen 408 scoped searches cyclically on A at two arrivals per
second with an eight-request limit throughout B insertion and dense
catch-up. Record skips. Time acknowledgement and dense application
from the same starting point. Both rates include input decoding.
Application requires the indexed count and matching target and applied
sequences. Check filtered visibility separately. Measure device bytes
per input row using the dedicated Docker device's cgroup counters,
including concurrent maintenance. Do not interpret that as WAL bytes.

Use `passage_throughput.wave` separately on each table for closed-loop
search at widths 8, 1, 8, 8, 1 with all 408 queries per wave. The first
wave primes the table. Compare mean throughput and the worse p95 at
each width over the remaining repeats. Responses must contain 100
distinct scoped IDs with matching projections. For B, build private
membership keys from the input tenant, passage ID and projected page.
Several passages share a page. Never derive a passage ID from its page.
After restart, repeat an eight-client wave and compare ordered digests.
Keep inputs, membership keys and per-query receipts on the private host.

Run `python3 scripts/bench/passage_throughput.py CONTROL_DIR ROWS_DIR`
on the private host for storage-only changes. Each ordered result digest
must match across all waves, both arms and restart. The report omits
the digests and flags rate drops or latency increases of 5% or more
in `outside_budget`. Ratios are incremental divided by control. Repeat
with reversed arm order before attributing small changes to the setting.
Keep the capped open-loop qualification separate from these throughput
tests. These comparisons alone cannot qualify a new default.

### Check the backing store before starting a matched VM

A failed ingestion control showed about 17 GiB available in the guest
while the encrypted image hosting its two disks reached 38 MiB free.
The guest reported I/O errors and the run was excluded. Check every
layer before each arm. For example, with the cloned OS disk on internal
storage and the data disk on an external encrypted image, run

```sh
python3 scripts/bench/passage_disk_gate.py --reserve-gib 4 \
  --clone "$BOOT_DISK" --disk "$DATA_DISK" /Volumes/T9
```

Pass the directory containing the enclosing image after each disk
backed by it. The host check adds remaining sparse growth per filesystem
and charges clones at full size to allow for copy-on-write. Use it with
the guest free-space check, exclusive timing slot and live monitoring.
Space consumed by unrelated tasks can change after preflight.

### Isolate storage contention before changing HBC admission

Build the standalone Linux probe from `zig/`. For an arm64 Linux guest use

```sh
zig build-exe lib/vectorindex/passage_contention.zig -target aarch64-linux-musl -O ReleaseFast -lc -femit-bin=probe
docker run --rm --network none --memory 320m --memory-swap 320m --cpus=4 \
  -v "$PWD/probe:/probe:ro" -v /scratch -w /scratch alpine:3.22 /probe write 0 8
```

Use a disk-backed scratch volume. Each invocation creates unlinked files
with synthetic data. Compare `alone`, `write`, `release`, `replay` and
`evict`. The second argument copies a prefix of the 192 MiB serving file
into anonymous memory (0–256 MiB, capped at file size). The last argument
selects one rotating reader or eight simultaneous readers per wave.
All eight waves compare 24 MiB per reader against the reference digest.
The writer syncs every 16 MiB in both write modes. Only `release` advises
the kernel to drop those clean output ranges. Replay reads a permutation
of 768 MiB. The eviction control explicitly drops the serving mapping's
pages before each wave. Use disposable files only.

The first wave becomes eligible after 80 MiB of background work, then
every 96 MiB. The worker pauses at each 96 MiB boundary until the corresponding wave
finishes. Compare active time (excluding those pauses), total time and progress
alongside the slowest caller, wave maximum, and initial copy cost.
Reader input bytes are thread-level Linux resource accounting. They
exclude setup and background I/O. Compare device counters separately.
This models repeated access under pressure. It does not exercise HBC
scoring, authorization, publication or recovery.

#### Checkpoint policy controls

Use `posting64` and `posting16` for the Linux posting sink model. These
issue fsync and advise release of the synced prefix every 64 or 16 MiB.
The shipping posting writer already does this every 64 MiB. Set
`ANTFLY_EXPERIMENT_SMALL_POSTING_WRITEBACK=1` to try the smaller window
for Linux posting output only. Check writer throughput because smaller
windows add syncs. Neither mode models header patches or final publication.

Use `vector64` and `vector_drop` to hash each synced 64 MiB range through
a private mapping before either keeping or discarding clean cache pages.
These are synthetic readback controls. Real shard sizes and concurrent
verification differ. Check that readback_bytes is 805306368 in both.

In local arm64 Docker with memory and swap limits both set to 240 MiB,
run each pair in forward and reverse order, with no protected copy.
The two observed slowest-reader times per mode were

| Mode | One reader (ms) | Eight readers (ms) |
| --- | ---: | ---: |
| posting64 | 17.02, 21.59 | 64.22, 24.91 |
| posting16 | 1.44, 1.28 | 1.91, 1.90 |
| vector64 | 16.74, 14.16 | 30.80, 33.53 |
| vector_drop | 15.61, 12.77 | 26.19, 18.76 |

All posting16 runs had zero reader major faults. At 320 MiB, one run
of each mode and width had zero reader major faults. Repeat on the
matched device before drawing conclusions about ingestion throughput
or setting defaults. These numbers cover a deliberately constrained
working set and simultaneous callers, not the scheduled search workload.

#### Sustained ingestion control on the matched VM

The four-bit control at `68dca20dc9` acknowledged 1,095,680 replacement
rows in 3,782.5 s (289.7 rows/s, batch p95 1.093 s). The last sample
before the 30-minute drain deadline showed 733,056 indexed rows and
sequence 5797 of 8663. The run failed convergence. Of 11,131 scheduled
arrivals, 1,827 were skipped. All 9,304 completed reads returned 100
hits with zero reported scope errors. Completed request p95/p99/max
were 5.32/20.14/136.43 s. The longest checkpoint took 553.43 s.
Minimum sampled free space was 10.69 GiB with no capacity errors.

Serving postings accounted for 13,920 of 20,837 sampled major faults
in a window with ten skips, versus 5,958 of 31,583 across six windows
without skips. Those samples cannot identify the operation that evicted
a page or count physical device requests. The timed ingestion comparison
and the capped qualification remain separate gates.

#### Protect repeatedly searched postings during ingestion

The Linux experiment `ANTFLY_EXPERIMENT_HOT_POSTING_MIB` accepts a
process-wide ceiling of 1 to 256 MiB. Absence, zero or an invalid value
keeps ordinary mapped scans. Compare unset, 64, 128 and 256 with the
same writer policy and fixed four-bit corpus. Keep the serving and
replacement indexes in the same process. Record warmup, first access,
second access (promotion), repeated reads and memory after retirement
separately. Include held readers across publication.

Only resolved native search handles can populate copies. The first
search borrows the mapping. A later search can authenticate and decode
a private copy using the existing single-entry decoder. Concurrent
callers can continue using the mapping. Projection-bearing entries and
entries larger than 1 MiB stay mapped. Both slot tables and copied bytes
are charged in whole pages across active and retiring directories.
No page locking or additional permissions are needed. The budget is
for these allocations only. Kernel cache, mappings, other indexes and
allocator bookkeeping are separate. Query-scoped filters still run
against the original generation. Each entry stays allocated until its
directory retires, so an already full budget can deny a successor until
the last old reader exits. Measure this explicitly before enabling it.

Run `zig build lib-vectorindex-test -Dtest-filter='hot posting copies'`
and `zig build antfly-cold-split-test` in `zig/`. The tests race eight
callers, check distinct generations under budget pressure, reject
damaged promotion data, and verify that a new transaction cannot reuse
a stale handle. A valid old transaction must still see its original IDs.

The pre-experiment incremental trial at `68dca20dc9` sampled Linux page
residency with mincore every five seconds. Across the first 133 complete
intervals with scheduled arrivals, mean end-of-interval residency for
the serving base and delta was 55.9% and 52.7% in the 82 intervals with
skips, versus 82.7% and 83.6% in the other 51. This association does
not establish which operation reclaimed the pages or whether protected
copies improve end-to-end throughput. Keep the release gate on scheduled
arrivals, scope, rankings, sustained ingestion and replacement catch-up.

### Diagnosing replacement checkpoints

Use the same acknowledged row boundary on each arm, for example

```sh
python3 passage_throughput.py control/q4/full rows/q4/full --diagnostic-prefix 524288
```

Choose a multiple of 16,384 with complete accounting marks and all scheduled
requests settled. The diagnostic includes the first ceil(2 × elapsed seconds)
arrivals in each arm, even if they finished later. The writer and reader
start on separate threads, so alignment is approximate. Device deltas include
concurrent activity. The check counts HTTP 200 responses with 100 hits and
zero reported scope errors. Ordered rankings and replacement convergence
require separate verification. Omit the option for the full comparison.

At that boundary on 68dca20dc9, control and incremental publication sustained
348 and 335 acknowledged rows/s respectively. The incremental arm issued
948,633 device reads versus 254,976 and skipped 1,144/3,133 scheduled reads
versus 691/3,011. Each arm built its own serving index with its own settings.
This comparison cannot isolate the cost of writing replacement checkpoints
from that of searching different serving layouts. Keep incremental publication
experimental.

New builds log the checkpoint trigger alongside generation and WAL prefix
size. During source ingestion, a gap shorter than two seconds retains the
ingest thresholds. Age alone can request another checkpoint 30 seconds after
the previous start. Structural row pressure, WAL thresholds and required
checkpoints bypass that delay. Check the trigger distribution and applied
sequence progress when comparing runs.

### Scan rotation under contention

Set `ANTFLY_EXPERIMENT_SCAN_ROTATION=1` to test FIFO rescheduling on pinned
native flat and progressive tree scans. Every 16 leaves with a permit, the
scanner checks for waiters. When contended it drops the permit and requests
its original byte credit at the back of the queue. The view, search scratch,
candidate heap and traversal order stay with the query. This does not preempt
a single blocked leaf, an ordered prefetch, or reranking. Test phase admission
separately. The option defaults off.

Run `zig build antfly-cold-split-test` to exercise handoff, compatibility
fallback, cancellation and growth. Compare control and rotation on the same
pinned serving layout with identical schedules. Include the number of
reservations, cumulative bandwidth queue time, end-to-end completion, skipped
arrivals and replacement progress. A reduction in queue time alone can hide
slower completion when more callers compete for cold storage.

### Replaying an identical synthetic preload

Run the following from the repository root with a fresh output path for
every invocation. Use the same executable and input options throughout.

```sh
set -- python3 scripts/bench/passage_write_stall.py --binary "$ANTFLY" \
  --filtered --preload 8192 --rows 16384 --dims 768 --verify-replacement
"$@" --output base --prepare-only
"$@" --output control --from-preload base
ANTFLY_EXPERIMENT_POSTING_ROW_DELTAS=1 "$@" --output incremental --from-preload base
```

Preparation creates two tables, captures ordered serving IDs as digests,
then stops the server and hashes the files. Its summary intentionally stays
incomplete. Each trial copies that stopped database to an independent
directory, checks the binary, input batches and database digest, and checks
the scheduled serving rankings against preparation. Compare preload and
ranking digests across arms. Run each setting separately, then reverse the
order. A copy followed by hashing can warm the filesystem cache. This tests
repeated serving during replacement, not cold-start latency.

On Linux, replacement_process_io uses server /proc/PID/io counters from
the first timed batch through replacement readiness. These bytes can
include background work. Use device counters for physical request counts.
A matching ranking checks stability against the fixed preload. Keep the
independent recall oracle and the full tenant-policy trial separate.

A failed last-write rank check records whether the response was empty or
returned a different ID. Follow-up ID-only, unfiltered and repeated probes
in the same process are diagnostic. Even if all three succeed, the original
failure still fails the trial.

### Checking retained row manifests

On the incremental arm at 68dca20dc9, the six slowest completed delta
appends sampled during ingestion and early catch-up spent 133–292 s each
inside scan rebuilding. These intervals include foreground yielding.
The 344 s append spent 284 s rebuilding, inspected 2,160 pending leaves
and emitted 262 classic scan rows. Opening all row chunks to decide which
leaves need a classic directory can populate the reader cache unnecessarily.

Compare retained_manifests, pending_checked, changed_leaves, written_rows,
rebuild_ns, build_pause_ns, device reads and applied rows/s. Retained
manifests count only unchanged leaves excluded from optional scan discovery
on ordinary deltas. Suffix folds and changed leaves keep full checks. A
manifest is never proof of document visibility or chunk integrity. The
focused native posting row integration test requires a no-op delta to skip
retained manifests without growing the row cache, then exercises mutation,
deletion, publication and reopen. The counter measures avoided discovery
work, not elapsed time saved.

### Sustained incremental result before checkpoint pacing

Both arms on 68dca20dc9 acknowledged 1,095,680 rows. Neither met the
30-minute catch-up deadline. The serving window includes that drain and
ends at the last sample. Request percentiles exclude skipped arrivals.

| Metric | Control | Incremental |
| --- | ---: | ---: |
| Acknowledged rows/s | 289.7 | 310.6 |
| Write batch p95 / max (s) | 1.093 / 12.31 | 0.943 / 33.63 |
| Indexed at deadline | 733,056 | 438,912 |
| Applied / target sequence | 5,797 / 8,663 | 3,468 / 8,652 |
| Skipped / scheduled | 1,827 / 11,131 | 1,562 / 10,623 |
| Completed search p95 / p99 / max (s) | 5.32 / 20.14 / 136.43 | 8.32 / 18.21 / 42.33 |
| Minimum sampled free space (GiB) | 10.69 | 11.82 |

At the last common 16,384-row accounting boundary (1,081,344 rows), the
control issued 743,473 device reads and wrote 24,103,964,672 bytes. The
incremental arm issued 1,814,372 reads and wrote 23,527,849,984 bytes.
These totals include different amounts of completed index work. Faster
acknowledgement alone overstated progress toward a searchable replacement.

All completed reads returned 100 hits with zero reported scope errors.
Neither arm reached the restart and ordered-ranking gate. The incremental
server exited with code 1 when its 30 s graceful shutdown watchdog fired.
The last logged checkpoint worker had already ended unsuccessfully 29.99 s
before the watchdog fired. The remaining shutdown blocker is unknown.
There were no logged capacity errors or container OOM kills in that arm.
Keep the feature opt-in. Repeat with the same initial serving generation
and check progress through publication before considering a default.

### Synthetic contention and shutdown diagnostics

Start from one stopped synthetic preload per binary. Use `--from-preload`
with that directory for each arm. Add `--read-burst 8 --profile-reads` to
schedule eight readers every half second and record dense route counters.
This is a stress diagnostic at 16 requests/s. Keep the default 2 requests/s
and profiling off for qualification. Compare ordered ID digests with the
preload and check scope independently. A route change can alter ranking
even with an unchanged serving table. It still fails strict equality.

In a profiled 16,384-row filtered preload with 768 dimensions, seed 721
and unique payloads on 856c0c469d, the control and scan-rotation arms
together changed 57 rankings. All changes came from exact filtered scans.
Every exact result agreed with exhaustive squared L2 over the eligible
half of the generated rows. HBC reranks could hit 20 cached vectors while
the exact route loaded 8,192 vectors. Compare the route counts and timings
before attributing a latency difference to storage scheduling.

For a separate shutdown probe, replace `--verify-replacement` with
`--stop-after-ack`. The harness samples indexed rows and sequences after
the last acknowledgement and stops without waiting for catch-up. Check
the shutdown exit code and elapsed seconds. This deliberately incomplete
run cannot establish convergence or restart correctness.

### Checkpoint-aware replay

On 856c0c469d the slowest completed posting checkpoint waited 272.128 s
for publication. On that handoff, source capture overlapped 266.571 s,
installation took 61 ms and the publication lane recorded zero lock
deferrals. Separately, the longest build took 239.529 s. Of 9,395 arrivals,
1,512 were skipped. All 7,883 completed responses had 100 hits and no
reported scope errors. The replacement acknowledged 1,095,680 rows but
reached only 678,272 indexed by the last sample in the 1,800 s window.
Shutdown hit the watchdog. Wait sampling showed continuing file I/O
without identifying the owner.

Try `ANTFLY_EXPERIMENT_DENSE_CHECKPOINT_YIELD=1` with
`zig build antfly-storage-index-worker-lifecycle-test antfly-cold-split-test`.
During a pending checkpoint this divides a background dense window into
up to eight smaller applies. A completion notification lets the worker
close the transaction at the next whole-record boundary. Other indexes
sharing the same resource manager can also generate this scheduling hint.
The normal capture lease and durable finish still govern coverage.
Forced drains and explicitly multi-window plans retain their policy.
Use `ANTFLY_EXPERIMENT_CAPTURE_STAGES=1` only for diagnostics. Check
`slices`, `applied_windows` and `checkpoint_yield` alongside the actual
handoff times. A notification alone does not establish publication.

### Independent HBC publication and resource isolation

Use `zig build antfly-cold-split-test antfly-storage-index-worker-lifecycle-test antfly-posting-frontier-test` from the Zig workspace before a matched trial. Run `zig build lib-vectorindex-test` to exercise the shared hot-leaf budget. The two checkpoint tests hold different boundaries.

* The suffix test holds a completed consolidation at source sequence 4. Querying the live overlay must return the vector at 5 first and omit the deleted vector. The held reader keeps its previous result through publication.
* The capture test starts a mutation that splits a leaf. A disabled handoff and a changed source fence must each decline. A physical publication at the old sequence must preserve the committed view, including when the mutation subsequently aborts. Both outcomes are checked after reopening.

For an authoritative native HBC shard, `dense_posting_frontier` describes source sequences. Durable includes the synced posting WAL tail. Applied describes the committed logical posting generation. Searchable reports that generation only when the corresponding replay and exact-vector checks permit it. Consolidated is the immutable checkpoint boundary, which can include delta segments. Missing proofs are unknown. These are local diagnostic observations. They neither replace the normal request consistency checks nor prove primary or enrichment freshness. Use individual shard status for distributed tables. Shards have independent clocks.

Search statements own either a detached bundle of compatible ANN, exact-vector, primary, identity, schema and lowered filter inputs or guarded execution with the existing admission and provider retry rules. Composed execution retains its consistency checks. The current implementation does not supply historical primary versions for a lagging index.

For separate experimental arms set the following variables on the server.

* `ANTFLY_EXPERIMENT_CHECKPOINT_DURING_CAPTURE=1` allows staged publication at the committed base of a compatible native replay capture. Combine with `ANTFLY_EXPERIMENT_DENSE_CHECKPOINT_YIELD=1` for shorter source windows when a checkpoint completes.
* `ANTFLY_EXPERIMENT_DEFER_AGE_REPACK=1` lets age-only row consolidation ride the next WAL checkpoint during replay. Structural pressure, deletion pressure and genuine idle work remain eligible.
* `ANTFLY_EXPERIMENT_STORAGE_IO=1` enables shared work admission. Up to six interactive readers, three replay readers (one under interactive load) and one checkpoint builder can run per resource manager. Vector read helpers inherit the submitting role. This bounds scheduled work, not kernel page faults. Over the existing backlog threshold, ordinary local ingestion pauses for 1–10 ms before admission. Shutdown can interrupt an optional full rewrite with less than 32 MiB of recoverable WAL. On restart the database replays the sealed tail and recomputes maintenance debt.
* `ANTFLY_EXPERIMENT_HOT_POSTING_MIB=128` allows Linux mapped readers to promote repeatedly accessed leaves. Compare 64, 128 and 256 MiB against zero. Identical retained base mappings share copies across publication. Idle copies participate in a process-wide least-recently-used list. A repeated access can reclaim up to eight idle copies per reservation, including across generations. A scoring lease keeps a borrowed copy off that list. Allocation failure or pressure falls back to the verified mapping.
* `ANTFLY_EXPERIMENT_HYBRID_SNAPSHOT=1` materializes the eligible lexical component under shared admission and releases admission while the pinned dense component scores. A changed read view discards the pair. Compare with parallel execution. Requests with unsupported filters, logical values or other unpinned dependencies retain guarded execution.
* `ANTFLY_EXPERIMENT_CONSERVATIVE_EXACT=1` limits speculative exhaustive scans of external vectors after HBC observations. When the estimated exact footprint exceeds twice the HBC estimate, require a recent exact sample with at least half as many candidates. The flag can change approximate results. Measure recall against exhaustive scoring separately and keep the route fixed in storage comparisons. Check `search_route`, `route_reason` and the estimated costs on each divergence.

The shared scheduling experiment covers native posting and vector work, primary artifact retrieval, ordinal batches, ordinary text ranking and document hydration. Credits limit concurrent work at those call sites. Use device counters to measure physical reads, including faults outside those sites.

Hold four-bit parameters, seed, tenant filters, projections and arrival schedule fixed. Record individual flags, binary revision, cache state, peak disk use, memory and device counters. Compare skips and errors on the entire schedule before interpreting successful latency percentiles. Report checkpoint build, wait and installation separately. A faster foreground with indefinitely growing replay debt fails the gate.

For synthetic trials add `--profile-reads --recall-oracle`. After timing, the harness streams the synthetic serving batches and computes exhaustive squared L2 recall@10 within each query's cohort. It credits ties only up to the remaining cutoff slots. The `exhaustive_l2` summary groups returned rankings by phase and route, including responses that differ from preload. Errors without hits and skipped arrivals remain in the schedule totals. Storage comparisons still fail on any ordered mismatch. Run this check independently of OfficeQA, which uses a different distance metric.

### Checkpoint stages and process-loss testing

`checkpoint_profile.source` tracks source-vector checkpoints separately from text checkpoint summaries. Durations require a complete monotonic chain for one checkpoint ID. `writer_fence` spans the start of the final WAL snapshot through the start of retirement. It includes writer exclusion during preparation and manifest commit. It excludes most of the staging work. Partial chains stay visible as a count. Measure process I/O separately.

Use `--write-p95-ms` for the batch acknowledgement percentile and `--write-max-ms` for an independent tail limit. With `--verify-replacement`, the status samples retain the native posting frontier when available. Once replay catches up, the last vector must rank first in the broad search and match a targeted lookup. The broad search goes first to avoid warming that vector.

Run a separate synthetic process-loss check in a fresh output directory.

```sh
python3 scripts/bench/passage_write_stall.py --binary "$ANTFLY" \
  --output "$WORK/crash" --filtered --preload 4096 --rows 8192 \
  --dims 768 --batch 128 --crash-after-ack
```

This mode kills only the synthetic child immediately after the last write acknowledgement. It records the interval to signal delivery, verifies SIGKILL termination, restarts from the same files, probes the last acknowledged document, checks replay and both vector searches, then compares all labels and embeddings. Inspect `crash_recovery_verified`. The normal `complete` flag stays false because no concurrent serving schedule took place. This exercises process loss while the operating system remains up. Progress during the restart scan appears in `restart-progress.jsonl`.

### Batching soft row maintenance

Compare identical row-delta arms with and without `ANTFLY_EXPERIMENT_BATCH_ROW_REPACK=1`. This setting lets a soft chunk-count threshold wait for 64 MiB of WAL during ingestion. At the delta chain limit the normal full-build WAL trigger takes precedence. The initial threshold comes from the existing idle checkpoint policy. Excessive run counts, tombstones, oversized manifests and more than 64 chunks bypass this delay. Idle work, required WAL checkpoints and hard format limits remain in force.

Compare `checkpoint_profile.posting` started builds by trigger, published bytes, full rewrites, cancellations and incomplete events. Published bytes count final posting segments across both indexes in the first server lifetime. They exclude discarded builds and differ from process or device bytes written. Compare `checkpoint_profile.replacement_replay` batch and document counts to detect changes in replay grouping. Report the acknowledgement and catch-up windows separately.

### Filtered catch-up and warm throughput

This synthetic test inserts one document per vector on one shard. Every row participates in the cohort filter. The text and vector workers consume the same table WAL independently. For a filtered replacement, inspect `dense_caught_up_s` and `filter_ready_s` relative to the start of the replacement probe. The first is the first observed dense catch-up. The second includes checking that text has applied at least the dense target and its own target and has indexed every row. The 500 ms dense polling interval and 50 ms filter retry interval limit timing precision. After both checks the **first** filtered broad probe must return the last acknowledged vector at rank one. Later diagnostic successes cannot erase a miss. These checks apply to this insert-only fixture. They do not establish a general cross-shard consistency protocol.

Measure warm throughput in a separate process. Keep both Python scripts in the same directory. For example, run from the repository root with a new work directory.

```sh
set -- python3 scripts/bench/passage_write_stall.py --binary "$ANTFLY" \
  --filtered --preload 65536 --rows 128 --dims 768 --batch 128 \
  --profile-reads --timeout 300
"$@" --prepare-only --output "$WORK/basewarm"
"$@" --from-preload "$WORK/basewarm" --output "$WORK/warm" \
  --warm-only 5 --warm-p95-ms 50
```

The first pass runs once with one caller. It may include startup costs and OS cache hits. Subsequent passes alternate which concurrency runs first. Each response must match the full ordered preload ranking and cohort. `warm_by_width` pools individual request latencies by concurrency, excluding the first pass. Throughput divides calls by total measured wave time at that width. The optional budget checks the pooled single-caller p95. Inspect `warm_verified`, the process exit code and `latency_budget_failures`. The lifecycle flag `complete` stays false because this mode never submits the extra rows. Server process byte counters cannot establish device IOPS.

For an ingestion comparison, create a separate preload with `--rows 131072` in place of 128. Run each arm from that same preload in a fresh directory with `--verify-replacement --recall-oracle` in place of the warm options. Set `ANTFLY_BENCH_METRICS=1` throughout for checkpoint counters. Start with all experimental switches unset. For the combined arm export the following only in the trial process.

```sh
export ANTFLY_EXPERIMENT_POSTING_ROW_DELTAS=1
export ANTFLY_EXPERIMENT_HOT_POSTING_MIB=256
export ANTFLY_EXPERIMENT_SCAN_ROTATION=1
export ANTFLY_EXPERIMENT_SMALL_POSTING_WRITEBACK=1
export ANTFLY_EXPERIMENT_STORAGE_IO=1
export ANTFLY_EXPERIMENT_DENSE_CHECKPOINT_YIELD=1
export ANTFLY_EXPERIMENT_CHECKPOINT_DURING_CAPTURE=1
export ANTFLY_EXPERIMENT_DEFER_AGE_REPACK=1
```

Add `ANTFLY_EXPERIMENT_BATCH_ROW_REPACK=1` to that arm to isolate soft checkpoint batching. Reverse arm order on a second run. Keep all performance switches experimental until the constrained-device and recovery gates pass.

### Status persistence

The v0.3.x implementation records `status_regular_*` and `status_deferred_*` timings in `checkpoint_profile.checkpoint_ms` for successful status batches. Compare collection, opening the batch, putting records and committing separately. These samples include status writes outside coalesced checkpoints. Main has its own managed progress transaction.

On v0.3.x, `ANTFLY_EXPERIMENT_DEFER_STATUS_RUN_FLUSH=1` allows a successfully installed opportunistic text checkpoint to defer mutable-table conversion during its status commit. The normal WAL durability policy stays in effect. Forced publication, lifecycle completion and close keep their normal flush behavior. Check the following foreground batch and final drain for displaced work before considering a default change.

### Synthetic diagnostics on v0.3.x revision `9882d2d255`

These are local Linux arm64 ReleaseFast measurements with four CPUs, 2 GiB of memory, profiling and no device IOPS cap. The local host also ran builds during the session. Use them to identify work to test on a dedicated device. The later v0.3.x status flush experiment was absent from this binary.

Each order used a fresh preload of 65,536 rows per table, 768 dimensions and seed 721. The insertion workload added 131,072 rows in 1,024 batches while scheduling two cohort-filtered queries per second against the unchanged table. Rows below follow execution order. Search percentiles cover successful scheduled reads during insertion and catch-up. Posting MB counts publications in the first server lifetime. GB written comes from process accounting over the replacement window.

| Arm | Inserts/s | Write p95 ms | Reads | Search p95 / p99 / max ms | Catch-up s | Posting MB | GB written | Peak RSS MiB | Restart document ms |
|---|---:|---:|---:|---|---:|---:|---:|---:|---:|
| Combined 1 | 2,546 | 65.0 | 111 | 38.5 / 88.6 / 117.9 | 3.76 | 482 | 2.76 | 1,615 | 175 |
| Batched 1 | 2,661 | 62.3 | 103 | 18.6 / 26.0 / 45.2 | 1.92 | 267 | 2.52 | 1,573 | 168 |
| Defaults 1 | 2,548 | 71.7 | 107 | 152.4 / 190.7 / 293.1 | 1.68 | 155 | 2.36 | 1,652 | 179 |
| Defaults 2, failed probe | — | 73.0 | 114 | 149.8 / 199.0 / 585.3 | — | — | — | 1,673 | — |
| Batched 2 | 2,308 | 74.6 | 118 | 31.3 / 46.7 / 58.7 | 1.99 | 247 | 2.54 | 1,608 | 309 |
| Combined 2 | 1,888 | 115.1 | 145 | 42.6 / 103.6 / 143.9 | 2.70 | 815 | 3.23 | 1,655 | 293 |

Every scheduled serving request completed with its preload ranking. The synthetic L2 oracle credited 200/320 hits in the first preload and 213/320 in the second across 32 serving queries at k = 10. Compare rankings within a preload. Cohort checks exercise filtering only. Qualification still requires authenticated tenant checks.

Defaults 2 acknowledged every batch. Its first filtered replacement probe missed rank one. The final dense worker completed before the query entered the kernel and the text worker logged completion about 27 ms after entry. The targeted lookup, unfiltered lookup and filtered repeat succeeded. This timing is consistent with a lagging cohort bitmap. The probe had checked only dense readiness. The original failure stopped restart verification and left several metrics unavailable.

A separate defaults repeat with the same verified second preload and both readiness checks passed the first filtered and targeted probes. Both indexes were current at the first dense catch-up sample. The repeat did not reproduce the overlap. It ran at 1,945 inserts/s with a write p95 of 93.1 ms. The 141 serving reads had p95 / p99 / maximum of 417 / 841 / 877 ms. Catch-up took 2.78 s and the first document after restart took 401 ms. The run published 316 MB of posting segments, wrote 2.49 GB at the process level and peaked at 1,761 MiB RSS. All six completed trials retrieved the last vector at rank one in the original process and checked all 262,144 labels and vectors after restart.

A separate process-loss trial killed the synthetic server about 0.2 ms after the final acknowledgement. All 16,384 labels and vectors survived. The first document returned at 383 ms. At the recovery sample the posting frontier reported durable, applied and searchable at 96 with consolidation at 32. The operating system stayed up.

Batched runs published three segments each versus nine and 33 in the combined runs. The databases occupied about 17–18% more space than the corresponding combined runs after restart verification. At the last probe, the batched searchable and consolidated sequences were 1537/1455 and 1538/1382. Include the subsequent cost of consolidation before concluding that total work declined.

The separate warm experiment used one shared preload and five rounds per arm. Each width measured 160 requests per arm after a separate initial pass. Every ranking matched. Values show the two observations in execution order within each configuration.

| Arm | Single QPS | Single p95 ms | Eight-caller QPS | Eight-caller p95 ms |
|---|---|---|---|---|
| Defaults | 102 / 79 | 11.1 / 19.5 | 285 / 188 | 38.6 / 63.4 |
| Combined | 103 / 87 | 17.6 / 14.9 | 319 / 234 | 36.5 / 51.4 |
| Batched | 88 / 99 | 15.7 / 13.1 | 222 / 267 | 49.9 / 45.8 |

Throughput differences changed direction between orders. These runs do not establish the required sub-5% regression bound.

### Account for deferred posting work

The first process can cancel a checkpoint and leave recoverable WAL for the next owner. For completed write trials compare `checkpoint_profile` and `restart_checkpoint_profile` separately. Their local lock and operation IDs can repeat. `posting_lifetimes` sums publication counts and bytes across both processes. Check both `incomplete` and `failures` before interpreting totals. Canceled builds can write temporary data that never appears in published bytes.

`storage_at_shutdown` and `storage_after_restart` count regular files after each process exits. The latter includes the complete restart verification pass. The snapshots distinguish posting segments, posting WAL and other files. Allocated bytes use filesystem block counts, counting hard links once per inode. They cannot measure shared filesystem extents. On Linux with pidfd support, inspect `shutdown_events[].process_io` for the task counters just before reaping each graceful child. These include startup, shutdown and unrelated index work. Compare canceled writes separately. Physical device traffic requires independent device counters.

On v0.3.x runtime `9882d2d255`, the first two synthetic comparisons above published 498 and 958 MB across both processes for the combined setting versus 311 and 300 MB for batching. In a third comparison using the same parameters and a fresh preload, combined published 308 MB versus 314 MB for batching. Neither third run rewrote the full base. Batched posting segments occupied 400 MB versus 394 MB after restart. All 207 scheduled reads in that pair preserved the expected rankings, and both recovered all 262,144 rows. This variation makes the timing of full rewrites important when interpreting the earlier disk differences.

### Trim superseded native row payloads

With `ANTFLY_EXPERIMENT_POSTING_ROW_DELTAS=1`, compare the same preload with and without `ANTFLY_EXPERIMENT_TRIM_ROW_DELTA=1`. Only ordinary delta builds can trim an origin or chunk allocated since the preceding immutable cursor. The checkpoint checks its frame, incarnation, serial and owning leaf replacement. It retains every serial in the latest manifests and skips trimming if it encounters a redirect. The reference bitmap covers at most the newest 8,388,608 allocations using up to 1 MiB per builder. Allocation failure preserves the original path.

Compare `trim_reports` against `published` before interpreting `trimmed_row_bytes`. Older servers omit that counter. It counts payload bytes only, excluding record headers. The standalone integration test compares two encodings from a single captured 64-row prefix, then exercises publication, mutation, deletion and reopen. Run `ANTFLY_BENCH_BATCH_PROFILE=1 zig build antfly-cold-split-test` from `zig/`. Both branches reduced encoded bytes from 26,479 to 14,682 for squared L2, 31,239 to 18,574 for cosine and 39,730 to 26,397 for inner product in this fixture. These are encoding measurements only.

### Partial frontiers and synthetic Linux checks

The owner omits null fields in runtime status JSON. An index can have a durable and applied sequence while its searchable or consolidated sequence is unknown. The reader now accepts either omitted watermark and preserves a proven zero. It still requires durable and applied sequences. The benchmark rejects observed `MissingField` failures in status refresh or startup catch-up, including failures followed by a successful retry. Inspect `runtime_wire_failures` in each receipt. These counters cover messages emitted to the captured log.

On v0.3.x runtime `c6759cee5e`, three trials recovered every row despite 31–33 missing-field messages each. Treat these as diagnostics only. Runtime `356c66faca` passed the stricter check. This was a local Linux arm64 ReleaseFast container with four CPUs, 2 GiB memory, no swap allowance beyond the memory limit and no device IOPS cap. Each preload contained 65,536 rows per table. Use `--filtered --preload 65536 --rows 131072 --batch 128 --dims 768 --timeout 300`, unique synthetic inputs, seed 721 and `ANTFLY_BENCH_METRICS=1`. Prepare once per comparison with `--prepare-only --profile-reads`. Restore separately with `--from-preload` for each `--verify-replacement --profile-reads --recall-oracle` and `--warm-only 8` run.

Settings below use the `ANTFLY_EXPERIMENT_` prefix. The indexing group enables `POSTING_ROW_DELTAS`, `SMALL_POSTING_WRITEBACK`, `DENSE_CHECKPOINT_YIELD`, `CHECKPOINT_DURING_CAPTURE`, `DEFER_AGE_REPACK` and `BATCH_ROW_REPACK`. The combined group also enables `STORAGE_IO`, `SCAN_ROTATION` and `HOT_POSTING_MIB=256`. Trimming adds `TRIM_ROW_DELTA`. All other listed switches use 1 when enabled. Rows appear in execution order. Compare only within a preload.

| Preload and settings | Inserts/s | Write p95 ms | Scheduled search p95 ms | Catch-up s | First document ms | Published posting MB | Peak RSS MB | Restart disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| A combined with trimming | 2,877 | 56.1 | 17.0 | 4.19 | 114 | 268 | 1,713 | 1,392 |
| A combined | 2,922 | 53.0 | 15.0 | 2.66 | 116 | 285 | 1,607 | 1,412 |
| A defaults | 2,904 | 54.1 | 91.3 | 2.63 | 109 | 299 | 1,582 | 1,212 |
| B indexing | 2,882 | 54.3 | 118.3 | 2.60 | 108 | 285 | 1,551 | 1,412 |
| B defaults | 2,800 | 61.3 | 185.0 | 4.69 | 111 | 288 | 1,542 | 1,211 |

All five runs verified 262,144 rows after restart, served all 493 scheduled build arrivals in aggregate, had clean shutdowns and reached rank one for the last acknowledged vector before restart. Ordered results matched the frozen ranking within each preload. Exhaustive filtered recall@10 over the same 32 serving-only queries was 62.50% on A and 60.94% on B. These synthetic cohorts exercise filters. Authenticated tenant isolation requires the separate matched workload.

The trimmed trial skipped 41.17 MB of superseded payloads and reached searchable sequence 1537 while consolidated was 1523. Its four publications still consumed 268 MB compared with 285 MB for three combined publications without trimming. Defaults rewrote the base once per run and retained less disk space. In a separate crash test with a 4,096-row preload per table and 8,192 inserts, the harness sent SIGKILL 1.25 ms after acknowledgement, then verified all 16,384 rows. This test enabled posting row deltas, trimming, batch repack, storage I/O scheduling and deferred status run flush.

Single-caller warm p95 was 7.7–8.0 ms on A. Eight-caller warm p95 was 31.1 ms with trimming, 29.5 ms combined and 18.1 ms on defaults. On B, running defaults, storage I/O scheduling alone, hot residency alone, rotation alone and the indexing group in forward and reverse order gave eight-caller p95 ranges of 25.6–35.8, 18.7–21.0, 26.4–26.8, 27.5–28.6 and 20.2–29.1 ms respectively. Single-caller p95 ranged from 7.5 to 7.9 ms. The variation and retained disk cost leave the 5% regression criterion open. Keep these settings experimental pending sustained, device-limited qualification.

### Empty-WAL scan retries and idle row reclamation

A native scan retry with an empty WAL can encounter dirty leaves whose scans cannot yet be rebuilt. In an ordinary delta, this retry no longer pulls unrelated aged manifests into its input. A failed attempt keeps the same generation, leaves the quiet timer alone and backs off for up to 60 seconds. Changes to the serving generation or projection revision invalidate that delay. Scheduled row consolidation has a separate retry timer.

Use `checkpoint_profile.posting` to distinguish zero-WAL attempts that wrote scan rows (`empty_wal_rebuilt`), found no work (`empty_wal_no_work`), or processed other values without writing scan rows (`empty_wal_values_without_scan_rows`). The last case warrants investigation for acceleration attempts and can be legitimate on a row maintenance turn. Compare starts by trigger with actual publications. Generation numbers alone cannot join events from multiple shards.

For the synthetic Linux setup above, use the combined settings with trimming, add `--idle-seconds 75` to the replacement trial, and toggle only `ANTFLY_EXPERIMENT_IDLE_ROW_GC=1`. Use a fresh copy of the same preload in each arm. The observation window follows same-process catch-up. It does not issue requests until the final scope and rank checks. Inspect `idle_after_catchup.process_io` separately from timed ingestion. Inspect a stopped segment with `passage_delta_order.py SEGMENT --composition` to break down payload bytes by representation.

The optional worker estimates excess storage from row manifests, shadowed base scans and obsolete delta scans. After at least 30 seconds of quiet it can stage a full checkpoint when the estimate reaches both 64 MiB and one quarter of the segment bytes. The estimate informs scheduling only. Publication still checks the retained generation and preserves the WAL tail. Reserve space for the replacement image while old readers retain their segments.

On v0.3.x runtime `a1fa9aa2b5`, two runs processed 64 unrelated values per empty-WAL acceleration attempt, four times in one run and twice in the other. Both exhausted the delta chain and rewrote the base. On `2c5e78effe`, all 12 empty-WAL attempts across the two runs backed off without publishing. The opt-in worker started one full checkpoint 30.4 seconds after the preceding publication. Its replacement chain shrank from 283.46 MB to 129.45 MB. The control retained its deltas.

| Idle reclamation in execution order | Inserts/s | Write p95 ms | Search p95/p99 ms during writes | Catch-up s | First document ms | Idle process reads/writes MB | Retained postings MB |
|---|---:|---:|---:|---:|---:|---:|---:|
| Enabled | 2,612 | 69.7 | 26.9 / 30.0 | 3.16 | 135 | 522 / 204 | 172.42 |
| Disabled | 2,729 | 63.9 | 18.5 / 21.6 | 2.21 | 166 | 337 / 105 | 353.36 |

Retained bytes include both tables after restart. Process I/O includes unrelated work in the same interval. The 51% reduction in retained posting bytes cost additional idle I/O. The two runs served all 208 scheduled build arrivals and all 64 serving-only arrivals. Both matched the same ordered serving results, scored 202/320 against exhaustive filtered L2, reached rank one for the last insert before and after idle, shut down cleanly and verified all 262,144 rows after restart. The workload uses synthetic filters and uncapped storage. It cannot establish authenticated isolation or latency at 300 IOPS.

The pre-ingestion 256-request warm check at eight callers gave p95 of 29.3 ms enabled and 24.5 ms disabled. A separate warm-only experiment reused one preload and ran `--warm-only 32` with 1,024 requests at each width. Early output filenames were reused, so only the last complete disabled/enabled/enabled/disabled block is summarized. All four checks passed the ordered ranking verification. Mean per-run p95 was 8.28 vs 9.78 ms at one caller and 25.28 vs 30.40 ms at eight (enabled vs disabled). The direction reversed between experiments. These checks run before idle consolidation and cannot establish a warm speedup or a 5% regression bound. Keep reclamation opt-in.

### Replacement scans on identical completed indexes

Use `--verify-replacement --idle-seconds 75 --replacement-warm 8` to measure the replacement itself after the timed insert schedule. The driver samples up to 32 batches across the preload and inserts, freezes ordered top-ten hits after catch-up, then requires the same hits before idle, after idle and after restart. `passage_throughput.py --idle-reclamation CONTROL.json CANDIDATE.json` rejects mismatched lifecycle comparisons. A shared preload cannot guarantee identical ANN trees after two separate ingestion runs. On `2c5e78effe` the two initial replacement rankings already differed before idle, despite stable rankings within each run.

For a storage-only comparison, start with one stopped, verified synthetic control using the combined settings with trimming and reclamation disabled. Keep its original batch directories, database and summary together. The paired driver checks the binary hash, verifies each copy of the stopped database and uses one ordered reference across all arms. Allow space for four disposable databases in a fresh output directory. Run from `scripts/bench` with the same container limits and metrics setting as the control.

```sh
python3.12 passage_idle_pair.py --binary "$BINARY" --source "$CONTROL" \
    --output "$RESULTS" --seconds 75 --rounds 8 --profile --scan-windows
```

Repeat with `--reverse` and a new output directory to check order sensitivity. Inspect `comparison.json` for `verified: true`. The paired driver checks the whole first process and the quiet interval separately. On `2c5e78effe`, staging took 0.88 s but the completed image waited 77.17 s until shutdown. A final disk-size comparison alone would have missed that failure. A periodic sweep now checks for an outstanding builder and tries the ordinary fenced handoff even if the completion notification was missed.

`ANTFLY_EXPERIMENT_SCAN_WINDOWS=1` limits the bandwidth charge on pinned native scans to the larger of one quarter of capacity and 16 times the largest selected leaf cost, capped by the ordinary requested charge. Tree routing grows the bound before scoring a larger leaf. A contended scan rejoins the FIFO at 16-leaf boundaries. Exhaustive scans and missing cost estimates keep the conservative charge. This policy changes admission only. Process I/O counters measure bytes, not device operations. Profile stages can overlap. The optional cgroup v2 counters include the first pass and all repetitions within a phase. Missing or reset counters are reported as null.

Two synthetic Linux trials on v0.3.x `28ddd8cec0` used four CPUs, 2 GiB and uncapped storage. Each trial built its own source with 65,536 rows per table and 131,072 new vectors. Only copies within a trial share a database. Each arm ran 256 timed requests per width per phase, plus a shorter restart check. The following measurements use the replacement after the quiet interval. Warm read MB sums process read bytes during the repeated waves at both widths, excluding the first pass.

| Order | Reclamation | Scan windows | One caller p95 ms | Eight callers p95 ms | Eight callers QPS | Warm read MB |
|---|---|---|---:|---:|---:|---:|
| Forward | Off | Off | 22.9 | 178.5 | 57.4 | 0.18 |
| Forward | On | Off | 15.2 | 106.5 | 84.8 | 0 |
| Forward | On | On | 161.6 | 829.6 | 12.8 | 6,814 |
| Forward | Off | On | 19.8 | 71.7 | 148.0 | 0 |
| Reverse | Off | On | 21.1 | 347.6 | 59.8 | 503 |
| Reverse | On | On | 15.0 | 49.1 | 191.8 | 0 |
| Reverse | On | Off | 15.1 | 100.0 | 86.2 | 0 |
| Reverse | Off | Off | 18.8 | 141.5 | 64.6 | 0 |

All eight arms preserved their source's rankings. All four requested idle rewrites published during idle, with completed waits of 93–407 ms. Retained posting storage fell from 335.1 to 171.6 MB and from 328.2 to 170.7 MB. Both source runs recovered 262,144 rows and served all 193 scheduled build arrivals in aggregate. Their respective write p95 values were 55.8 and 56.7 ms at 2,983 and 2,803 inserts/s. These source runs had both experimental switches off.

The reverse run added pressure accounting. Before idle, the control recorded 1,828,907 file refaults and 7.41 GB of repeated-wave reads. After idle, the windows-only arm recorded 138,333 refaults and 503 MB of reads. Pressure varies across arms, including the control. When both reclaimed arms recorded zero repeated-wave reads in the reverse run, windows reduced scan queue p95 from 72.9 to 17.7 ms. The forward run shows why that isolated comparison cannot establish a dependable warm latency bound. Both switches remain experimental.

### Protecting native posting rows during scoring

Run the paired experiment above with `--profile --hot-row-chunks --rounds 8` in place of the scan-window comparison. Repeat with `--reverse` and a new source. Both pairs hold scan windows on. For the two resident arms, `ANTFLY_EXPERIMENT_HOT_ROW_CHUNKS=1` admits repeated immutable row scans under the same process budget as classic directories (`ANTFLY_EXPERIMENT_HOT_POSTING_MIB=256` here). The first scan stays mapped. Images preserve the original scoring runs, including deletion gaps. Busy, oversized or unbudgeted images fall back to the source. The checker requires resident scans in enabled arms and zero resident scans in controls.

The following runs used v0.3.x runtime `203cd7dfc1` in the same four-CPU, 2 GiB synthetic environment as above. Rows follow execution order. Latency, throughput and process reads cover repeated waves after idle. Resident percentage counts native row scans across the entire arm, including promotion and restart. Each pair of switches used a copy of the same stopped database within its trial.

| Order | Reclaim | Protect rows | Resident % | Single p95 ms | Eight p95 ms | Eight queries/s | Read MB |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| Forward | No | No | 0 | 21.7 | 64.5 | 139.3 | 5.1 |
| Forward | Yes | No | 0 | 14.5 | 49.2 | 199.3 | 0 |
| Forward | Yes | Yes | 98.8 | 16.0 | 56.0 | 179.0 | 0 |
| Forward | No | Yes | 97.8 | 22.1 | 79.5 | 131.1 | 2.0 |
| Reverse | No | Yes | 99.4 | 19.1 | 57.9 | 151.4 | 0.5 |
| Reverse | Yes | Yes | 99.5 | 15.8 | 58.7 | 170.5 | 0 |
| Reverse | Yes | No | 0 | 539.2 | 164.7 | 119.3 | 2243.8 |
| Reverse | No | No | 0 | 19.1 | 63.9 | 151.7 | 6.2 |

All eight arms matched ordered results within their trial, including after restart. The reverse reclaimed arm with mapped rows recorded 995,360 file refaults after idle versus 478 with protected rows. Refault counts cover the whole cgroup and include the first pass. The mapped arm already had 308.2 ms eight-caller p95 before idle. This comparison cannot isolate the cause of its memory pressure. In the forward trial both reclaimed arms read zero bytes during repetitions and protection increased p95 by 14%. Keep this setting experimental. The warm regression gate remains open.

Both source builds ran with row protection off. They served all 191 scheduled arrivals, acknowledged 1,024 batches each, reached rank one for the last insert in the same process and verified all 262,144 rows after restart. Forward and reverse throughput was 2,935 and 2,939 rows/s, write p95 was 52.9 and 55.2 ms, and catch-up took 3.79 and 2.28 s. First successful document reads took 110 and 119 ms after restart. Filtered exhaustive recall@10 was 200/320 and 218/320. These build measurements establish the source workload only. They do not measure ingestion overhead with protection on or replace authenticated qualification on the capped device.

For ingestion comparisons pass `--require-row-scoring --profile-reads` and set `ANTFLY_BENCH_METRICS=1`. The receipt counts observed row scans between the control and the end of catch-up. The gate rejects missing scans, a protected run without resident hits and an unprotected run with resident hits. Diagnostic log boundaries are approximate. Compare the hit fraction as well as the pass condition.

A separate paired insertion run on the same runtime demonstrates why this check matters. With scan windows enabled, mapped and protected configurations respectively sustained 2,953 and 2,852 rows/s with write p95 of 52.8 and 59.0 ms. Both recovered all rows, with no errors or skips among 203 arrivals. The enabled run recorded zero resident hits across 5,194 logged row scans over the entire run. This pair cannot qualify the cost of protecting an already active mapped row generation.

### Native rows throughout sustained ingestion

Enable `ANTFLY_EXPERIMENT_POSTING_ROW_DELTAS=1`, `ANTFLY_EXPERIMENT_BATCH_ROW_REPACK=1`, `ANTFLY_EXPERIMENT_TRIM_ROW_DELTA=1` and `ANTFLY_EXPERIMENT_DEFER_AGE_REPACK=1` **before** running `--prepare-only`. A runtime switch cannot retroactively build the serving rows. The harness records the construction settings and hashes the preload manifest. For a gated ingestion run it rejects an old or unmarked manifest before copying. Actual row counters still determine whether scoring exercised the selected path.

On v0.3.x runtime `b039288a50` (Linux arm64 ReleaseFast, four CPUs, 2 GiB, uncapped disk), all four arms copied one stopped synthetic database. Use the same settings above throughout, plus `ANTFLY_BENCH_METRICS=1` and the following `ANTFLY_EXPERIMENT_` settings during ingestion. Set `HOT_POSTING_MIB=256` and enable `SCAN_WINDOWS`, `SCAN_ROTATION`, `SMALL_POSTING_WRITEBACK`, `STORAGE_IO`, `DENSE_CHECKPOINT_YIELD` and `CHECKPOINT_DURING_CAPTURE`. Only protected arms set `HOT_ROW_CHUNKS=1`.

Use `--filtered --preload 65536 --rows 131072 --batch 128 --dims 768 --profile-reads --recall-oracle --timeout 300 --read-burst 1` for preparation and trials. Replace `--prepare-only` with `--from-preload BASE --require-row-scoring --verify-replacement --replacement-warm 1 --idle-seconds 1` for trials. Use a fresh output directory each time. Compare each pair with `python3 passage_throughput.py --row-residency CONTROL/summary.json PROTECTED/summary.json`.

| Order | Row protection | Resident scans | Inserts/s | Write p95 ms | Concurrent read p95 / p99 ms | Catch-up s | Document restart ms | Published MB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A | Off | 0% | 2,785 | 59.6 | 160.7 / 306.6 | 4.75 | 126 | 236.0 |
| A | On | 96.8% | 2,355 | 72.8 | 31.9 / 50.1 | 4.19 | 169 | 231.9 |
| B | On | 96.7% | 2,201 | 88.7 | 38.8 / 48.6 | 7.75 | 173 | 232.4 |
| B | Off | 0% | 2,323 | 77.2 | 152.9 / 358.2 | 2.76 | 193 | 291.8 |

Read percentiles include catch-up, at two scheduled arrivals per second. Every arm acknowledged 1,024 batches, observed the last insert at rank one before restart, verified 262,144 rows after restart and exited cleanly both times. All 478 scheduled build reads completed with the expected ordered results. Filtered serving recall@10 was 199/320 in each arm. Synthetic cohorts do not exercise tenant credentials.

The 75–80% reduction in concurrent read p95 came with 15.4% and 5.3% lower insertion throughput. Neither pair meets the less-than-5% throughput regression target. Process read volume rose from 2.17 to 2.21 GB in A and 1.67 to 2.62 GB in B. Protection can shift pressure to other work. These are process totals and cannot identify which files paid that cost. Keep row protection opt-in.

### Base segment membership during ingestion

The source store checks each submitted digest against its WAL and immutable segments. An unfiltered base can require a mapped lookup for each absent digest even after a delta adds filters for its own segments. With `ANTFLY_EXPERIMENT_SOURCE_BASE_FILTER=1` the writable store prepares membership even for base-only catalogs within the existing 4 MiB catalog allowance. A negative probe skips the segment. Positive probes still use the authoritative lookup, including tombstones. Retained segments reuse the existing bits. A missing filter keeps the full lookup.

On v0.3.x `8b17420f08`, repeat the previous native-row workload with the filter off during preparation. In an initial trial the unprotected, unfiltered control skipped 6 of 258 arrivals. Its successful read p95 was 1,187 ms and maximum was 6,973 ms. The driver stopped after that control. All rows recovered and the replacement reached rank one, but this run failed continued serving.

A separate four-arm run used a fresh preload verified across all four arms. Rows follow execution order. Preparation p95 covers logged intervals between source preparation and reservation, excluding the WAL sync. Segments and resident hits come from server counters. The first arm had a much slower serving and ingestion window than its immediate successor. The table reports one observation per combination.

| Protect rows | Filter base | Inserts/s | Preparation p95 ms | Write p95 ms | Read p95 / p99 ms | Catch-up s | Document restart ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Yes | Yes | 1,875 | 1.82 | 94.4 | 63.1 / 393.4 | 6.17 | 239 |
| Yes | No | 2,694 | 1.86 | 61.4 | 21.4 / 28.2 | 2.65 | 111 |
| No | No | 2,456 | 2.62 | 73.3 | 193.2 / 482.5 | 3.28 | 113 |
| No | Yes | 2,697 | 0.65 | 61.1 | 105.8 / 138.2 | 2.72 | 112 |

The base-only 128-segment catalog used 99,784 filter bytes and took 0.18–0.25 ms to prepare with filtering enabled. The last arm had one incomplete preparation trace. Both protected arms served 95% of native row scans from resident copies. All 473 scheduled build arrivals completed with the expected ordering, each serving control scored 229/320 against exhaustive filtered L2 at ten, and every arm reached rank one without restart and verified all 262,144 rows after restart. The host was shared. The variation across trials precludes recommending either optimization as a default.

For subsequent trials, `during_build.profile` separates stage distributions from the subset of successful requests whose dispatch-to-completion intervals span at least one skipped arrival. Each request contributes at most once to each distribution. A skipped arrival has no measured latency. Timing counters can overlap, and estimates are excluded. The harness retains native row counts even when a missed scheduled read fails the run.

### Exact reranking under ingestion

Compare the same stopped preload with and without
`ANTFLY_EXPERIMENT_EXACT_CACHE=1`. Set `ANTFLY_EXPERIMENT_VECTOR_READ_PROFILE=1`
in both processes and use `--profile-reads`. Compare the request counts in
`during_build.profile.request_counts` alongside ordered hit digests, recall,
search tails, write throughput, peak memory and restart verification.
Mapped requests count views requested from immutable files. Measure physical
reads separately at the device.

The optional cache admits repeated mapped float32 serving payloads. It shares
the existing 2,048 slots of up to 16 KiB each with projection pages. A short
vector still occupies one slot. New exact allocations round up to a host
page, so a 3,072-byte vector reserves 4 KiB on a 4 KiB host. A larger
allocation can be reused until reclamation. A slot can grow only when no
reader holds a lease. Replay and checkpoint reads bypass admission.
Each hit validates the current reader and payload checksum and uses the
request's source sequence and revision. A reclaimed slot or failed allocation
falls back to the mapped file. This targets repeat access under pressure and
does not reduce compulsory reads for new vectors.

Before page-sized allocation, two synthetic comparisons used Linux arm64 ReleaseFast runtime
`eb24bc9f3e`, four CPUs, 2 GiB RAM, no swap and uncapped disk. Each pair
used its own stopped preload. Use 65,536 rows per table, 131,072 inserts
in batches of 128, 768 dimensions, two filtered searches per second,
`--verify-replacement --require-row-scoring --profile-reads --recall-oracle --replacement-warm 1 --idle-seconds 1`.
Use the protected configuration with trimming and source base filtering
above, plus both profiling settings. Only EXACT_CACHE varies within each
pair. The rows follow execution order.

| Pair | Cache | Build arrivals | Search p95 / p99 ms | Write p95 ms | Inserts/s | Catch-up after last ack s | First document ms | Peak RSS MB |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| A | Off | 226 | 70.6 / 95.6 | 127.4 | 1,461 | 23.22 | 234 | 1,916 |
| A | On | 96 | 15.6 / 38.2 | 55.9 | 2,832 | 1.65 | 114 | 1,903 |
| B | On | 94 | 14.4 / 20.3 | 51.4 | 2,926 | 2.16 | 143 | 1,701 |
| B | Off | 103 | 33.7 / 54.1 | 64.8 | 2,619 | 1.15 | 115 | 1,797 |

The build windows differed in length. For the common first 96 requests in A
and 94 in B, query indices and ordered ID digests matched exactly. Mapped
requests fell from 2,103 to 1,029 in A and 2,269 to 1,186 in B. The 32
serving-only queries matched 228/320 exhaustive neighbors in A and 206/320
in B with either setting. All 519 build arrivals completed without skips
or errors. Each process caught up before restart and each restart verified
262,144 rows. The variation between controls and the longer catch-up with
caching in B warrant a matched storage trial before changing defaults.

### Testing four-bit splits from native incremental rows

`ANTFLY_EXPERIMENT_ROW_SPLIT_REUSE=1` allows the append-only split path to
use a committed four-bit row manifest as its prefix. The immutable reader
checks the manifest, dependency chain, allocation cursor and membership.
One run borrows its columns. Several runs use a temporary scoring set for
that leaf. A pending payload replacement, a second membership change or
incompatible code width disqualifies reuse. The ordinary append checks and
the repeated-code exact-routing guard still apply. The experiment changes
ANN partitioning and remains disabled by default. The existing three
VectorDBBench arms leave it off.

Run the following from `zig/` with Python 3.12, a new output directory
and the same standalone executable for both arms.

```sh
zig build install-passage-replacement-bench
bin=zig-out/bin/passage-replacement-bench
python3 ../scripts/bench/passage_split_reopen.py "$bin" --row-deltas
python3 ../scripts/bench/passage_split_reopen.py "$bin" --quality "$OUT"
python3 ../scripts/bench/passage_split_reopen.py "$bin" --verify-quality "$OUT"
python3 ../scripts/bench/passage_split_reopen.py "$bin" --quality "$OUT" --effort-check
python3 ../scripts/bench/passage_split_reopen.py "$bin" --verify-quality "$OUT" --effort-check
```

A deferred membership edit can leave a valid manifest for an older set
of IDs. When the ordered prefix changes, the writer rebuilds the leaf
even if membership counts agree. The mirrored mutation case exercises
this path with row reuse both disabled and enabled.

The restart comparison requires an increase in split reuse and checks
each arm's own ordered results after a new process opens its store.
Both arms can reuse ordinary, contiguous four-bit prefixes. Only the
candidate can also reuse row manifests. The scoped comparison uses
4,096 synthetic vectors, three insertion orders and eight probes per
order. It covers unique vectors, seven-copy groups, and mirrored tenant
groups with moves, deletes and inserts. Each result must reproduce
its own ordered document digests after reopen. The verifier checks
fixture hashes and reports tied-cutoff hits at 10 and 100 separately.
`prefix` counts reconstructed rows and `requested` counts the subset
requested again for exact routing. These are logical counts. Device I/O,
ingestion throughput and broader recall require separate qualification.

In the small synthetic comparison, the unique-vector control and candidate
scored 1,452 and 1,407 hits out of 2,400 at depth 100. Raising search
effort to 0.55 for both arms yielded 1,521 and 1,470. The candidate still
lost recall at matched effort. Both seven-copy cases tied their controls
(1,483 hits for repeated vectors and 1,814 with mirrored mutations).
Exact routing requested all reconstructed prefix rows in those cases.
Keep row split reuse experimental pending broader quality measurements.

## Post-ingestion dense search

Use a fresh process and the same immutable input for each arm. Keep the
deployment's read cap, hot posting budget, filter set, query order and
search effort fixed. Measure the first pass in the ingesting process
before collecting any restart measurements.

* `ANTFLY_BENCH_MEMORY_ATTRIBUTION=1` adds sampled posting and dense memory
  counters to the text indexing diagnostics. Set
  `ANTFLY_BENCH_MEMORY_ATTRIBUTION_EVERY` to adjust the batch interval.
  Posting roots, overlays, live value blob allocations and hot leaves
  span the process. Cache counters span one shared cache. Pinned bytes
  are included in accounted bytes. The manager's host total can include
  these caches, so adding the columns double-counts memory. Compare with
  process anonymous RSS and cgroup file residency separately. A gap can
  include other allocations or allocator retention.
* By default, maintenance may request up to
  16 MiB of idle scratch or cache relief per turn after two seconds without
  writes. Only configured soft-limit excess is targeted. A single object
  may exceed the request. Callbacks may decline, and releasing a charge
  does not guarantee an immediate RSS drop. Set
  `ANTFLY_EXPERIMENT_POST_INGEST_RECLAIM=0` to disable idle trimming.
* On Linux, compare `ANTFLY_EXPERIMENT_REFILL_EVICTED_POSTINGS` and
  `ANTFLY_EXPERIMENT_SAMPLE_POSTING_RESIDENCY` with both values set
  independently to 0 and 1. Mapped Linux postings default to refill
  enabled and sampling disabled. Set
  `ANTFLY_EXPERIMENT_REFILL_EVICTED_POSTINGS=0` for the previous behavior.
  Sampling only acts when refill is on.
  The larger directory case requires at least 16 probes and caps the
  additional bitmap at 64 KiB. Only selected entries can be combined.
  Verified and resident data remains eligible for mapped access.
* The dense profile's `constraint_ns` includes the document filter,
  mapping and set operations. Its nested counters are
  `constraint_docs_ns`, `constraint_ordinals_ns`, `constraint_keys_ns`
  and `constraint_intersect_ns`. Native key selection contributes to
  the key timer and intersecting that selection with an existing filter
  contributes to the intersection timer. Other operations, such as exclusion
  unions and cleanup, contribute to the total.

From `zig/`, run `zig build resource-budget-test`,
`zig build lib-vectorindex-test -Dtest-filter="ordered posting"`,
`zig build antfly-filtered-passage-test` and
`zig build antfly-checkpoint-layout-test` for the local checks.
Build `zig build install-posting-pressure -Doptimize=ReleaseFast` for
Linux. In a writable directory set `ANTFLY_BENCH_DENSE_IO_DEVICE` to the
cgroup device's major and minor numbers separated by a colon and run
`posting-pressure` once per `ANTFLY_BENCH_PRESSURE_MODE` of `mapped` and
`refill`. The fixture verifies identical scores, order and scan charges
after evicting its own synced file. Planned read calls and device reads
are separate measurements.

### Dense filter mappings on a pinned snapshot

The detached query obtains vector IDs from the primary transaction it
captured with its search generation. It cannot substitute an ordinal
mapping published after capture. Each storage permit covers up to 256
ordinals. By default, resource-managed snapshots use a cursor
on a full, strictly increasing batch spanning at most 512 ordinal
positions. Consecutive dense batches reuse the same cursor and seek
directly to the next requested key. With storage admission enabled, each
batch closes its cursor before handing back its permit. The lookup copies
only requested values before advancing. Missing mappings still trigger
the ordinary primary lookup.
Invalid selected values still fail validation. Partial, duplicate and
more scattered batches keep the existing point lookups.

Repeated selections can reuse up to five full batches per page in
the existing 32 MiB projection cache. A hit requires the same pinned
LSM run version, mutable snapshot, ordered immutable memtables,
namespace, index and every selected ordinal. A few samples choose
placement only. Each selection can use at most 2,048 consecutive slots.
Readers can pin the same page concurrently. Filling and eviction skip
pinned slots. A hit checks cancellation without taking a storage permit.
An exclusive fill, eviction or missing snapshot key falls back to the
pinned read. New mapping pages and growth need room within the soft
limits and skip admission when the accounting lock is busy.

Set `ANTFLY_EXPERIMENT_SNAPSHOT_ORDINAL_RANGES=0` to disable both
range reads and decoded mapping reuse. Restart after changing the setting.

Run the focused comparison from `zig/`.

```sh
ANTFLY_BENCH_ORDINAL_RANGE=1 zig build antfly-cold-split-test -- \
  --test-filter "dense bulk-ingest populates primary ordinal"
```

The `snapshot_ordinal_range` rows force both strategies, including
densities excluded by the selector. Each trial reads 32,768 mappings in
batches of 256 from one document read transaction. At stride two it
visits the odd ordinals followed by the even ones. Every stride covers
all residue classes. Each mapping is checked against the same expected
ID. The following local Debug medians in milliseconds use three samples
per method during concurrent compilation.

| Stride | Point | Cursor |
| ---: | ---: | ---: |
| 1 | 328 | 74 |
| 2 | 321 | 141 |
| 4 | 324 | 286 |
| 8 | 323 | 560 |

The shared passage loader interleaves tenant and public copies. A
consecutive-only test can overstate the benefit. This fixture measures
mapping cost in isolation. It does not establish the distribution of
authorized ordinals, physical I/O, or HTTP latency on the retained corpus.
Set `ANTFLY_EXPERIMENT_SNAPSHOT_ORDINAL_RANGES=0` during the separate
posting refill and memory reclamation trial.

A second local check ran both PR trees under heavier concurrent
compilation. The following medians use the same method. At stride four
the direction changed across runs. These measurements motivate the
two-position cap for controlled testing. They do not compare branches.

| Stride | Main point (ms) | Main cursor (ms) | v0.3.x point (ms) | v0.3.x cursor (ms) |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 928 | 162 | 1,107 | 254 |
| 2 | 906 | 452 | 1,327 | 867 |
| 4 | 848 | 640 | 1,542 | 1,801 |
| 8 | 1,042 | 1,705 | 881 | 1,676 |
