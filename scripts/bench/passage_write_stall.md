# Dense batch-write stall benchmark

Use Python 3.11 or newer and a standalone Antfly binary. This public-API workload uses generated vectors and requires no model, service, or private dataset.

```sh
python3 scripts/bench/passage_write_stall.py \
  --binary ./zig/zig-out/bin/antfly --output /tmp/passage-write-candidate
```

Run the control and candidate sequentially in fresh output directories with the same seed, dimensions, batch size, CPU allocation, RAM, and storage. For the constrained OfficeQA scenario, run both inside the same 4-vCPU, 8-GiB VM. The default preloads 4,096 rows per table and adds 16,384 rows to the build table in batches of 128. Increase the row count if the original stall requires more sustained load.

The driver waits for both dense indexes to become searchable and probes the serving query before timing. During writes and catch-up it schedules two dense reads per second against the serving table, with at most eight outstanding. It records each write acknowledgment at `sync_level=write`, then separately measures time until every new row is query-visible. After graceful restart it reads back every row and compares its stored vector and label.

Inspect `summary.json` for write and read percentiles, maxima, catch-up, split coverage, and verified rows. Inspect `writes.jsonl` for dispatch, acknowledgments, and five-second observations of the latest correlated server phase during outstanding writes. These phase names identify the last observed boundary. Older binaries can lack this instrumentation. `reads.jsonl` includes scheduled arrivals and errors. A complete run requires serving reads to succeed, restart verification to pass, and measured non-root splits. Older builds can demonstrate those splits through leaf-split counts with an unchanged, already-internal root and a growing tree.

The driver enables batch profiling and write-phase tracing on both binaries. Profiling selects the instrumented derived-worker path. Use these receipts to diagnose stalls, and measure production latency separately with profiling disabled.

Keep the raw receipts for both builds. Report the longest stall alongside throughput and catch-up so moving work out of write acknowledgment is visible. A short smoke run verifies the harness. The matched full workload determines whether the original stall recurs.
