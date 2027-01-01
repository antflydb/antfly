# Measure Grepstein ingestion throughput

Separate the time waiting for the next submission from source transfer, OCR
and publication. A faster mirror download cannot unblock a completed batch
waiting for its controller. Adding replicas only helps when calls overlap.

## Bounded append controller

Use [batch_control.py](../batch_control.py) with the append plan, accepted states
and receipt audit described in the [load instructions](../README.md#grow-the-qualified-table-without-repeating-sample-ocr).
Schedule one tick every 300 seconds. Keep hourly reports and an hourly full
health check even if neither index is current. Hold the existing nonblocking
queue lock from state loading through checkpointing. Re-read holds, expiry,
budget, plan digest, current batch and any outstanding intent under that lock.

A controller can use this pattern inside the lock. All callbacks belong to
the operator and use the existing authenticated transport and durable queue.

```python
from batch_control import audit_due, tick


def advance(queue):
    if queue.paused():
        return "held"
    if queue.in_flight() and not audit_due(
        elapsed=queue.seconds_since_full_audit(),
        expected_pages=queue.cumulative_submitted_pages(),
        status=queue.fetch_index_status,
    ):
        return "waiting for indexes"
    return tick(
        paused=queue.paused,
        prepare=queue.prepare_oldest,
        audit=queue.audit_and_checkpoint,
        submit=queue.preflight_and_append,
        reconcile=queue.reconcile_intent,
    )
```

* `fetch_index_status(name)` returns the `status` object for the private
  candidate's named index. Use the time of the last full audit for the
  current batch. A skipped tick must never advance that clock. Missing
  checkpoints, new batches and clock resets require a full check.
* `prepare_oldest` returns `None` or a pair of stage and payload. It checks
  health, disk space and the sealed manifest every time, including after a
  successful audit. A submitted batch stays at the front until its receipts,
  generation bindings, page counts, errors, evidence and indexes reconcile.
  Index counts alone cannot authorize writes. An incomplete audit returns
  false. A successful one commits its checkpoint before returning true.
* `preflight_and_append` checks live indexes, authorization and pause state
  again. For a sealed batch, persist an exclusive intent before one append.
  Return true for a recorded submission and false only when waiting for
  index reconciliation.
* Only `reconcile_intent` handles an existing intent. Match the completed
  load receipt, source binding, record count and final input offset. Mark
  the batch submitted and return true without issuing a second write.
  Omit this callback to stop on any interrupted append. Ambiguous decisions
  stop the tick for inspection.
* Keep archive staging, reporting, manual holds and alias changes separate.
  One tick can audit a finished batch and submit its successor immediately.
  It cannot chain through multiple submissions.

## Pinned document readers

For a fresh PDF append with `--grounding`, independent content-aware reads
can now prepare the next primary while the owner finishes the current
document. One lookahead shares the existing two slots, admission limits and
cancellation. The owner alone runs recovery, publication and cursor advancement.
Detector, comparison and preservation dependencies stay with the owner.
A revision-matched, nonretryable truncated or unresolved page goes straight
to foreground recovery evaluation without repeating the primary read.
A missing or changed model generation leaves execution on the ordinary path.
Both local discovery and the remote reader catalog use the validated install
receipt generation for immutable selectors. Remote reuse also requires the
capability lease and descriptor revision. Bare names carry no such promise.

Compare disjoint cohorts matched by document length and page type, with
`ANTFLY_ENRICHMENT_DOCUMENT_PREFETCH=false` and the default enabled. Record
the union of successful primary and recovery request time intervals, peak
overlap, calls by reader, retries, successful pages per minute, wall time
between batches and memory pressure. Compare source digests, page text,
identifiers, coordinates and review flags before increasing capacity.
The native PDF integration probe uses a synchronized test reader and checks
that each request is consumed once in order. It cannot measure GPU throughput.

## Footer recovery

Run `python3 benchmark_ocr_context.py cohort.ndjson` on one sealed cohort of
fresh reads using detailed recovery. Project one row per page from the OCR
recovery receipt and final quality reasons. Use zero calls and a null route
and outcome when recovery was absent. Stream NDJSON for large cohorts.

```json
{"route":"quality_retry","reasons":["footer_only"],"calls":2,"outcome":"review","candidates":[{"match":true}]}
```

Omit `candidates` for unlabeled pages. For labeled pages, include every
literal candidate and set `match` against a separately checked label on the
same page, source digest and generation. Include an empty array when there
are no candidates. Exclude generated descriptions. The analysis counts
possible savings if the second context read were removed. It cannot prove
that a rejected call was predictable or that matching text was published.

In a 500-page sample, 202 of 627 recovery calls met the second-call rule.
187 ended in rejection and 15 yielded review candidates. In a separate
16-page set selected for missed labels, 10 pages had a matching candidate.
One of those 10 used this second context call. Another two-call match used
detector-guided recovery and did not meet the rule. Keep the current
context fallback until a replacement demonstrably preserves literal evidence.

## Archive transport

Both `fetch-archive` and `stage_large.py` accept `--range-streams 1` (the
default) through `4`. On a shared worker, pass the same
`--stream-budget-dir /path/to/local/slots` to **every** acquisition process,
even when their output roots differ. Advisory locks reserve the requested
width before network access, or one slot for an inventory. A busy budget
stops the command before transfer. Process exit releases the slots.
Do not remove live lock files. For example, two jobs can use two streams
each. Drain uncoordinated workers before the trial. Keep the reviewed
metadata plan, destination and byte budget unchanged.

Parallel mode requests disjoint 32 MiB byte ranges, validates each HTTP 206
response and appends in order. Allow up to 128 MiB of temporary space per
active archive in addition to the ZIP. A restart validates scratch parts
against their appended SHA-256 digests and prunes obsolete intervals before
the next download, including when the stream count changes. The prefix also
supports resuming with one stream. The final size, archive hashes and ZIP
directory must pass before publication. A range rejection stops the run.
A throttle cancels the wave and backs off twice at most. Observe any longer
server delay before restarting.

Run the local comparison with `GOEXPERIMENT=simd GOWORK=off go test -run '^$' -bench BenchmarkArchiveRanges -benchtime=3x .`.
The loopback fixture uses a 14 MiB ZIP, 1 MiB chunks, 15 ms overhead per
request and a per-stream delay per MiB. One run on an Apple M4 Max gave
the following end-to-end rates, including ZIP and checksum checks.

| Delay per MiB | 1 stream | 2 streams | 4 streams |
|---|---:|---:|---:|
| 15 ms | 48.7 MB/s | 38.7 MB/s | 66.5 MB/s |
| 60 ms | 15.0 MB/s | 18.9 MB/s | 33.2 MB/s |

These rates characterize the fixture. Compare equal byte windows against
the approved mirror and watch aggregate transfer, throttles and local disk
pressure before selecting a width. Range transfers affect mirror acquisition
only. Staging to GCS and loading records have separate checkpoints.
