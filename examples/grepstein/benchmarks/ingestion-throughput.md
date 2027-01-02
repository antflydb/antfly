# Measure Grepstein ingestion throughput

Separate the time waiting for the next submission from source transfer, OCR
and publication. A faster mirror download cannot unblock a completed batch
waiting for its controller. Adding replicas only helps when calls overlap.

For a scheduled Cloud importer, use the [sealed PDF handoff](../README.md#hand-off-sealed-pdf-batches-to-antfly-cloud). Run only one writer for a destination.

## Bounded append controller for local submission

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

## Document readers and detectors

For independent PDF appends with `--grounding`, one upcoming document
can use the other preparation slot while the owner finishes its current
page. A detector can run on CPU during another document's GPU call. Recovery
uses the validated regions and crop plan. Publication remains ordered.
Comparison and preservation depend on owner state and stay on the owner.
A terminal truncated or unresolved result skips a duplicate primary read.
Recovery still requires eligible evidence. A raster-only page without a
suitable reference can stay unresolved after the primary hits its limit.
Use plain model names to follow the provider or pins for exact replay.
Check the actual model metadata and rejection counts. A one-request server
may refuse a simultaneous call even when both client slots are ready.

Compare disjoint cohorts matched by document length and page type, with
`ANTFLY_ENRICHMENT_DOCUMENT_PREFETCH=false` and the default enabled. Record
the union of successful primary and recovery request time intervals, peak
overlap, calls by reader, retries, successful pages per minute, wall time
between batches and memory pressure. Compare source digests, page text,
identifiers, coordinates and review flags before increasing capacity.
The native PDF integration probe uses a synchronized test reader and checks
that each request is consumed once in order. It cannot measure GPU throughput.

### Paired CUDA smoke test

We tested six single-page PDFs in fresh standalone databases on Glowworm
(GB10). PaddleOCR v6 tiny ran on CPU and LightOnOCR on CUDA. After warming
both readers and the detector, we ran the three recipes in the order below
with lookahead disabled, then in reverse order with it enabled. Each time
measures a single batch from submission to artifact convergence. We ran
search and citation checks afterward.

#### Plain model names

We built v0.3.x at `92ba6aab49` with
`zig build antfly -Dstrip=true -Doptimize=fast -Dcuda=true`. The loopback
relay routed by model name, forwarded catalog observations and issued no
capability leases. It rejected model pins. We allowed two concurrent GPU
requests and 96 work units. Each reader used grounding, model-input
rendering at up to 150 dpi, 1,600 pixels on the longest side and two
megapixels, with an 8,192-token page budget.
Both recovery recipes allowed up to four regions.

| Pipeline | Lookahead off | Lookahead on | Wall time saved | Calls per pass |
| --- | ---: | ---: | ---: | --- |
| 0.8B with 4B recovery | 71.23 s | 68.04 s | 4.5% | 6 primary, 5 recovery |
| v6 tiny then 0.8B with 4B recovery | 75.87 s | 67.89 s | 10.5% | 6 detector, 6 primary, 11 recovery |
| 4B alone | 28.75 s | 20.81 s | 27.6% | 6 primary |

Peak concurrent requests rose from one to two in every recipe. With
lookahead, detector requests overlapped GPU requests for 1.13 s out of
1.64 s of detector activity. Measure the intersection of the union of CPU
request intervals with the union of GPU request intervals. This counts
each instant once and excludes overlaps between two detector calls.

All 80 measured requests returned HTTP 200. Each recovery recipe still
had one truncated 4B crop per pass, taking 43–46 s to reach 1,024 tokens.
The detector recipe also had two unresolved crops per pass. Within each
recipe, the input image hashes, call counts, completion statuses, transcript
hashes, quality flags, search probes and citations matched the earlier
pinned run with either lookahead setting.

All three recipes produced the same six transcripts, each 13–42 characters
long. All six pages still needed review. Direct 4B was fastest on this
sample. Include dense pages and tables in a larger quality and throughput
comparison before changing the default recipe.

#### Earlier pinned comparison

An earlier stripped v0.3.x build used the same sample and a relay that
supplied process-bound leases for installed revisions. An initial one-slot
run saw 18 HTTP 503 responses. With two concurrent requests and 96 work
units the paired run had no HTTP failures. Detector requests overlapped
GPU requests for 1.03 s with lookahead. Compare scheduling within each
build because the builds and the relay behavior differed.

| Pipeline | Lookahead off | Lookahead on |
| --- | ---: | ---: |
| 0.8B with 4B recovery | 89.31 s | 66.26 s |
| v6 tiny then 0.8B with 4B recovery | 69.18 s | 65.48 s |
| 4B alone | 28.64 s | 21.06 s |

### What the earlier recovery traces show

An older GB10 pilot completed both recipes on 409 of 500 input pages
before an artifact timeout interrupted the run. It used PaddleOCR v6
**small**, an older Antfly binary (SHA-256 prefix `f28f40371244`) and 8,192-token
recovery requests. Compare the two arms within this pilot only.

| Over the same 409 pages | 0.8B with 4B recovery | With v6 small |
| --- | ---: | ---: |
| Primary reads | 298 | 298 |
| Recovery calls | 154 | 495 |
| Recovery calls over 30 s | 12 | 17 |
| Share of recovery request time in those calls | 84.5% | 80.0% |
| Accepted pages | 206 | 126 |

The searchable page texts matched byte for byte across both arms. The
detector triggered recovery on 93 additional pages, including all 36 with
HTML tables. Those 93 pages accounted for 296 calls and 76 of them retained
candidate text for review. Equal published text does not measure the value
of that evidence. Four of 51 separate direct 4B trials hit a 300 s deadline.
Comparing only the 47 that finished would favor direct 4B.

Two long responses counted upward through 1,000 consecutive integers.
Another generated 180 boxes outside the normalized coordinate range.
Changing digits evade a periodic-token check. One completed 367-token
crop also contained two tables. A universal 192-token limit would cut
that response short.

Of 36 HTML tables, 34 also carried numeric rows from the PDF layer.
In 14 cases, the cells, row order and final identifier matched both
`pdftotext -raw` and `pdftotext -layout` on the original pages. That covers
2,488 cells. The ordinary whitespace comparison treats `<td>123</td>`
differently from `123`. The new comparison checks a complete rectangular
grid against the embedded lines before adding a supplement. It preserves
multiplicity and signs and leaves the existing fallback in place for
mismatches, incomplete rows, complex markup and grids over 1,024 cells.

### Dense controls

Run `uv run --with reportlab==4.1.0 python dense_ocr_controls.py ./controls`
from this directory with Poppler's `pdftoppm` and `pdftotext` installed.
The [generator](dense_ocr_controls.py) writes two raster-only PDFs and
the corresponding JSON references. Compare the 125 table cells in order,
including the header and seven consecutive identical rows. Compare the
30 prose lines separately. Each page also has a unique search probe above
the body. Check the returned citation even when the probe is found.

#### Dense follow-up on Glowworm

We repeated the plain-name test with lookahead enabled on the same
`92ba6aab49` binary, before the grid comparison and tiny-image stop
condition. We used two original PDFs, two rasterized pages with their
original PDF layers held out as references, and the two controls above.
Each row covers one six-page batch. Citations use probes derived from
the published text and measure retrievability, independently of accuracy.

| Recipe | Wall time | Accepted | Review | Failed | Verified citations | Extra calls beyond six primaries |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| 0.8B with 4B recovery | 140.53 s | 3 | 2 | 1 | 5 | None |
| 4B alone | 231.13 s | 4 | 2 | 0 | 6 | None |
| v6 tiny then 0.8B with 4B recovery | 147.42 s | 1 | 4 | 1 | 5 | 6 detections, 4 recoveries |

All three preserved 125/125 cells in order, all seven identical rows
and all 30 synthetic sentences. The detector flagged the synthetic table
for uncovered regions even though the cells matched. It found all 125
cell boxes plus the search probe. The old parser rejected the five
populated header cells. The new parser counts them as a separate row
and requires alignment, including one detection per header cell. Replaying
the synthetic page removed all 125 ambiguous cells with identical text
and detection counts. Replaying 17 previously captured grids left their
missing regions, ambiguous cell counts and planned crop counts unchanged.

Both smaller-reader runs exhausted 8,192 tokens on the same rasterized page. Without reference
text, the database withheld recovery. A separate 4B primary run matched
461 of 471 reference tokens and 14 of 14 numbers on that page. On the
other rasterized page all recipes matched 383 of 399 tokens and 37 of 38
numbers. These multiset counts do not establish order or perfect recall.
Evaluate a separate 4B primary for dense unresolved pages before changing
the default or weakening the evidence requirements.

#### Tracing the two slow crops

We replayed both sparse-sample inputs against 4B on the same host.
The 1,298 × 1,033 crop took 42.59 s to hit the 1,024-token limit.
Its 35 complete text boxes had distinct coordinates, including 16
identical numeric rows at successive positions. A shorter cap also
truncated the response. The 88 × 149 crop took 40.37 s and emitted
999 consecutive zeros in one grounded text block. An ungrounded read
finished in 4.02 s but its accuracy remains unverified. The bounded
zero-run check stopped a replay of that token sequence at token 288.
Measure latency again with the new decoder before attributing any
speedup to it.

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
