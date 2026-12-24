# Diagnose a document extraction reprocess

An accepted native document-extraction reprocess records a target generation with
the source mutation. The existing artifact stays visible while replay works on the
target. The `202` response includes an `accepted_sequence` for deferred extraction.
Use it together with the table, document and artifact to correlate the request.
Replay sequence numbers are local to the accepting shard. A repeat submission
can replace the latest intent, even if its numeric target generation is unchanged.

Read the single artifact after acceptance.

```http
GET /db/v1/tables/{table}/documents/{key}/artifacts/{artifact}
```

- `generation`, `merge_status`, and `last_error_code` describe the currently
  published artifact. An old error can remain visible while a retry is pending.
- `reprocess.requested_generation` and `reprocess.status` describe the latest
  durable extraction intent. `pending` means the target has yet to appear.
  `published` means a manifest publication recorded a matching receipt. Use
  merge status and page failures to inspect the currently visible extraction.
  `superseded` means the producer no longer matches an unfulfilled intent.
  Historical intents without a receipt can report `unverified` when their
  numeric generation was reached. Before the first publication, the pending
  summary has generation zero and omits the raw manifest.
- `reprocess.last_retry` describes the most recent durable deferral for the
  accepted sequence, including any known stage, stable error code, and next
  eligible time. It remains visible after a manifest starts carrying that
  attempt's receipt. Check its timestamp and the current manifest together.
  The observation is historical and the deadline can already have elapsed.
- `reprocess.worker` reports shard-level enrichment progress while the request
  is pending. Compare the scanned, applied, and target sequences and check the
  retry queue and worker failure flag. The scan watermark can lead the applied
  watermark while replay works around parked requests. `next_retry_at_ms` is the
  worker's next retry timestamp. The worker's `last_error_code` can identify
  a wait for publication, and `last_progress_at_ms` can show recent activity.
  The worker can be processing another document or producer, and an embedded
  caller can drive replay inline. The sample can be
  omitted while the worker is stopping, reconfigured, or busy updating status.

For a specific attempt, the existing source-fetch log includes the document key
(prefix limited to 256 bytes), producer, replay sequence, and target generation.
The log omits the source URL. The accepted sequence also appears on explicit
retry deferral and publication interruption events. Each publication window
checks the source captured by extraction. Explicit attempts also validate the
acceptance receipt in the publication transaction. Replacing an accepted
attempt fences its in-flight output even if the source bytes are unchanged.
Replay can then publish from the current source and acceptance. Check the repair ledger
for terminal failures.
An extraction timeout reason on the published generation identifies the reported
stage for that generation.

Use `antfly_document_pipeline_phase_in_flight` to see phases active when the
health metrics snapshot was built. The health endpoint refreshes its snapshot
every five seconds, so a short phase can start and finish between snapshots.
`antfly_document_pipeline_phase_duration_ns` records completed phase calls,
including errors. For example, a high source-fetch gauge with flat
completion counts indicates fetches are still in progress. The reader HTTP
gauge counts outstanding requests to the reader provider. Compare matching phases on the storage and inference services when
using hosted inference. Timings can overlap and metrics carry only phase labels.

The artifact inspection and metrics are separate samples. While the target
remains pending, maintain the published generation and source row. Provider
retry hints continue to pace requests, including explicit reprocess requests.
A new explicit request starts a fresh attempt budget for its extraction after
the existing deadline.

Native replay uses an active workset of at most 128 documents and stores
overflow sleeping tickets in a durable per-shard backlog. A replay pass can
process ready retries and scan fresh documents while older tickets wait. The
worker keeps each ticket's retry deadline, attempt budget, source identity, and
sequence across restarts. The scan frontier can move after its retry debt is
durable. The applied frontier remains behind the oldest unresolved ticket, even
if later documents have already published. When a due ticket replays a
document's current recipe, it still honors sleeping deadlines for other
producers on the same source.

The backlog allows up to 4,096 sleeping tickets subject to a separate
256 MiB allowance. The byte allowance reserves each ticket's maximum producer
metadata and its retained document identifier. If neither the active workset
nor the backlog can take more work, `retry_queue_full` signals backpressure.
The worker's `backlog` reports active and sleeping ticket counts, the oldest
unresolved sequence, and the admission constraint when blocked. Deleting or
replacing sources can retire obsolete tickets on a bounded maintenance pass.
Cursor-only maintenance persists a small checkpoint. Replay also frees capacity
as retries finish. A due retry awaiting a publication receipt keeps its
sequence unresolved while discovery can continue for independent sources.

A runtime with backlog support can read older retry state. A downgrade to an
older runtime requires draining the backlog first so the older runtime cannot
advance past retry debt it cannot read.

## Inspect and repair suspect OCR

Read `quality_counts` on the artifact and `provenance.quality` on its page
units. Version 1 classifies a page as `accepted`, `recovered`, `needs_review`,
`unresolved`, `failed` or `unknown`. These are automated signals. Look at
`extraction_status` for execution and `human_verified` separately for review.
Absence of quality evidence on old units means unknown. A reviewed fragment
does not certify the rest of the page. Published partial text remains searchable.

Use the existing range operation to estimate work. Run only on a fleet that
understands the new selection, including the storage owners.

```http
POST /db/v1/tables/{table}/artifacts/{artifact}/reprocess
Content-Type: application/json

{"selection":"needs_review","reasons":["footer_only","uncovered_text_regions","identifier_disagreement"],"dry_run":true,"limit":100}
```

Follow the range cursors. Sum `review_preview.documents`, `pages`,
`reused_ocr_pages` and `unknown_documents` across passes. The preview reads
published manifests and schedules no work. A whole-page review allows one
alternate call per page. A localized review can read multiple crops up to
the configured region limit. Both estimates exclude provider retries.
The estimate can change as writes arrive. Unknown, incomplete, incompatible
and missing publications can require separate handling. Use `incomplete` for
operational failures. Stage recipe changes on a separate producer.

Remove `dry_run` to submit the pass, or send the selection and reasons to
`reprocess-jobs` to use durable cursor, cancellation and restart handling.
Omitting reasons selects all retryable review pages. The reason counts in
`by_reason` use the following fixed v1 order. Each page has one leading reason.

1. `footer_only`
2. `uncovered_text_regions`
3. `identifier_disagreement`
4. `identifier_unverified`
5. `low_confidence`
6. `garbled_text`
7. `redaction_marker`
8. `table_fragment`

The quality count describes pages that still need attention. The retry
count describes pages eligible for another automatic pass. With
`review_selection_version` 2, a grounded page with a completed suggestion,
a rejected alternate or an unsupported render stays visible for human review
but drops out of the retry histogram. Interrupted reads remain eligible.
Older manifests can overestimate eligible pages until republication. Replay
consumes the original histogram and checks the evidence before calling a
reader. A zero-call skip records its cause in `extraction_warning` without
creating a model receipt. On an interrupted review, the prior receipt
continues to describe the last actual invocation. A retained warning with
prior calls but no structured receipt cannot establish which crop to
resume. Keep that page in the review queue. Quarantined descriptions
without localized omissions and already projected photo stamps also
stay out of the automatic retry count.

For full-page grounded suggestions, a repeated footer records `footer_echo`
and a repeated transcript records `unchanged_text`. An empty result or a
generated description records `empty_band_result` or `generated_description`.
Check `reference_mismatch` for an uncorroborated or conflicting identifier.
Older releases grouped these outcomes together.

Admission checks the source row. Replay checks the producer, PDF digest,
retained units and page inventory. A repair produces a new generation even
when the candidate is rejected. Compare the published generation and receipt
and inspect `extraction_warning` for `quality_retry`. Longer output alone
cannot replace the retained transcript. A replacement must pass automated
checks, preserve the prior text and retain unambiguous source coordinates.
Cancellation stops subsequent job passes. Already accepted document work
can still finish. Check receipts before resubmitting.

For initial extraction, photo recovery requires an explicitly configured
pinned recovery reader and a positive region budget. The detector looks for
clusters of narrow strokes outside the footer, then uses at most one crop,
rotating it a quarter turn when the stroke evidence favors sideways text.
The bounding box is in original page points. A recovered photo fragment
remains flagged for review. Color and contrast can fool the detector.
On a stamped photograph a narrow heading may take priority over busy
texture. A repeated footer (footer_echo), a different stamp with the same
prefix (reference_mismatch) and a figure description (generated_description)
require different follow-up. Compare the crop with the source. A review_crop
in the PDF evidence is an unverified suggestion, excluded from search.
A bright interior label with four consistent corners can be rectified
before rotation. The extraction warning records the crop-local pixel
quadrilateral and optional Code 128 B/C value. The decoder checks the
checksum and requires matching scanlines. An uncertain identifier can
also trigger a bounded scan of the original raster without a reader call.
A disagreement keeps the page in review. A decoded value is evidence only
and never supplies searchable text. Low contrast, clipped edges, other
symbologies or an ambiguous pose can leave the evidence absent.

The [Grepstein review workflow](../../../examples/grepstein/README.md)
stores page decisions independently of generated units. A conditional
Antfly transaction appends an event, advances the page head, updates the
queue and publishes the version-bound projection together. Only the latest
decision per page participates in replay. A new source revision cannot
inherit the prior annotations.

## Resume an optional alternate read

A timeout after a terminal primary truncation leaves the page incomplete.
Inspect the unit's `provenance.ocr_recovery` receipt and warning. Submit the
following body to the literal artifact's reprocess endpoint, substituting
the exact source key. Calling the document regeneration endpoint instead can
replace all pages.

```json
{"exact_key":"document-key","selection":"incomplete","limit":1}
```

The request can address multiple incomplete pages in that document. For
a verified single-call alternate timeout, the runtime retains the primary
result and retries recovery. Other failed pages may require fresh primary
reads. Compare the new generation and failure inventory before submitting
again. A converged generation may still need review. See
[PDF page evidence](../pdf-page-evidence.md) for eligibility and search behavior.
