# PDF page evidence and partial search

A PDF page can contain a typed identifier, a scanned paragraph and a photograph.
A search for the identifier should keep working when OCR times out. A description
of the photograph must never count as a transcription. Treat three questions
independently. What evidence was extracted? What still needs attention? Which
evidence may this application serve?

## Configuration and ownership

Configure one PDF enrichment with the existing ocr and optional captioning
objects. The typed recipe expands to independently named literal and visual
artifacts. Each owns its model pin, selection, budget, receipts, indexes and
repair history. Keep the literal name stable when changing a caption model.
Use auto for ordinary documents. Explicit page or normalized region selection
belongs to captioning. A grounded reader supplies regions and a vision
generator can supply a whole-page description. Grepstein chooses a small primary
reader, a larger alternate reader and an independent caption model. Those model
sizes are deployment choices.

The database owns durable intents and publication. The inference endpoint
executes a bounded request. A process restart can require another model call
before a result is committed. Do not promise exactly-once inference. Never
hold a publication transaction open while waiting on GPU capacity.

## One source, independent decisions

1. Resolve the source version, hash the PDF and inspect native text, geometry,
   annotations and visual content. Preserve one-based page identity and order.
2. Apply the literal selection policy and the caption selection policy
   independently. A mixed page can yield both. Native text remains available
   when OCR fails. Empty, skipped and failed descriptions have distinct states.
3. Share an admitted OCR render window with a compatible caption consumer only
   when source and render settings agree and the entire window qualifies.
   Build a fresh caption input from page identity and geometry. Never pass
   native text, OCR warnings or reviewer data as caption instructions. Unknown
   selection, custom dispatch or incompatible windows take the independent
   path. This is an opportunistic optimization. A caption-only run, a retry
   or a different render policy can require its own render.
4. Keep the existing per-consumer queues and memory limits. Release borrowed
   pixels with the window. A consumer must own any evidence it keeps.
5. Publish independently. Join at read time with the existing visuals field
   projection after checking source digest and page geometry. Preserve literal
   text and offsets. Expose generated descriptions as separately labeled leads.

## Recovery and review

A terminal primary truncation can trigger bounded alternate recovery. For
automatic quality retries on photographic pages, sample tone diversity.
Prefer a short line of separated strokes below a light margin in a dark
frame. Inspect at most 64 candidate margins with constant scratch space.
Otherwise score local groups of short strokes with three rolling tile rows. Exclude the
footer from scoring. Use a padded candidate crop when the evidence is strong.
This is a recovery heuristic, never a reason to suppress primary transcription.
A crop can miss text. Preserve coordinates, disagreement warnings and review
state. When there is no reliable crop, retain the ordinary recovery route.

A whole-page alternate read must corroborate the retained identifier. A
detail crop can omit the footer. Reject an echoed stamp, a conflicting
identifier or a structured figure description separately. Keep a short
reading (up to 8192 bytes) as unverified review evidence with the crop
coordinates and receipt. It never replaces literal text, clears a failure
or creates a citation. The alternate still makes at most one photo call.

Use the named artifact, exact source key and `"selection": "incomplete"` for repair.
A single timed-out alternate call can resume without rerunning the primary
when the saved primary failure, recipe, execution settings, reader identity,
source digest, native text and geometry agree. Replace the timeout evidence
only after a new attempt. Incompatible receipts fall back to ordinary guarded
resume or require explicit full regeneration. Never use a successful caption
to acknowledge an OCR failure. Select `needs_review` separately for quality
work. Keep reviewed pages subject to the existing source and version guards.

## Read contract

New PDF unit provenance includes tasks. A literal unit reports native_text and
ocr. A companion reports captioning. A null task is outside that artifact.
Older units can lack tasks. Treat missing evidence as unknown. Status values
are completed, partial, failed, pending, `not_applicable` and unknown. For example,
the following describes a retained literal identifier after OCR failure.

~~~json
{"method":"pdf_text","extraction_status":"failed_ocr","tasks":{"native_text":"completed","ocr":"partial","captioning":null}}
~~~

On a joined read with `visuals:<artifact>`, the server adds the validated
captioning task to the literal response. It leaves the stored units unchanged.
The `visual_status` field distinguishes an abstention from a generated result.

Task state describes execution. Quality describes whether evidence needs
review. A completed call can still require review. Consumers should retain
the source link, page, model and warning. A page badge cannot certify corpus
coverage. For text searches on `document_search`, Explorer returns
`observed_coverage` for each configured PDF alias, including an empty result
set. It checks the page and chunk indexes in parallel with search and caches
the observation for up to 15 seconds per binding. A failed or busy probe
reports unknown. Use the full qualification report before promotion.

## Publication and rollback

Grepstein defaults to complete coverage. A deliberate `--coverage available`
on literal PDF candidates permits enumerated terminal OCR gaps with verified
nonempty native fallback. Verify every page against the sealed source,
manifest, producer, page count and attempted OCR inventory. Reject missing
units, retryable gaps, generated replacements and identity drift. Never relax
the caption gate or dataset export. Require queryable indexes caught up to
the target revision on every shard before a partial switch. Use the existing
queryable alias condition for partial publication, with the expected previous
index and an idempotency key. Keep the old index for rollback. Qualification
and alias mutation are separate operations. Quiesce writers during cutover
and recheck coverage afterward. A queryable alias alone cannot freeze a corpus.

The grep client distinguishes a complete traversal from a complete corpus.
By default partial coverage exits 2. `--require-complete` refuses incomplete
coverage up front. `--allow-incomplete` permits normal match or no-match exit
codes only on a successful scan with stable observations. Coverage events and
JSON completeness remain truthful. Changed observations or scan errors still
exit 2. A no-match on partial data applies only to searchable evidence.

## Qualification

Exercise native-only, mixed, blank, photographic, dense and reviewed pages.
Check independent caption failure, primary truncation, alternate timeout,
changed source, mismatched crop geometry, cancellation and buffer release.
Compare literal text before and after projection, exact identifiers, region
coordinates, citations, review counts, model calls, peak memory and latency.
Compare against the serving generation before promotion. Hold the switch for
unexplained text loss or lost citations even when the index is queryable.
