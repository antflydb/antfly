# Content-aware PDF OCR

Set `ocr.content_aware` to true on an automatic PDF reader. Omit the field to preserve the previous producer and catalog requirements. The feature changes the extraction recipe, so qualify a separate artifact before replacing a serving generation.

```json
{
  "ocr": {
    "mode": "auto",
    "content_aware": true,
    "reader": {"provider": "antfly", "model": "lightonai/LightOnOCR-3-0.8B"}
  }
}
```

## Decision and evidence

Native extraction still runs first. A page whose only trigger is `too_short` can use this path. Forced OCR and visual descriptions use independent configurations. Setting the option to true with either mode is invalid. Standalone images, corrupted text, reader recovery, retries of previously failed pages and degraded renders retain the original reader path.

| Decision | Requirement | Observable outcome |
| --- | --- | --- |
| covered | Complete, aligned text-only native evidence, direct mappings and spans covering every substantive byte. Exclude hidden runs, identifier-only pages and possible redactions. | Native text retained, `skipped_covered` |
| blank | No native runs or substantive text and an entirely opaque white raster | `skipped_blank` with unknown text quality |
| region | A compact interior envelope around **all** nonwhite pixels, including faint marks. Keep padding and decline extreme aspect ratios. | One standard reader request with `ink_region:left:top:right:bottom` in the trigger reasons |
| uncertain | Any remaining case, including ambiguous photographs, transparent pixels, excessive size and unsupported codecs | Original page sent to the configured reader |

A grounded Antfly reader without a separate detector can also receive a full-width footer strip for an opaque black panel. Require one visible native identifier, matching print within its page coordinates, a white seam and a solid black interior in every omitted row. Permit only a narrow monotone grayscale edge and a white top margin. Keep at least one quarter of the page width in vertical context, map the result back through the normal region path and keep footer-only results under review. The trigger records `panel_footer:left:top:right:bottom`. Only a complete literal match before stamp repair, without warnings or generated descriptions, records `panel_footer_match` to avoid a redundant alternate read. This never classifies a page as blank or certifies a redaction.

A crop contains all disconnected marks together to preserve order and table structure. The detector never estimates a negative from downsampled pixels. It does not infer the absence of text on a photograph. An optional learned detector can provide complementary evidence. There is no requirement to install a second reader.

Page dimensions remain those of the original render. Validate reader region boxes in crop coordinates and translate them before the normal page rotation and grounding checks. Discard untyped aggregate crop boxes. Keep native review overlays, recovery and captions independent. Both skips count as OCR not applicable and do not claim an inference attempt.

Detection runs within admitted render windows before compacting reader batches. A borrowed raster is cropped in place. For PNG, decode one page at a time under the window allocator, cap analysis at 4 Mi pixels and cap replacement bytes at the original wire size. WebP falls back to the full reader. Content-aware producers avoid speculative single-page reads and cross-producer window sharing. A deployment can therefore see **lower** throughput on dense workloads. The default path keeps these optimizations.

The existing unit fingerprint includes extraction status and trigger reasons. Only units with grounded evidence use the extended fingerprint. Ordered catalogs containing the option, even explicit false, require effect protocol 26. Upgrade replicas before writing the new recipe.

## Qualification

Enable `ANTFLY_INFERENCE_READ_PROFILE=1`. Compare `phase=ocr_route` and `phase=ocr_batch` for the same source fingerprints. Route logs report detector elapsed time, original pixels and reader pixels. Sum completed batches and count skips separately. Use wall time for throughput because render and inference overlap.

Run identical pinned pages with and without the switch, using the same hardware, models, budgets and warmup. Include Grepstein-like photographs with Bates numbers, small signs, rotated labels, ruled forms, scans, blank pages and mixed pages. Keep protected originals and labels outside the repository. The synthetic geometry cases run in `ocr_routing.zig`. Include dense controls and verify visual grounding manually before activation.

Write one sorted JSONL row per page per run with unique `id`, PDF `sha256`, `text`, `failed`, actual reader `calls`, input `pixels` and measured `gpu_ms`. Supply independently checked `reference` text on baseline rows. Count recovery work and account for shared GPU batches only once. Never infer GPU time from pixel counts.

```sh
python3 scripts/bench/ocr_routing.py baseline.jsonl candidate.jsonl --baseline-seconds 120 --candidate-seconds 110
```

The comparison rejects unpaired pages, new failures and newly missing reference words per page. It is a recall screen. Also check reordered text, numeric identifiers, false additions and citations. Do not enable by default without quality and throughput evidence.

## Grounding and rollout

The detector decides which pixels reach the reader. It cannot tell a photo from a scan. Do not use an empty detection or a model-generated description as proof that text is absent. The candidate for mixed pages is one LightOnOCR-3 0.8B grounding pass with selective 4B recovery. Compare it with ordinary transcription plus independent captioning before adding a separate detector. Both models accept the exact prompt `grounding`. Their [model documentation](https://huggingface.co/lightonai/LightOnOCR-3-0.8B) describes normalized 0–1000 coordinates.

Keep a single read result bound to its page and producer. Project text blocks to literal evidence, image descriptions to generated evidence and chart interpretations to a separate derived structure. Preserve continuation labels, original byte offsets and page coordinates. Accept inline and standalone markers. Reject malformed, ambiguous or truncated output before publishing. Reconcile native identifiers independently, preserve reviewed text and retry only the affected task. Sending the raw grounding string to a literal index would mix model descriptions with quotations. The current visual reader selects descriptions independently. This change does not combine the two producers or select a new model.

For a reader-only smoke test, run the following with a pinned local model and DejaVu Sans installed.

```sh
uv run --no-project --with pillow python scripts/bench/ocr_sign.py --antfly ./zig/zig-out/bin/antfly --model "$MODEL_DIR"
```

On one CUDA host, a synthetic 1200×1600 sign gave the following warm means in milliseconds (one warmup and three reads per frame, 256 tokens). All three lines were present in both frames. These are isolated CLI timings from a pre-existing binary, excluding PDF rendering, detection and network overhead. Profiling differed between modes. They are not GPU kernel times or an end-to-end speedup.

| Reader | Whole frame | Padded crop |
| --- | ---: | ---: |
| 0.8B transcription | 1418 | 186 |
| 0.8B grounding | 2544 | 343 |
| 4B grounding | 3812 | 1399 |

The pixel detector declined to crop or skip any of 11 sampled Grepstein first pages. On two separately saved failure pages at a 2048-token cap, both grounded readers preserved both native identifiers. Plain 0.8B transcription truncated on one. The grounded readers differed on an additional footer block. Identifier agreement alone does not establish complete recall. Require independently checked literal and visual labels, measured GPU usage and end-to-end throughput before changing automatic defaults. Preserve existing producer identities on upgrades.

## Detection and unified page routing

The enrichment runtime owns routing and publication. Inference owns model loading, preprocessing, execution and decoding. A reader alone remains sufficient. To add independent detection, install a detector on the inference host and configure its reader separately. Use a local detector and a remote primary by configuring the primary's API URL independently.

```sh
antfly inference pull hf:PaddlePaddle/PP-OCRv5_mobile_det_onnx --models-dir models/readers
```

The v6 tiny and small alternatives are `hf:PaddlePaddle/PP-OCRv6_tiny_det_onnx` and `hf:PaddlePaddle/PP-OCRv6_small_det_onnx`. Use the installed detector ID in the recipe. Their probability threshold is 0.2. Use `ANTFLY_PROFILE_DB_THRESHOLD=0.2` for the reference test.

The v5 mobile managed pull pins revision `e6f4fa85f00e168c862bc462aebca69eef9b3d3d` and verifies the ONNX file. The installed metadata selects detection-only preprocessing and decoding. The native backend runs the graph without Python or ONNX Runtime.

```json
{
  "ocr": {
    "mode": "auto",
    "detector": {"provider": "antfly", "model": "PaddlePaddle/PP-OCRv5_mobile_det_onnx"},
    "reader": {"provider": "antfly", "model": "lightonai/LightOnOCR-3-0.8B"},
    "prompt": "grounding"
  }
}
```

Use installed model IDs. To use a different recovery reader, set `ocr.recovery_model` to a model name or explicit registry revision and set a positive `max_ocr_recovery_regions` execution budget. Enabling a detector implies content-aware routing. Forced reads and explicit `content_aware: false` reject a detector.

The database requests the typed image task `detect` through the [shared reader contract](../inference/shared-document-throughput.md#text-detection-and-composition). Its per-call view disables recognition, ordering and layout without modifying the shared model. A detector returns empty text, image-pixel boxes in top-left coordinates and confidence scores. An invalid, empty or unavailable detection cannot authorize a skip. The database keeps the original coordinate frame for detector comparisons. Opaque blank and fully covered native pages can still bypass inference. Without grounding, high-confidence boxes corroborated by trusted native spans can avoid another read. With grounding, a visual page still needs a reader even if its only detected text is a stamp.

A content-aware reader using `grounding` can produce literal text and generated evidence from one response. The literal projection goes through ordinary quality checks. The versioned `grounded_page_json` field on the unit retains generated blocks, geometry, model attribution, missing regions and recovery candidates. This evidence participates in the unit fingerprint. Consumers can index descriptions separately and must keep generated descriptions out of quotations. Missing coverage can trigger padded recovery crops. Candidate text requires review before replacing primary evidence. Keep existing independent caption producers for applications that require a separate description model.

If a joint response has valid literal blocks and a clearly delimited image with an inverted or empty box, discard the entire invalid image block. Record `rejected_visual`, flag the page for review and mark captioning partial or failed according to the surviving descriptions. Evaluate literal coverage independently. Ambiguous boundaries, invalid literal boxes and malformed visual-only responses still fail.

If a visual block has a valid box but a rejected body (including table
markup misclassified as a caption), retain the box as a recovery hint
after detector evidence. Discard the body from both projections. Require
independent literal content in the response, keep the visual rejection
visible and persist the bounded crop plan for retries. A hint alone can
never supply a transcript or establish coverage.

### Graph profiling and reference tools

Run the optional inference test with `ANTFLY_PROFILE_DB_MODEL` pointing to the detector graph, `ANTFLY_PROFILE_DB_INPUT` to a contiguous 1×3×512×384 float32 tensor and `ANTFLY_PROFILE_DB_REF` to the corresponding 512×384 float32 reference. Run from zig with `zig build inference-test -Doptimize=ReleaseFast -Dstrip=true -Dmetal=false -Dtest-filter="native detector"`. Check repeated outputs, maximum absolute error and threshold crossings. Use `ANTFLY_GRAPH_OP_PROFILE=1` separately for attribution. Compare warmed graph execution at identical input resolution, thread budgets and load. Report preprocessing and end-to-end time separately.

The Python coordinator and ONNX Runtime comparison live only under `scripts/bench`. They are reference tools. For example, run the decoded-image benchmark with a compatible RapidOCR export.

```sh
PYTHONPATH=py/packages/sdk/src uv run --no-project --with ./py/packages/sdk \
  --with rapidocr==3.10.1 --with onnxruntime python scripts/bench/paddle_detection.py \
  mobile.onnx pages/*.png --side 512 --threads 4
```

A future optional multimodal classifier could prioritize ambiguous pages using a small CPU vision encoder. It must be able to abstain and cannot authorize evidence deletion. Defer training until measured gaps on labeled pages justify it.

### Contact sheets

A single grounded response can describe multiple photographs. Keep distinct boxes even if two descriptions are identical. Coalesce exact duplicate box and description pairs. Retain at most 64 visual regions and the previous aggregate budget of 16 KiB plus seven newline bytes. Each description still has a 2,048-byte limit. Reject over-budget output atomically so a truncated prefix cannot appear complete. Printed captions and labels stay in the literal projection. An all-text response can abstain from captioning. Neither the recovery budget nor the number of user-selected windows limits how many pictures can appear in one window.

### Coverage and reuse

Use a description only to locate potential text. Explicit cues such as
“letter K” or “labeled EF-3” can identify unquoted short codes. Compare
whole tokens with the literal reading under the same work budget as
quotations. Ask for a source crop if the code is missing. Discarded visual
content or outstanding coverage gaps preclude a verified scan.

A successful description can contain quotations that never appear in the transcript. In a pinned mixed-page test, an independent OCR pass found two visible lines quoted only in a discarded image description. Keep the description out of the literal index. When a detector finds an uncovered region, allow the bounded recovery reader to submit a review candidate even if the primary transcript was empty or the output contained a generated figure. Keep the original description, the source box, and the transcript. Check for a conflicting identifier before routing. Only a review can establish the missing words as evidence. A previously accepted page that loses searchable words must block rollout until it is reconciled.

A caption can succeed while OCR remains partial. In a ten-page mixed-image failure sample, six grounded responses contained image descriptions and a matching footer while omitting visible writing. Compare the literal spans with positive detector evidence. Mark uncovered regions for review even on a completed no-text response. Never count a description as a quotation or treat detector silence as a reason to skip uncertain text.

Check coverage against the **retained** literal bytes after quality selection. Map detections from the original raster to PDF points with the page rotation. Require a meaningful, in-bounds text span and a matching region. Apply this rule to transcription and grounding. Order detected regions outside every valid literal span first, then ambiguous overlaps in detector order. An overlap alone cannot clear a region. A generated block that quotes missing words can supply a lower-priority recovery box, even if detection missed the sign. Recognize straight and typographic single quotes as well as double quotes. Ignore apostrophes within words. The quoted words never become literal evidence. A clean response without text can still complete when no contrary evidence exists.

For eligible review pages with stored missing regions, prefer a bounded recovery-only retry. Match the source digest, page, geometry and configured readers first. Retain the transcript, descriptions and any prior candidates. A conflicting identifier or a previous attempt must not cause an automatic overwrite. Copy, charge and release the complete evidence with the unit at every staging and cache boundary.

Plan recovery in the displayed raster. Normalize inherited PDF rotations
modulo 360 and accept only quarter turns with a finite, positive-area page
box. Map each crop back to the original PDF points once. Native rendering
uses the actual pixel grid and effective DPI. Compatibility rendering uses
the recorded drawing transform, including any padding and translated origin.
Reject mismatched orientations and stale dimensions before a reader call.
Full-page suggestions retain the displayed pixel coordinates and remain
separate from searchable text until review.

A detail crop can omit the printed page stamp. Reject a conflicting
stamp or a footer echo, and report a review suggestion only if a
candidate was retained. On continuation, match prior candidates in order
against distinct completed crop slots. Rejected slots can leave gaps.

The unit stores detections and rendered dimensions for durable page recovery. An enrichment runtime can also reuse validated detection responses across work on the same raster. Its cache has 64 direct-mapped entries of at most 64 KiB each. A versioned digest binds exact trusted input bytes, MIME type, dimensions, detector selector and configuration. Compare the dispatch revision or provider observation when available. Bump the domain version when preprocessing or decoding changes. Unacknowledged dispatch, untrusted media, oversized responses and contention bypass caching. Entries never outlive the runtime. A miss falls back to normal detection. Reader and caption changes always require a new coverage decision.

For qualification, track calls avoided, reasons for each skip, detector errors, missing boxes, crop count, model revisions and elapsed time by stage. Measure decode, preprocessing, graph execution and postprocessing separately from transport and end-to-end time. Compare recall on small labels, handwriting, tables, photographed text and redactions. Keep a learned classifier optional until it improves the measured cost at the same recall.

### CPU qualification

Build the inference test binary from `zig/` with `zig build inference-test -Doptimize=ReleaseFast -Dmetal=false -Dstrip=true '-Dtest-filter=native detector'`. Use the emitted test executable containing `native detector ONNX conformance`. From the repository root run the following against the pinned exports and a preprocessed, little-endian F32 tensor in 1 × 3 × 512 × 384 order.

```sh
uv run --no-project --python 3.12 --with ./py/packages/sdk --with onnxruntime==1.32.0 --with numpy \
  python scripts/bench/paddle_compare.py "$TEST_BINARY" "$INPUT_F32" \
  --v5-mobile "$MOBILE" --v6-tiny "$TINY" --v6-small "$SMALL"
```

The offline comparator verifies weight digests, freezes the input bytes, and runs Antfly, ORT, ORT and Antfly in that order. Each block discards three warmups and measures thirteen calls. Report median graph latency for each model and thread budget. Require all finite values, maximum absolute heatmap error below 0.0001, zero score-threshold crossings and lower latency than the reference in **every** cell. A single miss returns a nonzero exit code. Repeat on an idle host with the deployed CPU, allocator and BLAS. Warm graph time excludes image preparation, decoding, request admission and transport. Measure those independently before choosing a hosted route.

Compare detector coverage against reviewed pages at the intended image resolution before changing the default. Small labels and page stamps can disappear on resize. An empty detector response cannot establish that a page contains no text.

### Replaying real pages

Run the optional `native detector pinned image replay` test with `ANTFLY_PROFILE_DB_MODEL` set to a pinned ONNX export and `ANTFLY_TEST_DETECTION_IMAGES` set to the absolute path of a JSON array of 1–256 local image paths. Use absolute paths and include warmup images first. It generates the same metadata as model pull, opens the native reader once, and prints `detector-image` rows containing the input ordinal, elapsed nanoseconds and typed regions. The interval covers image decode through reader result construction. Keep logs private.

For the storage test `content aware OCR replays paired detector and grounded reader evidence`, set `ANTFLY_TEST_PAIRED_GROUNDING` to a private JSON array of rows with `detector`, `width`, `height`, `detection_response`, `reader_response` and `known_omission`. The two response strings each encode a single-element JSON array from the same raster. Match source bytes and dimensions before pairing. Mark only independently confirmed omissions. The test requires those pages to stay partial and have a bounded recovery plan. It replays the responses locally without running a recovery model or publishing documents.

### Mixed-page qualification results

On 19 historical problem pages the native v6 tiny, v6 small and v5 mobile readers overlapped 633, 638 and 632 of 651 high-confidence lines from an independent OCR engine at the default 960-pixel limit. Use the configured model thresholds and require one box to cover at least half the line. A common 0.5 confidence floor reduces those counts to 630, 632 and 632. Page stamps and short tokens were excluded. The sample contains many dense numeric rows. This only measures spatial overlap and cannot establish recognition accuracy. Median warm local PNG-to-regions times with four threads on the M4 Max were 55.1, 91.8 and 67.3 ms respectively, after two warmup pages under variable load.

Pairing both v6 outputs with ten saved grounding responses from the same image bytes routed all six known omissions to detector recovery. Three of the other four pages also had unmatched regions. At four crops per page, tiny planned 34 crops and small planned 27 across the ten pages. No alternate reader ran during replay. Compare actual recovered words, verification outcomes, 4B time and total calls on a separate candidate artifact before enabling bulk processing. Include accepted pages and true negatives to measure unnecessary retries.

### Table evidence and optional recovery

A successful grounding pass may still omit words. Compare the detected
regions to literal spans, excluding generated descriptions. A retained
rectangular HTML table can account for a group of cell detections only
when its grid and the geometry agree. Count a populated header as one
row and require its boxes to align with the body. Ignore a completely
empty generated header. Mixed headers, merged cells and missing boxes
remain ambiguous. Count the header toward the 1,024-cell limit and
require at least two body rows. Keep uncertain cells in the
unresolved evidence and flag the page for review. A coarse table box alone
cannot localize missing text to a particular cell. Plan recovery for
independent uncovered regions outside the table, and keep unrelated
quality reasons intact. Replay retained cases by setting
`ANTFLY_TEST_RETAINED_GRIDS` to a local grid fixture when running the
`content aware OCR` enrichment tests.

With content-aware routing, speculative detector and photograph detail
reads share a 120-second deadline per page, subject to the earlier owner
deadline. Each read uses at most 1024 output tokens and honors smaller
limits. The primary and ordinary full-page recovery retain their own
configured limits. A description or a detector miss alone cannot establish
complete transcription.

When grounding truncates and the only native text is a short nonnumeric
fragment above a single identifier, the fragment cannot corroborate band
stitching. In auto mode, use the configured alternate for one plain
full-page suggestion at the original render policy. Require the intact
identifier and additional text. Keep the failure and native text unchanged.
Never treat this suggestion as a qualified transcription. Ordinary numeric
fragments, multiple lines, known tables and forced OCR keep the normal band
policy.

A hidden layer can contain only punctuation or bullets and up to three
digits above a visible identifier. On a short page with suspect fallback
glyphs, a grounded literal consisting solely of that exact identifier
records `sparse_footer_match`. When the reader describes an image but
transcribes only its identifier, the same check applies to a single short
nonnumeric fragment from that hidden layer. A caption cannot verify a
label. Exclude explicit redactions, markup and structured fragments from
this rule. Preserve the native characters, flag
`garbled_text` and use the same bounded plain review as for a footer.
When the primary instead truncates or returns `DocumentUnresolved`, use
one alternate suggestion in place of band stitching. Require the matching
identifier plus additional literal evidence on both paths. A description
cannot prove the transcription is complete. A review suggestion never
changes the searchable text or resolves the failure. If the primary failed
before producing grounding, store the suggestion as a full-frame candidate
bound to the alternate reader and the original render dimensions. Leave
primary regions and captions empty. Review clients must verify the recovery
receipt, reader and geometry before showing it.

A complete grounded read can describe four or more images while missing
all the labels. A footer alone or a few isolated scan marks can conceal
this gap. For a short native page or a garbled, suspect hidden layer,
record `grounded_sheet_gap` when the literal read ends in one identifier
and contains fewer numbered photo labels than images. Require evidence of
a sheet, a bare footer or the bounded mark pattern. Ordinary prose alone
does not qualify. The hidden-layer rule also recognizes up to four isolated
lines consisting of a single `I`, `i` or parenthesis. Keep those characters
intact. A timeout cannot authorize this fallback. A new complete read owns
the receipt so reopening an old publication preserves its task inventory.
For a bound preservation reference, compare the ordered sequence of
printed filenames, including repeats. A duplicate can replace another
filename without changing the count. Skip synthetic link targets. If
retention is unsafe, keep the disagreement visible for review.

If a contact sheet with at least four numbered photo filenames truncates
and the band planner finds no safe split, a configured detector can still
identify labels for review. Require matching detector and render geometry.
Prioritize uncovered boxes over ambiguous overlaps at confidence 0.8 or
above. Keep the failure and native transcript, and store suggestions
separately. Apply the detail limits after planning, including when a page
retry narrows to a photograph.

### Preserving grounded evidence

In auto mode a content-aware Antfly reader using the grounding prompt can
produce a good description with only a footer, garbled text or a table
fragment. Mark literal OCR partial even when captioning succeeded. With a
configured alternate reader and a nonzero region budget, allow one plain
full-page transcription on the same raster. Preserve the primary text,
geometry and descriptions. Keep a distinct, bounded suggestion for review
only if the reference agrees. Reject figure markup, incompatible reader or
raster identity and responses over 8192 bytes. A page with no readable text
and no positive evidence of an omission can still abstain. Localized
omissions continue to use crops.

For an incomplete-only literal PDF retry, reconcile all saved pages against
the same source and recipe, even when every OCR call failed. Retain successful
and native-only units. Compare each replacement against the original failed
page before publication. The failed status can coexist with searchable text
and tables. Reload that page by its descriptor after batched inference so
the comparison holds only one previous payload at a time. If literal evidence
is lost, stop with `OcrEvidenceRegression` and retain the prior generation.
When two terminal native fallbacks for the same PDF and geometry differ
only in the placement of detached marks, keep the original failed page
and its span geometry. Carry a fresh review suggestion with its own
render, reader, failure and recovery receipt. Never count that as a
successful transcription. On a failed retry, a corroborated reference
can replace the fallback only if it covers that fallback. Otherwise
keep the native page available for review. The final check against the
published transcript still rejects any loss, including changes to
identifiers, cell order and row boundaries.

For local extraction, commit a terminal rejection with its repair debt in
the accepted request's bounded receipt. A published generation can have
failed pages. A `failed` request instead ended before it published. It
carries the accepted sequence and a machine-readable `error_code`. A new
request or guarded correction claims a fresh sequence. Late retries and
publications cannot reopen the rejected attempt. Ordered publications
remain subject to the replicated authority.

On upgrade, an old incomplete retry can establish `OcrEvidenceRegression`
only from the exact live repair issue, sequence, document, producer and
both marker directions at the current ledger incarnation. Limit the search
to one retirement page. Missing evidence leaves the request pending. A
worker's progress or latest error cannot establish a request outcome.
Workers recheck the ticket and the legacy witness in a single snapshot
after releasing the ordinary probe. They can bind missing consumer
receipts to the verified predecessor without repeating the rejected read.
A newer primary or a fresh ticket invalidates the old witness.

An explicit review retry reuses the published primary only after verifying
the source bytes, position and geometry. Match the saved route, configured
alternate and logical invocation count. Retry a transient failed crop at its
own position. If the detail budget expired between calls, start at the next
position. Carry forward earlier candidates. Truncation, disagreement,
cancellation and invalid receipts do not authorize a crop replay. Hosted
readers request bounded startup waits during activation. A retryable
`INFERENCE_STARTING` response carries a capacity delay, separate from time
spent executing a read.

For background PDF extraction, a typed capacity refusal, rate limit or
model-load timeout on a grounded review crop can defer publication. The
existing scoped retry scheduler owns the deadline and honors provider
delays. A private checkpoint caps this optional work at five retries per
document, or fewer if the worker attempt limit is lower. A timeout after
execution may have started, a malformed response, a canceled operation
or a quality warning alone cannot schedule this recovery.

Seal the resolved page spool before parking the request. On the next
attempt, require the same input PDF, producer, execution settings, prior
publication, review revision and literal witnesses. Validate each page
against freshly parsed geometry. Carry completed pages and retry only
interrupted slots, without another primary read. Recheck preservation and
the normal publication fences. The previous published generation remains
visible while waiting. An exhausted retry publishes the retained evidence
and its diagnostic subject to those same checks.

Alternate two private slots so a partial write cannot displace a sealed
attempt. Retire both slots once the contiguous replay watermark passes the
request, including when the source was removed or replaced. This state
belongs to the worker store. It does not schedule previously published
pages or replicate private results between stores.

For an explicit full content-aware auto OCR refresh of the same PDF, compare
each candidate to the corresponding stored unit before publication. Require
the prior page binding, literal tokens in order and unchanged table evidence.
A new failure, unverifiable binding or lost evidence stops the refresh with
`OcrEvidenceRegression` and leaves the preceding generation in place.
Use an isolated producer to investigate intentional changes. A different
source digest represents a new document version. Comparing separate
producers and authorizing a search alias change remain caller decisions.

Grepstein keeps explicit whole-page verification in its private review
journal, separate from fragment decisions. Bind each decision to the
immutable source, original page, physical producer, published generation,
manifest, literal transcript and fragment head. Only the current,
unrevoked decision can clear a reviewable literal flag at qualification.
The serving-alias comparison still checks identifiers, ordering, repeated
words and table values. Verification cannot add text or mask a regression.

The optional `ANTFLY_TEST_GROUNDED_REVIEW` fixture is a JSON array of
`primary` and `alternate` model references, a native `unit` and an
`expected` decision (`plain`, `retry_crop` or `retain`). Replay exercises route
selection and receipt validation without contacting inference. Keep source
material outside version control.

### Restoring legacy PDF page digests

Use `selection: "page_digests"` on the artifact reprocess endpoint for a
completed PDF whose manifest already records the original PDF digest.
Reopen the source and verify its bytes, document, producer, source locator,
fingerprint, ordered page identities, stored payload fingerprints and page
geometry. Stream verified pages through the normal publication path with
the original text and the verified digest. The repair has no reader
fallback. A failed page, incompatible review, missing required evidence
or inconsistent binding stops repair. Already-bound pages can be
republished, so target only records that require repair.

A checksummed `ARD1` intent requires a matching stamped selective receipt
even after restart or retry. Legacy `ARP1` intents keep their existing
meaning. Ordered deployments require the content-aware protocol floor
before accepting repair. Wait for publication of the new generation,
then verify page text and citations against the saved baseline.

### Frozen literal evidence during a PDF migration

For frozen readings without authority to supply text, set
`ocr.compare_with` to one through four distinct physical producer names
on a content-aware grounded Antfly reader. For example, a candidate
can compare its fresh page against both previous generations.

```json
{
  "content_aware": true,
  "prompt": "grounding",
  "compare_with": ["document_units_v1", "document_units_v2"]
}
```

This fragment supplements the reader configuration. Comparison
order never determines precedence. The collector binds each manifest for
the current document, loads comparison pages one at a time, and records
only the producer, generation, available unit fingerprint and outcome in
`ocr_output_quality.literal_comparisons`. It does not import sibling text.
A match requires the same words, case, signs and nonempty lines, allowing
ordinary spacing in prose. Tables and structured text must match exactly.
A difference or unavailable
evidence keeps otherwise successful readings under review. Existing
failures, recovery reasons and human decisions keep their own status.
A match cannot establish correctness. Two readers can make the same mistake.

Only use the separate `preserve_from` option if the named producer is
authorized to supply fallback text to the candidate. When both options
are set, the original model output is checked against the fallback and
the selected text against the comparison producers. Repeating a name
across roles is an error. Protocol 28 gates the comparison recipe. The
operator must freeze all source and comparison producers across the
migration and revalidate them at cutover. These checks do not create
a corpus-wide snapshot.

An isolated grounded producer can set `ocr.preserve_from` to the physical
name of a frozen plain OCR producer. This is a migration input. Pin a
reader, enable `content_aware` and request `grounding`. The name is part
of the recipe identity. The catalog protocol fences older replicas.
Default recipes and existing producer fingerprints stay unchanged.

Freeze the baseline and source window for the migration. A fresh extraction
requires the same parent, physical producer, source URL, PDF digest, published
generation, ordered descriptors and navigation summary. The collector reads
one prior page at a time for generated OCR, checks the authenticated envelope,
page ID, digest and geometry, then rechecks the manifest after the window.
A missing baseline or a stale binding stops publication. If a page lacks a
digest, use only fresh extraction. A manifest without a digest permits fresh
extraction alone when the source URL pins an immutable GCS generation and
its PDF filename matches the SHA-256 of the bytes just read. In this case
check the manifest, parent, URL, producer and page count without consulting
any prior page bodies. Qualification still compares the two transcripts.
Incomplete-only backfills apply the same checks to newly generated pages.
A `needs_review` continuation reuses the saved primary and the same
reference checks for completed crop attempts. Retain the older reading
only if it covers every existing literal term. Otherwise keep the
published reading and the alternate evidence for review. Count untouched
pages in ordinal order without loading their reference bodies.
After bounded automatic recovery, an interrupted invocation or preflight
leaves the primary available for another explicit pass. A warning with prior calls but no receipt cannot
prove completion. Digest repairs never consult the reference.

Use this snapshot for sealed migrations. Changes to the baseline do not
trigger a background refresh.

On evidence loss, only a completed plain OCR transcript with usable quality
can be retained. Never combine table cells across readers. Generated figures,
conflicting identifiers, visual producers and human fragments are ineligible.
Keep reading order, text regions and reader attribution from the selected
transcript. Recompute byte offsets, fingerprints and chunks after selection.
Preserve the candidate's separate grounded descriptions, geometry and
recovery receipt. The `ocr_retained` method records the baseline name,
generation, fingerprint and displaced reading under
`ocr_output_quality.retained_literal`. No review decision is synthesized.

A failed primary normally remains failed. For a terminal `DocumentUnresolved`
with native PDF fallback, one independent, attributable whole-page recovery
may corroborate an accepted frozen transcript byte for byte. Reject crops,
detail renders, ambiguous geometry, unresolved detections, markup projections
and retryable failures. Keep the original failure and fallback in the
receipt. The retained result is partial and requires review. Comparison
producers cannot supply text.

For completed plain OCR, exclude lines containing only legacy attachment
placeholders such as `![image](image_1.png)` separated by spaces or tabs.
A contact sheet can also have alternating rows of placeholders and
numbered filenames. On a fresh migration between accepted readings, allow
removing a placeholder that fills an entire cell only if the grid is
complete, at least four labels are present, the grounded output contains
a nonempty ordered strict subset of them and the page number and stamp
agree. Keep empty cells, reading order and all other bytes. Never rewrite
native text, candidate markup or mixed cells. Decline retention if offsets
would be invalid or any other image markup remains. A projected reading
always requires review. When fewer labels survive but the old grid is
unsafe to retain, record the bound disagreement and keep the candidate.

The heading is literal evidence too. Require the same ordered heading
tokens, including case, spelling and punctuation. Ignore only separating
whitespace. Never replace a heading to recover more filenames.

On fresh, complete grounded reads, look for contact sheets with four or
more visual regions, a terminal stamp and only some numbered filenames,
or a sparse hidden fragment beside that stamp. Record the gap on the
current read. Do not reinterpret old receipts or expand the retry queue
during index attachment. An eligible alternate may supply a private
whole-page suggestion under the existing recovery budget. Require its
stamp to match. Keep the original literal partial until verification.
An equipment code, a numbered filename or route details in a description
may also point to a region to inspect. One visual box can contain an
entire sheet. In automatic mode with a grounded Antfly reader and no
detector, request plain transcription of a crop only when the primary
text already contains at least two numbered photo labels. Preserve
grounding for other crops, where it separates descriptions from visible
text. Keep the existing detail limit. Never copy a description into literal text.

On alternate page and crop reads, keep numbered filename tables available
for private comparison when the model inserts synthetic attachment lines
in cells. Remove only isolated placeholders inside cells and keep all
other bytes, including line breaks and cell boundaries. Reject remaining
image markup. This review projection neither authorizes publication nor
clears a failure. A short hidden label with a line of stray marks can
qualify a malformed grounding for the same stamp-checked alternate.

A proxy deadline (including HTTP 524) is a request timeout. It consumes
the bounded request retry budget. Only a structured origin response can
distinguish model loading from execution. A warmup timeout alone cannot
identify an image defect or prove the reader ran.

During initial migration, if the selected prior text cannot account for
the full new reading, mark the page partial with `literal_disagreement`.
Retain outstanding detector omissions.

Apply the same guard when a quality retry saves a private suggestion.
The primary may contain only a matching footer. Before clearing review,
bind the single whole-page suggestion to its render and reader receipt,
then compare its entire literal reading with the retained text. Preserve
line order, signs, repeated values and cell boundaries. Allow differences
in ordinary spacing and a single isolated pair of opposing arrows between
matching lines on an unstructured sign. A crop, ambiguous receipt, or
changed reading keeps OCR partial and requires review. Keep the suggestion
private and the retained text searchable. Retrying OCR cannot resolve
that disagreement.

The private reviewer can inspect the two readings against the source.
A migration must still check all pages, including accepted ones, against
the serving version immediately before promotion. Replay the optional
`ANTFLY_TEST_LITERAL_MIGRATION` fixture with paired units, original digest
and expected selection to test private regressions offline.

### Recovery geometry and corrected transcripts

The primary render defines the pixel coordinates for grounded evidence.
An optional `ocr.recovery_render` sets a separate bounded PDF render policy
for grounded alternate review. It requires content-aware extraction and
a configured alternate, and participates in the producer fingerprint. Keep the
ordinary render when the field is absent. Admit one page at a time using
the alternate policy, with an upper bound of 40 million pixels and 8,192
pixels per side. Preserve the PDF rotation and reject incompatible aspect
ratios. Round detector boxes outwards on the second raster, then store the
review box in the primary frame. The detail records the reader input size,
effective DPI, counterclockwise rotation and optional Code 128 evidence.

A single high-resolution review crop can include a previously transcribed
stamp when a large visual block overlaps the page margin. Separate the stamp
only if an empty seam isolates a narrow band of ink that maps to the sole
retained identifier span in page coordinates. Preserve the primary reading
and original omission. Record the actual crop in the primary frame.
Leave multi-region retry slots unchanged. Never accept a conflicting stamp
from the new reading.

A footer alone can trigger a search for localized strokes above the footer.
For a framed heading, measure strokes in a shallow probe and include at least
one detail tile (48 pixels) of vertical context for transcription. Shift the
crop within the admitted raster above the footer. Record that exact geometry.

Every crop passes through the same size check after rotation. For short or
narrow bands, center the unchanged pixels on an opaque white canvas with
at least 48 pixels on each axis and an aspect ratio at most 128 to one.
Keep the admitted page and retry coordinates unchanged. This prevents a
thin band from pulling in a neighboring cell or a separated stamp.
Charge the actual input pixels to the reader budget. Ordinary encoded
views continue to borrow their rows directly from the admitted raster.

When grounding truncates and only a native stamp remains, request one
plain full-page reading in the existing alternate slot. A failed grounding
with an unverified hidden header and a stamp can use this path only when
all native spans map to opposite margins and no table is present.
A visible row between large redactions can lie outside either margin.
A suggestion must contain the matching stamp and additional literal text.
It stays private and the original failed status remains until review.

When a model rejects image dimensions or aspect ratio, report a terminal
HTTP 400 with the specific error code. An optional recovery rejection keeps
the primary reading for review and consumes no further attempts. Recognize
the exact legacy HTTP 500 geometry envelope during a rolling upgrade.
Capacity and model warmup errors retain their separate retry policies.

Uncertain geometry keeps the full alternate view. Barcode orientation
requires two distinct scanlines with matching checksums, payload and
direction. Agreement with a reader requires a complete identifier token.
Validate that boundary again when reading a saved suggestion. An
unconfirmed barcode requires review even if the reader and the frozen
transcript agree with each other.
Never splice an alternate suggestion or barcode into literal text.
An interrupted alternate keeps its primary and continuation slot. When
a terminal crop error would discard eligible frozen text, retain that
reading and the failed recovery receipt and require review. Rejected and
partial alternates also require review. A crop with a conflicting stamp
can be rejected before the conflict reaches the primary text, so matching
the primary against the frozen transcript alone cannot clear the flag.
Compare both the series and the complete sequence of digits. A different
prefix on the same numeric sequence can be an OCR error, even when the
first two letters are transposed. Reject the suggestion if it conflicts,
including when it contains a correct stamp elsewhere. A crop may omit
the stamp or contain an unrelated label.

Localized label reads use at most 1,024 output tokens, including a crop
selected after routing a full-page retry. Keep the original prompt mode.
Full-page retries retain the configured budget for dense text and tables.
When a localized label yields only a figure description, empty text or
the existing footer and the budget permits two reads, release its raster
and try the original full page once. A transient failure on the second
read resumes at the second slot. A conflicting identifier or provider
failure on the first read never triggers this fallback. The full-page
suggestion remains private and requires review.

### Whole-page transcript repair

Read the current PDF manifest, unit and source row version. For a pinned
content-aware reader using `recovery_render`, `compare_with` or `preserve_from`,
submit a seed-only transform with the observed row
version in the batch predicate or the transaction read set. Use the same
transaction to append the authenticated decision to a private journal.
The public unit carries only an opaque event digest. For example, the
operation for a repair of the second page is

```json
{
  "op": "$set",
  "path": "_artifacts.pages_v3",
  "value": {
    "value": {
      "repair": {"generation": 17, "source_fingerprint": "<manifest fingerprint>"},
      "units": [{
        "page_number": 2,
        "transcript": {
          "pdf_sha256": "<digest of the pinned PDF>",
          "text_sha256": "<digest of the exact prior UTF-8 transcript>",
          "event": "<digest of the authenticated journal event>",
          "text": "<complete literal page>"
        }
      }]
    }
  }
}
```

Submit one page per transaction with `sync_level: write`. Each receipt
identifies the accepted page edits. The source row and its version stay
unchanged. Wait for publication of the new
generation and check the event, page digest, literal text and downstream
index before verification. A pending refresh blocks cutover.

On replicated shards the first repair requests artifact effect protocol
30. Publication waits for all applying peers and the configured standbys
to support that reader. This upgrade preserves the catalog epoch and
existing pages. Each replica checks any pending legacy edit against its
local receipt and the shared page digest before adopting the same ordered
position. No page data needs to be resubmitted. Model rotation alone
continues to require protocol 29.

The page is one-based within the source window. Use lowercase SHA-256
hex digests and at most 65,536 UTF-8 bytes of text. A stale command cannot
overwrite a later generation. A future command or mismatch fails closed.
The owner reopens the exact source, verifies the previous page inventory,
digest, order and geometry, and republishes through the regular ordered unit
and chunk path without inference. Conflicting native page reviews, structured
table payloads and changed standalone stamps prevent replacement.

Ordinary corrections require a complete published window and a changed
transcript. To resolve a terminal `failed_ocr` page with retained PDF text,
include `disposition` in that page's `transcript` object and bind the choice
in the journal event. Use `corrected` for a changed literal transcript.
After inspecting the entire original, use `complete` when the retained
text covers every visible word on a fully legible page. Use `obscured`
or `redacted` only when the source shows why the remainder cannot be
read. All three choices require the exact retained text, including
whitespace, and a subsequent verification of the new generation.
The disposition describes a reviewer's decision about one failed page.
It cannot be inferred from a caption, a solid panel or detector output.

The generation must be settled. Pending work, missing evidence or a stale
binding blocks repair. Sibling failures keep their page numbers and failure
state. Each repair republishes one page as `reviewed_transcript`, clears
superseded failure diagnostics and requires a separate verification of the
new generation. Reload between repairs. A repair event alone never verifies
a transcript or authorizes cutover.

A completed embedded text extraction can still contain errors in a scan's
invisible text layer. The `unverified_text_layer` review reason identifies
page-policy extractions with partial semantic coverage, non-text visuals,
at least one invisible run, at least half of all runs invisible and more
fallback than directly mapped glyphs. One visible stamp can account for
half the runs or add a few direct mappings without validating the scan.

### Automatic corroboration

On fresh extraction, content-aware auto OCR with a pinned Antfly reader and
the grounding prompt schedules one primary full-page read for an otherwise
usable suspect layer. The reader sees the raster without the native
transcript. The native extraction must be complete, with resolved glyphs,
all runs emitted, positioned and ordered, no unrendered annotations and
no native table payload. Short and damaged pages keep their ordinary
fallback and recovery paths. A native-only producer makes no new calls.

Keep the PDF transcript, spans and attribution even on disagreement.
Compare the independent literal blocks before stamp repair, numeric
merging, recovery or comparison with a frozen witness. Captions cannot
support a literal match. Require complete, warning-free output from
the pinned reader, acceptable text quality on both sides, and confidence
of 0.70 through 1.00 for every reported score on the result, document
or individual regions. The response and page model names must agree with
the request, including any reported revision. For a managed connection,
compare the reported model with the pin sent to the provider. The receipt
and replay selector retain the full connection-qualified ID.
An older image response can
omit status if its enclosing read completed. Nonempty findings, explicit
origins other than transcription on the reading or its regions, and
conflicting or composite attribution cannot corroborate the page. Plain lines must match in order, including digits,
case and punctuation. Allow blank lines, outer spaces, CRLF and straight
versus curly quotes. Require exact bytes for tabs, double spaces, pipes,
backticks or angle-bracket markup. Frozen comparisons keep their own
rules.

When a normal OCR fallback misses numbers in a suspect hidden layer,
keep the reader transcript and its coordinates. Omit the uncorroborated
rows and mark the page for review with `ocr_numeric_rows_unverified`.
Earlier `ocr_numeric_table_hybrid` pages using such layers need the same
check. Migration can retain an already searchable hybrid as disputed
only when its numeric merge is the sole reason OCR is partial and the
usual publication and source guards pass. Visible native numeric rows
retain the existing preservation policy.

Store a versioned `ocr_output_quality.embedded_text_proof` in the unit
fingerprint. Bind it to the PDF digest, page number, pinned reader and
SHA-256 digests of the native text, independent literal and grounding
frame. The receipt does not store another transcript. A match retains
`pdf_text`, `completed_embedded_preferred`, `ocr_attempted: true` and
`ocr_used: false`. It clears only the hidden-layer hold. Detector omissions,
redactions, conflicting witnesses and other quality checks remain in force.
This is machine evidence and cannot set human verification.

On replay, check the saved frame version, reader and rendered dimensions
against the receipt and unit. Reject unresolved detections, ambiguous
tables, recovery outputs and rejected visual results even when the frame
digest matches. The consumer also checks extraction completeness, run
counts, glyphs, positioning, ordering and unrendered annotations before
accepting this proof. A private review screen can use detector boxes to
direct attention above a footer. A clean margin or a matching identifier
alone cannot establish complete transcription.

An attempted read without matching proof leaves the retained text under
review with partial OCR. Disagreement alone cannot trigger crop recovery
or substitute a prior transcript. A native-only page keeps its OCR task
`not_applicable`. Inspection and incomplete-only resume of completed
pages do not initiate corroboration. Existing generations keep their
identity. Use explicit fresh processing to obtain new evidence.

Check the visible page before verifying a transcript. A complete native literal page uses the same repair
transaction and digest guards as a page with an OCR attempt. This includes
a native page marked `skipped_covered` when the router kept its text and
skipped the reader. Frozen transcripts can still disagree with that text.
A `skipped_blank` page cannot be edited through this path.

`reviewed_transcript` retires displaced text spans and reader attribution.
It retains the opaque event, original generation and prior text digest in
`ocr_output_quality.correction`. The original attempt count
is preserved. The OCR task remains `partial` after an attempted read and
`not_applicable` for a native-only page. Quality stays `needs_review`.
The application must authenticate the event and separately verify the result against the original and frozen witnesses
before promotion. Antfly cannot attest to a reviewer identity supplied by
a source document. Keep the journal, reviewer authorization, comparison
policy and serving alias in the application.

Grepstein separates machine quality from search migration. Its default
`complete` check requires resolution of literal review findings. For
`v3_preserved` with `--coverage available`, compare against serving v1.
Keep v2 in the evidence bound to review decisions. A warning or a difference
from v2 alone does not prevent a page that preserves v1 from remaining
searchable. New failures, unverifiable comparisons, missing identifiers,
lost evidence and invalid decisions still block an unattended cutover.
Validate existing corrections against their sources and journal events.
Keep the quality flags, provenance, review queue and human attribution
unchanged across either migration path.

A reviewer can verify or revoke a completed page in a partially failed
window when every failed page was already terminal in v1 and still has
identical, comparable native text with no review markers. Inspect the whole
window before issuing the binding, including failures after the selected
page. Keep edits restricted to failed pages until repair completes.
Verifying one page never clears another failure or relaxes migration checks.

### Retiring a reader without rewriting accepted OCR

Use [model replacement](../artifact-pipeline-migrations.md#replacing-a-model-in-place)
for a compatible change to the primary reader or the recovery role. Resolve
the effective model after parsing the original recipe. Preserve page source
identity, render settings, provider transport and credentials. A replacement
must satisfy the same reader and recovery constraints as initial admission.
A receipt for a crop from another model cannot prove recovery by the new one.

The previous-model selector checks the frozen outgoing role against each
stored page. A primary grounded read names its reader. Plain transcription
records a digest of the configured model when accepting its text. This
identifies the binding used for dispatch, without claiming a verified model
installation. For older output, use exact reader and revision evidence when
available. Recovery must have a nonzero call
count and the digest of the configured recovery model. That proves an
attempt, even when its text was rejected. Selecting a page runs the page
pipeline with the new binding. It does not force an unconditional crop.
Unattributed results, unrelated models and authenticated transcripts are
outside that selection.

Inspect the published page inventory before fetching a PDF. Read one unit at
a time and stop at the first eligible page. The worker checks the active
model binding, PDF digest, descriptor fingerprints and prior page identities
again before merging. A missing or malformed selection receipt must stop the
work. A retry keeps the original selection across provider backoff. A prior
review remains bound to its source and the existing correction journal.

An optional AI reviewer can propose text against a page digest and a specific
generation. Treat it as machine evidence. A proposed reading cannot sign a
human review, revoke a correction, clear a review flag or authorize sending
documents to a different provider. Changing that advisor only affects new
suggestions. Keep the review queue independent of transcription and of the
search alias.

## Truncated scans with sparse labels

For a LightOnOCR grounded read, periodically check a bounded suffix of
generated tokens for a short cycle. Stop only on a degenerate image list,
a solid run of mask characters, an uninterrupted run of identical clock
readings in a small, narrow text block, or a zero fill in a tiny image.
The last case requires one image at most 160 pixels on each axis,
a valid grounded text box, a single numeric line and at least 256
consecutive zero tokens. Unknown dimensions disable this check.
Keep decoding repeated table cells and ordinary numeric rows. A stop reports output truncation and preserves
the recovery path. It never turns a partial generation into a transcript.

A scanned page can have just two short hidden text lines and a visible
footer while containing substantial handwriting. After grounding reaches
the output limit, allow one plain full-page recovery within the existing
budget if the hidden layer is intact and sparse. Exclude tables, numeric
rows, markup and explicit redaction markers from this shortcut. The
alternate must include the exact footer and additional literal evidence.
Keep it as a private suggestion against the original page geometry. Preserve
the failure, the original text and the review requirement.

A truncated contact sheet may retain garbled filenames in an invisible layer
without usable bands or a detector frame. For a suspect layer up to 4 KiB
with at least four numbered photo labels and one distinct footer, use the
same one-call plain fallback. The alternative must include the exact stamp
and at least four numbered labels. A detector frame keeps its existing
localized recovery path. For malformed grounding on these sheets or on short
stamped pages, discard the invalid blocks entirely before asking the
alternate reader for a private suggestion. An invalid caption in a
description-only producer never triggers a literal read. Timeouts,
cancellation and capacity errors retain their existing retry policies.

When a sparse stamped page hits the grounding output limit and the policy
provides `ocr.recovery_render` and at least two recovery slots, split the
longer axis into overlapping halves. Reuse one bounded render and one
recovery deadline. Check orientation per crop, map each box back into
the primary raster and record its actual dimensions, DPI and rotation.
A truncated first crop still permits the second attempt. A crop that
reaches the bottom of a failed page can retain body text followed by
the exact stamp on its own line. Reject a bare, repeated or conflicting
stamp. Keep the original crop text as private evidence. Store the two
observations separately with a `regions` receipt. Overlap creates duplicate
text, so concatenation cannot establish a complete transcript.

If one band yields a review observation and the other abstains, a third
slot can target one isolated printed label. Scan the same render with
bounded component storage and cancellation checks. Abstain on ambiguous
panels. Respect the original deadline and remaining call budget. A failed
label read cannot erase the previous observation. Record successful crops
as separate private evidence, with their own geometry and rotation.

A terminal inference failure while verifying a stamped PDF text layer
can produce one independent plain read from a pinned alternate. Require
a complete, warning-free result with the expected identifier and valid
source geometry. This is evidence for review only. It cannot certify the
layer, clear the original failure or replace an authenticated correction.

Compare numbered contact labels in order, including duplicates, printed
rating marks and numeric labels in photo grids. Ignore generated image
links and keep appended PDF rows out of the primary label stream. Check
the positions of individually grounded labels in display order. Overlap
or a reversal raises `conflicting_label_boxes`. Keep the original grounding
for review and fall back to page-level citations on a fresh read.

### Detector, caption and review lifetimes

The [artifact model policy](../artifact-pipeline-migrations.md#model-roles-and-ownership)
also applies to the detector and the independent visual-description producer.
A detector match needs the recorded detector identity on the grounded page.
For a hosted caption, bind the provider, model and immutable revision to the
receipt and send only the model ID to the provider. Carry earlier descriptions
with their own attribution. A regenerated description may use different words. It must remain a valid description of
the same kind with bound regions. Reject a failed read, abstention or
literal OCR in place of a previously successful caption. An abstention
with no identity cannot justify selecting a previous model. Replacing a reviewer
does not schedule OCR or change a correction. Keep machine advice separate
from source-bound human decisions.

A nearly full-page black panel can have hidden PDF text boxes extending
slightly beyond the physical page. Allow a bounded overhang only in the margin
test used to suggest a private review. Keep the original evidence and
publication requirements intact. A corroborated footer does not establish
that a redacted interior is blank or that its transcript has been verified.

### Retry a cold recovery reader without repeating a terminal primary

For eligible durable PDF enrichment, checkpoint a terminal failed primary
before dispatching the recovery reader. Checkpoint terminal siblings even
when another page yields or the failed page has no recovery route. This
requires a validated batch and never publishes a subset of it. The private journal is scoped to the
logical request, replay sequence, source bytes, producer and execution
settings, catalog revision, target generation and preservation witnesses.
The checkpoint holds the native fallback and failure evidence. It cannot
publish text or schedule work on its own.

A retry verifies the native page identity, geometry and text. Recovery
reuses the same bounded crop response or deterministic page failure only under
the matching slot, request, rendered bytes and revision identity. Cached
responses still pass through decoding, evidence checks and the page budget.
An admission refusal leaves the slot open. A different crop or model remains
eligible. Existing backoff, retry limits and manual reprocess semantics
remain in effect. The applied watermark retires the private entries.

Read profiling reports primary checkpoint/reuse and crop dispatch/reuse.
Measure dispatches separately from source starts. A replay can reopen a PDF
without making a new model call. A crash before the result is checkpointed
can still require a call. Inline extraction has no durable retry owner.
