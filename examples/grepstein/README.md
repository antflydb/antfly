# Grepstein

Grepstein is the GCS-backed Antfly Cloud public-records showcase tracked in
[Colony #818](https://github.com/antflydb/colony/issues/818). The executable uses
Antfly's native `document_extraction` artifacts. It has no DocsAF dependency.

V1 indexes PDFs from DOJ datasets **1–7 and 12**. Indexing datasets **8–11 is
deferred** in the default v1 workflow. Explicit large-archive acquisition and
raw preservation are independent:
`stage-originals` accepts PDFs, images, audio, video, and ancillary files from any
explicitly supplied release directory or ZIP, including larger releases. The
court collection can be supplied as an existing
directory or ZIP; automatic court inventory acquisition is not implemented.
`datasets` prints the release registry, without asserting unverified document
counts. Downloading all small releases still requires several GB of local disk,
plus prepared PDF windows and any grep snapshots. Fetch defaults to a 10 GiB total
source budget (`--max-bytes`), with a 2 GiB ceiling for each original PDF. Published
parts must fit 64 MiB so they stay below Antfly’s normal remote-content ceiling.

See [Grepstein services](SURFACES.md) for public search, the GrepAF API,
private IAP review and publication operations.

## Ownership

1. The showcase tool inventories releases, downloads verified PDFs, splits PDF
   bytes into bounded windows, and publishes originals/parts to private GCS.
2. Antfly downloads the remote PDFs, extracts native text/OCR, and owns durable
   page and chunk artifacts. Binary PDF splitting performs no text extraction.
3. Full-text, embeddings, graph units, and canonical grep pages consume those
   same native artifacts. Adding an index does not reload source documents.
4. Colony stores credentials and runs existing GCS source jobs for canonical
   grep publication, freshness, access policy, and scoped LinearMerge. There is
   no new Cloud `/sources` API. Self-hosting uses the same source publisher and
   ordinary `antfly_sources` catalog table directly.
5. The hosted explorer uses a table-scoped read key on the server. Browsers get
   fixed read-only search operations and original PDF evidence, not credentials.

## Build and acquire

From this directory:

```sh
GOWORK=off GOEXPERIMENT=simd go build -o grepstein .
./grepstein datasets
./grepstein fetch --dataset all-small --inventory-only --output ./grepstein-data
./grepstein fetch --dataset all-small --output ./grepstein-data
./grepstein prepare-small --downloads ./grepstein-data --state ./grepstein-corpus
# Optional court PDFs: add --court /path/to/court-pdfs-or.zip to prepare-small.
```

Fetch discovers every paginated release page before downloading. HTTP failures,
age/access pages, repeated pagination, ambiguous filenames, and non-PDF responses
fail visibly. It does not bypass access gates. If access is unavailable, obtain
the public PDFs through an authorized browser and use `prepare --source` below.
Downloads have SHA-256 receipts; retries verify cached bytes. Completed release
snapshots have their own immutable directories, so an older release inventory
cannot silently contribute stale files to the next preparation.

Internet Archive can supply historical copies when official acquisition is
unavailable. Select the archived dataset explicitly:

```sh
./grepstein fetch-archive --dataset all-small --output ./.cache/archive
# Use each ZIP path printed by fetch-archive, repeating --source for the releases.
./grepstein prepare --state ./archive-pilot --source 'doj-06=/absolute/path/DataSet 6.zip'
```

The archive downloader selects original per-release ZIPs for releases 1–7 and
12 only. It enforces a total compressed-byte budget, checks advertised MD5/SHA-1
and ZIP structure, and records SHA-256 plus the acquisition URL, item, original
filename, retrieval time, and official release association beside each ZIP.
Changed archive metadata gets a separate snapshot directory. Preparation verifies
the ZIP against its receipt and carries that provenance into every source row.
Keep each ZIP with its `.json` receipt. Archive acquisition uses `prepare --source`;
`prepare-small` consumes completed official `fetch` snapshots.

Archived copies remain **private pending publication review**. Transport checksums
do not establish equivalence to current DOJ bytes or current official availability.
Official links may relocate between dataset directories: distinguish available,
relocated, unavailable, and unresolved states; an old URL's 404 alone is not a
withdrawal. Flag changed official bytes for review rather than silently replacing
or relabeling archived files. The downloader records official status as unresolved.
Do not use a merged all-files PDF as the authoritative acquisition source: it
loses individual source identities and original-page relationships.

For a small qualification fixture or manually obtained release:

```sh
./grepstein prepare --state ./pilot --source doj-12=/path/to/pdfs \
  --pages-per-record 25 --limit-files 10
```

Preparation checkpoints resume with `prepare --state STATE --resume`. Inspect
`skipped.ndjson`: publication refuses a state that skipped unreadable PDFs. Fix
or explicitly quarantine those files and prepare a new state. The default `pdf` profile publishes PDFs. The opt-in `transcription` profile
selects audio in a separate state/table and uses native Whisper transcript units
with timestamp-aware qualification; see Processing profiles below.

## Publish and load full text

Preserve original content separately from the selection sent to Antfly:

```sh
# No Google credentials or Antfly calls are needed for this inventory.
./grepstein stage-originals --inventory-only --state ./grepstein-originals \
  --source 'doj-02=/absolute/path/DataSet 2.zip'
# Supply the same reviewed sources and an approved storage byte budget to upload.
./grepstein stage-originals --state ./grepstein-originals \
  --bucket antfly-showcases-originals \
  --source 'doj-02=/absolute/path/DataSet 2.zip'
# Repeat --source for other approved release directories/ZIPs.
```

The raw stage retains file bytes unchanged, including native video/audio/images
and `.dat`/`.opt` release metadata. It performs no OCR, transcription, image
captioning, PDF splitting, inference, or Antfly writes. Its `originals.ndjson`
catalog records dataset, member path, container, MIME, SHA-256, MD5, CRC32C, and
uploaded object generation. Known archive receipts are verified and retained.
Explicit local copies without acquisition receipts have no asserted official
provenance. The catalog cannot be used as an Antfly load manifest.

Uploads use ADC and the create-only publisher identity, with resumable GCS
uploads and CRC32C validation before finalization. Each in-flight upload uses
a 256 KiB-aligned buffer sized to its object, capped at 8 MiB; tiny objects use
256 KiB rather than allocating the large-object buffer. Upload concurrency defaults to 8 (`--concurrency 1–16`), while
catalog order and hashes remain deterministic. Completions refill any available
worker slot; a slow early object does not stall later uploads. A temporary
disk-backed ordinal index restores source order at publication, with a fixed
16-byte slot per object and a metadata log; it retains no corpus-sized reorder
map in memory. Active spool files are bounded
by concurrency times the maximum object size; failed workers cancel siblings
and remove their owned spools before returning.
Create-only collisions during either streaming or finalization are resolved
by size/checksum verification of the winning object. Cleanup cancels only the
upload, preserving the verification context; permission and source I/O failures
remain errors. No collision recovery overwrites an object.
SHA-addressed objects are reused only after size/checksum verification; staged
PDF originals use the same keys as subsequent PDF publication. ZIP members are read/hashed one at a time and uploads run through the bounded
worker window; scratch state must be outside input directories. Defaults cap
total uncompressed inputs at 10 GiB, each original at 8 GiB, and a batch at two
million files. Raise byte limits only for a reviewed batch and adequate worker
scratch space. Split larger inventories into separate states.

The catalog is sealed and uploaded only after every original succeeds. A failed
run may leave verified raw objects; rerunning reuses them and rechecks inputs.
No partial run produces a new completed catalog. Original staging is independent
of the existing `prepare` → `publish` → `load` path: keep that path restricted to
the default small-release PDF state for v1, or a separately qualified processing
profile. Adding raw files to the bucket never adds
them to the managed instance or existing source jobs.

For releases 8–11, run bulk acquisition and staging on a separately approved
Google Cloud worker rather than routing hundreds of GB through a laptop. The
default acquisition selection remains the small releases. Explicit
`fetch-archive --dataset all-large` supports selected large archive snapshots;
it does not provision a worker or establish official completeness. Candidate
archive metadata must be reviewed before transfer; some
dataset 9 mirrors explicitly declare themselves incomplete. Record that as the
**mirror's reported status**, separately from our **unverified dataset coverage**.
It does not establish that every available copy of dataset 9 is incomplete.
Retain revision/source checksums rather than treating a mirror as current official
coverage. Raw storage charges and transfer/worker costs are separate from the
Antfly instance's capacity and later enrichment costs.

Preserve available dataset 9 snapshots now and reconcile additional sources later.
Use separate staging states/catalogs for each mirror revision so the same logical
filename with different bytes remains a visible conflict. Compare actual files
against versioned expected inventories (including `.dat`/`.opt` where applicable),
recording what those inventories cover: a PDF inventory alone cannot establish
native audio/video completeness. Track present, missing, and conflicting files;
leave missing counts unknown until the expected inventory has been verified.
Merge identical content by checksum and retain every source association. Review
different bytes for the same logical identifier rather than choosing the largest
file or overwriting an earlier copy. Additional archived sources do not change
the small-release PDF selection used for Antfly v1 or authorize public release.

Provision the resources in Colony's `infra/showcases` first. The uploader uses
ADC for the create-only publisher identity. Antfly's source-reader identity is
separate; it needs read access to the originals bucket.

```sh
./grepstein publish --state ./grepstein-corpus --bucket antfly-showcases-originals
# Set ANTFLY_API_KEY securely to a write key for this instance/table.
./grepstein load --state ./grepstein-corpus --url "$ANTFLY_URL" \
  --create-table --num-shards 4 --source-connection "$GCS_SOURCE_CONNECTION" \
  --reader-config lightonocr-reader.example.json \
  --inference-url "$ANTFLY_INFERENCE_URL" \
  --inference-secret antfly.antfly_inference.api_key
./grepstein wait --url "$ANTFLY_URL"
./grepstein qualify --state ./grepstein-corpus --url "$ANTFLY_URL" \
  --output ./grepstein-corpus/extraction-qualification.json
./grepstein stats --state ./grepstein-corpus --url "$ANTFLY_URL"
```

`wait` checks index serving milestones. `qualify` separately checks every PDF in
the sealed publication against its native generation-pinned GCS artifact, exact
page count and explicit OCR counters from the raw extraction manifest. With API
authentication enabled, `qualify` needs a table-admin key to read that raw evidence.
Failed or unfinished extraction, missing counters, stale source bindings or any
OCR failure block qualification, even when full-text search is ready. Run it
before semantic/graph enrichment; a successful receipt measures extraction
coverage, not OCR transcription accuracy, source authorization or public readiness.

### Start a fresh PDF table with grounded recovery

To process a sealed PDF publication directly with the 0.8B reader
and selective 4B recovery, use a fresh state directory and table. The
first generation owns `document_units_v1`, `document_chunks_v1` and
`document_text`. It has no dependency on historical readings or decisions.
The fresh-load example follows the models served by your provider.
For exact replay use `migration-reader.example.json` and specify an
explicit revision for each additional model. Supply the server's source connection and inference settings
for your deployment.

```bash
load_pdf() {
  ./grepstein load --state "$STATE" --url "$ANTFLY_URL" --table "$PDF_TABLE" \
    --source-connection "$GCS_SOURCE_CONNECTION" \
    --inference-url "$ANTFLY_INFERENCE_URL" \
    --inference-secret antfly.antfly_inference.api_key \
    --reader-config reader.example.json --grounding \
    --recovery-model lightonai/LightOnOCR-3-4B:safetensors \
    "$@"
}
load_pdf --create-table --create-only
load_pdf
./grepstein wait --url "$ANTFLY_URL" --table "$PDF_TABLE"
./grepstein qualify --state "$STATE" --url "$ANTFLY_URL" --table "$PDF_TABLE" \
  --concurrency 2 --output "$STATE/extraction-qualification.json"
```

Run `load_pdf` again after an interruption. Keep the same model selectors,
connections and routing flags on resume and when loading a new publication
with `--append-only`. The client checks the recipe before inserting records.
Keep the original publication and checkpoint together.

Grounding enables content-aware routing and separates literal text from
generated descriptions. For this recipe the primary render is bounded at
150 dpi, 1,600 pixels on the long edge and 2 MP. Recovery uses 240 dpi,
2,880 pixels and 6 MP. Execution allows one image per batch, 8,192 output
tokens per item and up to four recovery regions. The optional
`--detector-model` takes a detector model name or pin. For content-aware routing
without grounding, replace `--grounding` with `--content-aware`. All of
these routing options require Antfly readers and the PDF profile.

To benchmark a single grounded reader, keep `--grounding`, set the model
in the reader configuration to `lightonai/LightOnOCR-3-4B:safetensors`
and omit `--recovery-model`. Both `load` and the literal migration stage
accept this recipe with or without a detector. The primary render and token
limits stay the same. No alternate reader or recovery crops are scheduled.

Measure the first pass before reviewing any pages. Save the source hashes,
window boundaries, model revisions, execution settings and qualification
receipt alongside the search and citation results. Use a separate
comparison against frozen readings for historical quality checks.

### Single-reader PDF settings

The PDF OCR profile uses LightOnOCR-3-4B on shared Antfly
inference. For a throughput pilot, pass
`--reader-config lightonocr-0.8b-reader.example.json` to select the
0.8B checkpoint at the same 8192-token ceiling. Changing the reader checkpoint
changes the extraction recipe. Use a separate pilot table or corpus before
promoting it to a production profile. Qualify both sizes on the deployed pool
and compare extraction quality across representative PDFs before backfill.
On continuous Metal or CUDA workers, check a representative rendered page with
the [reader admission preflight](../../docs/reference/inference-runtime.md#qualify-a-lightonocr-gpu-reader-before-indexing)
before starting the pilot. Use the pilot's model revision, render size and
output allowance. The reported scratch floor is for one page; measure throughput
and transcription quality separately.
The single-reader example sends an image to `/read` with no prompt.
The profile permits up to 8192 output tokens per page, matching the native
reader's dense-page ceiling. Redacted DOJ call-detail tables can exceed 2048
because their HTML table structure and repeated redaction cells are part of the
transcription. A full call-detail page that truncated at 2048 completed on
rc.14 with 6994 output tokens at the 8192 ceiling, including its closing table
and page footer. This single-page result establishes capacity for that sample;
verify the remaining corpus and deployed pool separately. The serving policy
must also permit
`resources.inference.request_limits.max_output_tokens_per_item: 8192`.
A larger ceiling increases per-request work and KV admission; it does not change
memory, concurrency, or batch limits. Size the work budget for the intended
parallelism as well: an image-only 8192-token LightOn request uses 36 work units,
so four independent requests need 144 units with the current admission policy.
Completed short pages still stop at EOS.
The 8192-token value is the first-call budget, not a retry-only allowance. Keep
it explicit in the reader file: new tables move this value into the artifact's
`execution.max_output_tokens_per_item` policy, separate from the semantic producer
recipe and the deployment's maximum. For existing tables, update that execution
field through artifact PUT. Preserve the existing non-producer fields and omit
`producer`, `producer_json` and `transcriber` to retain the stored recipe.
The reported `ocr_policy.reader_max_tokens` describes the original reader.
Check the execution override separately. Verify that the deployed reader admits
the requested limit before retrying.

Start with one known incomplete document. For a bounded reprocess job, set
`selection: incomplete` and restrict the key range. The job limit bounds rows
scanned per shard per pass. A successful job means the work was accepted.
The selection applies to documents. For a PDF with failed OCR pages,
an incomplete-only retry now requires a matching source and extraction recipe
and verified saved pages. New PDF manifests bind retries to a SHA-256
digest of the downloaded bytes. Older manifests may rely on declared
source versions, so verify those versions are immutable. If the required
evidence is missing, inspect
`OcrResumeRequiresFullReprocess` before explicitly requesting a full rerun.
Even a failed page can carry searchable text. Incomplete-only literal OCR
keeps other pages and rejects a retry that would remove that evidence with
`OcrEvidenceRegression`. Compare intentional changes in a separate producer. A full
rerun can replace every page. Older deployments can also rerun successful
pages during incomplete-only retries.

Before submitting, save the generation and failed page numbers. If the budget
covers only those pages, hold documents that mix successful and failed OCR.
After publication compare the actual page numbers as well as the counts. A
lower failure count can hide a newly failed page. The manifest counts describe
the resulting document and cannot establish how many inference calls ran.
Use the [same-fixture policy benchmark](../../docs/guides/inference-policy-benchmark.md)
to measure 4096-then-retry versus 8192-first and compare isolated CPU architectures.

#### Read pages with different decoding times

Use the unified Antfly API with durable document storage and a configured
local reader for long-running page reads. The shared synchronous Cloud
`/read` endpoint does not expose these jobs.

```sh
python3 read_ocr_jobs.py --jobs-url "$ANTFLY_API_URL/ai/v1/read/jobs" \
   --model "$PINNED_READER" --output ./page-results page-*.png
```

Set `ANTFLY_INFERENCE_TOKEN` for authentication. This writes private review
files in input order by filename and never modifies the table. Each job owns
one PNG of at most 8 MiB. Two jobs can run concurrently. A short page frees
a slot immediately. Use `--workers 1` for a smaller pool. Jobs have a
600-second deadline by default and a separate output budget of 8192 tokens
per page. The helper requests cancellation on interruption or timeout after
receiving a job ID. Check server status after a lost submission response
before retrying to avoid duplicate charges. Inspect any findings and the
source image before accepting output. Repeating suffixes on truncated pages
can indicate either a decoding loop or a genuinely repetitive form.

For a rotated scan or a dense region, inspect the original PNG and create
a local plan like the following. Use its exact SHA-256 and one to eight
boxes. Each box gives left, top, exclusive right, exclusive bottom in
original pixels, then clockwise degrees (0, 90, 180 or 270).

```json
{"sha256":"<digest>","regions":[[0,0,800,600,90]]}
```

With Pillow installed, add `--regions plan.json` and pass only that PNG
(up to 16 MP). Each box creates one billable job. The helper skips the
full-page read, saves each crop result with its coordinates and returns
a review-required exit code even when all crops finish. Check reading order,
omissions and punctuation before accepting any text.

#### Verify a retry

Save the single-document `document_units_v1?detail=raw` responses privately
before submitting a retry and after publication. Compare them locally with
`grepstein compare-ocr before.json after.json`. This command makes no requests.
An old `unverified` refresh or missing incomplete count is flagged in the
baseline. Only the recorded failure list can be compared in that case. The
new result still needs complete coverage evidence and a same-producer retry
needs a fresh publication receipt. A legacy baseline without a PDF digest
can be compared across producers only when both reference the exact same
generation-pinned GCS object and the new PDF digest matches its SHA-256 name.
It reports pages no longer marked failed, still failed and newly failed. It
shows both attempt counts and exits nonzero for changed attempt counts,
incomplete coverage, a changed extraction fingerprint or
insufficient evidence. A fingerprint change prevents page reuse even with the
same source URL. A page disappearing from the failure list does not prove its
text is accurate. Inspect changed pages before expanding a retry.

For incomplete-only PDF repairs, compare page numbers as well as totals.
A fresh native parse can prove that a ruled grid has empty cells and preserve
the surrounding text without a reader call. Check the page's native table
and text against the source before accepting a lower attempt count. A change
in text quality classification alone cannot clear a previous OCR failure.

Inspect the document artifact with `?detail=raw`. Older failure messages
without `region_recovery` leave the crop outcome unknown. Only an explicit
`region_calls=0` confirms that recovery made no calls. While a retry is pending,
the previous generation may still report `merge_status: converged`. When
`reprocess` is present, Grepstein qualification requires `status: published`
and a generation at least as high as `requested_generation`. It then checks
the new manifest for incomplete units and OCR failures. For a split PDF,
the failure page number is relative to the current document window.

| Failure | First check |
| --- | --- |
| `DocumentUnresolved` | Review the page and the reader result. Count it as a failure even if a previous truncation warning disappeared. |
| `ReadOutputTruncated` | Compare the execution budget with the reader ceiling. At the ceiling, inspect layout and repetition before another attempt. |
| `RenderWorkerMemoryLimitExceeded` | Measure a single page with reduced concurrency. Distinguish scratch pressure from retained output. |
| `RenderedPageOutputTooLarge` | Check the encoded attachment cap. Test `model_input` and compare text quality before changing render bounds. |
| `PdfRenderTimeout` | Isolate the slow PDF and measure rendering separately from inference. |

#### Verify page publication and recovery

A converged manifest can survive a failed publication. For PDFs, `qualify`
also walks the selected producer's unit children in batches of 100, requesting
the source URL, page number and extraction status. It checks consecutive window-relative
pages, then checks the generation and source version again. Blank pages count.
A `document_artifact_publication_failed` conflict blocks qualification. Inspect
the producer's repair issues and compare the requested generation with the
published generation before retrying. For `InvalidReadResultCount`, check that
the reader returns one result per input image before resubmitting the record.

When OCR returns at least four Markdown images with numbered filename labels
for fewer than half, the page enters review under `uncovered_text_regions`
with the additional reason `missing_contact_labels`. Generated image targets
do not count as labels. This heuristic can flag unlabeled galleries. Compare
the original before making a correction. Previously published pages retain
their stored classifications until refreshed.

With an Antfly reader, alternate OCR model and positive region budget, eligible
contact sheets get one full-page alternate read within that budget. Existing
native tables and grounded spans are protected. Acceptance requires preserving
the original tokens in order and a visible numbered label for each image. If
the alternate rewrites cells, keep the original for review.

Inspect the unit's `provenance.ocr_recovery` for the latest pass. It records
the route, call count, outcome and SHA-256 of the configured model reference.
Compare the digest to the exact configured string without a trailing newline.
It does not attest which weights served a request. An absent record gives no
evidence of an alternate invocation. New units with this metadata use the
`duf11` fingerprint. Upgrade readers before writing them.

In the private reviewer, expand a page to see proposed crop transcriptions.
Compare each suggestion with the source at the listed coordinates before entering a correction.
The reviewer checks the recovery receipt, configured reader digest and raster
bounds. Suggestions stay out of the correction field and public search.

#### Rolling out OCR recovery diagnostics

Upgrade all replicas before relying on per-page recovery diagnostics. Ordered
publication gates the new unit fingerprint (duf11) on catalog protocol 23.
During a rolling upgrade the existing transcript and warnings remain available.
Older pages retain their recorded diagnostics and retry counts. Reprocessing
creates fresh diagnostics. No corpus rewrite is required for the upgrade.

#### Qualify the OCR ladder

For a small comparison table, pass
`--reader-config lightonocr-ladder-reader.example.json`. The inference
coordinator serves `antfly/grepstein-ocr`. Install
`lightonocr-ladder.document_agent.example.json` as
`models/readers/antfly/grepstein-ocr/document_agent.json` next to a
`config.json` containing `{}`. In the coordinator's `readers` configuration,
register the Antfly reader aliases with their leaf endpoints and credentials.
The managed model selectors follow the deployed Antfly Inference models.
Use the serving revision from the response to reproduce a particular benchmark.

| Alias | Model selector | `max_tokens` on the managed route |
| --- | --- | --- |
| `document/ocr-fast` | `lightonai/LightOnOCR-3-0.8B:safetensors` | 8192 |
| `document/ocr-accurate` | `lightonai/LightOnOCR-3-4B:safetensors` | 8192 |

The two-reader policy accepts ordinary complete image transcripts from the
fast reader. It submits incomplete, low-confidence and table pages once more
to the accurate reader using the original image. A missing table or another
incomplete read stays unresolved. This is primary reader selection, with no
claim of independent verification. For known dense datasets select the 4B
reader directly. Compare cell positions and values with reviewed originals
before promotion. A consistently missing column can pass structural checks.

New public OCR producers default to `ocr.render.resolution = "model_input"`.
For a bounded render trial, start with
`{"resolution":"model_input","dpi":150,"max_dimension":1600,"max_pixels":2000000}`
under `ocr.render`. Compare small print and grid cells against the original
before rollout. A successful render alone says nothing about transcription quality.
Existing recipes with no resolution retain `requested_dpi`. Set that explicitly
for fixed-DPI workflows. A rendering change needs a new recipe and separate
qualification. To test locally, use `lightonocr-coordinator.example.json`
with the leaf endpoint at `http://127.0.0.1:18971/ai/v1`.

Save the single-image coordinator response from `/ai/v1/read` privately.
Check the image digest, reader identities, events and expected literals.
For a known flat HTML table, supply both dimensions including header rows.

```sh
python3 check_ocr_pilot.py page.png response.json \
  --require EFTA00006821 --rows 64 --columns 10
```

This example checks a specific call-detail page. Its footer and all 64 rows
can survive even when the reader drops redacted cells and shifts the values.
The dimension check expects one table with explicit cell tags and no merged
cells. Omit both dimensions for a text page. Compare the reported definition
and runtime with the intended deployment and inspect cell values separately.
A successful check alone does not qualify a backfill.

Screen saved image responses from older standalone or composed readers with
`python3 check_ocr_pilot.py --audit responses/*.json`. It prints one JSON line
per suspect page with the filename, zero-based position in the response array
and reason. Unreadable JSON or an invalid batch is flagged at file level.
Exit code 1 means review is needed. Match positions to the original
request before planning any repair. Complex tables, merged cells, omitted HTML
end tags and genuinely blank pages also require review. Consistently missing
columns can escape detection without known dimensions. The audit neither
contacts the server nor schedules repairs.

OCR also requires Markdown rows to match the header width. Preserve blank
cells explicitly and escape literal pipes. A short or surplus row is unresolved
even if generation stopped normally. The offline audit checks flat Markdown
tables as well as HTML.

For cell-level qualification, prepare a private JSON reference from the original
image. Include its SHA-256 and a rectangular grid including headers. Use an
empty string for a blank cell and JSON null for an unchecked cell.

```json
{"image_sha256":"<lowercase SHA-256>","cells":[["Name","Value"],["","42"]]}
```

```sh
python3 check_ocr_pilot.py page.png response.json --reference-grid reviewed.json
```

The command compares one flat HTML or Markdown table by cell position and
normalizes whitespace. It prints counts without cell content. It exits
successfully only for complete coverage, an exact match and a response bound
to the source digest. Raw leaf responses without a digest are diagnostic only.
Run the coordinator evidence checks separately to verify reader provenance.

For an offline comparison, save the fast and accurate reader
responses for the **same image or crop**. Run the following offline, repeating
`--compare` for each matched pair.

```sh
python3 check_ocr_pilot.py --compare fast.json accurate.json
```

The counts distinguish exact text after trimming, identical words with matching
or different cell layouts, changed words and cases needing manual review.
Incomplete pages, malformed tables and mismatched source hashes when both
are present count as needing review, even for identical text. The comparison
is diagnostic. Inspect originals and record the model revisions
and source hashes separately. Equal words can still hide shifted values. The
two-reader policy leaves conflicting complete tables unresolved. A missing,
truncated or malformed first pass can be replaced by a complete second pass.
Neither reader serves as an independent verifier.

Use `--reader-max-output-tokens 8192` with
`zig/tools/qualify_reader_generator_pools.py` to exercise its exact rejection
boundary. The synthetic probe does not establish corpus coverage.

Truncated OCR remains an extraction failure. Inspect every page's completion
status and retained-text warning; neither readable older text nor a converged
merge proves that OCR completed. Run the
[release qualification](../../docs/design/inference/grepstein-release-qualification.md)
before backfill or enrichment, and use durable table repair jobs for long-running
retries. Pages that still truncate at the allowed ceiling require inspection and
an explicitly qualified extraction strategy; never discard their warnings or
mark them repaired merely because a manifest exists.

For a complete result, the coordinator reports the accepted model and its
serving revision in `data[].reader_attribution` when the backend provides it.
Native indexing saves those values in the published unit's
`provenance.reader_model` and `provenance.reader_revision` when it selects that
whole-page OCR text. Mixed results use `base_reader_attribution` and regional
overrides. Published units can carry those ranges in
`provenance.reader_provenance_json`. The evidence field distinguishes an
installed revision reported by the serving backend from a configured pin.
Older backends may omit attribution.

Before attaching or promoting a candidate, Grepstein checks the literal
page text for generated figure markup and verifies the expected EFTA stamp
on each numbered DOJ page. The window start plus the unit offset identifies
the original page. An ID mismatch blocks qualification. Compare the source
page and its extraction before retrying or reviewing it. These checks
leave the original v1 rollback path available.

For a legacy photo candidate, preview an exact-key `needs_review` request
with `reasons: ["uncovered_text_regions"]` and `dry_run: true`. Check the
selected page count before submitting. On an eligible saved photo crop of at
most 8192 bytes, Antfly separates the crop text without another inference
call if the remaining stamp matches the native PDF. The receipt and review
status remain. Other selected pages can still trigger billed OCR. Inspect
the resulting generation and rerun qualification before promotion.

For a targeted retry of a sparse PDF, set `execution.max_ocr_recovery_regions`
on its extraction artifact to a number from 1 to 8. After a reader
reports `ReadOutputTruncated` or `DocumentUnresolved`, Antfly can make up to that many additional
one-image reads for the affected page. It groups visible marks into
top-to-bottom bands. On an opaque grayscale form with a repeated grid, it
locates text by accounting for long, thin rulings between cell intersections.
Crops keep the original pixels, including punctuation and rules that touch text.
The automatic retry uses the PDF's declared image interpolation. An explicit
sampling policy still takes precedence. Other layouts use the bounded band
planner. Antfly keeps each accepted band's bounding box in the original PDF coordinate system. It accepts the combined
result only when every band succeeds and the tokens, including case and
punctuation, agree with the embedded text in order. This deliberately leaves
pages with ambiguous layouts, rotated pages, image-only scans, and divergent
transcriptions available for manual review. Omission disables the fallback.
Updating the execution setting preserves completed artifacts. Use a targeted
reprocess to try it on previously failed work. Qualification on individual
pages does not establish the recovery rate for the corpus.

On a truncated sparse page, an explicitly configured higher-resolution
recovery render can supply two overlapping observations. If one contains
useful text and the other returns nothing or just the footer, a third slot
can isolate a single printed label. This costs at most one additional read
within the existing call and time limits. These observations stay separate
and never complete a page automatically. A grounded reader can stop before
the token limit if a caption or redaction enters a sustained loop. Such
a response still counts as truncated.

The LightOnOCR models return
Markdown, including table structure, through the same native reader API.
`ocr.render.sampling` defaults to `auto`: smooth continuous-tone PDF images
and retain one-bit scan coverage. Use `pdf` to preserve PDF interpolation rules,
or `smooth` to explicitly interpolate one-bit image color too (which can blur
thin strokes). Model resizing, DPI and resource caps remain independent. Native
unit and chunk provenance records the versioned rendering policy. A completed
decode is not proof of transcription accuracy; compare visible text before backfill.

Set `ANTFLY_INFERENCE_URL` to a server-reachable inference root or `/ai/v1` URL;
`--inference-url` binds the LightOnOCR profile and relation extractor to that endpoint.
The Cloud connection uses the existing `antfly.antfly_inference.api_key` server
keystore key. `--inference-secret` stores only a secret reference in the OCR,
embedding and relation configs; self-hosted users select their own key name.
Reader configuration rejects inline credential values. Repeat the endpoint and
secret flags for `enrich --stage semantic` and `enrich --stage graph`.
Without an endpoint override, Antfly's runtime inference configuration owns routing.
Hosted indexing automatically wakes a configured inference pool when model
capabilities are missing: the service advertises activation on its read-only
catalog, and the native client uses Antfly's existing authenticated
`POST /ai/v1/models/instances` API, then refreshes its capability lease. Lookups
share activation work and honor cancellation and deadlines. By default model
preparation has a five-minute cold-start budget; embedding inference keeps its
30-second budget after preparation. Explicit caller deadlines cap both phases.
Self-hosted services without the activation hint keep their existing discovery behavior.
For a purely digital-text pilot, omit `--reader-config`; scanned pages will still
need OCR. The Vertex reader example remains available as an alternative.

The relation stage defaults to pinned `fastino/gliner2.5-base-v1`, with entity and
relation schemas and bounded long-document windowing. Colony must deploy its
GLiNER2.5 and LightOnOCR GPU routes before the hosted pipeline is qualified. CUDA
kernels alone do not qualify the GLiNER2.5 serving policy: use a runtime with
measured CUDA production profiles, then verify the deployed L4 path. Preserve the existing GLiNER2 route for other callers.

For semantic backfill, use `--embedder-config antfly-embedder.example.json` to select
EmbeddingGemma 2 with 768 dimensions consistently across enrichment and the index.
This stage reuses extracted chunks. A model change requires re-embedding; never
mix the existing CLIP or Gemini vectors with EmbeddingGemma vectors. Pin query and
document vectors to the same runtime model identity (CUDA BF16 differs from CPU F32).

GCS publication uses SHA-256 object keys and `ifGenerationMatch=0`. Existing
objects are checked by size/MD5 before reuse. Originals and prepared parts have
stable identities and recorded GCS generations. The complete remote-locator
manifest is uploaded to GCS before `published.ndjson` is committed locally;
`publication.json` records its location, digest, and generation. Cloud readers reject
truncated/blocked model completions and preserve all final Vertex text parts. Interrupted
publication can be rerun. Keep the state and immutable source snapshots for
recovery. No local source server is required after publication.

Native artifact reads use `gs://BUCKET/objects/sha256/...?generation=GENERATION`
through an existing `connections` entry with protocol `gcs`, capability
`content.fetch`, an exact bucket allowlist and prefix `objects/sha256`.
Set `GCS_SOURCE_CONNECTION` to that runtime connection name. In Cloud, configure
the existing instance GCS provider connection with Google Workload Identity,
read-only access, the bucket and prefix; Colony seals this selector and publishes
the scoped runtime connection. Grant only the instance's Kubernetes Workload
Identity principal `roles/storage.objectViewer` on the originals bucket.
Self-hosting uses the same canonical connection with ADC or a keystore-backed
Google credential source. A bare `gs://` URL never enables ambient access.
No HMAC keys or organization-policy exceptions are required.

Keep the corpus private until the deployed runtime passes generation, scope
and real-PDF OCR checks for native artifact downloads.

`load` defaults to full text only and resumes durable batches against the exact
manifest, endpoint, table identity, and extraction configuration. Reuse the same
flags on resume, without `--create-table`. A replaced table cannot inherit an old
checkpoint. `wait` requires complete and queryable aggregate **and shard**
readiness; successful submission alone is not success. `grep` and `graph` also
check artifact generations and unit inventories before publishing derived data.

Resumable loading requires a stable `table_id` and a table schema with the
`simple` text analyzer. Verify both on the target instance. The server creates its system-owned default text index;
the client declares only its named artifact index. Native PDF extraction works,
but that is insufficient qualification of the complete load. Qualify the
actual load, readiness, and artifact contracts before importing the corpus. Do
not bypass table identity checks or infer complete coverage from accepted rows.

## Semantic and graph stages

```sh
./grepstein enrich --url "$ANTFLY_URL" --stage semantic \
  --embedder-config antfly-embedder.example.json
./grepstein wait --url "$ANTFLY_URL" --index embeddings
./grepstein enrich --url "$ANTFLY_URL" --stage graph
./grepstein graph --state ./grepstein-corpus --url "$ANTFLY_URL"
./grepstein wait --url "$ANTFLY_URL" --index full_text_index_v0
./grepstein wait --url "$ANTFLY_URL" --index autograph_relations
```

The alternative `--embedder-config vertex-embedder.example.json` profile selects
**`gemini-embedding-2`**, project
`antfly-showcases`, location `global`, and 3072 dimensions. The index, generated
embedding artifacts, and query embedder share the same dimensions/provider.
The stable Google model ID is not `gemini-embedding-002`. The native adapter uses
`embedContent`, one input per request, and paired query/document instructions;
the model does not accept the older `task_type` request field. Binary media
remains in raw storage; this stage embeds the selected PDFs' native text chunks.

Enable semantic enrichment after query and document embedding probes succeed
on the deployed runtime. Do not silently substitute the
older `gemini-embedding-001` model. OCR has its separate native reader profile;
both providers require the remote worker's scoped Vertex Workload Identity.
The OCR profile explicitly pins its modern model and `global` location. Stored
reader recipes that omit model/location retain their legacy defaults
(`gemini-2.5-flash` / `us-central1`); changing a process default must not
reinterpret an existing extraction recipe.

New Gemini and Vertex index configurations resolve to `gemini-embedding-2`,
`request_format: "embed_content"`, and `task_encoding: "prompt"` at creation.
Vertex defaults to the `global` endpoint. These resolved settings are stored in
the catalog and semantic producer identity; existing indexes keep their previous
protocol and task representation on reload. Artifact producer reconstruction
uses the pinned Vertex location rather than the worker's process location.
Changing model, protocol, or task
encoding requires a new vector space and re-embedding.

The transport is explicit rather than inferred from model names. For legacy
Vertex models, set `request_format: "predict"` and `task_encoding: "task_type"`;
legacy Gemini uses `batch_embed_contents` with `task_type`. `task_encoding: "none"`
sends unmodified text without a task field. Unsupported requests fail without
retrying through a different protocol. `batch_size` caps inputs per upstream
request; `embed_content` accepts only 1, preserving one embedding per record.
The current native Google adapters accept text only, even when the remote model
supports other modalities.

For a separately qualified local embedder, omit `--embedder-config` and use the
registered 768-dimensional EmbeddingGemma 2 model flags. Use a registered GLiNER extractor for
the graph stage. Default inference routing is inherited from the Antfly instance;
`--inference-url` is an explicit override. Graph materialization retains native
page provenance, detects superseded extraction revisions, and reconciles stale
unit rows. Relationship neighborhoods/path evidence are model outputs requiring
inspection, not verified factual claims.

The default OCR profile uses the native LightOnOCR reader through Antfly shared
inference. The alternative Vertex profile requires explicitly scoped Google
identity. Colony's managed external gateway currently advertises text generation and
rejects image requests whose spend cannot be bounded. Do not point an OCR reader
at that gateway and assume it works. Managed image billing/capability qualification,
BYO Vertex connection UI/CLI, and Document AI OCR are separate follow-ups.

## Native artifact grep

`grep` writes a binding to the existing corpus. It performs no extraction, TXT
export, derived-bucket upload, or source re-ingestion:

```sh
./grepstein grep --state ./grepstein-corpus --url "$ANTFLY_URL" --table "$PDF_TABLE"
grepaf --table-config ./grepstein-corpus/grep.json --json 'pattern'
grepaf --table-config ./grepstein-corpus/grep.json --artifact chunks 'pattern'
```

For a hosted table, supply the table's bearer credential through
`GREPAF_TABLE_TOKEN` before running these commands. The older
`ANTFLY_GREP_TABLE_TOKEN` variable belongs to the prerelease `antfly-grep` binary.
With a hosted table binding, `IndexAuthorizationFailed` can occur on the
index-readiness request before grep searches any text. Check the variable name
and the credential's access to the configured table.

### Substring indexing for pages and transcripts

On a database containing [Antfly #1942](https://github.com/antflydb/antfly/pull/1942)
or its [v0.3.x backport](https://github.com/antflydb/antfly/pull/1944), add
`--substring-index` to `grepstein load --create-table` to opt in for a new
table. The sources schema planner keeps the existing `simple` word analyzer
and adds a substring representation for `text`. The OCR and transcription
recipes, artifact IDs, and grep bindings stay the same.

For an existing populated table, use a database build containing
[Antfly #1950](https://github.com/antflydb/antfly/pull/1950) for automatic
rebuilds of named full-text indexes after the schema change. Earlier builds
can report `load_failure` even when the indexed and target revisions match.
Preview the proposed schema and affected indexes with the instance
credentials used by `load`.

```sh
./grepstein plan-search --url "$ANTFLY_URL" --table "$PDF_TABLE"
./grepstein plan-search --url "$ANTFLY_URL" --table "$TRANSCRIPT_TABLE"
```

An empty `changed_fields` means the table already declares the requested
mapping. Otherwise review the schema through your normal table migration
workflow. Submit the `schema` with the preview’s `if_match` value as the
`If-Match` header so a concurrent schema change returns 409. The listed indexes are a conservative rebuild inventory. Both
`document_units_text` and `document_text` select `text`, so overlapping chunks
can add postings for words already indexed in pages or segments. Allow disk
space for the old and new generations during migration. Existing published
units supply the text for rebuilding. Check index readiness separately before
requiring indexed queries. The substring mapping accelerates eligible database
predicates. For a single case-sensitive fixed string, grep can ask the server to skip
members that cannot match at the retained snapshot. It checks the returned
text locally. Older servers and unsupported search modes use ordinary member
traversal. An incomplete OCR coverage report still applies to the result.

On a local sample of 64 published pages and three transcript segments, the
first rare-literal query verified one member with substring postings and all
67 with lexical indexing. The derived index occupied about five times as many
bytes. The sample supports opting in when exact search matters; it does not
estimate total production disk or whole-corpus grep latency.
[Measurements and reproduction](benchmarks/substring-search.md)

For an existence check, try `grepaf --table-config ./grepstein-corpus/grep.json -q -F EFTA02730569`.
With an unfiltered table binding, grep can use a word from the literal pattern
or a regex prefilter (3–128 ASCII letters or digits) to choose a PDF to visit first.
It checks the parent permissions and runs the local matcher on its published
pages. A stale hint, a lexical miss, or a substring inside a larger word can
still lead to a match elsewhere. Grep continues the normal scan when needed.
An explicit finite `--max-requests` reserves the budget for the normal scan
and coverage checks. The usual extraction-coverage exit status applies even
after a verified hit.

To find indexed OCR pages by word, send this body to
`POST /db/v1/tables/<table>/query`. The response includes the member ID, parent
PDF key, and page number. `limit` bounds this result page. Use grep when you
need ripgrep's exact substring, regex, line, or count semantics.

```json
{
  "full_text_index": "document_units_text",
  "full_text_search": { "match": "Trump", "field": "text" },
  "hierarchy": { "ancestors": { "source": { "fields": ["filename"] } } },
  "fields": ["provenance.page_number"],
  "limit": 25
}
```

| Search | Requirements for exhaustive artifact grep acceleration |
|---|---|
| List every occurrence of a literal, including substrings and punctuation | A lossless candidate query on the **artifact member text**, bound to the same snapshot as the published members. It must include unindexed or changed members for local verification, or report that a scan is required. Token hits and a top-K result cannot certify absence. |
| Case-insensitive, Unicode, and regular-expression search | A candidate predicate compatible with the matcher's case folding and encoding, or a provably required literal. Expressions without a selective predicate can still require reading every member. |
| Inverted searches, zero counts and full scan statistics | The authorized member inventory at that snapshot, including members with zero hits. Line-level inversion also needs the original text or an equivalent line index. |

Set `PDF_TABLE` to the table you published (the hosted PDF example uses
`grepstein_corpus_rc11`). In the JSON output, each `match` includes its parent
document and artifact unit. PDF bindings select page and character coordinates
from native provenance. Use a `grepaf` build that supports
`location_projection` with the generated PDF binding. Older builds can read the
binding after you remove that property, which requests full provenance.
For a split PDF, the original page is the window’s starting page plus
`source.location.page_number - 1`. The final `summary.stats` describes the search:

| `scan_complete` | `coverage_complete` | How to interpret the result |
|---|---|---|
| true | true | The scan finished and grep observed complete, stable source coverage. Exit 0 means a match and exit 1 means no match. |
| true | false | Grep finished searching the published text. Matches are usable. Missing OCR or changing coverage can leave content unsearched, so an empty result is inconclusive. Exit 2. |
| false | either | The scan stopped early. Keep the matches already emitted and inspect the error and stderr before retrying. Exit 2 for this command. |

For example, a truncated OCR page can retain its PDF text and still contribute
matches. Use `--require-complete` when an exhaustive result is required.
Use `--trace` to diagnose an interrupted scan. The `summary.stats.index_requests` count
includes retried queries. An exit status of 2 alone does not identify which
limit or operation interrupted a scan.

An ordered scan uses one retained database snapshot. If that snapshot expires,
rerun the whole search to obtain a new one. Combining pages from different
snapshots can mix document revisions. On self-hosted databases where a compact
scan still exceeds the five-minute default, size
`lake_indexes.query_cursors.retention_ms` against the measured scan time and
retained-storage budget (maximum one hour).

Qualification checks both extraction-unit and chunk index readiness, then
streams the sealed manifest through at most four concurrent
workers by default. Set `qualify --concurrency 1` for a constrained instance or
choose another limit from 1–32. Each worker still verifies the current source
and raw native completion evidence; an error cancels sibling requests and the
receipt remains incomplete. Receipts include the configured concurrency and
elapsed seconds. This does not alter extraction/model concurrency.

The default `extracted` stream reads `document_units_v1` through
`document_units_text`. Each native extraction unit is a matching boundary; a
regex never spans pages or transcript units. The optional `chunks` stream uses
`document_text`; its semantic overlap is deliberately excluded from default
lexical search. Both use the same originals, extraction, revision fencing and
artifact lifecycle as the explorer and semantic/graph indexes. Native index
readiness is checked separately from source publication, including failed OCR.

The binding maps the corpus's existing fields to source identity and permissions.
New prepared rows include `indexed_at` and private `user:self` reader metadata.
Preparation saves one timestamp in `sources.json` so resumed rows retain the
same manifest bytes. Use a new preparation state for an older unpublished
manifest without a timestamp. For an existing table, backfill the live primary
records in place:

```sh
./grepstein repair-grep-metadata --url "$ANTFLY_URL" --table "$PDF_TABLE" --limit 1
./grepstein repair-grep-metadata --url "$ANTFLY_URL" --table "$PDF_TABLE" --limit 1 \
  --apply --indexed-at "$KNOWN_INGESTION_UNIX_SECONDS" --reader 'user:self'
```

The first invocation only inventories missing fields. Use `--after` with the
preceding page's `next_after` to select a canary that needs a patch. Supply the
verified ingestion time and intended private reader for that batch. The command
fills absent fields using primary document-version predicates and retains any
existing ACL and timestamp. On conflict or an uncertain response, inspect that
page again before advancing. Confirm the canary returns a real grep match with
its original extraction generation and no OCR calls, then continue in bounded
batches. The command leaves sealed manifests alone.

Local principal filtering narrows results. Exposed APIs still enforce current
caller authorization and row policy. The ordinary Antfly API and binding format
are the same in Cloud and self-hosted deployments. Keep write/admin credentials
out of the binding.

The former `--grep-table`, `--gcs-projection-bucket` and page source-job workflow
are retired. Existing projection tables/buckets are not automatically deleted.

### Local native smoke test

Build both binaries from the same checkout, then run the real PDF-to-grep path:

```sh
(cd zig && zig build antfly grepaf -j2 -Doptimize=Debug)
(cd examples/grepstein && GOWORK=off GOEXPERIMENT=simd \
  ANTFLY_GREPSTEIN_E2E_BINARY="$PWD/../../zig/zig-out/bin/antfly" \
  ANTFLY_GREPSTEIN_E2E_GREP_BINARY="$PWD/../../zig/zig-out/bin/grepaf" \
  go test -run '^TestLocalNativeGCS(Extraction|Transcription|Images|ExecutionPolicy|GroundedLoad)$' -count=1 -v)
```

This starts a standalone Antfly server and a loopback GCS protocol fixture,
extracts an actual digital-text PDF, qualifies the artifacts, and searches both
native extraction units and chunks with the real grep CLI. It checks original
source identity, no content reacquisition during grep, and rejection of
out-of-scope or changed-generation objects. It does not qualify Cloud Workload
Identity or GPU OCR, embeddings, or relationship extraction; those need a live
sample on the deployed shared inference runtime.

The smoke also forces one-record grep pages. The separate
`TestLocalNativeGCSExecutionPolicy` case checks a 4K-truncated OCR response
followed by an 8K execution-policy update and incomplete-only retry.
Already completed extraction must retain its generation and avoid another OCR call.
Inference responses are deterministic fixtures, so this verifies orchestration,
not model accuracy or GPU throughput.

To include real Chromium interaction checks against the running native server,
install Playwright in your development environment, then additionally set
`ANTFLY_GREPSTEIN_E2E_BROWSER=1`. If Playwright is installed outside Node’s normal
module search path, set `ANTFLY_GREPSTEIN_PLAYWRIGHT_MODULE` to its package path.
`ANTFLY_GREPSTEIN_BROWSER_EXECUTABLE` optionally selects an existing Chromium
executable. Set `ANTFLY_GREPSTEIN_E2E_ARTIFACTS` to an absolute directory to retain
screenshots. The browser checks PDF/audio/image search, original delivery, citations,
audio metadata/playback interaction, empty results, and visible search failures.
It does not qualify semantic or graph model output.

## Explorer and hosting

Public launch requires source-policy review and a qualified suppression path for
source rows/artifacts, graph units, canonical grep publications, and original PDF
delivery, including cached evidence paths. Possession of an authorized archived
copy and current official availability are separate publication criteria.
Keep hosting private until those requirements are met.

Qualify limits at every actually exposed API, including direct Cloud endpoints
if enabled. Test broad expensive grep and concurrent requests, query/result
budgets, named-table scope, and denial of writes, private tables, and inference.
Budget exhaustion must reject/throttle or report incomplete results, never a
false complete no-match. Explorer validation alone is not this qualification.
For authenticated Cloud Run liveness checks, use `GET /api/health` (200, `ok`).
The proxy can intercept the local `/healthz` route. Check `/api/status?collection=pdf`
and `/api/status?collection=audio` separately for upstream availability.

The explorer rejects excess search/status/PDF requests with HTTP 429 and
`Retry-After` once four requests are active per process; its health route remains
available. Browser cancellation and request deadlines propagate to upstream
Antfly operations and GCS reads, allowing cancelled requests to release admission
slots promptly. Cloud Run's replica cap bounds aggregate concurrency. This does not
substitute for direct Cloud API admission controls.

```sh
# ANTFLY_API_KEY must now be a read-only key scoped to the corpus table.
GREPSTEIN_BUCKET=antfly-showcases-originals ./grepstein explore --url "$ANTFLY_URL"
# Build the hosting image from the repository root:
docker build -f examples/grepstein/Dockerfile -t grepstein .
```

The explorer has full-text, semantic, and graph evidence modes. Graph mode requires
the graph enrichment and materialization stages above; a collection without its
graph index reports the mode as unavailable. Graph searches anchor on the
materialized graph-unit rows so their IDs match the stored edges. Graph nodes
expose their documents/path evidence on selection. Original PDF requests are resolved
from corpus rows and confined to the configured bucket; ADC storage credentials
and the Antfly key never go to the browser. Cloud Run obtains its key from an
explicit Secret Manager version. Search, OCR, and enrichment still require a live
Cloud qualification run after provisioning; unit tests do not establish coverage
of the downloaded releases.

Start on an ordinary managed Standard/Pro instance with custom resources, not a
new tier. Qualify a small sample first; record source bytes/pages, full-text storage,
index readiness, queue drain, and OCR spend before loading the full v1 set. Increase
CPU/memory/disk through existing instance configuration and scale inference
separately. Indexing large datasets and automatic large-corpus capacity selection
are deferred; their raw originals can be preserved independently.

### Handling reader retirement

A retired reader can be [replaced in place](../../docs/design/artifact-pipeline-migrations.md#replacing-a-model-in-place).
Leave reprocessing off to keep accepted pages. For a quality experiment use
an isolated candidate, freeze the comparison manifests and advance a bounded
job. Compare literal text, tables, citations and coverage against the serving
generation. Keep an unqualified comparison generation advisory. A matching
footer across all three readings cannot verify the interior of a page.
A timeout while fetching the comparison is a read failure. Repeat that read
against the same generation before deciding whether extraction needs work.

### Optional transcript comparison in Admin

A reviewer can request a second opinion on an unverified preserved candidate.
Configure only the private Admin service with `GREPSTEIN_ADVISOR_URL` (a fixed
HTTPS endpoint ending in `/ai/v1/chat/completions`), `GREPSTEIN_ADVISOR_MODEL`
and a dedicated inference-only `GREPSTEIN_ADVISOR_KEY`. Leave them unset to
disable the feature. Review data handling for that destination before enabling
it. A model change applies to the next explicit comparison after rollout.
Refresh an open review if its model or page has changed.

The default comparison sends only the candidate and both reference
transcripts. An optional, separately confirmed action also sends the page
image to the configured model. Neither action sends corpus credentials or
human decisions. The server verifies the current page and review
version and bounds input, response size, concurrency and duration. The
result is an unverified checklist displayed as plain text. It never fills
a correction, changes the review journal or queues OCR. Check the original
and use the normal authenticated controls for a decision.

For image comparison, use a vision-capable model and mount a private,
read-only directory on Admin at `GREPSTEIN_ADVISOR_PAGE_DIR`. Only a trusted
renderer should write this directory. Verify the processing PDF's SHA-256
against its pinned locator and render the visible, redacted page into
`<pdf-sha256>/<one-based-page-within-this-pdf>.png`. Use the actual processing
window, so original page 26 in a window starting at 26 uses `1.png`. Limit
each PNG to 3 MiB, 4 megapixels and 4096 pixels per side. Admin checks the
page binding and image digest again before sending a freshly encoded PNG.
Unavailable images leave the text comparison available. No reviewer can
submit an arbitrary URL or upload an image to the advisor.

### Investigating incomplete OCR

A manifest's `merge_status: converged` reports artifact publication, not OCR
success. Inspect `ocr_failed_count` and the raw manifest's
`incomplete_unit_count` and run
`qualify` before declaring extraction complete. A nonempty text index can still
contain embedded PDF text while OCR pages have failed. Failed OCR pages must not
qualify for Antfly's unchanged-source fast path. Transient failures use the
existing per-request retry budget and backoff; exhausted or terminal failures
remain repair debt. Fix the reported cause before reprocessing those artifacts.

Use the existing named-table artifact and repair APIs through the Cloud session
or an instance-scoped key. Reprocessing an artifact preserves the source document;
there is no need to delete its table or index. Keep native repair/reprocess job
IDs and advance their bounded passes until complete; job creation alone is not
proof that a repair finished. If an API response is uncertain, inspect the job or
artifact generation before submitting the mutation again. For Grepstein PDF
extraction, advance a durable job with the existing table API:

1. Inspect the table's `/repair/issues` and the affected documents' raw
   `document_units_v1` manifests. Correct the fetch, renderer, or inference
   policy that caused the failure. A historical issue may outlive the manifest
   it describes. Use the current manifest to verify whether work is incomplete.
2. POST `{"selection":"incomplete","limit":25,"advance":false}` to
   `/tables/$PDF_TABLE/artifacts/document_units_v1/reprocess-jobs`. Save the
   returned `job_id`. Use `from_key` and `to_key` for a reviewed canary range.
3. POST to the job's `/advance` endpoint until the recorded phase is terminal.
   Read the job and artifact manifests to verify the expected generations and
   coverage. Run ordinary grep during recovery and strict grep when coverage
   is expected to be complete.

Cloud global discovery and named-table requests must resolve the same live user
permissions. A `401` on global discovery with working named-table requests is a
proxy routing/authentication problem. A Cloudflare `403` with error `1010` is a
separate transport rejection. Diagnostic clients should identify themselves with
a descriptive application `User-Agent`, such as `antfly-cloud/grepstein-diagnostics`.
Do not treat either response as evidence that OCR failed or that the GPU is busy.

## Measuring a private sample

The bounded runners use an owned loopback server and never change Cloud tables.
Use the released runtime and the model selectors from the example:

```sh
python3 benchmark_inference.py --antfly /absolute/path/antfly \
  --models-dir /absolute/path/models --output ./timings/inference \
  --stages ocr embed extract --ocr-concurrency 2 --budget-seconds 180
python3 benchmark_corpus.py --antfly /absolute/path/antfly \
  --pdf-dir /absolute/path/verified-sample --output ./timings/native
```

Inference timings distinguish cold/warm model use, disable prompt caching, use
distinct embedding/extraction inputs, validate completed work, and record GPU
contention. Extraction samples require real entity spans with exact input offsets,
evidenced relation endpoints and the expected John → worked for → Apple
relationship. A nonempty JSON container alone does not qualify extraction.
A failed or truncated page has no completed-page throughput. The
native runner reports extraction time and incomplete units with OCR disabled;
it does not call an incomplete artifact a successful OCR result. Both runners
stop their own processes on exit and accept explicit sample/time/byte limits.
The [Spark measurement](benchmarks/spark-rc14-2026-11-11.md) records the measured
scope and the limits of corpus extrapolation.

Managed source syncs still replace a complete physical generation when inventory
content changes. The [native generation-cloning design](../../docs/design/source-generation-cloning.md)
specifies the separate engine work needed to retain unchanged derived artifacts
without full replacement writes. The qualification and load improvements here do
not implement that engine feature.


## Hand off sealed PDF batches to Antfly Cloud

Use this option with a Cloud importer advertising GCS `append_manifest_version: 1`.
Grepstein prepares immutable objects, assigns stable IDs and page windows, and
qualifies results. Cloud owns scheduled discovery, conditional inserts and
checkpoints. Antfly reads each PDF from GCS and runs the destination's native
extraction and indexing pipeline. The preparation host can go offline once
the selected manifests have been enqueued.

1. Create or select the private candidate table using the intended extraction,
   recovery, token, rendering and index settings. Save the response from
   `GET /tables/{table}/artifacts` and the native table ID. Use a GCS connection
   that can read and list `objects/sha256/` in the prepared bucket. Only trusted
   publishers should be able to add objects to the feed.
2. Finish and audit any outstanding local submission. Stop local writers before
   enabling the Cloud job. Keep the current public alias unchanged. Use one
   dedicated feed per destination, separate from general archive listings.
3. Prepare and seal a private PDF publication in its own state directory.
   Run the following commands from the prepared machine with your Cloud user
   access token in `GREPSTEIN_CLOUD_TOKEN`. Use `--accepted-state` for prior
   sealed states when checking for renamed duplicates. Reuse canonical IDs
   across all releases.

```sh
set -- --state ./release-08 --feed candidate --bucket "$BUCKET" \
  --connection "$GCS_CONNECTION_ID" --table "$TABLE" --table-id "$TABLE_ID" \
  --artifacts ./artifacts.json --artifact document_units_v1 --max-pages 500 \
  --accepted-state ./sample
./grepstein cloud-append "$@"
# Inspect the generated plan and destination. Create the schedule once.
./grepstein cloud-jobs --plan ./release-08/cloud-append.json \
  --jobs-url "$CLOUD_API/api/v1/organizations/$ORG/cloud/instances/$INSTANCE/import-jobs"
# This uploads the sealed manifest with create-only GCS semantics.
./grepstein cloud-append "$@" --enqueue
```

The plan command is offline. Enqueue uses Application Default Credentials and
checks the saved job, batch digest and sealed digest of each accepted state again. It writes
`objects/sha256/feeds/<feed>/<sha256>.ndjson` and a local
`cloud-append-receipt.json`. Repeating it verifies an existing object. Only
enqueue reviewed publications. Never watch the whole originals prefix. The
first protocol accepts at most 1,000 PDF rows and 8 MiB per manifest. Keep
each window at its original generation. Split oversized batches during
preparation. One table has one scheduled import owner.

Check the Cloud job every five minutes. A run at `awaiting_extraction` has
observed the batch and will check it again. While a sampled row remains pending,
Cloud can defer the full audit for up to 30 minutes. An unchanged document retains
its existing extraction. A different row at the same ID, a missing reserved
manifest, an unexpected receipt or changed pipeline needs investigation.
The binding includes the public OCR routing digest on runtimes that return
it. Keep private provider options fixed during import. A paused schedule must
be investigated and resumed explicitly.
A terminal OCR warning has its own record and page diagnostic. Check those
against the originals. Import completion grants no permission to promote.
Continue comparing literal evidence, search results, citations, coverage,
review decisions and latency before switching the alias. Retain the previous
generation for rollback.

## Grow the qualified table without repeating sample OCR

See [ingestion throughput](benchmarks/ingestion-throughput.md) for five-minute
completion checks, bounded handoff, reader overlap, the footer recovery
benchmark and optional parallel archive downloads with `--range-streams`.

Keep the sample's table, state directory, sealed publication, document IDs,
immutable GCS generations, page-window size, reader and index configuration.
Raw staging never calls Antfly. Do not recreate the sample table or replace a
managed source generation to perform this append.

Prepare/publish each new batch into a separate state, then use the same table
and the same reader/inference/semantic/graph/source-connection flags as the
sample load. First inspect a read-only plan:

```sh
./grepstein load --state ./release-08 --url "$ANTFLY_URL" --table grepstein_corpus \
  --append-only --accepted-state ./sample --plan-only
# Repeat the same command without --plan-only to submit only absent documents.
```

The command streams the complete manifest through four bounded lookup workers
before any writes, saving `append-plan.json` with new/reused counts and the
manifest/table/configuration binding. Matching existing primary documents are
reused without any write; a changed existing ID aborts the preflight. Uploader
`indexed_at` alone is ignored during comparison. All source fields, permissions,
and metadata remain significant. Numbers are decoded losslessly, including
nanosecond timestamps larger than the exact-integer range of a float64. Newly absent IDs use an OCC transaction with
version-zero predicates, so another writer cannot turn the append into an
accidental update. A conflict or unknown commit outcome stops the command. Run
it again with the same state: observed identical primaries are reused, including
writes that committed before a response/checkpoint was lost. `load.json` is bound
to append mode, preventing an accidental resume through ordinary upserts.

Repeat `--accepted-state` for every completed prior batch in this table. These
sealed catalogs detect identical immutable sources under different IDs across
releases/mirrors. Such aliases currently stop with the canonical ID; they are
not silently re-OCR'd, discarded, or granted new permissions. Reconcile them
before publishing the append, retaining every source association in the raw
originals catalogs. This is not automatic native artifact cloning. Source
revisions, policy changes, producer changes, or repartitioning existing PDFs
require an explicit update/migration rather than append mode. Coordinate table
DDL/producer changes with the load; append does not hold an administrative lock.

The native smoke covers digital PDFs and a PDF that actually invokes a loopback
Reader fixture: load/qualify the sample, plan/append a second sealed catalog,
resume, and query with `grepaf`. It asserts the sample's native extraction
generation is unchanged, no extra sample Reader calls occur, and only the new
PDF is fetched. It tests native OCR orchestration rather than model accuracy.

## Preserve the large archive snapshots

The [2026-11-11 candidate inventory](benchmarks/large-corpus-acquisition-2026-11-11.json)
records four archive revisions: 229,696,444,373 compressed bytes and
240,591,394,010 uncompressed bytes. Bounded ZIP-directory reads list 1,376,437
PDFs, 1,491 videos, and 118 audio files plus metadata/attachments. These are
metadata observations, not completed downloads or official coverage proofs.
Dataset 9's selected mirror reports itself incomplete. Independent native-media
collections and missing official files remain separate reconciliation work.

`stage_large.py` defaults to metadata-only inventory. Run it on the dedicated
staging worker with the built `grepstein` CLI, never on the application VM:

```sh
python3 stage_large.py --grepstein /usr/local/bin/grepstein \
  --state /srv/grepstein/large
# After reviewing the resulting acquisition-plan.json, use its stable digest.
python3 stage_large.py --grepstein /usr/local/bin/grepstein \
  --state /srv/grepstein/large --execute \
  --expected-plan-sha256 750e308470b7046616906dce2c011accdc19422d8964e82ff2d79a1ade5e2f4a
```

The driver serializes orchestration in each state, pins the original in-memory
metadata plan before content transfer, and rejects changed source identities
afterward. It holds the CLI acquisition lock while inspecting receipts and
staging, so a standalone acquisition cannot replace cached revisions midway.
Every completed acquisition receipt must match the pinned source identity.
Changed metadata requires a fresh inventory. After a crashed process, verify
that no acquisition/staging process is running before removing an abandoned
`archives/.lock` directory; the workflow file lock releases automatically. Defaults bound compressed and total uncompressed
inputs to 270 GB each, with an 8 GiB maximum member. Each release/revision seals
its own raw GCS catalog. Downloads retain revision-bound partial files and resume
only exact HTTP ranges. If a server ignores Range, a single stream can restart
from byte zero. Parallel downloads stop instead. Full size, SHA-1, MD5 and ZIP structure must validate before
an archive becomes a usable source. Staging then verifies acquisition receipts,
hashes every member, reuses verified GCS objects, and records object generations.
No table keys, inference credentials, OCR, transcription or index creation are
part of this command. Keep the current sample load running independently.


## Processing profiles

Grepstein selects ordinary native producers and artifact streams; it does not
extract or transcribe file bytes itself. `prepare --profile pdf` is the default
and retains the existing PDF/OCR recipe and artifact names. Use
`prepare --profile transcription` for audio. Preparation filters unsupported
MIME types before applying file limits, and saves the profile for resume,
publication, loading and grep configuration. A resume cannot change it.
Raw `stage-originals` remains independent and preserves every media type.
The native transcription profile selects WAV, MP3, M4A (MP4 audio), Ogg/Opus, AAC,
AIFF, CAF and FLAC. AMR originals are preserved by raw staging but are excluded
from this profile because the native decoder does not support them.

Each profile uses a separate state and table in the **same Cloud instance**.
This keeps the accepted PDF table, producer settings and sample OCR unchanged.
Trying to load a transcription state into the PDF table fails its recipe identity
check. Within either table, `--append-only --accepted-state ...` grows the same
profile without rewriting matching documents or repeating their inference.

For a small, authorized audio selection:

```sh
./grepstein prepare --profile transcription --state ./grepstein-speech \
  --source 'doj-09=/absolute/path/audio-selection' --limit-files 3
./grepstein publish --state ./grepstein-speech --bucket antfly-showcases-originals
./grepstein load --state ./grepstein-speech --url "$ANTFLY_URL" \
  --table grepstein_transcripts --create-table --source-connection "$GCS_CONNECTION" \
  --inference-url "$INFERENCE_URL" --inference-secret "$INFERENCE_SECRET_NAME"
./grepstein qualify --state ./grepstein-speech --url "$ANTFLY_URL" \
  --table grepstein_transcripts --output ./grepstein-speech/qualification.json
./grepstein grep --state ./grepstein-speech --url "$ANTFLY_URL" --table grepstein_transcripts
grepaf --table-config ./grepstein-speech/grep.json 'pattern'
```

`INFERENCE_URL` is the configured shared-inference endpoint. The secret name
references a credential already available in the server keystore; it is never a
literal token. For the Antfly provider, this flag overrides both `api_key` and
`bearer_token` in the authored configuration, leaving one effective credential.
The default model is hosted Whisper-small, configured in
[whisper-transcriber.example.json](whisper-transcriber.example.json). Pass
`load --transcriber-config FILE` to select another native STT model/provider.
Do not put credential values in that file; use server secret references. Keep
exactly the same flags when resuming/adding another batch. Audio originals are
currently bounded to 64 MiB; oversized recordings fail preparation and need an
explicitly prepared smaller selection. `--limit-pages` belongs to the PDF profile;
use `--limit-files` to bound an audio pilot.

Both profiles publish `document_units_v1` and `document_chunks_v1` in their own
table. The audio default grep stream is `transcript`, with `provenance` containing
phrase offsets and any provider speaker evidence. `--artifact chunks` selects
native semantic chunks; timing follows the phrases they overlap. Existing
`enrich --stage semantic` and `enrich --stage graph` commands target those same
chunk artifacts in either table. Inference, graph materialization and provider
admission remain native operations. The hosted explorer can bind both tables as explicit collections, search them
with bounded native queries, and deliver generation-pinned originals through its
read-only proxy. Audio results include playback and timestamp links; PDF page
citations are unchanged.

To search both profiles on the same instance, combine the two generated table
bindings (the PDF alias is `grepstein`; transcription uses its table name):

```sh
jq -s '.[0].tables += .[1].tables | .[0]' \
  ./grepstein-corpus/grep.json ./grepstein-speech/grep.json > ./grepstein-all.json
grepaf --table-config ./grepstein-all.json 'pattern'
```

Qualification dispatches from the saved profile, verifies that each record
belongs to that profile, and includes its name in the receipt. MIME identifies
accepted sources; the profile chooses the evidence policy. Future recipes sharing
a MIME must explicitly select their coverage policy.

Qualification proves both unit/chunk indexes are complete/queryable and inspects
the raw native completion manifest. PDF qualification checks the sealed page
inventory and OCR debt. Transcription qualification enumerates every unit with
bounded cursor pages, checks text plus valid timestamp/character spans, and
rechecks its artifact generation. Missing, failed, untimed or stale units remain
incomplete even if the index is serving. Receipts report audio records, transcript
segments and native units separately from PDF pages. The local native smoke
covers GCS fetching, shared Antfly and OpenAI-compatible STT orchestration,
append/resume, retained sample
generation and both grep streams; provider outputs are loopback fixtures, so it
does not establish real-model transcript quality or live Cloud identity exchange.

Profiles live in `profiles.go`; the transcription recipe shares
`antfly-sources.NativeTranscriptProducer`. Additional profiles must explicitly
provide source selection, a native recipe, stream provenance and a coverage
policy. There is no inferred OCR/transcription for newly preserved media. Video
transcription and summaries can compose existing native producers through further
profiles, but are not silently enabled here. The `images` profile below
explicitly enables LightOn grounding for still images.

LightOnOCR-3 supports **grounded image descriptions**: its `grounding` output
includes image-region descriptions and chart data. The model card recommends
only an empty prompt (text extraction) or `grounding`; arbitrary caption prompts
are out of distribution. The `caption` grounding label identifies existing
figure/table captions; descriptions appear in `image` blocks. The `images` profile
preserves this labeled output in its own table;
it does not silently mix descriptions into the accepted PDF extraction table.
A general scene-caption profile can use the existing source caption preset
with an appropriate model. See the
[LightOnOCR-3 model card](https://huggingface.co/lightonai/LightOnOCR-3-4B).

### Grounded images

Use `images` for PNG, JPEG and WebP originals. It uses native document extraction
with an explicit image route and the shared LightOnOCR-3 reader, sending
`ocr.prompt: "grounding"` through `/read`. No local captioning or OCR is performed.
Use a separate state/table on the same Cloud instance:

```sh
./grepstein prepare --profile images --state ./grepstein-images \
  --source 'doj-09=/absolute/path/image-selection' --limit-files 3
./grepstein publish --state ./grepstein-images --bucket antfly-showcases-originals
./grepstein load --state ./grepstein-images --url "$ANTFLY_URL" \
  --table grepstein_images --create-table --source-connection "$GCS_CONNECTION" \
  --reader-config lightonocr-reader.example.json \
  --inference-url "$INFERENCE_URL" --inference-secret "$INFERENCE_SECRET_NAME"
./grepstein qualify --state ./grepstein-images --url "$ANTFLY_URL" \
  --table grepstein_images --output ./grepstein-images/qualification.json
./grepstein grep --state ./grepstein-images --url "$ANTFLY_URL" --table grepstein_images
grepaf --table-config ./grepstein-images/grep.json 'vehicle'
grepaf --table-config ./grepstein-images/grep.json --artifact chunks 'vehicle'
```

The default `grounded` stream has purpose `caption`, is marked generated, and exposes the native unit's
verbatim labeled text, including image descriptions, OCR text and chart data.
For example, `![image](0,300,1000,1000)` identifies an image-description block.
These coordinates are **normalized to 0–1000**, not pixels. Labels and boxes
remain in the unit artifact text; the example does not invent pixel-space
provenance or claim to expose separately parsed regions. The native `provenance`
keeps the immutable source identity and reader evidence. Semantic/graph enrichment
can consume the same chunk artifacts. Combine this table binding with the PDF
and transcript bindings to search all three profiles with grepaf.

Qualification requires one successful native image read, zero extraction debt,
nonempty text in every labeled block, valid normalized rectangles, native OCR
provenance and a stable source/artifact generation. It reports image records and
grounded blocks separately from pages/audio. Images without an `image` label may
still contain valid text, tables or charts; qualification does not assert model
accuracy or require an invented description. Missing/unstructured/truncated
output fails qualification. Originals are bounded to 64 MiB and native inference
still enforces decoded-pixel and request/admission limits. The public explorer
continues to serve PDFs only; this profile uses native queries and grep.


Both the image reader and hosted transcriber consume the bytes already acquired
under the source connection's policy. The inference provider does not need bucket
credentials or a second fetch of the private GCS URL. Native STT preserves the
recording MIME for negotiated framed transport; older local callbacks receive an
inline recording at their existing URL boundary. These engine fixes must be in
the deployed Antfly runtime before using the new profiles against Cloud.

Hosted transcription negotiates segmented framed attachments when advertised,
borrowing the already fetched recording. The JSON fallback encodes directly into
one exactly sized request body. Invocation memory planning follows the selected
transport; local callback compatibility accounts for its inline data URI. Missing
audio MIME is inferred from the native format detector without decoding samples.

Direct-URL transcription also reserves the downloader’s temporary body buffers,
including compressed input and output-buffer growth. Body capacities are capped
at `max_download_bytes`. Gzip is decoded as bytes arrive, without retaining the
encoded recording. Every gzip member is decoded and its CRC32/size verified;
the encoded and decoded ceilings apply to the whole member sequence. Wrapped
deflate checks its Adler-32 checksum and retains a bounded replay buffer for its zlib/raw
format fallback, so the general admission bound remains three times the limit.
A separate 8 MiB transport quota covers TLS buffers, trust roots and HTTP
metadata. `DownloadContext.transport_memory_limit_bytes` configures that quota
for library callers across HTTP, S3, GCS and pinned-range reads; exhaustion reports
`DownloadTransportMemoryExceeded`. Detached bodies retain the caller allocator,
while object-store credentials and connection state stay within the transport
quota. S3/GCS response bodies move through the SDK and downloader without copying
when their allocator matches; allocator changes copy once into the destination
and release the original only after success.

Download and encoding peaks are separate phases, so admission uses their maximum
without increasing the transcription response limit. Pre-acquired GCS recordings
retain their actual-size borrowed-source plan. OpenAI multipart uploads borrow
the recording directly with a randomized, collision-checked delimiter; Antfly,
Vertex and Cloudflare JSON uploads encode into one exact-sized body, avoiding
multiple recording-sized buffers.

Native Vertex transcriptions borrow the process provider runtime's Google
credential manager (or retain a manager for the lifetime of a standalone asset
runtime). Token exchanges, TLS state and cached tokens use that runtime's
allocator, rather than a document's invocation allocator. Only the request's
Authorization value is copied into the invocation. OAuth completes before the
recognition JSON is built; tokens are reused until refresh is required.

HTTP trust loading and peer-certificate parsing use a scoped Zig 0.17
certificate compatibility copy with checked DER lengths. Malformed or truncated
CA certificates return a parse error and release partial allocations. Trust and
hostname verification remain enabled.


Transcription adapters reject negative, nonfinite and out-of-range provider
timestamps instead of converting them into integer values. Vertex protobuf
offsets are parsed as decimal seconds/nanoseconds with integer arithmetic and
rounded to milliseconds. Constructor and result ownership is established before
fallible field allocation; failed requests release partial segments, words,
speakers and text, including when an invocation reaches its allocator ceiling.

### Hosted PDF and audio collections

Configure only the tables the explorer may read; the server key must have matching
read grants. Keep the audio profile separate from accepted PDF extraction:

```sh
GREPSTEIN_COLLECTIONS='[{"id":"pdf","label":"PDF records","table":"grepstein_corpus_rc11","profile":"pdf"},{"id":"audio","label":"Audio recordings","table":"grepstein_transcripts","profile":"transcription"}]' \
  ./grepstein explore --url "$ANTFLY_URL"
```

The selector supports one collection or all configured collections. Combined
search keeps each collection's ranking and provenance distinct, bounds results
to twenty sources total, and cancels sibling requests on an upstream failure.
The browser cannot choose arbitrary tables, query bodies or native API paths.
There are at most four collections and four active explorer requests per process.

Audio playback uses the authenticated original proxy with single byte ranges and
HEAD support. Media type, bucket, content-addressed object name and generation
are checked against the collection profile. The Antfly key never reaches GCS or
the browser; the hosted service uses its own bucket-scoped identity. The speech
model remains on shared inference, with no instance-local model pool. A browser
that cannot decode an original format can still open/download the original.

Raw Archive.org WARC collections may require authenticated access. An unrestricted
release ZIP is a separate source: a bounded audio selection must retain its
archive URL, strong ETag, member names/CRC32 and per-file SHA-256. Selected-member
checks do not establish the full archive checksum or current official hosting.
Record that distinction, and never treat a 403/interstitial as document bytes.

### Resuming tables created before execution policies

New tables use `grepstein-corpus-v2` semantic bindings. To resume or append to a
released v1 table, run once with its original creation flags and reader file,
including the original `max_tokens`. The loader verifies the old description and
saves `table-binding.json` scoped to the endpoint, table name, table ID, original
description and new semantic recipe. It preserves the server description,
producer JSON, accepted records and `load.json` checkpoints. Subsequent runs can
reuse that verified binding; append states can inherit it from `--accepted-state`.
Model, source recipe, page-window or table-identity changes are still rejected.

The current hosted example selectors apply when creating a table. To resume or
append to a table created with an explicit model revision, use its original
`--reader-config` or `--transcriber-config`. If the table used the earlier
implicit Whisper default, pass the
[original Whisper configuration](https://github.com/antflydb/antfly/blob/4ed711f50dbd201a34c2d6cf7254b0c2a3889376/examples/grepstein/whisper-transcriber.example.json)
as `--transcriber-config`. This verifies the existing recipe and preserves its
checkpoints.

Changing a reader file alone does not update an existing table's execution
policy. Use artifact PUT to set `execution.max_output_tokens_per_item`, preserving
the stored producer, then an explicit incomplete-only reprocess job if needed.
The loader's binding migration performs no table writes or OCR.

### Repair a truncated OCR page

Use a database build that supports extraction page repair. Fetch the raw
extraction manifest and source row version. Render the pinned PDF window at
its verified source revision. Use one PNG for the whole page, or crop several
regions and list them in reading order. Each cropped PNG needs its box in
source PDF points. The page number is relative to that window.

Save a plan beside the images, for example:

```json
{
  "document": "document-key",
  "document_version": "4182",
  "artifact": "document_units_v1",
  "generation": 12,
  "source_fingerprint": "<copy from the raw manifest>",
  "page_number": 9,
  "page_bbox": [0, 0, 612, 792],
  "reader": "lightonai/LightOnOCR-3-4B:safetensors",
  "max_tokens": 512,
  "images": [
    {"file": "top.png", "bbox": [25, 690, 450, 750]},
    {"file": "bottom.png", "bbox": [25, 120, 450, 210]}
  ]
}
```

Run the reader and inspect the resulting batch before submitting it. For a
whole-page retry, choose the 0.8B reader and supply one image without
a box. The helper reads the inference credential from `ANTFLY_INFERENCE_TOKEN`.

```sh
python3 repair_ocr_page.py plan.json --read-url https://platform.antfly.io/ai/v1/read > repair.json
```

The reader must return the requested model name, a completion status or finish
reason for every image, and a verified serving revision for an unpinned selector.
All crops must use the same serving revision. Aggregate token usage cannot establish
that each crop finished.

After checking the transcription against the image, submit `repair.json` to
the table's ordinary batch endpoint. Wait for the artifact generation to
advance, compare the status of any other failed pages, and run
`grepaf --table-config grep.json 'repaired phrase'`.

### Search legible fragments of a page that still has incomplete OCR

Use this workflow when a photograph or redacted form contains a legible line
but the rest of the page cannot be transcribed reliably. It works on main and
v0.3.x with the corresponding `grepaf` build. Keep the PDF extraction
stream in the grep configuration so a whole-corpus search still reports its
native coverage. A search restricted to `--artifact reviewed` covers only the
submitted fragments.

1. Fetch the PDF window's current row with the normal document lookup. Save
   its response body and the `X-Antfly-Version` response header together as
   `record.json`, shaped as `{"table":"grepstein_corpus","id":"document-key","row_version":"4182","document":{...}}`.
   Download the exact window at its published GCS generation. The helper
   checks its bytes against the SHA-256 in the row's `version`.
2. Inspect the original pixels. Rotate or magnify the view when needed. Write
   each legible line separately, in reading order. Draw its rectangle on
   the displayed page **before any reviewer rotation or crop**, as fractions
   of the displayed width and height measured from the upper left. Skip
   uncertain characters and keep fragments on opposite sides of a redaction
   separate. Record who or what actually reviewed the pixels.
3. Prepare a conditional transaction and an updated grep binding. This
   example uses original page 26, which is page 1 of a 26–50 window.

```json
{
  "document": "document-key",
  "source_version": "<window sha256>:<GCS generation>",
  "page": 26,
  "reviewer": "reviewer identifier",
  "fragments": [{"text": "LEGIBLE LABEL", "bbox": [0.12, 0.20, 0.48, 0.27]}]
}
```

```sh
python3 review_ocr_fragments.py record.json window.pdf review.json > transaction.json
python3 review_ocr_fragments.py record.json window.pdf review.json \
  --grep-config grep.json > grep-with-review.json
```

Submit `transaction.json` to `POST /transactions/commit` on the database API.
A version conflict requires a fresh row lookup and source check. A successful
transaction sets a page-scoped field on the existing PDF row. Corrections to
the same page replace that version's previous review. The PDF's permissions
also govern the review. For an existing table, use the same disabled indexing
mapping for `ocr_reviews` as for `metadata` before storing annotations; the
review binding reads specific document IDs directly. To withdraw a review,
unset its page field in a version-guarded transaction and remove its binding.

Keep the review JSON with the private source records. A full-row replacement
can remove application annotations. For the same PDF generation, a fresh
lookup and the saved review can restore the page field. A different source
version requires inspecting the new bytes.

```sh
grepaf --table-config grep-with-review.json --artifact reviewed --json 'LEGIBLE'
```

The match location includes both page numbers, reviewer, byte spans, boxes
and `coverage: partial`. Use the combined binding as input when adding another
review. Grep checks the current source revision in the same snapshot as the
text, including when using an old binding. A changed revision asks for a
fresh review. The extraction manifest continues to report its actual OCR
outcome. Only a verified whole-page transcription can establish complete page coverage.

### Publish reviewed fragments into the native PDF text index

Use the artifact seed API on a local or Lite table. Read the source with its
current row version and its converged extraction manifest. Review the
composited display of the exact PDF window before submitting any fragments.

```sh
python3 examples/grepstein/review_ocr_fragments.py record.json window.pdf review.json \
  --native-manifest manifest.json > seed-batch.json
curl --fail-with-body -H "Authorization: Bearer $ANTFLY_API_KEY" \
  -H 'Content-Type: application/json' --data-binary @seed-batch.json \
  "$ANTFLY_API_URL/tables/$ANTFLY_TABLE/batch"
```

The seed names the observed generation, source fingerprint and PDF digest.
Once the batch succeeds, wait for the selected unit's
`provenance.page_review.source_generation` and check a search for the
reviewed text. Publication runs through normal artifact replay.

Fragment rectangles are normalized display coordinates, measured from the top
left. The extraction unit retains the original text, failure status and warning.
Its text field includes the reviewed lines and its regions locate them in source
page points. Ordinary artifact full-text search and grep use the same unit.
`coverage: partial` identifies human-reviewed evidence. Corpus no-match remains
inconclusive while pages are incomplete. To correct a review, submit the full
replacement list for that page against its latest manifest. An empty list
withdraws its reviewed lines. Pages with failed OCR and successful pages
marked `needs_review` accept fragments. Fresh OCR replays the latest
native review for each page when the PDF digest and extraction binding
still match. A new source or producer requires a fresh binding. This direct
seed route trusts the authenticated writer to supply reviewer metadata.
Use the Explorer journal for authenticated decision history.

### Benchmark orientation before enabling automatic OCR

`benchmark_ocr_regions.py` compares the pinned local native CPU reader on
identical crops from Poppler's display render. A private JSON array supplies
`id`, `pdf`, `sha256`, one-based window `page`, normalized `bbox`, visually
reviewed `expected` text, and a reviewer-selected counterclockwise `angle` in
degrees (including small deskew angles). Freeze these inputs before the run.
Both variants add the same white border and make one call. Order alternates.
The reported latency includes encoding, CLI startup and model load per call.

```sh
uv run --with pillow python examples/grepstein/benchmark_ocr_regions.py cases.json \
  --antfly /path/to/antfly --model /path/to/pinned-reader
```

On five reviewed lines and two blank controls, the pinned PaddleOCR ONNX CPU
reader returned two exact lines with either policy. Rotation reduced the
vertical letter's edit distance from 28 to 9, with cold call times of 2.63 s
and 5.35 s respectively. Neither blank yielded text. The four other text crops
used zero rotation. This measures a reviewed orientation on a small set, and
gives no basis for automatically accepting output or changing the default.

## Versioned PDF migration

Use a sealed, generation-pinned GCS publication and a source-only table with
unique keys. Upgrade all servers first. The [migration design](../../docs/design/artifact-pipeline-migrations.md)
covers cost, concurrency, failure recovery and retirement. Run one operator at
a time. Budget for both pipelines and for new writes to trigger both readers.

**Before staging on ordered shards**, run the pilot on a separate table
containing only the pilot documents. Registering an OCR or caption producer
can schedule historical extraction across the table immediately. Key bounds,
batch size and cancellation apply only to the explicit job. Confirm the
inference budget for the full table before running `stage`.

The example uses a pinned 0.8B reader with 4B on eligible recovery crops,
150 dpi bounded to 1600 pixels on the long edge and 2 MP, one image per batch,
8192 output tokens per item and up to four recovery regions. This policy
cannot guarantee that a dense page fits or that every cell is correct.

Set `ANTFLY_API_KEY`, `ANTFLY_URL` (including `/db/v1`), `PDF_TABLE`,
`INFERENCE_URL`, `SOURCE_CONNECTION` and `INFERENCE_SECRET` for the installation.
The last two are server references. Keep credentials out of the reader JSON.
Only the default plan action is offline. Set `GREPSTEIN_COLLECTIONS` from the
serving revision and `PDF_TABLE` to the exact PDF table in that list. Confirm
the API endpoint and source inventory belong to the same deployment. The
migration requires an explicit table and checks the local collection list
when supplied. A separate operator shell cannot discover deployed settings
automatically. Each collection defaults to `document_text` independently.
The optional `text_index` affects only text searches for that collection.
Deploy a compatible explorer before adding the field to its configuration.

```bash
migrate_pdf() {
  ./grepstein migrate --url "$ANTFLY_URL" --table "$PDF_TABLE" \
    --state ./grepstein-corpus --pipeline "$1" --action "$2" "${@:3}"
}
migrate_pdf v2 plan
# Initially bind the alias to the existing queryable index.
migrate_pdf v1 restore --idempotency-key initial-v1
# In the existing collection list, update only the selected PDF binding.
export GREPSTEIN_COLLECTIONS="$(jq -ce --arg table "$PDF_TABLE" '
  if any(.[]; .profile == "pdf" and .table == $table)
  then map(if .profile == "pdf" and .table == $table then .text_index = "document_search" else . end)
  else error("missing PDF binding") end' <<< "$GREPSTEIN_COLLECTIONS")"
# Deploy this collection list to the compatible explorer and verify both
# PDF and audio searches before continuing. An export only affects this shell.
migrate_pdf v2 stage --reader-config migration-reader.example.json \
  --inference-url "$INFERENCE_URL" --inference-secret "$INFERENCE_SECRET" \
  --source-connection "$SOURCE_CONNECTION" \
  --recovery-model lightonai/LightOnOCR-3-4B:safetensors@b71010f095dc3735de7ee6b9969bff8f8f50b39a
migrate_pdf v2 start --batch-size 1 --to-key "${PILOT_LAST_KEY:?set the inclusive pilot upper bound}"
```

Use `--from-key` for an exclusive lower bound. Save the returned job ID in
`JOB_ID`. An advance is one scan pass per shard, with a variable number of
pages per record. Stop advancing to pause. Use `cancel --job "$JOB_ID"` to
cancel at a pass boundary. Inspect durable status after timeouts.

```bash
migrate_pdf v2 advance --job "$JOB_ID"
migrate_pdf v2 status --job "$JOB_ID"
```

After pilot publication, inspect raw manifests and compare the same PDF with
`./grepstein compare-ocr BEFORE.json AFTER.json`. Different producers require
matching PDF digests. Review any reported fingerprint or page changes. After
approval, run `migrate_pdf v2 start --batch-size 25` without key bounds and
advance the **new** job through the corpus. Accepted complete pages from the
pilot can be reused. Job success alone does not prove coverage.

To evaluate a new literal pipeline, give it an unused suffix. The `stage`
command above also accepts `--content-aware`, `--grounding` and
`--detector-model` with a detector name or pin. Grounding and
detection each enable content-aware routing. They support plain names and pinned
reader and recovery configurations. Omit those flags to retain the
existing recipe.

For a new grounded stage, freeze both physical producers
`document_units_v1` and `document_units_v2` and the source window.
Use `--pipeline v3_preserved --grounding` with your selected readers on a
runtime supporting PDF comparison protocol 28. This isolates the stage
from v3 and leaves the serving alias on v1. By default the candidate
uses its own text and checks both frozen transcripts. V2 has not passed
corpus qualification. Neither reference is a verified transcript.

Only add `--preserve-from v1` if v1 is authorized to supply fallback
text to the candidate. V2 can never supply fallback text. Existing
stages keep their recipes. With the default `complete` policy, additions
and losses both require review. Inspect both readings against the original PDF.
The private preview highlights changed terms, identifiers and cells
and flags partial comparisons. Locations are approximate when OCR
changes tokenization. A suggestion cannot verify a page. Correct errors,
then verify the published generation before cutover.

The primary uses 150 dpi within 1,600 pixels on
the longest edge and two megapixels. Eligible review reads use 240 dpi
within 2,880 pixels and six megapixels. Both share the existing per-page
call budget. A crop, barcode or generated description is only evidence
for review.

To include quality warnings in the review queue before building the candidate indexes, run

```sh
grepstein qualify --url "$ANTFLY_URL" --table "$TABLE" --state "$STATE" \
  --pipeline v3_preserved --compare-to v1 --review-queue ./v3-review.jsonl
```

For page-level findings, open the queue's `review_path` on the private
Admin origin. It identifies the PDF window, original page, source version
and candidate generation. The dashboard checks the source before showing
the page and checks the generation when you load the full transcript.
Regenerate the queue if either has changed. The link grants no access and
carries no review decision. Keep the file and review links private.
A window with invalid literal evidence, an invalid photo stamp or invalid
quality metadata keeps its findings but has no review links. Repair its
structural evidence first. Admin checks the entire window on every review.

Both coverage policies check every independent v3 record before refusing
a migration. Invalid source or page bindings invalidate that record.
A changed publication seal or review journal invalidates the entire scan.
Repairs and promotion still require their own checks.

Add `--coverage available` for a private list of v3 blockers against
serving v1. This checks both frozen readings and the review journal. It
counts advisory pages separately and uses the same page policy as
`migrate validate --coverage available`. The diagnostic skips index
readiness and never authorizes a promotion. A rejected refresh adds a
`refresh_failed` entry with the accepted sequence and terminal error.
The last published generation remains available for inspection. Only a
failed page can receive a correction while the refresh is unresolved.
Other pages open read-only, even if v1 already had the same failures.
Repair or retry the affected record, then regenerate the queue before
verifying a sibling. A refresh that changes during review invalidates
the preview.

Use the exact candidate suffix. The queue file must be new and private.
Each line identifies a record and, when bound, the original PDF page and
candidate generation. One page can have multiple reasons. A preserved v3
window under complete coverage with a full inventory of terminal OCR failures reports `failed_ocr`
on each affected page alongside any literal differences. Repair those
failures before reviewing the window. The queue still checks the other
pages against both baselines. Inconsistent manifests, retryable failures
or changed sources invalidate the entire window. Investigate
`unverified_record` against the source and both manifests. Only an ending
summary with the publication hash means traversal finished. The summary
counts distinct pages per record in `review.pages`. A page with multiple
reasons contributes once. `review.failed_ocr_pages` counts failures to repair
first. `review.waiting_for_sibling_repair_pages` counts flagged pages
that must wait for another page to be repaired. It excludes readable
pages marked `verification_only` in windows with unchanged inherited
failures. Open each page to check its current binding and review state. `unverified_records` counts records without a reliable
page inventory and stays separate from the page totals. Outstanding
issues return a nonzero exit code. This mode cannot write a qualification
receipt or promote an alias.

Qualification retries an interrupted manifest or unit read at most twice
with the same cursor and snapshot. It stops on a changed generation or a
conflict. It never replays an export, review or write. All workers share
one credential. HTTP 401 stops the scan and cancels outstanding reads.
Refresh the credential and rerun with a new private queue file. Discard
the partial queue. A record-specific denial (HTTP 403) still appears as
an unverified record in the diagnostic queue.

A failed page can include `error_code`, `recovery_result` and
`v1_text_change`. The last field compares fallback bytes to the frozen
literal baseline. Values are `unchanged`, `shorter`, `longer` and `changed`
for different text of equal size. A length change tells you where to
investigate. It provides no evidence of correctness. An unchanged
transcript with a new failure still blocks publication.

On older contact sheets, `v1_contact_labels` and `v2_contact_labels`
can help explain a discrepancy. With `repeated_layer_labels`, numbered
filenames match the OCR grid in order and recur in the appended text
layer. Check the other text, cell positions and original page too.
`check_grid_labels` flags a difference from the grid. With
`check_layer_labels` the extra layer has different filenames or counts.
`check_grid_positions` means the printed names match a simple grid
in order. Check the layout and any surrounding text against the PDF.
These are hints for reviewers. The complete readings still determine
the comparison and its fingerprint.

For `available` against serving v1, a machine-generated attachment grid
can become one positioned line per photo. Require sequential placeholders,
matching row widths, every printed label in order (including duplicates,
ratings and captions), the heading, any credit and the footer. Each line
needs a distinct PDF span in the correct row and column on an unrotated
page. An appended PDF layer must account for exactly the same lines,
including repeats. A changed mark or an extra line keeps the page open.

For a four-column numeric ledger, the old export can put its first data
row in the header and number the remaining rows from zero. Compare that
layout to an empty header followed by all the data rows only when both
machine readings retain the same PDF rows. Check every digit against both
tables, including leading zeroes, and require the exact footer. A sibling
correction can mark an otherwise completed ledger's OCR task `partial`.
The same comparison applies when the only reason is `unverified_text_layer`
and the native layer has complete run and glyph diagnostics. Keep the
warning and the comparison against both readings in review. Never project
these comparison rules into a transcript or a human decision.

Private review distinguishes exact readings, matching grids and grids
with different headings. Inspect each suggestion against the original.
Only a whole-page reading with the expected identifier can supply a draft.
For a matching grid, the alternate must include all sequential image
placeholders or leave those exact cells empty. A mixture, a missing cell
or a changed mark invalidates the match. The heading and page identifier
must agree for a draft. Each appended PDF line must already occur in the
grid, including repeats. Otherwise the reading stays available for comparison
only. Crops remain separate observations even when their labels
agree. If a detected region times out, the private preview can still show
bound observations from earlier slots. It marks the interruption. The
failed retry cursor stays intact and no crop can supply a page draft.
The original suggestion stays visible. These checks preserve review
fingerprints, warnings, corrections and the `complete` policy.

To replay a private, independently checked snapshot without serving data,
run this from `examples/grepstein` on each target branch.

```sh
GOWORK=off GOEXPERIMENT=simd GREPSTEIN_FROZEN_PDF=/private/path/windows.ndjson \
  go test -run '^TestFrozenPDFQualification$' -count=1 -timeout 20m -v .
```

Start the newline-delimited file with `{"records":1,"pages":2}` using
the totals for the capture. Supply one line per record with `id`, `doc`
(the frozen document), `pages`, `previous` and `candidate` (relative
directories), `expected` (sorted distinct blocked original page numbers,
including `[]` for clear records), and `rejected` (whether a refresh was
rejected). Keep all files private. Use `v1` and `v2` in the previous
directory and `v3_preserved` in the candidate directory. Each stem needs
a `.json` page array in source order and a `-receipt.json` raw artifact
response. Compare changes against the prior capture before updating the
expected pages. The test opens each distinct reviewable hold against the
same snapshot and checks the generation and review binding or read-only
preview. It skips invalid evidence that requires regeneration. It supplies
empty journal heads, runs entirely in process and has no promotion or
inference path. Run live qualification
separately to check current generations, reviews and indexed search.

A quality issue can also carry a `recovery_interruption` code, even when
the manifest reports zero failed OCR pages. Check reader readiness and
pending work first. Preview `selection=needs_review` with the exact key
and reason before retrying. The hint describes an earlier interruption.
Only Antfly can decide whether the current page is still eligible.
Recheck the new generation against both baselines before review.

The preserved stage always compares the candidate to both frozen readings.
`v2_compared_pages` counts pages checked against v2. A difference can
be a missing term, a repeated term, a changed cell or a change in reading
order. Check redaction markers against the original without guessing
obscured text. Treat a partial queue as diagnostic only.

Qualification rechecks older accepted pages where an alternate reader
left a private suggestion. A matching stamp and two matching baselines
can still hide a different reading elsewhere on the page. Review the
suggestion against the source even when neither baseline lost text.
This check does not rerun OCR or change the published generation.

Reconcile `literal_disagreement` and uncovered regions against the entire
original page. A retained transcript preserves prior machine evidence and
can still be wrong. Keep literal and generated results separate. Repeat
strict validation against the expected serving index after resolving the
queue. Keep v1 for rollback.

For an early search comparison, run `migrate_pdf v2 build` once the
source inventory is sealed and the alias points at the serving index.
This creates missing physical page and chunk indexes and can be rerun.
The result reports `qualified: false`. Keep queries on the serving alias
while comparing the candidate directly. Check page coverage, literal
identifiers, citations, relevance and latency before promotion.

Before cutting a runtime candidate, use isolated copies of the sealed
inputs to check both supported branches.

1. Replay failed pages, their successful siblings and all differences
   against both frozen readings. Bind comparisons to the source bytes,
   page and publication. Check headings, ordered labels, table cells
   and identifiers explicitly. Repeated publication and a restart must
   preserve evidence, decisions and terminal failure classifications.
2. Run fresh extraction on representative misses with pinned readers.
   Record separately what is indexed, what is a private suggestion and
   what is generated. A capture replay tests publication logic only.
   Missing or unfamiliar review reasons block unattended qualification.
   A visual-only geometry warning can pass the literal check only when
   the OCR task itself is complete or inapplicable.
3. Probe the physical indexes during build, at convergence and after
   restart. Check grouped matches, page citations and source digests.
   Traverse the first two pages of members on a pinned snapshot and
   repeat with a filter. Compare identifiers and rare body terms against
   the serving version. Inspect losses even if the aggregate improves.
4. Record cold and warm query times separately. Compare Antfly's query
   time with time to response headers, body transfer and total wall time.
   Log the request ID for outliers. For a plain full-text search, Explorer
   discards a stalled HTTP 200 response and retries once after five seconds
   without body progress, within the original deadline. This timer starts
   after headers. It excludes semantic search, graph queries, snapshot
   operations and writes. Keep the serving alias unchanged
   until coverage, review and end-to-end search checks pass.

For a completed legacy PDF with a verified manifest digest and missing
page digests, save its manifest and page baseline first. POST
`{"selection":"page_digests","exact_key":"<source key>"}` to
`/tables/<table>/artifacts/document_units_v2/reprocess`. The server
checks the original bytes and page bindings without calling a reader.
Check the new published generation, page digests and unchanged text before
advancing. Missing manifest evidence needs separate review.

Freeze source writes and catalog changes for the final inventory and cutover.
Attach discovers the single versioned document index (for example,
`full_text_index_v1`) and verifies its count and the sealed records before
creating physical indexes. Versioned PDF qualification and graph reconciliation
check the producer, generation, source URL, PDF digest and page inventory.
Duplicate key checks for large publications use temporary disk space of up to
64 bytes per record for sorted digests. Missing or ambiguous source indexes
block cutover. If an index is pending, wait for publication. A partial stage requires
manual inspection. An interrupted attach can be rerun.

```bash
migrate_pdf v2 attach
migrate_pdf v2 validate --expected-index document_text
./grepstein qualify --pipeline v2 --url "$ANTFLY_URL" --table "$PDF_TABLE" --output v2.json
./grepstein grep --pipeline v2 --url "$ANTFLY_URL" --table "$PDF_TABLE"
# Compare grep-v2.json and grep.json, search results, page order and citations.
migrate_pdf v2 promote --expected-index document_text --idempotency-key promote-v2
```

Use `validate --expected-index` to compare each literal page to the producer
behind the specified index. Promotion repeats this comparison, using v1 for
first creation. A physical baseline such as `document_text_v2` must match its
chunk and unit producers. The report includes `compared_pages`,
`baseline_failed_pages` and `still_failed_pages` when nonzero. Standalone
`qualify` checks one pipeline.

Even with `--coverage available`, a new failed page, missing stamp, lost or
reordered words, changed table cells or a moving generation blocks the
switch. Under `complete`, an attempted read needs a completed OCR task
or an eligible whole-page verification. Footer-only, garbled or fragmentary
transcripts can require verification even when the reader reports completion.
A completed caption cannot resolve partial OCR.

For `v3_preserved` against v1, `available` separates searchable evidence
from machine quality. A known warning, a partial quality task, additional
words or a difference from unqualified v2 can remain in the review queue
when the ordered v1 text, table cells and page identifier survive.
`advisory_literal_pages` counts these pages without granting verification.
`verified_literal_pages` remains reserved for authenticated decisions.
`complete` in the migration report describes extraction coverage. A warning
alone never authorizes switching to a partially built index.

The candidate and both reference generations must stay bound to the same
source. A new OCR failure relative to v1 blocks the switch, even when the
text is unchanged. A terminal failure inherited from v1 may retain native
text when its full evidence checks pass. Missing or unrecognized task
evidence, unsupported comparisons, lost text and changed review decisions
remain blockers. Keep the existing private journal readable during
qualification. Both coverage policies scan current fragment and whole-page decision
keys before and after the walk and checks individual decisions against the
published source and transcript. Run the strict review queue separately
to see outstanding work. No review is written by a migration.

The comparison treats repeated words separately and can flag valid
corrections. Inspect the original, verified transcript and citations before
resolving a difference. A generated description or a pending reviewer
suggestion cannot replace literal evidence. The check bounds each page at
2 MiB. Each worker retains up to 8 MiB of literal data per baseline per
source window, or 16 MiB for the two frozen baselines of v3_preserved.
Only legacy v1 and v2 comparison pages may lack a page hash, and only when
the manifest digest matches the pinned source or the new PDF digest independently
confirms the same generation-pinned, content-addressed GCS object. Missing
digests permit comparison only. Never retain unbound legacy text. Repair missing candidate hashes
before promotion. Keep the old physical indexes for rollback.

The explorer's text alias and unit requests using `index_alias: document_search`
follow the switch. Update pinned grep bindings separately. Graph reconciliation
with `./grepstein graph --pipeline v2 --table "$PDF_TABLE" --url "$ANTFLY_URL"` rewrites shared graph rows and belongs
in a separate maintenance window after qualification. Vector indexes keep their
own bindings. Keep the original indexes for rollback. To restore a queryable
v1 even with known incomplete pages, run the following conditional switch and
revert any separately deployed bindings.

```bash
migrate_pdf v1 restore --expected-index document_text_v2 --idempotency-key rollback-v2
```

Use fresh idempotency keys for distinct changes. Reuse a key only for the same
request. No migration action deletes artifacts or indexes.

### Search generated PDF descriptions

Use `captioning` alongside `ocr` on an inline PDF asset enrichment to produce
independently versioned literal and visual artifacts. The companion name is
`<name>_visuals`. For a standalone caption pipeline use the declared name.
Update each artifact separately. The legacy visual configuration still works.

Choose one reader or vision generator by name or explicit revision. With `granularity: auto`, a reader
uses grounded regions and a generator gives a page description. Use `region`
for grounded output or `page` for a single description. Selection defaults to
`auto`. Use `all` for every eligible page or `explicit` with up to 4,096 sorted,
unique one-based `pages` or up to 256 `regions`. Upgrade all replicas before
using explicit selection. For example, add the following to a grounded recipe.

```json
{"granularity":"region","selection":"explicit","regions":[{"page":12,"bbox":[100,200,900,800]}]}
```

Boxes use displayed-page coordinates from 0 to 1000 with a top-left origin.
Each selected page is read once for captioning. Only fully contained regions
survive filtering. Text in an image can still participate in literal OCR.

For a source's unit children, select the literal artifact, sort by
`_hierarchy.position` and `_id`, and request
`fields: ["text", "visuals:document_units_captions_v1"]`. The server checks both
artifacts under the same read scope. It returns page identity, provenance,
`visual_status` and generated `visuals` separately from literal text. Returned
region boxes are in PDF page points. Missing digests, mismatched geometry or
stale pages prevent attachment. Ordinary literal reads remain available.
The companion lookup walks batches of up to 100 units and rejects starting
ordinals beyond 10,000. Prefer smaller source records for deep navigation.

With a caption collection named `visual`, try
`/api/search?collection=combined:visual&q=drive` in Explorer or add
`--with-captions captions_v1` to the literal PDF `grep` command.
Combined search interleaves the two source rankings, keeping the first
occurrence of each source. It expands up to 20 distinct sources per page
against both indexes and groups evidence by version, PDF digest and original
page. Legacy hits without digests stay separate. Rankings can change during
writes. Candidate validation requires the published digest on each page,
including skipped pages and abstentions.
The public API accepts the same collection selector on `/v1/search` and
`/v1/grep.json`.

Keep literal search on its existing index. Use the `migrate_pdf` helper above
to create a second, independently versioned pipeline. Choose one of these
staging commands per version. The first two resolve the supplied reader pins
at staging time. The third uses a dedicated vision generator.

```bash
migrate_pdf captions_primary stage --caption-model primary --reader-config migration-reader.example.json
migrate_pdf captions_v1 stage --caption-model recovery \
  --recovery-model lightonai/LightOnOCR-3-4B:safetensors@b71010f095dc3735de7ee6b9969bff8f8f50b39a
migrate_pdf captions_gemma stage \
  --caption-model "google/gemma-4-E4B-it:safetensors@${GEMMA_REVISION:?set the immutable model revision}" \
  --caption-tokens 1024
```

Primary and recovery select readers. A named model defaults to a generator.
Use `--caption-executor reader` for another reader. Select `--caption-format
grounding` for native reader grounding, `regions` for prompted boxes, or
`page` for a whole-page description without localized evidence. For example,
to use a hosted image generator with server-configured credentials, pass
`--caption-provider openai --caption-model "$MODEL" --caption-revision "$REVISION" --caption-format page`.
Omit `--caption-revision` for a rolling deployment. If supplied, use a 40- or 64-digit hex revision.
Use the native artifact configuration for providers that require additional
settings such as a project ID. Keep Antfly routing options off external requests.

For remote Antfly inference, supply the matching `--inference-url` and
`--inference-secret` at stage time. Include `--source-connection` for
private sources. Confirm that the endpoint serves the selected pin.
Grepstein renders at 150 dpi within 1600 pixels on the longer edge and
2 megapixels, with one image per batch. The separate output allowance
defaults to 1024 tokens per page and accepts 1–8192.

```bash
migrate_pdf captions_v1 start --batch-size 1 --to-key "${PILOT_LAST_KEY:?set an inclusive bound}"
migrate_pdf captions_v1 advance --job "$JOB_ID"
migrate_pdf captions_v1 status --job "$JOB_ID"
```

Use the returned job ID and repeat advances as for OCR. Inspect descriptions
against the original photos and mixed pages. Check blank, redacted and
table-only controls, unsupported claims, latency and cost. After qualification
and approval, run a full bounded job without key bounds. On the sealed corpus,
run `migrate_pdf captions_v1 attach` and then `migrate_pdf captions_v1 validate`.
Check the captioned, skipped and abstained counts alongside failures.

Add a binding after the existing PDF entry in `GREPSTEIN_COLLECTIONS`, using
the same table. For example, for a table named `docs` use

```json
[
  {"id":"pdf","label":"Documents","table":"docs","profile":"pdf","text_index":"document_search"},
  {"id":"visual","label":"Generated descriptions","table":"docs","profile":"captions","text_index":"document_text_captions_v1"}
]
```

Select `visual` in Explorer, query `/v1/search?collection=visual&q=drive`,
or fetch `/v1/grep.json?collection=visual` for GrepAF. The direct
`./grepstein grep` binding accepts `--pipeline captions_v1`. Default and
`all` searches exclude generated PDF descriptions. Treat these matches as
leads and verify them against the cited page. To change models, qualify
another caption version and switch only the caption binding. Restore the
previous binding to roll back. Caption pipelines cannot promote or restore
the literal alias.

### Inspect suspect transcriptions

The PDF explorer labels each returned citation. Filter by quality, reason
or verification to narrow the displayed records. Counts cover returned
records and cited pages only. Open **Review transcription** to compare the
matching passage with the original PDF. The separate coordinate map shows
up to 128 source rectangles when available. Rotation changes the map only.
Reviewing a page is read-only by default. To allow decisions, create a private
Antfly table for the journal in the same database and set
`GREPSTEIN_REVIEW_TABLE` to its physical name. Keep the journal out of
the collection list. Keep `ANTFLY_API_KEY` read-only and limit it to searchable
collections. Mount a separate `GREPSTEIN_REVIEW_API_KEY` with explicit read
and write grants on the participating PDF corpus and journal tables only.
If omitted, the review endpoint inherits the CLI credential for local use.
The browser sends the reviewer token in `X-Grepstein-Reviewer` so private
Cloud Run can use Authorization independently. Only the server contacts the
database with the writer credential. Page coordinates load on demand and
are limited to the first 128 regions within a 100-page source window. Serve over HTTPS and
set `GREPSTEIN_REVIEWERS` to a JSON object mapping each trusted reviewer's
name to the lowercase SHA-256 hex digest of a distinct random bearer token
(at least 32 characters). Reviewers have access to all configured PDF
collections. Use separate deployments for different trust boundaries.

Open **Review transcription**, enter your token and choose **Load review**.
Check the page, then queue it or publish a list of text fragments with
normalized display rectangles. **Earlier decision** walks the history.
**Withdraw fragments** removes the published human lines. The journal
retains the decision, including the authenticated reviewer, timestamp and
prior event. Keep its retention and access policy consistent with the PDFs.
No action marks a whole page verified.

The same bearer-authenticated endpoint accepts GET and POST at
`/api/reviews?collection=pdf&id=DOCUMENT&page=ORIGINAL_PAGE`. Read
`version`, `row_version` and `decision.event` first. Pass the event as
`previous` (empty for the first decision). Use `action` of `queue`,
`publish` or `withdraw`, with `fragments` like
`[{"text":"S/N 1234","bbox":[0.1,0.2,0.7,0.3]}]` for publication and
`[]` otherwise. Use GET with `event` for history or `queue=1` with the
returned `cursor` for up to 50 queued pages. Reload after a conflict.
A pending commit requires observation before any retry.

#### Verify the complete indexed page

For a footer-only candidate, the private comparison shows possible text above
the bottom tenth of the image when the saved page includes pinned detector
evidence. It lists up to eight locations in image pixels and counts all
matching boxes. Inspect the entire original even when every detection falls
in the bottom margin. Missing evidence, empty detections and malformed boxes
provide no hint. Opening the comparison runs no inference and grants no
verification. The reviewer decision remains bound to the published page.
For a failed page or a completed page flagged for review, **Use full-page
suggestion as draft** requires an exact v1 match and a valid page stamp.
A contact sheet can also supply a draft when its cells, heading and stamp
match the original grid. The editor leaves synthetic image cells empty.
Check every visible word, mark and any extra PDF text against the original.
Crops and other readings remain visible for comparison only. Loading a draft
never publishes or verifies the page.

Use **Review full v2 transcript** or **Review full v3 transcript** on a
flagged page. Compare every line, identifier and table cell with the
original. If the entire published transcript is accurate, choose **I
verified the entire transcript**. **Revoke verification** retracts that
decision. Leave omissions unverified. Correct the candidate and review its
new generation. A caption or a separately published fragment cannot supply
missing indexed text.

For the private API, append `&pipeline=v3_preserved`, `&pipeline=v3` or `&pipeline=v2` to the review
URL. GET returns the literal `text` and a `verification` object. Echo the
object unchanged with `action` set to `verify` or `revoke` and the usual
source and previous-decision guards. Do not submit fragments. The server
rechecks the published window, generation and transcript. Verification
has its own history and never rewrites a PDF row or machine task status.
A changed source, generation, manifest, transcript or fragment decision
requires a new verification. The admin service uses `GREPSTEIN_OPERATOR_KEY`
for raw manifests when configured. Ordinary page queries use read access.

Set `GREPSTEIN_REVIEW_TABLE` to the same private journal on the qualification
runner. Its existing CLI credential needs read access to that table. Freeze
review edits and reprocessing during final validation and alias promotion.
`verified_literal_pages` counts explicit decisions applied to quality flags
or partial OCR. Machine quality counts remain visible. A missing journal,
stale or revoked decision cannot clear a flag. When a refreshed transcript
no longer has a machine warning, Admin can reopen the page for a fresh
decision if an earlier verification or published fragment exists. A
`review_state` entry requires checking the current generation. The decision never waives
failed extraction, a broken source binding or invalid structural evidence.

To open a private qualification queue entry, select its generation
(`v2`, `v3` or `v3_preserved`), enter the document ID and original page,
then choose **Open review page**. You can compare against `v1`, but
whole-page verification is unavailable for that baseline.
This works even for a machine-accepted page that differs from a frozen
reading. Load the current transcript before acting on an older queue.

For a `footer_only` photo, check the stamp and look for other readable
text anywhere on the page, including labels, signs and handwriting.
If only the stamp is legible, the matching stamp is a complete transcript.
Keep visual descriptions in the separate caption.

For a failed page, open **Review full v3_preserved transcript** on the
listed original page. Compare the retained text, both frozen readings and
any recovery suggestions against the whole original. When words are missing,
publish the complete corrected transcript. For an exact transcript of a
fully legible page, choose **Keep visible text · complete**. If the remainder
is visibly redacted or obscured, choose the matching **Keep visible text**
action. These actions retain the exact bytes, including whitespace. Leave ambiguous pages open. Never reconstruct hidden
content. A solid panel hint only helps locate candidates.

Each action records a private decision and republishes one transcript without
inference. Reload after indexing. Other failed pages in that window still
need their own repair. Verify the republished generation separately.
While the window is incomplete, you can verify a readable page only if
every failed page also failed in v1 and retains the same literal bytes
without a conflicting review. You cannot edit the readable page until
the failed pages are repaired. Verification applies only to the page
and generation you inspected.

The private queue preserves `failed_ocr` and adds `solid_panel: true` for
candidates. Compare `failed_solid_panel_candidates` with
`pending_literal_verification_pages` and the verified disposition counts
`reviewer_confirmed_pages`, `reviewer_redacted_pages`, `reviewer_obscured_pages` and
`reviewer_transcribed_failures`. A page may have multiple queue entries.

For `v3_preserved`, use `v1_issue` to triage differences from the serving
baseline. `new_ocr_failures` excludes inherited failures.
`v1_evidence_issues` counts literal regressions and comparisons that
could not establish preservation. These can overlap. Use
`v1_affected_pages` for the distinct total across both groups.
A quality warning alone does not add to this total. The queue reports
evidence to investigate and cannot authorize promotion.

For **Review full v3_preserved transcript**, compare the candidate, v1
and v2 against the original page. The two frozen readings are visible only
in the private review interface. To correct a mistake, revoke an existing
verification first, edit the complete page and choose **Publish corrected
transcript**. Preserve the visible page stamp, published fragments, table
structure and redactions. Wait for indexing, reload, and verify the entire
new generation. If it differs from either reading, explicitly confirm the
differences. Human verification can resolve an incorrect historical
reading. It never edits the frozen producer.

**Optional AI verification for preserved v3.** Human review remains the
default. Keep the private advisor’s suggestions separate from verification.
A delegated reviewer must compare the entire visible original with the
current transcript and both frozen readings. Leave incomplete, ambiguous
and conflicting readings pending. Never reconstruct a covered field.

On a private reviewer endpoint, set `GREPSTEIN_AI_REVIEWERS` to a JSON map
of reviewer names to SHA-256 token digests. Use unique names and tokens
of at least 32 random bytes, separate from human credentials. The reviewer
name is an operator-assigned identity. It does not prove model lineage.
Keep bearer credentials off public and IAP services. An AI token can
record a decision and retract its own decision. It cannot change text,
publish fragments, call an advisor or issue human verification.

Use the same page GET and POST for `v3_preserved`. Send `verify_ai` with
the unchanged `verification`, `version`, `row_version`, `previous` from
`decision.event`, and `previous_ai` from `ai_decision.event` (empty when
absent). Set `acknowledge_difference` only when `verification.change` is
present. Read back `ai_verified` and the reviewer in `ai_decision`.
A human can use **Revoke AI review** or submit `revoke_ai` with the same
guards and no acknowledgment. Revocation blocks another AI decision on
that binding. A human can still review the transcript.

The journal uses a separate AI head and immutable events. Previous
versions ignore these heads. Human decisions take precedence. Changes to
the source, generation, correction, fragments or comparison evidence
invalidate the AI decision. It can never clear a failed extraction.
For an operator-approved qualification run, set
`GREPSTEIN_TRUSTED_AI_REVIEWERS='["review-bot"]'` only on the process
running qualification. Use the same list for validation and promotion
if authorized. Omitting it ignores AI decisions. The queue footer counts
`ai_verified_literal_pages` separately from `verified_literal_pages`.
Neither AI decisions nor the trust list set a human verification flag.

An `unverified_text_layer` flag means the visible scan may disagree with
its invisible text. Check dates, identifiers and addresses even if both
frozen readings agree. Qualification checks older publications using their
saved native diagnostics, including pages that retained PDF text after a
completed reader call. A visible stamp or a caption cannot confirm the
other text on the scan. A correction preserves the OCR attempt count,
including zero. Publish or discard edits before verifying the indexed text.

For fresh `v3_preserved` processing, eligible hidden layers can cost one
additional full-page grounding read. Antfly preserves the PDF text and
citation spans. Only a matching independent literal can produce an
`embedded_text_proof`. Qualification checks the page, PDF, text, pinned
reader and grounding receipt together. A matching receipt only resolves
the hidden-layer flag. Check every other hold, including a difference
with either frozen generation. Inspecting a saved publication does not
initiate inference or grant human verification. An old publication
without proof still needs review or explicit fresh processing.

`literal_comparison_unsupported` means the comparator could not safely
interpret a transcript. Strict review keeps this warning even when all
three strings match. For `v3_preserved` against v1, `available` also accepts
identical native PDF text without structural markup, or numbered prose
such as `<No. 14A>` with identical ordered tokens and only spacing changes.
These checks never verify a page or clear a failed read. An unresolved
table comparison still blocks the switch. A loss against the other reference retains
its own regression flag. Only standalone synthetic image markers from
completed legacy OCR are omitted when building the comparison text.

The private API accepts `action: "correct"` and a complete `transcript`
with the same preview, row version and previous-event guards. A single
transaction records the authenticated reviewer and submits a page repair
through `_artifacts.document_units_v3_preserved`. The seed carries the
replacement text and an opaque event digest. The source row and its version
stay unchanged. Keep artifact writes restricted to the reviewer service
and trusted operators. Do not put reviewer identity or notes in the transcript.
A pending refresh, a missing event or changed evidence blocks qualification.
If a newer generation has displaced a correction, the editor shows the
previous transcript separately. Check it against the original and either
submit a new correction or explicitly confirm the current reading with
`acknowledge_displaced: true`. This does not waive the separate check
against both frozen readings.
When `verification.change` is present, a verify request must set
`acknowledge_difference` to true. All verification requests bind the
published generation and both readings. A new generation requires
rechecking the other flagged pages in that source window too.

The private admin defaults to the existing v2 publication jobs. To target
the new candidate, configure `GREPSTEIN_PUBLICATION_PIPELINE=v3_preserved`
on admin and the dedicated `grepstein-v3-preserved-<action>` Cloud Run
jobs. Each job needs its matching `GREPSTEIN_JOB` action, sealed state
and a credential with read access to the private journal. Configure
`GREPSTEIN_REVIEW_TABLE` on the job too. A mismatched job identity fails
closed. The dedicated v3 jobs run attach, validate and promote with
`--coverage available` against v1. The CLI defaults to `complete`.
Promotion expects the v1 index. Restore expects the preserved
index and returns to v1. Keep v1 indexes available throughout.

Fragment publication uses the same revision-specific `ocr_reviews` field as the
reviewed grep binding above. It does not replace machine text or add a
native index. With the journal configured, replacement loads reconcile
decisions after the load checkpoint. For out-of-band replacements run
`grepstein replay-reviews -url URL -table TABLE` to inspect and repeat
with `-apply` to restore projections. Replay walks batches of 16 current
decisions, skips changed versions and unmanaged annotations, and guards
both the source and decision versions. A journal is scoped to a physical
table name. Keep the old journal when migrating to a new table name.

See [selective repair](../../docs/design/derived-documents/reprocess-diagnostics.md#inspect-and-repair-suspect-ocr)
for the read-only estimate, job controls and publication checks. For Grepstein
keep 0.8B and 4B pinned, use model-input rendering and cap each item at 8192
tokens. Qualify changed recipes beside the current producer before switching.

Run `python3 check_ocr_pilot.py IMAGE RESPONSE --reference-content LABELS.json`
for a private single-image read. Include the image SHA-256 in the response
document source and in the reviewed labels. Example labels follow.

```json
{"image_sha256":"<64 lowercase hex characters>","source_generation":"123","reviewer":"<independent reviewer>","transcript":"S/N A100","identifiers":["A100"],"barcodes":["A100"]}
```

Supply independently decoded barcode values only when visible text must
match them. Keep originals and labels private. The command emits counts and
fails for any literal difference or barcode conflict. Also run the existing
grid checks. Sample prior successes alongside failures. Block expansion on
any lost text, identifier mismatch, missing redaction, grid regression,
unexpected read on a blank control or budget overrun. Record model calls,
peak memory and latency against the serving generation before promotion.

### Passage evidence and paging

Text search scopes phrases, AND, OR, NOT and trailing prefix stars to one
passage. A match may include `_highlights.text` with a UTF-8 byte offset
in `_source.text` and half-open byte spans relative to the fragment. Render
plain text when absent, including semantic results and older servers.

Pages 1–50 share 20 results across independently ranked collections. Unused
slots go to other collections. Follow `has_more` for the next page. Later
multi-collection pages probe the preceding source IDs without loading their
passages. Paging reflects current data and can shift during indexing.

### Search a PDF candidate with known OCR gaps

The default migration requires complete coverage. To evaluate a candidate
with terminal OCR failures that retain verified native text, use the
migration helper above and inspect the returned counts.

~~~bash
migrate_pdf v2 attach --coverage available
# After both candidate indexes catch up
migrate_pdf v2 validate --coverage available --expected-index document_text
# Check the preserved candidate against serving v1 with the same private journal.
migrate_pdf v3_preserved validate --coverage available --expected-index document_text
~~~

Only repeat the flag on promotion after reviewing the gaps and comparing
the two generations. Keep the expected index and idempotency key. A partial
publication still reports incomplete coverage. Caption and export checks
remain strict.

The native grep client accepts --allow-incomplete for stable partial scans.
Exit 1 then means no match in the available evidence. Keep the JSON coverage
events with any saved search. See [PDF page evidence](../../docs/design/pdf-page-evidence.md)
for retry eligibility, page task status and rollback.
