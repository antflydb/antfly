# GLiNER2.5 Boundary Runtime Qualification

This document is the reviewed release record for the GLiNER2.5 boundary
architecture (`zig/pkg/inference/src/models/gliner_boundary.zig`,
`gliner_boundary_qualification.zig`). PR #720 landed the boundary decoder,
pipeline, and closed qualification policy with the production table
deliberately empty and `runtime_available = false`, so `POST /ai/v1/extract`
and `antfly inference pull` withheld the `extract` task for every boundary
checkpoint until a specific artifact was reviewed. This document records the
first such review.

For request examples and supported options by model, see the
[GLiNER2.5 extraction table](../../../../../docs/guides/inference.mdx#gliner25-extraction-options-by-model).
The base single-window profile (`fastino_gliner25_base_v1_features`) uses
flat overlap. The separate FP32 `base_overlap_allow_features` profile
requires plain entities, one window, automatic decoding, whitespace splitting
and `unicode_codepoints` offsets. Confidence and spans are optional.
Features from separate qualification rows cannot be combined.

See [GLINER25_FAMILY.md](GLINER25_FAMILY.md) for the multilingual boundary
artifacts and the ModernBERT Decide-1B architecture, tokenizer contracts,
backend limits, and reproducible family checks.

## Runtime capacity and measured coverage

Boundary serving separates supported artifacts, backends and features from
measured geometry. The `LengthContract` ranges below record test coverage; they
are not runtime context ceilings or minimum request sizes. The evidence-only
`Gate` continues to check them for qualification receipts. Serving uses
`Admission` to verify the exact consumed artifact, backend and complete request
feature union, then plans exact model and resource requirements before inference.

The pinned base model supports **4096 body words**, including any separate
synthetic terminal word and excluding synthetic enum-prefix words. The default
processor/encoder ceiling is **16384 encoded prompt tokens**, including schema,
enum prefixes and body subwords. These are different units. DeBERTa's relative
position buckets do not impose a 512-token context ceiling; ModernBERT's declared
position extent does constrain its encoded sequence. Explicit processor, device,
attention-work, document and output budgets still apply and can refuse a request
before inference. Published `boundary_runtime` values are default upper bounds,
not a guarantee that every schema/shape fits every device budget.

For windows using the full word limit, set `long_document.window_words` to `4096`; the default
remains `1024` for throughput. Windows include schema cost in exact tokenization
and shrink only when the real encoded prompt capacity requires it. Fitting uses
exact per-word token costs and prefix sums to select the largest fitting uniform
word budget. Changing width moves window boundaries, so fitting checks candidates
without assuming token counts are monotonic. The requested ceiling is prepared
once when it fits; otherwise at most 4,096 candidate widths use indexed source
geometry, without retokenizing the document for each candidate. Fitting preserves
overlap/global offsets and never silently truncates input. A synthetic terminal period can also exceed
the encoded-fragment byte limit; this window-dependent refusal participates in
fitting. The invariant schema prompt is validated before fitting costs are
indexed. Exhausting candidate widths preserves the original processor refusal.
The [fragment-fitting follow-up receipt](../../../../bench/baselines/gliner-fragment-fitting-20261103.json)
records 62 passing Debug checks, including the pinned tokenizer at the default
fragment limit, cache reuse and allocation-failure cleanup.
Physical window groups shrink independently
when aggregate batch work or memory limits require it. Workspace planning and
execution use the same preparation and group admission paths.

Pull metadata retains `qualified_limits.profiles` as measured coverage and marks
its role explicitly with `boundary_profiles_role`. `boundary_runtime` separately
reports the model body-word bound and default encoded-token ceiling. SDKs already
represent this metadata as an open object, so no SDK API change is required.

### Full-context execution check (2026-11-02)

Focused Debug validation passed 49 tests, with three skips (CUDA unavailable and
the small-model directory environment unset). The installed pinned base model completed real
Metal inference with all 4096 body words (4105 prompt tokens), and independently
with 16381 of 16384 prompt tokens in one window under the default work budget.
A tokenizer-only check with an explicitly larger work budget fitted a larger
synthetic document to three windows with 37470 total tokens.
Native/Metal pinned window parity, the base checkpoint's ten upstream pipeline
reference cases, metadata, cancellation, declared-budget and allocation-failure
checks passed. These checks establish execution/admission at the boundaries and
preserve existing reference parity; they do not establish long-context extraction
accuracy or optimized throughput.

From `zig/`, set `ANTFLY_GLINER25_BASE_MODEL_DIR` and
`ANTFLY_GLINER_WINDOW_MODEL_DIR` to the installed pinned base artifact, then run:

```sh
ZIG_GLOBAL_CACHE_DIR="$PWD/../.zig-cache/global" zig build inference-test \
  -Doptimize=debug -j1 --cache-dir ../.zig-cache \
  '-Dtest-filter=boundary qualification' \
  '-Dtest-filter=extractors.gliner_boundary_long_executor.test.' \
  '-Dtest-filter=gliner boundary pipeline Python parity pinned base' \
  '-Dtest-filter=qualified limits JSON' \
  '-Dtest-filter=boundary full context learned Metal' \
  '-Dtest-filter=GLiNER bounded window composition'
```

### Prepared windows and physical work budgets (2026-11-03)

Long-document preparation retains tokenized windows in a request-local store.
Fitting, geometry admission, workspace sizing and execution reuse those samples;
physical batches are repacked against the current device/encoder limits without
repeating tokenizer work. Geometry keys include artifact/tokenizer identity,
schema, content and processor/window limits. Decoder/output-budget changes reuse
the samples while recomputing the semantic plan fingerprint and rebinding live
control/validator callbacks. No store survives its request. Default bounds are
32 MiB per retained window cache and 64 MiB across the request, including fitting
trials and retained geometry; the enclosing request heap remains the outer bound.

Prompt-token reporting remains the logical sum of window prompts. Admission now
charges padded physical batch tokens and attention elements across all layers.
Backing-OOM retries count against both budgets, and subdivisions stay within the
original admitted group boundaries. Declared evidence-budget exhaustion reports
its memory-limit error without speculative smaller-group retries.

At `2dc7086a03`, Debug validation passed **71 tests locally (4 skips)** and **65 CUDA tests
on glowworm's NVIDIA GB10 (no skips)**. Both Metal and CUDA completed the full
4096-body-word boundary and a 16381/16384-token prompt under the default work
budget. Pinned CUDA parity covered window groups of 1/2/4 and an injected backing
allocation failure. An additional CUDA check verified increased retry charges,
unchanged logical prompt usage and refusal when the original quota cannot cover
those extra attempts. Repacking, physical budgets, semantic identity rebinding and
all-allocation-failure cleanup checks passed.

A real-tokenizer preparation-only benchmark measured three geometry passes per
request, alternating reuse disabled/enabled in ABBA order. Timing includes final
request-store teardown on both paths; tokenizer/config loading, JSON/schema
parsing and model execution are excluded. Two requests per mode
totaled 410.751/144.068 ms locally (**2.85x**) and 335.414/119.950 ms on glowworm
(**2.80x**). This compares the request store disabled/enabled in the same Debug
implementation; it is not an old-head comparison or an end-to-end inference
throughput claim. The public synthetic inputs, model pins, raw measurements and
tested runtime-source hashes are recorded in
[`gliner-preparation-reuse-20261103.json`](../../../../bench/baselines/gliner-preparation-reuse-20261103.json).

To reproduce, extend the preceding focused command with
`'-Dtest-filter=boundary preparation'`,
`'-Dtest-filter=pipelines.gliner_boundary_processor.test.'` and
`'-Dtest-filter=pipelines.gliner_boundary_long_document.test.'`, and set
`ANTFLY_GLINER_PREPARATION_BENCH=1`. On CUDA, add `-Dcuda=true`; select
`boundary full context learned CUDA` and
`GLiNER bounded window composition pinned CUDA` for the learned checks. The
receipt lists the exact scope and skip reasons; aggregate repository CI remains
separate.

### Exact fitting and complete-request diagnostic (2026-11-03)

Window fitting now selects the largest valid uniform width using exact word-cost
prefix sums and indexed terminal geometry. The former binary search could reject
valid requests because changing width moves the partition boundaries. Regressions
cover the reproduced width-12/width-10 case, exhaustive tokenized partitions,
Unicode and both splitters, bounded tokenizer calls at a 4096-word ceiling, and
all fitting allocation failures. The native OOM retry test now injects failure
inside the learned encoder instead of relying on a platform-dependent whole-request
6 MiB cap; retry completion passes on macOS and Linux.

Fresh checks passed native/Metal/CUDA window parity and the 4096-body-word and
16381/16384-token learned boundaries. The extracting suite passed all 37 tests.
The [source-pinned receipt](../../../../bench/baselines/gliner-token-fitting-20261103.json)
records the main suites, environment failures and successful reruns separately.

A supplemental warm **in-process CUDA** comparison used the same Debug/reference
implementation with preparation reuse disabled/enabled. After warming both modes,
eight ABBA rounds measured 16 requests per mode and produced identical responses.
Median latency fell from **146.6 to 104.7 ms**, and nearest-rank p95 from
**147.6 to 105.4 ms** (about **1.40x** requests per unit time). Timing includes
workspace/qualification planning, inference, global decoding, serialization and
preparation-store teardown. Model/tokenizer loading, input JSON/schema parsing,
HTTP transport/server queues and returned-response disposal are excluded. This
is a shared-host diagnostic, not optimized HTTP-service throughput or an
old-commit comparison.

To reproduce on CUDA, set `ANTFLY_GLINER25_BASE_MODEL_DIR` to the pinned base
artifact and `ANTFLY_GLINER_E2E_BENCH=1`, then run `inference-test -Dcuda=true
-Doptimize=debug` with `'-Dtest-filter=boundary end-to-end CUDA benchmark'`.
The benchmark is opt-in; its ordinary test run skips it.

### Native head admission

Native and browser group planning now checks the head's cumulative intermediate
charges and shared-pool scratch limits before encoder dispatch. When a group is
too large, batch size shrinks while each window retains its full context. Single
native inputs use the same scalar head planner. A cached preparation rechecks the
current head limits on every admission.

The native base-model regression admits four 4096-word windows as two groups of
two. Each admitted head group charges 221,478,338 bytes against the unchanged
256 MiB limit. The planner covers optional content, record, count and abstention
outputs. Planning and execution share checked byte charging, and Debug learned
execution asserts that planned and actual charges agree.

The [native head admission receipt](../../../../bench/baselines/gliner-native-head-admission-20261103.json)
records **67 passing Debug checks with no skips**. Real published head weights
completed a two-by-4096-word forward at the exact planned budget; zero pooled
states isolate head execution from the encoder. All 16 optional-head combinations
and pinned base all-task pipeline parity passed. The no-model-read regression
also proves that impossible head caps fail before encoder dispatch. GPU execution
and throughput were not remeasured for this native admission change.

### Complete native pipeline and HTTP qualification

Real-weight native Debug execution now covers the encoder, shared head and
decoder together at 4096 body words (4105 prompt tokens), at four full-word
windows (16440 logical prompt tokens), and at 16381 of 16384 encoded tokens in
one window. All six selected checks passed without skips, including projection
parity, allocation-failure cleanup and pinned all-task parity. The three learned
cases share the serving path's unchanged 512 MiB live-heap bound; their measured
peaks were 186167928, 384021726 and 517336416 bytes respectively.

The encoded-token HTTP check initially exposed a real native heap refusal.
Native DeBERTa now projects unique relative-position buckets for long inputs,
expands their results into the existing attention layout, and releases content
and relative projections after synchronous attention. Attention output is freed
after its output projection, before the FFN. This removes overlapping phase
lifetimes without increasing the request heap or the model/work limits. Device
backends retain their command-frame lifetimes.

With the pinned base model installed, select the word/window checks separately
from the more expensive encoded-token boundary:

```sh
ANTFLY_GLINER25_BASE_MODEL_DIR=/path/to/gliner2.5-base-v1 \
VECLIB_MAXIMUM_THREADS=2 \
ZIG_GLOBAL_CACHE_DIR="$PWD/../.zig-cache/global" zig build inference-test \
  -Doptimize=debug -j1 --cache-dir ../.zig-cache \
  '-Dtest-filter=boundary full context learned native base word capacity' \
  '-Dtest-filter=boundary full context learned native grouped words'
```

The explicit `scripts/gliner25/qualify_context_http.py` command checks encoded
capacity through an already-running loopback HTTP service. It measures dense
and filler word token costs using small requests, fills exactly 16384 tokens, and
requires a single window, exact reported token usage and valid source spans.
It does not measure long-context extraction accuracy:

```sh
python3 pkg/inference/scripts/gliner25/qualify_context_http.py \
  --endpoint http://127.0.0.1:18776/ai/v1/extract --output context-report.json
```

`benchmark_linux_cpu_http.py --concurrency 4` adds synchronized client bursts to
the paired warm HTTP comparison. Burst timing starts when all clients are ready
and ends at the last response body. Every client captures its body and timestamp
before any response parsing or oracle comparison begins; all checks finish
before the next arm starts. Reports retain individual client latencies, burst
throughput, paired confidence intervals and per-round host load. Every response
is checked against the pinned oracle, and binaries/model files are hashed before
and after measurement. The four-client profile provisions the same 4 GiB
aggregate scratch allowance on both services (`--scratch-budget-mb 4096`); the
initial baseline trial exhausted its default 1 GiB allowance. Per-request model,
head and work limits remain unchanged.

The [2026-11-03 local qualification receipt](../../../../bench/baselines/gliner-native-http-20261103/summary.json)
records the fixed native service accepting exactly 16384 prompt tokens in one
window with the unchanged 512 MiB request heap. Performance qualification remains
partial. Some paired confidence intervals do not establish the declared 5%
median-cost bound, and one short-request phase showed a large slowdown that was
not consistently reproduced. Changing host/runtime state remains an unresolved
confounder. These shared-host measurements do not establish production tail
latency or long-context extraction accuracy, and aggregate CI remains outstanding.
The earlier concurrent timings are preserved as superseded evidence because
validation could delay other clients' timestamps. The full-word four-client run
failed after seven complete pairs with live-host-memory admission refusal.
The corrected harness completed 100 pairs each for four-client short and
reference-window requests. Their candidate/baseline median ratios were 0.9867
(95% interval 0.9580–0.9958) and 1.0050 (0.9814–1.0264), meeting the declared
1.05 upper-bound criterion. The same campaign then failed during composed
windows after 53 complete pairs: live-host admission refused a fourth 512 MiB
reservation. The server/model artifacts and cases were verified unchanged after
failure. Composed-window and full-word concurrency qualification remain open.

## Current status

| Artifact | Backbone | Precision | Backend | Status |
| --- | --- | --- | --- | --- |
| `fastino/gliner2.5-base-v1` (rev `72ac19b486cd4557424c8d61114e7530c243e9b0`) | base | fp32 (safetensors) | native | Qualified (single-window) |
| `fastino/gliner2.5-base-v1` (rev `72ac19b486cd4557424c8d61114e7530c243e9b0`) | base | fp32 (safetensors) | metal | Qualified (single-window) |
| `fastino/gliner2.5-base-v1` (rev `72ac19b486cd4557424c8d61114e7530c243e9b0`) | base | fp32 (safetensors) | native | Qualified (long-document windowing, up to 182,000 document bytes; see [geometry evidence](#long-document-geometry-evidence)) |
| `fastino/gliner2.5-base-v1` (rev `72ac19b486cd4557424c8d61114e7530c243e9b0`) | base | fp32 (safetensors) | metal | Qualified (long-document windowing, up to 182,000 document bytes; see [geometry evidence](#long-document-geometry-evidence)) |
| `fastino/gliner2.5-small-v1` | small | any | any | Not reviewed |
| `fastino/gliner2.5-multi-v1` (rev `2ca71aafb3446d9014e1c55c7ff51c9bc7209c47`) | multi | fp32 | native, metal | Qualified measured single-window family profiles; see [family record](GLINER25_FAMILY.md) |
| `fastino/GLiNER2.5-multi-Decide` (rev `a35a0cd3b7a0f00f2effc576f454cd48fa98aa5f`) | multi | fp32 | native, metal | Qualified measured single-window extraction and public Decide profiles; see [family record](GLINER25_FAMILY.md) |
| `fastino/gliner2.5-base-v1` (converted via `gliner25-convert`, same rev) | base | fp16_encoder | native, metal | Qualified (single-window -- section 15) and Qualified (long-document, up to the same 182,000-byte bound as fp32 -- section 15 follow-up); root-caused as fp16 weight-rounding noise (no code defect), plus a real (also root-caused, not a defect) cross-window merge-tie-break effect for long documents. Reviewed tolerances: `7.5e-4` (single-window), `2.5e-3` (long-document). **fp32 remains the default**: on Metal, fp16 is measured ~2.9x SLOWER than fp32 for the corpus-shaped long-document workload (0.94 vs 2.72 sections/s, section 15 follow-up) (root cause: fp16 is excluded from the Metal resident-weight `optimized_v2` fast path by design) |
| `fastino/gliner2.5-base-v1` (rev `54785d51df8d86a0d8f2eb212fec15871aad2c4d`) | base | fp32 (safetensors) | native, metal | Same six fp32 profiles as the original revision; see [wrapper evidence](#transformers-configuration-wrapper-2026-10-08) |
| Any other digest, revision, or precision of `gliner2.5-base-v1` | base | any | any | Not reviewed |

`gliner_boundary.runtime_available` is now `true`, and
`gliner_boundary_qualification.zig`'s production table carries the eight
original base rows (fp32 and fp16_encoder, each single-window and long-document,
each reviewed for native and Metal -- section 15), plus separate exact-byte
multilingual profiles recorded in [GLINER25_FAMILY.md](GLINER25_FAMILY.md),
and six fp32 rows for the Transformers wrapper described below.
Everything else --
including a re-downloaded `gliner2.5-base-v1` whose upstream revision
changes, or a quantized/GGUF conversion of it -- still fails closed with
`error.UnsupportedGlinerBoundaryRuntime` at request time, and pull-time
manifest synthesis still withholds the `extract` task for it (see
"Two-tier gate" below).

### Transformers configuration wrapper (2026-10-08)

Revision `54785d51df8d86a0d8f2eb212fec15871aad2c4d` of
`fastino/gliner2.5-base-v1` is also admitted with the same native and Metal
fp32 profiles, including single-window, long-document and composed-window
extraction. It changes only `config.json`: `model_type` is `gliner2`,
`architectures` is `["Gliner2ForSchemaExtraction"]`, and `encoder_config`
is an inline copy of `encoder_config/config.json`. The parser requires the
inline declaration to match the sidecar, independently of object key order
and equivalent numeric encodings such as `0` and `0.0`. Comparison rejects
nesting deeper than 64 levels so unreviewed metadata cannot exhaust the
process stack.
The new config is 4,103 bytes with SHA-256
`d6b515c21ae2100c12267fb42a3f02c1e99ad87580366aebedb161efd74441c7`.

The weight and other three sidecar identities are unchanged. The checked-in
`testdata/gliner25/models/base/config_transformers.json` fixture produces
exactly the same typed execution config as the original. The test
`gliner boundary pipeline Python parity Transformers base wrapper all inference tasks`
runs the ten existing pinned Python reference cases with this wrapper and
the unchanged real weights (`ANTFLY_GLINER25_BASE_MODEL_DIR`). From `zig/`,
run `zig build inference-test -Doptimize=ReleaseFast -Dtest-filter=boundary`
with that variable pointing to the original reviewed model directory. Qualification
adds an exact artifact identity and preserves every original profile's
backend, features and length bounds. Future config or weight changes remain
unqualified until reviewed; this is not a wildcard for Transformers models.

For a reproducible pull of this wrapper, use:

```sh
antfly inference pull "fastino/gliner2.5-base-v1:safetensors@54785d51df8d86a0d8f2eb212fec15871aad2c4d"
```
The original `72ac19b486cd4557424c8d61114e7530c243e9b0` revision remains supported.

## Two-tier gate

Advertisement and execution are enforced independently, on purpose:

1. **Pull-time advertisement** (`zig/pkg/inference/src/registry/registry.zig`,
   `boundaryIdentityIsQualified`): after a `boundary`-architecture pull
   finishes staging, this hashes the actual downloaded `model.safetensors`
   once and checks it, together with the four sidecar digests and backbone,
   against the production table (`gliner_boundary_qualification.hasQualifiedIdentity`).
   Only then does manifest synthesis emit `"tasks":["extract"]` and derive
   capabilities (`extraction`, `classification` always; `relations` and
   `records` from the artifact's own `config.json` `boundary_head.enable_relations`
   / `enable_records`). This never runs on the per-request listing path --
   `ModelManifest.hasSupportedGlinerRuntime()` stays permanently `false` for
   boundary architecture there, by design (see its doc comment).
2. **Request-time execution** (`zig/pkg/inference/src/extractors/gliner_boundary_qualification.zig`'s
   `Admission`): extraction revalidates the exact consumed artifact and backend
   against a row supporting the complete feature union. Exact tokenization and
   processor/encoder/device planning enforce model capacity and configured
   resource budgets before learned work. Unknown digests/backends and unsupported
   feature combinations remain refused. Historical measured geometry is checked
   separately by the evidence-only `Gate`.

Nothing in this design lets `runtime_available` or an empty-vs-nonempty
production table "leak" execution permission to an unreviewed artifact:
adding a row only ever narrows down to those exact bytes.

## Reviewed contract

This section is the current contract the production rows in
`models/gliner_boundary_qualification.zig` encode. The dated measurements
behind it are in the [qualification evidence history](../../../../../docs/design/inference/history/gliner2/gliner25-base-qualification-2026-09.md).

### Production rows

| Row | Features | `LengthContract` |
| --- | --- | --- |
| `fastino_gliner25_base_v1_lengths` (single-window; fp32 and `fp16_encoder`) | `fastino_gliner25_base_v1_features` (`.single_window`) | `request_items=[1,1] document_bytes=[1,610] document_words=[1,112] window_count=[1,1] window_words=[2,112] padded_sequence_tokens=[14,218]` |
| `fastino_gliner25_base_v1_long_document_lengths` (fp32 and `fp16_encoder`) | `entities, relations, word_whitespace, overlap_flat, offset_utf8, decoder_auto, long_document, record_identity_occurrence, confidence, spans` | `request_items=[1,1] document_bytes=[1,182000] document_words=[1,28275] window_count=[1,29] window_words=[2,4096] padded_sequence_tokens=[103,5708]` |

Each row exists once per reviewed backend (native and Metal). Rules that
follow from how these bounds were measured:

- Bounds are the exact observed range of a measurement, never an
  extrapolation. Widening one requires new measurement through the geometry
  tests in `extractors/gliner_boundary_qualification.zig`, which tokenize and
  plan real documents (no model weights) against the dogfood schema.
- Bounds are schema-shape-specific. The schema's entity/relation vocabulary
  is encoded ahead of the document, so a narrower schema can produce a
  `padded_sequence_tokens` value below a measured row's floor. That is outside
  that row's evidence coverage; it is not a serving refusal. Rows were measured with `examples/antfly-docs-knowledge-base`'s
  11-entity/6-relation schema.
- The single-window and long-document rows require disjoint features
  (`.single_window` vs `.long_document`), so neither can borrow the other's
  bounds.
- Geometry depends only on the tokenizer and schema, so `fp16_encoder` rows
  reuse the fp32 `LengthContract`s unchanged (re-measured byte-for-byte
  against the converted bundle).
- The corpus floor (`document_bytes >= 1`) covers `examples/antfly-docs-knowledge-base`'s
  smallest real section (`zig/SCHEMA.md`'s 20-byte "Related Docs" after link
  stripping) and a one-character document.

### Metal request batches

The exact FP32 base artifacts (original and Transformers wrapper) and
multilingual-v1 profiles have separate Metal single-window rows for 2–8 input
items. They preserve every existing per-item feature and geometry bound.
Multilingual feature profiles remain independent; batching does not admit a
union of otherwise incompatible profiles. Reduced precision, Multi-Decide,
and multi-item long-document requests retain their existing qualification.

Compatible consecutive items share a padded encoder/head pass and retain
their original output order. Different execution options start another
physical group. Token and aggregate-work ceilings can split a group further.
Resident Metal workspace admission uses the maximum physical `batch *
padded_sequence_tokens` across those groups before execution starts.
The per-model admission lock also prevents queued requests from reserving
duplicate device scratch. Preprocessing runs before this lock, and waiting
requests remain cancellable.

`GLiNER production Metal distinct input batches` tests the public HTTP path
with exact pinned checkpoints, distinct inputs and schemas, 2/4/8 items,
reversed order, singleton parity, device allocation counts, workspace reuse,
released request leases, and rejection of nine-item boundary requests before
GPU work. Multilingual coverage includes the classifier/entity floors,
endpoint captures, and extended short/long profiles. Decide additionally
exercises 9-, 17-, and 128-item requests using bounded physical groups.
Boundary batch discovery remains conservative because windowed requests have
an independent one-item contract.

`GLiNER production Metal batch lifecycle` covers base, multilingual-v1 and
DeBERTa Decide through real HTTP sockets. It requires two simultaneously
admitted, tokenized batches before execution, cancels a queued batch with a
TCP reset, and checks repeated retryable capacity denials followed by successful
retries. Results must retain singleton parity and restore request leases.
The pressure check fills the scratch admission ledger using a separate owner's
reservation without allocating equivalent physical RAM. Run these checks with
`-Doptimize=ReleaseFast` and compile-time filter
`-Dtest-filter='GLiNER production Metal'`.

### Long-document execution

`extractors/gliner_boundary_long_executor.zig` plans overlapping windows,
rebases offsets to whole-document coordinates, deduplicates mentions across
windows, and resolves relations only when both endpoints share a window.
Model tensors are freed after each window, so per-window memory is
independent of document length.

- `options.long_document.window_words`/`overlap_words` default to
  **1024/32** (`extraction_v2.zig`); a request may opt into up to 4096 words
  per window. The default was chosen because attention cost is quadratic in
  window length: 1024-word windows measured ~2.1x faster end to end than the
  former 4096/128 default on real corpus sections.
- Word-window sizes are ceilings. Exact schema/body tokenization fits them to
  actual processor/model capacity, independently of measured profile geometry.
  Workspace planning and execution share this fitting and physical-group
  admission path, preserving source offsets and bounded overlap.
- `Limits.window_batch_size` (default **4**) groups a document's windows into
  one forward pass, except for schemas with classification or JointIE, which
  run one window per call. An `error.OutOfMemory` on a group retries the same
  starting window with a halved group (down to one window) instead of failing
  the document.
- `Limits.max_total_encoded_tokens` (default 131,072) and
  `Limits.max_total_attention_work` are separate cumulative safety caps. The
  default attention budget is the configured encoder per-call attention-work
  ceiling multiplied by the model layer count (48 Gi score elements for the
  pinned base model), so it admits one full-context call. Explicit budgets,
  including smaller ones, override that default. Requests can still fail with
  `error.LongDocumentWorkLimitExceeded`.
- `examples/antfly-docs-knowledge-base` requests `"long_document":{"mode":"window"}` for every
  section; the wire default mode is `.reject`.

### Long-document geometry evidence

The long-document `LengthContract` comes from
`extractors/gliner_boundary_qualification.zig`'s test "gliner boundary
qualification measures pinned base checkpoint long-document production
geometry", which tokenizes and plans real documents through the long
executor's window planner (no model weights) with
`long_document.mode=window` at window_words 1024 and 4096, against the
dogfood schema. Its probe inputs are frozen fixtures under
`zig/pkg/inference/testdata/gliner25/long_document_probe/`:

| Fixture | Source | Size | Role |
| --- | --- | --- | --- |
| `vopr_completion_claim_audit.txt` | `zig/VOPR.md` "Completion-Claim Audit" at commit `3ce5aff4ea` | 37,138 bytes; 2 windows at 4096 words | Multi-window document for the HTTP and in-process canonical-envelope and fp32-vs-fp16 parity tests |
| `pdf_review_findings.txt` | `zig/PDF.md` "Review findings and required fixes" at commit `3ce5aff4ea` | 99,008 bytes (largest real section in the original heading-to-heading survey) | Corpus-maximum document for geometry, envelope, and parity tests |
| `combo130.txt` | `zig/PDF.md`'s two largest sections concatenated | 130,302 bytes | Synthetic margin above the corpus maximum |
| `combo182.txt` | same | 182,000 bytes / 28,275 words; 29 windows at 1024 words, 8 at 4096 | Synthetic document that sets the row's upper bounds |

- The two real-section fixtures are byte-for-byte snapshots (heading line up to, but
  excluding, the next line starting with `#`), so editing or slimming the
  source design docs never changes probe inputs. They use `.txt` so
  Markdown tooling does not treat them as documentation.
- Real corpus sizes behind the bound: a survey of the 2,355 `zig/*.md` and
  `work-log/**/*.md` sections found p95 7,285 bytes; the `docsaf`-accurate maximum is
  `zig/PDF.md`'s "Review findings and required fixes" at 92,302 body bytes,
  14,503 words, and 15 windows at the 1024-word default. The 182,000-byte
  bound qualifies roughly 2x past it from measured synthetic documents, not
  extrapolation. Per-window token counts on the synthetic documents peak at
  4,831, under the row's 5,708 maximum.
- The long executor serializes the same `pipeline.Sample` as the
  single-window path through `extraction_v2.zig`'s `writeSample`: entities
  carry `text`/`label`/`start`/`end`/`score`; relations carry `type`,
  `source`/`target` resolved to `entity_index` in the deduplicated entities
  array, and `score`, never the pipeline's internal `head`/`tail`.
  `server/gliner_boundary_service_test.zig` asserts this through both
  `extractWithAdmission` call sites (HTTP `/ai/v1/extract` and
  `Node.extractDirect`) on native and Metal.
- Offsets rebase through `gliner_boundary_long_document.zig`
  (`Plan`/`rebaseSource`); mentions merge with `mergeMentions`; relations
  merge in `gliner_boundary_long_relations.zig`.
- Reference: a live `antfly inference run` server serves the 99,631-byte
  corpus-maximum request end to end (HTTP 200, 279 entities, 13 relations,
  ~6–7 s).

### Admission, batching, and errors

- Every row requires `request_items = 1`. The server advertises
  `mode = .none, max_items = 1, preferred_items = 1` for the
  `.native_gliner_extraction` executor kind (both the split GGUF bundle and
  the safetensors boundary checkpoint resolve to it), so the antfly
  asset-producer batcher never groups GLiNER extraction requests.
- When identity, backend, and features match a row but geometry does not,
  `require()` returns a named error
  (`error.GlinerBoundary{RequestItems,DocumentBytes,DocumentWords,WindowCount,WindowWords,PaddedSequence}LimitExceeded`),
  which `extraction_v2.zig` maps to HTTP 413 `EXTRACTION_LIMIT_EXCEEDED`.
  `error.UnsupportedGlinerBoundaryRuntime` (HTTP 400
  `UNSUPPORTED_EXTRACTION_FEATURE`) is reserved for an unreviewed identity,
  backend, or feature. At the provider ABI both collapse to
  `error.InferenceProviderFailure`, which the enrichment runtime treats as
  terminal.
- A plain request without `schema_version` against a boundary model is
  upgraded to `schema_version: 2` inside `extractWithAdmission`, the entry
  shared by the HTTP handler and the in-process provider
  (`Node.extractDirect`/`extractDirectWithControl`).
- `taskMatchesModelListing` and `modelSupportsCapability` gate GLiNER2.5 on
  `gliner_boundary.runtime_available`, not on the model-family name.
- The asset producer's plan-resolution budget has a 1 MiB floor
  (`invocation_resolution_floor_bytes` in `asset_producer.zig`), so tiny
  sections are not refused during planning.
- Metal requires process isolation: a harness that loads a Metal session
  through `Node`/`ModelManager` must set `process_termination_available = true`.

### Precision

- **fp32 is the default.** `fastino/gliner2.5-base-v1` pulls only the fp32
  safetensors checkpoint.
- `fp16_encoder` is opt-in: `antfly-inference-gliner25-convert --precision
  fp16_encoder` writes a bundle (weight digest
  `1dce97cb1727e3b4e4c8242e88b46ad5f8f31801c2c9d24919393a8816a92d11`,
  407,861,568 bytes) with its own `model_manifest.json`, selectable as
  `fastino/gliner2.5-base-v1-fp16`. Conversion synthesizes the manifest
  through `registry.synthesizePulledModelManifestJson`, so only a precision
  matching a reviewed row gets non-empty `tasks`; `boundaryIdentityIsQualified`
  checks a converted bundle against its receipt's recorded precision.
- Confidence tolerances (`pipelines/gliner_boundary_pipeline.zig`):
  `fp32_confidence_tolerance = 5e-4`, `fp16_encoder_confidence_tolerance =
  7.5e-4` (single-window), `fp16_encoder_long_document_confidence_tolerance =
  2.5e-3`. Decisions (label, text, span) must match exactly; only the
  confidence may differ. The fp16 residual is weight-rounding noise (both
  backends accumulate in FP32), and the wider long-document bound comes from
  the cross-window duplicate-mention tie-break picking a different window's
  estimate.
- fp16 is not faster: on Metal the managed session's resident-weight
  `optimized_v2` path is fp32-only, so fp16 measured ~2.9x slower on the
  corpus-shaped workload; on native it is a wash.

### Memory budget

The fp32 checkpoint's admission estimate assumes `max_len=4096` worst-case
single-window capacity regardless of request size. `antfly inference run`
serves it with `--host-budget-mb 16384 --backend-budget-mb 16384
--scratch-budget-mb 16384 --combined-budget-mb 32768 --kv-budget-mb 4096`
(the smaller `4096/4096/2048/8192/1024` set is rejected with
`MEMORY_BUDGET_EXCEEDED`). This is capacity planning, not part of the
`LengthContract`. The embedded Lite worker uses the same five values as its
per-lane defaults (`EmbeddedInferenceNodeOptions`, clamped to the detected
host envelope in `zig/pkg/antfly-embedded/src/storage/inference_provider.zig`),
since it has no operator to pass these flags.

### Throughput reference

Single-process, one request in flight, real dogfood schema with windowing,
on the 40-section corpus sample (32 sections of 1–8 KB, 8 of 20–40 KB):
fp32 Metal ~2.7 sections/s, fp32 native ~0.49 sections/s. HTTP and
in-process (`Node.extractDirect`) measure the same within noise; the lower
rate seen during a full `examples/antfly-docs-knowledge-base` ingest was attributed to
contention with concurrent embedding on the one Metal device and to the
embedded worker's process hop, not to the extraction path. CPU direct-core latency versus pinned Fastino
CPU is recorded in the [CPU benchmark runs](../../../../../docs/design/inference/history/gliner2/gliner25-cpu-benchmark-runs.md).

### Open work

- An ingest once stalled at 100% CPU after a burst of
  `InferenceInvocationMemoryExceeded` retries. That error is now terminal in
  `enrichmentErrorDisposition`; the stall itself was never reproduced outside
  the embedded worker.
- `small` backbone remains unreviewed; any other digest, revision, or
  quantized conversion needs its own row.

## Evidence

All reproduction commands below run from the repository root, with
`ANTFLY_GLINER25_BASE_MODEL_DIR` set to the pulled artifact directory
(`~/.antfly/inference/models/fastino/gliner2.5-base-v1` by default).

> **Relocated:** the dated qualification and follow-up narrative (sections 2–14 in full, and the single-window part of section 15) → [GLiNER2.5 base qualification evidence](../../../../../docs/design/inference/history/gliner2/gliner25-base-qualification-2026-09.md). Section numbers are unchanged; code comments cite them as "GLINER25.md section N".

- [2. Correctness](../../../../../docs/design/inference/history/gliner2/gliner25-base-qualification-2026-09.md#2-correctness): pinned ten-fixture Python parity, native and Metal.
- [3. Geometry (LengthContract bounds)](../../../../../docs/design/inference/history/gliner2/gliner25-base-qualification-2026-09.md#3-geometry-lengthcontract-bounds): first single-window geometry measurement.
- [4. Throughput](../../../../../docs/design/inference/history/gliner2/gliner25-base-qualification-2026-09.md#4-throughput): CPU comparison against pinned Fastino.
- [5. End to end](../../../../../docs/design/inference/history/gliner2/gliner25-base-qualification-2026-09.md#5-end-to-end): first `/ai/v1/extract` repro and legacy GLiNER2 comparison.
- [6. Two more gates discovered and fixed during this qualification](../../../../../docs/design/inference/history/gliner2/gliner25-base-qualification-2026-09.md#6-two-more-gates-discovered-and-fixed-during-this-qualification): listing, capability, and plain-request routing fixes.
- [7. Memory budget](../../../../../docs/design/inference/history/gliner2/gliner25-base-qualification-2026-09.md#7-memory-budget): budget flags that admit the fp32 checkpoint.
- [8. Follow-up: the in-process provider entry, and widening for the real dogfood schema](../../../../../docs/design/inference/history/gliner2/gliner25-base-qualification-2026-09.md#8-follow-up-the-in-process-provider-entry-and-widening-for-the-real-dogfood-schema): `extractWithAdmission` upgrade and dogfood-schema widening.
- [9. Follow-up: long-document windowing qualified for the real dogfood schema](../../../../../docs/design/inference/history/gliner2/gliner25-base-qualification-2026-09.md#9-follow-up-long-document-windowing-qualified-for-the-real-dogfood-schema): design, corpus survey, geometry, canonical-envelope tests, throughput, end-to-end, and in-process ingest results.
- [10. Follow-up: long-document throughput (window size, batching, precision)](../../../../../docs/design/inference/history/gliner2/gliner25-base-qualification-2026-09.md#10-follow-up-long-document-throughput-window-size-batching-precision): window-size sweep, the 1024/32 default change, batching, and the first fp16 probe.
- [11. Follow-up: the 9-request incident was batching, not document geometry, plus a widened bound and named length-limit errors](../../../../../docs/design/inference/history/gliner2/gliner25-base-qualification-2026-09.md#11-follow-up-the-9-request-incident-was-batching-not-document-geometry-plus-a-widened-bound-and-named-length-limit-errors): batching root cause, named errors, OOM retry, widened 182,000-byte bound, retry-storm notes.
- [12. Follow-up: fp16-encoder qualification attempt -- real-pipeline parity measured, does not yet clear the bar](../../../../../docs/design/inference/history/gliner2/gliner25-base-qualification-2026-09.md#12-follow-up-fp16-encoder-qualification-attempt----real-pipeline-parity-measured-does-not-yet-clear-the-bar): first fp16 parity attempt.
- [13. Follow-up: closing the in-process-vs-HTTP throughput gap -- measured equal, root cause is elsewhere](../../../../../docs/design/inference/history/gliner2/gliner25-base-qualification-2026-09.md#13-follow-up-closing-the-in-process-vs-http-throughput-gap----measured-equal-root-cause-is-elsewhere): HTTP versus `Node.extractDirect` throughput.
- [14. Follow-up: the corpus-minimum document, the serial batch contract, and the plan-resolution floor](../../../../../docs/design/inference/history/gliner2/gliner25-base-qualification-2026-09.md#14-follow-up-the-corpus-minimum-document-the-serial-batch-contract-and-the-plan-resolution-floor): corpus-minimum floor, serial batch contract, planning floor.
- [15. Follow-up: fp16-encoder single-window qualification -- root cause, reviewed tolerance, and selection wiring](../../../../../docs/design/inference/history/gliner2/gliner25-base-qualification-2026-09.md#15-follow-up-fp16-encoder-single-window-qualification----root-cause-reviewed-tolerance-and-selection-wiring): fp16 root cause, tolerance, production row, and conversion manifest (the long-document follow-up remains below).

### 1. Identity

The pulled artifact's five files were hashed independently with
`shasum -a 256` and match `scripts/gliner25/oracle_manifest.json`'s `"base"`
entry exactly (byte-for-byte), which is also what
`oracle.py verify-fixtures`/`verify-references` cross-check for the
checked-in config/reference fixtures:

```sh
python3 zig/pkg/inference/scripts/gliner25/oracle.py verify-fixtures
python3 zig/pkg/inference/scripts/gliner25/oracle.py verify-references
```

| File | Size (bytes) | SHA-256 |
| --- | ---: | --- |
| `config.json` | 3,150 | `0eb92d00584d613aab32b2178f84a85176b62c87ae3689ce9084e83f6eba64d1` |
| `encoder_config/config.json` | 857 | `d36a845b9f25dcaf1ec45a1c4bdf65ea4ac20596537e14530ec9f660a63aeca4` |
| `model.safetensors` | 774,366,564 | `7274094de2e0c2a37a386f55fc4e23061a954da5bd7a335e7dfe56f2743c277a` |
| `tokenizer.json` | 8,341,713 | `cbc8ae6037812709c9c26f2a160f8dc48b0440bcb79c8141804259ae2d6adac3` |
| `tokenizer_config.json` | 645 | `0bf3ea0873234bd9bfdd3853c440395009ac6365a925b91654daed5396d655e1` |

These are the exact digests compiled into `gliner_boundary_qualification.zig`'s
`fastino_gliner25_base_v1` identity.

> **Relocated:** the long-document probe narrative of sections 9–11 (corpus survey, geometry sweeps, canonical-envelope tests, window-size default change, widened bound, and verification) → [GLiNER2.5 base qualification evidence](../../../../../docs/design/inference/history/gliner2/gliner25-base-qualification-2026-09.md#9-follow-up-long-document-windowing-qualified-for-the-real-dogfood-schema). Current rules and numbers are under [Long-document geometry evidence](#long-document-geometry-evidence).

### 15. Follow-up: fp16-encoder single-window qualification -- root cause, reviewed tolerance, and selection wiring

> **Relocated:** the single-window root cause, tolerance review, production row, selection wiring, and single-window throughput → [history](../../../../../docs/design/inference/history/gliner2/gliner25-base-qualification-2026-09.md#15-follow-up-fp16-encoder-single-window-qualification----root-cause-reviewed-tolerance-and-selection-wiring).

#### Follow-up: fp16-encoder long-document qualification and corpus-shaped throughput

Reviewed 2026-09-20. `examples/antfly-docs-knowledge-base` requests `long_document.mode=window`
for every section and essentially every real section needs it, so the
single-window fp16 row above cannot serve real traffic on its own. The
long-document row for `fastino_gliner25_base_v1_fp16_encoder` (native and
Metal) follows exactly the evidence pattern the fp32 long-document row used
(section 9), plus fp32-vs-fp16 parity through the long executor itself.

**Geometry.** Re-running the long-document geometry test with
`ANTFLY_GLINER25_BASE_MODEL_DIR` pointed at the fp16 bundle reproduces
`fastino_gliner25_base_v1_long_document_lengths` byte-for-byte at the 1024-
and 4096-word sweeps (the test reads only the tokenizer and JSON config, never
weights, so the substitution is valid). The row reuses the fp32
`LengthContract` and feature set unchanged.

**Correctness and shape.** The long-executor canonical-shape tests are now
parametrized over the bundle directory (`resolveModelDirectoryFromEnv` in
`server/gliner_boundary_service_test.zig`) and run against
`ANTFLY_GLINER25_BASE_FP16_MODEL_DIR`: the 37 KB `VOPR.md` "Completion-Claim
Audit" multi-window document (frozen fixture
`long_document_probe/vopr_completion_claim_audit.txt`) through the HTTP handler and the in-process
provider entry on native and Metal, the ~99 KB `PDF.md` corpus-maximum
section (frozen fixture `long_document_probe/pdf_review_findings.txt`) through
both entries, and the corpus-minimum documents (the 20-byte
`SCHEMA.md` section and a one-character document) through the provider entry
on both backends. All pass with the canonical schema_version 2 envelope and,
for the multi-window documents, a `window_count` proving the merge path ran.

**fp32-vs-fp16 parity through the long executor.** "gliner boundary long
executor fp32 vs fp16 encoder parity on real long documents native/Metal"
runs the same `VOPR.md`, `PDF.md`-maximum and corpus-minimum documents
through both bundles on each backend, matches every entity and relation
decision (label, text, span) between precisions order-independently by
identity, and bounds every matched confidence delta:

| Backend | matched decisions | decision mismatches | max abs diff | mean | median | p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| native | 445 | 0 | 0.0016823 | 0.0001291 | 0.0000632 | 0.0010008 |
| metal | 445 | 0 | 0.0016727 | 0.0001291 | 0.0000636 | 0.0009984 |

The reviewed long-document bound is
`fp16_encoder_long_document_confidence_tolerance = 2.5e-3`
(`pipelines/gliner_boundary_pipeline.zig`; measured max plus ~49% headroom),
deliberately wider than the single-window `7.5e-4` and never a widening of
it. Root cause of the larger long-document residual, also not a defect: the
long executor's cross-window duplicate-mention tie-break picks one window's
estimate for a span that two overlapping windows both scored. Under fp16
weight rounding the two windows' independent estimates can differ by more
than any single-window delta, and when they are near-tied the two precisions
can pick different windows for the same span, so the reported confidence is
one window's value versus the other's. The decision (label, text, span) is
identical either way, which is why the parity test matches by identity and
the mismatch count is zero on both backends.

**Throughput, corpus-shaped.** The 40-section corpus sample from section 13
(32 sections of 1-8 KB and 8 of 20-40 KB, regenerated by the same recipe,
300,938 bytes total, `throughput_corpus_40.json`), fed sequentially through
the in-process provider entry (`Node.extractDirect`, the path the embedded
worker uses) with the real dogfood schema and windowing, ReleaseFast, warm
managed session, one request in flight:

| Backend | fp32 wall | fp32 sections/s | fp16_encoder wall | fp16_encoder sections/s |
| --- | ---: | ---: | ---: | ---: |
| native | 82.3 s | 0.486 | 85.4 s | 0.469 |
| metal | 14.7 s | 2.719 | 42.7 s | 0.937 |

fp16 is a wash on native and **2.9x slower on Metal**, the opposite of the
single-window harness above. The single-window harness creates sessions
directly and exercises the plain kernels; the production entry goes through
the model manager's managed session, whose Metal resident-weight
`optimized_v2` fast path is fp32-only by design, so the fp16 bundle falls
back to the per-dispatch path and loses far more than the halved weight
bandwidth gains. **fp32 stays the default.** The fp16 bundle is qualified so
it can be selected deliberately (memory-constrained hosts, or the native
backend where it costs nothing), not because it is faster.

## How to re-qualify a different or wider artifact

1. Pull the artifact and verify its digests against
   `scripts/gliner25/oracle_manifest.json` (extend that manifest first if it
   is a new revision or variant `oracle.py` does not yet know about).
2. Set `ANTFLY_GLINER25_<VARIANT>_MODEL_DIR` to the pulled directory and run
   `zig build inference-test -Doptimize=fast -- --test-filter "gliner
   boundary"`. Every previously-skipped pinned test for that variant must
   pass.
3. Add or extend a geometry-measuring test like the one in
   `extractors/gliner_boundary_qualification.zig` for the request shapes you
   intend to qualify, and record the printed bounds.
4. Run the CPU and/or Metal benchmark harnesses in `scripts/gliner25/` against
   the same artifact for throughput evidence.
5. Add a new `Entry` to `production_entries` in
   `models/gliner_boundary_qualification.zig` with the exact digests, the
   feature set you have real correctness evidence for (not the full enum --
   only what was measured), and the measured `LengthContract`. Add one row
   per reviewed backend.
6. Update this document's status table and evidence section.

A mismatched digest, an unreviewed backend, a feature outside the row, or
geometry outside the measured bounds must fail evidence qualification. Runtime
admission still rejects mismatched artifacts, backends and unsupported features;
geometry is enforced by actual model and resource limits instead.

### Embedded knowledge graph extraction and bounded windows

The exact pinned FP32 `GLiNER2.5-Decide-1B` artifact now qualifies native and
Metal entity/relation extraction using its ModernBERT encoder, marker span
representations, learned GRU count slots and span scoring heads. Its qualified
complete prompt ceiling is 1024 tokens per prepared sequence, with one item
and at most 64 prepared sequences per invocation (`requestLimits` in
`src/models/gliner_decide_qualification.zig`). This supersedes the earlier
198-token FP32 limit; the converted Q8 decision artifact retains its separate
one-sequence, 198-token qualification and does not advertise extraction. The
family limits are in [GLINER25_FAMILY.md](GLINER25_FAMILY.md).
Configure decision enrichments with `batch_size: 1`. Model execution still
requires memory admission, including resident weights and bounded head scratch.

The pinned base and multi-Decide FP32 boundary artifacts also qualify bounded
word windows with descriptions and classification, including prompts smaller
than the former 103-token floor. Each complete schema/body prompt is tokenized
before execution and must fit the model/backend token capacity. The 1024-token
composition profile records measured coverage. Window bodies shrink to fit actual
schema cost; oversized schemas fail before inference. Default planning bounds
remain 64 windows, 1 MiB of text, 131072 words and runtime token/output limits. These are
composed per-window and merger ceilings, not a claim of model attention across
an entire document. Classification aggregates owned-word-weighted raw logits;
mentions and relations preserve global offsets and overlap semantics.

Independent pinned upstream captures and reproducible scripts live under
`src/extractors/testdata/knowledge_graph` and `scripts/gliner25`. Tests compare
encoded inputs, learned head intermediates, valid span scores and final outputs
on native and Metal. Unsupported structures/attributes, joint decoding and
relation endpoint constraints remain rejected. Pull metadata publishes
`qualified_limits` for verified artifacts; refresh older pulls to record it.
See [Lite knowledge-graph pipelines](../../../../LITE.md#embedded-library) and [entity resolution](../../../../RESOLUTION.md#query-keys-aliases-and-migration-lite-native).

### Accurate CUDA Tensor Core projections

Automatic CUDA inference uses compensated Tensor Core projections for the exact
pinned `fastino/gliner2.5-base-v1` artifact on SM89 (measured on NVIDIA L4),
and the original FP32 `fastino/GLiNER2.5-Decide` artifact when its automatic BF16
policy below is unavailable. Weights, activation state, attention,
biases and readout remain FP32. Selected encoder projections use BF16x3 or
TF32x3 products with FP32 accumulation. This is an operator optimization, not a
BF16 model-storage variant. Explicit BF16 and FP16 serving profiles remain
gated; automatic Decide selection has its own qualification below.

The projection policy admits selected 768/1024-wide encoder matrices with
64–4096 flattened rows. Classifier heads, other artifacts, unsupported shapes or
hardware, training and graph capture keep their existing routes. The four
kernels add no global scratch or weight mirrors. An optional-module load failure
falls back to FP32. `ANTFLY_INFERENCE_CUDA_DISABLE_GLINER_FAST_F32=1` disables the
route; an explicit FP32 session remains the benchmark control.

Qualification covers 115 independent CPU FP32 cases, heterogeneous physical
batches, short/Unicode inputs, exact classifications and entity candidate sets,
and the Decide batch-32/four-forward contract. All cases pass the unchanged
0.002 raw-output limit in three alternating rounds with four measured samples;
the largest CPU-oracle error is 0.000241. Ten additional 128/512-token prepared
geometries pass against the same-build FP32 control. Core latency improvements
on L4 are 1.17–1.39× for Base classification, 1.14–1.25× for Decide and
1.22–1.24× for entities. These compare with the already optimized FP32 route,
exclude HTTP/tokenization, and include synchronized output readback. Sampled
peak GPU memory is unchanged. Combined startup PSS+GPU peaks are timing-sensitive;
these results do not establish an unchanged combined startup peak or a win over
PJRT BF16.

The focused gate is `test-gliner25-fast-f32` with CUDA enabled. Independent oracle
preparation and full-model qualification use
`zig/lib/pjrt/tools/qualify_gliner25.py`; the prepared native benchmark's `auto`
mode uses the production loading constructor. The separate 51 KiB SM89 cubin is
reproducible with `zig/pkg/inference/scripts/regen-gliner25-fast-f32.py` and pinned
CUDA 13.2/CUTLASS inputs. Header downloads are hash-verified, stored only in the
worktree's `.zig-cache/cuda-deps`, and unnecessary for ordinary builds. The
source-policy check verifies the checked-in source, metadata, cubin and license
without a compiler or network access.

### Qualified Decide BF16 default on NVIDIA L4

The original dense `fastino/GLiNER2.5-Decide` checkpoint automatically uses the
qualified BF16 profile on NVIDIA L4 (SM89), CUDA driver API version at least
13000 and matching cuBLAS and cuBLASLt versions of 130400 or 130401. Qualification pins the complete source
weight and tokenizer/configuration identity; Base, Q8_0, Decide-1B, training and
other GPUs/runtimes retain their existing policies. Optional kernel/runtime
preparation happens before weight upload; failure preserves the FP32 route.
`ANTFLY_INFERENCE_CUDA_DISABLE_GLINER_BF16=1` selects the accurate FP32 fallback.
Diagnostic BF16 semantic flags cannot alter the automatic profile.

Load-time qualification and BF16 projection/attention dispatch share the same
compact-attention capability check, including the optional FP32 softmax symbol.
An incomplete kernel module keeps automatic loading on FP32 before upload.
GLiNER's BF16 GEMM cache misses use cuBLASLt heuristics, without synchronous
candidate timing. New padded sequence lengths and microbatch sizes therefore
do not launch autotuning trials while holding the model execution lane.

Relative-projection snapshots and cached bias conversions are published in stream
order. Their same-stream consumers do not need a host synchronization. Cleanup
still drains partial submissions on failure and waits before freeing retained
buffers. Growing an existing norm slot also waits for its earlier readers.
Resident-name ownership is recorded before post-upload rounding so a rounding
failure leaves the committed name for session teardown to release once.

The 256-entry GEMM plan cache uses bounded LRU replacement. Active host leases
and plans used during graph capture remain protected; graph-pinned plans are
released only at an explicit exclusive refresh after graph retirement, or model
teardown. If every entry is protected, an ordinary request can run uncached.

Projection weights use BF16 storage. Rounded linear, residual, attention and
GELU boundaries follow the qualified profile, with FP32 reductions and output
buffers. Physical forwards remain limited to eight rows and 512 tokens;
a 32-item request uses four forwards. The shared admission estimate reserves
64 MiB of vendor/attention workspace. FFN temporaries are bounded by 88 MiB,
or 120 MiB when a denied bias-cache reservation requires the F32-dot fallback.
Relative snapshots, bias snapshots and the norm mirror share a 96 MiB retained
allocation cap and admission ownership; denied caches preserve computation.

The numerical reference is upstream Python CUDA BF16 with its stock reduced
precision reduction setting. Qualification limits absolute confidence drift to
0.02 for every label. A threshold crossing is permitted only within 0.02 of the
reference threshold; an argmax change requires a reference probability gap no
larger than 0.04, since each probability may move by 0.02. Decisions outside
those bands must match exactly. This policy permits bounded BF16 differences;
it does not assert FP32-equivalent raw logits or task accuracy.

Reproduction tools and measured scope are documented in
[`zig/lib/pjrt/tools/GLINER25.md`](../../../../lib/pjrt/tools/GLINER25.md).
Base BF16 currently exceeds this confidence band on some cases and remains a
diagnostic profile; its qualified automatic path retains FP32 state and weights.
