# Feeding a shared write pool

This work builds on [write-pool batching (#1517)](https://github.com/antflydb/antfly/pull/1517)
and its [GB10 experiment](write-pool-40g-gb10.md). The broker owns physical
inference batching. Database document preparation supplies independent work;
it does not introduce another model scheduler or change durable replay order.

## Bounded cross-document preparation

A generated replay pass can retain the current document and one future root PDF.
It refills the lookahead before joining the current task, including across a run
of one-page PDFs, while ordered publication remains on the foreground worker. The future task downloads at most 16 MiB, verifies the configured
checksum, borrows the shared prepared-source cache, inspects at most eight
physical pages, and renders the first pending OCR page. Born-digital pages do
not trigger speculative OCR. Existing manifests, privacy-managed artifacts, causal graph/prior-context inputs and derived/template inputs
retain their normal repair and idempotent paths. Equal source URLs are excluded
from overlap so that mutable PDF sessions are not used concurrently.

With a model revision, the task can also execute that first page through the
normal asset producer. Reuse requires a successful result reporting the revision
actually dispatched, matching the discovery expectation. The native adapter binds
remote readers and generators to the exact server-enforced capability lease used
for dispatch; a changed revision is rejected before inference. Linked readers and
attachment generators require an immutable registry model reference. A catalog's revision
or embedding-pinning support flag alone never establishes execution identity.
Unknown or mixed execution revisions are not reusable. The owner rechecks source
allocation identity, OCR/render/quality policy, page identity, native text and current model capabilities before copying the
selected unit. Providers unable to establish execution identity retain render-ahead
only. Failed speculative calls fall back to ordinary owner execution and do not record document retry debt,
completion credit, artifacts or replay advancement.

All workers join before source-cache destruction or ownership transfer. Cancellation
combines the lifecycle, visibility guard and producer cancellation. PDF/render and
provider allocations use existing resource admission. Speculative discovery and
execution require cooperative deadline/cancellation hooks and the same synchronized
provider circuit checks as foreground work. Legacy callbacks run only through
the ordinary replay path. Actual execution bytes (including metadata and raster
bytes) and pixels are checked against the narrowed policy before dispatch.

Ready optional state is reclaimable before foreground memory admission, including
selected text, rendered pages and source/PDF pins. Reclaim callbacks never wait on
cache locks or worker joins. Transferred windows and units being copied are
protected until their owner releases them. The future task never
mutates the scanner's active request identity or progress state.

Set `ANTFLY_ENRICHMENT_DOCUMENT_PREFETCH=false` on data nodes to disable this
optimization. This leaves the ordinary single-document pipeline intact. The
optimization does not fetch through a staging bucket or copy remote sources.

## Metrics and interpretation

`antfly_document_pipeline_phase_duration_ns` exposes bounded histograms for
`source_fetch`, `pdf_prepare`, `pdf_render`, `media_encode`, `reader_http`,
`vision_prepare`, `vision`, `prefill`, `decode`, `mixed_step`, `publication`, and
`prefetch_wait`. These measure inclusive monotonic wall time, including failed
attempts. They overlap; summing them does not produce exclusive CPU or GPU time.
`reader_http` includes response decoding. Direct and scheduled generation work is timed at dispatch after coordinator
waits; merely having a coordinator no longer suppresses singleton timings.
Prepared multimodal and eligible pending-token paths are included. A declined
direct fast path and its fallback share a single decode-step sample, without
including a subsequent coordinator wait. Counts describe execution scopes, not
generated-token counts. GPU utilization and
memory must still be sampled separately. Each histogram uses a short per-phase
critical section for both observation and capture, so count, sum and cumulative
buckets describe the same observations even during concurrent scrapes. Formatting
and cross-owner aggregation run outside those critical sections.

`antfly_document_prefetch_events_total` distinguishes started, ready, failed,
consumed and reclaimed tasks/windows. It has no document, URL or model labels.
Native storage and enrichment compute expose versioned snapshot getters through
their owning compiled-unit ABIs, so the data metrics endpoint does not report a
host-side duplicate of their counters. Snapshot buffers follow existing owner
buffer destruction contracts.

## Inference memory accounting

The dedicated inference worker exposes these gauges at `/ml/v1/metrics`.

| Gauge | Measurement |
| --- | --- |
| `antfly_inference_admission_backend_{weight,kv,scratch}_bytes` | Outstanding inference leases, including estimated capacity for later request phases |
| `antfly_inference_cuda_managed_live_bytes` | Outstanding process CUDA allocation quota, including in-flight driver allocations |
| `antfly_inference_cuda_allocation_pending_bytes` | CUDA quota reserved before driver allocation succeeds |
| `antfly_inference_cuda_allocated_bytes` | Live Antfly-owned CUDA allocation bytes confirmed by the driver |
| `antfly_inference_cuda_allocated_{kv_state,model_cache,command_workspace,unclassified}_bytes` | Confirmed allocations grouped by the allocation owner's recorded purpose |

Allocation purposes reflect physical buffer ownership. A shared workspace can
serve several execution phases, and model transformations and base weights can
appear in the unclassified bucket. The driver, vendor libraries, and other
processes can also own device memory outside these counters. Use device-level
telemetry for total usage. The admission and allocation gauges are sampled
independently and cover different owners, so subtracting them is insufficient
to estimate free device capacity. A failed allocation refunds pending quota,
while a failed driver free retains its allocated charge until cleanup is
confirmed.

For a mixed OCR and transcription qualification, capture quiet, warmed, peak,
and drained samples, including an interrupted OCR request. Record the model
revision, page and audio completions, and phase timings from the same worker.
Compare post-drain samples against the same warmed state and distinguish
reusable model and workspace residency from memory retained by a request.

### Mixed OCR and transcription admission

Request limits bound the input and output of each request. The memory ledger
bounds the sum of resident models and active work. These limits serve different
purposes: a page can fit the configured output ceiling while current model or
scratch residency prevents it from running.

The memory controller coordinates a bounded FIFO for GPU Whisper window
starts. A window that hits a temporary device limit can wait for a refund,
subject to its caller deadline and a 60-second ceiling. While the queue is
occupied, new LightOn GPU work cannot start, including a continuous-reader
refill, a fixed cohort, or a serial read. Existing execution and retirement
remain eligible. A queued window that reaches the head can keep its turn
until its encoder and decoder owners retire. This keeps reader starts from
taking the continuation headroom between those phases.
If already-admitted OCR still holds capacity at decoder initialization, the
head can wait on the same deadline and retry initialization with the encoder
output still owned. A window that started without waiting can acquire the
same protection when the queue is empty. If another waiter exists, the
continuation returns capacity pressure and releases its encoder reservation
instead of waiting for memory while holding it. A failed attempt releases
its tentative decoder resources before waiting and consumes no output
tokens. Waiters keep their order across retries, and cancellation removes
the ticket. Cold model loads, allocations during token execution, and
unrelated inference tasks retain their existing capacity contracts.

The eager CUDA reader and transcriber can report their post-upload inventory
to the load owner. The owner keeps the construction reservation until
preparation completes, then retains the measured residency with the existing
eager-weight margin. Lazy stores and independently packed owners retain their
declared plans.

Enable `ANTFLY_INFERENCE_MEMORY_TRACE` to sample model-context allocation
counters and report the corresponding request plan at stage boundaries.
Whisper reports decoder-private leases after initialization succeeds. The log
uses a hashed model key. The allocation field includes concurrent
requests using that context. A phase snapshot cannot attribute every buffer
to a single request or establish the peak between samples. Use request-local
capacity records for the exact blocking policy and device-level telemetry for
memory outside owned buffers.

Whisper releases the host mel tensor after the encoder returns. CUDA vision
and encoder leases which still cover resident workspace stay charged until
their backing is retired. Treat those leases as reduction candidates once the
provider can prove that the workspace is no longer retained and that decode
has continuation capacity.

## Reproduction and limits

Run the native PDF orchestration smoke (real PDF parser/rendering, deterministic
fake reader with a pinned revision, four independent one-page PDFs, exact-once
first-page reuse, DPI provenance and no speculative publication):

```sh
cd zig
ZIG_GLOBAL_CACHE_DIR="$PWD/.zig-cache/global" zig build pdf-ocr-integration-test -j1
```

Run the CUDA inference HTTP comparison against an isolated server with the pinned
LightOn model installed under its `models_dir`:

```sh
python3 zig/pkg/inference/scripts/qualify_document_pipeline.py \
  --url http://127.0.0.1:18879 --model LightOnOCR-3-4B \
  --output .benchmark-results/document-throughput --requests 8 --rounds 3 \
  --concurrency 2
```

The client uses the same AFATT001 binary envelope as native remote readers. It
warms every fixture, alternates serial/concurrent order, requires the fixture's
critical values, and checks exact normalized output parity across modes. Reports
include request timings, image hashes and before/after server metrics. Enable
`ANTFLY_BENCH_LIGHTONOCR3=1` on an isolated server to collect actual cohort and
batched-step diagnostics, rather than interpreting concurrent HTTP requests as
proof of physical batching.

These four synthetic fixtures are a smoke corpus, not a representative document
accuracy benchmark. A GB10 inference-only result does not establish A100
throughput, six-model residency, source-fetch speed or durable publication rate.
Validate the full extraction path and mixed-workload memory envelope separately.

The corresponding Colony configuration permits four concurrent requests and four
public items, with two generation rows, 512 query tokens per step and a 1 ms decode
wait. Aggregate decoded pixels are raised from 4M to 16M so a four-item request
retains the existing per-page allowance. Model pins, pool capacity, memory budgets,
scale-to-zero and routes stay under their existing owners. Promoting this source
requires a new immutable release; an image-only runtime updater must reject these
configuration changes rather than silently expanding its scope.

## DGX Spark inference comparison

The [recorded GB10 result](shared-document-throughput-gb10.json) has three
alternating eight-request rounds per mode after four warm-ups. Median throughput
was 0.2747 pages/s serial and 0.4524 pages/s at concurrency two (1.647×), with exact
normalized output parity and critical fixture values preserved. Native diagnostics
show nonzero batched decode steps with a physical two-row limit.

The binary was built from the recorded foundation archive and overlay before the
final database speculative-OCR implementation; the receipt includes binary and
weight hashes. This establishes an inference batching benefit, not the final
database pipeline's speedup. All six-model residency, sustained utilization and
A100 claims remain outside this small experiment.

## Text detection and composition

The image read endpoint accepts `task: "detect"` for location-only work. A single-stage detector can infer the task from its installed stages. A multistage model defaults to recognition. The database selects detection for `ocr.detector` automatically. Detection returns empty text and typed `regions` with pixel boxes in left, top, right, bottom order, an upper-left origin and confidence. A region may include a label and a polygon of 3–64 finite pixel points. All vertices travel with the result through batching, detachment and client decoding. Successful empty detection is an empty array. A prompt, output budget, artifact retention or second detector is invalid for an explicit detect request.

Installed reader_tasks metadata constrains the tasks a model can serve. Check it against executable stages before advertising a detector. Inferred detection and explicit detection use the same argument checks and report zero generated tokens. A location-only response says nothing about whether the pixels contain readable text.

For a standalone read, clients including GrepAF can send a reader model and a separate `detector` model ID to one inference server. The request admits the image batch once. Each stage checks its model contract and uses the request cancellation context. The detector runs first on the same image bytes. Copy its bounded geometry out of the result workspace before releasing its model. The reader consumes the full image and returns its own `regions`. Each result carries `detector` and `detections` separately. This does not transcribe crops. A configured multistage OCR model can recognize individual regions internally. Database enrichment separately owns durable crop selection, review and publication. Clients should forward these contracts instead of scheduling independent retries.

Use the existing endpoint resolver for each database component. An explicit URL selects that endpoint. Otherwise an available linked provider wins over the default endpoint. A named inference connection supplies its configured endpoint. Standalone deployments configured with `inference.api_url` disable the linked provider to isolate execution. A detector in such a deployment needs a reachable inference service hosting it. Use a separate CPU service URL for the detector and the shared GPU endpoint for the primary reader when appropriate. Backend selection belongs to the deployment. A reader setting must never override process isolation.

### Shared inference deployment

For a managed deployment, prefer a shared CPU reader pool for text detectors and GPU reader pools for grounding and recovery. Let users supply model IDs without URLs. Antfly enrichment submits separate operations so each request has a single destination and an independent admission and usage record. The proxy chooses a compatible replica and enforces credentials, quotas and capacity. It must preserve detection regions and grounding output. It has no document state and cannot decide when OCR is complete.

Before enabling this configuration, publish pinned detector artifacts, advertise the supported task and route each model on both read and write paths. Account for image detection independently of generated tokens. Track queue and execution time, bytes transferred, utilization and cold starts by model. Compare total time including uploads against an isolated sidecar before changing topology. A standalone composed request requires a serving runtime that can resolve and admit both models. A proxy that only authorizes the primary model must reject unsupported composition until it can enforce both models' permissions and account for both stages. Do not silently drop detector options or forward a second model across unrelated trust boundaries.
