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
physical pages, and renders at most one pending OCR page. If a second page
needs OCR or inspection stops before the end, a batch-capable reader gets the
prepared PDF in the foreground so it can process the pages together. Readers
limited to one item can still run ahead. Born-digital pages do not trigger
speculative OCR. Existing manifests, privacy-managed artifacts, causal graph/prior-context inputs and derived/template inputs
retain their normal repair and idempotent paths. Equal source URLs are excluded
from overlap so that mutable PDF sessions are not used concurrently.

Content-aware auto OCR can overlap one upcoming document with the owner.
Keep the default PDF dispatch and exclude comparison and preservation
dependencies. Use the [foreground routing rules](../pdf/content-aware-ocr.md#decision-and-evidence).
Each slot works on one page at a time. Its detector sees the full image.
Run the primary after detection, and prepare bounded crop coordinates for
the owner. Only validated detections enter the runtime cache at join. This
lets the owner reuse evidence after a failed primary. Discard windows that
routing may have modified, including on cancellation and admission refusal.
Scan corroboration, recovery calls, review decisions and publication stay
with the owner. Identical document keys cannot occupy both slots.

A plain reader or detector name follows the installed model. Registry pins
remain explicit. Local managed readers check the publication at selection
using the existing install receipt, without reading weights again. Hosted
execution can bind the dispatched revision through a capability lease. A
direct endpoint can instead acknowledge dispatch of the requested selector.
Compare observed revisions when available. Never turn a catalog observation
or the HTTP embedding pinning flag into a reader execution receipt. An
opaque provider without either guarantee retains render-ahead only.

The owner checks source identity, policy, page, native spans, geometry and
current capabilities for the primary and detector before taking the result.
Reject a changed or missing expected revision, including on retries. Typed
terminal truncation and unresolved completions go to recovery without
repeating the primary. A transport or admission error cannot produce a
page failure, completion credit or cursor advancement in the worker.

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

## Overlap within a PDF

On a fresh durable pass with a singleton reader and a recovery model, the
collector can hold the current OCR page until the next native unit arrives.
It flushes immediately at the byte limit or the end of the stream. The
reader still gets one page per request. When the current result needs
recovery, the owner checkpoints any terminal primary before dispatching
the adjacent primary in the current document's vacated slot. The other
slot remains available for the following document. Recovery stays on the
owner, so one slow page cannot create a queue of outstanding crops.

The page worker borrows the immutable recipe, takes its own source and
prepared PDF leases, and renders from a separate session. It never downloads
or scans the document again. The owner joins before using the next page,
revalidates the same evidence and execution identity as for document
lookahead, and drains workers on all exits. Only the owner writes checkpoints
or publishes results. If optional work cannot start, normal processing
continues. Replay of prior attempts, repairs, dependent page consumers,
and wider reader batches retain their original scheduling.

A render window grows scratch credit only when live allocations exceed its
initial grant. Each request covers the measured demand or a 50% increment,
whichever is larger, up to the existing ceiling. Concurrent render lanes
serialize only the growth callback for their window and recheck the grant
before charging memory. A partial grant that cannot satisfy the allocation
ends growth for that window. Every increment is released with the window.
This leaves room for recovery and preparation to render concurrently.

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

The native PDF integration test renders actual pages with deterministic readers.
It checks first-page reuse across four PDFs, DPI provenance and ordered ownership.
For pinned and unpinned readers a two-page test requires recovery of page one
and recognition of page two to rendezvous, with exactly three calls overall.

```sh
cd zig
zig build pdf-ocr-integration-test antfly-producer-recovery-test -Dstrip=true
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

### Native CPU execution for document readers

Keep preprocessing, graph execution and heatmap decoding separately measurable. The imported ONNX path uses the same convolution, activation and reduction operations as other native models. No operator inspects a checkpoint name. The shared graph interpreter keeps short-lived shape metadata on the stack and falls back to the allocator for larger values.

For ungrouped spatial convolutions, lower complete output-row bands. Aim for 4 MiB of columns, allowing one larger scanline where necessary. Preserve the existing limit on supported geometry. Keep the full reduction dimension within each matrix product. BLAS writes into the original output stride. Portable GEMM uses a contiguous output band before scattering. Pointwise convolution still consumes the original planes directly. This bounds scratch independently of page height. It does not bound the size of the output itself.

Independent planes, rows and activation chunks share the deployed CPU budget. Respect `ANTFLY_INFERENCE_CPU_THREADS` on Linux and macOS. Respect process affinity and cgroup limits on Linux. Use the existing worker lifecycle and join outstanding work before returning an error. A model with a cheap detection stage can still spend most of its time preparing the image or waiting for capacity.

A native backend can temporarily reuse free blocks from a process allocator while a graph is running. Match both length and alignment. Bypass custom, quota and observing allocators. Each outstanding allocation retains its owner, including tensors that outlive the last session. Concurrent graph runs share at most 48 cached blocks and 32 MiB of **free** memory per shared backend. Cache contention falls back to the backing allocator. The last run drains the cache. Keep live tensor bytes and free workspace bytes separate when sizing the service.

### CPU activation fusion

Match a gate product only when it multiplies the very same input that produced the gate. A pooled channel gate has a different input and must remain separate. Preserve the supplied HardSigmoid coefficients, operand order, clipping and intermediate F32 roundings. Apply immutable scalar scale and offset pairs adjacent to the product in the same loop when no other forward consumer needs those intermediates. Count graph outputs as uses. A live branch, channel vector, trainable scale or conversion prevents folding that stage. Keep ONNX HardSwish on its original division path.

Both the graph interpreter and the native partition executor use the same exact GELU operation. Only the last consumer of a unique writable dense tensor can reuse it. Borrowed inputs, weights, aliases and mapped tensors retain independent output storage. Compute the erf form for exact GELU. Substituting tanh changes the detector heatmap.

On macOS 15 or later, eligible large convolutions split lowering and BLAS together by output band. Each worker saves and restores its own BLAS threading mode. Keep the full reduction on one worker and restore settings before returning the worker to the caller. Smaller convolutions keep their normal matrix dispatch.

The final native ONNX pass in `graph/native_image_fusion.zig` owns two rewrites. A convolution can apply a channel offset or normalization and then an activation while its result is still hot. A channel residual can compute the gated product and add the original plane in one pass. Match static F32 NCHW axes and preserve operand order. A graph output or second live consumer protects the intermediate. Recompute liveness after the rewrite and retain all externally bound IDs.

Four shared programs in `ops/native_compute.zig` handle the new execution paths. `ConvPost` adds offsets after the full reduction and preserves the individual steps of normalization, hard activations, ReLU and exact GELU. `ChannelResidualRows` keeps the gate distinct and never writes through a borrowed plane. `PointwiseBands` partitions large 1×1 products across the existing pool with strided inputs and outputs. `MaxPool2x2Rows` schedules independent rows. Existing spatial and depthwise programs apply aligned post operations in the worker. Irregular tails keep the reference order. The depthwise strip path uses clipped shuffles for supported 3×3, 5×5 and 7×7 geometries. Keep cached weights immutable and avoid folding channel offsets into the initial bias, which changes rounding.

In the v5 mobile graph the new gate fusion reduced standalone multiplies from 40 to 16 and separate scalar affine operations from 52 to 4. The 34 hard activations remained. Each v6 graph has 13 different-input gates that cannot use the self-product rule. Never infer the gate identity from the output shape. A four-thread alternating trial on the maintenance branch measured 31.76 → 26.26 ms for mobile, 18.59 → 18.63 ms for tiny and 38.53 → 37.98 ms for small when adding the adjacent scalar stages and using the shared GELU path. The host had competing builds. Treat the v6 differences as noise.

### CPU schedule experiments

The following paired trials used the same local Apple M4 Max under varying background load. Compare only within each trial. Values give warm median milliseconds in v5 mobile, v6 tiny and v6 small order.

| Change | Before | After | Decision |
|---|---|---|---|
| Reuse freed workspace blocks with the SMP allocator | 52.26, 29.53, 52.08 | 46.06, 26.77, 47.64 | Keep bounded reuse |
| Split spatial bands across four workers | 16.32, 11.00, 21.26 | 14.61, 10.17, 19.14 | Keep on supported BLAS |
| Joinable shared helpers with bounded spinning on macOS | 15.90, 11.08, 20.88 | 19.05, 13.03, 27.50 | Reject |

A separate Darwin dispatch experiment improved tiny from 19.24 to 16.94 ms but regressed small from 31.27 to 36.79 ms. Retain the existing caller-owned scheduler on macOS. Repeat on the deployment CPU before drawing conclusions about hosted throughput.

See the [CPU qualification procedure](../pdf/content-aware-ocr.md#cpu-qualification) for the reference inputs and speed gate.

### Warm detector graph measurements before convolution post operations

Apple M4 Max, native CPU, stripped Zig 0.17.0 ReleaseFast, Metal disabled, ORT 1.32.0 CPU execution provider. Each cell is a median over 26 measured samples in the alternating run described above. Other compilations were active on this host. Input SHA-256 was `d428a5e48b9185f5bd8a65c2943b122107fed276b3d8cc2968f358cb2ece9faa`. The comparator checks the weights against the export pins in `scripts/bench/paddle_reference.py`.

| Export | Threads | Native ms | ORT ms | Maximum absolute error |
|---|---:|---:|---:|---:|
| v5-mobile | 1 | 20.94 | 33.67 | 1.9e-05 |
| v6-tiny | 1 | 16.02 | 20.77 | 5.36e-05 |
| v6-small | 1 | 33.11 | 43.37 | 2.83e-05 |
| v5-mobile | 4 | 14.11 | 14.63 | 1.79e-05 |
| v6-tiny | 4 | 10.55 | 6.99 | 5.36e-05 |
| v6-small | 4 | 21.72 | 17.95 | 2.83e-05 |

No pixel crossed a detection threshold. All single-thread cells met the speed target. The four-thread comparison failed the performance gate. Repeat on an idle deployment-class host before sizing a pool. Graph timing alone cannot establish request latency or text recall.

### Warm graphs with convolution post operations

The same graph gate, input digest and thread budgets were used again on the M4 Max. No detection threshold crossings occurred.

| Export | Threads | Native ms | ORT ms | Maximum absolute error |
|---|---:|---:|---:|---:|
| v5-mobile | 1 | 18.70 | 31.11 | 1.9e-05 |
| v6-tiny | 1 | 13.53 | 20.57 | 5.36e-05 |
| v6-small | 1 | 26.80 | 42.32 | 2.83e-05 |
| v5-mobile | 4 | 10.60 | 12.56 | 1.79e-05 |
| v6-tiny | 4 | 8.99 | 9.62 | 5.36e-05 |
| v6-small | 4 | 18.16 | 19.46 | 2.83e-05 |

All six comparisons passed in this run. Earlier four-thread runs were mixed, with tiny and small at 9.08 and 16.28 ms against 7.61 and 15.57 ms before the latest depthwise scheduling changes. A separate alternating four-thread comparison of the frozen native binary with the new one measured 19.42 → 22.40, 19.82 → 14.90 and 29.81 → 23.66 ms for mobile, tiny and small respectively. Mobile regressed in that window. Concurrent compilations made the four-thread results variable. Require repeated trials on idle deployment hardware before selecting a worker count.

A repeat on the same binaries measured 20.25/33.74, 15.09/23.53, 28.53/46.13 ms at one thread and 12.97/13.32, 9.19/8.34, 13.87/15.95 ms at four threads. Each pair is native/ORT, in mobile, tiny and small order. Tiny missed the four-thread target on the repeat. No score crossed the threshold.

Profile by convolution shape and thread budget at the deployed resolution. Measure packing, lowering, compute and time waiting for helpers separately. Prefer reusing prepared weights and avoiding full-frame temporary layouts over adding more elementwise passes. Recheck retained memory with multiple resident sessions and compare actual decoded regions as well as heatmap errors.

### Read timeouts and retry ownership

Keep `INFERENCE_TIMEOUT` and HTTP 504 on the wire. A reader can supply
`phase` when it knows how far the request progressed. Phase is monotonic
across the batch. Once any image entered execution, a later model lookup
cannot turn its timeout into a cold start. This reports model execution on
any device. The client cannot deduce GPU state from a socket timeout.

| Evidence | Enrichment error | Automatic action for a primary read |
|---|---|---|
| Explicit starting, busy or admission refusal with a retryable 503 | `InferenceCapacityUnavailable` | Wait with backoff and respect the retry hint. Keep document attempts available. |
| Retryable native deadline during `loading_model` | `ReadModelLoadTimeout` | Use the separate, bounded admission wait budget. |
| Retryable native deadline during `executing` | `ReadExecutionTimeout` | Permit at most one further attempt within the request budget. |
| Socket timeout, HTTP 408, or 504 without reliable phase evidence | `ReadRequestTimeout` | Apply the normal request retry budget. |

The owner still enforces cancellation and its absolute deadline. A peer's
explicit nonretryable cancellation rejects the request. HTTP reader calls
reserve up to 2 seconds, capped at 5 percent of the remaining time, to
receive the provider's response before the transport expires. Neither the
HTTP client nor a fallback loop should replay a spent request. Preserve
typed failures on framed finals and on refusals before the first frame.
Retry state belongs to the database. A recovery timeout can be recorded
against the retained primary page so an eligible repair can resume recovery.
