# LightOnOCR-3 runtime

Execution details, tuning switches, and measurements for the LightOnOCR-3
readers. Usage is in the [LightOnOCR-3 guide](../../guides/models/lightonocr3.mdx).

## Model geometry

The 4B checkpoint's 4,539,265,536 BF16 parameters occupy approximately 9.1 GB of weights. It has 32 decoder layers with hidden
size 2560, 16 recurrent key heads and 32 value heads, plus a 24-layer vision
encoder with hidden size 1024. The 0.8B model has 24 decoder layers with hidden
size 1024 and a 12-layer vision encoder with hidden size 768. Both retain
128-channel recurrent heads, four-tap convolution, and partial M-RoPE.

Both Metal models defer paged-attention completion within the active
decoder frame, avoiding a GPU wait at every full-attention layer. The rollback
is `ANTFLY_METAL_DISABLE_ACTIVE_PAGED_SLOT_ATTENTION_DEFERRED=1`.

On M4 Max and M5 Pro, both projection paths use SIMD reductions for single-token
projections, including the small recurrent gates, and fuse FFN gate/up
projection with SiLU. Their wide decode and attention-head RMS normalizations
also use parallel F32 reductions instead of scanning each row in one lane.
Eligible multi-token projections use Metal 4 TensorOps
on macOS 26.1 or newer. Unsupported shapes, alignment, or shader availability
retain the existing implementation. The master rollback is
`ANTFLY_METAL_DISABLE_LIGHTONOCR3_PROJECTIONS=1`.
Normalization alone can be rolled back with
`ANTFLY_METAL_DISABLE_LIGHTONOCR3_PARALLEL_NORM=1`.

F32 activations, accumulation, and recurrent state remain the default.
`ANTFLY_METAL_LIGHTONOCR3_BF16_ACTIVATIONS=1` experiments with BF16 inputs
only for eligible multi-token TensorOps projections. It preserves F32 outputs
and recurrent state; it does not convert the whole runtime to BF16.

The 4B model automatically sizes its GPU cache and admission envelope from the
weight artifact to cover both mapped source weights and prepared device
weights. Explicit operator memory limits still take precedence. Working memory
is additional to checkpoint size; the local comparison uses 36 GiB of unified
memory.

## Resolution, vision, and decoder execution

The shared Qwen vision path supplies learned image-position embeddings and
two-axis vision rotary positions. Qwen3.5's full-attention layers use three-axis
M-RoPE on the first 64 channels of each 256-channel head, preserving the tail;
its remaining layers use recurrent linear attention. LightOn has no DeepStack
vision taps. On Metal, the qualified 128-channel, four-tap DeltaNet path keeps
causal convolution, normalized Q/K, gates, recurrent matrices, and gated RMSNorm
on-device. Prefill distributes each value column across a 32-lane SIMD group;
single-token decoding uses a separate kernel. Buffers belong to the request,
and reset invalidates their history before reuse. The numerical test covers
short prefixes, grouped heads, continued decoding, reset, and zero core
readbacks against the CPU reference.

Metal batches decoder commands across layers and vision commands within each
block. The M4 Max and M5 Pro also enable vectorized BF16 weight loads for the
qualified 0.8B and 4B text/vision projection shapes; activations and accumulation remain F32.
Other shapes retain the existing dispatch. The CPU fallback uses vectorized
recurrence and activations. Measure release-build latency on deployment
hardware before setting an SLO; this does not qualify CUDA or vLLM throughput.

On Metal and CUDA a page encodes at the checkpoint's own maximum,
16,777,216 pixels: 16,384 merged vision tokens, 65,536 unmerged patches.
Metal's packed half-precision image attention and CUDA's tensor-core image
attention stream over keys at any of those lengths. Above 16,384 patches the
tower's projections and MLP run in 16,384-row chunks, so the up-projection
and its activation hold one chunk rather than the page, and admission
charges one chunk. A page whose full size exceeds the scratch budget is
resized to 4,096 merged tokens.

The tower is the shared vision encoder block's F32 rows (`architectures/vision_encoder_ops.zig`, `towerForward` in `qwen3vl_projector.zig`) that
runs through a plan; CUDA's fused block entries are that plan's rewrites.
`ANTFLY_QWEN35_VISION_PLAN=0` runs the same forward without a plan. Qualified
LightOn single-token split attention supports contexts of 192 through 16,384
tokens, including image, prompt, and generated tokens. Longer contexts retain
the generic fallback and need separate latency measurements. The numerical
checks cover the 2048- and 4096-token boundaries, the 16,384-token limit,
batched pages with different lengths, and independent CPU reference values. A full 16,384-row page's prompt is 16,398
tokens, so its whole decode takes the generic fallback.
The Metal `/read` throughput profile requires
`ANTFLY_LIGHTONOCR3_THROUGHPUT=1`,
`ANTFLY_LIGHTONOCR3_DEVICE_RECURRENT_STATE=1`, and
`ANTFLY_LIGHTONOCR3_RESIDENT_VISION_BUDGET=1`. It keeps the configured row and
memory limits. LightOn's M5 Pro qualification is model-scoped; hardware defaults
for other models retain their existing device gates.

Qualified LightOn decode also enables prepared frames and bounded frame overlap.
`ANTFLY_METAL_DISABLE_FAST_PREPARED_FRAME=1` restores normal frame preparation;
`ANTFLY_METAL_DISABLE_PIPELINED_DECODE_FRAME=1` disables overlap and selects
the conservative reader profile.

Run the focused tests from `zig/` with the repository's Zig 0.17 toolchain:

```bash
zig build inference-test -Dtest-filter=LightOnOCR3
```

An opt-in smoke test uses a local installed checkpoint and an invoice image:

```bash
ANTFLY_TEST_LIGHTONOCR3_MODEL_DIR=/absolute/path/to/model \
  zig build inference-test -Dtest-filter=LightOnOCR3
```

For a shared-machine 4B benchmark, the opt-in test also accepts
`ANTFLY_TEST_LIGHTONOCR3_MEMORY_LIMIT_GIB=13` and
`ANTFLY_TEST_LIGHTONOCR3_SHARED_LIMIT_GIB=24`. These set independent process
and shared-pool limits using normal operator memory policy;
live availability, process usage, and the emergency reserve remain enforced.
The shared limit defaults to the process limit when omitted. These test-only
options do not change production defaults.

The 0.8B configuration fixture in `src/models/testdata/lightonocr3/` comes from the
pinned [upstream checkpoint](https://huggingface.co/lightonai/LightOnOCR-3-0.8B/tree/36d8636925327c671bd8e479c517a004f7566bd9),
licensed Apache-2.0. The 4B fixtures come from its
[pinned checkpoint](https://huggingface.co/lightonai/LightOnOCR-3-4B/tree/b71010f095dc3735de7ee6b9969bff8f8f50b39a).
The invoice fixture is copied from Antfly's existing native
Apple OCR tests. Published quality and speed numbers are documented in
[LightOn's evaluation](https://huggingface.co/blog/lightonai/lightonocr-3);
they are not Antfly runtime measurements.

## CUDA execution

CUDA supports both original BF16 checkpoints. On supported SM80+ devices,
including A100, L4 and GB10, recurrent execution defaults to the portable CUDA
core. This is a model geometry and device capability decision, independent of
throughput benchmarks or the optional wide-batching preset. Recurrent histories
are device-owned and reserved by the same per-page admission used for execution.
Serial generation charges persistent state alongside its working set; cohorts
retain that state per page while sharing only transient workspace.

`ANTFLY_CUDA_ENABLE_QWEN35_RECURRENT_CORE=0` explicitly selects host recurrent
execution for a newly loaded model. Existing device histories never migrate or
restart on the CPU after an execution failure. Startup logs report resolved
placement, reason and compute capability. `/ml/v1/metrics` exposes
`antfly_inference_recurrent_cuda_models` and
`antfly_inference_recurrent_host_models` for loaded CUDA sessions. A CUDA model
label alone does not imply every operation executes on the device.

Batching remains separately bounded by the operator's request/admission limits.
The benchmark driver's omitted `--cuda-recurrent-core` exercises the runtime
default; `--no-cuda-recurrent-core` is the explicit host baseline.

The experimental DGX Spark presets in
`scripts/lightonocr3/cuda_ocr_profiles.json` require a CUDA build and cuDNN on the
dynamic library search path. They preserve operator limits and retain F32
decode projection outputs and recurrent state. Native attention KV is F16.
The 0.8B preset keeps vision-block activations BF16 on SM12.1; patch embedding
and the final merger retain F32. The 4B preset retains F32 vision. Set
`ANTFLY_CUDA_LIGHTON_PRECISION_PROFILE=f32` to select the original vision path.
This is a partial precision profile, not a full BF16 decoder. The optional
SM12.1 fused kernels and external recurrent-prefill library are architecture
specific; A100 uses the portable CUDA implementation when those optimizations
are unavailable. Do not copy the 128-slot GB10 benchmark budgets to a 40GB GPU.

```bash
python3 zig/pkg/inference/scripts/lightonocr3/cuda_ocr_profile.py lighton08 --print-env
python3 zig/pkg/inference/scripts/lightonocr3/cuda_ocr_profile.py lighton4b -- ./antfly standalone
```

The LightOn presets use compact KV, allocating storage only for full
attention layers. Each recurrent layer retains its own state. Up to 128 physical
rows use recurrent and attention packets of at most 64. Client concurrency,
admitted live pages and physical GPU rows remain separate limits.

The native CUDA runtime automatically selects bounded two-token graph replay
inside the reader epoch when its driver, artifacts, libraries, arithmetic and
ownership support capture. `ANTFLY_CUDA_ENABLE_LIGHTON_MODEL_GRAPH=0` disables
that selection; the benchmark `--decode-graph` switch explicitly requests it. It supports 2–64 pages, or up to 128 when the
physical-128 reader mode is enabled. Eligibility and available memory determine
whether a claim replays a graph. It retains the precision of the selected profile
and independently admits graph metadata and scratch under operator limits.
Benchmark with `--require-lighton-model-graph` to require actual replay.

Omitting the profile wrapper's graph option preserves runtime selection; use
`--decode-graph` or `--no-decode-graph` for an explicit comparison. The concurrency
benchmark likewise leaves token-burst selection and width unset unless requested;
`--no-gpu-token-burst` supplies the explicit single-step control.

Reader profiles enable bounded four-token device chains for pure decode cohorts
when the backend supplies the required kernels. The DGX Spark presets also allow
through 128 pages. `ANTFLY_LIGHTONOCR3_GPU_TOKEN_BURST=0` restores single-step decoding;
widths 2–8 remain bounded by each page's original generation budget. Prepared
vision features stay on GPU through prompt assembly.
`ANTFLY_LIGHTONOCR3_DISABLE_DEVICE_VISION=1` restores the host feature handoff
without changing shared-pool admission.

The Spark GB10 `lighton08` preset enables two-position greedy verification
when the loaded CUDA device supports the attention and recurrent kernels.
For 1–16 eligible pages, the reader proposes a continuation from the last
1,024 published tokens of each page. The target model selects both greedy
tokens in one forward. A page publishes the second token only when the first
selection matches its proposal. Claims without proposals use ordinary decode.
Each page must retain its full KV prefix through the proposed position.
Set `ANTFLY_INFERENCE_CUDA_VERIFIED_GREEDY_PAIR=0` to use ordinary decode.

On GB10, dense 0.8B median HTTP latency fell from 22.33 to 15.39 s at one
client and from 40.45 to 33.14 s at 16 clients. At 16 clients throughput rose
from 0.3941 to 0.4803 pages/s. All 148 warm and measured dense pages returned
the same 128 cells and 2,039 visible tokens. The four processes also passed
the ordinary four-document output and latency gates.
[Qualification results](https://github.com/antflydb/antfly/pull/1949)

Pinned image uploads retain one independently admitted 32 MiB host arena.
`ANTFLY_CUDA_ENABLE_OCR_PINNED_INPUTS=0` restores pageable uploads.
`ANTFLY_INFERENCE_CUDA_DISABLE_PINNED_SCALAR_DOWNLOADS=1` restores synchronous
token readback. Operator overrides take precedence over preset defaults.

The optional `--bf16-prefill-ffn` switch uses BF16 FFN intermediates for larger
prefills. On SM12.1, `--bf16-recurrent-prefill LIBRARY` also selects a native BF16
recurrent prefill kernel. Both retain F32 residuals, recurrent state and decode;
they do not match all of vLLM's BF16 activation boundaries.

Build the optional library on the target GPU with CUDA 13 and the pinned
FlashInfer, CUTLASS DSL and TVM FFI dependencies checked by the build script:

```bash
python3 zig/pkg/inference/scripts/lightonocr3/build_cuda_bf16_prefill.py \
  --output-dir zig/pkg/inference/zig-out/lib/lighton-prefill
python3 zig/pkg/inference/scripts/lightonocr3/check_cuda_bf16_prefill.py \
  --library zig/pkg/inference/zig-out/lib/lighton-prefill/libantfly_lighton_prefill.so \
  --output .cache/lighton-prefill-qualification.json
python3 zig/pkg/inference/scripts/lightonocr3/cuda_ocr_profile.py lighton08 \
  --bf16-prefill-ffn \
  --bf16-recurrent-prefill zig/pkg/inference/zig-out/lib/lighton-prefill/libantfly_lighton_prefill.so \
  -- ./antfly standalone
```

The SM12.1 library can also include optional paged prefill attention:

```bash
python3 zig/pkg/inference/scripts/lightonocr3/build_cuda_prefill_attention.py \
  --recurrent-library zig/pkg/inference/zig-out/lib/lighton-prefill/libantfly_lighton_prefill.so \
  --output-dir zig/pkg/inference/zig-out/lib/lighton-attention
```

Select the resulting `lighton-attention/libantfly_lighton_prefill.so` with the
same `--bf16-recurrent-prefill` option. Keep all three generated shared libraries
together. This extension uses F16 query/KV operands and F32 attention output for
eligible prefills. Its device workspace and bounded pinned metadata ring are
admitted independently. Decode and recurrent state retain F32 precision.

Python is needed for building and qualification; serving loads the native shared
library. The build manifest records the pinned source, the native page-pointer
layout patch and generated artifacts. The kernel updates each owned F32 state
directly. Its extra workspace has an independent memory reservation and does not
increase operator limits. These modes remain experimental. CUDA LightOn
throughput is below the installed vLLM reference; the Florence canonical GEMM
option remains opt-in while an older rare output mismatch is investigated.

## Sparse grids with a spanning row

For unprompted reads of eligible lossless page images, the image planner
checks for repeated blank rows and one row where every interior divider
breaks. It compares complete scanlines against a majority template and
checks rule positions, crossing shades and row spacing. Only pixels at
resampled rule edges get a one-level rounding allowance. The planner uses
bounded arrays for at most 256 rows and 64 columns. Work is linear in the
number of pixels.

Keep the full width of a spanning note, including any ink extending past
the outer rules. Report it at column zero with `column_span` equal to the
table width. A separate footer remains outside the table. A blank spanning
row needs no read when its interior is white and its borders match. The
existing page budget covers all crops. A truncated result cannot supply a
complete table. Ambiguous layouts fall back to ordinary processing.

For qualification, check blank and populated merged rows, redactions at
the edge, IDs below the grid and faint marks in a second row. Compare the
spans and literal text with the source. Model completion alone cannot
establish transcription accuracy.

## PDF ingestion qualification

Token defaults, renderer caps, and memory policy must be compared independently.
Use the exact same document bytes, page selection, reference transcriptions, model
revision, binary, hardware, concurrency, and OCR routing thresholds in each run.
Record the binary digest/source commit and effective resource configuration.

For the rc.8 PDF-routing pilot, the comparison requires the original 66-page,
15-document manifest, including the 35 pages routed to OCR. Those pilot fixtures
and results are external to this repository. The protocol below is a rerun plan,
not a claim that those pages have been qualified on the current runtime.

1. Run the complete selection with the current default of 4096 output tokens,
   automatic memory budgets, and the original render configuration. Record the
   effective automatic budgets; do not reuse the pilot's explicit overrides as
   the baseline. Check whether the set routed to OCR changed.
2. Repeat with only `ocr.reader.max_tokens: 8192` changed. Compare completion and
   output quality, not just the number of nonempty pages. For pages still
   truncated at 8192, capture diagnostic generation output separately to inspect
   repetition; do not publish that partial output as successful ingestion.
3. From the same baseline, change only the render cap to
   `max_dimension: 2048` and `max_pixels: 4194304`. Compare small print,
   handwriting, and table structure against the uncapped output and references.
   If render in-flight memory must change too, make that a separate run.
4. From the same baseline, change only the memory budgets. Record which
   constraint blocked each page, peak process/device memory, and competing
   workload latency. Additional combined/backend capacity can admit a page
   while reducing headroom for concurrent work.
5. Run any chosen combined configuration over the complete selection. Keep
   results from each run separate; do not combine successes from partial reruns.

For every page retain OCR routing, extraction status/warning, rendered dimensions,
selected text, reference-based accuracy, wall time, and available memory/usage
counters. Distinguish completed-but-empty output from failures. Keep the two
`InvalidPdfAnnotations` pages in every comparison and inspect their PDF structure
as a separate rendering issue. Compare one-character and other trivial outputs
against the reference before counting them as useful OCR. Metal and CUDA results
must be qualified independently.

## Measurements (as of 2026-10-27)

For corpus deployment, also complete the [Grepstein release qualification](grepstein-release-qualification.md).
It covers document completeness, embedding identity, extraction, cold starts,
and memory pressure beyond these synthetic throughput measurements.

The table combines archived Metal/Florence qualifications with the latest
LightOn CUDA measurements. Each qualifies the named build and three synthetic
fixtures, not broad document accuracy or an SLO.

| Hardware / model | Native pages/s | Reference pages/s |
| --- | ---: | ---: |
| M4 Max, LightOn 0.8B | 4.725–4.736 | vLLM 4.097–4.102 |
| M4 Max, LightOn 4B | 1.210–1.211 | vLLM 1.1517–1.1518 |
| M4 Max, Florence | 5.306–5.309 | MLX proxy 5.131–5.138 |
| DGX Spark, LightOn 0.8B, BF16 vision and optional prefill | 13.995–14.154 | vLLM 14.354–14.522 |
| DGX Spark, LightOn 4B, optional prefill/attention | 4.308–4.330 | vLLM 4.620–4.626 |
| DGX Spark, Florence FP16 | 25.347–25.758 | vLLM 25.340–25.348 |

The Metal comparisons are paired. Latest LightOn CUDA runs use 256 warmup
requests and two 256-request measurements, with four-token chains, GPU-resident
vision features, fused attention preparation and asynchronous token readback for
both models. The CUDA reference is a fresh separate isolated run; raw output text
matches on all three fixtures. LightOn CUDA parity remains outstanding.
Metal Florence uses Q4_K weights and
an F16 encoder versus an FP16 MLX proxy. Encoded-image, decoded-image and HTTP
frontends have different overheads. These are not fully precision-matched runs.

The [evidence index](https://github.com/antflydb/antfly/blob/main/zig/pkg/inference/scripts/lightonocr3/results/README.md)
contains the versioned archive, hashes, limitations and reproducible validation
entry points. Benchmark scripts, fixture definitions and independent kernel
checks remain in the source tree; chronological logs and rejected experiments
are archived separately.
