# CUDA Backend

## Overview

The CUDA backend supports inference on NVIDIA GPUs while preserving Antfly
inference's portability model:

- A normal Antfly inference build does not require the CUDA toolkit.
- A normal Antfly inference container does not ship CUDA runtime libraries, cuBLAS,
  cuDNN, TensorRT, or XLA.
- The native CUDA path uses only the NVIDIA driver ABI at runtime:
  `libcuda.so.1`, loaded dynamically.
- XLA/PJRT remains an optional compiled-graph path for dense/static graph
  execution, not the primary GGUF quantized runtime.
- CPU/native fallback remains available for unsupported devices, tensor
  formats, and operators.

The production target is GGUF decoder inference on GKE-class NVIDIA nodes,
starting with L4 and T4. A100 and H100 should be supported by the same portable
kernel artifacts, then optimized when profiling justifies architecture-specific
paths.

## Prompt lookup decoding

For copy-heavy text requests, enable prompt lookup in local `generate` or
`chat` with `--prompt-lookup` or set `GenerationConfig.prompt_lookup = true`.
The default is off. It needs no draft weights or second KV cache.
For shared-pipeline comparisons, disable CUDA decode graph replay.
Apply the same setting to the greedy baseline. Replay can change near-tie
greedy choices. When the ordinary request selects replay, the decoder
keeps that route and reports `cuda_graph_replay` instead of proposing.

```sh
export ANTFLY_INFERENCE_CUDA_DECODE_GRAPH_REPLAY=off
export ANTFLY_INFERENCE_JSON_TOKEN_IDS=1
antfly inference generate "$MODEL_DIR" --prompt-file request.txt \
  --backend cuda --mode eager --temperature 0 --cache-dtype f16 --max-tokens 128 \
  --prompt-lookup --speculative-k 8 --speculation-policy auto \
  --stream --print-token-ids --json-timing lookup.json
```

The index is private to the request. It holds up to 8,192 continuation
positions in about 48 KiB and reads token IDs from committed history. It
matches the longest suffix up to eight tokens, preferring the newest match
on ties. The proposed continuation ends at the first of the available text,
the output limit, the backend limit, or `--speculative-k` (1 through 16,
default 4). The shared CUDA pipeline caps each proposal at eight tokens,
for at most nine query rows including the pending input. Local generation
and chat budget for the index, the maximum verification width and all
logit rows, including a possible host copy on CUDA. Reducing the prefill
chunk size leaves the verification allowance intact.

The default verifier evaluates the pending token and proposed inputs in
one causal forward. Dense Gemma 4 keeps [one-query attention](#gemma-4-parity-regressions)
even when verifying several rows together. The default shared CUDA verifier uses batched row argmax
with model suppression. If that reduction declines, the decoder reads
logits from the same forward.
It keeps the matched KV prefix and publishes the target's first correction
or, after a full match, its bonus if space remains. Normal per-token
streaming and stopping rules apply. A miss takes one ordinary step.

- `auto` skips the first decode step for warmup and measures the next
  two ordinary steps before proposing. It
  requires a two-token suffix match. After four verification passes it
  stops proposing if cumulative lookup and verification time per emitted
  token reaches the ordinary average. Sixteen consecutive misses also
  turn off lookup for the rest of the request.
- `force` accepts one-token suffixes and bypasses the cost check. It still
  checks route support and verifies every proposal.
- `off` disables lookup even when the flag is present.

The shared native pipeline supports exclusive eager CUDA and CPU text
requests with greedy selection and full retained paged KV. Sampling,
penalties, grammar, media, shared execution, prefix caching, checkpoints,
trimming, and recurrent or compressed target state use ordinary decoding.
Unqualified Gemma 4 layouts report `target_verification_unavailable`.
Metal including Gemma 4 A4B remains outside this route. Lookup is mutually
exclusive with `--draft-model`. Server requests and block diffusion are
outside this route.

### Qwen4 and Inkling 2 Mini

Both resident CUDA decoders accept the same flag for greedy text. Use
`--temperature 0 --disable-thinking` with `generate` when comparing visible
text. Both keep the next prediction pending and reserve space for a bonus.
Attention matching disables lookup. For example, on the 121 GiB unified
memory GB10 used below, the 14 GiB default CLI backend budget is too
small for either checkpoint. The following limits worked on that machine.

```sh
antfly inference generate "$MODEL_DIR" --prompt-file request.txt \
  --backend cuda --mode eager --temperature 0 --disable-thinking \
  --backend-budget-mb 73728 --host-budget-mb 49152 --combined-budget-mb 98304 \
  --prompt-lookup --speculation-policy auto --max-tokens 64 --stream \
  --json-timing lookup.json
```

- Qwen4 uses the default F16 cache. The resident graph checks up to three
  proposals plus the pending input. It saves the recurrent and convolution
  state on the device. On rejection it restores that state and the cursor
  and replays only the accepted inputs. Later writes replace the discarded
  KV suffix. FP8 cache requests continue with ordinary decoding.
- Inkling 2 Mini uses the packed greedy head and checks up to seven
  proposals, limited by the request's append capacity. The target stages
  convolution history and commits only the accepted KV and history prefix.
  Verification uses the same packed projections, per-row attention splits
  and expert router as greedy decode. Batched prefill math can change token
  choices. Lookup requires SM121, unpenalized text and a total context of
  at most 8,192 tokens. When lookup is requested, local `generate` and
  `chat` omit the optional DSpark `mtp.safetensors` from model admission
  and loading. Omit `--cache-dtype` on this model.

In `speculative` timing JSON, check `draft_source`, `lookup_attempts`,
`lookup_hits`, `drafted`, `matched`, `accepted`, `verification_passes`,
`device_verification_passes`, `lookup_ns`, `verification_ns`, and
`fallback_reason`. Matched counts copied tokens. Accepted also counts
corrections and bonuses. A zero pass count gives no verification evidence.

### Reproduce the comparison

Run from `zig/pkg/inference` with a ReleaseFast build of the standalone CLI.
The Linux runner reads peak process RSS through `wait4` and polls NVIDIA
SMI for per-process GPU memory every 100 ms. It disables graph replay in
every CUDA process through the shared pipeline setting. The resident decoders
manage their own graphs. Use `--cache-dtype default` with Inkling.
Use the same artifact and a quiet GPU for all arms. On large models, the
benchmark accepts `--backend-budget-mb`, `--host-budget-mb` and
`--combined-budget-mb` and passes them through to `generate`. Size the
limits for the resident weights and workspace on the test device.

```sh
python3 scripts/benchmark_prompt_lookup.py zig-out/bin/antfly-inference-dev \
  "$MODEL_DIR" "$RESULTS_DIR" --trials 3 --tokens 64 --modes k2 k4 k8 auto
```

The `kN` modes force lookup up to N tokens. Every forced run must verify
at least one proposal unless `--expect-fallback` is set. An automatic run
can finish with only misses. The `auto` mode uses the
default K of four. Set `--auto-k 8` to measure the example configuration.
Each process runs one streaming request. `summary.json`
separates generation latency from total time including model load. It
reports the first visible delta from generation start, decode throughput,
verification counts, and differences in RSS and sampled GPU memory from
greedy. RSS includes process and model overhead. Device samples can miss
short-lived allocations. Inspect individual JSON files for token IDs,
finish reasons, timings, and policy decisions. The index is populated
lazily after the first token. Its construction contributes to generation
time and `lookup_ns` after the first visible delta.

### Resident decoder comparison on GB10

To compare greedy, forced K of 2, 4 and 8, and automatic K of 4 with a
single resident load, run the following with either `qwen4` or
`inkling2-mini`. The command checks token IDs, streamed bytes, final text
and finish reason. Each forced width must run at least one device
verification pass in every repetition.

```sh
zig build qualify-resident-decode-build -Dcuda=true -Doptimize=ReleaseFast
zig-out/bin/qualify-resident-decode lookup qwen4 "$MODEL_DIR" request.txt 64 3
```

The table shows median decode time in milliseconds for 64 output tokens
on the benchmark script's `extract` prompt. Each row uses one warmup and
three measured runs of all modes in the same process. Times exclude prefill
and model loading. The runs used Nix Zig 0.17.0 ReleaseFast on a shared GB10.
Requested K is capped by the model as described above.

| Model | Greedy | K2 | K4 | K8 | Auto K4 |
|---|---:|---:|---:|---:|---:|
| Qwen4-35B-A3B Q4_K_M | 979 | 437 | 366 | 365 | 392 |
| Inkling 2 Mini NVFP4/MXFP8 | 1,560 | 1,384 | 1,389 | 1,215 | 1,400 |

Both decoders matched greedy token IDs, finish reason, final text and
streamed bytes on extraction, editing, repeated tool calls, original prose
and extraction with a longer prefix. The RadixArk Qwen4-35B-A3B NVFP4
checkpoint passed the same five comparisons with F16 KV. A 256-token
Inkling story also matched. That story took 6,202 ms to decode with greedy, 6,290 ms with
automatic lookup and 18,920 ms with forced K8. The automatic policy
stopped looking after repeated misses. Use the per-request counters to
check whether lookup helps on a particular workload.

### Checking rejection and rollback on GB10

Run the resident comparison with both `extract` and `prose` from
`scripts/benchmark_prompt_lookup.py`. Extraction checks long accepted
prefixes. Prose exercises corrections followed by more decoding, where
discarded KV or recurrent state can change later tokens. Set `KIND` to
`qwen4` or `inkling2-mini` and `MODEL_DIR` to its local checkpoint.

```sh
mkdir -p "$RESULTS_DIR"
for case in extract prose; do
  python3 -c 'import sys; from scripts.benchmark_prompt_lookup import PROMPTS; sys.stdout.write(PROMPTS[sys.argv[1]])' "$case" > "$RESULTS_DIR/$case.txt"
  zig-out/bin/qualify-resident-decode lookup "$KIND" "$MODEL_DIR" "$RESULTS_DIR/$case.txt" 64 1
done
```

With upstream `28202b86a4`, all four lookup modes matched greedy IDs,
finish reason, final text and streamed bytes on both inputs for Qwen4
NVFP4 and Inkling 2 Mini. Each forced width on prose matched one draft
token across nine verification passes on Qwen4 and twenty on Inkling.
Both automatic runs stopped after misses. The extraction runs at K=8
matched 47 tokens in 16 passes on Qwen4 and 55 in eight passes on Inkling.
These single runs checked correctness on a shared device.

### Gemma 4 parity regressions

Dense E2B and E4B support lookup on native CPU and CUDA. Dense 12B
supports it on CUDA. Use eager greedy text generation and F16 paged KV.
Native CPU defaults to F32, so pass `--cache-dtype f16` to `generate`.
CPU chat uses the default cache and falls back to ordinary decoding.
On CUDA, disable graph replay and leave device token handoff enabled.

On GB10 (SM 12.1), the Q4_0 checkpoints with a Q6_K head can verify the
pending token and up to eight draft tokens in one decoder call. Batched
projections use the decode quantization and skip prefill weight mirrors.
Dense projections, including the E2B and E4B per-layer embedding
projection, keep the single-row reduction schedule. Each KV writer appends
the suffix once. Each query attends only to its own prefix using the
ordinary one-query kernel. The head applies token suppression and returns
the ordered greedy choices in one transfer.

Before reserving speculative KV, the decoder checks each layer's resident
attention, feed-forward and per-layer input weights. Batching requires
Q4_0 matrices, a Q6_K head and the qualified GB10 projection settings.
The E2B and E4B model-wide per-layer input projection stays dense. Shared
KV layers need no K/V projections, and 12B can reuse K for V where the
model declares that layout.

Mixed or missing projections, incompatible settings and drafts spanning
the pending token's page boundary use ordered one-token steps. For example,
disabling linear DP4A selects different floating-point reductions for one
row and multiple rows. Before the check, E2B at K=4 first diverged from
greedy at token 50 with that override. With the check, all 90 verification
passes used ordered steps and all 256 tokens matched the saved greedy run.
Set `ANTFLY_INFERENCE_CUDA_BATCHED_VERIFY=0` to force the ordered control.
Native CPU keeps ordered steps and projects the final hidden rows together.
A verification pass counts one checked proposal. The timing JSON field
`cuda_generate.batched_decode_passes` counts the subset that used one
decoder call. The benchmark flag `--require-batched-verification` checks
that each active lookup run used at least one batch and returned all
choices on device. `--require-ordered-verification` requires device
choices and an explicit zero batch count. The runner records numerical
overrides in `metadata.json`. Each batch downloads one vector of choices
in `cuda_generate.argmax_choice_downloads`. Prompt lookup leaves
`cuda_generate.mtp_verify_commit_choice_downloads` at zero.

CUDA also limits each proposal to the page containing its first draft
token. Split attention can use the physical KV capacity to choose a
partition even when the request never replays a graph. A speculative
write across a page boundary can grow that capacity. Rejecting the
suffix restores the logical length but leaves the allocation enlarged.
In a one-query verification run without the page limit, E2B diverged
at token 157 at K=2, 4 and 8. Running with
`ANTFLY_INFERENCE_CUDA_CAPTURE_PERSISTENT_REPLAY=0` restored parity
at all three widths and preserved the greedy baseline. The page limit
keeps the ordinary capacity policy in effect for both arms.

The original multi-query verifier diverged on GB10. With eager CUDA,
F16 paged KV and graph replay disabled, Gemma 4
E2B IT QAT Q4_0 matched greedy for 64 tokens on the prose case. At a
256-token limit, forced K=2, K=4 and K=8 changed token 105. E4B IT QAT
Q4_0 also diverged on prose at all three widths. The 12B IT QAT Q4_0
checkpoint matched greedy on both extraction and prose at 64 tokens
with K=2 and K=8. Extending prose to 256 tokens changed token 122 from
43188 to 50921 at K=2, K=4 and K=8. The automatic run stopped after
16 misses without verifying a proposal.

With the same checkpoints on the native CPU backend and a 24-token limit,
E2B changed token seven at K=16 in two trials. E4B changed token ten at
K=4. The new verifier keeps these decisions independent of multi-query
prefill arithmetic. Model-based speculation has its own eligibility checks.

### Gemma 4 batched verification on GB10

All 36 lookup runs matched greedy token IDs and finish reasons on the
E2B, E4B and 12B IT QAT Q4_0 GGUF checkpoints. Each model ran 256-token
prose and 64-token extraction at forced K=2, 4 and 8 and auto K=4.
The code edit and JSON repetition prompts used a 96-token limit at
forced K=8 and auto K=4. All six prose and extraction baselines also
matched greedy outputs saved before batching was added. Auto stopped after
16 misses on each of the three auto prose runs. The other 33 runs
exercised batching.
With the projection checks enabled, 1,112 of 1,206 device verification
passes ran in batches and 94 used ordered steps. The run recorded 1,112
row argmax downloads and zero MTP choice downloads. The number of passes
can vary because auto accounts for verification time.

An earlier batch prototype kept one-query attention but changed E2B
token 236 and E4B token 67 on prose at all three forced widths.
The qualified path also keeps the ordinary attention residual and FFN
slots and the single-row dense projection schedule.

The table reports median decode time in milliseconds for 64-token
extraction at `fa7e1a5486`, before the projection checks, with
Nix Zig 0.17.0 ReleaseFast and NVIDIA driver 580.178.04.
Three trials rotated greedy, ordered K=8 and batched K=8,
with a fresh process per run. Decode excludes loading and prefill.
All 27 runs matched the corresponding greedy output. All K=8 extraction
passes used batches when enabled. The checkpoints copied 55/55, 55/55
and 56/56 proposed tokens respectively.

| Model | Greedy | Ordered K=8 | Batched K=8 | Speedup vs greedy |
|---|---:|---:|---:|---:|
| E2B | 2,277 | 2,044 | 1,210 | 1.88× |
| E4B | 3,872 | 4,195 | 2,466 | 1.57× |
| 12B | 3,231 | 3,297 | 3,337 | 0.97× |

These shared-device timings varied with concurrent workloads.
E2B greedy ranged from 1,241 to 2,343 ms. The 12B greedy range was
2,911–9,048 ms, so the data show no clear 12B speedup.
On prose, forced K=8 matched only 12/520, 14/555 and 7/605 draft
tokens and slowed all three models. Use auto for mixed requests.

### Ordered verification baseline

At `5ee4f56dca` on a shared GB10 using Nix Zig 0.17.0 ReleaseFast and
the IT QAT Q4_0 GGUF checkpoints, all 36 lookup runs matched the ten greedy baselines
on token IDs and finish reason. All 26 forced runs verified proposals.
Auto verified proposals on all five extraction cases and stopped after
16 misses on each prose case. The 1,044 verification passes included
1,008 on CUDA, all returning device choices.

Each row below shows one fresh process per mode. Request time includes
prefill and excludes model loading. The matched counts and lookup times
use forced K=8 on CUDA and K=16 on CPU. The extraction timings show
no consistent speedup. Forcing lookup on prose adds work on rejected
tokens, so prefer auto for mixed requests.

| Backend | Model | Extraction matched / proposed | Extraction greedy / lookup (ms) | Prose matched / proposed | Prose greedy / lookup (ms) |
|---|---|---:|---:|---:|---:|
| CUDA | E2B | 55 / 55 | 1,506 / 1,497 | 12 / 520 | 5,440 / 14,294 |
| CUDA | E4B | 55 / 55 | 2,281 / 2,334 | 14 / 555 | 8,381 / 24,725 |
| CUDA | 12B | 56 / 56 | 5,638 / 5,685 | 7 / 605 | 18,083 / 59,726 |
| CPU | E2B | 22 / 22 | 4,592 / 4,562 | 0 / 26 | 5,171 / 8,049 |
| CPU | E4B | 22 / 22 | 17,063 / 17,182 | 0 / 29 | 17,952 / 24,743 |

### Reproducing the Gemma 4 checks

Run the GB10 CUDA regression with E2B, E4B or 12B and the CPU regression
with E2B or E4B. Each lookup request must match greedy token IDs and
finish reason. Every forced width must verify proposals. Repeat with
`--cases extract` and a 64-token CUDA or 24-token CPU limit to exercise
long accepted prefixes. Use a separate result directory for each case.
For the ordered CUDA control, set `ANTFLY_INFERENCE_CUDA_BATCHED_VERIFY=0`
and replace `--require-batched-verification` with `--require-ordered-verification`.
The second command checks the E2B regression with the batching switch
left at its default so the runtime must select ordered steps on its own.

```sh
python3 scripts/benchmark_prompt_lookup.py zig-out/bin/antfly-inference-dev \
  "$MODEL_DIR" "$RESULTS_DIR" --cases prose --tokens 256 --trials 1 \
  --backend-budget-mb 49152 --combined-budget-mb 81920 --host-budget-mb 49152 \
  --modes k2 k4 k8 auto --require-batched-verification

ANTFLY_INFERENCE_CUDA_Q4_0_LINEAR_Q8_1_DP4A=0 \
  python3 scripts/benchmark_prompt_lookup.py zig-out/bin/antfly-inference-dev \
  "$MODEL_DIR" "$RESULTS_DIR/linear-off" --cases prose --tokens 256 --trials 1 \
  --backend-budget-mb 49152 --combined-budget-mb 81920 --host-budget-mb 49152 \
  --modes k4 --require-ordered-verification

python3 scripts/benchmark_prompt_lookup.py zig-out/bin/antfly-inference-dev \
  "$MODEL_DIR" "$RESULTS_DIR/native" --backend native --cases prose --tokens 24 \
  --trials 1 --modes k4 k16 auto
```

## Research Basis

The current design is based on:

- NVIDIA CUDA Driver API documentation: the driver API lives in the driver
  `cuda` dynamic library and exposes `cu*` entry points; this matches a
  `dlopen("libcuda.so.1")` runtime contract.
- NVIDIA CUDA compatibility documentation: PTX embedded for a lower virtual
  compute capability can be JIT-compiled by the driver for later GPUs, but
  older PTX will not automatically exploit newer architecture features.
- OpenXLA PJRT documentation: PJRT is a uniform device API with device-specific
  plugin implementations. Antfly inference already exposes an `xla` backend choice that
  maps to PJRT when `enable_pjrt` is compiled.
- OpenXLA XLA:GPU documentation: XLA lowers StableHLO graphs through GPU
  compilation pipelines that can emit GPU kernels, including PTX-oriented code.
- OpenXLA StableHLO quantization documentation: StableHLO quantization is
  uniform per-tensor/per-axis quantization; GGUF's block-packed formats such as
  `Q4_0`, `Q8_0`, and K-quants are not naturally represented as one StableHLO
  quantized `dot_general`.
- XLA custom-call documentation: XLA FFI can call host functions that receive a
  CUDA stream and launch CUDA kernels, but that API is still experimental. It is
  useful as an escape hatch, not the core dependency-free CUDA backend.
- GGUF/ggml practice: common GGUF files carry mixed tensor formats including
  F16/BF16/F32 plus block quantized legacy, K-quant, I-quant, and newer formats.

Reference links:

- https://docs.nvidia.com/cuda/cuda-programming-guide/03-advanced/driver-api.html
- https://docs.nvidia.com/cuda/cuda-programming-guide/
- https://docs.nvidia.com/cuda/cuda-driver-api/
- https://openxla.org/xla/pjrt
- https://openxla.org/xla/gpu_architecture
- https://openxla.org/stablehlo/quantization
- https://openxla.org/stablehlo/spec
- https://openxla.org/xla/custom_call
- https://huggingface.co/docs/hub/en/gguf

## Strategic Decision

Use two lanes, with different jobs:

| Lane | Role | Dependencies | Best Fit | Not Best Fit |
|---|---|---|---|---|
| Native CUDA driver backend | Primary GGUF inference path | `libcuda.so.1` only at runtime | Quantized GGUF linears, resident weights, decoder fast paths | Full compiler optimization, arbitrary model graphs |
| XLA/PJRT | Optional compiled-graph path | PJRT plugin and XLA artifacts | Dense/static graph inference, safetensors/ONNX-style graph exports, correctness comparison | Direct block-packed GGUF quant matmul without custom calls |

Do not make XLA a prerequisite for CUDA. The native CUDA path should be useful
when the only NVIDIA component visible in the container is the driver mounted by
the node.

Do not require cuBLAS for the first production path. Optional cuBLASLt dispatch
is allowed for dense F16/BF16 matmul when the libraries are present, but the
driver-only kernels still need to preserve correctness and coverage for
dependency-light deployments and GGUF packed-weight formats.

## Existing Codebase Fit

Relevant local state:

- `pkg/inference/src/native_backend_choice.zig` already has `xla`, mapped to
  `BackendKind.pjrt` for compiled partitions.
- `pkg/inference/src/graph/compiled_pjrt.zig`,
  `pkg/inference/src/graph/pjrt_compiler.zig`, and
  `pkg/inference/src/graph/pjrt_executor.zig` already define the PJRT lane.
- `pkg/inference/src/graph/quant_matmul.zig` already provides the shared
  quantized matmul vocabulary: dispatch buckets, row buckets, packed format
  descriptors, and operator support.
- `pkg/inference/QUANT_KERNEL_COMPILER.md` documents the shared build-time
  quant kernel spec/codegen flow and promotion evidence policy used by Metal
  today and CUDA artifacts later.
- `pkg/inference/src/gguf/tensor_types.zig` and
  `pkg/inference/src/gguf/quant_codec.zig` are the canonical GGUF type and
  dequantization references.
- `pkg/inference/src/ops/native_compute.zig`,
  `pkg/inference/src/ops/metal_compute.zig`, and
  `pkg/inference/src/ops/wasm_compute.zig` already contain quantized matmul
  behavior and fallback patterns.
- `build.zig` exposes `-Dcuda` and `-Dcuda-artifacts` for embedding checked-in
  CUDA artifacts without invoking CUDA tooling during normal builds.

The CUDA work should integrate through these existing contracts instead of
creating another quant selector or model-specific backend path.

## CUDA Runtime Contract

CUDA support is optional and probe-based:

- On startup, try `dlopen("libcuda.so.1")`.
- Resolve only the CUDA Driver API symbols Antfly inference uses.
- Call `cuInit`, enumerate devices, and select one device.
- Prefer retaining the device primary context so Antfly inference composes with other
  driver users in the same process. Backend-owned contexts are acceptable for
  isolated smoke tests, but not the production default.
- Use one default stream per CUDA backend instance at first. Add extra streams
  only after there is measured overlap to exploit.
- If any probe step fails, mark CUDA unavailable and keep the existing fallback
  chain.
- Keep all driver handles behind Zig-owned `CudaDriver` and `CudaContext`
  tables.
- All device allocations, streams, modules, functions, and events are owned by
  the CUDA backend and released by backend teardown.

Initial symbol set:

- `cuInit`
- `cuDriverGetVersion`
- `cuDeviceGetCount`
- `cuDeviceGet`
- `cuDeviceGetName`
- `cuDeviceComputeCapability`
- `cuDevicePrimaryCtxRetain`
- `cuDevicePrimaryCtxRelease`
- `cuCtxSetCurrent`
- `cuStreamCreate`
- `cuStreamSynchronize`
- `cuStreamDestroy`
- `cuMemAlloc`
- `cuMemFree`
- `cuMemcpyHtoDAsync`
- `cuMemcpyDtoHAsync`
- `cuMemcpyDtoDAsync`
- `cuModuleLoadDataEx`
- `cuModuleUnload`
- `cuModuleGetFunction`
- `cuLaunchKernel`
- `cuGetErrorName`
- `cuGetErrorString`

Add events, graph launch, stream-ordered allocation, virtual memory, and
multi-GPU APIs only after the single-device inference path is correct.

## GPU Compatibility

Compatibility floor:

| GPU | Compute capability | Role |
|---|---:|---|
| T4 | `sm_75` | Cheapest compatibility floor |
| A100 | `sm_80` | Existing high-throughput accelerator |
| L4 | `sm_89` | Preferred GKE cost/performance target |
| H100 | `sm_90` | High-end validation target |

Checked-in CUDA artifacts are generated with the pinned CUDA `13.2` toolkit.
The portable artifact is PTX ISA `9.2` for `compute_75` / `.target sm_75`.
CUDA 13.2 PTX does not load on the tested R580 driver API 13.0
(`CUDA_ERROR_UNSUPPORTED_PTX_VERSION`), so that configuration must use the
default fatbin until portable PTX is generated with a genuinely compatible
toolkit. Rewriting only the `.version` header is not safe: it loaded but failed
the q4_0 smoke tolerance. The default artifact is a fatbin
with cubins for the current validation targets and a `compute_75` PTX fallback:

- `sm_75` baseline cubin for T4 startup latency.
- `sm_80` cubin for A100.
- `sm_89` cubin for L4.
- `sm_90` cubin for H100.
- `sm_100`, `sm_110`, and `sm_120` cubins for Blackwell-generation targets.

Decision: release builds ship the multi-arch fatbin, not portable PTX alone.
`-Dcuda-artifacts=fatbin` is the `build.zig` default; the Linux GNU release
archives (`scripts/packaging/build_zig_release_archive.sh`) build with
`-Dcuda=true` and no artifact override, and the CI/E2E build script defaults
`ANTFLY_CI_ZIG_CUDA_ARTIFACTS` to `fatbin`. Portable PTX alone is an explicit opt-in
(`-Dcuda-artifacts=portable`); CUDA 13.2 PTX does not load on the tested R580
drivers. Keep the `compute_75` PTX path even when fatbins are used by default.
Architecture-specific cubins must never be the only checked-in artifact.

## Kernel Artifact Policy

Normal builds must not invoke `nvcc`, `ptxas`, `clang --cuda`, or network
downloads.

Use this layout:

| Path | Purpose |
|---|---|
| `pkg/inference/src/ops/cuda/driver.zig` | Driver API dynamic loader |
| `pkg/inference/src/ops/cuda/context.zig` | Device/context/stream lifecycle |
| `pkg/inference/src/ops/cuda/buffer.zig` | Device memory and host copies |
| `pkg/inference/src/ops/cuda/kernels.zig` | Embedded PTX/fatbin module loading and diagnostics |
| `pkg/inference/src/ops/cuda/quant.zig` | GGUF format descriptors for CUDA |
| `pkg/inference/src/ops/cuda/cuda_compute.zig` | `ComputeBackend` implementation |
| `pkg/inference/src/ops/cuda/families/<family>/` | Model-family dispatch and `State`; Qwen3.5 checkpoints (LightOnOCR, GLiDE) under `families/qwen35/` |
| `pkg/inference/src/ops/cuda/gated_delta_core.zig` | Gated DeltaNet linear-attention core shared by Qwen3.5 models |
| `pkg/inference/src/ops/cuda/kernels/*.cu` | Developer kernel sources |
| `pkg/inference/src/ops/cuda/artifacts/*.ptx` | Checked-in portable PTX |
| `pkg/inference/src/ops/cuda/artifacts/*.fatbin` | Checked-in multi-arch fatbins |

Build flags:

- `-Dcuda=true`: compile CUDA backend Zig code and embed checked-in artifacts.
- `-Dcuda=false`: current default; the backend is not yet enabled by default (see Open work).
- `-Dcuda-artifacts=portable`: embed the checked-in portable PTX only.
- `-Dcuda-artifacts=fatbin`: embed the checked-in multi-arch fatbin. This is
  the default.
- `-Dcuda-artifacts=sm89`: embed the checked-in SM89 cubin for an exact L4-class
  deployment or candidate gate; it is rejected on other compute capabilities.
- `-Dcuda-libs=auto`: use optional CUDA library acceleration when available.
- `-Dcuda-libs=required`: require CUDA libraries such as cuBLASLt to load.
- `-Dcuda-libs=off`: do not load optional CUDA libraries.

Use `scripts/regen-cuda-artifacts.sh --check` to verify CUDA artifacts and
`scripts/regen-cuda-artifacts.sh --write` to update them. Set `NVCC` or
`CUDA_HOME` for CUDA 13.2.86. For `--all` (the default) and `--sm89`, also set
`GLINER_NVCC` to the CUDA 13.2.78 compiler for the GLiNER cubins. The script
verifies portable PTX ISA `9.2` and `.target sm_75`, supported SM targets in the
fatbin, and required CUDA symbols before updating checked-in artifacts. CUDA-enabled CI may verify checked-in artifact freshness, but normal
CI should not need CUDA.
Fatbin generation explicitly uses `--compress-mode=speed -Xfatbin=-compress-all`
to favor fast module loading over the smallest file. This losslessly compresses
device code; the CUDA driver handles decompression at module load.
All supported cubins and the PTX fallback remain included. The compression
format requires drivers from CUDA 12.4 or newer; it does not reduce model
weights, runtime device allocations, or the PTX ISA driver requirement above.
The equivalent Linux CUDA 13.2 build target is
`zig build cuda-artifacts-check`.

## Quant Kernel Compiler Lane

Quant matmul codegen is a build/dev-time lane, not runtime JIT. The compiler
spec lives in `pkg/inference/src/graph/quant_kernel_compiler.zig`; generated
dev candidates and manifests live under `pkg/inference/src/ops/cuda/generated`
and `pkg/inference/src/ops/metal/generated`. The unified generated-artifact
registry currently has 7 production-qualified, runtime-default-off Metal routes
and 21 non-promoted CUDA
entries. The Metal lane covers 25 small-batch quant routes across
Q2/Q3/Q4/Q5/Q6/Q8 families, plus opt-in generated RMSNorm, decode-1x paged
attention, and flash-prefill attention. `QUANT_KERNEL_COMPILER.md` is the
authoritative route and evidence inventory.

Use `zig build quant-kernel-codegen -- --check` to verify generated sources and
manifests, or `zig build quant-kernel-codegen -- --write` after intentionally
changing the spec. Standalone generated CUDA source files are never direct
artifact inputs. The canonical `artifacts/inference_cuda_kernels.cu` contains
both benchmark-qualified generated kernels and a compiler-managed region of
default-off, runtime-wired dev candidates; the manifest records the distinction.
Promotion requires correctness and sequential benchmark evidence, then CUDA
13.2 artifact regeneration.

Use `zig build quant-kernel-local-check -Dmetal=false -Dcuda=false` for the
cross-platform compiler gate: generated-source freshness, compiler/renderer and
CUDA evidence unit tests, and CUDA artifact source-policy checks. Pull-request
Zig CI runs this host-only gate explicitly, and the ordinary package `test` step
also enforces source freshness and source policy. On macOS, use
`quant-kernel-metal-local-check -Dmetal=true -Dcuda=false` for generated Metal
compile and on-device evidence. Neither replaces the Linux CUDA 13.2
`zig build cuda-artifacts-check` gate.

Use `zig build quant-kernel-metal-runtime-check -Dmetal=true -Dcuda=false` for
the dev-only generated MSL runtime correctness check; add
`-- --evidence-out /private/tmp/antfly-quant-metal-evidence.json` to persist the
same sequential correctness and handwritten-baseline timing evidence as JSON.
Add `--repeat-runs N` to aggregate sequential timings by median. Metal promotion
evidence requires at least 5 repeats, records `minimum_speedup`, and currently
requires both median and repeat-stability speedup of at least `1.02` over the
handwritten baseline for every promoted-kernel case.
Use `-- --check-evidence PATH --require-promotion-ready --require-kernel KERNEL`
to fail a promotion attempt for one candidate when the evidence is still
dev-only, lacks a baseline, misses the speed gate, or loses to the handwritten
route. Promotion evidence paths are kernel-specific and must include `KERNEL`;
the generated artifact manifest pins the exact evidence and check commands for
each Metal candidate.

From `pkg/inference`, the first lazy target evidence uses the manifest-pinned
portable fatbin and benchmark commands:

```sh
nvcc -fatbin \
  -gencode=arch=compute_75,code=sm_75 \
  -gencode=arch=compute_80,code=sm_80 \
  -gencode=arch=compute_89,code=sm_89 \
  -gencode=arch=compute_90,code=sm_90 \
  -gencode=arch=compute_75,code=compute_75 \
  src/ops/cuda/generated/quant_kernel_q4_k_small_batch_bias_gelu.cu \
  -o /tmp/antfly_q4_k_small_batch_bias_gelu_f32_v1.fatbin

zig-out/bin/antfly-inference-dev bench-cuda \
  --warmup-iters 5 \
  --measure-iters 50 \
  --quant-compiler-lazy-target \
  --quant-compiler-generated-ptx /tmp/antfly_q4_k_small_batch_bias_gelu_f32_v1.fatbin \
  --quant-compiler-repeat-runs 3 \
  --quant-compiler-evidence-out src/ops/cuda/generated/evidence/q4_k_small_batch_bias_gelu_benchmark.json

zig-out/bin/antfly-inference-dev bench-cuda \
  --quant-compiler-check-evidence src/ops/cuda/generated/evidence/q4_k_small_batch_bias_gelu_benchmark.json \
  --quant-compiler-require-promotion-ready
```

The `--quant-compiler-*-ptx` option names are retained for CLI compatibility,
but the loader accepts any CUDA module image. Generated benchmark fatbins carry
`sm_75`, `sm_80`, `sm_89`, and `sm_90` SASS plus a `compute_75` PTX fallback, so
the evidence command runs on those architectures without asking an older driver
to JIT CUDA 13.2 PTX ISA.

That final check is intentionally a promotion gate: it fails while the CUDA
candidate is still dev-only.

## GLiNER2 CUDA Q4 Span Kernels

The complete FP16 encoder, generated tensor-core attention, Fastino comparison,
correctness evidence, production dispatch policy, and remaining work are
documented in [`models/gliner2/CUDA.md`](models/gliner2/CUDA.md).

CUDA GLiNER2 span-head weights use resident `Q4_K` kernels by default when the
checked-in CUDA module exposes the required GLiNER span primitives. This avoids
upload-time dequantization for `span_rep.span_rep_layer.*.weight` tensors and
keeps the span head on packed weights.

Runtime overrides:

- `ANTFLY_CUDA_DISABLE_GLINER_SPAN_Q4_KERNELS=1`: use the fp32-upload span
  path instead of the resident GLiNER span `Q4_K` kernels.
- `ANTFLY_CUDA_ENABLE_GLINER_SPAN_Q4_KERNELS=0`: legacy opt-out alias for the
  same behavior.
- `ANTFLY_CUDA_DEQUANTIZE_QUANT_WEIGHTS=1`: force upload-time dequantization
  for quantized weights.

## GLiNER2.5 Multi and Decide-1B

The inference runtime has separate CUDA profiles for the multilingual boundary
models and the Ettin/ModernBERT decision encoder. The nested encoder config
selects the architecture; a span wrapper no longer implies DeBERTa. The new
profiles do not change GLiNER training or the existing Metal dispatch policy.

| Checkpoint | Implemented CUDA path | Context policy |
|---|---|---|
| `fastino/gliner2.5-multi-v1` | Boundary extraction and classification heads | Explicit boundary windows |
| `fastino/GLiNER2.5-multi-Decide` | Boundary classification and typed decisions | Explicit classification windows |
| `fastino/GLiNER2.5-Decide-1B` | Label-marker MLP over Ettin/ModernBERT | Native 7,999 encoder tokens, including schema |

Distinct decision rows are grouped by encoded length, padded with independent
attention/marker masks, and scattered back to request/task order. Default
physical batches are bounded to 64 rows and 16,384 padded tokens. CUDA boundary
requests and classification windows also batch through the managed executor;
boundary requests queue before reserving device scratch, so waiting requests do
not each reserve the same session workspace, and a queued client disconnect
drains with no device reservation or kernel launches. The Ettin attention
primitive handles both sliding and full attention without materializing a
quadratic score tensor, including fully masked rows. Boundary inference has a
separate tiled FP32 attention kernel; training keeps its versioned replay
implementation. The ModernBERT profile fuses QKV splitting and full-head
split-half RoPE. The BPE tokenizer applies the tokenizer's declared NFC
normalization (including composition exclusions) before pre-tokenization,
protecting added tokens.

### Qualification status

These model families remain **pending release qualification**. No release
capability rows or registry model pins are granted by the diagnostic tools,
and the opt-in HTTP and managed-window tests use a test-only boundary
qualification override. Exact upstream revisions, file hashes, source hashes,
FP32 oracle captures, and capacity fixtures live in
`testdata/gliner25/family/manifest.json`; retained reports, compressed samples,
and passing/rejected candidate summaries are under
`testdata/gliner25/family/evidence/` (`evidence/summary.json`).

Gates every candidate must pass before release capabilities are published:

- Paired performance: at least 30 AB/BA pairs and 200 tail samples per case or
  capacity cell, compared against the fastest quality-valid Fastino
  attention/dtype profile (`reference_dtype` and `reference_weight_dtype` are
  reported separately). Both the aggregate geometric speedup and every
  per-cell 10% regression guard must pass; an aggregate pass does not override
  a failing cell. Harnesses always emit `qualification: false`.
- Public holdout: 200 deterministically selected
  [MASSIVE test examples](https://huggingface.co/datasets/AmazonScience/massive)
  per language (English, French, German, Spanish, Arabic, Hindi, Japanese,
  Chinese; selection pinned under `testdata/gliner25/family/holdout/`). Each
  language must independently reach 99.5% agreement with Fastino FP32; token
  drift or host fallback fails the campaign. `--task entities` and
  `--task structured` (pinned `holdout/structured_schema.json`) extend the
  comparison to entities, attributes, relations, and records; a head with no
  reference predictions fails. JointIE and other record modes still need their
  own holdouts.
- The approved `--source-span-policy original_text` compatibility comparison
  excludes only Fastino predictions whose spans include its single synthetic
  terminal period beyond the original text; it never clips spans or changes
  native decoding, and does not grant qualification.
  `recheck_family_holdout.py` re-evaluates a pinned strict capture without
  rerunning inference.
- Serving concurrency, long-window performance, cancellation/OOM recovery.

Current results (NVIDIA L4): Decide-1B FP16 passes all ten capacity cells
against Fastino SDPA FP16 (1.123× geometric speedup) and matches all 1,600
holdout documents; both it and Fastino FP32 score 643/1,600 (40.19%) against
MASSIVE gold intents. Multi passes all ten extraction fixtures and every per-cell
guard (5.44× geometric speedup vs Fastino FP32 eager); Multi FP32 matches all
1,600 classification documents and passes the entity and structured holdouts
under the source-span policy. Multi-Decide FP16 reaches 1.53× geometric
speedup but fails three capacity cells (512/B8, 2048/B1, 2048/B8) and matches
1,599/1,600 holdout documents. Multi FP16 failed the per-language holdout gate.
Multi-Decide FP32 passes the HTTP concurrency 1/4/16 test with every lease
released. A cuBLASLt bias-epilogue candidate changed holdout selections and was
removed from dispatch; FP32 bias addition stays separate from FP16 matmul.

> **Relocated:** The campaign-by-campaign measurement narrative, per-language
> match counts, and the Q8 mirror long-context tables →
> [history/gliner2/cuda-family-qualification.md](../../../docs/design/inference/history/gliner2/cuda-family-qualification.md).

### Precision policy

`/decisions` accepts optional `long_document` with `mode`, `window_words`,
`overlap_words`, and `max_windows`. Omission keeps over-limit rejection.
Window mode is limited to qualified boundary decision models; Decide-1B keeps
its native context policy. Preload configuration accepts `cuda_precision`:

```json
{"kind":"extractor","name":"fastino/GLiNER2.5-Decide-1B","backend":"cuda","cuda_precision":"fp32"}
```

`auto` currently resolves to FP32. Managed loads reject explicit `fp16`/`bf16`
with `UnqualifiedGlinerCudaPrecision` until release evidence is available.
Precision is part of both resident and in-flight model identity.

The public Decide-1B CUDA route uses the pinned all-F32 checkpoint and the
existing span service envelope of one request item, up to 64 prepared sequences,
and up to 1,024 encoder tokens per sequence. The 7,999-token marker-classifier
measurements and the split Q8_0 benchmark use separate qualification profiles.
The pinned Multi-Decide checkpoint has separate CUDA rows for bounded,
single-window extraction and typed decisions. Those rows preserve the
individual prompt bounds from the captured reference cases.

Diagnostic constructors may measure reduced-precision candidates. For
Decide-1B only encoder matrix weights are reduced; embeddings, norms,
classifier weights, and logits remain FP32, and attention uses masked FP16
tensor-core tiles with FP32 online softmax/output accumulation. The boundary
diagnostic worker accepts `--precision fp16` (reduces encoder projections and
attention; projection mirrors are model-owned and reject non-finite or
overflowing values) and `--attention-only 1` (or `--attention-only` on the
Python harness) to retain FP32 projections. Relative-position tiles use the
exact processor bucket map and the original exponential calculation.
`ANTFLY_GLINER25_FAMILY_CUDA_PRECISION=fp16` selects the candidate precision in
the opt-in tests; its per-manager override exists only in test builds.

### Decide-1B Q8_0 bundle

The split Q8_0 Decide-1B bundle from
[Metal PR #1033](https://github.com/antflydb/antfly/pull/1033) has an offline
CUDA route. Use the immutable
[Hugging Face revision](https://huggingface.co/antflydb/gliner2.5-decide-1B-gguf/tree/5c61a1a39ad4c6865d0e0ff98a7ac507e8c35cef).
Both GGUF files, all sidecars, the 199-tensor inventory, and exact encoder
geometry are authenticated before CUDA upload; shadowed tensor names and other
packed formats are rejected. The 113 encoder matrices (including token
embeddings) retain Q8 storage; norms, classifier, and auxiliary heads stay F32.
Q8 tensor-core projections use FP16 operands and F32 accumulation/output.
Explicit diagnostic `fp16`/`bf16` upload precision is rejected for packed-only
source weights.

- `ANTFLY_CUDA_QMATMUL_VARIANT=legacy`: direct Q8/F32 arithmetic without the
  tensor-core weight packs. Missing optional tensor-core symbols also retain
  the direct-Q8 path.
- `ANTFLY_CUDA_GLINER_1B_Q8_F16_MIRRORS=1`: opt-in cached FP16 mirrors for the
  112 typed encoder projections (replacing, not adding to, the Q8 tensor-core
  pack). From 512 through 7,999 tokens, complete mirror profiles use tiled FP16
  tensor-core attention with F32 online softmax; global layers use wider query
  tiles from 2,048 tokens. Host decoding uses a 16 KiB F32 tile and at most
  26.25 MiB FP16 staging per projection. Disabling the candidate or lacking its
  kernels retains Q8 execution.
- `ANTFLY_CUDA_GLINER_1B_Q8_F16_ATTENTION=0`: keep the mirrors but use the
  previous F32 attention route.

Reference (L4, batch 1, prepared-core median): the tiled-attention mirror route
reaches Python FP16 parity at 512 tokens (1.00×) and is 5.7% slower at 2,048
tokens; it passes all 14 published cases and the 512/2,048 capacity cases at
the 0.002 logit tolerance, but only five of eight longer multilingual holdouts
stay within that bound, so it does not qualify FP16 numerics or CUDA serving.
The exact Q8 bundle does not acquire CUDA `/decisions` qualification from the
Metal PR or this offline benchmark.

Reproduce the offline comparison without adding model files or large fixtures
to Git (run from `zig/pkg/inference`):

```sh
MODEL=/tmp/gliner-decide-q8
hf download antflydb/gliner2.5-decide-1B-gguf \
  antfly_inference_bundle.json config.json encoder_config/config.json \
  tokenizer.json tokenizer_config.json gliner2-encoder.Q8_0.gguf gliner_head.gguf \
  benchmark-cases.json validation.json \
  --revision 5c61a1a39ad4c6865d0e0ff98a7ac507e8c35cef --local-dir "$MODEL"
python scripts/gliner25/prepare_decide_quant_capture.py \
  --cases "$MODEL/benchmark-cases.json" --validation "$MODEL/validation.json" \
  --output /tmp/gliner-decide-q8-cases.json
zig build bench-gliner-decide-quant-build test-gliner-decide-quant \
  -Dcuda=true -Dmetal=false -Doptimize=fast -j1
zig build test -Dtest-filter='GLiNER Decide CUDA' \
  -Dcuda=true -Dmetal=false -Doptimize=fast -j1
ANTFLY_CUDA_DISPATCH_STATS=1 \
  zig-out/bin/antfly-inference-gliner-decide-quant-bench \
  --model-dir "$MODEL" --capture /tmp/gliner-decide-q8-cases.json \
  --backend cuda --warmups 3 --reps 10 --tolerance 0.002
```

The capture builder binds published input IDs to the independently decoded Q8
oracle rather than the original FP32 checkpoint. The benchmark verifies exact
token IDs, finite logits, and absolute errors on every run, and reports both the
full loaded pipeline and the prepared encoder/classifier/readback clock. For
paired measurements use the persistent worker controller, which keeps all
routes and the decoded-Q8 PyTorch FP16 SDPA model resident and runs them in
balanced permutations (the output directory must be new):

```sh
python scripts/gliner25/benchmark_decide_quant.py \
  --model-dir "$MODEL" --capture /tmp/gliner-decide-q8-cases.json \
  --native zig-out/bin/antfly-inference-gliner-decide-quant-bench \
  --pairs 30 --tails 200 --warmups 3 --output /tmp/gliner-decide-q8-paired
```

### Reproduction

Build optimized workers from `zig/pkg/inference`:

```sh
zig build bench-gliner25-decide-build bench-gliner25-cuda-build \
  -Dcuda=true -Dmetal=false -Doptimize=fast
ANTFLY_LAYA_BACKEND=cuda zig build test -Dcuda=true -Dmetal=false \
  -Dtest-filter='GLiNER CUDA long attention'
python -m unittest discover -s scripts/gliner25 -p test_family_contract.py
```

Use the pinned Fastino environment specified by the manifest, with `psutil`
installed. When testing the raw 1B artifact provide explicit
classification-head metadata (`model_manifest.json` with `type: extractor`,
`tasks: [extract, decide]`, `capabilities: [classification, typed_decisions]`,
`inputs: [text]`, and `gliner_classification_head: label_marker_mlp`); raw
Multi-Decide directories need the same task/capability metadata without the
`gliner_classification_head` field. These local declarations select routing;
they do not grant release qualification.

```sh
python scripts/gliner25/check_family_decisions.py \
  --native zig-out/bin/antfly-inference-gliner25-decide-bench \
  --model-dir /models/decide-1b \
  --cases testdata/gliner25/family/decide_1b/capacity_cases.json \
  --oracle testdata/gliner25/family/decide_1b/capacity_oracle_fp32.jsonl \
  --output /tmp/decide-1b-parity.json
python scripts/gliner25/benchmark_family.py \
  --native zig-out/bin/antfly-inference-gliner25-decide-bench \
  --python /path/to/reference/bin/python --model-dir /models/decide-1b \
  --model decide_1b --attention sdpa --output /tmp/decide-1b-paired
python scripts/gliner25/family_oracle.py \
  --model multi_decide --model-dir /models/multi-decide --dtype fp32 \
  --cases testdata/gliner25/family/multi_decide/capacity_requests.json \
  > /tmp/multi-decide-capacity-oracle.jsonl
```

For Multi-Decide select `--model multi_decide` and
`zig-out/bin/antfly-inference-gliner25-cuda-bench` as the native worker;
`--model multi` checks the full boundary fixture suite. For Multi-Decide
capacity campaigns pass `--cases`, `--native-cases`, and `--oracle` with its
`capacity_requests.json`, `capacity_cases.json`, and
`capacity_oracle_fp32.jsonl` fixtures. Use `--reference-weight-dtype fp16` with
`--reference-dtype fp16` to measure reduced resident Fastino weights (the
default keeps FP32 resident weights). `--stop-on-regression` stops a campaign
after the first measured performance failure without discarding samples; a
completed campaign also exits unsuccessfully when any guard fails.
`score_family_classification.py` scores pinned captures against MASSIVE gold
intent labels without rerunning inference.

```sh
python scripts/gliner25/check_family_holdout.py \
  --native zig-out/bin/antfly-inference-gliner25-cuda-bench \
  --python /path/to/reference/bin/python --model multi_decide \
  --model-dir /models/multi-decide --precision fp16 \
  --output /tmp/multi-decide-public-parity
python scripts/gliner25/check_family_reference_holdout.py \
  --python /path/to/reference/bin/python --model multi_decide \
  --model-dir /models/multi-decide --dtype fp16 --weight-dtype fp16 \
  --attention flashdeberta \
  --oracle-report testdata/gliner25/family/evidence/l4_multi_decide_fp16_compact_public_classification/report.json \
  --output /tmp/fastino-multi-decide-public-parity
ANTFLY_GLINER25_FAMILY_MODEL_DIR=/models/multi-decide \
  zig build test -Dcuda=true -Dmetal=false \
  -Dtest-filter='GLiNER family CUDA typed decisions'
```

The opt-in HTTP test sends loopback requests at concurrency 1/4/16, compares
them with serial results, and checks admission cleanup. The model-backed
managed window test covers 2/8/32 windows per document, window batch sizes one
and four, pre-cancelled and interrupted calls, and identical retry responses;
paired window performance is still required.

## Gemma4 And TurboQuant KV Status

Gemma4 CUDA defaults remain `f32` KV for production correctness. The optional
TurboQuant cache formats (`polar4`, `turbo3`) are available through
`--cache-dtype`, and CUDA now has an opt-in fully paged device path: compressed
keys are scored directly on device, values are stored as int8-per-head rows, and
attention resolves logical tokens through the CUDA block table instead of a
contiguous span assumption.

Current CUDA behavior:

- Default Gemma4 CUDA runs through the existing f32 device KV read/write and GQA
  attention path.
- `--cache-dtype polar4` stores device K rows in packed 4-bit Polar4 format and
  scores Q against compressed K directly.
- `--cache-dtype turbo3` stores device K rows as packed 3-bit keys plus the
  deterministic residual sketch and scores Q against both pieces directly.
- Both TurboQuant dtypes store CUDA V rows with the same int8-per-head value
  codec used by host KV storage, then dequantize V inside the decode attention
  kernel.
- `ANTFLY_CUDA_DISABLE_TURBOQUANT_COMPRESSED_V=1` keeps compressed K but forces
  f32 V storage for A/B testing.
- Unsupported shapes, missing CUDA symbols, stale artifacts, or
  `ANTFLY_CUDA_DISABLE_TURBOQUANT_KV=1` fall back to the existing non-compressed
  path.

`polar4` is a production-candidate opt-in compressed-K/compressed-V path with
zero host attention fallback on the workloads checked so far. It is not the
CUDA default yet: 12B Q4 f32/polar4 output matched deterministically in a
32-token raw check, but E2B f32/polar4 output diverged, so promotion needs an
explicit quality/parity acceptance gate, not just the runtime gate (see
History and Evidence for the dated measurement run). `turbo3` is functional
and resident but remains experimental — it is slower than `polar4` on L4
decode workloads and can change output quality more aggressively.

The measured win from the CUDA block-table upload cache is memory residency
and lower KV metadata overhead, not higher decode throughput: it cuts the
volume of block-table uploads needed to keep the paged device KV path
resident, which is why `polar4`/`turbo3` promote on residency and fallback
behavior rather than on raw tok/s.

User-facing E2B CUDA smoke from the repository root:

```sh
zig/pkg/inference/zig-out/bin/antfly-inference-dev generate \
  .models/unsloth/gemma-4-E2B-it-qat-GGUF/gemma-4-E2B-it-qat-UD-Q4_K_XL.gguf \
  "Give a one sentence summary of Korean history." \
  --backend cuda \
  --max-tokens 128 \
  --print-timing \
  --print-token-count
```

If running from `zig/pkg/inference/zig-out/bin`, pass an absolute model path.
The model loader treats the first argument as a model path relative to the
current working directory, so `./antfly-inference-dev generate .models/...` from the
binary directory will fail with `NoTokenizerFound`.

```sh
./antfly-inference-dev generate \
  /abs/path/to/antfly/.models/unsloth/gemma-4-E2B-it-qat-GGUF/gemma-4-E2B-it-qat-UD-Q4_K_XL.gguf \
  "Give a one sentence summary of Korean history." \
  --backend cuda \
  --max-tokens 128 \
  --print-timing \
  --print-token-count
```

Optional `polar4` E2B smoke:

```sh
zig/pkg/inference/zig-out/bin/antfly-inference-dev generate \
  .models/unsloth/gemma-4-E2B-it-qat-GGUF/gemma-4-E2B-it-qat-UD-Q4_K_XL.gguf \
  "Give a one sentence summary of Korean history." \
  --backend cuda \
  --cache-dtype polar4 \
  --max-tokens 128 \
  --print-timing \
  --print-token-count
```

Validation ladder for compressed KV:

```sh
zig build -Dcuda=true

zig/pkg/inference/scripts/regen-cuda-artifacts.sh --check --all

zig/pkg/inference/zig-out/bin/antfly-inference-dev cuda-info --smoke

zig/pkg/inference/scripts/gemma4/validate_cuda_turboquant_gemma4.sh --quick

zig/pkg/inference/zig-out/bin/antfly-inference-dev generate \
  /path/to/gemma4-12b-target \
  "Write one sentence about ants." \
  --backend cuda \
  --cache-dtype polar4 \
  --max-tokens 16 \
  --temperature 0 \
  --print-token-ids \
  --print-timing

zig/pkg/inference/zig-out/bin/antfly-inference-dev generate \
  /path/to/gemma4-12b-target \
  "Write one sentence about ants." \
  --backend cuda \
  --cache-dtype turbo3 \
  --max-tokens 16 \
  --temperature 0 \
  --print-token-ids \
  --print-timing
```

### Gemma 4 A4B defaults and rollback

CUDA qualifies one fail-closed Gemma 4 26B-A4B configuration: NVIDIA SM89,
30 MoE layers, 128 experts, top-8 routing, hidden size 2816, intermediate
size 704, and Q4_0 expert projections, with all packed experts resident.
Only full residency is supported: a streamed request, mismatched device,
geometry or quantization, missing required kernel, or insufficient memory
envelope fails model load instead of selecting host MoE execution.

The default CUDA A4B load policy is full residency loaded through a bounded
pinned-host pipeline; an explicit A4B budget flag is unnecessary for the
qualified model, although the global backend/combined budgets must still
admit the allocation. `ANTFLY_A4B_LOAD_STRATEGY=legacy` is the rollback to the
prior loader. `pipeline` fails closed on pinned-staging/worker/host-allocation
problems, while `auto` falls back to `legacy` only in those same cases.

`ANTFLY_A4B_PREPARED_PACK` (auto, off, required) controls whether an offline-built balanced expert pack
(`antfly-inference-dev gpt pack --model <dir>`) is used instead of the canonical GGUF. The
default `auto` policy uses `$MODEL/a4b-cuda-pack-v2` when present; an absent
pack uses the canonical GGUF normally, and a stale, malformed, or
geometry-mismatched optional pack emits a warning before falling back to the
canonical GGUF. `required` rejects any of those fallback conditions instead
of silently using the GGUF, and `off` always forces the canonical GGUF.
Pack manifests bind to a relocatable source fingerprint and preserve
per-shard SHA-256 digests for offline verification.

For rolling workers, clean checkpoint pages remain in the reclaimable kernel
page cache after a successful full-residency upload. Use
`ANTFLY_A4B_DROP_HOST_CACHE_AFTER_LOAD=1` when host-memory pressure matters more
than replacement-worker admission. Server `startup_strategy: "prefetch"` can
warm the canonical GGUF or an installed prepared pack without creating a CUDA
session; this is an operator-controlled cache-warming mechanism, not a
promised restart-speedup, since its benefit depends on the deployment's
host-memory and storage topology.

For field isolation of the CUDA post-FFN normalization fusion, set
`ANTFLY_INFERENCE_CUDA_DISABLE_A4B_PARALLEL_FFN_POST_RESIDUAL=1`. The request
then uses the shared unfused graph path; model admission and every other
qualified CUDA A4B kernel remain unchanged.

## Inkling 2 Mini on NVIDIA GB10

The local `antfly-inference-inkling2-cuda` generator runs the released
Thinking Machines Inkling 2 Mini safetensors checkpoint for text and image
input. The GB10 qualification uses SM121, NVIDIA driver 580.178.04, and the
checkpoint revision `7a67ae2314b44ef05c87fd1d4d311c58aaeb18f6`. The
main weight shard SHA-256 is
`65e60f51aa1284d4fb022584908c315270334d991828bb774af60584523539d1`.
[Released checkpoint](https://huggingface.co/thinkingmachines/Inkling-2-Mini/tree/7a67ae2314b44ef05c87fd1d4d311c58aaeb18f6)

GB10 uses BF16 expert activations for decode, image prompts, and shorter
text prompts. Long text prefill on GB10 uses block-scaled NVFP4 and MXFP8
activations through first-token selection. Both paths accumulate in FP32.
Use `--quantized-experts` to run the CLI with block-scaled activations
throughout generation.

The CLI enables fast matvec by default on GB10 (SM121). Use
`--no-fast-matvec` to select cuBLAS for the attention and controller
projections. Other devices can still opt in with `--fast-matvec`.

The experimental GB10 CLI flag `--int8-attention` packs the single-token
attention projection weights as signed INT8 with one FP32 scale per 256
weights. The kernel reads BF16 activations, accumulates in FP32, and
writes BF16 projections. Multi-row prefill uses BF16 projections. The
experimental mode passed 24 independent text and image logit checks
with all reference greedy winners and a worst centered p99 error of
0.5971. Quantized projections can change full greedy continuations.

Single-stream greedy runs on the same Spark used identical prompt token
IDs, speculation disabled, and one low-contention round per length.
Antfly used the generator CLI and Unsloth used its pinned
`b12649-mix-c7059d6` HTTP worker with UD-Q4_K_XL and F16 KV.

| Prompt tokens | Output tokens | BF16 Antfly | INT8 Antfly | Unsloth |
| ---: | ---: | ---: | ---: | ---: |
| 48 | 1,024 | 40.98 tok/s | 47.23 tok/s | 43.63 tok/s |
| 10,586 | 128 | 37.90 tok/s | 43.15 tok/s | 39.98 tok/s |
| 32,848 | 128 | 33.40 tok/s | 37.53 tok/s | 34.93 tok/s |

The BF16 activation path passed all 24 independent full-vocabulary
comparisons against Transformers 5.24.0 on 2026-11-23. The cases cover 11 text
probes and one image in each of the cuBLAS and fast matvec modes. All
24 selected the reference greedy token. The worst centered p99 logit
error was 0.5354 against the 1.0 limit. The earlier block-scaled activation
path passed 18 of the same 24 cases.

The production fast matvec path delivered a median of 40.17 tokens/s
over three runs with 256 timed greedy decode steps and no speculation.
Rates ranged from 39.29 to 40.29 tokens/s on the five-token prompt
`The capital of France is`. The cuBLAS path measured 31.29 tokens/s.
The eight standalone CUDA images regenerated byte for byte. The existing
block-scaled matvec entries matched their previous instructions and
resource records on SM120 and SM121.

The production build passed the 8,194-token full-model run and the
32,768-token KV operator test. In 1,021 graph submissions, replay
matched eager logits bit for bit at the sampled positions. Compute
Sanitizer reported zero memory errors and leaks when instrumenting the
new expert kernels in text and image generation and zero synchronization
errors for captured text decode.

For global attention on GB10, eager prompt chunks with four or more rows in
multiples of four reuse each paged K/V read across four adjacent queries once
the chunk begins at position 8,192 or later. The 32K operator fixture with 16
queries averaged 8.90 ms with the serial chunks and 5.66 ms with shared reads
over 12 timed iterations per schedule. All BF16 output bytes matched, and
nine sampled values agreed with an independent FP64 calculation. The new
entry uses 80 registers and zero spills on SM121. All four existing entries
compiled to the same instructions on SM120 and SM121.

On a 32,848-token retrieval prompt, ReleaseFast CLI prefill fell from 350.74 s
at `46a65479c9` to 328.43 s with the new schedule. Each build ran the same
prompt once and returned the same text in three output tokens.
The ReleaseFast HTTP worker returned the correct answer on an 11,212-token
streaming retrieval prompt and released all request reservations afterward.

The GB10 BF16 MoE path groups routes by expert for 16-row Inkling prompt
chunks. Up to eight routes share each expert tile's weight reads, and both
projections reuse the same route table. The kernels scatter outputs back to
the original route slots and keep the existing split-K reduction order.
With 16 distinct embeddings, a resident NVFP4 layer's full FFN took 2.31 ms
with one route per tile and 1.51 ms with grouped routes. An MXFP8 layer took
4.69 ms and 2.74 ms, respectively. Each timing averaged 12 runs of the full
FFN. Outputs were bit-for-bit identical for both formats with distinct and
mixed repeated embeddings. Both projection entries use 40 registers and zero
spills on SM121. All six existing entries compiled to the same instructions
on SM120 and SM121.

Adding grouped expert projections reduced prefill on the same 32,848-token
retrieval prompt from 328.43 s to 216.31 s in the ReleaseFast CLI. On an
18,282-token prompt containing a CUDA manual, prefill went from 166.85 s to
107.65 s. Each build ran each prompt once, with identical output text for
each pair.
On the same warm 11,212-token HTTP request, time to first streamed token
fell from 102.76 s to 63.74 s. The response matched and the worker released
all request reservations.

For text prompts of at least 8,192 tokens on GB10, the CLI and HTTP worker
process the first 64 tokens in 16-row chunks and then use up to 64 rows per
chunk. The HTTP worker uses 16 rows while another decoder is active or a peer
is waiting for the GPU. The expert table supports 512 routes per chunk and
sizes its capacity from the maximum number of nonempty expert groups.

Unrestricted 32- and 64-row schedules passed greedy token parity at the
first logit checkpoint but exceeded the independent logit-error gates.
Keeping the first 64 tokens in 16-row chunks passed all 12 full-vocabulary
comparisons against Transformers 5.24.0, covering widths 16, 32, 64 and a
mixed 16/64 schedule at positions 65, 134 and 269. The worst centered p99
error was 0.668 against a 1.0 limit. Grouped BF16 expert outputs also matched
the one-route kernels bit for bit at all three widths for NVFP4 and MXFP8.
The widened route builder used 40 registers and zero spills on SM121. All
nine existing entry points kept identical compiled instructions on SM120
and SM121.

On the 10,586-token mixed-text prompt, the width-16 CLI took 59.35 s.
The exploratory 32- and 64-row schedules took 39.62 s and 28.87 s. The
qualified 64-row schedule with a 16-row prefix took 28.99 s. On the 32,848-token
retrieval fixture, the qualified build cut prefill from 216.31 s to 102.26 s.
Each timing used one run per build, excluded model loading, and returned
identical response text on each fixture.
With a concurrent 128-token decode, the 10,586-token HTTP request reached
its first streamed token in 38.00 s, down from 62.93 s with width 16. The
short stream's p99 gap between content events was 116.0 ms, compared with
116.6 ms on the frozen worker. Both streams matched the frozen responses,
and request reservations drained after the run.

The GB10 prefill kernel resolves each 16-token KV page once for four adjacent
queries and reuses the key and value loads. The softmax uses one exponentiation
per key while keeping the same FP32 accumulation order. The dispatch applies
to both global and sliding attention for chunk sizes of at least 16 query
rows in multiples of four, starting at position 1,024.

At 32K context with 64 query rows, global attention fell from 16.63 ms to
15.37 ms and sliding attention fell from 0.73 ms to 0.49 ms. All BF16 outputs
matched the frozen schedules bit for bit. The new global and sliding entries
use 80 and 94 registers respectively on SM121, with zero spills. The five
existing entry points kept identical compiled instructions on SM80, SM120
and SM121. On the 32,848-token fixture, CLI prefill fell from 102.26 s to
94.29 s with identical retrieval text.

With weights loaded and prompt reuse disabled, HTTP time to first streamed
token fell from 28.94 s to 26.27 s at 10,586 tokens and from 102.34 s to
93.79 s at 32,848 tokens. Both prompts returned the same retrieval text.
With a concurrent 128-token decode, the 10,586-token request reached its
first token in 35.61 s, down from 38.00 s. The short stream's p99 gap between
content events went from 116.0 ms to 114.2 ms. Request reservations drained
after the run.

The Tensor Core attention experiment prefilled the 32,848-token fixture in
62.97 s and returned the same retrieval text as the 102.26 s frozen path.
The single-BF16, compensated BF16, and global-only schedules each exceeded
the established independent centered-p99 logit gate on the stress sequence.
The page-sharing schedule used in that qualification matched the frozen
full-vocabulary logits bit for bit at positions 1,153 and 1,346
on both the stress sequence and the mixed-text fixture. Both schedules
exceeded the independent gate at position 1,346 on the stress sequence
and at both positions on the mixed-text fixture. All 24 cases in the
existing independent text and image qualification suite passed.

### Warm long-text prefill on GB10

Text prompts of at least 8,192 tokens use up to 2,304 rows per prefill chunk
on SM121. The first 64 tokens retain 16-row chunks. Prefill yields to a
waiting request after each chunk and takes 16-row chunks while decode or
another device turn is waiting. Admission accounts for the wider attention,
controller, expert, and KV staging buffers.

The long-prefill schedule writes each visit's K/V rows to their pages in
one launch. The Tensor Core attention tile shares each K/V load across a
GQA group. Sliding attention computes the BF16 relative projection inside
the tile. Global attention prefetches K/V into double-buffered shared
memory. Grouped NVFP4 projection prefetches 64-column expert tiles, and
the quantizers reuse each token's encoded blocks across its expert routes.

The matched vLLM run used `0.34.1rc1.dev159+ged686ccec` and an 8,192-token
prefill budget. On SM12x its NVFP4 expert kernel reuses each weight load
across groups of routed tokens and issues block-scaled Tensor Core
instructions. MXFP8 expands tiles to BF16 before the matrix multiply.
Its paged relative attention shares K/V across GQA heads and reads
sheared relative logits. The pinned 32,848-token trace spent 3.18 s in
NVFP4 expert GEMMs, 0.57 s in MXFP8 GEMMs, and 2.14 s in relative
attention and relative-bias projection.
[Inkling 2 Mini in vLLM](https://vllm-project.github.io/2026/11/20/inkling2-mini.html)
[SM12x expert kernels](https://docs.vllm.ai/en/latest/api/vllm/models/inkling2/nvidia/ops/moe_sm120/)

In matched warm HTTP runs on the same DGX Spark and checkpoint, each engine
returned `MARIGOLD` in three generated tokens. Prefix reuse and speculation
were off. Each median covers three requests after the first request at that
length.

| Prompt tokens | Earlier Antfly | Antfly median TTFT | vLLM median TTFT | Antfly overhead |
| ---: | ---: | ---: | ---: | ---: |
| 10,586 | 26.27 s | 3.717 s | 3.296 s | 12.8% |
| 32,848 | 93.79 s | 11.632 s | 10.375 s | 12.1% |

A concurrent 128-token decode matched its isolated response and usage.
The p99 gap between content events was 112.9 ms, and the 10,586-token
prefill reached its first token in 16.57 s. Request reservations returned
to their initial levels.

All 24 existing independent text and image cases passed. The new prefill
schedule passed both structured stress checkpoints, with centered p99
errors of 0.935 and 0.798 against the threshold of 1.0. The two mixed-text
diagnostic probes exceeded the same threshold on both schedules. The
centered p99 errors on those probes rose from 2.942 and 1.913 to 5.295
and 2.492. The 32K cache and abort checks passed across 48 visits. The
row-wise decoder crossed the 8,192-token boundary through position 8,194.

The mixed serving smoke passed with a 1 GiB test KV budget. The
four-client phase accepted all six requests. The 16-client overload
probe returned eight responses and eight retryable HTTP 503s. The
worker passed active and queued timeout, disconnect, over-budget
rejection, mixed batch, unload, and reload probes. A 256 MiB run hit
transient KV capacity under overlapping requests and returned a
terminal SSE error.

The HTTP worker admits up to four Inkling requests per loaded model, subject
to the server's work-unit and memory limits. It yields the CUDA turn after
each prefill chunk or decode step. On GB10, up to four ready greedy streams
can share attention output projection and a routed feed-forward pass while
keeping separate KV state.
`antfly_inference_inkling_batched_decode_tokens_total` counts tokens processed
in those batches. `antfly_inference_inkling_paired_decode_steps_total` counts
the two-stream batches.

On GB10, the ReleaseFast HTTP worker raised median aggregate throughput at
four clients from 36.6 to 42.1 tokens/s on a repeated prompt and from 34.4 to
38.6 tokens/s on four distinct prompts. Each median covers three trials of
96 output tokens per request against commit `8360c5450f`. All 12 distinct
responses matched their scalar references. The baseline differed on eight.
An exploratory batched cuBLAS output projection differed on two of four
distinct responses. The packed projection preserves the row-one reduction
order, and the router uses the row-one cuBLAS plan for each stream.
Packed batch output matched row-one BF16 bits and sampled CPU dots at widths
two through four. The compiled batch entry used 60 registers and zero spills
on SM120 and SM121.

DSpark requests take an exclusive model slot because the drafter owns shared
request workspace. DSpark uses block verification up to 8,192 reserved
context tokens. Beyond that limit, `force` verifies proposals with the
regular greedy decoder one token at a time and stops at the first mismatch.
`auto` uses regular decoding and reports `inkling_speculative_context_limit`,
since row-wise verification adds drafting work to the same target computation.
On the 11,067-token catalog retrieval case, the 16-row ReleaseFast CLI matched
the reference text and its 70-token output length, with 47 draft tokens
accepted. With the 64-row policy, greedy and forced DSpark matched each other
on a 46-token response that also retrieved the correct answer. DSpark
accepted 36 of 84 proposals with the wide policy.
With the 2,304-row policy, greedy and forced DSpark matched on the
70-token response, with 54 of 105 proposals accepted.

### Floodgates experiment on GB10

Floodgates drafted several tokens in one pass through the 24 stored layers,
using a learned mask and the deepest committed KV state. Inkling 2 Mini
repeats its 12-layer core three times, for 48 target layer visits. Skipping
the extra core passes still left 24 draft layer visits per proposal round,
plus target verification. The pilot author observed higher throughput with
the released DSpark multi-token predictor, which is the supported path.

A GB10 correctness check used a generated rank-one adapter and four prompts
of 5, 9, 1,022 and 1,026 tokens. Scalar verification matched all 24 greedy
output tokens on every prompt and preserved the committed sliding window.
Parallel verification diverged on the two short prompts. These measurements
cover verifier behavior. Trained-adapter acceptance and throughput were
outside this check. The pilot source is available at revision `7fd24fba43`.

### Global attention and DSpark on GB10

For eager single-row global attention at positions of 4,096 or more, one
CUDA block shares each K/V load across three query heads. The kernel keeps
the scalar dot-product and ascending-key softmax order. At position 32,866,
one attention visit took 0.717 ms, down from 0.852 ms, with bit-identical FP32
partials and BF16 output. The global Tensor Core prefill path caches the page
IDs for both K/V buffers and packs probability and residual BF16 pairs.
At position 32,768 with 2,304 query rows, one visit took 27.74 ms, down from
29.36 ms, with bit-identical BF16 output.

The warm HTTP comparison used the checkpoint and pinned vLLM build above,
matched prompt tokens per workload, and a 3 GiB KV budget for Antfly. Greedy
decode numbers exclude the first of 128 generated tokens. Medians cover
three short and two long decode runs per prompt. Every Antfly completion
matched the corresponding pre-change response, and the worker returned
its request reservations.

| Workload | Earlier Antfly | Antfly | vLLM |
| --- | ---: | ---: | ---: |
| 31-token story TTFT | 213 ms | 170 ms | 91 ms |
| 37-token code TTFT | 227 ms | 230 ms | 108 ms |
| 10,586-token retrieval TTFT | 3.717 s | 3.756 s | 3.296 s |
| 32,848-token retrieval TTFT | 11.632 s | 11.647 s | 10.375 s |
| 31-token story decode | 39.86 tok/s | 39.68 tok/s | 37.38 tok/s |
| 37-token code decode | 39.84 tok/s | 39.13 tok/s | 37.02 tok/s |
| 10,604-token decode | 31.93 tok/s | 32.40 tok/s | 34.21 tok/s |
| 32,866-token decode | 28.03 tok/s | 28.77 tok/s | 31.37 tok/s |

A one-batch short-prefill trial with fused greedy selection reached 91 ms
on the story and 101 ms on the code prompt in the warm CLI. Both first
tokens matched. The story diverged during the 128-token completion, so
the serving worker keeps the qualified chunk schedule.

The DSpark recurrent proposal keeps selected indices on the GPU for the
next embedding lookup and downloads up to seven indices at once. The BF16
expert path groups the eight verification rows by expert so matched routes
share weight loads. Native eight-row FFN timings for distinct embeddings
fell from 1.08 to 0.78 ms for NVFP4 and from 2.34 to 1.67 ms for MXFP8.
Both outputs were bit-identical with distinct and mixed repeated rows.
The same grouped path sped up the story prompt's 14-row prefill tail.
Forced DSpark code decode rose from 37.58 to 46.82 tok/s, with identical
greedy output. vLLM DSpark reached 61.86 tok/s. Forced Antfly DSpark
story decode rose from 19.32 to 24.43 tok/s and kept the existing block
verifier's divergence from greedy. vLLM DSpark reached 28.40 tok/s on
the story. An experimental row-wise verifier matched greedy at
31.78 tok/s on that prompt.

At 10,604 and 32,866 prompt tokens, forced row-wise DSpark matched the
128-token greedy completions at 25.60 and 22.14 tok/s respectively.
The automatic policy used regular greedy decode at 32.04 and 28.59 tok/s
on the same prompts. The worker recorded each policy outcome and released
all request reservations.

All 42 saved logit vectors matched the pre-grouping run bit for bit. The
CUDA replay comparison covered 1,024 tokens, and eager decode crossed
position 8,192 and completed through 8,194 tokens.

### Long greedy decode on GB10

Starting at position 4,096, the single-row global and 1,024-token sliding
schedules compute softmax weights from warp prefix maxima and retain the
scalar ascending-key FMA order. The global launch schedules neighboring K/V
heads together. After it reaches the rolling window, the decoder writes
both K/V planes with one paged scatter per visit.

At position 32,866, the regenerated kernels reduced a global visit from
0.716 to 0.663 ms and a sliding visit from 43 to 25 µs. The sweep matched
FP32 split records and BF16 outputs through 128K positions, including
sparse page tables and a nonzero sliding page origin. The paired K/V
scatter took 0.197 ms across 48 visits, down from 0.391 ms for two copies
per visit, with identical bytes in both planes. Parallel split combining
and dividing output features between warps produced smaller or
inconsistent gains in the operator sweep.

On the 32K full-model profile, the eight global attention visits fell
from 5.69 to 5.34 ms per token and the 40 sliding visits fell from 1.99 to
1.37 ms. The 10K and 32K fixtures produced identical token IDs for all
128 generated tokens. All 42 saved full-vocabulary logit vectors were
bit-identical, and both new SM121 entries used 40 registers with zero
spills.

Warm single-stream HTTP runs on Spark used the 3 GiB Antfly KV budget
with prefix reuse and speculation disabled. Each Antfly median covers
three 128-token greedy completions. The pinned vLLM medians cover two.
The six updated responses matched the frozen completions, and the worker
released its request reservations.

| Prompt tokens | Frozen Antfly | Current Antfly | vLLM |
| ---: | ---: | ---: | ---: |
| 10,604 | 32.64 tok/s | 33.51 tok/s | 34.21 tok/s |
| 32,866 | 28.92 tok/s | 29.92 tok/s | 31.37 tok/s |

The paged attention, hybrid KV, and decoder suites passed all 10 CUDA
tests, including rollover and eager decode through position 8,194.

### Long-context replay and single-token expert fusion

GB10 greedy decode can replay the 48 model visits once the position
reaches 8,192. At this length the global split count is fixed. Replay
derives the global split width, the sliding page origin, and query
normalization from the absolute device position. It uses the published
page tables and keeps separate graphs for the two convolution-history
buffers. The staged KV append still commits after the stream fence.

GB10 greedy requests that extend beyond the sliding window can also replay
within the initial 1,024 positions. The capture uses the window as its
bound and has separate graphs from the rolling phase. In 48 paired steps
near the window boundary, median latency fell from 28.41 ms to 25.90 ms.
Greedy token IDs matched eager decode across the rollover.

GB10 initial-window captures planned for at least 512 positions use the
shared three-query-head attention tile. Replay still derives the live key
range from the device position. Full attention uses streaming loads for
the staged K/V tile. On the 10K and 32K operator probes this schedule
preserved FP32 partials and BF16 outputs bit for bit. The full-window
check matched serial attention through 1,024 positions, and long-context
qualification crossed position 8,192 and matched 48 rolling graph steps.

In a before-and-after CLI test with the same binary, graph replay raised
10,604-token decode from 33.68 to 36.77 tok/s and 32,866-token decode from
30.07 to 32.58 tok/s. Each replay run used 127 graph submissions and
matched all 128 greedy token IDs. At 32K, GPU event timing put 13.0 ms
per token around the attention kernels and 10.0 ms in routed experts.

The BF16-input NVFP4 and MXFP8 single-token gate/up kernels apply weighted
SwiGLU after the same BF16 rounding of the two projection results. This
removes the intermediate gate/up write and the activation launch. In the
operator sweep, NVFP4 gate/up plus activation fell from 57.2 to 54.0 µs,
and MXFP8 fell from 194.4 to 191.1 µs. Both matched bit for bit, including
the missing-route case. With resident checkpoint weights, the full FFNs
took 174 µs for NVFP4 and 312 µs for MXFP8, down from 176 and 314 µs on
the distinct embedding. The down-projection and route-reduction fusion
matched bit for bit and had mixed performance across the two formats.

The single-token NVFP4 kernels decode both E4M3 block scales together.
The E2M1 products with finite block scales fit exactly in F16, and the
outer scale still multiplies in FP32 before BF16 rounding. In a paired
SM121 sweep with changing expert routes, fused gate/up fell from 108.88
to 102.59 µs and down projection fell from 49.24 to 45.46 µs. Outputs
matched bit for bit, including on the missing-route case.

GB10 streams the packed BF16 projection weights in two-warp blocks with
the same lanes and reduction order per output. Paired runs alternating
six different matrices reduced the 2,304-wide projections by 8–10% and
the 3,072-wide projection by about 25%. GB10 also streams weights in the
eight-route BF16-input expert projections and streams scale packets for
fused gate/up. Changing-route operator tests reduced NVFP4 gate/up from
101.75 to 94.52 µs and down projection from 45.71 to 39.17 µs. The MXFP8
times fell from 201.75 to 185.21 µs and from 93.65 to 85.26 µs. Each
selected schedule returned bitwise-identical outputs.

With both changes, single-stream greedy HTTP decode on the same Spark
went from 39.70 to 40.93 tok/s at 48 prompt tokens, from 37.27 to 38.16
tok/s at 10,586, and from 32.78 to 33.52 tok/s at 32,848. The pinned
Unsloth UD-Q4_K_XL build measured 45.21, 41.61 and 36.51 tok/s in the
same comparison. The 48-token and 10,586-token cases each use one
low-contention round, and the longest case uses the median of two.
The Antfly workers used 3 GiB for KV. All seven Antfly completion pairs
matched exactly, and all 42 qualification logit vectors were bitwise
identical to the frozen build.

Matched warm HTTP runs on Spark used the 3 GiB Antfly KV limit, prefix
reuse off, and 128 greedy output tokens. Each median covers three runs.
The vLLM worker used `0.34.1rc1.dev159+ged686ccec`.

| Prompt tokens | Earlier Antfly | Replay and fusion | vLLM |
| ---: | ---: | ---: | ---: |
| 10,604 | 33.51 tok/s | 36.83 tok/s | 34.37 tok/s |
| 32,866 | 29.92 tok/s | 32.55 tok/s | 31.16 tok/s |

All 14 native CUDA tests passed. They covered 48 eager-matched graph
replays across page rollover and device-position normalization. All 42
saved full-vocabulary logit vectors matched the previous worker bit for bit.
The overlapping 32K and short streams matched their isolated responses,
processed 246 tokens in shared decode batches, and drained reservations.

`/ai/v1/chat/completions` and `/ai/v1/generate` accept
`chat_template_kwargs.enable_thinking` and `reasoning_effort`. Set
`reasoning_effort` to `none`, `minimal`, `low`, `medium`, `high`, `xhigh`,
`max`, or a number from 0 to 0.99. Text and reasoning are returned separately
in JSON and SSE. Use `tools` and `tool_choice` for native function calls, then
send the assistant's `tool_calls` and a `tool` message with the matching
`tool_call_id`. For a strict tool definition, the worker validates the
completed arguments against its schema before returning the call.

Run the native qualification from `zig/`. Use absolute paths for
`ANTFLY_INKLING2_MODEL_DIR` and `ANTFLY_INKLING2_QUALIFICATION_DIR`.
Create the results directory before running the tests.

```sh
ANTFLY_INKLING2_QUALIFICATION_LONG=1 zig build -Dcuda=true \
  -Doptimize=ReleaseFast -j2 inference-inkling2-cuda \
  inference-test-inkling2-checkpoint inference-test-hybrid-kv \
  inference-test-cuda-hybrid-kv inference-test-cuda-paged-relative-attention \
  inference-test-cuda-routed-projection inference-test-cuda-inkling2-attention \
  inference-test-cuda-inkling2-moe inference-test-cuda-inkling2-decoder
```

The long test compares selected logits across the full 1,024-token replay
window and runs an eager decode through 8,194 tokens. The 32K KV test
checks payload bytes, page reuse, and abort recovery independently of model
generation. Setting the results directory exports full capped logits from
both text decode modes and a synthetic RGB image.

Use Transformers 5.24.0, PyTorch 2.14.1, Accelerate, Pillow, and NumPy for
the independent BF16 reference. From the repository root, run the
[logit comparison](scripts/inkling2/qualify_logits.py) twice.

```sh
python3 zig/pkg/inference/scripts/inkling2/qualify_logits.py \
  "$ANTFLY_INKLING2_QUALIFICATION_DIR" --reference-model "$ANTFLY_INKLING2_MODEL_DIR"
python3 zig/pkg/inference/scripts/inkling2/qualify_logits.py \
  "$ANTFLY_INKLING2_QUALIFICATION_DIR"
```

Compute Sanitizer can run the generator directly. Use memcheck with
`--leak-check full` for text and `--image` requests, and synccheck for
the captured text decode. Use `--kernel-name kns=antfly_` to instrument
the native kernels.

### Wide-prefill TTFT follow-up

The GB10 worker uploads prompt token IDs once per wide chunk and gathers and
normalizes the embeddings in one launch. It groups independent Q and relative
normalizations four warps per block, and uses one warp per head for the
short-convolution normalization. The width-2,304 controller retains the F32
blend in registers through its RMS reduction.

Global attention on wide chunks fuses the BF16 relative projection into the
double-buffered K/V tile. A distant tile is wholly causal and outside the
relative-bias range, so the score path can apply the scale directly. The
attention test compares the fused and materialized BF16 outputs across a
page boundary with 32K cached tokens and checks both against scalar GQA.

Separate operator trials covered additional copy stages, wider NVFP4 output
tiles and route groups, empty expert panels, and alternate MXFP8 split-K
layouts. The samples matched bit for bit. Layout changes ranged from modest
gains at some routed shapes to regressions, and the MXFP8 split-K variants
increased latency.

Matched warm HTTP requests on the same DGX Spark used 128 greedy output
tokens, no prefix reuse or speculation, and a 3 GiB Antfly KV budget.
The pinned vLLM worker used `0.34.1rc1.dev159+ged686ccec`. Medians cover
three warm samples, with two at 10,604 tokens for vLLM after excluding the
first request that triggered Triton compilation.

| Prompt tokens | Previous Antfly TTFT | Antfly TTFT | vLLM TTFT | Antfly improvement |
| ---: | ---: | ---: | ---: | ---: |
| 10,604 | 3.714 s | 3.495 s | 3.310 s | 5.9% |
| 32,866 | 11.535 s | 10.725 s | 10.406 s | 7.0% |

CUDA event timing on the 32,866-token fixture put 2.17 s in the wide
NVFP4 gate and up stage, including input quantization, and 1.07 s in the
NVFP4 down projection.

The revisions reproduced all 42 saved full-vocabulary logit vectors bit for
bit. The independent BF16 gates passed for 24 text and image cases and both
structured serving checkpoints. All 14 native CUDA tests passed, including
the 8,194-token eager decode and 48 matching graph replays. Concurrent
32K and short streams matched their isolated completions and drained their
reservations after processing 246 tokens in shared decode batches.

### Routed-expert wide prefill on GB10

The wide NVFP4 path uses one encoded activation per input token and retains
one outer scale per route. The grouped gate/up projection rounds both
outputs to BF16, applies weighted SwiGLU inside the tile, and stores the
activated row. Four lanes quantize each 16-element block and use the same
candidate-error reduction tree. The path serves chunks with at least 1,024
tokens for the 2,304-wide, eight-route checkpoint geometry.

The shipped image reproduced the input and output packed bytes and scales of
the frozen stage across 1,024, 1,323, and 2,304 input rows. The combined input
quantize, gate/up, and activation quantize stage took 2.819, 3.098, and
4.827 ms, respectively, versus 3.265, 3.682, and 5.212 ms. The four-lane
quantizers and fused projection compiled without spills on SM121. Vectorized
route reduction was bandwidth-bound, and SwiGLU lookup tables had mixed
latency results across the tested shapes.

MXFP8 also uses one encoded activation per token and fuses weighted SwiGLU
into a 48-column projection tile. The split-K sum and BF16 rounding are
the same as in the unfused path. On skewed routing with 18,432 routes, the
gate/up stage including SwiGLU went from 8.32 to 4.96 ms and matched the
unfused activations bit for bit. The NVFP4 down projection schedules nearby
route groups together to reuse weights. In the same skewed shape, the
down projection went from 1.77 to 1.67 ms with exact output.

Matched HTTP measurements used the same DGX Spark, checkpoint, and prompt
token IDs. Each request generated 128 greedy tokens with prefix reuse and
speculation disabled. Antfly used a 3 GiB KV budget. Each median covers
three warm requests after one warmup at that length. GPU process sampling
identified the serving worker and the pre-existing idle process during
the final Antfly and vLLM runs.

| Prompt tokens | Previous Antfly TTFT | NVFP4 changes | Final Antfly TTFT | Pinned vLLM TTFT |
| ---: | ---: | ---: | ---: | ---: |
| 10,604 | 3.495 s | 3.312 s | 3.183 s | 3.265 s |
| 32,866 | 10.725 s | 10.031 s | 9.632 s | 10.277 s |

All 14 native CUDA tests passed. All 42 saved logit vectors matched bit
for bit, and the 24 independent BF16 text and image cases and both
structured serving checkpoints passed. The HTTP responses reproduced
their previous greedy completions. The overlapping 32K and short streams
processed 246 tokens in shared decode batches and drained their request
reservations.

### Long-context global attention on GB10

The SM121 full-attention path selects a 192-by-64 BF16 tile for chunks of at
least 2,048 queries starting at position 32,768 or later, with 24 query heads,
eight KV heads, and a 1,024-token relative-bias extent. Each block shares its
K/V loads across 64 queries, up from 42, and loads pairs of MMA operands
with `ldmatrix.x4`. A 2,304-query chunk uses 36 blocks per KV head, down from
55. The 64-key softmax tiles and the two BF16 probability contributions keep
their accumulation order.

The new kernel uses 93,184 bytes of dynamic shared memory and 168 registers
per thread. SM121 assembly reports a 24-byte stack frame, 36 bytes of spill
stores, and 28 bytes of spill loads. Wider tile trials spilled more
registers, while the TMA upload trials were slower at 131K keys. The 14
retained attention entrypoints have identical native instructions and
resource records on both SM120 and SM121.

CUDA event medians cover five paired trials per shape on an idle DGX Spark.
Each launch processes 2,304 queries in one full-attention visit.

| Visible keys | Previous tile | Wide tile | Latency reduction |
| ---: | ---: | ---: | ---: |
| 32,768 | 18.17 ms | 15.50 ms | 14.7% |
| 131,072 | 75.26 ms | 63.95 ms | 15.0% |
| 1,048,576 | 607.16 ms | 512.26 ms | 15.6% |

The operator outputs matched the frozen kernel bit for bit with 2,304
queries and up to 1,048,576 visible keys, and on shuffled page tables with
holes, non-aligned visible starts, and query tails. The production-dispatch
test compares 2,049 queries after position 32,769 against materialized BF16
relative bias over the entire output and samples an independent FP64 reference.
All 42 saved full-vocabulary logit vectors matched bit for bit. The 24
independent text and image cases and both serving checkpoints passed.
The native CUDA suites passed, including eager decode at 8,194 tokens and
48 matching greedy graph replays.

Warm HTTP time to first token at 130,451 prompt tokens fell from 50.48 s to
47.38 s, a 6.1% reduction. Each binary ran three identical requests on the
idle Spark with a 36 GiB KV budget and speculation disabled. Every request
returned `MARIGOLD` and released its reservations.

At 1,048,576 positions, projected TTFT fell from 22.9 to 20.0 minutes.
The projection sums the measured visible-key scaling over the eight global
attention visits and estimates the remaining cost from the HTTP baseline.

### Full-window HTTP qualification on GB10

A loaded DGX Spark worker ran one warm streaming retrieval request at each
length with a 36 GiB KV budget and speculation disabled. The full request
used 1,048,560 prompt tokens and a 16-token output limit. Each request
returned `MARIGOLD` and released its admission and KV reservations.

| Prompt tokens | Projected TTFT | Measured TTFT | Reserved KV | Sampled peak CUDA process memory |
| ---: | ---: | ---: | ---: | ---: |
| 262,144 | 125.58 s | 125.99 s | 8.52 GiB | 30.57 GiB |
| 524,288 | 367.46 s | 389.98 s | 16.52 GiB | 38.57 GiB |
| 1,048,560 | 1,200.70 s | 1,639.57 s | 32.52 GiB | 54.57 GiB |

The 262K request ran in isolation. Other GPU contexts appeared in 50% of
the active-request samples at 512K and 61% at the full window. Per-process
samples also recorded overlapping GPU work. The observed full-window TTFT
was 27 minutes and 20 seconds. The serving path provided in-flight admission
and memory telemetry and reported exact prompt usage at completion.

Nsight Systems traced the production tile at 509.40 ms for 2,304 queries
and 1,048,576 visible keys in one visit. Nsight Compute hardware counters
were restricted on the host. With identical logical KV data and bitwise
outputs, aliasing 4 GiB of physical KV down to 1 MiB reduced launch time by
about 2–4% in samples near the original isolated baseline. The closest
paired timings across eight visits were about 4.04 s with one repeated
4 GiB allocation and 4.05 s with eight distinct allocations.

The offline trials evaluated 25 schedules covering warp-level rescaling,
page-ID broadcast, shared query fragments, separate loops for distant tiles,
and block order. Twenty-three matched BF16 output across all five test
shapes. The current production tile had the lowest median in the controlled
long-context comparisons at both 131K and 1M keys.

### Local Inkling 2 Mini adapter training on GB10

The [local trainer](scripts/inkling2/qualify_finetune.py) supports BF16 LoRA
and QLoRA on the released checkpoint. The default qualification workload
runs five AdamW steps on one synthetic 1,024-token text fixture. It trains
rank-8 adapters on the Q, K, V, and output projections in all 24 physical
text layers. The 96 adapters contain 3,342,336 trainable parameters.
The routed experts stay frozen.

The QLoRA path keeps the checkpoint's 40 NVFP4 and eight MXFP8 expert
tensors packed. CUDA expands a bounded group of weights into BF16 for
the grouped GEMM. The input-gradient pass reconstructs the same weights
from packed storage. CUDA also handles the softcapped SwiGLU and frozen
four-tap convolution and their input gradients. Torch handles orchestration
and the remaining autograd operations. PEFT owns the adapter files.
The QLoRA path has no Unsloth or bitsandbytes dependency.

The Spark comparison used the same fixture and adapter size.

| Mode | Median warmed step | Peak PyTorch allocation | Peak PyTorch reservation | Fixture loss |
| --- | ---: | ---: | ---: | ---: |
| BF16-base LoRA | 5.77 s | 52.44 GiB | 58.20 GiB | 6.574 to 3.754 |
| Unsloth NF4 QLoRA | 6.63 s | 18.44 GiB | 18.54 GiB | 6.267 to 3.803 |
| Packed QLoRA, 32 experts per group with checkpointing | 5.99 s | 21.34 GiB | 21.81 GiB | 6.146 to 3.627 |
| Packed QLoRA, 128 experts per group without checkpointing | 4.23 s | 45.45 GiB | 46.76 GiB | 6.146 to 1.840 |

The 32-expert result uses three low-contention warmed steps from a five-step
run. The 128-expert result uses seven from an eight-step run. The Unsloth
baseline is from an earlier run on the same Spark and uses NF4 weights.
All runs received finite, nonzero adapter gradients, restored the base
logits when the adapter was unloaded, and reproduced the trained logits
upon reload. Fixture loss measures fit to the training example.

The test used CUDA Torch `2.14.1+cu130`, Transformers `5.24.0`, and
PEFT `0.22.0`. BF16 LoRA used eager attention and grouped expert GEMMs.
The historical NF4 reference used Unsloth `2026.11.12` and bitsandbytes
`0.50.2` with FlexAttention. The current trainer builds its small CUDA
library with `nvcc` from the CUDA 13 toolkit. PyTorch's Triton compilation
needs the matching Python development headers.

Use fresh output directories for local runs. QLoRA defaults to CUDA SDPA
with the relative bias and per-query sinks, 32 experts per group, and
activation checkpointing. Adjust `--expert-chunk` to trade BF16 scratch
for fewer grouped GEMM launches.
`--no-gradient-checkpointing` keeps more activations to avoid recomputing
the layer forwards.

```sh
"$LORA_PYTHON" zig/pkg/inference/scripts/inkling2/qualify_finetune.py \
  lora "$INKLING2_MODEL_DIR" "$RESULTS/lora"
"$QLORA_PYTHON" zig/pkg/inference/scripts/inkling2/qualify_finetune.py \
  qlora "$INKLING2_MODEL_DIR" "$RESULTS/qlora"
"$QLORA_PYTHON" zig/pkg/inference/scripts/inkling2/verify_packed_experts.py \
  "$INKLING2_MODEL_DIR" "$RESULTS/kernel-verification"
```

Pass `--dataset` with a JSONL file whose `messages` arrays contain text
turns ending in an assistant reply. The trainer supervises the final reply,
including its stop tokens. Set `--sequence-length`, `--rank`, `--steps`,
`--gradient-accumulation-steps`, and `--learning-rate` for the run.

Use `--eval-dataset` for a separate chat JSONL split. The report records
token-weighted negative log likelihood, per-token accuracy, exact answer
tokens, and exact replies including stop tokens. These metrics use
teacher forcing. Measure free-running response quality with the merged
checkpoint in the serving runtime.

`--checkpoint-every-steps` writes recoverable snapshots after completed
optimizer updates and at the final step. A snapshot contains the LoRA
weights, optimizer moments, CPU and CUDA RNG state, step history, and
fingerprints for the base checkpoint, prepared splits, and run settings.
To recover, pass the snapshot to `--resume-checkpoint`, use the same
settings and splits, choose a fresh output directory, and set `--steps`
to the final target step. Use `--deterministic` for exact-replay runs.
A completed run publishes the PEFT adapter after verifying its reload.

```sh
"$QLORA_PYTHON" zig/pkg/inference/scripts/inkling2/qualify_finetune.py \
  qlora "$INKLING2_MODEL_DIR" "$RESULTS/qlora-run" \
  --dataset "$TRAIN_JSONL" --eval-dataset "$EVAL_JSONL" \
  --steps 32 --checkpoint-every-steps 8 --deterministic
"$QLORA_PYTHON" zig/pkg/inference/scripts/inkling2/qualify_finetune.py \
  qlora "$INKLING2_MODEL_DIR" "$RESULTS/qlora-resumed" \
  --dataset "$TRAIN_JSONL" --eval-dataset "$EVAL_JSONL" \
  --steps 32 --checkpoint-every-steps 8 --deterministic \
  --resume-checkpoint "$RESULTS/qlora-run/checkpoints/step-00000016.pt"
"$QLORA_PYTHON" zig/pkg/inference/scripts/inkling2/merge_attention_adapter.py \
  "$INKLING2_MODEL_DIR" "$RESULTS/qlora-resumed/adapter" "$RESULTS/merged-model"
```

The merge copies the released checkpoint and patches the 96 BF16 attention
projections. It verifies every byte outside those ranges, including the
NVFP4/MXFP8 experts, before publishing the model directory.

On GB10 the checkpointed path completed four optimizer updates on a
2,048-token fixture across the sliding-window boundary. The warmed median
was 11.47 s per step at 24.22 GiB peak PyTorch allocation. Reload preserved
the adapter logits exactly.

The deterministic recovery run trained 32 ticket-routing examples with
rank 8 and two microbatches per update. A run killed after update 28
resumed to update 32 with byte-identical adapter tensors, AdamW state,
and RNG state relative to uninterrupted training. Per-update loss and
gradient norm matched. A resume with a different rank was rejected
before model weights loaded. The held-out fixture used 12 distinct
ticket phrasings and measured a token NLL drop from 9.84 to 0.39.
The merged checkpoint improved exact free-running responses from zero
to four of 12 through the Zig/CUDA HTTP API. Both workers released every
request reservation, and the three repeated requests per worker matched.
The adapted model emitted `FLINT` on 11 tickets. This fixture exposes
label collapse despite the lower held-out loss.

A small FineTome-100k sample exercised rank 16 with two microbatches per
update. Eight updates over 16 training conversations reduced token NLL
from 0.903 to 0.746 on six held-out conversations. The adapter reloaded
exactly. This is a sampled text-training check for the local workflow.

### Native Zig/CUDA QLoRA

The training executable loads the released NVFP4/MXFP8 checkpoint directly.
Use `--targets all` to train the four attention projections in each of the
24 stored layers and the vocabulary head. Zig renders text conversations
and traverses all 48 visits in CUDA. A shared adapter receives every tied
visit's gradient before one AdamW update. The native path uses cuBLASLt
and resident CUDA kernels for tensor arithmetic, loss, and the optimizer.
The same Zig executable merges the trained adapter into a serving checkpoint.
Training and merging require no Python packages.

The default `--targets head` mode caches the final BF16 decoder features for
the supervised tokens and trains only `model.llm.unembed`.

```sh
cd zig
zig build -Dcuda=true -Doptimize=ReleaseFast inference-inkling2-train-cuda
zig-out/bin/antfly-inference-inkling2-train-cuda \
  "$INKLING2_MODEL_DIR" "$TRAIN_JSONL" "$OUTPUT_DIR" \
  --targets all --eval-dataset "$EVAL_JSONL" --rank 8 --steps 32
zig-out/bin/antfly-inference-inkling2-train-cuda merge-adapter \
  "$INKLING2_MODEL_DIR" "$OUTPUT_DIR" "$MERGED_MODEL_DIR"
zig build -Dcuda=true -Doptimize=ReleaseFast inference-test-cuda-frozen-head-training
```

The JSONL entries use text `messages` ending in the assistant reply to
supervise. Each update consumes one conversation. The command writes
PEFT-compatible A and B tensors, the adapter config, and a results
file to a fresh output directory. It reloads the tensors and verifies
the loss after export. Both target modes export the unpadded Transformers
`lm_head`. The CUDA merge command accepts either export and verifies the frozen byte ranges before publishing the checkpoint.
Keep `result.json` with the adapter. Both CUDA training modes record a BLAKE3
fingerprint of the parsed model configuration and the complete decoder shard.
CUDA merge requires a matching fingerprint. Older adapters without this field
must be re-exported from training with the updated trainer.
Full training accepts up to 2,304 input tokens, excluding the final label.

### Native Inkling decoder backward qualification

The 24 stored layers have 96 Q/K/V/O LoRA targets. The vocabulary
head is the 97th target. A looped layer keeps one set of parameters
across its three visits. The validated query path captures those
visits separately and sums their contributions into one adapter
gradient.

On the DGX Spark, select `--targets all --arithmetic reference` for the
deterministic packed PyTorch comparison. With PyTorch `2.14.1+cu130`, the
independent rank-8 trajectories covered eight updates on 27 tokens with
active A and B factors and three updates each on 85, 512, 1,024 and
2,048 tokens. The two long fixtures
supervised the final eight tokens of one sequence per update. Both trainers
started with identical parameters and computed their own activations, routes,
gradients and optimizer updates. Every saved FP32 attention and head
gradient and every post-update weight matched bit for bit. The strict
gate allows 1% aggregate attention relative L2 error, 2% for the worst
attention projection and 2% for each vocabulary-head factor.

Median training-step times on the shared Spark covered the forward pass,
backward pass and AdamW update. Each median used the three updates from
the corresponding qualification trajectory.

| Input tokens | Native reference | Deterministic packed PyTorch | Observed speedup |
| ---: | ---: | ---: | ---: |
| 1,024 | 8.45 s | 18.98 s | 2.25× |
| 2,048 | 18.98 s | 49.57 s | 2.61× |

The long-sequence reference backward pass computes Q/K/V contractions in
K8 order and batches complete groups of query heads. The temporary storage
for these contractions is 165 MiB at 1,024 tokens and 154.5 MiB at 2,048.
At the L2 clipping threshold, a scale ratio that rounds to one retains the
direct input gradient and contributes zero through the clamp. Reference
optimizer snapshots include the arithmetic version in their resume identity.

To reproduce the three-update check, use a native token fixture of the
desired length. The token limit includes the final label. Run the native
trainer from the repository root, then use the packed PyTorch oracle to
check the exported tensors.

```sh
zig/zig-out/bin/antfly-inference-inkling2-train-cuda \
  "$INKLING2_MODEL_DIR" "$TOKEN_FIXTURE" "$OUTPUT_DIR" \
  --targets all --arithmetic reference --dataset-format token_fixture \
  --rank 8 --learning-rate 0.0002 --max-tokens 2049 --steps 3 \
  --capture-trajectory "$STEP_DIR"
CUBLAS_WORKSPACE_CONFIG=:4096:8 "$QLORA_PYTHON" \
  zig/pkg/inference/scripts/inkling2/qualify_native_training.py \
  "$INKLING2_MODEL_DIR" "$OUTPUT_DIR" --kernel "$PACKED_EXPERT_KERNEL" \
  --deterministic-reference --compare-trajectory \
  --matched-step-captures "$STEP_DIR" --require-multistep-gradient-parity
```

To localize a gradient sign change, enable both
`ANTFLY_INKLING2_FULL_TRAINING_BACKWARD_TRACE=1` and
`ANTFLY_INKLING2_FULL_TRAINING_PROJECTION_TRACE=1` in the native readout
test. Pass `--trace-projection-signs` to the comparison script to inspect
the projection inputs, upstream gradients and tied-visit contributions
to each A and B factor. The following operator measurements and earlier
fast-mode experiments use their own arithmetic schedules.

The loss seed reaches all five branches of the final residual mixer.
A separate full-sequence replay runs the four rank-8 attention adapters
with nonzero A and B factors at a selected visit. The backward pass
propagates from the projected attention output through the GQA kernel,
static or dynamic K/V convolution, and head normalization. It writes
both factor gradients and the three controller input gradients. The
relative projection, sink, and gate contribute to the controller inputs.
The test covers one global visit and the three visits of one tied
sliding layer. Against PyTorch, the four forward projections had
relative L2 error under 0.0161%. The adapter gradients had relative
L2 error under 0.0244%, and the controller input gradients were
within 0.0467%.

On GB10, the measured median for attention forward and backward
with the same BF16 inputs and upstream gradients was:

| Tokens | Native CUDA | PyTorch efficient SDPA path |
| ---: | ---: | ---: |
| 128 | 0.455 ms | 0.510 ms |
| 512 | 3.699 ms | 3.655 ms |
| 2,048 | 43.352 ms | 49.576 ms |

The four-warp schedule retains a fixed reduction order. The
relative-L2 error for each released layer-10 query-adapter
contribution was below `8e-7` against the explicit FP32 oracle.
The three-pass sum had relative-L2 error `6.34e-7`.
These timings cover the attention operator and its adjoints.

The routed FFN input adjoint replays the training graph's frozen expert
projections and softcapped SwiGLU. The normalized sigmoid routing weights
multiply the W2 outputs. Tensor math runs on CUDA. Zig groups the small
route-index table on the host. The forward and input-adjoint contractions
share each temporary BF16 expert expansion during backward. Released
NVFP4 and MXFP8 layers matched all selected expert IDs and had input
gradient relative L2 error under 0.007% versus PyTorch.

The full step reverses the residual mixers, both short convolutions,
the routed FFN, and the cross-pass controllers. The tape identifies the
original visit that produced each restored residual. It retains the compact
relative query activations and rematerializes the bias before attention
backward, avoiding about 4.4 GiB of tape at 2,048 tokens.

The single-conversation GB10 benchmark includes the complete forward,
backward, and AdamW update with eight supervised tokens and rank 8.

| Input tokens | Native warm step | Packed PyTorch warm step |
| ---: | ---: | ---: |
| 12 | 0.59 s | 0.92 s |
| 512 | 1.60 s | 2.22 s |
| 2,048 | 5.66 s | 7.92 s |

The PyTorch runs use efficient attention. The native 2,048-token run
peaked at 27.25 GiB of tracked device allocations. Reusing both expanded
expert projections reduced the 512-token native warm step from 2.06 s
with bit-identical feature, gradient, and parameter outputs.

An eight-update rank-8 FineTome sample used 16 training conversations
and six held-out conversations. Native mean held-out token NLL went from
0.902 to 0.809. Reloading the exported adapter reproduced the train and
held-out NLL exactly.

The analytical first AdamW update agreed with the CUDA update to
`1.18e-7` relative L2 on the 512-token fixture. The 12-token replay holds
the native residuals and FFN inputs fixed while independently differentiating
the graph with PyTorch autograd. Its aggregate attention gradient error
was 0.75% relative L2, with a maximum of 1.57% per projection.

Full QLoRA steps up to 32 tokens use single-tile relative GQA. This matches
the efficient SDPA path's BF16 conversion of unnormalized softmax weights
before the value contraction and of the normalized context before the gate.
The denominator stays F32. Backward uses BF16 normalized probabilities for
`dV` and rounds each query head's contribution before summing into the shared
value head. With identical saved operands, the forward output and value
gradient matched the three short SDPA operator fixtures bit-for-bit.

For the comparison with independent forward and backward passes, both CUDA
variants used the same token IDs, labels, and initial adapter tensors as
PyTorch. Each row reports relative L2 over the full 96 attention gradient
tensors and the highest relative L2 of an individual projection.

| Input tokens | Aggregate error, previous → single tile | Worst projection, previous → single tile | Single-tile warm CUDA step |
| ---: | ---: | ---: | ---: |
| 12 | 8.19% → 6.16% | 21.65% → 17.36% | 0.586 s |
| 24 | 12.85% → 12.80% | 31.62% → 24.00% | 0.793 s |

On the 12-token trace, embeddings and the first visit's attention and
attention-convolution outputs matched exactly. Two BF16 values in the first
FFN input differed after residual mixing. Applying the same reference router
to the two activation streams selected different expert sets on 41 of 576
token-visits, first at visit 6 (zero-based). An isolated CUDA residual
mixer that normalized each source explicitly before both contractions
reduced the first visit's FFN-input mismatch from two values to one on
the same operands. These measurements used the fast arithmetic schedule.

Longer training sequences use the F32 streaming attention schedule. The
512-token regression reproduced the previous features, gradients, and
adapter update byte-for-byte with a 1.59 s warm step. Its worst projection
error against an unrestricted PyTorch run was 23.2%. A
128-key scalar tiled experiment took 3.66 s per warm CUDA step on that
fixture and raised the worst projection error to 33.7%. At 2,048 tokens
it took 8.80 s and yielded 9.30% aggregate gradient error versus 8.99%
for the F32 streaming path.

The 12- and 27-token full-step traces confirmed that the CUDA and
PyTorch routers select the same expert sets when given the same
activations. When PyTorch replayed only the CUDA expert IDs, aggregate
gradient error fell from 6.16% to 2.06% at 12 tokens and from 12.40%
to 2.33% at 27 tokens. Each runtime computed its own activations and
routing weights in those replay runs.

The 27-token chat fixture exposed another first-visit difference.
PyTorch's default reduced-precision BF16 GEMM reduction differed
from CUDA in 43,713 query projection values and 38,447 gate projection
values on identical inputs. Disabling that reduction made both
projections match CUDA bit-for-bit. This isolates a reference precision
choice from later graph differences.

The native LoRA attention output projection now keeps split-K partials
in the FP32 compute type and publishes the BF16 result after reduction.
On identical captured heads from the 27-token fixture, this reduced
relative L2 error against an FP64 contraction from 0.278% to 0.0081%.
The result matched the PyTorch output projection bit-for-bit on those
operands. The CUDA path can use an F32 GEMM result in existing LoRA
scratch when cuBLASLt has no matching BF16-output plan.

Applying this policy only to the output projection reduced the
27-token worst projection-gradient error against default PyTorch from
23.52% to 21.17%. The FP32-reduction PyTorch comparison on the same
fixture went from 16.34% to 30.07% despite the better isolated projection.
The 12-, 85-, 512-, and 2,048-token native captures retained byte-identical
features, gradients, and first-step adapter updates. Broader GEMM
and residual-mixer candidates gave mixed full-step results.

Replaying the native residuals and FFN inputs and supplying each visit
with its captured residual cotangent gave aggregate attention-gradient
errors of 0.46% at 12 tokens and 0.53% at 27 tokens. The vocabulary loss
and head gradient agreed at the captured features. The isolated last
output adapter's B gradient matched PyTorch exactly after its incoming
gradient was rounded to the BF16 output dtype. The native FP32 incoming
gradient agreed with an unrounded FP64 contraction. On identical captured FFN inputs and expert
IDs, native FFN input gradients agreed within 0.116% with an explicit
FP32 sum over the per-expert gradients. Stock PyTorch autograd differed
by up to 0.561% on those same cases.
Rounding the LoRA projection adjoints alone moved the unrestricted
aggregate result by at most 0.003 percentage points across the four
zero-B fixtures. Applying BF16 rounding at the residual and FFN
boundaries reduced the 12-token aggregate error from 6.16% to 6.08%
and raised the 27-token result from 11.55% to 11.58%. The trainer
retains FP32 accumulation at these boundaries.

Replacing the two differing BF16 values in the first FFN input on
the 12-token fixture changed PyTorch's own full-step gradient by
2.29% relative L2. The rest of the decoder computed its activations
and selected experts normally. With nonzero initial LoRA B factors,
activation replay gave 0.92% and 0.95% aggregate error for the 12- and
27-token fixtures. The corresponding unrestricted errors were 9.44%
and 12.08%.

Generate the explicit F32 and BF16 SDPA oracles offline. The Python
process serves the numerical comparison and the Spark timing baseline.
The full native test accepts a prompt and supervised suffix through
`ANTFLY_INKLING2_FULL_TRAINING_FIXTURE`, a directory containing
little-endian `tokens.u32` and `targets.u32`. Set
`ANTFLY_INKLING2_FULL_TRAINING_TRACE=1` to export the per-visit tensors
and expert IDs for that fixture. Pass `--trace-attention` to
`qualify_native_training.py` to compare those captures with the PyTorch
run, including expert selection on identical inputs. The
`--replay-routes` diagnostic fixes the expert IDs for one step while
PyTorch recomputes its activations and routing weights.

Set `ANTFLY_INKLING2_FULL_TRAINING_BACKWARD_TRACE=1` to capture the
native incoming gradients at each visit. Use `--trace-backward` with
`--replay-activations` to compare those stages, and add
`--seed-native-visits` to give each visit the same incoming gradient.
The `--replay-ffn-visit` diagnostic replaces only the requested FFN
input. `--export-reference-gradient` saves the first PyTorch gradient
for comparisons between such diagnostic runs. Set
`ANTFLY_INKLING2_FULL_TRAINING_ACTIVE_LORA=1` to compare A and B
gradients with deterministic nonzero initial B factors.

Pass `--fp32-projection-reductions` to run a separate PyTorch comparison
with reduced-precision BF16 GEMM reductions disabled. In an unrestricted
comparison both runs compute their own activations and select their own
experts.
`--control-fixture` compares two native captures to the same PyTorch run.
The native training test can capture the previous attention path with
`ANTFLY_INKLING2_FULL_TRAINING_LEGACY_ATTENTION=1` or load a candidate
residual kernel with the same ABI through
`ANTFLY_INKLING2_FULL_TRAINING_RESIDUAL_PTX`.

```sh
"$QLORA_PYTHON" zig/pkg/inference/scripts/inkling2/qualify_attention_backward.py \
  "$ATTENTION_FIXTURES" --benchmark
(
  cd zig
  ANTFLY_INKLING2_ATTENTION_BACKWARD_FIXTURES="$ATTENTION_FIXTURES" \
    ANTFLY_INKLING2_ATTENTION_BACKWARD_BENCHMARK=1 \
    zig build -Dcuda=true -Doptimize=ReleaseFast inference-test-cuda-causal-relative-gqa-training
  ANTFLY_INKLING2_MODEL_DIR="$INKLING2_MODEL_DIR" \
    ANTFLY_INKLING2_BACKWARD_READOUT_DIR="$READOUT_DIR" \
    ANTFLY_INKLING2_FULL_TRAINING_DIR="$FULL_TRAIN_DIR" \
    zig build -Dcuda=true -Doptimize=ReleaseFast inference-test-cuda-inkling2-backward-readout
  ANTFLY_INKLING2_MODEL_DIR="$INKLING2_MODEL_DIR" \
    ANTFLY_INKLING2_MOE_BACKWARD_DIR="$MOE_VJP_DIR" \
    zig build -Dcuda=true -Doptimize=ReleaseFast inference-test-cuda-routed-projection
)
"$QLORA_PYTHON" zig/pkg/inference/scripts/inkling2/qualify_attention_backward.py \
  "$READOUT_DIR" --readout-model "$INKLING2_MODEL_DIR"
"$QLORA_PYTHON" zig/pkg/inference/scripts/inkling2/verify_packed_experts.py \
  "$INKLING2_MODEL_DIR" "$MOE_VJP_DIR" --routed-vjp
"$QLORA_PYTHON" zig/pkg/inference/scripts/inkling2/qualify_native_training.py \
  "$INKLING2_MODEL_DIR" "$FULL_TRAIN_DIR"
```

Use absolute paths for the fixture, model, and output directories.
Create the output directories before running the native tests. Set
`ANTFLY_INKLING2_FULL_TRAINING_ROWS` to extend the optimizer fixture beyond
the default 12 input tokens. Use `--float-attention --replay-activations`
with the 12-token trace for the independent replay comparison.

## Inference Surface

The first CUDA execution surface should be:

```text
C[M, N] = A[M, K] @ B_quant[N, K]^T
```

where:

- `A` is dense f32 initially; add f16 input once f32 correctness is locked.
- `B_quant` is raw GGUF-packed weight storage.
- `C` is f32 initially; add f16 output only after tolerances and downstream ops
  are explicit.
- `M = 1` decode is the first performance target.
- `M = 2..8` small-batch decode/prompt is the second target.
- `M >= 9` prefill is the third target.

Route every CUDA quantized linear through `graph/quant_matmul.zig`:

- Use `quant_matmul.plan(...)` for row bucket and preferred operator.
- Add CUDA-local capability checks that turn unsupported preferred operators
  into fallback.
- Record counters with the same operator names as Metal/WebGPU/native:
  `mul_mv`, `mul_mv_ext`, `mul_mm`, and `fallback`.
- Do not add public per-format APIs such as `cudaQ4KMatmul`; keep one internal
  descriptor-driven dispatch.

The current CUDA backend also exposes the common dense/model primitives needed
by ClipClap, GLiNER2, and DeBERTa reranker sessions:

- dense f32 linear/bias, dense f16/bf16 weight paths, activation,
  normalization, embedding, concat, convolution, and attention helpers
- optional cuBLASLt f16/bf16 matmul dispatch for eligible dense weights
- GGUF `Q8_0`, `Q4_0`, and `Q4_K` linear kernels
- 5 benchmark-qualified compiler-generated `Q4_0` kernels (decode GEMV, prefill rows
  9-64, FFN gate+up pair, and the q8_1/DP4A E4B fused-FFN pair+down),
  runtime-default-off behind positive per-kernel opt-ins, with per-kernel and
  master disable gates; see `QUANT_KERNEL_COMPILER.md` (Current CUDA State) for
  measured speedups, qualification evidence, and exact gate names
- an opt-in generated GQA decode-attention candidate specialized for
  `q_seq_len=1`, `head_dim=256`, and the nullable device-scalar ABI. Enable it
  with `ANTFLY_INFERENCE_CUDA_GENERATED_ATTENTION_DECODE=1`; module loading
  fails closed if the generated symbol is missing. On an NVIDIA L4 it measured
  modestly faster than the hand-written route with exact token parity; it
  remains opt-in pending broader model, context-length, and masking coverage.
- GLiNER-oriented DeBERTa attention/head helper kernels

Required common kernels are loaded eagerly when the CUDA module is loaded. If a
stale artifact bundle is missing the selected model family's required symbols,
session creation must fail with `CudaKernelUnavailable` instead of silently
falling back to an incomplete GPU path.

CUDA session creation now uses explicit capability profiles:

| Profile | Model families | Required capability group |
|---|---|---|
| `clipclap` | CLIP, CLAP, ClipCLAP embedding paths | dense linears, bias/activation fusions, embedding lookup, layer/RMS norm, concat, conv2d, SDPA |
| `deberta_reranker` | DeBERTa cross-encoder rerankers | `clipclap` primitives plus take-rows, DeBERTa attention, split-last-dim |
| `gliner2` | GLiNER2 recognition | `deberta_reranker` primitives plus GLiNER word embeddings and label GRU combine |
| `gliner25_boundary` | GLiNER2.5 Multi and Multi-Decide | Boundary encoder, extraction and classification device primitives |
| `gliner25_modern_bert` | GLiNER2.5 Decide-1B | ModernBERT primitives plus masked long-context encoder attention |

`antfly inference cuda-info --smoke` prints the loaded artifact's profile
capability booleans before running kernel smokes. Production validation should
require the relevant profile to be `true` before running real model fixtures.
## Quantization Coverage

The CUDA backend covers, in order of priority:

1. `Q8_0`: simplest correctness anchor; useful for activation-like data.
2. `Q4_0`: common legacy 4-bit format and simple 32-value blocks.
3. `Q4_K`: common modern GGUF target and the first K-quant proof.
4. `Q5_K`, `Q6_K`, `Q8_K`.
5. `Q4_1`, `Q5_0`, `Q5_1`, `Q8_1`.
6. `Q2_K`, `Q3_K`, `Q1_0`.

`IQ4_NL`, `IQ4_XS`, `I2_S`, `MXFP4`, `NVFP4`, `TQ1_0`, and `TQ2_0` are not yet
covered (see Open work).

Every CUDA-supported format needs:

- byte-size agreement with `gguf/tensor_types.zig`
- row-dequant parity with `gguf/quant_codec.zig`
- synthetic matrix parity against CPU dense reference
- real GGUF smoke counters proving the CUDA kernel executed
- fallback behavior for unsupported row shapes and packed expert variants

## Quantized GGUF Limitations

The important constraint is not "CUDA cannot run unquantized GGUF"; it can.
The issue is where performance and memory come from:

- Dense F16/BF16/F32 GGUF weights need dense GEMM. Optional cuBLASLt dispatch
  handles eligible F16/BF16 cases, while driver-only dense kernels remain a
  correctness fallback and are not expected to beat vendor libraries.
- Large unquantized models require much more VRAM than Q4/Q5/Q6 GGUF files, so
  the useful GKE target set is narrower unless we add robust CPU/GPU layer
  offload.
- StableHLO quantized types do not directly encode GGUF block layouts, scales,
  mins, lookup tables, and mixed per-tensor formats. A naive XLA route would
  either dequantize weights to dense buffers or require custom calls.
- Dequantizing all weights to f16/f32 on GPU discards GGUF's main memory
  advantage and can exceed VRAM.
- Custom calls can let XLA invoke our kernels, but then XLA becomes an
  orchestration layer around the same CUDA kernels and brings an experimental
  ABI plus plugin/runtime dependencies.

Therefore:

- Native CUDA should optimize GGUF packed-weight inference.
- XLA/PJRT should optimize dense/static graph inference and serve as a
  validation/packaging path.
- Do not block native CUDA on solving arbitrary unquantized LLM performance.

## Kernel Strategy

### Correctness Kernels

Start simple:

- One CTA computes one or a small group of output elements.
- Load GGUF-packed blocks from global memory.
- Decode in registers or shared memory.
- Accumulate in f32.
- Write f32 output.

These kernels establish memory ownership, module loading, launches, and parity.
They are allowed to be slower than ggml.

### Decoder Kernels

Then implement ggml-shaped decode kernels:

- `mul_mv` for `M = 1`.
- One block or warp group per output row, depending on format and `K`.
- Coalesced reads of packed weight blocks.
- Shared input vector cache when it improves reuse.
- Per-format dot helpers under one kernel family.
- Optional Q8 activation packing only after profiling shows it helps.

### Small Batch And Prefill

Add:

- `mul_mv_ext` for `M = 2..8`.
- `mul_mm` for prompt/prefill.
- Shared temporary activation layout for large `M` if it beats direct dense
  f32/f16 loads.
- Batched QKV and gate/up paired linears once single linear kernels are stable.

### Architecture-Specific Fast Paths

Only after generic kernels work:

- DP4A-style integer dot paths for T4 and later.
- Tensor-core-assisted paths where the quant format can be profitably repacked.
- `sm_80`, `sm_89`, and `sm_90` cubins selected at runtime.

Architecture-specific kernels are optional accelerators. They must fall back to
portable `compute_75` PTX.

## Backend Implementation

### Build and backend plumbing

`-Dcuda` and `-Dcuda-artifacts` wire to checked-in artifacts only (no `nvcc`
in normal builds). `cuda` is a first-class graph/backend contract:
`BackendKind.cuda`, `TensorStorageClass.cuda_buffer`, and partition/runtime
parsing for `"cuda"`. `cuda` is one of the session backend ordering options,
CLI choices, and `--backend cuda` is validated explicitly. In a CUDA build, the
default `auto` order leads with CUDA when a device initializes on this machine,
probed once per execution process, and falls back to Metal and the CPU for models CUDA cannot
load. Preference construction and proxy-side discovery never initialize a device;
probing happens at model load, after checking the host's native-call isolation policy.
Without a usable device, `auto` keeps the ordinary fallback order. Set
`ANTFLY_INFERENCE_PREFERRED_BACKEND=native` to opt out.
The native generation CLI checks load budgets for each resolved backend before
constructing its session. Target, draft, and artifact-created host managers share
one invocation ledger, retaining model and tokenizer-cache reservations until
close. Generation admits target/draft KV and scratch atomically beside retained
models, reducing prefill chunks when necessary. Explicit combined caps span CPU
and GPU allocations on every platform. Artifact lookup and execution reuse one
admitted tokenizer; native artifact preparation does not load another tokenizer.
XLA execution reserves declared buffers before loading, then requires PJRT
compiled-memory statistics to admit code, padding, and workspace before uploads
and execution. Plugins without usable memory statistics fail closed. Device
reservations remain held through buffer, executable, and client teardown; CPU
PJRT plugins charge their allocations to host memory. `auto` uses CUDA's weight tier
and residency estimate when CUDA is selected; CPU fallback uses the host tier.
Budget rejection follows the model loader's fallback and CUDA A4B safety policy.

### Capability probe

`CudaDriver` is a dynamic loader (`dlopen("libcuda.so.1")`, driver-API symbol
resolution). `antfly-inference-dev cuda-info --smoke` reports driver version,
selected device, compute capability, memory, and artifact mode. On machines
without CUDA the probe reports unavailable without crashing; on CUDA machines
it succeeds without a CUDA toolkit in the container.

### Buffers and kernel launch

Device allocation, free, H2D/D2H/D2D copies, stream sync, and module loading
are implemented (`src/ops/cuda/context.zig`, `buffer.zig`, `kernels.zig`).
Module loading captures CUDA JIT info/error logs so PTX problems are visible
on the first NVIDIA-box run.

### Dense linear correctness

Dense f32 `linearNoBias`/`linear` route through `--backend cuda` explicitly,
returning CUDA tensors from `fromFloat32Shape` and copying back through
`toFloat32`. Optional cuBLASLt f16/bf16 matmul dispatch
(`src/ops/cuda/dense_lt.zig`, `cublaslt.zig`) covers eligible dense weights.

### Quantized linear

CUDA tensor storage holds host-packed GGUF weight bytes. `Q8_0`, `Q4_0`, and
`Q4_K` linears run as CUDA kernels, routed through the shared
`quant_matmul.plan(...)` row-bucket planner, with counters for planned
operator, actual operator, format, row bucket, and fallback reason. Quantized
weights stay resident on device across tokens, with prepared linear slots for
QKV, output projection, FFN gate/up/down, and LM head. CPU fallback applies
per unsupported format/operator rather than per whole model. `Q5_K`, `Q6_K`,
and `Q8_K` are also supported; RMSNorm, RoPE, softmax, and attention run on
device using the same shared `mul_mv`/`mul_mv_ext`/`mul_mm` operator
vocabulary as Metal and native.

### XLA/PJRT NVIDIA lane

`--backend xla` maps to PJRT, with the CUDA GPU plugin supplied externally.
Required environment variables: `ANTFLY_INFERENCE_XLA_PLUGIN`,
`ANTFLY_INFERENCE_PJRT_PLUGIN`, `PJRT_PLUGIN_PATH`, `PJRT_PLUGIN`. `-Dpjrt=true`
is a real build option (`build.zig`'s `pjrt` option), and requesting
`--backend xla` without PJRT enabled fails with a clear `error.BackendUnavailable`
rather than falling through silently.

Use PJRT for:

- whole-model or partitioned dense graphs
- HLO/executable artifact packaging already present in `native_compile.zig`
- correctness comparison for dense paths
- eventual graph-level scheduling around native CUDA results if custom calls
  become worth the dependency

Do not use PJRT for:

- loading raw GGUF packed weights directly into XLA quantized tensors
- the first quantized decoder runtime
- dependency-free CUDA deployment

### GKE container validation

The Linux CUDA build compiles the backend in with no CUDA runtime libraries
included, and `libcuda.so.1` is expected to come from the NVIDIA driver
mount. This has been validated on GKE L4 (see History and Evidence):
no-CUDA startup fallback, CUDA smoke probe, dense linear parity,
`Q8_0`/`Q4_0`/`Q4_K` synthetic parity, and real GGUF generation with CUDA
counters all pass. Validation on T4, A100, and H100 GKE nodes is open (see
Open work), along with remaining PJRT-lane polish (NVIDIA-specific docs for
`ANTFLY_INFERENCE_XLA_PLUGIN`/`PJRT_PLUGIN_PATH`, a dense-graph smoke on an
actual CUDA PJRT plugin, and keeping PJRT artifacts separate from native CUDA
artifacts in manifests).

## Testing Matrix

Most tests should run without NVIDIA hardware:

- no-CUDA dynamic loader test
- CUDA symbol table construction test with a fake loader where possible
- GGUF tensor type and byte-size tests
- quant row-dequant tests against `quant_codec.zig`
- quant matmul planner tests in `graph/quant_matmul.zig`
- CUDA artifact presence/currentness test that does not execute GPU code

CUDA-present tests:

- capability probe
- vector fill/add launch
- dense f32 linear parity
- `Q8_0`, `Q4_0`, `Q4_K` matmul parity
- fallback-on-unsupported-format test
- real GGUF generation with fixed prompt/settings and CUDA counters
- GKE L4 container smoke

## Generated Decode And Continuous Batching

Gemma 4 CUDA decode can opt into the generated head-dimension-256 online
softmax attention kernel with
`ANTFLY_INFERENCE_CUDA_GENERATED_ATTENTION_DECODE=1`. The generated Q4_0
Q8_1 pair/down FFN kernels accept runtime row, input, and output dimensions,
but the fused Q8_1 precompute route remains experimental because its long-run
E2B throughput gate is slower than the established FFN route. Enable it with
`ANTFLY_INFERENCE_CUDA_Q4_0_GATE_UP_ACTIVATION_Q8_1_PRECOMPUTE=1`; force it
off with `ANTFLY_INFERENCE_CUDA_DISABLE_Q4_0_GATE_UP_ACTIVATION_Q8_1_PRECOMPUTE=1`.

Server continuous batching is typed configuration and defaults off:

```json
{
  "generation_batching": {
    "mode": "on",
    "max_step_items": 2,
    "max_step_query_tokens": 512,
    "max_decode_wait_us": 1000
  }
}
```

With `mode: on`, the current safety envelope admits homogeneous two-row decode;
prefill stays singleton and more than two active requests use the optimized
singleton route. The row-two path has repeated paged-KV growth coverage but
remains experimental because long generation may differ from singleton token
output and the optimized singleton decoder is currently faster. Set
`ANTFLY_INFERENCE_DISABLE_CONTINUOUS_BATCHING=1` for the global rollback.
See [docs/CUDA_BATCHING.md](CUDA_BATCHING.md) for the canonical rollout
contract and promotion gate.

Run the hardware gate with:

```sh
python3 scripts/gemma4/benchmark_gemma4_cuda_batching.py
```

The gate records response fingerprints, latency and aggregate throughput by
concurrency, scheduler metrics, and the c1/c4 acceptance decision. A wider
batch must not be promoted merely because it is faster: response equivalence
and the single-request p95 bound are mandatory.

## Correctness Rules

- Dense f32 matmul: tight absolute/relative tolerance.
- Quantized matmul: compare against CPU dequantized or native quant reference
  with explicit per-format tolerance.
- Generation smoke: stable token IDs for fixed seed/settings where sampling is
  deterministic.
- No-CUDA startup behavior: byte-for-byte same CLI behavior where practical,
  except debug/probe logs.

## Telemetry And Debugging

Add counters early:

- device name and compute capability
- selected artifact kind: PTX or cubin/fatbin
- loaded capability profiles: `clipclap`, `gliner2`
- planned quant operator
- actual CUDA operator
- fallback reason
- per-format kernel counts
- H2D/D2H bytes during generation
- resident weight bytes
- peak device bytes

Expose these in existing smoke/generate timing output so acceptance tests can
prove GPU execution instead of just proving successful text generation.

Fallback defaults are intentionally strict:

- Planned quant matmul fallback is rejected unless
  `ANTFLY_CUDA_ALLOW_PLANNED_FALLBACK=1` is set.
- RoPE/GQA host fallback remains debug-only behind
  `ANTFLY_CUDA_ALLOW_HOST_ATTENTION_FALLBACK=1`.
- Any production smoke that enables either flag must report fallback counters
  and should not be used as a release gate unless the fallback is the behavior
  being tested.

## Acceptance Criteria

CUDA meets its minimal-usefulness bar:

- `antfly-inference-dev` starts on machines without CUDA and behaves as before.
- The same binary starts on a GKE L4 node and reports CUDA availability when
  requested.
- The container image contains no CUDA runtime, cuBLAS, cuDNN, TensorRT, ONNX
  Runtime, or XLA libraries for the native CUDA path.
- `Q8_0`, `Q4_0`, and `Q4_K` GGUF linears run on the GPU.
- A real GGUF generation smoke shows CUDA quantized matmul counters.
- CPU fallback remains available for unsupported formats and devices.
- XLA/PJRT remains independently usable for dense compiled graph inference when
  a PJRT plugin is supplied.

## History and Evidence

> **Relocated:** The dated L4 TurboQuant validation status and measurement
> tables that previously lived here (32 lines, checked 2026-06-21) are
> preserved verbatim in
> [docs/design/inference/history/cuda/turboquant-l4.md](../../../docs/design/inference/history/cuda/turboquant-l4.md).
> Durable decisions from it are in Gemma4 And TurboQuant KV Status in this
> document.

## Open work

- Enable `-Dcuda=true` in default source builds once broader hardware validation
  lands. Release archives already enable it.
- Promote `polar4` KV to the CUDA default after an explicit quality/parity
  acceptance gate (E2B f32/polar4 output currently diverges).
- `turbo3` KV remains experimental; needs a faster or higher-quality path
  before it is a default candidate.
- GKE container validation on T4, A100, and H100 has not been run (only L4
  is confirmed).
- `IQ4_NL`, `IQ4_XS`, `I2_S`, `MXFP4`, `NVFP4`, `TQ1_0`, and `TQ2_0` GGUF
  formats are not yet covered by CUDA kernels.
- Remaining PJRT-lane polish: NVIDIA-specific docs for
  `ANTFLY_INFERENCE_XLA_PLUGIN`/`PJRT_PLUGIN_PATH`, a dense-graph smoke on an
  actual CUDA PJRT plugin, and keeping PJRT artifacts separate from native
  CUDA artifacts in manifests.
- Which GGUF model defines first acceptance: small deterministic fixture, a
  common 7B Q4_K model, or both?
- How aggressive should per-op fallback be before the cost of CPU/GPU
  transfers makes whole-layer fallback preferable?
- Should CUDA direct sessions load before or after Metal in `auto` when
  running on multi-platform developer machines?
- When should CUDA graph launch be introduced for decoder token loops?
