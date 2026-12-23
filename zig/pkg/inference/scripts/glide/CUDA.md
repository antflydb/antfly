# GLiDE CUDA qualification

See [Perplexity Decider v1.2](DECIDER.md) for the joint text protocol, checkpoint parity and GB10 comparisons with PyTorch and llama.cpp.

The CUDA decision runtime supports the ModernBERT encoder and Qwen3.5 hybrid
decoder checkpoints described below. Decoder kernels require compute capability
8.0 or newer. For the BF16 `fastino/GLiDE-27B` revision
`061c7d4312670f98261c007f5fd24851a64124dc`, native execution runs the
parameter-free Euler recurrence declared in the decision sidecar. Each of the
64 decoder layers runs once, and layers 24–35 and 36–47 each run a second time.
After each pass over a block, its input is interpolated halfway toward the
block output. Each question uses the checkpoint's 255-way decision readout.

## Execution

The 0.4B encoder packs real tokens, applies ModernBERT CUDA attention per row,
and prunes the final output projection and MLP to the readout rows.
The 0.8B, 2B and 27B decoders pack
real tokens, preserve bidirectional full attention and causal DeltaNet
recurrence, reset recurrent state between input rows, and prune the final
layer to the readout queries. Projections use F16 weights and operands with
F32 accumulation and activations. Embeddings preserve BF16 storage; readout,
normalization, attention softmax, and recurrent state use F32 arithmetic.

The general tiled path uses query tiles of at most 256 rows through 3,072 keys and
128 rows for longer contexts, with a bounded 256 MiB workspace. Disjoint ranges and shapes outside that workspace use streaming
attention. DeltaNet rows of at least 256 tokens use 32-token chunks, a
lower-triangular solve, and tensor-core state updates. Decay products do not
divide by cumulative decay, so an exact zero decay remains a valid reset.
The triangular solve retains prior rows in registers. Eight warps split the
chunk scan's products and retain F32 state accumulator fragments between
chunks. Dense attention packs V through a padded shared-memory transpose,
so both its input reads and packed writes are coalesced. K/V storage uses
only the KV heads. Query heads sharing a KV head are flattened into GEMM
rows, preserving head order without repeated K/V copies.
Short rows use the existing recurrent CUDA implementation.
The smaller decoders can reuse consumed QKV projection storage for chunk
workspace. The 27B grouped-head layout needs a separate allocation. The
ordered kernel stages share the gate/core/output buffer when the caller grants
input consumption and the live regions do not overlap.

Decoder feed-forward layers use at most 4,096 rows of temporary storage.
Gate and up projections share one input conversion, and SiLU/multiply writes
F16 directly at the down-projection input boundary. Residuals remain F32.
The four DeltaNet input projections share one F16 input conversion for up to
16,384 packed tokens on the 27B decoder and from 256 to 16,384 on the smaller
decoders. Each projection retains its own GEMM and weight matrix.
The encoder also tiles its GeGLU projections at 1,024 rows. Idle temporary
buffers are reused for repeated input geometry and retired when geometry
changes, so varied prompt lengths do not accumulate old working sets.

On the qualified SM121 path with zero vendor workspace and aligned F16
weights, a full-width 17,408-column FFN uses 2,048-row tiles for requests
of 4,096 or more tokens when the temporary cache budget is at most 1 GiB.
This reduces scratch from 680 to 340 MiB. Larger budgets retain 4,096-row
tiles. Explicit `ANTFLY_GLIDE_CUDA_FFN_TILE_ROWS` settings take precedence.

Diagnostic switches, scoped to GLiDE:

- `ANTFLY_GLIDE_CUDA_FP32=1`: F32 weights and attention, exact recurrence.
- `ANTFLY_GLIDE_CUDA_DISABLE_CHUNK_CORE=1`: compare with exact recurrence.
- `ANTFLY_GLIDE_CUDA_NO_DENSE_ATTENTION=1`: exercise streaming attention.
- `ANTFLY_GLIDE_CUDA_DISABLE_ENCODER_PACKING=1`: compare padded encoder execution.
- `ANTFLY_GLIDE_CUDA_DISABLE_TILED_FFN=1`: compare separate feed-forward operations.
- `ANTFLY_GLIDE_CUDA_FFN_TILE_ROWS=1024`: override the decoder FFN tile (1–4,096 rows).
- `ANTFLY_GLIDE_CUDA_DISABLE_SHARED_PROJECTIONS=1`: stage each DeltaNet input projection separately.
- `ANTFLY_GLIDE_CUDA_RETAIN_SHAPES=1`: retain temporary buffers across input geometries.

### Shared normalization and residual projections

On SM121 the packed decoder can feed the gate/up and grouped attention
projections directly from RMSNorm at 128 rows and above, subject to the
existing projection geometry checks. The standalone activation catalog
emits BF16 and F16 versions from the same Tile normalization family. Both
use the shared 256-thread F32 reduction and `native_math.rms(.scale_then_weight)`.
The weight offset is applied in F32. Only the final projection operand is
rounded. This avoids a separate conversion of the full
normalized tensor and can consume unadjusted norm weights directly.

The graph's `GatedFfnNoBiasRequest.pre_norm_residual` asks for a complete
pre-norm block. The same F32 input row serves as the residual for the down
projection. The cuBLASLt dense plan reads it as C with beta one and writes
an independent F32 destination. Each tile borrows the corresponding source
rows, including the partial last tile. Callers that omit the field still
receive just the FFN projection. Unqualified backends decline the combined
request and the decoder retains the separate operations.

The activation oracle checked 48 shapes and offsets per precision plus
12 activation cases. All results matched the separate operations bitwise,
including guard and read-only checks. With CUDA 13.0.88 the standalone PTX
grew from 11,047 to 14,758 bytes. Offline SM121 assembly preserved the
instructions and resource counts of all five existing programs. For the new F16
entry, ptxas reports 22 registers per thread, 1,024 bytes of static
shared memory and no stack or spill traffic. The SM121 cubin resource
dump reports 2,048 shared bytes for each precision.

From `zig/pkg/inference`, regenerate the Tile sources before the CUDA image,
then check the oracle with a CUDA-capable PyTorch installation.

```sh
zig build tile-kernel-codegen -- --write
python3 scripts/regen_cuda_standalone.py --family activation_bf16 --write
NVCC=/usr/local/cuda-13.0/bin/nvcc bash scripts/lightonocr3/verify_cuda_activations.sh
zig build test-tile-kernels test-glide-cuda check-kernel-ownership -Dcuda=true -Dmetal=false -Doptimize=ReleaseFast
```

See the [paired GB10 results](DECIDER.md#shared-projection-fusion-on-gb10)
for operator timings and end-to-end comparisons.

### Column-blocked gated projections

The dense F16 path can split the gate and up matrices along the intermediate
dimension. Each pair of GEMMs reads the same normalized input and reduces
over the entire hidden width. A Tile epilogue immediately writes
`SiLU(gate) * up` into the matching columns of the F16 down-projection
input. Its F32 expression is shared with the dense BF16 output variant.
The two small F32 buffers are reused on the same stream. The normalized
input stays live until the last panel finishes. The down GEMM and the
F32 residual still run once for each row tile.

`CublasLt.borrowDenseSeries` borrows one untuned plan for the sequence.
The prepared dense binding checks buffer sizes, aliasing, pointer alignment,
workspace and context on every submission. A successful launch publishes
the plan. Its cache lease stays live across all panels. Bias, gradient and
autotuned requests cannot use this API. The schedule needs no weight
repacking or additional persistent copy.

The current policy targets SM121 with cuBLASLt 130101 or 130401, aligned
F16 weights and zero vendor workspace. For hidden widths 2,048 and 2,560,
longer inputs repeat the 2,048-row schedule and use the same panel width for the tail. A panel must divide the intermediate
width exactly. Other requests retain full-width execution, including the
existing 32 MiB gate/up workspace policy for GLiDE 27B.

| Hidden width | Rows | Panel columns |
| ---: | ---: | ---: |
| 2,048 or 2,560 | 256–512 | 1,536 |
| 2,048 or 2,560 | 513–1,024 | 768 |
| 2,048 or 2,560 | 1,025–2,048 | 512 |
| 5,120 | 256–1,024 | 1,024 |

At 2,048 rows with hidden width 2,560 and intermediate width 9,216 the
previous layout used 180 MiB of FFN scratch. The new plan needs 10 MiB for
the input, 36 MiB for the down operand and 8 MiB for the two panels.
These are live scratch requirements, excluding allocator retention, model
weights and outputs.

Regenerate and test using the commands above. The CUDA activation oracle
now includes 35 strided F16 cases, with partial warps, nonzero column
offsets, padding checks and read-only inputs. All 143 checks passed.
With CUDA 13.0.88 the activation PTX grew from 14,758 to 16,829 bytes.
Strict SM121 assembly comparison preserved instructions and resources
for all six existing entries. The strided entry uses 18 registers per
thread and no shared memory, stack or spills.

See the [GB10 measurements](DECIDER.md#gated-mlp-and-gemm-plan-reuse-on-gb10) for request latency, numerical checks and operator controls.

### Long inputs on GB10

On SM121 with cuDNN 9.20 or newer, a fully visible segment of 2,048
through 8,192 tokens can use the shared cuDNN text SDPA graph. It requires
D256, scale 1/16, four KV heads, and 16 or 24 query heads. The graph casts
Q/K/V to F16 and widens the F16 result to F32. Each segment binds its
own token-major slices. At 8,192 tokens the four buffers require 160 MiB
for 16 heads and 224 MiB for 24. Vendor workspace must fit within the
same limit. Pruned queries, unsupported plans and tighter budgets retain
the tiled path. Set `ANTFLY_INFERENCE_CUDA_GROUPED_SDPA=0` to disable
the graph. Set `ANTFLY_TEST_REQUIRE_GROUPED_SDPA=1` in `test-glide-cuda`
to require both head layouts to execute it in the packed segment test.

On SM121 with cuBLASLt 130101 or 130401, the dense attention planner
can finish one KV head and its query heads before starting the next.
This applies to contiguous bidirectional segments with 1,024–8,192 keys,
at least 128 queries and at most eight query heads per KV head. It uses
up to 256 query rows at 1,024 keys, 128 through 3,072 keys and 128 above
4,096 keys. In between it uses 64 rows for six heads per group
and 96 for other group sizes. At 2,048 keys
and 16 query heads over four KV heads the F32 scores and F16 probabilities
occupy 6 MiB combined, down from 48 MiB. The register softmax excludes
padded keys and zeroes their output columns. Each segment uses its own
key range, even when the total batch exceeds 4,096 tokens.

For unpruned projections with 1,024–16,384 rows, full attention uses the
same input staging as DeltaNet. One normalization produces the F16
operand for all three projection GEMMs. D256 query normalization reads
the interleaved projection directly. Query and key normalization
share the partial rotary phase with the existing M-RoPE program. The
output gate reads the other half of each query head. DeltaNet can defer
its D128 RMSNorm and SiLU gate when every segment starts a fresh chunk
sequence. Both gates write the F16 input to the output GEMM, which adds
the F32 residual. Pruned queries retain the separate residual gather.

The shared activation check covers both head strides, distinct rotary
axes, the two gate layouts, and nine softmax widths including odd tails.
All 156 cases passed. The 8,192-column program uses 78 registers, 1 KiB
of shared memory and no spills. Its maximum absolute probability error
was 4.77e-7. CUDA 13.0.88 produced 135,571 bytes of PTX. Strict SM121
comparison preserved instructions and resources for all 11 earlier entries.

In the initial 4,096-column qualification we checked five softmax widths.
All 152 cases passed. CUDA 13.0.88 produced 69,530 bytes of PTX, up from
16,829 bytes. Strict SM121 assembly comparison found unchanged code and
resources for all seven prior entries. The new softmax, rotary, sigmoid
and RMSNorm with SiLU entries used 48, 24, 15 and 19 registers per
thread respectively with no spills.

### Grouped DeltaNet on GB10

The 27B decoder shares each normalized Q/K head across three V heads. Each
V head has independent gates, state and outputs. The 32-token tensor-core
implementation reads the grouped Q/K planes directly. Short prompts use the
FP32 recurrent scan; the grouped chunk route starts at 256 tokens.

An isolated CUDA-event comparison on GB10 measured the two chunk kernels
against the exact CUDA recurrent scan. Both used the same normalized inputs
and cached gates, five warmups and ten measured iterations. The measurements
exclude convolution, output normalization and model projections.

| Tokens | Chunk prepare + scan (ms) | Exact scan (ms) |
| ---: | ---: | ---: |
| 256 | 0.377 | 0.632 |
| 512 | 0.845 | 1.368 |
| 1,024 | 1.645 | 2.774 |

Against the independent PyTorch FP32 recurrence at 31, 32, 33 and 257 tokens,
the maximum absolute errors were 0.0000441 for the outputs and 0.000546 for
the final state. The oracle includes an exact-zero decay at token 32.
For SM121, CUDA 13.2 ptxas reports 96 registers and 24,960 bytes of shared
memory for grouped prepare, 72 registers and 43,008 shared bytes for scan,
and zero spills for both.

```sh
python zig/pkg/inference/scripts/glide/check_cuda_delta.py --heads 48 --value-heads-per-key 3 --tokens 31,32,33,257
python zig/pkg/inference/scripts/glide/check_cuda_delta.py --heads 48 --value-heads-per-key 3 --tokens 256,512,1024 --bench
```

vLLM 0.29.0 selects its bundled Triton GatedDeltaNet prefill operator on
GB10. An operator-only comparison fed both implementations identical
FP16-representable Q/K/V values and beta, with 16 Q/K heads, 48 V heads,
128-dimensional heads and zero initial state. Both returned all token outputs
and a dense FP32 final state. vLLM produces FP16 token outputs. The last
column times converting those outputs to FP32 as well. The maximum absolute
output and final-state differences were 0.000113 and 0.000738. The medians
use five warmups and 12 interleaved groups of eight CUDA-event-timed calls.
Normalization, input packing and gate preparation are outside the timed region.

| Tokens | Native, FP32 (ms) | vLLM, FP16 (ms) | vLLM, cast to FP32 (ms) |
| ---: | ---: | ---: | ---: |
| 256 | 0.274 | 0.191 | 0.210 |
| 753 | 0.913 | 0.701 | 0.801 |
| 2,088 | 2.468 | 2.163 | 2.493 |

```sh
python zig/pkg/inference/scripts/glide/check_cuda_delta.py --vllm --heads 48 --value-heads-per-key 3 --tokens 256,753,2088
```

A separate GB10 probe compared zero and 32 MiB cuBLASLt workspace for six
27B projection shapes using FP16 operands and FP32 output. Weighting the
CUDA-event times by their layer visits gave 302/317 ms at 87 tokens, 627/566
ms at 753 tokens and 1,534/1,562 ms at 2,088 tokens (zero/32 MiB).
A second interleaved CUDA-event test isolated the two FFN directions. At
752, 753 and 768 rows, the 5,120-to-17,408 gate/up projections fell from
1.94–1.96 ms to 1.59–1.61 ms per projection. The down projection was
faster with zero workspace. At the surrounding 704, 800 and 832 rows the
gate/up medians changed by less than 0.01 ms. SM121 with cuBLASLt version
130101 offers 32 MiB of operation scratch to the 27B gate/up projections
for 704–832 rows. `ANTFLY_INFERENCE_CUDA_CUBLASLT_WORKSPACE_MB` overrides
this automatic selection, including an explicit zero for the control.

Long prompts on the 27B decoder use a larger reusable CUDA buffer pool on
GB10. The pooled 4,096-row FFN tile shares the request with the recurrent
and attention activations. At 5,129 tokens the 1 GiB control repeatedly
allocated device memory. Offering 4 GiB of temporary reuse reduced its
three-run median from 10,220.62 to 6,785.84 ms, with identical logits and
option probabilities. The optimized publisher BF16 median was 7,089.06 ms
on the same fixture. The larger pool applies above 4,096 real packed tokens,
subject to the managed cache quota. Set
`ANTFLY_INFERENCE_CUDA_TEMP_CACHE_MB=1024` for the frozen cache control.

CUDA hosts with Linux mmap support upload eligible 27B weights in fenced
32 MiB windows. Completed source mappings release their process page-table
entries, while clean file-cache pages remain available to another worker.
Admission checks the actual shard headers, including compact projections in
merged adapters. It covers both the packed upload and the largest per-tensor
fallback conversion.

## Build and check

Run from a repository worktree with Zig 0.17. Keep caches and build output in
that worktree. The default CUDA artifact bundle includes SASS and portable PTX.

```bash
export ZIG_GLOBAL_CACHE_DIR="$PWD/.zig-cache/global"
export LD_LIBRARY_PATH="/usr/local/cuda/lib64${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
zig build --build-file zig/pkg/inference/build.zig glide-bench \
  -Doptimize=ReleaseFast -Dstrip=true -Dcuda=true -Dmetal=false \
  --cache-dir "$PWD/.zig-cache/inference" --prefix "$PWD/zig-out" -j1
zig build --build-file zig/pkg/inference/build.zig test-glide-cuda \
  -Doptimize=ReleaseFast -Dstrip=true -Dcuda=true -Dmetal=false \
  --cache-dir "$PWD/.zig-cache/inference" --prefix "$PWD/zig-out" -j1
```

`test-glide-cuda` checks checkpoint qualification, attention against a dense
oracle, malformed tensor/range rejection, deadline handling, recurrence and
row resets, workspace bounds, and loader allocation-failure cleanup. It
requires a working CUDA device; absence of one is a failure for the GPU tests.

The standalone Python checks load the shipped PTX through the CUDA driver:

```bash
python zig/pkg/inference/scripts/glide/check_cuda_attention.py --kernel f32
python zig/pkg/inference/scripts/glide/check_cuda_attention.py --kernel f16
python zig/pkg/inference/scripts/glide/check_cuda_attention.py --kernel f32 --gapped
python zig/pkg/inference/scripts/glide/check_cuda_attention.py --kernel f16 --gapped
python zig/pkg/inference/scripts/glide/check_cuda_dense_attention.py
python zig/pkg/inference/scripts/glide/check_cuda_delta.py
```

Regenerate PTX using `tools/cuda/generate_glide_ptx.py`, NVRTC 12.8, and the
CUDA runtime and NVCC include directories. Both `--kernel glide_attention`
and `--kernel glide_delta`, plus `--kernel glide_activation`, produce compute-80
PTX with a source SHA-256 header.

## Reference and measurements

Use a pinned model revision, including its bundled `glide/` implementation,
tokenizer, chat template, and decision head. Captures used during development:

| Model | Hugging Face revision |
| --- | --- |
| 0.4B | `6bda7ab91aeb36dcad6d27828a8871e548c7fc71` |
| 0.8B | `9eacdeec79fa48ec52a8d6f54b331376b4bbfaf0` |
| 2B | `00f122c120cdeed82284106cb77d9bab5a50ad16` |
| 27B | `061c7d4312670f98261c007f5fd24851a64124dc` |

Capture FP32 CUDA logits with `capture_reference.py --device cuda --dtype fp32`.
Use a separate environment without FLA and causal-conv1d for this oracle,
which uses the upstream Torch recurrence. Optimized timing baselines
must separately include FLA and causal-conv1d and exercise both BF16 and FP16.
Development used Torch 2.9.1+cu128, Transformers 5.23.0, FLA 0.6.0, and
causal-conv1d 1.7.0 on an NVIDIA L4 with driver 580.159.03.
Nsight inspection confirmed `causal_conv1d_channellast_fwd_kernel`,
`chunk_gated_delta_rule_fwd_kernel_h_blockdim64`, `chunk_fwd_kernel_o`, and
the FLA solve/recomputation kernels in the Python FP16 baseline.

```bash
zig-out/bin/antfly-inference-glide-bench \
  --model-dir .models/GLiDE-0.8B --backend cuda \
  --fixture evidence/reference/fix08_cuda_fp32.json \
  --mode both --budget 8192 --warmup 2 --iters 5 --max-dlogit 0.05 --max-dprob 0.01
python zig/pkg/inference/scripts/glide/bench_cuda_reference.py \
  --model .models/GLiDE-0.8B --dtype bf16 \
  --fixture evidence/reference/fix08_cuda_fp32.json --budget 8192 --warmup 2 --measure 5
```

Both benchmarks measure padding, device transfer, the backbone, readout, and
CPU logits materialization from identical pretokenized prompts. They enforce
finite logits and unchanged winning options; the native runner also accepts
explicit maximum logit and probability differences. `--budget` controls the
padded-token microbatch budget in both runners. Compare equivalent budgets
when evaluating memory tuning.

Wrap each arm with `measure_process.py --out <prefix> -- <command>`. It saves
the child log and samples process RSS/PSS and per-process NVML GPU memory every
20 ms, separating startup and inference. These are sampled process peaks;
Torch allocator peaks are additional metrics, not substitutes for NVML.
The sampler follows the child process tree across physical GPUs independently
of `CUDA_VISIBLE_DEVICES`, sums simultaneous usage across devices, and records
observed device UUIDs and names. Each phase records its total samples and valid
GPU samples; an unobserved GPU peak is `null`, never a measured zero. A valid
measurement requires a load marker and a positive inference-phase GPU sample.
Startup GPU observations cannot validate an unobserved inference phase.

Receipts include `passed`, the child's `exit_code`, and `measurement_error` on
monitoring failures. The wrapper exits nonzero if either the child or measurement
fails. Sampling uses a 20 ms target cadence; `sample_times_s` and
`sampling_actual_interval_s` record the actual cadence, including monitoring
cost. Physical device discovery happens once, with one NVML process query per
device per sample. The output pump uses bounded nonblocking reads, and process
group cleanup terminates workers even if the direct child exits first or a
worker ignores SIGTERM. Generated output draining and shutdown have deadlines.

Attribution and process-lifecycle regressions run without NVIDIA hardware or
optional monitoring packages:

```sh
python3 -m unittest discover -s zig/pkg/inference/scripts/glide -p test_measure_process.py -v
```

Run fresh processes in alternating order for repeated lifecycles, with no
other GPU work or concurrent builds during final measurements.

For public API validation, build `http-server` with the same CUDA options,
start it with `ANTFLY_INFERENCE_REQUIRED_BACKEND=cuda`, and run:

```bash
python zig/pkg/inference/scripts/glide/check_cuda_http.py \
  --url http://127.0.0.1:18090/ai/v1 --model GLiDE-0.8B \
  --fixture evidence/reference/fix08_cuda_fp32.json
```

The client checks choice, predicate, and expected-level score outputs, then
mixed-length batches in reordered and repeated-input forms. Upstream custom
predicate descriptions map to an equivalent two-option public choice;
ordinary predicates retain the predicate API. HTTP timings include prompt
construction, tokenization, admission, JSON, and transport, and should be
reported separately from the pretokenized benchmark.

## GLiDE-27B on NVIDIA GB10

To build the HTTP service and benchmark from a checkout on Linux, use the
repository's pinned Zig toolchain and the host CUDA driver. From the repository
root, with the checkpoint under `models/GLiDE-27B`, run

```sh
(cd zig/pkg/inference && ZIG_GLOBAL_CACHE_DIR="$PWD/.zig-cache/global" \
  zig build http-server glide-bench -Doptimize=ReleaseFast -Dcuda=true -Dmetal=false)
ANTFLY_INFERENCE_REQUIRED_BACKEND=cuda \
  zig/pkg/inference/zig-out/bin/antfly-inference-http-server run \
  --models-dir "$PWD/models" --host 127.0.0.1 --port 8090
```

The service accepts `POST /ai/v1/decisions`. The model guide includes a
text predicate and an inline PNG request. [GLiDE model guide](../../../../../docs/guides/models/glide.mdx)

The text benchmark starts with identical token IDs in host memory and stops
after copying the 255 readout logits per question to the CPU. Both runtimes
keep the checkpoint resident. The reference uses the publisher's BF16 model
with the FLA chunked recurrence and the compiled causal-conv1d CUDA kernel.
Native uses FP16 projection operands and FP32 accumulation. The mixed batch
contains 2,928 real tokens and 6,264 tokens after padding. Native packs the
real tokens before running the backbone.

The benchmark fixture uses rows 3, 8, 11 and 15 from `capture_reference.py`
(zero-based). Measure the four single prompts with `--mode single --only
3,8,11,15` and the mixed batch with `--mode batched --only 3,8,11`. For
the measured GB10 protocol use a padded budget of 16,384, one warm-up and
three timed iterations per cell. The CUDA benchmark accepts `--iters 3`
and the PyTorch benchmark accepts `--measure 3`. A run's median excludes
loading and tokenization.

| Input tokens | Native CUDA (ms) | Publisher BF16 (ms) | Publisher FP16 (ms) |
| ---: | ---: | ---: | ---: |
| 87 | 361.16 | 373.38 | 374.80 |
| 753 | 879.12 | 925.29 | 928.23 |
| 2,088 | 2,612.26 | 2,837.33 | 2,823.64 |
| 5,129 | 7,001.25 | 7,089.06 | 7,031.55 |
| 87 + 753 + 2,088 | 3,633.70 | 8,145.05 | 8,119.81 |

The native singles through 2,088 tokens and the native mixed batch are
medians of seven runs. The BF16 reference at 87 and 753 tokens also uses
seven runs. The other cells use three. All native top choices matched.
The largest active-option probability difference was 0.00448. The long
native and FP16 publisher medians were within 0.5% of each other.

A separate 8,219-token request used `long_state(240)` and the fixture's severity
question. With the 4 GiB temporary pool, native took 11,482 ms and the BF16
publisher took 11,929 ms. Both selected the same severity level, with a
maximum active-option probability difference of 0.00309.

The [GB10 measurements](cuda-gb10-27b-inference.json) include package and
driver versions, measured latencies, option-probability errors and decision
agreement. Stock vLLM's documented Qwen3.5 multimodal decision strategy
reads the next token. A directly comparable GLiDE benchmark must execute
the checkpoint's Euler blocks, bidirectional full-attention layers and trained
255-way readout. [vLLM supported decision models](https://github.com/vllm-project/vllm/blob/main/docs/models/structured_decisions_models.md)

### Image decisions on GB10

A single image request runs 27 vision layers and the decision decoder. All
questions about the same image state share its projection within a microbatch.
For the 288-patch shapes below, the baseline server spent 89 ms more on a
133-token image decision than on a 133-token text decision. The shared Qwen
D64 attention kernel could not process 72-wide heads, so each vision layer
entered the general attention implementation.

On GB10, the vision tower uses cuDNN BF16 noncausal attention when cuDNN
accepts the plan. Otherwise it runs the ordered FP32 CUDA kernels. Each image
uses 16 heads of width 72 and up to 4,096 patch rows. The cuDNN path admits
four BF16 activation planes plus the vendor workspace and releases them before
the decoder runs.

The measurements used cuDNN 9.20.0.48. With system cuDNN 9.13 or newer, the
server can load `libcudnn.so.9` directly. For a separate installation, set
`ANTFLY_INFERENCE_CUDA_CUDNN_LIBRARY=/absolute/path/to/libcudnn.so.9` and
add that directory to `LD_LIBRARY_PATH` before starting the server. To test
the FP32 CUDA path, set `ANTFLY_GLIDE_VISION_CUDNN=0`. The first image
request logs the selected backend under `glide_cuda_vision_attention`.

To reproduce the image decisions, first capture the BF16 publisher reference
with its checkpoint requirements, flash-linear-attention and causal-conv1d.
Stop that process before sending the public HTTP requests to the native server.

```sh
python3 zig/pkg/inference/scripts/glide/check_image_decisions.py \
  --capture-model models/GLiDE-27B --fixture image-reference.json
python3 zig/pkg/inference/scripts/glide/check_image_decisions.py \
  --url http://127.0.0.1:8090/ai/v1 --model GLiDE-27B --fixture image-reference.json --measure 7
```

With the publisher's BF16 HTTP service running and its batch wait set to zero,
use the same fixture to time its public route.

```sh
python3 zig/pkg/inference/scripts/glide/check_image_decisions.py \
  --publisher-url http://127.0.0.1:18130/v1/systemone --fixture image-reference.json
```

Each arm receives one warm-up per cell. The native arms and FP16 publisher
use seven timed requests. The BF16 publisher uses three. The native
checks compare complete probability distributions, winners, token counts and
item ordering. The two-image case includes text and two questions asking for
the first and last colors of the original image sequence. A separate mixed
request checks image, text and image items together. The 864 × 640 receipt
contains four prices used as the answer choices. The publisher selected
the labeled total of USD 12.69 from 655 input tokens. [Receipt fixture](../lightonocr3/corpus/receipt.png)

Warm localhost HTTP medians in milliseconds include image decoding, prompt
rendering, vision and decoder execution, and the response. The receipt uses
2,160 raw patch rows (540 visual tokens). The two smaller PNGs each use
288 raw patch rows (72 visual tokens). Both native columns use the same decoder
and differ only in vision attention.

| Input | Native cuDNN BF16 (ms) | Native CUDA FP32 attention (ms) | Publisher BF16 (ms) | Publisher FP16 (ms) |
| --- | ---: | ---: | ---: | ---: |
| Red 160 × 80 PNG | 413.25 | 414.41 | 421.25 | 422.05 |
| Blue 80 × 160 PNG | 412.58 | 414.50 | 426.10 | 420.35 |
| Two PNGs, two questions | 635.30 | 637.82 | 641.96 | 636.91 |
| Receipt, four total-price choices | 901.60 | 1,173.07 | 915.76 | 910.02 |

All native choices and token counts matched the publisher. The largest
absolute option-probability difference across these image requests was
0.000044 with cuDNN and 0.000051 with FP32 attention. The two-image cuDNN
median was within 0.3% of the FP16 publisher, and individual request timings
overlapped. For the receipt, cuDNN reduced latency by 271 ms relative to
native FP32 attention. The FP32 path took 28% longer than the BF16 publisher
on this larger input.

The fifth publisher fixture centers the receipt on a 1,024 × 1,024 white
canvas and encodes it as JPEG at quality 90. Its 4,096 raw patches produce
1,024 visual tokens. On GB10 the request fit the automatic 2 GiB scratch
budget with both cuDNN BF16 and ordered FP32 attention. The cuDNN run also
passed with the same weights consolidated into one `model.safetensors`.
All three runs matched the publisher's 1,139 prompt tokens and USD 12.69
choice. The maximum absolute option-probability differences were
0.000000436 with cuDNN and 0.000000423 with ordered FP32.

A 640 MiB scratch-budget probe reported a plan of 1,073,780,360 bytes.
The session's weight-based workspace allowance sets a 1 GiB backend floor
for this request, and host input/output staging adds 38,536 bytes. The
tower itself reserves 683,737,088 bytes for patch staging, transformer
activations, cuDNN workspace and the ordered FP32 score tile.

## Long-decoder update — 2026-11-14

The optimized V11 binary was compared with the saved V8 binary and fresh
Python FP16/BF16 processes on the same L4. All four arms used the same
8,192-token budget, all 16 prompts individually and as a mixed batch,
two warmups and five measurements per cell. Three fresh lifecycles used
rotated arm order, with no concurrent builds or GPU work. The tables report
medians of process medians; memory is the maximum sampled inference peak.

Long single prompts contain 5,129 tokens:

| Model | Before ms | After ms | Python FP16 ms | Python BF16 ms | Latency reduction |
| --- | ---: | ---: | ---: | ---: | ---: |
| 0.8B | 325.52 | 280.80 | 299.94 | 298.29 | 13.7% |
| 2B | 577.38 | 496.55 | 522.52 | 515.98 | 14.0% |

Both native medians beat Python FP16 and BF16. The 2B native lifecycle
medians ranged from 489.83 to 518.74 ms, overlapping Python BF16's
515.76–517.29 ms range; this is a median improvement, not an every-run win.

Short prompts and the mixed batch were included as regression checks:

| Model | Short before / after ms | Batch before / after ms | Python FP16 batch ms |
| --- | ---: | ---: | ---: |
| 0.8B | 9.63 / 9.73 | 779.40 / 700.00 | 1130.19 |
| 2B | 19.89 / 19.82 | 1398.20 / 1233.30 | 2035.96 |

Memory uses decimal GB, per-process NVML for GPU memory, and host PSS:

| Model | GPU before GB | GPU after GB | Python FP16 GPU GB | Host PSS after / Python GB |
| --- | ---: | ---: | ---: | ---: | ---: |
| 0.8B | 2.487 | 2.491 | 2.464 | 0.503 / 1.742 |
| 2B | 4.687 | 4.601 | 5.098 | 0.489 / 1.789 |

The 0.8B GPU peak remains about 1.1% above Python; the 2B GPU peak is
about 9.8% lower. Host PSS is about 71–73% lower than Python FP16.
Separate single-lifecycle trials with smaller decoder FFN tiles did not
reduce sampled GPU peaks and were slower, so the default remains 4,096.

Native decisions matched the FP32 oracle in every single and batch cell
in all three lifecycles. Maximum native probability differences were 0.000870 / 0.000237 for 0.8B / 2B.

A separate single-lifecycle 0.4B encoder regression check also passed all
16 single prompts and the batch with zero decision flips. Its CUDA path
is unchanged by these decoder optimizations.

Validation of this update: 24 focused CUDA tests, full-suite NVIDIA memcheck
(zero errors), DeltaNet and transpose racecheck (zero hazards), independent
Torch kernel oracles, and a CUDA-disabled test build. The rebuilt HTTP
server passed all 11 API cases per model, including reordered/repeated
batches. No precision thresholds were relaxed.

The 16,384-token results below belong to the earlier V8 baseline; this
update’s repeated comparison uses 8,192 tokens. Machine-readable results
under `long_prompt_optimization` retain every cell, lifecycle ranges,
memory peaks, and binary/source/input hashes.

## NVIDIA L4 baseline results — 2026-11-14

The tables in this section describe the saved pre-optimization V8 binary.
They retain the starting point for the long-decoder optimization comparison.

The primary comparison uses the same 8,192-token budget in both runners,
16 prompts individually and as one mixed-length batch, two warmups and five
measurements per cell. Each arm ran in three fresh processes with rotated
order and no concurrent builds or GPU work. Latencies below are medians of
process medians. The Python FP16 and BF16 baselines use FLA and causal-conv1d.

| Model | Native batch ms | Python FP16 ms | Python BF16 ms | Speedup vs FP16 |
| --- | ---: | ---: | ---: | ---: |
| 0.4B | 604.40 | 856.06 | 838.75 | 1.42× |
| 0.8B | 803.60 | 1153.87 | 1145.69 | 1.44× |
| 2B | 1419.60 | 2088.30 | 2059.02 | 1.47× |

Representative single prompts show both the short-input gains and the
long-input limit. Short prompts contain 135 tokens for 0.4B and 106 for the
decoders; long prompts contain 4,869 and 5,129 tokens respectively.

| Model | Native short ms | Python FP16 short ms | Native long ms | Python FP16 long ms |
| --- | ---: | ---: | ---: | ---: |
| 0.4B | 5.75 | 25.34 | 247.25 | 247.92 |
| 0.8B | 9.59 | 58.40 | 332.99 | 303.12 |
| 2B | 20.19 | 59.08 | 579.03 | 540.51 |

In this V8 baseline, long decoder singles were about 7–10% slower than Python FP16.
The 0.4B long case is approximately tied with FP16; BF16 is slightly faster.

Inference memory is the maximum sampled process peak across the three
lifecycles, including warmup. GB below means decimal gigabytes. Host memory
uses PSS; GPU memory uses per-process NVML, not Torch allocator counters.

| Model | Native GPU GB | Python FP16 GPU GB | Native host PSS GB | Python FP16 host PSS GB |
| --- | ---: | ---: | ---: | ---: |
| 0.4B | 1.567 | 1.606 | 0.487 | 1.959 |
| 0.8B | 2.487 | 2.464 | 0.516 | 1.721 |
| 2B | 4.687 | 5.098 | 0.502 | 1.777 |

Host PSS is about 70–75% lower. At this smaller token budget, 0.8B uses
23 MB (0.94%) more GPU memory than Python; 0.4B and 2B use less. Python BF16
has the same measured GPU peaks as FP16 in this run.

A separate **single-lifecycle** check used the unchanged default
16,384-token budget, again with two warmups and five measurements per cell:

| Model | Native batch ms | Python FP16 ms | Python BF16 ms | Native GPU GB | Python FP16 GPU GB |
| --- | ---: | ---: | ---: | ---: | ---: |
| 0.4B | 619.00 | 1229.16 | 1213.33 | 1.833 | 2.082 |
| 0.8B | 819.00 | 1556.27 | 1548.20 | 2.772 | 3.123 |
| 2B | 1469.20 | 2543.47 | 2527.59 | 5.029 | 5.356 |

At the default budget, native batch latency and GPU memory are lower for
all three models. This secondary check has fewer independent processes than
the primary comparison and should be interpreted accordingly.

Native and Python FP16 had zero decision flips in both budget checks.
Python BF16 had zero flips at 8,192 tokens; at 16,384 tokens its 0.8B batch
changed one decision relative to FP32. Native maximum probability differences
against FP32 at 8,192 tokens were 0.000551 / 0.000892 / 0.000342 for
0.4B / 0.8B / 2B, respectively.

Validation completed:

- 22 focused CUDA tests, including buffer consumption, alias rejection, row resets, and tile tails.
- NVIDIA memcheck: zero errors. Racecheck on `glide_*` and `lighton_gated_norm`: zero errors or warnings.
- Independent Torch oracles for the shipped PTX, including excluded attention gaps and zero decay.
- 18 prompt/contract tests: 48 prompt/token comparisons plus two truncation fixtures.
- Strict FP32 short/medium/long and batch checks: maximum option-logit difference at most 0.00002.
- Final HTTP binary: all 11 cases per model passed, including choices, predicates, expected-level scores, and reordered/repeated batches; maximum probability difference below 0.001.
- CUDA-disabled build, formatting, Python lint, and PTX/source hash checks passed.

[Machine-readable results](cuda-l4-2026-11-14.json) include every prompt cell,
lifecycle ranges, startup and inference RSS/PSS/NVML peaks, process-to-loaded
latencies, versions, pinned revisions, and binary/input hashes. Startup times
include each runner’s initialization and vary with the file cache; they are
not cold HTTP-request latency. Memory peaks are sampled every 20 ms.

These results qualify the pinned text checkpoints and this fixture on the L4.
A100 and Metal execution have not been tested as part of this CUDA work.
Vision, loop, and NVFP4 checkpoints remain outside the implementation.

## CUDA decision-readout fine-tuning

`antfly inference finetune train glide job.json` trains the 255-by-hidden
decision weight for a text checkpoint. It renders and tokenizes each example
with the serving pipeline and runs the frozen encoder or decoder on CUDA in
batches of up to 32 examples and 4,096 padded tokens. A longer prompt runs
alone. Within a batch the trainer uses serving's length order and pooling
positions, then restores the original dataset order before caching one hidden
row per example in host memory. Each optimizer step uses FP32 CUDA matrix products for the logits and weight gradient, the
checkpoint temperature and active option count for mean cross-entropy on the
host, and the resident CUDA AdamW implementation shared with GLiNER 2.5.
The training split's largest option count sets the number of readout rows in
AdamW for the entire job. This preserves momentum across batches with fewer
choices. Zero weight decay allows the trainer to copy every unused row directly
from the base checkpoint when exporting the full 255-row serving head.
Evaluation supports its own option count. Training uses dataset order and
includes the final partial batch in each epoch. A prompt that appears in both splits after
tokenization is rejected.

Job paths should be absolute when using the standalone Zig build step.

```json
{
  "model_dir": "/models/GLiDE-0.4B",
  "train_file": "/data/train.jsonl",
  "eval_file": "/data/heldout.jsonl",
  "output_dir": "/runs/glide-readout",
  "epochs": 3,
  "batch_size": 8,
  "learning_rate": 0.0001
}
```

Each JSONL line contains one text decision and a zero-based target option.
Options can have different descriptions and counts across examples.

```json
{"text":"My package has not arrived.","instruction":"Choose the support queue.","options":[{"key":"billing","description":"Payments and refunds"},{"key":"delivery","description":"Shipping and tracking"}],"target":1}
```

A successful run publishes a fresh output directory containing
`readout.safetensors` and `report.json`. Install the exported sidecar in a
copy of the same base checkpoint to serve it. The report gives mean NLL and
correct/total counts for the train and held-out splits, before training and
after reloading the exported weights with the serving head loader.
Set `ANTFLY_GLIDE_TRAIN_TIMING=1` for a timing line on stderr. It reports
nanoseconds for reading both splits and extracting their features, followed
by nanoseconds for the synchronized optimizer loop and its update count.
Time the executable separately to include model loading, evaluation and export.

For numerical qualification, set `"capture_trajectory": true` in the job.
This additionally saves the frozen features, each batch gradient and all
post-update weights. It also captures single-example held-out features so the
reload check can exercise both serving geometries with the same tolerances.
Run these commands from the worktree root.

```sh
(cd zig/pkg/inference && zig build train-glide -Dcuda=true -Dmetal=false -Doptimize=ReleaseFast -- /absolute/path/job.json)
(cd zig/pkg/inference && zig build glide-bench -Dcuda=true -Dmetal=false -Doptimize=ReleaseFast)
python zig/pkg/inference/scripts/glide/check_readout_training.py /absolute/path/job.json \
  --serving-benchmark zig/pkg/inference/zig-out/bin/antfly-inference-glide-bench
```

The oracle requires PyTorch, safetensors and tokenizers. It recomputes every
update with CPU autograd using the saved backbone features, checks held-out
metrics, and checks that inactive option rows remain bitwise unchanged.
The optional serving check builds a temporary copy of the checkpoint with
the trained sidecar. Fresh CUDA processes check held-out logits and probabilities
for both the saved batch boundaries and individual prompts.

### Readout qualification on DGX Spark

All three released text checkpoints at the revisions above ran on GB10 with
driver 580.178.04. The numerical fixture used five mixed two- and three-option
training examples and three held-out prompts, three epochs, batch size three
and learning rate 0.0002. The independent CPU oracle used PyTorch 2.14.1+cu130.
Values below are maximum absolute differences across all six updates per model.

| Model | Gradient vs PyTorch | Updated weight vs PyTorch | Mean batch NLL vs PyTorch | Fresh CUDA inference decisions matched |
| --- | ---: | ---: | ---: | ---: |
| GLiDE-0.4B | 5.01e-06 | 1.49e-08 | 7.61e-08 | 3/3 |
| GLiDE-0.8B | 6.26e-07 | 3.35e-08 | 3.36e-08 | 3/3 |
| GLiDE-2B | 5.09e-07 | 8.52e-07 | 3.24e-08 | 3/3 |

The oracle checked every element of each gradient and updated weight,
all 252 unused option rows were bitwise unchanged, and all trained sidecars
reloaded. The fresh-process check tokenized held-out text independently
and compared the active logits against those computed from the saved features.
On the numerical fixture all three models already scored 3/3 before tuning.
Held-out NLL rose slightly for 0.4B and 0.8B and fell for 2B.

A separate three-class routing fixture used opaque queue codes, 24 training
tickets and 12 held-out tickets (four per class). Each model trained for 12
epochs with batch size six, learning rate 0.001 and 48 AdamW updates. The
reported metrics use the serving readout after reloading its exported weights.

| Model | Held-out correct before → after | Held-out mean NLL before → after |
| --- | ---: | ---: |
| GLiDE-0.4B | 5/12 → 7/12 | 1.106 → 0.995 |
| GLiDE-0.8B | 4/12 → 8/12 | 1.338 → 0.869 |
| GLiDE-2B | 2/12 → 12/12 | 1.133 → 0.730 |

For a timing comparison, use the same routing job with a fresh output directory
for each process. The PyTorch baseline batches the frozen backbone, caches its
features on the GPU, and trains the FP32 readout with fused CUDA AdamW.
It accepts the routing fixture's uniform option count. Install the optimized
decoder dependencies listed above, warm each precision once, then alternate
fresh native and PyTorch processes. Record wall time separately from the
feature and update times in each runner.

```sh
python zig/pkg/inference/scripts/glide/bench_readout_training.py /absolute/path/torch-job.json --dtype fp16 --feature-batch 24
```

The fixtures are in [testdata/finetune/glide](../../testdata/finetune/glide).
Use the `readout_*` pair for numerical replay and the `routing_*` pair for
the routing experiment. These checks cover supervised text readout training
with frozen backbones on GB10. The routing set is a small integration fixture.

For the independent-backbone check, add `--publisher-backbone` to the oracle
command. Install the reference dependencies from `capture_reference.py` and
use the pinned checkpoint including its bundled `glide/` Python package and
chat templates. This check runs the publisher’s FP32 CUDA backbone and prompt
renderer, then trains a fresh readout with PyTorch on those features. It
compares active-option probabilities on all five train and three held-out
examples both before and after training. All **48/48** winning decisions
matched. The probability gate is 0.01, as in the GLiDE HTTP qualification.

| Model | Maximum probability difference | Maximum final weight difference with independent backbones |
| --- | ---: | ---: |
| GLiDE-0.4B | 0.000171 | 3.48e-05 |
| GLiDE-0.8B | 4.4e-05 | 0.000398 |
| GLiDE-2B | 1.76e-05 | 6e-05 |

The native inference backbone uses F16 projections with FP32 accumulation.
The independent-backbone comparison includes this precision difference.

On GB10, mixed-precision GLiDE loads the BF16 tensors into a single aligned
CUDA allocation. The loader walks the mapped checkpoint in file order and
populates large source ranges before DMA. It converts projections to FP16
on-device, checks for nonfinite conversion results, and widens the smaller
FP32 tensors. The original per-tensor loader handles incompatible formats
and device allocations that exceed the available contiguous budget.

### GB10 readout training timings before batching

The routing job above ran in three fresh processes per implementation and model,
after a warmup for each. Process order rotated across trials. The publisher
baseline used PyTorch 2.14.1+cu130, its default 20 CPU threads, Transformers
5.24.0, FLA 0.6.0, and causal-conv1d 1.7.0. All runs reloaded the trained
readout and reported the same held-out correct counts for each model.

| Model | Native job (s) | PyTorch FP16 job (s) | PyTorch BF16 job (s) | Native / FP16 feature pass (s) | Native / FP16 readout update (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 0.4B | 1.92 | 20.85 | 25.61 | 0.58 / 0.54 | 3.09 / 0.88 |
| 0.8B | 5.01 | 7.51 | 18.47 | 1.26 / 1.04 | 5.16 / 0.97 |
| 2B | 8.13 | 6.17 | 34.41 | 1.48 / 0.80 | 6.00 / 1.06 |

Cells are medians. Whole jobs include imports or runtime initialization,
model load, 36 feature rows, 48 updates, evaluation, export and reload.
On 0.4B the FP16 publisher loader took a median 18.99 seconds. The Spark was
shared. Another process used compute resources in 511 of 527 samples, and
the native 2B mean update time ranged from 0.58 to 6.57 ms across trials.

A separate throughput run repeated both splits 12 times, then trained for
one epoch. It extracted 432 rows with the same 48 batches in the same order.
Native extracted each row individually. PyTorch used batches of up to 24.
These are single observations on repeated prompts.

| Model | Native / PyTorch FP16 job (s) | Native / PyTorch FP16 feature pass (s) |
| --- | ---: | ---: |
| 0.4B | 8.75 / 22.87 | 6.88 / 1.59 |
| 0.8B | 13.44 / 9.16 | 10.23 / 2.85 |
| 2B | 14.15 / 8.34 | 9.30 / 3.03 |

### GLiDE-2B readout training against PyTorch FP16 on GB10

Wall times below are medians of five fresh-process pairs per cell. Each job
includes runtime startup, model loading, both feature splits, 48 FP32 AdamW
updates, evaluation, export, reload and process exit. The 36-row routing
fixture has 24 training and 12 held-out examples. The 432-row job repeats
each split 12 times and trains for one epoch. Both use optimizer batches of six.
The native backbone batches up to 32 rows or 4,096 padded tokens. The publisher
FP16 CUDA baseline uses 24 feature rows, 20 CPU threads, FLA 0.6.0,
causal-conv1d 1.7.0 and fused AdamW. Both implementations train only the three
active readout rows and export all 255. Pass `--active-readout` to the Python
benchmark to reproduce this comparison. Batch 24 gave the fastest PyTorch
feature pass among the tested sizes of 24, 32, 64 and 128.

| Checkpoint file cache | Rows | Zig/CUDA job (s) | PyTorch job (s) | Speedup | Zig/CUDA / PyTorch feature pass (s) | Zig/CUDA / PyTorch step (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Warm | 36 | 1.62 | 5.74 | 3.54× | 0.327 / 0.828 | 0.153 / 0.954 |
| Warm | 432 | 4.25 | 8.03 | 1.89× | 2.960 / 3.073 | 0.153 / 1.017 |
| Cold | 36 | 4.77 | 6.13 | 1.29× | 0.326 / 0.793 | 0.152 / 1.085 |
| Cold | 432 | 7.29 | 8.37 | 1.15× | 2.942 / 3.047 | 0.153 / 1.104 |

The run order alternated. Both runtimes had a populated compiler cache. Before
each warm run the benchmark read the backbone shard. Before each cold run it
requested eviction of that shard with `POSIX_FADV_DONTNEED`. Linux `mincore`
verified at least 99.9% and at most 0.1% residency respectively before starting
each timer. Native finished first in 20 of 20 pairs. Sampling observed other GPU
compute processes active in 3 of 443 samples. Both implementations scored
12/12 on the original held-out split and 144/144 on the repeated split.

With PyTorch updating the full readout, five more pairs per condition measured
warm native/PyTorch medians of 1.62/5.68 s at 36 rows and 4.30/7.97 s at 432 rows.

A separate two-pair experiment enabled CPU page-table population before DMA
with the rest of the native trainer held fixed. On the 36-row fixture the warm
job took 1.61–1.79 s with page population and 5.30–5.72 s without it. With a
cold checkpoint those ranges were 4.87–4.88 s and 7.99–8.73 s. This comparison
measures file-backed uploads on the Spark. The 432-row result covers repeated
short routing prompts at the fixture's original lengths.

## CUDA LoRA and QLoRA for the final feed-forward block

Use the same decision JSONL schema and job paths as readout training. Set
`"method": "lora"` or `"method": "qlora"`. The optional `rank` and `alpha`
default to 8 and 16. Rank must fit both the hidden and intermediate dimensions.
The decision head stays frozen. GLiDE-0.4B trains the packed GeGLU input
projection `Wi` and output projection `Wo` in its final ModernBERT block.
GLiDE-0.8B, GLiDE-2B, and GLiDE-27B train `gate_proj`, `up_proj`, and `down_proj` in
their final decoder block. Earlier attention and recurrent layers form the
frozen prefix for this preset.

Each example caches the residual at its checkpoint-specific readout position
after the last attention operation. The feed-forward block, final normalization,
and frozen readout run on the resident CUDA training graph. The host computes
masked, temperature-scaled cross-entropy in FP64 and sends the FP32 logit
gradient to CUDA. The backward pass traverses the original readout, final normalization,
residual, output projection, gate, and input projections. The shared LoRA
injector uses `alpha / rank` scaling. The shared CUDA AdamW optimizer updates
only the adapter factors. It keeps weights and moments in FP32 and computes
bias corrections from FP64 hyperparameters. The decoder training graph sums
contiguous rows in descending warp-lane order for RMS normalization and its
backward pass.

QLoRA stores two-dimensional transformer-block projection weights as host-resident
NF4 codes with one FP32 absmax per 64 elements. On SM80 or newer with a CUDA 13-compatible driver, CUDA packs
the BF16 checkpoint in tiles of up to 4,194,304 elements. Each frozen projection
lookup transfers the packed bytes and scales, then CUDA expands them to F16.
For a complete block the host-to-device transfer is 36 bytes per 64 weights.
Older drivers use the host NF4 encoder and upload expanded F16 projections.
The final feed-forward block widens its three matrices on device for FP32
forward and backward products. Embeddings, normalization, recurrent convolutions
and the readout retain their usual precision.

On the GB10 the NF4 kernels matched a PyTorch reference for every code, scale
and expanded F16 value on six extents, including 1, 63, 64 and 65 elements.
One 5,120 × 17,408 GLiDE-27B projection took 4.18 ms to pack and 1.59 ms to
expand with operands already on device (20 launches per mean). These timings
exclude host transfers and model execution.

On the full 27B checkpoint the native trainer ran two AdamW updates, using
four text routing examples for training and two for evaluation. LoRA and QLoRA
used rank 4 and alpha 8 on the gate, up, and down projections of layer 63.
PyTorch independently replayed both updates from the captured frozen features
and checked gradients, weights, and losses. QLoRA packed 496 frozen projections into 13,697,187,840 host bytes.

| Method | Maximum absolute gradient error | Maximum absolute weight error | Initial → final held-out NLL | Initial → final held-out correct |
| --- | ---: | ---: | ---: | ---: |
| Readout | 1.91e-6 | 3.73e-9 | 1.16714 → 1.08084 | 1/2 → 1/2 |
| LoRA | 1.69e-6 | 5.24e-6 | 1.16722 → 1.15587 | 1/2 → 1/2 |
| QLoRA | 1.21e-6 | 1.79e-6 | 1.23628 → 1.22545 | 0/2 → 0/2 |

The merged LoRA checkpoint contains 1,180 BF16 tensors and three FP16
projections. A fresh packed CUDA serving session loaded all 1,183 tensors and
reproduced both held-out decisions, with maximum absolute differences of
0.00066 in logits and 0.000142 in probabilities. The [27B training receipt](cuda-gb10-27b-training.json) includes the checkpoint
revision, fixture row hashes, optimizer settings, losses, and export hashes.

The native job exports `adapter_model.safetensors` and `report.json`. Pass the
original checkpoint, adapter output and a fresh destination to the merge tool
to create a standalone serving checkpoint. For QLoRA it reconstructs the same
NF4 base for every decoder projection, including frozen projections. The
Zig merge runs on CPU without Python, PyTorch or a CUDA device. It maps
one shard at a time, streams changed weights, and copies unchanged shards
and sidecars into a staging directory. Allow disk space for a full checkpoint.
The destination appears only after validation and must not already exist.

```sh
antfly inference finetune adapter merge glide /models/GLiDE-2B /runs/my-adapter /models/adapted-2B
```

For a standalone CPU build, run the following from `zig/pkg/inference`.

```sh
zig build merge-glide -Dcuda=false -Dmetal=false -Doptimize=ReleaseFast -- /models/GLiDE-2B /runs/my-adapter /models/adapted-2B
```

For an optional comparison against the PyTorch implementation in
`scripts/glide/merge_reference.py`, set `ANTFLY_GLIDE_MERGE` to the absolute
path of a standalone `merge-glide` executable and run
`python3 -m unittest discover -s scripts/glide -p test_merge_adapter.py`.
The comparison exercises F32, BF16 and FP16 across row, chunk and NF4 block
boundaries. The native tests run with `zig build test-glide`.

On GLiDE-27B, the CPU-only command exported all six shards and preserved
the decision head and tokenizer. PyTorch matched every adapted value for
vision LoRA (110 matrices), decoder LoRA (three matrices), and decoder
QLoRA (three matrices). All five frozen decoder shards in the vision export
were byte-identical to the originals and had independent inodes.

For numerical replay, set `"capture_trajectory": true`. The checker reads the
original checkpoint, independently reconstructs the active block, and checks
all adapter gradients, losses, AdamW weights, exported weights, and held-out
metrics. Supplying the benchmark also exercises a freshly merged checkpoint
through ordinary batched CUDA inference. The optional publisher check reloads
the full model in PyTorch FP32, renders the raw examples with the publisher's
tokenizer and differentiates the final decision batch with live adapters. It
compares each resulting gradient to the native update, including gradients
that cross the complete final feed-forward block. Use `--device cuda` to replay
an independent PyTorch optimizer trajectory on the GPU. For diagnosing a
long trajectory, `--local-replay` checks each gradient at the exact native
weights and compares AdamW updates using the same supplied gradients.

```sh
python zig/pkg/inference/scripts/glide/check_adapter_training.py /absolute/path/job.json \
  --device cuda --publisher-backbone --benchmark zig/pkg/inference/zig-out/bin/antfly-inference-glide-bench
```

### Image-conditioned training on GLiDE-27B

The native readout and final decoder adapter trainers accept local images in
each JSONL row's ordered `image_paths` array. Paths are relative to the split
file or absolute. A row needs `text`, `image_paths`, or both. The trainer uses
the same image preprocessing, visual token positions and decision readout
position as serving. It caches one frozen feature per example and preserves
dataset order across text and image rows. Split-overlap detection includes the
ordered image patches as well as the tokenized prompt.

Set `"method": "lora", "target": "vision"` to train adapters in the vision
encoder. The decoder and readout stay frozen, and decoder activation
checkpointing lets the decision loss backpropagate to the image encoder one
example at a time. Two optional settings select the adapted projections.

| Setting | Values | Default |
| --- | --- | --- |
| `vision_layers` | `last` or `all` of the 27 encoder blocks | `last` |
| `vision_modules` | Any of `attn.qkv`, `attn.proj`, `mlp.linear_fc1`, `mlp.linear_fc2`, `merger.linear_fc1`, `merger.linear_fc2` | `["mlp.linear_fc2"]` |

The merger projections sit after the last block and ignore `vision_layers`.
All six modules on all blocks give 110 adapted matrices. The native Zig trainer uses
CUDA and cuBLAS. It never imports publisher code or starts a Python process.
The optimizer holds the adapter factors in FP32.
Each forward rounds the effective projection to BF16, the precision of the
merged serving checkpoint, and scores the final hidden state with the stored
readout in FP32 as native serving does. Text-only rows contribute to the mean
loss with zero vision gradient. Adam moments advance on every batch.

`antfly inference finetune adapter merge glide` writes a standalone checkpoint for either LoRA target.
A merged vision checkpoint is a valid `model_dir` for a later native readout
or decoder adapter job.

#### Checking an image job

For a check, run the job with `"capture_trajectory": true` and a distinct
output directory. The readout and adapter checkers replay image rows from the
captured features exactly as they replay text rows. `--decisions-fixture`
saves the held-out requests and trained probabilities, and
`check_vision_training.py serve` posts them to a running native server.

```sh
antfly inference finetune train glide readout-job.json
python3 zig/pkg/inference/scripts/glide/check_readout_training.py readout-job.json \
  --local-replay --decisions-fixture readout-decisions.json
# With the base checkpoint and the trained readout.safetensors served as GLiDE-27B-tuned:
python3 zig/pkg/inference/scripts/glide/check_vision_training.py serve readout-decisions.json --stage final \
  --url http://127.0.0.1:8090/ai/v1 --model GLiDE-27B-tuned
```

`--local-replay` checks each readout gradient at the native weights and
AdamW with identical gradients. On GLiDE-27B the cached features reach
magnitude 49, so one-ulp weight differences between two FP32 AdamW
implementations move a small batch gradient by more than the elementwise
tolerance after about 15 updates at learning rate `0.001`.

A captured vision run saves the factor gradients, updated factors and each
effective projection's dense gradient per step. Use the offline CPU oracle
to check the low-rank chain rule and replay AdamW from those gradients.

```sh
antfly inference finetune train glide vision-job.json
antfly inference finetune adapter merge glide models/GLiDE-27B runs/vision models/GLiDE-27B-tuned
# Optional reference check
python3 zig/pkg/inference/scripts/glide/check_vision_training.py updates vision-job.json
```

The trainer checkpoints the inputs to each of the 88 decoder visits and
recomputes one layer at a time during backward. It differentiates both
paths of each middle-block interpolation. The recurrent adjoint processes
groups of value heads, then reconstructs the state to differentiate the
keys and queries. Full attention uses FP32 batched products with quadratic
score storage. The frozen decoder uses the serving FP16 projection weights.
The optional `vision_reference.py` and `check_vision_training.py replay`
exercise the publisher's BF16 model offline. Its internal precision differs,
so exact replay of publisher gradients applies only to publisher captures.

#### Native vision gradient checks on GB10

Run the focused suite with a CUDA build and the cuDNN library available.
The GPU tests compare directional differences with the recurrent and
grouped attention gradients. They also exercise the resident optimizer
boundary with real CUDA factor tensors.

```sh
cd zig/pkg/inference
ANTFLY_REQUIRE_CUDA_TESTS=1 zig build test-glide-cuda -Dcuda=true -Dmetal=false -Doptimize=ReleaseFast
# Optional independent check in a CUDA PyTorch environment
python3 scripts/glide/check_cuda_delta_training.py
```

The independent check validates the argument count and scalar types
against the PTX declarations before launching each kernel. It also checks
the BF16 accumulation order of the three full-attention projections and
four recurrent projections against PyTorch autograd. The CUDA suite tests
the native input gradients on cancelling branches at BF16 and FP32
rounding boundaries.

For BF16 vision LoRA, `ANTFLY_CUDA_TRAINING_BF16_VISION=1` selects
the encoder precision schedule. Set `ANTFLY_CUDA_TRAINING_BF16_DECODER=1`
separately to use the decoder schedule in the same job. The report
records `bf16_vision`, `bf16_decoder`, `vision_byte_welford` and
`attention_kernel`. FP32 jobs ignore both switches.

* The patch stem uses byte normalization and the cached cuDNN NCTHW
  convolution plan. Each input patch spans the complete temporal and
  spatial filter. BF16 publication precedes the channel bias and the
  interpolated position embedding. This mode requires a deterministic
  cuDNN implicit precomputed GEMM plan within the 64 MiB workspace limit.
* Affine LayerNorm uses the shared 128-thread Welford tree with explicit
  F32 contractions. Biased projections use the BF16 cuBLASLt epilogue
  with 1 MiB of visible workspace. The merger projects all images in a
  request together. Backward gathers their gradients in the same order
  and returns each patch gradient to its own encoder.
* Zig generates axial inverse frequencies with separate F32 exponent,
  power and reciprocal rounding. The shared grouped rotary program
  keeps the axial products in F32. Attention runs independently per
  image. The head-major Flash schedule gives each warp 16 queries and
  carries its scores and output in registers. It traverses keys in
  reverse tiles of 128 at width 64 and 64 at width 72. The last K16
  fragment at width 72 reads eight channels and supplies eight zeros.
  On SM121 with 16 heads and 129–192 rows at width 72, the publisher
  uses two independent 128-key partitions. The warp combines their
  FP32 outputs with log-sum-exp weights before BF16 publication.
* The report identifies this path as `cuda_hsd_flash_bf16_replay`.
  The training graph saves packed BF16 Q, K, V and output plus a single
  FP32 log normalizer per row and head. It replays the score and
  probability gradients in batches of heads using the same scratch
  limits as the decoder. Flash uses the FP32 probability for the score
  derivative and BF16 probabilities for the value derivative. It
  publishes the unscaled score derivative in BF16 and applies the
  attention scale to the FP32 Q and K products before BF16 conversion.
  For width 72, the score and probability-gradient contractions
  append eight zero channels to complete their K16 reductions. They
  reuse two scratch operands across head batches. The other products
  keep the original activation width.

See the [encoder qualification](DECIDER.md#bf16-vision-encoder-precision)
for the tested checkpoints and limits.

For noncausal full attention, the shared online BF16 tile lives in
`src/ops/cuda/kernels/online_attention_bf16.cuh`. The training specialization
in `src/tile/families/native/attention_programs.zig` takes contiguous
`[head, row, channel]` data after rotary layout and KV expansion. Each
head becomes a single-head sequence in the existing BSHD kernel. The
Zig standalone catalog supplies the same dimensions to codegen and the
host launch. The efficient schedule uses 16 query rows and 128 keys,
K8 products, post-dot scaling by 1/16 and unnormalized BF16 weights for
the value product. The denominator stays FP32 across tiles.

The efficient backward schedule saves packed BF16 Q, K, V and output
plus one FP32 log-sum-exp per query row. The training entry accepts a
trailing nullable normalizer pointer. Serving passes no normalizer.
The Zig training graph's `replay_scores` schedule uses batched cuBLAS
with BF16 inputs and FP32 accumulation. The generated score kernel
reconstructs BF16 probabilities from the scaled scores and saved
normalizer. It reduces the dot of the published context and its
cotangent in FP32, then rounds the scaled score gradient to BF16.
Q, K and V gradients round per expanded head before the grouped inverse
layout. This keeps the tape linear in sequence length. Backward scratch
includes three quadratic FP32-sized planes, each limited to 64 MiB or
one head, whichever is larger.

Run `zig build tile-kernel-codegen -- --write` before regenerating
`bidirectional_delta_training` with `scripts/regen_cuda_standalone.py`.
The Python check forces PyTorch efficient SDPA with an explicit all-valid
mask. It checks exact outputs and guard elements at lengths 1, 17, 128,
129 and 574. It also compares Q, K and V cotangents with autograd,
requiring an L2 error no greater than 0.0005 times the larger of the
reference norm and one. Omitting the mask can select a different
attention schedule. The encoder check explicitly selects unmasked
Flash SDPA and applies the same gradient limit at both short widths,
including partial tiles and both ends of the two-part schedule.

`ANTFLY_CUDA_TRAINING_BF16_DECODER=1` selects the experimental BF16
decoder schedule, including online attention and its backward replay.
Bias-free BF16 projections and the input adjoints of resident BF16
weights use the existing classic cuBLAS BF16-output GEMM. Most consumers
widen the published values on the same stream. The adjoint binds the same
weight in column-major layout to compute `dY W` without copying it.
This choice changes the reduction compared with widening the GEMM
output to FP32 and casting afterward. The trainer
allocates the workspace on first use, binds it for each GEMM and retains
it across frame retirement. Its capacity follows the shared cuBLAS
arithmetic policy (32 MiB on GB10). The grouped
rotary program in `cuda_reduce_rope.zig` shares the serving phase
calculation, taking the reciprocal after the positive power. The
independent check exercises both directions at 301 positions, including
two BF16 rounding boundaries at positions 64 and 299.

During vision training on SM121, the decoder keeps the two MLP branch
outputs, SiLU product and their gradients in BF16 storage when the
three weights are BF16 and the intermediate width is even. A shared
pair kernel consumes adjacent lanes and widens only in registers. It
rounds SiLU before multiplication and the product seed before the SiLU
derivative. Residual addition and rounding share one launch. All other
devices and the serving path keep the original storage schedule.

For dense joint Decider checkpoints, the separate serving option
`ANTFLY_DECIDER_CUDA_MULTIMODAL_BF16=1` preserves BF16 projections
at load time and uses the same forward regions for image requests.
See the [merge and reload checks](DECIDER.md#shared-bf16-multimodal-forward)
for the tested scope and the effects on serving.

In the shared `cuda_rms_norm.zig` program each lane accumulates four adjacent
FP32 columns independently, folds the partial sums left to right, then
reduces across the warp. RMS rows use this path when their width is a
multiple of 128. The gated variant rounds the normalized value and the
weighted product separately, then applies the FP32 SiLU gate. The
four-tap depthwise program uses the same reduction for Q and K and
applies the query scale after normalization. Both programs also compute
input gradients. Forward shares Q/K across their value heads. During
backward each copy gets its own normalization gradient. The depthwise
program rounds those gradients to BF16 before summing across copies
and writes the folded gradient into the consumed QKV buffer. This
increases the QKV and gradient widths from `2 * kh + vh` to `3 * vh`
heads during replay. The state-adjoint stripe budget is unchanged.
Affine LayerNorm keeps its existing schedule.

The standalone Tile catalog supplies the D128 layout and 64-token chunk
size to the host and `cuda_gated_delta_step.zig`. A prefix scan computes
log decay per chunk and value head. The pack stage expands grouped keys
and zeros the tail. Each chunk uses six strided FP32 batched products
and two unit lower triangular solves with the same coefficient matrix.
The solves require `cublasStrsmBatched`. State and scratch matrices are
reused on the training stream. Only the prefix array spans all chunks
in addition to the existing token tensors.

For the SM121 BF16 decoder, the training graph separates the block
input checkpoint from optional projection storage. The ordinary
backward schedule takes the saved post-mixer residual as an input
and invokes the mixer adjoint directly. A fully cached block also
borrows the mixer and MLP projections and, for sequences of at least
64 tokens, the rounded recurrent output.

The D128 replay schedule allows 256 MiB for state and adjoint
matrices plus packed updates. When all value heads fit in one stripe,
reserve `(2 × floor((tokens - 1) / 14) × 128 + tokens) × heads × 128 × 4`
bytes. The training job tracks the longest token sequence with
images while loading the training split. Reserve enough for that
sequence even on shorter requests, because the temporary pool can
retain the larger scan buffers. A multi-stripe maximum leaves no
spare space. The request may use the remainder for BF16 checkpoints
in blocks outside the optional cache suffix. Retain the rounded recurrent
outputs first, avoiding repeated triangular solves. Then retain whole
pairs of MLP projections. Both passes start at the last eligible block,
so backward releases the new checkpoints early. A sub-chunk request
or a multi-stripe replay gets no additional checkpoints. The byte
limit applies to tensor payload. The allocator may retain larger
buffers for reuse. Training restores its temporary allocation settings
when the job exits.

The shared projection epilogue adds a packed BF16 projection to a
wide or packed residual, sums in FP32 and rounds once to BF16. Block
outputs and post-mixer residuals stay packed between operations.
The vector RMS program consumes packed inputs in the same order as
the FP32 storage variant. The original embedding retains its input
precision and the final hidden state widens for the marker readout.
The two packed streams together cost four bytes per hidden element,
except at the first block. No cache budget is needed for this exchange.
Groups of up to eight blocks share an allocation. Each tensor view
retains the underlying allocation until all consumers have released it.
The default fit policy rejects idle buffers larger than twice the request
for this path. An explicit `ANTFLY_INFERENCE_CUDA_TEMP_FIT_SLACK_KB`
setting takes precedence.

When the only adapter in the first trainable encoder block is its
final MLP projection, forward retains the BF16 projection input.
Backward uses the incoming residual gradient to form the weight
gradient and terminates at that projection. Other projections within
that block, including QKV, require the ordinary block adjoint.
This optimization retains one input per image within a request.
It does not reuse features from a previous training example.

On SM121 with cuBLASLt 130101, BF16 training selects plans for
specific forward and input-gradient projections. Forward training and inference have
separate cache keys. Each training plan starts from a private copy of
an unsplit heuristic. The backend sets and reads back the tile, custom
option and stage through public cuBLASLt attributes, then validates
the exact descriptors and zero workspace requirement with AlgoCheck.
Missing discovery support or no matching plan keeps the classic
cuBLAS path. Submission errors propagate to the caller.
The training report counts these launches in `bf16_forward_projections`
and `bf16_gradient_projections`. See the [qualified shapes and
measurements](../../../../../docs/design/inference/decider-bf16-qualification.md#decoder-projection-and-replay-measurements).

For packed Decider BF16 training weights, the mapped loader can
divide each 32 MiB pinned window among up to 32 readers. Workers copy
disjoint ranges of at least 1 MiB in a full window. If the executor
declines a task, the owner copies the remaining tail inline. The
owner joins the readers before submitting the transfer and waits
for the stream before reusing the window
or releasing mapped pages. The 32 MiB limit is per window across
all readers. A separate bounded upload gathers frozen embedding
rows in checkpoint order after training input validation.

Cached BF16 projections using the 1 MiB cuBLASLt bias workspace
policy reserve that amount alongside their packed operands. On SM121
this saves 31 MiB per distinct layout compared with reserving the full
32 MiB. Shared scratch and declared execution layouts retain their full
capacity. The delta adjoint releases the scan cotangent before forming
gate gradients and releases the gate buffers before allocating the
convolution input gradient.

The default D128 adjoint uses 14-token tiles on SM121 for BF16 sequences of
at least 64 tokens with expanded heads. Two independent warp scans
compute prediction errors and value gradients for eight adjacent
channels per warp. Interleaving the channel reductions preserves
the order of all four products per lane and the XOR shuffle tree.
The forward scan stores the gated prediction error once in the
four-value layout consumed by both replay walks. The ungated error
remains available for the gate derivative even at zero gate weight.
Only internal boundaries need storage, including the edge before a
partial final tile. The stripe budget has a minimum of one head.

One warp reconstructs a key row for up to 14 steps. Each lane owns four
values eight positions apart. Local additions replace XOR offsets 16
and 8 in the old reduction. Shuffles at offsets 4, 2 and 1 complete
each eight-lane group. Two more shuffles combine the four original
warp sums in the same order, with no block barrier. Shorter sequences,
other architectures and the FP32 reference retain tokenwise replay.

Both schedules differentiate the tokenwise recurrence. Their arithmetic
differs from autograd through the triangular solves. See the
[GB10 checks](../../../../../docs/design/inference/decider-bf16-qualification.md#compact-bf16-training)
for gradient agreement and timing. `check_cuda_delta_training.py` checks
bitwise agreement with the original kernels on the two sides of a tile
boundary, with a zero update gate, a partial stripe and guard storage.

The independent check also tests both prefix scan orders and compares
the grouped scan with a tokenwise recurrence over 131 tokens. It checks
device pointer tables, a zero update gate at row 64 and untouched padding.
The native CUDA test samples all four value heads on both sides of the
chunk boundaries and at the last valid row. It compares the four input
gradient norms and selected Q/K channels with PyTorch autograd.

The gated delta checks compare the shipped PTX to FP32 autograd. On GB10 the
maximum absolute difference across the gated delta output and gradients for
the mixed projection, gate and two scalar projections was 3.58e-7 at 131
tokens, 16 key heads and 48 value heads. The check also covers one token,
a partial final stripe, both rotary layouts, layer normalization, both GELU
variants and scaled softmax. The largest absolute difference across all
these checks was 1.91e-6 in the transpose of repeated rotary heads.

A GLiDE-27B smoke run with Python excluded from `PATH` trained all six
last-block and merger projections with rank 4, alpha 8, learning rate 0.001
and batch size 2. The first batch contained a single-image row and an
ordered pair of images. Each dense gradient was nonzero. The final
text-only row produced zero gradients while Adam moments advanced. The
offline CPU replay of both steps had maximum absolute errors of 4.33e-7
for the factor gradients and 2.68e-9 for weights. Mean training NLL went
from 1.15746 to 0.97152. The single evaluation row stayed incorrect, so
these tiny local inputs establish execution and update behavior only.

A second smoke run used all 110 projections for two steps on a single
image with one held-out image. All 220 exported factors were finite
and nonzero. Training NLL went from 0.78573 to 0.56881 and evaluation
NLL from 0.86423 to 0.63530.

#### BF16 chunk-parallel delta training

On SM121, compact BF16 decoder training uses the generated schedule
automatically when the shape and workspace fit. The parent precision
mode still requires BF16 projection math and
`ANTFLY_CUDA_TRAINING_BF16_DECODER=1`. Set
`ANTFLY_CUDA_TRAINING_BF16_DELTA=0` to reproduce tokenwise replay.
This switch leaves inference and other precision modes unchanged.

The activation budget controls how much forward state
survives until backward. Increasing it can avoid complete scans.
The report counts forward scans (including recomputation) in
`delta_tensor_scans`, reverse scans in `delta_tensor_backwards` and
reverse scans using saved state in `delta_tensor_tape_hits`. These counters
cover the process, including evaluation. An enabled flag can still
give zero launches on short requests.

Any training graph using the shared CUDA `Device` and `Frame.delta` gets
the same default through `Device.tensor_delta`. It supports
zero initial state, 128 channels per head, causal four-tap convolution
and one to three value heads per key head. Use `Device.deltaLayout` to
check eligibility and `tapeBytes()` to budget a checkpoint. Keep the
layout fixed between forward and backward. The mixed projection, gate
and upstream gradient can stay in BF16. Set `Delta.packed_output` on
eligible requests to pass the gated result and large projection
gradients straight to BF16 GEMMs. The adapter owns model weight names.

The planner falls back below 64 tokens, outside the 256 MiB workspace
bound or on other devices. The tensor schedule rounds matrix operands
and state snapshots to BF16, with FP32 tensor-core accumulation, state
carry, decay prefixes and reductions. A per-chunk check selects direct
FP32 updates for strongly correlated keys. Tape size includes four
bytes per chunk and value head for this choice. The planner includes
space for packing FP32 inputs. Replay remains the reference
for callers requiring the existing rounding order. See the
[derivation, checks and timings](../../../../../docs/design/inference/decider-bf16-qualification.md#bf16-chunk-parallel-delta-training).

#### Historical image training results on GB10

The vision results below used the earlier publisher-based trainer. They
are not measurements of the native vision backward pass.

Two public MIT-licensed datasets give a few hundred real images per job: bean
leaf photos (`AI-Lab-Makerere/beans`, 3 conditions) and 64×64 EuroSAT RGB
satellite tiles (`torchgeo/eurosat`, 10 land-use classes). The training splits
are class-balanced samples of 240 and 250 images drawn from the published
training lists. The images are not stored in this repository. Each row below
is one run with batch size 8 on checkpoint revision
`061c7d4312670f98261c007f5fd24851a64124dc`, scored on the test split.

| Task | Job | Learning rate | Epochs | Train correct | Test correct | Test NLL |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Beans, described options | Readout | 0.0005 | 5 | 227/240 → 230/240 | 120/128 → 123/128 | 0.171 → 0.129 |
| EuroSAT, described options | Readout | 0.0005 | 5 | 222/250 → 238/250 | 180/200 → 184/200 | 0.394 → 0.310 |
| EuroSAT, described options | LoRA, rank 8, final decoder block | 0.0002 | 5 | 222/250 → 231/250 | 180/200 → 182/200 | 0.394 → 0.312 |
| EuroSAT, described options | Vision LoRA, rank 8, 110 projections | 0.0001 | 3 | 221/250 → 244/250 | 180/200 → 185/200 | 0.395 → 0.280 |
| EuroSAT, opaque codes | Readout | 0.001 | 80 | 13/250 → 235/250 | 16/200 → 178/200 | 2.302 → 0.498 |

With described options the base checkpoint already answers 90% to 94% of the
test rows, so training mainly lowers the NLL. The changes in correct answers
are within the sampling error of these test splits. The opaque-code task
replaces each class name and description with an arbitrary two-character code,
so the base checkpoint is at chance. Five epochs at learning rate `0.0005`
reached 57/200. The learning rate and 80 epochs were then chosen on the
150-row validation split (134/150), and one job was scored on the test split.
Posting the 200 test images to the native server gave 16 correct answers with
the base checkpoint and 178 with the trained readout, the same counts as the
trainer.

A native readout or decoder LoRA job took 3.3 to 3.8 minutes, nearly all of it
extracting one feature per image. The vision job took 26 minutes for 96
updates.

| Source archive | SHA-256 |
| --- | --- |
| beans `train.zip` | `284fe8456ce20687f4367ae7ad94a64577e7f9fde2c2c6b1c74340ab5dc82715` |
| beans `validation.zip` | `90b7aa1c26d91d9afff07a30bbc67a5ea34f1f1397f068d8675be09d7d0c602d` |
| beans `test.zip` | `ca67b15d960d1e2fd9d23fd8498ce86818ead90755c630a43baf19ec4af09312` |
| EuroSAT `EuroSAT.zip` | `8ebea626349354c5328b142b96d0430e647051f26efc2dc974c843f25ecf70bd` |
| EuroSAT `eurosat-train.txt` | `1c1d2e855f95deee605a3d992f914d113fddbecf422ec61648057d029a37d695` |
| EuroSAT `eurosat-val.txt` | `b385741f31daa9f1250cf1e1fe03adfab394e1172e0693df40141af004f60330` |
| EuroSAT `eurosat-test.txt` | `cf37948894c12bd953930ff54ee9b7abf0b31478abb8d25fd2c6c721db74c592` |

#### Numerical checks of image training on GB10

The checks below ran on a synthetic two-option set of colored swatches that is
not stored in this repository. Its 16 training and 8 held-out rows cover
single images, ordered image pairs, images without text and text-only rows.
The readout, LoRA and QLoRA jobs ran 48 updates with batch size 4 at learning
rate `0.001`, with PyTorch 2.14.1+cu130 as the reference.

| Check | Result |
| --- | --- |
| Readout, 48 updates, PyTorch at native weights | Gradient 1.91e-6, weight 7.45e-9, loss 6.6e-8 maximum absolute error |
| LoRA, 48 independently evolving CUDA updates | 288 matrices passed, gradient 2.18e-5, weight 5.76e-6 |
| QLoRA, 48 independently evolving CUDA updates | 288 matrices passed, gradient 3.86e-5, weight 1.54e-5 |
| Vision, 4 captured updates on the last block's four projections and both merger layers | 72 dense and factor gradients and all losses identical to the independent replay; chain rule 9.8e-7, AdamW 3.7e-9 |
| Vision job through `train-glide` and its embedded trainer | Adapter identical to the direct Python run |
| Trained readout over native HTTP, 8 held-out decisions | 9.5e-6 maximum probability difference from the training features |
| Merged decoder LoRA over native HTTP, 8 held-out decisions | 3.0e-4 |
| Readout trained on the merged vision checkpoint, over native HTTP | 3.2e-6 |

On this set a 110-projection vision job at learning rate `0.001` returned the
training loss to even odds, while `0.0003` fit 14 of the 16 training rows.

The 27B publisher fits the GB10 in BF16 only, so it is a coarser reference
than the FP32 publisher used for the smaller checkpoints. On the synthetic
set its two attention kernels disagreed with each other by 1.2% in the readout
input and by 0.012 in probability. Native features differed from it by at
most 1.5%. Most of the set's decisions start near even odds, where a
probability moves by a quarter of the logit error.

| Comparison with the BF16 publisher | Base checkpoint | Trained |
| --- | ---: | ---: |
| Readout trained separately on publisher features, 24 rows | 0.020 | 0.031 |
| Captured vision adapter, native HTTP, 9 probes | 0.009 | 0.024 |
| 110-projection vision adapter, native HTTP, 24 rows | 0.020 | 0.026 |

Values are maximum absolute probability differences. Native serving followed
the merged 110-projection adapter through large changes. One training row
moved from 0.820 to 0.080 in the publisher and from 0.837 to 0.089 over
native HTTP. The readout comparison passes with `--max-dprob 0.05`, and two
rows tied within that tolerance changed winner.

The publisher's gradients for the final decoder LoRA were compared with the
native ones on six sampled updates from the fifth onward. For 35 of the 36
matrices the cosine was at least 0.998 and the relative L2 difference was
between 0.8% and 16%. One small gradient on the last update differed by 27%.
At the second update the gradients are 10 to 100 times smaller and differed
by up to 63%. `--max-gradient-l2` sets this gate, which stays at 5% for FP32
references.

### Numerical results on the DGX Spark GB10

The CUDA oracle uses PyTorch 2.14.1, FP32 autograd and its default AdamW on
the GB10. Native and PyTorch start from the same frozen features and initial
adapter factors. Each then uses its own gradients and AdamW state for the
entire run. Every element of each adapter gradient and updated weight must
satisfy `abs(error) <= 2e-5 + 2e-4 * abs(reference)`. The loss tolerances are
`2e-5` absolute and relative. A separate full-model publisher check starts
from raw text, and a fresh native serving process loads each merged export.

To reproduce the higher-rate 2B test, use `routing_train.jsonl` and
`routing_eval.jsonl`, rank 4, alpha 3, batch size 6 and learning rate 0.001.
Twelve epochs give 48 updates and 24 epochs give 96. Run once per method with
a fresh output directory and trajectory capture enabled.
[Qualification fixtures](../../testdata/finetune/glide)

| GLiDE checkpoints | Updates per method | Learning rate | Gradient matrices and updated weight matrices passing vs PyTorch CUDA (each) | Held-out decisions matching after CUDA reload |
| --- | ---: | ---: | ---: | ---: |
| 0.4B, 0.8B, 2B | 6 | 0.0002 | 192/192 | 18/18 |
| 2B | 48 | 0.0001 | 576/576 | 24/24 |
| 2B | 48 | 0.001 | 576/576 | 24/24 |
| 2B | 96 | 0.001 | 1,152/1,152 | 24/24 |

Both methods passed 48 and 96 independently evolving CUDA updates on the
2B routing fixture at `0.001`. The largest absolute gradient differences at
48 updates were `8.82e-6` for LoRA and `9.30e-6` for QLoRA. At 96 updates
both merged adapters scored 11/12 on held-out routing, from 2/12 before LoRA
and 4/12 before QLoRA. The table counts comparisons across runs on the same
fixtures.

The original FP32 optimizer first exceeded tolerance at updates 40 and 43.
Using the shared fused AdamW profile with FP64 hyperparameters carried LoRA
to update 87 and QLoRA to update 72 before their first excursions in a
96-update control. The release decoder also uses the descending warp reduction
from the CUDA reference for vectorized contiguous row sums and means. Its
standalone kernel matched PyTorch bit-for-bit in 32 cases, including unaligned
row lengths.

The six-update family runs and the 48-update default-rate runs also passed
independent PyTorch CPU replay. At `0.001`, CPU replay passed the gradient
checks at native weights and the AdamW checks with identical gradients.
Independently evolving PyTorch CPU and CUDA trajectories themselves exceeded
the strict gradient tolerance at updates 41 (LoRA) and 43 (QLoRA) on the
48-update fixture. Six LoRA gradient elements and two QLoRA gradient elements
had disjoint CPU and CUDA tolerance intervals, so a single result cannot pass
both references for those elements. The high-rate independent trajectory
qualification is specific to CUDA. [Per-run errors, controls, and checkpoint revisions](cuda-gb10-adapter-qualification.json)
