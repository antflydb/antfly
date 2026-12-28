# Decider v1.2 multimodal BF16 on one NVIDIA GB10

The shared BF16 path remains experimental. Use the [training and deployment
instructions](../../../zig/pkg/inference/scripts/glide/DECIDER.md#shared-bf16-multimodal-forward)
to opt in on both sides of the merge. The normal serving path remains faster.
The measurements below use the local v1.2 BF16 checkpoints on Linux aarch64
and the pinned Nix Zig toolchain in ReleaseFast mode.

For the latest fused PyTorch comparisons, see [decoder projection and
replay measurements](#decoder-projection-and-replay-measurements). Earlier
controls cover [single-pass documents](#single-pass-vision-training)
and [mixed workloads](#isolated-training-comparisons).
See [frozen vision features and mixed-length training](#frozen-vision-features-and-mixed-length-training)
for the latest scheduling changes and multi-target checks.
The initial qualification and held-out experiment predate these changes.

## GLiDE dataset migration

The [migration guide](../../guides/models/glide.mdx#migrate-from-glide)
describes the supported schemas. These checks compare **two encodings of the
same inputs on one Decider checkpoint**. They measure compatibility of the
training pipeline. They do not establish accuracy equivalence between models.

For each split, start with the flat rows in
`zig/pkg/inference/testdata/finetune/glide/readout_{train,eval}.jsonl`.
Append the first choice from each image-bearing state in the corresponding
`decider_images_{train,eval}.jsonl`, retaining text, image order and resolved
paths. This gives seven training states and four evaluation states. Compare
with a second copy using a one-element `questions` array for each row.

Use a fresh process per run, one epoch, batch size four and the default
learning rate. Use rank two and alpha four for adapters, and
`vision_precision=bf16` for vision LoRA. Check the two step losses and
initial and final evaluation metrics for exact equality. Compare
`teacher.jsonl`, `readout.safetensors` or `adapter_model.safetensors`
byte for byte as appropriate.

| CUDA check | Flat and joint output | Final evaluation NLL |
| --- | --- | ---: |
| Flash teacher export | Identical | — |
| Flash readout | Identical | 0.001613 |
| Flash decoder LoRA | Identical | 0.002249 |
| Flash decoder QLoRA | Identical | 0.002390 |
| Flash vision LoRA | Identical | 0.002355 |
| 27B teacher export | Identical | — |
| 27B readout | Identical | 0.000467 |

The native merger rejected the Flash decoder adapter against GLiDE-27B and
Decider 27B before publishing any files. Merging into Flash retained the
joint configuration and omitted the stale publisher release manifest.
A fresh process scored the four flat evaluation rows with the merged
checkpoint. All four winners were correct. Mean NLL was 0.002245 compared
with 0.002249 at training evaluation. A separate job using the same examples
as flat training rows and joint evaluation rows failed with
`OverlappingGlideTrainingSplit` and published no output.

## Scope of the follow-up

The starting point for comparisons is `7e659b732c`. The follow-up incorporates
the integration branch through `ffa3c41620`. Two CUDA architecture images
needed regeneration. The masked dense loss now lives with the other
cross-entropy entries in `zig/lib/tile`. Regenerating the whole program
preserves the loss entry and produces identical PTX for that family.

The CUDA context retains the delta module. Sibling projections share an
immutable BF16 input within their frame, including when an intervening
operation uses the BLAS scratch buffer. The generated 64-row delta step
provides two pointer batches for a single triangular solve. The first chunk
has zero incoming state and needs only the value solve. The last chunk
needs no state write. A separate pack entry name distinguishes the new
pointer layout from the old ABI.

## Warm serving latency

The two-page Flash request contains 286 tokens and two questions. Each
process ran it eight times, then processed an OCR request, a text request
and the original pair again. The median uses calls 2 through 8 in each
of two processes per mode. We ran the modes in the order shown and then
in reverse. The timing interval is the difference between the
`batch tensors` and `session run` timestamps in `ANTFLY_GLIDE_TRACE=1`
output from `train-glide --teacher`. It excludes image preparation and
model load. The model here is the base Flash checkpoint.

| Session | Median ms over 14 calls |
| --- | ---: |
| Previous shared BF16 | 127.71 |
| Updated shared BF16 | 121.70 |
| Default | 78.73 |

The updated BF16 session took 4.7% less time. The image and OCR
probabilities matched the previous BF16 output exactly. The intervening
text-only control differed by at most 1.21 × 10⁻⁸ with the same winner.
The repeated two-page scores were identical within each process.

The publisher used PyTorch 2.13.0+cu130, Transformers 5.22.1 and Triton 3.7.1.
The publisher's synchronized `Decider.decide` medians for the same input
were 113.98 ms for the exact reference, 118.11 ms packed and 78.50 ms with
layer compilation and a CUDA graph bucket of 286 tokens. These include
encoding and use seven calls after three warmups. The first answer's
probability was 0.920816 on the reference and 0.926487 on the packed
and graph paths. The native BF16 value was 0.920816. The timing boundaries
differ and the graph uses different arithmetic. These results leave the
Tier 1 speed target open even before including native preprocessing.

## Training and reload regression

We compared against the previously qualified training runs using
`qualify_decider.py compare`. The seven default-order jobs reproduced
all 32 step losses exactly and all 53 safetensors files byte for byte.
This preserves the [previous gradient comparison against publisher
autograd](../../../zig/pkg/inference/scripts/glide/cuda-gb10-decider-multimodal-bf16.json).
It does not add independent publisher gradient measurements. The largest
previous default-order relative L2 error was 3.79% against a 5% limit.

| Vision LoRA job | Updates | Previous peak GiB | Updated peak GiB |
| --- | ---: | ---: | ---: |
| Flash last QKV | 4 | 9.122 | 9.123 |
| Flash all 24 QKV | 2 | 10.512 | 10.522 |
| Flash mixed resolutions | 4 | 9.683 | 9.688 |
| Flash OCR | 12 | 10.980 | 11.162 |
| Flash split request | 2 | 9.124 | 9.125 |
| 27B all 27 QKV | 2 | 51.621 | 51.624 |
| 27B OCR | 6 | 53.273 | 53.205 |

These are peak bytes reported by the training window, divided by 2³⁰.
They exclude allocations outside that accounting. Flash OCR increased
by 0.182 GiB. Keep that extra headroom when sizing a training job.

We merged each of the seven rerun adapters and a prior Flash all-layer
adapter from the reverse-order diagnostic. We then used a fresh process
to score the two evaluation questions for each adapter. All eight had
zero decision flips, zero NLL difference and a maximum absolute option
probability difference of 2.78 × 10⁻¹⁷. These checks reuse fixtures.
The reverse-order diagnostic still lacks gradient qualification.

## Repeating the document experiment

Use the [field harness](../../../zig/pkg/inference/scripts/glide/qualify_decider_field.py)
with the pinned RVL-CDIP fixtures. From `zig/pkg/inference`, point
`DATA` and `OUT` at new directories and supply the checkpoint and binaries.

```sh
python3 scripts/glide/qualify_decider_field.py prepare documents "$DATA"
ANTFLY_TRAIN_WINDOW=1 python3 scripts/glide/qualify_decider_field.py run \
  "$DATA" "$FLASH" vision "$OUT" --epochs 1 --vision-bf16 \
  --trainer "$TRAINER" --merge "$MERGE"
```

The harness checks the three partitions for overlap. It uses 512 training
pages, 128 development pages and 512 test pages from 16 classes, one
decision per page. Each scan is padded to 256 × 320. Training uses rank 4,
alpha 4, the last visual MLP output projection, learning rate 0.0002, batch
size 16 and a 1 GiB activation cache budget. Both the original base and
a freshly merged model score the same test pages. The development scores
check agreement with training. These pages have also been used for earlier
experiments, so the result only describes this fixed split.

### Results for the fixed split

The [paired measurements](../../../zig/pkg/inference/scripts/glide/cuda-gb10-decider-field.json)
are under `documents-flash-bf16-vision-1-epoch`. The adapter improved
accuracy by **3.71 percentage points** on this split. It corrected 25
decisions and lost six. The two-sided exact McNemar p-value was 0.000878,
without adjustment for repeated experiments.

| Flash | Correct | Accuracy | NLL | Multiclass Brier | Top-1 ECE |
| --- | ---: | ---: | ---: | ---: | ---: |
| Base | 299/512 | 58.40% | 1.336 | 0.550 | 0.058 |
| Merged | 318/512 | 62.11% | 1.250 | 0.516 | 0.045 |

Email improved from 6 to 12 correct and memo from 21 to 25. Forms
declined from 27 to 24, letters from 24 to 23 and scientific publications
from 30 to 29. Each class had 32 examples. Earlier four-epoch scores used
different precision settings. This one-epoch result cannot isolate the
effect of precision or establish the best training duration.

The training window took 254.82 seconds and peaked at 10.32 GiB of
tracked memory. The previous and updated builds agreed on all 32 step
losses, all 35 captured tensor files and the 512 base outputs. Development
accuracy went from 84/128 to 85/128. The fresh merge preserved all 128
development decisions including eight with a margin at most 0.05. NLL
matched and maximum option probability drift was 4.45 × 10⁻¹⁶ or less.

## Regression checks

- Both the Tile and quantized kernel source checks passed. The CUDA
  standalone generator reproduced both changed program families. The
  architecture image contains SM75, SM80, SM89, SM90, SM100, SM110 and
  SM120 native code. A second SM89 build matched byte for byte.
- All 106 Tile tests and the native kernel ownership check passed.
  The direct CUDA comparison covered lengths 1, 64, 65, 128 and 131,
  guarded pointer tables, unused operands filled with NaNs and unchanged
  terminal state. The largest absolute difference from the tokenwise
  recurrence was 6.71 × 10⁻⁸.
- All 99 focused tests passed with `ANTFLY_REQUIRE_CUDA_TESTS=1`.
  The CPU-only GLiDE target passed 20 tests and skipped the external
  GLiDE prompt capture, which was unavailable. All 87 Python tests passed
  with the newly built merger.
- Each checkpoint passed all 17 tests in the separate Decider CUDA
  suite. The publisher text fixtures had three states, three questions
  and 679 tokens. In both the packed and three-chunk cases, there were
  zero decision flips. The largest absolute probability difference was
  0.006619 for Flash and 0.005856 for 27B. The forced split check compared
  every chunk with an independent request containing its own questions.

## Recurrent backward performance

This section documents the original eight-token schedule. For the
earlier 12-token measurements, see [compact BF16 training](#compact-bf16-training).

On a Flash OCR epoch, Nsight Systems attributed 1.286 s to the value
adjoint and 1.014 s to the key adjoint across 432 launches each. The
synchronized training window was 4.728 s. The two kernels accounted for
49% of that window. At 1,461 tokens each stripe could hold only two
value heads. Replaying eight steps at a time from paired boundaries
reduces the scratch per head from 1,461 to 364 FP32 state matrices and
allows eleven heads per stripe. The forward output still comes from
the 64-token chunk solve. The new path is limited to SM121 BF16 decoder
training with expanded heads and at least 64 tokens.

### Kernel checks

CUDA events timed the prediction error and the value, key, query and
decay gradients together. Each entry is the median of five
calls after a warmup on one GB10. The shipping PTX produced bit-identical
prediction errors and gradients on every input below.

| Tokens | Heads | Original ms | Replay ms |
| ---: | ---: | ---: | ---: |
| 64 | 3 | 0.197 | 0.089 |
| 65 | 7 | 0.467 | 0.194 |
| 217 | 32 | 7.727 | 3.158 |
| 1,461 | 32 | 94.402 | 26.472 |
| 1,461 | 48 | 142.038 | 40.123 |
| 4,097 | 7 | 107.211 | 17.502 |

The interval experiment on 1,461 tokens with 32 heads took 24.80,
28.55 and 31.35 ms for 8, 16 and 32 steps, respectively. A blocked
checkpoint layout took 26.99 ms at eight steps and 30.69 ms at sixteen.
A twelve-step blocked variant took 26.27 ms. These were separate
prototype runs. The eight-step row-major variant uses 40 registers per
thread in both kernels, no spills and 384 bytes of shared memory for
replay. The standalone PTX grew from 682,211 to 739,152 bytes.
All 27 previous SM121 programs retained their instructions and resources.
The two new entries use the existing Zig/Tile gated delta family.

From `zig/pkg/inference`, run `python3 scripts/glide/check_cuda_delta_training.py`
to check autograd, compare both adjoints bit for bit, and test partial
stripes, a final tile of length one, scratch guards and zero update gates.

### Six-update vision LoRA comparison

Use the [shared BF16 settings](../../../zig/pkg/inference/scripts/glide/DECIDER.md#shared-bf16-multimodal-forward)
with `decider_images_train.jsonl` and `decider_images_eval.jsonl` under
`testdata/finetune/glide`. Set rank 2, alpha 4, learning rate 0.0001,
teacher weight 0, two epochs and three decisions per batch. Target the
last visual MLP output projection. Supply the native initial factors
from a separate trajectory capture to the PyTorch trainer with
`--initial`. Omit `vision_precision` in that trainer's job and use a fresh
output directory per run. Disable trajectory capture and activation
caching for the comparison.

Set `ANTFLY_TRAIN_WINDOW=1` on both trainers. The timed window includes
forward, backward and AdamW for 14 decisions, excluding model loading,
initial and final scoring and export. Native training uses prepared inputs.
The PyTorch script re-encodes each request, checks its digest, and runs
the factor optimizer on CPU. Its `peak_bytes` reports PyTorch's peak
allocation through the last update. Use NVML to compare whole processes.

The PyTorch reference uses the publisher model, PyTorch 2.13.0+cu130,
Transformers 5.22.1, deterministic algorithms and checkpointed decoder
blocks. The fused configuration adds Flash Linear Attention 0.5.2 for
the gated delta rule and causal-conv1d 1.7.0 for the temporal convolution.
Check the log for fallback warnings and warm the Triton cache first.
The benchmark staged weight uploads through pinned memory outside the
training window. All timings come from fresh processes on a shared Linux
aarch64 host with a single GB10.

| Checkpoint | Native before | Native replay | Time saved | PyTorch reference | PyTorch fused |
| --- | ---: | ---: | ---: | ---: | ---: |
| Flash | 9.37 s | 5.86 s | 37.5% | 9.49 s | 4.03 s |
| 27B | 35.24 s | 24.61 s | 30.2% | 36.77 s | 15.88 s |

Each cell averages two processes except for native 27B replay, which
has one observation. The 27B baseline runs took 37.01 s and 33.48 s.
The PyTorch columns reuse the earlier GB10 comparison. A separate
check of the new PyTorch timer reproduced the
fused reports and adapter files exactly in 4.16 s and 17.33 s. Other CPU
jobs were active, with substantial host memory pressure during the 27B
runs. We excluded timings with another GPU compute process in any NVML
sample. The first Flash PyTorch reference run lacked NVML sampling.
We excluded a 22.73 s 27B replay run because another compute process
appeared in 754 of 3,606 NVML samples.
Treat the 27B speedup as preliminary. For example, the earlier
native 27B baseline took 32.80 s. Loading its weights alone can take over
100 s and falls outside the comparison.

At 50 ms sampling intervals, the largest process peaks before and after
were 11.37 and 11.44 GiB on Flash, 53.42 and 53.43 GiB on 27B. The fused
PyTorch peaks were 9.87 and 51.15 GiB. Dropping decoder checkpointing
on Flash gave PyTorch 3.51 s at 17.35 GiB. On native Flash, enabling
1 GiB of activation caching gave 5.80 s at 11.71 GiB. A 4 GiB budget
gave 5.54 s at 14.74 GiB. Both cache settings preserved the uncached
losses and adapter bytes. Caching remains off by default.

The eight-token schedule took 1.46× the fused checkpointed time on
Flash and 1.55× on 27B. In the three-update Flash profile, the new boundary and replay
kernels took 0.671 s over 192 launches. The old prediction error and
two adjoints took 2.406 s over 912 launches. The profiled window fell
from 4.728 s to 3.005 s. Five separate widening, packing and rounding
kernels still used 0.361 s in that window. These timings motivated the
[compact BF16 path](#compact-bf16-training).

The [individual measurements and profiler totals](../../../zig/pkg/inference/scripts/glide/cuda-gb10-decider-delta-replay.json)
include the PTX hashes and the separate regression runs. The regression
peaks use native allocation tracking. A second GPU process overlapped
the 27B all-layer regression, which contributed no timings.

Repeating the seven vision jobs with replay preserved all 32 step
losses, final scores and all 53 safetensors files byte for byte.
That includes the gradient captures and adapters. All timed trainers got both evaluation decisions right. The
two examples do not establish a quality ranking, and the native and
PyTorch losses differ.

## Compact BF16 training

This section records the earlier implementation with the 12-token replay
kernel. See [decoder checkpoints and document training](#decoder-checkpoints-and-document-training)
for the subsequent checkpoint measurements.

These runs use the same six-update fixture and optimizer settings as
[the earlier comparison](#six-update-vision-lora-comparison).
Each epoch contains two image requests with three decisions in total
and two text requests with four decisions in total. The batch boundary
splits a text request. All trainers run in fresh processes on one GB10.
For each process we synchronize around the entire loop and sample
peak process memory through exit at 50 ms intervals with NVML. We exclude timings if any
sample shows a second compute process. Sampling can miss short spikes.
Other CPU jobs and varying memory pressure affect the measurements,
especially on the 27B checkpoint. They are short training runs with
warm compiler caches. They exclude model loading, initial and final
scoring, and adapter export.

We compare with the publisher graph using Flash Linear Attention 0.5.2
and causal-conv1d 1.7.0. The repository's deterministic PyTorch trainer
uses decoder checkpointing. For the uncheckpointed comparison, omit
the decoder checkpoint wrapper with `--no-decoder-checkpointing`.
Both start from the same archived factors and retain the publisher
trainer's input validation and optimizer. The updated native trainer
verifies input digests and reuses per-marker losses and correct counts
for text-only training examples. Vision LoRA cannot affect those
decisions. They retain their positions in the batch and its denominator.

The original uncheckpointed runs skipped the wrapper in a local copy.
As a separate check we reran Flash with the CLI in both modes. The
reports and adapters reproduced each mode byte for byte. The extra
runs took 4.12 s with checkpointing and 4.41 s without it. The order
reversed in this pair, which illustrates the timing variation on this
host. We exclude both CLI checks from the means below.

| Model | Trainer | Runs | Six updates | Peak process memory |
| --- | --- | ---: | ---: | ---: |
| Flash | Native previous | 2 | 5.87 s | 11.44 GiB |
| Flash | Native default | 3 | 4.12 s | 10.90 GiB |
| Flash | Native high memory | 3 | 3.11 s | 17.94 GiB |
| Flash | Fused PyTorch with checkpointing | 3 | 4.38 s | 9.87 GiB |
| Flash | Fused PyTorch without checkpointing | 3 | 3.88 s | 17.35 GiB |
| 27B | Native previous | 1 | 22.44 s | 53.43 GiB |
| 27B | Native default | 1 | 18.34 s | 53.33 GiB |
| 27B | Native high memory | 2 | 12.59 s | 72.98 GiB |
| 27B | Fused PyTorch with checkpointing | 2 | 16.33 s | 51.15 GiB |
| 27B | Fused PyTorch without checkpointing | 2 | 21.17 s | 75.97 GiB |

At the default memory settings, Flash took 29.9% less time and 27B
took 18.3% less time than the preceding native implementation. The
fastest fused PyTorch settings still beat these defaults by 0.24 s
and 2.01 s, respectively.

With larger budgets the native trainer used **19.8% less time on
Flash** and **22.9% less time on 27B** than the fastest measured
fused PyTorch configuration for each model. Peak process memory
increased by 0.60 GiB and 21.83 GiB, respectively, relative to those
PyTorch configurations. The high-memory jobs reused nine image
prefixes each and saved 128 decoder block visits on Flash and 256
on 27B. Prefix hits include scoring. For each of the old and new 27B defaults
we have a single uncontended timing. Treat the 27B comparison as
preliminary.

The table reports arithmetic means and maximum sampled memory. The
[raw timings, memory readings, profiles and correctness checks](../../../zig/pkg/inference/scripts/glide/cuda-gb10-decider-compact-training.json)
include individual runs, omitted timings, PTX hashes and the intermediate
implementation. Two high-memory 27B attempts overlapped another
compute process for at least one sample, including one overlap during
the Python test sweep. Neither contributes to the means.

The earlier fused PyTorch Flash means were 4.03 s with
checkpointing and 3.51 s without. In this run, the high-memory native
Flash configuration was faster than either earlier mean. The small
difference between native defaults and checkpointed PyTorch falls
within the variation across these short experiments.

For a smaller Flash allocation, a 128 MiB activation budget with an
8 GiB temporary pool averaged 3.54 s at 13.18 GiB in two runs. With
a 4 GiB pool it took 3.54 s at 13.03 GiB in one run. A 4 GiB budget
for each took 3.43 s at 16.20 GiB in one run. These limits allow
different amounts of activation reuse and allocator headroom.

All seven original regression jobs preserved 32 step losses, final
scores and 53 tensor files byte for byte. We also repeated the twelve
Flash OCR updates with both budgets at 8192 MiB and the split request
with a 128 MiB activation cache. The saved factors, gradients and
logits matched the uncached runs. The 27B OCR regression overlapped
another GPU process and contributes no timing. The 101 focused CUDA tests passed
on GB10, including the checks skipped by the build sandbox. The
88 Python tests passed with the newly built native merger. The
generated PTX reproduced byte for byte. PyTorch and native produced
different losses. Both scored two of two evaluation questions correctly.
These examples cannot establish a model quality ranking.

### Native configurations

Keep the [shared BF16 options](../../../zig/pkg/inference/scripts/glide/DECIDER.md#shared-bf16-multimodal-forward)
and use `ANTFLY_TRAIN_WINDOW=1`. For the default comparison, omit both
`vision_cache_mib` in the job and `ANTFLY_INFERENCE_CUDA_TEMP_CACHE_MB`
in the environment. The first controls extra saved activations. The
second bounds the idle GPU allocation pool. These are separate limits.
They do not cap process memory.

For the high-memory runs, set both values to 8192 for Flash or 24576
for 27B. The native trainer can retain the frozen image prefix from
initial scoring. That work falls outside the measured window and the
PyTorch trainer recomputes it. The remaining activation budget keeps
decoder inputs only until their own backward pass. This comparison
measures the trainers as configured on repeated data. The advantage
from image reuse depends on the first adapted layer and on how many
images fit. It cannot be extrapolated to adapting every encoder block,
cold-start latency or a single pass over unseen images.

### What changed

For the SM121 BF16 decoder, two MLP branches and their gradients stay
in BF16 storage between cuBLAS projections. The shared Zig/Tile pair
kernel preserves the rounding of the SiLU activation and its incoming
gradient. Residual sums round in the same launch. Backward now reuses
read-only mixer projections and the rounded recurrent output within
each replayed block, skipping a second set of triangular solves.
A retained block can supply the same tensors from its original forward.

This version of the D128 backward schedule scanned four adjacent channels per warp.
One warp reconstructs a key row over twelve steps, preserving the
original order of all five XOR reduction stages and both final folds.
At 1,461 tokens the paired state count drops from 364 to 242 matrices
per head. A 256 MiB stripe can process 16 heads instead of 11.

The table compares the generated PTX against the previous eight-token
schedule. CUDA events measured the median of five calls after warmup.
The prediction error and every gradient matched bit for bit, including
zero update gates and partial stripes.

| Tokens | Heads | Previous ms | Updated ms |
| ---: | ---: | ---: | ---: |
| 64 | 3 | 0.090 | 0.069 |
| 65 | 7 | 0.198 | 0.110 |
| 72 | 5 | 0.169 | 0.099 |
| 73 | 7 | 0.220 | 0.125 |
| 217 | 32 | 3.159 | 1.952 |
| 1,461 | 32 | 25.222 | 12.684 |
| 1,461 | 48 | 38.358 | 18.977 |
| 4,097 | 7 | 17.149 | 13.244 |

We swept intervals of 4, 6, 8, 10, 12, 14, 16, 20, 24 and 32 tokens.
Twelve ran fastest for 32 and 48 heads at 1,461 tokens. Four channels
with the previous block reduction took 19.27 ms for 32 heads. The
single-warp version at eight steps took 16.67 ms. A four-channel
interleaved scratch layout initially accessed memory out of bounds in the
prototype. Correcting the stride gave 16.65 ms. We kept the simpler
row-major layout. The new scan and replay use 48 and 80 registers
per thread on SM121, respectively, without spills or block barriers.
The new pair and add kernels use 20 and 12 registers. The other 27
entries retained their native instructions and resource counts.

With the previous kernels, increasing the temporary pool limit to
8 GiB for an 8 GiB Flash activation cache cut the observed window from
5.49 s to 4.65 s and raised peak process memory from 16.27 to 19.37 GiB.
With the packed MLP, mixer reuse and text caching but still using
eight-token replay, the same high-memory configuration took 3.81 s
at 17.99 GiB. These individual observations separate allocator effects
from the additional gains of the new recurrent schedule.

### Flash profile

For three updates under Nsight Systems 2025.3.2, we selected the pair
of synchronization calls whose separation matched the trainer timer
within 4 μs. The rows below give sums of GPU durations inside the
window. The last row uses elapsed wall time. These are separate runs
from the six-update comparison.

| Measurement | Previous default | Updated default | Updated high memory |
| --- | ---: | ---: | ---: |
| Recurrent boundary and replay kernels | 671 ms | 364 ms | 355 ms |
| Five explicit conversion kernels | 361 ms | 207 ms | 113 ms |
| Activation products | 102 ms | 64 ms | 44 ms |
| Batched triangular solves | 99 ms | 63 ms | 33 ms |
| Total kernel launches | 36,821 | 23,294 | 12,447 |
| Training window | 3.005 s | 2.190 s | 1.634 s |

At the default settings, the selected matrix multiplication kernels
took 666 ms and recurrent backward still took 364 ms. The 207 ms of
remaining conversions includes widened inputs to non-MLP operations.
The fastest native configuration uses additional memory to eliminate
more computation. The default budgets remain unchanged.

## Decoder checkpoints and document training

This comparison predates [short-sequence decoder replay](#short-sequence-decoder-replay).
It is the native baseline for the updated document timings.

The experimental SM121 BF16 decoder uses two packed checkpoints per
block. It keeps the block input and the residual after the mixer.
Together they occupy four bytes per hidden element, the size of the
previous FP32 input. The initial embedding stays at its original
precision. Backward recomputes the two MLP projections and calls the
mixer adjoint without rerunning the whole mixer forward. The shared
graph planner also retains its full recompute and full retention
schedules. See [CUDA training](../../../zig/pkg/inference/scripts/glide/CUDA.md)
for the rounding and lifetime rules.

### Default budgets

We repeated the [six-update comparison](#six-update-vision-lora-comparison)
using the [same sampling protocol](#compact-bf16-training). Native
defaults here mean the shared BF16 flags enabled, `vision_cache_mib`
zero and no overrides for the temporary allocator. The normal precision
defaults are unchanged. Both PyTorch modes use the deterministic
publisher model with Flash Linear Attention and causal-conv1d.
The table uses arithmetic means, medians and maximum sampled process
memory. Each timing covers one synchronized optimizer loop in a fresh
process with warm compiler caches. NVML samples cover the process
through exit. We excluded any run sharing the GPU at a sample.

| Model | Trainer | Runs | Mean | Median | Peak process memory |
| --- | --- | ---: | ---: | ---: | ---: |
| Flash | Previous native | 2 | 4.05 s | 4.05 s | 10.90 GiB |
| Flash | Native default | 5 | 3.72 s | 3.70 s | 10.51 GiB |
| Flash | Fused PyTorch with checkpointing | 5 | 4.00 s | 4.01 s | 9.87 GiB |
| Flash | Fused PyTorch without checkpointing | 5 | 3.98 s | 3.67 s | 17.35 GiB |
| 27B | Previous native | 1 | 16.57 s | 16.57 s | 53.33 GiB |
| 27B | Native default | 3 | 13.82 s | 14.01 s | 52.43 GiB |
| 27B | Fused PyTorch with checkpointing | 3 | 16.52 s | 16.27 s | 51.15 GiB |
| 27B | Fused PyTorch without checkpointing | 3 | 15.43 s | 14.77 s | 75.97 GiB |

Relative to the previous native build, the default reduced mean
time by 8.3% on Flash and 16.6% on 27B. Against checkpointed PyTorch,
the reductions were 7.2% and 16.3%, with 0.64 and 1.27 GiB more
sampled memory. On Flash, one 5.16 s PyTorch run without checkpointing
pulled up its mean. Its median beat native by 0.03 s. Treat that
comparison as a tie. On 27B, native took 10.4% less time on average
than uncheckpointed PyTorch and used 23.55 GiB less memory.

The previous native build (`cd890be097`) used the 12-token recurrence
and compact MLP kernels. Its 27B default was measured once. CPU activity and
shared memory pressure varied between runs. In particular, the new
uncheckpointed PyTorch timings on 27B were substantially faster than
the historical measurements above. Mixed text and image training allows native reuse of
constant text-only results. That advantage depends on the workload.

### Activation memory

The additional activation budget pays for optional tensors. It excludes
the ordinary decoder checkpoints, temporary buffers, weights and
allocator overhead. The full-cache jobs keep the same decoder visits
and obtain nine image prefix hits including scoring. The largest
request has 1,461 tokens. The payloads include frozen image prefixes.

| Model | Saved block visits | Previous budget charge | Previous estimated payload | Packed payload |
| --- | ---: | ---: | ---: | ---: |
| Flash | 128 | 6.27 GiB | 4.67 GiB | 2.92 GiB |
| 27B | 256 | 21.10 GiB | 15.03 GiB | 9.67 GiB |

The old charge counted both pre-gate projections at four bytes each
even when they already used two. To estimate the old payload, subtract
`4 × tokens × layers × intermediate_size` bytes from that charge.
For 27B this leaves an estimated **5.36 GiB** of optional tensor
savings. The 54.2% reduction in budget charge includes the accounting
correction. Process peaks also depend on temporary buffer reuse and
how long grouped allocations remain live.

| Model | Activation budget | Temporary pool | Runs | Mean | Peak process memory |
| --- | ---: | ---: | ---: | ---: | ---: |
| Flash | 3 GiB | 4 GiB | 3 | 2.96 s | 15.99 GiB |
| 27B | 10 GiB | 4 GiB | 2 | 13.91 s | 64.96 GiB |
| 27B | 10 GiB | 8 GiB | 2 | 13.85 s | 66.54 GiB |

For these runs, set `vision_cache_mib` and
`ANTFLY_INFERENCE_CUDA_TEMP_CACHE_MB` in MiB, multiplying each GiB
value above by 1024. The previous 27B experiment used 24 GiB for
each budget and peaked at 72.98 GiB in 12.59 s. Using 10 GiB and
8 GiB reduced that peak by 6.44 GiB while also changing the
allocator budget. The two 8 GiB pool runs varied from 12.62 to 15.07 s.
There is no clear timing advantage over the 13.82 s native default
for that setting. Prefer the default for 27B on this workload.

### Sustained vision LoRA

Use the [fixed document split](#repeating-the-document-experiment)
and point both trainers at its training and development JSONL files.
We verified that the 512 training pages, 128 development pages and
512 test pages all have distinct image digests. There are
32 training pages and eight development pages per class. This run
uses only the training and development sets. Train the last encoder
MLP output projection for one epoch with rank 4, alpha 4, learning
rate 0.0002, teacher weight zero and 16 decisions per update. Use
the training graph for evaluation, no trajectory capture and no
activation cache. Pass the matching native initial factors to PyTorch.
Set `ANTFLY_TRAIN_WINDOW=1` on both. The 32 updates include processing
512 distinct image requests, with no text-only reuse. Model loading,
before/after scoring and export fall outside this window.

| Model | Trainer | 32 updates | Pages/s | Peak process memory | Dev correct / 128 | Dev NLL |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Flash | Native previous | 151.18 s | 3.39 | 9.18 GiB | 84 → 85 | 1.188 → 1.103 |
| Flash | Native | 145.48 s | 3.52 | 9.11 GiB | 84 → 85 | 1.188 → 1.103 |
| Flash | PyTorch checkpointed | 134.84 s | 3.80 | 9.04 GiB | 84 → 85 | 1.188 → 1.103 |
| Flash | PyTorch | 104.88 s | 4.88 | 10.44 GiB | 84 → 85 | 1.188 → 1.103 |
| 27B | Native | 650.16 s | 0.79 | 49.58 GiB | 78 → 83 | 1.235 → 1.184 |
| 27B | PyTorch checkpointed | 629.85 s | 0.81 | 49.30 GiB | 79 → 82 | 1.234 → 1.180 |

Each row is one full run. Flash matched all 32 losses, the train
and development scores and the adapter bytes of the previous native
build. The two PyTorch modes also produced identical Flash adapters
to each other. The two trainers differ numerically. Both native runs
finished with finite losses, zero image prefix hits and no optional
decoder blocks. Their sampled peaks remained stable after the first
update. The raw results include peak memory by quarter of each
native process lifetime, including scoring. Only the checkpointed
PyTorch mode was used for the 27B document comparison.

On the image-only task native took 7.9% longer than checkpointed
PyTorch on Flash and 3.2% longer on 27B. Both models used slightly
more process memory than checkpointed PyTorch. A single epoch on one
fixed split measures throughput and training stability.
The one-page Flash and five-page 27B development gains are descriptive.
See the separate [held-out test](#results-for-the-fixed-split) for
the earlier merged-model experiment.

### Engineering checks

A separate three-update Flash trace shows how the checkpoint layout
affects the allocator. The middle build stored packed tensors
individually. The final build groups up to eight blocks per allocation
and retains the input to the first adapted visual projection when its
gradient alone is needed. It also limits default buffer reuse to
twice the request size. These changes were measured together.

| Implementation | Training window | GPU kernel launches | Conversion launches | Device allocations |
| --- | ---: | ---: | ---: | ---: |
| Previous | 2.190 s | 23,294 | 3,678 | 64 |
| Individual packed tensors | 2.099 s | 22,127 | 2,944 | 150 |
| Grouped checkpoints | 1.986 s | 21,809 | 2,872 | 38 |

The traces use Nsight Systems and count `cuMemAlloc_v2` calls between
the training synchronizations. These instrumented times are separate
from the comparison above. The [individual results](../../../zig/pkg/inference/scripts/glide/cuda-gb10-decider-checkpoints.json)
include the traces by kernel group, temporary buffer experiments,
digest checks, memory samples summarized by process and excluded runs.

The shared Tile generator produced the packed addition and vector
RMS variants. Regenerating the standalone PTX reproduced the embedded
bytes. All 31 previous SM121 entries retained their instructions and
resource usage. The two new entries used 16 and 40 registers with
no spills. Thirty device checks compared packed and widened storage
bit for bit, including BF16 rounding ties and RMS backward. The RMS
checks also compared against a float64 reference with absolute
tolerance 0.00001 and relative tolerance 0.0041.

All 196 graph tests, 102 focused CUDA tests on GB10 and 88 Python
tests passed. Tile checks and kernel ownership checks passed. The
regressions exercise full and partial allocation groups, including
the eight-block case that overflowed a narrow counter during
development. Seven captured jobs reproduced all 32 step losses,
final scores and 53 tensor files byte for byte. Repeating Flash
OCR with 3072 MiB and the split request with 128 MiB of activation
storage reproduced their uncached captures as well.

## Short-sequence decoder replay

These timings predate the [mixed-length policy](#mixed-text-and-image-requests)
and the change in frozen feature storage. The uniform document
workload with a zero activation budget still uses this schedule.

The shared CUDA BF16 decoder uses the spare capacity of a 256 MiB
recurrent replay stripe on SM121. It reserves space for all state and
adjoint boundaries first, then keeps rounded recurrent outputs and
pairs of MLP projections that fit. These are request-local checkpoints.
They do not survive an optimizer step. The optional activation cache
remains at zero for all default runs. Short sequences can use more
process memory than before. The stripe limit covers tensor payload,
excluding the allocator's idle buffers and any extra capacity in a
reused allocation.

For a 275-token Flash page the 22 internal boundaries across 32 heads
require 88 MiB. The remaining 168 MiB holds all 24 BF16 recurrent
outputs and 12 pairs of MLP projections (167.58 MiB combined).
A sequence below 64 tokens or a scan that requires more than one
stripe retains the previous replay schedule. A request that already
uses a positive activation budget reserves replay space only for the
blocks outside the cached suffix.

### Full document epoch

We repeated [the document protocol](#sustained-vision-lora) on the same
512 distinct RVL-CDIP training pages and 128 development pages. One
epoch updates the last vision MLP output projection 32 times. The
table shows one uncontended training window for each configuration.
All runs used the same initial factors per model. Process memory was
sampled through exit. Times exclude loading, scoring before and after
training, and export. The previous native trainer was `49322eb7e2`.
Only the checkpointed PyTorch mode was rerun for this comparison.

| Model | Trainer | Time | Pages/s | Peak process memory | Dev correct / 128 | Dev NLL |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Flash | Previous native | 145.48 s | 3.52 | 9.11 GiB | 84 → 85 | 1.188 → 1.103 |
| Flash | Native | 131.51 s | 3.89 | 9.33 GiB | 84 → 85 | 1.188 → 1.103 |
| Flash | Fused PyTorch with checkpointing | 135.16 s | 3.79 | 9.04 GiB | 84 → 85 | 1.188 → 1.103 |
| Flash | Fused PyTorch without checkpointing (prior run) | 104.88 s | 4.88 | 10.44 GiB | 84 → 85 | 1.188 → 1.103 |
| 27B | Previous native | 650.16 s | 0.79 | 49.58 GiB | 78 → 83 | 1.235 → 1.184 |
| 27B | Native | 615.66 s | 0.83 | 49.79 GiB | 78 → 83 | 1.235 → 1.184 |
| 27B | Fused PyTorch with checkpointing | 624.63 s | 0.82 | 49.30 GiB | 79 → 82 | 1.234 → 1.180 |

Native training took 9.6% less time on Flash and 5.3% less on 27B
than the preceding native measurements. Peak process memory rose by
0.21 GiB on each. The maximum checkpoint payload within the replay
budget was 167.58 MiB on Flash and 122.46 MiB on 27B. The initial
scoring phase used less memory. Peak usage in the last three quarters
of each process lifetime remained flat.

Native took 2.7% less time on Flash and 1.4% less on 27B than the
fresh checkpointed PyTorch runs. It used an additional 0.28 and
0.49 GiB respectively. Treat this as near parity given the small
differences and single observations. Without checkpointing the earlier
Flash PyTorch run was faster at 104.88 s and used 10.44 GiB.
The [subsequent comparison](#one-epoch-of-image-only-training) adds
an uncheckpointed 27B measurement on this split.

The updated native trainer reproduced every step loss, all training
and development metrics and the exported adapter bytes from its
previous build on each model. The PyTorch runs separately matched
their previous PyTorch results. The two implementations still differ
numerically. This checks training stability on one fixed epoch. See
[the held-out experiment](#results-for-the-fixed-split) for earlier
merged-model quality results.

### Six mixed updates

The [mixed text and image fixture](#six-update-vision-lora-comparison)
also exercises longer sequences. The rows below report arithmetic
means, medians and maximum sampled process memory. The PyTorch rows
come from the [preceding comparison](#default-budgets) with the same
training configuration.

| Model | Trainer | Runs | Mean | Median | Peak process memory |
| --- | --- | ---: | ---: | ---: | ---: |
| Flash | Previous native | 5 | 3.72 s | 3.70 s | 10.51 GiB |
| Flash | Native | 5 | 3.67 s | 3.67 s | 10.63 GiB |
| Flash | Fused PyTorch with checkpointing | 5 | 4.00 s | 4.01 s | 9.87 GiB |
| Flash | Fused PyTorch without checkpointing | 5 | 3.98 s | 3.67 s | 17.35 GiB |
| 27B | Previous native | 3 | 13.82 s | 14.01 s | 52.43 GiB |
| 27B | Native | 3 | 14.77 s | 14.52 s | 52.52 GiB |
| 27B | Fused PyTorch with checkpointing | 3 | 16.52 s | 16.27 s | 51.15 GiB |
| 27B | Fused PyTorch without checkpointing | 3 | 15.43 s | 14.77 s | 75.97 GiB |

The 27B mixed result warrants further investigation. The main mean
rose from 13.82 s to 14.77 s. Two additional pairs in reverse order
also favored the previous binary. Previous then updated took 15.68 s
and 17.79 s. Updated then previous took 14.37 s and 13.87 s. Their
respective means were 14.77 s for the previous binary and 16.08 s
for the updated one. During these controls host swap approached
capacity. Process memory increased by 0.10 GiB on 27B. The timings
suggest a possible regression and do not isolate its cause.

An additional six-epoch control required at least 88 GiB of available
host memory at launch. A second GPU process overlapped the baseline
after launch. We excluded it and the updated trial timed out waiting
for resources. We repeated these controls on an idle GPU in the
[follow-up comparison](#27b-mixed-length-regression-check).

### Profile and regression coverage

Nsight Systems traced one update on the first 16 training pages. The
pilot and the traces used the first development page for evaluation.
No profiled times enter the tables above.

| Flash | Window | All kernel launches | Triangular solves | Matrix kernel launches |
| --- | ---: | ---: | ---: | ---: |
| Previous | 4.693 s | 95,051 | 3,840 | 33,906 |
| Updated | 4.254 s | 75,085 | 1,920 | 23,154 |

Reusing the rounded recurrent output eliminates the second round of
triangular solves. The state and adjoint scans still run. Boundary
and replay kernels together took 0.907 s in the updated trace. Two
uninstrumented pilot trials averaged 4.17 s, down from 4.58 s.

All 104 focused CUDA tests passed on GB10. The 88 Python tests, Tile
checks and kernel ownership checks passed. Tests cover the last
single-stripe length and the first multi-stripe length, sub-chunk
inputs, MLP pair accounting and restoration of allocator settings on
failure. Seven baseline capture jobs and two cached variants matched
46 step losses, final scores and 73 tensor files byte for byte.
[Raw results and profiles](../../../zig/pkg/inference/scripts/glide/cuda-gb10-decider-sustained-vision.json)
include per-run replay payload, sampled peaks, optimizer trajectories
and adapter digests.

## Frozen vision features and mixed-length training

The compact SM121 BF16 path now stores the frozen encoder output at
its published precision. Each element occupies two bytes. A hit
widens the cached value into the current request. The FP32 path
still transfers ownership of its original tensor. Only training
images with a frozen prefix qualify. A zero budget remains the default.

### Two epochs with three vision targets

We trained the last encoder block's attention QKV and MLP output
together with the merger output. We took the first four training
pages and two development pages per class from the same RVL-CDIP
manifests as the [full document epoch](#full-document-epoch).
Each job ran eight rank-4 updates over 64 pages twice, with alpha 4,
learning rate 0.0002, batch size 16 and no teacher.

| Model | Frozen features for 64 pages | Hits | Saved decoder visits | Development NLL | Correct out of 32 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Flash | 40 MiB | 192 | 128 | 0.7928 → 0.7856 | 24 → 24 |
| 27B | 45 MiB | 192 | 0 | 0.7840 → 0.7756 | 25 → 25 |

For each model the 64 MiB run matched its zero-budget control on
all eight losses, training and validation metrics and 11 tensor
files byte for byte. These include the initial factors, eight
per-update snapshots with dense and LoRA gradients, validation logits
and exported adapter. All six factors changed and all captured
values were finite. The 27B budget had room for every frozen prefix
but no whole decoder block. Each image was reused in both epochs
and in final scoring. These checks establish agreement between
native schedules. The unchanged accuracy on 32 pages gives limited
evidence about generalization.

A separate one-update Flash check on the first 16 pages exercised
partial admission. At 1 MiB the cache held one 640 KiB prefix and
served two hits. At 896 MiB it held all 16 in 10 MiB and retained
all 512 decoder visits. Both runs matched the zero-budget loss,
scores and adapter bytes.

### Full Flash cache on 512 pages

The 32-update, last-block MLP job with an 896 MiB cache matched
all losses, scores and exported adapter bytes from the earlier
uncached native run. Each page has 320 patches of width 1,024.
The frozen features took 320 MiB at two bytes per element, down
from 640 MiB at four bytes. That left room for the 559.40 MiB
decoder suffix. Peak optional payload was 879.40 MiB. The trainer
reported 1,024 prefix hits, 16,384 saved decoder visits (32 per page)
and zero additional replay checkpoints. Validation NLL fell from
1.1882 to 1.1026 and correct decisions rose from 84 to 85 out of 128.
The CUDA allocator tracked a 10.00 GiB peak. This excludes the
additional process memory captured by NVML in the timing tables.

### Mixed text and image requests

The short-sequence measurements above used each request's own
length. The new planner also reserves space for the longest
image-bearing request in the training split. A shorter request
may otherwise use space needed by a later, larger scan while
the temporary pool still retains the larger allocation. Text-only
rows and development examples do not affect the maximum.

This policy is conservative. Even one multi-stripe training example
disables the extra replay checkpoints across that job. Short uniform
jobs retain the earlier policy. The optional activation cache has
its own budget and can still retain decoder blocks.

On the six-update mixed 27B capture the extra replay payload fell
from 136.47 MiB to zero. The CUDA allocator peak returned from
52.31 to 52.22 GiB, a drop of 98.28 MiB. The analogous Flash
capture went from 178.01 MiB of extra checkpoints to zero.
All nine captures, including the 128 MiB split-request and 3 GiB
long-request variants, reproduced all 46 step losses, scores and
73 tensor files. The 3 GiB job retained the same 256 block visits
and saved 11.44 MiB of frozen storage.

The longer 27B comparison ran 18 updates over six epochs, batch size
three, rank two, alpha four and learning rate 0.0001. The updated
trainer reproduced all 18 losses, training and validation metrics
and exported adapter bytes from the pre-replay control. The CUDA
allocator peak matched that control at 52.22 GiB.

The GB10 was shared during this follow-up. We excluded shared
timings and NVML process peaks. The observed reduction in allocation
does not establish a speedup. See the [isolated comparisons](#isolated-training-comparisons)
for the subsequent mixed 27B controls and the 896 MiB Flash timing.

All 105 focused CUDA tests passed on hardware. The Python suite
passed all 89 tests with the native merger enabled. Tile and kernel
ownership checks passed. The [raw results](../../../zig/pkg/inference/scripts/glide/cuda-gb10-decider-prefix-reuse.json)
record budget charges, replay payloads, overlap counts, losses
and adapter digests.

## Isolated training comparisons

We repeated the mixed text and image test on an idle GB10 and
compared the document job with fused PyTorch without checkpointing.
The native default has a zero activation budget. Cached jobs use
the same BF16 training path and an explicit budget per GPU.

The PyTorch reference runs the publisher model with Flash Linear
Attention, fused causal convolution, BF16 and AdamW. We used
deterministic settings and tested both non-reentrant decoder
checkpointing and the same model without checkpointing. Both
trainers used the same data, initial factors, last vision block MLP
output, alpha 4, no teacher and no trajectory capture.

Use the [native options](#native-configurations) with the budgets
below and set `ANTFLY_TRAIN_WINDOW=1` for both implementations.
Use `--initial` with the native initial factors from a separate
capture, omit native precision and cache fields in the PyTorch job,
and add `--no-decoder-checkpointing` for the uncheckpointed run.

Time covers synchronized forward, backward and AdamW updates.
The native trainer scores the training split before the timed loop
and fills any optional image cache then. PyTorch does not perform
this extra training-set scoring pass. The times exclude loading,
scoring, cache population and export. Peak memory
is the maximum NVML process reading from launch through exit, sampled
every 50 ms. We excluded one 27B cached mixed run with 569 overlapping
samples and reran it. Every retained run had zero overlapping samples.

### Mixed requests across six epochs

Two fresh processes per configuration each ran 18 rank-2 updates,
batch size three, learning rate 0.0001. We used
[training](../../../zig/pkg/inference/testdata/finetune/glide/decider_images_train.jsonl)
and [evaluation](../../../zig/pkg/inference/testdata/finetune/glide/decider_images_eval.jsonl)
fixtures from the repository. The training split has seven decisions including text-only rows, OCR and questions split
across updates. Native reuses the scores of text-only decisions
after checking the input digest. The reference recomputes these
scores. The table gives mean time and the largest process
peak. Cached runs set a 4 GiB temporary pool in addition to the
listed activation budget. Other runs use default temporary settings.

| Model | Trainer | Time | Process peak | Run times (s) |
| --- | --- | ---: | ---: | ---: |
| Flash | Native default | 10.86 s | 10.51 GiB | 10.85, 10.87 |
| Flash | Native, 3 GiB | 8.81 s | 15.99 GiB | 8.76, 8.86 |
| Flash | PyTorch, checkpointed | 11.68 s | 9.87 GiB | 11.61, 11.76 |
| Flash | PyTorch, uncheckpointed | 10.16 s | 17.35 GiB | 10.11, 10.20 |
| 27B | Native default | 40.63 s | 52.43 GiB | 40.56, 40.69 |
| 27B | Native, 10 GiB | 36.37 s | 64.94 GiB | 34.62, 38.12 |
| 27B | PyTorch, checkpointed | 46.14 s | 51.15 GiB | 46.12, 46.16 |
| 27B | PyTorch, uncheckpointed | 47.28 s | 75.97 GiB | 50.38, 44.17 |

With the optional cache, the mixed Flash and 27B jobs took 13.3%
and 23.1% less time than uncheckpointed PyTorch. Their process peaks
were lower by 1.36 and 11.04 GiB respectively. The default 27B
trainer also finished faster and used less memory than uncheckpointed
PyTorch. The default Flash trainer took 6.9% longer. Checkpointed
PyTorch used less memory than any native configuration.

The 27B uncheckpointed PyTorch times differed by 6.22 seconds.
Even the faster run took longer than either 27B native configuration.
This small repeated fixture measures throughput, with only two
validation decisions. The document experiment below measures
training on distinct pages.

### 27B mixed-length regression check

We compared three native builds with no optional cache. We ran
the 18-update jobs in forward and reverse build order. For the
original six-update fixture we repeated that order, then ran three
more rotations so each build ran first, second and last. The
rotations ran consecutively with no PyTorch jobs between them.

| Native schedule | 18 updates, mean of 2 | 6 updates, mean of 5 | 6 updates, median | Process peak |
| --- | ---: | ---: | ---: | ---: |
| Before replay checkpoints | 40.61 s | 14.67 s | 13.61 s | 52.43 GiB |
| Per-request replay budget | 41.02 s | 14.65 s | 14.77 s | 52.52 GiB |
| Longest training scan reserved | 40.63 s | 14.92 s | 14.71 s | 52.43 GiB |

The current schedule restored the earlier process peak. The
18-update mean was within 0.05% of the pre-replay control. On six
updates the current mean was 1.7% higher and the median was 8.1%
higher. Host swap approached capacity during the final rotations.
Those three means alone were 15.45, 15.21 and 15.49 seconds in
table order. The short-run result remains inconclusive. All builds
produced identical losses, scores and adapter bytes at each length.

### One epoch of image-only training

Each job used the same 512 distinct RVL-CDIP training pages and
128 development pages, 32 updates, rank four, batch size 16 and
learning rate 0.0002. The two rows marked prior come from the
[previous document comparison](#full-document-epoch). The zero-budget
native schedule is unchanged for this uniform workload. All other
rows are new. Each row represents a single observation.

| Model | Trainer | Time | Process peak | Dev correct / 128 | Dev NLL |
| --- | --- | ---: | ---: | ---: | ---: |
| Flash | Native default | 130.75 s | 9.33 GiB | 84 → 85 | 1.188 → 1.103 |
| Flash | Native, 896 MiB | 112.82 s | 10.24 GiB | 84 → 85 | 1.188 → 1.103 |
| Flash | PyTorch, checkpointed | 136.06 s | 9.04 GiB | 84 → 85 | 1.188 → 1.103 |
| Flash | PyTorch, uncheckpointed | 104.00 s | 10.44 GiB | 84 → 85 | 1.188 → 1.103 |
| 27B | Native default (prior) | 615.66 s | 49.79 GiB | 78 → 83 | 1.235 → 1.184 |
| 27B | Native, 2,304 MiB | 537.91 s | 52.21 GiB | 78 → 83 | 1.235 → 1.184 |
| 27B | PyTorch, checkpointed (prior) | 624.63 s | 49.30 GiB | 79 → 82 | 1.234 → 1.180 |
| 27B | PyTorch, uncheckpointed | 489.92 s | 54.04 GiB | 79 → 82 | 1.234 → 1.180 |

On Flash the cache reduced the update window by 13.7% against
the current default. On 27B the reduction was 12.6% against the
prior default. Both budgets covered every frozen prefix and decoder
visit. The cached trainers used 0.20 GiB less on Flash and 1.83 GiB
less on 27B than uncheckpointed PyTorch, while taking 8.5% and
9.8% longer. Checkpointed PyTorch had the smallest process peak.

End-to-end cost matters for one-epoch jobs. From writing the job
to collecting the result, the cached native and uncheckpointed
PyTorch runs took approximately 244 and 144 seconds on Flash and
1,096 and 619 seconds on 27B. These file timestamp estimates include
different scoring workloads and variable model loading. Native
scores 512 training pages before and after training in addition
to the two validation passes both trainers perform. The [single-pass runs](#single-pass-vision-training)
below include the encoder work in the update window.

All retained native configurations matched the corresponding
native control on every loss, initial and final scores and exported
adapter bytes. The two PyTorch modes matched each other on each
fixture. Native and PyTorch have distinct numerical trajectories.
The one-page difference on the 27B development set does not
establish a quality advantage. The [raw comparisons](../../../zig/pkg/inference/scripts/glide/cuda-gb10-decider-isolated-training.json)
include run timings, process peaks, overlap counts, budget charges,
input digests, step losses and adapter hashes.

## Single-pass vision training

To skip the initial and final scoring passes over the training split,
set `"vision_train_metrics": false` on a vision LoRA job. The default
remains true. Both settings score all 128 development pages twice
and record each optimizer loss. These runs use the same inputs,
initialization and 32-update schedule as [the previous document
epoch](#one-epoch-of-image-only-training). See [job settings](../../../zig/pkg/inference/scripts/glide/DECIDER.md#control-training-split-scoring)
and [raw measurements](../../../zig/pkg/inference/scripts/glide/cuda-gb10-decider-single-pass.json).

The cached rows allow 896 MiB for Flash and 2,304 MiB for 27B.
Scored jobs populate the frozen feature cache before timing the
updates. In a single pass over these 512 distinct pages no prefix
gets a second use. The cache holds decoder activations only. This
moves the encoder work inside the update window. Compare single-pass
jobs with PyTorch for matching scoring workloads.

Each row is one run. Process time includes startup, model loading,
training, scoring and export. Native load time is part of process
time. A dash indicates an unavailable measurement. The process peak
covers 50 ms NVML samples through exit. No retained sample showed
another GPU process. We excluded a 27B repeat with 1,626 overlapping
samples and stopped a second repeat after vLLM started sharing the
device. Flash PyTorch was rerun with the same timer.
The 27B PyTorch rows use the previous measurements.

| Model | Trainer | Updates | Process | Model load | Process peak |
| --- | --- | ---: | ---: | ---: | ---: |
| Flash | Default, scored | 125.88 s | 266.21 s | 11.40 s | 9.27 GiB |
| Flash | Zero budget, single pass | 126.65 s | 165.84 s | 10.93 s | 9.27 GiB |
| Flash | Cached, scored | 106.15 s | 237.84 s | 10.10 s | 10.04 GiB |
| Flash | Cached, single pass | 114.87 s | 163.48 s | 19.92 s | 9.71 GiB |
| Flash | Cached, single pass repeat | 115.42 s | 145.71 s | 1.64 s | 9.71 GiB |
| Flash | Fused PyTorch | 105.35 s | 143.50 s | — | 10.44 GiB |
| Flash | Fused PyTorch, checkpointed | 134.89 s | 168.83 s | — | 9.04 GiB |
| 27B | Zero budget, single pass | 605.87 s | 774.29 s | 58.78 s | 49.80 GiB |
| 27B | Cached, scored | 527.50 s | 1,134.16 s | 80.12 s | 52.01 GiB |
| 27B | Cached, single pass | 553.25 s | 786.10 s | 116.08 s | 51.55 GiB |
| 27B | Fused PyTorch (prior) | 489.92 s | 619.14 s | — | 54.04 GiB |
| 27B | Fused PyTorch, checkpointed (prior) | 624.63 s | — | — | 49.30 GiB |

At zero optional cache, single-pass native updates took 6.1% less
time on Flash and 3.0% less on 27B than checkpointed PyTorch.
Checkpointing still had the lowest process peak by 0.23 and 0.50 GiB,
respectively. With the larger budgets, native used less memory than
uncheckpointed PyTorch on both models. Uncheckpointed PyTorch ran
the fastest update loop. The older native cached, scored measurements
were 112.82 and 537.91 seconds. The corresponding reductions in
update time were 5.9% and 1.9% in these individual observations.

At zero budget on Flash, skipping both training scores saved 100.37
seconds of process time. In the cached runs, model loading accounted
for most of the difference between the two Flash single-pass timings.
The first cached 27B single-pass job ran under host memory pressure
and took 116.08 seconds to load. Only one clean run was available.
Other CPU processes shared the host during the sweep. These process
times describe the observed runs and include variable file cache and
host swap costs.

The native runs reproduced the archived step losses, available scores
and exact adapter bytes. Flash went from 84 to 85 correct and 27B from
78 to 83. Fused PyTorch finished at 85 and 82 respectively. The
trainers have different numerical trajectories. Separately, 12 native
regression jobs matched 66 losses and 102 tensor files, including
split requests, long prompts and adapting every vision block. With
one two-question image split across two updates, disabling scoring
still produced one prefix hit and reproduced all five captured files.

### Generated recurrence and projection memory

The shared Zig/Tile D128 program interleaves reductions for eight
channels per warp and uses a warp-uniform bounds check for full
12-token replay tiles. The original four products per lane and XOR
tree stay in order. Both generated kernels had zero spill loads and
stores at SM121. The table sums the separate median scan and replay
times from five rounds after warmup. CUDA events measured the
generated PTX against the previous four-channel build. Prediction
errors and all gradient outputs matched bitwise on the same inputs.

| Tokens | Heads per stripe | Before | Current |
| ---: | ---: | ---: | ---: |
| 275 | 32 | 2.3541 ms | 1.9388 ms |
| 275 | 48 | 3.4018 ms | 2.9065 ms |
| 217 | 32 | 1.9126 ms | 1.5976 ms |
| 1,461 | 16 | 6.1785 ms | 5.4511 ms |
| 73 | 7 | 0.1212 ms | 0.1232 ms |

Nsight Systems traced one cached Flash update over 16 pages twice
per build. Scan and replay took 925.2 and 921.1 ms before and
942.3 and 768.9 ms after the change across 768 launches per trace.
The variation in the traced runs makes isolated CUDA events and
unprofiled epochs more informative for speed.

The cached projection layout reserves only the selected 1 MiB
cuBLASLt bias workspace on this path. Decoder backward also delays
convolution gradient allocation and releases gate temporaries after
their last use. Both 16-page traces recorded 345 CUDA allocations
per update before the changes and 255 after. On the zero-budget
Flash pilot the peak of live allocations fell from 9,348.55 to
9,293.19 MiB. These allocation counts and live bytes exclude driver
overhead. The process peaks above include it.

## BF16 projections and model loading

These runs use the [single-pass document workload](#single-pass-vision-training)
and the [mixed text and image workload](#isolated-training-comparisons).
The [measurements](../../../zig/pkg/inference/scripts/glide/cuda-gb10-decider-projections.json)
include process timings, page residency, projection counts and adapter
digests. The PyTorch rows come from the earlier runs with Flash Linear
Attention and causal-conv1d. NVML sampled each new process every 20 ms
and the earlier processes every 50 ms. Other CPU jobs shared this host.

### Dense projection input gradients

CUDA events timed the BF16 input gradient with classic cuBLAS and
cuBLASLt. Each pair uses the same inputs. The table reports the
median ratio across three sweeps of 272, 275, 280 and 288 rows.
A separate test compared output bits against cuBLAS at every row
count in the selected ranges. All 145 cases matched.

| Input width | Output width | Rows selected | Tile | Pairs faster | Median time saved |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 2,560 | 8,192 | 257–320 | 128 × 208 | 12/12 | 7.4% |
| 2,560 | 9,216 | 257–320 | 128 × 208 | 11/12 | 6.0% |
| 17,408 | 5,120 | 272–288 | 128 × 128 | 12/12 | 5.5% |

The reverse 5,120 to 17,408 projection improved in only seven of
twelve pairs with the candidate tile. It stays on classic cuBLAS.
The percentages above apply only to the listed matrix products.

### Mapped checkpoint reads

A CPU experiment copied disjoint 256 MiB ranges from the 27B
checkpoint in 32 MiB windows. At most 1% of each range was resident
before the copy. With three ranges per configuration, median copy
time was 503.67 ms for one reader with `MADV_POPULATE_READ` and
138.58, 100.38 and 85.20 ms with 8, 12 and 16 direct readers.
These timings exclude the GPU transfer. The production path can
use fewer workers when the window is smaller or the executor is busy.

With all Flash checkpoint pages resident, the old loader took
1.21 and 1.20 seconds for weight upload. Parallel staging alone
took 1.02 seconds on the same full checkpoint. On 27B the old
loader took 98.37 seconds with 17.6% resident. Parallel staging
took 15.38 seconds with 66.1% resident. The different starting
conditions preclude a 27B speedup estimate from that pair.

The final loader also defers the frozen embedding table until
both input splits have been checked. Process time includes the
selected row upload and model load time excludes it.

Two Flash pairs with all pages resident ran in opposite order.
Model load went from 1.78 and 1.76 seconds to 1.34 and 1.33 seconds.
The corresponding one-update process times went from 7.15 and
7.19 seconds to 6.67 and 6.74 seconds. Page residency alone did
not predict all loading delays. Two earlier-build 27B runs started
with 96.6% and 97.6% of pages resident and took 17.84 and 94.99
seconds to load. The new 27B pilot with 26.6% resident took 15.22
seconds to load. These are individual observations on a shared host.

### One document epoch

Each native run used just 97 distinct prompt tokens, including
visual placeholders and development prompts. Each reproduced its
own native control's 32 losses, target list, development results
and exact adapter bytes. Flash improved from 84 to 85 correct on
128 development pages. The 27B score rose from 78 to 83.
Training-set scoring was disabled on the native runs.

| Model | Trainer | Update time | Process time | Model load | Peak GiB |
| --- | --- | ---: | ---: | ---: | ---: |
| Flash | Native, zero cache | 125.70 s | 155.27 s | 1.31 s | 8.09 |
| Flash | Native, 896 MiB | 113.41 s | 142.80 s | 1.31 s | 8.52 |
| Flash | Fused PyTorch, checkpointed | 134.89 s | 168.83 s | — | 9.04 |
| Flash | Fused PyTorch | 105.35 s | 143.50 s | — | 10.44 |
| 27B | Native, zero cache | 605.58 s | 721.71 s | 5.53 s | 47.44 |
| 27B | Native, 2,304 MiB | 582.85 s | 711.58 s | 11.62 s | 49.18 |
| 27B | Fused PyTorch, checkpointed | 624.63 s | — | — | 49.30 |
| 27B | Fused PyTorch | 489.92 s | 619.14 s | — | 54.04 |

With no optional activation cache, the native update window was
6.8% shorter on Flash and 3.0% shorter on 27B than checkpointed
PyTorch. Native process peaks were lower by 0.96 and 1.86 GiB.
Compared with the previous native build, both settings saved
1.18 GiB on Flash and 2.37 GiB on 27B. Uncheckpointed PyTorch
remains faster on updates. The 0.70-second process time difference
between cached Flash and uncheckpointed PyTorch is smaller than
the observed loading variation.

Each Flash epoch used the selected plan 49,152 times and each 27B
epoch used it 32,768 times. A separate Nsight Systems trace of
one scored Flash update confirmed that 1,536 launches switched
from a 128 × 160 to a 128 × 208 tile. Their aggregate time changed
from 431.91 to 426.33 ms. Across all matrix kernels the trace
recorded 1,569.15 ms before and 1,547.05 ms after. Other work
limited the effect on total update time.

Cached 27B took 5.4% longer than the one earlier native cached
epoch (553.25 seconds). To check that difference, we alternated
the old and new binaries on the first 48 pages with four validation
pages and the same 2,304 MiB budget. The first pair took 50.26 seconds
before and 50.22 after. In reverse order, the new binary took 50.10
seconds and the old one took 49.98. All four runs matched the first
three epoch losses and each other’s validation scores and adapter
bytes. The short check cannot settle the full-epoch difference.

### Six epochs of mixed text and images

These 18-update jobs leave training scores enabled. Native runs
populate the image cache before timing. The PyTorch runs omit
training scores. The comparison is limited to update time and
whole-process peak memory. The jobs use 100 distinct prompt
tokens and fall outside the new projection shapes. The cached
comparisons retain the [previous temporary pool setting](#mixed-requests-across-six-epochs)
of 4 GiB. We also measured the default pool with the same
activation budgets. Each row reports mean update time and maximum
peak. An overlapping Flash attempt with 101 shared samples was
excluded and repeated.

| Model | Activation cache | Temporary pool | Updates | Peak GiB | Individual times (s) |
| --- | --- | --- | ---: | ---: | ---: |
| Flash | Zero | Default | 10.65 s | 9.30 | 10.65, 10.64 |
| Flash | 3 GiB | Default | 9.21 s | 12.75 | 9.21 |
| Flash | 3 GiB | 4 GiB | 8.21 s | 14.11 | 8.20, 8.23 |
| 27B | Zero | Default | 40.17 s | 50.02 | 40.47, 39.87 |
| 27B | 10 GiB | Default | 37.52 s | 59.61 | 37.52 |
| 27B | 10 GiB | 4 GiB | 32.81 s | 62.70 | 33.13, 32.49 |

At zero activation budget both native runs used less time and
memory than checkpointed PyTorch (11.68 seconds and 9.87 GiB
for Flash, 46.14 seconds and 51.15 GiB for 27B). With the larger
activation budgets, native beat uncheckpointed PyTorch on both
measures (10.16 seconds and 17.35 GiB for Flash, 47.28 seconds
and 75.97 GiB for 27B). The mixed fixture has only two held-out
decisions and measures performance. See the [document epoch](#one-document-epoch)
for accuracy on a larger split.

The mixed runs reproduced the prior native training and evaluation
scores, step losses and adapter bytes. Separately, twelve regression
jobs matched 66 losses and 102 tensor files exactly, including
multi-image inputs, split requests and trajectory captures.

## Decoder projection and replay measurements

The [GB10 measurement record](../../../zig/pkg/inference/scripts/glide/cuda-gb10-decider-warp.json)
identifies the previous native control and includes both projection
sweeps, isolated kernel timings, profiles, startup tests and excluded runs. All runs use
one GB10. The document and mixed workloads use the same datasets and
hyperparameters as [the preceding measurements](#bf16-projections-and-model-loading).

### Training projections

The SM121 BF16 training path checks the cuBLASLt version (130101) and
the exact forward weight geometry. Forward and input-gradient plans use
separate cache keys. The backend copies an unsplit algorithm 67 candidate,
sets its tile, custom option and stage, reads them back and validates the
descriptors and zero workspace with AlgoCheck. If any selection condition
fails, it can still call cuBLAS before submission. Submission errors
propagate. All selected plans use FP32 accumulation and BF16 output.

| Rows | Forward weight input → output | Operation |
| --- | --- | --- |
| 257–320 | 2560 → 4096, 8192, 9216 | Input gradient |
| 257–288 | 2560 → 4096 | Forward |
| 257–288 | 4096 → 2560 | Input gradient |
| 272–288 | 5120 → 6144, 10240, 12288, 17408 | Both |
| 272–288 | 6144 → 5120 | Both |
| 272–288 | 17408 → 5120 | Input gradient |

Random BF16 inputs and weights gave identical output bits to cuBLAS
GemmEx at every selected integer row count (443 checks). Two CUDA event
sweeps covered rows 257, 264, 272, 275, 280, 288, 304 and 320 in opposite
orders. Each pair compares medians after discarding one warm-up round.
The control used the previous input-gradient tile where available and
GemmEx elsewhere. The table gives the median reduction in kernel time
over the selected cases. Individual results vary by shape.

| Model | Operation | Shorter timings | Median reduction |
| --- | --- | ---: | ---: |
| Flash | Forward | 12/12 | 16.3% |
| Flash | Input gradient | 60/60 | 12.2% |
| 27B | Forward | 39/40 | 6.5% |
| 27B | Input gradient | 48/48 | 14.2% |

The two 96-column Flash plans needed four tile columns above 288 rows.
At 304 and 320 rows both sweeps found longer times, up to 33% for the
forward projection. These shapes keep the previous path. A single 27B
forward timing at 275 rows took 0.4% longer in the reverse sweep.

### Recurrent decoder backward

The shared Zig/Tile D128 program now replays 14 tokens per tile.
The forward scan stores the gated update in the lane order used by both
replay walks. Keeping the original prediction error preserves the beta
gradient even when beta is zero. The packed updates share the same
allocation as the state and adjoint boundaries. The scheduler charges all
three before assigning any spare space to decoder checkpoints.

Both generated kernels compiled without spills for SM121. Eight shapes
matched the previous generated PTX bitwise on prediction errors, QKV
gradients and gate-adjoint inputs. The independent autograd check also
covers zero gates, partial stripes with guards and lengths immediately
before, at and after a 14-token boundary. The following times sum the
median scan and replay times over seven measured rounds per shape.

| Tokens | Heads | Previous ms | Updated ms | Reduction |
| ---: | ---: | ---: | ---: | ---: |
| 275 | 32 | 2.114 | 1.993 | 5.7% |
| 275 | 48 | 3.186 | 2.997 | 5.9% |
| 217 | 32 | 1.700 | 1.583 | 6.9% |
| 1461 | 16 | 5.824 | 5.441 | 6.6% |
| 854 | 32 | 6.633 | 6.121 | 7.7% |

### One profiled 27B update

Each Nsight Systems trace covers one update with 16 training pages, one
validation page, scoring on the training split disabled and 2,304 MiB for
optional activations. Driver calls overlap GPU work. Adding driver time
to the GPU durations would double count that work.

| Build | Temporary pool | Device allocations | Matrix kernels | Scan and replay | All kernels | Update |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Previous | Default | 5,456 | 10.193 s | 2.331 s | 15.727 s | 16.695 s |
| Updated | Default | 5,462 | 9.643 s | 2.260 s | 15.223 s | 16.214 s |
| Updated | 4 GiB | 467 | 9.434 s | 2.262 s | 14.958 s | 15.374 s |

The larger temporary pool is an explicit setting,
`ANTFLY_INFERENCE_CUDA_TEMP_CACHE_MB=4096`. It lets the allocator
retain more buffers between examples. It can also raise process memory,
especially on variable-length requests.

### Controlled 27B startup

The native measurement script records weight upload and total load time
in `model_load_ms`. When Linux permits a residency query on owned model
files, it records `checkpoint_pages`, `resident_pages` and `page_bytes`
before launching the trainer. This query leaves file data untouched.
Total load includes weight upload. Process time also includes deferred
embedding row selection, training, scoring and export.

A separate cold-load experiment used a private copy of all eleven model
shards. Before each launch, only that copy received `POSIX_FADV_DONTNEED`.
Every measurement began with zero resident checkpoint pages. Each run
included the same 16 training pages and one validation page. The first
comparison interleaved the previous loader with a prototype that overlapped
two half-window transfers. The prototype took 20.07 and 19.34 seconds
versus 18.37 and 18.86 seconds, so we dropped it.

With five cold 256 MiB host copies per setting, moving from 16 to 32
readers lowered the median from 71.81 to 55.39 ms. Positional reads
from a file descriptor were faster still (44.99 ms), but would require
retaining a file handle throughout tensor upload. The trainer continues
to use the existing mapping and 32 MiB pinned window. If the executor
declines work, the owner copies the remaining bytes and joins the workers
before submitting the transfer.

On the same trainer with only the reader policy changed, an isolated
16-reader load took 18.80 seconds. The final 32-reader implementation
took 15.87 seconds starting from the same cold state. The earlier
16-reader control also took 18.37 and 18.86 seconds. Only one
32-reader run was isolated, so load-time variance remains open. These samples
describe this filesystem and host. Warm starts can be much faster.
See the record for excluded launches that shared the GPU.

### Sustained document training

Each process used the same checkpoints, 512 distinct RVL-CDIP training
pages, 128 development pages, batch size 16, rank four and 32 updates.
The native runs disabled both training-set scores and enabled the BF16
vision and decoder paths. The PyTorch control used fused recurrent and
causal convolution kernels with decoder checkpointing off. All rows
below used 20 ms process memory sampling through NVML. No sample showed
another compute process. Update time excludes model loading, initial
and final evaluation, and export. Process time includes those costs.

| Model | Trainer | Activation budget | Temporary pool | Updates | Process | Peak GiB |
| --- | --- | ---: | --- | ---: | ---: | ---: |
| Flash | Native | Zero | Default | 124.23 s | 155.41 s | 8.08 |
| Flash | Native | 896 MiB | Default | 112.09 s | 141.81 s | 8.52 |
| Flash | Native | 896 MiB | 4 GiB | 112.58 s | 144.20 s | 8.52 |
| Flash | Fused PyTorch | — | — | 104.58 s | 144.84 s | 10.44 |
| 27B | Native | Zero | Default | 570.62 s | 681.93 s | 47.45 |
| 27B | Native | 2,304 MiB | 4 GiB | 477.31 s | 590.93 s | 49.17 |
| 27B | Fused PyTorch | — | — | 490.93 s | 636.09 s | 54.04 |

On 27B the 4 GiB pool run took 2.8% less update time and used 4.87 GiB
less peak memory than uncheckpointed PyTorch. This is a small difference
on one machine. The individual 27B update means were 14.92 and 15.34
seconds. The GPU remained occupied during the retry windows for a
second 4 GiB pool run and a cached run with the default temporary pool.
The earlier shared run matched the losses and adapter but cannot
establish timing repeatability.

Flash took 7.2% longer for updates at 896 MiB with the default
pool and used 1.92 GiB less peak memory. The 4 GiB pool did not help
Flash. Its process time is close enough to PyTorch that file residency
and startup variation matter.

At zero optional activation budget, native used 1.2% less update time
on Flash and 5.8% less on 27B than the preceding native build. The
[earlier checkpointed PyTorch controls](#one-document-epoch) took
134.89 and 624.63 seconds at 9.04 and 49.30 GiB respectively. Those
controls were not repeated in this sweep.

Every native document run matched the previous step losses, both
evaluations, target weights and adapter bytes. Flash went from 84 to
85 correct and 27B from 78 to 83. The new PyTorch runs finished at
85 and 82 respectively. These scores cover the 128 development pages.
The separate 512-page held-out quality study used a different split.

The final trainer also reproduced all 66 losses and 102 tensor files
in twelve regression jobs. Both activation budgets on each six-epoch
mixed workload reproduced the prior training and development scores,
step losses and adapter bytes. Three of those four mixed runs shared
the GPU. Keep the [earlier isolated mixed comparison](#six-epochs-of-mixed-text-and-images)
for performance. The measurement record flags shared attempts and
keeps their process data for audit.

## BF16 chunk-parallel delta training

Compact BF16 decoder training on SM121 defaults to `DeltaTensor` for
D128 scans of at least 64 rows within the 256 MiB workspace cap.
Set `ANTFLY_CUDA_TRAINING_BF16_DELTA=0` for the earlier trajectory.
The parent BF16 precision settings are unchanged. The generated
schedule belongs to `recurrence.delta_chunk`.
The existing Zig/Tile family renders both scans from a common template
and emits the triangular, pair and gradient kernels into the standalone
training image. The normalization family owns the packed stencil,
activation, L2 and gated RMS boundaries. All nine exports have production
callers. No new production source owner or generated-source reduction
is claimed. The shared causal stencil accepts a typed input.

### Computing the adjoint

For each 64-token chunk let `G` be the inclusive log-decay prefix,
`E[i,j] = exp(G[i] - G[j])` on the lower triangle and `β` the diagonal
update gate. Q includes its head scale. Define

```text
L = strict_lower((K Kᵀ) ⊙ E)
R = lower((Q Kᵀ) ⊙ E)
B = (I + β L)⁻¹ β
Q₀ = exp(G) Q
K₀ = exp(G) K
K₁ = exp(G[last] - G) K
```

The exponential factors scale rows. Four warps per chunk build B and R.
On each 16-row diagonal block, 16 lanes solve independent columns
by FP32 forward substitution. BF16 powers of the strictly lower part
can grow large before cancellation when keys repeat. The former
polynomial evaluation produced an input-gradient relative L2 error
of 46.68 on a 131-row repeated-key layer. Block substitution joins
pairs of 16-row inverses and then the two 32-row inverses.
Padding has zero inputs and zero update gates.

With S the incoming state and H the adjoint of the outgoing state, the
two scans use independent 16-column value stripes. Only the boundary
state depends on the previous chunk in scan order.

```text
U     = B (V - K₀ S)
Y     = Q₀ S + R U
Snext = exp(G[last]) S + K₁ᵀ U

dV    = Bᵀ (Rᵀ dY + K₁ H)
Hprev = exp(G[last]) H + Q₀ᵀ dY - K₀ᵀ dV
```

All chunks then compute the remaining derivatives concurrently.

```text
C       = lower((dY Uᵀ) ⊙ E)
J       = -strict_lower((dV Uᵀ) ⊙ E)
dQ      = exp(G) (dY Sᵀ) + C K
dKread  = -exp(G) (dV Sᵀ) + J K
dKwrite = exp(G[last] - G) (U Hᵀ) + Cᵀ Q + Jᵀ K
dK      = dKread + dKwrite
```

The derivative of each log prefix is the row dot product of Q and dQ
plus that of K and `dKread - dKwrite`. Add the inner product of the
outgoing state and H at the last row, then take the reverse cumulative
sum within the chunk. This keeps cancellation local. For nonzero β,
the row dot product of U and dV divided twice by β gives the update
gate derivative. At a saturated zero sigmoid the projection gradient
is zero. The training epilogue applies both gate derivatives directly.

### Correlated keys and workspace

On a chunk with at least 32 strict-lower entries satisfying
`|β[i] L[i,j]| > 0.375`, both sweeps apply the rank-one updates
directly in FP32. This threshold catches sustained coupling in the
slow-decay fixtures. It is a heuristic. Each value stripe keeps the
same state registers and boundary layout across switches. To reduce
cancellation, the reverse scan uses the equivalent prefix derivative
`dot(Y, dY) - dot(V, dV)` with the low part of Y saved in the unused
B/R plane. The remaining Q/K and gate reductions still run in parallel.

The tape uses five BF16 planes of shape `[chunks, value_heads, 64, 128]`
and a trailing 32-bit flag per chunk and head. B and R share one plane,
U and Y each occupy one and S takes two. At 275 tokens this costs
12.5 MiB plus 640 bytes per 32-head block or 18.75 MiB plus 960 bytes
per 48-head block. The planner charges padded rows even for a one-token
tail. Backward can reconstruct the tape when a checkpoint does not fit.

The workspace limit reserves 20 planes per chunk and head. Sixteen
cover the tape, packed QKV, seed, gate gradient, dV, state adjoints,
pair matrices and Q/K gradients. Three cover packing an FP32 mixed
projection with independent heads. One covers the smaller FP32 buffers
and flags. The z and upstream copies retire before the scan. At 32 heads
the 1,792-row case now falls back to replay. The cache planner also caps
optional checkpoints by the remaining workspace.

### Checking the generated program

From `zig/pkg/inference`, run the following with CUDA PyTorch and
Flash Linear Attention 0.5.2. Only the second command requires FLA.

```sh
python3 scripts/glide/check_cuda_delta_training.py
python3 scripts/check_cuda_delta_chunks.py --output delta-chunks.json
```

The first test exercises the full layer through convolution, repeated
heads, L2, SiLU, gated RMS and gate VJPs. It poisons padded storage and
forces an exactly zero sigmoid across the 64-row boundary. It also tests
repeated keys, both orders of mixed schedules and a guarded tail. The second
checks all five recurrent gradients and output against FLA, with a
separate sequential FP64 CPU autograd oracle at 64, 65 and 131 tokens.
An early prototype used the wrong operand orientation for the causal
contributions to Q and K. Its relative errors exceeded 100% and those
timings were discarded. The final kernels transpose the operand
fragments in registers.

NVCC 13.0.88 and ptxas targeting SM121 reported no stack or local
spills in any of the nine kernels. The forward and reverse scans used
135 and 168 registers per thread respectively. The triangular solve
used 22,544 bytes of shared memory per block.

### Qualification of the default schedule

The [corrected kernel results](../../../zig/pkg/inference/scripts/glide/cuda-gb10-decider-stable.json)
include the PTX digest, all five recurrent derivatives, the complete
layer and an independent FP64 recurrence. Each relative L2 error must
be below 2.5%. The maximum full-layer gradient error at 275 tokens was
0.646% for 32 value heads and 0.624% for 48. Both use 16 key heads.
The largest recurrent gradient difference against FLA at the four
production shapes was 0.549%. At 64, 65 and 131 tokens the largest
error against FP64 was 0.530% on the ordinary fixtures.

The 131-token repeated-key layer now gives 0.684% input-gradient error
and 0.684% decay-gradient error. On identical unit keys at β = 0.8984375
and log decay −0.01, the maximum absolute residual of `(I + β L) B − β I`
was 0.01878 before the precision guard reused that buffer. The largest
gradient error against the sequential FP64 oracle was 1.443% for dQ.
The separate full-layer regressions cover switches in both directions
and a nonempty partial chunk using direct updates.

All 112 required GPU tests, 24 Tile tests and 93 Python tests passed.
Both standalone PTX files reproduced byte for byte. The generated
kernel ownership and Tile Whisper checks also passed.

### Default dispatch and replay controls

The Flash checks below used the ReleaseFast trainer with the delta
variable unset. The split and four-epoch comparisons explicitly enabled
the same schedule on the cached side. The document pair used automatic
selection on both sides. Step losses, development scores and all tensor
files were identical within each pair.

| Flash fixture | Updates | Cache MiB | Backward calls per run | Tape hits | Identical files |
| --- | ---: | --- | ---: | --- | ---: |
| Split requests | 2 | 0 / 128 | 48 | 38 / 46 | 5 |
| Four epochs | 12 | 0 / 896 | 192 | 0 / 116 | 15 |
| 16 RVL-CDIP pages | 1 | 0 / 896 | 384 | 224 / 384 | 1 |

With `ANTFLY_CUDA_TRAINING_BF16_DELTA=0`, the split, pair, multi-image
and all-module controls executed zero tensor scans and reproduced all
12 reference losses and 24 tensor files. The schedule changes arithmetic.
For example, the split-request development NLL was 0.00075482 under
automatic selection and 0.00075136 under replay. Both got 2/2 correct.

### Remaining performance checks

Both idle-device windows expired while another compute process was
using the GB10. The corrected schedule passed the four recurrent
comparisons on a shared GPU. Those timings are excluded. The full
512-page Flash and 27B training runs did not start. The 48-head checks
above qualify the 27B recurrent layer. End-to-end quality and performance
of the corrected schedule on 27B remain open.

### Historical recurrent backward measurements

The following timings and training checks predate FP32 substitution
and the precision guard. They apply to the PTX digest in the linked
record. Use the corrected record above for the current default.

On one GB10 running PyTorch 2.13.0+cu130 and Flash Linear Attention
0.5.2, the generated schedule reduced recurrent backward time at all
four sizes. The table gives median microseconds per call over 11
shuffled rounds of 25 CUDA graph replays. One process run had no
overlap in 229 NVML samples. Four additional runs overlapped other
work and are excluded. The [raw event samples](../../../zig/pkg/inference/scripts/glide/cuda-gb10-decider-chunks.json)
also give forward timings and the PTX digest.

| Tokens | Heads | FLA backward | Native cached | Native recomputed | Cached speedup | Recomputed speedup |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 275 | 32 | 354.3 | 174.6 | 270.6 | 2.03× | 1.31× |
| 275 | 48 | 630.1 | 334.8 | 476.6 | 1.88× | 1.32× |
| 512 | 32 | 817.6 | 374.2 | 581.6 | 2.18× | 1.41× |
| 1024 | 32 | 1842.1 | 896.2 | 1433.1 | 2.06× | 1.29× |

Both sides start with the same normalized BF16 Q and K, BF16 V, β and
output cotangent, unit scale, and local FP32 log prefixes in their own
layout. Each computes dQ, dK, dV, dβ and the log-decay derivative.
FLA retains its triangular inverse and uses its standard backward
reconstruction. Native cached uses the larger tape described above.
The recomputed column includes the full native forward, even Y. Both
sides exclude input layout conversion, normalization, convolution,
projection gradients, optimizer steps and host launch overhead.

At the measured sizes the largest relative L2 error of a gradient
against FLA was 0.56%. In the smaller CPU oracle cases the maximum
against FP64 was 0.675%, for log decay on the 64-token fixture. That
case includes a head without forgetting and a head with abrupt resets.
Its log-decay difference against FLA was 1.57%. Preserve the original
path for matching prior training trajectories.

### Historical training checks

In a 16-document Flash update, zero and 896 MiB of optional cache
produced identical losses, evaluations and adapter bytes. Of 384
recurrent backward calls, the zero-budget run reused 224 checkpoints
funded by the base replay allowance. The 896 MiB run reused all 384.

On the same 512 training and 128 development pages as the preceding
document comparison, the 896 MiB Flash run used 12,288 tensor-core
backward calls and 12,288 tape hits. Its 32 updates reduced development
NLL from 1.19064 to 1.10128 and increased accuracy from 84 to 85
correct. The mean absolute step-loss difference from the previous
native trainer was 0.00505 and the maximum was 0.01830. The earlier
schedule changes the forward pass too. Its 85 correct matches the
prior end result on these pages. This run shared the GPU for 9,050
of 9,112 samples, so its time is excluded.

With tensor delta disabled, twelve regression jobs on Flash and 27B
matched all 66 earlier losses and 102 tensor files. All 112 GPU tests,
91 Python tests and 24 Tile tests passed. Regenerating both the training
and gated-delta inference PTX reproduced their installed bytes.

The Flash timing retry and two attempts to start the 27B document
epoch timed out waiting for an idle GPU. The 48-head measurement
covers the 27B recurrent shape. A full 27B tensor-schedule training
run and isolated end-to-end comparisons on both models remain open.
