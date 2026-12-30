# Qwen4 fine-tuning on GB10

This comparison covers single-GPU, text-only LoRA on the vocabulary head of
`RadixArk/Qwen4-35B-A3B-NVFP4` at revision
`b5e5f103d0413640b83981af5b9cb932fd0e6d53`. The decoder stays frozen.
The native decoder captured the same teacher-forced FP32 hidden rows for
both trainers. The timings exclude feature capture, loading, initial scoring,
final evaluation, checkpoint I/O and merging. They measure repeated updates
after the model has processed the examples once. On small datasets, loading
and feature capture can dominate the whole job.

## Update performance

One NVIDIA GB10, Nix Zig 0.17.0 ReleaseFast, CUDA 13.0 and PyTorch
2.13.0+cu130. Each update uses 16 supervised tokens, rank 8, seed 7,
learning rate 0.001, FP32 factors, a widened BF16 head and fused AdamW
with zero weight decay. Each time is the median of five 256-update windows.
Native runs used fresh processes and an existing feature cache. PyTorch
warmed up before timing and reset its parameters and optimizer between
replays. Both sides synchronize at the window boundaries. Native includes
per-update metric readback and logging. PyTorch retains the loss and
gradient norm on device until the window ends.

| Implementation | Cached logits, ms/update | Direct head, ms/update |
| --- | ---: | ---: |
| Native | 1.416 | 19.007 |
| PyTorch eager | 5.286 | — |
| PyTorch CUDA Graph | 5.270 | — |
| PyTorch eager with split reduction | 1.741 | — |
| PyTorch CUDA Graph with split reduction | 1.676 | 19.249 |

The fastest measured PyTorch variant used a custom autograd function.
Both split the long reduction in `dZ = dY @ B` 128 ways. Native uses
two cuBLASLt calls and reuses the existing workspace. PyTorch uses
`bmm` followed by `sum`. For eligible SM121 shapes, the shared Zig/tile
sparse cross-entropy kernel uses 1,024 threads per wide row. The earlier
native path with cached logits took 5.56 ms per update with the original
reduction and about 1.92 ms with just the split reduction. The different
FP32 reduction orders can change the low bits of a training trajectory.
For the uncapped entry point, CUDA 13.0.88 ptxas targeting SM121 reported
22 registers per thread, one barrier and no spills for both revisions.
Static shared memory per block increased from 40 to 136 bytes.
The previous and current programs both come from
[`cross_entropy.zig`](../../../../lib/tile/src/cross_entropy.zig).
The CUDA test compares the wide loss and strided factor gradient with
an independent FP64 calculation.

The native 1,024-update check averaged 1.407 ms per step on the same
256 rows. The optimized PyTorch graph median was 1.681 ms. This tests
repeated epochs on a small dataset. It cannot establish large-corpus
throughput. Disabling projection reuse exercises the fallback for a
dataset too large for the configured cache.

The projection table required 254,279,680 bytes and supplied all 256
updates. Native peak tracked CUDA allocations during head training were
2,360,870,528 bytes with the table and 2,106,590,848 bytes without it.
These counts exclude decoder capture and other processes. A 256 MiB
budget only fits 270 supervised tokens at this vocabulary size. See
[cache sizing and resume](README.md#fine-tune-the-vocabulary-head-on-gb10).

## Multi-token JSON requests

Changing the 128 training answers to ten-token JSON completions including
the terminator gave 1,280 supervised rows. The default cache budget fell
back to direct projection automatically. With a 4,096 MiB budget, the
trainer allocated 1,271,398,400 bytes for the table and hit on all 256
updates. The resulting adapter and optimizer state were byte-identical.
Mean validation NLL fell from 4.09188 to 0.20553. Repeated JSON syntax
contributes to this metric, so it cannot measure queue accuracy on its own.

| Feature cache | GPU logits | Native job, s | Native ms/update | Split PyTorch graph ms/update |
| --- | --- | ---: | ---: | ---: |
| Created | Direct | 165.56 | 18.999 | 19.331 |
| Reused | Direct | 11.76 | 18.944 | 19.331 |
| Reused | Cached | 7.35 | 1.421 | 1.678 |

These are single native process timings. PyTorch replayed the same rows
three times per projection mode and the table reports its median. The
two direct rows share the same PyTorch control. Job times include model
loading, scoring and saving the adapter and optimizer. The first job
additionally loads the frozen decoder and captures the features.
Loading and capture dominate that run. No end-to-end PyTorch job was timed.

## Quality checks

The fixture maps eight support categories to arbitrary colors. It contains
32 distinct training requests with four prompt wrappers, 16 different
validation requests, and 32 additional test requests reserved for serving.
Each target has one color token and one turn terminator. The validation
loss includes both. Label accuracy counts only colors.

| Setting | Validation mean token NLL | Correct labels |
| --- | ---: | ---: |
| Frozen model | 3.65636 | 0/16 |
| Rank 8, 256 updates, rate 0.001 | 0.92839 | 3/16 |
| Rank 8, 1,024 updates, rate 0.001 | 0.70683 | 8/16 |
| Rank 16, 512 updates, rate 0.002 | 0.60108 | 10/16 |

The rank-16 configuration was selected using the validation split. Its
training NLL was 0.00217, well below validation NLL. This small synthetic
task exercises learning and portability. A deployment needs a separate
quality gate on representative data.

After merging the rank-16 update into the BF16 head, the native HTTP
server generated 10/16 exact validation answers and 20/32 exact answers
on the separate test requests. All 48 completions stopped naturally.
The served model used greedy decoding with reasoning off.

For the 256-step cached comparison against split PyTorch CUDA Graph,
maximum absolute per-step differences were 0.00000752 in loss and
0.000145 in gradient norm. Both adapter relative L2 differences were
below 0.000004. Every validation token had the same top prediction.
Native adapter and optimizer state were identical across cached and
direct projection runs. On a separate 40-token fixture (batches of 16,
16 and 8), resuming the direct run at step 17 with the cache enabled
produced byte-identical adapter and AdamW state at step 64.

## Reproduce

From the repository root, set `MODEL_DIR` to the local checkpoint.
Use pinned Zig and a CUDA Python environment with torch, numpy, blake3
and safetensors. Only the framework comparison needs those Python packages.

```sh
set -eu
pkg=zig/pkg/inference
q=$pkg/scripts/qwen4
d=.benchmark-results/qwen4-replay
python3 "$q/training_fixture.py" "$d"
(
  cd "$pkg"
  zig build qwen4-train-cuda test-cuda-frozen-head-training -Dcuda=true -Dmetal=false -Doptimize=ReleaseFast -Dstrip=true
  zig build-exe scripts/qwen4/training_inputs.zig -O ReleaseFast -femit-bin=zig-out/bin/qwen4-training-inputs
)
trainer=$pkg/zig-out/bin/antfly-inference-qwen4-train-cuda
for run in 1 2 3 4 5 quality sustained direct1 direct2 direct3 direct4 direct5; do
  set -- --rank 8 --learning-rate 0.001 --steps 256
  case "$run" in
    quality) set -- --rank 16 --learning-rate 0.002 --steps 512 ;;
    sustained) set -- --rank 8 --learning-rate 0.001 --steps 1024 ;;
    direct*) set -- "$@" --logit-cache-mib 0 ;;
  esac
  ANTFLY_TRAIN_WINDOW=1 "$trainer" train "$MODEL_DIR" "$d/train.jsonl" "$d/$run" \
    --eval-dataset "$d/eval.jsonl" --feature-cache "$d/cache" --save-state \
    --batch-size 16 --seed 7 "$@" >"$d/$run.log" 2>&1
  grep training_window "$d/$run.log"
done
cmp "$d/1/training_state.safetensors" "$d/direct1/training_state.safetensors"

replay_qwen4() {
  run=$1
  shift
  python3 "$q/benchmark_training.py" "$MODEL_DIR" "$d/cache" "$d/$run" \
    "$pkg/zig-out/bin/qwen4-training-inputs" --native-log "$d/$run.log" "$@"
}
replay_qwen4 1
replay_qwen4 1 --graph
replay_qwen4 1 --split-k
replay_qwen4 1 --graph --split-k
replay_qwen4 sustained --graph --split-k
replay_qwen4 direct1 --graph --split-k --no-cache
replay_qwen4 quality --graph --split-k
```

Divide the logged `elapsed_ns` by `updates` and by 1,000,000 for milliseconds
per update. The first run prepares the feature cache. Use fresh output
directories to repeat a job. The replay validates cache and head digests, regenerates the
initial adapter and in-place epoch shuffles using Zig, checks each logged
loss and gradient norm, and compares the resulting adapter and predictions.

To check the merged model, build the [native server](README.md#production-serving)
and run the following in the same shell.

```sh
mkdir -p "$d/models/local"
"$trainer" merge "$MODEL_DIR" "$d/quality" "$d/models/local/qwen4-adapter"
zig/zig-out/bin/antfly-inference-http-server run --models-dir "$d/models" --host 127.0.0.1 --port 8090
```

In another shell, run the scorer. It counts exact responses and reports
how many terminated naturally under greedy decoding with four output tokens.

```sh
python3 zig/pkg/inference/scripts/qwen4/training_fixture.py .benchmark-results/qwen4-replay --score-model local/qwen4-adapter
```

### Multi-token replay

This second fixture asks for a JSON object with a queue and an action. To
repeat the comparison after defining `replay_qwen4` above, use a fresh
directory for the new feature rows.

```sh
d=.benchmark-results/qwen4-replay-json
python3 "$q/training_fixture.py" "$d" --structured
for run in first cached direct; do
  budget=256
  if [ "$run" = cached ]; then budget=4096; fi
  time env ANTFLY_TRAIN_WINDOW=1 "$trainer" train "$MODEL_DIR" "$d/train.jsonl" "$d/$run" \
    --eval-dataset "$d/eval.jsonl" --feature-cache "$d/cache" --save-state \
    --batch-size 16 --rank 8 --steps 256 --seed 7 --logit-cache-mib "$budget" >"$d/$run.log" 2>&1
  grep training_window "$d/$run.log"
done
cmp "$d/first/training_state.safetensors" "$d/cached/training_state.safetensors"
replay_qwen4 cached --graph --split-k --repeats 3
replay_qwen4 first --graph --split-k --no-cache --repeats 3
```

## Decoder and multimodal LoRA qualification

The live trainer runs the pinned 35B-A3B NVFP4 checkpoint on one GB10
through the [shared Zig plan](../../../../../docs/design/inference/training-graph.md).
The head benchmarks above cover a different workload. The live trainer
requires CUDA and the native tokenizer. Python is optional for preparing
fixtures. PyTorch only appears in the benchmark comparison.

These initial checks used the original host optimizer. See the GPU
residency results below for the current execution path.

| Scope | Projection targets | Rank 4 parameters | Loss at steps 1 and 2 on one repeated example |
| --- | ---: | ---: | ---: |
| Decoder, text | 594 | 13,773,728 | 0.46272 → 0.17206 |
| Vision, invoice | 110 | 1,988,480 | 2.80206 → 2.06578 |
| Joint, invoice | 704 | 15,762,208 | 2.80206 → 2.37080 |

All targets received a nonzero B gradient in these checks. B starts at
zero, so A first receives a gradient on the second update. Decoder LoRA
covers all 40 blocks, including recurrent and full attention projections,
shared experts and their gates, PLE key/value, hyperconnections and the
final mixer. Vision LoRA covers the four projections in each of 27 blocks
plus both merger projections. Routed expert weights, routing decisions,
embedding tables, normalization weights, patch embedding and the readout
stay frozen. The plan differentiates through the selected route weights
and frozen layers as needed. MTP is outside the training plan.

### GPU residency on GB10

Both towers use the shared Zig training planner. The CUDA tape owns
FP32 values and adjoints. Projection, adapter, bias, normalization,
rotary, attention, activation, gating, convolution, expert and residual
operations run on the CUDA stream in both directions. Frozen projection
operands round to BF16. Training keeps logits, their adjoints, LoRA
factors, gradients and AdamW moments on device.

There are still host boundaries. Zig prepares the input embeddings,
image and position data. By default on SM120/121, CUDA selects the top eight
experts, groups their token rows and executes both projection directions
without reading the IDs back. Other CUDA targets retain the cuBLAS path
with one ID read per decoder block. Evaluation and generation read logits.
Training publishes one 32-byte report per update after the guarded CUDA
optimizer finishes. The report contains the mean loss, gradient norm,
scale and active A/B counts. No projection output crosses the host
during training.

The shared routed feed-forward plan accepts `--expert-schedule` on
`live`, `score-live` and `generate-live`.

| Schedule | New training with `auto` | Arithmetic |
| --- | --- | --- |
| `ordered_tiles` | SM121 | Ordered BF16 products for gated experts with width 2048 and intermediate width 512. Other shapes retain serial K. |
| `packed_tiles` | SM120 | Serial K in each packed tile, including tails. |
| `grouped` | Other CUDA targets | Read the selected IDs per decoder block and form groups for cuBLAS. |

New training reports record the resolved schedule. Automatic scoring
and generation honor that choice on supported devices. On SM121,
adapters without schedule metadata keep the older serial packed order.
Use an explicit schedule for comparisons. Packed schedules require
SM120/121 and the ordered schedule requires SM121. Resume must use
the same arithmetic as the original run.

The segmented reduction batches the two norm launches per factor into
two grids across all 1,408 factors in a joint update. A third kernel
sums squared norms in order using FP64, counts active factors and
checks the loss and gradient. The final kernel fuses clipping with
AdamW and skips all writes to weights and moments on rejection.
With packed schedules the report is the only device-to-host transfer
during an update. Checkpoint writes and validation use separate transfers.
The CUDA counters distinguish `update_reports` from the earlier
`label_readbacks`.

`--activations retained` saves layer intermediates on the CUDA tape.
This is the default. Use `--activations checkpointed` for a smaller
device footprint. Each checkpoint saves the layer boundary and
recomputes the interior once on a private tape during backward. The
joint plan replays 27 vision and 40 decoder blocks per update. Both
modes discard the interiors of evaluation blocks.

The following resource counts are for the original device implementation.
The generated token-major attention family uses 16×16 tiles. On SM121
CUDA 13.0 reported 35 registers for each contraction. The grouped norm
change increased register use from 27 to 28. The other 41 existing
entries retained their register, stack and spill counts. None of the
11 new entries spilled. The rotary kernel uses a 32-byte stack frame.

#### Joint LoRA on document scans

##### Ordered packed experts on GB10

The CUDA grouping kernel writes each expert's full count and local
eight-row tile index into the unused fourth word of the run descriptor.
The same descriptor drives all three projections and their adjoints.
No new launch, scratch allocation or CPU route selection is required.
The shared Zig tile family specializes the reduction for a matrix
shape and direction. No model names or checkpoint keys enter the kernel.

The profile matches the accumulation orders observed with cuBLASLt
13.11.0 (version 131100) on SM121 with 8 MiB of workspace. A single
route uses lane-local FP32 dot products followed by a binary reduction.
For 2–16 routes the K=2048 product sums eight contiguous partials in
order. Larger groups use serial or interleaved fragment chains. In
some tiles, the sum order rotates across output columns or successive
groups of eight rows. These are fixed arithmetic choices. Other library
versions or devices may select different cuBLAS reductions.

The initial candidate matched the first row in most groups but changed
30,004 FP32 values on the mixed-group test. Tracking the local tile
index fixed the remaining rotation errors. A standalone sweep with
random packed weights, BF16 inputs and FP32 outputs compared every
element against cuBLASLt for group sizes 1–1,024, in both directions
for 2048→512 and 512→2048. All 2,686,976,000 elements matched.
The tape test also compares the combined output, input gradient and
route-weight gradient on 20 group sizes, including tails. It requires
exact agreement on the qualified library and bounds relative L2 error
by 0.1% on other library versions on SM121.

CUDA 13.0 generated one new entry in the existing routed matvec image.
It used 44 registers with no stack frame or spills on SM121. All 48
prior entries kept their register, stack and spill counts.

On the 320-patch invoice a diagnostic run matched all 222 vision and
1,268 decoder projection fingerprints against the Zig host tape at
`e47d05d38b`, both in FP32 and after BF16 rounding (564,331,808
values). The production CLI reproduced the grouped losses of 2.802056,
1.997733 and 1.806477 and all three gradient norms at full reported
precision. It processed 111,360 routes on device. Only three update
reports crossed to the host during training (96 bytes).

For the short RVL-CDIP fixture, joint rank-four LoRA updated all 704
targets, cycling twice over eight pages and evaluating eight disjoint
pages. Ordered and grouped runs agreed on all 16 losses and gradient
norms, both validation reports, the exported adapter bytes and both
Adam moment tensors. Trainer metadata differs by design. Across
training and evaluation the ordered plan processed 1,269,760 routes
without reading IDs back to the host. Grouped cuBLAS read IDs 1,280
times. The 16 validation readbacks are separate from the update
reports. This small fixture checks arithmetic and replay. The longer
v6 quality results below concern a different schedule.

| Schedule | Mean s/update | Peak GiB | Held-out token NLL | Exact pages after |
| --- | ---: | ---: | ---: | ---: |
| Grouped cuBLAS | 1.403 | 27.57 | 4.116 → 0.396 | 6/8 |
| Serial packed (v6) | 1.057 | 27.57 | 4.186 → 0.491 | 6/8 |
| Ordered, scalar singleton adjoint | 1.157 | 27.57 | 4.116 → 0.396 | 6/8 |
| Ordered, paired singleton adjoint (v7) | 0.890 | 27.57 | 4.116 → 0.396 | 6/8 |

With `--activations checkpointed` the v7 run replayed 1,072 regions
and processed 1,904,640 routes with no ID readbacks. It used 23.13 GiB
peak (4.44 GiB less) and averaged 1.994 seconds per update. Every loss,
gradient norm, validation score, exported adapter byte and optimizer
checkpoint byte matched the retained v7 run.

These windows include all 16 updates and the optimizer drain, excluding
loading and validation. Other GPU jobs varied between runs. To control
for that, a diagnostic build timed serial and ordered forward, backward,
clipping and reporting on the same weights and page before each real
update, alternating which ran first. The median ordered/serial time
ratio over updates 2–16 was 1.079× with scalar singleton adjoints and
1.014× after decoding adjacent outputs together. The diagnostic runs
reproduced the production optimizer checkpoint byte for byte.

The singleton adjoint now consumes each packed weight byte once and
reuses the input across 8 or 16 output features. In a separate launch
test with the first invoice layer’s 928 routes and synthetic weights,
this reduced backward time for K=2048 from 1.42 to 0.84 ms and for
K=512 from 2.48 to 0.97 ms (best of three 12-launch CUDA event batches).
The serial control took 0.74 and 0.77 ms respectively.

##### Earlier v6 RVL-CDIP test split on one GB10

The long fixture now accepts `--test-per-class 16`. It keeps the
128 training and 64 validation records byte-identical and adds
256 test scans, 16 per class, from the separate test manifest.
All 448 image hashes were distinct. Both joint rank-four adapters
trained for 128 updates on the same ordered training records.
The test records supplied no gradients or checkpoint selection.
Exact match requires every teacher-forced answer token, including
turn end. Each adapter used its own version of the packed schedule.

| Model | Exact pages | Correct tokens | Mean token NLL |
| --- | ---: | ---: | ---: |
| v6 before training | 136/256 (53.1%) | 503/624 | 1.0994 |
| v5 adapter | 173/256 (67.6%) | 541/624 | 0.6292 |
| v6 adapter | 173/256 (67.6%) | 540/624 | 0.6714 |

Training improved v6 by 37 exact pages. It tied v5 on exact pages
and had higher loss. This run provides no evidence of a quality gain
over v5. Neither grouped cuBLAS nor PyTorch was scored on this split.

The packed v6 training window took 200.20 seconds (mean 1.564 s per
update, median 1.456 s after the first update). Peak native device
allocation was 31.38 GiB. The GPU was shared, so the elapsed time
cannot isolate the cost of the arithmetic changes. All 704 A and B
factors were active on the last step. The tape issued 128 update
reports and no route-ID reads. A fresh process using the final CLI
reproduced the complete packed test report, including NLL, after
loading the saved adapter. To repeat the before/after measurement,
use `--eval-dataset long/test.jsonl` with the fixed 128-step run.

##### Earlier v5 extended joint LoRA comparison on one GB10

| Engine | 128 updates, s | Mean s/update | Peak GiB | Held-out NLL | Correct tokens | Exact pages |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Zig/CUDA v5 | 177.77 | 1.389 | 31.38 | 1.0251 → 0.6762 | 124 → 140 of 156 | 32 → 48 of 64 |
| Optimized PyTorch | 617.56 | 4.825 | 70.98 | 1.0247 → 0.6435 | 129 → 140 of 156 | 37 → 48 of 64 |

The native run processed 3.47× as many updates per second and reported
55.8% lower peak allocation. Excluding the first update, median times
were 1.387 s and 4.754 s respectively. Both finished with the same
exact and token counts. PyTorch had lower final loss. The earlier v4
native run scored one more exact page and lower loss than v5.

The full native process took 284.99 s. All 704 A and B factors were
active on the last update. Across training and validation, 19,287,040
route selections required no ID reads. The tape returned 128 update
reports (4,096 bytes total) and 128 sets of evaluation logits.
Reloading the adapter reproduced the final scores.

Both engines used the same RadixArk Qwen4-35B-A3B-NVFP4 shards, 128
unique training pages in file order, 64 disjoint held-out pages, 16
balanced classes and the longer prompt. Inputs had 235 or 236 positions.
Joint rank-four adapters covered 704 projections, with zero B factors,
identical starting A values, learning rate 0.0001, global clipping at
one and AdamW without weight decay. The offline reference used PyTorch
2.13.0+cu130, SDPA, grouped expert matmuls, fused AdamW, Flash Linear
Attention and causal-conv1d. It retained expanded active experts for
backward, the fastest configuration in the earlier short comparison.
Native CUDA used retained activations and the packed expert kernels.

The native timer includes image preparation and the final stream
drain. PyTorch timers cover synchronized updates on prebuilt batches,
excluding logging and gradient-connectivity checks. Both exclude model
load, validation and checkpoint writes. Peaks compare the native CUDA
allocation ledger with PyTorch's peak allocated tensor memory. Neither
counter measures whole-system RAM. The GB10 was shared. Five-second
sampling caught a separate CUDA context up to 348 MiB during the
PyTorch run. No other context appeared in the native samples.

Exact match covers all teacher-forced label tokens including turn end.
The starting predictions differ between engines. A single run with
64 held-out pages cannot establish a quality ranking.

##### Earlier v6 ordered gates and normalization adjoints on SM121

The shared training tape uses the same ordered FP32 exponential for
SiLU, sigmoid, top-k softmax and attention. The scaled gate also computes
both GELU variants and adds the seeded derivative directly to the input
gradient. LayerNorm and RMSNorm now accumulate the backward correction
in feature order and apply the scale once. The input gradient receives
that correction directly, eliminating a temporary and an accumulation
launch per normalization.

For the 320-patch invoice, v6 matched the Zig tanh GELU at all
37,186,560 positions across the 27 vision blocks. The v5 comparison
had 429 BF16 differences. A diagnostic build hashed the FP32 values
and their BF16 conversions at every projection input and output against
the earlier Zig host tape (`e47d05d38b`). All 222 vision fingerprints
matched at each precision, covering 156,129,280 values. These diagnostic
readbacks are absent from the production trainer.

On the same invoice, grouped cuBLAS matched all 1,268 decoder
fingerprints at both precisions (408,202,528 values). One joint step
reproduced the entire adapter file and both Adam moment tensors byte
for byte. The trainer metadata changed with the optimizer identity.
In the first reload trial the expert banks were bound before reading
the saved schedule, changing invoice evaluation NLL from 1.997734
to 2.301809. Reading the schedule first restored the original score
exactly in a fresh process without a CLI override.
Resuming a grouped checkpoint with packed tiles was rejected before
publication. Three production CLI updates reproduced the historical losses
(2.802056, 1.997733, 1.806477) and gradient norms
(12.738075, 8.236658, 7.145099) at full reported precision.

Packed tiles matched the first 36 decoder checks. The next projection
input, at the start of layer 1, differed. In layer 0 the 928 expert
routes had identical grouping and reduction slots. The gate and up
projections differed after BF16 rounding at 413 and 524 of 475,136
values respectively. The maximum absolute FP32 errors were 1.20e-5
and 1.15e-5. After SiLU and down projection, 27,363 of 1,900,544
values differed at BF16 precision. The packed first loss was 2.017385.
In v6 only the grouped schedule reproduced the host tape end to end.

CUDA 13.0 on SM121 used 34 registers for the scaled gate (previously
15) and 40 for normalization (previously 30). Neither kernel spilled.
The other 85 entries across the three compared PTX images retained
their register, stack and spill counts.

##### Ordered attention and device clipping on SM121

The accuracy audit used the same 320-patch invoice and first vision
block as the v4 investigation. It compared every component of the
rotated queries and every context output against the earlier Zig
implementation. Attention received identical query, key and value
tensors. The second trial used double-precision device trigonometry
and exponentials rounded to FP32. The final version used the Zig
runtime's reduced-angle polynomials and shared the FP32 exponential
with the routed SiLU kernel.

| Schedule | Rotary FP32 differences | Rotary BF16 differences | Attention FP32 differences | Attention BF16 differences |
| --- | ---: | ---: | ---: | ---: |
| v4 | 25,567 | 5 | 326,065 | 33 |
| Ordered reductions with double-precision functions | 715 | 0 | 68,273 | 4 |
| Ordered v5 | 0 | 0 | 0 | 0 |

Each comparison covered 368,640 elements. The audit stops at the
first block. It does not establish numerical parity for the full model.

CUDA 13.0 on SM121 reported 24 registers and no stack frame for rotary,
versus 22 registers and 32 stack bytes in v4 and 30 registers and 40
stack bytes in the double-precision trial. The context kernel went from
35 to 33 registers, the grouped adjoint from 35 to 36. The ordered
softmax uses 32. The two reduction grids, clipping kernel and guarded
AdamW use 40, 36, 36 and 21 registers respectively. None spilled. The
shared SiLU exponential regenerated the original routed projection PTX
byte for byte.

On equal inputs the next vision GELU changed 24 BF16 values out of
1,377,280 in the first block. Comparing each block against the earlier
Zig tanh formula on its own CUDA input found 429 BF16 differences
across 27 blocks. The three invoice losses were 2.07804, 2.21837 and
2.40373. The first report took 51.94 s and the two warm updates took
0.808 and 0.801 s. The tape transferred 96 bytes for three post-update
reports. The earlier 24-byte figure excluded the separate factor norm
copies, which added 5,632 bytes per update.

With the v4 attention schedule unchanged, the device optimizer reproduced all 16 step
losses and gradient norms from the earlier four-class run. The adapter
and optimizer files were byte-identical. CUDA tests also exercised
misaligned multi-chunk factors and checked that nonfinite loss or
gradient leaves the weights and both moments untouched.

##### Four-class activation memory

The task and rank match the earlier four-class comparison below.
Each run performed 16 updates and included evaluation before and after
training. Both v5 runs reduced held-out token NLL from 4.374 to 0.378,
with 14/16 tokens correct and 6/8 exact pages.

| Native mode | Warm mean s/update | Synchronized s/update | Peak GiB |
| --- | ---: | ---: | ---: |
| Retained | 0.849 | 0.855 | 27.57 |
| Checkpointed | 1.089 | 1.089 | 23.13 |

Replaying all 67 blocks saved 4.44 GiB at a cost of 28% more warm
update time. The replayed run used 1.97 GiB less than the earlier
25.10 GiB host-grouped path while retaining all packed experts on the
GPU. Both v5 paths wrote identical adapter and optimizer bytes, and
every loss and gradient norm matched. Warm times cover updates 2–16.
The synchronized window includes all updates. A separate process
resumed a retained one-step v5 checkpoint in checkpointed mode.
Steps 2–16 reproduced every loss and gradient norm and the final
adapter and optimizer bytes. All 704 initial A matrices matched
the initialization used for the extended PyTorch comparison.

##### Earlier v4 device routing and ordered normalization

We trained rank-four LoRA on all 704 decoder and vision targets of
RadixArk Qwen4-35B-A3B-NVFP4. The longer run used eight training pages
and four held-out pages per class across all 16 RVL-CDIP classes. No
page repeated. The longer user question gave 235 or 236 positions
including the image and teacher-forced prefix.

| Held-out measure | Before | After 128 updates |
| --- | ---: | ---: |
| Mean token NLL | 1.01068 | 0.62872 |
| Correct tokens including turn end | 125/156 | 141/156 |
| Exact teacher-forced pages | 33/64 | 49/64 |

The synchronized update window took 181.45 s (1.418 s/update), with
31.38 GiB peak in the native CUDA ledger. The full process took 286.21 s
including loading, two validation passes and saving. Both LoRA factors
were active at every target on the final step. The tape processed
19,287,040 selected routes across training and validation with zero
routing readbacks. Its 256 reads were the training losses and validation
logits. Sampling every five seconds showed one other 208 MiB context.
The run had no exclusive GPU reservation. The shorter benchmarks below
use different prompts and class counts.

Repeating the four-class, 16-update task described below with device
routing took 13.63 s in the synchronized window (0.852 s/update).
Updates 2–16 averaged 0.850 s with a median of 0.850 s. Sizing large
allocations to their payload reduced peak memory from 29.23 GiB to
27.57 GiB. Keeping all experts resident still cost 2.47 GiB over the
earlier host-grouped run. The two device loaders produced byte-identical
adapters and optimizer states. Held-out NLL fell from 4.440 to 0.399,
with 14/16 correct tokens and 6/8 exact pages. Resuming v4 from a
separate one-step run reproduced all 15 subsequent losses and gradient
norms, the final adapter and optimizer state byte for byte. The resumed
window averaged 0.855 s/update at the same peak.

The fastest earlier PyTorch run averaged 3.891 s per warm update.
The resulting 4.58× ratio compares separate runs on a shared host.
We did not rerun PyTorch or compare the longer task against it.

On the 320-patch invoice, all 368,640 inputs to the first vision
LayerNorm matched the earlier Zig implementation exactly. Parallel
statistics changed 136 BF16 projection inputs. The first difference
occurred at index 987. Ordered FP32 statistics on CUDA restored all
368,640 normalized values exactly. The next rotary operation changed
five BF16 values. With matching input tensors, attention changed 33
BF16 outputs and had maximum absolute FP32 error 0.00000263.
These differences can propagate through later rounding and top-k
choices. The historical loss trajectory remains different.

On a non-square synthetic expert bank, grouped CUDA and cuBLAS agreed
after BF16 rounding on every output, input adjoint and gate adjoint.
The largest FP32 difference was 2.98e-8. CUDA 13.0 on SM121 reported
30 registers for ordered normalization and 40 each for grouping and
packed projection. None spilled. The 99 prior entries in the two images
kept their register, stack and spill counts.

The three-step invoice run selected 111,360 routes, ran 720 grouped
projections and read back only 24 bytes through the tape, all losses.
The base head and target projection digests stayed unchanged.
The pre-update losses were 1.80855, 2.08846 and 1.53614. This check
measures numerical drift and transfers.

The loader validates the packed tensors, orders them by shard and
transfers spans of up to 64 MiB. Coalescing reduced the expert payload
copies from 92,160 to 329, excluding address tables. Before enabling
concurrent hashing, the coalesced and uncoalesced builds wrote identical
adapter and optimizer files. On the shared host, the first report
took 154.61 s with coalescing versus 142.71 s without. The
final loader overlaps the head and projection digests with expert
upload and joins both workers before executing the model. Its first
report arrived at 54.29 s without initial evaluation and the next two
updates took 0.807 and 0.806 s. The adapter matched the earlier
coalesced run byte for byte. Contention and filesystem cache state
varied, so the timings cannot isolate the effect of overlap. The initial
load now includes all experts, even on a short run. Compare time from
process start, since the update window excludes the initial upload.

##### Previous device rows with host grouping

On one GB10, we fine-tuned the decoder and vision tower together on
eight RVL-CDIP pages from four classes, twice through in file order.
We scored eight disjoint pages before and after training. Each update
used one 124-position input and supervised the label and turn end.
All runs used the same RadixArk NVFP4 checkpoint, 704 rank-four targets,
15,762,208 trainable FP32 values and the optimizer settings below. The
comparison loads the initial A factors from a one-update native run.
The initial zero B makes the first A gradient zero. B starts at zero
again for the comparison.

| Implementation | Mean s/update | Median s/update | Peak GiB | Held-out token NLL | Exact pages after |
| --- | ---: | ---: | ---: | ---: | ---: |
| Zig/CUDA with gradient reuse | 1.368 | 1.264 | 25.10 | 4.357 → 0.275 | 6/8 |
| PyTorch, fused recurrence, retain experts | 3.891 | 3.707 | 58.43 | 4.063 → 0.377 | 5/8 |
| PyTorch, fused recurrence, recompute experts | 6.261 | 6.240 | 27.41 | 4.063 → 0.379 | 5/8 |
| PyTorch, fallback recurrence, recompute experts | 7.351 | 7.257 | 28.23 | 4.053 → 0.201 | 7/8 |

Timings cover updates 2–16. We measured wall time between native step
reports and timed synchronized PyTorch steps with batches prepared
ahead of time. Native training includes image preparation. The separate
native window including the first update and final optimizer drain took
22.38 seconds. Both measures exclude model loading and validation.
A second native run averaged 1.431 s per warm update with the same
peak allocation and identical checkpoints. The two runs were 2.72–2.84×
as fast as the fastest PyTorch run on this workload. The machine was
shared during testing. Use these timings as estimates.

Initial validation warms the model before the timed updates. In the
one-step initialization run without validation, the first step took
38.95 seconds inside the update window. The first report arrived
65.02 seconds after process launch. The tape counted 31,882 projection
calls and 41 device-to-host reads during that step. Forty returned the
selected expert IDs and one returned label losses, totaling 158,728
bytes. These counters exclude the optimizer's norm reads and checkpoint
writes.

Peak allocations use the native device ledger at the end of the training
window and PyTorch's CUDA allocator high-water mark. The counters have
different coverage and exclude host memory. Recycling gradients reduced
the native peak from 29.10 to 25.10 GiB while preserving every adapter
and optimizer checkpoint byte. Native training used 592 attention
backward calls and 480 recurrent backward calls across the 16 updates.
Resuming after step one reproduced every subsequent loss and gradient
norm, the final adapter and the optimizer checkpoint byte for byte.

PyTorch 2.13.0+cu130 with Transformers 5.22.1 used SDPA, grouped expert
matmuls and fused AdamW. The fused runs used Flash Linear Attention
0.5.2 and causal-conv1d 1.7.0. Precision and rounding differ between engines,
including the starting scores. Exact match requires every teacher-forced
token, including turn end. The small sample cannot establish a quality
ranking.

A separate native run used one pass over 64 different pages across 16
classes, with 32 held out. Inputs had 152 or 153 positions. The synchronized update window took 84.73 s
(1.324 s/update) and peaked at 28.48 GiB. Held-out token NLL fell from
0.771 to 0.365, correct tokens rose from 63/78 to 69/78 and exact
pages rose from 17/32 to 23/32. Reloading the adapter reproduced the
final scores. These earlier PyTorch timings cover only the four-class task.

Follow the [live build instructions](#run-a-live-plan) to set `trainer`.
In `zig/pkg/inference`, use fresh directories with the RVL-CDIP scans
available locally.
Only the optional comparison commands require PyTorch.

```sh
python3 scripts/glide/qualify_decider_field.py prepare documents field-docs
python3 scripts/qwen4/training_fixture.py scans --documents field-docs
"$trainer" live "$MODEL_DIR" joint scans/train.jsonl seed --steps 1
ANTFLY_TRAIN_WINDOW=1 "$trainer" live "$MODEL_DIR" joint scans/train.jsonl joint16 \
  --steps 16 --eval-dataset scans/eval.jsonl
# On the qualified GB10 and cuBLASLt version, check the grouped reference.
ANTFLY_TRAIN_WINDOW=1 "$trainer" live "$MODEL_DIR" joint scans/train.jsonl grouped16 \
  --steps 16 --eval-dataset scans/eval.jsonl --expert-schedule grouped
cmp joint16/adapter_model.safetensors grouped16/adapter_model.safetensors
python3 scripts/qwen4/training_fixture.py full --documents field-docs --full-documents
ANTFLY_TRAIN_WINDOW=1 "$trainer" live "$MODEL_DIR" joint full/train.jsonl joint64 \
  --steps 64 --eval-dataset full/eval.jsonl
python3 scripts/qwen4/training_fixture.py long --documents field-docs --long-documents --test-per-class 16
ANTFLY_TRAIN_WINDOW=1 "$trainer" live "$MODEL_DIR" joint long/train.jsonl joint128 \
  --steps 128 --eval-dataset long/eval.jsonl
# Score a fixed adapter on a separate, balanced 256-page test split.
"$trainer" score-live "$MODEL_DIR" joint long/test.jsonl joint128
ANTFLY_TRAIN_WINDOW=1 "$trainer" live "$MODEL_DIR" joint scans/train.jsonl checkpointed \
  --steps 16 --eval-dataset scans/eval.jsonl --activations checkpointed

# Optional comparison with the same one-step initialization
compare_qwen4_joint() {
  python3 scripts/qwen4/benchmark_live.py "$MODEL_DIR" seed \
    scans/train.jsonl scans/eval.jsonl --steps 16 "$@"
}
compare_qwen4_joint --fused --retain-experts
compare_qwen4_joint --fused
compare_qwen4_joint
python3 scripts/qwen4/benchmark_live.py "$MODEL_DIR" seed \
  long/train.jsonl long/eval.jsonl --steps 128 --fused --retain-experts
```

#### Earlier invoice comparison through v3

The first four runs exposed projection outputs to the host. Their
pools counted selected saved values. The v3 pool also held the
forward rows and their gradients.

On GB10, the rank-4 run repeated a single invoice for three updates
with seed 7 and learning rate 0.0001. The trainer ran with an empty
executable search path. Times are wall seconds between consecutive
step reports, excluding startup, evaluation and checkpoint publication.
Other processes shared the GPU for part of the test. These are short
observations with different levels of contention.

| Execution | Step 2 (s) | Step 3 (s) | Pre-update losses |
| --- | ---: | ---: | --- |
| Original host optimizer | 25.75 | 25.43 | 2.80206 → 2.37080 → 1.77587 |
| CUDA optimizer, scan replay | 16.57 | 16.04 | 2.80206 → 1.99773 → 1.80648 |
| CUDA optimizer, retained scan | 21.93 | 19.99 | 2.80206 → 1.99773 → 1.80648 |
| Retained scan and shared inputs | 16.59 | 15.77 | 2.80206 → 1.99773 → 1.80648 |
| CUDA device rows and gradient reuse (v3) | 4.15 | 4.89 | 1.80928 → 1.88996 → 1.81236 |

The device-row run had 93,288 projection calls and 123 tape reads,
all for routing and loss. The first report took 109.91 seconds including
startup. The GPU was busy with another workload. The invoice, prompt,
head and target weights matched the earlier run. The initial loss differs
before any optimizer update. Moving reductions and nonlinear functions
to CUDA changes rounding before the BF16 projections, and the runs
visited different expert groups (29,604 vs 29,564 total visits).
The v4 investigation above traced the first difference to LayerNorm.
Use this check for latency and transfer counts only.

The earlier shared-input run averaged 16.18 seconds for the two warm updates against
25.59 seconds for the control. The first report took 81.70 seconds
including startup, versus 81.47 seconds for the control. Over all three
updates, 29,564 active expert group visits required 240 routed stream
fences. The tape also counted 4,473 matrix fences. These counters cover
the named operations only. Both LoRA factors received nonzero gradients
at all 704 targets on the last update.

In the earlier shared-input run, GPU reduction order and optimizer
arithmetic changed the training trajectory. At step one the loss differed by 0.00000054 and the
gradient norm by 0.027% from the host run. Subsequent losses diverged.
An earlier CUDA activation implementation using device `expf` produced
2.11384 on step one. A layer audit isolated BF16 midpoint changes in
the SiLU product. The selected CUDA schedule follows Zig's ordered
FP32 arithmetic up to conversion. A device regression test compares
262,147 outputs and both input adjoints to the Zig reference.

CUDA 13.0 `ptxas -arch=sm_121` reported 14 registers for gather, 20
for SiLU, 32 for combine and 40 for route weight gradients, with no
spills. The 23 existing entries retained their register, stack and
spill counts. The same source regenerates byte-identical PTX.

The `cuda` object in `result.json` reports invocation totals and
high-water allocations. The retained scan removed 30 forward replays
per update. It raised the saved pool from 1,691,123,264 bytes to
2,038,950,464 bytes. Sharing immutable inputs across LoRA projections
avoided 485,588,992 upload bytes per update and reduced the saved pool
to 1,553,361,472 bytes. The separate scratch pool used 24,736,768
bytes. Neither pool includes frozen weights, optimizer slots, BLAS
workspace or host allocations.

The scan replay and retained runs produced byte-identical weights and
optimizer checkpoints. A separate run resumed after step one with
input reuse enabled. Both the adapter file and the optimizer checkpoint
matched the uninterrupted final build byte for byte. On a held-out news
article, token loss fell from
3.80028 at step one to 3.27774 at step three. Both predictions got
two of three tokens right and missed the complete answer. This is a
resume and scoring smoke test, with no evidence of higher accuracy.

### Run a live plan

Use a local model directory with the indexed shards, tokenizer and image
processor files. Supply one JSON object per line. The final assistant
reply and its turn-end token are the supervised suffix.

```json
{"image":"scan.png","messages":[{"role":"user","content":"Name the document type."},{"role":"assistant","content":"invoice"}]}
```

For `vision` and `joint`, put one image beside the JSONL file and use
its basename. The image belongs to the last user turn. Omit the image
for `decoder`. Limits are 256 input positions including image tokens
and the teacher-forced prefix, 32 supervised tokens including turn end,
768 image patches and rank 1–64. Each update consumes one row, cycling
through the file. Initialization uses seed 7, alpha equal to rank,
global clipping at 1 and AdamW with zero weight decay.

```sh
cd zig/pkg/inference
zig build qwen4-train-cuda test-cuda-frozen-head-training -Dcuda=true -Dmetal=false -Doptimize=ReleaseFast -Dstrip=true
trainer="$PWD/zig-out/bin/antfly-inference-qwen4-train-cuda"
"$trainer" plan "$MODEL_DIR" joint 4
"$trainer" live "$MODEL_DIR" joint train.jsonl first --steps 1
"$trainer" live "$MODEL_DIR" joint train.jsonl second --steps 2 \
  --resume-state first/training_state.safetensors --eval-dataset eval.jsonl
"$trainer" score-live "$MODEL_DIR" joint eval.jsonl second
"$trainer" generate-live "$MODEL_DIR" joint prompts.jsonl second --max-tokens 2
"$trainer" merge "$MODEL_DIR" second merged
"$trainer" generate-live "$PWD/merged" joint prompts.jsonl - --max-tokens 2
```

Use fresh output directories. Each published adapter contains the
PEFT config and weights, `plan.json`, `result.json` and a checksummed
optimizer checkpoint. Resume uses a total step count. Keep the same
training records, rank, scope, learning rate and base. The identity
covers the plan, head and target projection bytes, tokenized training
inputs, images and optimizer settings. It does not hash every frozen
expert. Ordered tiles use a separate v7 optimizer identity. Resume v6
packed runs with `--expert-schedule packed_tiles` and v6 grouped runs
with `--expert-schedule grouped`. Switching schedules requires a fresh
optimizer state. Adapter weights keep
the same PEFT layout. In the earlier decoder test, resuming
after one step reproduced the uninterrupted two-step adapter byte for
byte. A changed learning rate was rejected.

For generation, omit the final assistant message from each prompt.
The native CLI greedily recomputes the prefix at each step, up to 32
generated tokens. Use `-` to run without an adapter. This checks the
native model path independently of HTTP serving. Multi-image inputs,
video, long contexts and live HTTP adapter attachment remain unqualified.

### Precision after merging

The decoder merge changed 594 projections across five copied shards.
It verified 21,232,510,604 frozen bytes. An independent FP32 matrix
product and BF16 rounding check matched all 1,772,437,504 target
elements, of which 80,690,251 changed. Unaffected shards may be hard
linked to the source and must remain immutable. Applying the same
adapter again to the merged model failed the projection digest check.

Test merged quality before deployment. The live adapter computes an
FP32 residual separately. The merge rounds the sum into the BF16 base.
For a two-token queue prompt the live adapter returned `Red` and turn
end, while the merged model began `**Red`. A correct weight conversion
does not guarantee identical greedy output.

### Small held-out document check

The original check below used the host optimizer.

Use the [Decider field fixture](../glide/qualify_decider_field.py) with
the pinned RVL-CDIP scans available locally. The preparation script
selects two examples per class per split and rejects duplicate images.

```sh
python3 scripts/glide/qualify_decider_field.py prepare documents field-docs
python3 scripts/qwen4/training_fixture.py scans --documents field-docs
"$trainer" live "$MODEL_DIR" joint scans/train.jsonl joint-scans \
  --eval-dataset scans/eval.jsonl --steps 8 --rank 4 --learning-rate 0.0001
"$trainer" score-live "$MODEL_DIR" joint scans/eval.jsonl joint-scans
```

| Teacher-forced metric on eight held-out pages | Before | After |
| --- | ---: | ---: |
| Mean token negative log likelihood | 4.11590 | 0.53670 |
| Correct tokens | 8/16 | 13/16 |
| Exact label and turn end | 0/8 | 5/8 |
| Whitespace-trimmed first label | 5/8 | 5/8 |

A second eight-update run reproduced every adapter byte, with nonzero
gradients for both factors of all 704 projections on the final step.
The standalone scoring process reloaded those weights and reproduced
the after-training scores. A separate greedy generation check on one
invoice produced the token ` invoice` followed by turn end.

The classes are invoice, form, letter and memo. Each label occupies one
token. The improved exact score includes stopping behavior. First-label
accuracy stayed flat. This short run checks training and serialization.
It cannot establish a general classification improvement.
