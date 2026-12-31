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

## Decoder and multimodal LoRA qualification

The live trainer runs the pinned 35B-A3B NVFP4 checkpoint on one GB10
through the [shared Zig plan](../../../../../docs/design/inference/training-graph.md).
The head benchmarks above cover a different workload. The live trainer
requires CUDA and the native tokenizer. The training and scoring paths execute in Zig and CUDA.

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

#### Grouped recurrent backward on GB10

For sequences of at least 64 tokens on SM121, the shared D128 CUDA plan
replays short chunks from saved boundary states. Each Qwen4 key head
has two value heads. A warp replays ten tokens for the pair and sums
their query and key gradients in head order before the channel reduction.
The number of keys processed together fits the previous one-key scratch
allocation. Shorter sequences and other devices use the generated striped
schedule. The `chunked_scan_vjps` counter reports how many of the
`retained_scan_vjps` calls took the chunked path.

On a GB10, the rank-4 joint run used the same eight document images,
all 704 targets and `--expert-schedule ordered_tiles` for both binaries.
Each arm trained for nine updates. Timings cover the intervals between
update reports after the first update, excluding loading and publication.
With retained activations, the two baseline runs bracketed the two
candidate runs. Median update time fell from 874 to 662 ms and p95
from 880 to 668 ms. Both peaked at 27.57 GiB of tracked device memory.
After the shared decoder integration, a repeat with the same GPU code
measured 951 and 683 ms. Other CUDA processes ran during the first
baseline of that repeat.
All 270 recurrent backward calls per candidate run used chunk replay.
The adapters and optimizer checkpoints matched byte for byte.

With checkpointing the same comparison measured 1,159 and 923 ms per
update, with a 23.13 GiB peak for both. A second CUDA process was present
during the first baseline and candidate runs. A repeat measured 1,213
and 959 ms, with contention during the last baseline. Treat these as
shared-device timings. Across both comparisons, runs with no other
observed CUDA process measured 1,160–1,162 ms for the baseline and
923–968 ms for the candidate. Both schedules matched the retained
adapters and optimizer state byte for byte.

On GB10 the generated schedules for one, two and three value heads per
key matched the striped gradients byte for byte on complete and partial
tiles, including a short final stripe. Independent finite differences
cover the input and both gate projections.

CUDA 13.0 assembled all 59 entries without spills for SM80, SM89, SM90,
SM100, SM110, SM120 and SM121. The 11 kernels moved into generated
regions kept their original instructions on all seven targets. Only the
two existing single-head scan and replay entries changed instructions.
The four new entries cover the two grouped schedules. On SM121 the
two-head boundary scan uses 64 registers per thread and replay uses 142.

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
v6 quality results concern a different schedule.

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
zig build test-cuda-frozen-head-training -Dcuda=true -Dmetal=false
zig build qwen4-train-cuda -Dcuda=true -Dmetal=false -Doptimize=ReleaseFast -Dstrip=true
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
training records, rank, scope, learning rate, expert schedule and base.
Live training hashes every indexed weight shard, including the frozen
experts. The scan overlaps weight loading and runs once per launch.
The optimizer identity also covers the plan, head, target projections,
tokenized examples, image bytes, GPU compute capability, cuBLASLt version
and optimizer settings. Check `base_shards_blake3` and `cuda_math` in
`result.json` when moving between machines. Switching arithmetic,
expert schedules or repacking the base requires fresh optimizer state. Checkpoints
written before the full-base check cannot resume. Existing PEFT adapters
retain their layout and can still be scored or merged.

The trainer preflights the training and evaluation records before the first
update. It retains the JSONL text and a digest per example. Image bytes,
tokenization scratch and rotary positions are released after each example.
Changing an image in place after preflight stops training on its next use.

In the earlier decoder test, resuming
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

### Longer runs on earlier revisions

An earlier serial packed run (v6) trained for 128 updates using 128
distinct RVL-CDIP pages. On a separate 256-page test set, exact
teacher-forced answers rose from 136 to 173 and token NLL fell from
1.0994 to 0.6714. The 31.38 GiB peak covers native device allocations.
The ordered schedule has been checked on the shorter fixture above.

The v5 comparison trained on the same 128 pages, with 64 validation
pages. Native averaged 1.389 s per update with 31.38 GiB peak allocation.
PyTorch with fused recurrence averaged 4.825 s with 70.98 GiB. Both
finished at 48/64 exact pages. Initial predictions and allocator
accounting differed. These historical results cannot establish the
speed or accuracy of the current ordered schedule.
