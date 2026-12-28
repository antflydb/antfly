# Perplexity Decider v1.2 on CUDA

See the [GB10 follow-up review](../../../../../docs/design/inference/decider-bf16-qualification.md)
for the current regression results, held-out vision LoRA experiment and serving cost.

Use a local, unmodified BF16 safetensors checkpoint with Antfly's typed decision
API and the CUDA backend. Keep the tokenizer, config, shard index, all model
shards, `readout.safetensors`, `decision_config.json` and `joint_config.json`
together. The CUDA decisions API, trainer and teacher exporter accept
text and still images. Training and optional NF4
inference start from these same dense files. GGUF and prequantized
checkpoints are unsupported.

| Checkpoint | Hidden width | Layers | Key and value heads in linear attention |
| --- | ---: | ---: | ---: |
| [Flash v1.2](https://huggingface.co/perplexity-ai/pplx-decider-flash-v1.2/tree/281b36bf3a1107754a1c9ad5ae30851ac83579c3) | 2,560 | 32 | 16 and 32 |
| [Decider v1.2](https://huggingface.co/perplexity-ai/pplx-decider-v1.2/tree/9ae201ab9bf1314b805c19ac4e8d58edcae41a0a) | 5,120 | 64 | 16 and 48 |

Both pinned revisions include the publisher's tokenizer regex fix. Their
`tokenizer.json` SHA-256 is
`2f4dd754486e96054d0c841ddde816748be0116cbbc8ba8b5311ae4853432a21`.
The release manifests still list the earlier tokenizer hash. Use the file from
the pinned revision for capture and inference.

## Joint decisions

The loader requires format 2 and the version 3 inline-readout protocol. Both
snapshots use the bare Qwen3_5Model tensor prefix `language_model.`. Full
attention spans all real tokens of a state and its questions. Linear attention
runs causally and resets at each state boundary. Each layer runs once.

Each numbered question ends with `<|fim_suffix|>` (token 248062). The last
layer computes queries, residuals and the MLP only at these positions while
keeping keys and values for the full sequence. The session takes right-padded
`input_ids` and `attention_mask` of shape [B,T], and row-local `readout_index`
of shape [B,Q]. CUDA projects the Q marker states per item to [B×Q,255].
The host applies the checkpoint temperature and a softmax over each question's
valid options. Predicate codes enumerate false first. Responses use Antfly's
original label order.

Questions can influence one another. Submit separate requests to isolate them.
The adapter bisects an oversized question list and repeats the complete state in
each half. The effective limit is the smaller of the executor limit and the
checkpoint limit (262,144 tokens by default, subject to available memory).
A single oversized question fails before any forward pass. Token usage
counts the actual sequences, including any repeated state and template tokens.
The padded batch budget controls grouping of complete sequences.

## Training and distillation

Use `train-decider` and `merge-decider` for new jobs. The `train-glide` and
`merge-glide` names still use the same executables. CUDA training, evaluation
and teacher export accept flat GLiDE rows with `instruction`, `options` and
`target` as a single choice. Each line may use either the flat or joint schema.
The teacher always writes joint records. See the [migration guide](../../../../../docs/guides/models/glide.mdx#migrate-from-glide).

Each joint JSONL line holds one state and its questions. A training line
can combine gold and teacher labels.

```json
{"text":"I was charged twice.","questions":[{"instruction":"Who owns this?","options":[{"key":"billing","description":"payments"},{"key":"support","description":"technical issues"}],"target":0},{"kind":"noul","instruction":"Is this urgent?","options":[{"key":"true","description":"Yes"},{"key":"false","description":"No"}],"teacher_probs":[0.15,0.85]}]}
```

- Use `choice` (default), `score` or `noul` and 2 to 255 ordered options.
  For `noul`, list `true` with description `Yes`, then `false` with description
  `No`. Training and teacher export reject custom predicate descriptions
  because the typed API always uses these defaults. Put any additional
  criteria in the instruction. Both zero-based `target` and
  `teacher_probs` follow the supplied order. The trainer handles the checkpoint's
  reversed predicate codes. Supply one finite probability per option summing to one.
- A single label source has full weight. When both are present, `teacher_weight`
  (default 0.5, range 0 to 1) mixes teacher probabilities with the one-hot
  target. Loss is cross-entropy over valid options at checkpoint temperature.
  Evaluation prefers gold labels. Without gold, accuracy measures agreement
  with the teacher's top option.
- Each state must fit a single joint prompt. Keep training and evaluation
  prompts disjoint. Each split is limited to 64 MiB. Optimizer batches
  count decisions, including individual questions in the same state.
- `feature_batch_rows` (default 32, allowed 1–32) limits the number of
  text requests in a frozen backbone forward. Adjacent requests can share
  a forward when they have equal marker counts and at most 4,096 padded
  tokens together. Longer prompts run alone. Sorting for the forward
  preserves the original question and example order in the optimizer.
  Use 1 to reproduce the earlier single-request feature shapes. Changing
  shapes can change FP16 rounding and the subsequent optimizer trajectory.

### Image-conditioned decisions

Provide `image_paths` in the order the model should see the images. The
training state can omit `text` when it has at least one image. Paths
are local to the split file or absolute. The exporter writes absolute paths,
so keep the resulting JSONL private and make the assets available to the
student. The split digest covers the prepared patches and token IDs.

```json
{"text":"Read the settings.","image_paths":["screen.png"],"questions":[{"instruction":"What is the status?","options":[{"key":"pending","description":"Pending"},{"key":"ready","description":"Ready"}],"target":1}]}
```

An image request runs separately, with one vision span per image before
the escaped state. All questions use the same patches. Decider v1.2 uses
64–1,600 merged tokens per image. Readout and decoder adapters keep the
vision tower frozen.

For `POST /ai/v1/decisions`, use a user message with ordered
`input_image` parts containing inline data URLs and optional `input_text`.
The server checks for `visual.patch_embed.proj.weight` in the selected
checkpoint before advertising image inputs. The local training file
paths above are never needed by the client.

### Experimental vision LoRA

**Use FP32 for the training reference.** On both checkpoints, rounding
intermediate values to the publisher's inference precision substantially
changes the gradients. On 27B it can reverse the direction of an update.
Keep the base checkpoint and evaluate the merged model on a separate
validation set before deployment.
For image-conditioned fine-tuning with a frozen tower, leave `target`
at its default.

Antfly can train low-rank adapters inside the image encoder on either
checkpoint. Set `"method": "lora", "target": "vision"` in the job below.
At least one training state must have images. The decoder and decision
head stay frozen. The default target is the last encoder block's
`mlp.linear_fc2` projection. To select more projections, add these fields
to the job.

```json
{
  "vision_layers": "all",
  "vision_modules": ["attn.qkv", "attn.proj", "mlp.linear_fc1", "mlp.linear_fc2", "merger.linear_fc1", "merger.linear_fc2"]
}
```

`vision_layers` selects `last` or `all` for the 24 Flash or 27 large
encoder blocks. The two merger projections occur once per model. The
full list above targets 98 matrices on Flash and 110 on 27B. Training
stores FP32 adapter factors and rounds effective projections to BF16.
The trainer keeps the publisher's BF16 pixel preprocessing. It widens each
frozen projection on the device for FP32 products in both directions,
then releases the temporary matrix. This avoids both repeated rounding
of small gradients and a second expanded copy of the whole model.
The report records `projection_math` separately from `projection_dtype`.
Merge the adapter into the original dense checkpoint with `merge-decider`.
This target supports LoRA only.

Each update counts decisions. Questions that share a state and update
share a forward and backward pass. The trainer places loss gradients
at their respective markers and differentiates each decoder layer once
in reverse order. If an update boundary falls between questions, both
forwards retain the whole joint prompt. Text-only decisions contribute
to the batch loss with zero vision gradient. Optimizer moments still
advance. Long states can require substantial memory for saved activations
and quadratic attention matrices. Start with small images and batches.

#### Evaluate the adapter with inference precision

Set `"vision_eval": "inference"` on a Decider vision LoRA job to run
the held-out states through the CUDA inference forward. This changes
`initial_eval`, `final_eval` and, when captured, `eval_logits.safetensors`.
The training split, optimizer and gradient arithmetic stay in FP32.
The default `"training"` retains the FP32 validation reference. The
report records the choice in `vision_eval`.

For native BF16 vision LoRA, use `vision_eval=training` and follow
the [BF16 merge and reload procedure](#shared-bf16-multimodal-forward).

Inference evaluation constructs the effective projections on the GPU,
rounds them to BF16, and presents them to the vision tower in the
checkpoint loader's storage type. Only the selected projections need
additional weight storage. The original weights stay resident and
unchanged. The tower borrows the replacements for the validation pass
and checks that it used every selected projection. The held-out states
use complete requests, including text-only and multi-image inputs.
Check the exported adapter again after merging. The validation forward
does not exercise checkpoint serialization or loading.

#### Control training split scoring

Vision LoRA scores the entire training split before and after training
by default. Set `"vision_train_metrics": false` to skip both passes.
The trainer still records every update loss in `step_nll` and scores the
held-out split before and after training. The report then contains
`"training_metrics": "disabled"` and JSON nulls for `initial_train` and
`final_train`. All ranks must use the same setting.

For one epoch with scoring disabled, a training image only needs
cached features if its questions cross an optimizer batch boundary.
The decoder can use the remaining budget. The first encoder pass
then falls inside the training window, so compare the total job time
as well as the update time. In `measure_decider_vision.py`, use
`--skip-train-metrics` and compare `wall_ns` for the trainer process
and `elapsed_ns` for the synchronized updates. Use the same scoring
setting on both sides of a cache comparison.

#### Frozen BF16 vocabulary

Joint BF16 vision LoRA with training-mode evaluation loads only the
embedding rows used by the encoded training and validation prompts.
This includes image placeholders. Selection runs after both splits
pass input validation. Only the embedding lookup sees compact token
IDs. Scoring, visual spans, position IDs and exported adapters keep
their original meaning.

The report field `embedding_rows` counts rows on the device. It
contains the full count when every row is needed or pinned staging
is unavailable, and is null for jobs outside this path. The table
belongs to the job and uses space outside `vision_cache_mib`.
For load comparisons, include process time. The model load log
ends before input validation and the selected row upload.

#### Reuse training activations

For Decider vision LoRA, set `"vision_cache_mib": 1024` in the job to
allow up to 1 GiB of extra activation storage per GPU. The
default is zero. The budget excludes model weights, ordinary training
buffers, attention workspaces and allocator overhead. Leave headroom for
those when selecting a budget.

With a positive budget the trainer requests exact-size temporary
buffer reuse so that a small saved activation cannot retain a large
projection workspace. When a new size would exceed the idle pool's
limits, the allocator evicts the least recently used idle buffers first.
Explicit CUDA temporary cache settings take precedence.

With space available, the trainer saves each training image's features
immediately before the first adapted encoder block or merger. It
verifies the prepared input digest on every visit. Any change to the
input fails the job. Adapting all encoder blocks disables this reuse.
Evaluation images never enter the cache. On the compact SM121 BF16
path, the encoder has already rounded these features to BF16. The
cache stores two bytes per feature and widens it on each hit. Other
paths transfer ownership of the four-byte features to the cache.

With the experimental BF16 decoder on SM121, each block keeps its
input and the residual after the mixer as two BF16 tensors. The first
embedding retains its original precision. This replaces the FP32
decoder checkpoints and works even with a zero cache limit. Backward
runs the mixer gradient directly from the saved residual and block
input.

For short sequences, the decoder can use part of its existing 256 MiB
recurrent replay budget to hold rounded recurrent outputs and pairs
of pre-activation MLP projections. It reserves space for the scan
boundaries of the longest image-bearing training prompt first. A
single prompt requiring multiple stripes disables these extra
checkpoints for the whole job. Text-only rows and validation prompts
do not affect that choice. Using spare capacity on short inputs can
still raise peak process memory. These tensors live for one
forward/backward pair. The report records their peak payload in
`decoder_replay_checkpoint_peak_bytes`, separate from the optional
cache. Long scans that require multiple stripes keep recomputing
the projections unless the optional cache holds them.

For each image-bearing training state, the remaining optional budget
can retain a suffix of decoder blocks. On the SM121 BF16 path, this
pays for the mixer inputs, the two pre-activation MLP projections
and the rounded recurrent output for sequences of at least 64 tokens,
all in BF16. Other paths charge FP32 storage for the projections and
post-mixer residual. Backward releases saved tensors in reverse order.
No decoder activations survive an optimizer update.

The report gives the peak budget charge in `vision_cache_peak_bytes`,
including the frozen image features. `vision_frozen_bytes` gives the
final size of those features alone. The trainer also reports the
number of reused image prefixes in `vision_prefix_hits` and the total
number of block visits with optional projections in `decoder_blocks_saved`.
The counters include training split scoring when enabled.

During vision LoRA, text-only decisions have no path to the adapter.
After verifying the input digest, the trainer reuses their individual
losses and correctness flags. These scalar values preserve the original
batch denominator and marker order even when questions span updates.
The activation budget only controls device tensors.

To compare a native BF16 training run with an uncached control,
call `measure_decider_vision.compare_bf16(run, reference)` with both
output directories as `Path` objects. Use `capture=False` for runs
without trajectory capture. The check requires both BF16 training
flags and compares every loss, score and exported tensor file.
For a 27B document epoch with 275-token prompts on GB10, the tested
throughput configuration used `"vision_cache_mib": 2304`,
`"vision_train_metrics": false` and
`ANTFLY_INFERENCE_CUDA_TEMP_CACHE_MB=4096` with the shared BF16 vision
and decoder options. The last setting caps idle temporary buffers.
It is separate from the activation budget and can increase peak memory
on longer or variable-length prompts. Start with the defaults when
memory is tight.

`measure_decider_vision.py` records load phases in `model_load_ms` when
the trainer emits them. On Linux, divide `resident_pages` by
`checkpoint_pages` to check how much of the model was in the filesystem
cache at launch. Missing counters mean the query was unavailable.
Use `--nvml-device` to record process peaks and check for shared samples.

See the [cache checks](../../../../../docs/design/inference/decider-bf16-qualification.md#frozen-vision-features-and-mixed-length-training)
for document results and [GB10 timings and memory](../../../../../docs/design/inference/decider-bf16-qualification.md#decoder-projection-and-replay-measurements)
for the current defaults and [activation budgets](../../../../../docs/design/inference/decider-bf16-qualification.md#activation-memory)
for the earlier cache experiments.

### Teacher export

To generate soft labels, run the teacher first. The input may omit all labels.
The exporter preserves gold targets and replaces any existing teacher probabilities.
Use a fresh output directory for each command. The teacher and student can
run sequentially on the same GPU. Set `TEACHER` and `STUDENT` to absolute
checkpoint directories and place your data under `$R`.

```sh
# Run from zig/pkg/inference
R="$(git rev-parse --show-toplevel)/.benchmark-results/decider"
mkdir -p "$R"
zig build train-decider -Dcuda=true -Dmetal=false -Doptimize=ReleaseFast -- \
  --teacher "$TEACHER" "$R/train.jsonl" "$R/distill"

cat > "$R/job.json" <<EOF
{
  "model_dir": "$STUDENT",
  "train_file": "$R/distill/teacher.jsonl",
  "eval_file": "$R/eval.jsonl",
  "output_dir": "$R/adapter",
  "method": "lora",
  "rank": 8, "alpha": 16, "epochs": 3, "batch_size": 8,
  "learning_rate": 0.0001, "teacher_weight": 0.5
}
EOF
zig build train-decider -Dcuda=true -Dmetal=false -Doptimize=ReleaseFast -- "$R/job.json"
zig build merge-decider -Doptimize=ReleaseFast -- "$STUDENT" "$R/adapter" "$R/merged"
```

For supervised training, point `train_file` directly at your labeled JSONL.
Each job writes `report.json` with train and evaluation metrics.

| Method | Updated parameters | Deployment |
| --- | --- | --- |
| `readout` (default) | Active rows of the 255-way decision head | Replace `readout.safetensors` in a private copy of the base checkpoint and discard the stale release manifest |
| `lora` | Final decoder block's gate, up and down MLP adapters | Merge into the original base with `merge-decider` |
| `qlora` | Same adapters over frozen NF4 projections | Merge into the original base to materialize dense F16 projections |
| `lora` with `target: vision` | Selected image encoder and merger projections | Merge into the original base to materialize BF16 projections |

Adapter training freezes the decision head. To train both, merge the adapters
first and use the merged directory as the base for a separate readout job.

### CUDA training loop

The decision head and final-block adapters use the same masked dense
cross-entropy program for gold, teacher and mixed labels. One warp handles
each decision. The Tile generator supplies the maximum and sum reductions.
Probabilities and losses use F64 arithmetic. The F32 logit gradients stay
on the device. The host reads one F64 loss per decision to check finiteness
and report the batch mean before the optimizer commits an update.

The trainer keeps frozen features and dense targets resident when they fit
within 64 MiB per rank. Larger splits stream through reusable batch buffers.
For multi-epoch adapter runs, a separate 64 MiB budget covers the frozen
gate and up projection outputs across the training split. The first epoch
computes those outputs on demand. Subsequent epochs reuse them for identical
feature batches. If the split exceeds that budget, the graph recomputes both
projections. The adapter paths and the down projection run on every update.

To exercise reuse and the partial batch path together, use at least two
epochs and a training split that leaves a short last batch. For timing, disable
trajectory capture and set `ANTFLY_TRAIN_WINDOW=1` for adapters or
`ANTFLY_GLIDE_TRAIN_TIMING=1` for the head. Divide `elapsed_ns` or
`update_ns` by the number of updates. These windows exclude checkpoint
loading, feature extraction, input staging for cached splits, evaluation
and export. Include those costs separately when comparing complete jobs.

#### Qualification of the resident training changes

The shared cross-entropy image gains one warp entry. The only new
production source file is `src/finetune/cuda_masked_cross_entropy.zig`.
The reduction phases use `antfly_tile.native_statistics.CudaShuffle`, and
the projection cache uses the existing seeded graph cut and resident
program compiler. NVCC 13.0.88 reproduced the PTX after removing the
extra trailing newline. For
SM121, ptxas reported 40 registers, no spills and no barriers.

A host simulation of the generated kernel covered 4,160 gradient elements
at widths 2 through 255. The largest absolute row loss error was 3.6e-15
and the F32 gradients matched the scalar reference. A separate PyTorch CPU
check with captured Flash features found identical losses and adapter
gradients with cached and recomputed projections over four rank-8 updates
each for LoRA and QLoRA. On GB10, 72 tests passed, including resident and
streaming loss, short batches and frozen cache reuse. The cuDNN vision
attention test skipped. Require a device when running the CUDA suite.

```sh
ANTFLY_REQUIRE_CUDA_TESTS=1 zig build test-glide-cuda -Dcuda=true -Dmetal=false
```

### Readout and decoder adapter replay on GB10

The [replay results](cuda-gb10-decider-replay.json) cover both archived
training suites. Each run starts from the original parameters, captured
features and labels. PyTorch autograd computes the gradients. The
`--match-arithmetic` check follows the trainer's rounding order and
advances its own weights and moments. Saved step tensors serve only as
comparison targets. The CUDA trainer and its exports are unchanged.

| Suite | Jobs | Updates | Largest gradient error | Largest weight error |
|---|---:|---:|---:|---:|
| Batched and controls | 38 | 1,836 | 0 | 0 |
| Earlier single-request jobs | 22 | 1,272 | 0 | 0 |

Across all 3,108 updates, the maximum absolute difference in mean loss
was 6.66e-16. The checks used PyTorch 2.13.0+cu130 on Linux aarch64,
CPU for readout and CUDA for LoRA and QLoRA. Other devices and PyTorch
versions can use different reduction orders. Both independent checks
retain the original tensor tolerances of `atol=2e-5, rtol=2e-4`.

**Readout.** The earlier checker used FP32 log softmax for hard labels.
The trainer uses FP64 for both hard and soft labels, then rounds the
logit gradient to FP32. In the first batched 27B update at 0.001, the
gradient at row 0, column 154 was -1.48e-8 in the old check and -3.90e-9
in the trainer. AdamW turned that difference into a 0.000316 weight
error. Correcting the loss made the first gradient exact. Using only
the three active columns had no effect on that example. The standard
PyTorch optimizer then first exceeded tolerance at steps 12 and 66 for
the two rates below. The matched check also reproduces FP32 bias
correction by repeated squaring and fused multiply-add rounding.

**Adapters.** The native RMSNorm graph multiplies the input by itself.
Autograd accumulates two rounded gradient contributions for `x * x`.
Using `x.square()` gives the same forward values but a different
backward order. Changing this operation made the first Flash LoRA
gradient exact. The matched optimizer uses FP64 configuration and
moment calculations with FP32 state, bias corrections and updates.
Simply selecting PyTorch's fused AdamW still failed the Flash LoRA
and QLoRA comparisons at steps 36 and 25, respectively.

**Publisher features.** Matched replay isolates the trainable layers.
For the raw-prompt checks below we also ran the same PyTorch tail at
the same pre-update weights on two sets of features from the publisher
graph. The first set uses BF16. The second uses FP16 projection operands
with FP32 outputs and residuals. The table gives the largest relative
L2 difference among the last batch's trainable gradients. Each column
uses the first named reference in its denominator.

| Job | BF16 vs native | BF16 vs matched Torch | Matched Torch vs native |
|---|---:|---:|---:|
| 27B joint readout | 11.37% | 11.39% | 0.046% |
| 27B joint LoRA | 14.79% | 14.91% | 0.120% |
| Flash routing LoRA, 0.001 | 10.25% | 8.83% | 1.33% |
| 27B routing readout, 0.001 | 11.98% | 12.15% | 0.233% |

On the image jobs, we also held the gradient of the loss with respect
to the logits fixed. This isolates the derivative of the trainable
layers from shifts in the model probabilities. Using the logit gradient
recomputed on native features reduced the matched Torch discrepancy
from 11.90% to 1.06% for Flash mixed-label readout. On 27B with ordered
attention it fell from 5.40% to 1.52% for LoRA and from 5.54% to 2.14%
for QLoRA. These diagnostic comparisons leave the full raw-prompt
checks and their 5% gradient limit in place.

### Batched training checks on one GB10

The [per-job measurements](cuda-gb10-decider-parity.json) distinguish
local gradient and optimizer arithmetic from an independent PyTorch
trajectory. These fixtures check implementation behavior on one shared
GB10. Use separate validation data to tune a production routing task.

Across all 38 jobs, including controls and attention reruns, the local
checks passed all 1,836 updates. Standard PyTorch AdamW replay passed
29 jobs. The matched replay above passed all 38.
The dedicated CUDA text suite passed 17/17 on each checkpoint. On the
679-token serving fixture, both one and three chunks preserved every
winner. The largest absolute probability difference was 0.006619 on
Flash and 0.005856 on 27B.

For text, each model ran the three methods on four joint updates and
two 96-update routing runs per method. All 1,176 local steps passed.
Maximum absolute errors were 2.63e-6 for gradients, 7.46e-9 for updated
weights and 2.40e-7 for loss. All 12 routing jobs scored 12/12 on held-out
examples. All six joint runs scored 3/3 and passed independent replay.
The table shows the first independent mismatch on routing at unchanged
tensor tolerances of `atol=2e-5, rtol=2e-4`.

| Model | Method | LR 0.001 | LR 0.0005 |
| --- | --- | --- | --- |
| Flash | Readout | Pass | Pass |
| Flash | LoRA | Step 62 | Pass |
| Flash | QLoRA | Step 28 | Pass |
| 27B | Readout | Step 12 | Step 66 |
| 27B | LoRA | Step 37 | Pass |
| 27B | QLoRA | Step 47 | Pass |

The readout row includes the corrected FP64 loss. The original JSON
retains the earlier FP32 loss results for comparison.

The raw BF16 publisher check passed 3/12 dense text jobs. The worst
last-batch gradient relative L2 error was 14.79%. The separate FP16
and NF4 Torch control passed 16/18 text jobs, with a worst gradient
error of 1.44%. Both failures were the same initial Flash QLoRA decision
at different learning rates. Its top two Torch probabilities differed
by 0.000029. Both controls retained every final winner. Neither the
matched control nor the final winner count supersedes the BF16 gate.

For a numerical comparison against the earlier trainer, use
`--feature-batch-rows 1` with `qualify_decider.py prepare`. Across the
three Flash 96-update jobs at 0.001 this reproduced all 296 tensor
files byte for byte with zero step loss difference. The 27B QLoRA
control reproduced all 99 tensor files and all 96 losses exactly.
Both 27B builds first diverged from PyTorch at step 39.

The 27B single-request readout first diverged at update 36 at 0.0005.
At 0.0003 it passed independent replay, scored 11/12 and still exceeded
the BF16 gradient limit (12.13%). A lower learning rate alone does not
resolve the discrepancy.

On the 36-state routing fixture, readout feature extraction took 1.92 s
with single requests and 0.87 s with batching on Flash at 0.001. On 27B
at 0.0005 the corresponding observations were 10.32 s and 3.19 s. These
individual timings exclude checkpoint upload and optimizer updates.
The device was shared and the runs used successive development builds.

### Image training checks on one GB10

The image fixture covers text-only, one-image, two-image and joint
questions. Each job trained on seven decisions over two epochs with
batch size three and learning rate 0.0001. The two held-out decisions
belong to a single state. This tests data handling and export. It is
too small to measure generalization.

All six supervised jobs passed all 36 local updates and independent
replay. Each exported model retained both held-out winners in a fresh
process. The largest probability change on reload was 3.69e-7. The
table gives the largest relative L2 error among the final batch's
trainable gradients. The original 27B runs used generic vision attention.
All initial and final winners matched both applicable references.

| Model | Method | BF16 publisher | Matched precision |
| --- | --- | ---: | ---: |
| Flash | Readout | 1.98% | 1.61% |
| Flash | LoRA | 2.54% | 2.33% |
| Flash | QLoRA | N/A | 1.40% |
| 27B | Readout | 4.05% | 4.29% |
| 27B | LoRA | 5.47% | 5.40% |
| 27B | QLoRA | N/A | 5.54% |

The Flash mixed-label readout run used a native Flash teacher export
with 40% teacher weight. All six updates passed both replays, and both
held-out winners survived reload. The last gradient differed by 15.11%
from BF16 and 11.90% from the matched reference. Repeating the calculation
on native features gave zero error.

#### Opt-in BF16 vision activations

Set `ANTFLY_DECIDER_CUDA_VISION_BF16=1` in both the trainer and the
serving process to use BF16 intermediate values in the frozen Decider
vision tower. Use the same setting for teacher export and fresh reload
checks. The checkpoint does not store this runtime option. Without it
the original CUDA path remains active. Strict FP32 mode takes precedence.
This option does not change the FP32 vision LoRA backward pass.

For image requests the decoder also rounds the residual entering the
last RMSNorm and its normalized output to BF16. The reduction stays
FP32. Readout training and merged inference use these normalized features.
Decoder LoRA and QLoRA training capture the input to the last feed-forward
block before that normalization, so their training trajectories only
include the change to the vision tower. Text-only requests keep their
original arithmetic.

The normal mixed path rounds inputs to BF16 weight projections. The
publisher also rounds intermediate results before residual additions,
rotary attention and GELU. The optional path uses the shared rounding
operations and skips fusions that would omit those conversions. It
rounds owned results in place where possible. The split rotary planes
can alias each other, so the projector rounds those into separate buffers.

In a Flash trace on the two-document request, all interpolated position
offsets agreed exactly after rounding. On the portrait page, 32.15% of
the patch convolution outputs differed from the publisher when the bias
was inside the linear projection. In an isolated PyTorch calculation,
rounding before the bias reduced the fraction to 0.002%. Flash uses that
order. On 27B, matching the isolated convolution more closely increased
the final BF16 readout and LoRA gradient errors to 7.34% and 8.96%.
The 1152-wide tower keeps the fused patch projection. This choice
reflects the end-to-end gradient checks on these fixtures.

On GB10, Flash requests cuDNN BF16 attention for single images with
16 heads of dimension 64 and up to 4,096 patch rows divisible by four.
Check for `glide_cuda_vision_attention backend=cudnn_bf16` in the log.
With the fatbin build on GB10, an unavailable plan or
`ANTFLY_GLIDE_VISION_CUDNN=0` selects `backend=bf16_m16n128_reverse`
for this geometry. This schedule processes 16 queries and visits
128-key tiles from last to first. Other builds retain the existing
fallback. The 27B runs keep ordered FP32 attention for dimension 72.

The [GB10 results](cuda-gb10-decider-vision-precision.json) include the
unsuccessful controls. They use the original inputs, teacher probabilities,
optimizer settings and references. The gradient limit remains 5% per
tensor. Initial and final decisions must preserve every winner and stay
within 0.05 absolute probability. QLoRA uses the matched NF4 reference.
These fixtures guided the implementation, so use separate held-out
examples before enabling it for a deployment.

| Model | Method | BF16 publisher | Matched precision |
| --- | --- | ---: | ---: |
| Flash | Readout | 1.29% | 1.02% |
| Flash | Readout with teacher | 3.22% | 1.26% |
| Flash | Decoder LoRA | 1.40% | 1.11% |
| Flash | QLoRA | N/A | 1.00% |
| 27B | Readout | 1.12% | 1.13% |
| 27B | Decoder LoRA | 1.53% | 1.26% |
| 27B | QLoRA | N/A | 2.09% |

All 12 **last-update** comparisons passed. Across nine decisions per comparison, the
largest probability difference was 6.33e-5 or less with zero winner
changes. Local and independent CPU replay with `--match-arithmetic`
passed all 42 updates. The 27B adapter results use the training captures
from before the last RMSNorm change, which affects only the subsequent
merged inference path for those jobs. A second run reproduced all 20
files for those adapters byte for byte. Fresh processes with the final
trainer reloaded all seven exports. Both held-out decisions survived
each reload, with a maximum probability difference below 1.11e-5.

#### Flash attention without cuDNN

The earlier 16-key fallback kept every mixed-label winner but reached
7.63% gradient error against BF16 and 4.49% against matched precision.
With cuDNN and the original RMSNorm input and output precision, the
same errors were 6.56% and 3.11%.

The running maximum determines how each probability rounds to BF16
before the value product. Reversing the tiles and increasing the key
width reduced the first error to 3.45% but raised the second to 7.05%.
The final schedule scales the score and maximum separately for
`exp2f`, rescales prior output in FP32 and divides by the accumulated
mass. Multiplying by a rounded reciprocal instead failed both checks.

On 14 input shapes from 1 to 4,096 rows, the largest relative L2
error against PyTorch SDPA after rounding to BF16 was 0.00685% or
less. The three existing entry points produced bit-identical output
to their previous binaries. The new schedule uses 104 registers per
thread and 36,032 bytes of shared memory per block on the GB10 fatbin.
It ran slower on large inputs during concurrent training. These timings
support keeping the change specific to the opt-in precision mode.

With cuDNN disabled, all seven last-update comparisons passed on the rebuilt
fatbin. The [GB10 measurements](cuda-gb10-decider-attention-fallback.json)
include the failed controls, register counts, timings and two-page inputs.

| Method | BF16 publisher | Matched precision |
| --- | ---: | ---: |
| Readout | 1.09% | 0.76% |
| Readout with teacher | 2.50% | 1.37% |
| Decoder LoRA | 1.31% | 0.75% |
| QLoRA | N/A | 2.15% |

All four jobs passed local and independent CPU replay. Fresh native
reloads preserved both held-out winners per export, with a maximum
probability difference below 1.17e-5. Repeating the mixed-label run
with the option disabled and with cuDNN reproduced the earlier features
and trained readout byte for byte in each configuration.

#### Checking every optimizer update

The [per-step measurements](cuda-gb10-decider-trajectories.json) replay
the same captures at the native parameters immediately before **each**
update. The table shows the largest relative L2 error across all six
updates and all trainable tensors. Values above 5% fail qualification.

| Model and attention | Method | BF16 publisher | Matched precision |
| --- | --- | ---: | ---: |
| Flash, cuDNN | Readout | 4.06% | 1.04% |
| Flash, cuDNN | Readout with teacher | 6.47% | 1.26% |
| Flash, cuDNN | Decoder LoRA | 5.18% | 1.16% |
| Flash, cuDNN | QLoRA | N/A | 1.00% |
| Flash, CUDA fallback | Readout | 6.64% | 2.35% |
| Flash, CUDA fallback | Readout with teacher | 11.05% | 3.92% |
| Flash, CUDA fallback | Decoder LoRA | 6.26% | 1.46% |
| Flash, CUDA fallback | QLoRA | N/A | 2.15% |
| 27B, ordered FP32 | Readout | 4.77% | 7.14% |
| 27B, ordered FP32 | Decoder LoRA | 4.83% | 7.10% |
| 27B, ordered FP32 | QLoRA | N/A | 2.49% |

On 27B, fixing the logit gradient reduced the matched readout and
decoder LoRA errors to 0.98% and 1.21% or less. On Flash with teacher
labels, the two Torch precisions themselves differed by 7.09%. Check
both precisions before drawing conclusions from a single batch or the
final winners.

#### Separate two-page check

We paired six RVL-CDIP development pages after choosing the cuDNN
settings. Each request asks which of the two pages belongs to each
document category. Batch size three splits the second request between
updates. The second update uses just its last question. Flash readout
and decoder LoRA passed all four last-update comparisons with cuDNN. Maximum
gradient errors were 3.81% and 4.28% against BF16 and 2.39% and 2.72%
against matched precision, respectively. All six winners per comparison
were stable before and after the updates. Both fresh exports retained
the two evaluation winners. This small check tests numerical agreement.
The larger document study below measures classification quality.

**Neither path passed both updates.** The first update covered three
questions. Against the publisher it reached 20.76% and 20.66% with
cuDNN and 18.72% and 19.70% without it. On the final one-question
update without cuDNN, readout and LoRA reached 5.27% and 6.15%
against BF16, above the 5% limit. The original fallback reached 10.69%
and 12.05%. With the new schedule the matched checks passed at 3.77%
and 4.54%. Using the same logit gradient in both computations lowered
these errors to 1.16% and 1.35%. Neither run changed a winner.
An alternative four-lane partial sum produced 28 BF16 element differences
against SDPA at 320 rows, compared with 27 for the shipped reduction.
We kept the current summation order.

We then tested 12 additional pairs using development pages 6 through
29 in file order, counting from zero. For each group of six consecutive
pages, pair adjacent pages, train on the first two pairs and evaluate
on the third. The [results](cuda-gb10-decider-trajectories.json) cover
four independent groups, both attention paths and both methods.
All 16 fresh exports retained both evaluation winners. No winner changed
against either reference. Maximum absolute probability differences
against BF16 reached 0.1753 with cuDNN and 0.2048 without it. The worst
gradient errors were 69.20% and 40.85%, respectively. Recomputing
gradients with the same native features kept every error below 0.005%.
These checks isolate sensitivity to the frozen backbone and leave
two-page publisher parity open on both paths.

To repeat, copy the `flash_cudnn_two_page.inputs` arrays from the
measurements to two JSONL files in the prepared documents directory.
Use the accompanying job settings with the Flash checkpoint and
choose `readout` or `lora`. Run the publisher and matched checks below
with `ANTFLY_DECIDER_CUDA_VISION_BF16=1`, toggling
`ANTFLY_GLIDE_VISION_CUDNN` for both training and reload.
With the new option unset, the mixed-label run reproduced the original
feature and readout files byte for byte.

#### Earlier publisher captures

The 27B image reference used pinned staging for the checkpoint copy.
This preserved the publisher forward pass. On Flash the same upload
procedure reproduced the ordinary BF16 and matched captures exactly.

#### 27B vision attention on GB10

Decider defaults to the ordered FP32 attention kernel for single images
with 16 heads, head dimension 72 and up to 4,096 patch rows divisible by
four. Other shapes keep the generic path. Set
`ANTFLY_GLIDE_VISION_CUDNN=1` to request BF16 cuDNN attention when
available. GLiDE retains its existing preference for cuDNN.
With cuDNN installed and the override unset, the final trainer selected
ordered FP32 and reproduced all six step losses and eight tensor files
from the explicit ordered readout run exactly.

The readout job spent 99.35 s extracting features with generic attention,
4.13 s with ordered FP32 and 3.14 s with cuDNN. All three runs agreed on
all nine initial and final winners. On the captured features the maximum
probability difference from generic attention was 2.44e-5 for ordered FP32
and 2.82e-5 for cuDNN. The largest final weight differences were 2.03e-4
and 2.04e-4 respectively. The cuDNN readout exceeded the 5% gradient
limit against both references, so it remains opt-in.

All six attention reruns passed local and independent replay. The
gradient checks below use the same examples and reference captures
as the generic runs. These six earlier attention reruns used the
original activation precision and omitted fresh checkpoint reloads.

| 27B method | Ordered vs BF16 | Ordered vs matched | cuDNN vs BF16 | cuDNN vs matched |
| --- | ---: | ---: | ---: | ---: |
| Readout | 4.05% | 4.29% | 6.59% | 6.87% |
| LoRA | 5.48% | 5.40% | 6.45% | 8.24% |
| QLoRA | N/A | 5.54% | N/A | 0.99% |

### Vision LoRA checks on one GB10

The [FP32 training measurements](cuda-gb10-decider-vision-fp32.json)
compare native gradients with independent autograd through the publisher's
model. Both start from raw images. PyTorch uses the original checkpoint,
rounds normalized pixels to BF16 and runs the vision tower, decoder and
readout in FP32. It recomputes entire decoder layers during backward
to bound memory. Checkpointing only the projections exhausted GPU memory
on the 27B multi-image batch. On subsequent steps it reconstructs BF16 effective
projections from the captured pre-step factors. This tests the derivative
at each optimizer state. A separate CPU check replays AdamW. Loading
reference weights through a pinned buffer did not change their values.
The checks use PyTorch 2.13.0+cu130 and Transformers 5.22.1.

On the first joint OCR batch, the same FP32 check gives the following
relative L2 errors. The previous trainer narrowed the activations and
incoming gradients to the projection storage type.

| Model | Previous dense gradient | FP32 dense gradient | FP32 B gradient | FP32 dense cosine |
| --- | ---: | ---: | ---: | ---: |
| Flash | 64.27% | 0.175% | 0.179% | 0.999999 |
| 27B | 52.99% | 0.085% | 0.096% | >0.999999 |

**The native FP32 backward pass differs from BF16.** The unmodified BF16 publisher
model gives 37.50% and 488.07% relative error for the new Flash and
27B dense gradients, respectively. The 27B cosine is -0.357. Comparing
the two PyTorch precisions directly gives cosine 0.933 on Flash and
-0.357 on 27B.
Even changing only the FP32 reference's input pixels from BF16 to FP32
gives 14.96% and 35.84% native gradient error. All comparisons retain the
same 5% per-tensor limit. Similar forward probabilities alone do not
establish backward agreement.

#### Experimental native BF16 vision training

Set `vision_precision=bf16` on a native Decider vision LoRA job to
keep BF16 decoder weights, activations and their adjoints at the
publisher's conversion boundaries. CUDA uses FP32 work buffers for
reductions and accumulates image contributions within a request before
rounding its weight gradient. The low-rank chain rule and optimizer
remain FP32. On GB10, Flash uses the BF16 vision attention dispatcher
by default in this training mode. The explicit attention backward pass
uses FP32 softmax probabilities. Frozen blocks skip the probability
tape. The 27B path uses FP32 attention reductions.

This opt-in mode requires a dense BF16 checkpoint and
`vision_eval=training`. A separate merge and reload check measures
deployment drift with the serving decoder. Keep the native FP32
default for existing jobs. **BF16 alone fails the 5% publisher
gradient limit.** See [the combined training and serving checks](#shared-bf16-multimodal-forward)
for the encoder and decoder controls. Check the full
trajectory before using an adapter trained in this mode.

The [GB10 baseline](cuda-gb10-decider-native-vision-bf16.json) used
rank 2, alpha 4 and the last visual block's `mlp.linear_fc2`. The
relative errors below compare each update with the publisher evaluated
at the native pre-update weights. Peak allocation includes setup through
the final update as tracked by the CUDA allocator.

| Fixture | Failed steps | Worst dense error | Worst factor error | Peak GiB |
| --- | --- | ---: | ---: | ---: |
| Flash OCR | 1, 3, 4, 6 | 56.16% | 58.95% | 11.17 |
| Flash split request, 40% teacher | 1, 2 | 16.30% | 16.85% | 8.98 |
| 27B OCR | 1, 3, 4, 6 | 158.38% | 229.22% | 53.26 |

Both OCR jobs produced exactly zero vision gradients on text-only
steps 2 and 5. Against the archived first-step publisher gradients,
the dense errors fell from 37.50% to 15.11% on Flash and from 488.07%
to 97.54% on 27B. CPU replay of the captured dense gradients reproduced
the factor gradients and AdamW weights within 7.46e-9 on all 14 steps.
All six held-out winners survived merge and fresh reload. Maximum
absolute probability drift was below 3.40e-5. The 27B publisher check
used the same pinned transfer staging as the offline trainer below.

Direct checks covered all six changed kernels. Default-mode outputs
matched the previous PTX bit for bit. On the synthetic BF16 cases,
the largest absolute difference from PyTorch was 5.97e-8 or less.
The default Flash FP32 job reproduced all nine reference tensor files
byte for byte and peaked at 11.45 GiB. Flash ran alongside another
training job, so the recorded times do not establish a speedup.

##### Isolating the native BF16 differences

For numerical diagnosis only, set `ANTFLY_DECIDER_CUDA_VISION_BYTE_WELFORD=1`
on a native `vision_precision=bf16` training run. This normalizes RGB bytes
before casting to BF16 and uses the shared 128-thread Welford reduction
for affine vision LayerNorm in both directions. On GB10, Flash also
defaults to reverse 128-key tiles in this control. Set
`ANTFLY_GLIDE_VISION_CUDNN=1` to request cuDNN instead. The training
report records `vision_byte_welford`. Leave the switch unset for existing
jobs. Serving, frozen feature extraction and FP32 training ignore it.

The [layer comparisons and updated trajectories](cuda-gb10-decider-vision-layers.json)
use the same optimizer settings and 5% limit. We captured one OCR
request and two-page RVL-CDIP development requests at the initial
weights, then compared activations and gradients with the publisher.

* Normalizing bytes as `(x - 127.5) / 127.5` fixed the BF16 midpoint
  at byte 127. All sampled pixels matched. Applying this change to
  frozen features raised Flash readout error from 4.06% to 6.43% and
  27B readout error from 4.77% to 6.07% in a rejected build.
* In 4,096 random rows per width, Welford reduced the combined count of
  BF16 LayerNorm output and input-gradient differences from 242 to zero
  at width 1,024 and from 296 to six at width 1,152.
* On four Flash pages with identical first-block Q, K and V, the
  publisher used FlashAttention. Of 1,310,720 BF16 outputs, 83 differed
  with native reverse key tiles and 146,529 with cuDNN.

These local improvements did not consistently carry through the
decoder. On pages 6 and 7, dense vision gradient error fell from 199%
to 82% on 27B and rose from 96% to 100% on Flash. In a separate
control, feeding the original native decoder input to the publisher
reduced the Flash decoder input-gradient error from 70% to 9%. On
27B it rose from 29% to 42%. This control isolates the decoder's
sensitivity to its inputs and is excluded from qualification.

The diagnostic mode **fails the 5% gate**. Its worst factor error improved
slightly for Flash OCR but regressed for the split request and 27B OCR.
The table uses the same fixtures as above and reports the maximum over
all steps. PyTorch BF16 gradients can vary slightly across replays.

| Diagnostic run | Worst dense error | Worst factor error | Peak GiB |
| --- | ---: | ---: | ---: |
| Flash OCR | 54.19% | 56.85% | 11.17 |
| Flash split request, 40% teacher | 47.56% | 47.57% | 8.98 |
| 27B OCR | 236.04% | 709.31% | 53.26 |

CPU replay reproduced the diagnostic factor gradients and optimizer
weights within 1.12e-8 over all 14 updates. Fresh reloads preserved all
six held-out winners. With the switch unset and set, the final binary
reproduced the respective captures for these three jobs and the default
Flash FP32 job. All 64 tensor files and every step loss matched exactly.

##### Decoder backward pass

For a native `vision_precision=bf16` diagnostic, set
`ANTFLY_DECIDER_CUDA_DECODER_AUTOGRAD_ORDER=1` to add the input gradients
of parallel projections in the order used by PyTorch autograd. Full
attention visits V, K, then Q. The gated delta block visits A, B, Z, then
QKV. Each addition rounds to BF16. The report records
`decoder_autograd_order`. The switch has no effect on FP32 training.
Leave it unset for existing jobs.

For a reproducible comparison, hold the vision attention backend fixed.
These GB10 Flash jobs logged `glide_cuda_vision_attention backend=cudnn_bf16`.
When cuDNN was unavailable the dispatcher selected `bf16_m16n128_reverse`,
which changed the initial loss before the first backward pass.

In a [two-page decoder replay](cuda-gb10-decider-decoder-backward.json),
we reconstructed each branch contribution using the publisher's projection
gradients and weights. The new sum matched autograd exactly in all 32 Flash
and 64 27B blocks. The previous sums differed in 9.0 million Flash values
and 36.6 million 27B values.

We also compared each native block's input gradient with Torch using
that block's own saved input and incoming gradient. The relative L2 error
fell in 61 of 64 Flash comparisons and 122 of 128 27B comparisons across
the two requests. This comparison includes the rest of the decoder block.

To isolate accumulated backward error, we started with the native gradient
at the last decoder block and ran Torch backward through every block,
using the saved native input at each block. The table compares the resulting
gradient at the decoder input with each native implementation. The saved
activations and starting gradients were byte-identical across builds.

| Request | Default relative L2 | Autograd order relative L2 |
| --- | ---: | ---: |
| Flash, two pages | 1.89% | 1.67% |
| Flash, OCR | 1.77% | 1.81% |
| 27B, two pages | 1.62% | 1.29% |
| 27B, OCR | 2.76% | 2.29% |

Feeding only the initial native embeddings to the publisher and letting
the decoder recompute its own forward pass gave much larger differences.
For 27B the revised errors were 43.14% on two pages and 71.52% on OCR.
These controlled replays help locate divergence. Only the independent
publisher trajectory counts toward the 5% qualification limit.

The initial forward control pointed to full attention. With identical
block inputs, substituting explicit FP32 attention for PyTorch SDPA reduced
mean local output error on the two-page request from 0.218% to 0.094% on
Flash and from 0.133% to 0.073% on 27B. This changes the reference and
does not establish which operation accounts for the end-to-end error.

**Autograd order fails the 5% gate.** On the same three training jobs,
the worst relative L2 error across dense and LoRA factor gradients rose
in every case. Each step uses its own native pre-update weights, so later
steps also reflect differences in earlier updates.

| Fixture | Failed steps | Default worst | Autograd order worst | Autograd order peak GiB |
| --- | --- | ---: | ---: | ---: |
| Flash OCR | 1, 3, 4, 6 | 58.95% | 66.46% | 11.23 |
| Flash split request, 40% teacher | 1, 2 | 16.85% | 20.45% | 8.98 |
| 27B OCR | 1, 3, 4, 6 | 229.22% | 361.06% | 53.04 |

Vision gradients were exactly zero on text-only steps 2 and 5 of both
OCR jobs. CPU replay reproduced the factor gradients and AdamW weights
within 7.46e-9 across all 14 steps. Merge and reload preserved all six
held-out winners, with maximum absolute probability drift below 3.42e-5.
The final trainer reproduced all 55 tensor files and every step loss
from these three jobs with the switch unset and set, plus Flash FP32
with the switch set. Peak allocations were identical between the two
orders in the final build.

##### Decoder full attention

Set `ANTFLY_CUDA_TRAINING_ONLINE_BF16_ATTENTION=1` for a diagnostic
`vision_precision=bf16` run with 256-channel decoder heads. Check
`online_bf16_attention` in the training report. Leave the switch unset
for existing jobs. Keep the vision backend fixed and the separate
gradient-order and byte-normalization switches unset for this comparison.

The [shared Zig-generated attention path](CUDA.md) scales each completed
dot product and rounds the unnormalized softmax weights to BF16 before
multiplying by V. It skips the quadratic probability matrix during
forward-only execution. Backward replay recomputes the same online
context for the gate and uses the original FP32 probabilities for the
explicit attention gradients.

In the [GB10 forward checks](cuda-gb10-decider-online-attention.json),
we supplied identical Q, K and V to the generated tile and PyTorch
efficient SDPA with an explicit all-valid mask. We tested every full
attention layer on two RVL-CDIP pages and one OCR request. All 66,060,288
BF16 output values matched. An FP32 attention control rounded at the
output differed in 11,342,043 values. This comparison isolates attention
from the projections and rotary transform.

We then ran each complete native full-attention block twice from the
same saved native input. Only the attention implementation changed.
Against the corresponding Torch block at that input, relative L2 error
fell in all 48 comparisons, including the output projection, residuals
and MLP. These local means exclude accumulated differences between blocks.

| Request | Blocks | Default mean | Online mean |
| --- | ---: | ---: | ---: |
| Flash, two pages | 8 | 0.2179% | 0.0970% |
| Flash, OCR | 8 | 0.2345% | 0.1055% |
| 27B, two pages | 16 | 0.1331% | 0.0760% |
| 27B, OCR | 16 | 0.1286% | 0.0743% |

**The online path fails the 5% gradient gate.** The table reports the
maximum relative L2 error across the dense vision gradient and both
LoRA factors, evaluated at each trajectory's native pre-update weights.
On 27B step six, the cosine similarity of the LoRA A gradient to the
publisher was −0.9874. Keep this mode out of production training.

| Fixture | Failed steps | Default worst | Online worst | Online peak GiB |
| --- | --- | ---: | ---: | ---: |
| Flash OCR | 1, 3, 4, 6 | 58.95% | 87.83% | 11.08 |
| Flash split request, 40% teacher | 1, 2 | 16.85% | 18.52% | 8.99 |
| 27B OCR | 1, 3, 4, 6 | 229.22% | 413.38% | 53.66 |

The independent 27B reference used pinned transfers and recomputed
decoder blocks during backward to limit memory. Both OCR runs kept
exactly zero vision gradients on the text-only steps. CPU replay of the
captured dense gradients reproduced the factors' gradients and AdamW
weights within 7.46e-9 across all 14 updates. Merge and fresh reload
preserved all six held-out decisions. Maximum absolute probability
drift was below 6.10e-5. With the switch unset, the Flash BF16 jobs
reproduced every baseline tensor and step loss. Flash FP32 did the
same with the switch set.

##### Decoder full-attention backward

Set `ANTFLY_CUDA_TRAINING_ONLINE_BF16_BACKWARD=1` to test the shared
[BF16 replay schedule](CUDA.md) with `vision_precision=bf16` and
256-channel decoder heads. This also enables online forward. Check
`online_bf16_attention` and `online_bf16_backward` in the report.
Setting only the forward switch retains the dense FP32 adjoint.

In the [GB10 backward checks](cuda-gb10-decider-attention-backward.json),
we streamed the publisher layers on the same two-page and OCR requests.
Each comparison used identical expanded Q, K, V and a random BF16 output
cotangent. We compared the generated score kernel and batched products
against masked PyTorch efficient SDPA autograd before the grouped K/V sum
and inverse rotary transform. All 144 layer, request and gradient
combinations improved. The table gives mean relative L2 errors across
full-attention layers, in Q, K, V order.

| Request | Dense FP32 backward | BF16 replay |
| --- | --- | --- |
| Flash, two pages | 0.831%, 0.526%, 0.263% | 0.0114%, 0.0100%, 0.0071% |
| Flash, OCR | 0.786%, 0.491%, 0.261% | 0.0068%, 0.0117%, 0.0088% |
| 27B, two pages | 0.687%, 0.467%, 0.260% | 0.0075%, 0.0078%, 0.0064% |
| 27B, OCR | 0.668%, 0.444%, 0.260% | 0.0072%, 0.0075%, 0.0094% |

**Keep BF16 replay experimental.** The 5% gate applies to the dense
vision and LoRA gradients at every update. Both configurations share
the online forward and use their own native pre-update weights.

| Fixture | Failed steps | Forward only, worst | BF16 replay, worst | Replay peak GiB |
| --- | --- | ---: | ---: | ---: |
| Flash OCR | 1, 3, 4, 6 | 87.83% | 58.40% | 11.14 |
| Flash split request, 40% teacher | 1, 2 | 18.52% | 22.03% | 8.98 |
| 27B OCR | 1, 3, 4, 6 | 413.38% | 425.59% | 53.40 |

The initial loss matched the forward-only run on all three fixtures.
On 27B, the first dense vision gradient already differed from the
publisher by 108.13% before any updates. The worst error came at step
four, when the LoRA A gradient had cosine −0.771 with the reference.
Both OCR jobs kept zero vision gradients on text-only steps 2 and 5.
Independent CPU replay of the captured dense gradients reproduced the
factor gradients and AdamW weights within 1.12e-8 across all 14 updates.
Flash default BF16, forward-only BF16 and FP32 controls reproduced all
37 saved tensor files and every step loss. Merging and reloading the
three replay adapters preserved all six held-out decisions, with
maximum absolute probability drift below 3.66e-5.

##### BF16 decoder replay

Set `ANTFLY_CUDA_TRAINING_BF16_DECODER=1` with `vision_precision=bf16`
to test the [shared CUDA decoder schedule](CUDA.md). The report should
show `bf16_decoder`, `online_bf16_attention` and `online_bf16_backward`.
This selects both online attention passes. The default projection
gradient order and vision attention backend stay unchanged.

On SM121 this mode automatically selects the shared
[BF16 tensor-core delta schedule](CUDA.md#bf16-chunk-parallel-delta-training)
for eligible requests. Check `delta_tensor_backwards` for actual use.
This changes recurrent rounding and can change losses and exported
adapters. Set `ANTFLY_CUDA_TRAINING_BF16_DELTA=0` to reproduce the
block comparisons below.

For field qualification, `qualify_decider_field.py run --vision-bf16`
sets the delta policy independently of the caller's environment.
Pass `--require-tensor-delta` to fail if training ran no tensor backward
calls, or `--replay-delta` to run the control. Check the three dispatch
counters in `scores.json` or `measurement.json` alongside the scores.

**All 192 compiled decoder block comparisons matched** in the
[GB10 measurements](cuda-gb10-decider-bf16-decoder.json). We started
the native and publisher decoders from identical native embeddings,
then propagated their outputs independently. A separate local check
reset both implementations to the same input at every block. Both
checks gave zero relative L2 error at every block on these requests.
The table shows accumulated error before the final normalization.

| Request | Tokens | Blocks | Previous final error | Revised final error |
| --- | ---: | ---: | ---: | ---: |
| Flash, two pages | 287 | 32 | 2.76% | 0% |
| Flash, OCR | 217 | 32 | 1.65% | 0% |
| 27B, two pages | 287 | 64 | 7.24% | 0% |
| 27B, OCR | 217 | 64 | 9.69% | 0% |

Three controlled experiments isolated the changes.

* With publisher projections, the 64-token triangular solves eliminated
  17,114 differing BF16 recurrent outputs on Flash and 54,261 on 27B.
  All 144 reconstructed recurrent blocks matched. The shared rotary
  phase calculation also matched Q and K and all 48 reconstructed
  full-attention blocks on the same two requests.
* Classic BF16 GEMM still produced six different values across five
  Flash gate projections with 32 output channels. Binding a 32 MiB
  workspace removed all six differences in the projection probe.
  On OCR, one changed value at layer 12 affected 40,162 block outputs.
* Backward still uses the striped tokenwise state adjoint. Publishing
  each repeated Q/K gradient before folding the group improved all 144
  matched mixed-projection gradient comparisons. Mean relative L2 fell
  from 0.174% to 0.0060% on Flash and from 0.153% to 0.0061% on 27B.
  This check used publisher recurrent outputs and random BF16 seeds.

The precision schedule has a runtime cost. At 217 tokens on GB10 the
fused gated RMS kernels took 13–20 µs versus 31–60 µs previously. Wide
RMS took 17–34 µs versus 6–11 µs, and depthwise normalization took
42–56 µs versus 25–32 µs. These are isolated CUDA event timings.

**With only the decoder switch enabled, image embeddings still drift.**
At the initial weights we compared the native image embeddings with
the publisher vision encoder. Every non-image position matched. We then
ran the same publisher decoder twice, once with each set of embeddings.
The last column measures relative L2 across all tokens after the final
block, before the last normalization.

| Request | Image embeddings | Publisher decoder output |
| --- | ---: | ---: |
| Flash, two pages | 12.54% | 15.21% |
| Flash, OCR | 3.09% | 5.07% |
| 27B, two pages | 3.39% | 15.75% |
| 27B, OCR | 5.48% | 18.25% |

**Keep the decoder switch experimental.** On the independent vision
LoRA trajectories, the 5% limit applies to the dense gradient and both
factors at every step. The previous column uses online BF16 attention
forward and backward alone. Each run is checked at its own pre-update
weights. Peak memory covers native training allocations.

| Fixture | Failed steps | Previous worst | Decoder worst | Decoder peak GiB |
| --- | --- | ---: | ---: | ---: |
| Flash OCR | 1, 3, 4, 6 | 58.40% | 58.37% | 11.20 |
| Flash split request, 40% teacher | 1, 2 | 22.03% | 18.94% | 9.01 |
| 27B OCR | 1, 3, 4, 6 | 425.59% | 165.01% | 53.34 |

On 27B the first dense gradient error rose from 108.13% to 147.09%.
At step three the LoRA A gradient had cosine −0.865 with the publisher.
Both OCR jobs retained zero gradients on text-only steps 2 and 5.
Independent CPU replay of all 14 updates reproduced factor gradients
and AdamW weights within 1.12e-8. The two Flash BF16 controls and the
FP32 control reproduced all 37 saved tensor files and every step loss.
Merge and reload preserved all six held-out decisions across the three
adapters, with maximum absolute probability drift below 3.22e-5.

#### BF16 vision encoder precision

Set both `ANTFLY_CUDA_TRAINING_BF16_VISION=1` and
`ANTFLY_CUDA_TRAINING_BF16_DECODER=1` on a native
`vision_precision=bf16` job. This selects the [shared CUDA
programs](CUDA.md#native-vision-gradient-checks-on-gb10) for both
towers. The encoder switch requires cuDNN. Training replays attention
with BF16 operands and FP32 accumulation. Neither switch changes serving.

The [GB10 measurements](cuda-gb10-decider-vision-encoder-bf16.json)
compare the initial vision states on RVL-CDIP development pages
6 and 7 and the first OCR fixture. We checked each block on identical
inputs and also propagated native and publisher activations independently
from the images. The latter check includes patch projection, position
interpolation, the full encoder and the merger.

**All 102 block outputs matched exactly in both comparisons.**
The patch vectors, position embeddings and merged image embeddings
also matched element for element. The table shows relative L2 error
in the image embeddings at the initial weights.

| Request | Decoder switch only | Both switches | Exact blocks |
| --- | ---: | ---: | ---: |
| Flash, two pages | 12.54% | 0% | 24/24 |
| Flash, OCR | 3.09% | 0% | 24/24 |
| 27B, two pages | 3.39% | 0% | 27/27 |
| 27B, OCR | 5.48% | 0% | 27/27 |

Two controls explain why the projection shape and workspace matter.
In the Flash publisher, projecting each page separately changed 136,638
BF16 values in the last merger projection. On identical OCR inputs,
changing cuBLASLt workspace from 1 MiB to 32 MiB changed 120,093 values
in that projection on Flash and 194,435 in the first MLP output on 27B.
The native path joins the merger inputs in request order and applies
the smaller workspace limit only to biased training projections.

The measurements below used the first exact encoder forward with the
dense FP32 attention backward pass. See [Flash attention replay](#bf16-vision-attention-replay)
for the subsequent forward timings and QKV gradient checks.

**All 14 native updates passed the 5% gradient check** for rank-2 LoRA
on the final vision block's MLP output. Each comparison uses the
publisher at that step's native pre-update weights. The first error
column shows the previous worst error with just the decoder switch.
The next two columns give maxima with both switches enabled. Peak GiB
measures native allocations during training.

| Request | Decoder only | Dense | Worst LoRA factor | Peak GiB |
| --- | ---: | ---: | ---: | ---: |
| Flash OCR | 58.37% | 2.38% | 4.73% | 11.19 |
| Flash split request, 40% teacher | 18.94% | 1.39% | 1.40% | 9.12 |
| 27B OCR | 165.01% | 3.78% | 3.41% | 53.33 |

At step three on 27B, LoRA A cosine similarity rose from −0.865 to
0.99966. Text-only updates 2 and 5 on both OCR runs retained zero
vision gradients. CPU replay of all updates reproduced the factor
gradients and AdamW weights within 7.46e-9. After merging and reloading
each adapter, all six held-out decisions were unchanged and the largest
absolute change in probability was 4.94e-5 or less.

Four additional Flash updates on the two-page request exercised the
merger backward pass. The maximum gradient errors were 1.42% for
`merger.linear_fc2` alone and 1.60% for `merger.linear_fc1` together
with the final block's `mlp.linear_fc2`. Enabling the 128 MiB vision
cache yielded six prefix hits in each run and reproduced the uncached
losses and all ten saved tensor files byte for byte.

With the vision switch off, the two Flash decoder-only controls
reproduced every saved tensor and step loss. The FP32 control also
reproduced its original results with both switches requested.

Keep this combination opt-in. Flash LoRA A at step three was close to
the limit. The gate measures gradients, and some step losses still
differed by up to 2.36e-5. Other target modules, training all layers,
other image shapes and other GPUs need separate qualification.

#### BF16 vision attention replay

The [GB10 replay measurements](cuda-gb10-decider-vision-replay.json)
cover the same two BF16 switches. The native report selects
`cuda_hsd_flash_bf16_replay`. The final block's MLP gradient does
not depend on that block's attention backward pass. To exercise it,
we trained the packed `attn.qkv` projection, both alone in the last
block and in every encoder block.

For each encoder layer we took the publisher's Q, K and V from the
two development pages and the first OCR example. The generated kernels
matched **all 153 attention outputs and log normalizers exactly**.
With independent BF16 output gradients, the largest Q/K/V gradient
error was below 0.0201% on Flash and 0.0143% on 27B. The isolated check
divides the error norm by the larger of one and the reference norm
and requires at most 0.05%. All 22 synthetic cases passed too.

Two details affected those results.

* At width 72, replaying a 72-channel dot directly could accumulate
  the tail first. At block 15 on the second page this changed a
  probability by 0.00390625 and the value gradient error reached
  0.0534%. The score and probability-gradient products now pad the
  reduction to 80 channels. The saved inputs and gradients stay at 72.
* At 129–192 rows, 16 heads and width 72, the GB10 reference combined
  two independently normalized partitions. Testing 128, 129, 160,
  192 and 193 rows guards both transitions.

Median microseconds per forward call on packed BF16 inputs with
16 heads, excluding layout conversions, were as follows.

| Head width | Rows | Previous | Warp schedule | PyTorch Flash |
| ---: | ---: | ---: | ---: | ---: |
| 64 | 320 | 100.69 | 21.41 | 9.75 |
| 72 | 320 | 142.98 | 26.74 | 13.64 |
| 64 | 1024 | 793.64 | 170.36 | 55.82 |
| 72 | 1024 | 1354.08 | 165.53 | 85.36 |

The isolated gains did not translate into a measurable speedup on
the short two-page Flash training job. Three runs per build in ABBAAB
order took a median 2.655 seconds before and 2.649 seconds after for
four updates. Each run reproduced the files of its own build.

The replay baseline below predates the [BF16 projection gradient change](#shared-bf16-multimodal-forward).
The independent trajectory check uses the same **5% per-tensor limit**
on the dense gradient and both LoRA factors at every step. It includes
text-only steps, which must have exactly zero vision gradients.
Both gradient columns enable the BF16 encoder and decoder. Autograd
order also enables `ANTFLY_DECIDER_CUDA_DECODER_AUTOGRAD_ORDER=1`. Each
run uses its own pre-update weights. After the first update the
adapters can differ, even when the forward loss initially agrees.

The table shows the largest relative L2 error across all targets and
updates. Bold values exceed the limit. Peak memory covers the native
training window with default order.

| Training job | Updates | Default order | Autograd order | Peak GiB |
| --- | ---: | ---: | ---: | ---: |
| Flash last QKV | 4 | 1.19% | 1.53% | 9.12 |
| Flash all 24 QKV | 2 | 2.31% | **9.20%** | 10.51 |
| Flash mixed resolutions | 4 | 1.99% | 1.74% | 9.68 |
| Flash OCR | 12 | 4.53% | 2.39% | 11.09 |
| Flash split request | 2 | 1.61% | 1.45% | 9.12 |
| 27B all 27 QKV | 2 | **5.31%** | 2.91% | 51.62 |
| 27B OCR | 6 | 3.73% | **12.90%** | 53.27 |

The previous dense backward path measured 1.62% on Flash last QKV
and 3.07% on Flash all QKV. With replay, default order passed every
Flash job and 27B OCR. Only the 27B all-layer QKV job needed autograd
order here. Both all-layer failures were in LoRA A on update two
(blocks 1, 2, 6 and 8 for Flash and 4 and 5 for 27B). The 27B OCR
failure was in the final block's LoRA B on update four. Recheck new
workloads before changing decoder order.

For the two-page runs, use `"vision_modules": ["attn.qkv"]`,
`"batch_size": 1`, and one epoch with `"vision_layers": "all"` or
two epochs with `"vision_layers": "last"`. The two questions yield
two updates per epoch. The mixed-resolution case combines the sparse
OCR page and screenshot at 384 and 960 patches and trains the final
block's QKV, output and second MLP projections. The longer OCR run
uses the original training file for four epochs.

**Deployment checks are separate.** The four-epoch Flash OCR adapter
passed native merge and reload with maximum probability drift below
0.000012. For the Flash all-layer QKV adapter, all 24 merged matrices
agreed exactly with the independent BF16 calculation. The two held-out
decisions stayed correct, but the native serving path exceeded the
0.01 probability limit. Maximum drift was 0.11318 with default serving,
0.07089 with `ANTFLY_DECIDER_CUDA_VISION_BF16=1`, and 0.15769 with
`ANTFLY_GLIDE_CUDA_FP32=1`. The publisher reloaded the same checkpoint
with drift of 0.00508 or less. Training with autograd order also left
native drift above the limit, even with BF16 vision (0.01047). Both
all-layer QKV adapters remain unqualified on those serving paths.

#### Shared BF16 multimodal forward

For the tested dense Decider v1.2 checkpoints on GB10, use
`"target": "vision"`, `"vision_precision": "bf16"`,
`"vision_eval": "training"` and `"capture_trajectory": true`.
Leave `ANTFLY_DECIDER_CUDA_DECODER_AUTOGRAD_ORDER` unset. Make cuDNN
available to both processes. From this directory, with a fresh job
output and reload directory, run

```sh
ANTFLY_CUDA_TRAINING_BF16_VISION=1 ANTFLY_CUDA_TRAINING_BF16_DECODER=1 \
  "$TRAINER" "$JOB"
python3 check_decider_vision.py "$JOB" --trajectory --precision publisher
ANTFLY_DECIDER_CUDA_MULTIMODAL_BF16=1 \
  python3 qualify_decider.py reload "$JOB" --trainer "$TRAINER" --merge "$MERGE"
```

Set `ANTFLY_DECIDER_CUDA_MULTIMODAL_BF16=1` **before loading the
merged checkpoint** in the CUDA service. This opt-in setting keeps
the projections in BF16 during upload. It requires dense BF16 weights
and excludes NF4 and forced FP32. It also affects the weights available
to text-only requests, which still use the packed text decoder.
The older `ANTFLY_DECIDER_CUDA_VISION_BF16` flag alone keeps the
ordinary serving decoder.

For image requests the shared graph processes each unpadded sequence
independently. Attention stays local to each image. The merger sees
all the request's patches together. Every question reads its own
marker after the full decoder. Serving releases each block's inputs as
it advances and rounds readout weights and scores to BF16.

The [GB10 measurements](cuda-gb10-decider-multimodal-bf16.json) compare
vision gradients against publisher autograd at each run's own
pre-update weights. For the 27B reference we staged transfers through
pinned memory and recomputed decoder activations to fit one GPU.
The previous projection backward pass cast the FP32 cuBLASLt output
to BF16. The current pass uses the forward cuBLAS workspace and BF16
output directly.
Every dense gradient and both LoRA factors passed the existing 5%
limit across all 32 updates in default branch order. The table gives
the largest relative L2 error across targets and updates. Repeating
the seven jobs with the final binary reproduced every step loss and
all 53 saved tensor files byte for byte.

| Vision LoRA job | Updates | Previous | BF16 GEMM output | Peak GiB |
| --- | ---: | ---: | ---: | ---: |
| Flash last QKV | 4 | 1.19% | 1.47% | 9.12 |
| Flash all 24 QKV | 2 | 2.31% | 3.71% | 10.51 |
| Flash mixed resolutions | 4 | 1.99% | 1.62% | 9.68 |
| Flash OCR | 12 | 4.53% | 3.41% | 10.98 |
| Flash split request | 2 | 1.61% | 1.44% | 9.12 |
| 27B all 27 QKV | 2 | **5.31%** | 3.36% | 51.62 |
| 27B OCR | 6 | 3.73% | 3.79% | 53.27 |

Reversing the branch order still failed on Flash all-layer QKV
(7.02% at step two). Accumulating the rounded branch contributions
in FP32 and rounding once gave 4.13% with the previous GEMM and
3.11% with the new one. We kept the original BF16 additions. Only
that schedule was tested across the full matrix above.

**Merged checkpoints.** Seven reload checks passed using the shared
forward. These covered the two original Flash all-layer adapters,
the original Flash OCR adapter, and the new all-layer and OCR adapters
for both models. Each check compared every option on two held-out
questions. All decisions stayed correct, NLL matched, and the largest
probability difference was below 1e-16. The checks reuse the same
two-page and screenshot fixtures. They measure deployment drift and
do not establish generalization to new documents.

**Serving cost.** On the original Flash all-layer adapter the shared
path reduced maximum probability drift from 0.11318 to zero. It also
increased median warm session time from 77.5 to 127.6 ms. We used
`ANTFLY_GLIDE_TRACE=1` with `--teacher` and measured seven calls after
one warmup, excluding preprocessing and model load. Each mode repeated
the same two decisions exactly after an intervening OCR request and a
text-only request. These timings cover one two-page input on GB10.

#### Publisher BF16 vision training

For applications that need the publisher's BF16 backward pass,
[`train_decider_vision_bf16.py`](train_decider_vision_bf16.py) trains
through the released Transformers model on a single CUDA device.
It keeps the decoder frozen and checkpoints decoder blocks to limit
activation memory. To benchmark the memory and time tradeoff, run with
`ANTFLY_TRAIN_WINDOW=1`, then repeat in a fresh process with a new
output directory and `--no-decoder-checkpointing`. This flag keeps
decoder activations live through backward and can substantially raise
peak memory. Both modes use the same optimizer and numerical settings.

The trainer inserts the effective BF16 projection
weights into the graph for each optimizer batch. It sums their BF16
gradients across requests before differentiating the low-rank update
and running AdamW in FP32 on the CPU. A split request retains all of
its questions in attention. Only the selected labels contribute to
the current loss. A text-only step has zero projection gradients and
advances AdamW, including its running moments.

The resulting adapter uses the native merger and the same individual
reload checks. Its report identifies the trainer as `publisher_torch_bf16`.
The CLI enables deterministic PyTorch algorithms. Without that setting,
two fresh runs on a split OCR request differed by 1.18% in the first
dense gradient and 20.29% in the second. AdamW can amplify even small
differences near zero. Two deterministic runs reproduced every saved
tensor and the report byte for byte. The trainer checks encoded tokens,
image grids and pixels for train/evaluation overlap and input changes.
Replay compares two uses of the publisher graph with different weight
application and gradient calculations. These results do not establish
BF16 equivalence for the Zig backward pass.

The [BF16 vision runs](cuda-gb10-decider-publisher-vision.json) used
Torch 2.13.0 and Transformers 5.22.1 on GB10. The six-step OCR jobs
passed all per-tensor checks, with maximum relative errors of 2.18%
on Flash and 3.39% on 27B. Against archived first-step dense gradients,
the errors were 1.19% and 2.30%. The Flash split-request run used a
40% teacher weight and passed both steps at 1.38% or less. CPU factor
and AdamW replay reproduced every gradient and weight exactly in all
three runs. All six evaluation winners survived merge and reload with
maximum probability drift below 5.64e-5. To limit memory pressure on
GB10, we staged 27B CPU-to-GPU weight transfers through an 8 MiB pinned
buffer in the benchmark harness. The CLI uses the publisher loader.

#### Native FP32 vision trajectory

The native FP32 OCR job trains the last encoder block's `mlp.linear_fc2` at rank 2,
alpha 4, batch size 3 and learning rate 0.0001 over two epochs. The
independent replay checked all six updates. The largest relative L2
error across dense, A and B gradients was 1.84% on Flash and 0.84% on
27B. All three gradients were exactly zero in both text-only batches
on each checkpoint.

Flash also passed an image-only predicate and choice with all six
projection types (maximum relative error 0.072%). A separate job selected
`attn.proj` on all 24 encoder blocks and `merger.linear_fc2`, mixed teacher
and gold labels and split one state's questions between two updates.
The maximum relative error across those updates was 0.843%.

#### Held-out image decisions

The synthetic learning job routes red and blue tiles to two lanes. Each
pair has the same shape, instruction and choices. Swapping red and blue
changes the target. Training used eight tiles for three epochs with rank
8, alpha 16, batch size 2 and learning rate 0.001. The twelve evaluation
tiles use unseen shapes and shades. Both models train the same projection
as in the OCR job.

| Model | Correct before | Correct after | Mean NLL before | Mean NLL after |
| --- | ---: | ---: | ---: | ---: |
| Flash | 6/12 | 9/12 | 0.695100 | 0.656113 |
| 27B | 4/12 | 7/12 | 0.711294 | 0.681580 |

Across the twelve updates per model, maximum relative L2 error was
0.957% on Flash and 0.095% on 27B. In total, 21 Flash updates and
18 27B updates passed the FP32 check on every selected tensor. The
CPU replay of all six runs had maximum absolute differences of
1.04e-6 for factor gradients and 5.22e-8 for updated factors.

Both models retained both already-correct OCR answers. Mean OCR NLL
changed from 0.0007679 to 0.0007652 on Flash and from 0.0004821 to
0.0004830 on 27B. After merging each adapter into a fresh checkpoint,
all 14 predicted labels per model matched the pre-merge winners. The
maximum change in probability was 0.003484 on Flash and 0.004707 on
27B. These small tests demonstrate that the adapters can
learn from pixels. Real routing accuracy and calibration remain open.

#### Memory and time

Each profile starts a fresh trainer with a single square image, one
rank-8 update, alpha 16 and trajectory capture disabled. All peaks include
the loaded model. The CUDA allocation ledger tracks the high-water mark
through the update. NVML samples the trainer PID every 50 ms through
exit and can miss short peaks. The two measurements overlap on GB10's
unified memory. Each size was measured once.

| Image | Merged tokens | Flash ledger (GiB) | Flash NVML (GiB) | 27B ledger (GiB) | 27B NVML (GiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 256×256 | 64 | 9.55 | 9.80 | 52.53 | 52.69 |
| 512×512 | 256 | 9.66 | 9.90 | 52.31 | 52.28 |
| 1024×1024 | 1024 | 11.77 | 12.01 | 53.61 | 53.69 |
| 1280×1280 | 1600 | 14.85 | 15.09 | 55.28 | 55.52 |

With trajectory capture, the multi-image OCR runs peaked at 11.69 GiB
on Flash and 54.29 GiB on 27B in NVML. The tile learning runs reached
10.47 GiB and 52.73 GiB respectively.

The independent PyTorch checks ran separately. With whole-layer
checkpointing, peak PyTorch allocations were 12.25 GiB on Flash and
56.55 GiB on 27B. PyTorch reserved 12.60 GiB and 57.01 GiB respectively.

FP32 increases training cost. On the Flash learning task the earlier
implementation took 7.53 seconds for the 12 updates and the FP32 run took
37.26 seconds. Both include trajectory capture. The machine was shared,
so these times describe the measured runs only.

#### Cached FP32 qualification

The [activation cache measurements](cuda-gb10-decider-vision-cache.json)
use the same learning fixture. The table covers twelve optimizer updates
with trajectory capture disabled. Synchronization excludes model loading,
initial evaluation and final scoring. The memory columns are per-process
NVML peaks over the whole job. Each row is a pair of runs on a shared
GB10. Other processes can affect timing.

| Model | Cache budget | Uncached | Cached | Throughput gain | Uncached peak | Cached peak |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Flash | 1024 MiB | 22.78 s | 15.10 s | 1.51× | 10.47 GiB | 10.11 GiB |
| 27B | 2048 MiB | 136.02 s | 102.95 s | 1.32× | 52.77 GiB | 52.60 GiB |

A repeat using the final executable for both Flash runs took 23.14 s
uncached and 15.09 s cached (1.53×). The adapter matched both earlier
exports. Memory savings depend on the workload. On the multi-image 27B
OCR fixture with capture enabled, the peak rose from 54.29 GiB in the
earlier uncached run to 54.84 GiB with caching.

Across the six FP32 fixtures described above, all 57 tensor files from
the 39 updates matched the original runs byte for byte. Step losses
and train and evaluation metrics were identical. The independent
PyTorch comparisons above therefore apply to the cached gradients too.

In the captured learning runs, Flash retained 613 MiB and 27B retained
2037 MiB. Both recorded 32 image prefix hits. A separate 64 MiB Flash OCR
run kept only two decoder block visits, exercised replay on the remaining
blocks and reproduced all nine files. Adapting the first encoder block
produced zero image prefix hits as expected.

An earlier cache prototype let the allocator reuse oversized workspaces
for long-lived activations. It matched the learning trajectories but
reached 14.15 GiB on Flash and 79.06 GiB on 27B. Exact-size reuse avoids
this problem. Peak memory still depends on temporary allocations and
request shapes. Treat the configured budget as extra activation capacity.

Nsight Systems attributed 87.4% of GPU kernel time in a short uncached
Flash run to FP32 matrix multiplication and widening compact weights.
Two discarded schedules split activations and incoming gradients into
two or three rounded BF16 terms, multiplying each by the original BF16
matrix and accumulating in FP32. Both passed the Flash OCR comparison
against the uncached trainer. On the tile task the maximum relative L2
differences in gradients reached 306% and 255% across the independently
trained trajectories. This comparison includes optimizer drift. The
shipped implementation keeps the existing FP32 products.

#### Earlier mixed-precision controls

The [earlier vision measurements](cuda-gb10-decider-vision.json) cover the last
encoder block's `mlp.linear_fc2` with rank 2, alpha 4, batch size 3 and
two epochs at 0.0001. The two held-out questions were already correct
before training. Both checkpoints retained those winners after six
updates and a fresh merge. Flash held-out NLL changed from 0.0007610 to
0.0007577. On 27B it changed from 0.0004840 to 0.0004843.

The checks answer different questions.

- Recomputing the low-rank chain rule in PyTorch from native dense
  gradients gave maximum absolute factor gradient error 2.55e-9.
  AdamW replay differed by at most 7.46e-9. Both text-only batches
  had zero dense and factor gradients. Both merged BF16 projections
  matched PyTorch reconstruction exactly.
- Starting independently from the images, the first update's dense
  gradient exceeded 5% relative L2 error in all four comparisons below.
  The precision control uses half-precision operands and FP32 outputs
  for frozen decoder projections. The vision model still runs in BF16.
  Using FP32 throughout the Flash vision tower with the same decoder
  control gave 58.21% relative error. The reference loaded weights
  through a pinned buffer.
- The CUDA HTTP server retained all nine winners per base model on
  the mixed text, image and joint fixture against the BF16 publisher.
  The largest probability difference was 7.02e-5. Both merged models
  also retained their two held-out winners against the pre-merge
  training logits, within 7.40e-6. These checks used the direct
  `/ai/v1/decisions` endpoint.

| Checkpoint | BF16 relative L2 | BF16 cosine | Precision control relative L2 | Precision control cosine |
| --- | ---: | ---: | ---: | ---: |
| Flash | 50.87% | 0.873 | 48.66% | 0.883 |
| 27B | 278.56% | -0.370 | 191.86% | -0.707 |

At initialization the B factor is zero, so only B has a nonzero
gradient. Projecting the BF16 reference gradient through the initial A
factor gave 53.43% relative error and 0.862 cosine similarity on Flash,
and 224.04% relative error and -0.256 cosine similarity on 27B.
The independent check requires both the dense gradient and the B
gradient to pass the 5% limit.

To isolate the error, a temporary diagnostic build saved each decoder
layer's input, incoming gradient and input gradient on the first image
state. Both first-update files were byte-identical to their uninstrumented
counterparts. The PyTorch replay used half-precision decoder projections,
BF16 frozen vision projections and an FP32 target projection. The table
reports relative L2 errors against PyTorch.

| Check on the same native activations | Flash | 27B |
| --- | ---: | ---: |
| Gradient from the two question markers | 0.0080% | 0.0040% |
| Largest per-layer decoder input gradient error, given each native incoming gradient | 0.88% | 2.07% |
| Target projection gradient, given the native last vision block's incoming gradient | 0.0021% | 0.00093% |
| Target projection gradient, propagating the marker gradients through the full decoder and merger | 17.46% | 48.89% |

Scaling decoder gradients by 4,096 during the PyTorch replay increased
the last row to 23.76% and 51.94%. The trainer does not use this scaling.
Individual CUDA operator comparisons for rotary embeddings, delta
attention, normalization, GELU and softmax had maximum absolute error
below 1.5e-6. The later FP32 experiments above address the error
accumulated across projections in the mixed-precision training path.

Two additional Flash jobs exercised all six projection types on an
image-only predicate and choice, and `attn.proj` on all 24 blocks plus
`merger.linear_fc2` using mixed teacher labels. The latter split the
two questions over separate optimizer updates. Every selected projection
received nonzero B-factor gradients at both updates.

### Photo verification and routing on GB10

**Neither adapter improved binary accuracy on this task.** The
[per-model results](cuda-gb10-decider-photos.json) compare the base
checkpoint and its merged vision adapter through the same CUDA teacher
exporter. Both ran one epoch on 40 photos with four decisions per photo,
rank 8, alpha 16, learning rate 0.0002 and eight decisions per update.
Only the last encoder block's MLP output projection was adapted. CPU
replay of the LoRA chain rule and AdamW passed all 40 updates using
the trainer's dense gradients. Peak sampled GPU process memory was
11.42 GiB for Flash and 53.35 GiB for 27B.

The fixture uses a local split of the 1,000-photo Flickr8k test shard.
It is a proxy for photo decisions and does not measure production routing
quality. Sorting by JPEG SHA-256 assigns disjoint candidate pools before
mining. After excluding duplicate captions and selecting pairs, the
calibration and test sets have 120 and 512 photos respectively. No image
or selected caption crosses splits. This is a custom evaluation, with
no guarantee that the base models never saw these images.

Each group of four photos contains two pairs selected by Jaccard
similarity of caption terms. A hard swap within a pair shares at least
two terms with the destination photo's captions and introduces at least
one new term. An easy swap across pairs shares none. Each selected
caption appears once on its source photo and once on another photo.
Some swaps may still describe the other photo correctly. The routing
column credits a caption only if its source photo gets a higher match
probability than the hard distractor. All four variants routed 512/512
easy pairs correctly.

| Checkpoint | Correct / 2,048 | Matches accepted / 1,024 | Hard swaps accepted / 512 | Easy swaps accepted / 512 | Hard routes / 512 |
|---|---:|---:|---:|---:|---:|
| Flash base | 1,895 | 987 | 116 | 0 | 487 |
| Flash merged | 1,895 | 988 | 117 | 0 | 488 |
| 27B base | 1,914 | 995 | 104 | 1 | 488 |
| 27B merged | 1,914 | 995 | 104 | 1 | 487 |

Flash corrected one error and introduced one. The 95% paired bootstrap
interval for the accuracy change was −0.15 to +0.15 percentage points
using 5,000 resamples of whole four-photo groups. The 27B adapter
changed no binary winners. Its bootstrap distribution is consequently
zero on this sample. Neither result establishes equivalence.

#### Calibration and reloads

Each variant fits one temperature on 480 calibration decisions by
minimizing binary negative log likelihood (NLL). The table shows test
values before and after scaling. Expected calibration error (ECE) uses
ten equal-width bins of match probability. The Brier score is the mean
squared error of the same probability. The fitted temperature multiplies
the checkpoint's existing temperature for this offline comparison only.

| Checkpoint | Multiplier | NLL | Brier | ECE |
|---|---:|---:|---:|---:|
| Flash base | 0.780 | 0.20116 → 0.20343 | 0.05772 → 0.05769 | 0.01590 → 0.01891 |
| Flash merged | 0.780 | 0.20105 → 0.20331 | 0.05767 → 0.05763 | 0.01582 → 0.01797 |
| 27B base | 1.020 | 0.19206 → 0.19110 | 0.05138 → 0.05134 | 0.02946 → 0.02869 |
| 27B merged | 1.018 | 0.19197 → 0.19108 | 0.05137 → 0.05134 | 0.02959 → 0.02972 |

The trainer's evaluation file contains just the first four calibration
photos. The separate reload check compares the 16 final FP32 training
predictions with the merged CUDA export at the original temperature.
The 27B check passed with maximum probability difference 0.00499.
**Flash failed the zero-winner-change check.** The sixth decision was a
true match. Its probability fell from 0.502003 in training to 0.497098
after reloading, compared with 0.496005 on base Flash. This calibration
example is outside the 2,048 test decisions.

Repeating the Flash reload with `ANTFLY_GLIDE_CUDA_FP32=1` put that
probability at 0.500849 and preserved all 16 winners. Maximum probability
error fell to 0.00198. This shows sensitivity to the inference precision
path. The FP32 control uses more memory. It does not change the original
cross-precision failure.

With `vision_eval=inference`, the held-out pass and fresh default CUDA
reload both gave the sixth decision a match probability of 0.49709849.
All 16 winners agreed. The maximum absolute probability difference was
1.11e-16. Both scored 14/16, so this corrects the validation estimate
without improving the decision. All 22 training files matched the original
run byte for byte. A second Flash job adapting all six projection types
also passed the reload check with zero probability error.
On 27B, the four decisions on two validation photos matched a fresh
merge exactly. All five training files were unchanged.

#### Mixed-image activation cache

The three training requests contained one, four and two photos in
that order. Each asked four questions about the last photo. Batches
of five split both multi-image requests across updates and left a
two-decision final batch. Evaluation used two more photos. The cached
and uncached runs on each checkpoint produced identical losses, metrics
and bytes in all six safetensors files. The cached runs each reused
20 vision prefixes. Flash retained 58 decoder block visits and 27B
retained 69.

| Model | Budget | Uncached updates | Cached updates | Uncached peak | Cached peak |
|---|---:|---:|---:|---:|---:|
| Flash | 1 GiB | 13.93 s | 13.06 s | 11.24 GiB | 11.54 GiB |
| 27B | 2 GiB | 77.86 s | 105.85 s | 53.43 GiB | 53.97 GiB |
| 27B, cached first | 2 GiB | 80.86 s | 96.07 s | 53.37 GiB | 54.03 GiB |

These timings include trajectory capture during the three updates.
Peaks are per-process NVML samples at 50 ms intervals across the
whole job. In the repeat, another compute process was present in all
35 samples taken every five seconds during the two update windows.
The repeat also matched the initial uncached capture exactly. The
original 2 GiB cache added 36% and 19% to 27B update time.

#### Temporary buffer reuse on mixed images

The [follow-up measurements](cuda-gb10-decider-mixed.json) isolate
allocation behavior from the training arithmetic. The previous pool
kept idle buffers for old shapes even when full. Exact matching then
forced repeated allocations for each new request geometry. The trainer
now evicts the oldest idle entries under the same count and byte limits.
We also tested a separate prototype that widened large 27B projections
into a common 340 MiB buffer size.

The Nsight Systems profiles below count host CUDA API calls over the
whole process. All four use a 1 GiB temporary pool with 2,048 entries
and exact-size matching. The first control disables activation retention.
The other three use the same 2 GiB activation budget.

To reproduce the original control without retention, run the mixed
uncached job below with the trainer from `71daaaba45` and set
`ANTFLY_INFERENCE_CUDA_TEMP_STABLE_REUSE=1` and
`ANTFLY_INFERENCE_CUDA_TEMP_MAX_BUFFERS=2048`. Profile each fresh job
with `nsys profile --trace=cuda --sample=none --cpuctxsw=none --export=sqlite`.
Use the default allocator settings for unprofiled timings.

| 27B schedule | Device allocations | Stream synchronizations | Peak CUDA ledger | Update window |
|---|---:|---:|---:|---:|
| Original, no retention | 21,409 | 4,890 | 51.95 GiB | 156.62 s |
| Original, retained | 20,609 | 4,803 | 53.79 GiB | 125.85 s |
| Evict oldest idle buffers | 8,284 | 3,339 | 53.45 GiB | 119.07 s |
| Rejected common-size prototype | 4,011 | 2,877 | 53.14 GiB | 171.76 s |

Each retained profile had 58,730 driver kernel launches. Eviction cut
allocations by 59.8% and reduced peak CUDA ledger usage by 340 MiB
relative to the original retained profile. The common-size prototype
reduced allocations further but ran slower in both comparisons. It is
excluded from the trainer.

Without profiling, 27B took 97.65 s uncached, 84.04 s with eviction
and retention, and 144.62 s with the common-size prototype. Peak
sampled memory was 53.43, 53.68 and 53.39 GiB respectively. Flash took
30.55 s uncached and 30.78 s with eviction and a 1 GiB cache. All mixed
performance runs matched the original six files, losses and metrics exactly.

Other processes shared the GPU in every update window. The separate
27B inference evaluation job took 200.91 s for the same training
updates under varying load. Host time in kernel
launches ranged from 1.14 to 52.45 seconds across the profiles. These
measurements support the reduction in allocations. They cannot establish
a repeatable speedup on a dedicated GPU.

#### Mixed-image timing repeats

The [replay report](cuda-gb10-decider-replay.json) also records repeat
timings on the same workload. The first series used both cache orders.
27B took 78.11 and 79.83 s uncached, and 77.72 and 78.62 s with 2 GiB.
Some trials shared the device, including two Flash timings that overlapped
other replay work. We excluded that series from the isolated comparison.

The repeat used a fresh process for each measurement. With
`--nvml-device 0`, `measurement.json` now reports `nvml_shared_samples`,
the number of trainer memory samples with another compute context on
that device. This covers the whole process at 50 ms intervals and
cannot rule out activity between samples. Times cover only the three
synchronized updates including trajectory capture. Memory is the peak
sampled for the trainer process.

Flash ran uncached, cached, cached, uncached. None of the 2,120 samples
detected another compute process. With a 1 GiB budget, the update times
were 12.41 and 12.48 s, versus 14.03 and 14.23 s uncached. Mean time
fell 11.9% and peak memory rose from 11.24 to 11.39 GiB. All six files,
losses and metrics were unchanged.

The 27B repeat used the trainer from `36d115f4ef`. We excluded one
run with another compute context present in 377 samples. The next four
ran in the same cache order as Flash. None of 16,066 NVML samples
detected another compute process. Uncached runs took 77.21 and 77.05 s.
With a 2 GiB budget they took 75.58 and 76.06 s. Mean time fell 1.7%
and peak process memory rose from 53.43 to 53.70 GiB. Both cached runs
reused 20 vision prefixes and avoided 69 decoder blocks. All six files,
losses and metrics matched the uncached control and CPU replay passed.

Keep the default budget at zero. The modest gain on 27B comes from
a short workload with repeated images. The Flash result supports trying
1 GiB on similar workloads with enough headroom.

### Held-out support and document routing

The [per-class measurements](cuda-gb10-decider-field.json) compare the
base model and the reloaded export on the same labeled examples. We used
the CUDA teacher command in fresh processes for inference only. No teacher
probabilities were used as training labels.

#### Flash results

| Task | Model | Correct | Fixed | Regressed | NLL | Multiclass Brier | Top-1 ECE |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Card requests | Base | 430/480 | | | 0.341 | 0.156 | 0.036 |
| Card requests | Readout | 440/480 | 15 | 5 | 0.255 | 0.121 | 0.025 |
| Card requests | Decoder LoRA | 430/480 | 8 | 8 | 0.322 | 0.151 | 0.021 |
| Scanned pages | Base | 302/512 | | | 1.337 | 0.551 | 0.063 |
| Scanned pages | Readout | 364/512 | 83 | 21 | 0.927 | 0.398 | 0.031 |
| Scanned pages | Decoder LoRA | 364/512 | 77 | 15 | 1.005 | 0.416 | 0.036 |
| Scanned pages | Vision LoRA, two epochs | 347/512 | 65 | 20 | 1.135 | 0.465 | 0.050 |
| Scanned pages | Vision LoRA, four epochs | 352/512 | 70 | 20 | 1.062 | 0.438 | 0.061 |

Readout and decoder LoRA each gained 12.1 percentage points on documents.
Inspect the errors before choosing an export. Base Flash identified 27/32
forms, compared with 14 for readout, 21 for decoder LoRA and 20 for
four-epoch vision LoRA. Readout
correctly classified 18 more emails. On card requests, nine of the ten
net additional readout hits came from the order-physical-card intent.
The two-sided exact McNemar p-values are below 1e-8 for document
readout and decoder LoRA and 0.041 for card readout. These are exploratory comparisons
without adjustment for multiple tests. The banking gain is tentative.

All four readout and decoder exports preserved every development winner,
including 24 predictions where the first two probabilities were within
0.05 before export. The maximum absolute probability change was 0.00234
or less. We kept the original checkpoint temperature. ECE uses ten
equal-width bins of the top probability. Brier sums squared probability
errors across classes and averages over examples.

The original Flash executable from `14973dac7c` trained these models.
Local and independent CPU replay with `--match-arithmetic` passed all
400 readout and decoder LoRA updates. Readout gradients and weights
matched exactly. The largest independent LoRA gradient and weight errors
were 8.51e-6 and 1.08e-5. Replay uses captured native features.
Repeating preparation, training and scoring for banking readout reproduced
the saved weights and held-out predictions byte for byte.

**Four-epoch vision LoRA gained 9.8 percentage points** (paired p = 1.14e-7).
It identified five additional pages compared with two epochs, while
top-1 calibration error rose from 0.050 to 0.061. This run used the
native FP32 backward pass, a 1 GiB vision cache and
`vision_eval=inference`. The development evaluation and fresh merged
export agreed on all 128 pages, with 98 correct and a maximum probability
difference below 4e-16. Local CPU replay passed all 128 steps, with
maximum absolute gradient and weight errors of 3.82e-6 and 9.32e-8
or less. The initial factors and the first 77 snapshots reproduced
the earlier interrupted run byte for byte.

**The earlier two-epoch vision result gained 8.8 percentage points** (paired p = 1.03e-6).
The training process received SIGTERM after step 77. Before scoring,
we selected the last complete epoch, step 64, and exported its A and B
factors for the final vision block's `mlp.linear_fc2`. The run used a
1024 MiB activation cache. CPU replay of the chain rule and AdamW for
all 64 steps gave maximum gradient and weight differences of 2.63e-6
and 7.46e-8 or less. The merged BF16 matrix exactly matched an independent
PyTorch calculation. Fresh CUDA processes gave identical predictions on
128 development pages, 93 correct. The interrupted run has no final FP32
evaluation capture, so the training-to-serving reload check is unavailable.
The shorter schedule limits comparisons with the four-epoch runs.

#### Document results with BF16 vision activations

We repeated the four-epoch document experiment with
`ANTFLY_DECIDER_CUDA_VISION_BF16=1` and cuDNN. Both the base model and
the fine-tuned exports used the new setting. The data splits, label
order, checkpoint and optimizer settings stayed fixed.

| Model | Correct | Fixed | Regressed | NLL | Multiclass Brier | Top-1 ECE |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Base | 298/512 | | | 1.338 | 0.551 | 0.061 |
| Readout | 359/512 | 86 | 25 | 0.931 | 0.400 | 0.052 |
| Decoder LoRA | 361/512 | 83 | 20 | 1.011 | 0.419 | 0.044 |

Readout and decoder LoRA gained 11.9 and 12.3 percentage points over
their common base. They classified five and three fewer pages correctly,
respectively, than the original tuned models. On forms, the base scored
26/32, readout 10/32 and decoder LoRA 19/32. Closer agreement with the
publisher on the small gradient fixture does not predict higher test
accuracy.

Both CPU replays passed all 256 updates. The largest independent
gradient and weight errors were 6.20e-6 and 3.83e-6 or less. The two
reloaded models retained all 256 development winners, including 20
with a top-two margin at or below 0.05. The maximum absolute probability
change was 0.00138 or less. For this repeat, use the commands below with
`ANTFLY_DECIDER_CUDA_VISION_BF16=1` exported before the document runs.

#### Four-epoch document results on 27B

We repeated the Flash schedule on 27B with the default CUDA vision
precision. The split, page order, class options and hyperparameters
were identical. Each row reports the fresh model's 512 test decisions.

| Model | Correct | Fixed | Lost | NLL | Brier | ECE |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 27B base | 277 | | | 1.517 | 0.608 | 0.080 |
| 27B readout | 358 | 102 | 21 | 1.005 | 0.422 | 0.038 |
| 27B decoder LoRA | 348 | 85 | 14 | 1.127 | 0.464 | 0.056 |
| 27B vision LoRA | 326 | 63 | 14 | 1.249 | 0.503 | 0.058 |

Readout gained 15.8 percentage points and decoder LoRA gained 13.9
points. Correct forms dropped from 21/32 to 13 and 16, respectively.
Both exports preserved every development decision, including four
low-margin decisions per model. Maximum probability changes were
5.53e-6 for readout and 1.44e-4 for LoRA. For 27B we scored development
and test pages back to back in one process per export, splitting the
results after the 128 development pages.

Readout passed both CPU replays. Decoder LoRA passed all 768 gradient
checks and reproduced all weights exactly in the independent CUDA
replay with `--device cuda --match-arithmetic`. Local CPU replay
reproduced every update using the captured gradients. The largest
absolute error in its recomputed gradients was 4.39e-6 or less.
Independent CPU replay failed on the first step. At element [4200, 0]
of the down projection's B factor, native and CPU gradients of 1.65e-8
and 2.47e-9 led to an 8.50e-5 weight difference after AdamW. The
absolute tolerance remains 2e-5.

**Vision LoRA gained 9.6 percentage points** (paired p = 1.41e-8).
Specifications improved from 8/32 to 21/32 and emails from 6/32 to
15/32. Forms stayed at 21/32. Letters fell from 25/32 to 21/32.
Readout tuning still led overall with 32 more correct test decisions.

The native FP32 backward pass trained rank-4 adapters on the last
visual block's `mlp.linear_fc2` with a 1 GiB cache. Development accuracy
rose from 77/128 to 97/128. With `vision_eval=inference`, the fresh
export preserved all 128 winners, including 11 low-margin decisions,
with a maximum probability change below 5e-16. CPU replay verified
all 128 updates and the exported factors. Maximum absolute errors were
2.06e-6 for gradients and 1.27e-7 for weights. The update window took
16,417 seconds on GB10 with other work on the device during part of
the run. The CUDA allocator tracked a physical peak of 51.31 GiB
through the last update. This study measures the default native path.
It does not qualify BF16 backward.

#### Data and reproduction

* [BANKING77](https://huggingface.co/datasets/PolyAI/banking77/blob/main/README.md)
  by Casanueva et al., PolyAI (CC BY 4.0). The script selects 12 related
  card intents, formats the label names as options and samples 24
  training, eight development and 40 published test messages per intent.
* [RVL-CDIP sample](https://huggingface.co/datasets/hf-tuner/rvl-cdip-document-classification)
  from hf-tuner. Each of the 16 classes contributes 32 training, eight
  development and 32 published test pages. The input is a grayscale scan
  scaled to fit 256 × 320 pixels with white padding and no OCR text.

These are balanced subsets of public data. Class frequencies, scan
quality and error costs can differ from live workloads. Pretraining
exposure is unknown. The script reserves the published test split first,
deduplicates normalized text or rendered PNG bytes across splits and
samples with seed 2211. It does not detect near duplicates. Four epochs
at learning rate 0.0002 and batch size 16 give 72 banking or 128 document
updates. Adapters use rank 4 and alpha 4.

Run from `zig/pkg/inference` with an empty output directory for each
command. Preparation used Python 3.12, PyArrow 21 and Pillow 13. Scoring
uses the PyTorch and safetensors environment for the other reload checks.
The optional download verifies the pinned Parquet hashes before publishing
each cache entry. Omit it to use an existing fixture cache.

```sh
FIELD=scripts/glide/qualify_decider_field.py
for task in banking documents; do
  python3 "$FIELD" prepare "$task" "$R/$task" --download
  for method in readout lora; do
    python3 "$FIELD" run "$R/$task" "$FLASH" "$method" "$R/$task-$method" \
      --trainer "$TRAIN" --merge "$MERGE"
  done
done
python3 "$FIELD" run "$R/documents" "$FLASH" vision "$R/documents-vision" \
  --epochs 4 --vision-eval inference --trainer "$TRAIN" --merge "$MERGE"
for method in readout lora; do
  python3 "$FIELD" run "$R/documents" "$LARGE" "$method" "$R/documents-27b-$method" \
    --trainer "$TRAIN" --merge "$MERGE"
done
python3 "$FIELD" run "$R/documents" "$LARGE" vision "$R/documents-27b-vision" \
  --epochs 4 --vision-eval inference --trainer "$TRAIN" --merge "$MERGE"
```

The runner writes the job, trajectory, teacher exports and `scores.json`.
It exits with an error on reload drift even when test accuracy improved.
For a new vision run the command above also checks pre-export scores
using deployment precision. Omit `--vision-eval inference` to compare
the FP32 training path to the reloaded model.
Keep the downloaded data, input examples and individual predictions local.

### Remaining single-GPU training work

1. Test on adjudicated routing examples with representative class
   frequencies and a separate calibration set. Verify near-threshold
   decisions on the actual deployed inference path after every merge.
2. Compare the merged Flash all-layer adapter in native serving and
   publisher inference starting with the held-out two-page request.
   Locate the first differing activation and retest the reload limit.
3. Extend [attention replay](#bf16-vision-attention-replay) checks to
   other devices, especially where Flash uses a different split
   schedule. Measure end-to-end training and the peak scratch
   allocation on longer image sequences.
4. Keep BF16 opt-in while checking larger ranks, more target modules
   and longer training runs against independent publisher gradients.

### Earlier single-request training results

The [per-run results](cuda-gb10-decider-training.json) separate training
arithmetic, publisher agreement, reloads and timing. These small synthetic
fixtures exercise the implementation. They cannot establish deployment
quality for a particular routing task.

Across the 22 jobs, PyTorch reproduced all 1,272 local updates at native
weights. The maximum absolute errors were 3.82e-6 for gradients, 7.46e-9
for updated weights and 3.18e-7 for step loss. Independent trajectories
with standard AdamW passed in 15 of the 22 jobs. The matched arithmetic
check above passed all 22. The separate raw-prompt check passed in
3 of 15 dense jobs. All 15 agreed on every final winner. The gradient
gate failed in 11 jobs, with a worst relative L2 error of 23.37% for
27B LoRA at 48 updates. Using identical features brought the worst
relative error across the same jobs below 0.005%. The 48-update Flash
readout failed only the initial winner check.

**Fresh reloads.** A separate process scored every joint and 96-update
high-rate export after replacing the head or merging the adapter.
All 12 reloads preserved all 90 predictions across repeated fixtures.
Maximum absolute probability and mean NLL differences were 0.000296
and 0.0000515. These checks use native teacher export on the held-out
examples. They do not exercise the HTTP gateway.

**Joint decisions.** All six Flash and 27B runs passed independent PyTorch
replay over four updates. The pre-optimization and optimized trainers
produced 40 byte-identical tensor files across readout, LoRA and QLoRA.
The largest change in reported step NLL was 3.34e-16. All three Flash
students learned from the 27B teacher and retained 3/3 held-out winners.
Training NLL fell but held-out NLL rose in all three Flash runs.

**Routing.** All six 96-update runs at 0.001 reached 12/12 held-out
decisions. PyTorch replay at native weights passed every update,
including the optimizer check with identical gradients. Independently
evolving weights can accumulate enough drift to fail the shared
`atol=2e-5, rtol=2e-4` tensor check. The table gives the first failing
gradient comparison when that happened.

| Model | Method | Final held-out NLL | Independent replay at 96 updates |
| --- | --- | ---: | --- |
| Flash | Readout | 0.11924 | Pass |
| Flash | LoRA | 0.000272 | Step 62 |
| Flash | QLoRA | 0.000261 | Pass |
| 27B | Readout | 0.25660 | Step 12 |
| 27B | LoRA | 0.05701 | Step 37 |
| 27B | QLoRA | 0.01910 | Step 39 |

The six standalone 48-update runs reproduced every step loss and all
288 snapshots from the first half of the longer runs. At 48 updates,
all Flash methods passed independent replay and scored 12/12. The 27B
readout, LoRA and QLoRA scores were 11/12, 10/12 and 9/12. Each 27B
method failed independent replay at the same step as its longer run.

The original Flash LoRA trajectory matched the optimized one through the
first failing comparison. Only 32 gradient elements at step 68 differed
between native builds, by at most 4.55e-13. The final adapter was identical.

The four cases that exceeded tolerance at 0.001 passed independent
96-step replay at the trainer's default learning rate of 0.0001. At this
rate, Flash LoRA scored 7/12 and 27B readout, LoRA and QLoRA scored
9/12, 7/12 and 3/12 respectively. Use this control to test arithmetic.
Select a learning rate on a separate validation set for a real task.
These runs used PyTorch 2.13.0+cu130. The earlier GLiDE qualification
used 2.14.1+cu130, so the comparisons span different reference builds.

**Publisher agreement.** Both dense Flash joint runs passed the raw-prompt
check. On 27B, all eight joint winners matched, but the last batch's
gradient relative L2 error reached 11.37% for readout and 14.79% for LoRA
on both builds. Substituting native features in the same PyTorch check
reduced the errors to zero and 0.0011%. With routing data, three of 36
initial Flash winners differed from the publisher. All 36 matched after
training. The 96-step 27B LoRA run passed the publisher check. The 27B
readout gradient differed by 12.42%. Keep these failures separate from
replay on captured native features.

**Distributed checks.** On Flash, a single NCCL rank reproduced both
48-update readout and LoRA exports exactly. Two processes on one GPU
using `scripts/test_cuda_ranks.sh` retained 12/12 decisions in both runs.
Maximum absolute step NLL differences from single-process training were
5.76e-7 for readout and 2.84e-6 for LoRA. The two-process check simulates
the transport. Multi-GPU NCCL correctness and scaling remain open.

#### Update timing

On the same GB10, builds of `aeff11f5d2` and `2fb5e0c3c3` used the
pinned Nix Zig 0.17.0 toolchain, ReleaseFast, CUDA enabled and Metal
disabled. Each job ran 96 routing updates without trajectory capture.
Runs alternated order by pair. The table shows milliseconds per update
in execution pairs, with the original build in the first column of
measurements. All ten pairs exported byte-identical final tensors.

| Model | Trainer | Original ms | Optimized ms |
| --- | --- | ---: | ---: |
| Flash | Readout | 0.250, 0.253, 0.203 | 0.232, 0.230, 0.223 |
| Flash | LoRA | 4.16, 4.11, 4.16 | 2.82, 3.05, 3.01 |
| Flash | QLoRA | 3.34 | 2.35 |
| 27B | Readout | 0.235 | 0.231 |
| 27B | LoRA | 27.28, 11.53 | 7.57, 6.64 |

Flash LoRA's median improved by 1.38×. Both 27B LoRA pairs improved,
with substantial variation in baseline time. The readout results overlap
on Flash and the single 27B pair was close. Treat single pairs as pilots.
These are update windows on a shared system. Some runs overlapped NF4
preparation on the same GPU. The first 27B LoRA pair took about 72 seconds per job
including model load, feature extraction, evaluation and export. No
paired 27B QLoRA timing was taken.

### Reproduce Decider training checks on GB10

For a short qualification run, set `"capture_trajectory": true` in the job.
This saves frozen features, gradients and weights at each step. Keep these
local since the files contain training data and grow with the update count.
Use PyTorch and safetensors to replay the updates from the captured features.

```sh
# Run the check that matches the completed job
python3 scripts/glide/check_readout_training.py "$R/readout-job.json"
python3 scripts/glide/check_adapter_training.py "$R/job.json" --device cuda
# Replay with native rounding, still advancing independent optimizer state
python3 scripts/glide/check_readout_training.py "$R/readout-job.json" --match-arithmetic
python3 scripts/glide/check_adapter_training.py "$R/job.json" --device cuda --match-arithmetic
# Check adapter gradients on CPU at each native step and isolate AdamW arithmetic
python3 scripts/glide/check_adapter_training.py "$R/job.json" --local-replay
```

From `zig/pkg/inference`, set `TRAIN` and `MERGE` to the absolute paths of
the CUDA training and merge binaries. Use a fresh worktree-local directory
`R` and unmodified checkpoints `FLASH` and `LARGE` (27B). The following
commands exercise 27B to Flash distillation, a partial last batch and the
second epoch's frozen cache. The teacher sees the two training states only.
Four decisions use 40% teacher supervision and one uses only the teacher.

```sh
mkdir -p "$R"
S=scripts/glide
"$TRAIN" --teacher "$LARGE" testdata/finetune/glide/decider_train.jsonl "$R/teacher"
python3 "$S/qualify_decider.py" prepare "$FLASH" "$R/joint" lora \
    --epochs 2 --teacher "$R/teacher/teacher.jsonl"
job="$R/joint/job.json"
"$TRAIN" "$job"
python3 "$S/check_adapter_training.py" "$job" --device cuda
python3 "$S/check_adapter_training.py" "$job" --device cuda --local-replay
python3 "$S/qualify_decider.py" reload "$job" --trainer "$TRAIN" --merge "$MERGE"
```

Repeat with each checkpoint and method in a new directory. Use
`check_readout_training.py` without `--device` for readout. Omit
`--teacher` and use `--epochs 12` or `--epochs 24` for the 48 or 96
update routing jobs. They use GLiDE's 24 training and 12 held-out rows,
batch size 6, learning rate 0.001, rank 4 and alpha 3. Pass
`--learning-rate 0.0001` for the trainer's default rate. The reload check
starts a fresh teacher process on the held-out states, verifies the option
order and requires unchanged winners, maximum probability error at most
0.01 and mean negative log likelihood (NLL) within 0.01. Allow space for
a temporary full checkpoint when merging adapters.

For independent dense checks, use the trusted publisher package from the
same revision, Transformers, PyTorch and safetensors. Capture once per
checkpoint and dataset. The script keys the capture by release manifest,
configuration, tokenizer, head and split contents. Keep the captured
features private.

```sh
PYTHONPATH="$FLASH/source/src" python3 "$S/check_decider_publisher.py" capture "$R" "$job"
python3 "$S/check_decider_publisher.py" check "$R" "$job" --trajectory
```

The publisher runs the raw prompts in BF16. The initial check uses its
actual logits. The final check applies the exported head to its hidden
states or recomputes the final MLP with FP32 adapters at its residual.
With `--trajectory` the gradient check uses each batch at identical
pre-update weights, first with publisher features and then with native
features. It follows the supervised question order across split requests,
short batches and epoch boundaries. The summary reports the maximum
over updates and lists each step's zero-based, half-open row range.
Omit the flag to reproduce the historical last-batch check.
It requires relative L2 error at most 5% for every trainable tensor.
Both probability checks require zero winner changes and maximum absolute
error at most 0.05. The dense publisher has no NF4 equivalent.

For a second control, use `--precision matched` on both commands. This
keeps the publisher's tokenizer, processor and Transformers graph. The
language model uses FP16 linear operands with FP32 accumulation and
FP32 residuals and readout. For QLoRA the PyTorch reference independently
quantizes every decoder projection in blocks of 64. Run QLoRA captures
separately from dense captures. The cache key distinguishes the three
precision modes and includes the image contents. The thresholds stay
the same. Keep the unmodified BF16 check for dense jobs.

To isolate backbone precision, pass the directory containing the matched
capture to the BF16 check. The directories may coincide because the keys
include precision. This prints the comparison even when the BF16 gate
fails and retains the nonzero exit status on failure.

```sh
python3 "$S/check_decider_publisher.py" check "$R" "$job" --matched-reference "$R" --trajectory
```

`matched_seed_relative_l2` compares the logit gradients of each checked batch.
`matched_fixed_seed_gradient_relative_l2` measures the weight gradient
error with the same logit gradient applied to the matched Torch tail.
For QLoRA these diagnostics are available with `--precision matched`.

To exercise text, image, multi-image and multi-question states in one
split, pass `--images` to `qualify_decider.py prepare` with two epochs.
The fixture reuses the repository's Qwen OCR images. To include teacher
labels, first export `testdata/finetune/glide/decider_images_train.jsonl`
with `--teacher`, then pass both `--images` and `--teacher PATH/teacher.jsonl`
to the preparation script.

For vision LoRA, prepare a fresh job for each checkpoint. The local
replay uses the captured dense gradients. The independent reference
requires the trusted publisher package. The default checks just the first
update. Use `--trajectory` to check every batch including text-only
updates, partial batches and later epochs.

```sh
python3 "$S/qualify_decider.py" prepare "$FLASH" "$R/vision" lora --images --vision --epochs 2
job="$R/vision/job.json"
"$TRAIN" "$job"
python3 "$S/check_vision_training.py" updates "$job"
python3 "$S/qualify_decider.py" reload "$job" --trainer "$TRAIN" --merge "$MERGE"
PYTHONPATH="$FLASH/source/src" python3 "$S/check_decider_vision.py" "$job" --precision fp32 --trajectory
```

For the original BF16 control on the native FP32 job, rerun the last command with
`--precision publisher` and omit `--trajectory`. The historical
`--precision matched` option checks the older FP16 decoder control.
Both controls exceed the 5% limit on this fixture.

To evaluate the experimental **native** BF16 encoder and decoder, use a
fresh job. Omit both precision switches for the original BF16 control.
The publisher comparison reports every step before exiting nonzero
if any tensor exceeds the limit. Structural errors abort immediately.

```sh
python3 "$S/qualify_decider.py" prepare "$FLASH" "$R/native-bf16" lora --images --vision --epochs 2 --vision-precision bf16
job="$R/native-bf16/job.json"
ANTFLY_CUDA_TRAINING_BF16_VISION=1 ANTFLY_CUDA_TRAINING_BF16_DECODER=1 \
  ANTFLY_TRAIN_WINDOW=1 "$TRAIN" "$job"
python3 "$S/check_vision_training.py" updates "$job"
python3 "$S/qualify_decider.py" reload "$job" --trainer "$TRAIN" --merge "$MERGE"
PYTHONPATH="$FLASH/source/src" python3 "$S/check_decider_vision.py" "$job" --precision publisher --trajectory
```

To train with the publisher's BF16 graph, use the trusted source package
from the same checkpoint. This example uses the initial factors from
the native job above for a paired comparison. Omit `--initial` to start
from a deterministic random A and a zero B. Use a new output directory
and the default `vision_eval=training`. The publisher path evaluates
its own BF16 logits and has no native activation cache.

```sh
python3 "$S/qualify_decider.py" prepare "$FLASH" "$R/bf16" lora --images --vision --epochs 2
job="$R/bf16/job.json"
PYTHONPATH="$FLASH/source/src" python3 "$S/train_decider_vision_bf16.py" "$job" \
  --initial "$R/vision/run/initial.safetensors"
python3 "$S/check_vision_training.py" updates "$job"
PYTHONPATH="$FLASH/source/src" python3 "$S/check_decider_vision.py" "$job" --precision publisher --trajectory
python3 "$S/qualify_decider.py" reload "$job" --trainer "$TRAIN" --merge "$MERGE"
```

To run the balanced image-only learning fixture and the memory sweep,
use fresh directories and install Pillow. The optional `--nvml-device`
argument requires pynvml and a physical GPU index. The CUDA allocation
ledger is reported even without NVML.

```sh
python3 "$S/measure_decider_vision.py" "$FLASH" "$R/learn" --trainer "$TRAIN" --learning --nvml-device 0
PYTHONPATH="$FLASH/source/src" python3 "$S/check_decider_vision.py" "$R/learn/job.json" --precision fp32 --trajectory
python3 "$S/qualify_decider.py" reload "$R/learn/job.json" --trainer "$TRAIN" --merge "$MERGE"
for side in 256 512 1024 1280
do
  python3 "$S/measure_decider_vision.py" "$FLASH" "$R/size-$side" --trainer "$TRAIN" --side "$side" --nvml-device 0
done
```

To check exact replay, compare a cached run with the uncached learning
run above. The checker requires identical per-step losses, metrics and
bytes for the initial factors, every gradient and update file, held-out
logits and exported adapter. For timing, use `--timed` on both runs.
That disables trajectory capture and compares losses, metrics and the
exported adapter. Use fresh output directories for each command.

```sh
python3 "$S/measure_decider_vision.py" "$FLASH" "$R/cached" --trainer "$TRAIN" --learning --cache-mib 1024 --nvml-device 0 --reference-run "$R/learn/run"
python3 "$S/measure_decider_vision.py" "$FLASH" "$R/timed" --trainer "$TRAIN" --learning --timed --nvml-device 0
python3 "$S/measure_decider_vision.py" "$FLASH" "$R/timed-cached" --trainer "$TRAIN" --learning --timed --cache-mib 1024 --nvml-device 0 --reference-run "$R/timed/run"
```

#### Reproduce the photo qualification

Use Python 3.11+ with PyArrow for preparation and the same environment
as the local update check for training and reporting. By default the
script reads the cached 1,000-image Flickr8k test parquet under
`~/.cache/antfly/conformance-fixtures/flickr8k/`. The filename is its
SHA-256 followed by `.parquet`. Use `prepare --fixture PATH` for an
existing copy. Both the input digest and the generated prompts are pinned.
Keep the working files private. They include the photos, captions, and
absolute paths. Merging temporarily needs space for a second checkpoint.

```sh
PHOTOS="$S/qualify_decider_photos.py"
DATA="$R/photo-data"
python3 "$PHOTOS" prepare "$DATA"

# For 27B, use its checkpoint, a fresh directory, and a 2048 MiB budget.
MODEL="$FLASH"
RUN="$R/photo-flash"
BUDGET=1024
python3 "$PHOTOS" train "$MODEL" "$DATA" "$RUN" --trainer "$TRAIN" --cache-mib "$BUDGET" --nvml-device 0
python3 "$PHOTOS" score base "$DATA" "$RUN" --trainer "$TRAIN"
python3 "$PHOTOS" score merged "$DATA" "$RUN" --trainer "$TRAIN" --merge "$MERGE"
python3 "$PHOTOS" report "$DATA" "$RUN" > "$RUN/results.json"
```

The report writes the measurements before returning a nonzero exit
status on a reload mismatch. For the separate precision control, keep
`RUN` set to the Flash directory and run the following once.

```sh
ANTFLY_GLIDE_CUDA_FP32=1 python3 "$S/qualify_decider.py" reload "$RUN/job.json" --trainer "$TRAIN" --merge "$MERGE"
```

Run the cache comparison separately.
Both runs capture the full trajectory. The cached run checks all six
safetensors files, losses and metrics against the uncached control.

```sh
python3 "$PHOTOS" train "$MODEL" "$DATA" "$RUN/plain" --trainer "$TRAIN" --mixed --cache-mib 0 --nvml-device 0
python3 "$PHOTOS" train "$MODEL" "$DATA" "$RUN/cached" --trainer "$TRAIN" --mixed --cache-mib "$BUDGET" --nvml-device 0 --reference-run "$RUN/plain/run"
```

For a deployment comparison, use a fresh directory and the completed
FP32 training run as a control. The training check compares the factors,
every update, final adapter and training metrics. The separate reload
check compares validation logits with the actual merged model.

```sh
python3 "$PHOTOS" train "$MODEL" "$DATA" "$RUN/preview" --trainer "$TRAIN" --cache-mib "$BUDGET" --vision-eval inference --training-control "$RUN/run"
python3 "$S/qualify_decider.py" reload "$RUN/preview/job.json" --trainer "$TRAIN" --merge "$MERGE"
```

#### Check labeled routing data

Use a fresh joint JSONL split with a gold `target` for each question.
Keep the original traffic frequencies. The checker rejects identical
image bytes and normalized text-only states shared with the training,
evaluation or supplied calibration splits. Check for near-duplicates,
related requests and label quality separately.

```sh
"$TRAIN" --teacher "$MODEL" "$HELD_OUT" "$R/route-base"
"$TRAIN" --teacher "$MERGED_MODEL" "$HELD_OUT" "$R/route-merged"
python3 "$S/qualify_decider.py" routing "$JOB" "$HELD_OUT" \
  "$R/route-base/teacher.jsonl" "$R/route-merged/teacher.jsonl" --exclude "$CALIBRATION"
```

The report counts corrected and regressed decisions, top-1 accuracy,
NLL with a 1e-15 probability floor, the multiclass Brier score and
ten-bin top-1 ECE. Here the Brier score sums squared errors across all
options and ECE bins the winning probability. On binary choices this
Brier score is twice the single-event score in the photo benchmark.
Use repeated `--exclude` flags for additional development sets.

#### HTTP checks

The reload check uses a temporary checkpoint. For HTTP checks, set
`MODELS_DIR` to the local models directory and `MERGED_ID` to a fresh
model name. Save the merged checkpoint and capture the base reference
before starting the CUDA server.

```sh
"$MERGE" "$FLASH" "$R/vision/run" "$MODELS_DIR/$MERGED_ID"
PYTHONPATH="$FLASH/source/src" python3 "$S/check_decider_publisher.py" capture "$R" "$job"
```

Serve the original checkpoint under `BASE_ID` and the merged checkpoint
under `MERGED_ID`. The second check reads the trained evaluation logits
from the job directory. Use `--url` to override the default
`http://127.0.0.1:8090/ai/v1`.

```sh
python3 "$S/qualify_decider.py" serve "$job" --model "$BASE_ID" --reference "$R"
python3 "$S/qualify_decider.py" serve "$job" --model "$MERGED_ID"
```

For a strict before/after comparison, prepare identical jobs in separate
directories, run the two trainer builds, then pass both job paths to
`qualify_decider.py compare`. This checks every safetensors file byte for
byte and allows 1e-12 error in each step loss. For timing only, prepare
fresh jobs with `--timing` and enable the update window described above.

### Earlier Flash control

Before the resident loss and projection cache changes, a smoke run used
five training decisions across two joint states, three
evaluation decisions in a separate state, one epoch and batches of three
then two. Four training labels mixed 40% teacher probabilities with gold.
One used only the teacher. Flash supplied both teacher and student weights.
The adapters used rank 2 and alpha 4.

The readout replay passed on CPU with all 252 unused rows unchanged.
Independent PyTorch CUDA replay of the adapter updates agreed within
2.99e-8 for gradients and 5.06e-7 for weights. CPU replay with identical
optimizer inputs agreed within 3.73e-9 for weights. In an independent CPU
LoRA run, one gate projection gradient changed from 2.54e-9 to -5.41e-10.
AdamW amplified this into a 2.54e-5 weight difference, above the 2e-5
absolute tolerance. Independent CPU QLoRA replay passed.

After reloading each head or merged checkpoint, serving and training
evaluation loss differed by less than 0.00005. All three runs reduced
training loss and increased evaluation loss. Use a larger held-out set
to assess quality.

## Experimental NF4 inference

On supported CUDA devices, conversion already runs on the GPU. On GB10 a
Flash teacher trace spent 33.1 of 34.8 seconds in host/device copy calls.
The loader now reuses an admitted 8 MiB pinned window for BF16 inputs and
the packed output. The stream completes before the CPU consumes the result
or reuses the window. The packed dense loader can use a 32 MiB window.
Both retain the pageable path if pinned storage is unavailable. The first
batched 27B QLoRA job spent 66.2 seconds in weight upload, versus 479.0
seconds on the earlier 96-update run. Cache state and other workloads
varied, so these observations cannot establish a speedup ratio.

Set `ANTFLY_DECIDER_CUDA_NF4=1` before loading a Decider CUDA session to
compress decoder projections into host memory. Each 64-weight block stores
32 code bytes and one F32 scale. CUDA expands weights to F16 as needed for
the existing GEMMs. Embeddings, normalization and the F32 readout retain
their usual precision. This trades transfer and expansion work for lower
resident projection memory. Disk usage stays unchanged.

The flag also applies to teacher export. Leave it unset for a dense reference
and for checkpoints merged from QLoRA to avoid another quantization pass.
Training selects precision by method. Strict F32 mode conflicts with NF4.
Check probability drift on held-out examples before using confidence thresholds.

On GB10, Flash compressed 248 projections to 2,007,613,440 host bytes.
Using the three short states below plus the 2,048-token state, the dense and
NF4 paths both matched all 12 reference winners. The maximum absolute
probability error against BF16 rose from 0.00662 to 0.14318. An offline
comparison that rounded only MLP weights to NF4 reached 0.08518. Both
quantization experiments exceeded the 0.05 parity limit. Keep dense inference
for probability-sensitive decisions.

## Numerical checks

The backbone uses the [shared decoder CUDA path](CUDA.md) with BF16 embeddings,
F16 projection operands and F32 accumulation. The readout is widened from BF16
to F32 and uploaded once. Only the 255 logits per marker return to the host.
Compare probabilities against the publisher's BF16 reference before choosing
a confidence threshold.

Run from `zig/pkg/inference` with the checkpoint's `pplx_decider` package and
PyTorch installed in the reference environment. The Antfly path runs without Python.

```sh
export ANTFLY_DECIDER_CHECKPOINT=/absolute/path/to/checkpoint
R="$(git rev-parse --show-toplevel)/.benchmark-results/decider"
mkdir -p "$R"
export ANTFLY_DECIDER_REFERENCE="$R/decider-reference.json"
python3 scripts/glide/capture_decider.py "$ANTFLY_DECIDER_CHECKPOINT" "$ANTFLY_DECIDER_REFERENCE"
zig build test-decider-cuda -Dcuda=true -Dmetal=false -Doptimize=ReleaseFast
zig build test-glide test-glide-cuda check-kernel-ownership -Dcuda=true -Dmetal=false -Doptimize=ReleaseFast
python3 scripts/glide/check_cuda_delta.py --heads 32 --value-heads-per-key 2 --tokens 1,31,32,33,255,256,257,513
python3 scripts/glide/check_cuda_delta.py --heads 32 --value-heads-per-key 2 --tokens 256,512,1024 --bench
```

The fixture covers three states of 152, 164 and 363 tokens, with a choice,
a predicate and a score in each. The test checks exact input IDs and marker
positions, verifies length splitting and rejection, then scores the sequences
individually and batched. Each run requires identical winning labels and maximum
absolute probability error below 0.05. This small regression fixture does not
measure task accuracy or calibration.

## Grouped attention through 8,192 tokens on GB10

A complete bidirectional segment can use the shared cuDNN text graph.
The tiled path uses a second width of the existing Tile softmax program.
Both paths keep the original visibility ranges. A packed pair contains
two independent segments. See [dispatch and workspace limits](CUDA.md#long-inputs-on-gb10).

### Flash at 8,192 tokens

Median request latency covers text through host probabilities. All four
runs had five measured samples after three warmups. The previous executable
also repeated a single input as a batch of one. Its second median was
1,665.33 ms. The table uses the first set of samples for every engine.

| Implementation | Median (ms) | Maximum absolute probability error |
| --- | ---: | ---: |
| Previous Zig | 1,623.67 | 0.004467 |
| Zig with grouped tiles | 1,499.94 | 0.004467 |
| Zig with cuDNN | 1,301.52 | 0.004286 |
| PyTorch graph | 1,265.54 | 0.003297 |

All three winning options agreed with the publisher's eager BF16 oracle.
The cuDNN path cut latency by 19.8% from the previous Zig build and took
2.8% longer than PyTorch. Timings exclude model load, graph construction
and compilation. We excluded runs where the one-second process monitor
saw another CUDA compute process.
CPU and memory contention from builds on this shared host can still
affect timings. The shorter Flash medians were 289.14, 603.70 and
871.66 ms at 2,048, 4,096 and 2,048 + 4,096 tokens respectively. The
gain at 8,192 tokens did not carry over consistently to shorter inputs.

### 27B qualification

Both the separate and packed 2,048 + 4,096 inputs matched all six winning
options, with maximum absolute probability error 0.004902. Another job
used the GB10 during the timed packed run and the 8,192-token PyTorch
run. We exclude both from speed comparisons. The shared system ran out
of memory for further 27B runs. End-to-end Zig parity at 8,192 tokens
and a clean comparison on both workloads remain open.

In isolated D256 attention tests with 24 query heads and four KV heads,
cuDNN took 11.26 ms at 4,096 keys and 45.42 ms at 8,192. Those figures
exclude the F16 casts. With the grouped tiled schedule, reducing the
query tile from 96 to 64 at 4,096 keys improved the extrapolated time
from 18.03 to 16.74 ms.

### Reproducing the 8K comparison

Use the checkpoint environment above and expose cuDNN 9.20 to the
dynamic loader. The same request and reference logits feed both paths.
Set `ANTFLY_INFERENCE_CUDA_GROUPED_SDPA=0` to time the tiled fallback.

```sh
export ANTFLY_DECIDER_BENCH_RUNS=5
python3 scripts/glide/bench_decider.py "$ANTFLY_DECIDER_CHECKPOINT" \
  "$ANTFLY_DECIDER_REFERENCE" --long "$R/decider-8k.json" --lengths 8192 \
  --engine graph --runs "$ANTFLY_DECIDER_BENCH_RUNS"
ANTFLY_DECIDER_REFERENCE="$R/decider-8k.json" \
  zig build test-decider-cuda -Dcuda=true -Dmetal=false -Doptimize=ReleaseFast
```

### Operator controls

On the Flash shape, 8,192-key tiled attention went from about 76 ms
to 55 ms in a sweep extrapolated from 1,024 query rows. cuDNN took
30 ms before input and output casts. PyTorch's Flash SDPA kernel took
12.78 ms. An experimental Triton schedule took 28.52 ms with head-major
KV inputs and 31.33 ms with token-major inputs. We kept the existing
cuDNN graph infrastructure to avoid another kernel and a layout change.
A separate zero-workspace cuBLASLt sweep found no advantage to replacing
the default algorithm for the 2,048-row full-width 27B gate/up GEMMs.
Source accounting from `2cb34699d2` reports 1,266 net additional
production lines including 164 lines in Tile program owners.

## Long contexts on GB10

We timed the publisher's compiled PyTorch CUDA graphs and Antfly from
request text to host probabilities. The two states use repeated text and
three decisions each. The 6,144-token measurement packs the two states
into one request with independent attention ranges and recurrent state.
The longest single context here is 4,096 tokens. The packed run returns six decisions.

Run after capturing the reference fixture above. Use the same checkpoint
and environment for both commands.

```sh
export ANTFLY_DECIDER_BENCH_RUNS=9  # 5 for 27B
python3 scripts/glide/bench_decider.py "$ANTFLY_DECIDER_CHECKPOINT" \
  "$ANTFLY_DECIDER_REFERENCE" --long "$R/decider-long.json" --engine graph \
  --runs "$ANTFLY_DECIDER_BENCH_RUNS"
ANTFLY_DECIDER_REFERENCE="$R/decider-long.json" \
  zig build test-decider-cuda -Dcuda=true -Dmetal=false -Doptimize=ReleaseFast
```

For repeated graph timings pass `decider-long.json` as the second argument
and omit `--long`. This reuses the captured logits. Each engine warmed
each shape three times. PyTorch used exact graph buckets and layer
compilation. Timings exclude weight loading, compilation and graph capture.
We sampled the GPU process list once per second and excluded runs with
another compute process from the table. See the
[environment and timing boundaries](#what-each-timing-includes).

### Median request latency in milliseconds

Previous uses the earlier gated MLP and cached GEMM plans. The final
column measures the change from the publisher's PyTorch graph median.
Negative values indicate lower latency for Antfly.

| Model | Input tokens | Previous | Antfly | PyTorch graph | Change |
| --- | ---: | ---: | ---: | ---: | ---: |
| Flash | 2,048 | 319.74 | 281.04 | 297.16 | -5.4% |
| Flash | 4,096 | 759.62 | 602.27 | 602.42 | ≈0% |
| Flash | 2,048 + 4,096 | 1,104.53 | 873.23 | 903.82 | -3.4% |
| 27B | 2,048 | 1,794.73 | 1,606.15 | 1,677.66 | -4.3% |
| 27B | 4,096 | 4,979.78 | 3,293.35 | 3,341.31 | -1.4% |
| 27B | 2,048 + 4,096 | 7,339.91 | 4,880.41 | 4,756.75 | +2.6% |

Flash improved by 12–21% against the previous Zig build. At 4,096 tokens,
the nine Flash samples span 599.08–605.12 ms for Antfly and 601.98–607.67
ms for PyTorch. Treat the 0.15 ms median gap as a tie. The first clean
PyTorch run took 607.50 ms on that shape.

The 27B improvement over the previous build was 11–34%. The gap to
PyTorch is sensitive to run conditions. An earlier PyTorch run with
another GPU process observed during startup returned medians of
1,605.39, 3,230.08 and 4,547.09 ms. Those would erase the single-request
wins. Both graph runs were faster on the packed 27B pair. The comparison
uses one GB10, five samples per 27B input, and no optional
`causal_conv1d` extension. These results do not establish a general
advantage across workloads or devices.

The 27B measurements used `ANTFLY_GLIDE_CUDA_FFN_TILE_ROWS=2048` to
select the schedule before making it the default under the 1 GiB budget.
At 4,096 and 6,144 tokens, the 4,096-row control with the other fusions
enabled took 4,561.79 and 5,937.79 ms. A separate 4 GiB retention trial
overlapped another GPU process. We kept the ordinary cache budget and
halved FFN scratch instead. Flash used the automatic schedule.

Both models matched every winning option against the publisher's eager
BF16 reference for the two separate states and their packed batch.
Maximum absolute probability differences were 0.004480 for Flash and
0.004813 for 27B. The Flash first-marker hidden states from the initial
grouped schedule differed from the previous build starting at the first
full-attention layer. Relative L2 error over 422,400 recorded values was
0.00085. These repeated-text fixtures exercise scheduling and numerical
agreement. They do not measure calibration or long-document comprehension.

### Scheduling controls

An isolated attention sweep kept the original softmax and varied query
tile height and the number of KV heads sharing score storage. For 2,048
keys and 16 query heads over four KV heads, the previous 256-row schedule
took 4.37 ms. With 128 rows, four, two and one KV head at a time took
3.79, 3.30 and 2.74 ms. At one KV head, 64 and 32 rows lost parallelism
and took 3.15 and 4.72 ms. At 1,024 keys the 256-row tile retained an
advantage over 128 rows (0.75 vs 0.79 ms). The production schedule adds
a register softmax, head normalization, projection staging and smaller
MLP tiles as described in [the CUDA notes](CUDA.md#long-inputs-on-gb10).

A Flash trace at 2,048 tokens showed 448 grouped softmax launches,
14 fused rotary normalizations, seven interleaved gate products and 24
RMSNorm and SiLU products per forward pass. Sharing the QKV input removed
21 conversion launches, leaving five. Before sharing QKV, medians were
282.08, 608.95 and 877.29 ms. With shared QKV and 128 query rows they
were 279.89, 610.01 and 873.79 ms. The 4,096-token case needed further
work. Reducing the tile to 96 above 3,072 keys cut the 4,096-token
score and probability planes from 12 MiB to 9 MiB, with the same
probability errors. A separate pilot of 384-column MLP panels showed
no consistent advantage over 512, so the long path keeps 512 columns.

The [activation checks](CUDA.md#long-inputs-on-gb10) include numerical
references and native code comparisons. Source accounting against
`2cb34699d2` reports 1,172 net additional production lines including
155 in Tile program owners. This step added 382 net production lines.

## Gated MLP and GEMM plan reuse on GB10

The [column-blocked path](CUDA.md#column-blocked-gated-projections) trades
more launches for smaller intermediate buffers. It shares a single cuBLASLt
plan across matching GEMMs and fuses SiLU, the gate product and strided
F16 publication in the Tile epilogue. No weights are repacked. At 2,048
Flash tokens it reduces the FFN scratch allocation from 180 to 54 MiB.

### Complete requests

The control already contains the normalization and residual fusion below.
The workload, compiler, device and timing boundaries are the same as in
the cross-engine comparison. These measurements used cuBLASLt 13.4.1.

| Model | Tokens | Full width (ms) | Panel policy (ms) | Latency reduction |
| --- | ---: | ---: | ---: | ---: |
| Flash | 152 | 47.70 | 47.20 | 1.1% |
| Flash | 164 | 48.05 | 47.86 | 0.4% |
| Flash | 363 | 64.01 | 60.96 | 4.8% |
| Flash | 2,048 | 350.67 | 321.75 | 8.2% |
| Flash | 2,727 total | 457.22 | 450.19 | 1.5% |
| 27B | 152 | 289.17 | 287.67 | 0.5% |
| 27B | 164 | 306.26 | 304.11 | 0.7% |
| 27B | 363 | 378.36 | 359.26 | 5.0% |
| 27B | 2,048 | 1,756.47 | 1,744.22 | 0.7% |
| 27B | 2,727 total | 2,165.73 | 2,167.65 | -0.1% |

Only the 363- and 2,048-token Flash requests and the 363-token 27B
request use panels. The other rows are full-width controls. At 2,048
tokens Flash took 6.5% longer than the earlier PyTorch graph measurement
and 24.5% less time than llama.cpp. The external engines were not rerun.

Flash alternated full width and panels twice, pooling 26 samples per
variant. We excluded one additional run of each variant because GPU jobs
overlapped. For 27B we ran one pair of
seven samples each. Other jobs were present during 27B model loading.
They disappeared before the parity checks completed. One-second GPU
process checks saw no other compute processes during any included timing
loop. Small differences on this shared system are inconclusive.

Both builds retained all 12 winning labels per checkpoint. Individual
and batched maximum absolute probability errors against the publisher
were unchanged at six decimals (Flash 0.006619 and 0.006547, 27B
0.005760 and 0.006047). The 231 sampled F32 Flash first-marker rows
matched byte for byte.

### Operator controls

An offline CUDA event comparison used both the original contiguous F16
activation and the generated strided epilogue. Both schedules used F16
inputs and weights, F32 GEMM outputs, zero vendor workspace, 256-thread
activation blocks and resident data. The measurement includes both
projections and the activation, excluding normalization and the down GEMM.
We compiled with CUDA 13.0.88 for SM121, warmed up each path three times,
then timed nine alternating pairs per shape. The final F16 operands matched
bitwise on all 26 tested shapes with both cuBLASLt 13.1.1 and 13.4.1.

On 13.4.1 we pooled three sweeps after the first showed noisy timings at
513 rows. At that length and hidden width 2,560, the first sweep showed
a 24.7% slowdown, and the pooled result showed a 7.3% gain. The width
5,120 case remained 2.7% slower. On 13.1.1 we ran one sweep, with two
small regressions (0.8% at 363 by 2,560 and 1.6% at 513 by 5,120).

The table reports the three pooled 13.4.1 sweeps.

| Hidden | Intermediate | Rows | Columns per panel | Full (µs) | Panels (µs) | Latency reduction |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2,560 | 9,216 | 363 | 1,536 | 740.74 | 651.17 | 12.1% |
| 2,560 | 9,216 | 753 | 768 | 1,373.63 | 905.66 | 34.1% |
| 2,560 | 9,216 | 2,048 | 512 | 3,595.33 | 2,547.17 | 29.2% |
| 5,120 | 17,408 | 363 | 1,024 | 2,519.49 | 2,353.54 | 6.6% |
| 5,120 | 17,408 | 513 | 1,024 | 2,945.38 | 3,025.76 | −2.7% |
| 5,120 | 17,408 | 753 | 1,024 | 4,434.11 | 3,528.93 | 20.4% |

Early pilots tried a strided batch of two GEMMs with a broadcast input.
At 2,048 rows and width 2,560 the 512-column separate GEMMs took 2.54 ms
versus 3.04 ms batched, including activation. The schedule retains two
GEMMs with shared planning. Narrow panels also lost their benefit on
longer inputs, particularly at width 5,120. These pilots used an offline
activation and guided the schedule search only.

The first application trace found that the original 13.1.1 version check
kept the default 13.4.1 library on the full-width path. We qualified both
versions and added a launch-count regression test. For 2,048 Flash tokens,
31 layers each execute 18 panel epilogues. The last layer retains its
three-row path. Across ten traced forward passes the per-request launch
count grew from 1,282 to 2,863. Profiler runs are excluded from timing.

Source accounting against `2cb34699d2` reports 790 net added production
lines. This step added 177 lines net, including 26 in Tile program owners,
and removed seven net authored CUDA device lines.

## Shared projection fusion on GB10

The [shared Tile and graph change](CUDA.md#shared-normalization-and-residual-projections)
writes normalized rows directly to the F16 projection input and adds the
F32 residual in the down GEMM. Both builds use the same grouped DeltaNet
schedule. The comparison below isolates the combined change to normalization
and the residual. The cross-engine table in the next section predates it.

| Model | Tokens | Previous (ms) | Fused (ms) | Latency reduction |
| --- | ---: | ---: | ---: | ---: |
| Flash | 152 | 47.76 | 47.45 | 0.6% |
| Flash | 164 | 49.35 | 48.01 | 2.7% |
| Flash | 363 | 65.01 | 63.81 | 1.8% |
| Flash | 2,048 | 367.40 | 350.79 | 4.5% |
| Flash | 2,727 total | 478.75 | 458.93 | 4.1% |
| 27B | 152 | 284.98 | 283.11 | 0.7% |
| 27B | 164 | 303.03 | 299.18 | 1.3% |
| 27B | 363 | 375.75 | 367.29 | 2.3% |
| 27B | 2,048 | 1,779.88 | 1,722.27 | 3.2% |
| 27B | 2,727 total | 2,217.02 | 2,184.65 | 1.5% |

These are wall-clock medians for the same four states and mixed batch used
below. For Flash we ran previous, fused, fused, previous with 13 samples
per run, pooling 26 samples per build. For 27B we ran previous then fused
with seven samples each. Each run excluded three warmups per shape.
We excluded one entire fused 27B run when one-second process checks
detected another GPU job. No other
compute jobs appeared during the included runs. Clocks were unlocked.
Treat small differences as inconclusive, especially for the single 27B
pair.

At 2,048 tokens the new Flash median is 16.1% above the earlier PyTorch
graph result and 17.7% below the earlier llama.cpp result. For 27B it is
1.3% above PyTorch graphs and 11.7% below llama.cpp. These comparisons
give context for the remaining gap. Only the Antfly builds were rerun.

Both builds matched the 12 winning labels for each checkpoint in both
modes. Maximum absolute probability errors against the publisher's
reference were unchanged to six decimals for individual and batched
execution (Flash 0.006619 and 0.006547, 27B 0.005760 and 0.006047).
The 231 sampled F32 first-marker rows across Flash layers were byte-identical
between builds. On the separate GLiDE 27B check, both builds retained the
winning labels and the same reported probability errors of 0.000791 at
753 tokens and 0.000431 at 2,088 tokens.

### What changed on the GPU

Nsight Systems counted 1,368 launches per 2,048-token Flash request
before fusion and 1,282 after, over ten traced requests per build. On
24 linear attention layers and 31 FFNs the generated RMSNorm replaced
two launches with one. Down GEMMs absorbed 31 residual adds. The final
FFN operates on three marker rows and keeps its original path. Timings
in the table were collected separately from profiling.

A CUDA event control compared adding one to the F32 weights, F32 RMSNorm
and F16 conversion with the generated F16 entry. We used CUDA 13.0.88
with `-O3 -arch=sm_121`, 256 threads, epsilon 1e-6 and resident buffers.
After five warmups per path, we alternated order for 12 pairs of 20
iterations. Median time fell on all 28 shapes across widths 1,024,
2,048, 2,560 and 5,120. At 2,048 rows it fell from 303.75 to 122.87 µs
at width 2,560 and from 685.35 to 303.79 µs at width 5,120. This control
includes the scalar add even when a caller can reuse adjusted weights.

A separate Flash pilot on the previous build set
`ANTFLY_INFERENCE_CUDA_CUBLASLT_WORKSPACE_MB=32`. The three short
medians rose by 0.34–0.81 ms while the long request and batch fell by
2.69 and 12.47 ms. Maximum probability error for individual requests
changed from 0.006619 to 0.006676. We kept the existing workspace policy.

The source accounting script now reports 613 net added production lines
since `2cb34699d2`. This step added 102 net lines including 28 in Tile
owners and removed 12 net authored CUDA device lines.

## NVIDIA GB10 request latency

The entries below are wall-clock medians in milliseconds on one shared GB10
(SM121, driver 580.178.04). The first four rows per model each contain three
joint decisions. The last row batches all four states for 12 decisions. The
2,048-token state uses repeated text to exercise the longer path. Each cell
excludes three warmups, model loading, compilation, JSON parsing and HTTP.
Flash uses 13 timed runs per cell and 27B uses seven.
We ran the engines sequentially without locking the clocks.

| Model | Input tokens | Previous Antfly | Antfly | llama.cpp | PyTorch graph | PyTorch packed | PyTorch reference |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Flash | 152 | 53.49 | 47.20 | 58.40 | 48.64 | 70.96 | 59.98 |
| Flash | 164 | 54.32 | 48.43 | 60.00 | 49.32 | 74.03 | 61.03 |
| Flash | 363 | 68.48 | 65.62 | 80.85 | 63.92 | 118.49 | 83.99 |
| Flash | 2,048 | 403.53 | 365.68 | 426.25 | 302.07 | 728.03 | 476.38 |
| Flash | 2,727 total | 533.51 | 471.60 | 627.61 | 422.90 | 988.23 | 1,950.73 |
| 27B | 152 | — | 289.13 | 305.25 | 278.10 | 351.84 | 309.35 |
| 27B | 164 | — | 305.64 | 311.04 | 282.19 | 348.99 | 359.40 |
| 27B | 363 | — | 379.92 | 424.57 | 379.91 | 529.28 | 440.84 |
| 27B | 2,048 | — | 1,802.95 | 1,950.52 | 1,700.29 | 2,756.50 | 2,159.98 |
| 27B | 2,727 total | — | 2,252.81 | 3,025.06 | 2,366.65 | 3,867.17 | 8,506.30 |

Antfly had lower median latency than llama.cpp and both eager PyTorch
paths on every request. Against PyTorch graphs, Flash was within 3% through
363 tokens and took 21% longer at 2,048 tokens. The 27B medians ranged from
4.8% lower to 8.3% higher. Small differences should be treated as ties on
this shared machine. Two of the seven 27B batch samples exceeded 2.5 seconds.
All samples are included.

For the mixed batch, Flash processed 5,782 input tokens/s and 25.45
decisions/s. The 27B model processed 1,210 input tokens/s and 5.33
decisions/s. Each checkpoint matched all 2,727 input IDs, all 12 marker
positions and all 12 winning labels in both execution modes. Maximum
absolute probability differences from the publisher reference were
0.006619 individually and 0.006547 batched for Flash, and 0.005760
individually and 0.006047 batched for 27B.

A separate Nsight Systems 2025.3.2 CUDA trace of Flash at 2,048 tokens
showed 24 fused launches per pass. Across ten repeated passes, CUTLASS
and NVJET matrix multiplies accounted for 60.0% of summed kernel durations,
the fused recurrence 6.8%, SiLU and up-projection multiplication 6.5%,
elementwise kernels 5.9% and F32 to F16 conversion 4.3%. Another GPU job
was active during this trace. Use the breakdown to prioritize matrix
multiply profiling. The request medians above exclude profiler runs.

### What each timing includes

- Antfly uses Nix Zig 0.17 ReleaseFast with CUDA enabled and Metal disabled.
  Timing starts at `pipeline.execute` with parsed questions and ends with
  host probabilities. This includes rendering, tokenization and device work.
  Previous Antfly uses the same checkpoint adapter with the original 256-token
  crossover and two-stage recurrence. Flash latency fell 4–12%. Another GPU
  job overlapped the 27B control, so the report omits that comparison.
  The Flash packed projections now start at 128 tokens.
- The publisher's BF16 PyTorch `Decider.decide` includes encoding and host
  answers, synchronized on both sides. Graph uses layer compilation, CUDA
  graphs and exact token buckets for all five cases. Packed disables compilation
  and CUDA graphs. Reference uses `fast=False`. The environment had PyTorch
  2.13.0+cu130, Transformers 5.22.1, Triton 3.7.1 and flash-linear-attention
  0.5.2. The optional `causal_conv1d` extension was absent. For 27B the loader
  staged mapped CPU weights in RAM before upload, outside the timing loop.
- llama.cpp uses its BF16 PplxDeciderModel GGUF converter, all layers offloaded,
  non-causal flash attention and marker-only logit requests. The C API gets
  the publisher's exact pretokenized joint inputs to bypass the single-question
  template. Timing includes memory reset, `llama_process`, extracting valid
  options from its vocabulary projection and applying the temperature and
  softmax. Skipping encoding and batch creation favors llama.cpp. Antfly and
  PyTorch can project directly to the 255 decision codes.

The regression reference stores publisher BF16 logits as floats. The three
shorter states were captured with the PyTorch recurrence and the fourth with
FLA installed. These results cover warm inference at the measured lengths.
They do not establish cold-start performance, long-context behavior, accuracy
on a corpus or results for other GPU architectures or weight formats.

## NVIDIA GB10 grouped DeltaNet

The joint checkpoint loader selects the fused schedule on SM121 for fresh
state at 128 or more tokens. One 512-thread block owns each value head. It
keeps history in registers, stages a 16-token tile in shared memory and solves
the triangular system in F32. Tensor cores use F16 operands and F32
accumulation. This removes the intermediate global-memory write and reload
between preparation and scan. Other GPUs retain the two-stage 32-token
schedule at 256 tokens and above. Short inputs, continuation state and strict
F32 use the exact recurrence.

The fused schedule had the lowest median in all 14 operator comparisons.
Numbers below are milliseconds for the recurrence with zero initial state
and both token output and final state. All operands are GPU resident.
The two-stage column is a separate control run. The other three columns
are interleaved. Each uses five warmups and 12 groups of ten calls, cycling
through all six orders twice. Each sample measures wall time per call with
device synchronization at group boundaries, including launch overhead.
Projection, normalization, layout conversion and host copies are excluded.

| Value heads | Tokens | Two-stage | Fused | ggml CUDA | PyTorch FLA |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | 128 | 0.0821 | 0.0390 | 0.0661 | 0.1602 |
| 32 | 152 | 0.1142 | 0.0465 | 0.0803 | 0.1592 |
| 32 | 256 | 0.1985 | 0.0817 | 0.1270 | 0.1630 |
| 32 | 363 | 0.3169 | 0.1337 | 0.1920 | 0.1817 |
| 32 | 512 | 0.4634 | 0.2324 | 0.2907 | 0.2711 |
| 32 | 1,024 | 1.1045 | 0.4887 | 0.6153 | 0.6022 |
| 32 | 2,048 | 2.1749 | 1.0109 | 1.1435 | 1.3243 |
| 48 | 128 | 0.1282 | 0.0448 | 0.0736 | 0.1619 |
| 48 | 152 | 0.1595 | 0.0559 | 0.0928 | 0.1664 |
| 48 | 256 | 0.2786 | 0.1050 | 0.1568 | 0.1979 |
| 48 | 363 | 0.4271 | 0.1964 | 0.2421 | 0.2841 |
| 48 | 512 | 1.0417 | 0.2951 | 0.3365 | 0.4130 |
| 48 | 1,024 | 1.8545 | 0.5597 | 0.6375 | 0.9067 |
| 48 | 2,048 | 2.6235 | 1.1447 | 1.2502 | 1.9258 |

The comparison uses the same normalized Q and K, rounding Q, K, V and beta
through F16. Antfly and ggml receive F32 storage. FLA takes F16 inputs and
returns F16 token output. All return F32 state. The harness accounts for
ggml's internal query scaling, head ordering and transposed state, and passes
log decay where required. It checks both outputs before timing. Across 38
additional shapes against the independent F32 recurrence, maximum absolute
errors were 0.0000687 for token output and 0.000623 for final state.

### Controls and build evidence

Early two-stage experiments precomputed suffix decays, staged K and W in
shared memory, or held scan history in registers. None consistently improved
the complete operator. In paired pilots at 32 heads and 1,024 tokens, suffix
precomputation took 1.033 ms versus 1.005 ms and staging took 1.002 ms versus
1.043 ms but regressed at 256 tokens. Register-only scan took 2.723 ms versus
2.417 ms at 48 heads and 2,048 tokens. These pilots used CUDA events on a
shared device and are separate from the wall-clock comparison above.

To regenerate the compute-80 PTX with NVRTC 12.8.93, point `CUDA12` at the
CUDA 12.8 toolkit and run from the inference package.

```sh
python3 tools/cuda/generate_glide_ptx.py --kernel glide_delta \
    --nvrtc "$CUDA12/lib64/libnvrtc.so.12" --include "$CUDA12/include"
```

The shipped image grew from 459,492 bytes at `2cb34699d2` to 690,292 for
the two-head fallback and 835,949 with both fused entries. The source
accounting script reports 511 added production lines across the adapter
and kernels, including 183 authored CUDA device lines.

For offline inspection, ptxas 13.0.88 assembled SM121 cubins of 272,432 and
462,352 bytes for the base and final PTX. Each new fused entry used 96
registers per thread, 45,824 shared bytes per block and zero stack or spill
bytes. The two-head fallback used 96 registers and 24,960 shared bytes for
preparation, then 72 and 43,008 for scan. Strict
`scripts/check_cuda_native_programs.py` comparison preserved instructions
and resource counts for all four base entries and both fallback additions.
The CUDA driver loaded the actual PTX for the benchmarks.

## Reproduce the comparison

Use the same GPU for each run and run the engines sequentially. From
`zig/pkg/inference`, with the three-state fixture above, run the publisher's
Python package from the corresponding model snapshot. Install the publisher's
dependencies including flash-linear-attention for the packed and graph paths.
Use seven runs for 27B and thirteen for Flash.

```sh
export PYTHONPATH="$ANTFLY_DECIDER_CHECKPOINT/source/src:$PYTHONPATH"
export ANTFLY_DECIDER_BENCH_RUNS=13
python3 scripts/glide/bench_decider.py "$ANTFLY_DECIDER_CHECKPOINT" \
    "$ANTFLY_DECIDER_REFERENCE" --extend "$R/bench.json" \
    --runs "$ANTFLY_DECIDER_BENCH_RUNS" --engine graph packed reference
export ANTFLY_DECIDER_REFERENCE="$R/bench.json"
zig build test-decider-cuda -Dcuda=true -Dmetal=false -Doptimize=ReleaseFast
```

For the llama.cpp baselines, reuse the ignored directory `$R` from the
[numerical checks](#numerical-checks). Build [this revision](https://github.com/ggml-org/llama.cpp/blob/e922afc6eaafefa3aafe1ef5a806643171b46841/conversion/pplx_decider.py)
and install its conversion dependencies. The GGUF copy requires about another
checkpoint's worth of disk space. The C++ programs are offline test tools.

```sh
git clone https://github.com/ggml-org/llama.cpp "$R/llama.cpp"
git -C "$R/llama.cpp" checkout e922afc6eaafefa3aafe1ef5a806643171b46841
cmake -S "$R/llama.cpp" -B "$R/llama-build" -DCMAKE_BUILD_TYPE=Release \
    -DGGML_CUDA=ON -DCMAKE_CUDA_ARCHITECTURES=121 -DGGML_NATIVE=ON \
    -DGGML_CUDA_FA_ALL_QUANTS=OFF -DLLAMA_BUILD_COMMON=OFF \
    -DLLAMA_BUILD_TOOLS=OFF -DLLAMA_BUILD_EXAMPLES=OFF -DLLAMA_BUILD_TESTS=OFF
cmake --build "$R/llama-build" --target llama -j12
L="$R/llama-build/bin"
g++ -O3 -std=c++17 -I"$R/llama.cpp/include" -I"$R/llama.cpp/ggml/include" \
    -I"$R/llama.cpp/vendor" scripts/glide/bench_decider_llama.cpp \
    -L"$L" -Wl,-rpath,"$L" -lllama -o "$R/bench-llama"
python3 "$R/llama.cpp/convert_hf_to_gguf.py" "$ANTFLY_DECIDER_CHECKPOINT" \
    --outtype bf16 --outfile "$R/model.gguf"
"$R/bench-llama" "$R/model.gguf" "$ANTFLY_DECIDER_CHECKPOINT/decision_config.json" \
    "$ANTFLY_DECIDER_REFERENCE" "$ANTFLY_DECIDER_BENCH_RUNS"
```

For the operator tests, use the same build and Python environment. Omit
`--fused` to measure the two-stage path. The standalone F32 oracle includes a
zero gate and tails around chunk boundaries.

```sh
g++ -O3 -std=c++17 -shared -fPIC -I"$R/llama.cpp/ggml/include" \
    scripts/glide/bench_delta_ggml.cpp -L"$L" -Wl,-rpath,"$L" \
    -lggml-cuda -lggml-base -o "$R/ggml-gdn.so"
for ratio in 2 3; do
    python3 scripts/glide/check_cuda_delta.py --heads "$((16 * ratio))" \
        --value-heads-per-key "$ratio" --fused \
        --tokens 1,15,16,17,31,32,33,127,128,129,152,164,255,256,257,363,513,1024,2048
    python3 scripts/glide/check_cuda_delta.py --heads "$((16 * ratio))" \
        --value-heads-per-key "$ratio" --fused --tokens 128,152,256,363,512,1024,2048 \
        --compare-decider "$R/ggml-gdn.so"
done
```
