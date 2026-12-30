# Perplexity Decider v1.2 on CUDA

Use a local, unmodified BF16 safetensors checkpoint with Antfly's typed decision
API and the CUDA backend. Keep the tokenizer, config, shard index, all model
shards, `readout.safetensors`, `decision_config.json` and `joint_config.json`
together. The CUDA adapter supports text and image decisions. Training and optional NF4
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
each half. The effective limit is the smaller of the executor limit and 40,000
tokens. A single oversized question fails before any forward pass. Token usage
counts the actual sequences, including any repeated state and template tokens.
The padded batch budget controls grouping of complete sequences.

## Images and vision LoRA

The direct decision API accepts up to eight inline still images per
item on CUDA when the checkpoint includes the vision tower. The images
precede the text state. An oversized joint prompt is split by question.
Each part retains the complete state and the same ordered images.

For training, add `"image_paths": ["scan.png"]` to a JSONL record.
Relative paths resolve beside the JSONL file. Use disjoint training
and evaluation splits. To train the vision tower, set `"method": "lora"`
and `"target": "vision"` in the job below. Select the last block or
all blocks with `vision_layers` (`last` or `all`). Set `vision_precision`
to `bf16` for BF16 projections and keep `vision_eval` at `training`.
Choose the BF16 schedule in the same job using `vision_schedule`.

* `auto` (default) uses compact BF16 tapes on SM 12.1 (GB10) and
  chunk-parallel recurrence for eligible sequences. Other devices
  retain the wider tapes.
* `wide` keeps FP32 tapes with BF16 projection math.
* `replay` keeps compact BF16 tapes on SM 12.1 and uses tokenwise
  recurrent replay. This can change the training trajectory.

Check `vision_schedule`, `bf16_decoder` and `bf16_vision` in `report.json`. The
`delta_tensor_backwards` counter records how many backward calls used
the generated chunk-parallel schedule. The BF16 path is experimental.
The optional `vision_cache_mib` budget holds frozen activations per GPU.
The [GB10 qualification](../../../../../docs/design/inference/decider-bf16-qualification.md)
covers recurrent gradients, held-out decisions and cache tradeoffs.

To serve an image-conditioned checkpoint with the BF16 vision and decoder
forward, set `ANTFLY_DECIDER_CUDA_MULTIMODAL_BF16=1` before starting the
server. This option requires dense weights and conflicts with forced FP32
and NF4. The server projects the decision markers on the GPU. Training
uses the job settings independently of the server environment.

## Training and distillation

Use the existing Zig CUDA trainer. Each JSONL line holds one state and its
questions. For example, a training line can combine gold and teacher labels.

```json
{"text":"I was charged twice.","questions":[{"instruction":"Who owns this?","options":[{"key":"billing","description":"payments"},{"key":"support","description":"technical issues"}],"target":0},{"kind":"noul","instruction":"Is this urgent?","options":[{"key":"true","description":"Yes"},{"key":"false","description":"No"}],"teacher_probs":[0.15,0.85]}]}
```

- Use `choice` (default), `score` or `noul` and 2 to 255 ordered options.
  For `noul`, list `true` then `false`. Both zero-based `target` and
  `teacher_probs` follow the supplied order. The trainer handles the checkpoint's
  reversed predicate codes. Supply one finite probability per option summing to one.
- A single label source has full weight. When both are present, `teacher_weight`
  (default 0.5, range 0 to 1) mixes teacher probabilities with the one-hot
  target. Loss is cross-entropy over valid options at checkpoint temperature.
  Evaluation prefers gold labels. Without gold, accuracy measures agreement
  with the teacher's top option.
- Each state must fit a single joint prompt. Keep training and evaluation
  prompts disjoint. Each split is limited to 64 MiB. Readout and decision adapter training
  extract frozen features once per state. Vision LoRA reruns the trainable
  vision blocks and backpropagates through the decoder.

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

Adapter training freezes the decision head. To train both, merge the adapters
first and use the merged directory as the base for a separate readout job.

### Flash training checks on GB10

For a short qualification run, set `"capture_trajectory": true` in the job.
This saves frozen features, gradients and weights at each step. Keep these
local since the files contain training data and grow with the update count.
Use PyTorch and safetensors to replay the updates from the captured features.

```sh
# Run the check that matches the completed job
python3 scripts/decider/check_readout_training.py "$R/readout-job.json"
python3 scripts/decider/check_adapter_training.py "$R/job.json" --device cuda
# Check adapter gradients on CPU at each native step and isolate AdamW arithmetic
python3 scripts/decider/check_adapter_training.py "$R/job.json" --local-replay
```

A smoke run used five training decisions across two joint states, three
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
to assess quality. The 27B training path remains unqualified.

## Experimental NF4 inference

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

The backbone uses the shared decoder CUDA path with BF16 embeddings,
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
python3 scripts/decider/capture_decider.py "$ANTFLY_DECIDER_CHECKPOINT" "$ANTFLY_DECIDER_REFERENCE"
zig build test-decider-cuda -Dcuda=true -Dmetal=false -Doptimize=ReleaseFast
zig build test-decider test-decider-cuda check-kernel-ownership -Dcuda=true -Dmetal=false -Doptimize=ReleaseFast
python3 scripts/decider/check_cuda_delta.py --heads 32 --value-heads-per-key 2 --tokens 1,31,32,33,255,256,257,513
python3 scripts/decider/check_cuda_delta.py --heads 32 --value-heads-per-key 2 --tokens 256,512,1024 --bench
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
two independent segments.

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
python3 scripts/decider/bench_decider.py "$ANTFLY_DECIDER_CHECKPOINT" \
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
python3 scripts/decider/bench_decider.py "$ANTFLY_DECIDER_CHECKPOINT" \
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

The 27B measurements used `ANTFLY_DECIDER_CUDA_FFN_TILE_ROWS=2048` to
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
MLP tiles.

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

The activation checks include numerical
references and native code comparisons. Source accounting against
`2cb34699d2` reports 1,172 net additional production lines including
155 in Tile program owners. This step added 382 net production lines.

## Gated MLP and GEMM plan reuse on GB10

The column-blocked path trades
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

The shared Tile and graph change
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
between builds.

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

The kernels are the `lib/tile` families `segment_attention`,
`grouped_delta_chunk` and `silu_product_f16` (standalone images of the same
names, NVCC 13.0.88, compute_80). Regenerate them with
`python3 -B zig/pkg/inference/scripts/regen_cuda_standalone.py --write
--family segment_attention --family grouped_delta_chunk --family silu_product_f16`
after `zig build tile-kernel-codegen -- --write`. The image sizes below were
measured on the earlier NVRTC images.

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
python3 scripts/decider/bench_decider.py "$ANTFLY_DECIDER_CHECKPOINT" \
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
    -I"$R/llama.cpp/vendor" scripts/decider/bench_decider_llama.cpp \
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
    scripts/decider/bench_delta_ggml.cpp -L"$L" -Wl,-rpath,"$L" \
    -lggml-cuda -lggml-base -o "$R/ggml-gdn.so"
for ratio in 2 3; do
    python3 scripts/decider/check_cuda_delta.py --heads "$((16 * ratio))" \
        --value-heads-per-key "$ratio" --fused \
        --tokens 1,15,16,17,31,32,33,127,128,129,152,164,255,256,257,363,513,1024,2048
    python3 scripts/decider/check_cuda_delta.py --heads "$((16 * ratio))" \
        --value-heads-per-key "$ratio" --fused --tokens 128,152,256,363,512,1024,2048 \
        --compare-decider "$R/ggml-gdn.so"
done
```
