# Weight-only Q8_0 and Q4_K training

Choose a path based on the weights you will deploy. QAT here simulates
quantization after the adapter update is added to the frozen weight. The
straight-through estimator uses the identity derivative for rounding.
Q8_0 uses blocks of 32 consecutive columns, an FP16 scale and 32 signed codes.
Q4_K uses GGUF's weighted affine fit with 256 columns in 144 bytes. It is a
single tensor type. It does not apply a mixed Q4_K_M file policy. Every row of
a targeted projection must contain whole blocks. No padding or fallback is
applied to an incompatible projection.

| Entry point | Selected weights | Deployment artifact |
|---|---|---|
| [Gemma 4 recipe](gemma4-qat.md) | Exact dense text projections | Standalone merged GGUF and floating-point checkpoint |
| [EmbeddingGemma2 CUDA](resident-qat.md) | 168 encoder matrices and embedding projection | Packed replacements and native BF16 export |
| [Inkling 2 Mini CUDA](resident-qat.md) | 96 attention projections and vocabulary head | Packed replacements and native BF16 merge |
| `train-gliner2-autodiff` | Native encoder LoRA targets | FP32 adapters and packed replacement projections |
| Zig `RealAutodiffTrainer` | All injected, shared-by-weight LoRA matrices | `exportQatProjections` writes packed replacements |
| `train-gliner25` CUDA | FP32 LoRA targets, zero adapter dropout | PEFT bundle and packed replacements |
| `train-gemma4-head` and `qwen4-train-cuda` | Vocabulary output only | FP32 adapter and Q8_0 or Q4_K replacement |
| Inkling 2 Mini CUDA with [live expert QAT](resident-qat.md#live-packed-expert-training) | Attention, vocabulary and one routed gate/up or down projection | Adapter, resumable state and 98 replacement matrices |
| `finetune.moe_qat.Capture` | Named expert projections from frozen routes | Shared graph adapter and packed replacements |

All entries support `q8_0` and `q4_k` for compatible row widths. The resident
BF16 trainers use the same format for every selected matrix. Inkling
requires all-target fast arithmetic. Metal QAT remains unqualified.

The projection-only `qat/projections.gguf` stores complete replacement
matrices in checkpoint orientation, indexed by original parameter names.
It needs the original unmodified weights for every other tensor. Never apply
the adapter again to a replacement.

## MoE training

For the [Gemma 4 CUDA head job](distributed-cuda.md), add
`"qat": {"format":"q8_0","start_step":1}`. This materializes a BF16 output
weight from the loaded projection once and caches the last hidden features.
It incurs a one-time FP32 host decode and retains a BF16 base and shadow on
each device. The vocabulary projection is recomputed on every step. Tied
input embeddings stay unchanged. Deploy the replacement as a separate
`lm_head.weight`. Applying it to the input embedding changes the model.

For Qwen4 append `--qat-q8-0-start 1`, `--qat-q4-k-start 1`, `--ptq-q8-0`
or `--ptq-q4-k` to the existing
`train` command. The trainer widens the decoded BF16 operand for its FP32
projection. Feature caches remain reusable. The optimizer checkpoint binds
the schedule, so resume with the same mode and start step. Both trainers
freeze the experts and router. Both score the deployment projection after
the last update. The native Qwen4 `merge` command checks the head digest and
recomputes the quantized BF16 expansion from the original weights and saved
factors. Preserve `result.json` with the adapter. To exercise the distributed
resume check, append `--qat-q8-0-start 1` to `scripts/test_qwen4_resume.sh`.

For **live expert training** on Inkling 2 Mini, pass `--targets all`
with `--arithmetic fast --qat-q4-k-start 0 --qat-expert 8:92:gate_up`.
The [single-device recipe](resident-qat.md#live-packed-expert-training)
covers routing, supported shapes and the expert export contract.

To **train expert factors** on captured traffic, use
[`finetune.moe_qat.Capture`](../src/finetune/moe_qat.zig) with the native
trainer below. Keep a fixed list of separately named `[out,in]` expert weights
and select their exact names as LoRA targets. For each expert provide
`[tokens,in]` activations and one final routing coefficient per token.
Zero denotes an inactive route. Pass the target mixture as `[tokens,out]`,
excluding any shared residual. Call `trainer.step(try capture.input())`.
The graph minimizes mean squared error **after** summing the weighted
outputs. This is a replay API for fitting projections. It does not extract
routes from packed weights, update routing decisions, or backpropagate
through a packed MoE decoder. See the two-expert test in that module.

## GLiNER2.5 CUDA

Use a version-1 job with the original FP32 boundary checkpoint. For example,
merge these fields into an existing CUDA LoRA job and retain its data,
resource limits, and optimizer settings.

```json
{
  "execution": "resident_cuda",
  "run": {"mode":"lora", "epochs":2, "batch_size":1, "accumulation":2},
  "peft": {"kind":"lora", "rank":4, "alpha":8, "dropout":0,
           "targets":["encoder.encoder.layer.0.attention.self.query_proj"]},
  "qat": {"format":"q4_k", "start_step":0}
}
```

The reference encoder reads current factors on the host and uploads the
simulated FP32 residual for each active projection. The CUDA graph retains
the live LoRA branch for both factor gradients. The `qat_bindings` counter
in each progress record counts these replacements. DoRA and adapter
dropout are rejected. Use `"mode":"ptq"` within `qat` for an export-only
control. Resume from `latest.safetensors` with the same schedule and a fresh
output directory. The staged PEFT export contains `model/qat/projections.gguf`
and the digest in `model/antfly_gliner25_training.json`. A PEFT-only reader
still uses floating-point factors.

Run `TRAIN_GLINER25=/path/to/train-gliner25 bash scripts/test_gliner25_qat.sh /models/gliner25-base .zig-cache/gliner25-qat`
from the package with a new work directory. The test needs Bash, jq and
sha256sum. It checks both formats and exact Q4_K resume after the first
of two accumulated microbatches.

## Shared native trainer

Pass `.qat = .{ .schedule = .{ .format = .q8_0, .start_step = 1 } }` to
`RealAutodiffTrainer.init`. Use the native interpreter, ordinary shared LoRA
weights, zero dropout and no additional trainable parameters. All injected
projections must have input widths divisible by 32 for Q8_0 or 256 for Q4_K. The default budget
for simultaneous base bindings is 128 MiB. Set `max_binding_bytes` explicitly
for a different budget. Scratch adds one matrix and the rank factors.
`exportQatProjections(io, output_directory)` requires an optimizer boundary,
an existing output directory and a fresh `qat` subdirectory name.

The trainer binds the simulated frozen operand separately from architecture
inputs so position IDs, masks and rotary tables stay intact. Gradient
accumulation shares one mode for an entire optimizer update. Checkpoint
restore verifies target names, dimensions, scale, rank, schedule and
accumulation, in addition to the caller's model and dataset fingerprint.

For GLiNER2, append `--backend native --lora-only-trainables --lora-dropout 0 --lora-targets encoder --qat-q8-0-start 0`
to the existing `train-gliner2-autodiff` invocation. For Q4_K replace the last flag with `--qat-q4-k-start 0`. Pass the original
`--out-dir` when resuming. It holds the live metrics and checkpoints.

For QAT, read the finished bundle through **`OUT/qat-export`**. The trainer
publishes a new immutable generation and atomically switches this relative
symlink after the export succeeds. Resolve the link once before reading
multiple files. The generation includes the adapter, `qat/projections.gguf`,
training manifest, a metrics snapshot and any referenced best and resume
checkpoints. Earlier generations remain available for readers and can be
removed when no longer in use. This requires a filesystem that supports
directory symlinks. Ordinary runs retain their original directory layout.
The manifest binds the packed file separately in `qat.projection_sha256`.
Run validation checks this digest while keeping the PEFT bundle fingerprint
compatible with ordinary adapters. Regenerate older QAT exports that lack
the projection digest before validating them.
Standalone serving still requires model-specific packaging with the base.

Evaluations through the last warm-up step count towards the evaluation
total. They cannot win checkpoint selection or consume patience. Selection
starts after the first simulated update. Resume replays this rule from the
recorded optimizer steps. The manifest's `qat.selected_step` and
`qat.active_updates` describe the actual exported weights, even if training
continued after the best checkpoint. A run ending before any active update
cannot publish a QAT export.

## Reproduce the checks

```sh
zig build test-qat -Dcuda=false -Dmetal=false -Doptimize=Debug --summary all
```

Set `QAT_FORMAT=q4_k` when running `scripts/test_gliner2_qat.sh` to exercise
the alternate encoder.

## Single-device checks on GB10

The original GLiNER2.5 base checkpoint completed four microbatches and two
optimizer steps on the checked-in small training records for each format.
One query projection produced 626,816 bytes of Q8_0 GGUF or 331,904 bytes
of Q4_K GGUF including the header. Resuming Q4_K after one microbatch
reproduced the adapter, packed projection and checkpoint byte for byte.

Qwen4-35B-A3B-NVFP4 reused validated frozen features for eight supervised
tokens. A three-step run with batch two, rank four and one warm-up update
moved training NLL from 3.35514 to 3.33976. Resuming at step two reproduced
the adapter, optimizer state and Q8_0 overlay byte for byte. Changing the
start step from one to zero rejected the checkpoint. The native Qwen4
merger reproduced all 508,559,360 BF16 weights from an independent decode
of the Q8_0 overlay. To check a new merge, run the offline command below
with NumPy and the shard that contains `lm_head.weight`.

```sh
python3 scripts/verify_bf16_qat.py "$RUN/qat/projections.gguf" "$MERGED/model-00010-of-00011.safetensors" --count 1
```

Gemma 4 26B-A4B on the Q4_0 GGUF base completed a three-update Q8_0
head run with the two token examples in the distributed CUDA guide.
Two updates used simulated weights. Both final example NLLs were finite
(1.07726 and 0.67601). These checks exercise execution and export.
They do not measure accuracy or throughput.

The Q4_K runs used the same Qwen4 features and Gemma 4 A4B examples.
Qwen4 training NLL changed from 3.46792 to 3.45801. The split run reproduced
the adapter, optimizer state and overlay byte for byte. An independent
NumPy decode matched the native merge across all 508,559,360 BF16 weights.
Gemma 4 A4B completed three updates with final example NLLs of 1.17048
and 0.69897. EmbeddingGemma2 completed the six-row retrieval job with
Q4_K active on the second update. Resuming from the first checkpoint
reproduced the final state, metadata and 169-matrix GGUF byte for byte.

## Earlier Q8_0 results

The tests cover Gemma 4 checkpoint continuation
and ordinary and simulated LoRA training on tiny BERT, DeBERTa, GLiNER2,
Qwen2, LayoutLMv3 and ModernBERT fused-chunker fixtures. Each added
fixture runs five updates, starts QAT after one update and checks a
projection GGUF. The GLiNER2 native CLI now derives its binding cap
from the loaded matrices matching the selected LoRA patterns and includes
these bindings plus scratch in memory preflight. The generic 128 MiB cap
was insufficient for the base encoder's 72 matrices. The base encoder job
reserved 324 MiB for bindings and about 9 MiB for scratch.

To exercise the full encoder on a small token-labeling fixture, run
`TRAIN_GLINER2=/path/to/train-gliner2-autodiff scripts/test_gliner2_qat.sh MODEL NEW_DIR`.
The script rolls a completed job back to the last warm-up checkpoint. It
checks the best-epoch metadata, the atomic switch to a new generation and
byte equality of both adapters and packed projections. This fixture does
not evaluate a full-size GLiNER2 dataset or end-to-end serving bundle.
