# CUDA Q8_0 and Q4_K training for EmbeddingGemma2 and Inkling 2 Mini

Both trainers simulate weight-only Q8_0 or Q4_K on the **merged** projections. They
retain FP32 LoRA masters and optimizer moments. The CUDA kernel adds the scaled
rank contributions to the frozen BF16 weight in FP32. Q8_0 encodes 32
columns per block. Q4_K fits eight weighted affine groups per 256 columns,
stores 6-bit group scales and offsets and assigns nibbles using the rounded
FP16 block scales. The decoder uses those same stored scales.
The result is rounded to BF16. The forward pass and the input gradient use
that single weight. The straight-through estimator retains the low-rank
factor gradients. Adding a second LoRA residual to the output or input
gradient would double-count the adapter.

A refresh runs once per active optimizer update, across all microbatches,
decoder visits and activation replay. Evaluation can refresh separately.
It keeps the operands on the GPU and checks a four-byte status on the host.
Budget for one additional BF16 copy of the selected matrices and about
2.2 MB of temporary device storage during export. No activations, optimizer
slots or frozen experts are quantized by this option.

The native trainer writes a projection-only `qat/projections.gguf` at the
end of the run. It replaces the named matrices, including any padded
vocabulary tail. The native merge commands below independently reconstruct
the quantized weights from the original base and adapter. They write
ordinary BF16 serving checkpoints. Keep the training report, original
base and adapter together. Applying an ordinary PEFT adapter to the base
alone omits the quantization round trip. Do not stack the adapter on the merged model.

For EmbeddingGemma2 and Gemma 4 head jobs, set `qat.format` to `q4_k` or
`q8_0`. For Inkling and Qwen4 use `--qat-q4-k-start N` or
`--qat-q8-0-start N`. The corresponding export-only controls are
`--ptq-q4-k` and `--ptq-q8-0`. The format is part of the resume identity.

## EmbeddingGemma2 retrieval

Start in `zig/pkg/inference`. Set `EG` to the absolute path of the complete
pinned model directory, including `chat_template.jinja`. Set `RUN` to a
fresh absolute working directory and create it. For an existing training
job, add the `qat` object shown below. The following six-row fixture also
reproduces the local test.

```sh
zig build prepare-embeddinggemma2-lora-inputs -Dcuda=true -Dmetal=false -- \
  "$EG" testdata/finetune/qat-retrieval.jsonl "$RUN/prepared" \
  --query-max-tokens 32 --document-max-tokens 32 --max-negatives 0

jq -n --arg base "$EG" --arg run "$RUN" '{
  model_dir:$base, prepared_dir:($run+"/prepared"), output_dir:($run+"/eg-qat"),
  logical_batch_size:3, microbatch_size:1, query_max_tokens:32,
  document_max_tokens:32, max_negatives:0, checkpoint_every_steps:1,
  lora:{rank:8,alpha:16}, qat:{format:"q8_0",start_step:1}
}' > "$RUN/eg.json"

zig build train-embeddinggemma2 -Dcuda=true -Dmetal=false -- "$RUN/eg.json"
zig build export-embeddinggemma2-lora -Doptimize=ReleaseFast -Dmetal=false -- \
  "$RUN/eg.json" "$RUN/eg-qat/checkpoint-00000002" "$RUN/eg-merged"
```

The 169 targets cover seven projections per encoder block and the final
embedding projection. The job fingerprint binds the schedule. To resume,
change only `output_dir` to a new path and append
`--resume-from "$RUN/eg-qat/checkpoint-00000001"` to the training command.
For a matched post-training quantization (PTQ) control use a fresh output
and replace `qat` with `{"format":"q8_0","mode":"ptq"}`. Ordinary training
omits the entire object.

## Inkling 2 Mini instruction tuning

Set `INK` to the original packed model directory. Use all-target training
with fast arithmetic. This covers Q/K/V/O in all 24 stored layers and the
vocabulary head. Each of the 48 decoder visits uses its stored layer's
operand. Routed experts retain their packed checkpoint formats. Head-only
cached training and reference arithmetic reject the QAT flags.

```sh
zig build inkling2-train-cuda -Doptimize=ReleaseFast -Dcuda=true -Dmetal=false
trainer=zig-out/bin/antfly-inference-inkling2-train-cuda
cat testdata/finetune/inkling2/train-21.jsonl \
    testdata/finetune/inkling2/train-128.jsonl > "$RUN/ink.jsonl"
"$trainer" "$INK" "$RUN/ink.jsonl" "$RUN/ink-qat" \
  --targets all --arithmetic fast --rank 4 --max-tokens 256 \
  --steps 3 --save-state --learning-rate 0.0003 --qat-q8-0-start 1 \
  --eval-dataset testdata/finetune/inkling2/eval.jsonl
"$trainer" merge-adapter "$INK" "$RUN/ink-qat" "$RUN/ink-merged"
```

For an automated run including the PTQ control, exact continuation, merge
and reload comparison, run the following after building the trainer.
Use a fresh path and allow about 25 GB of output space.

```sh
scripts/qualify_inkling_qat.sh "$INK" "$RUN/ink-check"
```

For PTQ replace `--qat-q8-0-start 1` with `--ptq-q8-0`. For a split run
train to step two, then pass `--steps 3 --resume-state PATH/training_state.safetensors`
with a new output directory. Keep the same data, optimizer, topology and
QAT schedule. Step counts are total targets. A start of one gives one
ordinary update. Inkling scores the quantized deployment objective even
during warm-up. Early stopping can end a job before activation, so check
`qat_updates` in `result.json`.

For Inkling QAT and PTQ the final output directory appears in a single
rename after reload verification and all requested writes succeed. This
includes the best-step subdirectories. Use a fresh destination and allow
space for the entire run. A failed run does not publish its best steps.

## Live packed expert training

Add one `--qat-expert LAYER:ID:PROJECTION` to an all-target fast chat job.
Choose a zero-based stored layer and expert and either `gate_up` (fused,
with the gate rows first) or `down`. Start QAT at update zero.
Mini supports Q8_0 for both matrices. Its 2,304-column gate/up also supports
Q4_K. Its 1,152-column down matrix cannot form whole Q4_K blocks.

```sh
zig-out/bin/antfly-inference-inkling2-train-cuda "$INK" \
  testdata/finetune/inkling2/train-128.jsonl "$RUN/live" \
  --targets all --arithmetic fast --rank 4 --max-tokens 256 \
  --steps 3 --save-state --qat-q4-k-start 0 --qat-expert 8:92:gate_up
scripts/qualify_inkling_expert_qat.sh "$INK" "$RUN/expert-check"
```

The trainer expands the selected packed matrix once. It computes top-k
routes from live activations, replays the selected routes in backward and
uses the same merged BF16 weight for projection and input gradient. The
straight-through LoRA gradient includes the router coefficient. Repeated
visits to one stored layer sum into the same factors. An unselected expert
contributes zero gradient for that conversation. The router parameters and
all other expert matrices stay frozen. Top-k indices are discrete.

`qat_updates` counts scheduled updates. The `expert_activity` object in final
and best-step reports records routed token assignments across visits,
updates with traffic, updates with a nonzero expert gradient and the maximum
pre-clip expert gradient norm. Idle updates are allowed. A whole run with
zero active updates warns by default. Pass `--require-expert-activity` to
fail before publication in that case. Counts survive resume. When loading
an older checkpoint without counters, `tracked_from_step` identifies the
first measured step and strict mode applies to that measured window.

The expert factors and moments follow the attention factors in the existing
flat state buffers. Resume requires the same selector. The native adapter
and GGUF use `model.llm.layers.LAYER.mlp.experts.ID.PROJECTION` as the
logical module name. The GGUF contains 98 replacement matrices. The
expert entry describes one decoded matrix within a packed bank. The ordinary
BF16 merge and live PEFT packaging reject this export because they cannot
replace a slice inside an NVFP4 or MXFP8 bank. Keep the overlay, original
checkpoint, result and adapter together. Training reload and resume use
the original checkpoint and factors. Standalone serving of this expert
overlay is outside this recipe.

### Single-device qualification

On one GB10 with the original packed Inkling 2 Mini and rank four, layer 8
expert 0 received zero routes on the two-example fixture. Its B factor
stayed zero despite the decrease in aggregate loss. The qualification
therefore requires positive route counts, positive finite expert gradient
norms and a nonzero exported B. Expert 92 was selected using the observed
route counts. For a new dataset, check `busiest_id` and `routes` before
choosing a target.

| Expert 92 projection | Format | Routes per update across visits | Training NLL before / after | Maximum absolute B |
|---|---|---|---|---|
| Gate/up | Q4_K | 49, 118, 49 | 5.11150 / 3.40395 | 0.00090149 |
| Down | Q8_0 | 49, 108, 49 | 5.15988 / 3.63738 | 0.00090149 |

Both three-update runs reloaded with identical scores. The gate/up run
split after step two reproduced the losses, route counts, gradient norms,
adapter, full optimizer state and GGUF exactly. Changing the resume target
to expert 93 failed the training identity check. The fixture verifies
execution and continuation. Its repeated prompts cannot establish quality.

## Serving and distributed checks

Use the model and fixture paths above. Install the native commands first.
The serving comparison uses NumPy only as an offline GGUF decoder. It needs
room for an extra copy of each base shard. For Inkling, use the CUDA merged
model with no live adapter. Both Inkling merge entry points read the training
report and verify its checkpoint identity for QAT. Live packaging of a QAT
adapter is rejected because it would skip the merged weight simulation.

```sh
zig build inkling2-cuda inkling2-train-cuda build-embeddinggemma2-bench \
  install-cuda-trainers cuda-train-launch cuda-collective-smoke \
  -Dcuda=true -Dmetal=false -Doptimize=ReleaseFast
PREPARED="$RUN/prepared" scripts/qualify_resident_qat_serving.sh \
  embedding "$EG" "$RUN/eg-qat" "$RUN/eg-merged" "$RUN/eg-serving"
scripts/qualify_resident_qat_serving.sh inkling "$INK" "$RUN/ink-qat" \
  "$RUN/ink-merged" "$RUN/ink-serving"
scripts/compare_resident_qat.sh embedding "$RUN/eg.json" "$RUN/eg-time"
scripts/compare_resident_qat.sh inkling "$INK" "$RUN/ink-time"
```

For physical qualification, use an idle two-GPU machine with NCCL. Preserve
the scheduler's GPU mask. Record distinct device identities and transport
logs during the probe. Run the training scripts only after it passes.

```sh
NCCL_DEBUG=INFO zig-out/bin/cuda-train-launch --gpus 2 --timeout 180 -- \
  zig-out/bin/cuda-collective-smoke
scripts/test_embeddinggemma2_qat.sh --two-gpu "$RUN/eg.json" "$RUN/eg-dual"
ANTFLY_INKLING2_MODEL_DIR="$INK" bash scripts/test_inkling2_controls.sh --qat --two-gpu
```

For a single GPU with sufficient memory for two full workers, use
`bash scripts/test_cuda_ranks.sh` for the probe and substitute `--loopback`
in both training scripts. These tests use real CUDA execution with a test
collective transport. They cannot qualify physical NCCL or scaling.

## Checks

```sh
ANTFLY_REQUIRE_CUDA_TESTS=1 zig build test-qat -Dcuda=true -Dmetal=false
zig build test-embedding-gemma2-job -Dcuda=false -Dmetal=false
python3 scripts/verify_bf16_qat.py "$RUN/eg-qat/qat/projections.gguf" \
  "$RUN/eg-merged/model.safetensors" --count 169
python3 scripts/verify_bf16_qat.py "$RUN/ink-qat/qat/projections.gguf" \
  "$RUN/ink-merged/model-00001-of-00001.safetensors" --count 97
```

The offline GGUF comparison uses Python and NumPy. The expert fixture uses the Python standard library to inspect the exported factors and GGUF directory.
Compare `qat/projections.gguf` with `cmp` between uninterrupted and resumed
jobs. Also compare the final EmbeddingGemma2 checkpoint's `training.safetensors`
and `state.json`, or Inkling's `adapter_model.safetensors` and
`training_state.safetensors`.

## Earlier Q8_0 qualification

Single NVIDIA GB10, pinned Nix Zig 0.17.0. EmbeddingGemma2 training used
Debug and its exporter used ReleaseFast. Inkling used ReleaseFast. Each
comparison used the same initialization and a one-update warm-up.

| Check | EmbeddingGemma2 | Inkling 2 Mini |
|---|---:|---:|
| QAT updates / total | 1 / 2 | 2 / 3 |
| First loss, both controls | 0.18737571 | 5.40465637 |
| Second loss, PTQ | 0.18263495 | 5.43992109 |
| Second loss, QAT | 0.17675179 | 5.02070359 |
| Factors changed on final update | 338 / 338 | 194 / 194 |
| BF16 values matched to independent Q8_0 decode | 117,833,728 | 916,144,128 |
| Byte-identical continuation | 1 + 1 | 2 + 1 |

The first Inkling comparison found a 0.15158 evaluation NLL gap after
reload even though the packed weights decoded exactly. The merged training
path now calls the same BF16 output projection routine as ordinary training.
After this change the fresh session's initial train NLL (3.83536728)
and evaluation NLL (2.29003017) exactly matched the final simulated
scores. The script checks both. One evaluation conversation and two
training examples only establish numerical behavior on this fixture.

The first EmbeddingGemma2 export exposed an undersized integer in the
chunk byte calculation. The corrected export passed the tail test and
the full model comparison. The local base lacked the pinned chat template.
The test copy used the catalog revision and verified SHA-256 before export.
CUDA context allocation failed during contention on the shared GPU.
Retries with sufficient free memory passed.

The CUDA suite passed 56 tests, including CPU pack and decode parity,
nonfinite rejection, padding, a full export chunk plus a tail, and the
previous graph fixtures. All 23 EmbeddingGemma2 job tests passed.
These are short numerical checks on one GPU. They do not establish
model quality, performance, multi-GPU parity or Metal support.

## Follow-up qualification on 17 December 2026

The GB10 CUDA suite passed all 60 tests. The serving oracle built a fresh
model from the original shard plus the independent NumPy decode of the
trainer's projection GGUF. For EmbeddingGemma2 the public CUDA session
returned identical 768-component vectors for all six queries and six
documents. For Inkling the native CUDA generator returned the same 16
greedy token IDs and output bytes for the held-out snow prompt. These
checks cover the actual merged model through inference. They do not compare
full serving logits against the training graph.

On the six-pair retrieval fixture, two loopback workers trained four updates
with a global batch of three and one warm-up update. Restoring the first
checkpoint reproduced the final training state and projection GGUF byte
for byte. All four step losses and the final GGUF matched a single worker.
Across 1,014 FP32 state tensors the maximum absolute difference between
worker counts was 1.87e-9. The aggregate relative L2 error was 8.79e-11.

Inkling used one worker accumulating twice and two workers accumulating
once. The two-worker run matched the single worker's adapter, projection
GGUF and held-out score. Restoring step two reproduced the final adapter,
training state and projection GGUF byte for byte, including patience-based
stopping at step three. The initial loopback attempt was stopped during
memory contention with another job. A guarded retry passed. Allow room for
two complete model replicas when testing on a shared device.

### Matched update timings

Nix Zig 0.17.0 ReleaseFast, one shared GB10, warmed mean milliseconds per
update. Each mode ran twice in opposite orders with the same data, seed
and optimizer settings. Each run trained 12 updates and omitted the first
two from timing. Inkling reused a resident decoder. The synchronized steps
include QAT refresh and exclude model loading, evaluation and final export.
PTQ trains ordinary weights and applies quantization for deployment.

| Model | Ordinary LoRA | PTQ | QAT from step zero | Additional tracked peak for QAT |
|---|---:|---:|---:|---:|
| EmbeddingGemma2 | 496.7 | 493.6 | 463.2 | 224.8 MiB |
| Inkling 2 Mini | 2279.3 | 2318.7 | 2022.5 | 1747.4 MiB |

Both models reproduced the same trajectory on repeat. Ordinary and PTQ
training losses matched exactly. QAT changed the trajectory on both models.
Device usage and memory pressure varied during the experiment. For example,
the two ordinary Inkling runs averaged 2691 and 1868 ms per update. These
measurements cannot resolve the cost of quantization or demonstrate a speedup.
Repeat on an exclusive device before drawing performance conclusions.
