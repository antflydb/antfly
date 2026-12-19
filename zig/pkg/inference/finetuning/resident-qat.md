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
fresh absolute working directory and create it. Set `PAIRS` to your retrieval
JSONL file with a query and a positive document per line. The example needs
at least two optimizer updates to reach the first simulated update.
For an existing training job, add the `qat` object shown below.

```sh
zig build prepare-embeddinggemma2-lora-inputs -Dcuda=true -Dmetal=false -- \
  "$EG" "$PAIRS" "$RUN/prepared" \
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

## Distributed checks

The [distributed CUDA guide](distributed-cuda.md) covers the native launcher,
NCCL probe and device checks. After building the trainer and running the
probe, use the same Inkling control test with QAT enabled.

```sh
ANTFLY_INKLING2_MODEL_DIR="$INK" bash scripts/test_inkling2_controls.sh --qat --two-gpu
```

For one GPU with room for two replicas, replace `--two-gpu` with `--loopback`.
Loopback exercises training and checkpoint agreement on one device.
Physical NCCL transport and scaling require separate qualification.
