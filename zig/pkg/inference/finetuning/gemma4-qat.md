# Gemma 4 text LoRA for Q8_0 and Q4_K GGUF

The native CPU recipe trains FP32 LoRA factors against the rounding that a merged
GGUF will use. Use it when the deployment merges the adapter into the model.
The ordinary recipe path stays in place when `qat` is absent. The matched PTQ
control uses the same workflow with ordinary floating-point LoRA updates.

## Reproduce the small comparison

From `zig/pkg/inference`, use the repository's pinned Zig 0.17.0. The following
commands generate a deterministic one-layer Gemma 4 text checkpoint, prepared
training and held-out records, and all four artifacts. They need no download,
teacher, accelerator, Python or PyTorch. The comparison script uses Bash, jq
and sha256sum. Use a fresh fixture directory.

```bash
export ZIG_GLOBAL_CACHE_DIR="$PWD/.zig-cache/global"
export ANTFLY_QAT_FIXTURE_DIR="$PWD/.zig-cache/qat-demo"
zig build test-gemma4-qat -Dcuda=false -Dmetal=false -Doptimize=Debug --summary all
scripts/compare_gemma4_qat.sh "$ANTFLY_QAT_FIXTURE_DIR/ptq" "$ANTFLY_QAT_FIXTURE_DIR/qat"
```

The test also compares an uninterrupted 12-update run with 2 updates followed
by 10 more. It checks byte equality of the adapter, training state and GGUF.
The fixture contains token IDs and has no text tokenizer. It exercises native
teacher-forced inference on reloaded weights. See [the measured CPU comparison](gemma4-qat-results.md).

## Use your own model

Start with a dense, text-only Gemma 4 checkpoint in a directory containing
`config.json`, one `model.safetensors` and the matching tokenizer files.
Use separate training and held-out files. The normal preparation command
creates causal labels. Keep those files immutable between runs.

```bash
antfly inference finetune dataset prepare gemma4-lora /models/gemma4-text /data/train.jsonl - /data/train.json --max-seq-len 128
antfly inference finetune dataset prepare gemma4-lora /models/gemma4-text /data/held-out.jsonl - /data/held-out.json --max-seq-len 128
cp testdata/recipe_gemma4_qat.json run.json
antfly inference finetune run run.json --dry-run
antfly inference finetune run run.json
```

For a source build, replace `antfly inference finetune` with
`zig build finetune -Doptimize=ReleaseSmall -Dstrip=true -Dcuda=false -Dmetal=false --`.
On Linux ARM64, the standalone CLI compiler peaked at 11.87 GB during
qualification. To allow headroom on a machine with sufficient RAM, add
`-Dinference-compile-memory-mb=14336` before `--`. This is a compiler
scheduling estimate and has no effect on the training memory budget.

Edit
[the example recipe](../testdata/recipe_gemma4_qat.json) for your model paths
and experiment. Its learning rate and update budget are for the smoke test.
Use a fresh output directory for each run.

- `qat.tensors` lists exact safetensors weight names. The list selects both
  the trainable projections and the tensors exported in the chosen format. Do not also set
  `adapter.target_modules`. Q/K/V/O and gate/up/down projections are supported
  when present in the text graph. Set `qat.format` to `q8_0` for widths divisible
  by 32 or `q4_k` for widths divisible by 256. The format is part of resume
  identity. Keep it fixed across a matched QAT and PTQ comparison.
  The Gemma materializer expands all dense weights to FP32. Excluded tensors
  stay FP32 in GGUF even when the original checkpoint uses FP16 or BF16.
  The dry run lists source and output names, shapes, selection and both types.
- `qat.start_step` counts **completed optimizer updates**, starting at zero.
  The default of 0 simulates from the first microbatch. With start 1 and
  accumulation 2, microbatches 0 and 1 are ordinary, and microbatch 2 starts
  simulation. The total budget must reach an active update.
- The native trainer uses one prepared example per microbatch, deterministic
  file order with wraparound, constant learning rate and AdamW. Adapter dropout,
  DoRA, QLoRA, MoE, multimodal input and teacher targets are unsupported.
  Prepared split sizes and sequence lengths come from the files.
- The graph binds a temporary frozen operand for each selected projection.
  Their total FP32 size is capped at the largest decoder layer's matrix
  footprint. This permits sparse selections across layers. The dry run estimates
  these bindings plus one transient weight and its factors and block scratch.
  This excludes the existing graph, activations, optimizer, base and the
  separate one-time export. Full-model materialization can need several times
  the model size in RAM.

## Resume and compare

The recipe writes `training_state.safetensors` at an optimizer boundary, with
FP32 factors, Adam moments, counters and the SHA-256 run fingerprint.
`checkpoint.json` records the corresponding resolved configuration, tensor
map, format version and input identities. The block quantizer is stateless.
Resume recomputes and checks the fingerprint before restoring the factors.
The constant schedule allows extending the total update count.

```bash
jq '.optimizer.max_steps=2 | .artifacts.root="partial"' run.json > partial.json
antfly inference finetune run partial.json
jq '.checkpoint.resume_path="partial/training_state.safetensors" | .artifacts.root="continued"' run.json > continued.json
antfly inference finetune run continued.json
cmp qat-run/adapter/adapter_model.safetensors continued/adapter/adapter_model.safetensors
cmp qat-run/training_state.safetensors continued/training_state.safetensors

jq '.qat.mode="ptq" | .qat.start_step=0 | .artifacts.root="ptq-run"' run.json > ptq.json
antfly inference finetune run ptq.json
scripts/compare_gemma4_qat.sh ptq-run qat-run
```

Each run writes `adapter/`, the floating-point checkpoint in `merged/` and
`gguf/model.gguf` with separate configuration and tokenizer files. Deploy the
merged GGUF without any additional adapter. The workflow inspects tensor names,
dimensions and types, checks byte ranges and opens a new native session for
each artifact. The GGUF directory contains no safetensors. Unsupported
substitutions fail the run. `sft_report.json` includes model SHA-256, file
bytes, actual backend, supervised-token NLL, teacher-forced top-1 token accuracy,
evaluation latency, examples/s, update time, process high-water RSS and
simulation-to-reload loss difference. The simulation score is diagnostic only.
The comparison uses the reloaded scores and rejects unmatched runs.

## Numerical contract

In checkpoint orientation the update is `D = (alpha / rank) B A`. For each
row and consecutive block of input columns, accumulate the FP32 rank contributions
into the frozen values in materializer order. Use the exporter's
`quantizeQ8_0Block` or weighted `quantizeQ4_KBlock` and the corresponding
native decoder. Q4_K fits eight 32-value affine groups per 256-value block.
For a graph that already adds the differentiable LoRA branch,
bind `stop_gradient(QDQ(W + D) - D)` as its frozen matrix. Summing the two
branches implements the merged simulated weight up to FP32 arithmetic.
The surrogate derivative through rounding is the identity. The input gradient
sees the simulated weight. No simulated weight goes into the optimizer,
checkpoint or final merge.

The CPU tests require exact reference bytes, exact independently unpacked
values, absolute error at most 1e-6 for the small linear STE test and 1e-5
in mean held-out NLL for the fixture reload. These numerical checks are
separate from the 0.01 NLL task-quality tolerance. This Gemma 4 recipe has no qualified
accelerated path or accelerated tolerance. CUDA and Metal requests fail
during planning. See [the separate GLiDE CUDA workflow](qat.md) for its
supported targets and reload checks.

