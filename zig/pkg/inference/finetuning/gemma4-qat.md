# Gemma 4 text LoRA for Q8_0 and Q4_K GGUF

The native CPU recipe trains FP32 LoRA factors against the rounding that a merged
GGUF will use. Use it when the deployment merges the adapter into the model.
The ordinary recipe path stays in place when `qat` is absent. The matched PTQ
control uses the same workflow with ordinary floating-point LoRA updates.

## Use your own model

Start with a dense, text-only Gemma 4 checkpoint in a directory containing
`config.json`, one `model.safetensors` and the matching tokenizer files.
Use separate training and held-out files. The normal preparation command
creates causal labels. Keep those files immutable between runs.

```bash
antfly inference finetune dataset prepare gemma4-lora /models/gemma4-text /data/train.jsonl - /data/train.json --max-seq-len 128
antfly inference finetune dataset prepare gemma4-lora /models/gemma4-text /data/held-out.jsonl - /data/held-out.json --max-seq-len 128
```

Save this example as `run.json`. Set the paths and tensor names for your
checkpoint and choose a fresh output directory. The short schedule is for
checking the export and resume workflow.

```json
{
  "recipe": "lora-sft",
  "model": {"family": "gemma4", "path": "/models/gemma4-text"},
  "dataset": {
    "format": "gemma4_prepared",
    "train_path": "/data/train.json",
    "eval_path": "/data/held-out.json"
  },
  "adapter": {"rank": 2, "alpha": 3},
  "optimizer": {
    "max_steps": 12, "learning_rate": 0.005,
    "gradient_accumulation_steps": 2, "max_grad_norm": 1
  },
  "qat": {
    "target": "gguf", "format": "q8_0", "start_step": 1,
    "tensors": ["model.layers.0.mlp.down_proj.weight"]
  },
  "backend": "native",
  "trainer": "autodiff",
  "artifacts": {"root": "qat-run"}
}
```

```bash
antfly inference finetune run run.json --dry-run
antfly inference finetune run run.json
```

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
jq '{mode: .plan.config.mode, dense_nll: .floating.nll, gguf_nll: .gguf.nll}' \
  ptq-run/sft_report.json qat-run/sft_report.json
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
Compare reloaded scores only when the base, data, tensor selection, optimizer
and update budget match across both runs.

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

The [native tests](qat.md#reproduce-the-checks) compare reference bytes,
unpacked values and straight-through gradients. They require simulated and
reloaded mean held-out NLL to agree within 1e-5 on the synthetic fixture.
This dense recipe supports CPU execution only.
