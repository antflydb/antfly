# Antfly Inference

## Models run on the ops path

- A model's forward is written once against `ComputeBackend` ops
  (`src/ops/ops.zig`) and runs under plan execution on every backend
  (`docs/design/inference/plan-execution.md`). New models start there.
- Do not add a hand-built device graph, a per-model backend session or a
  model-specific kernel for a new model. When an op is missing, add the op
  and describe its kernel in `zig/lib/tile` (see `src/ops/AGENTS.md`).
- An existing model that still runs on a hand-built graph or a dedicated
  session is being moved. Port it to an ops forward
  (`src/architectures/*_ops.zig`), qualify it against the old path, then
  delete the old path. The old path goes only when the ops forward gives the
  same token ids or outputs (or outputs validated against the reference
  implementation) at equal or better speed.
- Do not extend an old path with new features. Add them to the ops forward.

## Tier 1 models

These models get first-class support on Metal and CUDA and come first for
ports to the ops path and for performance work:

- GLiNER2.5
- LightOnOCR-3 (0.8B and 4B)
- Whisper
- Parakeet and NVIDIA's speaker diarization model
- EmbeddingGemma 2
- Perplexity's Decider series
- Gemma 4, including DiffusionGemma
- Inkling 2
- Qwen3 rerankers: Qwen3-Reranker (the documented default reranker) and
  Qwen3-VL-Reranker

Each must be at least as fast as `main` and as the fastest of llama.cpp,
whisper.cpp, vLLM and PyTorch that runs the model on that hardware, with
matching outputs. Measure every reference that runs the model and compare
against the fastest. Do this before other models' work is taken on, and
record the figures in the design doc.

## Tier 2 models

Qwen3 and Qwen4 are tier 2. They follow the same ops path rule and the same
speed bar, after the tier 1 models meet theirs.

## Kernels

Kernel and backend rules are in `src/ops/AGENTS.md`; the family map and
workflow are in `docs/design/inference/kernel-authoring.md`.

## Development CLI

- Dev tools are `antfly-inference-dev <architecture> <subcommand> --model <dir>`
  (`src/dev/`); add subcommands there, never model-specific commands in the
  shipped `antfly` CLI.
- Measure one architecture with `zig build dev-cli -Ddev-architectures=<a,b>`.
- `-Dtest-architectures=<a,b>` narrows the test binaries the same way; a
  family's tests start with `try built.skipUnless(.family);`. Gates never set
  either option; run `scripts/check_pruned_builds.sh` before pushing.
- In a pruned build, guard any `*ArchConfig` payload access with
  `if (comptime !model_definition.hasPayload(.tag)) return ...;`.
- Never write `arch_config != .tag`: Zig 0.17 folds it to `false` when a
  pruned build makes the tag's payload `noreturn`. Write
  `std.meta.activeTag(arch_config) != .tag`. `zig build check` and `dev-cli`
  run `tools/arch_config_audit.zig`, which rejects the bare comparison.

## Builds and measurements

- Test binaries are Debug; ReleaseFast is for timing only.
- No runtime env switches for routes; use a dev CLI flag for an "off" arm.
- A plan's recording and its replays must make the same choices and
  allocations; fix mismatches in shared plan code.
- Several-row ops must match their one-row forms bit for bit.
- Compare against references in the same session, interleaved, at short,
  intermediate and maximum context.
