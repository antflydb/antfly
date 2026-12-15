# Distributed CUDA training

See the [training graph design and qualification](../../../../docs/design/inference/training-graph.md) for shared execution and local performance checks.

Use one process per GPU. Each GPU holds the frozen base, trainable weights,
optimizer and local activations. Choose a supported precision and adapter
configuration that fits a single worker, leaving room for NCCL, CUDA and
library allocations outside the model budget. Adding workers increases
throughput potential. It does not pool GPU memory or split MoE experts.

The native trainers use the existing CUDA forward, backward and optimizer
programs. NCCL operates on their FP32 device buffers on the same CUDA stream.
The graph training simulator averages on the CPU and the Gemma 4 inference
pipeline partitions the forward pass. Neither supplies the resident gradient
synchronization these trainers need.

[GLiDE-2B text LoRA on two RTX A6000s](#two-gpu-glide-2b-text-lora-on-2026-12-14)
passed the 48-step single-host loss comparison with real NCCL. The
[600-update follow-up](#600-update-follow-up) measured a transient loss
difference and slower end-to-end execution on two GPUs.
[Inkling 2 Mini QLoRA on the same host](#two-gpu-inkling-2-mini-qlora-on-2026-12-14)
reproduced the uninterrupted adapter and optimizer state byte for byte
after resume. Its warmed conversation throughput rose 1.996× with one
conversation per GPU on two alternating prompts. A [follow-up](#unequal-gradients-and-finetome-training)
checked unequal gradients and found overfitting by epoch five on a small
instruction dataset. Other results use one physical GPU unless stated.

## Build and preflight

Use the native Linux `cuda-train-launch` executable. It owns rank
assignment, GPU visibility, the NCCL unique ID, inter-host rendezvous and
worker supervision. It launches Zig trainers directly. Training requires
CUDA and a compatible NCCL runtime (`libnccl.so.2`) on every host. No
Python interpreter, PyTorch, MPI or external rendezvous service is needed.
Direct single-process jobs retain their existing dependencies.

Build from `zig/pkg/inference` with the pinned Zig. Copy identical trainer
and launcher binaries to each node. The `install-cuda-trainers` step includes
the launcher. To build only the launcher, use
`zig build cuda-train-launch -Dcuda=true -Dmetal=false`.

```sh
export ZIG_GLOBAL_CACHE_DIR="$PWD/.zig-cache/global"
zig build install-cuda-trainers inkling2-train-cuda qwen4-train-cuda train-gemma4-head cuda-collective-smoke \
  -Dcuda=true -Dmetal=false -Doptimize=ReleaseFast
zig test src/cuda_train_launch.zig -lc --cache-dir .zig-cache
bash scripts/test_cuda_launcher.sh
zig test src/cuda_collective_smoke.zig -lc --cache-dir .zig-cache \
  --test-filter 'data parallel' --test-filter 'global batches'
zig-out/bin/cuda-train-launch --gpus 1 --timeout 180 -- zig-out/bin/cuda-collective-smoke
zig-out/bin/cuda-train-launch --gpus 2 --timeout 180 -- zig-out/bin/cuda-collective-smoke
```

Run the probe with one worker first, then with all local GPUs, then across
nodes. Check every rank for success. The probe covers a deliberately
mismatched identity on multiple ranks, a stop vote, grouped averages, byte
broadcasts, a 4 MiB plus one element reduction, an embedding-style sum and a fused
AdamW step checked against analytical weights and moments. A single worker
only proves local library loading, kernel execution and stream ordering.

### Multi-node launch

Run the command once on each host, for example with one scheduler task per
node. Give each launcher the full local allocation. Set `NODE_RANK` to 0
on the first host and 1 on the second. Use the same `JOB_ID`, `MASTER_ADDR`
and `MASTER_PORT` everywhere. The address must resolve to a reachable IPv4
interface on node zero. The port is dedicated to this job. NCCL also needs
peer connectivity. Use a trusted private network. The control channel
checks job identity but provides neither authentication nor encryption.

```sh
zig-out/bin/cuda-train-launch --nodes 2 --node-rank "$NODE_RANK" --gpus 4 \
  --master-addr "$MASTER_ADDR" --master-port "$MASTER_PORT" --job-id "$JOB_ID" \
  --startup-timeout 180 --timeout 300 -- zig-out/bin/cuda-collective-smoke
```

All nodes use the same number of GPUs. Global rank equals node rank times
GPUs per host plus local rank. The launcher preserves the node's
`CUDA_VISIBLE_DEVICES` order, including GPU UUIDs. Without a mask it selects
local ordinals. Each worker sees its assigned GPU as CUDA device zero.
The trainer path follows `--`. Multi-rank workers require a launcher-provided
NCCL bootstrap. Single-node launches skip the TCP control channel.

Each launcher hashes its local inputs before connecting. Node zero checks
job agreement and unique node indices before distributing the NCCL ID.
The startup deadline defaults to 120 seconds. Once workers start, launchers
exchange heartbeats every second. A disconnected peer, a 30-second heartbeat
lapse, a failed worker or a wall timeout stops the job. The supervisor
terminates and reaps local workers, escalating to SIGKILL after two seconds.
The launcher arms a Linux parent-death signal before executing each
trainer. GLiNER and EmbeddingGemma keep their own supervised worker
and private lifeline. Use a fresh launch for recovery. Automatic restarts are disabled.

For a training run, choose a fresh rendezvous ID, set an appropriate wall
timeout in seconds (default 86400), and replace the probe with one of these
commands after `--`. Examples assume the same absolute input paths on every host.

```sh
zig-out/bin/train-glide /jobs/glide.json
zig-out/bin/train-gliner25 /jobs/gliner.json
zig-out/bin/train-embeddinggemma2 /jobs/retrieval.json
zig-out/bin/antfly-inference-inkling2-train-cuda /models/inkling \
  /data/chat.jsonl /runs/inkling --targets all --steps 20 --save-state
```

All workers must use identical immutable model files, data, tokenizer,
resume state, job and CLI arguments. Use homogeneous GPUs and drivers.
The launcher checks executable and argument identity, job bytes for JSON
jobs, GLiDE train/eval data, Inkling and Qwen4 chat files and resume state
bytes. It does not hash every base shard or external image. Run-specific
identity checks supplement this preflight.
GLiDE vision LoRA uses the same native launcher as the decision trainers.
Every worker loads the full frozen decoder and vision tower. The ranks
agree on ordered token and patch digests, split sizes, labels and readout.
They train on interleaved rows and reduce only LoRA factor gradients.
A text-only shard contributes zeros to the same collective. Disable
trajectory capture for distributed GLiDE jobs.
Use a fresh output path and reserve checkpoint space on rank zero. Qwen4
can use node-local paths as described below.

### Export a GLiDE adapter after training

After all workers finish successfully, run the CPU merge once on a host with
access to the original model and rank zero’s output directory. The
`install-cuda-trainers` step includes `merge-glide`. It runs independently
of the launcher, NCCL and Python. Allow space for a full copy of the model
and use a fresh destination.

```sh
zig-out/bin/merge-glide /models/GLiDE-27B /runs/glide /models/GLiDE-27B-tuned
```

This applies to decoder LoRA, NF4 QLoRA and vision LoRA. Readout jobs
already export their decision head directly.

## Objective and checkpoint contracts

| Trainer | Work assignment and reduction | Operational constraints |
| --- | --- | --- |
| GLiDE-27B vision LoRA | Interleave rows. Average gradients for the selected vision factors on every step. | The row count and global batch size must be divisible by world size. Keep image files available on every worker. |
| GLiDE-27B readout, final FFN LoRA and NF4 QLoRA | Global training examples interleaved across ranks before frozen feature computation. Global option width. Average the local mean gradients. | Both training count and batch size must divide evenly by world size. All workers check train/eval overlap. Evaluation is replicated. Reports aggregate training losses and accuracy over all ranks. |
| Inkling 2 head or all | One conversation per rank per microstep, cyclically from the dataset. All-target training can accumulate multiple microsteps. Grouped average of head and optional attention gradients before norm and AdamW. | At least one example per worker. Each conversation has equal weight regardless of supervised length. Steps are global optimizer steps. Token fixtures and trajectory capture are single-process only. Full-training resume binds world size. |
| GLiNER2.5 resident CUDA | Slice the globally shuffled batch equally. Use the union of participating slots, with zeros on ranks missing an active head. Globally absent heads retain their optimizer state. Average each submission by default. Set `defer_gradient_sync` to true to synchronize before an update, checkpoint or pause. | Set execution to `resident_cuda`. Use divisible dataset and batch sizes. The objective is the mean of rank-local structured losses. Task-specific normalization and dropout can differ from a monolithic batch. World size is bound into the run fingerprint. |
| EmbeddingGemma 2 retrieval | Assign whole encoder microbatches round-robin. Sum disjoint embedding rows before evaluating the complete global negative matrix on each rank. Sum replay gradients once, since the global loss is already normalized. | Logical batch, ordering and cursor stay global. Uneven tails and idle workers are supported. Choose enough microbatches to keep all workers busy. Resume retains the existing global job identity. |
| Qwen4 35B-A3B NVFP4 | Split conversations before the frozen decoder, then split each shuffled global batch of supervised tokens. Average the vocabulary LoRA gradients. | Choose shared features or local scratch. The supervised training token count and effective batch size must divide evenly by world size. Resume requires the same number of workers. |
| Gemma 4 CUDA head qualification | Each process caches one frozen last-token feature and raw vocabulary projection per local prompt. Each update averages one next-token gradient per rank before AdamW. | Maximum 128 prompts of 1–128 tokens each, evenly divisible by world size. Up to 10,000 cyclic steps and rank 1–32. No resume. |

Only rank zero publishes training artifacts. Native workers compare state
digests before final publication. Resume checks include loaded weights and
Adam moments for Inkling, validated tensor file digests for retrieval, and
the restored optimizer state fingerprint for GLiNER. Keep one immutable
checkpoint revision on every worker.

GLiNER reports global example counts and mean loss terms. Diagnostics such
as coverage, memory peaks and decisions describe the reporting worker.
With deferred synchronization the intermediate gradient norm is local.
The optimizer always clips the reduced gradient. An unfinished window is
synchronized transactionally before a pause or checkpoint without advancing
the cursor or optimizer. The mode is part of the run fingerprint. Keep
checkpoint cadence fixed for reproducibility because it changes FP32
addition order. A checkpoint after every microbatch eliminates the
communication savings.

## MoE adapter training

Use the native Inkling 2 Mini trainer with `--targets all` for attention and
vocabulary LoRA, or `--targets head` for vocabulary LoRA alone. The all-target
backward pass propagates gradients through the frozen routed layers. The
Qwen4 and Gemma 4 trainers update only the output projection adapters.
All three require the frozen decoder to fit on one GPU per worker. Expert
and router weights stay frozen. Inference expert placement is independent
of these training jobs.

### Inkling validation and optimizer controls

These switches apply to `--targets all` with chat JSONL. The default remains
one conversation per worker per update, constant learning rate, no clipping,
full train and validation scoring, and no intermediate checkpoints.

For example, run from `zig/pkg/inference` with the pinned checkpoint and
a fresh output directory. Create the metrics directory on each host.

```sh
mkdir -p /runs/inkling-metrics
zig-out/bin/cuda-train-launch --gpus 2 --timeout 1800 -- \
  zig-out/bin/antfly-inference-inkling2-train-cuda \
  "$MODEL_DIR" /data/train.jsonl /runs/inkling \
  --targets all --rank 4 --seed 7 --max-tokens 512 --steps 80 \
  --learning-rate 0.0003 --eval-dataset /data/val.jsonl \
  --eval-every 10 --patience 3 --min-delta 0.001 \
  --distributed-eval --scoring validation --save-state \
  --metrics-dir /runs/inkling-metrics
```

**Selection and resume.** Each multiple of `--eval-every` scores the
validation set after an optimizer update. The first scheduled score sets
the baseline. Every strict minimum writes an adapter under
`best-step-N/`, plus its resumable state with `--save-state`. Keep these
directories. The top-level export always represents the last completed
step. Initial scoring and an off-cadence final score do not advance
patience or change the scheduled minimum. Choose a multiple of the
interval as the step budget to include the endpoint in selection.

- `--patience N` stops after N consecutive scheduled scores fail to beat
  the patience reference by more than `--min-delta` (absolute NLL).
  Zero patience disables stopping. A smaller improvement can still earn
  a checkpoint. All ranks agree on validation history before branching.
- `result.json` includes the validation history for this launch, actual
  and requested steps, `best_step`, `best_eval_nll`, `best_checkpoint`
  (relative to this output) and `stopped_early`. If
  `best_from_previous_run` is true, use the earlier run's
  `best-step-N/`. No copy of the earlier adapter is made.
- Pass `--resume-state /runs/inkling/training_state.safetensors` with a
  new output directory and a higher **total** step count. Keep world
  size, model, training examples, and optimizer controls fixed. Periodic
  validation also binds the validation examples, cadence, patience and
  delta. Its versioned state checksums validation history and all nine
  numerical buffers. A completed patience stop cannot be resumed.
  Jobs with the default controls retain the original state format.

**Scoring.** `--distributed-eval` interleaves score rows across workers,
including uneven tails. Workers exchange bounded chunks of per-row losses
and sum in dataset order with supervised-token weighting. Idle ranks
still participate. `--scoring validation` skips full train-set scans and
reports null train NLLs. Both modes verify the exported bytes and rescore
after reload. Both periodic evaluation and validation-only scoring
require `--eval-dataset`.

**Optimizer.** `--accumulation-steps K` averages K local conversation
gradients on device before one grouped NCCL average. The global batch
is K times world size. For fixed batch 8 use K of 8, 4, 2 and 1 on
1, 2, 4 and 8 GPUs. Rows cycle in global order. Each update weights
conversations equally regardless of supervision length. Accumulation
and clipping use the cuBLAS FP32 scale operation.

- `--max-grad-norm X` applies one scale to all reduced gradients before
  AdamW. Zero disables clipping. Logs show the pre-clip norm.
- `--warmup-steps W` ramps from peak/W at step one to peak at W.
  `--decay-end-step D` linearly decays from peak at step max(1, W)
  to 10% of peak at D. D must exceed max(1, W) and cover the target
  steps. Use the same D across split runs. Both switches default to zero.

**Timing and sweeps.** `phase_seconds` reports rank-zero wall intervals
for runtime setup, model upload, digest and restore, scoring, training,
best exports, final export and reload checks. They exclude some overhead
such as input parsing and logging. The update timer includes gradient
averaging and CUDA stream synchronization. It excludes the scalar loss
collective. `--metrics-dir DIR` creates exclusive `rank-N.jsonl` files
for local and global loss, row assignments, counts, rate, gradient
norms, clipping, timing and validation decisions. Row indices start at
zero and wrap at the training row count.

Append `--next DATASET NEW_OUTPUT --targets all ...` to run another
independent job with the same resident decoder, tokenizer, communicator
and cached hash of the immutable base. Repeat all per-job options,
including the validation file. Use separate metrics and output paths.
Every job creates fresh adapters and optimizer state unless explicitly
resumed. Launcher preflight hashes all inputs up front, so resume from
completed artifacts in a separate launch.

Run `zig test src/finetune/training_controls.zig --cache-dir .zig-cache`
for the policy tests. After building the launcher and trainer, set
`ANTFLY_INKLING2_MODEL_DIR` and run
`bash scripts/test_inkling2_controls.sh --loopback` for the model-backed
regression. Loopback shares a physical GPU using the test-only transport.
On a host with two available GPUs and NCCL, replace `--loopback` with
`--two-gpu` to run the same checks on real hardware. The script compares
accumulation against two workers at global batch two, then checks exact
continuation after an early-stopping patience counter has advanced.

### Qwen4 training

For Qwen4 use the supported RadixArk Qwen4-35B-A3B-NVFP4 ModelOpt directory
with the shard index and compatibility tokenizer. Use UTF-8 JSONL up to
64 MiB per split. The final assistant reply and turn-end token are supervised.

```json
{"messages":[{"role":"user","content":"What word labels a blue square?"},{"role":"assistant","content":"Cobalt"}]}
{"messages":[{"role":"user","content":"Name the label for a blue square."},{"role":"assistant","content":"Cobalt"}]}
```

```sh
zig-out/bin/cuda-train-launch --gpus 2 --timeout 1200 -- \
  zig-out/bin/antfly-inference-qwen4-train-cuda train \
  "$MODEL_DIR" /data/chat.jsonl /runs/qwen4 --rank 4 --steps 4 --batch-size 4
```

### Qwen4 feature storage

Each worker captures a contiguous slice of conversations. Workers map the
shards in rank order and shuffle supervised tokens globally before slicing
each batch. Rank zero evaluates the complete training set and optional
`--eval-dataset` and publishes the verified adapter, configuration and
`result.json`. Each supervised token occupies 8,196 bytes on disk including
its label. Hidden states and labels are private training data. Use a trusted
location with restricted permissions.

| Options | Placement and lifetime |
| --- | --- |
| Default (`--feature-storage shared`) | Temporary shards next to the output. All workers need close-to-open consistency on this filesystem. |
| `--feature-cache DIR` | Shared, persistent training and evaluation shards. Choose a new directory separate from the output and checkpoints. Rank zero publishes the complete cache by atomic directory rename. Reuse the same directory across runs, including resume. |
| `--feature-storage local` | Each worker uses a private directory next to its output. Workers transfer captured shards once using bounded 4 MiB NCCL byte broadcasts. Budget the full training feature set per worker, plus evaluation on rank zero. No shared filesystem is required. This mode cannot be combined with `--feature-cache`. |

Local mode assumes the same absolute paths on each host. Place the output
parent on local storage and collect the result from global rank zero.
Normal exits clean up scratch. After a forced exit, inspect the output or
cache parent for abandoned temporary directories and `.features-*` files.

Use a single writer to initialize a cache. A hit skips the frozen decoder.
The trainer checks the supported release configuration and index, hashes
the tokenizer, vocabulary projection and JSONL inputs, then verifies the
ordered feature bytes. Mismatched or incomplete caches fail closed.
Keep the entire model revision immutable. The trainer does not reread all
decoder weight shards to verify their contents on a cache hit. Use a new
cache path when replacing any decoder weights. A validated cache can also
be staged identically on each node before launching a read-only run.

### Qwen4 checkpoints

`--save-state` writes the final `training_state.safetensors` alongside
the adapter. `--checkpoint-every N` also saves intermediate optimizer
steps under `OUTPUT.checkpoints/step-N/training_state.safetensors` and
implies a final state. Each checkpoint contains both FP32 factors, both
Adam moments for each factor, the completed step, configuration digest and
a payload checksum. Only rank zero writes these files. Keep enough space
for all requested checkpoints. Restore from a completed file into a fresh
output directory. With local scratch, stage identical copies of that file
at the same path on every node.

For the two-conversation fixture above, capture once and continue from
step three. Both commands use the same two workers and the same input files.

```sh
trainer=zig-out/bin/antfly-inference-qwen4-train-cuda
zig-out/bin/cuda-train-launch --gpus 2 -- \
  "$trainer" train "$MODEL_DIR" /data/chat.jsonl /runs/qwen-first \
  --feature-cache /features/qwen-chat --rank 4 --batch-size 6 \
  --steps 5 --checkpoint-every 3
zig-out/bin/cuda-train-launch --gpus 2 -- \
  "$trainer" train "$MODEL_DIR" /data/chat.jsonl /runs/qwen-resumed \
  --feature-cache /features/qwen-chat --rank 4 --batch-size 6 \
  --steps 5 --save-state \
  --resume-state /runs/qwen-first.checkpoints/step-3/training_state.safetensors
cmp /runs/qwen-first/training_state.safetensors /runs/qwen-resumed/training_state.safetensors
```

`--steps` is the total target and must exceed the restored step. Keep the
trainer build, world size, model, train and evaluation inputs, LoRA rank,
batch size, learning rate and seed fixed. Resume checks the exact ordered
training features, replays the seeded host shuffles and advances the batch
cursor without repeating any optimizer updates. Reusing the cache also
avoids recapturing features. The reported initial losses on resume measure
the restored adapter before the first new update.

## Local two-process regression

On Linux with CUDA headers and a C compiler, run the following from
`zig/pkg/inference` after building the trainers.

```sh
export CUDA_HOME=/usr/local/cuda-13.0
bash scripts/test_cuda_ranks.sh
bash scripts/test_cuda_ranks.sh zig-out/bin/train-gemma4-head head.json
```

The first command checks the collective probe, including mismatched device
state and analytical Adam moments. The second accepts any supported native
trainer command with a fresh output. Both processes share one GPU. The
test-only library is compiled into a temporary worktree cache directory
and connects the workers over a private Unix socket. The two native
launchers use loopback TCP. The test library validates reduction order, sizes,
data types and grouping, then stages FP32 through the CPU. Qwen4 decoder
capture is serialized here to avoid two resident 35B decoders on one card.
The real launcher runs captures concurrently. Use
`ANTFLY_TEST_ASYNC_ERROR=1` with the probe to exercise the expected
nonzero failure path. Never use the simulator for cluster qualification.

For the Qwen4 fixture, the following command checks shared cache reuse,
a checkpoint before a short batch, seed and checksum rejection, and an
independent recapture using local scratch. It compares the full state,
adapter, feature digest and final losses. Omit `--check-local` to skip
the second capture.

```sh
bash scripts/test_qwen4_resume.sh "$MODEL_DIR" /data/chat.jsonl --check-local
```

## Gemma 4 head smoke test

Use the same Gemma 4 model directory on every host. Verify the checkpoint
digest separately. Save this two-worker job as `head.json`, adjusting the
paths. The two targets are the single tokens for “ Paris” and “ Tokyo” in
the Gemma 4 tokenizer. Input IDs include BOS and exclude the target.

```json
{
  "model_dir": "/models/gemma-4-26B-A4B-it-qat-q4_0-gguf",
  "output_dir": "/runs/a4b-head",
  "examples": [
    {"input_ids": [2, 818, 5279, 529, 7001, 563], "target": 9079},
    {"input_ids": [2, 818, 5279, 529, 6056, 563], "target": 21038}
  ],
  "steps": 4, "rank": 4, "learning_rate": 0.001, "seed": 7
}
```

```sh
zig-out/bin/cuda-train-launch --gpus 2 --timeout 600 -- \
  zig-out/bin/train-gemma4-head head.json
```

Check the reported MoE flag, finite local losses and identical gradient
norms across workers. The trainer checks final factor digests across ranks
before writing `adapter_model.safetensors`. For a one-worker reference,
repeat the first example in both slots, run with one and two workers into
fresh directories and compare tensors. Use distinct examples next to test
gradient mixing. For larger worlds supply one example per process.

This artifact contains FP32 output-only LoRA factors with unit scale
(alpha equals rank). Keep input embeddings frozen even when the underlying
weights are tied. This smoke test covers neither adapter serving nor
preference training. Routing and experts run only in the frozen forward.

## First cluster run

1. Freeze binary digests, GPU and driver versions, NCCL version, topology,
   model revision, dataset and optimizer settings. Run the probe at every
   intended topology. Enable `NCCL_DEBUG=INFO` during bring-up to inspect
   transport selection. Record separate cross-host and single-host results.
2. Run a small deterministic fixture with direct single-process, one-rank
   NCCL and two-rank launches. Keep global batches fixed where supported.
   Compare losses, adapter tensors and both Adam moments, allowing for FP32
   reduction order and batch-dependent projection rounding. For Inkling
   use repeated identical examples to test parity at fixed steps. For
   GLiNER start with matching schemas and equal per-rank supervision.
3. Test different schemas and a partial accumulation window for GLiNER.
   Use `--stop-after-microbatches 1`, then resume from `latest.safetensors`
   in a fresh job directory. For retrieval use `--stop-after-steps 1`
   then `--resume-from` the completed checkpoint directory. Compare with
   uninterrupted training at the same topology. Check only one published run.
4. Test worker failure under a short launcher timeout. Treat any rank
   failure as failure of the entire job. Multi-rank native workers poll
   NCCL for asynchronous errors and exit on failure. The launcher wall
   deadline bounds hangs that produce no NCCL error. Do not resume from in-flight state. Restart
   all workers from a validated durable checkpoint with a fresh output path.
5. Measure warm examples or supervised tokens per second, peak memory and
   communication time at fixed global batch and fixed per-rank load. Separate
   initial weight conversion, frozen feature extraction, saves and evaluation
   from optimizer timings. Verify convergence before scaling production runs.

## Local qualification on 2026-12-12

One NVIDIA GB10 was available. The CUDA release-mode build used Zig 0.17.0.
The direct, one-rank and two-process checks below are correctness checks.
They give no evidence of cluster throughput or real peer connectivity.

- Real NCCL on one GPU passed the native probe and fused optimizer checks.
  An earlier two-worker bootstrap check verified device selection and agreement
  on the bootstrap ID without opening a second GPU. Both workers rejected
  intentionally mismatched commands before starting a trainer.
- For local two-process testing, a test library implemented the
  collective ABI over a Unix socket. It staged data through host memory and
  serialized the streams. Both workers used real CUDA training kernels on
  the same GB10. The production build and launcher exclude this library.
  It cannot validate NCCL group scheduling, remote failures, overlap or RDMA.
- GLiDE-27B vision LoRA through the native one-rank NCCL launcher
  matched a direct Zig run byte for byte on initial factors, both update
  captures and the exported adapter. The job used all six projection
  types, a single image and an ordered image pair in the first batch, then
  a text-only batch. Both runs excluded Python from `PATH`. This exercises
  launch and optimizer integration on a GB10. Peer reduction still needs
  a multi-GPU test. For the two-rank test, use an even number of rows and
  global batch size two, put an image and a text-only example in the same
  batch, disable trajectory capture and compare the exported factors and
  global losses with a direct run of the same job.
- GLiDE-27B readout and FFN LoRA with one real NCCL rank reproduced both
  saved step tensors and final exports byte for byte against existing
  single-worker controls.
- GLiDE-27B NF4 QLoRA with four training examples, two held-out examples,
  global batch two and rank four completed two updates. Held-out NLL was
  1.22545583 versus 1.22545489 for the existing single-worker control.
  The six adapter tensors differed by at most 1.35e-6. This run preceded
  the final startup identity check. These measurements predate the native vision trainer.
- Inkling 2 Mini trained 97 targets for two steps with one real NCCL rank
  and separately with two simulated ranks. Both exports reloaded exactly.
  The two ranks had different local losses and matching reported gradient
  norms of 0.741780 and 1.203884 at the two steps.
- GLiNER2.5 LoRA with two ranks, two examples, batch two and accumulation
  two completed a partial flush. Pausing after one microbatch and resuming
  produced a byte-identical final checkpoint. Both ranks reported the same
  state digest. A DoRA run targeting the first attention query projection
  also completed. The all-heads plus encoder DoRA fixture exceeded the
  existing PEFT admission limit.
- EmbeddingGemma 2 used six retrieval records, logical batch three, microbatch
  one and rank eight. The direct and real one-rank checkpoints were identical.
  Both simulated ranks matched both step losses. Maximum absolute differences
  at step two versus one rank were 2.92e-11 for weights, 1.46e-11 for first
  moments and 8.89e-16 for second moments. Resuming from step one reproduced
  the two-process final training tensor file byte for byte.
- Gemma 4 Q4_0 frozen decoder, rank-four vocabulary LoRA, four updates on
  the two prompts above. For each model, duplicating the Paris example
  produced byte-identical adapter files between one real NCCL rank and
  two simulated ranks. With different examples the exported adapter
  changed, both replicas agreed on all four gradient norms and their final
  weights, and each prompt's NLL decreased. The CUDA finite-difference
  fixture also checked equal loss and both factor gradients for cached
  logits versus direct BF16 projection.

| Gemma 4 | Paris NLL before → after | Tokyo NLL before → after | Cluster smoke status |
| --- | --- | --- | --- |
| 26B-A4B MoE | 1.13543 → 0.97046 | 0.69209 → 0.59706 | Ready for head-only trial |
| E4B | 0.06241 → 0.05367 | 0.07236 → 0.06134 | Ready for head-only trial |
| E2B | 0.15983 → 0.14260 | 0.20154 → 0.17496 | Ready for head-only trial |
| 12B unified | 16.51237 → 15.81902 | 16.52258 → 15.80141 | Ready for head-only trial, see prompt caveat |

The 12B unified model assigns low probability to these particular
continuations. The first Paris target had initial NLL 15.05 in native
BF16 and 14.84 in Transformers on the same BF16 checkpoint. After the
model turn marker in a chat prompt, Transformers predicted the channel
marker (ID 100) first. In a separate single-rank Q4_0 run, NLL for that
marker was about 0.000010 after one update on the plain prompt. Use these
fixtures for synchronization and update checks only. They do not measure
answer quality or establish full decoder parity.

## Follow-up on 2026-12-13

The ReleaseFast build completed all 32 steps. The GB10 runs below used
native CUDA kernels. One-rank runs loaded real NCCL. Two-process runs used
the socket test transport on that same GPU. These measurements cover the GLiDE decision trainers.

| Check | Local result |
| --- | --- |
| GLiDE-27B NF4 QLoRA | Four training examples, global batch two and two updates reduced global train NLL from 1.04533 to 1.03888 and evaluation NLL from 1.23628 to 1.22546. The largest difference from the single-worker reference across six adapter tensors was 1.35e-6 or less. |
| Qwen4 35B-A3B NVFP4 | The two conversations above produced eight supervised tokens. At rank four, four steps and global batch four, one and two processes reached the same reported final training NLL of 3.270694 from 3.358641. Maximum absolute difference across both adapter factors was 1.35e-7 or less. |
| Inkling 2 Mini | Attention and vocabulary training reduced train NLL from 0.681928 to 0.019486 on two examples. Restoring step one reproduced step two's full training state byte for byte. Head-only training also passed export and reload. |
| GLiNER2.5 | The one-rank NCCL path ran. A four-example fixture used batches of two and accumulation two. With deferred reduction the adapter differed from per-submission synchronization by at most 1.69e-6 across 262 tensors. Checkpointing every microbatch matched the original adapter exactly. Both partial flush and mid-window restore reproduced their uninterrupted checkpoints byte for byte. |
| EmbeddingGemma 2 | Step-one resume reproduced the complete step-two tensor file. Both workers rejected a deliberately different, locally checksum-valid checkpoint at the same step. |
| Gemma 4 A4B | The split-prompt trial passed with validation of both Adam moments. Global first-step NLL was 0.913757 on both ranks. Repeating the trial after the final build reproduced the adapter byte for byte. |
| Launcher and failure handling | The probe passed with real one-rank NCCL and two simulated ranks. Missing bootstrap, deliberately different device state and injected asynchronous failure were detected. |

The uncapped vocabulary loss uses the existing sparse cross-entropy CUDA
program with a static precision policy. The capped and uncapped factor
gradients passed finite differences. Offline regeneration matched the
changed loss image byte for byte. CUDA 13.0 disassembly for SM80, SM89 and SM121 matched
the prior seven entry points instruction for instruction. The uncapped
SM121 kernel uses 22 registers and 40 bytes of shared memory. These checks
do not predict multi-GPU throughput.

The full regeneration check matched 35 of 36 standalone images. The
unchanged `lighton_vision.ptx` differed by three unused rotary constant
tables and trailing whitespace. All five vision kernels compiled to
identical instructions on SM80, SM89 and SM121.

## Qwen4 recovery checks on 2026-12-13

On the GB10, the two chat records above yielded eight training tokens.
Two held-out records yielded six evaluation tokens. Rank-four LoRA,
global batch six and five steps exercised batches of 6, 2, 6, 2 and 6.
The following are correctness checks on a small fixture.

- A cold two-process capture published two ordered shards. A warm run
  reused them and produced byte-identical optimizer state. A separate
  one-rank NCCL run also consumed the two-shard cache.
- With separate local scratch directories, workers independently
  recaptured their own conversations and exchanged the shards using
  simulated byte broadcasts. The feature digest, final losses, adapter
  and all training state bytes matched the shared-cache reference.
- Restoring step three reproduced the full step-five SafeTensors state
  and exported adapter byte for byte within each topology. The explicit
  three-step save also matched the periodic checkpoint. Final training
  NLL was 3.223424 from 3.358641. Held-out NLL moved from 0.515415 to
  0.516088. This fixture does not establish a quality improvement.
- Changing the dataset, seed or worker count failed validation. Mutating
  a training feature, evaluation feature or a low bit of a finite optimizer
  tensor was detected before a result was published.
- The collective probe exercised a byte broadcast from each root with an
  unaligned payload larger than 4 MiB. Physical inter-GPU broadcasts and
  cross-host filesystem consistency require a cluster run.

## Native launcher qualification on 2026-12-13

These checks used the Zig launcher on Linux arm64 with one GB10. The
launcher and worker binaries ran with `PATH=/no-interpreters`. NCCL was
loaded as a shared library through the native dynamic loader.

- The one-rank NCCL probe passed SUM, grouped AVG, MAX, byte broadcasts,
  stream ordering and fused AdamW. A Qwen4 restore from step three
  reproduced the reference adapter and step-five training state exactly.
  GLiDE-27B NF4 QLoRA also reproduced the single-worker adapter byte for
  byte after two updates.
- Two launchers on loopback exercised the actual TCP rendezvous and
  worker lifecycle. One GPU hosted the two workers. A test library
  verified that they received identical NCCL bootstrap bytes and simulated
  the tensor transfers. Qwen4 and Inkling 2 reproduced training state,
  Gemma 4 A4B and GLiNER reproduced their adapters, and EmbeddingGemma 2
  reproduced its step-two checkpoint. Injected asynchronous errors stopped
  the workers.
- Two launchers with two lightweight workers each checked global rank
  assignment, scheduler masks, unequal completion times, job mismatch
  before spawn and peer failure. Deadline and signal tests covered both
  startup and active workers.
- The first launcher implementation checked the direct parent inside
  the trainer. The GLiNER and EmbeddingGemma supervised subprocesses have
  an intermediate parent. Moving the parent-death signal to the launcher's
  pre-exec step preserved those trainers' private supervision.

## Two-GPU GLiDE-2B text LoRA on 2026-12-14

**Passed the single-host correctness check.** The rental run at commit
`a0d095d375b617600749fabe6820b35e4049689a` compared one and two physical
RTX A6000 48 GB GPUs on one host. Both runs used the same native
`cuda-train-launch` and `train-glide` binaries (Zig 0.17.0, ReleaseFast),
driver 580.105.08, CUDA toolkit 12.8.93 and NCCL 2.26.2+cuda12.8.

The host reported an NV4 link. NCCL logged two distinct devices and
bidirectional P2P/CUMEM channels. Both ranks passed SUM, grouped AVG, MAX,
byte broadcast, stream ordering and fused AdamW checks. Host monitoring
observed 4,340 MiB in use on each GPU simultaneously during training.

### Reproduction settings

- Use `fastino/GLiDE-2B` at `00f122c120cdeed82284106cb77d9bab5a50ad16`.
  Both the model shard and readout matched the [recorded SHA-256
  values](../scripts/glide/cuda-l4-2026-11-14.json).
- Use [24 routing tickets](../testdata/finetune/glide/routing_train.jsonl)
  and [12 held-out tickets](../testdata/finetune/glide/routing_eval.jsonl).
  Set decision LoRA rank 4, alpha 3, learning rate 0.001, 16 epochs,
  global batch 8 and `capture_trajectory=false`.
- Launch with `--gpus 1`, then `--gpus 2`. Change only `output_dir` in
  the job JSON. The local batch drops from eight to four per worker.

| Metric | One GPU | Two GPUs |
| --- | ---: | ---: |
| Optimizer updates | 48 | 48 |
| Final global train NLL | 0.48066839 | 0.48067319 |
| Final evaluation NLL | 0.53101926 | 0.53102227 |
| Correct, train | 20/24 | 20/24 |
| Correct, held out | 10/12 | 10/12 |
| Launch through exit | 19.32 s | 28.07 s |
| Approximate model load | 14.6 s | 25.4 s |

All 48 step losses were finite. The largest absolute difference was
4.0571e-6 at step 46, below the provisional 0.001 loss threshold.
Both jobs exited successfully and published one rank-zero export. All
six FP32 factors had matching names and shapes and contained finite values.

| Final projection | Max absolute A difference | Max absolute B difference |
| --- | ---: | ---: |
| `down_proj` | 9.07e-5 | 8.28e-6 |
| `gate_proj` | 1.44e-5 | 1.36e-4 |
| `up_proj` | 1.76e-5 | 3.64773e-4 |

The two-GPU launch took 8.75 seconds longer overall. Loading dominated both
runs. These timings do not establish steady-state throughput scaling.
Cross-host networking and filesystem visibility, larger world sizes,
GLiDE vision LoRA and GLiDE QLoRA still need physical multi-GPU tests.

### 600-update follow-up

The same A6000 host, binaries, model and routing data were used for paired
60- and 600-update runs. Global batch 8 used 20 and 200 epochs. Global
batch 24 used 60 and 600 epochs. Compare GPU counts within each batch size.
All launches exited successfully, produced finite losses and adapter
values, and published one adapter and report per job.

| Global batch | Paired comparisons | Estimated ms/update, 1 → 2 GPUs | Loop speedup | Wall seconds, 1 → 2 GPUs | Load seconds, 1 → 2 GPUs |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 4 | 1.6130 → 1.4306 | 1.128× | 20.053 → 28.770 | 16.264 → 24.960 |
| 24 | 1 | 2.3889 → 1.7648 | 1.354× | 20.687 → 29.396 | 16.209 → 25.489 |

Wall and load times cover the long jobs, using the slowest rank for load.
Batch 8 reports medians. Its estimated loop speedup ranged from 1.125× to
1.134× across pairs. Two GPUs saved about 0.11 s over 600 updates but added
8.72 s to wall time. The difference in median load time alone was 8.70 s.
Batch 24 was exploratory.

**Timing method.** The LoRA trainer returns through `trainAdapters` before
the readout path records `ANTFLY_GLIDE_TRAIN_TIMING`. The experiment used
filesystem birth timestamps from rank-zero staging directory creation to
adapter file creation. Subtracting the 60-step interval from the 600-step
interval and dividing by 540 estimates the incremental time per update.
This assumes that scoring, state agreement and snapshot preparation costs
are approximately fixed. The full loop lasted about a second. Sustained
scaling, the cause of the upload delay and the time spent in NCCL remain
unmeasured.

**Numerical comparison.** At both batch sizes the reported 600-step
comparisons ended at 24/24 train and 11/12 held-out correct on both
topologies. Each GPU count produced a single repeatable adapter digest
across its four long batch-8 runs.

| Global batch | Comparison | Steps with absolute NLL gap > 0.001 | Largest step gap | Final eval NLL, 1 → 2 GPUs |
| ---: | --- | ---: | --- | ---: |
| 8 | Pair 4 | 21 | 0.006606 at step 96 | 0.180019 → 0.180041 |
| 24 | Pair 5 | 0 | 0.00001096 at step 43 | 0.307412 → 0.307151 |

All batch-8 threshold crossings occurred between steps 75 and 111. The
0.001 threshold was diagnostic for these independently evolving trajectories.
Across the three effective LoRA updates `(3/4) B @ A` in both comparisons,
relative L2 differences were below 0.2% and cosines exceeded 0.999998.
The measurements do not isolate the cause of the temporary divergence.

At batch 24, held-out NLL rose from about 0.194 after 60 updates to about
0.307 after 600 on both topologies while training loss fell. Use a larger
validation split to evaluate early stopping before drawing quality conclusions.

## Two-GPU Inkling 2 Mini QLoRA on 2026-12-14

The rental run used the same commit, RTX A6000 pair and software stack as
[GLiDE-2B](#two-gpu-glide-2b-text-lora-on-2026-12-14). The unmodified native
trainer loaded the [packed Inkling 2 Mini checkpoint](../CUDA.md#inkling-2-mini-on-nvidia-gb10)
at `7a67ae2314b44ef05c87fd1d4d311c58aaeb18f6` on each SM86 GPU. NCCL
reported bidirectional P2P/CUMEM channels on distinct devices. The runs
used `--targets all --arithmetic fast --rank 4 --seed 7 --learning-rate 0.001`.
All 48 decoder visits participated in training. The 97 targets cover
attention and the vocabulary head. Experts and routers stayed frozen.

### Parity and exact continuation

- **Repeated inputs.** For eight updates, one rank cycled through A, B, C, D
  and two ranks through A, A, B, B, C, C, D, D. All 194 exported factors and
  nine numerical state buffers matched bit for bit. The state metadata
  binds the dataset and world size, so the full state files differed.
  The largest absolute step-loss difference was 6.209e-10. Two ranks
  reduce the reported loss in FP32. This check exercises identical gradients.
- **Distinct inputs.** Two ranks processed 16 training chats three times
  in 24 updates. All 194 factors changed between steps 10 and 24.
  On six held-out chats, supervised-token NLL went from 0.156931 to
  1.507056 at step 10 and 0.006074 at step 24. The step-11 gradient norm
  reached 36.449. The small split and swings limit quality conclusions.
- **Resume.** Save with `--steps 10 --save-state`. In a fresh output
  directory use `--steps 24 --resume-state PARTIAL/training_state.safetensors
  --save-state` with the same two ranks, data and settings. The 14 new
  updates reproduced the uninterrupted loss suffix exactly. The final
  `adapter_model.safetensors` and `training_state.safetensors` files were
  byte-identical to the uninterrupted exports. Adapter reload passed.

### Conversation throughput

Each worker processed one 374-input-token conversation per update. Both
jobs processed 40 conversations with the checkpoint mapping retained.
The native `step_seconds` timer includes gradient averaging, AdamW and
stream synchronization. It excludes scalar loss reduction and logging.
The warmed means exclude the first three updates per job.

| GPUs | Total updates | Warm mean s/update | Chats/s | Input tokens/s | Launch through exit |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 40 | 1.15470 | 0.866 | 323.893 | 72.236 s |
| 2 | 20 | 1.15722 | 1.728 | 646.379 | 48.762 s |

Warmed throughput rose 1.996× (99.8% weak-scaling efficiency). End-to-end
speedup was 1.481×. Doubling the global batch halved the optimizer update
count. Each topology ran once with two alternating prompts. Fixed-batch
scaling, sustained scaling and multi-host training remain unmeasured.

Two-update runs on two GPUs also passed save and exact reload at 1,023
and 2,046 actual input tokens. Rank-zero tracked allocations peaked at
22.322 and 27.139 GiB respectively. Sampled device usage reached 28,394 MiB
per GPU on the longer run.

### Unequal gradients and FineTome training

The follow-up used the same binaries and hardware with `--max-tokens 512`
and `--save-state`. All seven launches produced finite tensors and passed
exact adapter reload.

**Gradient averaging.** From the same seed at learning rate 0.0003, run
two single-GPU jobs on X,A and X,B and a two-GPU job on X,X,A,B for two
updates each. X has the longest reply and gives every job the same first
update. A and B supervise 10 and 35 tokens. The second distributed loss
was 1.63741827, within 8.18e-8 of the equal conversation mean. Weighting
by token count would give 1.61009518.

For each of attention, head A and head B, let `ma, va` and `mb, vb` be the
two single-GPU jobs' final Adam moments. Compute the expected distributed
moments in FP64 using the optimizer's FP32 betas. The shared first update
cancels in the difference of first moments. The correction below accounts
for averaging gradients before squaring.

```text
m = (ma + mb) / 2
v = (va + vb) / 2 - (1 - beta2) * ((ma - mb) / (2 * (1 - beta1)))^2
```

Maximum relative L2 errors were 4.91e-8 for first moments and 1.46e-7
for second moments. Using either rank alone, token weighting, or averaging
uncorrected second moments gave relative errors above 0.44 in every group.

**Checkpoint selection.** Sample 80 training and 32 validation chats from
`mlabonne/FineTome-100k` at `c2343c1372ff31f51aa21248db18bffa3193efdb`.
The rental report's `sample.py` and split hashes identify the exact rows.
Each fresh run used seed 7 and the same 40 length-matched pairs. The
full-split NLLs below weight supervised tokens. Each update weights the
two conversations equally.

| Learning rate | Step | Train NLL | Validation NLL | p95 total gradient norm |
| --- | ---: | ---: | ---: | ---: |
| Initial | 0 | 0.928023 | 0.858803 | — |
| 0.0001 | 40 | 0.670046 | 0.626358 | 1.090 |
| 0.0003 | 40 | 0.620949 | 0.614823 | 0.943 |
| 0.001 | 40 | 0.579703 | 0.611372 | 1.323 |
| 0.0003 resumed | 200 | 0.146579 | 1.300558 | 3.566 |

The prespecified rule chose the lowest rate within 1% of the minimum
validation NLL, selecting 0.0003 at step 40. Restoring that checkpoint
reproduced both split scores exactly. The last row covers 160 new updates.
Training NLL continued to fall while validation NLL more than doubled,
consistent with overfitting. No scores were collected between steps 40
and 200. The validation split also served for selection, leaving independent
test performance unknown.

**Timing.** The selected one-epoch launch spent 43.686 of 208.337 seconds
inside the update timer. The continuation spent 175.782 of 342.110 seconds
there and averaged 1.822 chats/s over 157 warmed updates. The remaining
time includes loading, hashing, full-split scoring, export and reload
checks. No single-GPU FineTome throughput baseline was collected.

GPU 0 reported software thermal limiting in 96.2% of warmed continuation
samples and GPU 1 in none. The median matched step time rose 0.72% from
epoch one to five. The measurements do not isolate a thermal effect.
