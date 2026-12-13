# Distributed CUDA training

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
| Inkling 2 head or all | One conversation per rank at each optimizer step, cyclically from the dataset. Grouped average of head and optional attention gradients before norm and AdamW. | At least one example per worker. Each conversation has equal weight regardless of supervised length. Steps are global optimizer steps. Token fixtures and trajectory capture are single-process only. Full-training resume binds world size. |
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
- Multi-GPU NCCL traffic, cross-host connectivity, performance and
  filesystem visibility still require physical cluster qualification.
