# Decider BF16 training on GB10

## Checks after the Decider migration

We compared the CUDA readout and the automatic compact schedule with the
previous compact trainer on the same GB10 and CUDA libraries. Both runs
used BF16 vision LoRA on the final vision MLP output, rank 2, alpha 4,
a learning rate of 0.0001 and hard labels. Seven questions across four
states included text, one image and two images. Batches of three split
a state across updates and left one question in the last batch of each
epoch. Two epochs gave six optimizer updates.

| Checkpoint | Identical tensor files | Largest step NLL difference | Tensor scans | Backward calls | Evaluation NLL before → after |
| --- | ---: | ---: | ---: | ---: | ---: |
| Flash v1.2 | 9/9 | 9.63 × 10⁻¹⁷ | 384 | 96 | 0.000755 → 0.000768 |
| 27B v1.2 | 9/9 | 4.61 × 10⁻¹⁷ | 480 | 96 | 0.000473 → 0.000454 |

The files include initialization, all six step snapshots with gradients,
the exported adapter and evaluation logits. Enabling the 896 MiB frozen
cache on Flash also reproduced all nine files and reduced the scan count
to 326. Both checkpoints answered both evaluation questions correctly
before and after training. This small test measures numerical agreement.
It cannot establish a quality improvement or a throughput change.

The Flash FP32 control kept the same decisions. The CUDA projection
changed the reduction order and step NLL differed by up to 3.74 × 10⁻⁹.
With wide BF16 tapes, both cuDNN attention and native attention matched
all nine files from their respective pre-change controls. They produced
different trajectories from each other. For reproducible comparisons,
match the attention backend and CUDA libraries.
See the [training guide](../../../zig/pkg/inference/scripts/decider/DECIDER.md#images-and-vision-lora)
for current settings. Measurements below predate the upstream migration.

## BF16 chunk-parallel delta training

Compact BF16 decoder training on SM121 defaults to `DeltaTensor` for
D128 scans of at least 64 rows within the 256 MiB workspace cap.
Set `"vision_precision": "bf16"` and `"vision_schedule": "replay"`
in the training job for the earlier trajectory. The generated
schedule belongs to `recurrence.delta_chunk`.
The existing Zig/Tile family renders both scans from a common template
and emits the triangular, pair and gradient kernels into the standalone
training image. The normalization family owns the packed stencil,
activation, L2 and gated RMS boundaries. All nine exports have production
callers. No new production source owner or generated-source reduction
is claimed. The shared causal stencil accepts a typed input.

### Computing the adjoint

For each 64-token chunk let `G` be the inclusive log-decay prefix,
`E[i,j] = exp(G[i] - G[j])` on the lower triangle and `β` the diagonal
update gate. Q includes its head scale. Define

```text
L = strict_lower((K Kᵀ) ⊙ E)
R = lower((Q Kᵀ) ⊙ E)
B = (I + β L)⁻¹ β
Q₀ = exp(G) Q
K₀ = exp(G) K
K₁ = exp(G[last] - G) K
```

The exponential factors scale rows. Four warps per chunk build B and R.
On each 16-row diagonal block, 16 lanes solve independent columns
by FP32 forward substitution. BF16 powers of the strictly lower part
can grow large before cancellation when keys repeat. The former
polynomial evaluation produced an input-gradient relative L2 error
of 46.68 on a 131-row repeated-key layer. Block substitution joins
pairs of 16-row inverses and then the two 32-row inverses.
Padding has zero inputs and zero update gates.

With S the incoming state and H the adjoint of the outgoing state, the
two scans use independent 16-column value stripes. Only the boundary
state depends on the previous chunk in scan order.

```text
U     = B (V - K₀ S)
Y     = Q₀ S + R U
Snext = exp(G[last]) S + K₁ᵀ U

dV    = Bᵀ (Rᵀ dY + K₁ H)
Hprev = exp(G[last]) H + Q₀ᵀ dY - K₀ᵀ dV
```

All chunks then compute the remaining derivatives concurrently.

```text
C       = lower((dY Uᵀ) ⊙ E)
J       = -strict_lower((dV Uᵀ) ⊙ E)
dQ      = exp(G) (dY Sᵀ) + C K
dKread  = -exp(G) (dV Sᵀ) + J K
dKwrite = exp(G[last] - G) (U Hᵀ) + Cᵀ Q + Jᵀ K
dK      = dKread + dKwrite
```

The derivative of each log prefix is the row dot product of Q and dQ
plus that of K and `dKread - dKwrite`. Add the inner product of the
outgoing state and H at the last row, then take the reverse cumulative
sum within the chunk. This keeps cancellation local. For nonzero β,
the row dot product of U and dV divided twice by β gives the update
gate derivative. At a saturated zero sigmoid the projection gradient
is zero. The training epilogue applies both gate derivatives directly.

### Correlated keys and workspace

On a chunk with at least 32 strict-lower entries satisfying
`|β[i] L[i,j]| > 0.375`, both sweeps apply the rank-one updates
directly in FP32. This threshold catches sustained coupling in the
slow-decay fixtures. It is a heuristic. Each value stripe keeps the
same state registers and boundary layout across switches. To reduce
cancellation, the reverse scan uses the equivalent prefix derivative
`dot(Y, dY) - dot(V, dV)` with the low part of Y saved in the unused
B/R plane. The remaining Q/K and gate reductions still run in parallel.

The tape uses five BF16 planes of shape `[chunks, value_heads, 64, 128]`
and a trailing 32-bit flag per chunk and head. B and R share one plane,
U and Y each occupy one and S takes two. At 275 tokens this costs
12.5 MiB plus 640 bytes per 32-head block or 18.75 MiB plus 960 bytes
per 48-head block. The planner charges padded rows even for a one-token
tail. Backward can reconstruct the tape when a checkpoint does not fit.

The workspace limit reserves 20 planes per chunk and head. Sixteen
cover the tape, packed QKV, seed, gate gradient, dV, state adjoints,
pair matrices and Q/K gradients. Three cover packing an FP32 mixed
projection with independent heads. One covers the smaller FP32 buffers
and flags. The z and upstream copies retire before the scan. At 32 heads
the 1,792-row case now falls back to replay. The cache planner also caps
optional checkpoints by the remaining workspace.

### Qualification of the default schedule

The numerical comparison covered all five recurrent derivatives, the
complete layer and an independent FP64 recurrence. Each relative L2 error must
be below 2.5%. The maximum full-layer gradient error at 275 tokens was
0.646% for 32 value heads and 0.624% for 48. Both use 16 key heads.
The largest recurrent gradient difference against FLA at the four
production shapes was 0.549%. At 64, 65 and 131 tokens the largest
error against FP64 was 0.530% on the ordinary fixtures.

The 131-token repeated-key layer now gives 0.684% input-gradient error
and 0.684% decay-gradient error. On identical unit keys at β = 0.8984375
and log decay −0.01, the maximum absolute residual of `(I + β L) B − β I`
was 0.01878 before the precision guard reused that buffer. The largest
gradient error against the sequential FP64 oracle was 1.443% for dQ.
The separate full-layer regressions cover switches in both directions
and a nonempty partial chunk using direct updates.

All 112 required GPU tests, 24 Tile tests and 93 Python tests passed.
Both standalone PTX files reproduced byte for byte. The generated
kernel ownership and Tile Whisper checks also passed.

### Default dispatch and replay controls

The Flash checks below used the ReleaseFast trainer with automatic
selection. The split and four-epoch comparisons explicitly enabled
the same schedule on the cached side. The document pair used automatic
selection on both sides. Step losses, development scores and all tensor
files were identical within each pair.

| Flash fixture | Updates | Cache MiB | Backward calls per run | Tape hits | Identical files |
| --- | ---: | --- | ---: | --- | ---: |
| Split requests | 2 | 0 / 128 | 48 | 38 / 46 | 5 |
| Four epochs | 12 | 0 / 896 | 192 | 0 / 116 | 15 |
| 16 RVL-CDIP pages | 1 | 0 / 896 | 384 | 224 / 384 | 1 |

With tokenwise replay, the split, pair, multi-image
and all-module controls executed zero tensor scans and reproduced all
12 reference losses and 24 tensor files. The schedule changes arithmetic.
For example, the split-request development NLL was 0.00075482 under
automatic selection and 0.00075136 under replay. Both got 2/2 correct.

## End-to-end comparisons before the upstream merge

These single-GB10 measurements used the native CUDA trainer and an
external PyTorch comparison. The mixed jobs ran six updates. The
document jobs used 512 training pages, 128 validation pages, rank
four and 32 updates. Entries give elapsed training time and peak
NVML process memory. Caching trades memory for less recomputation.
These runs used the tokenwise recurrent schedule. Set
`"vision_schedule": "replay"` in a BF16 job to select that schedule.

| Workload | Native zero budget | Native cached | Fused PyTorch | Fused PyTorch checkpointed |
| --- | ---: | ---: | ---: | ---: |
| Flash mixed | 10.65 s / 9.30 GiB | 8.21 s / 14.11 GiB | 10.16 s / 17.35 GiB | 11.68 s / 9.87 GiB |
| 27B mixed | 40.17 s / 50.02 GiB | 32.81 s / 62.70 GiB | 47.28 s / 75.97 GiB | 46.14 s / 51.15 GiB |
| Flash documents, single pass | 124.23 s / 8.08 GiB | 112.09 s / 8.52 GiB | 104.58 s / 10.44 GiB | 134.89 s / 9.04 GiB |
| 27B documents, single pass | 570.62 s / 47.45 GiB | 477.31 s / 49.17 GiB | 490.93 s / 54.04 GiB | 624.63 s / 49.30 GiB |

The uncached Flash mixed run and both Flash document runs took longer
than the fastest PyTorch configuration. The cached 27B run finished
faster on both fixtures. These timings exclude startup. They predate
the current integration and are not a fresh speed comparison.

### Held-out document decisions

| Checkpoint | Base | Readout | Decoder LoRA | Vision LoRA |
| --- | ---: | ---: | ---: | ---: |
| Flash | 302/512 (59.0%) | 364/512 (71.1%) | 364/512 (71.1%) | 352/512 (68.8%) |
| 27B | 277/512 (54.1%) | 358/512 (69.9%) | 348/512 (68.0%) | 326/512 (63.7%) |

These experiments reused a fixed, balanced split. Some classes regressed. For example, four-epoch Flash readout tuning reduced correct form classifications from 27/32 to 14/32. Evaluate the merged model on the deployment distribution before rollout.
