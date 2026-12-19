# Gemma 4 Q8_0 CPU reference comparison

**No measured recovery benefit.** Ordinary PTQ increased held-out NLL by
0.0001083, below the predeclared absolute tolerance of 0.01. QAT reduced
GGUF NLL by 0.0000260 relative to PTQ. All four exports missed all four
held-out labels. This is an integration test on synthetic data. It cannot
establish instruction-following quality, speedup or statistical significance.

## Reproduction

Use [the smoke commands](gemma4-qat.md#reproduce-the-small-comparison) with
the pinned Nix `zig_0_17` from nixpkgs
`d06d3fa9b871a8a9ef154cfd0076abaf81c00806`. This measurement used Zig 0.17.0
Debug on Linux aarch64 with CUDA and Metal disabled. The worktree started from
`f48d42e9b3`. The test generates a one-layer, 32-wide, 64-token vocabulary
Gemma 4 text model with seed 7, a deterministic bootstrap adapter and four
training and four distinct held-out token sequences. The training seed was
42. Both runs used rank 2, alpha 3, AdamW, constant rate 0.005, norm limit 1,
12 updates of two consecutive microbatches and identical data order.

Only `model.layers.0.mlp.down_proj.weight` (32 × 64) was quantized, stored as
`blk.0.ffn_down.weight` in both GGUF files. The remaining tensors were FP32.
The QAT run started after the first update, with 11 active updates and 22
simulated projections. The matched workflow inspected both layouts and
scored the floating-point and GGUF artifacts in separate native sessions.

| Training | Reloaded file | NLL | Top-1 | Bytes | ms/example | Examples/s | Train s | Peak RSS MiB |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Ordinary | FP32 | 4.04455663 | 0/4 | 47,338 | 3.209 | 311.7 | 0.2549 | 28.64 |
| Ordinary | Q8_0 | 4.04466489 | 0/4 | 41,376 | 3.151 | 317.4 | 0.2549 | 28.64 |
| QAT | FP32 | 4.04455564 | 0/4 | 47,338 | 3.258 | 306.9 | 0.2558 | 30.55 |
| QAT | Q8_0 | 4.04463888 | 0/4 | 41,376 | 3.094 | 323.2 | 0.2558 | 30.55 |

Timing covers one pass per artifact, including teacher-forced scoring and
readback, excluding session load. The optimizer loop cost 0.38% more in the
QAT sample. Training seconds and process high-water RSS are shared by each
pair of exports. Both runs used the same process, ordinary first, so later
RSS includes earlier peaks. The short Debug timings are diagnostics.

The simulated and reloaded Q8_0 NLL differed by 1.46e-7 for ordinary training
and 6.76e-8 for QAT. The reference packer reproduced the selected GGUF bytes
exactly from the frozen base and each saved adapter. Resuming QAT after two
updates produced identical final adapter, state and GGUF bytes. An incompatible
start step was rejected. The focused suite passed 40 tests. CUDA and Metal
training and reload were not exercised.

## Standalone CLI checks

On the same Linux ARM64 host the full Debug CLI failed to link with
`fixup value out of range`. The stripped ReleaseSmall build succeeded with a
compiler memory diagnostic (11.87 GB peak against a 7 GiB declaration).
Running each recipe in a separate CLI process reproduced the four artifact
digests and NLLs below, as well as exact continuation. Ordinary and QAT
training took 24.9 and 27.0 ms respectively, an 8.5% difference in one
short sample. Neither timing comparison is a production estimate.

An additional two-layer synthetic checkpoint mixed FP16 and BF16 inputs.
Selecting both MLP down projections produced eight simulations over three
updates with accumulation two and start step one. The reloaded GGUF NLL
differed from simulation by 2.07e-7.

## SHA-256

| Artifact | Digest |
|---|---|
| Base weights | `51fea4a23f2dca6645ea2ea23a1c2f9dc56ec7562df702c66c3472c018fe2a8e` |
| Initial adapter | `d2e18e48f7407543f28ad2ad083e1d07e552f1690ec33fb06bc7fa459bfa5a68` |
| Ordinary FP32 | `8d2f94841a52ac07361ab86c47c9d44a4051a8723db401f643d84ebe506a0eae` |
| Ordinary Q8_0 | `32cf83b1599dea324d394a272407b8c01f94849c72818221442bc0e1d4d00b22` |
| QAT FP32 | `a36f4c94db87c70901929921a6f5601382bac0b2eeda278afcd8bbf2e78cdf61` |
| QAT Q8_0 | `b7794b2d0f7974329b6201803a559cb84eeb947580b3bbbe346fd024f42d4929` |
| QAT adapter | `440ea5f85e148c38784664fce646ae320ab327b0db27419c3e3f0b15e0885764` |

Generated recipes, prepared inputs and optimizer metadata include local paths.
Their hashes can differ when replayed in another directory.

