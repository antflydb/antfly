# Parakeet runtime

How the NVIDIA Parakeet transcriber (FastConformer encoder with a CTC or TDT
head) runs natively and in WebAssembly, its precision variants, and how it
compares with Whisper small. Measurements are from a 4-vCPU Intel Xeon
(AVX-512) cloud container with a stripped ReleaseFast build from Nix Zig
0.17.0, as of 2026-12-07.

## Server transcription

Install the checkpoint under `models/transcribers/<owner>/<name>` with its
configuration, tokenizer, and a single safetensors or GGUF weight file. Use the
model name in `/ai/v1/dictate`, document audio reads, or
`/ai/v1/transcription/sessions`. Startup preload and model-instance management
use the same native CPU, CUDA, and Metal model loader.

Sessions use voice activity detection and re-decode the open segment for
partial results. Final results carry audio-window timing and estimated word
spans. Parakeet uses the checkpoint's language coverage and omits the response
language. Forced language and transcript conditioning are unsupported. HTTP/2
supports incremental upload and events on `/stream`. With HTTP/1.1, use
`/audio` appends for live partials.

## Models and layout

Two Hugging Face `transformers` checkpoints are supported as downloaded:

- `nvidia/parakeet-tdt-0.6b-v3`: multilingual, TDT head (an LSTM prediction
  network and a joint network that predicts a token and a frame duration),
  8,192-piece vocabulary, 128 mel bins.
- `nvidia/parakeet-ctc-0.6b`: English, CTC head, 1,024-piece vocabulary, 80
  mel bins.

The same code serves both. `src/models/parakeet.zig` parses `config.json`,
`processor_config.json` and `tokenizer.json`; `src/pipelines/parakeet_features.zig`
computes the log-mel features (pre-emphasis, centered STFT, Slaney filterbank,
per-bin normalization); `src/architectures/parakeet.zig` runs the encoder and
the greedy CTC or TDT decode through `ComputeBackend` operations only, so the
native CPU, CUDA, Metal and WASM backends share it. The native CLI retains the
folded depthwise weights for subsequent transcriptions.

Self-attention runs through `ComputeBackend.relativeShiftAttention`, a
Transformer-XL relative-position attention op. The native backend implements
it with `linalg.relativeShiftAttentionHost`, which splits the work into
(head, 32-query block) items. Each item runs two small GEMMs (content and
position scores), the relative shift as an offset add, a row softmax, and a
GEMM with `v`. WASM uses dense attention with a host-shifted additive
position bias. CUDA and Metal use batched device GEMMs for the content and
position products. A shared generated row kernel reads the relative offset
directly, scales and adds the two scores, and runs softmax. Metal uses MPS
batched GEMMs. Both GPU backends prepare up to 384 encoder frames of
projected relative positions during load and keep the bank resident across
requests within a 96 MiB limit. The Metal TDT encoder transfers its output
once to the native token-by-token decoder.

Use one batched attention pass when the three dense score banks fit within
80 MiB. Larger sequences use 256-query tiles and up to 512 keys per tile. Key tiles publish per-row log
normalizers. A shared device kernel merges their contexts with a stable
online softmax. The largest score allocation is proportional to
`heads × queries_per_tile × (queries_per_tile + keys_per_tile - 1)`.
Metal completes each key tile before encoding the next when key tiling is
active, so a command buffer cannot retain the entire sequence's scores.

## GPU execution

Pass `--backend cuda` or `--backend metal` to `transcribe` with the
corresponding backend compiled in. The default remains `native`.
`--profile-sections` includes detailed encoder timings on GPU and introduces
synchronization after the profiled operations. Leave it disabled when
measuring transcription throughput. The CLI reports wall time from in-memory
audio bytes through transcription as `timing_ms.transcription`.

`zig/pkg/inference/scripts/parakeet_benchmark.py` runs Antfly or PyTorch on
the same LibriSpeech Parquet file. Use the same checkpoint revision,
precision and device for both runs. The script synchronizes GPU work and
reports per-clip latency, aggregate real-time factor and WER. Its default
PyTorch baseline uses eager generation. The optional `--compile` path uses
fixed 30-second inputs for full-graph capture. Use `--join-seconds 60` to
exercise long sequences with the same joined utterances, 250 ms gaps and
reference text on both engines. Use `--join-seconds 80` to exercise online
key tiling on the 0.6B checkpoints.

## Native CPU execution

- Linear weights are rearranged once into the panel GEMM's 64-column groups
  (`linalg.prepackColumns`, f32 and F16) and reused by every call. F16 groups
  stay F16 and are widened 16 lanes at a time inside the kernel. The
  checkpoint rows of each packed matrix are clean pages of a read-only file
  mapping. They are released as soon as that matrix is packed
  (`NativeCompute.prepack_release_mapping`), so the weights are never
  resident twice; any later reader faults them back from the file.
- Q4_0 and Q8_0 tensors load as GGUF storage alone. They skip both the dense
  f32 copy and the native prepared copy, and the panel GEMM decodes their
  rows directly with f32 activations.
- Each residual add and the layer norm that follows it run as one fused,
  row-threaded `addLayerNormSum`. SiLU and scalar multiplies are threaded
  over 4,096-element chunks.
- The convolution module's depthwise conv runs on time-major rows through the
  threaded `depthwiseCausalConv1d`.
- The mel filterbank projection only visits each filter's nonzero bins.
- Relative-position projections (`relative_k_proj` over the `2T-1`
  sinusoidal positions) depend only on the frame count. For `T` frames they
  are the centre rows of the projection for any longer input, so the native
  model keeps one projection per layer for the longest input seen and slices
  it. The cache is capped at 256 MiB; 30 s chunks need about 74 MB at
  f32. This removes about 8% of the encoder's linear FLOPs.
- The panel GEMM broadcasts A straight from its rows instead of packing each
  `mr`-row tile. Results are bit-identical. At 368 rows the f32 kernel runs
  at about 520 GFLOP/s on four cores, against 470 when packing.
- Model load runs 2 s of silence through the model, so the prepacking happens
  before the first request.

| Weights | Peak memory (TDT) |
| --- | ---: |
| f32 | 2.6 GB |
| F16 | 1.4 GB |
| Q4_0 | 0.6 GB |

Peak and serving memory are now the same. Before the checkpoint rows were
released, f32 peaked at 4.9 GB and F16 at 2.5 GB: 2.4 and 1.2 GB of that were
clean file pages duplicating the prepacked matrices.

## Precision variants

`f32` is the checkpoint's `model.safetensors`. Reduced precisions are GGUF
files written next to it, keeping the Hugging Face tensor names:

```bash
antfly-inference-dev quantize <model-dir> --target gguf --format f16    # model.F16.gguf
antfly-inference-dev quantize <model-dir> --target gguf --format q4_0   # model.Q4_0.gguf
antfly-inference-dev transcribe <model-dir> a.wav b.wav --precision 32|16|q4
```

The export keeps biases, norms, positions, convolution kernels and the
decoder embedding dense. For 4-bit formats the CTC head, the TDT prediction
and joint networks and the encoder projector stay at q8_0; encoder matrices
take the requested format (Q4_K only where the input width is a multiple of
256). Exports take about 35 s.

| Model | f32 | F16 | Q4_0 |
| --- | ---: | ---: | ---: |
| TDT 0.6B v3 | 2.51 GB | 1.28 GB | 399 MB |
| CTC 0.6B | 2.44 GB | 1.22 GB | 347 MB |

## WebAssembly

The wasm API (`src/web/parakeet_api.zig`, exports in
`src/web/exports_parakeet.zig`) creates a model from its JSON files and then
takes one tensor at a time, so `web/runtime/parakeet-session.js` streams
weights from a byte-range reader and peak memory is the model plus one
tensor. While a model loads, `src/web/weight_pool.zig` packs weight payloads
into 64 MiB blocks: the wasm allocator rounds each large allocation plus its
header up to a power of two, so the encoder's power-of-two matrices would
otherwise take twice their size. Audio is transcribed in equal chunks of at
most 20 s, which bounds the subsampling activations (128 MB per 30 s of audio
before rounding).

| Weights | Module | Peak memory | Load |
| --- | --- | ---: | ---: |
| Q4_0 | wasm32 | 0.8 GB | 0.7 s |
| F16 | wasm32 | 1.8 GB | 2.2 s |
| F32 | wasm64 (Node 24) | 3.8 GB | 5.1 s |

F32 exceeds the 2 GiB wasm32 limit. Node 22 cannot compile the wasm64 module.

## Comparison with Whisper small

73 LibriSpeech clean utterances (481 s, the longest 29.4 s) from the
`hf-internal-testing/librispeech_asr_dummy` set. WER uses the Whisper English
text normalizer on both reference and hypothesis. RTF is compute time
(features, encoder and decode, excluding model load) over audio time.

| Runtime | Model | Weights | WER | RTF |
| --- | --- | --- | ---: | ---: |
| Native CPU | Parakeet TDT 0.6B v3 | f32 | 3.34% | 0.089 |
| | | F16 | 3.34% | 0.088 |
| | | Q4_0 | 3.08% | 0.101 |
| | Parakeet CTC 0.6B | f32 | 2.57% | 0.079 |
| | | F16 | 2.57% | 0.078 |
| | | Q4_0 | 3.08% | 0.079 |
| | Whisper small | f32 | 6.07% | 1.08 |
| WebAssembly (one thread) | Parakeet TDT 0.6B v3 | f32 | 3.42% | 1.44 |
| | | F16 | 3.42% | 1.58 |
| | | Q4_0 | 3.25% | 1.58 |

- Native f32 transcripts are identical to Hugging Face `transformers` (PyTorch
  CPU, four threads) on all 73 utterances for both checkpoints.
- Encoder plus decode time, excluding features, measured back to back on the
  same machine:

  | Model | PyTorch f32 | Native f32 | Native F16 | Native Q4_0 |
  | --- | ---: | ---: | ---: | ---: |
  | TDT 0.6B v3 | 46.9 s | 41.7 s | 40.9 s | 47.5 s |
  | CTC 0.6B | 35.5 s | 37.1 s | 36.3 s | 36.9 s |

  The first clip is excluded on both sides, since it holds PyTorch's
  warm-up. This VM's speed drifts by up to 40% over minutes, so only runs
  made back to back are compared. Absolute times here come from a slow
  phase; in a fast phase CTC f32 took 25.5 s natively against 23.8 s for
  PyTorch. Across three alternating rounds, native CTC f32 was 6-10%
  slower than PyTorch, and TDT f32 6-11% faster. HF's TDT decode loop runs
  in Python.

  Per clip, native CTC is faster on short inputs (under 40 encoder frames),
  even at 40-70 frames, and 15-20% slower above 150 frames. Single-threaded,
  the panel GEMM matches MKL at 100-368 rows (about 125 GFLOP/s each in the
  same phase). On four cores MKL keeps 10-20% ahead at 100-230 rows. Deeper
  k blocks, narrower column blocks, taller register tiles, and software
  prefetch of the next weight block did not narrow this.
- Wasm transcripts match native ones on 71 to 72 of 73 utterances; the 20 s
  chunking splits the longer clips, costing about one word.
- Whisper small runs one file per process, so each clip pays the model load
  and first-use weight preparation, and Whisper always encodes a padded 30 s
  window. Parakeet runs warm after its first clip. Whisper's RTF is therefore
  an upper bound, but its WER is not affected.
- Natively, F16 is slightly faster than f32 because it streams half the
  weight bytes. Q4_0 matches f32 on CTC and is 2-6% slower on TDT in
  alternating runs (the table's 47.5 s Q4_0 TDT run landed in a slower
  phase: its attention core and depthwise conv, which don't read Q4_0
  weights, slowed by the same 12-15%). Q4_0 rows are decoded per call into
  column panels instead of prepacked. Prepacking them as f32 or F16 would
  cost the 2.4 or 1.2 GB that Q4_0 exists to avoid. Q4_0 CTC moved
  from 2.91% to 3.08% WER (two words): its linears now use f32 activations
  over decoded Q4_0 rows instead of the previous quantized-activation kernel.
  The WebAssembly rows were measured before these native changes. In wasm the
  three precisions run at about the same speed.

Encoder time on the 29 s clip (native f32, 368 encoder frames, slow phase):
1.99 s in total, of which feed-forward is 0.92 s, attention 0.60 s,
convolution modules 0.24 s and subsampling 0.23 s. Linears account for 1.33 s
of that. The TDT decode adds 0.17 s: 0.06 s in the joint network and 0.11 s
in the prediction network. The `transcribe` JSON reports these sections per file.
