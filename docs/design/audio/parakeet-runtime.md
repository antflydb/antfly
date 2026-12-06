# Parakeet runtime

How the NVIDIA Parakeet transcriber (FastConformer encoder with a CTC or TDT
head) runs natively and in WebAssembly, its precision variants, and how it
compares with Whisper small. Measurements are from a 4-vCPU Intel Xeon
(AVX-512) cloud container with a stripped ReleaseFast build from Nix Zig
0.17.0, as of 2026-12-06.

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
native CPU backend and the wasm backend share it. Batch norm in each
convolution module is folded into the depthwise kernel at run time.

Self-attention uses the backend's dense attention: the content term is the
ordinary `q k^T`, and the Transformer-XL relative-position term is passed as
its additive bias, computed as one `[T, dh] x [2T-1, dh]^T` product per head
and shifted on the host. Expressing the whole attention with dot-general
primitives instead cost 25 s of a 29.6 s encoder pass on a 29 s clip, because
the native dot-general is a single-threaded reference path.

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
| Native CPU | Parakeet TDT 0.6B v3 | f32 | 3.34% | 0.21 |
| | | F16 | 3.34% | 0.54 |
| | | Q4_0 | 3.08% | 0.33 |
| | Parakeet CTC 0.6B | f32 | 2.57% | 0.19 |
| | | F16 | 2.57% | 0.51 |
| | | Q4_0 | 2.91% | 0.32 |
| | Whisper small | f32 | 6.07% | 1.08 |
| WebAssembly (one thread) | Parakeet TDT 0.6B v3 | f32 | 3.42% | 1.44 |
| | | F16 | 3.42% | 1.58 |
| | | Q4_0 | 3.25% | 1.58 |

- Native f32 transcripts are identical to Hugging Face `transformers` (PyTorch
  CPU, four threads) on all 73 utterances for both checkpoints. PyTorch takes
  41 s of compute for the TDT set against 103 s here.
- Wasm transcripts match native ones on 71 to 72 of 73 utterances; the 20 s
  chunking splits the longer clips, costing about one word.
- Whisper small runs one file per process, so each clip pays the model load
  and first-use weight preparation, and Whisper always encodes a padded 30 s
  window. Parakeet runs warm after its first clip. Whisper's RTF is therefore
  an upper bound, but its WER is not affected.
- F16 and Q4_0 save memory, not time, on this CPU: the native F16 and Q4_0
  multi-row linear kernels are slower than the f32 path for encoder-sized
  inputs. In wasm the three precisions run at about the same speed.

Encoder time on the 29 s clip (native f32, 368 encoder frames): feed-forward
2.3 s, attention 1.1 s, convolution modules 0.6 s, subsampling 0.5 s; the TDT
decode adds 0.4 s. The `transcribe` JSON reports these sections per file.
