# Model loading and download integrity

Antfly is a generic inference engine. Pull models using Hugging Face repository
references, with an optional format, quantization, or revision:

```sh
antfly inference pull Qwen/Qwen3-Embedding-0.6B-GGUF
antfly inference pull Qwen/Qwen3-Embedding-0.6B:safetensors
antfly inference pull BAAI/bge-m3@main
antfly inference pull BAAI/bge-m3:onnx@main
```

Pull requires `owner/model` (optionally prefixed with `hf:`) and does not accept
short model aliases. Qwen shortcuts such as `qwen3-embedding` and `qwen3-vl-2b`
are no longer expanded by runtime lookup or chat either. Explicit pinned bundle variants remain
available for reproducing qualification runs, but they are not required to serve
a model. Local chat shortcuts are separate from the pull interface.

Serving checks the selected artifact route: required files and tensors, tensor
formats, graph validity, model role, and backend support. An unrecognized
architecture is attempted by default; the loader reports unsupported operations
or architectures when it cannot construct a session. Known invalid or unsafe
runtime paths remain rejected. Qualification catalogs and exact model receipts
are not serving allowlists.

Managed download receipts record which files belong to a completed transaction.
They prevent partially downloaded or mixed bundles from being published as
ready. Expected hashes detect corruption or substitution relative to a trusted
reference; immutable revisions also make debugging and benchmarks reproducible.
A receipt is neither a model certification nor proof of numerical quality,
performance, or compatibility with every backend. Local, unmanaged models can
be loaded without a receipt and undergo the same artifact checks.

Qualification reports describe evidence for particular artifacts, hardware,
and runtime versions. They do not prevent other models or quantizations from
using an implemented runtime.

## Native generation support and performance matrix

| Checkpoint and inputs | CUDA on Glowworm GB10 | Single-Mac Metal | Multi-Mac Metal over Tailscale | Q4 and llama.cpp comparison |
|---|---|---|---|---|
| Gemma 4 26B-A4B IT, text, image and video | Native generation measured across all three inputs. At 3,750+512 the packaged exact routed projections matched all native control IDs across three trials. Median prefill fell from 6.463 to 4.956 s. llama.cpp took 1.203 s. Native decode and process time were 13.445 and 21.675 s versus 7.222 and 11.652 s for llama.cpp. | All three inputs measured. With clipped prefill on the local M4 Max, native finished the 512-token video sooner in 2/3 pairs. llama.cpp won all nine local invoice pairs. On Stinkbug the compact BF16 projector candidate finished the 16-token invoice in 3.321 s versus 3.577 s (median, 2/3 wins). llama.cpp won the other five visual process medians. | On the 3,750-token Wolfspider/Stinkbug 29:1 text split, native decode with clipped prefill won 2/3 pairs at each of 16, 128 and 512 outputs. llama.cpp won end-to-end in all nine pairs. On the inverted 1:29 split, host KV reproduced 128/128 placement-matched llama.cpp IDs at 3,750 prompt tokens. Device KV matched the first 17. Distributed image and video completed at 16, 128 and 512 output tokens on Stinkbug/Wolfspider. All six full token sequences matched single-Metal Antfly, and every expanded prompt matched llama.cpp. Fixed-length greedy outputs first differed at invoice token 14 and video token 3. The longer native runs were slower. A streamed one-layer prefix on 16 GiB Spiderbeetle and a resident Wolfspider suffix reproduced the single-Metal outputs for invoice and video at 16, 128 and 512 tokens. | Same Google QAT Q4_0 artifact on both engines. [Placements and per-launch evidence](scripts/gemma4/qualification/a4b-q4-metal-gb10-20261203.md) |
| DiffusionGemma 26B-A4B IT, text, image and video | All 30 BF16 layers executed on Glowworm. The packed first pass matched 178/256 argmax positions against Transformers CPU (relative L2 0.250) and 159/256 against Transformers CUDA (0.261), above the 0.03 limit. Native request emitted two 256-token blocks and verified the first commit across all layer caches. Default-refinement chat answered Paris at EOS and generated a coherent 512-token LSM explanation in two blocks over 36 passes (477.047 s loaded with compact uploads, all 512 IDs identical to the 1,547.752 s run). Compact BF16 uploads cut the two-pass Paris median to 22.323 s from 44.701 s. A subsequent packed expert projection measured 19.291 s versus 22.880 s and preserved every frozen first-pass logit. The default-budget CUDA development CLI streamed Paris and the two-block LSM response. Invoice image embedding relative L2 was 0.085166. The image-conditioned first pass matched 256/256 argmax IDs with full-logit L2 0.353282. Forward/reverse video frame embeddings measured 0.111078 (target 0.03). The development CLI read invoice 12345 with 287/287 matching prompt IDs. The development CLI also named all four colors in both clip orders with 307/307 matching prompt IDs each (71.520 / 53.873 s total). The production CUDA CLI streamed the 512-token LSM response in 36 passes, reproduced all 512 IDs and reached its first commit at 306.360 s (521.985 s total). Through the same production binary, the invoice and forward/reverse videos returned the correct answers in 39.351 / 50.741 / 49.680 s. All three reproduced the development CLI prompt and output IDs. An experimental resident-bank CLI reduced two-block loaded latency from 399.090 to 73.405 s in one pair. With fused expert reduction and device sampling, experimental loaded two-block latency measured 42.754 s versus 67.314 s for the resident control. Both emitted the same 512 IDs. Across the three media requests the earlier resident-bank trial’s sampled GPU allocation reached 56,143–56,437 MiB. The public HTTP handler rejected the vision projector in the tested build. Text-only CUDA HTTP admission requested 113,716,881,216 backend bytes against an 80 GiB limit. HTTP generation and committed streaming remain open. | All 30 BF16 layers ran on M4 Max. Keeping streamed expert weights out of prepared linear slots made bounded retries deterministic in the checkpoint test. First refinement matched 165/256 frozen CPU argmax IDs with relative L2 0.215644 (target 0.03). Native invoice projection produced all 270 rows with relative L2 0.085169. Forward/reverse video frame embeddings measured 0.111078. The development CLI answered Paris. Public Metal CLI generation read invoice 12345 and named all four colors in both video orders. All prompt and output IDs matched public CUDA. The public and development CLIs streamed identical 512-token LSM responses in two blocks over 25 passes. Loaded request latency was 1,530.935 s public and 933.615 s development, versus the pinned diffusion fork median of 494.783 s. The public run reached first visible text at 1,061.212 s with 30.121 GB peak physical footprint. Measured totals for the short cases were 148.398 s for text, 156.640 s for the image and 312.324 / 229.685 s for forward / reversed video. | Unmeasured | Expert-only Q4_0 exceeded the sampled BF16 feed-forward tolerance. The forced two-block run measured 41.237 s to first commit, 83.121 s total and 36.68 GiB peak process RSS (medians). [Reference checks](scripts/gemma4/qualification/diffusiongemma-26b-a4b.md) |
| Qwen4-35B-A3B, text, image and video | Merged CUDA residual-stream and sparse-index operators passed 121 checks on Glowworm. Top-128 mask selection over 65,536 pools measured 979.4 / 92.3 µs, single-block / parallel. Native Q4_0 load was denied at unified-memory admission before the decoder ran. | Wolfspider llama.cpp processed 29 tokens at 285 tokens/s with the custom Q4_0. Full offload later exhausted GPU memory. With 20 GPU layers under concurrent placement testing, all six cells ran at 12–103 prefill and 26–35 decode tokens/s. Wolfspider llama.cpp also answered text, invoice and both 4 fps video orders correctly across three rotations (12/12). Native model and projector execution unverified on all four Macs. | Unmeasured | Custom 34.53 GB Q4_0 verified. Glowworm llama.cpp measured 629–2229 prefill and 69–71 decode tokens/s across the six isolated text workloads. llama.cpp answered text and invoice 3/3 each. Forward/reverse video passed 6/6 at 4 fps and failed 6/6 at 1 fps with identical color sequences. Native timings remain open. See the [Qwen4 report](scripts/qwen4/qualification.md). |
