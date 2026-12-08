# Qwen4-35B-A3B native qualification

The official checkpoint accepts text, image and video inputs and generates text. Its 35B model activates 3B parameters per token. File sizing also needs to account for the 20B-parameter n-gram embedding table and the optional 2B MTP head. [Pinned Qwen model card](https://huggingface.co/Qwen/Qwen4-35B-A3B/blob/849378c8db0d4537b7c6731738147378729d8920/README.md)

## Operator evidence

Antfly main merged the residual-stream mixer and pooled-key sparse-index CUDA operators in commit `9fefd3debab97bbccc94cc6208772642d051d0ff`. Running the merged PTX and `check_cuda_qwen4.py` on Glowworm independently passed all 121 numerical and buffer checks on SM121. The PR measured 92 µs for parallel selection versus 978 µs for the single-block kernel at 65,536 pools and top-128. At 4,096 pools the single-block kernel took 45 µs versus 57 µs parallel. Both comparisons time one Antfly mask operation. Checkpoint loading, decoder integration, text generation and image/video projection still require native qualification. [Merged PR and timings](https://github.com/antflydb/antfly/pull/1966)

Glowworm repeated the merged timing harness with its checked-in PTX. With 128 pools retained, single-block / parallel selection took 48.4 / 61.0 µs at 4,096 pools, 125.3 / 77.7 µs at 8,192 and 979.4 / 92.3 µs at 65,536. The largest case reproduced the 10.6× operator speedup. Gemma qualification processes and host builds overlapped parts of this run. [All measured mask schedules](gb10-mask-20261204.csv)

## Weight artifacts

The BF16 GGUF header reports `qwen4exp`. The table pins files from ggml-org revision `139730111990ae9f6dee8c4660d15a3b7a127c95`. The publisher reports about 21.9 GB resident for Q4_K_M with llama.cpp's lazy n-gram table reads. Antfly memory use and 16 GiB Spiderbeetle admission require measurement. [Conversion and precision details](https://huggingface.co/ggml-org/Qwen4-35B-A3B-GGUF/blob/139730111990ae9f6dee8c4660d15a3b7a127c95/README.md)

| File | Bytes | Published SHA-256 |
|---|---:|---|
| BF16 GGUF quantization source | 111,092,612,832 | `6d6bad5e4c8287cef7d90342aa75720cd4eb25ea7c6c3e8a5d906d3cec9ddcbc` |
| Q4_K_M GGUF | 36,007,915,136 | `064e8f1ca0dd253ca8e6ee0120824aec43c005163654e69f7f770bf640197dea` |
| BF16 vision projector | 902,822,368 | `1beaf1fe78ba5a6adfbcf3dd58e40997562f015bb1c126253d55fd11f4d186ab` |

Both the 111,092,612,832-byte BF16 decoder and the 902,822,368-byte vision projector downloaded on Glowworm matched the published SHA-256 digests above.

The custom Q4_0 target uses the pinned BF16 source, Q4_0 routed expert matrices, Q5_0 n-gram embeddings and high-precision hyper-connection, SSM gate and PLE convolution tensors. The recipe verifies the input digest, checks output tensor types and computes an output SHA-256 before publication. Use the quantizer and gguf-py from llama.cpp commit `74e7f44650e264c311e777cd894e24f9847dc050`. Glowworm produced `Qwen4-35B-A3B-Antfly-Q4_0.gguf` (34,525,932,960 bytes), SHA-256 `a493082b99701a671ad8945e76487bb9ca1fbc8d975a22eb6551a2378a640cbc`. All 120 expert matrices use Q4_0. The 40 shared-expert gate vectors lost a trailing singleton dimension during conversion. All coefficients in those vectors matched the source byte for byte. [Recipe](prepare_q4_0.py) · [Qwen4-capable llama.cpp revision](https://github.com/ggml-org/llama.cpp/commit/74e7f44650e264c311e777cd894e24f9847dc050)

The row comparison sampled each of the 882 tensors. Relative L2 was 0.08942 for the routed experts, 0.04267 for the n-gram table, 0.10476 for other Q4_0 weights and 0.01882 for the single Q6_K tensor. Samples from all 213 retained BF16 and 324 F32 tensors matched exactly. Generation quality against BF16 remains open. [Weight sampling script](check_quantized_rows.py)

A published Q4_0 decoder is also available from bartowski at revision `beca70cfdea28322e3ed11e224848936fb0ccfc6`. Its 32,171,284,768-byte file has publisher SHA-256 `5e11353aa0d491b399c67f6a27faec40574f33d85c8c6359a3fe1951c541f196`. All measured Q4_0 rates below use the custom 34,525,932,960-byte artifact. Qualify the published file separately if used. [Published Q4_0 artifact](https://huggingface.co/bartowski/Qwen4-35B-A3B-GGUF/blob/beca70cfdea28322e3ed11e224848936fb0ccfc6/Qwen4-35B-A3B-Q4_0.gguf)

## Glowworm llama.cpp text baseline

The pinned CUDA llama-bench loaded the custom file with GPU offload and flash attention. Each cell reports the mean of three trials. Prompt processing and generation were timed independently. The spread on longer prompt runs warrants repeating them alongside Antfly.

| Tokens | Prefill (tokens/s ± SD) | Tokens | Decode (tokens/s ± SD) |
|---:|---:|---:|---:|
| 29 | 629.27 ± 13.12 | 16 | 68.64 ± 0.69 |
| 870 | 1945.73 ± 457.17 | 128 | 71.22 ± 0.03 |
| 3750 | 2229.10 ± 285.90 | 512 | 71.31 ± 0.03 |

## End-to-end performance

All native Qwen4 performance cells are open. Compare the same decoder file and, for visual inputs, the same projector on both engines. Record greedy output correctness, identical expanded prompt IDs, frame count and timestamps alongside timing. Run text prefill at 29, 870 and 3,750 input tokens and generation at 16, 128 and 512 output tokens. Include invoice and chart questions and forward/reverse video clips. Record prefill, first visible text, sustained decode, total latency and peak memory separately for Glowworm CUDA, each admitted Metal placement and Tailscale multi-Mac. Disable speculative MTP on both engines for the initial comparison. Report memory admission failures as placement results.

A native CUDA CLI text request against the custom Q4_0 failed in memory admission before decoder execution. Default preflight imposed a 14 GiB backend limit. With explicit host, backend and combined budgets the generic loader requested 34,525,932,960 host bytes and 77,683,349,160 backend bytes. The resolved unified limit was 104,891,170,816 bytes. These figures are reservations. Peak memory for a native Qwen4 implementation, including lazy n-gram reads, remains unmeasured.

### Glowworm llama.cpp modality checks

Three greedy trials per input used the custom Q4_0 decoder and the verified BF16 projector for visual inputs. The table reports whole-process wall time, including loading and generated reasoning. Text used llama-completion with the Qwen chat format. Image and video used llama-mtmd-cli with its Jinja chat template. Video requested 4 fps in both conditions. [Individual timings and output hashes](gb10-q4-modalities.csv)

| Input | Correct final answers | Median wall time |
|---|---:|---:|
| Text, capital of France | 3/3 | 10.669 s |
| Invoice image, read 12345 | 3/3 | 11.207 s |
| Four-second video, forward / reverse, source 1 fps | 0/3 each | 17.199 / 18.584 s |
| Same video, forward / reverse, source 4 fps | 3/3 each | 11.450 / 12.997 s |

The 1 fps clips yielded “Red, Red, Green, Green” and “Blue, Blue, Yellow, Yellow.” Repeating each decoded frame four times at 4 fps preserved the four-second duration. Per-frame hashes confirmed identical pixels for every repeat. The answers then matched the forward red-yellow-green-blue sequence and its reverse. Include both encodings when qualifying native video.

## Metal placement

Wolfspider and Stinkbug each report 36 GiB unified memory. Wolfspider is the first single-Metal comparator target for the custom Q4_0. Spiderbeetle reports 16 GiB unified memory and had 20 GiB of disk available at inspection. Its available disk space was smaller than the 34.53 GB decoder alone. Wolfspider's llama.cpp Metal run requested full layer offload, F16 KV and flash attention with batch 2,048 and microbatch 512. At 29 prompt tokens it averaged 285.02 tokens/s across three trials. The next prompt warmup failed with a Metal command-buffer out-of-memory error, before generation timing. A distributed Gemma placement used Wolfspider during this window. This establishes a working short prefill with shared GPU memory pressure. Native Qwen4 and distributed Qwen4 rates remain unmeasured. [Individual Wolfspider samples](wolfspider-q4-prefill.csv)

A second full-offload run at batch 256 and microbatch 64 also failed during warmup. With 20 GPU layers at those batch settings, Wolfspider completed all six llama-bench cells. Mean prefill reached 12.37, 49.78 and 102.60 tokens/s at 29, 870 and 3,750 prompt tokens. Mean decode reached 26.33, 31.52 and 34.80 tokens/s at 16, 128 and 512 outputs. The Mac also served a separate Gemma placement during this period. These are shared-host, partial-offload throughput results. [All 18 samples](wolfspider-q4-partial.csv)

Wolfspider's 20-layer llama.cpp placement completed three greedy rotations with the same decoder and BF16 projector as Glowworm. All 12 answers were correct, with identical stdout hashes across repetitions for each fixture. Median whole-process times were 64.198 s for Paris, 160.879 s for invoice 12345, and 86.524 / 80.950 s for the forward and reverse 4 fps videos. A distributed Gemma run shared Wolfspider during the measurements. [Wolfspider output hashes and timings](wolfspider-q4-modalities.csv)
