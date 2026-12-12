# Qwen4-35B-A3B native qualification

The official checkpoint accepts text, image and video inputs and generates text. Its 35B model activates 3B parameters per token. File sizing also needs to account for the 20B-parameter n-gram embedding table and the optional 2B MTP head. [Pinned Qwen model card](https://huggingface.co/Qwen/Qwen4-35B-A3B/blob/849378c8db0d4537b7c6731738147378729d8920/README.md)

## ModelOpt NVFP4 on GB10

The native resident decoder loaded the original 11 RadixArk safetensors shards at revision `b5e5f103d0413640b83981af5b9cb932fd0e6d53`. Each shard matched its published LFS SHA-256. Before the lossless BF16 packing change, device allocations for text weights and four 32 MiB cuBLAS workspaces totaled 44,430,496,540 bytes (41.38 GiB). The Q4_K_M run used 59,432,805,144 bytes (55.35 GiB) for the same allocations. NVFP4 saved 13.97 GiB, or 25.2%. Request cache and graph scratch are separate. [Model artifact](https://huggingface.co/RadixArk/Qwen4-35B-A3B-NVFP4/tree/b5e5f103d0413640b83981af5b9cb932fd0e6d53)

| Check | Result |
| --- | --- |
| Managed pull of the pinned release | Re-pulling an installation missing its tokenizer verified all 11 cached shards and fetched `tokenizer-compat/tokenizer.json`. The published receipt and release tokenizer matched SHA-256 `acfb8b5f1aefe5b6705cb33f4bd82e0525efcd6c26658f26a15397696983262e`. The packaged CLI returned `Tokyo` in a local CUDA chat using the pinned selector. |
| First-layer release experts 0 and 1, gate/up/down, 16 routed rows per projection | Packed activation bytes and E4M3 scales matched the CPU encoder. All 49,152 BF16 outputs matched the CPU dequantization and FP64 dot-product reference after BF16 rounding. |
| Synthetic activation boundaries, saturation, zero blocks and masked route | CUDA memcheck reported zero errors. |
| F16 KV, greedy text | Returned `Tokyo` with token IDs 51076 and 15560. The existing Q4_K_M release returned the same IDs. A separate local chat turn through the packaged `antfly-inference` executable also returned `Tokyo`. |
| Retain-all FP8 KV with sparse index, 2,690-token prompt | Retrieved `CERULEAN ORCHID SEVEN` verbatim from the start of the prompt. |
| Four independent decode lanes, 24 tokens each | All 96 F16 token IDs matched the serial runs for four different prompts. Four FP8 prompt variants also matched all 96 serial IDs. |
| Production HTTP worker, `/ai/v1/generate` | Model discovery and automatic memory admission succeeded. Across four rounds of four simultaneous 24-token requests, all 16 responses matched serial text and token counts (384 output tokens). The worker also retrieved the phrase above with the FP8 index. |

On the shared GB10, one 38-token F16 request produced its first token in 437 ms with NVFP4 and 535 ms with Q4_K_M. The runs include graph setup. They are single observations without a steady-state throughput estimate.

During qualification, the shared BF16 expert produced different FP32 reductions when cuBLAS switched from one to four input rows. One greedy HTTP response changed punctuation. The original worker preserved its serial arithmetic by issuing a separate cuBLAS call for each row. The current shared-expert kernel reproduces both serial GEMV reductions across two to four requests in one launch. The independent GPU check compares every FP32 output at both matrix shapes with serial cuBLAS.

The CUDA-enabled inference unit target passed all 31 build steps with three tests skipped. Zig’s standalone catalog binds the calibrated packer, grouped projection and lossless BF16 operations. Regeneration with NVCC 13.0.88 reproduced both checked-in PTX images byte for byte. The hybrid decode cubin adds 4,096-wide shared BF16 decode. The existing GGUF runner reproduced its saved capital-city and arithmetic token sequences. [Reproduction commands](README.md#modelopt-nvfp4-weights)

On the tuned worker, CUDA reported 44,020,424,988 resident bytes (41.00 GiB), 391 MiB below the original NVFP4 worker. This includes the four stream-local cuBLAS workspaces and the prefill buffers used to restore compact BF16 weights. Request KV and scratch are additional. The real vocabulary projection and first recurrent input projection matched every original FP32 output at one and four rows. The synthetic checks cover all four row counts, tiles with a local exponent range, and raw outlier tiles. CUDA memcheck and synccheck reported zero errors. Racecheck reported zero hazards or warnings for the native kernels.

### Matched HTTP serving on GB10

The NVFP4 loader uploads mapped tensors in 32 MiB chunks and releases each consumed range after the transfer completes. It also drops mapped shard pages after copying each expert bank because reading scalar scales can bring neighboring pages back into the process. With all 11 shards already in the filesystem cache, the resident qualifier peaked at 68.3 MiB of mapped shard RSS and reproduced the saved Tokyo token IDs. During the first HTTP request against the managed install, mapped shard RSS fell from 3,282.1 MiB before the per-bank release to 66.3 MiB afterward. The peak of mapped shards plus the increase in private anonymous memory was 629.3 MiB. The cold host reservation is 1,626 MiB and includes the source working set, an expert bank and reader metadata.

Each worker served a 9K prompt with 192 output tokens, then four simultaneous seeded 9K prompts with `--max-work-units 96`. The table records request scratch from the admission ledger and the memory released at the prefill-to-decode transition from the CUDA allocation counter.

| Worker scratch budget | Single prefill | Single decode | CUDA workspace released | Four-client peak scratch |
| ---: | ---: | ---: | ---: | ---: |
| 1,600 MiB | 1,514.8 MiB | 8.0 MiB | 1,506.8 MiB | 1,522.8 MiB |
| 384 MiB | 192.8 MiB | 8.0 MiB | 184.8 MiB | 200.8 MiB |

At both budgets, each concurrent reply matched its serial replay in prompt count, output count and text hash. All nine saved boundary replies from 255 to 4,097 prompt tokens also matched. After each wave, request KV and scratch reservations returned to zero and CUDA command workspace returned to its 320 MiB resident baseline.

Both engines ran separately on the same GB10 using the RadixArk revision above, identical rendered prompt IDs, resident n-gram embeddings, FP8 KV, greedy sampling, reasoning off and no speculation. vLLM `0.35.0rc1.dev564+g04e567bad` selected FlashInfer for all 40 NVFP4 expert layers. It used `--max-model-len 32768 --max-num-seqs 4 --kv-cache-dtype fp8 --kv-cache-memory-bytes 2147483648 --no-enable-prefix-caching`. The worker warmed the model before timing. Each cell is the median of three trials. Long prompts used distinct prefixes. Solo decode measures tokens after first text. Four-client throughput divides 2,048 output tokens by the elapsed time of the whole wave, including prefill.

The December 9 run used the final worker with a 1,600 MiB scratch budget and 96 work units. All 23 distinct inputs had identical token IDs across engines. No other GPU compute process appeared during either run.

| Warm HTTP workload | Native CUDA | vLLM |
| --- | ---: | ---: |
| Single stream, 512 output tokens, decode after first text | 43.36 tok/s | 40.66 tok/s |
| Same reply, request start to last visible text | 12.23 s | 12.66 s |
| Four clients, 512 output tokens each, aggregate throughput | 113.13 tok/s | 123.39 tok/s |
| Short prompt, 41–42 tokens, first visible text | 437 ms | 88 ms |
| Fresh prompt, 9,022–9,024 tokens, first visible text | 4.41 s | 1.47 s |
| Four simultaneous fresh 9K prompts, time until all finish | 19.05 s | 6.95 s |

Native decoded one stream 6.7% faster and finished the 512-token reply 0.43 s sooner. vLLM led on four-client throughput and first-text latency. The four simultaneous 9K requests each allowed up to 32 output tokens. Native generated 122, 120 and 125 tokens across the three waves, and vLLM generated 128 each time. All 12 native 512-token concurrent replies matched their serial text. [December 9 serving trials](gb10-nvfp4-serving-20261209.csv)

### Wide NVFP4 expert projections during prefill

The follow-up compares the HTTP worker at `10b4244199` with a worker that uses the existing 64-route, 32-column MMA schedule on packets of at least 768 tokens. Both use the same GB10, pinned RadixArk weights, compatibility tokenizer, retain-all FP8 KV, 1,600 MiB of request scratch and 96 work units. Each process warmed the model before timing. The serving benchmark uses the seed `qwen4-nvfp4-gb10`. The 9K prompts use five distinct prefixes and allow up to 32 greedy output tokens. The four-client waves use separate prompts. The GPU process audit excludes samples that overlapped another workload.

| Warm workload | PR worker | Wide groups | Trials per worker |
| --- | ---: | ---: | ---: |
| First visible text, 9,022–9,025 prompt tokens | 4.391 s | 4.245 s | 10 |
| First visible text, 16,355 prompt tokens | 7.750 s | 7.402 s | 1 |
| Four simultaneous 9K prompts, time until all finish | 19.252 s | 18.331 s | 3 waves |
| Single-stream decode, 128 output tokens, after first text | 42.62 tok/s | 42.77 tok/s | 3 |

The 9K figures are medians over two passes through five prefixes in opposite orders. First text arrived 146 ms sooner (3.3%). Four-client waves finished 921 ms sooner (4.8%). The PR worker ran before and after the optimized worker. All 41 timed optimized replies matched their PR controls in prompt count, completion count and text hash. A separate 9,024-token replay through the resident qualifier matched all 32 generated token IDs. The HTTP trials include the four-client waves and both F16 and FP8 KV at 767, 768, 769 and 1,536 prompt tokens. Each KV boundary case had one timing pair. First-text differences there ranged from 11 ms sooner to 43 ms later. [Individual serving trials](gb10-nvfp4-wide-prefill.csv)

In the PR worker's Nsight trace, routed expert projections accounted for 711 ms of the 3.98 s spent in GPU kernels during a 9,024-token prefill. On 2,048-token packets with uniform or skewed expert assignments, the 64-route schedule reduced isolated gate/up and down projection time by 25–31%. At 768 tokens the reduction was 6–14%. Results at 512 were mixed. The selected schedule preserved the four-way split-K reduction and matched the eight-route kernel bit for bit. A 64-column pipelined schedule changed BF16 results and was excluded.

Both grouped schedules matched the single-route projection on 144 synthetic routes, including masked rows and partial groups. For the first two experts from the release checkpoint, all 49,152 BF16 values also matched the independent CPU oracle. CUDA memcheck reported zero errors. The CUDA-enabled Qwen4 unit target passed 247 tests and skipped three.

### Earlier tuning trials

The following measurements predate the loader memory and scratch lifetime changes. They compare schedules on the original and tuned native workers.

| Workload | Original native | Tuned native | vLLM | vLLM repeat |
| --- | ---: | ---: | ---: | ---: |
| Single stream, 62 prompt tokens and 512 output tokens | 37.67 tok/s | 43.00 tok/s | 40.33 tok/s | 39.97 tok/s |
| Four clients, 67 prompt tokens and 512 output tokens each | 92.84 tok/s | 102.33 tok/s | 124.38 tok/s | 123.76 tok/s |
| Short prompt, 41–42 tokens, first visible text | 403 ms | 403 ms | 85 ms | 86 ms |
| Fresh prompt, 9,022–9,024 tokens, first visible text | 9.222 s | 4.322 s | 1.493 s | 1.485 s |

All 21 timed native replies matched the original worker’s text hashes and token counts. Nine additional prompts at 255–4,097 tokens covered packet boundaries and also matched. The retained FP8 index recovered `CERULEAN ORCHID SEVEN` from a 2,690-token prompt. A trial that widened the dense GEMMs as well as the routed packets changed all three long replies. The production schedule keeps the original cuBLAS row counts. The original worker also repeated the short-prompt control at 438 ms. [Individual serving trials](gb10-nvfp4-serving.csv) · [Benchmark commands](README.md#modelopt-nvfp4-weights)

All 12 native four-client essay replies matched the corresponding serial 512-token replies. On the vLLM repeat, 0 of 12 matched its serial text. All timed essays reached 512 output tokens on both engines. Repeating the direct and captured prefill controls in reverse order changed their four-client ranking. Their medians across the two orders ranged from 103.2 to 111.8 aggregate tokens/s.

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

The Q4_0 multimodal comparison still needs native measurements. Compare the same decoder file and, for visual inputs, the same projector on both engines. Record greedy output correctness, identical expanded prompt IDs, frame count and timestamps alongside timing. Run text prefill at 29, 870 and 3,750 input tokens and generation at 16, 128 and 512 output tokens. Include invoice and chart questions and forward/reverse video clips. Record prefill, first visible text, sustained decode, total latency and peak memory separately for Glowworm CUDA, each admitted Metal placement and Tailscale multi-Mac. Disable speculative MTP on both engines for the initial comparison. Report memory admission failures as placement results.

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
