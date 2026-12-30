# Native Qwen4 CUDA generation

The production inference server and resident qualification runner share the Qwen4-35B-A3B CUDA graph on NVIDIA GB10 (SM121a). Zig loads either the Q4_K_M GGUF or the RadixArk ModelOpt NVFP4 text weights, captures prefill and decode, and returns greedy tokens. The graphs use Antfly's shipped stream-mixing and D256 attention PTX, CUDA C++ kernels for the remaining operations, and cuBLAS for dense projections.

The default F16 path accepts up to 2,048 input and decode positions combined. The first prediction comes from prefill, so a 2,048-token prompt can produce one new token and a 2,000-token prompt can produce 49. This limit follows the released checkpoint's 2,048-cell attention selection budget. Every causal key is eligible within that budget. The optional retain-all FP8 path in chat and serving uses the checkpoint's indexer to select blocks through 32,768 positions. Each path accepts any positive output allowance that fits its combined position limit. Reasoning tokens count toward that allowance.

F16 prefill above 128 prompt tokens uses the existing 64-row D256 tile with FP16 queries, keys, values and probability tiles, and FP32 accumulation. The runner repeats both KV heads to match the tile's four-query-head groups. Decode retains the original token-order FP32 accumulation and distributes key scoring across blocks for histories with at least 512 allocated positions.

## Build and generate

Run the commands from the repository root on AArch64 Linux with the CUDA 13.2 toolkit, driver libraries, Nix and Python. The build selects the repository's pinned Nix Zig and embeds the CUDA images in the executable. Python generation uses `tokenizers` for a rendered prompt and also uses `transformers` for `--question` with a chat template.

Set `MODEL` to `Qwen4-35B-A3B-Q4_K_M.gguf` from `ggml-org/Qwen4-35B-A3B-GGUF-old` at revision `139730111990ae9f6dee8c4660d15a3b7a127c95`. Set `TOKENIZER` and `TEMPLATE` to the files `tokenizer-compat/tokenizer.json` and `tokenizer-compat/chat_template.jinja` from `Qwen/Qwen4-35B-A3B` at revision `849378c8db0d4537b7c6731738147378729d8920`. The qualified GGUF SHA-256 is `064e8f1ca0dd253ca8e6ee0120824aec43c005163654e69f7f770bf640197dea`.

```sh
runner=zig/pkg/inference/scripts/qwen4
python3 "$runner/run.py" build
python3 "$runner/run.py" generate --model "$MODEL" --tokenizer "$TOKENIZER" \
  --template "$TEMPLATE" --question "What is the capital of Japan?" --max-new-tokens 16
```

## ModelOpt NVFP4 weights

Pull the pinned RadixArk checkpoint into the models directory used by chat or the HTTP worker. The managed installation includes the 11 weight shards, their index, the configuration and the compatibility tokenizer at `tokenizer-compat/tokenizer.json`. [Checkpoint and precision details](https://huggingface.co/RadixArk/Qwen4-35B-A3B-NVFP4/tree/b5e5f103d0413640b83981af5b9cb932fd0e6d53)

```sh
model=RadixArk/Qwen4-35B-A3B-NVFP4
revision=b5e5f103d0413640b83981af5b9cb932fd0e6d53
ref="$model:safetensors@$revision"
MODEL_DIR="$MODELS_DIR/$model/safetensors@$revision"
antfly inference pull "$ref" --models-dir "$MODELS_DIR"
antfly inference chat "$ref" --models-dir "$MODELS_DIR" --backend cuda --temperature 0 --reasoning-effort off
```

The inference-only package accepts the same chat arguments via `zig/zig-out/bin/antfly-inference chat`. The first model load took about 96 seconds on the qualification GB10, including weight upload and expert tiling. Subsequent turns reuse the resident weights.

For a running native HTTP worker, use the same model ID for either cache precision.

```sh
curl --fail-with-body http://127.0.0.1:8090/ai/v1/generate \
  -H 'Content-Type: application/json' \
  -d '{"model":"RadixArk/Qwen4-35B-A3B-NVFP4","backend":"cuda","cache_dtype":"fp8","messages":[{"role":"user","content":"What is the capital of Japan?"}],"max_tokens":16,"temperature":0,"reasoning_effort":"off"}'
```

The loader interleaves each bank of packed E2M1 expert weights and its E4M3 block scales for the Blackwell `m16n8k64` instruction. During prefill, the worker groups routes to the same expert with a histogram and scatter. Packets of 48–767 tokens group eight routes and compute 16 output columns per block. At 768 tokens and above, the worker groups 64 routes and computes 32 output columns per block. Gate, up and down share the route table. Each projection applies its own checkpoint calibration and uses the same four-way split-K reduction. Prefills shorter than 48 tokens use the single-route projection and submit directly on the request stream. Larger prefills and repeated decode steps use captured graphs. Independent decode lanes also use the single-route projection.

Long NVFP4 requests using retain-all FP8 KV can group up to 2,048 prompt tokens per packet when the request scratch budget admits it. Under memory pressure the worker uses 256. Requests above 2,048 prompt tokens wait for their prefill turn before reserving scratch. After the first prediction, the worker releases the prefill allocation and keeps only the scratch required for batched decode. The dense cuBLAS projections retain their 256-row geometry in both schedules, including the original final-packet boundary.

The dense trunk and shared experts use their BF16 weights. For the vocabulary head and selected 2,048-wide projections, the loader packs the BF16 exponent bits when that reduces storage. Each 256-weight tile can encode a local exponent range. Outlier tiles retain the original BF16 values. Decode consumes the packed representation directly for one to four rows. Prefill restores those weights in stream-local scratch for cuBLAS. For two to four independent requests the shared-expert projection reads each weight once and follows the serial GB10 cuBLAS accumulation order. PLE reads the FP8 n-gram table with its checkpoint scale. KV precision remains selectable per request.

To reproduce the GPU projection checks with PyTorch and safetensors installed, run from the repository root. The Zig generator verifies the standalone CUDA catalog. The NVCC 13.0.88 check rebuilds the profile and compares its bytes with the checked-in PTX. The GPU check compares the published experts with an independent CPU reference.

```sh
(cd zig/pkg/inference && zig build tile-kernel-codegen -- --check)
python3 zig/pkg/inference/scripts/regen_cuda_standalone.py --family routed_block_scaled_matvec_sm120
python3 zig/pkg/inference/scripts/regen_cuda_standalone.py --family dense_bf16_matvec
python3 zig/pkg/inference/scripts/qwen4/check_nvfp4.py --model "$MODEL_DIR"
```

To check serial and concurrent greedy decode on the running worker, use the four-request serving regression.

```sh
python3 zig/pkg/inference/scripts/qwen4/check_serving.py --decode-lanes --model RadixArk/Qwen4-35B-A3B-NVFP4
```

To replay the matched GB10 HTTP workloads, run each engine on the GPU separately. Serve the same model revision and compatibility tokenizer with the n-gram embeddings on-device, four decode lanes, FP8 KV, a 32,768-position limit and greedy sampling. Disable prefix caching and speculative decoding. The seed reproduces each short and long prompt on both engines. The benchmark records time to first visible text, 512-token single-stream decode, and four-client throughput including prefill.

```sh
bench=zig/pkg/inference/scripts/qwen4/benchmark_serving.py
model=RadixArk/Qwen4-35B-A3B-NVFP4
python3 "$bench" --engine native --model "$model" --runs 3 --prompt-seed qwen4-nvfp4-gb10
python3 "$bench" --engine vllm --model "$model" --runs 3 --prompt-seed qwen4-nvfp4-gb10
```

To include four simultaneous 9K prompts, start the native worker with `--max-work-units 96` and add `--concurrent-long` to both benchmark commands. Both engines receive the same four seeded prompts. Each concurrent reply is checked against its serial replay.

### Experimental ModelOpt decode options

On GB10, set these environment variables **before starting the HTTP server**. The session manager captures the options once so memory admission, weight loading and request handling use the same settings. The defaults use uploaded weights, BF16 dense projections and ordinary decoding. These options apply to the Qwen4 ModelOpt inference adapter. Training and GGUF loading keep their existing weight paths.

* `ANTFLY_QWEN4_CUDA_PLE=upload|prefault|lazy` selects storage for the 19.07 GiB E4M3 n-gram table. The default `upload` copies the table into one CUDA allocation. Both mapped modes require Linux with CUDA pageable memory access through host page tables. Keep the checkpoint files immutable for the lifetime of the worker. Unsupported devices reject mapped loads. The worker maps the 128 shards read-only and uploads a 1 KiB pointer directory. The `prefault` mode asks Linux to populate the mappings at load time. The `lazy` mode faults pages on demand, so the first lookup of a row may block on disk. Both modes reserve the full table plus page rounding in the host budget. Pages remain reclaimable.
* `ANTFLY_QWEN4_CUDA_Q8_DENSE=1` packs eligible dense BF16 matrices and the vocabulary head as signed 8-bit weights with one FP16 scale per 32 values. Prefill reconstructs the rounded weights into shared BF16 staging space. Decode quantizes activations per 32 values and uses integer dot products with FP32 accumulation. The calibrated NVFP4 experts stay intact. **This is lossy**. Compare quality against the ordinary BF16 target before enabling it for a workload.
* `ANTFLY_QWEN4_CUDA_MTP=1` loads the checkpoint's draft layer. It shares input embeddings and the target head and adds a separate BF16 expert bank. Requests without speculation options still use ordinary greedy decoding. Set `speculation_policy` to `force` to exercise every eligible window, `auto` for adaptive windows, or `off` to disable drafting. Set `speculative_k` to 1 (default), 2, or 3. Each window includes one additional target prediction. Use `cache_dtype: "f16"`. FP8, attention matching, short prompts without verification workspace, and output limits below three fall back to ordinary decoding.
* `ANTFLY_QWEN4_CUDA_MTP_SHORTLIST=1` limits draft scoring to the first 65,536 vocabulary rows. This can reduce acceptance for languages and domains poorly represented in that range. Every verification uses all 248,320 target logits.

The routed NVFP4 projection checks input scales across every expert at load time. When both gate and up banks share one scale, the ungrouped path packs each token once and runs both projections in a single launch. Each matrix retains its own expert weight scales. Nonuniform banks use separate calibrated packing and projection. The grouped prefill path is unchanged.

On a dedicated CUDA worker, set `ANTFLY_INFERENCE_REQUIRED_BACKEND=cuda` at startup. This disables fallback to other backends. An explicit CUDA generation request then reuses the worker's CUDA-only compatibility assessment. A worker with multiple backend candidates still needs a separate assessment for the explicit selection. The compatibility cache checks the complete shard-index digest before reusing the list of files and rechecks each file's identity on every request.

The drafter pairs each target residual with the next token. It owns an independent KV bank. Verification reads the committed convolution rings and recurrent matrices without modifying them. It saves the projection inputs for each layer. Once the target choices are known, it replays only the committed input prefix through the rings and recurrent updates. The correction or bonus becomes the next anchor. The next draft window overwrites stale KV beyond the accepted prefix. Compare MTP to greedy decoding with **the same dense precision**.

With `auto`, the draft chain stops growing when the product of the selected draft probabilities drops below 0.35. This heuristic uses the draft vocabulary, including any shortlist. The target still checks the last proposed token. Starting at round eight, the worker stops drafting for the rest of the request if cumulative committed tokens per round fall below `1.0 + 0.2 × mean proposals per round`. Starting at round 16 the threshold rises to `1.2 + 0.2 × mean proposals per round`. Shortened chains count at their actual length. Fixed windows bypass these checks.

Run the HTTP parity check against a server with MTP loaded. It compares ordinary, adaptive and fixed windows on English, Chinese and code prompts, including concurrent requests, short tails, EOS and fallbacks. It also checks rejection of unsupported window lengths. Pass `--reference-cubin PATH` to `check_nvfp4.py` to compare the preview kernels and multi-row attention against a frozen single-step artifact.

```sh
python3 zig/pkg/inference/scripts/qwen4/check_serving.py --mtp --model RadixArk/Qwen4-35B-A3B-NVFP4
```

#### GB10 kernel and placement follow-up, December 28, 2026

On the same 15 prompts described below, the new Q8 kernels with the uploaded table and fixed two-token drafting improved decode on 15/15 prompts. Median paired decode throughput rose 1.9% and total time fell 1.0%. Median paired first-text latency increased 1.9%. Basalt with MTP still won all 15 total-time comparisons. These are separate runs on shared hardware. Differences of a few percent warrant repetition.

| Table placement and build | Decode (tokens/s) | First text (ms) | Total (s) | Peak NVML (GiB) |
|---|---|---|---|---|
| Upload, previous kernels | 82.89 / 78.59 / 78.06 | 161.4 / 274.7 / 682.7 | 1.698 / 1.902 / 2.316 | 42.67 |
| Upload, new kernels | 85.14 / 81.09 / 79.58 | 162.9 / 280.0 / 696.3 | 1.658 / 1.852 / 2.311 | 42.66 |
| Lazy, previous kernels | 53.63 / 50.60 / 54.59 | 185.1 / 305.4 / 714.7 | 2.549 / 2.823 / 3.058 | 23.59 |
| Prefault, new kernels after memory pressure | 42.86 / 44.50 / 47.77 | 167.5 / 309.4 / 696.2 | 3.135 / 3.215 / 3.353 | 23.59 |

The mapped modes moved 19.07 GiB out of CUDA allocations. The worker's checkpoint mappings reached 143 MiB RSS during the lazy run. The prefault run retained 14.75–15.42 GiB during the first measured pass after other activity during the untimed load. Unmapped file-cache pages are outside worker RSS. The prefault result measures a partially reclaimed table. On a later greedy pass over the same prompts, throughput was within 0.1% of the previous uploaded greedy baseline. Keep `upload` for latency-sensitive serving. Both mapped modes matched the previous Q8 greedy outputs, including finish reasons and token counts.

The paired NVFP4 kernel and the uniform activation packer matched the separate projections bit for bit on GB10. In isolated timing, gate and up for three input tokens with distinct routes took 132.01 µs combined, down from 138.41 µs. The 8,192-input, 260-output Q8 projection took 13.35 µs for three tokens, down from 14.20 µs. The timings use six alternating samples for dense projections and eight for experts, with changing weight addresses. The checked-in `check_nvfp4.py` tests the arithmetic, sharded lookup, and real model mapping boundaries when `--model` is supplied.

#### Previous single-stream GB10 measurements, December 28, 2026

Five greedy English essay prompts per length generated 128 tokens each with reasoning and prompt caching off, F16 KV, and a warm resident model. Antfly used the dedicated CUDA worker, loaded the draft weights for all rows and used the optional shortlist for drafting. The earlier adaptive rows used `speculation_policy="auto"`, `speculative_k=3` and a single acceptance threshold of `1.25 + 0.25 × mean proposals per round` starting at round eight. Rates are medians of 127 tokens divided by the time between first and last text. Total time includes the whole HTTP response. Each cell gives results for 128, 512 and 1,792 input tokens.

| Configuration | Decode (tokens/s) | First text (ms) | Total (s) | Peak NVML (GiB) |
|---|---|---|---|---|
| Basalt MTP | 103.61 / 110.61 / 109.77 | 183.0 / 290.7 / 537.3 | 1.418 / 1.439 / 1.693 | 20.65 |
| Basalt no draft | 72.96 / 72.74 / 71.55 | 177.2 / 281.5 / 523.1 | 1.918 / 2.029 / 2.298 | 20.13 |
| Q8 forced k=2 | 82.89 / 78.59 / 78.06 | 161.4 / 274.7 / 682.7 | 1.698 / 1.902 / 2.316 | 42.67 |
| Q8 adaptive k≤3 | 79.03 / 81.81 / 75.25 | 162.2 / 274.5 / 684.0 | 1.776 / 1.833 / 2.387 | 42.67 |
| Q8 forced k=3 | 85.69 / 80.13 / 75.07 | 160.9 / 275.6 / 685.5 | 1.646 / 1.866 / 2.382 | 42.67 |
| Q8 no draft | 57.31 / 56.88 / 54.71 | 159.7 / 271.9 / 677.1 | 2.379 / 2.508 / 3.010 | 42.66 |
| BF16 forced k=2 | 68.85 / 64.17 / 63.32 | 160.6 / 276.1 / 690.0 | 2.012 / 2.263 / 2.711 | 43.97 |
| BF16 adaptive k≤3 | 69.90 / 65.28 / 62.00 | 160.7 / 275.8 / 689.4 | 1.981 / 2.229 / 2.755 | 43.97 |
| BF16 no draft | 43.31 / 42.96 / 41.71 | 159.0 / 271.0 / 680.3 | 3.094 / 3.232 / 3.740 | 43.96 |

The Basalt controls used the same input IDs and RadixArk checkpoint in separate runs on this GB10. [Basalt 80ce230](https://github.com/jesdga95/basalt/tree/80ce230e519399bc3e42d66bbbfe23662d0e6842) repacks dense weights into Q6_K and Q8_0 and holds its Q8_0 n-gram table in host memory. Antfly keeps the source E4M3 table on the device. Peak NVML readings exclude host allocations and cannot establish total memory use on GB10.

At each precision, every MTP configuration preserved all 15 ordinary timed responses byte for byte. Q8 changed all 15 essays relative to BF16. The four short factual checks passed in each configuration. These checks do not establish equivalent model quality.

## Decoder and multimodal LoRA

The [training guide](training.md#decoder-and-multimodal-lora-qualification)
covers the native Zig/CUDA decoder and vision trainer, single-image chat
records, optimizer resume, adapter scoring, greedy generation and BF16
merging. The live trainer and the frozen vocabulary trainer below use
the same Zig training planner. PyTorch is used for comparison only.
See the [joint LoRA benchmark](training.md#joint-lora-on-document-scans)
for warm update times, device allocations, held-out scores and the
remaining host transfers.

## Fine-tune the vocabulary head on GB10

The trainer fits a text LoRA adapter for the BF16 `lm_head` of `RadixArk/Qwen4-35B-A3B-NVFP4`. The native CUDA decoder computes the hidden state that predicts each token of the final assistant reply, including the turn-end token. It uses the serving chat template with reasoning off and teacher-forces the reply through the frozen decoder. Prompt plus reply must fit the 2,048-position F16 cache. The Zig trainer updates both FP32 adapter matrices with the repository’s CUDA training kernels and cuBLASLt. Training and merging require no Python packages.

Use UTF-8 JSONL for training and evaluation, with one conversation per line and up to 64 MiB per file. Earlier assistant turns supply context. The last message supplies the labels.

```json
{"messages":[{"role":"user","content":"What word labels a blue square?"},{"role":"assistant","content":"Cobalt"}]}
```

Run the Zig executable from the repository root. Set `MODEL_DIR` to the downloaded ModelOpt checkpoint directory containing `model.safetensors.index.json` and the compatibility tokenizer.

```sh
(cd zig && zig build inference-qwen4-train-cuda -Dcuda=true -Doptimize=ReleaseFast)
trainer=zig/zig-out/bin/antfly-inference-qwen4-train-cuda
"$trainer" train "$MODEL_DIR" train.jsonl adapter \
  --eval-dataset eval.jsonl --rank 8 --steps 32 --batch-size 16
"$trainer" merge "$MODEL_DIR" adapter merged-qwen4
antfly inference chat "$PWD/merged-qwen4" --backend cuda --temperature 0 --reasoning-effort off
```

Both commands create a fresh output directory. `--batch-size` counts supervised tokens per update. Training caches one FP32 feature row and label per supervised token on disk (8,196 bytes), reuses the rows across updates, and removes the cache on exit. The adapter directory contains `adapter_model.safetensors`, `adapter_config.json`, and `result.json` with token counts, mean token loss before and after fitting, and the frozen head fingerprint used by the merge command.

For repeated jobs, pass `--feature-cache DIR` to keep the validated feature rows across invocations. Protect this directory like the original data. Use `--save-state` for a resumable final state or `--checkpoint-every N` for periodic checkpoints. To continue, supply the same training inputs, seed, rank, batch size and learning rate, a new output directory, `--resume-state PATH/training_state.safetensors` and the desired **total** step count.

The separate GPU logit cache defaults to 256 MiB. During the initial training-set evaluation the trainer saves the frozen head projection for each supervised row. It reorders those projections with the shuffled batches and keeps the adapter residual, loss and gradient live on every step. Each row costs 993,280 bytes at vocabulary size 248,320. To cache 4,096 rows use `--logit-cache-mib 3880` or more. A short final batch can use a different GEMM rounding order, so a second table for that shape is allocated only when both tables fit. With a single table, short batches and misses use the original projection.

The cache stays within half the free device memory at allocation time. Jobs that cannot fit the full table, single-update jobs, distributed runs and quantization jobs use direct projection. Pass `--logit-cache-mib 0` to disable it. The cache is rebuilt on resume. Check `logit_cache_bytes` and `logit_cache_hits` in `result.json` for actual GPU table bytes and the number of updates served entirely from cached logits during this invocation.

See [GB10 head training and PyTorch replay](training.md) for performance and limitations.

Merging adds `B @ A` to the original vocabulary head and rounds it to BF16. It creates a private copy of the shard containing the head and hard-links the other shards when the filesystem supports it, falling back to copies across filesystems. Before publishing, the merger validates the SafeTensors layout of every staged shard and checks that each indexed tensor exists in its assigned shard. The resulting model directory can be loaded by the native CUDA chat or HTTP runtime.

On the GB10, a rank-4 adapter trained for 16 updates with `--learning-rate 0.01` on the one-line example above. Held-out mean token loss fell from 3.3514 to 0.0000038. On the held-out wording `Name the label for a blue square.`, greedy native chat with the merged checkpoint returned `Cobalt` and emitted the turn-end token. The base checkpoint began `Here are some label options for a blue square:`. This smoke test checks the training-to-serving path on one label.

## Reasoning effort

Qwen4 accepts `off`, `low`, `high`, and `xhigh`. Antfly defaults to `off` for compatibility. For the qualification runner, add `--reasoning-effort high` to a `--question` command. For interactive chat with a local GGUF model directory:

```sh
antfly inference chat "$MODEL_DIR" --backend cuda --temperature 0 --reasoning-effort high --max-tokens 512
```

Switch levels during a conversation with `/set reasoning-effort low`. The HTTP API accepts a top-level `"reasoning_effort": "high"` and returns reasoning in `reasoning_content`, including streamed deltas. Replay that field with earlier assistant messages to preserve the model's reasoning history. A response that reaches `max_tokens` during reasoning can have empty public content. Setting `chat_template_kwargs.enable_thinking` alone selects `high` for true and `off` for false. An explicit effort must agree with that switch.

## Production serving

Place the qualified GGUF in `$MODELS_DIR/generators/qwen/Qwen4-35B-A3B-Q4_K_M/`. Serving can read the embedded GGUF tokenizer or the release’s compatibility `tokenizer.json` in the same directory. The embedded-tokenizer path hashes the full GGUF on first load for tokenizer identity. Build and run the production HTTP server on GB10.

```sh
(cd zig && zig build inference-http-server -Dcuda=true -Dmetal=false -Doptimize=ReleaseFast -Dstrip=true)
zig/zig-out/bin/antfly-inference-http-server run --models-dir "$MODELS_DIR" --host 127.0.0.1 --port 8090
```

```sh
curl --fail-with-body http://127.0.0.1:8090/ai/v1/generate \
  -H 'Content-Type: application/json' \
  -d '{"model":"qwen/Qwen4-35B-A3B-Q4_K_M","backend":"cuda","messages":[{"role":"user","content":"What is the capital of Japan?"}],"max_tokens":16,"temperature":0}'
```

This route shares one copy of the weights across up to four active sequences per model. Each sequence exclusively holds a CUDA stream and cuBLAS workspace through completion or cancellation. The four 32 MiB workspaces enter model-load admission. Each request separately reserves its KV and scratch memory. The server’s concurrent request limit can reduce the number of active sequences.

When two to four requests are ready to decode, one CUDA graph runs a token
for each across all 40 layers. Attention projections, stream mixing, experts
and the vocabulary head operate on packed rows in the first request’s scratch.
Each request retains its own KV cache, recurrent state, position and token
selection. The serving worker recaptures the graph when the participating
requests change. A single request, a fitted cache, or a request with fewer
than five scratch rows uses its single-sequence graph.

The worker serves greedy text responses at all four effort levels and supports streaming. Messages containing literal reserved control tokens receive a request error. Use `python3 "$runner/check_serving.py" --model qwen/Qwen4-35B-A3B-Q4_K_M COMPARISON_DIR...` to compare single, streamed, batched, and concurrent HTTP responses, exact token counts, and context-limit handling against the saved long-prompt CLI comparisons below.

The HTTP executable embeds `src/ops/cuda/hybrid_decode_sm121a.cubin`. Regenerate it from the inference package directory with the following command.

```sh
nvcc -O3 --cubin -arch=sm_121a -std=c++17 src/ops/cuda/kernels/hybrid_decode.cu \
  -o src/ops/cuda/hybrid_decode_sm121a.cubin
```

### Retain-all FP8 cache

Run local chat on GB10 with the FP8 cache.

```sh
antfly inference chat "$MODEL_DIR" --backend cuda --cache-dtype fp8 --max-context 32768
```

For the native HTTP API, send `"cache_dtype":"fp8"` on `/ai/v1/generate`.
The dense F16 default supports 2,048 positions. For the FP8 storage layout,
learned indexer and qualification, see the
[retain-all cache](../../../../../docs/design/inference/native-kv-compaction.md#qwen4-retain-all-fp8-cuda-cache).

## Verify and benchmark

The kernel check covers full and partial expert groups, routed and shared outputs for two to four independent requests, recurrent state across every timestep, an 8:1 grouped-query layout, partial tiles, output gating, and the split decode schedule. It compares sampled causal rows to a NumPy float64 calculation and checks the full decode output against the scalar GPU path.

```sh
OPENBLAS_NUM_THREADS=1 python3 zig/pkg/inference/scripts/check_cuda_qwen4_decoder.py
```

Use `--cubin zig/pkg/inference/src/ops/cuda/hybrid_decode_sm121a.cubin` to
check the production image. Pass `--scalar-cubin BASELINE.cubin` to compare
the projections and recurrence against a frozen build. The 256-row expert
fixture spans multiple groups of 128 descriptors and checks the production K
splits against both the frozen output and GGML dequantization.
The `qualify-resident-decode batch qwen4 MODEL_DIR PROMPT_FILE OUTPUT_TOKENS LANES`
command checks complete token IDs from two to four overlapping generations
against each request decoded serially.

For the end-to-end comparison, set `LLAMA_SOURCE` to a llama.cpp checkout at `72a780e6a6b5e64aee96379f67765760003d7948` and `LLAMA_BUILD` to its build directory. Build the CUDA shared libraries as follows.

```sh
cmake -S "$LLAMA_SOURCE" -B "$LLAMA_BUILD" -DCMAKE_BUILD_TYPE=Release \
  -DBUILD_SHARED_LIBS=ON -DGGML_CUDA=ON -DCMAKE_CUDA_ARCHITECTURES=121a
cmake --build "$LLAMA_BUILD" --target llama -j
LLAMA_LIBS="$LLAMA_BUILD/bin"
OPENBLAS_NUM_THREADS=1 python3 zig/pkg/inference/scripts/check_cuda_qwen4_decoder.py \
  --ggml-base "$LLAMA_LIBS/libggml-base.so.1"
for n in 1000 2000; do
  python3 "$runner/compare.py" --model "$MODEL" --tokenizer "$TOKENIZER" \
    --llama-source "$LLAMA_SOURCE" --llama-libs "$LLAMA_LIBS" --prompt-tokens "$n"
done
```

Each fixture places a different retrieval code before a station log, then asks for the code and a summary. Both tokenizers must produce identical IDs. The harness records the full greedy continuation from each engine and native predictions conditioned on llama.cpp's token history. With the default 16 decode steps, it checks the retrieval code in both free-running outputs. Use `--rendered-prompt FILE` for other workloads and `--llama-ubatch N` to measure a different physical microbatch on the reference engine.

Each process warms up once and measures seven trials. Prefill includes synchronization, greedy selection and the first token readback. Model loading, tokenizer work, graph capture and state reset are outside the timed region. The harness excludes trials with observed GPU contention and requires at least five clean trials. The printed results directory contains the rendered prompt, token IDs, per-trial timings and `summary.json`.

### Long prompts and concurrent HTTP requests

With the production server running, measure single-stream decode, four concurrent
clients and time to first response text on fresh 9K-token prompts.

```sh
python3 zig/pkg/inference/scripts/qwen4/benchmark_serving.py --runs 3
```

The harness warms the model and requests 512 output tokens per essay by default.
Use `--essay-tokens 1024` for longer generations. Each concurrent response
must match its serial counterpart in text, prompt length and output length. It records every
four-client wave in `four_runs` and the median in `four_median_aggregate_tok_s`. The
four-client rate includes prefill and uses the elapsed time for all four
responses. The 9K-token requests use a fresh prefix and a 32-token output cap.
All measurements use the native FP8 KV cache, greedy decoding and thinking off.
The workload and decode timing convention follow the
[public DGX Spark benchmark](https://github.com/tonyd2wild/Qwen4-35B-A3B-DGX-Spark/tree/main/bench).

#### Grouped expert and recurrent decode on GB10

Each of four clients streamed a distinct 67-token prompt through the native HTTP
server with Q4_K_M weights, retain-all FP8 KV and greedy decoding. The baseline
was a replay of the previous full-graph server on the same GB10. The 512-token
comparison used a warmup, three solo essays and six four-client
waves per build. The 1,024-token comparison used two four-client waves per
build. A separate replay overlapped another GPU test in all six 512-token
waves. The reported replay accepted waves only when the one-second utilization
samples showed no outside GPU work. Both timed baseline workloads also
passed this check. Throughput includes prefill and runs through completion
of the last stream.

| Measurement | Previous native | Tuned native | Published vLLM |
| --- | ---: | ---: | ---: |
| Four clients × 512 output tokens, aggregate tokens/s | 125.1 | 142.1 | 140.9 |
| Four clients × 1,024 output tokens, aggregate tokens/s | 124.6 | 138.0 | — |
| Four clients × 512, wall time for all streams | 16.37 s | 14.42 s | 14.53 s |
| Four clients × 512, last client to receive text | 0.42 s | 0.47 s | 0.20 s |
| Solo 512-token decode, tokens/s | 64.4 | 64.0 | 48.1 |

The six tuned 512-token waves delivered 147.7, 141.7, 138.0, 138.0, 146.4
and 142.4 output tokens/s. Four exceeded the published vLLM figure. The native median was 13.6% higher
than the frozen native server, and 0.8% higher than the published result.
The vLLM result is one four-client wave on another GB10 with NVFP4 weights,
temperature 0.7 and one MTP speculative token. Before the long-prompt prefill changes, serial 9K prompts on the native
server took 5.11 s to first text (median of three). See the updated
[long-prompt measurements](#long-prompt-fp8-prefill-on-gb10).
The published warm vLLM trials took 1.76 and 1.79 s.
[vLLM measurements](https://github.com/tonyd2wild/Qwen4-35B-A3B-DGX-Spark/blob/main/bench/results/ab_vllm_nvfp4_mtp1.json)

Across 4,920 captured routing decisions for four requests, the 32 routed slots
selected 21.5 distinct experts on average. Blocks now unpack weights once for
up to four consumers and stride over the active experts. Sixteen CUDA lanes
evaluate each quantization block in the scalar reduction order. In the
46-step full-model traces, gate/up fell from 8.59 to 5.32 ms per four-token
step, and the two down projections together fell from 4.67 to 2.95 ms.
Building the groups took 0.05 ms per step across all 40 layers. Sorting jobs
by expert still loaded weights separately for each job and measured 128 µs
for gate/up, versus 122 µs when the block shared weights in the initial trial.

Packing the recurrent activations cut the graph from 1,745 to 1,355 kernel
launches per four-token step. Each request keeps its own position, four-tap
convolution history and recurrent matrix. The grouped-expert build alone
measured 5.81 ms for gate/up across 44 four-request steps. It delivered
140.0 tokens/s at 512 output tokens and 140.3 at 1,024. Adding recurrent
batching raised the 512-token median to 142.1 and lowered the two-wave
1,024-token median to 138.0.

Every 512- and 1,024-token stream matched the frozen serial output for its
prompt. Batched logits and expert outputs matched the frozen scalar kernels
bit for bit at two, three and four rows, including disjoint and overlapping
routes. Recurrent matrices and convolution rings matched across partial,
wrapped and unequal positions. CUDA memcheck, racecheck and synccheck were
clean. The real-model token-ID check matched all 1,024 short-prompt and
768 indexed long-prompt IDs.

#### Earlier full-graph rollout

The local before/after comparison used the same GB10, the same Q4_K_M
checkpoint, retain-all FP8 KV, greedy decoding and thinking off.
Each build ran six waves in two blocks of three. Both blocks started with a warmup.
The second also ran three solo essays before timing the concurrent work.
Each wave streamed 512 tokens to each of four clients with distinct 67-token
prompts. The published vLLM run used a separate GB10, RadixArk NVFP4 weights,
temperature 0.7 and one MTP speculative token. [vLLM raw measurements](https://github.com/tonyd2wild/Qwen4-35B-A3B-DGX-Spark/blob/main/bench/results/ab_vllm_nvfp4_mtp1.json)

| Four-client measurement, median of six local waves | Shared output head | Full decode graph | Published vLLM |
| --- | ---: | ---: | ---: |
| Aggregate output tokens/s, including prefill | 95.0 | 123.7 | 140.9 |
| Wall time for all 2,048 output tokens | 21.56 s | 16.55 s | 14.53 s |
| Last client to receive text | 0.46 s | 0.49 s | 0.20 s |

The full-graph runs measured 123.7, 123.4, 121.6, 126.3, 127.0, 123.8 output tokens/s.
At two and three clients the same worker delivered 93.4 and
114.2 aggregate tokens/s in one wave each. A single essay
decoded at 62.5 tokens/s, compared to
64.5 on a replay of the frozen server (medians of three). On three serial
9K prompts, median time to first text was 5.14 s. The
published vLLM figures for single-client decode and 9K time to first text were
48.1 tokens/s and 1.77 s, respectively.

All four concurrent essays reproduced their frozen serial text. Additional
production checks covered mixed F16 and FP8 caches, different reasoning
efforts, client disconnects, and slot reuse while other clients kept decoding.
The native token-ID check matched 1,024 of 1,024 tokens on short prompts and
768 of 768 on 2,628-token prompts with the FP8 indexer active.

To run four simultaneous 9K prompts, start the server with
`--max-work-units 96` and pass `--concurrent-long` to the benchmark.
Each of these 40 KB requests costs 21 work units. With the default
32-unit budget, one request succeeded and three received retryable HTTP 503
responses. With 96 units, the full-graph worker served all four and reproduced
their serial outputs. Measured from simultaneous arrival, their first text
arrived after 5.1, 10.5, 16.0 and 21.5 s. In the earlier prefill scheduling
comparison, allowing all four long prefills to overlap had put the median
client at 21.3 s and completed the wave in 22.65 s. The FIFO
hands the GPU to the next long prompt after the previous prefill produces
its first token. Decode and short prefills continue on separate streams.

In the projection tuning trial, vectorized inputs reduced the four-row BF16
projection at width 8,192 from 30.6 to 22.8 µs for 260 outputs. The width-256
projection to 8,192 outputs fell from 27.0 to 21.8 µs. The production
entrypoints measured 23.1 and 21.1 µs in a subsequent replay, and the
four-row Q6_K vocabulary projection took 2.19 ms. The packed BF16, Q4_K and Q6_K
projections matched frozen scalar outputs bit for bit at two, three and four rows. CUDA memcheck and
racecheck reported zero errors or hazards in those comparisons.
The scalar BF16, Q4_K and Q6_K projections each use 40 registers, matching the frozen
server. Combining the scalar and batched schedules in one entrypoint had
increased the Q6_K projection to 54 registers and reduced single-client
decode to 60.0 tokens/s. Giving the scalar vocabulary head its own
entrypoint brought it back to 1.84 ms from 2.15 ms.

A separate expert projection sweep varied warps per output and threads per
block. Gate times ranged from 173–195 µs against 183 µs for the existing
schedule. The best Q6_K down projection was within 1 µs of the existing
121 µs schedule. That version retained the original expert reduction geometry.

In the profiled 9K prefill, grouped attention took 0.67 s of GPU time across
the ten global attention layers, down from 2.01 s. Routed Q4_K and Q6_K
expert projections took 1.75 s. A 1,024-row trial changed the first greedy
token. Retaining 256-row projection tiles inside that larger chunk restored
the first token but required about four times the prefill scratch and measured
5.40 s on the 9,004-token control. Paired eight-token expert tiles and fixed
projection shapes gave mixed results in isolated expert timings. That trial kept
256-row chunks and the original routed prefill schedule.

### Long-prompt FP8 prefill on GB10

The native server processes 256 prompt tokens per full packet. For routed
Q4_K and Q6_K projections, neighboring CUDA blocks process the same output
tile across successive expert groups. The recurrent kernel shares each
query, key and gate pair across four value columns per warp. On continuing
packets the final layer writes all KV rows, pooled index keys and rolling
index state. Only the packet producing logits needs that layer’s attention
output.

In the final 9,004-token Nsight control, the 35 continuing packets spent
1.47 s in routed projections, down from 1.71 s. Recurrence fell from 453 to
336 ms, and retained attention fell from 664 to 592 ms. The graph launched
315 attention kernels and retained all 350 KV writes. All 24 generated IDs
matched the frozen build. The 256-row expert and recurrent kernels passed
bitwise checks against the frozen image and independent numerical checks.
CUDA memcheck, racecheck and synccheck passed. The SM121a image rebuilt
byte for byte from source.

A trial interleaved eight adjacent queries in FP8 attention and unrolled
value accumulation. It reduced prefill time in isolation, but shared the
compiled kernel with single-token decode. In the four-client traces that
kernel averaged 47.1 µs per call, up from 14.7 µs. Restoring the original
kernel brought it back to 14.8 µs. Its compiled instructions match the
frozen image byte for byte.

Processing more eight-token expert groups in a single warp gave a 5–7%
gain at the production packet size on the sampled routing histogram. Staging
recurrent queries and keys in shared memory also trailed the four-column
register schedule. Cooperative softmax merging saved about 5% in its isolated
kernel. The server retains the original merge.

Warm HTTP time to first text (TTFT) was measured on one NVIDIA GB10 using
driver 580.178.04, the same Q4_K_M weights, FP8 KV and index, greedy decoding
and reasoning off. Each request had a fresh sequence and a 32-token output
cap. Both builds received the same prompts. Runs with observed external GPU
activity were excluded. The technical prose prompt used the first 24,000
characters of `docs/architecture.mdx`. The other prompts used 60, 125, 252,
560, 1,000 or 1,990 repetitions of the sentence in `benchmark_serving.py`,
with a nonce at the start. Each time in the table is the median.

| Prompt tokens | Runs per build | Frozen TTFT | Updated TTFT | Reduction |
| --- | ---: | ---: | ---: | ---: |
| 1,027–1,028 | 3 | 0.676 s | 0.623 s | 7.9% |
| 2,067–2,068 | 3 | 1.236 s | 1.133 s | 8.4% |
| 4,099–4,100 | 3 | 2.352 s | 2.133 s | 9.3% |
| 5,749 (technical prose) | 2 | 3.769 s | 3.451 s | 8.4% |
| 9,027–9,028 | 7 | 5.039 s | 4.572 s | 9.3% |
| 16,068 | 2 | 8.949 s | 8.105 s | 9.4% |
| 31,907–31,908 | 3 | 18.595 s | 16.734 s | 10.0% |

With four simultaneous 9K prompts, the last client received text after
19.43 s, down from 21.67 s. The full wave of four 32-token responses took
19.94 s, down from 22.20 s. With four short prompts and 512 generated tokens
per client, aggregate throughput was 137.3 tokens/s. The two frozen-server control
sessions measured 146.1 and 142.4 tokens/s. Each session ran three waves per
workload with a 96-unit admission budget. All 47 updated HTTP responses
matched the frozen text, reasoning hashes and token counts. The four-client
native check also reproduced all 2,048 serial token IDs. The 1,575-token F16
control matched all 24 frozen output IDs.

A separate short-prompt control alternated the two binaries after compilation
finished. It ran two four-client waves per server start in frozen, updated,
updated, frozen order. Median aggregate throughput across four waves per
build was 131.9 tokens/s frozen and 133.0 updated. The ranges overlapped. The
published vLLM 9K warm TTFT was 1.76–1.79 s on a separate GB10 with NVFP4
weights and one speculative token.
[Published vLLM benchmark](https://github.com/tonyd2wild/Qwen4-35B-A3B-DGX-Spark/blob/main/bench/results/ab_vllm_nvfp4_mtp1.json)

### Warm FP8 attention on the merged serving path

For a full 256-row packet, each warp reduces eight query-head scores against
the same physical KV head. It exchanges half the heads with its partner at
each of the first three reduction stages. Four lanes then finish each head.
This takes nine warp shuffles for eight scores and preserves the five-stage
FP32 addition order. Value accumulation still follows the selected key order.
The compiled instructions for all 65 earlier CUDA entrypoints match the
frozen image byte for byte.

On GB10, the 9,004-token Nsight control launched the prefill attention
kernel 315 times across 35 continuing packets. Those calls took 463 ms,
down from 631 ms on the merged baseline. The summed GPU kernel time for
those packets fell from 4.593 s to 4.399 s. Routed expert projections
accounted for 1.55 s of the updated total.

The HTTP comparison used Qwen4-35B-A3B Q4_K_M with the retain-all FP8
cache on the same GB10. Both servers were built from main at
`92f6283e9a` with the compaction work applied. Each server start warmed
the model first. Matched prompts used fresh prefixes, greedy decoding and
a 32-token cap. The 9K control ran in both binary orders. All admitted
requests passed the competing-GPU-activity check.

| Warm HTTP workload | Trials per build | Baseline median | Updated median |
| --- | ---: | ---: | ---: |
| 9,027–9,028 tokens, first text | 14 | 4.655 s | 4.528 s |
| 9,036–9,037 tokens of documentation, first text | 3 | 5.555 s | 5.386 s |
| 16,068 tokens, first text | 2 | 8.465 s | 8.041 s |
| Four simultaneous 9K prompts, last client’s first text | 2 waves | 20.828 s | 19.685 s |

All 43 paired HTTP responses matched the baseline text hashes and token
counts. The 9,004-token native control matched all 24 output IDs, and a
31,917-token document matched all 16. The independent FP8 oracle matched
every split partial across the grouped and scalar schedules at short,
split-boundary and first-sparse positions. CUDA memcheck, racecheck and
synccheck passed. Four short clients generating 512 tokens each measured
143.6 and 144.0 aggregate tokens/s across three waves per build.

The 512- and 1,024-row trials preserved the 24-token greedy output when the
projections kept their 256-row reduction geometry. In a separate resident
replay, 512 rows saved about 2% over 256 rows at roughly twice the packet
scratch. The Q4_K_M worker retains the 256-row packet. Prepacking the routed Q8
activation fragments and fusing the residual update with RMS normalization
also gave little or inconsistent benefit.

## GB10 measurements

Measured on an NVIDIA GB10 with Qwen4-35B-A3B Q4_K_M and a single sequence. Each figure is a median over seven uncontended warm trials. Total time includes prefill and 16 serial decode steps on matching token histories. Both engines used GPU greedy selection and passed both free-running retrieval checks.

| Prompt tokens | llama.cpp microbatch | Native tok/s | llama.cpp tok/s | Native prefill gain | Total ms, native / llama.cpp | Next-token agreement |
|---:|---:|---:|---:|---:|---:|---:|
| 1,000 | 512 (default) | 2,524 | 2,178 | +15.9% | 657 / 726 | 16/17 |
| 1,000 | 2,048 | 2,538 | 2,310 | +9.9% | 659 / 701 | 15/17 |
| 2,000 | 512 (default) | 2,534 | 2,188 | +15.8% | 1,062 / 1,185 | 17/17 |
| 2,000 | 2,048 | 2,527 | 2,440 | +3.6% | 1,063 / 1,091 | 17/17 |

The 2,000-token scalar attention control measured 1,943 tok/s. Switching to the catalogued D256 tile with the short-prompt expert schedule measured 2,319 tok/s. Reducing the number of warps contributing partial sums to each expert output produced the final long-prompt schedule.
