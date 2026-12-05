# Native Qwen4 CUDA generation

The production inference server and standalone qualification runner share a decoder that runs one sequence of the Qwen4-35B-A3B Q4_K_M release on NVIDIA GB10 (SM121a). Zig loads GGUF tensors, captures the prefill and decode graphs, and returns greedy tokens. The graphs use Antfly's shipped stream-mixing and D256 attention PTX, CUDA C++ kernels for the remaining operations, and cuBLAS for dense projections. Both entry points call the same GGUF loader and graph implementation.

The decoder accepts up to 2,048 input and decode positions combined. The first prediction comes from prefill, so a 2,048-token prompt can produce one new token and a 2,000-token prompt can produce 49. This limit follows the released checkpoint's 2,048-cell attention selection budget. Every causal key is eligible within that budget. Chat, serving and standalone generation accept any positive output allowance that fits the combined position limit. Reasoning tokens count toward that allowance.

Prefill above 128 prompt tokens uses the existing 64-row D256 tile with FP16 queries, keys, values and probability tiles, and FP32 accumulation. The runner repeats both KV heads to match the tile's four-query-head groups. Decode retains the original token-order FP32 accumulation and distributes key scoring across blocks for histories with at least 512 allocated positions.

## Build and generate

Run the commands from the repository root on AArch64 Linux with the CUDA 13.2 toolkit, driver libraries, Nix and Python. The build selects the repository's pinned Nix Zig and embeds the CUDA images in the executable. Python generation uses `tokenizers` for a rendered prompt and also uses `transformers` for `--question` with a chat template.

Set `MODEL` to `Qwen4-35B-A3B-Q4_K_M.gguf` from `ggml-org/Qwen4-35B-A3B-GGUF-old` at revision `139730111990ae9f6dee8c4660d15a3b7a127c95`. Set `TOKENIZER` and `TEMPLATE` to the files `tokenizer-compat/tokenizer.json` and `tokenizer-compat/chat_template.jinja` from `Qwen/Qwen4-35B-A3B` at revision `849378c8db0d4537b7c6731738147378729d8920`. The qualified GGUF SHA-256 is `064e8f1ca0dd253ca8e6ee0120824aec43c005163654e69f7f770bf640197dea`.

```sh
runner=zig/pkg/inference/scripts/qwen4
python3 "$runner/run.py" build
python3 "$runner/run.py" generate --model "$MODEL" --tokenizer "$TOKENIZER" \
  --template "$TEMPLATE" --question "What is the capital of Japan?" --max-new-tokens 16
```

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

This route keeps one copy of the weights resident and admits one active sequence per model. It serves greedy text responses at all four effort levels and supports streaming. Messages containing literal reserved control tokens receive a request error. Use `python3 "$runner/check_serving.py" --model qwen/Qwen4-35B-A3B-Q4_K_M COMPARISON_DIR...` to compare single, streamed, batched, and concurrent HTTP responses, exact token counts, and context-limit handling against the saved long-prompt CLI comparisons below.

The HTTP executable embeds `src/ops/cuda/hybrid_decode_sm121a.cubin`. Regenerate it from the inference package directory with the following command.

```sh
nvcc -O3 --cubin -arch=sm_121a -std=c++17 src/ops/cuda/kernels/hybrid_decode.cu \
  -o src/ops/cuda/hybrid_decode_sm121a.cubin
```

## Verify and benchmark

The kernel check covers full and partial expert groups, recurrent state across every timestep, and an 8:1 grouped-query layout, partial tiles, output gating, and the split decode schedule. It compares sampled causal rows to a NumPy float64 calculation and checks the full decode output against the scalar GPU path.

```sh
OPENBLAS_NUM_THREADS=1 python3 zig/pkg/inference/scripts/check_cuda_qwen4_decoder.py
```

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

## GB10 measurements

Measured on an NVIDIA GB10 with Qwen4-35B-A3B Q4_K_M and a single sequence. Each figure is a median over seven uncontended warm trials. Total time includes prefill and 16 serial decode steps on matching token histories. Both engines used GPU greedy selection and passed both free-running retrieval checks.

| Prompt tokens | llama.cpp microbatch | Native tok/s | llama.cpp tok/s | Native prefill gain | Total ms, native / llama.cpp | Next-token agreement |
|---:|---:|---:|---:|---:|---:|---:|
| 1,000 | 512 (default) | 2,524 | 2,178 | +15.9% | 657 / 726 | 16/17 |
| 1,000 | 2,048 | 2,538 | 2,310 | +9.9% | 659 / 701 | 15/17 |
| 2,000 | 512 (default) | 2,534 | 2,188 | +15.8% | 1,062 / 1,185 | 17/17 |
| 2,000 | 2,048 | 2,527 | 2,440 | +3.6% | 1,063 / 1,091 | 17/17 |

The 2,000-token scalar attention control measured 1,943 tok/s. Switching to the catalogued D256 tile with the short-prompt expert schedule measured 2,319 tok/s. Reducing the number of warps contributing partial sums to each expert output produced the final long-prompt schedule.
